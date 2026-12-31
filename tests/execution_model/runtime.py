"""What a World replaces of the production process, and how it is put back.

A World (``world.py``) runs the production trader_service: ``Trader.__init__``,
``Trader.connect()``, the start-up sync, the reconnect loop and
``Trader.shutdown()`` are production's own code, and so is everything they
build (risk gate and limits, trading filter, lifecycle tracker, journals,
universe store, executioner, ib_async). What cannot be real inside a test is
replaced HERE and nowhere else, by ONE context manager (``Runtime``), which puts
every piece back on the way out.

``REPLACED`` is the complete list, as data: what is put in place of what, and
what each stand-in could hide. A test holds it to what a ``Runtime`` really
installs, name for name, so nothing can be replaced without being declared.
In short:

    the config directory   ``container.MMR_CONFIG_DIR`` and ``TRADER_CONFIG`` point at
                           the world's own directory; the loaders are production's
    ZMQ                    four class names in ``trading_runtime``'s namespace. The RPC
                           server is production's own class with its SOCKET taken out
                           (requests still go through its dispatch and the codec); the
                           publisher and the message bus are null objects; the strategy
                           service is absent (a client with no route)
    the event table        ``MemoryEvents`` for ``trading_runtime.EventStore``, in tier 1
                           only; every other store is the real one
    time                   the name ``time`` in five production modules is the world's
                           clock, and so are the two wall-clock reads the libraries
                           make to decide a wait (ib_async's request registry, reactivex's
                           scheduler). Only WAITING changes: every production timeout
                           keeps its value. ``CLOCK_READS``, at the foot of this file,
                           is every other clock the order path reads, and why it may
                           stay real
    pacing                 ``Client.MaxRequests = 0`` (the throttle spins under an exact clock)
    logging                switched off, so whatever the code would only have logged
                           has to be observed some other way

and taps, which record and alter nothing: every ``IB`` the client builds (for
the gateway's self-check), every execution journal the process opens (so that
its files can be closed when the process "dies"), a real-time wait for the
lifecycle tracker's threads that production lost to the machine
(``Runtime.starved``), and what would otherwise vanish into a log
(``Runtime.swallowed``):

    an exception in an event handler      eventkit catches it and logs it
    one a callback of the loop raised     asyncio hands it to the loop's exception handler
    one a TASK died with, retrieved by    asyncio says so only when the task object is
    nobody                                finalised, which may be never: something may
                                          still hold it (production keeps its link-probe
                                          task). So the world's loop is given a task
                                          factory: every task is made as asyncio makes
                                          it and is noted when it ends, and one that
                                          ended with an exception nobody has retrieved
                                          is KEPT until it has been put on record. No
                                          garbage collector is waited for.

Still left to finalisation: a bare future (not a task) with an exception nobody
retrieves, and a task destroyed while pending. They reach the record if and
when asyncio finalises them while the world exists. Not on the record at all:
an exception that ends a THREAD (Python hands it to ``threading.excepthook``)
and one raised in a finaliser (``sys.unraisablehook``); pytest makes a warning
of each. The lifecycle tracker's two threads catch what they raise and say so
in the tracker's health, which is where a judge has to look.

WHILE A RUNTIME IS INSTALLED the process may not reach outside its world.
``SENTRY`` is an audit hook (they cannot be removed, so there is one for the
life of the process and it is armed only while a Runtime exists). It refuses,
and records, three things:

    operator-files   any path under ``~/.config/mmr``, ``~/.local/share/mmr`` or
                     ``~/.mmr`` that is opened, listed, created, removed, renamed or
                     copied; an SQLite database there (a path, or a URI in any of its
                     forms); and, because DuckDB opens its files in native code where
                     no audit event is raised, a ``duckdb.connect`` there (a
                     pass-through on that one function)
    network          a socket that connects or binds, a host name that is resolved;
                     and ANY ZMQ socket. ZMQ dials and binds in native code, where no
                     audit event is raised, so the socket itself is refused, where it
                     is made: a pass-through on ``zmq.Context.socket`` and on
                     ``zmq.Socket.__init__`` (one made without a context's help).
                     The services of a running stack listen on ZMQ ports
    process          a child process: ``subprocess``, ``os.fork`` / ``exec`` /
                     ``posix_spawn`` / ``system`` (audit events), and one started by
                     ``multiprocessing``. Its 'spawn' and 'forkserver' methods (and
                     its resource tracker) call the interpreter's fork-and-exec
                     themselves and raise no event, so the one function all three
                     start a process with is refused: a pass-through on
                     ``multiprocessing.util.spawnv_passfds``. A child would have no
                     sentry of its own, and importing ``trader`` there reads the
                     operator's logging configuration

A refusal raises ``Trespass`` at the point of the attempt, so the file is never
touched, the socket never made and the process never started. The code under
test may well catch it (``except Exception``), so every one is also kept: a
World fails when it is closed with any on record.

WHAT THE SENTRY DOES NOT SEE. One audit hook and four pass-throughs cannot see
everything:

    ``os.stat``            raises no event: looking at a path is not opening it
    DuckDB ``ATTACH``      ``duckdb.connect`` is judged; a database a connection that is
                           already open ATTACHes by SQL is opened in native code and is
                           not. (Nothing a World runs attaches one: the compaction and
                           backup tools do, and they are operator acts.)
    what is already open   a file or a socket opened before the World existed raises
                           no event when it is used (the log directory is refused up
                           front for that reason)
"""
from __future__ import annotations

import ast
import asyncio
import contextlib
import dataclasses
import datetime as dt
import functools
import inspect
import json
import logging
import multiprocessing.util
import os
import sys
import tempfile
import threading
import time as _real_time
import traceback
import urllib.parse
import weakref
from pathlib import Path
from typing import Any, Callable, Optional

# What tests/conftest.py does for the suite, repeated so that a script which imports this
# module first still cannot log into the operator's directory or dial the live services.
# Both have to be in place BEFORE the first ``trader`` import (they are read at import).
os.environ.setdefault('MMR_LOG_DIR', os.path.join(tempfile.gettempdir(), 'mmr-pytest-logs'))
os.environ.setdefault('MMR_PYTEST', '1')

import duckdb                                                   # noqa: E402
import eventkit.event                                           # noqa: E402
import reactivex.scheduler.scheduler                            # noqa: E402
import zmq                                                      # noqa: E402
from ib_async.client import Client                              # noqa: E402

from trader import container                                    # noqa: E402
from trader.common import logging_helper                        # noqa: E402
from trader.data import server_order_journal                    # noqa: E402
from trader.data.duckdb_store import DuckDBConnection           # noqa: E402
from trader.data.event_store import EventType, TradingEvent     # noqa: E402
from trader.data.execution_journal import ExecutionJournal      # noqa: E402
from trader.listeners import ibreactive                         # noqa: E402
from trader.messaging import clientserver                       # noqa: E402
from trader.messaging.clientserver import RPCServer             # noqa: E402
from trader.strategy import auto_executor                       # noqa: E402
from trader.trading import executioner, order_acceptance, trading_runtime      # noqa: E402

# Production imports these inside functions, on the boot and order path. Imported here so
# that their one-off set-up (each configures its logger from the config directory when it
# is first imported) happens where every other ``trader`` import of the suite happens, and
# not in the middle of some World.
import trader.data.db_backup                                    # noqa: E402,F401
import trader.data.position_groups                              # noqa: E402,F401
import trader.data.proposal_expiry                              # noqa: E402,F401
import trader.data.proposal_store                               # noqa: E402,F401
import trader.messaging.strategy_service_api                    # noqa: E402,F401
import trader.messaging.trader_service_api                      # noqa: E402,F401
import trader.trading.execution_replay                          # noqa: E402,F401
import trader.trading.order_lifecycle                           # noqa: E402,F401
import trader.trading.position_sizing                           # noqa: E402,F401
import trader.trading.proposal_authorization                    # noqa: E402,F401
import trader.trading.proposal_outcome                          # noqa: E402,F401
import trader.trading.reconciliation                            # noqa: E402,F401
import trader.trading.trading_filter                            # noqa: E402,F401

from . import wire                                              # noqa: E402
from .vloop import VirtualClock, VirtualLoop, _in_creation_order               # noqa: E402

__all__ = [
    'AbsentStrategyService', 'CLOCKED', 'CLOCK_READS', 'DEFERRED', 'ENVIRONMENT', 'LOOP', 'MemoryEvents', 'NoReply',
    'NullMessageBus', 'NullPublisher', 'OPERATOR_ROOTS', 'REPLACED', 'Replaced', 'Runtime', 'SENTRY', 'Sentry',
    'SocketlessRPCServer', 'Swallowed', 'Trespass', 'UNREACHED', 'Violation', 'WORLD_CLOCK', 'WORLD_MODULES',
    'clock_reads',
    'dates', 'forget_process_state', 'reconstruct_rpc_error', 'unreached_time_reads', 'unreviewed_clock_reads',
    'wait_out_midnight',
]


# ---------------------------------------------------------------------------
# The declaration: everything a Runtime replaces
# ---------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Replaced:
    """One name a Runtime replaces while it is installed.

    ``design`` is the row of the design's table of fakes ("What is real and what is
    faked") the replacement realises, or ``'tap'`` for something that records and alters
    nothing. ``hides`` is what a run can no longer see because of it."""
    owner: str
    name: str
    by: str
    design: str
    hides: str


# The production modules whose waits belong to the world: their name ``time`` is the
# world's clock. NOT ``order_lifecycle``: its waits run on real threads against real
# deadlines, and a thread that polls a virtual deadline with real sleeps waits for ever.
CLOCKED = (executioner, order_acceptance, trading_runtime, server_order_journal, auto_executor)

# The world's own event loop, as ``Runtime._owner_name`` spells an instance.
LOOP = f'{VirtualLoop.__module__}.{VirtualLoop.__qualname__} instance'

_ZMQ = 'Null objects for ZMQ (row 4)'
_NO_SOCKET = ('Nothing: no ZMQ socket is made in a World, so nothing passes through. One that is made is '
              'refused and fails the world.')
REPLACED = (
    Replaced('trader.container', 'MMR_CONFIG_DIR', "the world's config directory", 'row 5',
             'Nothing: the same loaders read files the world wrote.'),
    Replaced('trader.trading.trading_runtime', 'RPCServer', 'SocketlessRPCServer', _ZMQ,
             'The socket, so transport faults and the CLIENT side of a deadline. Dispatch, the refusal of an '
             'unregistered method, the codec and the error reply are production\'s own code. And how long a '
             'real server takes to start: see MessageBusServer.'),
    Replaced('trader.trading.trading_runtime', 'MultithreadedTopicPubSub', 'NullPublisher', _ZMQ,
             'Everything that is published (tickers, PnL, book updates) and a full publisher queue. Not on '
             'the order path.'),
    Replaced('trader.trading.trading_runtime', 'MessageBusServer', 'NullMessageBus', _ZMQ,
             'Strategy signals. Nothing in a World publishes one. And HOW LONG a real start takes, measured '
             'against production\'s one REAL second for the lifecycle tracker after the execution replay: a '
             'start takes a number of VIRTUAL seconds here, and virtual time stands still while a thread is '
             'at work, so in a World that number is a switch (none, or any number above none: the second is '
             'lost). See Runtime.zmq_starts.'),
    Replaced('trader.trading.trading_runtime', 'RPCClient', 'AbsentStrategyService', _ZMQ,
             'The strategy service: every call to it fails at once with "no route", where a real client '
             'blocks a worker thread for its timeout first. The executor component puts a real one here.'),
    Replaced('trader.trading.trading_runtime', 'EventStore', 'MemoryEvents (tier 1 only)', 'row 9',
             'Serialisation and time basis of the DuckDB table, as far as the model of them is wrong. Held '
             'to the real store by a differential test here and by digest equality in tier 2.'),
    *(Replaced(module.__name__, 'time', 'VirtualClock', 'row 3',
               'Only waiting: every timeout keeps its production value and fires at its own deadline.')
      for module in CLOCKED),
    Replaced('ib_async.wrapper', 'RequestRegistry', 'the same registry on the world\'s clock', 'row 3',
             'Nothing: the 60 s an abandoned request stays owed its answer are virtual seconds.'),
    Replaced('reactivex.scheduler.scheduler', 'default_now', 'the world\'s clock, as a datetime', 'row 3',
             'The drift of the three periodic jobs (PnL post, pulse, replay retry): reactivex re-arms each one '
             'for its period LESS the wall-clock time its action took. Left real, every later pulse fell at a '
             'virtual instant that depended on the machine, and two runs of one script differed.'),
    Replaced('ib_async.client.Client', 'MaxRequests', '0 (pacing off)', 'row 7',
             'A frame queued behind the 45 requests/s throttle after placeOrder returned.'),
    Replaced('trader.listeners.ibreactive', 'new_ib', 'a pass-through that keeps every IB built', 'tap',
             'Nothing.'),
    Replaced('trader.data.execution_journal.ExecutionJournal', '__init__',
             'a pass-through that keeps every journal opened', 'tap', 'Nothing.'),
    Replaced('eventkit.event', 'logger', 'a pass-through that keeps handler exceptions', 'tap', 'Nothing.'),
    Replaced('trader.trading.order_lifecycle.OrderLifecycleTracker', 'flush',
             'a pass-through that keeps every wait production lost to the machine', 'tap', 'Nothing.'),
    Replaced('duckdb', 'connect', 'a pass-through that refuses the operator\'s databases', 'tap',
             'Nothing.'),
    Replaced('zmq.sugar.context.Context', 'socket', 'a pass-through that refuses every ZMQ socket', 'tap',
             _NO_SOCKET),
    Replaced('zmq.sugar.socket.Socket', '__init__', 'a pass-through that refuses every ZMQ socket', 'tap',
             _NO_SOCKET),
    Replaced('multiprocessing.util', 'spawnv_passfds', 'a pass-through that refuses every child process '
             'multiprocessing starts', 'tap',
             'Nothing: no process is started in a World, so nothing passes through. One that is started is '
             'refused and fails the world.'),
    Replaced(LOOP, 'exception_handler', 'a handler that keeps what a callback raised, and what asyncio says '
             'of a task or a future when it is finalised', 'tap',
             'Nothing. (With logging on, the report is passed on to asyncio\'s own handler.)'),
    Replaced(LOOP, 'task_factory', 'a factory that makes the task asyncio makes, and notes how it ended', 'tap',
             'Nothing a task does. Two things differ from a loop with no factory: the note is one more '
             'callback on the loop for every task that ends (it runs at the same instant and reorders nothing '
             'else), and a task that ended with an exception nobody had retrieved is HELD until it is on '
             'record, where asyncio would have let it go and reported it whenever it was finalised. A task '
             'that is given a name is also counted by asyncio\'s Task-<n> numbering, so later numbers are '
             'higher; the order is the same.'),
)

# Environment variables the order path reads. Pinned while a Runtime is installed, so that
# the developer's shell cannot decide a verdict: TRADER_CONFIG is the world's own file,
# the others are removed (None) and so take production's defaults.
ENVIRONMENT = {
    'TRADER_CONFIG': 'trader.yaml',         # RiskLimits.load(), Container: relative to the config directory
    'MMR_APPROVER_KEY': None,               # wins over the Trader's constructor value
    'MMR_LINK_RECONNECT_PROBES': None,      # unanswered probes before a forced reconnect
    'MMR_ROOT': None,                       # where the bundled config defaults are copied from
    'MMR_ALLOW_HOST_DB': None,              # lets a database beside a "shadowed" marker be opened
}


# ---------------------------------------------------------------------------
# The sentry: nothing reaches outside the world
# ---------------------------------------------------------------------------

class Trespass(AssertionError):
    """While a World existed, something reached for what a World may not touch."""


@dataclasses.dataclass(frozen=True)
class Violation:
    kind: str               # operator-files | network | process
    event: str              # the audit event, or what a pass-through stands on ('duckdb.connect', 'zmq.Socket')
    what: str               # the path, address, socket type or command
    thread: str
    where: tuple            # the innermost frames outside this module, outermost first

    def __str__(self) -> str:
        return f'{self.kind}: {self.event} {self.what!r} on thread {self.thread}'


def _roots() -> tuple:
    """The operator's directories, as this process spells them and as the file system does."""
    spelt = [Path('~/.config/mmr').expanduser(), Path('~/.local/share/mmr').expanduser(),
             Path('~/.mmr').expanduser(),                               # where the stores fall back to
             Path(container.MMR_CONFIG_DIR),                            # production's own two constants,
             Path(logging_helper._DEFAULT_LOG_DIR).parent]              # whatever HOME was when they were set
    found: list = []
    for path in spelt:
        for form in (os.path.abspath(str(path)), os.path.realpath(str(path))):
            form = form.casefold()
            if form not in found:
                found.append(form)
    return tuple(found)


OPERATOR_ROOTS = _roots()

# Audit event -> which of its arguments are paths.
_PATH_EVENTS = {
    'open': (0,), 'os.listdir': (0,), 'os.scandir': (0,), 'os.walk': (0,), 'os.mkdir': (0,), 'os.rmdir': (0,),
    'os.remove': (0,), 'os.rename': (0, 1), 'os.link': (0, 1), 'os.symlink': (0, 1), 'os.truncate': (0,),
    'os.utime': (0,), 'os.chmod': (0,), 'os.chown': (0,), 'os.chflags': (0,),
    'shutil.copyfile': (0, 1), 'shutil.copymode': (0, 1), 'shutil.copystat': (0, 1), 'shutil.copytree': (0, 1),
    'shutil.move': (0, 1), 'shutil.rmtree': (0,), 'shutil.chown': (0,),
    'glob.glob': (0,), 'glob.glob/2': (0,), 'pathlib.Path.glob': (0,), 'pathlib.Path.rglob': (0,),
    'tempfile.mkstemp': (0,), 'tempfile.mkdtemp': (0,), 'sqlite3.connect': (0,),
}
_NETWORK_EVENTS = {
    'socket.connect': 1, 'socket.bind': 1, 'socket.sendto': 1, 'socket.sendmsg': 1,
    'socket.getaddrinfo': 0, 'socket.gethostbyname': 0, 'socket.gethostbyaddr': 0,
}
_PROCESS_EVENTS = {
    'subprocess.Popen': 1, 'os.system': 0, 'os.exec': 0, 'os.posix_spawn': 0, 'os.spawn': 1, 'os.fork': None,
    'os.forkpty': None,
}


class Sentry:
    """The audit hook. One for the process; it does nothing unless a Runtime is installed."""

    def __init__(self):
        self._armed: Any = None
        self._installed = False
        self._lock = threading.Lock()
        self.violations: list = []

    # -- arming ------------------------------------------------------------------------

    @property
    def armed(self) -> bool:
        return self._armed is not None

    def arm(self, owner: Any) -> None:
        with self._lock:
            if self._armed is not None:
                raise RuntimeError('the sentry is already armed: one World at a time')
            if not self._installed:
                sys.addaudithook(self._hook)        # for the life of the process: a hook cannot be removed
                self._installed = True
            self.violations = []
            self._armed = owner

    def disarm(self, owner: Any) -> list:
        """Stand down, and hand over what was recorded while armed."""
        with self._lock:
            if self._armed is not owner:
                return []
            self._armed = None
            found, self.violations = self.violations, []
            return found

    # -- judging -----------------------------------------------------------------------

    @staticmethod
    def under_operator_root(path: Any) -> bool:
        """Is ``path`` one of the operator's directories, or inside one? By its spelling
        and by where the file system says it leads (a symlink does not get round this)."""
        try:
            text = os.fsdecode(os.fspath(path))
            if text.startswith('file:'):            # an SQLite URI: file:[//authority]/path[?query][#fragment]
                text = text[5:].split('?', 1)[0].split('#', 1)[0]
                if text.startswith('//'):           # the authority is empty or 'localhost'; the path follows it
                    text = '/' + text[2:].partition('/')[2]
                text = urllib.parse.unquote(text)   # %HH escapes, as SQLite reads them
            if not text or text == ':memory:':
                return False
            forms = (os.path.abspath(text), os.path.realpath(text))
        except (TypeError, ValueError, OSError):
            # Not a path at all (a file descriptor: opened by somebody who had the path), or
            # one no file system call could take (an embedded null). The hook never raises
            # anything but a refusal.
            return False
        for form in forms:
            form = form.casefold()
            for root in OPERATOR_ROOTS:
                if form == root or form.startswith(root + os.sep):
                    return True
        return False

    def judge_path(self, event: str, path: Any) -> None:
        """Refuse ``path`` if it is the operator's and a Runtime is installed."""
        if self._armed is not None and self.under_operator_root(path):
            self._refuse('operator-files', event, str(path))

    def refuse(self, kind: str, event: str, what: str) -> None:
        """Refuse something no audit event announces (it happens in native code), on behalf
        of a pass-through that stands where it is asked for. Nothing, unless a Runtime is installed."""
        if self._armed is not None:
            self._refuse(kind, event, what)

    def _refuse(self, kind: str, event: str, what: str) -> None:
        # Who reached: the frames above the hook and above the pass-throughs of this module,
        # outermost first. Read off the frames themselves (``traceback`` would open source
        # files, from inside an audit hook).
        frames, frame = [], sys._getframe(1)
        while frame is not None and frame.f_code.co_filename == __file__:
            frame = frame.f_back
        while frame is not None and len(frames) < 10:
            frames.append(f'{frame.f_code.co_filename}:{frame.f_lineno} in {frame.f_code.co_name}')
            frame = frame.f_back
        where = tuple(reversed(frames))
        violation = Violation(kind, event, what, threading.current_thread().name, where)
        self.violations.append(violation)
        raise Trespass(
            f'{violation}. A World may not touch the operator\'s files, the network or another process; '
            f'this was refused before it happened. Reached from: {where[-1] if where else "?"}')

    def _hook(self, event: str, args: tuple) -> None:
        if self._armed is None:                     # every audit event of the process comes through here
            return
        paths = _PATH_EVENTS.get(event)
        if paths is not None:
            for index in paths:
                if index < len(args) and self.under_operator_root(args[index]):
                    self._refuse('operator-files', event, str(args[index]))
            return
        if event in _NETWORK_EVENTS:
            index = _NETWORK_EVENTS[event]
            self._refuse('network', event, repr(args[index]) if index < len(args) else '')
        elif event in _PROCESS_EVENTS:
            index = _PROCESS_EVENTS[event]
            self._refuse('process', event, repr(args[index]) if index is not None and index < len(args) else '')


SENTRY = Sentry()


# ---------------------------------------------------------------------------
# ZMQ: what stands where the four classes stood
# ---------------------------------------------------------------------------

class NoReply(ConnectionError):
    """The server's dispatch ended without sending a reply: a real client would time out."""


class _ReplySocket:
    """What the real dispatch sends its reply on. It keeps the frames, by caller."""

    def __init__(self, replies: dict):
        self._replies = replies

    async def send_multipart(self, frames) -> None:
        self._replies[bytes(frames[0])] = bytes(frames[-1])

    def close(self, linger: int = 0) -> None:
        pass


class SocketlessRPCServer(RPCServer):
    """Production's RPC server with its socket taken out.

    ``connect()`` builds it, hands it the ``TraderServiceApi`` and calls ``serve()``,
    exactly as it does the real one. No ZMQ context is created and nothing is bound.
    A request is handed over as the BYTES a client would have sent (``dispatch``); from
    there it is production's own code: the request is unpacked off the loop, only a
    registered ``@rpcmethod`` is resolved, the handler runs in a task of its own on the
    loop, and the reply (or the error reply) is packed. What comes back is the bytes
    the real server would have written to its socket.
    """

    runtime: 'Runtime'                      # bound when a Runtime installs the class

    def __class_getitem__(cls, _item):
        # ``RPCServer[TraderServiceApi](...)`` is how connect() spells it. A subclass of a
        # generic class that names no type variable is not generic, and would refuse this.
        return cls

    def __init__(self, instance, zmq_rpc_server_address: str = '', zmq_rpc_server_port: int = 0, **_ignored):
        # Deliberately NOT RPCServer.__init__: that is where the ZMQ context is created.
        self.instance = instance
        self.address = f'{zmq_rpc_server_address}:{zmq_rpc_server_port}'
        self.ctx = None
        self.socket: Any = None
        self._serve_task = None
        self._requests: set = set()
        self._request_slots = asyncio.Semaphore(64)
        self._replies: dict = {}
        self._callers = 0
        self.runtime.note('RPCServer', self)

    async def serve(self) -> None:
        if self.socket is not None:
            raise RuntimeError('RPC server is already serving')
        await self.runtime.zmq_starts('RPCServer.serve')
        self._requests.clear()
        self._request_slots = asyncio.Semaphore(64)
        self.socket = _ReplySocket(self._replies)

    @property
    def serving(self) -> bool:
        return self.socket is not None

    async def dispatch(self, payload: bytes) -> bytes:
        """One request, as the bytes a client sends; the reply, as the bytes the server sends."""
        if self.socket is None:
            raise ConnectionRefusedError('the RPC server is not serving')
        self._callers += 1
        caller = b'caller-%d' % self._callers
        await self._request_slots.acquire()                         # as the serve loop does before it reads
        # A task of its own for every request, as in the serve loop: handlers tell
        # one request from another by the task they run in (the order lock is re-entrant
        # per task).
        task = asyncio.get_running_loop().create_task(self._dispatch([caller, b'', payload]))
        self._requests.add(task)
        task.add_done_callback(self._requests.discard)
        await task
        try:
            return self._replies.pop(caller)
        except KeyError:
            raise NoReply('the RPC server sent no reply to this request: its client would wait out its '
                          'timeout and report the outcome UNKNOWN') from None

    def close(self) -> None:
        # As production: requests in flight are cancelled. Production cancels them in the
        # order of a set (of addresses in memory); here, in the order they were made, so
        # that two requests in flight end the same way in every run.
        for task in _in_creation_order(self._requests):
            task.cancel()
        self.socket = None

    async def aclose(self) -> None:
        tasks = _in_creation_order(self._requests)
        self.close()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._requests.clear()


class NullPublisher:
    """Stands where ``MultithreadedTopicPubSub`` stood: the ticker / PnL / book broadcast.

    It keeps the real one's contract towards its caller (``start`` is synchronous, ``put``
    on a publisher that is not running raises) and publishes nothing."""

    runtime: 'Runtime'

    def __class_getitem__(cls, _item):
        return cls

    def __init__(self, zmq_pubsub_server_address: str = '', zmq_pubsub_server_port: int = 0,
                 queue_size: int = 1024, **_ignored):
        self.address = f'{zmq_pubsub_server_address}:{zmq_pubsub_server_port}'
        self.running = False
        self.published = 0
        self.rejected_messages = 0
        self.runtime.note('MultithreadedTopicPubSub', self)

    def start(self, timeout: float = 5.0) -> None:
        if self.running:
            raise RuntimeError('publisher already started')
        self.running = True

    def put(self, topic_item) -> None:
        if not self.running:
            raise RuntimeError('publisher is not running')
        self.published += 1

    def stop(self, timeout: float = 5.0) -> None:
        self.running = False


class NullMessageBus:
    """Stands where ``MessageBusServer`` stood. ``start()`` takes the world's ZMQ start duration."""

    runtime: 'Runtime'

    def __class_getitem__(cls, _item):
        return cls

    def __init__(self, zmq_address: str = '', zmq_port: int = 0, queue_size: int = 1024, **_ignored):
        self.address = f'{zmq_address}:{zmq_port}'
        self.running = False
        self.routed = 0
        self.runtime.note('MessageBusServer', self)

    async def start(self, timeout: float = 5.0) -> None:
        await self.runtime.zmq_starts('MessageBusServer.start')
        self.running = True

    def put(self, topic_item) -> None:
        self.routed += 1

    def write(self, topic: str, val: Any) -> None:
        self.routed += 1

    def stop(self, timeout: float = 5.0) -> None:
        self.running = False


class _NoRoute:
    """``client.rpc().some_method``: callable, and no route to anybody."""

    def __init__(self, client: 'AbsentStrategyService', names: tuple = ()):
        self._client, self._names = client, names

    def __getattr__(self, name: str) -> '_NoRoute':
        if name.startswith('__'):
            raise AttributeError(name)
        return _NoRoute(self._client, self._names + (name,))

    def __call__(self, *args, **kwargs):
        method = '.'.join(self._names)
        self._client.calls.append(method)
        # The words production's client uses for a DEALER that has no peer.
        raise ConnectionError(f'RPC {method}: no route before send deadline')


class AbsentStrategyService:
    """Stands where ``RPCClient`` stood: the trader's client of the strategy service.

    There is no strategy service in a World, and that is what this reports, the way a
    real client reports it: ``connect()`` succeeds (a ZMQ connect is lazy) and every call
    fails with ``ConnectionError``. A real client fails only after blocking a worker
    thread for its timeout; here it fails at once."""

    runtime: 'Runtime'

    def __class_getitem__(cls, _item):
        return cls

    def __init__(self, zmq_server_address: str = '', zmq_server_port: int = 0, timeout: Optional[float] = None,
                 error_table: Optional[dict] = None, **_ignored):
        self.address = f'{zmq_server_address}:{zmq_server_port}'
        self.timeout = 10.0 if timeout is None else timeout
        self.is_setup = False
        self.calls: list = []
        self.runtime.note('RPCClient', self)

    async def connect(self, loop=None) -> None:
        self.is_setup = True                        # like the real one: no await, done within its first step

    def wait_ready(self, timeout: float = 2.0) -> bool:
        return False

    def rpc(self, return_type=None, *, timeout: Optional[float] = None) -> _NoRoute:
        if not self.is_setup:
            raise ConnectionError('not connected')
        return _NoRoute(self)

    arpc = rpc

    def close(self) -> None:
        self.is_setup = False


# ---------------------------------------------------------------------------
# The event table, in memory (tier 1)
# ---------------------------------------------------------------------------

class MemoryEvents:
    """``trader.data.event_store.EventStore`` without DuckDB: what the table does to a row.

    Four things the table does are kept, because the code that reads it depends on them:

    * metadata goes through JSON on the way in and on the way out. What cannot be
      written as JSON (a ``Decimal``) raises here as it does there, and what comes back
      is what JSON makes of it.
    * the ``timestamp`` column has no time zone: an aware instant is stored as the local
      wall time of that instant, and reads back naive.
    * the numeric columns have types: a quantity or a price comes back a float, an
      instrument or order id an int (and one that does not fit 32 bits is refused).
    * a row read back is a new object every time.

    It offers the store's reads of the event table (``query_since``, ``count_since``,
    ``query_all``, ``query_by_order_ids``) and both writes; anything else is an
    ``AttributeError``, never a guess. ``duckdb_path`` is kept: the lifecycle tracker puts
    its SQLite journal beside it, and that journal is real in every tier.

    A table is a file's worth of rows, not a process's: a Runtime hands every process of
    its world the same one for the same path (``Runtime.memory_events``).
    """

    _ORDER_EVENTS = ('ORDER_SUBMITTED', 'ORDER_FILLED', 'ORDER_CANCELLED', 'ORDER_REJECTED')

    def __init__(self, duckdb_path: str):
        self.duckdb_path = duckdb_path
        self._rows: list = []                       # (id, TradingEvent as stored, metadata as JSON text)
        self._receipts: set = set()
        self._lock = threading.Lock()               # written from worker threads, read on the loop
        self._next_id = 1

    # -- writes ------------------------------------------------------------------------

    @staticmethod
    def _column(value: Any) -> Any:
        """A value as the TIMESTAMP column keeps it."""
        if isinstance(value, dt.datetime):
            return value.astimezone().replace(tzinfo=None) if value.tzinfo is not None else value
        if isinstance(value, dt.date):
            return dt.datetime.combine(value, dt.time())    # a date is its midnight
        return value

    @staticmethod
    def _integer(name: str, value: Any) -> Optional[int]:
        """A value as an INTEGER column keeps it (32 bits)."""
        if value is None:
            return None
        number = int(value)
        if not -2 ** 31 <= number < 2 ** 31:
            raise duckdb.ConversionException(f'Conversion Error: {name} {value!r} is out of range for INT32')
        return number

    @staticmethod
    def _double(value: Any) -> Optional[float]:
        return None if value is None else float(value)

    def _insert(self, event: TradingEvent) -> None:
        kind = event.event_type.value               # as the store reads it: a bare string is an error
        for name in ('timestamp', 'strategy_name'):
            if getattr(event, name) is None:
                raise duckdb.ConstraintException(f'NOT NULL constraint failed: trading_events.{name}')
        metadata = json.dumps(event.metadata)
        stored = dataclasses.replace(
            event, event_type=EventType(kind), timestamp=self._column(event.timestamp),
            conid=self._integer('conid', event.conid), order_id=self._integer('order_id', event.order_id),
            quantity=self._double(event.quantity), price=self._double(event.price),
            signal_probability=self._double(event.signal_probability), signal_risk=self._double(event.signal_risk),
            metadata={}, id=self._next_id)
        self._rows.append((self._next_id, stored, metadata))
        self._next_id += 1

    def append(self, event: TradingEvent) -> None:
        with self._lock:
            self._insert(event)

    def append_once(self, event: TradingEvent, identity: str) -> bool:
        with self._lock:
            if identity in self._receipts:
                return False
            self._insert(event)
            self._receipts.add(identity)
            return True

    # -- reads -------------------------------------------------------------------------

    def _read(self, keep: Callable[[TradingEvent], bool]) -> list:
        with self._lock:
            rows = [row for row in self._rows if keep(row[1])]
        return [dataclasses.replace(stored, metadata=json.loads(text) if text else {})
                for _id, stored, text in rows]

    @staticmethod
    def _newest_first(events: list) -> list:
        return sorted(events, key=lambda event: event.timestamp, reverse=True)

    def query_since(self, since: dt.datetime, event_type: Optional[EventType] = None) -> list:
        since = self._column(since)
        return self._newest_first(self._read(
            lambda event: event.timestamp >= since and (not event_type or event.event_type == event_type)))

    def count_since(self, since: dt.datetime, event_type: Optional[EventType] = None,
                    strategy_name: Optional[str] = None) -> int:
        since = self._column(since)
        return len(self._read(
            lambda event: event.timestamp >= since and (not event_type or event.event_type == event_type)
            and (not strategy_name or event.strategy_name == strategy_name)))

    def query_all(self, limit: int = 100) -> list:
        return self._newest_first(self._read(lambda event: True))[:limit]

    def query_by_order_ids(self, order_ids: list, since: Optional[dt.datetime] = None) -> list:
        ids = {int(order_id) for order_id in order_ids if order_id}
        if not ids:
            return []
        since = self._column(since)
        found = self._read(lambda event: event.order_id in ids and event.event_type.value in self._ORDER_EVENTS
                           and (since is None or event.timestamp >= since))
        return sorted(found, key=lambda event: (event.timestamp, event.id))


# ---------------------------------------------------------------------------
# What would otherwise only have been logged
# ---------------------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Swallowed:
    """An exception nobody was told about. Logging is off in a World, so this record is
    all there is.

        event-handler   caught by eventkit around an event handler
        loop            handed to the loop's exception handler: a callback that raised, or
                        what asyncio reports when it FINALISES something (a future whose
                        exception nobody retrieved, a task destroyed while pending)
        task            a task that ended with an exception nobody had retrieved by the time
                        the record was next read. ``at`` is the instant the task ended; the
                        message names its coroutine. Kept by the Runtime's task factory, so
                        it does not wait for the task to be finalised (``Runtime.swallowed``)
    """
    source: str             # event-handler | loop | task
    at: float               # virtual seconds since the loop was built
    message: str
    error: str              # type and text of the exception, '' if there was none
    trace: str = dataclasses.field(default='', compare=False)

    def __str__(self) -> str:
        return f'[{self.source} at {self.at:g}s] {self.message}' + (f': {self.error}' if self.error else '')


class _LoggerTap:
    """Stands where ``eventkit.event.logger`` stood. Everything is passed on to the real
    logger; ``exception`` (the one call eventkit makes for a handler that raised) is also kept."""

    def __init__(self, real: logging.Logger, keep: Callable[[str, Optional[BaseException]], None]):
        self._real, self._keep = real, keep

    def exception(self, msg, *args, **kwargs) -> None:
        try:
            text = str(msg) % args if args else str(msg)
        except Exception:                           # noqa: BLE001 - a description, never a second failure
            text = str(msg)
        self._keep(text, sys.exc_info()[1])
        self._real.exception(msg, *args, **kwargs)

    def __getattr__(self, name: str):
        return getattr(self._real, name)


class _Retired:
    """What is kept of an ``IB`` whose process has ended: ``wrapper.tally``, the counters
    the gateway's self-check reads (frames the client could not decode, messages it did
    not know). They are a plain record and hold nothing of the process."""

    def __init__(self, client: Any):
        self.wrapper = _Wrapper(client.wrapper.tally)


@dataclasses.dataclass(frozen=True)
class _Wrapper:
    tally: Any


def _socket_type(kind: Any) -> str:
    """A ZMQ socket type as people write it ('DEALER'), whatever it was handed over as."""
    try:
        return zmq.SocketType(kind).name
    except (ValueError, TypeError):
        return repr(kind)


def _check_unretrieved_flag(loop) -> None:
    """Fail unless this interpreter's asyncio keeps, on a future, the flag the task record
    relies on: ``_log_traceback``, True from the moment an exception is set until somebody
    retrieves it. It is the flag asyncio's own finaliser reads before it reports "exception
    was never retrieved", but it is not public API: an interpreter without it must stop a
    World here, not let every dead task pass for a healthy one. (A test holds the same of
    a task whose exception is retrieved by an ``await``, which never calls a method.)"""
    probe = loop.create_future()
    try:
        before = probe._log_traceback
        probe.set_exception(RuntimeError('a probe of the interpreter'))
        unretrieved = probe._log_traceback
        probe.exception()
        retrieved = probe._log_traceback
    except AttributeError as error:
        raise RuntimeError(f'this interpreter\'s asyncio has no Future._log_traceback ({error}): a World cannot '
                           f'tell a task that died unnoticed from one whose exception was retrieved') from None
    if (before, unretrieved, retrieved) != (False, True, False):
        raise RuntimeError(f'this interpreter\'s Future._log_traceback reads {(before, unretrieved, retrieved)} '
                           f'before an exception, after one is set and after it is retrieved; a World relies '
                           f'on (False, True, False)')


# ---------------------------------------------------------------------------
# The one context manager
# ---------------------------------------------------------------------------

_ABSENT = object()


class Runtime:
    """Everything a World replaces, installed on ``__enter__`` and put back on ``__exit__``.

    One at a time: the replacements are module names and environment variables, and a
    process has one of each.

        zmq_start   virtual seconds each ZMQ server takes to start (``MessageBusServer.start``
                    and ``RPCServer.serve``). It decides how much of the start-up sync the
                    loop gets through inside ``connect()``, before the event store is attached.
                    For what the lifecycle tracker makes of it the number is BINARY in a
                    World, none or some: see ``zmq_starts``.
        events      'memory': ``MemoryEvents`` (tier 1). 'duckdb': the real ``EventStore``.
        pacing      True: ib_async's request throttle stays on (the soak family).
        quiet       False: logging stays on (the boot test reads it).

    ``patch`` and ``tap`` are for whoever else needs a name replaced while the Runtime
    is installed (the judge's taps on the risk gate, a test's spy): what goes in through
    them comes out with everything else, so there is still one place that knows. A tap
    goes on a module or a CLASS, never on one object: objects of the process are replaced
    by a restart and by a reconnect, and a tap on a class sees them all (``tap``).
    """

    current: Optional['Runtime'] = None

    def __init__(self, loop: VirtualLoop, config_dir: Path, *, zmq_start: float = 0.0, events: str = 'memory',
                 pacing: bool = False, quiet: bool = True):
        if events not in ('memory', 'duckdb'):
            raise ValueError(f"events is 'memory' or 'duckdb', not {events!r}")
        if not zmq_start >= 0:
            raise ValueError(f'a ZMQ server cannot take {zmq_start!r} seconds to start')
        self.loop = loop
        self.config_dir = Path(config_dir)
        self.zmq_start = float(zmq_start)
        self.events = events
        self.pacing = pacing
        self.quiet = quiet
        self.clock = VirtualClock(loop)
        self.installed = False
        self._driver = threading.current_thread()   # the thread that drives the loop, and the world
        # --- what the taps keep -------------------------------------------------------------
        self.clients: list = []                     # every ib_async IB the RUNNING process built, oldest first
        self.retired: list = []                     # the counters of every IB a process that has ended built
                                                    # (``_Retired``), oldest first
        self.starved: list = []                     # (timeout, virtual seconds): waits lost to the machine
        self.violations: list = []                  # the sentry's, handed over when the Runtime leaves
        self.zmq: dict = {}                         # replaced class name -> WEAK references to the instances
                                                    # production built, in every process, oldest first
        self.zmq_started: list = []                 # (what, virtual seconds since the loop was built)
        self.tables: dict = {}                      # database path -> its MemoryEvents (tier 1)
        self._swallowed: list = []                  # Swallowed, in the order they were put on record
        self._failed: list = []                     # (task, virtual seconds): ended with an exception nobody had
                                                    # retrieved; held until it is on record (``swallowed``)
        self._journals: list = []                   # weak references to every ExecutionJournal opened
        # --- how it is all put back -----------------------------------------------------------
        self._undo: list = []                       # callables, run in reverse
        self._replaced: list = []                   # (owner, name), in the order they were replaced

    # -- installing ------------------------------------------------------------------------

    def __enter__(self) -> 'Runtime':
        if Runtime.current is not None:
            raise RuntimeError('a World already exists in this process: what it replaces are module names '
                               'and environment variables, and there is one of each')
        _refuse_the_operators_log_directory()
        Runtime.current = self
        try:
            self._install()
        except BaseException:
            self._remove()
            raise
        self.installed = True
        return self

    def __exit__(self, *_exc) -> None:
        self._remove()

    def _install(self) -> None:
        for name, value in ENVIRONMENT.items():
            self.setenv(name, None if value is None else str(self.config_dir / value))
        self.patch(container, 'MMR_CONFIG_DIR', self.config_dir)
        for name, stand_in in (('RPCServer', SocketlessRPCServer), ('MultithreadedTopicPubSub', NullPublisher),
                               ('MessageBusServer', NullMessageBus), ('RPCClient', AbsentStrategyService)):
            self.patch(trading_runtime, name, type(stand_in.__name__, (stand_in,), {'runtime': self}))
        if self.events == 'memory':
            self.patch(trading_runtime, 'EventStore', self.memory_events)
        for module in CLOCKED:
            self.patch(module, 'time', self.clock)
        self._enter(wire.client_on_virtual_time(self.loop), 'ib_async.wrapper', 'RequestRegistry')
        self.patch(reactivex.scheduler.scheduler, 'default_now', self._scheduler_now)
        if not self.pacing:
            self.patch(Client, 'MaxRequests', 0)
        if self.quiet:
            previous = logging.root.manager.disable
            logging.disable(logging.CRITICAL)
            self._undo.append(lambda: logging.disable(previous))
        self.tap(ibreactive, 'new_ib', after=lambda _args, _kwargs, ib: self.clients.append(ib))
        self.tap(ExecutionJournal, '__init__',
                 after=lambda args, _kwargs, _none: self._journals.append(weakref.ref(args[0])))
        self.patch(eventkit.event, 'logger', _LoggerTap(eventkit.event.logger, self._handler_raised))
        self.tap(duckdb, 'connect', before=self._judge_database)
        self.tap(zmq.Context, 'socket', before=self._judge_socket)
        self.tap(zmq.Socket, '__init__', before=self._judge_bare_socket)
        self.tap(multiprocessing.util, 'spawnv_passfds', before=self._judge_spawn)
        # The world's own loop: what it is told of, and how its tasks are made.
        previous_handler = self.loop.get_exception_handler()
        self.loop.set_exception_handler(self._loop_caught)
        self._undo.append(lambda: self.loop.set_exception_handler(previous_handler))
        self._replaced.append((LOOP, 'exception_handler'))
        _check_unretrieved_flag(self.loop)
        previous_factory = self.loop.get_task_factory()
        self.loop.set_task_factory(self._make_task)
        self._undo.append(lambda: self.loop.set_task_factory(previous_factory))
        self._replaced.append((LOOP, 'task_factory'))
        SENTRY.arm(self)
        self._undo.append(self._stand_down)

    def _stand_down(self) -> None:
        self.violations += SENTRY.disarm(self)

    def _remove(self) -> None:
        problems = []
        while self._undo:
            try:
                self._undo.pop()()
            except Exception as error:              # noqa: BLE001 - put EVERYTHING back, then say what went wrong
                problems.append(error)
        self.installed = False
        if Runtime.current is self:
            Runtime.current = None
        if problems:
            raise problems[0]

    def _enter(self, manager, owner: str, name: str) -> None:
        manager.__enter__()
        self._undo.append(lambda: manager.__exit__(None, None, None))
        self._replaced.append((owner, name))

    # -- replacing a name ----------------------------------------------------------------------

    @staticmethod
    def _owner_name(owner: Any) -> str:
        if inspect.ismodule(owner):
            return owner.__name__
        if inspect.isclass(owner):
            return f'{owner.__module__}.{owner.__qualname__}'
        return f'{type(owner).__module__}.{type(owner).__qualname__} instance'

    def patch(self, owner: Any, name: str, value: Any) -> None:
        """Put ``value`` at ``owner.name`` until the Runtime leaves. What was there (in the
        owner's own namespace, a descriptor included) is put back exactly; a name that was
        not there is removed again."""
        original = vars(owner).get(name, _ABSENT)
        setattr(owner, name, value)

        def restore() -> None:
            if original is _ABSENT:
                with contextlib.suppress(AttributeError):
                    delattr(owner, name)
            else:
                setattr(owner, name, original)
        self._undo.append(restore)
        self._replaced.append((self._owner_name(owner), name))

    def tap(self, owner: Any, name: str, *, before: Optional[Callable] = None,
            after: Optional[Callable] = None) -> None:
        """A pass-through on the callable ``owner.name``, where ``owner`` is a MODULE or a
        CLASS. ``before(args, kwargs)`` runs first; ``after(args, kwargs, result)`` once it
        has returned (for a coroutine function: once it has been awaited). The call itself
        is the real one's, with the real arguments and the real result: a tap records, it
        does not alter. (``before`` may raise, which stops the call; the sentry's refusal
        is the one that does.) For a method, ``args[0]`` is the object it was called on.

        An INSTANCE is refused, here, when the tap is made. A function set on an instance
        is not bound, so the real method would be called without its ``self``: on the risk
        gate that ``TypeError`` became production's own refusal of the order (journaled
        REJECTED, nothing on the wire) and the world had nothing to say about it. And one
        object is the wrong thing to tap in a world: a restart replaces the risk gate and
        a reconnect the ``IB``, and a tap on the old one would go on recording nothing,
        in silence. A tap on the class sees every process and every connection, and tells
        the objects apart by ``args[0]``.

        What is not callable (a property, a constant) is refused too: a tap passes a call
        through, and putting a function there would change what the name answers."""
        if not (inspect.ismodule(owner) or inspect.isclass(owner)):
            kind = type(owner).__qualname__
            raise TypeError(
                f'a tap goes on a module or a class, not on an instance ({self._owner_name(owner)}, {name!r}): '
                f'its method would be called without self, and a tap on one object is gone, in silence, when a '
                f'restart or a reconnect replaces the object. Tap the class, tap({kind}, {name!r}, ...): it sees '
                f'every instance, as args[0]')
        raw = inspect.getattr_static(owner, name)
        wrap = (staticmethod if isinstance(raw, staticmethod) else
                classmethod if isinstance(raw, classmethod) else None)
        real = raw.__func__ if wrap is not None else raw
        if not callable(real):
            raise TypeError(f'{self._owner_name(owner)}.{name} is {type(raw).__name__}, not something that is '
                            f'called: a tap passes a call through, and a function put there would alter what '
                            f'the name answers')

        if inspect.iscoroutinefunction(real):
            @functools.wraps(real)
            async def passthrough(*args, **kwargs):
                if before is not None:
                    before(args, kwargs)
                result = await real(*args, **kwargs)
                if after is not None:
                    after(args, kwargs, result)
                return result
        else:
            @functools.wraps(real)
            def passthrough(*args, **kwargs):
                if before is not None:
                    before(args, kwargs)
                result = real(*args, **kwargs)
                if after is not None:
                    after(args, kwargs, result)
                return result
        self.patch(owner, name, wrap(passthrough) if wrap is not None else passthrough)

    def setenv(self, name: str, value: Optional[str]) -> None:
        """Set (or, with None, remove) an environment variable until the Runtime leaves."""
        original = os.environ.get(name, _ABSENT)
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value

        def restore() -> None:
            if original is _ABSENT:
                os.environ.pop(name, None)
            else:
                os.environ[name] = original
        self._undo.append(restore)

    @property
    def replaced(self) -> tuple:
        """(owner, name) of every name replaced so far, in the order they were replaced."""
        return tuple(self._replaced)

    # -- what the stand-ins and the taps report ------------------------------------------------

    def note(self, replaced_class: str, instance: Any) -> None:
        # Weakly: the record of a stand-in must not be what keeps an ended process alive (the
        # RPC server holds the API, and the API the Trader).
        self.zmq.setdefault(replaced_class, []).append(weakref.ref(instance))

    async def zmq_starts(self, what: str) -> None:
        """A ZMQ server starts: it takes ``zmq_start`` virtual seconds. At zero it does not
        yield to the loop at all.

        IN A WORLD THIS NUMBER IS BINARY for the one thing it was made a parameter for
        (finding FN-T): whether the rest of ``connect()`` attaches the lifecycle tracker's
        journal before production's wait for the tracker, after the execution replay, runs
        out. That wait is ``flush(1.0)`` on a worker thread: one REAL second. The virtual
        clock does not move while a thread is at work, and ``connect()`` gets control back
        from the loop only when the clock has moved. So a ``zmq_start`` that outlasts the
        replay loses that second whatever its length, and the tracker comes up
        ``replay_required``; one that does not has the journal attached before the replay
        has ended. Against a broker that answers its start-up requests at once the replay
        takes no virtual time, so the line is at ZERO: any ``zmq_start`` above it loses,
        0.001 as surely as 2. The model has nothing in between. Production has: there
        the journal is attached in time, and the tracker comes up healthy, unless the
        message bus is still starting a full second after the replay ended. So a verdict
        that needs a ``zmq_start`` of a second or less is the model's and not the code's;
        one at a ``zmq_start`` well above a second is shared with production (a message
        bus that really takes that long loses the same race). A control test pins the
        real-time half on the tracker alone."""
        self.zmq_started.append((what, self.loop.elapsed()))
        if self.zmq_start > 0:
            await asyncio.sleep(self.zmq_start)

    def memory_events(self, duckdb_path: str) -> MemoryEvents:
        """What ``trading_runtime.EventStore(path)`` answers in tier 1: the in-memory table
        of that database. ONE per path for the life of the world, as a file would be: a
        process that restarts finds the rows the one before it wrote (the audit trail, and
        with it the risk gate's order-rate and turnover counts)."""
        key = os.path.realpath(os.path.expanduser(duckdb_path))
        if key not in self.tables:
            self.tables[key] = MemoryEvents(duckdb_path)
        return self.tables[key]

    def _scheduler_now(self) -> dt.datetime:
        """What reactivex's schedulers call "now": the world's wall clock, where theirs is
        ``datetime.now``. A periodic job is re-armed for its period less the time its action
        took by this clock; on the world's clock an action takes no time, so periods are exact."""
        return dt.datetime.fromtimestamp(self.loop.wall(), dt.timezone.utc)

    def _keep(self, source: str, message: str, error: Optional[BaseException], at: Optional[float] = None) -> None:
        text = f'{type(error).__name__}: {error}' if error is not None else ''
        trace = ''.join(traceback.format_exception(error)) if error is not None else ''
        self._swallowed.append(Swallowed(source, self.loop.elapsed() if at is None else at, message, text, trace))

    def _handler_raised(self, message: str, error: Optional[BaseException]) -> None:
        self._keep('event-handler', message, error)

    def _loop_caught(self, loop, context: dict) -> None:
        self._keep('loop', str(context.get('message', '')), context.get('exception'))
        if not self.quiet:
            loop.default_exception_handler(context)

    # -- tasks: one that died is on record without waiting for a garbage collector -------------

    def _make_task(self, loop, coro, **kwargs):
        """The world's loop's task factory. The task is the one asyncio makes when a loop has
        no factory; the only thing added is a note of how it ended (``_task_ended``).

        Why: asyncio reports "Task exception was never retrieved" from the task's
        FINALISER, and a task that something still holds is never finalised. Production
        holds some (the link probe's), and a failure there showed up one pulse late or
        not at all. Nothing is held here while a task is pending: one that nobody
        references can still be destroyed pending, and asyncio then says so, as it would
        in production."""
        task = asyncio.Task(coro, loop=loop, **kwargs)
        task.add_done_callback(self._task_ended)
        return task

    def _task_ended(self, task) -> None:
        # On the loop, at the instant the task ended, before anything its end woke has run.
        # ``_log_traceback`` is asyncio's own flag for "an exception was set and nobody has
        # retrieved it": the one its finaliser consults. A task that returned or was
        # cancelled never has it. Held from here on, so that the verdict does not depend
        # on when (or whether) the task is finalised.
        if task._log_traceback:
            self._failed.append((task, self.loop.elapsed()))

    @property
    def swallowed(self) -> list:
        """Every exception the code under test swallowed (``Swallowed``), in the order they
        were put on record.

        Reading it puts on record every task that ended with an exception which, by now,
        nobody has retrieved. "By now" is BETWEEN two runs of the loop: whatever the
        task's end woke (an awaiter, ``gather``, ``shield``, a done-callback) has run and
        has had its chance to retrieve it, so what is left was looked at by nobody. Read
        while the loop is running (from inside a callback), nothing is judged yet.

        The exception is retrieved here, on the harness's behalf: asyncio would otherwise
        report the same failure a second time, whenever the task happened to be finalised.

        NOT covered: a bare FUTURE (not a task) that is given an exception nobody
        retrieves. Nothing tells a loop that a future was made, so that one is still
        reported only when asyncio finalises it (source ``loop``)."""
        if self._failed and not self.loop.is_running():
            failed, self._failed = self._failed, []
            for task, at in failed:
                if not task._log_traceback:
                    continue                        # somebody retrieved it after all
                coroutine = task.get_coro()
                name = getattr(coroutine, '__qualname__', None) or type(coroutine).__name__
                self._keep('task', f'Task exception was never retrieved: {name}', task.exception(), at)
        return self._swallowed

    # -- no ZMQ socket ------------------------------------------------------------------------

    @staticmethod
    def _judge_socket(args: tuple, kwargs: dict) -> None:
        """Before ``zmq.Context.socket`` (``zmq.asyncio.Context`` inherits it)."""
        kind = args[1] if len(args) > 1 else kwargs.get('socket_type')
        SENTRY.refuse('network', 'zmq.Context.socket', _socket_type(kind))

    @staticmethod
    def _judge_bare_socket(args: tuple, kwargs: dict) -> None:
        """Before ``zmq.Socket.__init__``: a socket made without a context's ``socket()``, or
        a second object for a socket that exists (a shadow)."""
        first = args[1] if len(args) > 1 else kwargs.get('ctx_or_socket')
        if kwargs.get('shadow') or isinstance(first, zmq.Socket):
            what = 'a shadow of an existing socket'
        else:
            what = _socket_type(args[2] if len(args) > 2 else kwargs.get('socket_type'))
        SENTRY.refuse('network', 'zmq.Socket', what)

    @staticmethod
    def _judge_spawn(args: tuple, kwargs: dict) -> None:
        """Before ``multiprocessing.util.spawnv_passfds``: the one function the 'spawn' and
        'forkserver' start methods, and the resource tracker, start a process with. It
        calls the interpreter's fork-and-exec itself, which raises no audit event. (The
        'fork' method raises ``os.fork``, and a child asked of a fork server that is
        already running is asked over a socket: the hook sees both.)"""
        program = args[0] if args else kwargs.get('path')
        SENTRY.refuse('process', 'multiprocessing.spawn',
                      os.fsdecode(program) if isinstance(program, (str, bytes, os.PathLike)) else repr(program))

    def watch_tracker(self, tracker: Any) -> None:
        """The world hands over the lifecycle tracker production built, at every boot. The
        ``flush`` of its class is tapped (once) for the waits production loses to the
        machine: see ``_tracker_waited``. The harness names no class of the order path;
        it is given the object."""
        owner = type(tracker)
        if (self._owner_name(owner), 'flush') not in self._replaced:
            self.tap(owner, 'flush', after=self._tracker_waited)

    def _tracker_waited(self, args: tuple, kwargs: dict, drained: bool) -> None:
        """The tracker's ``flush`` returned. Production's own calls of it run on a worker
        thread against a REAL deadline that is production's (one second after the execution
        replay, five at a shutdown), and no rule of the world can make a real thread fast.
        One that ran out although the tracker's threads were there and reported no error
        was lost to the machine: what follows it (opens refused until the replay is retried,
        rows left undelivered) is the machine's doing, and the world is void.

        Not kept: a wait that ran out with NO thread to do the work, one whose threads
        report an error (the code's, or an injected fault's), and the world's own flushes
        on the driver thread (they raise by name).

        "No thread to do the work" is a tracker whose journal is not attached yet, or one
        that has been closed (its threads have exited). The first is the wait finding FN-T
        turns on, and no machine decides it: it runs out in EVERY world whose ZMQ servers
        take any virtual time at all (and whose replay hands the tracker something to
        write), however fast the machine. That makes it deterministic; it does not make it
        production's. It is the model's doing as much as the code's: in real time the
        journal can be attached inside that second, and in a World it cannot
        (``zmq_starts``)."""
        tracker = args[0]
        worker = tracker._worker
        if (drained or threading.current_thread() is self._driver or worker is None or not worker.is_alive()
                or tracker._ingest_error or tracker._delivery_error):
            return
        timeout = args[1] if len(args) > 1 else kwargs.get('timeout', 5.0)
        self.starved.append((float(timeout), self.loop.elapsed()))

    @staticmethod
    def _judge_database(args: tuple, kwargs: dict) -> None:
        database = args[0] if args else kwargs.get('database')
        if database is not None:
            SENTRY.judge_path('duckdb.connect', database)

    def close_process_files(self) -> int:
        """What the operating system does when a process ends: close the journals it had
        open. Returns how many were closed. (DuckDB connections are opened and closed per
        query; SQLite ones are kept. Left to the garbage collector they pile up between
        collections, some forty descriptors in ten worlds, and a process that is gone
        would still hold its journal open beside the one that replaced it.)"""
        closed = 0
        for reference in self._journals:
            journal = reference()
            if journal is not None:
                journal.close()                     # idempotent
                closed += 1
        self._journals.clear()
        return closed

    def close_process_sockets(self) -> None:
        """What the operating system does when a process ends, for its sockets: close the
        connection of every ``IB`` the process built that still has one. After a
        ``shutdown()`` that did its work there is none; this is for one that failed before
        it got that far.

        It is not tidiness. An ``IB`` left connected disconnects ITSELF when it is
        garbage-collected (``IB.__del__``), at whatever later moment a collection happens
        to run, and ib_async announces every lost connection on a module-wide event that
        cancels whichever synchronous ``IB`` call is under way in the process. So the
        remains of one world's process cancelled the ``connect()`` of a LATER world's:
        production's connect retried after a real pause (its backoff), and that world was
        left with an exception its own code had not swallowed. Whether it happened was the
        garbage collector's choice. (Call it on the loop's thread, with the loop alive.)"""
        for client in self.clients:
            with contextlib.suppress(Exception):    # as IB.__del__ does: it must not stop the rest of the ending
                client.disconnect()

    def process_ended(self) -> None:
        """The process has ended. Its journals are closed, and the Runtime lets go of it.

        What is kept of each ``IB`` the process built is its counters, which the gateway's
        self-check reads to the end of the world (``every_client``). The ``IB`` itself is
        not kept: its events hold the tracker, the book and the Trader, so a list of dead
        clients kept every process a world had ended alive, and whatever asyncio would
        have said of them when they were finalised went unsaid until after the world."""
        self.close_process_files()
        self.retired += [_Retired(client) for client in self.clients]
        self.clients.clear()

    @property
    def every_client(self) -> tuple:
        """What the gateway's self-check is shown: the clients of the running process, and
        the counters of those of every process that has ended."""
        return (*self.retired, *self.clients)


def _refuse_the_operators_log_directory() -> None:
    """A file handler that is already open raises no audit event when it is written to. So
    a process whose ``trader`` logging goes to the operator's directory may not boot a
    World at all."""
    if Sentry.under_operator_root(logging_helper.MMR_LOG_DIR):
        raise RuntimeError(
            f'this process logs into {logging_helper.MMR_LOG_DIR}, the operator\'s log directory: MMR_LOG_DIR '
            f'has to be set before the first `trader` import (tests/conftest.py does it; so does importing '
            f'execution_model.world or execution_model.runtime before anything of `trader`)')


# ---------------------------------------------------------------------------
# The calendar date stays real, and no world crosses midnight
# ---------------------------------------------------------------------------

def wait_out_midnight(margin: float = 5.0, *, now: Callable[[], float] = _real_time.time,
                      sleep: Callable[[float], None] = _real_time.sleep) -> float:
    """Wait out the last ``margin`` seconds of a local or a UTC day; return the seconds waited.

    The date is not virtual. The lifecycle tracker's provisional identity of an order
    contains the date it was first seen, and the risk gate's day starts at local
    midnight, so a World that straddled a midnight would give a different answer from
    one that did not. Called before a World boots; a World also checks, when it is
    closed, that the date it booted on is still the date."""
    waited = 0.0
    for _ in range(4):                              # local and UTC midnight can follow each other
        remaining = _seconds_to_midnight(now())
        if remaining > margin:
            return waited
        pause = remaining + 0.05
        sleep(pause)
        waited += pause
    raise RuntimeError('the clock does not move past midnight')


def _seconds_to_midnight(stamp: float) -> float:
    """Seconds from ``stamp`` to the next change of date, local or UTC, whichever is first."""
    remaining = []
    for moment in (dt.datetime.fromtimestamp(stamp), dt.datetime.fromtimestamp(stamp, dt.timezone.utc)):
        midnight = (moment + dt.timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        remaining.append((midnight - moment).total_seconds())
    return min(remaining)


def dates(stamp: Optional[float] = None) -> tuple:
    """(local date, UTC date) of a real instant: what a World may not see change."""
    stamp = _real_time.time() if stamp is None else stamp
    return (dt.datetime.fromtimestamp(stamp).date(), dt.datetime.fromtimestamp(stamp, dt.timezone.utc).date())


def forget_process_state() -> None:
    """What a new process does not inherit from the one before it, and an in-process
    "restart" would: registries that live at module level in the code under test.

    ``DuckDBConnection._instances`` keeps a connection manager (and its lock) per database
    path. ``ibreactive._REQUEST_LOCKS`` keeps an ``asyncio.Lock`` per (IB object, loop,
    request key), keyed by ``id()``: after a process is gone a new IB object, or a new
    loop, can be handed the address of an old one and find its lock."""
    DuckDBConnection._instances.clear()
    ibreactive._REQUEST_LOCKS.clear()


def reconstruct_rpc_error(exc_type: str, exc_args: Any) -> Exception:
    """The exception production's RPC client raises for an error reply."""
    return clientserver._reconstruct_rpc_exception(exc_type, exc_args, None)


# ---------------------------------------------------------------------------
# The clock inventory: every clock the code under test reads, and whose it is
# ---------------------------------------------------------------------------
#
# One clock per world, and waiting is the only thing that is virtual. So every place the
# code reads a clock is one of:
#
#   the world's     ``time.*`` in a module of ``CLOCKED`` (the name is replaced), and anything
#                   the event loop times (``asyncio.sleep``, ``loop.time()``). Not listed
#                   below: it is so by construction, and a test checks the construction.
#   reviewed        on the list below (``CLOCK_READS``), with the reason it may stay real.
#
# A read that is neither fails the inventory test: somebody added a clock to the order
# path, and has to say here whether a wait or a decision now runs on the wall clock inside
# a world that believes time is a number.
#
# "The name is replaced" reaches exactly this far: an expression spelt ``time.<something>``
# that looks ``time`` up in the module's own namespace AT THE MOMENT IT RUNS, where
# ``<something>`` is one of the things the world's clock ANSWERS ITSELF (``WORLD_CLOCK``:
# ``monotonic``, ``perf_counter``, ``time``, their ``_ns`` forms and ``sleep``). In a module
# of ``CLOCKED`` every other way to the ``time`` module is NOT the world's, and has to be on
# the list like any other real clock:
#
#   a scope that binds the name itself      ``import time`` inside a function makes ``time``
#                                           the real module there (and in what is nested in
#                                           it), whatever the module's name is bound to
#   anything evaluated at import            a default argument (``def f(clock=time.monotonic)``),
#                                           a decorator, the body of a class, the module's top
#                                           level (``NOW = time.monotonic``): bound to the real
#                                           clock before any Runtime existed
#   another name for the module, or a       ``import time as t``, ``from time import sleep``:
#   function imported from it               the replacement is of the name ``time``
#   the module itself, handed on            ``_wall = time``, ``def f(clock=time)``,
#                                           ``class C: clock = time``, ``getattr(time, 'time')``,
#                                           ``{'wall': time}``: a load of the bare name that is
#                                           not the base of an attribute. What is then read
#                                           through the other name (``_wall.time()``) is spelt
#                                           like a method of anything, and no scan can follow
#                                           an object. So the hand-over itself is the read, at
#                                           import or in a function alike
#   what the world's clock does not answer  ``time.localtime()``, ``time.strftime(...)``,
#                                           ``time.clock_gettime(...)``: ``VirtualClock`` hands
#                                           every attribute it does not define to the real
#                                           module, so these read the REAL clock through the
#                                           replaced name. After a virtual hour they are an hour
#                                           behind ``time.time()``. Everything of the module is
#                                           taken for a clock but a short list that reads none
#                                           (``_READS_NO_CLOCK``): what is unknown is reported
#
# What a scan of clock READS cannot see is a wait that reads no clock at all
# (``threading.Event().wait(1.0)``, ``queue.get(timeout=...)``, ``thread.join(1.0)``). Such
# a wait on the loop's thread stops the world for real seconds and changes nothing in its
# virtual schedule; what stands guard there is what a world COSTS (a test fails at five
# times the recorded cost of a boot and of a caller step), not this list.
#
# And no scan of spellings is complete. This one reads names; it does not follow objects.
# It does not see a clock fetched under a computed name (``getattr(datetime, 'now')``,
# ``globals()['time']``) or asked for in a string (``pd.Timestamp('now')``), a clock handed
# in by another module, or a function that is CALLED while its module is imported and
# returns one (``NOW = make_clock()``: the body is taken to run later). What stands guard
# there is behaviour: a real DEADLINE inside a world never comes, because virtual time
# passes in no real time, so the request that waits on it is hung at the world's bound, by
# name; a real clock that DECIDES something shows when a scenario lets enough virtual time
# pass for the decision to differ (the pinned transcript here, the long waits of the
# families later), and otherwise does not show.
#
# The inventory is of ``trader``. The LIBRARIES the order path waits in were read by hand
# (ib_async 3.1: every wall-clock read is a stamp, but for the request registry; reactivex:
# the schedulers' ``now``), and both of those are replaced above. What stands guard over a
# library is the pinned transcript of a scripted world: it is how the second one was found.

STAMP = 'real: a stamp'             # written into a record or a message; nothing waits on it
CALENDAR = 'real: the calendar'     # an age or a window on the real date (no world crosses midnight)
THREAD = 'real: a thread waits'     # a wait that runs on a real thread, against a real deadline
SEAM = 'replaced through a seam'    # the world answers instead, through a seam production provides
ON_THE_LOOP = "the world's"         # it runs the event loop, under a name the scan takes for a clock
IDLE = 'not run in a World'         # code no World reaches; the reason says why
ARGUMENT = 'no clock: a parameter'  # a parameter CALLED ``now`` (or ``today``), read through a contract's argument
                                    # (``_.now``): the scan takes any attribute of that name for a clock, and this
                                    # one is handed in

_HISTORY = 'bar history: nothing in a World downloads or reads bars'
_TIMINGS = 'the DuckDB phase timings: a diagnostic that is off unless MMR_DB_TIMINGS is 1, which no World sets'
_BACKUP = 'backups and restores are operator acts outside a World'
_GROUPS = 'position groups are edited from the CLI; a World only lists them (the reconciliation)'
_PROPOSAL = 'created_at / updated_at of a proposal row'

# module -> {function: (how many reads, whose clock, why)}. For a module of CLOCKED only the
# reads that do NOT go through the name ``time`` are listed.
CLOCK_READS = {
    'trader.trading.trading_runtime': {
        'Trader.__init__': (1, STAMP, 'startup_time: printed in the text of a TraderException, read by nothing'),
        'Trader.connect': (1, STAMP, 'last_connect_time: likewise'),
        'Trader._mirror_audit_event': (1, STAMP, 'the timestamp of an operator audit event'),
        'Trader._note_failed_self_check': (1, STAMP, 'last_at of a failed self-check, shown in status (BUG-250): a '
                                           'report that changes no reply, and nothing waits on it'),
        'Trader._replay_broker_executions': (2, STAMP, 'when the replay started and completed, as text; the instant '
                                             'the reservation grace counts from is time.time(), the world\'s'),
        'Trader.execution_snapshot': (1, STAMP, 'observed_at, as text'),
        'Trader._order_instant': (1, SEAM, 'World._order_instant answers for it'),
        'Trader.start_load_test._load_test_helper': (4, IDLE, 'the load test is never started'),
    },
    'trader.trading.executioner': {
        'TradeExecutioner._log_event': (1, CALENDAR, 'the timestamp of an audit row. The risk gate measures its '
                                        'hour and its day against these, on the same real clock'),
        'TradeExecutioner': (1, SEAM, '_cancel_log_clock, bound to the real monotonic clock when the class is made '
                             '(BUG-271): the 300 s window in which "a cancel that is not made" is said at ERROR '
                             'once. World.boot puts the world\'s clock there, on the executioner it has just '
                             'been given (UNREACHED). It decides the LEVEL of a log line and nothing else'),
    },
    'trader.trading.order_lifecycle': {
        'OrderLifecycleTracker.record_submission': (2, THREAD, 'the submission-audit wait, on a worker thread: the '
                                                    'one wait a World lengthens (executioner._audit_timeout)'),
        'OrderLifecycleTracker._observe': (1, CALENDAR, 'observed_at, and the DATE in an order\'s provisional '
                                           'identity: why no world may cross midnight'),
        'OrderLifecycleTracker.flush': (3, THREAD, 'it polls its own worker threads; a World calls it at every step '
                                        'boundary, and production calls it off the loop with a real second (the '
                                        'replay) or five (a shutdown): one lost with the threads at work voids '
                                        'the world (Runtime.starved)'),
    },
    'trader.trading.risk_gate': {
        'RiskGate._recent_order_count': (1, CALENDAR, 'the order-rate window is the last REAL hour: a World sets '
                                         'the rate limits not to bind unless a scenario says so. (The read left '
                                         'RiskGate.evaluate with the extraction of gate_decision.)'),
        'RiskGate._daily_open_notional': (1, CALENDAR, 'the turnover day starts at local midnight'),
    },
    'trader.data.proposal_expiry': {
        'is_expired': (3, ARGUMENT, 'the deal postcondition reads the function\'s PARAMETER ``now``; the clock is '
                       'its caller\'s (TraderServiceApi.place_expressive_order, ProposalStore.expire_stale)'),
    },
    'trader.trading.quote_usability': {
        'opening_quote_gap': (1, ARGUMENT, 'the deal postcondition reads the PARAMETER ``now``. Nothing on an order '
                              'path calls the rule yet (decision 7 is built as a rule and a setting only)'),
    },
    'trader.trading.gateway_recovery': {
        'statement_of': (2, ARGUMENT, 'the deal contracts read the PARAMETER ``now``: the module is pure'),
        'watchdog_gate': (2, ARGUMENT, 'likewise (the specification of the gateway\'s watchdog script)'),
        'watchdog_step': (1, ARGUMENT, 'likewise: a postcondition over the PARAMETER ``now``'),
    },
    'trader.trading.position_picture': {
        'checked_after_own_fill': (2, ARGUMENT, 'two deal postconditions read the PARAMETER ``now`` (the fill is the '
                                   'latest and waited for; the gap grows by the fill): the module is pure (it '
                                   'imports math, typing and deal), and the clock is its caller\'s, the event '
                                   'loop\'s (Trader._picture_clock), which is the world\'s'),
        'checked_after_position_message': (2, ARGUMENT, 'likewise, twice: two postconditions over the PARAMETER '
                                           '``now`` (a message is no fill; the gap shrinks by the change)'),
        'checked_behind_until': (2, ARGUMENT, 'likewise, twice: the two postconditions of the question an order '
                                 'asks before the order lock (Trader._report_behind_until, guarded and counted)'),
    },
    'trader.trading.currency_day': {
        'checked_after_figures': (2, ARGUMENT, 'two of its postconditions compare the age of a trade and of an entry with the PARAMETER ``now``; '
                                  'the clock is its caller\'s (Trader._picture_clock)'),
    },
    'trader.trading.gateway_marker': {
        'MarkerWriter.write': (1, IDLE, 'read_at of what the writer saw. No MarkerWriter exists in a World: the '
                               'trader\'s half of the gateway recovery is off there (gateway_lost_after_s=0, '
                               'World.constructor_arguments)'),
        'MarkerWriter._run': (1, IDLE, 'likewise, on the writer\'s own thread'),
        'MarkerWriter.drain': (3, IDLE, 'a REAL wait for the writer\'s thread, two seconds at most: it would be a '
                               'wait on the wall clock inside a World, which is one reason a World has no writer'),
    },
    'trader.messaging.trader_service_api': {
        'TraderServiceApi.place_expressive_order': (1, CALENDAR, 'the age of a proposal against its time to live. '
                                                    'A proposal is made and judged in the same real second; an '
                                                    'expired one is one written with an old created_at'),
    },
    'trader.listeners.ibreactive': {
        'IBAIORx._note_market_data': (1, STAMP, 'when a tick last arrived: read only by the 10197 recovery, which a '
                                      'World never enters (the gateway sends no 10197)'),
        'IBAIORx.__handle_error': (1, IDLE, 'only on error 10197'),
        'IBAIORx.subscribe_contract_history': (1, IDLE, _HISTORY),
        'IBAIORx.get_contract_history': (1, IDLE, _HISTORY + ' (a default argument, evaluated at import)'),
        'IBAIORx.get_news_headlines': (1, IDLE, 'news is not on the order path'),
        'IBAIORx.get_recent': (1, IDLE, 'the last minutes of an instrument, for `mmr recent` and `mmr glance`: a read'),
        'IBAIORx.get_glance.one': (1, IDLE, 'when nothing of a glance came: a read, as the one above'),
        'IBAIORx.sleep': (1, ON_THE_LOOP, 'ib_async\'s sleep, which runs the event loop'),
    },
    'trader.messaging.clientserver': {
        '_SyncMethodCall.__call__': (4, IDLE, 'the RPC CLIENT\'s deadline. No real client exists in a World: a '
                                     'request is handed to the server\'s dispatch as bytes'),
    },
    'trader.data.event_store': {
        'EventStore.realized_pnl_by_strategy': (1, IDLE, 'the PnL ledger, a CLI read'),
    },
    'trader.data.currency_totals': {
        'ledger_by_currency': (1, ARGUMENT, 'the deal postcondition reads the PARAMETER ``today``; the clock is its '
                               'caller\'s (EventStore.realized_pnl_by_strategy: the PnL ledger, a CLI read)'),
    },
    'trader.data.currency_day_file': {
        'CurrencyDayFile.keep': (1, STAMP, 'when the day\'s currency trades were written down, for the next process. No World trades a pair and '
                                 'ends, and a World is one process'),
        'CurrencyDayFile._write': (2, STAMP, 'a disk that refuses is said once in ten minutes'),
        'CurrencyDayFile.read': (1, STAMP, 'how old the file is that another process left: a World begins with none'),
    },
    'trader.listeners.price_schedules': {
        'PriceSchedules.of': (2, IDLE, 'how long a price schedule is kept: asked by MMR.propose for an opening that states prices, '
                              'over an RPC that no World has'),
    },
    'trader.data.order_fees': {
        'OrderFees._put': (3, STAMP, 'what the broker charged, written down on a pulse: rows of more than two years ago '
                           'go, and a disk that refuses is said once in ten minutes. No order reads any of it'),
        'fee_of': (1, STAMP, 'when an execution was, for one that states no time: a World\'s all do'),
    },
    'trader.data.db_timing': {
        '_TransactionTimer.__init__': (1, IDLE, _TIMINGS),
        '_TransactionTimer.begin': (1, IDLE, _TIMINGS),
    },
    'trader.data.duckdb_store': {
        'DuckDBConnection.execute_atomic': (3, IDLE, 'the back-off while ANOTHER PROCESS holds the database: a '
                                            'World has one process. If it ever ran it would be a real sleep with '
                                            'unseeded jitter. Since BUG-310 a caller may bound it (max_wait_s: '
                                            'a deadline read off the real monotonic clock, twice); the one caller '
                                            'that does is the save of a strategy DISABLE, in the strategy service'),
        'DuckDBDataStore.quarantine': (1, IDLE, _HISTORY),
    },
    'trader.data.proposal_store': {
        'ProposalStore.add': (1, STAMP, _PROPOSAL),
        'ProposalStore.update_metadata': (1, STAMP, _PROPOSAL),
        'ProposalStore.update_status': (1, STAMP, _PROPOSAL),
        'ProposalStore.try_transition': (1, STAMP, _PROPOSAL),
        'ProposalStore.expire_stale': (1, CALENDAR, 'the pulse\'s sweep of stale PENDING proposals, against the '
                                       'real clock their created_at was written on'),
        'ProposalStore.stale_approved': (1, CALENDAR, 'likewise, for the report of stale APPROVED ones'),
    },
    'trader.common.dataclass_cache': {
        'DataClassCache.update': (1, STAMP, 'when a PnL row last changed: asked only whether it is another one than when the row of the portfolio came'),
    },
    'trader.data.db_backup': {
        '_utcnow': (1, IDLE, _BACKUP),
        '_seconds_since_started': (2, IDLE, _BACKUP + ' (how old an unfinished snapshot is, before it is pruned)'),
        'acknowledge_restore_marker': (1, STAMP, 'acknowledged_at, in the record of the acknowledgment'),
        'backup_sqlite_database': (1, IDLE, _BACKUP),
        'backup_sqlite_database.progress': (1, IDLE, _BACKUP),
        'backup_database': (1, IDLE, _BACKUP),
        'run_backup': (1, IDLE, _BACKUP),
    },
    'trader.trading.reconciliation': {
        'reconcile': (1, CALENDAR, 'ages in the report-only reconciliation; it places and cancels nothing'),
    },
    'trader.data.position_groups': {
        'PositionGroupStore.create_group': (1, IDLE, _GROUPS),
        'PositionGroupStore.update_group': (1, IDLE, _GROUPS),
        'PositionGroupStore.add_member': (1, IDLE, _GROUPS),
        'PositionGroupStore.remove_member._remove': (1, IDLE, _GROUPS),
    },
    'trader.common.helpers': {
        'dateify': (1, IDLE, 'a date helper of the data layer'),
        'date_range': (1, IDLE, 'likewise (a default argument, evaluated at import)'),
    },
    'trader.common.logging_helper': {
        '<module>': (1, STAMP, 'the session stamp in log file names, taken at import'),
        'prune_old_logs': (1, IDLE, 'called by the service entry point, which a World does not run'),
    },
    'trader.trading.strategy': {
        'Signal': (1, STAMP, 'Signal.date_time: the risk gate is handed a Signal and does not read its time'),
    },
    'trader.data.data_access': {
        'session_fetch_window': (1, IDLE, _HISTORY),
        'Data.read': (1, IDLE, _HISTORY),
        'TickData.read': (1, IDLE, _HISTORY),
        'TickData.get_date_range': (2, IDLE, _HISTORY),
        'TickStorage.read': (1, IDLE, _HISTORY),
    },
    'trader.listeners.history_requests': {
        'HistoryRequests._begin.answered': (1, IDLE, 'when an answer to `mmr recent` or `mmr glance` came: no order reads it'),
    },
    'trader.listeners.ib_history_worker': {
        'missing_session_days': (1, IDLE, _HISTORY),
        'IBHistoryWorker.get_contract_history': (1, IDLE, _HISTORY),
    },
    'trader.data.market_data': {
        'normalize_ticker': (1, IDLE, 'ticker normalisation runs in the strategy service'),
        'MarketData.subscribe_security': (1, IDLE, _HISTORY),
    },
}

# The reads of ``time`` in a module of ``CLOCKED`` that the replacement of the module's name does
# NOT reach (``unreached_time_reads``), each one reviewed: module -> {function: how many}. A
# module of CLOCKED is one whose waits the world believes are its own, so a read that is
# bound to the real clock when the module is imported is replaced BY ITS OWN NAME, as one of
# the world's seams (``World.boot``), or it is not allowed there at all. Anything that is not on
# this list fails the inventory test.
UNREACHED = {
    'trader.trading.executioner': {'TradeExecutioner': 1},     # _cancel_log_clock: a seam World.boot sets
}

# Every ``trader`` module a World's life imports (boot, both order paths, standalone, resize,
# cancel, a drop, the reconciliation, a restart). A test runs that life in a fresh process
# and holds this list to it; the inventory covers every module here that is not DEFERRED.
WORLD_MODULES = (
    'trader', 'trader.common', 'trader.common.contract_sink', 'trader.common.dataclass_cache',
    'trader.common.exceptions', 'trader.common.helpers', 'trader.common.ib_compat', 'trader.common.orders_first',
    'trader.common.listener_helpers', 'trader.common.logging_helper', 'trader.common.reactivex',
    'trader.config', 'trader.container', 'trader.data', 'trader.data.bar_quality',
    'trader.data.currency_totals', 'trader.data.data_access',
    'trader.data.db_backup', 'trader.data.db_timing', 'trader.data.duckdb_store', 'trader.data.event_store',
    'trader.data.execution_journal', 'trader.data.fill_pairing', 'trader.data.lock_retry',
    'trader.data.market_data', 'trader.data.market_session', 'trader.data.order_fees', 'trader.data.position_groups', 'trader.data.currency_day_file',
    'trader.data.proposal_expiry', 'trader.data.proposal_store', 'trader.data.proposal_transitions',
    'trader.data.server_order_journal', 'trader.data.signal_log', 'trader.data.store', 'trader.data.universe', 'trader.listeners',
    'trader.listeners.history_requests', 'trader.listeners.ib_history_worker', 'trader.listeners.ib_informational', 'trader.listeners.ibreactive', 'trader.listeners.price_schedules', 'trader.trading.price_steps',
    'trader.messaging', 'trader.messaging.clientserver', 'trader.messaging.strategy_service_api',
    'trader.messaging.trader_service_api', 'trader.objects', 'trader.strategy', 'trader.strategy.auto_executor',
    'trader.strategy.execution_intents', 'trader.strategy.execution_queue', 'trader.strategy.parameters',
    'trader.strategy.signal_handoff', 'trader.strategy.strategy_runtime', 'trader.trading',
    'trader.trading.approved_order', 'trader.trading.base_amount', 'trader.trading.book',
    'trader.trading.config_findings', 'trader.trading.currency_day', 'trader.trading.direct_order_request', 'trader.trading.emergency_quantity',
    'trader.trading.execution_replay', 'trader.trading.executioner', 'trader.trading.executor_account',
    'trader.trading.exit_class', 'trader.trading.gate_decision',
    'trader.trading.gate_evidence', 'trader.trading.gate_valuation', 'trader.trading.gateway_marker',
    'trader.trading.gateway_recovery', 'trader.trading.ib_farms', 'trader.trading.order_acceptance',
    'trader.trading.order_identity', 'trader.trading.order_lifecycle', 'trader.trading.order_math',
    'trader.trading.order_reference', 'trader.trading.order_split', 'trader.trading.order_status',
    'trader.trading.order_structure', 'trader.trading.order_validator',
    'trader.trading.pair_holding', 'trader.trading.pair_prices', 'trader.trading.pair_rate',
    'trader.trading.portfolio', 'trader.trading.position_picture', 'trader.trading.position_sizing',
    'trader.trading.price_unit_registry', 'trader.trading.price_units',
    'trader.trading.proposal',
    'trader.trading.proposal_authorization', 'trader.trading.proposal_outcome',
    'trader.trading.protective_stop', 'trader.trading.quote_usability', 'trader.trading.reconciliation',
    'trader.trading.reduction_capacity', 'trader.trading.reservation_release', 'trader.trading.resize_plan',
    'trader.trading.risk_gate', 'trader.trading.service_identity', 'trader.trading.signal_codec',
    'trader.trading.signal_decision', 'trader.trading.strategy', 'trader.trading.submission_outcome',
    'trader.trading.trading_filter',
    'trader.trading.trading_runtime',
)

# Imported with the trader and never RUN by it: the strategy service's side. Their clock
# reads are reviewed by the component that puts them in a world (the executor component of
# the design), not here; ``auto_executor`` is already in ``CLOCKED`` for that day.
DEFERRED = (
    'trader.strategy.auto_executor', 'trader.strategy.execution_intents', 'trader.strategy.execution_queue',
    'trader.strategy.parameters', 'trader.strategy.signal_handoff', 'trader.strategy.strategy_runtime',
    # The executor's own pure rules: nothing but ``auto_executor`` imports them (``signal_codec`` is
    # the strategy callback worker's as well, and that is the strategy service's side too).
    'trader.trading.emergency_quantity', 'trader.trading.executor_account', 'trader.trading.order_status',
    'trader.trading.signal_codec', 'trader.trading.signal_decision',
    # Written by the strategy service alone, for `mmr triggers`; no order and no exit reads it.
    'trader.data.signal_log',
)

# A clock read on ANY object (but ``asyncio``, whose sleep is the loop's): ``datetime.now``,
# ``date.today``, ``pd.Timestamp.now``, ``self.ib.sleep``, ``something.monotonic()``.
_CLOCK_ATTRIBUTES = frozenset({
    'now', 'utcnow', 'today', 'monotonic', 'monotonic_ns', 'perf_counter', 'perf_counter_ns', 'time_ns', 'sleep',
    'clock_gettime', 'clock_gettime_ns'})

# What the world's clock answers ITSELF, read off the class so that the two cannot drift.
# ``VirtualClock.__getattr__`` hands everything else to the real ``time`` module: in a
# module whose ``time`` is replaced, ``time.localtime()`` is still the real clock.
WORLD_CLOCK = frozenset(name for name, member in vars(VirtualClock).items()
                        if callable(member) and not name.startswith('_'))

# The attributes of the ``time`` module that read no clock. Every other one is taken for a
# clock read (``localtime``, ``gmtime``, ``ctime``, ``asctime`` and ``strftime`` read it when
# they are given no time; ``clock_gettime``, ``process_time``, ``thread_time`` always do), and
# so is one this list has never heard of.
_READS_NO_CLOCK = frozenset({
    'struct_time', 'mktime', 'strptime', 'timezone', 'altzone', 'daylight', 'tzname', 'tzset', 'get_clock_info',
    'clock_getres'})


def _reads_no_clock(attribute: str) -> bool:
    return attribute in _READS_NO_CLOCK or attribute.startswith('CLOCK_')       # CLOCK_MONOTONIC ...: constants


_FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)


def _binds(scope) -> set:
    """The names a function (or the body of a class) binds for itself: parameters, imports,
    assignments, the targets of ``for`` / ``with`` / ``except``, nested ``def`` and ``class``
    statements. Nested functions and class bodies are scopes of their own and are not
    looked into. (A name bound by a comprehension counts for the whole function: more is
    then taken for local than is, which errs towards reporting.)"""
    names: set = set()
    arguments = getattr(scope, 'args', None)
    if isinstance(arguments, ast.arguments):
        names.update(argument.arg for argument in (
            *arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs, arguments.vararg, arguments.kwarg)
            if argument is not None)
    pending = list(scope.body) if isinstance(scope.body, list) else [scope.body]    # a lambda's body: one expression
    while pending:
        node = pending.pop()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(node.name)
            continue
        if isinstance(node, ast.Lambda):
            continue
        if isinstance(node, ast.Import):
            names.update(alias.asname or alias.name.partition('.')[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.update(alias.asname or alias.name for alias in node.names)
        elif isinstance(node, ast.Name) and isinstance(node.ctx, (ast.Store, ast.Del)):
            names.add(node.id)
        elif isinstance(node, (ast.ExceptHandler, ast.MatchAs, ast.MatchStar)) and node.name:
            names.add(node.name)
        elif isinstance(node, ast.MatchMapping) and node.rest:
            names.add(node.rest)
        pending.extend(ast.iter_child_nodes(node))
    return names


def _fetches_the_time_module(node) -> bool:
    """``__import__('time')``, ``import_module('time')`` (by its own name, or as an attribute
    of anything), ``sys.modules['time']``, ``sys.modules.get('time')``: the time module,
    fetched without an ``import`` statement."""
    def names_time(value) -> bool:
        return isinstance(value, ast.Constant) and value.value == 'time'
    if isinstance(node, ast.Call) and node.args and names_time(node.args[0]):
        function = node.func
        if isinstance(function, ast.Name):
            return function.id in ('__import__', 'import_module')
        return isinstance(function, ast.Attribute) and (
            function.attr == 'import_module'
            or (function.attr in ('get', 'pop', '__getitem__') and ast.unparse(function.value) == 'sys.modules'))
    return isinstance(node, ast.Subscript) and ast.unparse(node.value) == 'sys.modules' and names_time(node.slice)


def clock_reads(source: str) -> tuple:
    """Every place a module's source reads a clock.

    Returns ``(reads, time_names, bare)``. ``reads`` is ``{function: {'time': n, 'other': m}}``:

    ``time``    reads that a replacement of the module's name ``time`` REACHES: spelt
                ``time.<something>``, looking ``time`` up in the module's own namespace
                at the moment they run, for a ``<something>`` the world's clock answers
                itself (``WORLD_CLOCK``).
    ``other``   every other clock read: ``datetime.now``, ``date.today``, ``pd.Timestamp.now``,
                a ``sleep`` or a ``monotonic`` on anything; and every read of the ``time``
                module that such a replacement does NOT reach:

                * in a scope that binds ``time`` itself (a function-local ``import time``,
                  a parameter or a variable of that name), or in one nested in it;
                * evaluated when the module is IMPORTED: the top level, the body of a
                  class, a decorator, a default argument (``def f(clock=time.monotonic)``).
                  What is bound there is the real clock, for good;
                * through another name for the module (``import time as t``), through a
                  function imported from it (``from time import sleep``), or the module
                  fetched some other way (``__import__('time')``, ``sys.modules['time']``);
                * the module ITSELF, taken by its bare name (``_wall = time``,
                  ``def f(clock=time)``, ``getattr(time, 'time')``, ``{'wall': time}``):
                  counted once, where it is taken, because what is read through the
                  other name afterwards cannot be followed;
                * an attribute the world's clock does not answer (``time.localtime()``,
                  ``time.strftime(...)``, ``time.clock_gettime(...)``): the replaced
                  name hands it to the real module. Everything of the module counts
                  but what is known to read no clock (``time.mktime``, ``time.CLOCK_...``).

    ``time_names`` are the names the module binds to the ``time`` module anywhere, and
    ``bare`` the functions it imports FROM it by name.

    A read is counted against the function whose definition it is written in: a default
    argument or a decorator against the function it belongs to, a lambda's against the
    function around it, the top level against ``<module>``.

    What the event loop times is left out: ``asyncio.sleep`` and ``<loop>.time()`` are the
    world's clock whoever calls them. A method that happens to be called ``time`` on
    something else (``datetime.time()``) is not a clock read and is not counted."""
    reads, time_names, bare, _unreached = _scan_clocks(source)
    return reads, time_names, bare


def unreached_time_reads(source: str) -> dict:
    """``{function: n}``: the reads of the ``time`` module that a replacement of the module's
    name ``time`` does NOT reach (the second half of ``other`` in ``clock_reads``). Empty
    for a module in which every read of ``time`` is the world's once the name is replaced:
    what a module of ``CLOCKED`` is held to."""
    return _scan_clocks(source)[3]


def _scan_clocks(source: str) -> tuple:
    tree = ast.parse(source)
    time_names, bare = set(), set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            time_names.update(alias.asname or alias.name for alias in node.names if alias.name == 'time')
        elif isinstance(node, ast.ImportFrom) and node.module == 'time':
            for alias in node.names:
                if alias.name == '*':               # everything the module offers, each under its own name
                    bare.update(name for name in dir(_real_time) if not name.startswith('_'))
                else:
                    bare.add(alias.asname or alias.name)
    watched = time_names | bare
    reads: dict = {}
    unreached: dict = {}

    def visit(node, scope: tuple, at_import: bool, closed: frozenset, here: frozenset) -> None:
        """``at_import``: ``node`` is evaluated when the module is imported. ``closed``: the
        watched names an enclosing FUNCTION binds for itself (what is nested in it sees
        them). ``here``: the ones bound by the class body ``node`` stands directly in (the
        body itself sees them; its methods do not)."""
        if isinstance(node, _FUNCTIONS):
            inner = scope if isinstance(node, ast.Lambda) else scope + (node.name,)
            arguments = node.args
            # Evaluated where the function is DEFINED, in the scope around it ...
            defined = [*getattr(node, 'decorator_list', ()), *arguments.defaults,
                       *(default for default in arguments.kw_defaults if default is not None),
                       *(argument.annotation for argument in (
                           *arguments.posonlyargs, *arguments.args, *arguments.kwonlyargs, arguments.vararg,
                           arguments.kwarg) if argument is not None and argument.annotation is not None),
                       *([node.returns] if getattr(node, 'returns', None) is not None else ()),
                       *getattr(node, 'type_params', ())]
            for part in defined:
                visit(part, inner, at_import, closed, here)
            # ... and its body when it is CALLED, in a scope of its own.
            own = closed | frozenset(_binds(node) & watched)
            for part in (node.body if isinstance(node.body, list) else [node.body]):
                visit(part, inner, False, own, frozenset())
            return
        if isinstance(node, ast.ClassDef):
            inner = scope + (node.name,)
            for part in (*node.decorator_list, *node.bases, *node.keywords, *getattr(node, 'type_params', ())):
                visit(part, inner, at_import, closed, here)
            own = frozenset(_binds(node) & watched)
            for part in node.body:                  # a class body runs where its ``class`` statement runs
                visit(part, inner, at_import, closed, own)
            return
        which, of_time, through = None, False, None
        if isinstance(node, ast.Attribute):
            base = ast.unparse(node.value)
            if base in time_names:
                through = node.value                # the name is the base of this attribute: not a bare load
                if node.attr in WORLD_CLOCK:
                    reached = base == 'time' and not at_import and base not in closed and base not in here
                    which, of_time = ('time' if reached else 'other'), True
                elif not _reads_no_clock(node.attr):
                    which, of_time = 'other', True  # the real module's, whatever the name is bound to
            elif node.attr in _CLOCK_ATTRIBUTES and base != 'asyncio':
                which = 'other'
        elif isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load) and (
                node.id in bare or node.id in time_names):
            # A function imported from the module; or the module itself, handed on under its bare name.
            which, of_time = 'other', True
        elif _fetches_the_time_module(node):
            which, of_time = 'other', True
        if which is not None:
            function = '.'.join(scope) or '<module>'
            reads.setdefault(function, {'time': 0, 'other': 0})[which] += 1
            if of_time and which == 'other':
                unreached[function] = unreached.get(function, 0) + 1
        for child in ast.iter_child_nodes(node):
            if child is not through:
                visit(child, scope, at_import, closed, here)

    visit(tree, (), True, frozenset(), frozenset())
    return reads, time_names, bare, unreached


def unreviewed_clock_reads(module_name: str, source: str) -> dict:
    """``{function: (reads found, reads reviewed)}`` wherever the two differ: a clock read
    that is on no list, or a list entry for a read that is gone. Empty when the module is
    as reviewed.

    In a module of ``CLOCKED`` the reads that the replacement of its ``time`` reaches are
    the world's and are not counted. Every other read is, those spelt ``time.<something>``
    included: a function-local ``import time``, a default argument, a module-level alias,
    the module handed on by its bare name, an attribute the world's clock does not answer
    (see ``clock_reads``)."""
    reads, _time_names, _bare = clock_reads(source)
    virtual = module_name in {module.__name__ for module in CLOCKED}
    found = {function: counts['other'] + (0 if virtual else counts['time']) for function, counts in reads.items()}
    reviewed = {function: entry[0] for function, entry in CLOCK_READS.get(module_name, {}).items()}
    return {function: (found.get(function, 0), reviewed.get(function, 0))
            for function in sorted(set(found) | set(reviewed)) if found.get(function, 0) != reviewed.get(function, 0)}
