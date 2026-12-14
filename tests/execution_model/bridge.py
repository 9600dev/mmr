"""The SDK bridge: production's own ``trader.sdk.MMR``, run as its caller runs it.

Two things an operator does are not requests to the service. They are PROGRAMS, run in the
caller's own process, that make several requests and decide between them:

    ``mmr to-market N``   ``MMR.to_market``: read the trades, ask whether the order may be
                          replaced at all, cancel it, WAIT for the broker to confirm the
                          cancel (a poll every 0.2 s against a 5 s deadline), and only then
                          place what is left of it at the market
    ``mmr approve N``     ``MMR.approve``: read the proposal row, refuse one that has expired,
                          claim it (PENDING -> APPROVED, a compare-and-swap on the row),
                          resolve its contract, send the order naming the row, and record
                          what came of it

Every other symbol of the model is one request, handed to the service by ``World.request``.
These two are run HERE: the real method of the real class, on the driver thread, between
runs of the loop, as the CLI runs it between replies. What stands under it:

    its requests      ``Requests`` stands where the SDK's ``RPCClient`` stands. Every call the
                      SDK makes is one request to the world's service (``World.exchange``):
                      the arguments are packed by production's ``pack``, dispatched by
                      production's RPC server (unpacked there by ``unpack``, and so by the
                      restricted unpickler), and the reply is packed there and unpacked here
                      the same way. What the SDK is handed is what production's client
                      would hand it: the result converted to the type it asked for, or the
                      exception the client raises for an error reply
    its clock         ``SdkClock`` (a ``CallerClock``): while the SDK's method runs, the
                      ``time.sleep`` / ``time.monotonic`` / ``time.time`` of the real module
                      are the CALLER's. A sleep of the SDK's is that much time passing in the
                      world (and costs none); its deadline is read on the world's clock. For
                      everybody else they are what they were: the loop, the service inside
                      it, every other thread, and the world itself while it serves a request
                      of the SDK's or lets its time pass (its flush waits for real threads,
                      in real time). No production timeout is changed: the SDK waits its own
                      five seconds, a fifth of a second at a time
    its proposals     production's ``ProposalStore``, on the database the caller's
                      configuration names. By default that is the service's own file, as on
                      a host where both read one trader.yaml; it can be ANOTHER file (the
                      caller's own database, which the service never sees, and whose rows
                      are numbered apart from the service's: the service looks a proposal
                      up by its number, and a row it does not have must not be taken for
                      another proposal's that happens to carry it)
    its configuration stated, not loaded: the three keys the two methods read of trader.yaml
                      (``duckdb_path``, ``proposal_ttl_hours``, ``require_proposal_approval``),
                      each the value the world's service was constructed with. The SDK object
                      is made without ``MMR.__init__`` (which is the DI container, the
                      developer's environment and a ZMQ socket) and is given every attribute
                      ``__init__`` and ``connect()`` would have given it; a test holds the
                      two lists to each other. As for the Trader of a World, whose
                      constructor arguments are stated: the container's own resolution has
                      its own tests
    one id            a conversion states no intent id (``to_market`` takes none), so
                      production makes one up for its replacement: ``expressive:<uuid4>``,
                      the ONE thing on this path that is drawn at random. It is on the wire
                      (the order's reference) and so in every digest. While a bridge exists
                      the name ``uuid`` in ``trading_runtime`` counts instead of drawing: the
                      ids are as unique as before, and the same in every run. So the id
                      is the HARNESS's to supply here too, as every intent id is, only
                      through another door: ``Bridge.next_intent()`` says which id the next
                      request that states none will be made under, and whoever has a
                      conversion judged states it (the durable record of the replacement
                      is the journal's row under that id, and every order the conversion
                      sends has to carry it)

``BRIDGED`` declares all of it, as ``runtime.REPLACED`` declares what a World replaces.

NOTHING THE SERVICE DID NOT ANSWER IS THE SDK'S TO SWALLOW. The SDK catches broadly around
its requests (``except Exception`` in five places on these two paths), as it should: to a
caller in another process a timeout is one more failure to report. In a world that would
bury what the harness is there to see: a request that hung past the world's bound, one the
server sent no reply to, a reply that could not be unpacked, a failure of the harness
itself. So whatever ``World.exchange`` RAISES is kept. The SDK is handed what production's
client would have raised in its place (for a request that was on its way, a ``TimeoutError``:
its client cannot tell a reply it could not read from one that never came; for one that
never left, because it could not be packed, the error as it is), makes of it what it makes,
and when its method returns or raises, the first such failure is raised in its place. The
caller of ``Bridge.call`` never mistakes a call the service left unanswered for one it
answered; the judge calls it what it is (I11). An ERROR REPLY is not that: it is the
service's answer, and the SDK's to handle, as in production.

A METHOD OF THE SDK IS BOUNDED, as every caller request of a world is. A request is bounded
by the world (``World.CALL_LIMIT``); but these two are PROGRAMS, and a program that makes a
bounded request again and again, or sleeps between two looks for ever, is bounded by
nothing. So ``Bridge.limit`` is the virtual time ONE method may run (by default what the
world gives one request), counted from the moment it is called, its sleeps and its
requests together:

    past the bound    the method is HUNG. It is ended where it stands (a sleep is cut short
                      at the bound; a request is not made at all; an answer that arrives
                      after the bound is no answer) and ``CallHung`` is raised in its place,
                      which the judge calls what it is (I11). It is ended from inside,
                      with an exception no ``except Exception`` of the SDK's can catch: a
                      loop that swallows what its requests raise cannot keep itself going
    a clock that      a program that asks again and again, or reads its clock again and
    stands still      again, WITHOUT LETTING TIME PASS never reaches a deadline here: a
                      request the service answers at once takes no time in a world, where
                      in production it takes some. That is the model's limit and not a
                      verdict: past ``SPIN_LIMIT`` requests, or ``READ_LIMIT`` reads of the
                      clock, at one instant of the world the method is ended and
                      ``Livelock`` is raised, a fault of the harness with a name
    a sleep that is   the caller's clock turns a sleep on the driver thread into the world's
    not the SDK's     time. The sleeps that are the SDK's own are a reviewed list, held to
                      the source (``SDK_SLEEPS``: one, of a fifth of a second). Any other
                      while a method of the SDK runs is somebody else waiting (a store that
                      backs off from a lock sleeps a random while): let pass, it would move
                      the world's clock by it. It is not begun, and the method is ended:
                      a ``BridgeError``

None of them is ever a pytest timeout. (What is left for one: a method that neither
sleeps, nor asks, nor reads its clock, and never returns. Nothing it calls is the bridge's,
so nothing of the bridge's can end it.)

A FAULT OF THE BRIDGE IS NEVER A VERDICT. What the bridge itself cannot do (a proposal row
that cannot be written, a method it does not run, a caller that is not the caller) is a
``BridgeError``, which is a ``WorldError``: the judge never takes one for the answer of a
call, wherever in a judged action it is raised.

THE CLIENT'S OWN DEADLINE IS NOT MODELLED, AND A REQUEST THAT MET IT IS REFUSED. Production's
client gives a request ``timeout`` seconds (thirty for the SDK; a request can state its
own) and then raises a ``TimeoutError`` WITH THE HANDLER STILL AT WORK on the service. That
changes what the SDK DOES, and not only how long it waits: ``approve`` leaves its row
APPROVED and answers that the outcome is unknown; ``to_market``, where it is a look at the
trades that timed out, answers that the outcome of its cancel could not be read and places
nothing, and where it is the cancel or the replacement, raises the timeout. And what the
service goes on to do reaches the broker after its caller has been answered, which the step
protocol has no place for (one request at a time: what a call sets off at the service ends
with the call). Here a request is run to its answer, bounded as every request of a world is
(``World.CALL_LIMIT``). The two differ in exactly one case, a request the service answers
AT OR AFTER the client's deadline in the world's time, and there a bridge does not pretend:
the answer is not handed to the SDK (it would never have seen it), the method that was
running is ended, and a ``BridgeError`` is raised. Whoever brings such a request into a
sequence has to model the deadline first.
    That case is in no sequence of the catalogue as it stands: every scenario that has a
symbol of the SDK's is its record with the refusal in place. And measured by itself,
2026-12-12, on the unmodified code: every caller action that goes through the SDK, in each
of the 28 environments of tier 2, from each of its 8 starts, as the first action and after
each of four other requests (an exit at a limit, a stop, an entry at a limit with its stop,
a sell at a limit): 7,100 actions and 22,160 requests, of which the longest takes 15.1 s of
the world's time (the broker sends no quote, and production waits its snapshot out) and
none takes thirty. Where the broker answers no positions or no open-orders request, the
SDK's requests take a fifth of a second at the most: nothing on these two paths waits for
either read.

What else a bridge does not model: the real time a request takes (above); two callers at
once; a caller that dies between two of its requests; the CLI around the SDK (argument
parsing, the role gate, the proxy into a container); ``MMR.connect()`` and the container
(above).

WHAT IT REACHES OF THE SDK is a reviewed list (``RUNS``: the two methods, and what they
call of their own class), and the clock reads of exactly those are on a reviewed list too
(``SDK_CLOCK_READS``), held to the source by a test. A method that is not on the list is
refused by name: whoever adds one reviews its clocks.
    ``MMR.close_position`` (``mmr close``) is such a method. The design lists the SDK's
``close`` among what is real (its section 3) and gives this component the two programs
above (the row of its build plan); ``close`` is not run here, and is refused by name like
any other. Since 2026-12-09 it hands every holding a strategy attributes to itself to that
strategy's executor, through the strategy service (``list_strategy_holdings``,
``close_strategy_holding``), and sends directly only what no strategy owns: so it needs
the executor on the world, which is the component that adds the AutoExecutor (the design's
C17). That component adds it to ``RUNS``, with the review of what it reaches and of its
clocks that ``RUNS`` asks of whoever adds a method.

Its tests are ``tests/test_execution_model_bridge.py``.
"""
from __future__ import annotations

import ast
import contextlib
import dataclasses
import datetime as dt
import inspect
import math
import textwrap
import uuid as _uuid
from pathlib import Path
from typing import Any, Iterator, Mapping, Optional

# FIRST, before anything of ``trader`` is imported (it sets MMR_LOG_DIR and MMR_PYTEST).
from . import runtime as fakes                                   # isort: skip

import trader.sdk as sdk_module                                  # noqa: E402
from trader.data.proposal_store import ProposalStore             # noqa: E402
from trader.messaging.clientserver import _convert_return_type, pack    # noqa: E402
from trader.sdk import MMR                                       # noqa: E402
from trader.trading import trading_runtime                       # noqa: E402
from trader.trading.proposal import ExecutionSpec, TradeProposal  # noqa: E402

from .vloop import CallerClock, CallHung, Livelock               # noqa: E402
from .world import NO_ZMQ, World, WorldError                     # noqa: E402

__all__ = [
    'BRIDGED', 'Bounds', 'Bridge', 'BridgeError', 'CountedIds', 'Proposed', 'ROWS', 'RUNS', 'Requests',
    'SDK_CLOCK_READS', 'SDK_SLEEPS', 'SdkClock', 'Stated', 'catches_everything', 'made_up_intent',
    'reached_of_the_sdk', 'sleeps_of_the_sdk',
]


class BridgeError(WorldError):
    """The bridge was asked for something it does not do, or could not do what it is there to
    do. A fault in the harness, never a verdict: it is a ``WorldError``, which the judge never
    takes for the answer of a call, wherever in a judged action it is raised."""


class _Ended(BaseException):
    """Raised INSIDE a method of the SDK, to end it: the bridge does not let it go on (it has
    run past its bound in virtual time, it keeps asking while the world's clock stands still,
    or a sleep on its clock is not its own). Not an ``Exception``, so that no ``except
    Exception`` of the SDK's keeps the method going; why it was ended is on the bridge's
    record, and is what ``Bridge.call`` raises. It never leaves ``Bridge.call``."""


# ---------------------------------------------------------------------------
# The declaration: everything a bridge puts in place of something of production's
# ---------------------------------------------------------------------------

TIME = 'time'                       # the real module: three of its functions, for the length of an SDK call
BRIDGED = (
    fakes.Replaced('trader.sdk.MMR', '__init__', 'the bridge: an SDK object with every attribute stated', 'row 5',
                   'The DI container (its YAML and environment resolution), and connect(): a real one opens a ZMQ '
                   'socket. The two methods a bridge runs read three keys of the configuration, which are stated '
                   'from what the service was constructed with.'),
    fakes.Replaced('trader.sdk.MMR', '_client', 'Requests', 'row 4',
                   'The socket, so transport faults and what the client does at its own deadline (thirty seconds a '
                   'request in production, and then a TimeoutError with the service still at work: here a request is '
                   'run to its answer, and one that is answered at or after that deadline is refused by name and not '
                   'handed over). The codec both ways, the conversion of a result and the exception raised for an '
                   'error reply are production\'s own.'),
    fakes.Replaced('trader.trading.trading_runtime', 'uuid', 'CountedIds', 'tap',
                   'Nothing of what an id is for: the intent id production makes up for a request that states '
                   'none is still unique in its world. It is no longer random, so a run can be told again.'),
    *(fakes.Replaced(TIME, name, 'SdkClock, while a method of the SDK runs', 'row 3',
                     'Only waiting, and only the SDK\'s: its sleep is time passing in the world, its deadline is '
                     'read on the world\'s clock. Everybody else is handed the real function.')
      for name in CallerClock.PATCHED),
)

# The methods of the SDK a bridge runs. Anything else is refused by name.
RUNS = ('to_market', 'approve')

CALLERS = "the caller's"            # read on the SDK's own clock, which a bridge makes the world's
CALENDAR = fakes.CALENDAR

# Every clock read in what a bridge reaches of ``trader/sdk.py`` (``reached_of_the_sdk``):
# {function: (how many reads, whose clock, why)}. A test holds it to the source.
SDK_CLOCK_READS = {
    'MMR.to_market': (3, CALLERS, 'the deadline of its wait for the cancel (two reads of time.monotonic) and the '
                                  'fifth of a second it sleeps between two looks at the trades. A function-local '
                                  '`import time`: the real module, whose three functions are the caller\'s while '
                                  'the method runs'),
    'MMR.approve': (1, CALENDAR, 'the age of a proposal against its time to live, on the real clock the row was '
                                 'stamped on. An expired row is one whose created_at is old'),
}


# Every SLEEP in what a bridge reaches of ``trader/sdk.py``: {function: (seconds, ...)}. A test holds it to the
# source. These, and no others, are the caller's: a sleep of any other length on the driver thread while a
# method of the SDK runs is somebody else waiting (a store that backs off from a lock sleeps a RANDOM while), and
# to let it pass as the world's time would move the world's clock by it. It is refused (``Bounds.sleeping``).
SDK_SLEEPS = {'MMR.to_market': (0.2,)}


def _functions_of_the_sdk(source: Optional[str]) -> tuple:
    """(the functions of the module, the methods of ``MMR``): name -> its node in the syntax tree."""
    tree = ast.parse(Path(sdk_module.__file__).read_text() if source is None else source)
    functions = {node.name: node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
    (owner,) = [node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == 'MMR']
    methods = {node.name: node for node in owner.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
    return functions, methods


def reached_of_the_sdk(source: Optional[str] = None) -> tuple:
    """The functions of ``trader/sdk.py`` that the methods of ``RUNS`` can reach, by name
    ('MMR.to_market', '_utc_now'), in the order they are found: each method, what it calls
    of its own class (``self.<name>``, ``cls.<name>``, ``MMR.<name>``, properties included)
    and the module's own functions it names, and so on from those. Read off the syntax
    tree: what a method reaches through another OBJECT is that object's module's affair."""
    return tuple(name for name, _node in _reached(source))


def _reached(source: Optional[str]) -> list:
    """[(name, node)] of what ``reached_of_the_sdk`` names."""
    functions, methods = _functions_of_the_sdk(source)
    missing = [name for name in RUNS if name not in methods]
    if missing:
        raise BridgeError(f'the SDK has no method {missing}: RUNS names what a bridge runs of it')
    reached, pending = {}, [f'MMR.{name}' for name in RUNS]
    while pending:
        name = pending.pop(0)
        if name in reached:
            continue
        node = reached[name] = methods[name[4:]] if name.startswith('MMR.') else functions[name]
        for inner in ast.walk(node):
            if isinstance(inner, ast.Attribute) and isinstance(inner.value, ast.Name) \
                    and inner.value.id in ('self', 'cls', 'MMR') and inner.attr in methods:
                pending.append(f'MMR.{inner.attr}')
            elif isinstance(inner, ast.Name) and inner.id in functions:
                pending.append(inner.id)
    return list(reached.items())


def sleeps_of_the_sdk(source: Optional[str] = None) -> dict:
    """{function: (seconds, ...)}: every sleep in what a bridge reaches of ``trader/sdk.py`` (a
    call of anything called ``sleep``), by the length it asks for; None for a length that is
    not written out as a number. What ``SDK_SLEEPS`` is held to."""
    found = {}
    for name, node in _reached(source):
        lengths = []
        for inner in ast.walk(node):
            called = inner.func if isinstance(inner, ast.Call) else None
            if getattr(called, 'attr', getattr(called, 'id', None)) != 'sleep':
                continue
            length = inner.args[0] if len(inner.args) == 1 and not inner.keywords else None
            written = isinstance(length, ast.Constant) and type(length.value) in (int, float)
            lengths.append(float(length.value) if written else None)
        if lengths:
            found[name] = tuple(lengths)
    return found


def catches_everything(source: Optional[str] = None) -> dict:
    """{function: handlers}: in what a bridge reaches of ``trader/sdk.py``, the handlers that catch
    EVERYTHING (a bare ``except:``, an ``except BaseException``). There are none, and a test
    holds that: a method that is past its bound is ended from inside by an exception that is
    no ``Exception`` (``_Ended``), and such a handler is the one thing that could keep it going."""
    def everything(handler: ast.ExceptHandler) -> bool:
        caught = handler.type.elts if isinstance(handler.type, ast.Tuple) else [handler.type]
        return any(each is None or getattr(each, 'id', getattr(each, 'attr', '')) == 'BaseException'
                   for each in caught)
    found = {}
    for name, node in _reached(source):
        handlers = sum(1 for inner in ast.walk(node) if isinstance(inner, ast.ExceptHandler) and everything(inner))
        if handlers:
            found[name] = handlers
    return found


# ---------------------------------------------------------------------------
# What stands where the SDK's RPC client stands
# ---------------------------------------------------------------------------

class _Request:
    """``client.rpc(return_type).method``: callable. As production's ``_SyncMethodCall``."""

    def __init__(self, bridge: 'Bridge', return_type: Any, names: tuple = (), deadline: Optional[float] = None):
        self._bridge, self._return_type, self._names, self._deadline = bridge, return_type, names, deadline

    def __getattr__(self, name: str) -> '_Request':
        if name.startswith('__'):
            raise AttributeError(name)
        return _Request(self._bridge, self._return_type, self._names + (name,), self._deadline)

    def __call__(self, *args, **kwargs):
        if not self._names:
            raise ValueError('RPC method name is empty')            # (the words of production's client)
        # A dotted name is sent as it is, and refused where production refuses it: by the server.
        result = self._bridge._ask('.'.join(self._names), args, kwargs, self._deadline)
        if self._return_type and result is not None:
            result = _convert_return_type(result, self._return_type)
        return result


class Requests:
    """Stands where ``trader.sdk``'s ``RPCClient`` stands: the SDK's client of the trader service.

    ``rpc(return_type).method(*args, **kwargs)`` is one request to the world's service and
    its reply, through the codec both ways. It offers what the SDK uses of the real
    client (``is_setup``, ``rpc``, ``arpc``, ``wait_ready``, ``close``). A timeout is
    checked as the real client checks it and is the request's DEADLINE, as it is the real
    client's (its own, or the client's thirty seconds); what the real client does when a
    deadline passes is not modelled, and a request that was answered after its deadline is
    refused and not handed over (the module docstring, THE CLIENT'S OWN DEADLINE)."""

    def __init__(self, bridge: 'Bridge'):
        self._bridge = bridge
        self.is_setup = True
        self.timeout = bridge.timeout

    def rpc(self, return_type: Any = None, *, timeout: Optional[float] = None) -> _Request:
        if timeout is not None and (not math.isfinite(timeout) or timeout <= 0):
            raise ValueError('RPC timeout must be finite and positive')
        if not self.is_setup:
            raise ConnectionError('not connected')
        return _Request(self._bridge, return_type, deadline=self.timeout if timeout is None else timeout)

    def arpc(self, return_type: Any = None) -> _Request:
        return self.rpc(return_type)

    def wait_ready(self, timeout: float = 2.0) -> bool:
        return self.is_setup and self._bridge.world.trader is not None

    def close(self) -> None:
        self.is_setup = False


# ---------------------------------------------------------------------------
# The SDK's clock
# ---------------------------------------------------------------------------

class SdkClock(CallerClock):
    """The clock of the SDK while one of its methods runs (``CallerClock.patched``).

    The caller is the SDK's own code: on the driver thread, between runs of the loop, and
    NOT while the world is at work on its behalf. Serving a request and letting time pass
    both end with the world's flush of the lifecycle tracker, which polls real threads
    with real sleeps against a real deadline on the driver thread; taken for the caller's,
    those sleeps would move the world's clock by as many five-millisecond steps as the
    machine happened to need. So the bridge says when the world is at work (``at_work``),
    and for that long nobody is the caller.

    A sleep of the caller's is a STEP OF THE WORLD (``World.advance``): that much virtual
    time passes, everything due meanwhile happens, and the tracker is flushed before the
    SDK looks at anything again. ``slept`` keeps every one of them, in seconds. None of it
    reaches the real ``time.sleep``: the only real sleeps on the driver thread while a method
    of the SDK runs are the world's own, while it is at work.

    ``bounds``: what the method that is running may use of the world (``Bounds``), set by
    the bridge for the length of one call. A sleep that would take the method past its
    bound is cut short AT the bound, and the method is ended there; a sleep that is none of
    the SDK's own is not begun; and a read of the clock is counted against a clock that
    stands still."""

    def __init__(self, world: World):
        super().__init__(world.loop)
        self._world = world
        self._working = 0
        self.slept: list = []
        self.bounds: Optional['Bounds'] = None

    def is_caller(self) -> bool:
        return not self._working and super().is_caller()

    @contextlib.contextmanager
    def at_work(self) -> Iterator[None]:
        """The world is at work for the caller: until it is done, nobody is the caller."""
        self._working += 1
        try:
            yield
        finally:
            self._working -= 1

    def sleep(self, seconds: float) -> None:
        if not self.is_caller():
            self._real['sleep'](seconds)
            return
        if seconds < 0:
            raise ValueError('sleep length must be non-negative')
        bounds, hung = self.bounds, None
        if bounds is not None:
            seconds, hung = bounds.sleeping(seconds)
        if hung is None or seconds > 0:
            self.slept.append(float(seconds))
            with self.at_work():
                self._world.advance(seconds)
        if hung is not None:
            bounds.end(hung)

    def monotonic(self) -> float:
        self._read()
        return super().monotonic()

    def time(self) -> float:
        self._read()
        return super().time()

    def _read(self) -> None:
        if self.bounds is not None and self.is_caller():
            self.bounds.reading()


# ---------------------------------------------------------------------------
# What one method of the SDK may use of the world
# ---------------------------------------------------------------------------

class Bounds:
    """What ONE method of the SDK may use of the world before the bridge ends it (the module
    docstring, A METHOD OF THE SDK IS BOUNDED). Made when the method is called.

        limit     virtual seconds it may run, from that moment: its sleeps and its requests
                  together. AT the bound it may still answer (an answer that lands at the
                  bound is an answer, as for a request of the world's); it may not wait or
                  ask its way PAST it. To the nanosecond, as the harness reads every instant:
                  a method whose sleeps add up to its bound has not passed it by the last
                  bit of a sum of floats
        sleeps    the lengths of the sleeps that are the SDK's own (``SDK_SLEEPS``). A sleep
                  of any other length on the caller's clock is not the SDK waiting for the
                  world, and is not let pass as the world's time: a fault of the harness
        spins     requests it may make at ONE instant of the world
        reads     reads of its clock it may make at one instant

    ``end(error)`` is the bridge's: it puts the error on record and ends the method from
    inside. Every method here that finds a bound passed calls it, but for a sleep that is
    cut short at the bound: ``sleeping`` hands that error back, and the world is taken to
    the bound first."""

    def __init__(self, loop, limit: float, method: str, end, *, sleeps, spins: int, reads: int):
        self.limit, self.method, self.end = float(limit), method, end
        self._loop, self._sleeps, self._spins, self._reads = loop, frozenset(sleeps), spins, reads
        self.began = self._instant = loop.time()
        self._asked = self._read = 0

    def elapsed(self) -> float:
        """Virtual seconds since the method was called."""
        return round(self._loop.time() - self.began, 9)

    def hung(self, waiting_at: str = '') -> CallHung:
        return CallHung(self.limit, (waiting_at,) if waiting_at else (), what=f"the SDK's {self.method}")

    def overdue(self) -> Optional[CallHung]:
        """Has the method run past its bound? (Asked when it returns: an answer that arrives
        after the bound is no answer.)"""
        return self.hung() if self.elapsed() > self.limit else None

    def _at_this_instant(self) -> None:
        now = self._loop.time()
        if now != self._instant:                        # the clock has moved: what stood still is over
            self._instant, self._asked, self._read = now, 0, 0

    def asking(self, request: str) -> None:
        """Before a request is made: past its bound the method makes none, and no more than
        ``spins`` of them while the world's clock stands still."""
        if self.elapsed() > self.limit:
            self.end(self.hung(f'its request {request}'))
        self._at_this_instant()
        self._asked += 1
        if self._asked > self._spins:
            self.end(Livelock(
                f"the SDK's {self.method} has made {self._asked} requests ({request}, last) without the world's "
                f"clock moving. A request the service answers at once takes no time in a world, so a program "
                f"that waits by asking again never reaches its deadline here: the model's limit, and no verdict"))

    def sleeping(self, seconds: float) -> tuple:
        """(the seconds of a sleep that may pass, what ends the method once they have: None if
        it goes on). A sleep that would end past the bound ends AT it. A sleep that is none
        of the SDK's own is not begun."""
        if seconds not in self._sleeps:
            self.end(BridgeError(
                f"a sleep of {seconds!r}s on the caller's clock, while the SDK's {self.method} ran, is none of "
                f"the SDK's own ({sorted(self._sleeps)}: SDK_SLEEPS). Somebody else on the driver thread is "
                f"waiting, and to let it pass would move the world's clock by it"))
        left = round(self.limit - self.elapsed(), 9)
        if seconds > left:
            return max(left, 0.0), self.hung(f'time.sleep({seconds:g})')
        return seconds, None

    def reading(self) -> None:
        """A read of the caller's clock: time does not pass by being looked at."""
        self._at_this_instant()
        self._read += 1
        if self._read > self._reads:
            self.end(Livelock(
                f"the SDK's {self.method} has read its clock {self._read} times without the world's clock "
                f"moving: a wait that neither sleeps nor asks never ends here"))


# ---------------------------------------------------------------------------
# The one id production draws at random
# ---------------------------------------------------------------------------

class CountedIds:
    """Stands where the name ``uuid`` stands in ``trading_runtime``: ``uuid4()`` counts.

    The first id of a world is ``UUID(int=1)``, the next ``UUID(int=2)``: real ``UUID``
    objects, unique for the life of the world (a process that is restarted goes on
    counting), and the same in every run. Everything else of the module is the real one's."""

    def __init__(self) -> None:
        self.drawn = 0

    def uuid4(self) -> _uuid.UUID:
        self.drawn += 1
        return _uuid.UUID(int=self.drawn)

    def __getattr__(self, name: str):
        return getattr(_uuid, name)


def made_up_intent(number: int, operation: str = 'expressive') -> str:
    """The intent id production makes up for the ``number``-th request of a world (from 1)
    that states none, while a bridge counts the draws: ``<operation>:<the hex of the id>``,
    as ``Trader._run_order_intent`` composes it. ``expressive`` is the operation of the one
    such request the SDK makes: the replacement of a conversion. (Production's own format,
    restated: a test holds it to an answer of production's, and a conversion whose order
    does not carry the id that was stated for it is named by the specification.)"""
    if number < 1:
        raise BridgeError(f'the ids a world makes up are counted from 1, not {number!r}')
    return f'{operation}:{_uuid.UUID(int=number).hex}'


# ---------------------------------------------------------------------------
# The SDK's configuration, and its proposals
# ---------------------------------------------------------------------------

class Stated:
    """Stands where the SDK's DI container stands, for the one thing these two methods ask
    of it: ``config()``, the mapping trader.yaml holds. A copy every time, as nobody may
    write into it."""

    def __init__(self, configuration: Mapping):
        self._configuration = dict(configuration)

    def config(self) -> dict:
        return dict(self._configuration)


# The proposal rows an approval can find, as the SERVICE sees them when the order arrives.
ROWS = ('matching', 'mismatching', 'expired', 'missing')


@dataclasses.dataclass(frozen=True)
class Proposed:
    """A proposal row written for one request, and how the caller approves it."""
    id: int
    row: str                        # one of ROWS
    database: str                   # the database the CALLER reads it from
    resume: bool = False            # ``approve(resume=True)``: the approval was claimed before, and never placed


# ---------------------------------------------------------------------------
# The bridge
# ---------------------------------------------------------------------------

class Bridge:
    """Production's SDK on one world. See the module docstring. One per world, made after
    the world has booted; it outlives restarts of the process, as a caller's shell does.

        bridge.to_market(order_id)              ``mmr to-market``
        proposed = bridge.propose('matching', ...)
        bridge.approve(proposed)                ``mmr approve``
        bridge.call('approve', 7)               any method of ``RUNS``, by name

    What it keeps, for whoever wants to know what the SDK did: ``asked`` (the method of
    every request, in order), ``clock.slept`` (every sleep of the SDK's, in virtual
    seconds), ``ids.drawn`` (how many ids production made up).

    ``limit``: the virtual seconds ONE method of the SDK may run before it is hung (by
    default what the world gives one request, ``World.CALL_LIMIT``). It can be set later.
    """

    CALLERS_DATABASE = 'caller.duckdb'      # the caller's OWN database, where it has one: in the world's data directory
    APART = 100_000                         # ... which has numbered that many proposals before the first one here
    # What one method may do while the world's clock stands still (``Bounds``). The two methods a bridge runs
    # make five requests at one instant at the most (a conversion against a prompt broker), and read their clock
    # once between two sleeps: both limits are far above anything that waits by letting time pass.
    SPIN_LIMIT = 100                        # requests at one instant
    READ_LIMIT = 100_000                    # reads of the caller's clock at one instant

    def __init__(self, world: World, *, timeout: float = 30, limit: Optional[float] = None):
        runtime = world.runtime
        if runtime is None or world.trader is None:
            raise BridgeError('a bridge is made for a world that has booted')
        if (trading_runtime.__name__, 'uuid') in runtime.replaced:
            raise BridgeError('this world already has a bridge: one caller\'s shell at a time')
        self.world = world
        self.timeout = timeout                              # production's default: MMR(timeout=30)
        self.limit = World.CALL_LIMIT if limit is None else limit
        self.clock = SdkClock(world)
        self.ids = CountedIds()
        self.asked: list = []
        # What was left unanswered, oldest first: what World.exchange raised for a request, and what the bridge
        # ended a method for (it had run past its bound, or the clock stood still under it).
        self._unanswered: list = []
        self._running = False
        self._bounds: Optional[Bounds] = None               # of the method that is running
        self._numbered_apart = False                        # the caller's own database, once it has been written to
        built = world.constructor_arguments()               # what the service was constructed with: ONE trader.yaml
        self.configuration = {name: built[name] for name in ('duckdb_path', 'proposal_ttl_hours',
                                                              'require_proposal_approval')}
        runtime.patch(trading_runtime, 'uuid', self.ids)

    # ------------------------------------------------------------------ the SDK

    def database(self, own: bool = False) -> str:
        """The database the caller's configuration names: the service's own file, or
        (``own``) a file of the caller's own that the service never opens."""
        return str(self.world.data_dir / self.CALLERS_DATABASE) if own else self.configuration['duckdb_path']

    def next_intent(self) -> str:
        """The intent id production will make up for the NEXT request of this world that states
        none (``made_up_intent``). The SDK makes one such request: the replacement of a
        conversion. So this is the id a conversion's replacement is journaled under, and
        carries on the wire, if the conversion gets as far as placing one; whoever has a
        conversion judged states it before the call, as the harness states every intent id."""
        return made_up_intent(self.ids.drawn + 1)

    def sdk(self, database: Optional[str] = None) -> MMR:
        """A new SDK object, as a new ``mmr`` process has one: production's class, with every
        attribute ``MMR.__init__`` and ``MMR.connect()`` set, each stated here.
        ``database``: the ``duckdb_path`` of its configuration, where that is not the service's."""
        sdk = MMR.__new__(MMR)
        sdk._container = Stated({**self.configuration, 'duckdb_path': database or self.configuration['duckdb_path']})
        sdk._rpc_address, sdk._rpc_port = NO_ZMQ, 0
        sdk._pubsub_address, sdk._pubsub_port = NO_ZMQ, 0
        sdk._data_rpc_address, sdk._data_rpc_port = NO_ZMQ, 0
        sdk._timeout = self.timeout
        sdk._client = Requests(self)                        # what connect() makes
        sdk._connect_error = None
        sdk._data_client = None
        sdk._massive_rest_client = None
        sdk._twelvedata_rest_client = None
        sdk._subscriptions = []
        sdk._position_map = {}
        sdk._contract_map = {}
        sdk._contract_by_conid = {}
        sdk._ambiguous_symbols = set()
        return sdk

    def call(self, method: str, *args, database: Optional[str] = None, **kwargs):
        """Run one method of the SDK to its answer, as the CLI runs it: on the driver thread,
        between runs of the loop, on the caller's clock, and within its bound (``limit``
        virtual seconds, and a clock that moves: ``Bounds``). Returns what the SDK returned
        and raises what it raised, UNLESS a request of its was left unanswered or the
        bridge had to end it: then that is raised, whatever the SDK made of it (see the
        module docstring)."""
        if method not in RUNS:
            raise BridgeError(f'a bridge runs {RUNS} of the SDK, not {method!r}: whoever adds a method reviews what '
                              f'it reaches and the clocks it reads (RUNS, SDK_CLOCK_READS)')
        loop = self.world.loop
        if not loop.on_driver_thread() or loop.is_running() or self._running:
            raise BridgeError('the SDK is run by the caller: on the driver thread, between runs of the loop, one '
                              'method at a time')
        # (A number, and not something that passes for one: ``True`` is an int, and would be a bound of a second.)
        if not (type(self.limit) in (int, float) and math.isfinite(self.limit) and self.limit > 0):
            raise BridgeError(f'a method of the SDK is bounded in virtual time: {self.limit!r} is no bound')
        sdk = self.sdk(database)
        bounds = Bounds(loop, self.limit, method, self._end, spins=self.SPIN_LIMIT, reads=self.READ_LIMIT,
                        sleeps=(seconds for lengths in SDK_SLEEPS.values() for seconds in lengths))
        heard = len(self._unanswered)
        answer, raised = None, None
        self._running, self._bounds, self.clock.bounds = True, bounds, bounds
        try:
            with self.clock.patched():
                answer = getattr(sdk, method)(*args, **kwargs)
        except _Ended:
            pass                                            # the bridge ended it: why is on record, and is raised below
        except Exception as error:                          # noqa: BLE001 - the SDK's own: raised below, unless ...
            raised = error
        finally:
            self._running, self._bounds, self.clock.bounds = False, None, None
        if len(self._unanswered) == heard:
            overdue = bounds.overdue()                      # it answered, and after its bound: that is no answer
            if overdue is not None:
                self._unanswered.append(overdue)
        if len(self._unanswered) > heard:
            raise self._unanswered[heard] from raised       # never the SDK's to swallow
        if raised is not None:
            raise raised
        return answer

    def _end(self, error: Exception) -> None:
        """End the method of the SDK that is running, from inside it: ``error`` goes on record
        (it is what ``call`` raises), and the method is unwound by an exception that none of
        its ``except Exception`` can catch."""
        self._unanswered.append(error)
        raise _Ended()

    def _ask(self, method: str, args: tuple, kwargs: dict, deadline: Optional[float] = None):
        """One request of the SDK's, served by the world; what production's client hands back.
        ``deadline``: the seconds production's client would have waited for the reply (the
        request's own timeout, or the client's)."""
        if self._bounds is not None:
            self._bounds.asking(method)                     # past its bound, or with the clock standing still: none
        self.asked.append(method)
        deadline = self.timeout if deadline is None else deadline
        began = self.world.loop.time()
        try:
            with self.clock.at_work():
                reply = self.world.exchange(method, *args, **kwargs)
        except BaseException as error:
            self._unanswered.append(error)
            if not isinstance(error, Exception) or not self._was_on_its_way(method, args, kwargs):
                raise
            # What the SDK's own client makes of a request that left and was not answered: a timeout, whether
            # no reply came or one came that it could not read (clientserver.py: "reply unavailable after
            # submission").
            if isinstance(error, (CallHung, fakes.NoReply)):
                raise TimeoutError(f'RPC {method}: no reply ({type(error).__name__}); outcome UNKNOWN') from error
            raise TimeoutError(f'RPC {method}: reply unavailable after submission; outcome UNKNOWN') from error
        took = round(self.world.loop.time() - began, 9)
        if took >= deadline:
            self._past_the_clients_deadline(method, took, deadline)
        if reply.get('error'):
            raise fakes.reconstruct_rpc_error(reply.get('exc_type', 'Exception'), reply.get('exc_args', ()))
        return reply.get('result')

    def _past_the_clients_deadline(self, method: str, took: float, deadline: float) -> None:
        """The service answered a request of the SDK's only AFTER production's client would have
        given up on it (the module docstring, THE CLIENT'S OWN DEADLINE). The answer is not
        handed over: the SDK would never have seen it. Nor is the timeout it would have been
        handed made up here, with everything the service did after the deadline already done.
        A fault of the harness, with a name; and where a method of the SDK is running, it is
        ended, so that nothing it catches keeps it going on an answer it could not have had."""
        error = BridgeError(
            f"the service answered the SDK's request {method} after {took:g}s of the world's time, and "
            f"production's client gives it {deadline:g}s: it would have raised a TimeoutError then, with the "
            f"service still at work, and the SDK would have gone on without this answer. A bridge does not model "
            f"that (what the service does after the deadline would reach the broker after its caller had been "
            f"answered, and the step protocol has no place for it): whoever brings such a request into a sequence "
            f"models the client's deadline first")
        if self._running:
            self._end(error)
        self._unanswered.append(error)
        raise error

    def _was_on_its_way(self, method: str, args: tuple, kwargs: dict) -> bool:
        """Did a request that ``World.exchange`` raised for ever leave the caller? It did, unless
        there was no process to send it to or it could not be packed: the two things an
        exchange does, in that order, before it dispatches anything. (Asked only of a request
        that failed: packing it once more decides, and changes nothing.)"""
        if self.world.trader is None:
            return False
        try:
            pack({'method': method, 'args': args, 'kwargs': kwargs, 'req_id': ''})
        except Exception:                                   # noqa: BLE001 - whatever packing raises, it did not leave
            return False
        return True

    # ------------------------------------------------------------------ the two programs

    def to_market(self, order_id: int):
        """``mmr to-market``: production's ``MMR.to_market`` of the order with that API id."""
        return self.call('to_market', order_id)

    def approve(self, proposed: Proposed, approver_key: Optional[str] = None):
        """``mmr approve``: production's ``MMR.approve`` of a row ``propose`` wrote, read from
        the database the row says the caller reads."""
        return self.call('approve', proposed.id, approver_key=approver_key, resume=proposed.resume,
                         database=proposed.database)

    # ------------------------------------------------------------------ proposal rows

    def proposals(self, own: bool = False) -> ProposalStore:
        """Production's proposal store on the service's database, or on the caller's own."""
        return ProposalStore(self.database(own))

    def propose(self, row: str, *, symbol: str, conid: int, side: str, quantity: float, execution: Mapping,
                intent: str = '', owner: str = '') -> Proposed:
        """Write the proposal row of one request, as the SERVICE will find it when the order
        arrives: one of ``ROWS``. Every one is realised with real inputs, by production's
        own store; nothing about the gate is stubbed.

            matching      a PENDING row for exactly this order, as ``mmr propose`` leaves one
                          (the instrument pinned by its conId). ``approve`` claims it, and
                          the service finds an APPROVED row that says what the wire says
            mismatching   the row the SERVICE holds under that number was approved for LESS
                          (two fifths of the quantity: a claim that was made and never
                          placed), and the row the caller approves is in a database of the
                          caller's own (a host whose ``duckdb_path`` is not the container's,
                          as for ``missing``), where the same number is a PENDING proposal
                          for the whole quantity. ``approve`` sends what its own row was
                          reviewed for, and the service finds an approval that says less:
                          the order asks for more than the row the service reads was
                          approved for. (Until BUG-06 was fixed ONE database did it:
                          ``approve`` sized its order from the row's metadata,
                          ``submission_quantity``, in preference to the quantity that was
                          reviewed, which was the model's FN-AH. ``approve`` sends what was
                          reviewed now, so a row cannot disagree with itself.)
            expired       an approval that was claimed and never placed (the row is APPROVED,
                          as an interrupted ``approve`` leaves it), an hour older than the
                          time to live. The caller RESUMES it, and the SDK does not ask a
                          resumed approval its age: the service does
            missing       the row is in the caller's OWN database, which the service never
                          opens (a host whose ``duckdb_path`` is not the container's): the
                          caller reads, claims and sends it, and the service has no such row.
                          NO row of that number at all: the caller's database has numbered
                          ``APART`` proposals before this one, and a world's service numbers
                          its own from 1 (so the service is never asked about a number that
                          is ANOTHER proposal's row; this refuses to write one that would be)

        ``intent``: the client intent id the order is to carry (the row's metadata names it,
        as a strategy's proposal does); with none, production's own ``proposal:<id>``.
        ``owner``: the strategy the proposal is for; the operator's when there is none.

        WRITING THE ROW IS THE HARNESS'S ACT, not the call under test: it stands for a
        ``mmr propose`` of some time before. A symbol of the catalogue has to do it inside
        the judged action (the row names the intent the judge gave the request), so
        whatever goes wrong here is raised as a ``BridgeError``, which the judge never
        takes for the answer of the approval."""
        if row not in ROWS:
            raise BridgeError(f'{row!r} is not a proposal row a bridge writes: {ROWS}')
        try:
            return self._write(row, symbol, conid, side, quantity, execution, intent, owner)
        except BridgeError:
            raise
        except Exception as error:                          # noqa: BLE001 - whatever it is, it is no answer
            raise BridgeError(f'the proposal row of a request ({row}: {side!r} {quantity!r} {symbol!r}) could not '
                              f'be written: {type(error).__name__}: {error}') from error

    def _write(self, row: str, symbol: str, conid: int, side: str, quantity: float, execution: Mapping,
               intent: str, owner: str) -> Proposed:
        metadata: dict = {'con_id': int(conid)}
        if intent:
            metadata['client_intent_id'] = intent
        if owner:
            metadata['strategy'] = owner
        if row == 'mismatching':
            return self._write_under_an_approval_for_less(symbol, side, quantity, execution, metadata)
        store = self.proposals(own=row == 'missing')
        if row == 'missing' and not self._numbered_apart:
            # (The store numbers its rows from a sequence, and this is the sequence having been drawn from.)
            store.db.execute(f"SELECT max(nextval('trade_proposals_id_seq')) FROM range({self.APART})", fetch='one')
            self._numbered_apart = True
        proposal_id = store.add(TradeProposal(
            symbol=symbol, action=side, quantity=float(quantity), execution=ExecutionSpec.from_dict(dict(execution)),
            source='manual', metadata=metadata))
        if row == 'missing' and self.proposals().get(proposal_id) is not None:
            raise BridgeError(f'the service has a proposal {proposal_id} of its own: a row of the caller\'s with '
                              f'that number is not missing there, it is another proposal\'s')
        if row == 'expired':
            if not store.try_transition(proposal_id, 'PENDING', 'APPROVED'):
                raise BridgeError(f'proposal {proposal_id} could not be claimed: it was written a moment ago')
            self.age(store, proposal_id, hours=float(self.configuration['proposal_ttl_hours']) + 1.0)
        return Proposed(proposal_id, row, store.duckdb_path, resume=row == 'expired')

    def _write_under_an_approval_for_less(self, symbol: str, side: str, quantity: float, execution: Mapping,
                                          metadata: Mapping) -> Proposed:
        """The ``mismatching`` row (see ``propose``): two rows of one number. The service's is
        APPROVED for two fifths of the quantity; the caller's, in a database of its own that
        holds nothing else, is PENDING for all of it. They differ in the quantity and in
        nothing else the service compares: instrument, side, execution, intent and owner are
        the same, so what refuses the order is that the quantity is not the approved one."""
        less = float(int(quantity * 2 / 5)) or quantity / 2

        def proposal(size: float) -> TradeProposal:
            return TradeProposal(symbol=symbol, action=side, quantity=size, source='manual', metadata=dict(metadata),
                                 execution=ExecutionSpec.from_dict(dict(execution)))
        services = self.proposals()
        proposal_id = services.add(proposal(less))
        if not services.try_transition(proposal_id, 'PENDING', 'APPROVED'):
            raise BridgeError(f'proposal {proposal_id} could not be claimed: it was written a moment ago')
        callers = ProposalStore(str(self.world.data_dir / f'caller-{proposal_id}.duckdb'))
        if proposal_id > 1:         # (the store numbers its rows from a sequence: this is it having been drawn from)
            callers.db.execute(f"SELECT max(nextval('trade_proposals_id_seq')) FROM range({proposal_id - 1})",
                               fetch='one')
        own = callers.add(proposal(float(quantity)))
        if own != proposal_id:
            raise BridgeError(f'the caller\'s row was numbered {own} and the service\'s {proposal_id}: the two are '
                              f'to be one number, or the service is asked about another proposal')
        return Proposed(proposal_id, 'mismatching', callers.duckdb_path)

    @staticmethod
    def age(store: ProposalStore, proposal_id: int, *, hours: float) -> None:
        """Make a row ``hours`` old: its ``created_at`` and ``updated_at`` are moved back. (The
        store stamps a row with the real clock and has no way to write an old one: a row
        that IS old was written long ago. This is that row.) The harness's act, like the
        writing of the row: what goes wrong with it is a ``BridgeError``."""
        try:
            then = dt.datetime.now() - dt.timedelta(hours=hours)
            store.db.execute('UPDATE trade_proposals SET created_at = ?, updated_at = ? WHERE id = ?',
                             [then, then, proposal_id])
        except Exception as error:                          # noqa: BLE001 - whatever it is, it is no answer
            raise BridgeError(f'proposal {proposal_id!r} could not be made {hours!r} hours old: '
                              f'{type(error).__name__}: {error}') from error


def stated_attributes() -> tuple:
    """(what ``MMR.__init__`` and ``MMR.connect`` assign on the object, what ``Bridge.sdk`` does),
    each a sorted tuple of attribute names read off the syntax tree: for the test that holds
    the two to each other."""
    def assigned(function, name: str) -> set:
        tree = ast.parse(textwrap.dedent(inspect.getsource(function)))
        found = set()
        for node in ast.walk(tree):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target] if isinstance(
                node, (ast.AnnAssign, ast.AugAssign)) else []
            for target in targets:
                for each in ast.walk(target):
                    if isinstance(each, ast.Attribute) and isinstance(each.value, ast.Name) and each.value.id == name:
                        found.add(each.attr)
        return found
    production = assigned(MMR.__init__, 'self') | assigned(MMR.connect, 'self')
    return tuple(sorted(production)), tuple(sorted(assigned(Bridge.sdk, 'sdk')))
