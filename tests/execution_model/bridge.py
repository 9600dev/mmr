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
                      ids are as unique as before, and the same in every run

``BRIDGED`` declares all of it, as ``runtime.REPLACED`` declares what a World replaces.

NOTHING THE SERVICE DID NOT ANSWER IS THE SDK'S TO SWALLOW. The SDK catches broadly around
its requests (``except Exception`` in five places on these two paths), as it should: to a
caller in another process a timeout is one more failure to report. In a world that would
bury what the harness is there to see: a request that hung past the world's bound, one the
server sent no reply to, a reply that could not be unpacked, a failure of the harness
itself. So whatever ``World.exchange`` RAISES is kept. The SDK is handed it (a hang, or no
reply, as the ``TimeoutError`` its own client would have raised; anything else as it is),
makes of it what it makes, and when its method returns or raises, the first such failure
is raised in its place. The caller of ``Bridge.call`` never mistakes a call the service
left unanswered for one it answered; the judge calls it what it is (I11). An ERROR REPLY
is not that: it is the service's answer, and the SDK's to handle, as in production.

What a bridge does not model: the client's own deadline (production's client gives a
request thirty seconds; here a request is bounded as every request of the world is, by
``World.CALL_LIMIT``, and ``runtime.REPLACED`` already says of the server without a socket
that it hides the client side of a deadline); two callers at once; a caller that dies
between two of its requests; the CLI around the SDK (argument parsing, the role gate, the
proxy into a container); ``MMR.connect()`` and the container (above).

WHAT IT REACHES OF THE SDK is a reviewed list (``RUNS``: the two methods, and what they
call of their own class), and the clock reads of exactly those are on a reviewed list too
(``SDK_CLOCK_READS``), held to the source by a test. A method that is not on the list is
refused by name: whoever adds one reviews its clocks.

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
from trader.messaging.clientserver import _convert_return_type   # noqa: E402
from trader.sdk import MMR                                       # noqa: E402
from trader.trading import trading_runtime                       # noqa: E402
from trader.trading.proposal import ExecutionSpec, TradeProposal  # noqa: E402

from .vloop import CallerClock, CallHung                         # noqa: E402
from .world import NO_ZMQ, World                                 # noqa: E402

__all__ = [
    'BRIDGED', 'Bridge', 'BridgeError', 'CountedIds', 'Proposed', 'ROWS', 'RUNS', 'Requests', 'SDK_CLOCK_READS',
    'SdkClock', 'Stated', 'reached_of_the_sdk',
]


class BridgeError(Exception):
    """The bridge was asked for something it does not do. A fault in the harness, never a verdict."""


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
                   'The socket, so transport faults and the client\'s own deadline (thirty seconds a request in '
                   'production: here a request is bounded by the world, as every request is). The codec both ways, '
                   'the conversion of a result and the exception raised for an error reply are production\'s own.'),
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


def reached_of_the_sdk(source: Optional[str] = None) -> tuple:
    """The functions of ``trader/sdk.py`` that the methods of ``RUNS`` can reach, by name
    ('MMR.to_market', '_utc_now'), in the order they are found: each method, what it calls
    of its own class (``self.<name>``, ``cls.<name>``, ``MMR.<name>``, properties included)
    and the module's own functions it names, and so on from those. Read off the syntax
    tree: what a method reaches through another OBJECT is that object's module's affair."""
    tree = ast.parse(Path(sdk_module.__file__).read_text() if source is None else source)
    functions = {node.name: node for node in tree.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
    (owner,) = [node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == 'MMR']
    methods = {node.name: node for node in owner.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
    missing = [name for name in RUNS if name not in methods]
    if missing:
        raise BridgeError(f'the SDK has no method {missing}: RUNS names what a bridge runs of it')
    reached, pending = [], [f'MMR.{name}' for name in RUNS]
    while pending:
        name = pending.pop(0)
        if name in reached:
            continue
        reached.append(name)
        node = methods[name[4:]] if name.startswith('MMR.') else functions[name]
        for inner in ast.walk(node):
            if isinstance(inner, ast.Attribute) and isinstance(inner.value, ast.Name) \
                    and inner.value.id in ('self', 'cls', 'MMR') and inner.attr in methods:
                pending.append(f'MMR.{inner.attr}')
            elif isinstance(inner, ast.Name) and inner.id in functions:
                pending.append(inner.id)
    return tuple(reached)


# ---------------------------------------------------------------------------
# What stands where the SDK's RPC client stands
# ---------------------------------------------------------------------------

class _Request:
    """``client.rpc(return_type).method``: callable. As production's ``_SyncMethodCall``."""

    def __init__(self, bridge: 'Bridge', return_type: Any, names: tuple = ()):
        self._bridge, self._return_type, self._names = bridge, return_type, names

    def __getattr__(self, name: str) -> '_Request':
        if name.startswith('__'):
            raise AttributeError(name)
        return _Request(self._bridge, self._return_type, self._names + (name,))

    def __call__(self, *args, **kwargs):
        if not self._names:
            raise ValueError('RPC method name is empty')            # (the words of production's client)
        # A dotted name is sent as it is, and refused where production refuses it: by the server.
        result = self._bridge._ask('.'.join(self._names), args, kwargs)
        if self._return_type and result is not None:
            result = _convert_return_type(result, self._return_type)
        return result


class Requests:
    """Stands where ``trader.sdk``'s ``RPCClient`` stands: the SDK's client of the trader service.

    ``rpc(return_type).method(*args, **kwargs)`` is one request to the world's service and
    its reply, through the codec both ways. It offers what the SDK uses of the real
    client (``is_setup``, ``rpc``, ``arpc``, ``wait_ready``, ``close``); a timeout is
    checked as the real client checks it, and is not otherwise modelled."""

    def __init__(self, bridge: 'Bridge'):
        self._bridge = bridge
        self.is_setup = True
        self.timeout = bridge.timeout

    def rpc(self, return_type: Any = None, *, timeout: Optional[float] = None) -> _Request:
        if timeout is not None and (not math.isfinite(timeout) or timeout <= 0):
            raise ValueError('RPC timeout must be finite and positive')
        if not self.is_setup:
            raise ConnectionError('not connected')
        return _Request(self._bridge, return_type)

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
    SDK looks at anything again. ``slept`` keeps every one of them, in seconds."""

    def __init__(self, world: World):
        super().__init__(world.loop)
        self._world = world
        self._working = 0
        self.slept: list = []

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
        self.slept.append(float(seconds))
        with self.at_work():
            self._world.advance(seconds)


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
    """

    CALLERS_DATABASE = 'caller.duckdb'      # the caller's OWN database, where it has one: in the world's data directory
    APART = 100_000                         # ... which has numbered that many proposals before the first one here

    def __init__(self, world: World, *, timeout: float = 30):
        runtime = world.runtime
        if runtime is None or world.trader is None:
            raise BridgeError('a bridge is made for a world that has booted')
        if (trading_runtime.__name__, 'uuid') in runtime.replaced:
            raise BridgeError('this world already has a bridge: one caller\'s shell at a time')
        self.world = world
        self.timeout = timeout                              # production's default: MMR(timeout=30)
        self.clock = SdkClock(world)
        self.ids = CountedIds()
        self.asked: list = []
        self._unanswered: list = []                         # what World.exchange raised, oldest first
        self._running = False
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
        between runs of the loop, on the caller's clock. Returns what the SDK returned and
        raises what it raised, UNLESS a request of its was left unanswered: then that is
        raised, whatever the SDK made of it (see the module docstring)."""
        if method not in RUNS:
            raise BridgeError(f'a bridge runs {RUNS} of the SDK, not {method!r}: whoever adds a method reviews what '
                              f'it reaches and the clocks it reads (RUNS, SDK_CLOCK_READS)')
        loop = self.world.loop
        if not loop.on_driver_thread() or loop.is_running() or self._running:
            raise BridgeError('the SDK is run by the caller: on the driver thread, between runs of the loop, one '
                              'method at a time')
        sdk = self.sdk(database)
        heard = len(self._unanswered)
        self._running = True
        try:
            with self.clock.patched():
                return getattr(sdk, method)(*args, **kwargs)
        finally:
            self._running = False
            if len(self._unanswered) > heard:
                raise self._unanswered[heard]               # never the SDK's to swallow

    def _ask(self, method: str, args: tuple, kwargs: dict):
        """One request of the SDK's, served by the world; what production's client hands back."""
        self.asked.append(method)
        try:
            with self.clock.at_work():
                reply = self.world.exchange(method, *args, **kwargs)
        except BaseException as error:
            self._unanswered.append(error)
            if isinstance(error, (CallHung, fakes.NoReply)):
                # What the SDK's own client makes of a request nobody answered: a timeout.
                raise TimeoutError(f'RPC {method}: no reply ({type(error).__name__}); outcome UNKNOWN') from error
            raise
        if reply.get('error'):
            raise fakes.reconstruct_rpc_error(reply.get('exc_type', 'Exception'), reply.get('exc_args', ()))
        return reply.get('result')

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
            mismatching   the row was REVIEWED for less (two fifths of the quantity), and
                          its metadata carries ``submission_quantity``, the field ``approve``
                          sizes its order from when it is there: so the order asks for more
                          than the row the service reads was approved for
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
        ``owner``: the strategy the proposal is for; the operator's when there is none."""
        if row not in ROWS:
            raise BridgeError(f'{row!r} is not a proposal row a bridge writes: {ROWS}')
        reviewed = float(quantity)
        metadata: dict = {'con_id': int(conid)}
        if intent:
            metadata['client_intent_id'] = intent
        if owner:
            metadata['strategy'] = owner
        if row == 'mismatching':
            reviewed = float(int(quantity * 2 / 5)) or quantity / 2
            metadata['submission_quantity'] = float(quantity)
        store = self.proposals(own=row == 'missing')
        if row == 'missing' and not self._numbered_apart:
            # (The store numbers its rows from a sequence, and this is the sequence having been drawn from.)
            store.db.execute(f"SELECT max(nextval('trade_proposals_id_seq')) FROM range({self.APART})", fetch='one')
            self._numbered_apart = True
        proposal_id = store.add(TradeProposal(
            symbol=symbol, action=side, quantity=reviewed, execution=ExecutionSpec.from_dict(dict(execution)),
            source='manual', metadata=metadata))
        if row == 'missing' and self.proposals().get(proposal_id) is not None:
            raise BridgeError(f'the service has a proposal {proposal_id} of its own: a row of the caller\'s with '
                              f'that number is not missing there, it is another proposal\'s')
        if row == 'expired':
            if not store.try_transition(proposal_id, 'PENDING', 'APPROVED'):
                raise BridgeError(f'proposal {proposal_id} could not be claimed: it was written a moment ago')
            self.age(store, proposal_id, hours=float(self.configuration['proposal_ttl_hours']) + 1.0)
        return Proposed(proposal_id, row, store.duckdb_path, resume=row == 'expired')

    @staticmethod
    def age(store: ProposalStore, proposal_id: int, *, hours: float) -> None:
        """Make a row ``hours`` old: its ``created_at`` and ``updated_at`` are moved back. (The
        store stamps a row with the real clock and has no way to write an old one: a row
        that IS old was written long ago. This is that row.)"""
        then = dt.datetime.now() - dt.timedelta(hours=hours)
        store.db.execute('UPDATE trade_proposals SET created_at = ?, updated_at = ? WHERE id = ?',
                         [then, then, proposal_id])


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
