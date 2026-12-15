"""The world: the production trader_service, booted on the simulated gateway.

A ``World`` is one broker (``SimGateway``), one clock (``VirtualLoop``) and one
trader_service PROCESS at a time, on files of its own. The process is not
rebuilt by the harness. It is started the way ``trader/trader_service.py``
starts it:

    Trader(...)          the constructor, with the values a configuration would give it
    trader.connect()     PRODUCTION'S METHOD. The IB connect and the account pinning, the
                         start-up sync and the execution replay, the stores, the risk gate
                         and its limits (``RiskLimits.load()`` from the world's YAML), the
                         trading filter (``ReloadingTradingFilter`` on the world's YAML),
                         the lifecycle tracker's journal, the executioner and the RPC
                         server are whatever that method builds, in the order it builds them

and it ends the way it ends, with ``await trader.shutdown()``. A restart is
that, and then a new ``Trader`` on the same files; the broker keeps everything.
So there is no harness boot that could drift from production's, and the order
in which ``connect()`` does things is part of what is tested (the time the ZMQ
servers take to start is a parameter because of it).

What of ``trader_service.main()`` the World does in its own way, and only this:

    the event loop           a ``VirtualLoop`` (one clock, and it only jumps)
    Container.resolve        ``Trader`` is constructed directly, every argument stated
                             (the container's env / YAML resolution has its own tests)
    configure_event_loop     not installed: asyncio debug mode and the loop-lag monitor
    signal handlers          none
    trader.run()             the driver runs the loop in bursts: ``settle``, ``advance``,
                             ``call`` / ``request``
    graceful_shutdown        ``shutdown()``, and then every task the process left is
                             cancelled AT ONCE (production gives them five seconds first):
                             the process is gone, and nothing of it may run later

Everything that is replaced is replaced by ``runtime.Runtime`` and listed in
``runtime.REPLACED``. Five more things are set on the ``Trader`` itself, through
seams production provides, between its construction and the end of ``connect()``:

    _order_instant        the session clock (the seam tests/conftest.py pins)
    _quote_clock          the REAL process clock, for the age of a quote an opening is sized
                          or valued on (D60, owner decision 7). Production reads that age
                          as its process clock less the instant ib_async stamped the Ticker
                          with, which is the same clock. In a World the module's name
                          ``time`` is the world's clock and ib_async's stamps are not
                          (``runtime``: its wall-clock reads are stamps), so a quote that
                          had just arrived was a minute old after a minute of virtual
                          waiting. The seam puts the two back on one clock. What it leaves
                          out: a quote does not age with virtual time, and no world has a
                          stream, a delayed type or a halt
    _startup_reconciled   True, unless ``reconcile=True``: the report-only reconciliation
                          eight seconds after connect is not on the order path
    executioner._audit_timeout
                          120 s for the one wait that ends only by completing (a tracker
                          thread delivering the submission audit): at production's 5 s a
                          starved thread would refuse an open, and that would be the
                          machine's verdict, not the code's
    executioner._cancel_log_clock
                          the world's clock, for the 300 s in which "a cancel that is not
                          made" is said at ERROR once (BUG-271). The class binds the REAL
                          monotonic clock when it is made, which the replacement of the
                          module's name ``time`` does not reach (``runtime.UNREACHED``). It
                          decides the level of a log line and nothing else

Production has two more waits of that kind, and their values are literals in its
code: the second it gives the tracker's threads after the execution replay, and
the five at a shutdown. They are left as they are. The tracker the Trader built
is handed to the Runtime, which keeps every one of them that was LOST with the
threads at work (``Runtime.watch_tracker``); a world in which that happened is
void, and says so.

STEP BOUNDARIES. ``boot`` (so a new World, and ``restart``), ``settle``, ``advance``,
``arrive``, ``call`` and ``request`` each end with the lifecycle tracker flushed:
its worker threads are real, so what they write is waited for, in real time,
before anything is read back. A boot's flush comes when production's connect
handler is over, once, and nothing runs after it. It is not a formality: when
the ZMQ servers take time to start, ``connect()`` attaches the tracker's journal
after the start-up sync has ended, the tracker's threads start THEN on whatever
the execution replay handed them, and without the flush a process restarted on a
database with history was handed back with those threads still writing (in a
third to a half of the restarts measured).

NOTHING FAILS SILENTLY. A World is closed strictly. ``close()`` raises ``WorldFault``
if anything reached for the operator's files, the network (a ZMQ socket
included) or another process; if the loop raised an error nobody was shown; if
the simulated gateway's self-check fails (a client message it does not handle,
a frame the real client could not decode); if the date changed under the World;
if one of production's own real-time waits for the tracker's threads ran out
with the threads at work (the machine's verdict, not the code's:
``Runtime.starved``); or if the code under test swallowed an exception that
nobody took (``take_swallowed``: the judge turns those into verdicts). The
teardown is not exempt: a production ``shutdown()`` that raises, a task that
dies or reaches outside the world while the loop is being finished (after the
faults above were read), a name that cannot be put back, a directory that
cannot be removed are on the same report, and every step of the teardown still
runs.

Swallowed means: caught by eventkit around an event handler; raised by a
callback of the loop; or the exception a TASK ended with and nobody retrieved.
The last does not wait for a garbage collector. asyncio says "Task exception was
never retrieved" only when the task is finalised, and production holds on to
some of its tasks (the link probe's), so the world's loop notes how every task
ends and keeps the ones that died unseen until they are on record
(``Runtime.swallowed``). What still depends on finalisation is a bare future
with an exception nobody retrieves, and a task destroyed while pending.

What a World does not model: a process that starts while the gateway is down
(production retries on the wall clock, with jitter); a process killed rather
than shut down; a process after one whose ``shutdown()`` FAILED (the failure is
raised by ``restart()`` and reported by a strict ``close()``, the world ends what
it can of that process, and then starts no other: what a failed shutdown leaves
on the loop cannot be told from the broker's own timers); the five seconds
``graceful_shutdown`` gives pending tasks (in production a reconnect loop whose
backoff ends inside them reconnects, and syncs again, before the process exits);
two processes at once; a real strategy service.
"""
from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import json
import os
import shutil
import tempfile
import time as _real_time
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional

import yaml

# FIRST, before anything of ``trader`` is imported: ``runtime`` sets MMR_LOG_DIR and
# MMR_PYTEST where they are not set, and ``trader`` reads both when it is imported. A
# script whose first import is this module must not get a ``trader`` that logs into the
# operator's directory (a World would then refuse to boot in it).
from . import runtime as fakes                                   # isort: skip

from trader import container                                    # noqa: E402
from trader.messaging.clientserver import pack, unpack          # noqa: E402
from trader.trading import config_findings, quote_usability     # noqa: E402
from trader.trading.trading_filter import TradingFilter         # noqa: E402
from trader.trading.trading_runtime import Trader               # noqa: E402

from .gateway import PROMPT, Disposition, GatewayFault, SimGateway, X, Y    # noqa: E402
from .runtime import SENTRY, Runtime                             # noqa: E402
from .vloop import LoopError, VirtualLoop                        # noqa: E402

__all__ = [
    'ACCOUNT', 'BootIncomplete', 'CLIENT_ID', 'CrossedMidnight', 'HOST', 'PORT', 'REGULAR', 'TrackerStalled',
    'World', 'WorldError', 'WorldFault',
]

HOST, PORT, CLIENT_ID, ACCOUNT = 'simulated-gateway', 4002, 7, 'DU_SIM01'

# The instant orders are judged at unless a scenario says otherwise: Tuesday 2026-12-08
# 15:00 New York, inside a regular session. The same instant the suite pins and the
# simulated broker's clock starts at.
REGULAR = dt.datetime(2026, 12, 8, 20, 0, tzinfo=dt.timezone.utc)

# An address no ZMQ socket could use. Nothing dials it (the four ZMQ classes are replaced);
# if one ever did, it would fail loudly here and could not reach a service that is running.
NO_ZMQ = 'world://no-zmq'

RESTORE_MARKER = 'BROKER_RECONCILIATION_REQUIRED.json'


class WorldError(RuntimeError):
    """The harness cannot go on. Every subclass names why; none is a pytest timeout."""


class TrackerStalled(WorldError):
    """The lifecycle tracker's threads did not drain within the real-time patience."""


class BootIncomplete(WorldError):
    """The process cannot be started, or its connect handler never returned."""


class CrossedMidnight(WorldError):
    """The date changed while the World existed: what it observed is void."""


class WorldFault(AssertionError):
    """What a World found when it was checked or closed."""


class World:
    """The real trader stack on a simulated gateway. See the module docstring.

    Scenario parameters, all of them facts fixed when the world begins:

        positions        {instrument or conId: quantity}: what the account holds
        disposition      how promptly the broker tells the client things (``gateway.PROMPT`` ...)
        zmq_start        virtual seconds each ZMQ server takes to start (the boot interleaving).
                         For what it was made a parameter for it is BINARY in the model:
                         zero, or any number above it. With execution history in the
                         database and a broker that answers at once, any start above zero
                         leaves the lifecycle tracker ``replay_required`` (finding FN-T),
                         because production's one REAL second for the tracker cannot be
                         beaten by a virtual clock that stands still while a thread
                         works. In production a start under that second is healthy. Only
                         a value well above 1 gives a verdict production shares
                         (``Runtime.zmq_starts``)
        events           'memory' (tier 1) or 'duckdb' (the real event store)
        reconcile        True: let the start-up reconciliation run, 8 s after connect
        risk_limits      the ``risk_limits`` mapping of the world's trader.yaml, over
                         ``DEFAULT_LIMITS``
        denylist         the world's trading_filters.yaml to begin with
        require_proposal_approval, approver_required_above_usd, approver_key
                         ``Trader(...)`` constructor values
        net_liquidation  None: the account stream has no NetLiquidation row
        instant          what ``Trader._order_instant()`` answers (settable later: ``world.instant``)
        pacing           True: ib_async's request throttle stays on
        quiet            False: logging stays on

    Use it as a context manager, or call ``close()``.
    """

    GAP = 0.05                  # virtual seconds between one caller's request and the next
    CALL_LIMIT = 300.0          # virtual seconds a caller request may take before it is hung
    BOOT_LIMIT = 300.0          # virtual seconds the connect handler may take to return
    THREAD_PATIENCE = 120.0     # REAL seconds the tracker's threads are given to drain
    FLUSH_HEAD_START = 0.005    # REAL seconds: how long production's flush sleeps between two looks at them ...
    FLUSH_LOOK = 0.0002         # ... and how often the world looks while it gives them that long (``flush``)
    AUDIT_PATIENCE = 120.0      # executioner._audit_timeout (see the module docstring)
    MIDNIGHT_MARGIN = 5.0       # REAL seconds before a change of date in which no world boots

    # Order-rate limits count rows of the last REAL hour, and a model run places hundreds
    # of orders in a real second: they are set not to bind unless a scenario says so.
    DEFAULT_LIMITS = {'max_open_orders': 100_000, 'max_signals_per_hour': 100_000}

    current: Optional['World'] = None       # the World that exists in this process, if one does

    @classmethod
    def abandon(cls) -> Optional['World']:
        """Close, without judging it, a World that somebody left open (a test that failed
        half way), and return it; None if there was none. One open World refuses every later
        one, so a test suite calls this after each test: one failure stays one failure."""
        leaked = cls.current
        if leaked is not None:
            leaked.close(strict=False)
        return leaked

    def __init__(self, *, positions: Optional[Mapping] = None, disposition: Disposition = PROMPT,
                 zmq_start: float = 0.0, events: str = 'memory', reconcile: bool = False,
                 risk_limits: Optional[Mapping] = None, denylist: Iterable[str] = (),
                 require_proposal_approval: bool = False, approver_required_above_usd: float = 0.0,
                 approver_key: str = '', net_liquidation: Optional[float] = 1_000_000.0,
                 instant: dt.datetime = REGULAR, pacing: bool = False, quiet: bool = True,
                 instruments: Iterable = (X, Y)):
        if Runtime.current is not None:
            # Before anything is built: a second world must not disturb the first on its way out.
            raise WorldError('a World already exists in this process; close it first')
        self.reconcile = reconcile
        self.instant = instant
        self.policy = dict(require_proposal_approval=require_proposal_approval,
                           approver_required_above_usd=approver_required_above_usd, approver_key=approver_key)
        self.trader: Optional[Trader] = None
        self.api: Any = None
        self.processes = 0                              # how many times a process has been started
        self.loop: Optional[VirtualLoop] = None
        self.runtime: Optional[Runtime] = None
        self.directory: Optional[Path] = None
        self._closed = False
        self._unended: Optional[str] = None             # why a process could not be shut down, if one could not
        self._seen: set = set()                         # ids of the loop errors the caller has been shown
        self._taken = 0                                 # how many swallowed exceptions have been taken
        self._requests = 0
        self._file_clock = 0
        try:
            fakes.wait_out_midnight(self.MIDNIGHT_MARGIN)
            self.booted_on = fakes.dates()
            # --- files: one directory per world --------------------------------------------------
            self.directory = Path(os.path.realpath(tempfile.mkdtemp(prefix='mmr-world-')))
            self.config_dir = self.directory / 'config'
            self.data_dir = self.directory / 'data'
            self.config_dir.mkdir()
            self.data_dir.mkdir()
            self.duckdb_path = str(self.data_dir / 'mmr.duckdb')
            self.history_path = str(self.data_dir / 'mmr_history.duckdb')
            self.limits = {**self.DEFAULT_LIMITS, **dict(risk_limits or {})}
            (self.config_dir / 'trader.yaml').write_text(
                "# The world's trader.yaml: what RiskLimits.load() reads at connect.\n"
                + yaml.safe_dump({'risk_limits': self.limits}, sort_keys=True))
            self.write_filter(denylist=list(denylist))
            # --- the clock, and the broker on the far side of the socket ----------------------
            self.loop = VirtualLoop()
            asyncio.set_event_loop(self.loop)
            self.gateway = SimGateway(self.loop, ACCOUNT, instruments, net_liquidation=net_liquidation,
                                      disposition=disposition)
            for instrument, quantity in dict(positions or {}).items():
                self.gateway.seed_position(getattr(instrument, 'conid', instrument), quantity)
            self.loop.listen(HOST, PORT, self.gateway)
            # --- everything that is replaced, in one place -------------------------------------
            runtime = Runtime(self.loop, self.config_dir, zmq_start=zmq_start, events=events,
                              pacing=pacing, quiet=quiet)
            runtime.__enter__()
            self.runtime = runtime                      # from here on there is something to put back
            World.current = self
            self.boot()
        except BaseException:
            self.close(strict=False)
            raise

    def __enter__(self) -> 'World':
        return self

    def __exit__(self, exc_type, _exc, _traceback) -> None:
        self.close(strict=exc_type is None)             # a failure in the body is not masked by a second one

    # ------------------------------------------------------------------ the process

    def constructor_arguments(self) -> dict:
        """Every argument of ``Trader.__init__``, as this world states it.

        ``gateway_lost_after_s`` is 0: the trader's half of the gateway recovery is OFF in a
        World (production's own "nothing is assessed or written"). With it on, every process
        would start a ``gateway-marker`` thread and write a statement file outside the world,
        and its shutdown would wait for that thread on the wall clock. The recovery is not on
        the order path, and the model says nothing about it.

        ``opening_quote_max_age_s`` is production's default (decision 7: a rule and a setting
        that no order path asks yet). ``trader_config`` and ``config_findings`` are what the
        Container hands a Trader: the file it read (the world's own trader.yaml, which
        ``TRADER_CONFIG`` names) and what production's own rule finds in that file.

        ``ib_market_data_type`` is production's default, 3 (owner decision 33, D62: the type
        every connection was always set to is a named setting now; a value that is not one of
        the four is one more finding, and a World has none)."""
        return dict(
            ib_server_address=HOST, ib_server_port=PORT, trading_runtime_ib_client_id=CLIENT_ID,
            ib_account=ACCOUNT, duckdb_path=self.duckdb_path, universe_library='Universes',
            zmq_pubsub_server_address=NO_ZMQ, zmq_pubsub_server_port=0,
            zmq_rpc_server_address=NO_ZMQ, zmq_rpc_server_port=0,
            zmq_strategy_rpc_server_address=NO_ZMQ, zmq_strategy_rpc_server_port=0,
            zmq_messagebus_server_address=NO_ZMQ, zmq_messagebus_server_port=0,
            history_duckdb_path=self.history_path, paper_trading=True, simulation=False,
            proposal_ttl_hours=24.0, gateway_lost_after_s=0.0,
            opening_quote_max_age_s=quote_usability.DEFAULT_MAX_AGE_S, ib_market_data_type=3,
            config_findings=self.config_findings(), trader_config=str(self.config_dir / 'trader.yaml'),
            **self.policy)

    def config_findings(self) -> tuple:
        """What production's Container finds in the world's trader.yaml that nothing understands
        (owner decision 15, BUG-90): its own loader and its own rule, on the file as it is
        written. A Trader that is handed a finding refuses every opening, so a world whose
        file had one would be a world in which nothing opens: the file a World writes has none,
        and a test holds that."""
        with open(self.config_dir / 'trader.yaml') as stream:
            document, duplicates = container.load_recording_duplicates(stream)
        return config_findings.config_findings(document or {}, config_findings.KNOWN_TOP_LEVEL_KEYS,
                                               config_findings.LIMIT_NAMES, duplicates)

    def boot(self) -> None:
        """Start a process: construct a ``Trader`` and call production's ``connect()``.

        It returns when the connect handler production runs for a new connection has
        returned: the start-up sync is over, in whatever state it ended. With a broker
        that answers, that takes no virtual time beyond what the ZMQ servers take.

        A boot is a step, and ends as every step does: with the lifecycle tracker
        flushed, once, after the handler is over (STEP BOUNDARIES in the module docstring)."""
        if self.trader is not None:
            raise WorldError('a process is already running in this world: restart() ends it first')
        if self._unended is not None:
            raise BootIncomplete(
                f'a process of this world could not be shut down ({self._unended}). The world ended what it '
                f'could of it (its socket, its tracker\'s threads, its tasks, its journals). Whatever periodic '
                f'jobs such a shutdown did not dispose of are timers on the loop, like the broker\'s own: they '
                f'cannot be told apart, and could act beside the next process. None is started in this world')
        if not self.gateway.listening:
            raise BootIncomplete(
                'the gateway is down. A process that starts now retries on the wall clock, with jitter '
                '(backoff), and this world does not model that: start the gateway first')
        if any(session.up and session.client_id == CLIENT_ID for session in self.gateway.sessions):
            raise BootIncomplete(
                f'client id {CLIENT_ID} still has a session at the gateway: a process that starts now is '
                f'refused (326) and retries on the wall clock')
        trader = Trader(**self.constructor_arguments())
        trader._order_instant = self._order_instant
        trader._quote_clock = _real_time.time
        if not self.reconcile:
            trader._startup_reconciled = True
        self.runtime.watch_tracker(trader.order_tracker)    # a tap: the waits production loses to the machine
        self.trader = trader
        self.processes += 1
        try:
            trader.connect()                            # <<< the production method
            trader.executioner._audit_timeout = self.AUDIT_PATIENCE
            trader.executioner._cancel_log_clock = self.runtime.clock.monotonic
            self.api = trader.zmq_rpc_server.instance   # the TraderServiceApi connect() built for its RPC server
            self._drive(self.loop.settle)
            try:
                self._drive(lambda: self.loop.run(self._connect_handler_returns(trader), self.BOOT_LIMIT))
            except LoopError as error:
                raise BootIncomplete(f'the connect handler had not returned {self.BOOT_LIMIT:g}s after '
                                     f'connect() did: {error}') from error
            self.flush()
        except BaseException:
            # A process that did not come up is not left half alive: whatever it started
            # is ended, and the failure that is reported is the boot's own.
            with contextlib.suppress(Exception):
                self._end_process()
            raise

    async def _connect_handler_returns(self, trader: Trader) -> None:
        # Production's own flag: True from the moment connected_event() starts doing its work
        # until its ``finally``. By now it has started (connect() ran the loop three times).
        while trader._in_connected_event:
            await asyncio.sleep(self.GAP)

    def _order_instant(self) -> dt.datetime:
        return self.instant

    def _end_process(self) -> None:
        """The process ends: production's ``shutdown()``, and then nothing of it is left.

        A ``shutdown()`` that FAILS is raised, as it is (production's entry point would only
        have logged it). The world still ends what it can of that process, as an operating
        system would: its socket and the lifecycle tracker's threads, which the shutdown
        did not get to, then its tasks and its journals. It cannot end whatever periodic
        jobs such a shutdown did not dispose of (they are timers on the loop, like the
        broker's own), so no other process is started in such a world (``boot``)."""
        trader, self.trader, self.api = self.trader, None, None
        if trader is None:
            return
        try:
            self._drive(lambda: self.loop.run(trader.shutdown(), self.CALL_LIMIT))   # <<< the production coroutine
        except BaseException as error:
            self._unended = f'{type(error).__name__}: {error}'
            # Its socket must not outlive it either. Left connected, its ``IB`` disconnects
            # itself whenever it is garbage-collected, and ib_async then cancels whatever
            # synchronous call another ``IB`` of the process is in: a LATER world's connect.
            self.runtime.close_process_sockets()
            tracker = getattr(trader, 'order_tracker', None)
            if tracker is not None:
                tracker.close()                         # its threads must not outlive a shutdown that failed
            raise
        finally:
            # Whatever the process left on the loop dies with it: a reconnect loop in its
            # backoff, the delayed reconciliation. Left alone it would act later, under the
            # same client id as the process that replaces it.
            self.loop.cancel_pending()
            self._drive(self.loop.settle)
            self.runtime.process_ended()            # its journals are closed, and nothing here holds it
            fakes.forget_process_state()

    def restart(self, zmq_start: Optional[float] = None) -> None:
        """The process is shut down and a new one is started on the same files. The broker
        keeps every order and every position. ``zmq_start``: the new process's own."""
        self._end_process()
        if zmq_start is not None:
            self.runtime.zmq_start = float(zmq_start)
        self.boot()

    # ------------------------------------------------------------------ moving the world

    def _drive(self, move):
        """Run the loop, and remember that the caller was shown whatever the loop raised."""
        try:
            return move()
        except LoopError as error:
            self._seen.add(id(error))
            raise

    def flush(self, patience: Optional[float] = None) -> None:
        """Wait for the lifecycle tracker's threads to finish what the last events queued:
        the journal rows, and the audit rows delivered to the event store.

        The wait is production's own ``flush``, asked once, and it alone says whether the
        threads have finished. It looks at them, and if they are still at work it sleeps
        5 ms of REAL time before it looks again, however little they had left: a step that
        queued anything cost those 5 ms, twice over for an order that was placed and then
        ended (two fifths of a caller step, measured). So the threads are given a head
        start first: for at most the 5 ms production would have slept anyway, the world
        looks every fifth of a millisecond at the two things production's flush looks at,
        and hands over as soon as both are done. What is waited FOR is unchanged, and so is
        who decides; only how soon a finished thread is noticed."""
        trader = self.trader
        if trader is None:
            return
        patience = self.THREAD_PATIENCE if patience is None else patience
        self._head_start(trader.order_tracker)
        if not trader.order_tracker.flush(timeout=patience):
            raise TrackerStalled(
                f'the lifecycle tracker had not drained after {patience:g}s of real time '
                f'(health: {trader.order_tracker.health})')

    def _head_start(self, tracker) -> None:
        """Up to ``FLUSH_HEAD_START`` real seconds for the tracker's threads to finish, looked
        at every ``FLUSH_LOOK``. It decides nothing: production's flush is asked next, whatever
        this saw (``flush``). The two things looked at are the two production's flush looks
        at: observations not yet journaled, and journaled rows not yet delivered."""
        deadline = _real_time.perf_counter() + self.FLUSH_HEAD_START
        while tracker.health['pending'] or tracker._pending_outbox():
            if _real_time.perf_counter() >= deadline:
                return
            _real_time.sleep(self.FLUSH_LOOK)

    def settle(self) -> None:
        """Everything that is due at this instant happens. No time passes."""
        self._drive(self.loop.settle)
        self.flush()

    def advance(self, seconds: float) -> None:
        """``seconds`` of virtual time pass."""
        self._drive(lambda: self.loop.advance(seconds))
        self.flush()

    def arrive(self) -> None:
        """The next caller arrives: callers come ``GAP`` apart, so that an answer the broker
        is late with is still outstanding when the next request is made."""
        self.advance(self.GAP)

    def call(self, awaitable, limit: Optional[float] = None):
        """Run one caller request to its answer; ``CallHung`` past ``limit`` virtual seconds."""
        try:
            result = self._drive(lambda: self.loop.run(awaitable, self.CALL_LIMIT if limit is None else limit))
        except BaseException:
            with contextlib.suppress(WorldError):       # the call's own failure is the one to report
                self.flush()
            raise
        self.flush()
        return result

    def exchange(self, method: str, *args, **kwargs) -> dict:
        """One RPC to the service, as a client makes it, without the socket: the REPLY, as
        the client unpacks it (``{'req_id', 'result', 'error'}``, or the error reply).

        The request is packed as production's client packs it and handed to the RPC
        server ``connect()`` built, whose own dispatch does the rest (the codec, the
        refusal of anything that is not a registered ``@rpcmethod``, the handler in a task
        on the loop, the error reply). The reply is unpacked, and is a reply to THIS
        request or is refused. What is raised here is therefore never the service's
        answer: there is no process, the request could not be packed, the dispatch hung,
        sent no reply or was not serving, the reply could not be unpacked, or it is the
        reply to something else. An answer that says the handler failed is RETURNED, as
        the reply it is: whoever asked decides what its client makes of it (``request``;
        the SDK bridge, which has to tell the two apart)."""
        if self.trader is None:
            raise WorldError('no process is running in this world')
        self._requests += 1
        request_id = f'w{self._requests}'
        payload = pack({'method': method, 'args': args, 'kwargs': kwargs, 'req_id': request_id})
        reply = unpack(self.call(self.trader.zmq_rpc_server.dispatch(payload)))
        if not isinstance(reply, dict) or reply.get('req_id') != request_id:
            raise WorldError(f'the reply to request {request_id} is not a reply to it: {reply!r}')
        return reply

    def request(self, method: str, *args, **kwargs):
        """One RPC to the service, as a client makes it, without the socket (``exchange``):
        the result of the reply is returned, and an error reply is raised as the exception
        production's client raises for it."""
        reply = self.exchange(method, *args, **kwargs)
        if reply.get('error'):
            raise fakes.reconstruct_rpc_error(reply.get('exc_type', 'Exception'), reply.get('exc_args', ()))
        return reply.get('result')

    # ------------------------------------------------------------------ the world's files and seams

    def _edited(self, path: Path) -> None:
        """The file was edited. Edits are a second apart, as an operator's are: production
        notices a change by the file's time stamp and size, and two writes inside one tick
        of a coarse file-system clock would otherwise look like none."""
        self._file_clock = max(self._file_clock + 1_000_000_000, path.stat().st_mtime_ns)
        os.utime(path, ns=(self._file_clock, self._file_clock))

    def write_filter(self, **rules) -> None:
        """Rewrite the world's trading_filters.yaml (``denylist=[...]``, ``allowlist=[...]`` ...)
        with production's own writer, as ``mmr filter deny`` does. The running service
        re-reads it before its next order."""
        path = self.config_dir / 'trading_filters.yaml'
        TradingFilter(**rules).save(str(path))
        self._edited(path)

    def restore_marker(self, present: bool = True) -> None:
        """Put the restore marker beside the database, or take it away."""
        path = self.data_dir / RESTORE_MARKER
        if present:
            path.write_text(json.dumps({
                'version': 1, 'snapshot_id': 'world', 'restored_at': REGULAR.isoformat(),
                'status': 'BROKER_RECONCILIATION_REQUIRED',
                'reason': 'Per-database snapshot interval and post-snapshot broker activity must be reconciled.'}))
        else:
            path.unlink(missing_ok=True)

    # ------------------------------------------------------------------ what is looked at

    @property
    def ib(self):
        """The ib_async client the process holds NOW (production builds a new one at every reconnect)."""
        return self.trader.client.ib

    def take_swallowed(self) -> list:
        """The exceptions the code under test swallowed since this was last asked
        (``runtime.Swallowed``). Whoever takes them answers for them.

        A task that ended with an exception nobody has retrieved is among them from the
        first time this is asked after it ended, whoever still holds the task: no garbage
        collector is waited for (``Runtime.swallowed``)."""
        swallowed = self.runtime.swallowed
        found = swallowed[self._taken:]
        self._taken = len(swallowed)
        return found

    def faults(self) -> list:
        """What is wrong with this world as a HARNESS, in words; empty if nothing is."""
        problems = [str(violation) for violation in list(self.runtime.violations) + list(SENTRY.violations)]
        problems += [f'the loop raised {type(error).__name__} and nobody was shown it: {error}'
                     for error in self.loop.raised if id(error) not in self._seen]
        problems += [f'the machine, not the code: at {at:g}s production gave the lifecycle tracker\'s threads '
                     f'{timeout:g}s of REAL time and they had not finished, though they were running and '
                     f'reported no error. What followed was decided by the machine; this world is void'
                     for timeout, at in self.runtime.starved]
        try:
            self.gateway.check(*self.runtime.every_client)     # of every process, the ended ones included
        except GatewayFault as fault:
            problems.append(f'the simulated gateway: {fault}')
        return problems

    def check(self) -> None:
        """Raise ``WorldFault`` if anything is wrong with this world as a harness."""
        problems = self.faults()
        if problems:
            raise WorldFault('; '.join(problems))

    # ------------------------------------------------------------------ the end

    def close(self, strict: bool = True) -> None:
        """End the process, put everything back, remove the directory. With ``strict``,
        raise ``WorldFault`` for anything that went wrong and nobody had looked at."""
        if self._closed:
            return
        self._closed = True
        if World.current is self:
            World.current = None
        problems: list = []
        interrupted: list = []
        built = self.loop is not None and self.runtime is not None

        def attempt(step, what: str) -> None:
            try:
                step()
            except Exception as error:              # noqa: BLE001 - every step runs; all of it is reported
                problems.append(f'{what}: {type(error).__name__}: {error}')
            except BaseException as error:          # Ctrl-C: finish putting things back, then let it go on
                interrupted.append(error)

        def untaken() -> list:
            return [f'an exception was swallowed and nobody took it: {entry}' for entry in self.take_swallowed()]

        if built:
            attempt(self._end_process, 'the process could not be shut down')
            problems += self.faults()
            problems += untaken()
            if fakes.dates() != self.booted_on:
                problems.append(str(CrossedMidnight(
                    f'the date changed while this world existed ({self.booted_on} -> {fakes.dates()})')))
        if self.loop is not None:
            attempt(self.loop.finish, 'the loop could not be finished')
            asyncio.set_event_loop(None)                # as asyncio.run() leaves the thread: with no loop
            if built:
                problems += untaken()                   # what finishing the loop itself brought out
        if self.runtime is not None:
            attempt(lambda: self.runtime.__exit__(None, None, None), 'something could not be put back')
            # Whatever the teardown itself reached for is on the Runtime's record by now.
            problems += [str(violation) for violation in self.runtime.violations
                         if str(violation) not in problems]
            fakes.forget_process_state()
        if self.directory is not None:
            shutil.rmtree(self.directory, ignore_errors=True)
            if self.directory.exists():
                problems.append(f'the world\'s directory could not be removed: {self.directory}')
        if interrupted:
            raise interrupted[0]
        if strict and problems:
            raise WorldFault('this world did not end clean: ' + '; '.join(problems))
