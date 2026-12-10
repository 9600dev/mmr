"""Virtual time for the execution model: one clock per world, and it only jumps.

``VirtualLoop`` is a stock ``asyncio.SelectorEventLoop`` in every respect but
four, each done through public asyncio API:

* ``time()`` returns a number this module owns.
* The SELECTOR it is constructed with decides what "waiting" means. asyncio
  asks its selector to wait ``t`` seconds exactly when nothing is runnable and
  the next timer is ``t`` away; this selector answers by adding ``t`` to the
  clock instead of sleeping. So an 8 s broker wait costs microseconds, and
  which of two deadlines fires first is decided by their values, never by the
  machine's load. There is no per-pass nudge: the clock moves only by a jump
  to a timer.
* ``call_at`` keeps timers that share one deadline in a bucket and runs the
  bucket in SCHEDULING order. asyncio itself promises nothing for equal
  deadlines ("it is undefined which will be called first") and its heap runs
  three of them as 0, 2, 1. Under a real clock two deadlines are never equal;
  under this one they are equal all the time.
* ``run_in_executor`` (so ``to_thread``) hands the work to the executor itself
  and keeps the executor's own future, because that is the only thing that
  says when the WORK has ended.

Threads cannot lose to virtual time: offloaded work is counted from the moment
it is handed over until the work itself has ended, and while any is in flight
the selector REALLY waits for it and the clock does not move, whichever
executor it was handed to. Cancelling the await does not end the count: a
thread that is still working is still working, whoever stopped waiting for it.
(Work that is cancelled before a thread took it never runs, and stops counting
at once. WHETHER a thread had taken it by then is the one thing here that is
the machine's business: that race is real, between two real threads, and the
loop does not hide it. The virtual schedule is the same either way.)

A loop like this never hangs silently. What a real loop would do by blocking
for ever, this one names:

    Deadlock       nothing runnable, no timer pending, no thread working
    Livelock       ``SPIN_LIMIT`` passes without the clock moving
    ThreadStalled  offloaded work not back within ``THREAD_PATIENCE`` REAL seconds
    CallHung       a caller request (``run()``) unanswered after its bound in
                   VIRTUAL seconds. Periodic timers (a pulse, a probe) mean the
                   loop is never idle, so an unbounded await would otherwise
                   spin through virtual time without end. This one is a
                   verdict about the code under test, not a harness error.
                   A loop the code under test runs by itself
                   (``run_until_complete``) has the same protection at
                   ``HORIZON`` virtual seconds.

Each of them is an ordinary ``Exception``, and the code under test may well
catch ``Exception`` around a loop it runs itself. So every one the loop raises
is also kept (``VirtualLoop.raised``): a harness compares that record at its
step boundaries, and an error that was swallowed is still an error.

These names are the ONLY protection against a loop that spins. A pytest
timeout is not one: it raises inside whatever callback is running, and asyncio
hands an exception raised by a callback to the loop's exception handler and
carries on (so does this loop, which runs its timers the same way). With
``Livelock`` taken out, a spinning run was still spinning ten minutes after
its 25 s pytest timeout.

The two clocks at the bottom of the file are what production modules and the
caller's own code are given in place of the ``time`` module. (The ib_async
client makes one decision of its own on the wall clock;
``wire.client_on_virtual_time`` moves that one.)

CPython coupling. Public API only (no ``_ready``, no ``_scheduled``, no
``_run_once``), plus ONE assumption: how the loop computes the timeout it hands
its selector. ``check_interpreter()`` states that assumption as assertions and
is run, once per process, before the first ``VirtualLoop`` is built; an
interpreter that behaves otherwise raises ``InterpreterMismatch`` there instead
of producing a quietly different schedule.

Nothing in this module imports ``trader``.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import contextvars
import math
import selectors
import threading
import time as _real_time
from typing import Any, Callable, Iterator, Optional

__all__ = [
    'CallHung', 'CallerClock', 'Deadlock', 'InterpreterMismatch', 'Livelock', 'LoopError',
    'ThreadStalled', 'VirtualClock', 'VirtualLoop', 'check_interpreter', 'virtual_loop',
]


# ---------------------------------------------------------------------------
# What a stuck loop is called
# ---------------------------------------------------------------------------

class LoopError(RuntimeError):
    """The loop cannot go on. Every subclass names why; none is a pytest timeout."""


class Deadlock(LoopError):
    """Nothing is runnable, no timer is pending, no thread is working."""


class Livelock(LoopError):
    """A callback keeps re-arming itself for the instant it runs at."""


class ThreadStalled(LoopError):
    """Work handed to a thread did not come back within the real-time patience."""


class InterpreterMismatch(LoopError):
    """This interpreter's asyncio does not hand its selector the timeout the loop relies on."""


class CallHung(LoopError):
    """A call did not answer although virtual time ran past its bound.

    ``limit`` is the bound in virtual seconds; ``waiting_at`` is where the
    coroutine was suspended when the bound passed (innermost await first), read
    before the call was cancelled.
    """

    def __init__(self, limit: float, waiting_at: tuple = (), what: str = 'the call'):
        self.limit = limit
        self.waiting_at = tuple(waiting_at)
        where = f'; it was waiting at {self.waiting_at[0]}' if self.waiting_at else ''
        super().__init__(f'{what} had not answered after {limit:g}s of virtual time{where}')


class _Idle(Exception):
    """settle(): nothing more can run at this instant. Never leaves this module."""


# ---------------------------------------------------------------------------
# Timers that share a deadline
# ---------------------------------------------------------------------------

class _Bucket:
    """Every timer scheduled for one instant, in the order they were scheduled."""

    __slots__ = ('loop', 'when', 'handle', 'timers', 'live')

    def __init__(self, loop: 'VirtualLoop', when: float):
        self.loop = loop
        self.when = when
        self.handle: Optional[asyncio.TimerHandle] = None    # asyncio's one timer for this instant
        self.timers: list = []
        self.live = 0

    def forget(self) -> None:
        """One of the bucket's timers was cancelled before the bucket fired."""
        self.live -= 1
        if self.live <= 0 and self.handle is not None:
            # Nothing is left to run at this instant, so asyncio must not wait for
            # it: a cancelled timer at the head of its queue is dropped, never
            # slept on, and the clock must not visit an instant where nothing happens.
            self.handle.cancel()
            self.handle = None
            self.loop._vdrop(self)


class _Timer(asyncio.TimerHandle):
    """What ``VirtualLoop.call_at`` returns: a ``TimerHandle`` the loop keeps in a bucket.

    asyncio never has it in its own queue (its ``_scheduled`` stays False), so
    cancelling one does not disturb asyncio's count of cancelled timers.
    """

    __slots__ = ('_vbucket', '_vcall')

    def __init__(self, when, callback, args, loop, context, bucket: _Bucket):
        super().__init__(when, callback, args, loop, context)
        self._vbucket: Optional[_Bucket] = bucket
        self._vcall: Optional[tuple] = (callback, args, context)

    def cancel(self) -> None:
        bucket, self._vbucket = self._vbucket, None
        self._vcall = None
        super().cancel()
        if bucket is not None:
            bucket.forget()


# ---------------------------------------------------------------------------
# The selector: where waiting becomes a jump
# ---------------------------------------------------------------------------

class _JumpingSelector(selectors.BaseSelector):
    """What asyncio is given in place of a selector.

    Registration goes straight to a real selector (asyncio's own wake-up pipe
    lives there, and that is how a thread's result reaches the loop). Only
    ``select`` is different.
    """

    loop: 'VirtualLoop'                         # set by the loop as soon as it exists

    def __init__(self):
        self._real = selectors.DefaultSelector()
        self._map = self._real.get_map()        # a live view; its length is the number of registered fds

    def register(self, fileobj, events, data=None):
        return self._real.register(fileobj, events, data)

    def unregister(self, fileobj):
        return self._real.unregister(fileobj)

    def modify(self, fileobj, events, data=None):
        return self._real.modify(fileobj, events, data)

    def get_key(self, fileobj):
        return self._real.get_key(fileobj)

    def get_map(self):
        return self._map

    def close(self) -> None:
        self._real.close()

    def select(self, timeout=None):
        loop = self.loop
        if loop.waits is not None:
            loop.waits.append(timeout)
        # The real poll is a system call. It is needed only when something outside
        # the loop may have happened: a thread posted (the byte in the wake-up pipe
        # has to be read), offloaded work is in flight, or the code under test
        # registered a descriptor of its own.
        if loop._vposted or loop._voffloaded or loop._vpolling or len(self._map) != loop._vown_fds:
            loop._vposted = False
            events = self._real.select(0)
        else:
            events = []
        if timeout is not None and timeout <= 0:
            # Something is runnable now, or the loop is stopping: no time passes.
            loop._vspin()
            return events
        if events:
            return events
        # Nothing is runnable at this instant.
        if loop._voffloaded:
            events = self._real.select(loop.THREAD_PATIENCE)       # a thread will post back
            if not events and loop._voffloaded:
                raise loop._vfail(ThreadStalled(
                    f'work handed to a thread did not come back within {loop.THREAD_PATIENCE:g}s of real time'))
            return events
        if loop._vhold:
            raise _Idle                 # settle(): everything runnable at this instant has run
        if timeout is None:
            raise loop._vfail(Deadlock(
                'nothing is runnable, no timer is pending and no thread is working: the code under '
                'test is waiting, without a bound, for something that will never arrive'))
        horizon = loop._vhorizon
        if horizon is not None and loop._vnow + timeout > horizon:
            raise loop._vfail(CallHung(
                loop.HORIZON, what='a loop the code under test ran by itself (run_until_complete)'))
        loop._vnow += timeout                                      # jump to the next timer
        loop._vspins = 0
        return events


# ---------------------------------------------------------------------------
# The loop
# ---------------------------------------------------------------------------

class VirtualLoop(asyncio.SelectorEventLoop):
    """An asyncio event loop whose clock is a number.

    The three ways a test moves the world:

        settle()         run everything runnable at this instant; no time passes
        advance(s)       let ``s`` virtual seconds pass, running what falls due
        run(coro, limit) run one caller request to its answer, at most ``limit``
                         virtual seconds, else ``CallHung``

    ``listen(host, port, listener)`` registers what ``create_connection`` dials;
    that call never opens a real socket.
    """

    START = 100_000.0           # see ``time()``: deadlines are hit exactly from here
    LONGEST_JUMP = 86_400.0     # the most asyncio asks its selector to wait in one go (``check_interpreter``)
    SPIN_LIMIT = 2_000_000      # passes without the clock moving before Livelock
    THREAD_PATIENCE = 120.0     # REAL seconds before ThreadStalled
    HORIZON = 86_400.0          # VIRTUAL seconds one run_until_complete of the code's own may span

    def __new__(cls, start: float = START, *, epoch: Optional[float] = None, _checked: bool = False):
        # Before there is a loop at all: a start that is refused, or an interpreter that fails
        # the check, leaves no half-built loop behind for the garbage collector to complain about.
        if not start >= cls.LONGEST_JUMP:
            raise ValueError(
                f'the clock cannot start at {start!r}: nearer to zero than the longest jump '
                f'({cls.LONGEST_JUMP:g}s) it could land an instant past a deadline (see VirtualLoop.time)')
        if not _checked:
            _ensure_interpreter()
        return super().__new__(cls)

    def __init__(self, start: float = START, *, epoch: Optional[float] = None, _checked: bool = False):
        # Named so that nothing collides with an attribute of asyncio's own loop.
        self._vnow = float(start)
        self._vstart = float(start)
        self._vepoch = _real_time.time() if epoch is None else float(epoch)
        self._vdriver = threading.get_ident()
        self._voffloaded = 0            # work handed to a thread that has not itself ended yet
        self._vexecutor: Optional[concurrent.futures.Executor] = None     # the default executor, once there is one
        self._vexecutor_closed = False  # shutdown_default_executor() has been called
        self._vhold = False             # settle(): do not move the clock
        self._vhorizon: Optional[float] = None    # how far the run in progress may move the clock
        self._vspins = 0                # passes since the clock last moved
        self._vposted = False           # a thread used call_soon_threadsafe since the last real poll
        self._vpolling = False          # poll the real selector on every pass (signal handlers)
        self._vbuckets: dict = {}
        self._vlisteners: dict = {}
        self._vraised: list = []        # every LoopError this loop has raised, caught or not
        self.waits: Optional[list] = None   # set to a list to record every timeout asyncio asks for
        selector = _JumpingSelector()
        super().__init__(selector)
        selector.loop = self
        self._vselector = selector
        self._vown_fds = len(selector.get_map())    # asyncio's wake-up pipe

    # -- the clock ---------------------------------------------------------------

    def time(self) -> float:
        """Virtual seconds. Starts at ``START`` and only ever jumps to a timer.

        Every landing is exact, and what guarantees it is where the clock
        starts. A jump is ``now + (when - now)``. asyncio never asks for more
        than ``LONGEST_JUMP`` in one go, so on a clock that reads at least
        that much ``when`` is at most twice ``now``: the subtraction is then
        computed without rounding (Sterbenz) and the sum is ``when`` itself.
        Near zero it is not. From a clock at 3e-16 a timer for 1.5000000000000002
        is reached by a jump of 1.5 that lands on 1.5000000000000004, one step
        PAST its deadline, and no later pass can take that back. (A landing one
        step short is the harmless case: ``_vfire`` does not run a timer early,
        and the next jump is exact.) So a clock may not start below
        ``LONGEST_JUMP``."""
        return self._vnow

    @property
    def start(self) -> float:
        return self._vstart

    def elapsed(self) -> float:
        """Virtual seconds since the loop was built."""
        return self._vnow - self._vstart

    def wall(self) -> float:
        """Unix seconds on the virtual clock: ``epoch`` (by default the real wall
        clock when the loop was built) plus the virtual time elapsed since. The
        calendar date therefore stays real; only waiting is virtual."""
        return self._vepoch + (self._vnow - self._vstart)

    def on_driver_thread(self) -> bool:
        """Is the caller the thread that built (and drives) this loop?"""
        return threading.get_ident() == self._vdriver

    @property
    def raised(self) -> tuple:
        """Every ``LoopError`` this loop has raised, oldest first, whether or not anything
        caught it. They are ordinary exceptions: ``except Exception`` around a loop the code
        under test runs by itself swallows a ``Deadlock`` like any other. A harness reads
        this at its step boundaries so that a swallowed one is still seen."""
        return tuple(self._vraised)

    def _vfail(self, error: LoopError) -> LoopError:
        """Put ``error`` on record and hand it back to be raised."""
        self._vraised.append(error)
        return error

    def _vspin(self) -> None:
        self._vspins += 1
        if self._vspins > self.SPIN_LIMIT:
            raise self._vfail(Livelock(
                f'the loop ran {self._vspins} passes without the clock moving: a callback keeps '
                f're-arming itself for the instant it runs at'))

    # -- timers: deadline order, ties in scheduling order ----------------------------

    def call_at(self, when, callback, *args, context=None):
        """As ``loop.call_at``, with one promise asyncio does not make: timers for
        the same instant run in the order they were scheduled."""
        if when is None:
            raise TypeError('when cannot be None')
        if self.is_closed():
            raise RuntimeError('Event loop is closed')
        if context is None:
            context = contextvars.copy_context()
        bucket = self._vbuckets.get(when)
        if bucket is None:
            bucket = self._vbuckets[when] = _Bucket(self, when)
            bucket.handle = super().call_at(when, self._vfire, bucket)
        timer = _Timer(when, callback, args, self, context, bucket)
        bucket.timers.append(timer)
        bucket.live += 1
        return timer

    def _vdrop(self, bucket: _Bucket) -> None:
        if self._vbuckets.get(bucket.when) is bucket:
            del self._vbuckets[bucket.when]

    def _vfire(self, bucket: _Bucket) -> None:
        """asyncio's one timer for an instant: run that instant's timers in order."""
        if bucket.when > self._vnow:
            # asyncio calls a timer due a little BEFORE its deadline (inside its clock
            # resolution, a nanosecond). On this clock a timer never runs early, by
            # however little, so every callback reads a clock at or past its deadline.
            bucket.handle = super().call_at(bucket.when, self._vfire, bucket)
            return
        self._vdrop(bucket)             # a timer armed from here for this same instant starts a new bucket
        bucket.handle = None
        timers = bucket.timers
        for position, timer in enumerate(timers):
            call = timer._vcall
            if call is None:            # cancelled, perhaps by a timer that ran a moment ago
                continue
            timer._vcall = timer._vbucket = None
            callback, args, context = call
            try:
                context.run(callback, *args)
            except (SystemExit, KeyboardInterrupt):
                self._vrequeue(bucket.when, timers[position + 1:])     # the rest of this instant is not lost
                raise
            except BaseException as exc:    # exactly what asyncio does with a callback that raises
                self.call_exception_handler({
                    'message': f'Exception in callback {callback!r}', 'exception': exc, 'handle': timer})

    def _vrequeue(self, when, timers: list) -> None:
        """Put back the timers of an instant whose firing was interrupted, ahead of any that
        were armed for that instant meanwhile."""
        waiting = [timer for timer in timers if timer._vcall is not None]
        if not waiting:
            return
        bucket = self._vbuckets.get(when)
        if bucket is None:
            bucket = self._vbuckets[when] = _Bucket(self, when)
            bucket.handle = super().call_at(when, self._vfire, bucket)
        bucket.timers[:0] = waiting
        bucket.live += len(waiting)
        for timer in waiting:
            timer._vbucket = bucket

    # -- threads cannot lose to virtual time ------------------------------------------

    def set_default_executor(self, executor) -> None:
        super().set_default_executor(executor)
        self._vexecutor = executor

    def run_in_executor(self, executor, func, *args):
        """As ``loop.run_in_executor``, with the work COUNTED until the work itself has ended.

        What the caller awaits is asyncio's future; what is counted is the
        executor's. They end apart when the await is cancelled (a timeout, a
        hung call being cancelled, a kill point): asyncio's future is done at
        once, and the thread goes on working. Counted by asyncio's future, the
        clock would run on under a thread that is still writing a journal, and
        which of the two finished first would again depend on the machine.

        The executor's future ends when the function returns or raises, or
        when it is cancelled before any thread took it (it then never runs).

        This is asyncio's own ``run_in_executor`` written out with public API
        (``executor.submit`` and ``asyncio.wrap_future``), because asyncio keeps
        the executor's future to itself. Its debug-mode check that ``func`` is
        not a coroutine function is the one thing not repeated.
        """
        if self.is_closed():
            raise RuntimeError('Event loop is closed')
        if executor is None:
            if self._vexecutor_closed:
                raise RuntimeError('Executor shutdown has been called')
            executor = self._vexecutor
            if executor is None:        # what asyncio builds by default, set through its public setter
                executor = concurrent.futures.ThreadPoolExecutor(thread_name_prefix='asyncio')
                self.set_default_executor(executor)
        work = executor.submit(func, *args)
        future = asyncio.wrap_future(work, loop=self)
        self._voffloaded += 1
        # Registered AFTER asyncio's own callback on ``work``: the result is posted to the loop
        # first and the count is released second, so the loop cannot see "no thread working"
        # while the answer of the last one is still on its way.
        work.add_done_callback(self._vwork_ended)
        return future

    def _vwork_ended(self, _work) -> None:
        """Called by the executor: in its thread when the work has ended, in the cancelling
        thread when the work was cancelled before it began."""
        try:
            self.call_soon_threadsafe(self._voffload_done)
        except RuntimeError:            # the loop was closed under work that was still running
            pass

    def _voffload_done(self) -> None:
        self._voffloaded -= 1

    @contextlib.contextmanager
    def offloading(self) -> Iterator[None]:
        """Declare that a thread this loop did not start owes it a wake-up.

        Inside the block the clock does not move while nothing is runnable: the
        selector waits, in real time, for ``call_soon_threadsafe``. For work the
        loop cannot count by itself (anything not sent through
        ``run_in_executor``)."""
        self._voffloaded += 1
        try:
            yield
        finally:
            self._voffloaded -= 1

    def call_soon_threadsafe(self, callback, *args, context=None):
        handle = super().call_soon_threadsafe(callback, *args, context=context)
        self._vposted = True            # set AFTER the wake-up byte is written: the next pass reads it
        return handle

    def add_signal_handler(self, sig, callback, *args):
        self._vpolling = True           # a signal arrives as a byte in the wake-up pipe
        return super().add_signal_handler(sig, callback, *args)

    async def shutdown_default_executor(self, timeout=None):
        self._vexecutor_closed = True
        # asyncio joins the executor on a helper thread that posts back when done. That
        # thread is not offloaded work the loop could count by itself, and the join can
        # take real time (work somebody handed straight to the executor).
        with self.offloading():
            await super().shutdown_default_executor(timeout)

    # -- connections: in memory, never the network ------------------------------------------

    def listen(self, host: str, port: int, listener: Any) -> None:
        """Register what ``create_connection(host, port)`` reaches.

        ``listener.connect(loop, protocol)`` returns the client's transport, or
        raises ``ConnectionRefusedError`` when it is not accepting."""
        self._vlisteners[(host, int(port))] = listener

    def unlisten(self, host: str, port: int) -> None:
        self._vlisteners.pop((host, int(port)), None)

    async def create_connection(self, protocol_factory, host=None, port=None, **_ignored):
        """An in-memory connection to a registered listener.

        Anything else is refused: code that dials out this way (ib_async does)
        cannot reach the network from this loop, whatever address it was
        configured with. This is the ONE way out that is replaced. The loop's
        other ones (``create_datagram_endpoint``, ``create_server``,
        ``sock_connect``, a socket opened by hand) are asyncio's own and
        would reach it."""
        await asyncio.sleep(0)          # a connect never completes inside the call that asked for it
        listener = self._vlisteners.get((host, int(port or 0)))
        if listener is None:
            raise ConnectionRefusedError(f'[virtual loop] nothing is listening on {host}:{port}')
        protocol = protocol_factory()
        transport = listener.connect(self, protocol)
        protocol.connection_made(transport)
        return transport, protocol

    # -- the three ways a test moves the world ----------------------------------------------

    def run_forever(self) -> None:
        self._vspins = 0
        if self._vhorizon is not None:
            super().run_forever()       # one of ours: settle / advance / run carry their own bound
            return
        # The code under test is running the loop by itself (a synchronous connect()
        # does). An unbounded await in there, with a periodic timer alive, would spin
        # through virtual time for ever; past the horizon it is named instead.
        self._vhorizon = self._vnow + self.HORIZON
        try:
            super().run_forever()
        finally:
            self._vhorizon = None

    @contextlib.contextmanager
    def _vunbounded(self) -> Iterator[None]:
        previous, self._vhorizon = self._vhorizon, math.inf
        try:
            yield
        finally:
            self._vhorizon = previous

    def settle(self) -> None:
        """Run everything runnable at this instant. The clock does not move.

        Work handed to a thread is waited for (in real time): what it posts back
        is part of "this instant". A timer that is not yet due, by however
        little, is not."""
        self._vhold = True
        try:
            with self._vunbounded():
                for _ in range(self.SPIN_LIMIT):
                    try:
                        self.run_forever()      # returns only if something stopped the loop
                    except _Idle:
                        return
                raise self._vfail(Livelock('something stops the loop every time it is run; it never goes idle'))
        finally:
            self._vhold = False

    def advance(self, seconds: float) -> None:
        """Let ``seconds`` of virtual time pass, running every timer that falls due
        on the way, then settle."""
        if seconds < 0:
            raise ValueError('time does not run backwards')
        with self._vunbounded():
            self.run_until_complete(asyncio.sleep(seconds))
        self.settle()

    def run(self, awaitable, limit: float = 300.0):
        """Run one caller request to its answer and return it.

        Every caller request is bounded in VIRTUAL time. Past ``limit`` the call
        is hung: it is cancelled and ``CallHung`` is raised. The bound is the
        loop's own (a timer that stops the loop), so a coroutine that swallows
        its cancellation cannot defeat it."""
        task = asyncio.ensure_future(awaitable, loop=self)
        expired: list = []

        def expire() -> None:
            expired.append(True)
            self.stop()

        def answered(_task) -> None:
            self.stop()

        deadline = self.call_later(limit, expire)
        task.add_done_callback(answered)
        try:
            with self._vunbounded():
                self.run_forever()
        finally:
            deadline.cancel()
            task.remove_done_callback(answered)
        self.settle()                   # an answer that lands AT the bound is an answer
        if task.done():
            return task.result()
        if not expired:
            raise self._vfail(LoopError('the loop was stopped before the call answered, and not by its bound'))
        waiting_at = _suspended_at(task)
        task.cancel()
        with contextlib.suppress(LoopError):
            self.settle()               # let the cancellation unwind; the verdict is already decided
        if task.done() and not task.cancelled():
            task.exception()            # retrieved: a late failure is not also an "unretrieved exception"
        raise self._vfail(CallHung(limit, waiting_at))

    # -- the end ------------------------------------------------------------------------------

    def cancel_pending(self) -> list:
        """Cancel every task that has not finished, in the order they were created, and
        return them. The cancellations unwind when the loop next runs (``settle()``).

        For whoever has to end what a piece of code left running on this loop without
        ending the loop: a process that "dies" inside a world that goes on. Timers are not
        tasks and are left alone (a simulated broker keeps its own)."""
        tasks = _in_creation_order(asyncio.all_tasks(self))
        for task in tasks:
            task.cancel()
        return tasks

    def finish(self) -> None:
        """Cancel what is pending, finalise open async generators, join the default executor, close."""
        if self.is_closed():
            return
        self.cancel_pending()
        with contextlib.suppress(LoopError):
            self.settle()
        with contextlib.suppress(LoopError), self._vunbounded():
            self.run_until_complete(self.shutdown_asyncgens())
            self.run_until_complete(self.shutdown_default_executor())
        self.close()

    def close(self) -> None:
        super().close()
        self._vbuckets.clear()
        self._vlisteners.clear()


@contextlib.contextmanager
def virtual_loop(start: float = VirtualLoop.START, **options) -> Iterator[VirtualLoop]:
    """A ``VirtualLoop`` set as this thread's loop, finished and unset afterwards.

    Afterwards the thread has NO current loop, which is the state
    ``asyncio.run()`` leaves behind; a closed loop left in place would be handed
    to the next test that asks asyncio for one."""
    loop = VirtualLoop(start, **options)
    asyncio.set_event_loop(loop)
    try:
        yield loop
    finally:
        try:
            loop.finish()
        finally:
            asyncio.set_event_loop(None)


def _in_creation_order(tasks) -> list:
    """``asyncio.all_tasks`` is a set: its order is the order of addresses in memory.
    Tasks are named ``Task-<n>`` in the order they were created; cancel them in that order."""
    def number(task) -> tuple:
        name = task.get_name()
        suffix = name.rpartition('-')[2]
        return (int(suffix), name) if suffix.isdigit() else (math.inf, name)    # the unnumbered ones last, by name
    return sorted(tasks, key=number)


DEPTH = 64          # how many awaits deep a hung call is described


def _suspended_at(task) -> tuple:
    """Where a pending task is suspended, innermost await first: 'file:line in function'.

    Followed down through coroutines and generator-based coroutines, as far as there are
    frames to name (a future has none), and never further than ``DEPTH``: what an object
    says it is awaiting is only what it SAYS, and a mock answers every such question with
    another mock, for ever. This runs while a hang is being reported; it must not be one."""
    found = []
    try:
        awaitable = task.get_coro()
        for _ in range(DEPTH):
            frame = getattr(awaitable, 'cr_frame', None) or getattr(awaitable, 'gi_frame', None)
            if frame is None:
                break
            found.append(f'{frame.f_code.co_filename}:{frame.f_lineno} in {frame.f_code.co_name}')
            awaitable = getattr(awaitable, 'cr_await', None) or getattr(awaitable, 'gi_yieldfrom', None)
    except Exception:                   # a description, never a second failure
        pass
    return tuple(reversed(found))


# ---------------------------------------------------------------------------
# The one assumption about CPython
# ---------------------------------------------------------------------------

_interpreter_checked = False


def _ensure_interpreter() -> None:
    global _interpreter_checked
    if not _interpreter_checked:
        check_interpreter()
        _interpreter_checked = True


def check_interpreter(loop_factory: Optional[Callable[[], 'VirtualLoop']] = None) -> None:
    """Fail unless this interpreter's event loop asks its selector what the virtual loop relies on.

    1. Something runnable: the selector is asked to wait 0.
    2. Only a timer pending, ``t`` away: it is asked to wait exactly ``t``.
    3. A timer further away than asyncio will wait in one go (a day) is reached
       in several waits whose sum is its distance, and runs at its deadline.
       No single wait is longer than ``LONGEST_JUMP``: that is what lets a
       clock that starts there land exactly on every deadline (``time()``).
    4. Once the selector returns with the clock at a deadline, that timer runs
       in the same pass, so the clock reads exactly the deadline in its callback.
    5. Nothing runnable and nothing pending: it is asked to wait for ever (None).

    ``loop_factory`` exists for the test of this check itself.
    """
    def mismatch(what: str) -> InterpreterMismatch:
        return InterpreterMismatch(
            'this interpreter\'s asyncio does not compute the selector timeout the way the virtual loop '
            f'assumes ({what}); every schedule built on it would differ from the one designed')

    loop = VirtualLoop(_checked=True) if loop_factory is None else loop_factory()
    try:
        seen: list = []
        loop.waits = []
        far = 100_000.0                       # further than the 86,400 s asyncio waits in one go
        loop.call_soon(seen.append, 'soon')
        loop.call_later(5.0, lambda: seen.append(loop.elapsed()))
        loop.call_later(far, lambda: (seen.append(loop.elapsed()), loop.stop()))
        try:
            with loop._vunbounded():
                loop.run_forever()
        except LoopError as error:
            raise mismatch(f'{type(error).__name__}: {error}') from None
        waits = loop.waits
        if seen != ['soon', 5.0, far]:
            raise mismatch(f'callbacks ran as {seen!r}')
        if not waits or waits[0] != 0:
            raise mismatch(f'with a callback ready the selector was asked to wait {waits[:1]!r}, not 0')
        jumps = [wait for wait in waits if wait]
        if jumps[:1] != [5.0] or sum(jumps) != far:
            raise mismatch(f'the waits asked for were {jumps!r}')
        if max(jumps) > loop.LONGEST_JUMP:
            raise mismatch(f'one wait asked for was {max(jumps):g}s, longer than the {loop.LONGEST_JUMP:g}s '
                           f'a clock that starts at {loop.start:g} can jump and still land exactly')
        loop.waits = []
        try:
            loop.run_until_complete(loop.create_future())
        except Deadlock:
            pass
        except LoopError as error:
            raise mismatch(f'{type(error).__name__}: {error}') from None
        else:
            raise mismatch('a future nobody resolves completed')
        if loop.waits != [None]:
            raise mismatch(f'with nothing pending the selector was asked to wait {loop.waits!r}, not None')
    finally:
        loop.close()


# ---------------------------------------------------------------------------
# Clocks: what stands in for the ``time`` module
# ---------------------------------------------------------------------------

def _pass_time(loop: VirtualLoop, seconds: float) -> None:
    """``time.sleep(seconds)`` on the loop's clock, called on its driver thread."""
    if seconds < 0:
        raise ValueError('sleep length must be non-negative')
    if loop.is_running():
        # A blocking sleep INSIDE the loop: time passes and nothing runs meanwhile,
        # exactly as on a real loop. What fell due runs afterwards.
        loop._vnow += seconds
    else:
        loop.advance(seconds)


class VirtualClock:
    """Stands in for the name ``time`` inside a module whose waits belong to the world.

    Bind it in the module's namespace (``executioner.time = VirtualClock(loop)``).
    Every READ is the world's clock, on every thread: a deadline computed on a
    worker thread and compared on the loop must be on one clock. ``sleep`` on
    the driver thread lets virtual time pass; on any other thread it sleeps
    (that thread is real). Everything else is the real ``time`` module.

    Not for a module whose waits run on real threads against real deadlines
    (``order_lifecycle``): a thread that polls a virtual deadline with real
    sleeps would wait for ever, and ``ThreadStalled`` would say so.
    """

    def __init__(self, loop: VirtualLoop):
        self._loop = loop

    def monotonic(self) -> float:
        return self._loop.time()

    def perf_counter(self) -> float:
        return self._loop.time()

    def time(self) -> float:
        return self._loop.wall()

    def monotonic_ns(self) -> int:
        return int(self._loop.time() * 1_000_000_000)

    def perf_counter_ns(self) -> int:
        return int(self._loop.time() * 1_000_000_000)

    def time_ns(self) -> int:
        return int(self._loop.wall() * 1_000_000_000)

    def sleep(self, seconds: float) -> None:
        if self._loop.on_driver_thread():
            _pass_time(self._loop, seconds)
        else:
            _real_time.sleep(seconds)

    def __getattr__(self, name: str):
        return getattr(_real_time, name)


class CallerClock:
    """The clock of the CALLER: code that runs on the driver thread between loop runs.

    That is the SDK (``trader.sdk.MMR.to_market`` polls with ``time.sleep(0.2)``
    against a ``time.monotonic()`` deadline) and, later, the AutoExecutor. For
    such code a sleep means "this much time passes in the world":

        sleep(s)      on the driver thread, outside the loop: virtual time advances
                      by ``s`` and everything due in between runs. On any other
                      thread: a real sleep.
        monotonic()   the same split: virtual for the caller, real for anyone else.
        time()

    "Anyone else" includes server code running INSIDE the loop on the driver
    thread: it is not the caller, and it keeps whatever clock it has.

    Two ways to put it in place:

    * as a module's ``time`` name (``sdk.time = CallerClock(loop)``), once the
      module imports ``time`` at the top;
    * ``with clock.patched():`` for code that does ``import time`` inside a
      function (``sdk.py`` does, twice): the real module's ``sleep``,
      ``monotonic`` and ``time`` are replaced for the duration of the block by
      functions that dispatch as above, and restored afterwards.
    """

    PATCHED = ('sleep', 'monotonic', 'time')

    def __init__(self, loop: VirtualLoop):
        self._loop = loop
        self._real = {name: getattr(_real_time, name) for name in self.PATCHED}

    def is_caller(self) -> bool:
        loop = self._loop
        return loop.on_driver_thread() and not loop.is_running()

    def sleep(self, seconds: float) -> None:
        if self.is_caller():
            _pass_time(self._loop, seconds)
        else:
            self._real['sleep'](seconds)

    def monotonic(self) -> float:
        return self._loop.time() if self.is_caller() else self._real['monotonic']()

    def time(self) -> float:
        return self._loop.wall() if self.is_caller() else self._real['time']()

    @contextlib.contextmanager
    def patched(self) -> Iterator['CallerClock']:
        """Replace ``time.sleep`` / ``time.monotonic`` / ``time.time`` for the caller only.

        Whatever was there before (another clock's patch included) stays in
        force for every other thread and for code inside the loop, and is put
        back on exit."""
        saved = {name: getattr(_real_time, name) for name in self.PATCHED}
        previous, self._real = self._real, saved
        for name in self.PATCHED:
            setattr(_real_time, name, self._dispatcher(name))
        try:
            yield self
        finally:
            for name, function in saved.items():
                setattr(_real_time, name, function)
            self._real = previous

    def _dispatcher(self, name: str) -> Callable:
        mine = getattr(self, name)

        def dispatch(*args):
            return mine(*args)
        dispatch.__name__ = name
        dispatch.__qualname__ = f'CallerClock.{name}'
        return dispatch

    def __getattr__(self, name: str):
        return getattr(_real_time, name)
