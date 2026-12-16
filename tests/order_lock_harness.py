"""Instruments for tests about time under the account order lock and storage on the event loop.

Nothing here decides anything about an order: the Trader, the executioner, the
risk gate, the journals and the lifecycle tracker under test are the real ones
(``tests/review/test_review_order_contract.py``). What this module replaces is
the CLOCK, and the edges at which the clock is read:

``VirtualClockLoop``
    An asyncio event loop whose clock is virtual. A timer fires as soon as
    nothing else can run, and the clock then reads exactly the timer's instant:
    a wait of 15.0 s costs no real time and is measured as exactly 15.0.
    "Nothing else can run" includes worker threads: while a job handed to a
    thread (``asyncio.to_thread``) is running the clock stands still, so a
    journal write that takes three real milliseconds takes zero virtual
    seconds - also when a deadline has given up on the job and nobody waits
    for it any more. A job that should TAKE virtual time says so with
    ``sleep_in_thread``; a call that blocks the loop thread itself says so
    with ``stall`` - the clock moves and nothing else runs, which is what a
    blocked event loop is. A thread the loop did not start (code under test
    that reads in a pool of its own) can wait out virtual time the same way;
    it is not one of the loop's jobs and is not counted as one.

``LaterClocks``
    Every OTHER clock that code under test could ask how long something has
    lasted - ``time.monotonic``, ``time.time``, ``time.perf_counter``, the
    wall clock of ``datetime`` as the named modules see it, and through
    ``time.monotonic`` the clock of an ordinary asyncio loop - read later by
    as much as the test says, or by as much as a ``VirtualClockLoop`` has
    moved. Nothing is frozen: real time still passes underneath.

``LockLedger``
    The account order lock, recording when each placement asked for it, got
    it and gave it back. A placement is whatever ``named`` started, in however
    many tasks it runs; ``placements_over`` waits for all of them to end.

``Quotes``
    A market-data source that answers per instrument after a stated wait, with
    a stated part of a quote, or not at all.

``StorageRecorder`` / ``SidecarRecorder`` / ``SleepRecorder``
    Which thread each DuckDB transaction, each transaction on the SQLite
    sidecar and each ``time.sleep`` ran on.

Real time is used in exactly one place: a worker-thread job is waited for.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import contextvars
import dataclasses
import datetime as dt
import functools
import os
import sys
import threading
import time
import types
from types import SimpleNamespace
from typing import Any, Callable, Optional

from ib_async import Option, Position, Stock

import trader as trader_package
# The review harness: the real Trader on a fake broker transport.
from quote_support import live_now
from review.test_review_order_contract import _coordinated_trader, _trader
from trader.trading.risk_gate import RiskInputs

#: The functions of the ``time`` module that read a clock, with how many of
#: their units make one second. (``process_time`` and ``thread_time`` measure
#: work done, not time passed.) The last two are told WHICH clock to read -
#: ``time.clock_gettime(time.CLOCK_MONOTONIC)`` - and exist where the
#: platform has them.
_CLOCKS_OF_TIME = {'monotonic': 1, 'time': 1, 'perf_counter': 1,
                   'monotonic_ns': 10 ** 9, 'time_ns': 10 ** 9, 'perf_counter_ns': 10 ** 9,
                   'clock_gettime': 1, 'clock_gettime_ns': 10 ** 9}
_CLOCKS_OF_TIME = {name: per_second for name, per_second in _CLOCKS_OF_TIME.items() if hasattr(time, name)}
_TOLD_WHICH_CLOCK = {'clock_gettime', 'clock_gettime_ns'}
#: ... of which these two measure the work a process or a thread has done.
_CLOCKS_OF_WORK_DONE = {getattr(time, name) for name in ('CLOCK_PROCESS_CPUTIME_ID', 'CLOCK_THREAD_CPUTIME_ID')
                        if hasattr(time, name)}
#: ... as they were when this module was imported: the real ones. What this
#: module itself measures in real time is read off these, whatever a test has
#: done to the ``time`` module since (``LaterClocks``).
_REAL_CLOCK = {name: getattr(time, name) for name in _CLOCKS_OF_TIME}
#: The functions of ``time`` that read the wall clock UNLESS THEY ARE TOLD A TIME - ``time.localtime()``,
#: ``time.strftime('%H:%M')`` - with the place among their arguments where that time goes. They read
#: the clock in C: nothing that is done to ``time.time`` reaches them, and "since when has the store
#: been down" is as easily ``time.mktime(time.localtime())`` as ``time.time()``.
_ASKS_WHAT_TIME_IT_IS = {'localtime': 0, 'gmtime': 0, 'ctime': 0, 'asctime': 0, 'strftime': 1}
_ASKS_WHAT_TIME_IT_IS = {name: place for name, place in _ASKS_WHAT_TIME_IT_IS.items() if hasattr(time, name)}
#: ... of which these two are told it as a date (a ``struct_time``) and not as seconds.
_TOLD_A_DATE = {'asctime', 'strftime'}
_REAL_CLOCK.update({name: getattr(time, name) for name in _ASKS_WHAT_TIME_IT_IS})
#: What ``dt.datetime.now`` is when it is handed over as an object - a method of a built-in class -
#: and what stands in for it while the clocks are installed: a method of an ordinary one.
_METHODS_OF_A_CLASS = (types.BuiltinFunctionType, types.MethodType)


# --------------------------------------------------------------------------- the clock

class VirtualClockLoop(asyncio.SelectorEventLoop):
    """Timers fire in order and at once; see the module docstring."""

    #: Real seconds the loop will wait for something outside it (a worker
    #: thread) before saying the test can never finish.
    REAL_STALL_LIMIT_S = 30.0
    _REAL_SLICE_S = 0.02
    #: How many jobs can be in a worker thread at once. A job that a deadline
    #: gave up on keeps its thread until its virtual wait is over, so a row of
    #: orders in one long hold parks one thread per order. Python's default
    #: (cpus + 4, at most 32) ran out at the twenty-first such order on a
    #: sixteen-core machine and sooner on a smaller one: the next job could
    #: not start, the clock could not move, and the run stood still for thirty
    #: real seconds. Threads are only started when they are needed.
    WORKER_THREADS = 512

    def __init__(self) -> None:
        super().__init__()
        self._virtual_now = 0.0
        self._jobs_running = 0
        self._jobs_parked = 0
        #: the threads that are, right now, inside a job this loop handed over
        self._job_threads: set = set()
        #: token -> the release of a thread that is waiting out a virtual wait
        self._parked: dict = {}
        self._run_over = False
        self._waiting_since: Optional[float] = None
        #: What was handed to a worker thread, in order: the function's name.
        self.thread_jobs: list[str] = []
        self._pool = concurrent.futures.ThreadPoolExecutor(
            max_workers=self.WORKER_THREADS, thread_name_prefix='asyncio')
        self.set_default_executor(self._pool)
        self._real_select = self._selector.select
        self._selector.select = self._select  # type: ignore[method-assign]

    # -- what asyncio reads
    def time(self) -> float:
        return self._virtual_now

    def run_in_executor(self, executor, func, *args):  # type: ignore[override]
        pool = executor or self._pool
        handed_over: list = []
        job_threads = self._job_threads

        class _Pool:
            """Hands the job to the real pool and keeps the pool's own future for it."""

            def submit(self, function, *arguments):
                def in_a_thread_of_the_loop(*given):
                    thread = threading.get_ident()
                    job_threads.add(thread)
                    try:
                        return function(*given)
                    finally:
                        job_threads.discard(thread)

                handed_over.append(pool.submit(in_a_thread_of_the_loop, *arguments))
                return handed_over[0]

        self._jobs_running += 1
        try:
            future = super().run_in_executor(_Pool(), func, *args)
        except BaseException:
            self._jobs_running -= 1
            raise
        in_thread = handed_over[0]

        def no_longer_waited_for(waited: asyncio.Future) -> None:
            if waited.cancelled():
                # Nobody waits for the job any more (a deadline gave up on
                # it), but a thread may still be in it: it counts as running
                # until that thread is out of it, or the clock would move
                # while it works.
                in_thread.add_done_callback(lambda _done: self._from_any_thread(self._job_over))
            else:
                self._job_over()

        future.add_done_callback(no_longer_waited_for)
        # asyncio.to_thread hands over partial(context.run, function, *args).
        job = func.args[0] if isinstance(func, functools.partial) and func.args else func
        self.thread_jobs.append(getattr(job, '__qualname__', None) or repr(job))
        return future

    def _job_over(self) -> None:
        self._jobs_running -= 1

    def _from_any_thread(self, callback) -> None:
        try:
            self.call_soon_threadsafe(callback)
        except RuntimeError:
            pass        # the loop is closed: nothing is being counted any more

    async def shutdown_default_executor(self, timeout=None):  # type: ignore[override]
        # The run is over. A job that is still waiting out a virtual wait has
        # nobody left to wait for it: let it go, so that its thread can be joined.
        self._run_over = True
        for release in list(self._parked.values()):
            release()
        # Joining the worker threads is real work outside the loop: without
        # this the clock would jump straight to the join's own timeout.
        self._jobs_running += 1
        try:
            await super().shutdown_default_executor(timeout)
        finally:
            self._jobs_running -= 1

    def _select(self, timeout=None):
        events = self._real_select(0)
        if events or timeout == 0:
            self._waiting_since = None
            return events
        if self._jobs_running > self._jobs_parked or timeout is None:
            # Something outside the loop is at work (or nothing is scheduled
            # and only another thread could wake us): wait for it in real
            # time. The virtual clock does not move.
            real_now = _REAL_CLOCK['monotonic']
            started = self._waiting_since or real_now()
            self._waiting_since = started
            if real_now() - started > self.REAL_STALL_LIMIT_S:
                raise RuntimeError(
                    f'virtual clock: nothing has happened for {self.REAL_STALL_LIMIT_S:.0f} real '
                    f'seconds ({self._jobs_running} thread job(s) running, {self._jobs_parked} parked, '
                    f'{len(self._scheduled)} timer(s)): the awaited thing cannot arrive')
            return self._real_select(self._REAL_SLICE_S)
        # Idle: jump to the next timer, exactly.
        self._waiting_since = None
        if self._scheduled:
            self._virtual_now = max(self._virtual_now, self._scheduled[0]._when)
        return []

    # -- what a test's fakes use
    def on_loop_thread(self) -> bool:
        return threading.get_ident() == self._thread_id

    def stall(self, seconds: float) -> None:
        """A call that BLOCKS the loop thread for ``seconds``: time passes, nothing else runs."""
        assert self.on_loop_thread(), 'stall() models a blocking call made on the loop thread'
        self._virtual_now += seconds

    def sleep_in_thread(self, seconds: float) -> None:
        """Called off the loop thread: the calling thread waits ``seconds`` of virtual time.

        Usually the caller is a job this loop handed to a worker thread: that
        job then takes ``seconds``. It may also be a thread the loop knows
        nothing about - code under test that reads in a thread pool of its
        own. Such a thread was never counted as a running job, so it is not
        counted as a parked one either: its wait is a timer and nothing else,
        and the clock still stands still while a job of the loop's is at work.
        (Counted as parked, it cancelled out one running job, and the clock
        ran to the end of its wait in the middle of a journal write.)
        """
        assert not self.on_loop_thread(), 'a blocking call on the loop thread is stall()'
        woke = threading.Event()
        token = object()
        timers: list = []           # the timer of this wait, while the thread is parked
        a_job_of_the_loop = threading.get_ident() in self._job_threads

        def release() -> None:
            # From the timer when the virtual wait is over, or from the end of
            # the run. Either way once: the other one finds nothing to do.
            if self._parked.pop(token, None) is not None:
                timers.pop().cancel()
                if a_job_of_the_loop:
                    self._jobs_parked -= 1
            woke.set()

        def park() -> None:
            if self._run_over:
                woke.set()
                return
            if a_job_of_the_loop:
                self._jobs_parked += 1
            timers.append(self.call_later(seconds, release))
            self._parked[token] = release

        self.call_soon_threadsafe(park)
        if not woke.wait(self.REAL_STALL_LIMIT_S):
            raise RuntimeError('virtual clock: a parked thread job was never woken')

    def takes(self, seconds: float) -> None:
        """A storage call that takes ``seconds`` wherever it is made: a stalled
        loop when made on the loop thread, a waiting worker otherwise."""
        if self.on_loop_thread():
            self.stall(seconds)
        else:
            self.sleep_in_thread(seconds)


def run_on_virtual_clock(main: Callable[[VirtualClockLoop], Any]) -> Any:
    """Run ``main(loop)`` (a coroutine function) to completion on a fresh virtual-clock loop."""
    with asyncio.Runner(loop_factory=VirtualClockLoop) as runner:
        loop = runner.get_loop()
        assert isinstance(loop, VirtualClockLoop)
        return runner.run(main(loop))


class _ModuleClock:
    """Stands in for a module's ``time`` global: ``monotonic`` reads the loop's clock."""

    def __init__(self, loop: VirtualClockLoop) -> None:
        self._loop = loop

    def monotonic(self) -> float:
        return self._loop.time()

    def __getattr__(self, name: str) -> Any:
        return getattr(time, name)


def use_virtual_monotonic(monkeypatch, loop: VirtualClockLoop, *modules) -> None:
    """Deadlines these modules compute with ``time.monotonic()`` on the loop
    thread (the cancel-confirmation wait, the acceptance wait) follow the
    virtual clock. Only the named modules are touched."""
    for module in modules:
        monkeypatch.setattr(module, 'time', _ModuleClock(loop))


# --------------------------------------------------------------------------- the other clocks

class _LaterDate:
    """Stands in for the class ``datetime.date`` where a module looks it up:
    ``today`` reads the wall clock later, everything else is the real class's
    - and what is built is an object of the real class, never of a subclass."""

    _real: Any = dt.date

    def __init__(self, seconds: Callable[[], float]) -> None:
        self._seconds = seconds

    def today(self):
        return self._real.fromtimestamp(self._seconds())

    def __call__(self, *args, **kwargs):
        return self._real(*args, **kwargs)

    def __instancecheck__(self, instance) -> bool:
        return isinstance(instance, self._real)

    def __subclasscheck__(self, subclass) -> bool:
        return issubclass(subclass, self._real)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._real, name)


class _LaterDatetime(_LaterDate):
    """The same for ``datetime.datetime``: ``now``, ``utcnow`` and ``today``."""

    _real: Any = dt.datetime

    def now(self, tz=None):
        return self._real.fromtimestamp(self._seconds(), tz)

    def utcnow(self):
        return self._real.fromtimestamp(self._seconds(), dt.timezone.utc).replace(tzinfo=None)


class _LaterDatetimeModule:
    """Stands in for a module's ``dt`` (or ``datetime``) global."""

    def __init__(self, seconds: Callable[[], float]) -> None:
        self.datetime = _LaterDatetime(seconds)
        self.date = _LaterDate(seconds)

    def __getattr__(self, name: str) -> Any:
        return getattr(dt, name)


class LaterClocks:
    """Every clock that could be asked how long something has lasted, read later.

    An outage lasts, and code that decides what to do about a store it cannot
    read may ask for how long that has been so. Orders sent into an outage one
    after the other arrive within the same few milliseconds on every clock
    there is: a cure that refuses for the first half minute and carries on
    without the store after that is never shown its thirty-first second.
    While this is installed (``with LaterClocks(...) as clocks``), these read
    ``clocks.ahead`` seconds later than they would:

    * ``time.monotonic``, ``time.time`` and ``time.perf_counter`` (and their
      ``_ns`` forms, and ``time.clock_gettime`` for every clock but the two
      that measure work done) for EVERY module - one that imports ``time``
      inside a function included, and with ``time.monotonic`` the clock of an
      ordinary asyncio event loop;
    * ``time.localtime``, ``gmtime``, ``ctime``, ``asctime`` and ``strftime``
      when they are not told a time - they then read the wall clock, in C -
      for every module likewise;
    * the same functions where one of the named modules has bound them by name
      (``from time import monotonic``);
    * ``datetime.now`` / ``utcnow`` / ``today`` and ``date.today`` as the named
      modules see them, whether they hold the ``datetime`` module (``dt``) or
      the two classes;
    * the same four where one of the named modules has bound the METHOD to a
      name of its own (``_now = dt.datetime.now`` at the top of the module):
      the name is a global of the module, and it is the global that is moved;
    * the same clocks where a dataclass that one of the named modules defines
      was HANDED one as the default of a field
      (``field(default_factory=dt.datetime.now)``): a record that is built
      later is dated later.

    A module is "named" when it is handed over, or when its PACKAGE is
    (``packages=``): then it is every module of that package - the ones that
    are loaded when the clocks are installed and the ones that are loaded
    while they are. A cure can keep "since when has the store been down"
    in any module of the code under test, one it adds for the purpose and
    first imports when a read fails included; which modules happen to be
    loaded already depends on what ran before. A module that is loaded in
    the meantime is looked through the next time the clocks are moved on, or
    any of them is read, once its import is over - and at the latest when
    they are taken out. Such a module is HANDED clocks that read later
    already (``from time import monotonic``; ``time.monotonic`` as the default
    of a dataclass's field; the ``dt`` of a module that was loaded before
    it): each is given the real clock back, so that nothing of it reads later
    once these are gone, and the next ones to be installed move it again.

    ``ahead`` is what ``move_on`` was told, plus - with ``following`` - what
    that clock reads: ``LaterClocks(..., following=loop.time)`` makes the
    clocks of the code under test follow a ``VirtualClockLoop``.

    Nothing is frozen. Real time passes underneath as it always does, so a
    real wait - a thread's, a loop's - still ends. What a jump does do to a
    wait that is in progress when it happens is end it early (forwards) or
    stretch it (backwards, when this is taken out again): move the clocks
    BETWEEN operations, not during one.

    Not reached: a clock read in C (a lock's timeout, ``threading`` waits and
    with them a ``threading.Timer``, SQLite's and DuckDB's own busy waits),
    ``time.sleep``, and ``datetime.now`` in a module that was not named - or
    in a named one that gets hold of it in any way but a global of its own:
    ``datetime`` imported inside a function, the class reached through an
    object (``type(a_datetime).now()``), a ``now`` that was bound when the
    module was imported in any way but as a global of the module or a
    dataclass's default factory (a default argument, an attribute of a class,
    the argument of a call - ``functools.partial(dt.datetime.now)``, an object
    that is built at import and keeps it).
    (``date.today`` and ``datetime.today`` call ``time.time`` and so read
    later everywhere.)

    And a clock that an OBJECT was handed is the clock of the moment the
    object was BUILT (``self._clock = clock or time.monotonic`` in an
    ``__init__``): the attribute holds the function itself, and no global is
    looked up when it is called. An object that is built while these are
    installed keeps a clock that reads later with them; one that was built
    before keeps the real one, and no jump is ever shown to it. A statement
    about how long something has lasted builds the objects it is about - a
    Trader, its gate, its executioner - INSIDE the ``with``.
    """

    def __init__(self, *modules, packages=(), following: Optional[Callable[[], float]] = None) -> None:
        self._modules = modules
        self._packages = tuple(package.__name__ for package in packages)
        self._following = following
        self._moved_on = 0.0
        self._replaced: list[tuple[Any, str, Any]] = []
        #: While installed: ``time.<name>`` read later, and what stands in for the ``datetime`` module.
        self._later_clocks: dict[str, Callable[..., Any]] = {}
        self._wall_clock: Any = None
        #: The modules whose globals have been looked through, and how many modules the
        #: process held at the last look for new ones of the named packages.
        self._looked_through: set = set()
        self._modules_at_the_last_look = -1
        self._looking = threading.RLock()
        #: What a module that was loaded meanwhile holds and these clocks cannot move.
        self._cannot_be_moved: list[AssertionError] = []

    @property
    def ahead(self) -> float:
        return self._moved_on + (self._following() if self._following is not None else 0.0)

    def move_on(self, seconds: float) -> None:
        assert seconds >= 0, 'time does not run backwards in an outage'
        self._moved_on += seconds
        self._look_for_modules_loaded_since()
        self._say_what_cannot_be_moved()

    def _later(self, name: str) -> Callable[..., Any]:
        real, per_second = _REAL_CLOCK[name], _CLOCKS_OF_TIME.get(name, 1)

        def ahead() -> Any:
            if self._packages and len(sys.modules) != self._modules_at_the_last_look:
                self._look_for_modules_loaded_since()
            return self.ahead if per_second == 1 else int(self.ahead * per_second)

        if name in _ASKS_WHAT_TIME_IT_IS:
            place, wall_clock, as_a_date = _ASKS_WHAT_TIME_IT_IS[name], _REAL_CLOCK['time'], _REAL_CLOCK['localtime']

            def unless_it_is_told(*told: Any) -> Any:
                if len(told) > place and (told[place] is not None or name in _TOLD_A_DATE):
                    return real(*told)              # told a time: no clock is read
                now = wall_clock() + ahead()
                return real(*told[:place], as_a_date(now) if name in _TOLD_A_DATE else now)

            return unless_it_is_told
        if name in _TOLD_WHICH_CLOCK:
            return lambda clock: real(clock) + (0 if clock in _CLOCKS_OF_WORK_DONE else ahead())
        return lambda: real() + ahead()

    def _put(self, owner, name: str, value) -> None:
        self._replaced.append((owner, name, getattr(owner, name)))
        setattr(owner, name, value)

    def _move_the_clocks_of(self, module) -> None:
        """Every global of ``module`` that is a clock: the ``datetime`` module,
        its two classes, a function of ``time`` bound by name - and, for a
        dataclass the module defines, a field that defaults to "now"."""
        later, wall_clock = self._later_clocks, self._wall_clock
        for name, value in list(vars(module).items()):
            if value is dt:
                self._put(module, name, wall_clock)
            elif value is dt.datetime:
                self._put(module, name, wall_clock.datetime)
            elif value is dt.date:
                self._put(module, name, wall_clock.date)
            elif value is wall_clock or value is wall_clock.datetime or value is wall_clock.date:
                # Handed over by a module that had been looked through already (``from
                # <that module> import dt``, in a module that was loaded in the meantime):
                # it reads later as it is, and needs the real one back afterwards.
                self._replaced.append((module, name, dt if value is wall_clock else value._real))
            elif isinstance(value, type) and '__dataclass_fields__' in vars(value):
                if value.__module__ == module.__name__:
                    self._move_the_default_factories_of(value)
            else:
                for clock, real in _REAL_CLOCK.items():
                    if value is real:
                        self._put(module, name, later[clock])
                    elif value is later[clock]:
                        # Bound while these clocks were installed (``from time import
                        # monotonic`` in a module that was loaded in the meantime): it
                        # reads later already. What it needs is the real clock back when
                        # they are taken out - or it would go on reading later for good.
                        self._replaced.append((module, name, real))
                if isinstance(value, _METHODS_OF_A_CLASS):
                    # The wall clock bound to a name of the module's own when the module was
                    # imported - ``_now = dt.datetime.now`` at its top. No ``dt`` is looked
                    # up when that name is called, so moving the module's ``dt`` does not
                    # move it; the name itself is a global, and that is what is moved. (Only
                    # a method is compared: ``==`` on whatever else a module holds - an
                    # array, a frame - need not answer with one truth value.)
                    later_one, real_one = self._later_wall_clock_than(value), self._the_real_wall_clock_behind(value)
                    if later_one is not None:
                        self._put(module, name, later_one)
                    elif real_one is not None:
                        # ... bound while these clocks were installed, from a ``dt`` that
                        # read later already: it needs the real one back afterwards.
                        self._replaced.append((module, name, real_one))

    def _later_wall_clock_than(self, method) -> Optional[Callable[..., Any]]:
        """What reads later in place of ``datetime.now`` / ``utcnow`` / ``today``
        or ``date.today`` handed over as an object, or None."""
        for reader in ('now', 'utcnow', 'today'):
            if method == getattr(dt.datetime, reader):
                return getattr(self._wall_clock.datetime, reader)
        if method == dt.date.today:
            return self._wall_clock.date.today
        return None

    def _the_real_wall_clock_behind(self, method) -> Optional[Callable[..., Any]]:
        """The real one, when ``method`` is the wall clock of THESE clocks, or None."""
        for reader in ('now', 'utcnow', 'today'):
            if method == getattr(self._wall_clock.datetime, reader):
                return getattr(dt.datetime, reader)
        if method == self._wall_clock.date.today:
            return dt.date.today
        return None

    def _later_than(self, factory) -> Optional[Callable[..., Any]]:
        """What reads later in place of ``factory`` - a clock that was handed
        over as an object, not looked up when it is read - or None."""
        for method in ('now', 'utcnow', 'today'):
            if factory == getattr(dt.datetime, method):
                return getattr(self._wall_clock.datetime, method)
        if factory == dt.date.today:
            return self._wall_clock.date.today
        for clock, real in _REAL_CLOCK.items():
            if factory is real:
                return self._later_clocks[clock]
        return None

    def _the_real_clock_behind(self, factory) -> Optional[Callable[..., Any]]:
        """The real clock, when ``factory`` is one of THESE clocks - handed
        over while they were installed, so that it reads later as it is - or
        None."""
        for clock, later in self._later_clocks.items():
            if factory is later:
                return _REAL_CLOCK[clock]
        for method in ('now', 'utcnow', 'today'):
            if factory == getattr(self._wall_clock.datetime, method):
                return getattr(dt.datetime, method)
        if factory == self._wall_clock.date.today:
            return dt.date.today
        return None

    def _move_the_default_factories_of(self, dataclass) -> None:
        """``written: dt.datetime = field(default_factory=dt.datetime.now)``.

        Such a field was handed the clock itself when its class was made: no
        global is looked up when a record is dated, so moving the module's
        ``dt`` does not move it. And the record may be the very thing a
        decision is handed - every order reaches the risk gate as a ``Signal``
        that carries the instant it was built, and "the first signal that met
        a failed read was dated half a minute before this one" needs no other
        clock. The ``__init__`` dataclasses generates keeps each default
        factory in a cell of its own; that cell is what is moved.

        What a record is dated by is what the cell holds, and that is asked -
        not the field. A class that was made WHILE clocks like these were
        installed was handed one that read later already: nothing is put in
        its place, the real clock is put back when they are taken out, and
        from then on the field still names the clock of that day while the
        cell holds the real one."""
        for field in dataclasses.fields(dataclass):
            if field.default_factory is dataclasses.MISSING:
                continue
            init = vars(dataclass).get('__init__')
            cell_name = f'__dataclass_dflt_{field.name}__'
            held = getattr(getattr(init, '__code__', None), 'co_freevars', ())
            cell = init.__closure__[held.index(cell_name)] if cell_name in held else None
            factory = field.default_factory if cell is None else cell.cell_contents
            later, real = self._later_than(factory), self._the_real_clock_behind(factory)
            if later is None and real is None:
                continue
            assert cell is not None, (
                f'{dataclass.__module__}.{dataclass.__qualname__}.{field.name} defaults to a clock, and the '
                f'__init__ of its class does not keep that default where dataclasses puts it ({cell_name}): '
                'these clocks cannot move it, and a statement about a later order would not be about a later one')
            if later is not None:
                self._put(cell, 'cell_contents', later)
            else:
                self._replaced.append((cell, 'cell_contents', real))

    def _look_for_modules_loaded_since(self) -> None:
        """Move the clocks of every module of the named packages that has been
        loaded since the last look, or was still in the middle of its import then."""
        if not self._packages or not self._later_clocks:
            return
        with self._looking:
            self._modules_at_the_last_look = len(sys.modules)
            for name, module in list(sys.modules.items()):
                if not any(name == package or name.startswith(package + '.') for package in self._packages):
                    continue
                if module is None or module in self._looked_through:
                    continue
                if getattr(getattr(module, '__spec__', None), '_initializing', False):
                    # In the middle of its import. Looked through now, the names it has not
                    # bound yet would be missed for good: it is left for the next look.
                    self._modules_at_the_last_look = -1
                    continue
                self._looked_through.add(module)
                try:
                    self._move_the_clocks_of(module)
                except AssertionError as cannot_be_moved:
                    # Said where the test can hear it - when the clocks are next moved on,
                    # or taken out - and not from inside whatever happened to read a clock.
                    self._cannot_be_moved.append(cannot_be_moved)

    def _say_what_cannot_be_moved(self) -> None:
        if self._cannot_be_moved:
            first, self._cannot_be_moved = self._cannot_be_moved[0], []
            raise first

    def __enter__(self) -> 'LaterClocks':
        assert not self._replaced, 'these clocks are installed already'
        for name, real in _REAL_CLOCK.items():
            assert getattr(time, name) is real, f'time.{name} is not the real clock: something else has replaced it'
        try:
            self._later_clocks = {name: self._later(name) for name in _REAL_CLOCK}
            # Before any of them can be read: a reading - another thread's - sets off a look
            # for modules, and the look puts this in the place of their ``dt``.
            self._wall_clock = _LaterDatetimeModule(self._later_clocks['time'])
            for name, clock in self._later_clocks.items():
                self._put(time, name, clock)
            for module in self._modules:
                self._looked_through.add(module)
                self._move_the_clocks_of(module)
            self._look_for_modules_loaded_since()
            self._say_what_cannot_be_moved()
        except BaseException:
            self._take_out()                    # nothing half-installed is left behind
            raise
        return self

    def _take_out(self) -> None:
        with self._looking:
            self._later_clocks = {}             # from here on no module is looked through
            while self._replaced:
                owner, name, value = self._replaced.pop()
                setattr(owner, name, value)
            self._looked_through.clear()
            self._wall_clock = None
            self._modules_at_the_last_look = -1

    def __exit__(self, *raised) -> None:
        # One more look. A module that was loaded since the last one - no clock was read
        # after its import - holds what it was handed while these clocks were installed,
        # and nothing else would ever give it the real ones back.
        self._look_for_modules_loaded_since()
        self._take_out()
        if raised and raised[0] is None:
            self._say_what_cannot_be_moved()
        self._cannot_be_moved = []


def clocks_are_installed() -> bool:
    """Whether some ``LaterClocks`` is installed at this moment (``time.monotonic``
    is not the real one): what a statement about time asks when it wants to
    know that an object was built UNDER its clocks and not before them."""
    return time.monotonic is not _REAL_CLOCK['monotonic']


async def heartbeat(gaps: list, period: float = 0.01) -> None:
    """Append the time between consecutive turns of the loop, for ever."""
    loop = asyncio.get_running_loop()
    last = loop.time()
    while True:
        await asyncio.sleep(period)
        now = loop.time()
        gaps.append(now - last)
        last = now


# --------------------------------------------------------------------------- the lock

#: The placement a task is working for. ``named`` sets it and every task
#: started on that placement's behalf inherits it, so a hold is filed under the
#: placement whichever of its tasks takes the lock: a handler that answers at
#: a deadline and lets the placement go on runs it in a task of its own.
_PLACEMENT: contextvars.ContextVar[str] = contextvars.ContextVar('order_lock_harness.placement', default='')


class LockLedger(asyncio.Lock):
    """The account order lock, with a record of every hold.

    ``Trader.serialized_orders`` creates its lock lazily and uses whatever it
    finds in ``_order_lock``; installing this one changes nothing about who
    waits for whom.
    """

    def __init__(self) -> None:
        super().__init__()
        self.holds: list[dict] = []

    async def acquire(self) -> bool:
        loop = asyncio.get_running_loop()
        asked = loop.time()
        taken = await super().acquire()
        task = asyncio.current_task()
        self.holds.append({'placement': _PLACEMENT.get() or (task.get_name() if task else ''),
                           'asked': asked, 'taken': loop.time(), 'released': None})
        return taken

    def release(self) -> None:
        self.holds[-1]['released'] = asyncio.get_running_loop().time()
        super().release()

    def _hold(self, placement: str) -> dict:
        holds = [h for h in self.holds if h['placement'] == placement]
        if len(holds) != 1:
            # Not an AssertionError: a strict xfail expects its own assertion
            # to fail, and must not hide a placement that never took the lock.
            raise LookupError(f'{placement!r} held the order lock {len(holds)} times, not once; '
                              f'the holds were: {[h["placement"] for h in self.holds]}')
        return holds[0]

    def held_for(self, placement: str) -> float:
        """Seconds the named placement held the lock (its single hold)."""
        hold = self._hold(placement)
        return hold['released'] - hold['taken']

    def waited_for(self, placement: str) -> float:
        """Seconds the named placement queued for the lock before it got it."""
        hold = self._hold(placement)
        return hold['taken'] - hold['asked']


def named(name: str, coroutine) -> asyncio.Task:
    """Start ``coroutine`` as the placement ``name``: the name ``LockLedger``
    files its hold under, in whichever of the placement's tasks takes the lock."""
    context = contextvars.copy_context()
    context.run(_PLACEMENT.set, name)
    return asyncio.get_running_loop().create_task(coroutine, name=name, context=context)


async def placements_over(within: float = 3600.0) -> None:
    """Wait, on the loop's clock, until every task of every ``named`` placement has ended.

    A reply is not the end of a placement. A handler that answers UNKNOWN at a
    deadline may leave the placement running - that is what "the order MAY have
    been placed" means - and what it then sends reaches the broker after the
    reply. A test about what reached the broker waits for this first. With
    nothing left running it returns at once and no time passes.
    """
    loop = asyncio.get_running_loop()
    me = asyncio.current_task()
    give_up = loop.time() + within
    while True:
        running = [task for task in asyncio.all_tasks()
                   if task is not me and not task.done() and task.get_context().get(_PLACEMENT)]
        if not running:
            return
        if loop.time() >= give_up:
            # Not an AssertionError, for the same reason as in LockLedger._hold.
            raise TimeoutError(f'{len(running)} placement task(s) still running after {within:g} s: {running}')
        await asyncio.wait(running, timeout=give_up - loop.time())


# --------------------------------------------------------------------------- the book and the broker

#: No test here is about one instrument with one price: a long and a short in
#: two listings, a listing nobody holds, a listing in another currency (AUD,
#: worth 0.65 of the account's USD) and a call with a multiplier of 100.
LONG = Stock('AUDIT', 'SMART', 'USD', conId=100)
SHORT = Stock('SHRT', 'SMART', 'USD', conId=200)
UNHELD = Stock('OPEN', 'SMART', 'USD', conId=300)
FOREIGN = Stock('BHP', 'SMART', 'AUD', conId=400)
CALLS = Option('AUDIT', '20270115', 12.0, 'C', 'SMART', multiplier='100', currency='USD', conId=500)

FX_TO_BASE = {'AUD': 0.65}

#: conId -> (bid, ask, last, close)
_PRICES = {100: (9.98, 10.02, 10.01, 9.90), 200: (12.48, 12.52, 12.50, 12.61), 300: (101.20, 101.30, 101.25, 100.80),
           400: (46.10, 46.20, 46.15, 45.90), 500: (1.20, 1.30, 1.25, 1.10)}


def quote(contract, *, bid=float('nan'), ask=float('nan'), last=float('nan'), close=float('nan')):
    return SimpleNamespace(contract=contract, bid=bid, ask=ask, last=last, close=close)


def full_quote(contract):
    """bid != ask != last != close, all usable."""
    bid, ask, last, close = _PRICES[contract.conId]
    return quote(contract, bid=bid, ask=ask, last=last, close=close)


class Quotes:
    """``client.get_snapshot`` for the fake broker: per instrument, an answer and how long it takes.

    The waits are the ones the snapshot path really makes (measured with the
    real ``IBAIORx.get_snapshot`` at bb94882, BUG-66): 4.1 s for a stream that
    has a last trade and no book, 6.1 s for an instrument that is quoted and
    never trades (a currency pair), 15.0 s of silence and then an error.
    And 17.0 s for a first tick that comes 0.1 s before the request would have
    given up, with no previous close to come in the 2 s it is then given: the
    sum of the adapter's two timers, which is the bound the census of waits
    states for a quote. (``tests/test_order_lock_harness.py`` holds the four
    to the adapter's own constants.)
    """

    LAST_AND_NO_BOOK_S = 4.1
    BOOK_AND_NO_LAST_S = 6.1
    SILENT_S = 15.0
    LATE_FIRST_TICK_S = 17.0

    def __init__(self) -> None:
        self._script: dict[int, tuple[float, Any]] = {}
        self.asked: list[tuple[int, float]] = []          # (conId, when)

    # -- scripting
    def answers(self, contract, after: float, answer) -> None:
        """``answer`` (a quote, or an exception to raise) ``after`` seconds."""
        self._script[contract.conId] = (after, answer)

    def full(self, contract) -> None:
        self._script[contract.conId] = (0.0, full_quote(contract))

    def last_and_no_book(self, contract) -> None:
        _bid, _ask, last, close = _PRICES[contract.conId]
        self._script[contract.conId] = (self.LAST_AND_NO_BOOK_S, quote(contract, last=last, close=close))

    def book_and_no_last(self, contract) -> None:
        bid, ask, _last, close = _PRICES[contract.conId]
        self._script[contract.conId] = (self.BOOK_AND_NO_LAST_S, quote(contract, bid=bid, ask=ask, close=close))

    def silent(self, contract) -> None:
        self._script[contract.conId] = (self.SILENT_S, TimeoutError(
            f'No market data received for {contract.symbol} (conId={contract.conId}) within 15.0s.'))

    def refused_at_once(self, contract) -> None:
        self._script[contract.conId] = (0.0, RuntimeError(
            'reqId: 77, errorCode: 10197, errorString: No market data during competing live session'))

    def late_first_tick(self, contract) -> None:
        """A first tick - a last trade, nothing else - when the request has all but given up."""
        _bid, _ask, last, _close = _PRICES[contract.conId]
        self._script[contract.conId] = (self.LATE_FIRST_TICK_S, quote(contract, last=last))

    # -- the broker edge
    async def get_snapshot(self, contract, *args, **kwargs):
        self.asked.append((contract.conId, asyncio.get_running_loop().time()))
        wait, answer = self._script[contract.conId]
        if wait:
            await asyncio.sleep(wait)
        if isinstance(answer, BaseException):
            raise answer
        return answer


def _stamped(get_snapshot):
    """``get_snapshot`` as an order path reads it: what the quote source
    answers, after its wait, says when it was received and of what type as it
    is handed over - just now, live (tests/quote_support.py). An exception the
    source raises passes through. The source itself answers what was scripted."""
    async def read(*args, **kwargs):
        return live_now(await get_snapshot(*args, **kwargs))
    return read


def _date_rows_as_the_ledger_does(events) -> None:
    """The review harness keeps the events it is handed in a list, as they are
    handed over. The ledger (``EventStore``) keeps every row in ONE clock - the
    naive wall time of the process (tests/test_fill_row_dating.py) - whoever
    wrote it: the executioner stamps a submission with a naive ``now()``, the
    lifecycle tracker a cancellation or a fill with an aware UTC instant.

    Kept as handed over, the first cancellation made every later read of the
    list raise ("can't compare offset-naive and offset-aware datetimes") - and
    with it the gate, for whatever was asked next: after one order had been
    replaced by another, no open was approved in this harness again, whatever
    its history said. A statement about the SECOND request for an order
    through zero was then true of anything."""
    if not hasattr(events, 'events'):
        return                                      # not the list: a real store dates its own rows
    append = events.append

    @functools.wraps(append)        # it is the list's own append to whoever names the job it is handed as
    def append_as_the_ledger_would(event):
        if event.timestamp.tzinfo is not None:
            event = dataclasses.replace(event, timestamp=event.timestamp.astimezone().replace(tzinfo=None))
        append(event)

    events.append = append_as_the_ledger_would


def book_trader(positions: dict, *, quotes: Optional[Quotes] = None, portfolio_value: float = 250_000.0,
                journal_dir=None):
    """The review harness's real Trader over a book of several instruments.

    ``positions`` maps a contract to its signed quantity (zero = known and
    flat). Returns the trader with ``trader.lock`` (a ``LockLedger``),
    ``trader.quotes`` and ``trader.sent`` - ``(action, quantity, conId, when)``
    for every order the fake broker received, ``when`` on the running loop's
    clock - and ``trader.sent_for``: for each of those orders, the placement
    it was sent for (what ``named`` started, in whichever of its tasks the
    order left). When the SAME order is asked for twice, that is the only way
    to say which request an order at the broker belongs to: by the clock, an
    order that request 1 sends when its hour is up and request 2 is asked for
    in the same instant would be request 2's, sent at once.

    With ``journal_dir`` the trader is the harness's COORDINATED one: a durable
    intent / reservation journal (the real SQLite sidecar) in that directory,
    broker order ids, the real reservation reader. Without it there is no
    journal, as in most of the review suite.
    """
    if journal_dir is None:
        trader = _trader(held=0, gate_enabled=True, portfolio_value=portfolio_value)
    else:
        from trader.trading.risk_gate import RiskGate, RiskLimits
        trader = _coordinated_trader(journal_dir)
        trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
        trader.gather_risk_inputs = lambda: RiskInputs(
            open_order_count=0, daily_pnl=0, daily_pnl_evaluable=True,
            portfolio_value=portfolio_value, portfolio_value_evaluable=True)
    _date_rows_as_the_ledger_does(trader.event_store)
    # Trader.__init__ sets this; the review fixture builds with object.__new__,
    # and a direct-path refusal reads it (trader_exception).
    trader.startup_time = dt.datetime(2026, 12, 8, 14, 0)
    # The account's own rows, plus what one unit of each other currency is worth in it.
    account_rows = list(trader.client.ib.accountValues()) + [
        SimpleNamespace(tag='ExchangeRate', currency=currency, account=trader.ib_account, value=str(rate))
        for currency, rate in FX_TO_BASE.items()]
    trader.client.ib.accountValues = lambda: account_rows
    book = dict(positions)
    trader.book_positions = book
    trader.get_positions = lambda: [
        Position(trader.ib_account, contract, quantity, 10.0)
        for contract, quantity in book.items() if quantity]
    if quotes is None:
        quotes = Quotes()
        for contract in book:
            quotes.full(contract)
    trader.quotes = quotes
    trader.client.get_snapshot = _stamped(quotes.get_snapshot)
    trader.client.ib.tickers = lambda: [full_quote(contract) for contract in book]
    trader.lock = LockLedger()
    trader._order_lock = trader.lock
    trader.sent = []
    trader.sent_for = []
    received = trader.client.subscribe_place_order.side_effect

    async def place(contract, order):
        observable = await received(contract, order)
        trader.sent.append((str(order.action), float(order.totalQuantity), contract.conId,
                            asyncio.get_running_loop().time()))
        trader.sent_for.append(_PLACEMENT.get())
        return observable

    trader.client.subscribe_place_order.side_effect = place
    return trader


def storage_trader(journal_dir, positions: dict):
    """``book_trader`` with a journal AND the stores production gives the
    Trader: an ``EventStore`` on the trading DuckDB file behind the risk gate
    and the lifecycle tracker (the review harness keeps events in a list)."""
    from trader.data.event_store import EventStore
    from trader.trading.order_lifecycle import OrderLifecycleTracker
    from trader.trading.risk_gate import RiskGate, RiskLimits
    trader = book_trader(positions, journal_dir=journal_dir)
    in_memory = trader.order_tracker
    in_memory.close(timeout=2)
    if in_memory._journal is not None:
        in_memory._journal.close()
    if in_memory._temporary is not None:
        in_memory._temporary.cleanup()
    trader.event_store = EventStore(trader.duckdb_path)
    trader.order_tracker = OrderLifecycleTracker(trader.event_store)
    trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
    return trader


def close_trader(trader) -> None:
    """Stop the lifecycle tracker's two threads and close the journals a test opened."""
    tracker = getattr(trader, 'order_tracker', None)
    if tracker is not None:
        tracker.close(timeout=2)
        if tracker._journal is not None:
            tracker._journal.close()
        if tracker._temporary is not None:
            tracker._temporary.cleanup()
    journal = getattr(trader, '_server_order_journal', None)
    if journal is not None:
        journal.journal.close()


# --------------------------------------------------------------------------- which thread

class SleepRecorder:
    """Every ``time.sleep`` made while installed, with the thread it blocked.

    ``DuckDBConnection.execute_atomic`` waits for a file another process holds
    by sleeping between attempts, on whichever thread called it: a sleep on the
    event-loop thread is the loop standing still.
    """

    def __init__(self) -> None:
        self.calls: list[tuple[float, bool, str]] = []    # (seconds, on the watched thread, caller)
        self._real = time.sleep
        self._watched = threading.get_ident()

    def install(self, monkeypatch) -> 'SleepRecorder':
        """Watch the calling thread (the test's event loop runs on it)."""
        self._watched = threading.get_ident()
        monkeypatch.setattr(time, 'sleep', self._sleep)
        return self

    def _sleep(self, seconds) -> None:
        caller = sys._getframe(1).f_code
        self.calls.append((float(seconds), threading.get_ident() == self._watched,
                           f'{caller.co_filename.rsplit("/", 1)[-1]}:{caller.co_qualname}'))
        self._real(seconds)

    def on_watched_thread(self) -> list[tuple[float, str]]:
        return [(seconds, caller) for seconds, watched, caller in self.calls if watched]


class _TransactionRecorder:
    """Every transaction on one kind of store made while installed: which
    thread, and on whose behalf.

    The label is read off the call stack: the storage method that opened the
    transaction and the class of the first caller outside the storage layer,
    e.g. ``EventStore.query_since < RiskGate``. The caller's class, not its
    method: which component reads what on which thread is the fact; the name of
    the method it does it in is free to change.
    """

    #: The files of the storage layer, and the one among them that only opens
    #: the transaction (its own frames never name the storage method).
    _STORAGE_FILES: tuple = ()
    _TRANSACTION_FILE = ''
    _UNNAMED = ''
    #: The package's own directory - not the substring '/trader/', which is in
    #: every path of a checkout that lives under a directory of that name.
    _PACKAGE = os.path.dirname(os.path.abspath(trader_package.__file__)) + os.sep

    def __init__(self) -> None:
        self.calls: list[tuple[bool, str]] = []            # (on the watched thread, label)
        self._watched = threading.get_ident()

    def _record(self) -> None:
        """Called by the patched method, with that method's caller two frames up."""
        self.calls.append((threading.get_ident() == self._watched, self._label(sys._getframe(2))))

    def _label(self, frame) -> str:
        storage = None
        while frame is not None:
            code = frame.f_code
            filename = os.path.basename(code.co_filename)
            if os.path.abspath(code.co_filename).startswith(self._PACKAGE):
                if filename in self._STORAGE_FILES:
                    if filename != self._TRANSACTION_FILE:
                        storage = code.co_qualname
                else:
                    return f'{storage or self._UNNAMED} < {code.co_qualname.split(".")[0]}'
            frame = frame.f_back
        return f'{storage or self._UNNAMED} < (no caller in trader/)'

    def forget(self) -> None:
        self.calls.clear()

    def on_watched_thread(self) -> list[str]:
        return [label for watched, label in self.calls if watched]

    def off_watched_thread(self) -> list[str]:
        return [label for watched, label in self.calls if not watched]


class StorageRecorder(_TransactionRecorder):
    """Every DuckDB transaction (``DuckDBConnection.execute_atomic``)."""

    _STORAGE_FILES = ('duckdb_store.py', 'event_store.py', 'proposal_store.py', 'position_groups.py',
                      'universe.py', 'data_access.py', 'store.py')
    _TRANSACTION_FILE = 'duckdb_store.py'
    _UNNAMED = 'DuckDBConnection'

    def install(self, monkeypatch) -> 'StorageRecorder':
        """Watch the calling thread (the test's event loop runs on it)."""
        from trader.data.duckdb_store import DuckDBConnection
        self._watched = threading.get_ident()
        real = DuckDBConnection.execute_atomic
        recorder = self

        def recording(connection, *args, **kwargs):
            recorder._record()
            return real(connection, *args, **kwargs)

        monkeypatch.setattr(DuckDBConnection, 'execute_atomic', recording)
        return self


class SidecarRecorder(_TransactionRecorder):
    """Every transaction on the SQLite sidecar (``ExecutionJournal.transaction``):
    the intent / reservation journal and the lifecycle tracker's durable record,
    e.g. ``ServerOrderJournal.claim < Trader``.

    The sidecar is shared with strategy_service and waits up to five seconds
    for its lock (``BEGIN IMMEDIATE`` behind another writer): a transaction on
    the event-loop thread is the loop standing still for that long.
    """

    _STORAGE_FILES = ('execution_journal.py', 'server_order_journal.py', 'execution_intents.py',
                      'order_lifecycle.py')
    _TRANSACTION_FILE = 'execution_journal.py'
    _UNNAMED = 'ExecutionJournal'

    def install(self, monkeypatch) -> 'SidecarRecorder':
        """Watch the calling thread (the test's event loop runs on it)."""
        from trader.data.execution_journal import ExecutionJournal
        self._watched = threading.get_ident()
        real = ExecutionJournal.transaction
        recorder = self

        def recording(journal):
            recorder._record()
            return real(journal)

        monkeypatch.setattr(ExecutionJournal, 'transaction', recording)
        return self
