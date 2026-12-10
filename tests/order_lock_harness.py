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
    seconds. A job that should TAKE virtual time says so with
    ``sleep_in_thread``; a call that blocks the loop thread itself says so
    with ``stall`` - the clock moves and nothing else runs, which is what a
    blocked event loop is.

``LockLedger``
    The account order lock, recording when each placement asked for it, got
    it and gave it back.

``Quotes``
    A market-data source that answers per instrument after a stated wait, with
    a stated part of a quote, or not at all.

``StorageRecorder`` / ``SleepRecorder``
    Which thread each DuckDB transaction and each ``time.sleep`` ran on.

Real time is used in exactly one place: a worker-thread job is waited for.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import functools
import os
import sys
import threading
import time
from types import SimpleNamespace
from typing import Any, Callable, Optional

from ib_async import Option, Position, Stock

import trader as trader_package
# The review harness: the real Trader on a fake broker transport.
from review.test_review_order_contract import _coordinated_trader, _trader
from trader.trading.risk_gate import RiskInputs


# --------------------------------------------------------------------------- the clock

class VirtualClockLoop(asyncio.SelectorEventLoop):
    """Timers fire in order and at once; see the module docstring."""

    #: Real seconds the loop will wait for something outside it (a worker
    #: thread) before saying the test can never finish.
    REAL_STALL_LIMIT_S = 30.0
    _REAL_SLICE_S = 0.02

    def __init__(self) -> None:
        super().__init__()
        self._virtual_now = 0.0
        self._jobs_running = 0
        self._jobs_parked = 0
        self._waiting_since: Optional[float] = None
        #: What was handed to a worker thread, in order: the function's name.
        self.thread_jobs: list[str] = []
        self._real_select = self._selector.select
        self._selector.select = self._select  # type: ignore[method-assign]

    # -- what asyncio reads
    def time(self) -> float:
        return self._virtual_now

    def run_in_executor(self, executor, func, *args):  # type: ignore[override]
        future = super().run_in_executor(executor, func, *args)
        self._jobs_running += 1
        future.add_done_callback(self._job_finished)
        # asyncio.to_thread hands over partial(context.run, function, *args).
        job = func.args[0] if isinstance(func, functools.partial) and func.args else func
        self.thread_jobs.append(getattr(job, '__qualname__', None) or repr(job))
        return future

    def _job_finished(self, _future) -> None:
        self._jobs_running -= 1

    async def shutdown_default_executor(self, timeout=None):  # type: ignore[override]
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
            started = self._waiting_since or time.monotonic()
            self._waiting_since = started
            if time.monotonic() - started > self.REAL_STALL_LIMIT_S:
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
        """Called inside a worker-thread job: that job takes ``seconds`` of virtual time."""
        assert not self.on_loop_thread(), 'a blocking call on the loop thread is stall()'
        woke = threading.Event()

        def unpark() -> None:
            self._jobs_parked -= 1
            woke.set()

        def park() -> None:
            self._jobs_parked += 1
            self.call_later(seconds, unpark)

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
        self.holds.append({'task': task.get_name() if task else '', 'asked': asked,
                           'taken': loop.time(), 'released': None})
        return taken

    def release(self) -> None:
        self.holds[-1]['released'] = asyncio.get_running_loop().time()
        super().release()

    def _hold(self, task_name: str) -> dict:
        hold, = [h for h in self.holds if h['task'] == task_name]
        return hold

    def held_for(self, task_name: str) -> float:
        """Seconds the named task held the lock (its single hold)."""
        hold = self._hold(task_name)
        return hold['released'] - hold['taken']

    def waited_for(self, task_name: str) -> float:
        """Seconds the named task queued for the lock before it got it."""
        hold = self._hold(task_name)
        return hold['taken'] - hold['asked']


def named(name: str, coroutine) -> asyncio.Task:
    """A task whose name is what ``LockLedger`` files its hold under."""
    return asyncio.get_running_loop().create_task(coroutine, name=name)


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
    real ``IBAIORx.get_snapshot`` at a46ee8a, BUG-66): 4.1 s for a stream that
    has a last trade and no book, 6.1 s for an instrument that is quoted and
    never trades (a currency pair), 15.0 s of silence and then an error.
    """

    LAST_AND_NO_BOOK_S = 4.1
    BOOK_AND_NO_LAST_S = 6.1
    SILENT_S = 15.0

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

    # -- the broker edge
    async def get_snapshot(self, contract, *args, **kwargs):
        self.asked.append((contract.conId, asyncio.get_running_loop().time()))
        wait, answer = self._script[contract.conId]
        if wait:
            await asyncio.sleep(wait)
        if isinstance(answer, BaseException):
            raise answer
        return answer


def book_trader(positions: dict, *, quotes: Optional[Quotes] = None, portfolio_value: float = 250_000.0,
                journal_dir=None):
    """The review harness's real Trader over a book of several instruments.

    ``positions`` maps a contract to its signed quantity (zero = known and
    flat). Returns the trader with ``trader.lock`` (a ``LockLedger``),
    ``trader.quotes`` and ``trader.sent`` - ``(action, quantity, conId, when)``
    for every order the fake broker received, ``when`` on the running loop's
    clock.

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
    trader.client.get_snapshot = quotes.get_snapshot
    trader.client.ib.tickers = lambda: [full_quote(contract) for contract in book]
    trader.lock = LockLedger()
    trader._order_lock = trader.lock
    trader.sent = []
    received = trader.client.subscribe_place_order.side_effect

    async def place(contract, order):
        observable = await received(contract, order)
        trader.sent.append((str(order.action), float(order.totalQuantity), contract.conId,
                            asyncio.get_running_loop().time()))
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


class StorageRecorder:
    """Every DuckDB transaction (``DuckDBConnection.execute_atomic``) made while
    installed: which thread, and on whose behalf.

    The label is read off the call stack: the storage method that opened the
    transaction and the class of the first caller outside the storage layer,
    e.g. ``EventStore.query_since < RiskGate``. The caller's class, not its
    method: which component reads what on which thread is the fact; the name of
    the method it does it in is free to change.
    """

    _STORAGE_FILES = ('duckdb_store.py', 'event_store.py', 'proposal_store.py', 'position_groups.py',
                      'universe.py', 'data_access.py', 'store.py')
    #: The package's own directory - not the substring '/trader/', which is in
    #: every path of a checkout that lives under a directory of that name.
    _PACKAGE = os.path.dirname(os.path.abspath(trader_package.__file__)) + os.sep

    def __init__(self) -> None:
        self.calls: list[tuple[bool, str]] = []            # (on the watched thread, label)
        self._watched = threading.get_ident()

    def install(self, monkeypatch) -> 'StorageRecorder':
        """Watch the calling thread (the test's event loop runs on it)."""
        from trader.data.duckdb_store import DuckDBConnection
        self._watched = threading.get_ident()
        real = DuckDBConnection.execute_atomic
        recorder = self

        def recording(connection, *args, **kwargs):
            recorder.calls.append((threading.get_ident() == recorder._watched, recorder._label()))
            return real(connection, *args, **kwargs)

        monkeypatch.setattr(DuckDBConnection, 'execute_atomic', recording)
        return self

    def _label(self) -> str:
        frame = sys._getframe(2)
        storage = None
        while frame is not None:
            code = frame.f_code
            filename = os.path.basename(code.co_filename)
            if os.path.abspath(code.co_filename).startswith(self._PACKAGE):
                if filename in self._STORAGE_FILES:
                    if filename != 'duckdb_store.py':
                        storage = code.co_qualname
                else:
                    return f'{storage or "DuckDBConnection"} < {code.co_qualname.split(".")[0]}'
            frame = frame.f_back
        return f'{storage or "DuckDBConnection"} < (no caller in trader/)'

    def forget(self) -> None:
        self.calls.clear()

    def on_watched_thread(self) -> list[str]:
        return [label for watched, label in self.calls if watched]

    def off_watched_thread(self) -> list[str]:
        return [label for watched, label in self.calls if not watched]
