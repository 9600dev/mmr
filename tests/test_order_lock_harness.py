"""The instruments of ``tests/order_lock_harness.py``, tested.

The tests of this package state seconds on a virtual clock and name the
placement that held the account order lock. Whether such a statement means
anything once the code under test STOPS WAITING for something - which is what
every fix of a deadline does - rests on properties of the instruments that the
unmodified code never exercises. Each of them was wrong at some point, and each
was found by applying a plausible fix and watching a test say the wrong thing:

* a job that nobody waits for any more is still at work, and the clock must not
  move while it works (an open that a wrong deadline cure approved at 5 s was
  reported sent at 3600 s, or at 5 s, depending on which thread ran first);
* a job that is still waiting out a virtual wait when a test ends is let go:
  the run ends at once and no thread is left behind (a reply at 23 s beside an
  append held for 60 s ended the run with an error instead);
* a hold on the order lock is filed under the PLACEMENT, whichever of its
  tasks takes the lock, and ``placements_over`` waits for all of them (a
  handler that answers and lets the placement go on runs it in another task);
* a thread the loop did not start can wait out a virtual wait, and the clock
  still stands still while a job of the loop's is at work (a gate that gave up
  on a read made in a thread pool of its own sent an order at 0 s that was
  reported sent at 3600 s);
* more jobs can be waiting out a virtual wait at once than a default pool has
  threads (thirty orders in one hold, each of whose reads a deadline gave up
  on, brought a correct cure to a standstill for thirty real seconds);
* an order at the broker is filed under the placement it was SENT FOR, not
  under whichever request the clock makes it look like (the order that the
  first of two requests for the same order sends when its hour is up, in the
  instant the second is asked for, read as the second's, sent at once);
* the events of the book are dated in ONE clock, as the ledger dates them
  (after the first order that was replaced by another, the list the review
  harness keeps could no longer be read, and every later open was refused
  for that - whatever its history said).

And ``LaterClocks``, which a statement about an order LATER in an outage rests
on: the clocks it moves are the ones code could ask - however that code got
hold of them - and nothing else changes; it is gone again afterwards; a real
wait made under it still ends; and the virtual loop's own patience with a
worker thread is not shortened by it.
Since the third review of the package: "the ones code could ask" is every
module of a package that is handed over - loaded before the clocks were
installed or while they are, one that reads a clock in the middle of its own
import included - and the date a dataclass gives its records by default; and
a default that cannot be moved is SAID, with nothing left half installed.
"Gone again afterwards" includes what a module that was loaded meanwhile was
HANDED - a clock that read later already, as the default of a field or from
another module - and whatever was loaded last of all; and they are whole from
the instant the first of them can be read.
(``tests/test_outage_clock_census.py`` lists, of the clocks they do not reach,
the ones that can be seen in the source.)
Since the fourth: the wall clock that a module bound to a NAME of its own
when it was imported is moved as well, and so are the functions of ``time``
that read the wall clock in C when they are not told a time
(``time.localtime()``); and an object keeps the clocks of the moment it was
built - shown every jump when it is built under the clocks, none when it was
built before them.
"""
import asyncio
import dataclasses
import datetime as dt
import importlib
import sys
import threading
import time
import types
import warnings

import pytest

from order_lock_harness import LaterClocks, LockLedger, named, placements_over, run_on_virtual_clock


# --------------------------------------------------------------------------- the clock and worker threads

def test_a_wait_costs_no_real_time_and_reads_exactly():
    async def main(loop):
        await asyncio.sleep(15.0)
        assert loop.time() == 15.0
        await asyncio.to_thread(loop.takes, 4.1)            # a job that takes virtual time
        assert loop.time() == 15.0 + 4.1
        loop.takes(2.5)                                     # a call that blocks the loop thread
        assert loop.time() == 15.0 + 4.1 + 2.5

    run_on_virtual_clock(main)


def test_the_clock_stands_still_while_a_job_nobody_waits_for_is_at_work():
    """A deadline gives up on a job that waits an hour. A second job then does
    real work: the clock reads the deadline's instant when it is done, not the
    first job's hour."""
    async def main(loop):
        def given_up_on():
            loop.takes(3600.0)

        def at_work():
            time.sleep(0.05)                # real work: the clock must not move under it
            return loop.time()

        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(asyncio.to_thread(given_up_on), timeout=5.0)
        assert loop.time() == 5.0
        seen_by_the_job = await asyncio.to_thread(at_work)
        assert (seen_by_the_job, loop.time()) == (5.0, 5.0)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('waited_for', [False, True], ids=['nobody waits for the job', 'a task waits for the job'])
def test_a_job_still_waiting_out_a_virtual_wait_when_the_run_ends_is_let_go(waited_for):
    """The run returns what it returns, at the instant it returns it, and the
    job has run to its end by then: its thread was joined, not left behind."""
    finished = threading.Event()

    async def main(loop):
        def held():
            loop.takes(3600.0)
            finished.set()

        job = asyncio.to_thread(held)
        if waited_for:
            async def waiting():
                await job
            asyncio.ensure_future(waiting())
        else:
            asyncio.ensure_future(job)
        await asyncio.sleep(23.0)
        return loop.time()

    assert run_on_virtual_clock(main) == 23.0
    assert finished.is_set(), 'the job was left behind in its thread'


def test_a_job_that_ends_before_the_run_does_is_not_cut_short():
    """The control for the test above: letting go happens at the END of a run."""
    async def main(loop):
        seen = []

        def held():
            loop.takes(60.0)
            seen.append(loop.time())

        asyncio.ensure_future(asyncio.to_thread(held))
        await asyncio.sleep(100.0)
        return seen

    assert run_on_virtual_clock(main) == [60.0]


def test_a_thread_the_loop_did_not_start_waits_out_its_wait_without_moving_the_clock_under_a_job():
    """Code under test may read in a thread pool of its own - a synchronous
    function can only give up on a read that way. Such a thread waiting an hour
    is a timer and nothing else. Counted like a job of the loop's, it cancelled
    out one job that was really at work, and the clock ran to the end of the
    hour in the middle of that job: an order sent at 0 s was reported sent at
    3600 s, and "sent before the read had answered" could not be seen."""
    woken_at = []

    async def main(loop):
        def reads_for_an_hour():
            loop.takes(3600.0)
            woken_at.append(loop.time())

        reader = threading.Thread(target=reads_for_an_hour)
        reader.start()
        for _ in range(1000):                               # until the reader is waiting out its hour
            if loop._parked or woken_at:
                break
            await asyncio.to_thread(time.sleep, 0.005)      # each of these is a job of the loop's at work
        moved = 'the clock ran to the end of the thread\'s wait under a job that was at work'
        assert loop.time() == 0.0 and not woken_at, moved
        assert loop._parked, 'the thread never began its wait'

        def at_work():
            time.sleep(0.05)
            return loop.time()

        seen_by_the_job = await asyncio.to_thread(at_work)
        assert (seen_by_the_job, loop.time()) == (0.0, 0.0) and not woken_at, moved
        await asyncio.sleep(3600.0)
        await asyncio.to_thread(reader.join, 10.0)
        assert not reader.is_alive()
        return loop.time()

    assert run_on_virtual_clock(main) == 3600.0
    assert woken_at == [3600.0]


def test_more_jobs_can_be_waiting_out_a_virtual_wait_than_a_default_pool_has_threads():
    """A deadline gives up on a read that takes an hour - forty times in one
    hold, as a row of forty orders would. Each read keeps its thread until its
    hour is over. With Python's default pool (cpus + 4 threads, 32 at the
    most) the next job could not start once they were all waiting: the clock
    could not move, and the run stood still for thirty real seconds - a row of
    thirty orders took a correct deadline cure three minutes instead of none."""
    real = time.monotonic

    async def main(loop):
        for _read in range(40):
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(asyncio.to_thread(loop.takes, 3600.0), timeout=2.0)
        assert loop.time() == 80.0
        assert await asyncio.to_thread(lambda: 'started at once') == 'started at once'
        assert loop.time() == 80.0

    started = real()
    run_on_virtual_clock(main)
    assert real() - started < 20.0, 'the run stood still in real time'


# --------------------------------------------------------------------------- the lock and its placements

def test_a_hold_is_filed_under_the_placement_whichever_of_its_tasks_takes_the_lock():
    async def main(loop):
        lock = LockLedger()

        async def placement():
            async with lock:
                await asyncio.sleep(2.0)

        async def answers_and_lets_the_placement_go_on():
            task = asyncio.ensure_future(placement())
            await asyncio.wait({task}, timeout=1.0)
            return 'answered'

        first = named('first', answers_and_lets_the_placement_go_on())
        await asyncio.sleep(0.5)
        named('second', placement())
        assert await first == 'answered' and loop.time() == 1.0
        await placements_over()
        assert loop.time() == 4.0                               # the first holds it 0 to 2, the second 2 to 4
        assert (lock.waited_for('first'), lock.held_for('first')) == (0.0, 2.0)
        assert (lock.waited_for('second'), lock.held_for('second')) == (1.5, 2.0)

    run_on_virtual_clock(main)


def test_an_order_at_the_broker_is_filed_under_the_placement_it_was_sent_for():
    """Two requests for the SAME order, and a third the first one left behind.
    By the clock alone the order that the first request sends when its hour is
    up, in the instant the second is asked for, is the second's and was sent
    at once. ``sent_for`` says whose it is - also when it leaves in a task
    that the placement started and no longer waits for."""
    from order_lock_harness import LONG, SHORT, UNHELD, book_trader, close_trader

    async def main(loop):
        trader = book_trader({LONG: 100, SHORT: -40, UNHELD: 0})

        def cover():
            return trader.place_expressive_order(SHORT, 'BUY', 12, {'order_type': 'MARKET'})

        async def late(seconds):
            await asyncio.sleep(seconds)
            return await cover()

        async def answers_and_lets_the_order_go_on():
            asyncio.ensure_future(late(1_800.0))
            return 'answered'

        try:
            first = named('request 1', late(3_600.0))
            await asyncio.sleep(3_600.0)
            second = named('request 2', cover())
            assert (await first).is_success() and (await second).is_success()
            assert await named('request 3', answers_and_lets_the_order_go_on()) == 'answered'
            await placements_over()
            assert trader.sent == [('BUY', 12.0, SHORT.conId, 3_600.0)] * 2 + [('BUY', 12.0, SHORT.conId, 5_400.0)]
            assert sorted(trader.sent_for[:2]) == ['request 1', 'request 2'] and trader.sent_for[2] == 'request 3'
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


@pytest.mark.parametrize('ledger', ['the list the review harness keeps', 'the event store on a file'])
def test_an_open_that_follows_a_replaced_order_is_judged_on_its_history_whichever_store_keeps_it(tmp_path, ledger):
    """A sale through the long, asked for twice. The second one's reduction
    replaces the working orders of the first, and the lifecycle tracker dates
    their cancellation in UTC - beside submissions the executioner dated on
    the wall. The ledger keeps both in one clock. The list kept them as they
    came, could no longer be read ("can't compare offset-naive and
    offset-aware datetimes"), and refused the second opening half - and every
    open after it - for that."""
    from order_lock_harness import LONG, SHORT, UNHELD, book_trader, close_trader, storage_trader
    from trader.data.event_store import EventType

    async def main(loop):
        book = {LONG: 100, SHORT: -40, UNHELD: 0}
        trader = (book_trader(book, journal_dir=tmp_path) if ledger == 'the list the review harness keeps'
                  else storage_trader(tmp_path, book))
        try:
            for request in (1, 2):
                whole = await named(f'request {request}', trader.place_expressive_order(
                    LONG, 'SELL', 130, {'order_type': 'MARKET'}))
                assert whole.is_success(), f'request {request}: {whole.error}'
            assert [order[:3] for order in trader.sent] == [('SELL', 100.0, LONG.conId), ('SELL', 30.0, LONG.conId)] * 2
            kept = trader.event_store.query_since(dt.datetime(2026, 1, 1))
            assert sum(1 for event in kept if event.event_type == EventType.ORDER_CANCELLED) == 2, (
                'the second request replaced nothing: there is no cancellation among the rows, and nothing is shown')
            assert all(event.timestamp.tzinfo is None for event in kept), 'a row is not in the ledger\'s clock'
            first, last = min(event.timestamp for event in kept), max(event.timestamp for event in kept)
            assert (last - first).total_seconds() < _A_MOMENT, (
                f'rows written within a moment of each other are dated {last - first} apart: two clocks')
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)


def test_a_placement_that_never_took_the_lock_is_not_an_assertion_error():
    """A strict xfail expects its own assertion to fail: a placement that was
    cancelled in the queue must not look like one."""
    async def main(loop):
        lock = LockLedger()

        async def holder():
            async with lock:
                await asyncio.sleep(60.0)

        async def queued():
            async with lock:
                pass

        named('holder', holder())
        await asyncio.sleep(1.0)
        waiting = named('queued', queued())
        await asyncio.sleep(1.0)
        waiting.cancel()
        await placements_over()
        assert lock.held_for('holder') == 60.0
        with pytest.raises(LookupError) as raised:
            lock.waited_for('queued')
        assert not isinstance(raised.value, AssertionError)

    run_on_virtual_clock(main)


def test_placements_over_returns_at_once_when_nothing_is_left_and_says_so_when_one_never_ends():
    async def main(loop):
        await placements_over()
        assert loop.time() == 0.0
        stuck = named('stuck', asyncio.Event().wait())
        with pytest.raises(TimeoutError) as raised:
            await placements_over(within=30.0)
        assert not isinstance(raised.value, AssertionError)
        assert loop.time() == 30.0
        stuck.cancel()

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- the quote source

def test_the_waits_of_the_quote_source_are_what_the_adapters_own_constants_add_up_to():
    """``Quotes`` takes 4.1 / 6.1 / 15.0 / 17.0 s where the real
    ``IBAIORx.get_snapshot`` was measured to. Those are sums of the adapter's
    three waits and the 0.1 s it pauses before it returns - so a wait that is
    changed in the adapter makes the fake, and every second the tests of this
    package state with it, out of date HERE rather than nowhere. (That the real
    adapter takes exactly these sums is ``tests/test_snapshot_waits_bounds.py``,
    on a wire of its own.)

    17.0 s is a first tick 0.1 s before the request gives up, the grace for a
    previous close that does not come, and the pause. It is not the longest a
    request can take: a first tick later still, at 14.99 s, makes 17.09."""
    from order_lock_harness import Quotes
    from trader.listeners import ibreactive
    settle = 0.1
    assert Quotes.LAST_AND_NO_BOOK_S == pytest.approx(ibreactive.PARTIAL_WAIT + settle)
    assert Quotes.BOOK_AND_NO_LAST_S == pytest.approx(ibreactive.PARTIAL_WAIT + ibreactive.EXTRAS_GRACE + settle)
    assert Quotes.SILENT_S == ibreactive.HARD_WAIT
    assert Quotes.LATE_FIRST_TICK_S == pytest.approx((ibreactive.HARD_WAIT - 0.1) + ibreactive.EXTRAS_GRACE + settle)
    assert Quotes.LATE_FIRST_TICK_S > max(Quotes.SILENT_S, Quotes.BOOK_AND_NO_LAST_S, Quotes.LAST_AND_NO_BOOK_S)


def test_the_quote_source_answers_each_request_after_its_wait_and_counts_it():
    from order_lock_harness import LONG, SHORT, Quotes, full_quote

    async def main(loop):
        quotes = Quotes()
        quotes.full(LONG)
        quotes.late_first_tick(SHORT)
        # the full quote, and beside its prices the two things a quote says of itself as it is answered:
        # when it was received and of what type (tests/quote_support.py)
        expected = vars(full_quote(LONG))
        answered = vars(await quotes.get_snapshot(LONG))
        assert {name: answered[name] for name in expected} == expected and loop.time() == 0.0
        assert set(answered) - set(expected) == {'time', 'marketDataType'}
        late = await quotes.get_snapshot(SHORT)
        assert loop.time() == 17.0
        assert late.last == 12.50 and all(value != value for value in (late.bid, late.ask, late.close))
        quotes.silent(SHORT)
        with pytest.raises(TimeoutError):
            await quotes.get_snapshot(SHORT)
        assert quotes.asked == [(LONG.conId, 0.0), (SHORT.conId, 0.0), (SHORT.conId, 17.0)]

    run_on_virtual_clock(main)


# --------------------------------------------------------------------------- the other clocks

#: A module that gets hold of its clocks in every way a module can.
_READS_ITS_CLOCKS = '''
import datetime as dt
import time
from datetime import date, datetime
from time import monotonic, perf_counter_ns, time as wall_clock


def imported_inside_a_function():
    import time as imported_here
    return imported_here.monotonic()


def work_done():
    """The clocks that measure work, not time: seconds of processor time."""
    readings = {'time.process_time()': time.process_time(), 'time.thread_time()': time.thread_time()}
    if hasattr(time, 'clock_gettime'):
        readings['time.clock_gettime(CLOCK_PROCESS_CPUTIME_ID)'] = time.clock_gettime(time.CLOCK_PROCESS_CPUTIME_ID)
    return readings


def told_which_clock():
    """``time.clock_gettime``, where the platform has it."""
    if not hasattr(time, 'clock_gettime'):
        return {}
    return {'time.clock_gettime(CLOCK_MONOTONIC)': time.clock_gettime(time.CLOCK_MONOTONIC),
            'time.clock_gettime_ns(CLOCK_REALTIME)': time.clock_gettime_ns(time.CLOCK_REALTIME) / 1e9}


def seconds():
    """Each clock this module can ask, in seconds."""
    return {
        **told_which_clock(),
        'time.monotonic()': time.monotonic(),
        'time.monotonic(), imported inside a function': imported_inside_a_function(),
        'time.monotonic_ns()': time.monotonic_ns() / 1e9,
        'time.perf_counter()': time.perf_counter(),
        'time.time()': time.time(),
        'time.time_ns()': time.time_ns() / 1e9,
        'monotonic(), bound by name': monotonic(),
        'perf_counter_ns(), bound by name': perf_counter_ns() / 1e9,
        'time(), bound by name': wall_clock(),
        'dt.datetime.now()': dt.datetime.now().timestamp(),
        'dt.datetime.now(utc)': dt.datetime.now(dt.timezone.utc).timestamp(),
        'dt.datetime.today()': dt.datetime.today().timestamp(),
        'datetime.now(), bound by name': datetime.now().timestamp(),
    }
'''
#: ... of which these are reached through the ``time`` module itself, which is one for the whole process.
#: (``datetime.today`` and ``date.today`` are among them: CPython has them call ``time.time``;
#: ``datetime.now`` reads the system clock itself.)
_THROUGH_THE_TIME_MODULE = {
    'time.monotonic()', 'time.monotonic(), imported inside a function', 'time.monotonic_ns()',
    'time.perf_counter()', 'time.time()', 'time.time_ns()', 'dt.datetime.today()',
    'time.clock_gettime(CLOCK_MONOTONIC)', 'time.clock_gettime_ns(CLOCK_REALTIME)'}

# Real seconds a few lines of a test may take on a machine that is busy with something else.
_A_MOMENT = 30.0


def _a_module_that_reads_its_clocks():
    module = types.ModuleType('a_module_that_reads_its_clocks')
    exec(_READS_ITS_CLOCKS, module.__dict__)        # noqa: S102 - the source is the constant above
    return module


def test_every_clock_a_named_module_can_ask_reads_later_by_what_the_clocks_were_moved_on():
    module = _a_module_that_reads_its_clocks()
    before = module.seconds()
    with LaterClocks(module) as clocks:
        at_once = module.seconds()
        clocks.move_on(90.0)
        clocks.move_on(3_510.0)
        assert clocks.ahead == 3_600.0
        an_hour_later = module.seconds()
    afterwards = module.seconds()
    assert len(before) == 13 + len(module.told_which_clock())
    for clock in before:
        assert -1e-3 <= at_once[clock] - before[clock] < _A_MOMENT, f'{clock} moved before it was told to'
        assert 3_600.0 - 1e-3 <= an_hour_later[clock] - before[clock] < 3_600.0 + _A_MOMENT, (
            f'{clock} read {an_hour_later[clock] - before[clock]:g} s later, an hour after the clocks moved on')
        assert -1e-3 <= afterwards[clock] - before[clock] < _A_MOMENT, (
            f'{clock} still reads later after the clocks were taken out again')


def test_a_module_that_was_not_named_keeps_its_own_names_and_not_the_time_module():
    """What "not reached" means, exactly: the ``time`` module is one for the
    whole process, so its functions read later for everybody; a name a module
    bound for itself and its ``datetime.now`` do so only for a module the
    clocks were given."""
    named_module, another = _a_module_that_reads_its_clocks(), _a_module_that_reads_its_clocks()
    before = another.seconds()
    with LaterClocks(named_module) as clocks:
        clocks.move_on(3_600.0)
        an_hour_later = another.seconds()
    moved = {clock for clock in before if an_hour_later[clock] - before[clock] >= 3_600.0 - 1e-3}
    assert moved == _THROUGH_THE_TIME_MODULE & set(before)
    assert all(an_hour_later[clock] - before[clock] < _A_MOMENT for clock in set(before) - moved)


# A package on disk, imported the ordinary way. "Every loaded module of the
# package" is what the statements about a long outage move the wall clock for,
# because a cure can keep "since when has the store been down" in any of them.
# Which of them are loaded already depends on what ran before - and a cure can
# bring a module of its own that is first imported when a read fails.
_A_PACKAGE = {
    '__init__.py': '',
    'loaded_before.py': _READS_ITS_CLOCKS,
    'loaded_meanwhile.py': _READS_ITS_CLOCKS,
    'reads_a_clock_half_way_through_its_import.py': '''
import time

READ_HALF_WAY = time.time()         # the clocks look for new modules whenever one of them is read ...
import datetime as dt               # noqa: E402  ... and this name is bound after that


def wall_clock():
    return dt.datetime.now().timestamp()
''',
    # Two modules that are HANDED their clocks, whatever those are at the moment they are loaded:
    # a dataclass is handed ``time.monotonic`` itself as the default of a field ...
    'dates_its_records.py': '''
import datetime as dt
import time
from dataclasses import dataclass, field


@dataclass
class Record:
    quantity: float
    written: dt.datetime = field(default_factory=dt.datetime.now)
    noted: dt.datetime = field(default_factory=dt.datetime.utcnow)
    ticks: float = field(default_factory=time.monotonic)
    counted: int = field(default_factory=time.time_ns)
''',
    # ... and this one takes the wall clock from a module of the package that was loaded before it.
    'is_handed_the_wall_clock.py': '''
from dataclasses import dataclass, field

from .loaded_before import date, datetime, dt


@dataclass
class Record:
    quantity: float
    written: datetime = field(default_factory=dt.datetime.now)
    noted: datetime = field(default_factory=datetime.utcnow)
    today: datetime = field(default_factory=datetime.today)
    day: date = field(default_factory=date.today)


def wall_clock():
    return {'dt.datetime.now()': dt.datetime.now().timestamp(),
            'datetime.now(utc), bound by name': datetime.now(dt.timezone.utc).timestamp()}
''',
}


@pytest.fixture
def a_package(tmp_path, monkeypatch):
    """The name of a package nobody has imported yet; whatever of it a test
    loads is unloaded again afterwards."""
    name = 'a_package_of_modules_that_read_their_clocks'
    directory = tmp_path / name
    directory.mkdir()
    for file, source in _A_PACKAGE.items():
        (directory / file).write_text(source)
    monkeypatch.syspath_prepend(str(tmp_path))
    importlib.invalidate_caches()
    assert not [loaded for loaded in sys.modules if loaded.split('.')[0] == name]
    yield name
    for loaded in [loaded for loaded in sys.modules if loaded.split('.')[0] == name]:
        del sys.modules[loaded]


def _an_hour_later(reading, was, clock):
    return 3_600.0 - 1e-3 <= reading[clock] - was[clock] < 3_600.0 + _A_MOMENT


def test_every_module_of_a_named_package_reads_later_also_one_that_is_loaded_while_the_clocks_are_installed(
        a_package):
    """And a module of no named package keeps its own names, as before. When
    the clocks are taken out again every name reads the real clock - the ones
    the module that was loaded meanwhile bound to a clock that read later
    (``from time import monotonic``) included."""
    package = importlib.import_module(a_package)
    loaded_before = importlib.import_module(f'{a_package}.loaded_before')
    of_no_package = _a_module_that_reads_its_clocks()
    was = loaded_before.seconds()
    with LaterClocks(packages=(package,)) as clocks:
        loaded_meanwhile = importlib.import_module(f'{a_package}.loaded_meanwhile')
        clocks.move_on(3_600.0)
        before, meanwhile, not_named = loaded_before.seconds(), loaded_meanwhile.seconds(), of_no_package.seconds()
    afterwards = {**{f'{clock}, loaded before': reading for clock, reading in loaded_before.seconds().items()},
                  **{f'{clock}, loaded meanwhile': reading for clock, reading in loaded_meanwhile.seconds().items()}}
    assert len(was) == 13 + len(loaded_before.told_which_clock())
    for clock in was:
        assert _an_hour_later(before, was, clock), f'{clock} of a module that was loaded before the clocks'
        assert _an_hour_later(meanwhile, was, clock), (
            f'{clock} of a module that was loaded while the clocks were installed read '
            f'{meanwhile[clock] - was[clock]:g} s later, an hour after they moved on')
    assert {clock for clock in was if _an_hour_later(not_named, was, clock)} == _THROUGH_THE_TIME_MODULE & set(was)
    for clock, reading in afterwards.items():
        assert -1e-3 <= reading - was[clock.rsplit(', loaded ', 1)[0]] < _A_MOMENT, (
            f'{clock}: still reads later after the clocks were taken out again')


def test_a_module_that_is_loaded_meanwhile_reads_later_from_the_next_reading_of_any_clock_on(a_package):
    """Without the test moving anything: the clocks follow another one (a
    virtual loop's, here a constant hour), and a module of the package that
    is loaded under them is looked through when a clock is next read."""
    package = importlib.import_module(a_package)
    real = time.time
    with LaterClocks(packages=(package,), following=lambda: 3_600.0):
        loaded_meanwhile = importlib.import_module(f'{a_package}.loaded_meanwhile')
        time.monotonic()                                        # somebody reads a clock
        was = real()
        readings = loaded_meanwhile.seconds()
    for clock in ('dt.datetime.now()', 'dt.datetime.now(utc)', 'datetime.now(), bound by name',
                  'time(), bound by name'):
        assert 3_600.0 - 1e-3 <= readings[clock] - was < 3_600.0 + _A_MOMENT, clock


def test_a_module_whose_import_reads_a_clock_is_looked_through_when_its_import_is_over(a_package):
    """The look for new modules is set off by a reading of a clock, and a
    module can read one in the middle of its own import - before it has bound
    the names that come after. Looked through at that moment and never again,
    it kept the real wall clock for good."""
    package = importlib.import_module(a_package)
    real = time.time
    with LaterClocks(packages=(package,)) as clocks:
        clocks.move_on(3_600.0)
        began = real()
        module = importlib.import_module(f'{a_package}.reads_a_clock_half_way_through_its_import')
        assert 3_600.0 - 1e-3 <= module.READ_HALF_WAY - began < 3_600.0 + _A_MOMENT, 'its import read no clock'
        clocks.move_on(60.0)
        assert 3_660.0 - 1e-3 <= module.wall_clock() - began < 3_660.0 + _A_MOMENT, (
            'the wall clock of a module that read a clock in the middle of its import was not moved')
    assert -1e-3 <= module.wall_clock() - began < _A_MOMENT


_A_DAY = 86_400.0


def _ahead_of_the_real_clocks(real, dated, handed):
    """Seconds by which what two modules of the package were handed reads
    ahead of the real clocks (``real``: ``time.time``, ``time.monotonic`` and
    ``time.time_ns`` as they were before any clock was installed), read first.
    The one that is a date is in whole days."""
    wall_clock, ticks, counted = real
    began, began_ticks, began_counted = wall_clock(), ticks(), counted()
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', DeprecationWarning)     # the real ``utcnow`` is on its way out
        record, other = dated.Record(7.5), handed.Record(2.5)

    def utc(naive):
        return naive.replace(tzinfo=dt.timezone.utc).timestamp()

    return {
        'time.monotonic, the default of a field': record.ticks - began_ticks,
        'time.time_ns, the default of a field': (record.counted - began_counted) / 1e9,
        'dt.datetime.now, the default of a field': record.written.timestamp() - began,
        'dt.datetime.utcnow, the default of a field': utc(record.noted) - began,
        'the dt.datetime.now of another module, the default of a field': other.written.timestamp() - began,
        'the datetime.utcnow of another module, the default of a field': utc(other.noted) - began,
        'the datetime.today of another module, the default of a field': other.today.timestamp() - began,
        'the date.today of another module, the default of a field': (
            (other.day - dt.date.fromtimestamp(began)).days * _A_DAY),
        **{f'{clock}, taken from another module': reading - began
           for clock, reading in handed.wall_clock().items()}}


def _reads_later_by(seconds, reading, clock):
    if clock.startswith('the date.today'):
        return reading >= seconds - _A_DAY          # a date: a night, or a change of the clocks, may lie between
    return seconds - 1e-3 <= reading < seconds + _A_MOMENT


def _reads_the_real_clock(reading, clock):
    return -1e-3 <= reading <= (_A_DAY if clock.startswith('the date.today') else _A_MOMENT)


def test_what_a_module_was_handed_while_the_clocks_were_installed_is_the_real_clock_again_afterwards(a_package):
    """A module that is loaded while the clocks are installed is HANDED
    clocks that read later already: ``time.monotonic`` as the default of a
    dataclass's field, the ``dt`` of a module of the package that was loaded
    before it. Nothing is put in their place - and so nothing was put back:
    such a module went on reading later for good, its records dated three
    days ahead in every test that came after, and the next clocks to be
    installed could not move it any more.

    Each reads later while the clocks are installed, the real clock once they
    are taken out, and later again - by what THOSE are moved on - under the
    next ones."""
    package = importlib.import_module(a_package)
    importlib.import_module(f'{a_package}.loaded_before')
    real = (time.time, time.monotonic, time.time_ns)
    with LaterClocks(packages=(package,)) as clocks:
        clocks.move_on(_A_DAY)
        dated = importlib.import_module(f'{a_package}.dates_its_records')
        handed = importlib.import_module(f'{a_package}.is_handed_the_wall_clock')
        default = {field.name: field.default_factory for field in dataclasses.fields(dated.Record)}
        assert default['ticks'] is not real[1] and default['counted'] is not real[2] and handed.dt is not dt, (
            'these modules were handed the real clocks: this test would prove nothing')
        clocks.move_on(2 * _A_DAY)
        meanwhile = _ahead_of_the_real_clocks(real, dated, handed)
    afterwards = _ahead_of_the_real_clocks(real, dated, handed)
    with LaterClocks(packages=(package,)) as clocks:
        clocks.move_on(5 * _A_DAY)
        under_the_next = _ahead_of_the_real_clocks(real, dated, handed)
    and_after_those = _ahead_of_the_real_clocks(real, dated, handed)
    assert len(meanwhile) == 10
    for clock in meanwhile:
        assert _reads_later_by(3 * _A_DAY, meanwhile[clock], clock), (
            f'{clock}: read {meanwhile[clock]:g} s ahead, three days after the clocks moved on')
        assert _reads_the_real_clock(afterwards[clock], clock), (
            f'{clock}: still reads {afterwards[clock]:g} s ahead after the clocks were taken out again')
        assert _reads_later_by(5 * _A_DAY, under_the_next[clock], clock), (
            f'{clock}: read {under_the_next[clock]:g} s ahead under the next clocks, five days after they moved on')
        assert _reads_the_real_clock(and_after_those[clock], clock), clock
    assert handed.dt is dt and handed.datetime is dt.datetime and handed.date is dt.date, (
        'what another module handed over was not given back as the real thing')


def test_a_module_that_is_loaded_last_of_all_reads_the_real_clock_when_the_clocks_are_taken_out(a_package):
    """The look for new modules is set off by a reading of a clock, or by
    moving the clocks on. A module that is loaded after the last of those -
    its import is the last thing that happens under the clocks - was never
    looked through, and the names it had bound to clocks that read later
    (``from time import monotonic``) were its own for good. The clocks look
    once more when they are taken out."""
    package = importlib.import_module(a_package)
    loaded_before = importlib.import_module(f'{a_package}.loaded_before')
    was = loaded_before.seconds()
    with LaterClocks(packages=(package,)) as clocks:
        clocks.move_on(3_600.0)
        loaded_last = importlib.import_module(f'{a_package}.loaded_meanwhile')
    afterwards = loaded_last.seconds()
    assert set(afterwards) == set(was)
    for clock in was:
        assert -1e-3 <= afterwards[clock] - was[clock] < _A_MOMENT, (
            f'{clock} of a module that was loaded last of all still reads '
            f'{afterwards[clock] - was[clock]:g} s later after the clocks were taken out')


def test_a_clock_that_is_read_the_moment_it_is_put_in_place_finds_the_clocks_whole(a_package):
    """Another thread can read a clock in the instant it is put in place. A
    reading sets off the look for the modules of the package, and the look
    puts the stand-in for the wall clock where each of them holds ``dt``: it
    has to exist by then. Made after the clocks of ``time`` were in place, it
    was ``None`` for the length of a few instructions - and a module that was
    looked through just then was handed ``None`` for its wall clock.

    "Another thread" is played by the ``time`` module itself, which for the
    length of this test reads a clock as soon as it has been handed it."""
    package = importlib.import_module(a_package)
    loaded_before = importlib.import_module(f'{a_package}.loaded_before')
    was = loaded_before.seconds()
    real, read = time.monotonic, []

    class ReadsAClockAsSoonAsItIsPut(types.ModuleType):
        def __setattr__(self, name, value):
            super().__setattr__(name, value)
            if name == 'monotonic' and value is not real:
                read.append(value())

    time.__class__ = ReadsAClockAsSoonAsItIsPut
    try:
        with LaterClocks(packages=(package,)) as clocks:
            clocks.move_on(3_600.0)
            an_hour_later = loaded_before.seconds()
    finally:
        time.__class__ = types.ModuleType
    assert len(read) == 1, 'no clock was read while the clocks were being installed: nothing is shown'
    for clock in was:
        assert _an_hour_later(an_hour_later, was, clock), f'{clock} of a module that was looked through just then'
    afterwards = loaded_before.seconds()
    for clock in was:
        assert -1e-3 <= afterwards[clock] - was[clock] < _A_MOMENT, f'{clock}: still reads later afterwards'


#: A module whose records are dated by a clock they were HANDED when their
#: class was made: nothing is looked up in the module when a record is built.
_DATES_ITS_RECORDS = '''
import datetime as dt
import time
from dataclasses import dataclass, field


@dataclass
class Record:
    quantity: float
    written: dt.datetime = field(default_factory=dt.datetime.now)
    ticks: float = field(default_factory=time.monotonic)
    legs: list = field(default_factory=list)


@dataclass
class Amended(Record):
    """Its own ``__init__``, generated again, with the defaults it inherits."""
    reason: str = 'a price that was mistyped'


@dataclass(init=False)
class WrittenByHand:
    written: dt.datetime = field(default_factory=dt.datetime.now)

    def __init__(self):
        self.written = dt.datetime(2026, 12, 8, 14, 5)
'''


def _a_module_that_dates_its_records(*, without=''):
    module = types.ModuleType('a_module_that_dates_its_records')
    source = _DATES_ITS_RECORDS
    if without:
        source = source[:source.index(f'@dataclass(init=False)\nclass {without}')]
    exec(source, module.__dict__)                  # noqa: S102 - the source is the constant above
    return module


def test_a_record_that_is_dated_by_a_default_factory_is_dated_later_when_it_is_built_later():
    """Every order reaches the risk gate as a ``Signal``, and a ``Signal``
    carries the instant it was built: ``field(default_factory=dt.datetime.now)``.
    That clock is not a global anybody looks up. Left where it was, the
    twentieth order of an outage that had lasted a day was dated within a
    millisecond of the first - for a cure that needs no clock but the orders'
    own dates."""
    module = _a_module_that_dates_its_records(without='WrittenByHand')
    real, real_ticks = dt.datetime.now, time.monotonic
    kept = dt.datetime(2026, 12, 8, 14, 5, 30)
    with LaterClocks(module) as clocks:
        clocks.move_on(3_600.0)
        began, began_ticks = real(), real_ticks()
        record, amended, given = module.Record(7.5), module.Amended(2.5), module.Record(7.5, written=kept, ticks=11.5)
        assert type(record.written) is dt.datetime and record.legs == [] and record.legs is not amended.legs
        for name, built in (('a record', record), ('a record of a class that inherits the default', amended)):
            assert 3_600.0 - 1e-3 <= (built.written - began).total_seconds() < 3_600.0 + _A_MOMENT, (
                f'{name} built an hour after the clocks moved on is dated {built.written - began} later')
            assert 3_600.0 - 1e-3 <= built.ticks - began_ticks < 3_600.0 + _A_MOMENT, name
        assert (given.written, given.ticks) == (kept, 11.5), 'a date that was handed over was replaced'
    afterwards = module.Amended(2.5)
    assert -1e-3 <= (afterwards.written - began).total_seconds() < _A_MOMENT, 'still dated later afterwards'
    assert -1e-3 <= afterwards.ticks - began_ticks < _A_MOMENT


def test_a_default_that_these_clocks_cannot_move_is_said_and_not_passed_over():
    """A dataclass that was handed a clock and builds its records in an
    ``__init__`` of its own: there is no cell to move. A statement about a
    later order would then be about one dated NOW - so the clocks say so
    instead of being installed, and leave nothing behind."""
    module = _a_module_that_dates_its_records()
    real = time.monotonic
    with pytest.raises(AssertionError, match='WrittenByHand.written defaults to a clock'):
        with LaterClocks(module):
            pass                                    # pragma: no cover - never reached
    assert time.monotonic is real, 'half-installed clocks were left behind'
    with LaterClocks():                             # ... and they can be installed again
        pass


def test_the_clocks_that_measure_work_done_are_left_alone():
    """How long an outage has lasted is not read off processor time: those
    clocks stay what they are, the one ``time.clock_gettime`` is told to read
    included."""
    module = _a_module_that_reads_its_clocks()
    before = module.work_done()
    with LaterClocks(module) as clocks:
        clocks.move_on(3_600.0)
        an_hour_later = module.work_done()
    assert len(before) >= 2
    for clock in before:
        assert 0.0 <= an_hour_later[clock] - before[clock] < _A_MOMENT, f'{clock} was moved on'


def test_what_the_stand_ins_for_the_wall_clock_build_is_the_real_thing():
    """The code under test compares, stores and serialises what ``datetime``
    gives it: an object of a subclass, or an ``isinstance`` that stopped
    holding, would change that code and not only its clock."""
    module = _a_module_that_reads_its_clocks()
    real_wall_clock = time.time
    with LaterClocks(module) as clocks:
        clocks.move_on(3 * 86_400.0)
        now, aware, today = module.dt.datetime.now(), module.datetime.now(dt.timezone.utc), module.dt.date.today()
        assert (type(now), type(aware), type(today), type(module.date.today())) == (
            dt.datetime, dt.datetime, dt.date, dt.date)
        assert now.tzinfo is None and aware.utcoffset() == dt.timedelta(0)
        really_today = dt.date.fromtimestamp(real_wall_clock())
        # three days on; two or four when midnight, or a change of the clocks, falls in between
        assert (today - really_today).days in (2, 3, 4) and module.date.today() >= today
        naive_utc = module.dt.datetime.utcnow()
        assert type(naive_utc) is dt.datetime and naive_utc.tzinfo is None
        three_days_on = real_wall_clock() + 3 * 86_400.0
        assert abs(naive_utc.replace(tzinfo=dt.timezone.utc).timestamp() - three_days_on) < _A_MOMENT
        # the classes are still the classes, for everything but the clock
        assert isinstance(now, module.dt.datetime) and isinstance(now, module.datetime)
        assert isinstance(today, module.dt.date) and isinstance(now, module.dt.date)
        assert not isinstance(today, module.dt.datetime) and not isinstance('2026-12-08', module.dt.date)
        assert issubclass(dt.datetime, module.dt.date) and not issubclass(dt.date, module.dt.datetime)
        assert module.dt.datetime(2026, 12, 8, 14, 5) == dt.datetime(2026, 12, 8, 14, 5)
        assert module.dt.date(2026, 12, 8) == dt.date(2026, 12, 8)
        assert module.dt.datetime.combine(today, module.dt.time.min) == dt.datetime.combine(today, dt.time.min)
        assert module.dt.datetime.fromisoformat('2026-12-08T14:05:00') == dt.datetime(2026, 12, 8, 14, 5)
        assert module.dt.datetime.min is dt.datetime.min and module.dt.timedelta is dt.timedelta
        assert module.dt.timezone is dt.timezone and module.dt.time is dt.time
    assert module.dt is dt and module.datetime is dt.datetime and module.date is dt.date


def test_the_clock_of_an_ordinary_event_loop_moves_with_them_and_a_real_wait_still_ends():
    """Nothing is frozen: a wait made while the clocks read an hour later ends
    when its real time is over."""
    real = time.monotonic

    async def main():
        loop = asyncio.get_running_loop()
        with LaterClocks() as clocks:
            started = loop.time()
            clocks.move_on(3_600.0)
            assert 3_600.0 <= loop.time() - started < 3_600.0 + _A_MOMENT
            began = real()
            await asyncio.sleep(0.05)                           # the loop's wait
            assert threading.Event().wait(0.05) is False        # a thread's
            await asyncio.to_thread(time.sleep, 0.05)           # a worker's
            assert 0.14 <= real() - began < _A_MOMENT
        assert loop.time() - started < _A_MOMENT

    asyncio.run(main())


def test_a_wait_that_is_in_progress_when_the_clocks_jump_ends_early():
    """Why a test moves the clocks BETWEEN operations: a timer that was set
    before the jump is read against the clock after it."""
    real = time.monotonic

    async def main():
        with LaterClocks() as clocks:
            five_minutes = asyncio.ensure_future(asyncio.sleep(300.0))
            await asyncio.sleep(0)                              # the timer is set
            began = real()
            clocks.move_on(600.0)
            await asyncio.wait_for(five_minutes, timeout=_A_MOMENT)
            assert real() - began < _A_MOMENT

    asyncio.run(main())


def test_following_a_virtual_clock_the_clocks_move_as_the_loop_does():
    real = time.monotonic

    async def main(loop):
        with LaterClocks(following=loop.time) as clocks:
            began = time.monotonic()
            await asyncio.sleep(600.0)
            assert clocks.ahead == loop.time() == 600.0
            assert 600.0 <= time.monotonic() - began < 600.0 + _A_MOMENT
            loop.takes(30.0)                                    # the loop thread, blocked for 30 s
            await asyncio.to_thread(loop.takes, 4.1)            # a job that takes 4.1 s
            assert clocks.ahead == loop.time() == pytest.approx(634.1)

            def at_work():
                time.sleep(0.05)
                return time.monotonic() - began

            assert 634.1 - 1e-6 <= await asyncio.to_thread(at_work) < 634.1 + _A_MOMENT
            clocks.move_on(10.0)                                # ... and what the test adds itself
            assert clocks.ahead == pytest.approx(644.1) and loop.time() == pytest.approx(634.1)
        return real()

    started = real()
    assert run_on_virtual_clock(main) - started < _A_MOMENT, 'ten virtual minutes took real time'


def test_the_virtual_loops_patience_with_a_job_is_measured_in_real_time_whatever_the_clocks_read():
    """The loop gives a worker thread thirty REAL seconds before it says the
    test cannot finish. Read off ``time.monotonic``, that patience ended the
    moment the clocks moved on an hour under a job that was at work."""
    async def main(loop):
        with LaterClocks() as clocks:
            def at_work():
                time.sleep(0.1)                 # the loop has begun to wait for this job
                clocks.move_on(3_600.0)
                time.sleep(0.1)                 # ... and goes on waiting, an hour later on every clock
                return 'done'

            assert await asyncio.to_thread(at_work) == 'done'
            assert loop.time() == 0.0

    run_on_virtual_clock(main)


def test_the_clocks_are_not_installed_over_clocks_that_are_not_the_real_ones():
    """Two sets of clocks at once would each read the other's as "real"."""
    real = time.monotonic
    with LaterClocks() as clocks:
        with pytest.raises(AssertionError):
            LaterClocks().__enter__()
        with pytest.raises(AssertionError):
            clocks.__enter__()
        with pytest.raises(AssertionError):
            clocks.move_on(-1.0)
    assert time.monotonic is real
    with LaterClocks():                         # and once they are gone, they can be installed again
        pass
    assert time.monotonic is real


# --------------------------------------------------------------------------- a clock that is kept as an object
#
# (The fourth review.) Two ways of holding a clock that no statement about a
# long outage could see. A cure that timed the outage on either, refused for
# half a minute and then carried on without the order history, passed them all
# - and approved an open after 31 real seconds:
#
# * the wall clock bound to a name of a module's own when the module is
#   imported (``_now = dt.datetime.now``). Moving the module's ``dt`` does not
#   move it: the name does not look ``dt`` up again. But it is a global like
#   any other, and it is now moved like one;
# * a clock an OBJECT keeps from the moment it was built (``self._clock =
#   time.monotonic`` in an ``__init__``). Nothing can move that from outside.
#   What is pinned here is the rule the statements follow instead: an object
#   that is built while the clocks are installed reads later with them, one
#   that was built before them never does - so the Trader, the gate and the
#   executioner of a statement about time are built INSIDE the ``with``.

_BINDS_THE_WALL_CLOCK_TO_NAMES_OF_ITS_OWN = '''
import datetime as dt
from datetime import date, datetime

now = dt.datetime.now
utcnow = datetime.utcnow
today = dt.datetime.today
day = date.today
since = dt.datetime(2026, 12, 8, 14, 5)         # a datetime, not a clock: it stays what it is


def seconds():
    """Each of the four, called: the first three in seconds, the fourth in days."""
    return {'now()': now().timestamp(), 'utcnow()': utcnow().replace(tzinfo=dt.timezone.utc).timestamp(),
            'today()': today().timestamp(), 'day()': float(day().toordinal())}


class Outage:
    """Times an outage on the clocks it is handed when it is BUILT."""

    def __init__(self, clock=None, wall_clock=None):
        import time
        self._clock = clock or time.monotonic
        self._now = wall_clock or dt.datetime.now
        self.began, self.began_at = self._clock(), self._now()

    def lasted(self):
        return {'the clock of time it was built with': self._clock() - self.began,
                'the wall clock it was built with': (self._now() - self.began_at).total_seconds()}
'''
#: ... and one that is HANDED its wall clock by a module of the package that was loaded before it.
_A_PACKAGE['binds_the_wall_clock.py'] = _BINDS_THE_WALL_CLOCK_TO_NAMES_OF_ITS_OWN
_A_PACKAGE['binds_the_wall_clock_meanwhile.py'] = _BINDS_THE_WALL_CLOCK_TO_NAMES_OF_ITS_OWN
_A_PACKAGE['binds_a_wall_clock_it_was_handed.py'] = '''
from .loaded_before import date, datetime, dt

now = dt.datetime.now
utcnow = datetime.utcnow
today = dt.datetime.today
day = date.today


def seconds():
    return {'now()': now().timestamp(), 'utcnow()': utcnow().replace(tzinfo=dt.timezone.utc).timestamp(),
            'today()': today().timestamp(), 'day()': float(day().toordinal())}
'''
_BOUND_TO_A_NAME = ('now', 'utcnow', 'today', 'day')


def _the_wall_clock_of(module):
    """What the four names read, the real ``utcnow`` (on its way out) without its warning."""
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', DeprecationWarning)
        return module.seconds()


def _later_by(seconds, reading, was, clock):
    if clock == 'day()':                            # whole days: a night, or a change of the clocks, may lie between
        return seconds / _A_DAY - 1 <= reading[clock] - was[clock] <= seconds / _A_DAY + 1
    return seconds - 1e-3 <= reading[clock] - was[clock] < seconds + _A_MOMENT


def test_the_wall_clock_bound_to_a_name_of_a_modules_own_reads_later_and_is_the_real_one_again_afterwards():
    module = types.ModuleType('a_module_that_binds_the_wall_clock')
    exec(_BINDS_THE_WALL_CLOCK_TO_NAMES_OF_ITS_OWN, module.__dict__)    # noqa: S102 - the source is the constant above
    bound = {name: getattr(module, name) for name in _BOUND_TO_A_NAME}
    was = _the_wall_clock_of(module)
    with LaterClocks(module) as clocks:
        at_once = module.seconds()
        clocks.move_on(3 * _A_DAY)
        three_days_on = module.seconds()
        assert type(module.now()) is dt.datetime and type(module.day()) is dt.date
    afterwards = _the_wall_clock_of(module)
    assert set(was) == {'now()', 'utcnow()', 'today()', 'day()'}
    for clock in was:
        assert _later_by(0.0, at_once, was, clock), f'{clock} moved before it was told to'
        assert _later_by(3 * _A_DAY, three_days_on, was, clock), (
            f'{clock}, bound to a name of the module\'s own when it was imported, read '
            f'{three_days_on[clock] - was[clock]:g} later, three days after the clocks moved on')
        assert _later_by(0.0, afterwards, was, clock), f'{clock} still reads later after the clocks were taken out'
    assert all(getattr(module, name) == real for name, real in bound.items()), 'a name was not given the real clock back'
    assert module.since == dt.datetime(2026, 12, 8, 14, 5) and module.dt is dt


def test_the_wall_clock_a_module_of_a_named_package_binds_to_a_name_is_moved_whenever_the_module_is_loaded(a_package):
    """Loaded before the clocks were installed, loaded while they are - and
    bound from a ``dt`` that another module of the package handed over, which
    read later already: each reads later with them, and the real clock once
    they are gone (the last of the three had nothing put in its place, and so
    had nothing put back)."""
    package = importlib.import_module(a_package)
    importlib.import_module(f'{a_package}.loaded_before')
    before = importlib.import_module(f'{a_package}.binds_the_wall_clock')
    was = _the_wall_clock_of(before)
    with LaterClocks(packages=(package,)) as clocks:
        clocks.move_on(_A_DAY)
        meanwhile = importlib.import_module(f'{a_package}.binds_the_wall_clock_meanwhile')
        handed = importlib.import_module(f'{a_package}.binds_a_wall_clock_it_was_handed')
        assert handed.dt is not dt and handed.now != dt.datetime.now, (
            'this module was handed the real wall clock: this test would prove nothing')
        clocks.move_on(2 * _A_DAY)
        three_days_on = {'loaded before': before.seconds(), 'loaded meanwhile': meanwhile.seconds(),
                         'handed its wall clock': handed.seconds()}
    afterwards = {'loaded before': _the_wall_clock_of(before), 'loaded meanwhile': _the_wall_clock_of(meanwhile),
                  'handed its wall clock': _the_wall_clock_of(handed)}
    for loaded, reading in three_days_on.items():
        for clock in was:
            assert _later_by(3 * _A_DAY, reading, was, clock), (
                f'{clock} of a module that was {loaded}: read {reading[clock] - was[clock]:g} later, three days '
                'after the clocks moved on')
            assert _later_by(0.0, afterwards[loaded], was, clock), (
                f'{clock} of a module that was {loaded}: still reads later after the clocks were taken out')
    for module in (before, meanwhile, handed):
        assert (module.now, module.utcnow, module.today, module.day) == (
            dt.datetime.now, dt.datetime.utcnow, dt.datetime.today, dt.date.today)


def test_an_object_keeps_the_clocks_of_the_moment_it_was_built():
    """Built while the clocks are installed, it is shown every jump; built
    before them, none - whatever is moved afterwards. That is why a statement
    about an outage that LASTS builds its Trader inside the ``with``."""
    module = types.ModuleType('a_module_whose_objects_keep_their_clocks')
    exec(_BINDS_THE_WALL_CLOCK_TO_NAMES_OF_ITS_OWN, module.__dict__)    # noqa: S102 - the source is the constant above
    built_before = module.Outage()
    with LaterClocks(module) as clocks:
        built_under = module.Outage()
        handed_its_clocks = module.Outage(clock=time.perf_counter, wall_clock=module.datetime.utcnow)
        clocks.move_on(3_600.0)
        before, under, handed = built_before.lasted(), built_under.lasted(), handed_its_clocks.lasted()
    assert len(under) == 2
    for clock in under:
        assert 3_600.0 - 1e-3 <= under[clock] < 3_600.0 + _A_MOMENT, (
            f'{clock}: an object that was built while the clocks were installed was not shown the hour')
        assert 3_600.0 - 1e-3 <= handed[clock] < 3_600.0 + _A_MOMENT, (
            f'{clock}: an object that was handed its clocks while they were installed was not shown the hour')
        assert -1e-3 <= before[clock] < _A_MOMENT, (
            f'{clock}: an object that was built BEFORE the clocks were installed was shown the hour - the '
            'statements about a long outage no longer have to build their Trader under the clocks; say so there')


# --------------------------------------------------------------------------- the wall clock, asked of ``time`` in C
#
# (The fourth review.) ``time.localtime()``, ``gmtime()``, ``ctime()``,
# ``asctime()`` and ``strftime(format)`` read the wall clock themselves when
# they are not told a time - in C, where moving ``time.time`` moves nothing. A
# gate that timed an outage on ``time.mktime(time.localtime())``, refused for
# half a minute and carried on without the order history after that, passed
# every statement about a long outage: "``time.*`` for every module" was the
# functions that RETURN a clock's reading, and not the ones that use it.

_ASKS_TIME_WHAT_TIME_IT_IS = '''
import time
from time import gmtime, localtime as local

FORMAT = '%Y-%m-%d %H:%M:%S %j'


def readings():
    """Each of the five, not told a time: what it answers, as it answers it."""
    return {'localtime': tuple(time.localtime()), 'localtime, told None': tuple(time.localtime(None)),
            'gmtime': tuple(time.gmtime()), 'ctime': time.ctime(), 'asctime': time.asctime(),
            'strftime': time.strftime(FORMAT),
            'localtime, bound by name': tuple(local()), 'gmtime, bound by name': tuple(gmtime())}


def told(seconds):
    """... and told one."""
    date = time.localtime(seconds)
    return {'localtime': tuple(date), 'gmtime': tuple(time.gmtime(seconds)), 'ctime': time.ctime(seconds),
            'asctime': time.asctime(date), 'strftime': time.strftime(FORMAT, date),
            'localtime, bound by name': tuple(local(seconds)), 'gmtime, bound by name': tuple(gmtime(seconds))}
'''


def _it_is(reading, clock, at, real):
    """Whether ``reading`` is what the function answers for some second of the half minute from ``at`` on."""
    name = clock.split(',')[0]
    for second in range(-1, int(_A_MOMENT) + 1):
        if name in ('asctime', 'strftime'):
            date = real['localtime'](at + second)
            expected = real[name](date) if name == 'asctime' else real[name]('%Y-%m-%d %H:%M:%S %j', date)
        else:
            expected = real[name](at + second)
        if reading == (tuple(expected) if isinstance(reading, tuple) else expected):
            return True
    return False


def test_the_functions_of_time_that_read_the_wall_clock_when_they_are_not_told_a_time_read_it_later():
    module = types.ModuleType('a_module_that_asks_time_what_time_it_is')
    exec(_ASKS_TIME_WHAT_TIME_IT_IS, module.__dict__)       # noqa: S102 - the source is the constant above
    real = {name: getattr(time, name) for name in ('time', 'localtime', 'gmtime', 'ctime', 'asctime', 'strftime')}
    a_time = 1_796_734_805.25                       # told this, each answers for this - whatever the clocks read
    was_told = module.told(a_time)
    with LaterClocks(module) as clocks:
        began = real['time']()
        at_once = module.readings()
        clocks.move_on(3 * _A_DAY + 7_260.0)
        later, told_meanwhile = module.readings(), module.told(a_time)
    afterwards, ended = module.readings(), real['time']()
    assert set(at_once) == {'localtime', 'localtime, told None', 'gmtime', 'ctime', 'asctime', 'strftime',
                            'localtime, bound by name', 'gmtime, bound by name'}
    for clock in at_once:
        assert _it_is(at_once[clock], clock, began, real), f'{clock} moved before it was told to: {at_once[clock]}'
        assert _it_is(later[clock], clock, began + 3 * _A_DAY + 7_260.0, real), (
            f'time.{clock}(), not told a time, read {later[clock]} three days and two hours after the clocks '
            f'moved on from {at_once[clock]}')
        assert not _it_is(later[clock], clock, began, real), f'{clock}: nothing is shown'
        assert _it_is(afterwards[clock], clock, ended, real), (
            f'{clock} still reads later after the clocks were taken out: {afterwards[clock]}')
    assert told_meanwhile == was_told, 'a function that was TOLD a time answered for another'
    assert (module.local, module.gmtime, time.strftime) == (real['localtime'], real['gmtime'], real['strftime'])
