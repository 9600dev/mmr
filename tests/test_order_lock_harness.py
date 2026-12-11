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
  reported sent at 3600 s).
"""
import asyncio
import threading
import time

import pytest

from order_lock_harness import LockLedger, named, placements_over, run_on_virtual_clock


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
        assert await quotes.get_snapshot(LONG) == full_quote(LONG) and loop.time() == 0.0
        late = await quotes.get_snapshot(SHORT)
        assert loop.time() == 17.0
        assert late.last == 12.50 and all(value != value for value in (late.bid, late.ask, late.close))
        quotes.silent(SHORT)
        with pytest.raises(TimeoutError):
            await quotes.get_snapshot(SHORT)
        assert quotes.asked == [(LONG.conId, 0.0), (SHORT.conId, 0.0), (SHORT.conId, 17.0)]

    run_on_virtual_clock(main)
