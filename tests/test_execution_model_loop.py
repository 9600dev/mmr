"""The virtual-time event loop under the execution model (``tests/execution_model/vloop.py``).

Every test here is about the HARNESS: what "time" means in a model run. None
imports the code under test.

The loop is built from public asyncio API plus one assumption about CPython
(how the timeout handed to the selector is computed). The first test states
that assumption; the loop also checks it by itself before the first
``VirtualLoop`` of a process is built, so no test order can skip it.
"""
import ast
import asyncio
import contextvars
import io
import threading
import time
import tokenize
from pathlib import Path

import pytest

from execution_model import vloop
from execution_model.vloop import (
    CallHung, CallerClock, Deadlock, InterpreterMismatch, Livelock, LoopError, ThreadStalled,
    VirtualClock, VirtualLoop, check_interpreter, virtual_loop,
)

SOURCE = Path(vloop.__file__)


@pytest.fixture
def loop():
    with virtual_loop() as instance:
        yield instance


def periodic(loop, period, fired=None):
    """A pulse: a coroutine that wakes every ``period`` seconds for ever."""
    async def pulse():
        while True:
            await asyncio.sleep(period)
            if fired is not None:
                fired.append(loop.elapsed())
    return loop.create_task(pulse())


# ---------------------------------------------------------------------------
# The one assumption about CPython, and the promise of public API only
# ---------------------------------------------------------------------------

def test_this_interpreter_hands_the_selector_the_timeout_the_loop_relies_on():
    check_interpreter()


def test_the_interpreter_check_has_teeth():
    """Stand-ins for an interpreter that behaves otherwise: a loop that asks its selector
    for 6 s where the timer is 5 s away, and one that never says "nothing is pending"."""
    class AsksForTooMuch(VirtualLoop):
        def call_at(self, when, callback, *args, context=None):
            return super().call_at(when + 1.0, callback, *args, context=context)

    class NeverIdle(VirtualLoop):
        def create_future(self):
            self.call_later(1.0, lambda: None)                   # a timer where the check expects none
            return super().create_future()

    for stand_in in (AsksForTooMuch, NeverIdle):
        with pytest.raises(InterpreterMismatch, match='does not compute the selector timeout'):
            check_interpreter(lambda: stand_in(_checked=True))


def test_the_selector_is_asked_exactly_what_the_design_says(loop):
    loop.waits = []
    loop.call_soon(lambda: None)
    loop.call_later(7.5, lambda: None)
    loop.advance(10.0)
    assert loop.waits[0] == 0                                    # something was runnable
    assert [wait for wait in loop.waits if wait] == [7.5, 2.5]   # then exactly the distance to each timer


def test_no_private_asyncio_attribute_is_used():
    """Public asyncio API only. In particular not ``_ready``, ``_scheduled`` or ``_run_once``."""
    source = SOURCE.read_text()
    names = {token.string for token in tokenize.generate_tokens(io.StringIO(source).readline)
             if token.type == tokenize.NAME}
    assert not names & {'_ready', '_scheduled', '_run_once'}

    tree = ast.parse(source)
    defined = {'_real_time'}
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            defined.add(node.name)
        elif isinstance(node, (ast.Assign, ast.AnnAssign, ast.AugAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                for inner in ast.walk(target):
                    if isinstance(inner, ast.Attribute):
                        defined.add(inner.attr)
                    elif isinstance(inner, ast.Name):
                        defined.add(inner.id)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value.startswith('_v'):
            defined.add(node.value)                              # __slots__
    private = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)
               and node.attr.startswith('_') and not node.attr.startswith('__')}
    assert private <= defined, f'reads private attributes it does not own: {sorted(private - defined)}'


def test_the_loops_own_attributes_cannot_collide_with_asyncios():
    stock = asyncio.SelectorEventLoop()
    try:
        with virtual_loop() as loop:
            mine = set(vars(loop)) - set(vars(stock))
            assert mine and all(name.startswith('_v') or name == 'waits' for name in mine), sorted(mine)
            assert not {name for name in vars(stock) if name.startswith('_v')}
    finally:
        stock.close()


# ---------------------------------------------------------------------------
# Timers: deadline order, ties in scheduling order
# ---------------------------------------------------------------------------

def test_timers_fire_in_deadline_order_and_ties_in_scheduling_order(loop):
    fired = []
    base = loop.time()
    loop.call_at(base + 5.0, fired.append, 'far')
    for index in range(20):
        loop.call_at(base + 1.0, fired.append, index)            # twenty timers for one instant
        loop.call_at(base + 1.5, fired.append, f'later-{index}')
    loop.call_later(1.0, fired.append, 'also at one second')     # scheduled last, by another route
    loop.call_at(base + 0.25, fired.append, 'first')
    loop.advance(10.0)
    assert fired == (['first'] + list(range(20)) + ['also at one second']
                     + [f'later-{index}' for index in range(20)] + ['far'])


def test_a_timer_runs_with_the_clock_reading_exactly_its_deadline(loop):
    seen = []
    base = loop.time()
    for delay in (0.1, 0.3, 1e-3, 0.05, 8.0, 0.2 + 0.1, 86_400.0 + 0.7):
        loop.call_at(base + delay, lambda when=base + delay: seen.append(loop.time() == when))
    loop.advance(90_000.0)
    assert seen == [True] * 7
    assert loop.time() == base + 90_000.0


def test_advancing_moves_the_clock_by_exactly_what_was_asked(loop):
    for step in (0.05, 0.3, 0.5, 1.0, 60.0, 0.001):
        before = loop.time()
        loop.advance(step)
        assert loop.time() == before + step
    with pytest.raises(ValueError):
        loop.advance(-1.0)


def test_a_cancelled_timer_does_not_run_even_when_cancelled_by_its_neighbour(loop):
    fired = []
    when = loop.time() + 1.0
    handles = {}
    loop.call_at(when, lambda: (fired.append('first'), handles['third'].cancel()))
    cancelled_before = loop.call_at(when, fired.append, 'second')
    handles['third'] = loop.call_at(when, fired.append, 'third')
    loop.call_at(when, fired.append, 'fourth')
    cancelled_before.cancel()
    loop.advance(2.0)
    assert fired == ['first', 'fourth']
    assert cancelled_before.cancelled() and handles['third'].cancelled()


def test_the_clock_never_visits_an_instant_whose_timers_were_all_cancelled(loop):
    handles = [loop.call_later(50.0, lambda: None) for _ in range(3)]
    for handle in handles:
        handle.cancel()
    loop.waits = []
    with pytest.raises(Deadlock):                                # nothing is pending any more
        loop.run_until_complete(loop.create_future())
    assert loop.waits == [None] and loop.elapsed() == 0.0


def test_a_timer_that_raises_is_reported_and_the_rest_of_its_instant_still_runs(loop):
    reported, fired = [], []
    loop.set_exception_handler(lambda _loop, context: reported.append(context))
    when = loop.time() + 1.0

    def broken():
        raise ValueError('boom')
    handle = loop.call_at(when, broken)
    loop.call_at(when, fired.append, 'after the broken one')
    loop.advance(2.0)
    assert fired == ['after the broken one']
    assert len(reported) == 1 and isinstance(reported[0]['exception'], ValueError)
    assert reported[0]['handle'] is handle


def test_an_interrupt_inside_one_timer_does_not_lose_the_rest_of_its_instant(loop):
    fired = []
    when = loop.time() + 1.0

    def interrupted():
        raise KeyboardInterrupt
    loop.call_at(when, fired.append, 'before')
    loop.call_at(when, interrupted)
    cancelled = loop.call_at(when, fired.append, 'cancelled')
    loop.call_at(when, fired.append, 'after')
    cancelled.cancel()
    with pytest.raises(KeyboardInterrupt):
        loop.advance(2.0)
    assert fired == ['before']
    loop.call_at(when, fired.append, 'armed later for the same instant')
    loop.settle()
    assert fired == ['before', 'after', 'armed later for the same instant']


def test_a_timer_runs_in_the_context_it_was_scheduled_in(loop):
    variable = contextvars.ContextVar('variable', default='unset')
    seen = []
    variable.set('at scheduling')
    loop.call_later(1.0, lambda: seen.append(variable.get()))
    variable.set('later')
    context = contextvars.copy_context()
    context.run(variable.set, 'explicit')
    loop.call_later(1.0, lambda: seen.append(variable.get()), context=context)
    loop.advance(2.0)
    assert seen == ['at scheduling', 'explicit']


def test_what_call_at_returns_is_a_timer_handle(loop):
    handle = loop.call_later(3.0, lambda: None)
    assert isinstance(handle, asyncio.TimerHandle)
    assert handle.when() == loop.time() + 3.0 and not handle.cancelled()
    handle.cancel()
    assert handle.cancelled()
    with pytest.raises(TypeError):
        loop.call_at(None, lambda: None)


def test_the_same_script_gives_the_same_schedule_twice():
    def script():
        with virtual_loop() as loop:
            trace = []

            async def worker(name, delay, repeats):
                for index in range(repeats):
                    await asyncio.sleep(delay)
                    trace.append((name, index, loop.elapsed()))
                    if index == 1:
                        trace.append((name, await asyncio.to_thread(lambda: 'thread')))
            for name, delay, repeats in (('a', 0.3, 5), ('b', 0.5, 3), ('c', 0.3, 5), ('d', 1.5, 1)):
                loop.create_task(worker(name, delay, repeats))
            loop.advance(4.0)
            return trace
    first, second = script(), script()
    assert first == second and len(first) == 17


# ---------------------------------------------------------------------------
# Threads cannot lose to virtual time
# ---------------------------------------------------------------------------

def test_a_thread_that_sleeps_fifty_real_milliseconds_beats_a_one_millisecond_virtual_timer(loop):
    order = []
    loop.call_later(0.001, order.append, 'timer')

    def slow():
        time.sleep(0.05)
        return 'thread'
    loop.run_in_executor(None, slow).add_done_callback(lambda future: order.append(future.result()))
    loop.advance(1.0)
    assert order == ['thread', 'timer']


def test_to_thread_is_covered_too_and_a_virtual_timeout_cannot_fire_under_it(loop):
    async def offloaded():
        return await asyncio.wait_for(asyncio.to_thread(lambda: (time.sleep(0.05), 'answered')[1]), timeout=0.001)
    assert loop.run(offloaded()) == 'answered'
    assert loop.elapsed() == 0.0


def test_a_thread_the_loop_did_not_start_holds_the_clock_when_declared(loop):
    order = []
    future = loop.create_future()

    def worker():
        time.sleep(0.05)
        loop.call_soon_threadsafe(future.set_result, 'posted')

    async def waits_for_it():
        with loop.offloading():
            threading.Thread(target=worker).start()
            order.append(await future)
    loop.call_later(0.001, order.append, 'timer')
    loop.run(waits_for_it())
    loop.advance(1.0)
    assert order == ['posted', 'timer']


def test_what_a_thread_posts_is_run_and_the_wake_up_pipe_does_not_fill(loop):
    received = []

    def poster():
        for index in range(20_000):
            loop.call_soon_threadsafe(received.append, index)
    thread = threading.Thread(target=poster)

    async def until_done():
        thread.start()
        await asyncio.to_thread(thread.join)
    loop.run(until_done())
    loop.settle()
    assert received == list(range(20_000))
    assert loop._vselector._real.select(0) == []                # nothing left unread in the pipe
    assert loop.elapsed() == 0.0


def test_work_that_never_comes_back_is_named_thread_stalled(loop):
    release = threading.Event()
    loop.THREAD_PATIENCE = 0.2
    future = loop.run_in_executor(None, release.wait)
    try:
        started = time.perf_counter()
        with pytest.raises(ThreadStalled, match='0.2s of real time'):
            loop.run_until_complete(future)
        assert 0.15 < time.perf_counter() - started < 5.0
        assert loop.elapsed() == 0.0                             # the clock did not move meanwhile
    finally:
        release.set()
    loop.THREAD_PATIENCE = 60.0
    assert loop.run(future) is True


# ---------------------------------------------------------------------------
# settle / advance / run
# ---------------------------------------------------------------------------

def test_settle_runs_everything_runnable_and_moves_no_time(loop):
    order = []

    def chain(depth):
        order.append(depth)
        if depth < 50:
            loop.call_soon(chain, depth + 1)
    loop.call_soon(chain, 0)
    loop.call_at(loop.time(), order.append, 'a timer due now')
    # Inside asyncio's own clock resolution (a nanosecond), where a real loop would call it due.
    almost = loop.call_later(1e-10, order.append, 'a timer due in a tenth of a nanosecond')
    assert almost.when() > loop.time()
    loop.call_later(30.0, order.append, 'a timer due later')
    before = loop.time()
    loop.settle()
    assert loop.time() == before
    assert order[:2] == [0, 'a timer due now'] and order[2:] == list(range(1, 51))
    loop.settle()
    assert len(order) == 52                                      # idle: settling again changes nothing
    loop.advance(1.0)
    assert order[-1] == 'a timer due in a tenth of a nanosecond'


def test_settle_waits_for_a_thread_without_moving_the_clock(loop):
    done = []
    loop.run_in_executor(None, lambda: time.sleep(0.03)).add_done_callback(lambda _future: done.append(True))
    loop.call_later(0.001, done.append, 'timer')
    loop.settle()
    assert done == [True] and loop.elapsed() == 0.0


def test_settle_with_nothing_at_all_to_do_is_not_a_deadlock(loop):
    loop.settle()
    assert loop.elapsed() == 0.0


def test_run_returns_the_answer_and_raises_what_the_call_raised(loop):
    async def answer():
        await asyncio.sleep(0.3)
        return 42

    async def fails():
        await asyncio.sleep(0.1)
        raise KeyError('refused')
    started = loop.time()
    assert loop.run(answer()) == 42
    assert loop.time() == started + 0.3
    with pytest.raises(KeyError):
        loop.run(fails())
    assert loop.time() == started + 0.3 + 0.1


def test_run_raises_call_hung_on_an_unbounded_await_while_a_periodic_timer_exists(loop):
    """Deadlock detection alone never sees this: with a pulse alive the loop is never
    idle, so the unbounded await spins through virtual time for ever."""
    pulses = []
    periodic(loop, 30.0, pulses)
    cancelled = []

    async def waits_for_ever():
        try:
            await loop.create_future()
        except asyncio.CancelledError:
            cancelled.append(True)
            raise

    started = time.perf_counter()
    with pytest.raises(CallHung) as hung:
        loop.run(waits_for_ever(), limit=300.0)
    assert time.perf_counter() - started < 2.0                  # not a 600 s pytest timeout
    assert hung.value.limit == 300.0
    assert loop.elapsed() == 300.0                               # exactly the bound, in virtual time
    assert len(pulses) == 10                                     # the pulse kept running meanwhile
    assert cancelled == [True]                                   # the hung call was cancelled
    assert 'waits_for_ever' in hung.value.waiting_at[0] and __file__ in hung.value.waiting_at[0]
    assert '300s of virtual time' in str(hung.value)


def test_the_bound_is_the_loops_own_a_call_that_swallows_its_cancellation_is_still_hung(loop):
    periodic(loop, 30.0)
    swallowed = []

    async def stubborn():
        while True:
            try:
                await loop.create_future()
            except asyncio.CancelledError:
                if swallowed:
                    raise
                swallowed.append(True)                           # carries on waiting, once

    task = loop.create_task(stubborn())
    with pytest.raises(CallHung):
        loop.run(task, limit=10.0)
    assert swallowed == [True] and not task.done()
    task.cancel()
    loop.settle()
    assert task.cancelled()


def test_a_call_that_answers_at_its_bound_has_answered(loop):
    async def just_in_time():
        await asyncio.sleep(10.0)
        return 'answered'
    assert loop.run(just_in_time(), limit=10.0) == 'answered'


def test_nothing_runnable_no_timer_and_no_thread_is_named_deadlock(loop):
    loop.waits = []
    with pytest.raises(Deadlock, match='waiting, without a bound'):
        loop.run_until_complete(loop.create_future())
    assert loop.waits == [None]


def test_a_callback_that_re_arms_itself_for_the_instant_it_runs_at_is_named_livelock(loop):
    loop.SPIN_LIMIT = 500
    for arm in (lambda again: loop.call_at(loop.time(), again),     # a timer for "now", as a request throttle does
                lambda again: loop.call_soon(again)):
        running = [True]

        def again():
            if running[0]:
                arm(again)
        loop.call_soon(again)
        with pytest.raises(Livelock, match='without the clock moving'):
            loop.advance(1.0)
        assert loop.elapsed() == 0.0
        running[0] = False
        loop.settle()


def test_a_loop_the_code_under_test_runs_by_itself_cannot_spin_through_time_for_ever(loop):
    """``Trader.connect()`` is synchronous: it calls ``run_until_complete`` itself, with no
    bound of the harness's around it."""
    periodic(loop, 30.0)
    started = time.perf_counter()
    with pytest.raises(CallHung, match='ran by itself'):
        loop.run_until_complete(loop.create_future())
    assert time.perf_counter() - started < 5.0
    assert VirtualLoop.HORIZON - 30.0 <= loop.elapsed() <= VirtualLoop.HORIZON
    loop.advance(2 * VirtualLoop.HORIZON)                        # the harness's own moves are not bound by it


def test_stopping_the_loop_under_a_call_is_an_error_not_an_answer(loop):
    async def stops_the_loop():
        loop.stop()
        await loop.create_future()
    with pytest.raises(LoopError, match='not by its bound'):
        loop.run(stops_the_loop())


def test_ten_thousand_virtual_seconds_of_a_periodic_timer_cost_under_fifty_real_milliseconds(loop):
    def cost(arm):
        best_wall = best_cpu = float('inf')
        for _ in range(7):                                       # the least-disturbed of seven
            stop = arm()
            wall, cpu = time.perf_counter(), time.thread_time()
            loop.advance(10_000.0)
            best_wall = min(best_wall, time.perf_counter() - wall)
            best_cpu = min(best_cpu, time.thread_time() - cpu)
            stop()
        return best_wall, best_cpu

    # A 30 s pulse, the shape of the service's own periodic work: 333 wake-ups.
    def pulse():
        task = periodic(loop, 30.0)
        return lambda: (task.cancel(), loop.settle())
    wall, _cpu = cost(pulse)
    assert wall < 0.050, f'{wall * 1e3:.1f} ms'

    # A 1 s timer: 10,000 firings. Judged on this thread's CPU time, which a busy
    # machine does not inflate; it is what keeps a system call out of every pass.
    fired = [0]

    def every_second():
        running = [True]

        def tick():
            if running[0]:
                fired[0] += 1
                loop.call_later(1.0, tick)
        loop.call_later(1.0, tick)
        return lambda: running.__setitem__(0, False)
    _wall, cpu = cost(every_second)
    assert fired[0] >= 7 * 10_000 - 7
    assert cpu < 0.050, f'{cpu * 1e3:.1f} ms'


# ---------------------------------------------------------------------------
# Connections: in memory, never the network
# ---------------------------------------------------------------------------

def test_create_connection_reaches_a_registered_listener_and_nothing_else(loop):
    class Echo(asyncio.Transport):
        def __init__(self, protocol):
            super().__init__()
            self.protocol = protocol

        def write(self, data):
            self.protocol.data_received(bytes(data).upper())

    class Listener:
        def connect(self, loop, protocol):
            return Echo(protocol)

    class Client(asyncio.Protocol):
        received = b''

        def connection_made(self, transport):
            self.transport = transport

        def data_received(self, data):
            self.received += data

    loop.listen('simulated-gateway', 4002, Listener())

    async def dial():
        transport, protocol = await loop.create_connection(Client, 'simulated-gateway', 4002)
        transport.write(b'hello')
        return protocol.received
    assert loop.run(dial()) == b'HELLO'

    for host, port in (('127.0.0.1', 7497), ('simulated-gateway', 4001), ('example.com', 80)):
        with pytest.raises(ConnectionRefusedError, match='nothing is listening'):
            loop.run(loop.create_connection(Client, host, port))
    loop.unlisten('simulated-gateway', 4002)
    with pytest.raises(ConnectionRefusedError):
        loop.run(loop.create_connection(Client, 'simulated-gateway', 4002))
    assert loop.elapsed() == 0.0


# ---------------------------------------------------------------------------
# The clocks
# ---------------------------------------------------------------------------

def test_caller_clock_sleep_on_the_driver_thread_advances_virtual_time(loop):
    clock = CallerClock(loop)
    fired = []
    loop.call_later(0.2, fired.append, 'fell due during the sleep')
    started = time.perf_counter()
    before = clock.monotonic()
    clock.sleep(5.0)
    assert time.perf_counter() - started < 1.0                   # no real sleep
    assert loop.elapsed() == 5.0 and clock.monotonic() - before == 5.0
    assert fired == ['fell due during the sleep']


def test_caller_clock_sleep_on_any_other_thread_really_sleeps(loop):
    clock = CallerClock(loop)
    measured = {}

    def elsewhere():
        started = time.perf_counter()
        clock.sleep(0.05)
        measured['slept'] = time.perf_counter() - started
        measured['monotonic'] = clock.monotonic()
    thread = threading.Thread(target=elsewhere)
    thread.start()
    thread.join()
    assert measured['slept'] >= 0.045
    assert loop.elapsed() == 0.0                                 # virtual time did not move
    assert abs(measured['monotonic'] - time.monotonic()) < 60.0  # and that thread reads the real clock


def test_caller_clock_reaches_code_that_imports_time_inside_a_function(loop):
    """``trader/sdk.py`` does exactly this in ``to_market`` (a 0.2 s poll against a deadline)."""
    clock = CallerClock(loop)
    originals = (time.sleep, time.monotonic, time.time)

    def poll_like_the_sdk(wait=5.0):
        import time as local_time
        deadline = local_time.monotonic() + wait
        polls = 0
        while local_time.monotonic() < deadline:
            polls += 1
            local_time.sleep(0.25)
        return polls

    measured = {}

    def elsewhere():
        started = time.perf_counter()
        time.sleep(0.05)                                         # the patched function, on another thread
        measured['slept'] = time.perf_counter() - started

    async def inside_the_loop():
        return time.monotonic(), time.time()                     # server code is not the caller

    started = time.perf_counter()
    with clock.patched():
        assert poll_like_the_sdk() == 20
        assert time.time() == loop.wall()
        thread = threading.Thread(target=elsewhere)
        thread.start()
        thread.join()
        inside = loop.run(inside_the_loop())
    assert time.perf_counter() - started < 2.0
    assert loop.elapsed() == 5.0
    assert measured['slept'] >= 0.045 and loop.elapsed() == 5.0
    assert abs(inside[0] - time.monotonic()) < 60.0 and inside[0] != loop.time()
    assert abs(inside[1] - time.time()) < 60.0
    assert (time.sleep, time.monotonic, time.time) == originals  # put back


def test_caller_clock_patches_nest_and_unwind(loop):
    originals = (time.sleep, time.monotonic, time.time)
    outer, inner = CallerClock(loop), CallerClock(loop)
    with outer.patched():
        with inner.patched():
            time.sleep(1.0)
        time.sleep(1.0)
    assert loop.elapsed() == 2.0
    assert (time.sleep, time.monotonic, time.time) == originals


def test_virtual_clock_reads_the_worlds_time_on_every_thread(loop):
    clock = VirtualClock(loop)
    loop.advance(12.5)
    read = {}
    thread = threading.Thread(target=lambda: read.update(
        monotonic=clock.monotonic(), wall=clock.time(), perf=clock.perf_counter(), ns=clock.monotonic_ns()))
    thread.start()
    thread.join()
    assert read == {'monotonic': loop.time(), 'wall': loop.wall(), 'perf': loop.time(),
                    'ns': int(loop.time() * 1_000_000_000)}
    assert clock.time() - loop.wall() == 0.0 and clock.time_ns() == int(loop.wall() * 1_000_000_000)
    assert clock.strftime is time.strftime and clock.gmtime is time.gmtime   # everything else is the real module


def test_the_virtual_wall_clock_starts_at_the_real_one_and_then_follows_virtual_time():
    before = time.time()
    with virtual_loop() as loop:
        assert before <= loop.wall() <= time.time()
        started = loop.wall()
        loop.advance(3600.0)
        assert loop.wall() - started == pytest.approx(3600.0, abs=1e-6)
    with virtual_loop(epoch=1_800_000_000.0) as loop:
        loop.advance(1.5)
        assert loop.wall() == 1_800_000_001.5


def test_virtual_clock_sleep_passes_virtual_time_for_the_driver_and_real_time_for_a_thread(loop):
    clock = VirtualClock(loop)
    clock.sleep(2.0)
    assert loop.elapsed() == 2.0
    slept = {}

    def elsewhere():
        started = time.perf_counter()
        clock.sleep(0.05)
        slept['real'] = time.perf_counter() - started
    thread = threading.Thread(target=elsewhere)
    thread.start()
    thread.join()
    assert slept['real'] >= 0.045 and loop.elapsed() == 2.0
    with pytest.raises(ValueError):
        clock.sleep(-1.0)


def test_a_blocking_sleep_inside_the_loop_passes_time_while_nothing_else_runs(loop):
    """What ``time.sleep`` in a coroutine does to a real loop: timers that fall due during
    it run late, after it returns."""
    clock = VirtualClock(loop)
    order = []
    loop.call_later(1.0, lambda: order.append(('timer', loop.elapsed())))

    async def blocks():
        clock.sleep(2.0)
        order.append(('after the sleep', loop.elapsed()))
    loop.run(blocks())
    assert order == [('after the sleep', 2.0), ('timer', 2.0)]


# ---------------------------------------------------------------------------
# The end of a loop
# ---------------------------------------------------------------------------

def test_a_finished_loop_leaves_no_loop_no_task_and_no_executor_thread_behind():
    before = {thread.ident for thread in threading.enumerate()}
    with virtual_loop() as loop:
        task = periodic(loop, 1.0)
        loop.run(asyncio.to_thread(lambda: None))
        workers = {thread for thread in threading.enumerate() if thread.ident not in before}
        assert workers                                           # the default executor started one
        loop.advance(5.0)
    assert loop.is_closed() and task.cancelled()
    assert not any(thread.is_alive() for thread in workers)
    with pytest.raises(RuntimeError):
        asyncio.get_event_loop_policy().get_event_loop()         # as after asyncio.run(): none is current
    with pytest.raises(RuntimeError, match='closed'):
        loop.call_later(1.0, lambda: None)
    loop.finish()                                                # idempotent
