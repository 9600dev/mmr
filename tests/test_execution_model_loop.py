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
import re
import selectors
import signal
import socket
import sys
import threading
import time
import tokenize
import types
from concurrent.futures import ThreadPoolExecutor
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

    # One stand-in for each thing the check looks at, failing that one and nothing before it.
    class ReadsAnotherClock(VirtualLoop):
        def elapsed(self):                                       # a callback that does not read its deadline
            return super().elapsed() + 1.0

    class _WithoutZeros(list):
        def append(self, wait):
            if wait != 0:
                super().append(wait)

    class IsNotAskedToWaitZero(VirtualLoop):                     # something is runnable, and no wait of 0 is asked for
        waits = property(lambda self: vars(self).get('recorded'),
                         lambda self, value: vars(self).update(
                             recorded=None if value is None else _WithoutZeros(value)))

    class WakesHalfway(VirtualLoop):                             # asked to wait 2.5 s where the next timer is 5 s away
        def call_at(self, when, callback, *args, context=None):
            super().call_at(self.time() + (when - self.time()) / 2, lambda: None)
            return super().call_at(when, callback, *args, context=context)

    class ExpectsShorterWaits(VirtualLoop):
        LONGEST_JUMP = 3_600.0          # as if asyncio asked for longer waits in one go than the loop allows for

    for stand_in, said in (
            (ReadsAnotherClock, r"callbacks ran as \['soon', 6\.0, 100001\.0\]"),
            (IsNotAskedToWaitZero, r'with a callback ready the selector was asked to wait \[5\.0\], not 0'),
            (WakesHalfway, r'the waits asked for were \[2\.5, 2\.5, '),
            (ExpectsShorterWaits, 'one wait asked for was 86400s, longer than the 3600s')):
        made = []
        with pytest.raises(InterpreterMismatch, match=said):
            check_interpreter(lambda: (made.append(stand_in(_checked=True)), made[0])[1])
        assert made[0].is_closed()                               # the check closes its loop, also when it fails
    made = []
    check_interpreter(lambda: (made.append(VirtualLoop(_checked=True)), made[0])[1])
    assert made[0].is_closed()


def test_the_interpreter_is_checked_before_the_first_loop_of_a_process(monkeypatch):
    """The guard does not depend on this file being run, or run first: building the first
    ``VirtualLoop`` of a process runs the check, and the second does not run it again."""
    calls = []
    monkeypatch.setattr(vloop, '_interpreter_checked', False)
    monkeypatch.setattr(vloop, 'check_interpreter', lambda: calls.append('checked'))
    VirtualLoop().close()
    VirtualLoop().close()
    assert calls == ['checked']
    monkeypatch.setattr(vloop, '_interpreter_checked', False)

    def mismatch():
        raise InterpreterMismatch('this interpreter behaves otherwise')
    monkeypatch.setattr(vloop, 'check_interpreter', mismatch)
    for _attempt in range(2):                                    # a failed check is not remembered as passed
        with pytest.raises(InterpreterMismatch):
            VirtualLoop()


def test_a_process_starts_with_the_interpreter_unchecked():
    """The test above sets the flag itself. What makes the check run in a real process is the
    value the module STARTS with: loaded afresh, it has checked nothing, and building its
    first loop is what checks."""
    import importlib.util
    spec = importlib.util.spec_from_file_location('execution_model_vloop_loaded_afresh', SOURCE)
    fresh = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fresh)
    assert fresh._interpreter_checked is False
    fresh.VirtualLoop().close()
    assert fresh._interpreter_checked is True


def test_the_selector_is_asked_exactly_what_the_design_says(loop):
    loop.waits = []
    loop.call_soon(lambda: None)
    loop.call_later(7.5, lambda: None)
    loop.advance(10.0)
    assert loop.waits[0] == 0                                    # something was runnable
    assert [wait for wait in loop.waits if wait] == [7.5, 2.5]   # then exactly the distance to each timer


def _private_names_touched(source: str) -> tuple:
    """(attribute accesses, names spelt as strings): every name with one leading underscore that
    the module reaches on an object, with the class it does so in ('' outside any class)."""
    tree = ast.parse(source)
    touched, spelt = set(), set()

    def walk(node, owner: str, parent=None) -> None:
        if isinstance(node, ast.ClassDef):
            owner = node.name
        if isinstance(node, ast.Attribute) and node.attr.startswith('_') and not node.attr.startswith('__'):
            touched.add((owner, node.attr))
        if (isinstance(node, ast.Constant) and isinstance(node.value, str)
                and not isinstance(parent, ast.Expr)             # a docstring may say what it likes
                and re.fullmatch(r'_[A-Za-z0-9]\w*', node.value)):
            spelt.add((owner, node.value))                       # getattr(self, '_ready') is the same access
        for child in ast.iter_child_nodes(node):
            walk(child, owner, node)
    walk(tree, '')
    return touched, spelt


# The only private attributes that are not named ``_v...``, and the classes they live on. None
# of the three classes is asyncio's or inherits from one, so these cannot be asyncio's own.
OWN_PRIVATE = {('_JumpingSelector', '_real'), ('_JumpingSelector', '_map'),
               ('VirtualClock', '_loop'), ('CallerClock', '_loop'), ('CallerClock', '_real'),
               ('CallerClock', '_dispatcher')}


def _foreign_private_names(source: str) -> list:
    """Every way the module reaches past asyncio's public API, as text:

    * a private attribute that is not one of the module's own (above);
    * asyncio reached otherwise than as ``import asyncio`` (a submodule is not public API,
      whatever its name), or a private name imported from anywhere: a name that arrives by
      import is used BARE afterwards, and is neither an attribute access nor a string;
    * an ``asyncio.<name>`` that asyncio does not export."""
    touched, spelt = _private_names_touched(source)
    found = {f'{owner or "<module>"}.{name}' for owner, name in touched | spelt
             if not name.startswith('_v') and (owner, name) not in OWN_PRIVATE}

    def private(dotted: str) -> bool:
        return any(part.startswith('_') for part in dotted.split('.'))

    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.ImportFrom):
            module = node.module or '.'
            for alias in node.names:
                not_public = module.split('.')[0] == 'asyncio' or alias.name == '*' or private(alias.name) or (
                    module != '__future__' and private(module))
                if not_public:
                    found.add(f'from {module} import {alias.name}')
        elif isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith('asyncio.') or private(alias.name):
                    found.add(f'import {alias.name}')
        elif (isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == 'asyncio'
              and node.attr not in asyncio.__all__):
            found.add(f'asyncio.{node.attr} (asyncio does not export it)')
    return sorted(found)


def test_no_private_asyncio_attribute_is_used():
    """Public asyncio API only. In particular not ``_ready``, ``_scheduled`` or ``_run_once``.

    The loop and its timers INHERIT from asyncio's classes, so the promise has to be checked
    as: every private attribute this module reaches is one of its own, and its own are named
    so that they cannot be asyncio's (``_v...``), apart from six on classes asyncio knows
    nothing about. ASSIGNING an attribute does not make it the module's, and neither does
    reaching one by its name in a string. And asyncio itself is reached in one way only:
    ``import asyncio``, and the names asyncio exports."""
    source = SOURCE.read_text()
    names = {token.string for token in tokenize.generate_tokens(io.StringIO(source).readline)
             if token.type == tokenize.NAME}
    assert not names & {'_ready', '_scheduled', '_run_once'}
    assert _foreign_private_names(source) == []
    used = {node.attr for node in ast.walk(ast.parse(source))
            if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == 'asyncio'}
    assert {'SelectorEventLoop', 'TimerHandle', 'wrap_future'} <= used <= set(asyncio.__all__)


def test_the_check_for_private_attributes_has_teeth():
    """Each of these was once a way past the check above."""
    clean = SOURCE.read_text()
    assert _foreign_private_names(clean) == []
    anchor = '        return threading.get_ident() == self._vdriver\n'
    imports = 'import threading\nimport time as _real_time\n'
    assert clean.count(anchor) == 1 and clean.count(imports) == 1
    for sneaked, found in (
            # by its name in a string; read; assigned first; a name that is ours on another class and asyncio's here
            ("        return len(getattr(self, '_ready')) >= 0\n", ['VirtualLoop._ready']),
            ('        return self._clock_resolution > 0\n', ['VirtualLoop._clock_resolution']),
            ('        self._clock_resolution = 0\n' + anchor, ['VirtualLoop._clock_resolution']),
            ('        return self._loop is not None\n', ['VirtualLoop._loop']),
            # through a submodule that asyncio does not export, as an attribute
            ('        return asyncio.base_events.BaseEventLoop is not None\n',
             ['asyncio.base_events (asyncio does not export it)'])):
        assert _foreign_private_names(clean.replace(anchor, sneaked)) == found
    for sneaked, found in (
            # imported, and used as bare names from then on: no attribute access and no string
            ('from asyncio.base_events import _MIN_SCHEDULED_TIMER_HANDLES\n'
             'from asyncio.base_events import _run_until_complete_cb\n'
             'PRIVATE = (_MIN_SCHEDULED_TIMER_HANDLES, _run_until_complete_cb)\n',
             ['from asyncio.base_events import _MIN_SCHEDULED_TIMER_HANDLES',
              'from asyncio.base_events import _run_until_complete_cb']),
            # a public-looking name from a module that is not asyncio's public API; the module itself; everything
            ('from asyncio.base_events import BaseEventLoop\n', ['from asyncio.base_events import BaseEventLoop']),
            ('from asyncio import base_events\n', ['from asyncio import base_events']),
            ('import asyncio.base_events\n', ['import asyncio.base_events']),
            ('from asyncio import *\n', ['from asyncio import *']),
            # a private module, and a private name out of a public one
            ('import _asyncio\n', ['import _asyncio']),
            ('from selectors import _fileobj_to_fd\n', ['from selectors import _fileobj_to_fd'])):
        assert _foreign_private_names(clean.replace(imports, imports + sneaked)) == found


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


def test_what_makes_every_landing_exact_is_where_the_clock_starts(loop):
    """A jump is ``now + (when - now)``. That is ``when`` itself as long as the subtraction is
    computed without rounding, and it is whenever ``when`` is at most twice ``now``: so the
    clock starts no nearer to zero than the longest jump asyncio ever asks for, and refuses
    to start anywhere else.

    Near zero the same arithmetic misses. From a clock at 3e-16 the jump to
    1.5000000000000002 is computed as exactly 1.5 and lands on 1.5000000000000004, one step
    PAST the deadline: a timer that reads a clock which is not its deadline, for good."""
    assert VirtualLoop.START >= VirtualLoop.LONGEST_JUMP == 86_400.0
    near_zero, deadline = 3 * 2.0 ** -53, 1.5 + 2.0 ** -52
    assert deadline - near_zero == 1.5 and near_zero + (deadline - near_zero) > deadline     # the miss, in numbers
    for start in (0.0, 1.0, 86_399.0, float('nan')):
        with pytest.raises(ValueError, match='the clock cannot start at'):
            VirtualLoop(start=start)
    with pytest.raises(ValueError, match='the clock cannot start at'):
        with virtual_loop(start=0.0):
            pass
    # The same two deadlines on this clock, and on one that starts exactly at the limit.
    edge = VirtualLoop(start=VirtualLoop.LONGEST_JUMP)
    try:
        for clock in (loop, edge):
            base, read = clock.time(), []
            first, second = base + near_zero, base + deadline
            clock.call_at(first, lambda clock=clock, second=second, read=read: clock.call_at(
                second, lambda: read.append(clock.time() - second)))
            clock.advance(5.0)
            assert read == [0.0] and clock.time() == base + 5.0
    finally:
        edge.close()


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


def test_cancelling_one_timer_of_an_instant_leaves_the_others_of_that_instant(loop):
    """Timers that share a deadline share ONE timer of asyncio's. Cancelling one of them must
    not cancel that: its neighbours still run, at their deadline. (ib_async arms a timeout
    timer for every request and cancels it when the answer comes; under a clock that only
    jumps, several of those share an instant all the time.)"""
    fired = []
    when = loop.time() + 1.0
    first = loop.call_at(when, fired.append, 'first')
    loop.call_at(when, lambda: fired.append(('second', loop.time() == when)))
    third = loop.call_at(when, fired.append, 'third')
    first.cancel()                                               # two are left
    loop.advance(0.5)
    third.cancel()                                               # one is left
    loop.advance(1.0)
    assert fired == [('second', True)]
    assert first.cancelled() and third.cancelled() and loop.elapsed() == 1.5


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


def test_what_an_interrupt_left_of_an_instant_runs_before_what_was_armed_for_it_meanwhile(loop):
    """Ties run in scheduling order, across an interrupt too: the timers that had not run yet
    were scheduled BEFORE the one a timer of that instant armed while the instant was firing."""
    fired = []
    when = loop.time() + 1.0

    def arms_another():
        fired.append('first')
        loop.call_at(when, fired.append, 'armed during the firing')

    def interrupted():
        raise KeyboardInterrupt
    loop.call_at(when, arms_another)
    loop.call_at(when, interrupted)
    loop.call_at(when, fired.append, 'scheduled before the interrupt')
    with pytest.raises(KeyboardInterrupt):
        loop.advance(2.0)
    assert fired == ['first']
    loop.settle()
    assert fired == ['first', 'scheduled before the interrupt', 'armed during the firing']


def test_what_an_interrupt_left_of_an_instant_is_put_back_as_timers_that_can_still_be_cancelled(loop):
    """Put back, the leftovers are counted again. Uncounted, cancelling ONE of them looked like
    cancelling the last timer of its instant, and the others never ran."""
    fired = []
    when = loop.time() + 1.0

    def interrupted():
        raise KeyboardInterrupt
    loop.call_at(when, interrupted)
    first = loop.call_at(when, fired.append, 'first')
    loop.call_at(when, fired.append, 'second')
    third = loop.call_at(when, fired.append, 'third')
    with pytest.raises(KeyboardInterrupt):
        loop.advance(2.0)
    first.cancel()
    loop.settle()
    assert fired == ['second', 'third'] and first.cancelled() and not third.cancelled()
    assert loop.time() == when                                   # the interrupt left the clock at the instant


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
    with pytest.raises(TypeError, match='when cannot be None'):
        loop.call_at(None, lambda: None)
    assert not loop._vbuckets                                    # refused before anything was kept for it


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


def test_a_thread_on_an_executor_of_the_callers_own_holds_the_clock_too(loop):
    """What is counted is the WORK, whichever executor it was handed to. Counted for the default
    executor alone, fifty real milliseconds on an executor the caller brought let three hundred
    virtual seconds pass, and the call that was waiting for the thread was reported hung."""
    order = []
    own = ThreadPoolExecutor(max_workers=1, thread_name_prefix='the-callers-own')

    def slow():
        time.sleep(0.05)
        return threading.current_thread().name
    try:
        loop.call_later(0.001, order.append, 'timer')
        loop.run_in_executor(own, slow).add_done_callback(lambda future: order.append(future.result()))
        loop.advance(1.0)
        assert order == ['the-callers-own_0', 'timer']
        # ... and a call that waits for such a thread is answered, with no virtual time gone.
        assert loop.run(loop.run_in_executor(own, slow), limit=0.001) == 'the-callers-own_0'
        assert loop.elapsed() == 1.0
    finally:
        own.shutdown(wait=True)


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


def test_what_a_thread_posts_while_no_work_is_offloaded_is_run_and_its_wake_up_is_read(loop):
    """A thread the loop knows nothing about posts while the loop is not even running. What it
    posted runs, and the wake-up bytes it wrote are READ: left in the pipe they would make
    every later wait for a thread return at once, for nothing."""
    received = []
    thread = threading.Thread(target=lambda: [loop.call_soon_threadsafe(received.append, index)
                                              for index in range(3)])
    thread.start()
    thread.join()
    loop.settle()
    assert received == [0, 1, 2]
    assert loop._vselector._real.select(0) == []                # nothing left unread in the pipe
    assert loop.elapsed() == 0.0


def test_what_a_thread_posts_comes_back_as_a_handle_that_can_still_be_cancelled(loop):
    """As on a stock loop: whoever posted keeps the handle, and can take the call back."""
    ran = []
    kept = loop.call_soon_threadsafe(ran.append, 'kept')
    taken_back = loop.call_soon_threadsafe(ran.append, 'taken back')
    assert isinstance(kept, asyncio.Handle) and isinstance(taken_back, asyncio.Handle)
    taken_back.cancel()
    loop.settle()
    assert ran == ['kept'] and loop.elapsed() == 0.0


def test_work_whose_await_was_cancelled_still_holds_the_clock(loop):
    """What is counted is the WORK, not the await. Cancelling the await (a timeout, a hung call
    being cancelled, a kill point) ends asyncio's future at once; the thread goes on writing
    its journal. Counted by asyncio's future, ten virtual seconds passed in no real time under
    a thread that was still working, and which of the two finished first was the machine's
    business again."""
    started, cancelled = threading.Event(), threading.Event()
    order = []

    def work():
        started.set()
        cancelled.wait(30.0)                                     # still at it when the await is cancelled ...
        time.sleep(0.05)                                         # ... and for fifty REAL milliseconds after
        order.append(('the work ended', loop.elapsed()))

    future = loop.run_in_executor(None, work)
    assert started.wait(30.0)                                    # a thread HAS it: it cannot be cancelled unstarted
    future.add_done_callback(lambda _future: cancelled.set())
    loop.call_soon(future.cancel)
    loop.call_later(5.0, lambda: order.append(('a timer five virtual seconds away', loop.elapsed())))
    try:
        loop.advance(10.0)
    finally:
        cancelled.set()
    assert future.cancelled()                                    # nobody is waiting for it any more ...
    assert order == [('the work ended', 0.0), ('a timer five virtual seconds away', 5.0)]    # ... and time waited


def test_a_task_that_is_cancelled_while_its_thread_works_does_not_free_the_clock(loop):
    """The shape of every journal call on the placement path: ``await asyncio.to_thread(...)``
    in a task that something else cancels. The task is over at once; its write is not."""
    cancelled = threading.Event()
    order = []

    def journal_write():
        loop.call_soon_threadsafe(task.cancel)                   # the write is under way: NOW the task is cancelled
        cancelled.wait(30.0)
        time.sleep(0.05)
        order.append(('the write finished', loop.elapsed()))

    async def placing():
        try:
            await asyncio.to_thread(journal_write)
        except asyncio.CancelledError:
            order.append(('the task was cancelled', loop.elapsed()))
            cancelled.set()
            raise

    task = loop.create_task(placing())
    loop.call_later(5.0, lambda: order.append(('five virtual seconds later', loop.elapsed())))
    try:
        loop.advance(10.0)
    finally:
        cancelled.set()
    assert task.cancelled()
    assert order == [('the task was cancelled', 0.0), ('the write finished', 0.0), ('five virtual seconds later', 5.0)]


def test_work_that_was_cancelled_before_a_thread_took_it_stops_counting_at_once(loop):
    """The other way an await and its work come apart: the executor never starts work whose
    future was cancelled while it queued. Nothing is working, so nothing may hold the clock;
    counted until "the work ended", this would wait for ever for work that never begins."""
    loop.THREAD_PATIENCE = 5.0                                   # a count that is never released fails here, by name
    executor = ThreadPoolExecutor(max_workers=1)
    release = threading.Event()
    ran = []
    try:
        busy = loop.run_in_executor(executor, release.wait, 30.0)        # takes the only thread
        queued = loop.run_in_executor(executor, ran.append, 'the queued work')
        # The thread is freed only once the queued work HAS been cancelled at the executor
        # (asyncio does that in a callback registered before this one), so it cannot start.
        queued.add_done_callback(lambda _future: release.set())
        loop.call_soon(queued.cancel)
        loop.advance(1.0)
        assert busy.result() is True and queued.cancelled() and ran == []
        assert loop.elapsed() == 1.0
        loop.advance(1.0)                                        # and nothing is counted any more
    finally:
        release.set()
        executor.shutdown(wait=True)


def test_the_count_of_offloaded_work_is_released_on_the_loops_own_thread(loop):
    """The executor says "the work has ended" on ITS thread. The count is the loop's: a worker
    that lowered it directly would race the loop raising it, and would not wake a loop that
    is waiting, in real time, for exactly that. So the release is posted to the loop, and it
    is the loop that lowers the count."""
    released = []
    stock = loop._voffload_done
    loop._voffload_done = lambda: (released.append(threading.get_ident()), stock())[1]
    driver = threading.get_ident()
    assert loop.run(asyncio.to_thread(threading.get_ident)) != driver        # the work ran elsewhere ...
    loop.settle()
    assert released == [driver]                                  # ... and its count was released here, once
    loop.advance(1.0)                                            # nothing holds the clock any more


def test_work_that_raises_is_delivered_and_stops_counting(loop):
    def fails():
        raise KeyError('the journal is gone')

    async def call():
        with pytest.raises(KeyError):
            await asyncio.to_thread(fails)
        await asyncio.sleep(2.0)                                 # the clock is free again
        return loop.elapsed()
    assert loop.run(call()) == 2.0


def test_the_default_executor_shuts_down_without_a_deadlock():
    """asyncio joins the default executor on a helper thread and waits for it to post back.
    The join takes real time when somebody handed work straight to the executor (work the
    loop cannot count). Unless that wait is declared, "nothing runnable, no timer, no thread"
    is a Deadlock."""
    with virtual_loop() as loop:
        executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix='chosen')
        loop.set_default_executor(executor)
        # The executor the code under test chose IS the default: its work runs there.
        assert loop.run(asyncio.to_thread(lambda: threading.current_thread().name)).startswith('chosen')
        executor.submit(time.sleep, 0.05)                        # the join takes fifty real milliseconds
        loop.run_until_complete(loop.shutdown_default_executor())
        assert loop.elapsed() == 0.0
        with pytest.raises(RuntimeError, match='Executor shutdown has been called'):
            loop.run_in_executor(None, lambda: None)             # as on a stock loop
        own = ThreadPoolExecutor(max_workers=1)                  # an executor of the caller's own is not the default
        try:
            assert loop.run(loop.run_in_executor(own, lambda: 'ran')) == 'ran'
            assert loop.elapsed() == 0.0                         # ... and its work is counted all the same
        finally:
            own.shutdown(wait=True)


def test_work_that_never_comes_back_is_named_thread_stalled(loop):
    release = threading.Event()
    loop.THREAD_PATIENCE = 0.2
    future = loop.run_in_executor(None, release.wait)
    # If the loop no longer gave up, nothing would end this wait: the work is let go from
    # outside after ten real seconds, so that the test then FAILS instead of hanging.
    rescue = threading.Timer(10.0, release.set)
    rescue.start()
    try:
        started = time.perf_counter()
        with pytest.raises(ThreadStalled, match='0.2s of real time'):
            loop.run_until_complete(future)
        assert 0.15 < time.perf_counter() - started < 5.0
        assert loop.elapsed() == 0.0                             # the clock did not move meanwhile
        assert [type(error) for error in loop.raised] == [ThreadStalled]
    finally:
        rescue.cancel()
        rescue.join()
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


def test_advance_leaves_the_instant_it_ends_at_settled(loop):
    """A timer due exactly at the end of the advance starts a chain of callbacks. All of it
    belongs to that instant, and all of it has run when ``advance`` returns."""
    order = []

    def chain(depth):
        order.append(depth)
        if depth < 6:
            loop.call_soon(chain, depth + 1)
    loop.call_later(1.0, chain, 0)
    loop.advance(1.0)
    assert order == list(range(7)) and loop.elapsed() == 1.0


def test_settle_waits_for_a_thread_without_moving_the_clock(loop):
    done = []
    loop.run_in_executor(None, lambda: time.sleep(0.03)).add_done_callback(lambda _future: done.append(True))
    loop.call_later(0.001, done.append, 'timer')
    loop.settle()
    assert done == [True] and loop.elapsed() == 0.0


def test_settle_with_nothing_at_all_to_do_is_not_a_deadlock(loop):
    loop.settle()
    assert loop.elapsed() == 0.0


def test_settle_gives_up_by_name_on_a_loop_that_is_stopped_on_every_pass(loop):
    """``settle`` runs the loop until it is idle. Something that stops the loop every time it
    runs would keep it from ever getting there; that has a name too, and is not a hang."""
    loop.SPIN_LIMIT = 200
    runs = [0]

    def stops_the_loop():
        runs[0] += 1
        loop.stop()
        if runs[0] < 20 * loop.SPIN_LIMIT:                       # the test's own bound: it ends without the guard too
            loop.call_soon(stops_the_loop)
    loop.call_soon(stops_the_loop)
    with pytest.raises(Livelock, match='stops the loop every time it is run'):
        loop.settle()
    assert runs[0] == loop.SPIN_LIMIT and loop.elapsed() == 0.0
    assert [type(error) for error in loop.raised] == [Livelock]
    runs[0] = 20 * loop.SPIN_LIMIT                               # the one that is still scheduled does not re-arm
    loop.settle()


def test_a_settle_that_ends_by_an_error_does_not_leave_the_clock_held(loop):
    """While it runs, ``settle`` holds the clock. If an error left it held, the next
    ``advance`` would end on the loop's own "nothing more can run at this instant" signal,
    which is never meant to leave the module."""
    loop.SPIN_LIMIT = 200
    runs = [0]

    def again():
        runs[0] += 1
        if runs[0] < 20 * loop.SPIN_LIMIT:
            loop.call_soon(again)
    loop.call_soon(again)
    with pytest.raises(Livelock, match='without the clock moving'):
        loop.settle()
    runs[0] = 20 * loop.SPIN_LIMIT
    fired = []
    loop.call_later(0.5, fired.append, 'half a second later')
    loop.advance(1.0)                                            # an advance, NOT a settle: time has to pass again
    assert fired == ['half a second later'] and loop.elapsed() == 1.0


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
    # ... and the error says where it was waiting, in words: the first thing anybody reads.
    assert str(hung.value) == ('the call had not answered after 300s of virtual time; it was waiting at '
                               + hung.value.waiting_at[0])


def test_a_hung_call_says_where_it_was_waiting_innermost_await_first(loop):
    """Three coroutines deep. What the error names first is where the call actually stood."""
    periodic(loop, 30.0)

    async def innermost():
        await loop.create_future()

    async def middle():
        await innermost()

    async def outermost():
        await middle()

    with pytest.raises(CallHung) as hung:
        loop.run(outermost(), limit=5.0)
    places = hung.value.waiting_at
    assert [place.rsplit(' in ', 1)[1] for place in places] == ['innermost', 'middle', 'outermost']
    assert all(place.startswith(f'{__file__}:') for place in places)
    assert str(hung.value) == f'the call had not answered after 5s of virtual time; it was waiting at {places[0]}'

    # Through a generator-based coroutine too: the old spelling is still an await.
    @types.coroutine
    def generator_based():
        yield from innermost()

    async def the_other_way():
        await generator_based()

    with pytest.raises(CallHung) as hung:
        loop.run(the_other_way(), limit=5.0)
    assert [place.rsplit(' in ', 1)[1] for place in hung.value.waiting_at] == [
        'innermost', 'generator_based', 'the_other_way']


def test_describing_a_hung_call_cannot_itself_hang(loop):
    """What an object is awaiting is only what it SAYS it is awaiting. A mock answers every such
    question with another mock; this object answers with itself. Followed without a bound, the
    description of a hang would be a hang, in the one place that exists to name them."""
    class SaysItAwaitsItself:
        def __init__(self, future):
            self.waiting = future.__await__()
            self.cr_frame = sys._getframe()
            self.cr_await = self

        def __await__(self):
            return self

        def __iter__(self):
            return self

        def __next__(self):
            return next(self.waiting)

        def send(self, value):
            return self.waiting.send(value)

        def throw(self, *error):
            return self.waiting.throw(*error)

    async def awaits_it():
        await SaysItAwaitsItself(loop.create_future())

    periodic(loop, 30.0)
    started = time.perf_counter()
    with pytest.raises(CallHung) as hung:
        loop.run(awaits_it(), limit=5.0)
    assert time.perf_counter() - started < 5.0
    assert len(hung.value.waiting_at) == vloop.DEPTH == 64       # cut off there: one real frame, and the echo
    assert hung.value.waiting_at[-1].endswith(' in awaits_it') and loop.elapsed() == 5.0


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
    # The call ends later, by itself. ``run`` has let go of it: its ending stops nobody's loop.
    task.cancel()
    loop.advance(1.0)
    assert task.cancelled() and loop.elapsed() == 11.0


def test_a_hung_call_that_fails_while_it_is_being_cancelled_leaves_nothing_unretrieved(loop):
    """The call is hung and is cancelled, and it answers its cancellation by raising something
    else. That failure belongs to the hung call, and it is taken there. Left alone, asyncio
    reports "Task exception was never retrieved" whenever the task is collected, to the loop's
    exception handler: exactly where a harness that watches for swallowed exceptions looks."""
    import gc
    reported = []
    loop.set_exception_handler(lambda _loop, context: reported.append(context['message']))

    async def fails_on_its_way_out():
        try:
            await loop.create_future()
        except asyncio.CancelledError:
            raise ValueError('failed while it was being cancelled') from None

    with pytest.raises(CallHung, match='had not answered after 5s of virtual time'):
        loop.run(fails_on_its_way_out(), limit=5.0)
    # The task lives for as long as anything holds the traceback of the CallHung, and the loop's
    # own record of what it raised does. That is let go of here, as the end of a run lets go of it.
    for error in loop.raised:
        error.__traceback__ = None
    gc.collect()
    loop.settle()
    assert reported == []


def test_a_call_that_answers_at_its_bound_has_answered(loop):
    async def just_in_time():
        await asyncio.sleep(10.0)
        return 'answered'
    assert loop.run(just_in_time(), limit=10.0) == 'answered'


def test_a_caller_request_is_bounded_at_three_hundred_virtual_seconds_unless_it_says_otherwise(loop):
    """The design's number (FINAL.md 6.4). It has to be well above what production itself
    waits for: its own reads give up after 30 s, and a bound of 30 s would call them hung."""
    periodic(loop, 30.0)

    async def answers_late():
        await asyncio.sleep(299.0)
        return 'answered'
    assert loop.run(answers_late()) == 'answered'
    before = loop.time()
    with pytest.raises(CallHung) as hung:
        loop.run(loop.create_future())
    assert hung.value.limit == 300.0 and loop.time() == before + 300.0


def test_the_other_bounds_are_the_ones_the_design_states(loop):
    """Two million passes without the clock moving; 120 real seconds for a thread; a day for a
    loop the code under test runs by itself. Each is also shown to be roomy enough for what
    a run really does: a small limit would name something that is only busy."""
    assert VirtualLoop.SPIN_LIMIT == 2_000_000
    assert VirtualLoop.THREAD_PATIENCE == 120.0
    assert VirtualLoop.HORIZON == 86_400.0
    passes = [0]

    def again():                                                 # five thousand passes at one instant, and then done
        passes[0] += 1
        if passes[0] < 5_000:
            loop.call_soon(again)
    loop.call_soon(again)
    loop.settle()
    assert passes[0] == 5_000 and loop.raised == () and loop.elapsed() == 0.0
    periodic(loop, 30.0)
    loop.run_until_complete(asyncio.sleep(86_000.0))             # the code's own loop run, most of a day long
    assert loop.elapsed() == 86_000.0 and loop.raised == ()
    # The horizon is each run's own: a second run of most of a day starts counting from where it starts.
    loop.run_until_complete(asyncio.sleep(86_000.0))
    assert loop.elapsed() == 172_000.0 and loop.raised == ()
    # At the horizon is inside it, as an answer at its bound is an answer; a second past it is not.
    loop.run_until_complete(asyncio.sleep(VirtualLoop.HORIZON))
    assert loop.elapsed() == 172_000.0 + 86_400.0 and loop.raised == ()
    with pytest.raises(CallHung, match='ran by itself'):
        loop.run_until_complete(asyncio.sleep(VirtualLoop.HORIZON + 1.0))
    assert [type(error) for error in loop.raised] == [CallHung] and loop.raised[0].limit == VirtualLoop.HORIZON


def test_nothing_runnable_no_timer_and_no_thread_is_named_deadlock(loop):
    loop.waits = []
    with pytest.raises(Deadlock, match='waiting, without a bound'):
        loop.run_until_complete(loop.create_future())
    assert loop.waits == [None]


def test_a_callback_that_re_arms_itself_for_the_instant_it_runs_at_is_named_livelock(loop):
    loop.SPIN_LIMIT = 500
    for arm in (lambda again: loop.call_at(loop.time(), again),     # a timer for "now", as a request throttle does
                lambda again: loop.call_soon(again)):
        running, runs = [True], [0]

        def again():
            runs[0] += 1
            # The bound is this test's own: with the guard gone it would otherwise never end,
            # and no pytest timeout ends a loop that spins (see the module's docstring).
            if running[0] and runs[0] < 20 * loop.SPIN_LIMIT:
                arm(again)
        loop.call_soon(again)
        # The limit is a number of passes, and the loop says how many it made: one more than it allows.
        with pytest.raises(Livelock, match=f'the loop ran {loop.SPIN_LIMIT + 1} passes without the clock moving'):
            loop.advance(1.0)
        assert loop.elapsed() == 0.0
        running[0] = False
        loop.settle()


def test_the_count_of_passes_starts_from_nothing_at_every_jump(loop):
    """A callback that re-arms itself runs once per pass. Started by a timer, it gets exactly one
    run more than one started with the loop already at its instant: the pass that jumped to
    the timer is where the count began again, at zero, and is not held against it."""
    def runs_before_the_loop_gives_up(started_by_a_timer: bool) -> int:
        runs, going = [0], [True]

        def again():
            runs[0] += 1
            if going[0] and runs[0] < 20 * loop.SPIN_LIMIT:      # the test's own bound
                loop.call_soon(again)
        if started_by_a_timer:
            loop.call_later(1.0, again)
        else:
            loop.call_soon(again)
        with pytest.raises(Livelock):
            loop.advance(2.0) if started_by_a_timer else loop.settle()
        going[0] = False
        loop.settle()                                            # the one that was still scheduled
        return runs[0]

    for limit in (10, 50):
        loop.SPIN_LIMIT = limit
        at_once, after_a_jump = runs_before_the_loop_gives_up(False), runs_before_the_loop_gives_up(True)
        assert (at_once, after_a_jump) == (limit + 1, limit + 2)


def test_the_spin_count_starts_again_whenever_the_clock_moves(loop):
    """Livelock is passes WITHOUT the clock moving. A pulse that runs for a long time makes a
    few passes at every instant it wakes at, and far more than the limit in total."""
    loop.SPIN_LIMIT = 50
    fired = [0]

    async def pulse():
        while True:
            await asyncio.sleep(1.0)
            fired[0] += 1
    loop.create_task(pulse())
    loop.advance(500.0)
    assert fired[0] == 500 and loop.raised == ()


def test_a_loop_error_the_code_under_test_swallows_is_still_on_record(loop):
    """They are ordinary exceptions, and ``except Exception`` around a loop the code under test
    runs by itself is ordinary code. A harness reads ``raised`` at its step boundaries."""
    assert loop.raised == ()

    def production_like():
        try:
            loop.run_until_complete(loop.create_future())        # waits for something that never comes
        except Exception as error:      # noqa: BLE001
            return f'swallowed {type(error).__name__}'
        return 'returned'
    assert production_like() == 'swallowed Deadlock'
    assert [type(error) for error in loop.raised] == [Deadlock]

    periodic(loop, 30.0)
    with pytest.raises(CallHung) as hung:
        loop.run(loop.create_future(), limit=60.0)
    assert [type(error) for error in loop.raised] == [Deadlock, CallHung] and loop.raised[1] is hung.value
    # A bare future is suspended nowhere: the error says how long, and claims no place.
    assert hung.value.waiting_at == () and str(hung.value) == 'the call had not answered after 60s of virtual time'
    loop.SPIN_LIMIT = 100
    runs = [0]

    def again():                                                 # a callback that re-arms itself for this instant
        runs[0] += 1
        if runs[0] < 20 * loop.SPIN_LIMIT:                       # the test's own bound: it ends without the guard too
            loop.call_soon(again)
    loop.call_soon(again)
    with pytest.raises(Livelock):
        loop.advance(1.0)
    runs[0] = 20 * loop.SPIN_LIMIT
    loop.settle()
    assert [type(error) for error in loop.raised] == [Deadlock, CallHung, Livelock]


def test_a_loop_the_code_under_test_runs_by_itself_cannot_spin_through_time_for_ever(loop):
    """``Trader.connect()`` is synchronous: it calls ``run_until_complete`` itself, with no
    bound of the harness's around it."""
    loop.advance(1.0)                    # the harness has moved the loop before, and has given the clock back since
    loop.settle()
    never = loop.create_future()

    async def pulse():
        while True:
            await asyncio.sleep(30.0)
            # The test's own bound, far past the horizon: without the horizon this run would
            # spin through virtual time for ever, and then the test would hang instead of failing.
            if loop.elapsed() > 2 * VirtualLoop.HORIZON and not never.done():
                never.set_result('the horizon never came')
    loop.create_task(pulse())
    started = time.perf_counter()
    with pytest.raises(CallHung, match='ran by itself'):
        loop.run_until_complete(never)
    assert time.perf_counter() - started < 5.0
    assert VirtualLoop.HORIZON - 30.0 <= loop.elapsed() - 1.0 <= VirtualLoop.HORIZON
    loop.advance(2 * VirtualLoop.HORIZON)                        # the harness's own moves are not bound by it
    assert never.result() == 'the horizon never came'            # ... and the test's bound was a real one


def test_stopping_the_loop_under_a_call_is_an_error_not_an_answer(loop):
    async def stops_the_loop():
        loop.stop()
        await loop.create_future()
    with pytest.raises(LoopError, match='not by its bound'):
        loop.run(stops_the_loop())


def test_ten_thousand_virtual_seconds_of_a_periodic_timer_cost_under_fifty_real_milliseconds(loop):
    # A 30 s pulse, the shape of the service's own periodic work: 333 wake-ups.
    best = float('inf')
    for _ in range(7):                                           # the least-disturbed of seven
        task = periodic(loop, 30.0)
        started = time.perf_counter()
        loop.advance(10_000.0)
        best = min(best, time.perf_counter() - started)
        task.cancel()
        loop.settle()
    assert best < 0.050, f'{best * 1e3:.1f} ms'


def test_a_pass_of_the_loop_makes_no_system_call_unless_something_outside_it_may_have_happened(loop):
    """What keeps a long run cheap is that the real selector is not polled on every pass. That
    is counted here, not timed: ten thousand firings of a one-second timer, and not one real
    poll, whatever the machine is doing meanwhile."""
    real = loop._vselector._real
    polls = []
    stock = real.select
    real.select = lambda timeout=None: (polls.append(timeout), stock(timeout))[1]
    fired = [0]

    def tick():
        fired[0] += 1
        loop.call_later(1.0, tick)
    loop.call_later(1.0, tick)
    loop.advance(10_000.0)
    assert fired[0] == 10_000 and polls == []
    # ... and it IS polled when a thread may have posted, or work is offloaded.
    loop.call_soon_threadsafe(lambda: None)
    loop.settle()
    assert polls == [0]
    loop.run(asyncio.to_thread(lambda: None))
    assert len(polls) > 1


def test_a_signal_handler_makes_the_loop_look_outside_itself(loop):
    """A signal reaches a loop as a byte in its wake-up pipe, and nothing announces it. Once
    the code under test has installed a handler, every pass really polls for that byte: a
    loop that only looked when a thread had posted would never run the handler."""
    heard = []
    loop.add_signal_handler(signal.SIGUSR1, heard.append, 'handled')
    try:
        loop.call_later(5.0, heard.append, 'a timer five seconds away')
        signal.raise_signal(signal.SIGUSR1)
        loop.settle()
        assert heard == ['handled'] and loop.elapsed() == 0.0
        signal.raise_signal(signal.SIGUSR1)                      # ... and it is seen before the clock jumps over it
        loop.advance(10.0)
        assert heard == ['handled', 'handled', 'a timer five seconds away']
    finally:
        assert loop.remove_signal_handler(signal.SIGUSR1)


def test_a_descriptor_the_code_under_test_registered_is_polled(loop):
    """Whatever is registered with the selector besides asyncio's own wake-up pipe can become
    ready without the loop being told. It is polled for on every pass, and the clock does not
    jump over it."""
    near, far = socket.socketpair()                              # two ends inside this process: not the network
    try:
        near.setblocking(False)
        got = []
        loop.add_reader(near, lambda: got.append(near.recv(16)))
        loop.call_later(5.0, got.append, 'a timer five seconds away')
        far.send(b'ready')
        loop.settle()
        assert got == [b'ready'] and loop.elapsed() == 0.0
        far.send(b'again')
        loop.advance(10.0)
        assert got == [b'ready', b'again', 'a timer five seconds away']
        assert loop.remove_reader(near)
        # Registration goes straight through to a real selector, and answers as one does.
        selector = loop._vselector
        key = selector.register(far, selectors.EVENT_READ, 'registered')
        assert (key.fileobj, key.events, key.data) == (far, selectors.EVENT_READ, 'registered')
        assert selector.get_key(far) == key and selector.get_map()[far.fileno()] == key
        changed = selector.modify(far, selectors.EVENT_WRITE, 'modified')
        assert (changed.fileobj, changed.events, changed.data) == (far, selectors.EVENT_WRITE, 'modified')
        assert selector.unregister(far) == changed
        with pytest.raises(KeyError):
            selector.get_key(far)
    finally:
        near.close()
        far.close()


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

    # Addresses that can never be a service of this machine or of the stack: TEST-NET-1 (RFC 5737)
    # and a reserved top-level domain. If this loop ever did dial out, these go nowhere.
    for host, port in (('192.0.2.1', 9), ('simulated-gateway', 4001), ('gateway.invalid', 80)):
        with pytest.raises(ConnectionRefusedError, match='nothing is listening'):
            loop.run(loop.create_connection(Client, host, port))
    loop.unlisten('simulated-gateway', 4002)
    with pytest.raises(ConnectionRefusedError):
        loop.run(loop.create_connection(Client, 'simulated-gateway', 4002))
    # Dialled with no port at all, a connection is to port 0, and reaches what listens there.
    loop.listen('portless', 0, Listener())
    transport, _protocol = loop.run(loop.create_connection(Client, 'portless'))
    assert isinstance(transport, Echo)
    loop.unlisten('nobody', 1)                                   # taking away what was never there is not an error
    assert loop.elapsed() == 0.0


def test_a_connection_is_never_made_inside_the_call_that_asked_for_it(loop):
    """As with a socket: whoever asked gets its answer on a later pass of the loop, after what
    was already scheduled."""
    order = []

    class Listener:
        def connect(self, loop, protocol):
            order.append('connected')
            return asyncio.Transport()

    loop.listen('simulated-gateway', 4002, Listener())
    dialling = loop.create_task(loop.create_connection(asyncio.Protocol, 'simulated-gateway', 4002))
    loop.call_soon(order.append, 'scheduled after the dial began')
    loop.settle()
    assert dialling.done() and order == ['scheduled after the dial began', 'connected']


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
    # Bound as a module's ``time`` name it has to BE that module for everything it does not replace.
    assert clock.perf_counter is time.perf_counter and clock.strftime is time.strftime
    assert clock.struct_time is time.struct_time
    with pytest.raises(AttributeError):
        clock.no_such_function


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
        measured['wall'] = time.time()

    async def inside_the_loop():
        return time.monotonic(), time.time()                     # server code is not the caller

    started = time.perf_counter()
    with clock.patched():
        assert poll_like_the_sdk() == 20
        assert time.time() == loop.wall()
        # What stands in for each function goes by its name, in a traceback as anywhere else.
        assert [(function.__name__, function.__qualname__) for function in (time.sleep, time.monotonic, time.time)] == [
            ('sleep', 'CallerClock.sleep'), ('monotonic', 'CallerClock.monotonic'), ('time', 'CallerClock.time')]
        thread = threading.Thread(target=elsewhere)
        thread.start()
        thread.join()
        inside = loop.run(inside_the_loop())
    assert time.perf_counter() - started < 2.0
    assert loop.elapsed() == 5.0
    assert measured['slept'] >= 0.045 and loop.elapsed() == 5.0
    assert abs(inside[0] - time.monotonic()) < 60.0 and inside[0] != loop.time()
    assert abs(inside[1] - time.time()) < 60.0
    # The world's wall clock is five seconds ahead of the machine's by now. Neither the code
    # inside the loop nor the other thread read THAT one.
    assert loop.wall() - inside[1] > 2.5 and loop.wall() - measured['wall'] > 2.5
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
    # A clock that was nested inside the patch of ANOTHER world's clock goes back, afterwards, to
    # what it stood on before, not to the clock it was nested in: code inside its own loop
    # reads the machine's clock again, not the other world's.
    elsewhere = VirtualLoop(start=5e9)
    try:
        theirs, ours = CallerClock(elsewhere), CallerClock(loop)
        with theirs.patched():
            with ours.patched():
                pass

        async def inside_the_loop():
            return ours.monotonic()
        read = loop.run(inside_the_loop())
        assert abs(read - time.monotonic()) < 60.0 and read != elsewhere.time()
    finally:
        elsewhere.close()
    assert (time.sleep, time.monotonic, time.time) == originals


def test_virtual_clock_reads_the_worlds_time_on_every_thread(loop):
    clock = VirtualClock(loop)
    loop.advance(12.5)
    read = {}
    thread = threading.Thread(target=lambda: read.update(
        monotonic=clock.monotonic(), wall=clock.time(), perf=clock.perf_counter(), ns=clock.monotonic_ns(),
        perf_ns=clock.perf_counter_ns(), wall_ns=clock.time_ns()))
    thread.start()
    thread.join()
    world_ns = int(loop.time() * 1_000_000_000)
    assert read == {'monotonic': loop.time(), 'wall': loop.wall(), 'perf': loop.time(), 'ns': world_ns,
                    'perf_ns': world_ns, 'wall_ns': int(loop.wall() * 1_000_000_000)}
    # Every one of the six, on the driver thread as well: none of them is the machine's clock.
    assert (clock.monotonic(), clock.perf_counter(), clock.monotonic_ns(), clock.perf_counter_ns()) == (
        loop.time(), loop.time(), world_ns, world_ns)
    assert clock.time() - loop.wall() == 0.0 and clock.time_ns() == int(loop.wall() * 1_000_000_000)
    assert world_ns == 100_012_500_000_000                       # 12.5 s after the clock's start, to the nanosecond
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

    # Time does not run backwards, inside the loop either: there, nothing else would stop it.
    async def sleeps_a_negative_time():
        with pytest.raises(ValueError, match='sleep length must be non-negative'):
            clock.sleep(-1.0)
        return loop.elapsed()
    assert loop.run(sleeps_a_negative_time()) == 2.0
    for outside in (clock, CallerClock(loop)):
        with pytest.raises(ValueError, match='sleep length must be non-negative'):
            outside.sleep(-1.0)
    assert loop.elapsed() == 2.0

    # A sleep of nothing is a sleep (``time.sleep(0)`` is how code gives way): inside and outside.
    async def sleeps_for_no_time():
        clock.sleep(0)
        return loop.elapsed()
    assert loop.run(sleeps_for_no_time()) == 2.0
    clock.sleep(0)
    CallerClock(loop).sleep(0.0)
    assert loop.elapsed() == 2.0


# ---------------------------------------------------------------------------
# The end of a loop
# ---------------------------------------------------------------------------

def test_what_is_left_over_is_cancelled_in_the_order_it_was_created(loop):
    """``asyncio.all_tasks`` is a set: its order is the order of addresses in memory, which is
    not the same in two runs. What each task does when it is cancelled must not depend on it."""
    cancelled = []

    async def waits(name):
        try:
            await loop.create_future()
        except asyncio.CancelledError:
            cancelled.append(name)
            raise
    tasks = [loop.create_task(waits(index)) for index in range(40)]
    named = loop.create_task(waits('named'), name='the-one-with-a-name')
    loop.settle()
    everything = tasks + [named]
    assert vloop._in_creation_order(reversed(everything)) == everything
    assert vloop._in_creation_order(set(everything)) == everything
    loop.finish()
    assert cancelled == list(range(40)) + ['named']
    with pytest.raises(RuntimeError, match='Event loop is closed'):
        loop.run_in_executor(None, lambda: None)


def test_tasks_are_put_in_order_by_the_number_in_their_name_not_by_the_name(loop):
    """``Task-9`` was created before ``Task-10``. Sorted as text they come the other way round,
    and a run whose task numbers happen to cross a power of ten would cancel in another order."""
    async def waits():
        await loop.create_future()
    tasks = [loop.create_task(waits(), name=name)
             for name in ('Task-100', 'Task-9', 'unnumbered', 'Task-10', 'Task-x')]
    assert [task.get_name() for task in vloop._in_creation_order(tasks)] == [
        'Task-9', 'Task-10', 'Task-100', 'Task-x', 'unnumbered']


def test_finishing_a_loop_lets_what_it_cancels_clean_up_however_many_passes_that_takes():
    """A task that is cancelled may need many passes of the loop to clean up: every ``await`` in a
    ``finally`` is one. ``finish`` runs the loop until nothing is runnable before it goes on, so
    the clean-up is complete when the loop closes. The passes the rest of ``finish`` happens to
    make are a handful; a loop closed after those leaves the task destroyed while pending."""
    cleaned = []
    with virtual_loop() as loop:
        async def tidy():
            try:
                await loop.create_future()
            finally:
                for _ in range(200):
                    await asyncio.sleep(0)
                cleaned.append('all of it')
        task = loop.create_task(tidy())
        loop.settle()
        assert cleaned == [] and not task.done()
    assert cleaned == ['all of it'] and task.cancelled() and loop.elapsed() == 0.0


def test_finishing_a_loop_finalises_the_async_generators_left_open_on_it():
    """As ``asyncio.run`` does on its way out. Left to the garbage collector, the generator's
    ``finally`` would be scheduled on a loop that is already closed."""
    finalised = []

    async def numbers():
        try:
            yield 1
            yield 2
        finally:
            finalised.append('the generator')

    with virtual_loop() as loop:
        left_open = numbers()

        async def takes_the_first():                             # iterated ON the loop: that is what registers it
            return await left_open.__anext__()
        assert loop.run(takes_the_first()) == 1
        assert finalised == []
    assert finalised == ['the generator'] and loop.is_closed()


def test_a_finished_loop_leaves_no_loop_no_task_and_no_executor_thread_behind():
    before = {thread.ident for thread in threading.enumerate()}
    with virtual_loop() as loop:
        task = periodic(loop, 1.0)
        loop.run(asyncio.to_thread(lambda: None))
        workers = {thread for thread in threading.enumerate() if thread.ident not in before}
        assert workers                                           # the default executor started one
        loop.advance(5.0)
        loop.call_later(1_000.0, lambda: None)                   # a timer nobody cancels, a listener nobody removes
        loop.listen('simulated-gateway', 4002, object())
        assert loop._vbuckets and loop._vlisteners
    assert loop.is_closed() and task.cancelled()
    assert not any(thread.is_alive() for thread in workers)
    # ... nor the real selector behind it: a model check builds thousands of loops, and each one
    # left open would be a descriptor that is never given back.
    assert loop._vselector._real.get_map() is None
    with pytest.raises(RuntimeError):
        asyncio.get_event_loop_policy().get_event_loop()         # as after asyncio.run(): none is current
    with pytest.raises(RuntimeError, match='closed'):
        loop.call_later(1.0, lambda: None)
    assert not loop._vbuckets and not loop._vlisteners           # a closed loop keeps nothing, and takes nothing in
    loop.finish()                                                # idempotent
