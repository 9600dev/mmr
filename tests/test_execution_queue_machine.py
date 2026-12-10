"""The executor's work queue, against a model, over every admission sequence.

``ExecutionWorkQueue`` decides what the single executor worker does next. Its
rules are the base of two arguments made elsewhere - "an admitted exit is never
lost" and "a flatten request is never followed by the entry it superseded" -
and until now each rested on one hand-written example (tests/test_execution_queue.py):
a second SELL REPLACING the queued one, and exits served newest-first, passed all
34 queue tests, because no test ever had two exits queued when one was taken
(2026-12 review, S11-D74).

The machine below admits arbitrary sequences of entries, bars, exits, operator
acts, management requests and the stop sentinel, over several instruments and
tight capacities, takes work back out at arbitrary points, and after every step
compares the queue with a model that is a few lists:

* an exit is served before everything else, exits in the order they were FIRST
  asked for, and a repeated exit keeps the first request's work;
* an entry queued before an exit for its instrument is never served; an entry or
  a bar arriving behind a queued exit for its instrument is refused, and told why;
* operator acts follow exits; management and bar / entry work are served in
  arrival order (a waiting bar is not starved by the next management pass);
* nothing is admitted beyond a capacity, every refusal is counted, and the stop
  sentinel is honoured only once everything admitted has been served.

Time is the queue's own ``time.monotonic``, replaced by a clock the machine
steps, so the arrival order it models is exact.
"""
import collections
import queue
import threading

import pandas as pd
import pytest
from hypothesis import HealthCheck, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule

from trader.objects import Action
from trader.strategy import execution_queue as execution_queue_module
from trader.strategy.auto_executor import BarWork, SignalWork
from trader.strategy.execution_queue import ExecutionWorkQueue, ManagementWork, OperatorWork

KEYS = [('orb', 1111), ('orb', 2222), ('vwap', 1111)]


class SteppedClock:
    def __init__(self):
        self.now = 1000.0

    def monotonic(self):
        return self.now


BAR = pd.Timestamp('2026-07-06 10:39:00')


def _work(key, action, tag):
    """The executor's own work items: a signal for an entry or an exit, a bar otherwise
    (a ``BarWork`` has no ``action`` at all - the queue must not assume one)."""
    if action is None:
        item = BarWork(key[0], key[1], BAR, 0)
    else:
        item = SignalWork(key[0], key[1], action, BAR, 60.0)
    item.tag = tag
    return item


class QueueMachine(RuleBasedStateMachine):
    OPENING_CAPACITY, EXIT_CAPACITY, OPERATOR_CAPACITY = 3, 2, 2

    def __init__(self):
        super().__init__()
        self.clock = SteppedClock()
        self._real_time = execution_queue_module.time
        execution_queue_module.time = self.clock
        self.queue = ExecutionWorkQueue(opening_capacity=self.OPENING_CAPACITY, exit_capacity=self.EXIT_CAPACITY,
                                        operator_capacity=self.OPERATOR_CAPACITY)
        # The model: who is waiting, in the order they will be served.
        self.exits = collections.OrderedDict()      # key -> (asked at, the FIRST request's work)
        self.operator = []                          # (asked at, work)
        self.normal = []                            # (asked at, work): entries and bars
        self.management = None                      # (asked at, work)
        self.stopping = False
        self.rejected = self.coalesced = 0
        self.serial = 0

    def teardown(self):
        """Whatever is still waiting is served, in the model's order, before the worker is let go."""
        try:
            self.queue.put(None)
            while self._waiting():
                expected = self._next()
                assert self.queue.get(timeout=0) is expected
            assert self.queue.get(timeout=0) is None and self.queue.qsize() == 0
        finally:
            execution_queue_module.time = self._real_time

    def _arrive(self):
        """Every request arrives at its own instant, later than the last."""
        self.clock.now += 1.0
        self.serial += 1
        return self.clock.now, self.serial

    # ----------------------------------------------------------------- admission
    @rule(key=st.sampled_from(KEYS), kind=st.sampled_from(['entry', 'bar']))
    def opening_or_bar_work_arrives(self, key, kind):
        at, tag = self._arrive()
        item = _work(key, Action.BUY if kind == 'entry' else None, tag)
        refusal = self.queue.admit(item)
        if key in self.exits:
            assert refusal == f'exit pending for {key[0]}/{key[1]}; opening work is not admitted behind it'
            self.rejected += 1
        elif len(self.normal) >= self.OPENING_CAPACITY:
            assert refusal == f'opening queue full ({self.OPENING_CAPACITY} items)'
            self.rejected += 1
        else:
            assert refusal is None
            self.normal.append((at, item))

    @rule(key=st.sampled_from(KEYS))
    def an_exit_arrives(self, key):
        at, tag = self._arrive()
        item = _work(key, Action.SELL, tag)
        admitted = self.queue.put(item)
        # A flatten request supersedes the entries queued for its instrument - bars stay.
        kept = [(asked, work) for asked, work in self.normal
                if (work.strategy_name, work.conid) != key or getattr(work, 'action', None) != Action.BUY]
        self.coalesced += len(self.normal) - len(kept)
        self.normal = kept
        if key in self.exits:
            assert admitted is True
            self.coalesced += 1                     # the request already queued stands for both
        elif len(self.exits) >= self.EXIT_CAPACITY:
            assert admitted is False                # the caller must use the durable overflow path
            self.rejected += 1
        else:
            assert admitted is True
            self.exits[key] = (at, item)

    @rule()
    def an_operator_act_arrives(self):
        at, tag = self._arrive()
        item = OperatorWork(lambda: tag, f'act {tag}')
        refusal = self.queue.admit(item)
        if len(self.operator) >= self.OPERATOR_CAPACITY:
            assert refusal == f'operator queue full ({self.OPERATOR_CAPACITY} items)'
            self.rejected += 1
        else:
            assert refusal is None
            self.operator.append((at, item))

    @rule()
    def management_is_requested(self):
        at, _tag = self._arrive()
        item = ManagementWork()
        assert self.queue.admit(item) is None
        if self.management is None:
            self.management = (at, item)            # one slot: a second request is the same request

    @rule()
    def the_worker_is_told_to_stop(self):
        self._arrive()
        assert self.queue.put(None) is True
        self.stopping = True

    # ------------------------------------------------------------------- service
    def _next(self):
        if self.exits:
            return self.exits.popitem(last=False)[1][1]
        if self.operator:
            return self.operator.pop(0)[1]
        if self.management is not None and self.normal and self.normal[0][0] <= self.management[0]:
            return self.normal.pop(0)[1]
        if self.management is not None:
            item, self.management = self.management[1], None
            return item
        if self.normal:
            return self.normal.pop(0)[1]
        return None

    def _waiting(self):
        return len(self.exits) + len(self.operator) + len(self.normal) + (self.management is not None)

    @precondition(lambda self: self._waiting() or self.stopping)
    @rule()
    def the_worker_takes_the_next_item(self):
        expected = self._next()
        assert self.queue.get(timeout=0) is expected

    @precondition(lambda self: not self._waiting() and not self.stopping)
    @rule()
    def the_worker_finds_nothing_to_do(self):
        with pytest.raises(queue.Empty):
            self.queue.get(timeout=0)

    # ---------------------------------------------------------------- invariants
    @invariant()
    def the_queue_holds_exactly_what_the_model_says(self):
        assert self.queue.qsize() == self._waiting()
        times = ([row[0] for row in self.normal] + [row[0] for row in self.exits.values()]
                 + [row[0] for row in self.operator] + ([self.management[0]] if self.management else []))
        assert self.queue.metrics() == dict(
            queue_depth=self._waiting(),
            queue_oldest_seconds=self.clock.now - min(times) if times else 0.0,
            rejected_queue_items=self.rejected, coalesced_queue_items=self.coalesced,
            opening_queue_capacity=self.OPENING_CAPACITY, exit_queue_capacity=self.EXIT_CAPACITY)


QueueMachine.TestCase.settings = settings(
    max_examples=300, stateful_step_count=40, deadline=None, derandomize=True, database=None,
    suppress_health_check=[HealthCheck.too_slow])

TestExecutionQueueMachine = QueueMachine.TestCase


# ---------------------------------------------------------------------------
# The same rules as examples a reader can run in their head.
# ---------------------------------------------------------------------------

def test_two_queued_exits_are_served_in_the_order_they_were_asked_for():
    q = ExecutionWorkQueue()
    first, second, third = (_work(key, Action.SELL, tag) for tag, key in enumerate(KEYS))
    for item in (first, second, third):
        assert q.put(item)
    assert [q.get(), q.get(), q.get()] == [first, second, third]


def test_a_repeated_exit_keeps_the_first_requests_work():
    """The second SELL for an instrument asks for nothing the first did not; the work that
    is served - and whose bar the close is logged against - is the one that asked first."""
    q = ExecutionWorkQueue()
    first, repeat = _work(KEYS[0], Action.SELL, 'first'), _work(KEYS[0], Action.SELL, 'repeat')
    other = _work(KEYS[1], Action.SELL, 'other')
    assert q.put(first) and q.put(other) and q.put(repeat)
    assert q.metrics()['coalesced_queue_items'] == 1 and q.qsize() == 2
    assert q.get() is first and q.get() is other
    with pytest.raises(queue.Empty):
        q.get(timeout=0)


def test_an_exit_supersedes_entries_for_its_instrument_only_and_never_bars():
    q = ExecutionWorkQueue()
    entry, other_entry = _work(KEYS[0], Action.BUY, 'entry'), _work(KEYS[1], Action.BUY, 'other entry')
    bar = _work(KEYS[0], None, 'bar')
    for item in (entry, other_entry, bar):
        assert q.admit(item) is None
    flatten = _work(KEYS[0], Action.SELL, 'flatten')
    assert q.admit(flatten) is None
    assert q.metrics()['coalesced_queue_items'] == 1
    assert [q.get(), q.get(), q.get()] == [flatten, other_entry, bar]
    assert q.qsize() == 0


def test_work_arriving_behind_a_queued_exit_of_its_instrument_is_refused_and_told_why():
    """The other half of "a flatten request is never followed by the entry it superseded": an
    entry that arrives AFTER the exit was queued is not queued behind it, and neither is a bar
    of that instrument; the caller is told which, so that it is not reported as a full queue.
    Admitting it passed every example test and was caught only by the machine above - a
    sample, not a pin (2026-12-10 review)."""
    q = ExecutionWorkQueue()
    flatten = _work(KEYS[0], Action.SELL, 'flatten')
    assert q.put(flatten)
    for late in (_work(KEYS[0], Action.BUY, 'entry'), _work(KEYS[0], None, 'bar')):
        assert q.admit(late) == 'exit pending for orb/1111; opening work is not admitted behind it'
    elsewhere = _work(KEYS[1], Action.BUY, 'another instrument')
    assert q.admit(elsewhere) is None
    assert q.metrics()['rejected_queue_items'] == 2 and q.metrics()['coalesced_queue_items'] == 0
    assert [q.get(), q.get()] == [flatten, elsewhere] and q.qsize() == 0


def test_an_exit_is_served_before_an_operator_act_that_was_asked_for_first():
    """Exits first, then operator acts: an operator's adoption or resolution waiting on the
    worker must not hold a strategy's exit back (it may itself be waiting on the broker)."""
    q = ExecutionWorkQueue()
    act = OperatorWork(lambda: None, 'legacy adoption')
    flatten = _work(KEYS[0], Action.SELL, 'flatten')
    assert q.admit(act) is None and q.admit(flatten) is None
    assert [q.get(), q.get()] == [flatten, act]


def test_nothing_is_admitted_beyond_a_capacity_and_the_caller_is_told_which_one():
    """Each of the three bounded kinds refuses at its own capacity, with its own reason, and
    counts the refusal; what was admitted before stays queued. (The machine above runs at
    tight capacities too; these are the same rules where a reader can see them.)"""
    q = ExecutionWorkQueue(opening_capacity=2, exit_capacity=1, operator_capacity=1)
    entry, bar = _work(KEYS[0], Action.BUY, 'entry'), _work(KEYS[1], None, 'bar')
    assert q.admit(entry) is None and q.admit(bar) is None
    assert q.admit(_work(KEYS[2], Action.BUY, 'one too many')) == 'opening queue full (2 items)'
    act = OperatorWork(lambda: None)
    assert q.admit(act) is None
    assert q.admit(OperatorWork(lambda: None)) == 'operator queue full (1 items)'
    flatten = _work(KEYS[2], Action.SELL, 'flatten')
    assert q.admit(flatten) is None
    assert q.admit(_work(KEYS[1], Action.SELL, 'a second exit')) == 'exit queue full (1 items)'
    assert q.metrics()['rejected_queue_items'] == 3 and q.metrics()['coalesced_queue_items'] == 0
    assert [q.get(), q.get(), q.get(), q.get()] == [flatten, act, entry, bar] and q.qsize() == 0


def test_work_that_names_no_owner_is_ordinary_work_and_no_exit_supersedes_it():
    """Anything that is not an exit, an operator act, management or the stop sentinel is
    queued as opening work, whatever it is; an exit arriving later leaves it alone."""
    q = ExecutionWorkQueue()
    anonymous = object()
    assert q.admit(anonymous) is None
    flatten = _work(KEYS[0], Action.SELL, 'flatten')
    assert q.admit(flatten) is None and q.metrics()['coalesced_queue_items'] == 0
    assert [q.get(), q.get()] == [flatten, anonymous]


def test_an_exit_refused_for_capacity_has_still_superseded_the_queued_entry():
    """Today's behaviour, pinned: the overflowing SELL removes the entry before it is refused,
    and the caller is told to take the durable overflow path (``put`` answers False)."""
    q = ExecutionWorkQueue(exit_capacity=1)
    assert q.put(_work(KEYS[1], Action.SELL, 'fills the exit queue'))
    assert q.put(_work(KEYS[0], Action.BUY, 'entry'))
    assert q.put(_work(KEYS[0], Action.SELL, 'overflow')) is False
    assert q.metrics()['rejected_queue_items'] == 1 and q.metrics()['coalesced_queue_items'] == 1
    assert q.qsize() == 1 and q.get().tag == 'fills the exit queue'


def test_the_stop_sentinel_waits_for_everything_admitted_before_and_after_it():
    q = ExecutionWorkQueue()
    bar = _work(KEYS[0], None, 'bar')
    assert q.put(bar) and q.put(None)
    late = _work(KEYS[2], Action.SELL, 'late exit')
    assert q.put(late) and q.put(ManagementWork())
    assert q.get() is late and q.get() is bar
    assert isinstance(q.get(), ManagementWork)
    assert q.get() is None and q.get() is None      # and it stays stopped


def test_the_stop_sentinel_waits_for_an_exit_that_is_the_only_thing_queued():
    """The case the test above does not have: nothing but an exit is waiting when the worker
    is told to stop. An admitted exit is served before the worker is let go."""
    q = ExecutionWorkQueue()
    flatten = _work(KEYS[0], Action.SELL, 'flatten')
    assert q.put(flatten) and q.put(None)
    assert q.get() is flatten and q.get() is None


def test_a_bar_is_served_before_a_management_pass_requested_at_the_same_clock_reading():
    """Arrival order on a clock too coarse to tell two admissions apart: a bar waits behind
    at most the one pass that was requested BEFORE it arrived, so a pass requested after
    the bar at the same reading does not go first (the bar carries the time-exit check)."""
    clock = SteppedClock()
    real = execution_queue_module.time
    execution_queue_module.time = clock
    try:
        q = ExecutionWorkQueue()
        bar, management = _work(KEYS[0], None, 'bar'), ManagementWork()
        assert q.put(bar) and q.put(management)             # the clock did not move in between
        assert q.get() is bar and q.get() is management
    finally:
        execution_queue_module.time = real


def test_a_management_pass_keeps_its_place_however_often_it_is_asked_for_again():
    """The management slot holds ONE request: the first, with the instant it was asked for.
    Management is asked for every second, so a pass that is waiting is asked for again and
    again - and that changes nothing. A bar that arrived after the first request waits behind
    that one pass; a pass that was asked for before the bar is not pushed behind it by its own
    repeats.

    Re-stamping the slot on every request puts management behind everything queued before its
    LATEST repeat - under a steady stream of bars and entries, for good: no reconciliation,
    no stop repair, no retried exit. That passed every example in this file and was caught
    only by the machine above, which is a sample (2026-12-11 review).
    """
    clock = SteppedClock()
    real = execution_queue_module.time
    execution_queue_module.time = clock
    try:
        q = ExecutionWorkQueue()
        first = ManagementWork()
        assert q.put(first)                                 # asked for at 1000
        clock.now += 1.0
        bar = _work(KEYS[0], None, 'bar')
        assert q.put(bar)                                   # a bar arrives at 1001
        clock.now += 1.0
        assert q.put(ManagementWork())                      # ...and management is asked for again at 1002
        assert q.qsize() == 2, 'the repeat is the same request, not a second one'
        assert q.metrics()['queue_oldest_seconds'] == 2.0, 'the slot is as old as its FIRST request'
        assert q.get() is first, 'the pass asked for before the bar was pushed behind it, or swapped for its repeat'
        assert q.get() is bar and q.qsize() == 0
        with pytest.raises(queue.Empty):
            q.get(timeout=0)

        # Once that pass has been served the slot is free: the next request is a new one, behind the bar before it.
        later_bar = _work(KEYS[1], None, 'later bar')
        assert q.put(later_bar)
        clock.now += 1.0
        again = ManagementWork()
        assert q.put(again)
        assert q.get() is later_bar and q.get() is again
    finally:
        execution_queue_module.time = real


def test_a_blocked_worker_is_woken_by_new_work():
    q = ExecutionWorkQueue()
    served = []
    worker = threading.Thread(target=lambda: served.append(q.get()), daemon=True)
    worker.start()
    exit_work = _work(KEYS[0], Action.SELL, 'wake up')
    assert q.put(exit_work)
    worker.join(timeout=60)
    assert not worker.is_alive() and served == [exit_work]


def test_a_wait_with_a_deadline_gives_up_at_the_deadline_and_not_before():
    """``get(timeout=...)`` is the worker's idle tick: it raises ``queue.Empty`` once the
    deadline has passed on the queue's own clock, and serves work that arrives before it."""
    clock = SteppedClock()
    real = execution_queue_module.time
    execution_queue_module.time = clock
    try:
        q = ExecutionWorkQueue()
        waits = []

        def wait(remaining):                        # the condition's wait: time passes, nothing arrives
            assert remaining > 0, 'the queue asked to wait for no time at all'
            waits.append(remaining)
            clock.now += remaining
        q._condition.wait = wait
        with pytest.raises(queue.Empty):
            q.get(timeout=2.5)
        assert waits == [2.5] and clock.now == 1002.5

        def woken_early(remaining):                 # woken with nothing to serve, half a second early
            assert remaining > 0, 'the queue asked to wait for no time at all'
            waits.append(remaining)
            clock.now += 2.0 if remaining > 0.5 else remaining
        q._condition.wait = woken_early
        with pytest.raises(queue.Empty):
            q.get(timeout=2.5)
        assert waits[1:] == [2.5, 0.5] and clock.now == 1005.0, 'it waits out what is left, and no longer'

        late = _work(KEYS[0], None, 'arrives while waiting')

        def work_arrives(remaining):
            waits.append(remaining)
            clock.now += 1.0
            assert q.admit(late) is None
        q._condition.wait = work_arrives
        assert q.get(timeout=4.0) is late
        assert waits[3:] == [4.0]

        def no_deadline(remaining):
            waits.append(remaining)
            assert q.put(None)
        q._condition.wait = no_deadline
        assert q.get() is None and waits[4:] == [None]  # no timeout: wait until told
    finally:
        execution_queue_module.time = real


# ---------------------------------------------------------------------------
# OperatorWork: the result or the exception reaches the thread that asked.
# ---------------------------------------------------------------------------

def test_operator_work_returns_its_result_to_the_waiting_thread():
    work = OperatorWork(lambda: {'status': 'CLOSED'}, 'operator close of orb/1111')
    assert work.result is None and work.error is None
    work.run()
    assert work.wait(timeout=0) == {'status': 'CLOSED'}
    assert work.wait(timeout=0) == {'status': 'CLOSED'}     # asking again is harmless


@pytest.mark.parametrize('failure', [ValueError('refused'), KeyboardInterrupt()],
                         ids=['exception', 'base-exception'])
def test_operator_work_raises_the_workers_failure_on_the_waiting_thread(failure):
    def act():
        raise failure

    work = OperatorWork(act, 'legacy adoption')
    work.run()                                              # the worker itself survives it
    assert work.error is failure and work.result is None
    with pytest.raises(type(failure)) as caught:
        work.wait(timeout=0)
    assert caught.value is failure


@pytest.mark.parametrize('description, named', [(('operator close of orb/1111',), 'operator close of orb/1111'),
                                                (('',), 'operator work'), ((), 'operator work')],
                         ids=['described', 'empty-description', 'no-description'])
def test_operator_work_that_has_not_run_times_out_and_can_still_run(description, named):
    ran = []
    work = OperatorWork(lambda: ran.append('ran') or 'done', *description)
    assert work.description == (description[0] if description else '')
    with pytest.raises(TimeoutError) as caught:
        work.wait(timeout=0.01)
    message = str(caught.value)
    assert f'executor worker did not finish {named} within 0.01s' in message and 'retry' in message
    assert ran == []
    work.run()                                              # the worker frees up later
    assert work.wait(timeout=0) == 'done' and ran == ['ran']


def test_operator_work_wakes_a_thread_that_is_already_waiting():
    work = OperatorWork(lambda: 42)
    results = []
    waiter = threading.Thread(target=lambda: results.append(work.wait(timeout=60)), daemon=True)
    waiter.start()
    work.run()
    waiter.join(timeout=60)
    assert not waiter.is_alive() and results == [42]


def test_only_a_real_management_request_takes_the_management_slot():
    """Admission uses ``isinstance``: a work item that merely LOOKS like management (any
    class of that name used to be coalesced into the slot) is ordinary queued work."""
    class ManagementWork:                                   # noqa: F811 - the point is the shared name
        strategy_name, conid, action = 'orb', 1111, None

    q = ExecutionWorkQueue()
    impostors = [ManagementWork(), ManagementWork()]
    for item in impostors:
        assert q.put(item)
    assert q.qsize() == 2 and [q.get(), q.get()] == impostors


def test_defaults_are_the_documented_capacities():
    q = ExecutionWorkQueue()
    assert (q.opening_capacity, q.exit_capacity, q.operator_capacity) == (512, 1024, 64)
    assert q.metrics() == dict(queue_depth=0, queue_oldest_seconds=0.0, rejected_queue_items=0,
                               coalesced_queue_items=0, opening_queue_capacity=512, exit_queue_capacity=1024)
