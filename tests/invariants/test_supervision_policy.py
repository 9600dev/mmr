"""Invariant of record: what follows the end of a service's runtime generation.

``strategy_service`` runs the strategy runtime - and with it the auto-executor that places the
orders - as one task, a "generation". When that task ends, ``supervision_policy.restart_decision``
answers RESTART (build a new generation after a delay), EXIT (stop the service) or WAIT (nothing).

THE HARMS THIS SPEC NAMES
    A second generation that should not exist.  A new generation means a new executor on the same
        attribution database. Built in answer to a stop that was asked for, a cancellation or a
        clean return, it is a second trader nobody started: duplicate exposure, and exits decided
        twice.
    A crash that is answered with nothing.  The process stays up - a live pid, a green
        supervisor - with no runtime in it: holdings keep their broker stops and lose every
        strategy and time exit.
    A crash loop with no end or no pause.  Each generation reconnects, reloads every strategy and
        replays the intent journal; unbounded, it hammers the broker and the database for ever
        and never hands over to the launcher's supervisor, whose circuit breaker is the thing
        that recreates a clean container.

WHY THIS FILE EXISTS (the gap it closes)
    The decision lived inline in ``strategy_service.main``, a module no test imported. 'Never
    restart', 'restart without limit or delay' and 'restart a cancelled runtime as a crash' each
    passed the whole suite (verification plan, wave 2, G107).

WHAT IS DELIBERATELY NOT HERE
    The service's own figures (five restarts, five seconds per crash, a sixty-second cap) are an
    operating choice, pinned where the service is run (tests/test_service_entrypoints.py); these
    properties hold for EVERY limit, base and cap. Nor does this spec say that restarting inside
    the process is safe: what the previous generation's executor can still do is pinned in
    tests/test_runtime_generation_restart.py, and whether it may is the owner's decision.
"""

import itertools

from hypothesis import given, settings, strategies as st

from trader.trading.supervision_policy import EXIT, RESTART, WAIT, Supervision, restart_decision

_SETTINGS = settings(max_examples=400, deadline=None)

_FLAG = st.booleans()
_COUNT = st.integers(min_value=0, max_value=10_000)
_LIMIT = st.integers(min_value=0, max_value=10_000)
_SECONDS = st.integers(min_value=0, max_value=100_000)

# A finite grid that is walked exhaustively: every ending, around every boundary of every limit.
_GRID = list(itertools.product(
    (False, True), (False, True), (False, True),       # stopping, cancelled, crashed
    range(0, 9),                                        # crashes counted before this ending
    (0, 1, 3, 7),                                       # restarts allowed
    (0, 1, 7),                                          # seconds per crash
    (0, 20, 60),                                        # the cap
))


def _crash(stopping, cancelled, crashed):
    return crashed and not cancelled and not stopping


class TestTheAnswerIsAlwaysOneOfThree:
    def test_every_ending_on_the_grid_has_a_well_formed_answer(self):
        assert len({RESTART, EXIT, WAIT}) == 3
        for inputs in _GRID:
            answer = restart_decision(*inputs)
            assert isinstance(answer, Supervision) and answer.action in (RESTART, EXIT, WAIT), inputs

    @_SETTINGS
    @given(stopping=_FLAG, cancelled=_FLAG, crashed=_FLAG, count=st.integers(), limit=st.integers(),
           base=st.integers(), cap=st.integers())
    def test_it_is_total_no_integer_makes_it_raise(self, stopping, cancelled, crashed, count, limit, base, cap):
        assert restart_decision(stopping, cancelled, crashed, count, limit, base, cap).action in (RESTART, EXIT, WAIT)


class TestAStopIsNeverAnsweredWithANewGeneration:
    @_SETTINGS
    @given(cancelled=_FLAG, crashed=_FLAG, count=_COUNT, limit=_LIMIT, base=_SECONDS, cap=_SECONDS)
    def test_once_a_stop_was_asked_for_nothing_is_built_and_nothing_is_counted(self, cancelled, crashed, count,
                                                                             limit, base, cap):
        assert restart_decision(True, cancelled, crashed, count, limit, base, cap) == (WAIT, count, 0)

    def test_on_the_grid(self):
        for stopping, cancelled, crashed, count, limit, base, cap in _GRID:
            if stopping:
                assert restart_decision(stopping, cancelled, crashed, count, limit, base, cap) == (WAIT, count, 0)


class TestWhatDidNotCrashIsNotRebuilt:
    @_SETTINGS
    @given(stopping=_FLAG, crashed=_FLAG, count=_COUNT, limit=_LIMIT, base=_SECONDS, cap=_SECONDS)
    def test_a_cancelled_runtime_is_not_a_crash(self, stopping, crashed, count, limit, base, cap):
        assert restart_decision(stopping, True, crashed, count, limit, base, cap) == (WAIT, count, 0)

    @_SETTINGS
    @given(stopping=_FLAG, cancelled=_FLAG, count=_COUNT, limit=_LIMIT, base=_SECONDS, cap=_SECONDS)
    def test_a_runtime_that_returned_is_not_a_crash(self, stopping, cancelled, count, limit, base, cap):
        assert restart_decision(stopping, cancelled, False, count, limit, base, cap) == (WAIT, count, 0)

    def test_on_the_grid_only_a_crash_is_ever_answered_with_restart_or_exit(self):
        for inputs in _GRID:
            stopping, cancelled, crashed, count = inputs[:4]
            answer = restart_decision(*inputs)
            if not _crash(stopping, cancelled, crashed):
                assert answer == (WAIT, count, 0), inputs


class TestACrashIsNeverIgnored:
    @_SETTINGS
    @given(count=_COUNT, limit=_LIMIT, base=_SECONDS, cap=_SECONDS)
    def test_a_crash_is_answered_and_counted_exactly_once(self, count, limit, base, cap):
        answer = restart_decision(False, False, True, count, limit, base, cap)
        assert answer.action in (RESTART, EXIT)
        assert answer.restart_count == count + 1

    def test_on_the_grid(self):
        for inputs in _GRID:
            stopping, cancelled, crashed, count = inputs[:4]
            if _crash(stopping, cancelled, crashed):
                answer = restart_decision(*inputs)
                assert answer.action != WAIT and answer.restart_count == count + 1, inputs


def _crash_loop(limit, base, cap, crashes):
    """Feed the policy an unbroken run of crashes, as a runtime that dies at every start would."""
    count, answers = 0, []
    for _ in range(crashes):
        answer = restart_decision(False, False, True, count, limit, base, cap)
        answers.append(answer)
        count = answer.restart_count
    return answers


class TestACrashLoopEnds:
    @_SETTINGS
    @given(limit=st.integers(min_value=0, max_value=60), base=_SECONDS, cap=_SECONDS,
           extra=st.integers(min_value=1, max_value=5))
    def test_exactly_as_many_restarts_as_the_limit_then_the_service_gives_up_for_good(self, limit, base, cap, extra):
        answers = _crash_loop(limit, base, cap, limit + extra)
        assert [answer.action for answer in answers] == [RESTART] * limit + [EXIT] * extra
        assert [answer.restart_count for answer in answers] == list(range(1, limit + extra + 1))

    def test_with_no_restart_allowed_the_first_crash_ends_the_service(self):
        assert restart_decision(False, False, True, 0, 0, 7, 20) == (EXIT, 1, 0)

    def test_the_last_restart_and_the_first_give_up_sit_either_side_of_the_limit(self):
        assert restart_decision(False, False, True, 2, 3, 7, 60) == (RESTART, 3, 21)
        assert restart_decision(False, False, True, 3, 3, 7, 60) == (EXIT, 4, 0)


class TestARestartWaits:
    @_SETTINGS
    @given(count=_COUNT, limit=_LIMIT, base=_SECONDS, cap=_SECONDS)
    def test_the_nth_crash_waits_n_times_the_base_up_to_the_cap(self, count, limit, base, cap):
        answer = restart_decision(False, False, True, count, limit, base, cap)
        if answer.action == RESTART:
            assert answer.delay == min(base * (count + 1), cap)
            assert 0 <= answer.delay <= cap
        else:
            assert answer.delay == 0

    @_SETTINGS
    @given(limit=st.integers(min_value=1, max_value=60), base=st.integers(min_value=1, max_value=100_000),
           cap=st.integers(min_value=1, max_value=100_000))
    def test_a_crash_loop_never_restarts_at_once_and_never_waits_less_than_the_time_before(self, limit, base, cap):
        delays = [answer.delay for answer in _crash_loop(limit, base, cap, limit)]
        assert all(delay > 0 for delay in delays)
        assert delays == sorted(delays)

    def test_pinned_a_run_of_crashes_against_a_cap(self):
        """Three restarts allowed, seven seconds per crash, capped at twenty."""
        assert _crash_loop(3, 7, 20, 5) == [
            (RESTART, 1, 7), (RESTART, 2, 14), (RESTART, 3, 20), (EXIT, 4, 0), (EXIT, 5, 0)]

    def test_on_the_grid_only_a_restart_waits(self):
        for inputs in _GRID:
            answer = restart_decision(*inputs)
            count, base, cap = inputs[3], inputs[5], inputs[6]
            expected = min(base * (count + 1), cap) if answer.action == RESTART else 0
            assert answer.delay == expected, inputs
