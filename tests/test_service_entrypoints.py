"""The two service entry points, imported and run (verification plan, wave 2: G107, G114).

``trader/trader_service.py`` and ``trader/strategy_service.py`` were imported by no test: two
text greps were the only tests that touched them. A trader service that never connects, a signal
path that skips ``trader.shutdown()``, no signal handlers at all, a strategy service that never
restarts a crashed runtime - or restarts it without limit or delay, or restarts a cancelled one -
all passed the suite.

Here each ``main`` is called the way ``python -m`` calls it (``tests/trader_connect_harness.py``):

    * ``trader_service.main`` builds the REAL Trader through the REAL Container and runs the real
      ``connect()`` and ``shutdown()``; the socket is the harness's scripted gateway and the ZMQ
      endpoints are recorders;
    * ``strategy_service.main`` supervises scripted runtime generations: the object under test
      is the supervision itself (which generation is built when, after what delay, and what a
      signal does). What an old generation's REAL executor can still do after it was replaced is
      ``tests/test_runtime_generation_restart.py``.

Signals are delivered the way asyncio delivers them - the registered handler is called on the
loop - and no OS signal handler is installed in the test process.

The last section reads the four stop budgets (order tracker, trader_service, strategy_service,
launcher) from their sources and states the property they do not satisfy today.
"""
import ast
import asyncio
import gc
import inspect
import logging
import pathlib
import re
import signal
import threading

import pytest

import trader.strategy_service as strategy_service
import trader.trader_service as trader_service
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trader.trading.trading_runtime import AccountNotPinnedError, Trader
from trader_connect_harness import OTHER_PAPER_ACCOUNT, POSITIONS, WORKING_ORDERS, Stage

ROOT = pathlib.Path(__file__).resolve().parents[1]


@pytest.fixture
def stage(tmp_path, monkeypatch):
    stage = Stage(tmp_path, monkeypatch)
    stage.gateway.positions = POSITIONS
    stage.gateway.orders = WORKING_ORDERS
    yield stage
    stage.close()


def _trader_service(stage, script=None, **arguments):
    if 'config' not in arguments:
        arguments['config'] = stage.write_config()
    ended = stage.serve(trader_service, script, simulation=False, debug=False, **arguments)
    assert stage.killed == [], 'the service did not stop by itself when it was signalled'
    return ended


def _stop_steps(stage) -> list[str]:
    return stage.log[stage.log.index('loop.run_forever') + 1:]


# --------------------------------------------------------------------------------------------
# trader_service
# --------------------------------------------------------------------------------------------

class TestTraderService:
    def test_it_connects_the_trader_and_then_runs_until_it_is_told_to_stop(self, stage):
        ended = _trader_service(stage)
        assert ended.code == 0 and ended.error is None
        assert isinstance(stage.trader, Trader)
        start = stage.log[:stage.log.index('loop.run_forever')]
        assert start[0] == 'prune_old_logs'                       # before anything is built
        assert start[1:3] == ['ib.connect', 'ib.managedAccounts'] and start[-1] == 'RPCServer.serve'
        assert stage.log.count('loop.run_forever') == 1

    @pytest.mark.parametrize('sent', [signal.SIGINT, signal.SIGTERM])
    def test_either_signal_shuts_the_trader_down_before_the_loop_stops(self, stage, sent):
        assert sent not in stage.signal_handlers

        async def interrupt():
            stage.deliver(sent)

        ended = _trader_service(stage, interrupt)
        assert ended.code == 0
        assert {signal.SIGINT, signal.SIGTERM} <= set(stage.signal_handlers)
        stopped = _stop_steps(stage)
        assert stopped.count('ib.disconnect') == 1 and stopped.count('RPCServer.close') == 1
        assert stage.trader.client.ib.isConnected() is False
        assert stage.trader.order_tracker._closed.is_set()        # the tracker was flushed and closed
        assert stage.trader.client._shutdown is True
        assert stage.loop.is_running() is False

    def test_a_second_signal_while_stopping_does_not_start_a_second_shutdown(self, stage):
        async def interrupt_twice():
            stage.deliver(signal.SIGINT)
            await asyncio.sleep(0)
            stage.deliver(signal.SIGTERM)

        ended = _trader_service(stage, interrupt_twice)
        assert ended.code == 0
        assert _stop_steps(stage).count('RPCServer.close') == 1

    def test_work_that_is_still_running_gets_a_moment_to_finish_before_the_loop_stops(self, stage):
        finished = []

        async def a_task_in_flight():
            async def work():
                await asyncio.sleep(0.05)
                finished.append('done')
            stage.loop.create_task(work())

        ended = _trader_service(stage, a_task_in_flight)
        assert ended.code == 0 and finished == ['done']

    def test_a_refused_account_ends_the_process_with_an_error_and_serves_nothing(self, stage):
        stage.gateway.managed = (OTHER_PAPER_ACCOUNT, 'DU333')    # the login does not manage our account
        ended = stage.run_entry_point(trader_service, simulation=False, debug=False, config=stage.write_config())
        assert ended.code == 1 and isinstance(ended.error, AccountNotPinnedError)
        assert stage.endpoints == {} and 'loop.run_forever' not in stage.log
        assert stage.log[-1] == 'ib.disconnect'

    def test_an_error_during_shutdown_is_logged_and_the_process_still_ends(self, stage, caplog):
        async def break_the_publisher():
            def fail(*_arguments, **_keywords):
                raise TimeoutError('publisher shutdown timed out')
            stage.endpoint('PubSub').stop = fail

        with caplog.at_level(logging.ERROR):
            ended = _trader_service(stage, break_the_publisher)
        assert ended.code == 0
        assert 'error during shutdown: publisher shutdown timed out' in caplog.text
        assert stage.loop.is_running() is False

    def test_it_is_started_on_the_file_it_is_given(self, stage):
        elsewhere = stage.write_config(path=stage.tmp_path / 'elsewhere.yaml', paper=OTHER_PAPER_ACCOUNT,
                                       stores='elsewhere')
        stage.gateway.managed = (OTHER_PAPER_ACCOUNT,)
        ended = _trader_service(stage, config=elsewhere)
        assert ended.code == 0 and stage.trader.ib_account == OTHER_PAPER_ACCOUNT

    def test_with_no_config_argument_it_reads_the_default_file(self, stage):
        """How the launcher and the container start it: no --config."""
        stage.write_config(paper=OTHER_PAPER_ACCOUNT)              # at the (sandboxed) default path
        stage.gateway.managed = (OTHER_PAPER_ACCOUNT,)
        ended = _trader_service(stage, config='')
        assert ended.code == 0 and stage.trader.ib_account == OTHER_PAPER_ACCOUNT

    def test_work_that_does_not_finish_is_cancelled_after_five_seconds_and_then_given_two_more(self, stage):
        """The two waits of the stop, executed: asyncio.wait's own timeouts are recorded and
        fire at once. One task obeys its cancellation; the other refuses the first one, and the
        loop is stopped without it."""
        waits, told = [], []

        def timer(delay, callback):
            if getattr(callback, '__name__', '') == '_release_waiter':     # the timeout of an asyncio.wait
                waits.append(delay)
                return 0.05
            return delay

        async def obedient():
            try:
                while True:
                    await asyncio.sleep(3600)
            except asyncio.CancelledError:
                told.append('obedient: cancelled')
                raise

        async def stubborn():
            try:
                while True:
                    await asyncio.sleep(3600)
            except asyncio.CancelledError:
                told.append('stubborn: cancelled, carries on')
            while True:
                await asyncio.sleep(3600)

        async def two_tasks_in_flight():
            stage.on_timer = timer
            stage.in_flight = [stage.loop.create_task(obedient()), stage.loop.create_task(stubborn())]

        ended = _trader_service(stage, two_tasks_in_flight)
        assert waits[:2] == [5, 2]
        assert sorted(told) == ['obedient: cancelled', 'stubborn: cancelled, carries on']
        assert ended.code == 0 and stage.loop.is_running() is False

    def test_today_a_system_exit_raised_under_the_loop_ends_the_service_with_status_zero(self, stage):
        """Pinned by name: main() swallows SystemExit, so `sys.exit(3)` from anything the loop
        runs becomes a clean exit - and trader.shutdown() is not called. Whoever makes a failed
        start-up 'exit non-zero' (BUG-69, owner decision 21) has to know this."""
        async def give_up():
            raise SystemExit(3)

        ended = stage.serve(trader_service, give_up, simulation=False, debug=False, config=stage.write_config())
        assert ended.code == 0 and ended.hard is False
        assert 'RPCServer.close' not in stage.log and not stage.trader.order_tracker._closed.is_set()


# --------------------------------------------------------------------------------------------
# strategy_service: supervision of runtime generations
# --------------------------------------------------------------------------------------------

class Generations:
    """What ``container.resolve(StrategyRuntime)`` builds here: one scripted runtime per start.

    ``scripts`` says how each generation's life goes (the last one repeats):
        'crash'          run() raises
        'return'         run() returns
        'cancelled'      the runtime task ends cancelled, with no stop requested
        'connect fails'  connect() raises
        'park'           run() waits until it is cancelled
        'crash on stop'  as 'park', and its cancellation raises
        'slow cleanup'   as 'park', and its cancellation takes a few loop turns
    ``delays`` is every restart delay the service asked the loop for (those timers fire at once).
    """

    def __init__(self, stage, *scripts):
        self.scripts, self.built, self.events, self.delays = scripts, [], [], []
        outer = self

        class Runtime:
            def __init__(self):
                self.number = len(outer.built) + 1
                outer.built.append(self)
                outer.events.append(f'{self.number}: built')

            def connect(self):
                where = 'on the loop' if threading.current_thread() is threading.main_thread() else 'off the loop'
                outer.events.append(f'{self.number}: connect {where}')
                if outer.script(self.number) == 'connect fails':
                    raise ConnectionError(f'generation {self.number} could not connect')

            async def run(self):
                outer.events.append(f'{self.number}: run')
                await outer.live(self.number)

        def timer(delay, callback):
            if getattr(callback, '__name__', '') == '_start_runtime':
                outer.delays.append(delay)
                return 0.0
            return delay

        stage.monkeypatch.setattr(strategy_service, 'StrategyRuntime', Runtime)
        stage.on_timer = timer

    def script(self, number: int) -> str:
        return self.scripts[min(number, len(self.scripts)) - 1]

    async def live(self, number: int) -> None:
        script = self.script(number)
        if script == 'crash':
            raise RuntimeError(f'generation {number} crashed')
        if script == 'return':
            return
        if script == 'cancelled':
            raise asyncio.CancelledError()
        try:
            while True:                 # parked on a timer the loop holds, as a real runtime is
                await asyncio.sleep(3600)
        except asyncio.CancelledError:
            self.events.append(f'{number}: cancelled')
            if script == 'crash on stop':
                raise RuntimeError(f'generation {number} died while stopping')
            if script == 'slow cleanup':
                await asyncio.sleep(0.05)
                self.events.append(f'{number}: cleaned up')
            raise

    def of(self, number: int) -> list[str]:
        return [event.split(': ', 1)[1] for event in self.events if event.startswith(f'{number}: ')]


def _strategy_service(stage, script=None):
    ended = stage.serve(strategy_service, script, simulation=False, debug=False, config=stage.write_config())
    assert stage.killed == [], 'the service did not stop by itself when it was signalled'
    return ended


# How long after the policy's answer a restart shows, in TURNS of the service loop (no clock is
# involved). The policy is asked in the done-callback of the generation's task. A restart is a
# timer - which ``Generations`` makes fire at once: it runs in the next turn and creates the next
# generation's task; that task builds the generation in its first step, the turn after. A script
# that saw the answer in the very turn it was given runs AHEAD of the timer in the next turn and
# ahead of the new task in the one after: only three turns later is it past the build. One turn
# sooner the task exists and has not run, and a stop cancels it before it has built anything
# (both are asserted in TestAStopThatComesBetweenAnAnswerAndItsRestart).
A_RESTART_IS_BUILT_WITHIN_TURNS = 3


async def _turns(count: int) -> None:
    """Let the service loop turn ``count`` times."""
    for _turn in range(count):
        await asyncio.sleep(0)


def _restart_timers(stage) -> list:
    """Every timer handle the service's loop hands out for a restart, as it is handed out.
    Call before the service starts: the loop is the one ``main`` asks asyncio for."""
    handles, new_event_loop = [], asyncio.new_event_loop          # the stage's

    def recording_loop():
        loop = new_event_loop()
        call_later = loop.call_later

        def recording(delay, callback, *args, **kwargs):
            handle = call_later(delay, callback, *args, **kwargs)
            if getattr(callback, '__name__', '') == '_start_runtime':
                handles.append(handle)
            return handle

        loop.call_later = recording                                # type: ignore[method-assign]
        return loop

    stage.monkeypatch.setattr(asyncio, 'new_event_loop', recording_loop)
    return handles


class TestStrategyServiceRunsOneGeneration:
    def test_a_generation_is_resolved_connected_off_the_loop_and_then_run(self, stage):
        generations = Generations(stage, 'park')

        async def until_it_runs():
            await stage.wait_until(lambda: '1: run' in generations.events)

        ended = _strategy_service(stage, until_it_runs)
        assert ended.code == 0
        assert generations.of(1)[:3] == ['built', 'connect off the loop', 'run']
        assert stage.log[0] == 'prune_old_logs' and stage.log.count('loop.run_forever') == 1

    @pytest.mark.parametrize('sent', [signal.SIGINT, signal.SIGTERM])
    def test_either_signal_cancels_the_generation_and_builds_no_other(self, stage, sent, caplog):
        generations = Generations(stage, 'park')

        async def interrupt():
            await stage.wait_until(lambda: '1: run' in generations.events)
            stage.deliver(sent)

        with caplog.at_level(logging.INFO):
            ended = _strategy_service(stage, interrupt)
        assert ended.code == 0 and {signal.SIGINT, signal.SIGTERM} <= set(stage.signal_handlers)
        assert generations.of(1) == ['built', 'connect off the loop', 'run', 'cancelled']
        assert len(generations.built) == 1 and generations.delays == []
        assert 'strategy_runtime' not in caplog.text             # neither 'crashed' nor 'completed normally'
        assert stage.loop.is_running() is False

    def test_the_loop_is_kept_alive_until_the_generation_has_cleaned_up(self, stage):
        generations = Generations(stage, 'slow cleanup')

        async def interrupt():
            await stage.wait_until(lambda: '1: run' in generations.events)

        ended = _strategy_service(stage, interrupt)
        assert ended.code == 0 and generations.of(1)[-2:] == ['cancelled', 'cleaned up']

    def test_a_generation_that_dies_while_stopping_is_not_replaced(self, stage, caplog):
        generations = Generations(stage, 'crash on stop')

        async def interrupt():
            await stage.wait_until(lambda: '1: run' in generations.events)

        with caplog.at_level(logging.INFO):
            ended = _strategy_service(stage, interrupt)
        assert ended.code == 0 and len(generations.built) == 1 and generations.delays == []
        assert 'strategy_runtime crashed' not in caplog.text
        gc.collect()        # nobody asked the task for its exception: asyncio says so when it dies
        assert [str(report['exception']) for report in stage.unhandled] == ['generation 1 died while stopping']

    def test_simulation_is_refused(self, stage):
        ended = stage.run_entry_point(strategy_service, simulation=True, debug=False, config=stage.write_config())
        assert ended.code == 1 and isinstance(ended.error, ValueError)

    def test_with_no_config_argument_it_reads_the_default_file(self, stage):
        generations = Generations(stage, 'park')
        stage.write_config()                                       # at the (sandboxed) default path

        async def until_it_runs():
            await stage.wait_until(lambda: '1: run' in generations.events)

        ended = stage.serve(strategy_service, until_it_runs, simulation=False, debug=False, config='')
        assert ended.code == 0 and stage.killed == [] and len(generations.built) == 1

    def test_today_a_system_exit_raised_under_the_loop_ends_the_process_with_status_zero_at_once(self, stage):
        """Pinned by name: main() answers SystemExit with os._exit(0) - whatever status was asked
        for, and without the generation's cleanup (its run() is never cancelled)."""
        generations = Generations(stage, 'park')

        async def give_up():
            await stage.wait_until(lambda: '1: run' in generations.events)
            raise SystemExit(3)

        ended = stage.serve(strategy_service, give_up, simulation=False, debug=False, config=stage.write_config())
        assert ended.code == 0 and ended.hard is True
        assert '1: cancelled' not in generations.events


class TestStrategyServiceRestartsACrashedGeneration:
    def test_a_crashed_generation_is_replaced_by_a_new_one_five_seconds_per_crash_later(self, stage, caplog):
        generations = Generations(stage, 'crash', 'crash', 'crash', 'park')

        async def until_the_fourth_runs():
            await stage.wait_until(lambda: '4: run' in generations.events)

        with caplog.at_level(logging.INFO):
            ended = _strategy_service(stage, until_the_fourth_runs)
        assert ended.code == 0
        assert generations.delays == [5, 10, 15]
        assert len(generations.built) == 4 and len({id(runtime) for runtime in generations.built}) == 4
        for number in (1, 2, 3):
            assert generations.of(number) == ['built', 'connect off the loop', 'run']
            assert f'strategy_runtime crashed (attempt {number}/5): generation {number} crashed' in caplog.text
            assert f'restarting strategy_runtime in {5 * number}s' in caplog.text
        assert generations.of(4) == ['built', 'connect off the loop', 'run', 'cancelled']

    def test_a_connect_that_fails_is_a_crash_like_any_other(self, stage, caplog):
        generations = Generations(stage, 'connect fails', 'park')

        async def until_the_second_runs():
            await stage.wait_until(lambda: '2: run' in generations.events)

        with caplog.at_level(logging.INFO):
            ended = _strategy_service(stage, until_the_second_runs)
        assert ended.code == 0 and generations.delays == [5]
        assert generations.of(1) == ['built', 'connect off the loop']        # it never ran
        assert 'strategy_runtime crashed (attempt 1/5): generation 1 could not connect' in caplog.text

    def test_after_five_restarts_the_sixth_crash_stops_the_service(self, stage, caplog):
        generations = Generations(stage, 'crash')
        seen = {}

        async def until_it_gives_up():
            try:
                await stage.wait_until(lambda: len(generations.built) > 12)   # only a wrong outcome gets here
            except asyncio.CancelledError:
                seen['stopped by itself'] = True
                raise

        with caplog.at_level(logging.INFO):
            ended = _strategy_service(stage, until_it_gives_up)
        assert seen == {'stopped by itself': True}
        assert len(generations.built) == 6 and generations.delays == [5, 10, 15, 20, 25]
        assert 'strategy_runtime crashed (attempt 6/5): generation 6 crashed' in caplog.text
        assert 'strategy_runtime exceeded max restarts (5), stopping service' in caplog.text
        assert 'restarting strategy_runtime in 30s' not in caplog.text
        assert ended.code == 0 and stage.loop.is_running() is False


class TestStrategyServiceDoesNotRestartWhatDidNotCrash:
    @staticmethod
    def _said_about_the_runtime(caplog) -> list:
        return [record for record in caplog.records if 'strategy_runtime' in record.getMessage()]

    @pytest.mark.parametrize('ending, how', [
        ('return', 'its task returned'),
        ('cancelled', 'its task was cancelled, and not by a stop of the service'),
    ])
    def test_today_a_generation_that_ends_without_an_error_leaves_the_service_up_with_no_runtime(
            self, stage, ending, how, caplog):
        """Pinned by name: nothing is restarted and the process stays up - a live pid with no
        strategy runtime in it (what it should do instead is owner decision 108).

        BUG-302: the one thing the service said in that state was INFO 'strategy_runtime task
        completed normally', which reads as healthy and reaches neither the errors log nor the
        health monitor. It now says ONCE, at ERROR, what the state is - no strategies are run,
        broker-side stops are all that is left - and what ends it: a restart of the service."""
        generations = Generations(stage, ending)
        seen = {}

        async def a_while_later():
            await stage.wait_until(lambda: '1: run' in generations.events)
            await asyncio.sleep(0.1)
            seen.update(built=len(generations.built), delays=list(generations.delays),
                        still_running=stage.loop.is_running(),
                        said=[(record.levelno, record.getMessage())
                              for record in self._said_about_the_runtime(caplog)])

        with caplog.at_level(logging.INFO):
            ended = _strategy_service(stage, a_while_later)
        said = seen.pop('said')
        assert seen == {'built': 1, 'delays': [], 'still_running': True}
        assert len(said) == 1, said                                # one line, while the service is still up
        level, message = said[0]
        assert level == logging.ERROR, message
        assert message.startswith(f'strategy_runtime ended without an error ({how})')
        for stated in ('no stop of the service was requested', 'runs NO strategies', 'no signals',
                       'no strategy exits', 'no time exits', 'broker-side stops remain',
                       'Restart strategy_service'):
            assert stated in message, stated
        # The stop that ends the test adds nothing, and the old words are gone.
        assert len(self._said_about_the_runtime(caplog)) == 1
        assert 'completed normally' not in caplog.text
        assert 'strategy_runtime crashed' not in caplog.text
        assert ended.code == 0

    def test_the_line_is_not_said_of_a_generation_that_is_running(self, stage, caplog):
        """The control: a runtime that is up says nothing at ERROR, and the stop that ends it
        does not either."""
        generations = Generations(stage, 'park')

        async def a_while_later():
            await stage.wait_until(lambda: '1: run' in generations.events)
            await asyncio.sleep(0.1)

        with caplog.at_level(logging.INFO):
            ended = _strategy_service(stage, a_while_later)
        assert ended.code == 0 and generations.of(1)[-1] == 'cancelled'
        assert self._said_about_the_runtime(caplog) == []
        assert [record for record in caplog.records if record.levelno >= logging.ERROR] == []

    def test_a_generation_that_dies_while_the_service_is_stopping_is_not_reported_as_one_that_ended(
            self, stage, caplog):
        """After a requested stop the service writes no line about its runtime at all, whatever
        the generation ended with - here an exception raised under the stop's cancellation."""
        generations = Generations(stage, 'crash on stop')

        async def interrupt():
            await stage.wait_until(lambda: '1: run' in generations.events)

        with caplog.at_level(logging.INFO):
            ended = _strategy_service(stage, interrupt)
        assert ended.code == 0 and generations.of(1)[-1] == 'cancelled'
        assert self._said_about_the_runtime(caplog) == []

    def test_a_crash_is_still_reported_as_a_crash_and_restarted(self, stage, caplog):
        """Only an ending that is NOT counted as a crash gets the new line: a crash keeps its
        own words, its count and its restart."""
        generations = Generations(stage, 'crash', 'park')

        async def until_the_second_runs():
            await stage.wait_until(lambda: '2: run' in generations.events)

        with caplog.at_level(logging.INFO):
            ended = _strategy_service(stage, until_the_second_runs)
        assert ended.code == 0 and generations.delays == [5] and len(generations.built) == 2
        assert [record.getMessage() for record in self._said_about_the_runtime(caplog)] == [
            'strategy_runtime crashed (attempt 1/5): generation 1 crashed',
            'restarting strategy_runtime in 5s']


class TestAStopThatComesBetweenAnAnswerAndItsRestart:
    """Between a crash and the restart the service waits: five seconds per crash. The restart is
    a TIMER of the loop, not a task. A stop cancels the tasks that are pending and keeps the loop
    running until they have finished (up to thirty seconds). Until BUG-142 was fixed it did not
    cancel the timer, and ``_start_runtime`` did not look at whether the service was stopping:
    a restart that came due during the stop built a generation that the stop never reached - its
    run() was not cancelled, so nothing of its own shutdown happened before the process was gone.
    Now the stop withdraws the restart it finds waiting, ``_start_runtime`` builds nothing once
    a stop was requested, and the log says that the restart it had announced was dropped.

    Here the stop is sent a chosen number of TURNS of the loop after a crash was answered with a
    restart, each time ahead of whatever else that turn holds (the timer fires at once, as
    everywhere in this file). One turn after the answer the restart has not come due: it would
    while the service is stopping. In production that needs the loop to be kept running for what
    is left of the restart's wait - a task that takes that long over its cancellation (the last
    test of the class has one); no such task of strategy_service is known. Found 2026-12-11 while
    making the delegation test below wait for an event: the same gap decided, by the timing of a
    5 ms poll, whether its replacement generation was built.
    """

    DROPPED = 'strategy_runtime restart dropped: the service is stopping'

    def _stop_so_many_turns_after_a_crash_was_answered_with_a_restart(self, stage, turns: int, and_then=None):
        """``and_then(restart)``, when given, is called in the turn of the stop, directly after
        it, with the callback the service armed its restart with."""
        generations = Generations(stage, 'crash', 'park')
        fire_at_once, seen = stage.on_timer, {}

        def in_turns(count, act):
            """Call ``act`` ``count`` turns from now, first among what is queued meanwhile."""
            stage.loop.call_soon(act if count == 1 else lambda: in_turns(count - 1, act))

        def timer(delay, callback):
            if getattr(callback, '__name__', '') == '_start_runtime' and not seen:
                # The service is asking its loop for the restart: this is the turn of the answer.
                seen['built in the turn of the answer'] = len(generations.built)

                def stop():
                    stage.deliver(signal.SIGTERM)
                    if and_then is not None:
                        and_then(callback)

                in_turns(turns, stop)
            return fire_at_once(delay, callback)

        stage.on_timer = timer

        async def until_it_is_stopped():
            # Bounded: a service that never asks for the restart is not stopped by this test.
            await stage.wait_until(lambda: False)

        ended = _strategy_service(stage, until_it_is_stopped)
        assert seen == {'built in the turn of the answer': 1} and generations.delays == [5]
        assert ended.code == 0 and stage.loop.is_running() is False
        return generations

    def test_three_turns_after_the_answer_the_replacement_is_built(self, stage):
        generations = self._stop_so_many_turns_after_a_crash_was_answered_with_a_restart(
            stage, A_RESTART_IS_BUILT_WITHIN_TURNS)
        assert len(generations.built) == 2 and generations.of(2)[0] == 'built'

    def test_a_stop_one_turn_sooner_cancels_the_restart_before_anything_is_built(self, stage):
        """Why three, and why a script may not stop the service on the answer alone: two turns
        after it the restart's task exists and has not run. A stop cancels it there, and the
        generation it was to build never is."""
        generations = self._stop_so_many_turns_after_a_crash_was_answered_with_a_restart(
            stage, A_RESTART_IS_BUILT_WITHIN_TURNS - 1)
        assert len(generations.built) == 1 and generations.of(2) == []

    def test_a_restart_that_is_waiting_when_the_stop_arrives_is_withdrawn_and_the_log_says_so(self, stage, caplog):
        """BUG-142 (this test was the 'today' pin of the defect: two generations built, the
        second never cancelled). One turn after the answer the restart has not come due and the
        generation that crashed is the only one there has been. The stop withdraws the timer -
        it never fires - and the log, which had said 'restarting strategy_runtime in 5s', says
        once that the restart was dropped."""
        timers = _restart_timers(stage)
        with caplog.at_level(logging.INFO):
            generations = self._stop_so_many_turns_after_a_crash_was_answered_with_a_restart(stage, 1)
        (timer,) = timers
        assert timer.cancelled()
        assert len(generations.built) == 1 and generations.of(2) == []
        said = [record.getMessage() for record in caplog.records if 'restart' in record.getMessage()]
        assert said == ['restarting strategy_runtime in 5s', self.DROPPED]

    def test_once_a_stop_was_requested_no_new_generation_is_built(self, stage):
        generations = self._stop_so_many_turns_after_a_crash_was_answered_with_a_restart(stage, 1)
        assert len(generations.built) == 1, generations.events

    def test_a_restart_that_is_run_after_the_stop_all_the_same_builds_nothing(self, stage, caplog):
        """The second half of the rule, held without the first: ``_start_runtime`` itself looks
        at whether the service is stopping. Here it is called directly, in the turn of the stop
        and after it - as a restart would be whose timer the stop could not withdraw. Built
        there, a generation's task is in no list the stop cancelled."""
        with caplog.at_level(logging.INFO):
            generations = self._stop_so_many_turns_after_a_crash_was_answered_with_a_restart(
                stage, 1, and_then=lambda restart: restart())
        assert len(generations.built) == 1 and generations.of(2) == [], generations.events
        assert [record.getMessage() for record in caplog.records].count(self.DROPPED) == 2   # the stop, then the call

    def test_a_stop_after_the_restart_came_due_drops_nothing(self, stage, caplog):
        """Only a restart that is still WAITING is dropped. Three turns after the answer it has
        come due and the replacement is built, as before; its timer was not withdrawn, and
        nothing is said about a restart that was dropped."""
        timers = _restart_timers(stage)
        with caplog.at_level(logging.INFO):
            generations = self._stop_so_many_turns_after_a_crash_was_answered_with_a_restart(
                stage, A_RESTART_IS_BUILT_WITHIN_TURNS)
        (timer,) = timers
        assert not timer.cancelled()
        assert len(generations.built) == 2 and generations.of(2)[0] == 'built'
        assert self.DROPPED not in caplog.text

    def test_a_restart_that_would_come_due_while_the_stop_waits_for_a_slow_task_is_not_built(self, stage, caplog):
        """The shape the defect needs in production, with a clock: the restart's wait is real
        (0.3 s here for the service's 5 s), the stop arrives in the turn after it was armed, and
        a task that takes twice that long over its cancellation keeps the loop running past the
        moment the restart was due."""
        generations, seen = Generations(stage, 'crash', 'park'), {}

        def timer(delay, callback):
            if getattr(callback, '__name__', '') == '_start_runtime':
                generations.delays.append(delay)
                seen['armed'] = stage.loop.time()
                stage.loop.call_soon(stage.deliver, signal.SIGTERM)
                return 0.3
            return delay

        stage.on_timer = timer

        async def slow_to_stop():
            try:
                await stage.wait_until(lambda: False)        # bounded: only a wrong outcome waits it out
            except asyncio.CancelledError:
                await asyncio.sleep(0.6)
                seen['stopped'] = stage.loop.time()
                raise

        with caplog.at_level(logging.INFO):
            ended = _strategy_service(stage, slow_to_stop)
        assert generations.delays == [5]
        assert seen['stopped'] - seen['armed'] > 0.3, 'the loop was not kept running past the restart'
        assert len(generations.built) == 1 and generations.of(2) == [], generations.events
        assert [record.getMessage() for record in caplog.records].count(self.DROPPED) == 1
        assert ended.code == 0 and stage.loop.is_running() is False


# --------------------------------------------------------------------------------------------
# The stop budgets, read from their four sources
# --------------------------------------------------------------------------------------------

def _function(path: pathlib.Path, *names: str) -> ast.AST:
    node: ast.AST = ast.parse(path.read_text())
    for name in names:
        (node,) = [child for child in ast.walk(node)
                   if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) and child.name == name]
    return node


def _wait_timeouts(function: ast.AST) -> list:
    """The ``timeout=`` of every ``asyncio.wait(...)`` in a function, in source order."""
    waits = [call for call in ast.walk(function) if isinstance(call, ast.Call)
             and isinstance(call.func, ast.Attribute) and call.func.attr == 'wait'
             and isinstance(call.func.value, ast.Name) and call.func.value.id == 'asyncio']
    waits.sort(key=lambda call: call.lineno)
    return [ast.literal_eval(keyword.value) for call in waits for keyword in call.keywords if keyword.arg == 'timeout']


TRACKER = 'order tracker: flush, then two worker joins'
TRADER_SERVICE = 'trader_service: pending tasks, then cancelled tasks (after trader.shutdown returned)'
STRATEGY_SERVICE = 'strategy_service: cancelled tasks'
LAUNCHER = 'launcher: polls before SIGKILL'


def stop_budgets() -> dict:
    """Seconds, from the four places that each decide one of them."""
    close = inspect.signature(OrderLifecycleTracker.close).parameters['timeout'].default
    close_source = inspect.getsource(OrderLifecycleTracker.close)
    # close(): one flush and two worker joins, each given the same timeout.
    tracker_waits = close_source.count('self.flush(timeout)') + close_source.count('.join(timeout)')
    trader_waits = _wait_timeouts(_function(ROOT / 'trader/trader_service.py', 'main', 'graceful_shutdown'))
    strategy_waits = _wait_timeouts(_function(ROOT / 'trader/strategy_service.py', 'main', 'stop_loop'))
    cleanup = re.search(r'^cleanup\(\) \{$.*?^\}$', (ROOT / 'scripts' / 'start_services.sh').read_text(), re.S | re.M).group(0)
    (polls,) = re.findall(r'while \[ \$WAIT -lt (\d+) \]; do', cleanup)
    (poll_seconds,) = re.findall(r'^\s*sleep (\d+)$', cleanup, re.M)
    return {TRACKER: [close] * tracker_waits, TRADER_SERVICE: trader_waits, STRATEGY_SERVICE: strategy_waits,
            LAUNCHER: int(polls) * int(poll_seconds)}


class TestTheStopBudgets:
    def test_today_the_four_budgets_are_these(self):
        """A named pin, so that changing any of them is a decision somebody made."""
        assert stop_budgets() == {TRACKER: [5.0, 5.0, 5.0], TRADER_SERVICE: [5, 2], STRATEGY_SERVICE: [30],
                                  LAUNCHER: 10}

    def test_shutdown_closes_the_tracker_with_its_own_default_budget(self):
        shutdown = _function(ROOT / 'trader/trading/trading_runtime.py', 'Trader', 'shutdown')
        closes = [call for call in ast.walk(shutdown) if isinstance(call, ast.Call)
                  and any(isinstance(argument, ast.Attribute) and argument.attr == 'close'
                          and isinstance(argument.value, ast.Attribute) and argument.value.attr == 'order_tracker'
                          for argument in call.args)]
        (close,) = closes
        assert len(close.args) == 1 and close.keywords == []       # asyncio.to_thread(self.order_tracker.close)

    @pytest.mark.xfail(strict=True, reason=(
        'decision needed: 21 (the stop budgets disagree: the launcher sends SIGKILL after 10 s, the order '
        'tracker alone may flush for 15 s inside trader.shutdown, and strategy_service waits 30 s for its tasks)'))
    def test_no_supervisor_kills_a_service_before_its_own_flush_budget_has_elapsed(self):
        budgets = stop_budgets()
        trader = sum(budgets[TRACKER]) + sum(budgets[TRADER_SERVICE])
        strategy = sum(budgets[STRATEGY_SERVICE])
        assert budgets[LAUNCHER] >= trader and budgets[LAUNCHER] >= strategy, (budgets[LAUNCHER], trader, strategy)


# --------------------------------------------------------------------------------------------
# The restart decision is the pure policy's (added with trader/trading/supervision_policy.py)
# --------------------------------------------------------------------------------------------

class TestTheServiceAsksThePolicyAndDoesWhatItSays:
    """``strategy_service.main`` no longer decides: it tells
    ``supervision_policy.restart_decision`` how the runtime task ended and acts on the answer.
    The policy itself is specified in tests/invariants/test_supervision_policy.py; these tests
    are about the delegation - what the service tells it, and that the answer is obeyed."""

    def _recorded(self, stage):
        from trader.trading import supervision_policy
        asked = []

        def decide(**facts):
            answer = supervision_policy.restart_decision(**facts)
            asked.append((facts, answer))
            return answer

        stage.monkeypatch.setattr(strategy_service, 'restart_decision', decide)
        return asked

    def test_every_ending_is_put_to_the_policy_with_the_services_own_figures(self, stage):
        asked = self._recorded(stage)
        generations = Generations(stage, 'crash', 'crash', 'park')

        async def until_the_third_runs():
            await stage.wait_until(lambda: '3: run' in generations.events)

        assert _strategy_service(stage, until_the_third_runs).code == 0
        facts = [question for question, _answer in asked]
        assert [(f['stopping'], f['cancelled'], f['crashed'], f['restart_count']) for f in facts] == [
            (False, False, True, 0),         # generation 1 crashed
            (False, False, True, 1),         # generation 2 crashed
            (True, True, False, 2),          # generation 3 was cancelled by the stop
        ]
        assert {(f['max_restarts'], f['delay_base'], f['delay_cap']) for f in facts} == {
            (strategy_service.MAX_RUNTIME_RESTARTS, strategy_service.RESTART_DELAY_BASE,
             strategy_service.RESTART_DELAY_CAP)} == {(5, 5, 60)}
        assert generations.delays == [answer.delay for _question, answer in asked[:2]] == [5, 10]

    @pytest.mark.parametrize('ending, stopping, cancelled, crashed', [
        ('return', False, False, False),
        ('cancelled', False, True, False),
        ('crash', False, False, True),
    ])
    def test_how_the_task_ended_is_what_the_policy_is_told(self, stage, ending, stopping, cancelled, crashed):
        asked = self._recorded(stage)
        generations = Generations(stage, ending, 'park')

        async def once_the_answer_was_acted_on():
            """Not "once the policy was asked": the last assertion is about what the service
            DID with the answer, and a stop that comes between the answer and its effect undoes
            it. (Until 2026-12-11 the script stopped the service as soon as the policy had been
            asked; with the generation's off-loop connect returning late - a loaded machine -
            its 5 ms poll could fall in that gap, and 'crash' failed with one generation built.)
            So: the event itself where there is one - the replacement is built - and then, for
            every ending, the turns a restart needs to show: where none should be made, that is
            what gives a wrong one the time to be seen."""
            await stage.wait_until(lambda: len(asked) >= 1 and len(generations.built) >= (2 if crashed else 1))
            await _turns(A_RESTART_IS_BUILT_WITHIN_TURNS)

        assert _strategy_service(stage, once_the_answer_was_acted_on).code == 0
        first = asked[0][0]
        assert (first['stopping'], first['cancelled'], first['crashed']) == (stopping, cancelled, crashed)
        assert len(generations.built) == (2 if crashed else 1)

    def test_the_service_obeys_an_answer_it_would_not_have_given_itself(self, stage):
        """A scripted policy: restart the first crash after 42 s, restart the second after 7 s
        although the count says nine, give up on the third. The service does exactly that."""
        from trader.trading.supervision_policy import EXIT, RESTART, Supervision
        answers = [Supervision(RESTART, 1, 42), Supervision(RESTART, 9, 7), Supervision(EXIT, 10, 0)]
        asked = []

        def scripted(**facts):
            asked.append(facts['restart_count'])
            return answers[len(asked) - 1]

        stage.monkeypatch.setattr(strategy_service, 'restart_decision', scripted)
        generations = Generations(stage, 'crash')
        seen = {}

        async def until_it_gives_up():
            try:
                await stage.wait_until(lambda: len(generations.built) > 6)
            except asyncio.CancelledError:
                seen['stopped by itself'] = True
                raise

        ended = _strategy_service(stage, until_it_gives_up)
        assert ended.code == 0 and seen == {'stopped by itself': True}
        assert generations.delays == [42, 7] and len(generations.built) == 3
        assert asked == [0, 1, 9]                     # the count it is given back is the one it carries
