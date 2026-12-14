"""The two helpers that start their command themselves run it off the agent's
event loop. (C65, BUG-352)

Every helper hands its command to a worker thread - `_run_cli` and its two
siblings - but two: `MMRHelpers.universe_delete` and
`MMRHelpers.close_all_positions` build the command line themselves (they answer
the command's confirmation on its standard input) and, until 2026-12-15, called
the blocking ``subprocess.run`` inside the ``async def``. The agent's whole
event loop then stood still until the command ended: up to 15 seconds for a
universe delete and up to 120 for the liquidation. A monitor the agent had
running, a second call, a timer - all waited.

Both now run their command in a worker thread:

* `universe_delete` by the hand-off every other helper uses: one of the launch
  slots, then the loop's pool of threads;
* `close_all_positions` in a thread of its own, started at once. It is the one
  helper here that is an exit, and until this change it started its command the
  moment it was called, whatever else the agent had in flight. Behind the
  launch slots it would wait for one of sixteen running commands to end - a
  batch of backtests takes minutes - so it takes no slot and no place in a
  shared pool.

Held here: another coroutine of the same loop makes progress while either
command runs (the pins: they fail on the tree before the change); what each
command is handed - command line, stdin, budget, working directory,
environment - and what the helper answers are what they were; the liquidation
starts with every launch slot taken, as it always did, and the universe delete
then waits like every other helper's command; and a liquidation whose caller
stops waiting - which no caller could do while the loop stood still - is
neither ended nor started a second time.

The helpers are real; their subprocess layer is a recorder whose child "runs"
for as long as a test says.
"""
from __future__ import annotations

import asyncio
import subprocess
import threading

import pytest

from agent_surface_harness import (load_helpers, no_role_from_the_shell,  # noqa: F401 (fixtures)
                                   nothing_leaves_the_process)

# The two helpers of this change: name -> (the call, the command line, the budget).
THE_TWO = {
    'universe_delete': (lambda h: h.universe_delete('old_watchlist'), ['universe', 'delete', 'old_watchlist'], 15),
    'close_all_positions': (lambda h: h.close_all_positions(), ['close-all-positions'], 120),
}
# Helpers that always went through a worker thread: the control.
ALREADY_OFF_THE_LOOP = {
    'cancel_all': lambda h: h.cancel_all(),
    'resize_positions': lambda h: h.resize_positions(max_bound=400000.0),
    'universe_create': lambda h: h.universe_create('new_watchlist'),
}

# How long a child waits for the rest of the loop before it gives up on it. Only
# a tree that blocks the loop ever waits this long.
PATIENCE_S = 2.0


class SlowChild:
    """A ``respond`` for the fake subprocess layer: the command "runs" until the
    loop's other coroutine has made progress - or until patience runs out, which
    is what happens when the loop stands still for as long as the command runs."""

    def __init__(self, stdout: str = 'done\n', stderr: str = ''):
        self.progress = threading.Event()
        self.saw_progress: list = []
        self.threads: list = []
        self.stdout, self.stderr = stdout, stderr

    def __call__(self, run):
        self.threads.append(threading.get_ident())
        self.saw_progress.append(self.progress.wait(PATIENCE_S))
        return subprocess.CompletedProcess(run.argv, 0, stdout=self.stdout, stderr=self.stderr)


async def _beside_another_coroutine(call, child: SlowChild):
    """Await the helper; a second coroutine of the same loop is due to run
    meanwhile, and tells the child when it has."""
    async def the_agents_other_work():
        await asyncio.sleep(0)
        child.progress.set()

    other = asyncio.ensure_future(the_agents_other_work())
    answer = await call
    await other
    return answer


# --------------------------------------------------------------------------- the pins

@pytest.mark.parametrize('name', THE_TWO)
def test_another_coroutine_makes_progress_while_the_command_runs(name):
    """BUG-352. While the helper waits on a slow child, another coroutine of the
    same loop runs. Before the change the child found the loop standing still for
    as long as it ran."""
    call, _, _ = THE_TWO[name]
    child = SlowChild()
    module, fake = load_helpers(respond=child)
    asyncio.run(_beside_another_coroutine(call(module.MMRHelpers), child))
    assert child.saw_progress == [True], 'the event loop stood still until the command ended'
    assert len(fake.runs) == 1


@pytest.mark.parametrize('name', THE_TWO)
def test_the_command_runs_in_a_worker_thread(name):
    """The same statement, by where the command is started: not the thread the
    event loop runs in."""
    call, _, _ = THE_TWO[name]
    child = SlowChild()
    child.progress.set()
    module, _ = load_helpers(respond=child)
    asyncio.run(call(module.MMRHelpers))
    assert child.threads and child.threads != [threading.get_ident()]


@pytest.mark.parametrize('name', ALREADY_OFF_THE_LOOP)
def test_the_control_a_helper_that_always_handed_its_command_over(name):
    """The pin measures the loop and not the fake: a helper that went through
    `_run_cli` passes it on the tree before the change as well."""
    child = SlowChild()
    module, _ = load_helpers(respond=child)
    asyncio.run(_beside_another_coroutine(ALREADY_OFF_THE_LOOP[name](module.MMRHelpers), child))
    assert child.saw_progress == [True]


# --------------------------------------------------------------------------- what is sent, and answered

@pytest.mark.parametrize('name', THE_TWO)
def test_the_command_is_handed_exactly_what_it_was_handed_before(name):
    """Unchanged arguments: the command line, the answer on stdin, the budget, the
    working directory, the captured streams and the environment of the call -
    every keyword `subprocess.run` was given before the change, and no other."""
    call, argv, budget = THE_TWO[name]
    module, fake = load_helpers()
    asyncio.run(call(module.MMRHelpers))
    (run,) = fake.runs
    assert run.cli_argv == argv
    assert run.argv == module._py_prefix() + ['python', '-m', 'trader.mmr_cli'] + argv
    assert run.kwargs == {'input': 'y\n', 'capture_output': True, 'text': True, 'cwd': module._STARTED_IN,
                          'timeout': budget, 'env': module._child_env()}


@pytest.mark.parametrize('name', THE_TWO)
def test_the_answer_is_the_commands_output_as_before(name):
    """Unchanged output: both streams, stdout first, stripped, colour codes gone."""
    call, _, _ = THE_TWO[name]
    child = SlowChild(stdout='\x1b[32mDeleted\x1b[0m old_watchlist\n', stderr='  a warning\n\n')
    child.progress.set()
    module, _ = load_helpers(respond=child)
    assert asyncio.run(call(module.MMRHelpers)) == 'Deleted old_watchlist\n  a warning'


@pytest.mark.parametrize('name', THE_TWO)
def test_an_exception_of_the_command_still_reaches_the_caller(name):
    """What `subprocess.run` raises besides the budget expiry (no `uv`, no
    `docker`: FileNotFoundError) came out of the helper before, and does now -
    out of the worker thread."""
    call, _, _ = THE_TWO[name]

    def no_such_program(run):
        raise FileNotFoundError(2, 'No such file or directory', run.argv[0])

    module, fake = load_helpers(respond=no_such_program)
    with pytest.raises(FileNotFoundError):
        asyncio.run(call(module.MMRHelpers))
    assert len(fake.runs) == 1


# --------------------------------------------------------------------------- the launch slots

async def _take_every_slot(module) -> int:
    taken = 0
    while not module._CLI_SLOTS.locked():
        await module._CLI_SLOTS.acquire()
        taken += 1
    return taken


def test_the_liquidation_starts_with_every_launch_slot_taken():
    """An exit does not wait behind the agent's other commands. Before the change
    the liquidation was started the moment the helper was called (on the loop);
    it still is, with sixteen commands in flight: it takes no launch slot."""
    child = SlowChild()
    child.progress.set()
    module, fake = load_helpers(respond=child)

    async def with_every_slot_taken():
        assert await _take_every_slot(module) == 16
        return await asyncio.wait_for(module.MMRHelpers.close_all_positions(), timeout=PATIENCE_S)

    assert asyncio.run(with_every_slot_taken()) == 'done'
    assert [run.cli_argv for run in fake.runs] == [['close-all-positions']]


def test_the_universe_delete_takes_a_launch_slot_like_every_other_helper():
    """The other half goes through the shared hand-off, cap included: with every
    slot taken its command is not started, and it is once a slot is free."""
    child = SlowChild()
    child.progress.set()
    module, fake = load_helpers(respond=child)

    async def with_every_slot_taken():
        await _take_every_slot(module)
        deleting = asyncio.ensure_future(module.MMRHelpers.universe_delete('old_watchlist'))
        await asyncio.sleep(0.2)
        started_meanwhile = len(fake.runs)
        module._CLI_SLOTS.release()
        return started_meanwhile, await asyncio.wait_for(deleting, timeout=PATIENCE_S)

    assert asyncio.run(with_every_slot_taken()) == (0, 'done')
    assert [run.cli_argv for run in fake.runs] == [['universe', 'delete', 'old_watchlist']]


# --------------------------------------------------------------------------- a caller that stops waiting

class _HeldUntilReleased:
    """The child runs until the test lets it end."""

    def __init__(self):
        self.started, self.release, self.ended = threading.Event(), threading.Event(), threading.Event()

    def __call__(self, run):
        self.started.set()
        self.release.wait(10.0)
        self.ended.set()
        return subprocess.CompletedProcess(run.argv, 0, stdout='closed 3 positions\n', stderr='')


@pytest.mark.parametrize('name', THE_TWO)
def test_a_caller_that_stops_waiting_does_not_end_the_command_or_start_it_again(name):
    """With the loop free, a caller can give up on the helper before its command
    ends (`asyncio.wait_for`), which it could not while the loop stood still. The
    command is then neither killed nor started a second time: it runs to its end
    in its thread, as it would have. (For the liquidation: an exit that has begun
    is not cut off by its caller's patience.)"""
    call, argv, _ = THE_TWO[name]
    child = _HeldUntilReleased()
    module, fake = load_helpers(respond=child)

    async def gives_up():
        waiting = asyncio.ensure_future(call(module.MMRHelpers))
        while not child.started.is_set():
            await asyncio.sleep(0.005)
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(waiting, timeout=0.05)
        still_running = not child.ended.is_set()
        child.release.set()
        return still_running

    assert asyncio.run(gives_up()) is True
    assert child.ended.wait(10.0), 'the command was not left to run to its end'
    assert [run.cli_argv for run in fake.runs] == [argv]
