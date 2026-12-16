"""Exits an agent asks a helper for, in the states C65 makes possible: what
reaches trader_service is what reached it before. (C65, BUG-352)

The change is on the helper's side of the command it starts, and in two helpers
only: `universe_delete` and `close_all_positions` run their command in a worker
thread instead of inside the coroutine (tests/test_helper_off_the_event_loop.py).
One of the two is an exit - the liquidation. Nothing may change in what it
sends, or in when it starts.

So every exit of tests/test_helper_exits_at_the_order_entry.py - a plain close,
a partial close at a limit, the cover of a short, a sell that crosses the
position, the close command, an option sold to close, the liquidation typed and
the liquidation helper, a cancel, a cancel of everything - is sent here through
the same real stack (the real helper, the real CLI run in process on the argv
and stdin the helper gave it, the real ``MMR`` SDK, a recording trader_service)
in the states this change is about:

* ``beside another coroutine``: a second coroutine of the agent's loop runs for
  as long as the exit does. Before the change it ran only before and after the
  two helpers' commands; now it runs during them;

and the liquidation helper, the exit the change touches, in two more:

* ``every launch slot is taken``: sixteen other commands of the agent are in
  flight. The liquidation never took a slot and takes none now;
* ``its caller stops waiting``: the caller gives up on the helper while the
  command runs, which no caller could do while the loop stood still. The
  command runs to its end.

The liquidation helper's command asks for a confirmation the CLI does not read
from a pipe (BUG-65, the owner's), so through the real stack it sends one read
and no order, on either tree. To compare a liquidation that DOES send its
orders through the changed lines, the same helper is also run with a command
that reads the answer the helper gives it (standard input as a terminal): the
cancel of everything and the three closes of the typed liquidation.

What is held is the table of that file, written on the tree before U25 and
unchanged by this unit: every request trader_service received, in order, with
every argument, and the command line and stdin the helper gave its command.
This file passes unchanged on the tree before the change (c1be5015): nothing in
it is about how the helper waits. A row that moves is an exit that changed.
"""
from __future__ import annotations

import asyncio
import threading
import time

import pytest

import test_helper_exits_at_the_order_entry as order_entry
from agent_surface_harness import (AccountRpc, InProcessMmr, load_helpers,  # noqa: F401 (fixtures)
                                   no_role_from_the_shell, nothing_leaves_the_process, sdk_over)

HELPER, TYPED = 'the liquidation helper', 'the liquidation, typed with its consent'
ANSWER_TAKEN = 'the liquidation helper, its answer taken'

# name -> (the helper call, is the command's standard input a terminal)
EXITS = {**{name: (call, False) for name, call in order_entry.EXITS.items()},
         ANSWER_TAKEN: (order_entry.EXITS[HELPER], True)}
AT_THE_ORDER_ENTRY = {**order_entry.AT_THE_ORDER_ENTRY, ANSWER_TAKEN: order_entry.AT_THE_ORDER_ENTRY[TYPED]}
STARTED = {**order_entry.STARTED, ANSWER_TAKEN: order_entry.STARTED[HELPER]}
THROUGH_THE_CHANGED_LINES = (HELPER, ANSWER_TAKEN)


class _Command:
    """The command, run in process - and known to have ended, in whichever
    thread it ran."""

    def __init__(self, sdk, tty: bool, starts_after: float = 0.0):
        self.run, self.starts_after = InProcessMmr(sdk, tty=tty), starts_after
        self.ended = threading.Event()

    def __call__(self, run):
        try:
            time.sleep(self.starts_after)
            return self.run(run)
        finally:
            self.ended.set()


async def _beside_another_coroutine(module, exit_):
    over = asyncio.Event()

    async def the_agents_monitor():
        while not over.is_set():
            await asyncio.sleep(0.001)

    monitor = asyncio.ensure_future(the_agents_monitor())
    try:
        await exit_
    finally:
        over.set()
        await monitor


async def _every_launch_slot_is_taken(module, exit_):
    while not module._CLI_SLOTS.locked():
        await module._CLI_SLOTS.acquire()
    await asyncio.wait_for(exit_, timeout=60)


async def _its_caller_stops_waiting(module, exit_):
    try:
        await asyncio.wait_for(exit_, timeout=0.02)
    except asyncio.TimeoutError:
        pass


# state -> (the driver, seconds the command takes before it does anything)
STATES = {
    'beside another coroutine': (_beside_another_coroutine, 0.0),
    'every launch slot is taken': (_every_launch_slot_is_taken, 0.0),
    'its caller stops waiting': (_its_caller_stops_waiting, 0.2),
}
CASES = ([(name, 'beside another coroutine') for name in EXITS]
         + [(name, state) for name in THROUGH_THE_CHANGED_LINES
            for state in ('every launch slot is taken', 'its caller stops waiting')])


def _sent(name: str, state: str):
    """(every request trader_service received, the commands the helper started)."""
    call, tty = EXITS[name]
    drive, starts_after = STATES[state]
    rpc = AccountRpc(order_entry.BOOK, get_trades=lambda: {}, get_fx_rates=lambda: {'USD': 1.0, 'AUD': 0.66},
                     cancel_order=lambda order_id: None)
    sdk = sdk_over(rpc)
    sdk._resolve_contract, sdk._resolve_option_contract = order_entry._resolver()
    command = _Command(sdk, tty, starts_after)
    module, fake = load_helpers(respond=command)
    asyncio.run(drive(module, call(module.MMRHelpers)))
    assert command.ended.wait(60), 'the command the helper started did not run to its end'
    requests = [(call.name, call.args,
                 tuple(sorted((key, order_entry._plain(value)) for key, value in call.kwargs.items())),
                 tuple(sorted((key, value) for key, value in call.options.items() if key != 'return_type')))
                for call in rpc.calls]
    return requests, [(run.cli_argv, run.input) for run in fake.runs]


def test_every_exit_is_sent_and_the_liquidation_helper_in_every_state():
    assert len(order_entry.EXITS) >= 5 and set(AT_THE_ORDER_ENTRY) == set(EXITS) == set(STARTED)
    assert {state for name, state in CASES if name in THROUGH_THE_CHANGED_LINES} == set(STATES)


@pytest.mark.parametrize('name,state', CASES)
def test_what_reaches_trader_service_is_what_reached_it_before_the_change(name, state):
    """Every request, in order, with every argument and the options it was made
    with."""
    requests, _ = _sent(name, state)
    assert requests == AT_THE_ORDER_ENTRY[name]


@pytest.mark.parametrize('name,state', CASES)
def test_the_helper_starts_the_one_command_it_always_started(name, state):
    """One command per call - the argv and the stdin it had."""
    _, started = _sent(name, state)
    assert started == [STARTED[name]]


def test_the_table_has_a_whole_liquidation_through_the_changed_lines():
    """The control: the comparison of the changed helper is not between two lists
    with no order in them. With its answer taken the helper's command cancels
    everything and then closes the long, the fractional long and the short."""
    sent = [(request[0], dict(request[2])) for request in AT_THE_ORDER_ENTRY[ANSWER_TAKEN]]
    names = [name for name, _ in sent]
    assert names.index('cancel_all') < names.index('place_order_simple')
    assert [(order['action'], order['quantity']) for name, order in sent if name == 'place_order_simple'] == [
        ('SELL', 100.0), ('SELL', 7.5), ('BUY', 34.0)]
    assert [name for name, _ in [(request[0], None) for request in AT_THE_ORDER_ENTRY[HELPER]]] == [
        'get_portfolio_summary']
