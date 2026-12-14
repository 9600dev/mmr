"""An exit written after a pass of the loop's hook reaches the broker as written
when a CYCLE is due - in every state of the position monitor. (C67, BUG-341)

The trading loop sends no order: its hook injects text. But a helpers block can
call the hook and then send an order, and whatever leaves the hook as an
exception ends the block - the order written after it is then not sent
(tests/test_loop_engine_exits.py, part 4, is about exactly that).

The repair of BUG-341 put something new into a pass of the hook with a cycle
due: the cycle makes the position check itself, at its start. Before it, such a
pass asked for no quote and could not fail on one; now it starts the quote
command, and the check runs in whatever state the monitor is in - the quote
helper timing out, its command printing no JSON, a record that cannot be
evaluated, the check itself raising.

So: six exits - a plain close, a partial close, an exit beside a working stop,
the reduction half of a sell that crosses zero, `close` by name, the cover of a
short - each written after a hook pass with a cycle due, in one block, in each
of the twelve states of tests/test_loop_engine_exits.py. Through the real
helper, CLI, SDK, RPC handler and Trader, as there. (A strategy's own close is
not among them and cannot be: it is the executor's, in another process, and no
block can write it after a call of this hook.)

What reaches the broker is compared with the tree before the repair by running
the first test of this file there: it states the orders, the cancels, the order
entry calls and the commands exactly, and holds on both trees. The second test
is the repair itself (it fails before it): in these very passes the check was
made, and what it found was put after the cycle's prompt.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from agent_surface_harness import (STATE_CHANGING_COMMANDS, no_role_from_the_shell,  # noqa: F401 (fixtures)
                                   nothing_leaves_the_process)
from non_stock_harness import retire_traders  # noqa: F401  (autouse: stops every Trader a test built)
from test_loop_engine_exits import EXITS, QUOTE_COMMANDS, STATES, Session

THE_EXITS = [
    'a plain close',
    'a partial close',
    'an exit beside a working stop',
    'the reduction half of a sell that crosses zero, its opening half refused',
    'close by name',
    'a cover of a short',
]


def a_cycle_pass_then_the_exit(tmp_path, exit_name: str, state_name: str) -> dict:
    """One block: the hook, called with a cycle due, and then the exit. Everything
    that could be observed, as plain data."""
    make, held, ask, _, _, _, options = EXITS[exit_name]
    contract = make()
    session = Session(tmp_path, contract, held, approval_required=options.get('approval_required', False))
    if 'before' in options:
        options['before'](session)
    STATES[state_name][0](session)
    session.loop._state['last_cycle_time'] = 0                      # a cycle is due on the next pass
    injected = []

    async def block():
        result = await session.loop._loop_hook(SimpleNamespace(messages=[]))
        injected.extend(result.inject or [])
        await ask(session.module.MMRHelpers, contract)

    try:
        asyncio.run(block())
    except Exception as error:
        ended = f'{type(error).__name__}: {error}'
    else:
        ended = None
    return {
        'the block ended': ended,
        'tracked': session.track_outcomes,
        'injected': injected,
        'cycle': session.loop._state['cycle'],
        'at the broker': session.at_the_broker(),
        'cancelled at the broker': session.cancelled_at_the_broker(),
        'commands': session.commands(),
        'order entry calls': session.rpc.more_than_reads,
        'anything tracked': bool(session.loop._state['tracked_positions']),
    }


@pytest.mark.parametrize('state_name', list(STATES))
@pytest.mark.parametrize('exit_name', THE_EXITS)
def test_an_exit_written_after_a_hook_pass_with_a_cycle_due_reaches_the_broker_as_written(tmp_path, exit_name,
                                                                                         state_name):
    """Six exits in twelve states, each after a pass of the hook that started a
    cycle. In each: the block ran to its end, the cycle's prompt was injected
    first, the broker holds exactly the orders written down for the exit - no
    more, no fewer, no other size or type - a working stop was cancelled only
    where the exit replaces it, the only command that changes anything is the
    exit's own, and the order entry was called once.

    (Stated so that it holds before the repair of BUG-341 as after it: what the
    cycle's pass asks for quotes, and what it says after its prompt, is the next
    test.)"""
    make, _, _, command, orders, cancelled, _ = EXITS[exit_name]
    seen = a_cycle_pass_then_the_exit(tmp_path, exit_name, state_name)

    assert seen['the block ended'] is None
    assert seen['cycle'] == 1 and seen['injected'][0].startswith('[Trading Loop] Cycle 1 ')
    assert seen['at the broker'] == orders
    assert seen['cancelled at the broker'] == cancelled
    assert [started for started in seen['commands'] if started in STATE_CHANGING_COMMANDS] == [command]
    assert set(seen['commands']) <= QUOTE_COMMANDS | {command}
    assert seen['order entry calls'] == ['place_order_simple']
    assert seen['tracked'] == STATES[state_name][2]


@pytest.mark.parametrize('state_name', list(STATES))
@pytest.mark.parametrize('exit_name', THE_EXITS)
def test_in_those_passes_the_cycle_made_the_position_check_and_said_what_it_found(tmp_path, exit_name, state_name):
    """The same blocks are the states the repair changed: with anything tracked the
    cycle's pass made the check - it started the quote command, unless the check
    was made to fail before it could - and what the check says in that state
    follows the cycle's prompt, one message, or nothing where it has nothing to
    say. With nothing tracked no quote is asked for and the prompt stands alone."""
    make, _, _, command, _, _, _ = EXITS[exit_name]
    _, alert, _ = STATES[state_name]
    seen = a_cycle_pass_then_the_exit(tmp_path, exit_name, state_name)

    quote_commands = [started for started in seen['commands'] if started in QUOTE_COMMANDS]
    asks_for_quotes = seen['anything tracked'] and state_name != 'the check itself fails'
    assert bool(quote_commands) == asks_for_quotes
    assert seen['commands'][-1] == command                          # the quotes were asked for BEFORE the exit
    if alert is None:
        assert len(seen['injected']) == 1
    else:
        _, said = seen['injected']
        assert said.startswith('[Position Monitor] 1 alert(s) detected:\n\n' + alert.format(symbol=make().symbol))
        assert said.count('MMRHelpers.') == 1 and 'MMRHelpers.propose' in said
