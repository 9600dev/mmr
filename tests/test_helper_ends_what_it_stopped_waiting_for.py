"""What a helper leaves behind: its caller's standard input untouched, and no backtest or endless
screen running on in the container after the helper stopped waiting. (CLIENT-10, review of 2026-12-22)

`subprocess.run` ends its child at the timeout. In container mode that is the docker CLIENT; the
command in the container ran on, and every repeated backtest added one beside trader_service.

An order, a cancel, an approval, a close, a liquidation, a resize - anything that changes
something, the backtests' own records apart - is never ended by a helper that stopped waiting.

What is asked of docker is read here, over the harness's recording subprocess layer; what the script
does to processes is in tests/test_helper_ends_real_processes.py.
"""
from __future__ import annotations

import pytest

from agent_surface_harness import (load_helpers, no_role_from_the_shell,  # noqa: F401 (fixtures)
                                   nothing_leaves_the_process, outlives_its_budget)

MODULE = load_helpers()[0]
MARK = 'MMR_HELPER_COMMAND'
EVERY_COMMAND = [(command,) for command in MODULE._COMMAND_CLASS] + [
    (command, *([action] if action else [])) for command, actions in MODULE._SUB_ACTION_CLASS.items()
    for action in actions]
MAY_BE_ENDED = [('backtest',), ('bt',), ('bt-sweep',), ('walk-forward',), ('sweep', 'run'), ('strategies', 'backtest'),
                ('watch',), ('w',), ('listen',), ('stream',), ('sweep', 'watch')]
RUNS_ON = [words for words in EVERY_COMMAND if words not in MAY_BE_ENDED]


def _expired(words, mode='container'):
    module, fake = load_helpers(mode, respond=outlives_its_budget)
    answer = module._run_cli_sync(*words, timeout=3)
    assert 'timed out after 3s' in answer
    return module, fake.runs


@pytest.mark.parametrize('words', MAY_BE_ENDED + [('listen', 'AMD'), ('--json', 'backtest', '-s', 'x.py')], ids=' '.join)
def test_a_backtest_or_an_endless_screen_that_timed_out_is_ended_in_the_container(words):
    module, (command, ending) = _expired(words)
    (mark,) = [item for item in command.docker_env if item.startswith(MARK)]
    assert command.cli_argv == list(words)
    assert ending.argv[:4] == ['docker', 'exec', '-d', module._CONTAINER] and ending.argv[-2:] == [mark, '/proc']


@pytest.mark.parametrize('words', RUNS_ON + [('a-new-command',), ('close', 'AMD'), ('sweep', 'a-new-action'),
                                               ('risk', '--max-daily-loss', '5')], ids=' '.join)
def test_nothing_else_is_ended_or_even_marked(words):
    """Word for word the command it was before this repair: these passed on the tree without it."""
    module, (command,) = _expired(words)
    assert command.argv == [*module._py_prefix(), 'python', '-m', 'trader.mmr_cli', *words]
    assert not [item for item in command.docker_env if item.startswith(MARK)]


def test_the_orders_are_among_what_is_never_ended():
    assert {('buy',), ('sell',), ('approve',), ('close',), ('close-all-positions',), ('resize-positions',),
            ('to-market',), ('protect',), ('cancel',), ('cancel-all',), ('reject',), ('propose',),
            ('strategies', 'disable'), ('options', 'sell'), ('reservations', 'settle')} <= set(RUNS_ON)


def test_a_command_that_ended_by_itself_is_followed_by_nothing():
    module, fake = load_helpers('container')
    module._run_cli_sync('backtest', '-s', 'x.py')
    assert len(fake.runs) == 1


def test_the_host_is_asked_nothing_more():
    _, runs = _expired(('backtest',), mode='host')
    assert len(runs) == 1
