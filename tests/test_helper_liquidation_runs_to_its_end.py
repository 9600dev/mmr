"""A liquidation an agent helper started is never ended by the helper. (Fix unit
D78, the owner's decision 5a of 2026-12-13: "close-all no longer dies at the
helper's timeout".)

`close-all-positions --yes` cancels every working order - the stops - and then
closes the positions one after another. A helper gives its command a budget, and
until this change the budget was ``subprocess.run``'s ``timeout``: at its end
the child is KILLED. A liquidation killed between the cancel-all and its last
close leaves positions open without their stops.

The commands that place one order after another and were told to act
(`close-all-positions`, `resize-positions` / `resize`, with `--yes`) now go
through ``_run_cli_to_completion``: started with ``Popen`` in a session of its
own, no standard input, both output streams to a file; the budget only ends the
helper's WAIT. On expiry nothing is killed, and the answer is the UNKNOWN
verdict of a command that places orders, the path of the file and the output so
far.

Here: the helper module over the recording subprocess layer - what is started,
with what, and what is done to it. The same runner over the real ``subprocess``,
with a stub command that outlives its budget, is
tests/test_helper_liquidation_outlives_its_budget.py.
"""
from __future__ import annotations

import asyncio
import os
import stat
import subprocess
import tempfile
from types import SimpleNamespace

import pytest

from agent_surface_harness import (PARSER, AccountRpc, Holding, InProcessMmr, Resting,  # noqa: F401 (fixtures)
                                   load_helpers, no_role_from_the_shell, nothing_leaves_the_process,
                                   outlives_its_budget, run_mmr, sdk_over)

_AN_ORDER = (' The command MAY HAVE BEEN EXECUTED and may still be running: an order may be working or filled at the '
             'broker. Do NOT retry blindly — reconcile first (`orders`, `trades`, `portfolio`; `proposals` for an '
             'approval) and act only on what they show.')
_OPENING = ('UNKNOWN: `{command}` timed out after {budget}s in the helper, which has stopped waiting for it and '
            'cannot say what it did.')

# command line typed into the escape hatch -> the command its verdict names
TOLD_TO_ACT = {
    'close-all-positions --yes': 'close-all-positions',
    'close-all-positions -y': 'close-all-positions',
    'resize-positions --max-bound 4000 --yes': 'resize-positions',
    'resize --max-bound 4000 -y': 'resize',
    '--json resize-positions --max-bound 4000 --yes': 'resize-positions',
    # The CLI's parser reads a prefix of `--yes` as `--yes`: these lines ACT.
    'close-all-positions --ye': 'close-all-positions',
    'close-all-positions --y': 'close-all-positions',
    'resize-positions --max-bound 4000 --ye': 'resize-positions',
    'resize --max-bound 4000 --y': 'resize',
}
# Every other command keeps the route it had: `subprocess.run`, killed at its budget.
NOT_THESE = ['close-all-positions', 'close-all-positions --dry-run', 'resize-positions --max-bound 4000',
             'resize-positions --max-bound 4000 --dry-run', 'sell BHP --market --quantity 300', 'close BHP --yes',
             'cancel-all', 'portfolio', 'universe list', 'close BHP --ye', 'close-all-positions --dry',
             'resize-positions --max-bound 4000 --dry']


@pytest.fixture(autouse=True)
def nothing_is_left_in_the_temporary_directory():
    """The output file of a command that outlived its budget is left for the agent
    to read. Here it is a test's, and goes when the test does."""
    mine = f'-{os.getpid()}-'
    before = {name for name in os.listdir(tempfile.gettempdir()) if name.startswith('mmr-') and mine in name}
    yield
    for name in os.listdir(tempfile.gettempdir()):
        if name.startswith('mmr-') and mine in name and name not in before:
            os.unlink(os.path.join(tempfile.gettempdir(), name))


# --------------------------------------------------------------------------- over the recording layer

@pytest.mark.parametrize('line', TOLD_TO_ACT)
def test_a_liquidation_that_was_told_to_act_is_started_to_run_to_its_end(line):
    """Its own session, no standard input, both streams to one file that only its
    owner can read, in the temporary directory, named with this process's id -
    and no budget anywhere in what it is started with."""
    module, fake = load_helpers()
    seen = {}

    def while_it_runs(run):
        sink = run.kwargs['stdout']
        seen.update(path=sink.name, mode=stat.S_IMODE(os.stat(sink.name).st_mode))
        return subprocess.CompletedProcess(run.argv, 0, stdout='\x1b[32mClose F: submitted\x1b[0m\n',
                                           stderr='  note: 1 working exit left\n\n')
    fake.respond = while_it_runs
    answer = asyncio.run(module.MMRHelpers.cli(line))
    (run,) = fake.runs
    assert run.started_with == 'Popen' and run.cli_argv == line.split()
    assert run.argv == module._py_prefix() + ['python', '-m', 'trader.mmr_cli'] + line.split()
    kwargs = dict(run.kwargs)
    kwargs.pop('stdout')
    assert kwargs == {'stdin': subprocess.DEVNULL, 'stderr': subprocess.STDOUT, 'start_new_session': True,
                      'cwd': module._STARTED_IN, 'env': module._child_env()}
    assert os.path.dirname(seen['path']) == os.path.realpath(tempfile.gettempdir()) or \
        os.path.dirname(seen['path']) == tempfile.gettempdir()
    assert f'-{os.getpid()}-' in os.path.basename(seen['path']) and seen['mode'] == 0o600
    assert run.waited == [120] and run.signals == []
    # Ended within its budget: what it printed, as from every other helper, and no file is left.
    assert answer == 'Close F: submitted\n  note: 1 working exit left'
    assert not os.path.exists(seen['path'])


@pytest.mark.parametrize('line', TOLD_TO_ACT)
def test_at_the_end_of_its_budget_nothing_is_killed_and_the_answer_names_the_file(line):
    """The pin. The command is still running when the helper stops waiting. Until
    this change that was `subprocess.run` killing it; now nothing is done to it,
    and the agent is told UNKNOWN, where the output is, and what it says so far."""
    module, fake = load_helpers()
    seen = {}

    def still_running(run):
        sink = run.kwargs['stdout']
        seen['path'] = sink.name
        sink.write('\x1b[32mAll open orders cancelled\x1b[0m\nClose F: submitted\n')
        sink.flush()
        raise subprocess.TimeoutExpired(run.argv, run.timeout)
    fake.respond = still_running
    answer = asyncio.run(module.MMRHelpers.cli(line))
    (run,) = fake.runs
    assert run.started_with == 'Popen' and run.signals == [] and run.waited == [120]
    verdict = _OPENING.format(command=TOLD_TO_ACT[line], budget=120) + _AN_ORDER
    assert answer.startswith(verdict + ' The helper did NOT end the command')
    assert seen['path'] in answer and 'do not start the command again' in answer
    assert answer.endswith('Its output so far:\nAll open orders cancelled\nClose F: submitted')
    # The file is there for the command to go on writing to, and was not closed under it.
    assert os.path.exists(seen['path'])
    assert [sink.closed for _, sink in module._LEFT_RUNNING] == [False]
    assert [process.run for process, _ in module._LEFT_RUNNING] == [run]


def test_an_expiry_before_the_command_printed_anything_says_so():
    module, fake = load_helpers(respond=outlives_its_budget)
    answer = asyncio.run(module.MMRHelpers.cli('close-all-positions --yes'))
    assert answer.endswith('Its output so far:\n(nothing yet)') and fake.last.signals == []


@pytest.mark.parametrize('line', NOT_THESE)
def test_every_other_command_keeps_the_route_it_had(line):
    """Only a liquidation or a resize that was told to act is exempt from its
    budget: a command without `--yes` places nothing, and every other command is
    one request."""
    module, fake = load_helpers()
    asyncio.run(module.MMRHelpers.cli(line))
    (run,) = fake.runs
    assert run.started_with == 'run' and run.cli_argv == line.split()
    assert module._runs_to_its_end(line.split()) is False


ACTING_COMMANDS = {'close-all-positions': ['close-all-positions'],
                   'resize-positions': ['resize-positions', '--max-bound', '4000'],
                   'resize': ['resize', '--max-bound', '4000']}


def _subparser(command: str):
    (subparsers,) = [action for action in PARSER._actions if isinstance(getattr(action, 'choices', None), dict)
                     and command in action.choices]
    return subparsers.choices[command]


@pytest.mark.parametrize('command', ACTING_COMMANDS)
def test_every_spelling_of_the_consent_the_parser_takes_counts(command):
    """The helper decides the route from the words of the line; the CLI decides
    whether to act from what its parser makes of them - and the parser reads an
    unambiguous prefix of a long option as the option. Until this was counted,
    `cli('close-all-positions --ye')` cancelled the stops, closed position after
    position, and was KILLED by `subprocess.run` at the budget: the defect, on
    another spelling of the flag. Asked of the real parser: every word it reads
    as `--yes` routes the line to the runner that ends nothing, and no other
    option of the command does."""
    module, _ = load_helpers()
    argv = ACTING_COMMANDS[command]
    assert PARSER.parse_args(argv).yes is False and module._runs_to_its_end(argv) is False
    spellings = ['-y'] + ['--yes'[:length] for length in range(3, len('--yes') + 1)]
    assert spellings == ['-y', '--y', '--ye', '--yes']
    for word in spellings:
        assert PARSER.parse_args(argv + [word]).yes is True, word
        assert module._runs_to_its_end(argv + [word]) is True, word
    others = [word for action in _subparser(command)._actions for word in action.option_strings
              if action.dest != 'yes']
    assert '--dry-run' in others
    for word in others + ['--', '-', '--yess', '--yes-please', 'yes', '-Y']:
        assert module._is_consent(word) is False, word


def test_a_command_that_cannot_be_started_raises_as_before_and_leaves_no_file():
    """No `uv`, no `docker`: FileNotFoundError out of the helper, as from
    `subprocess.run` - and the output file that was made for the command is gone."""
    module, fake = load_helpers()
    made = []

    def no_such_program(cmd, **kwargs):
        made.append(kwargs['stdout'].name)
        raise FileNotFoundError(2, 'No such file or directory', cmd[0])
    fake.Popen = no_such_program
    with pytest.raises(FileNotFoundError):
        asyncio.run(module.MMRHelpers.cli('close-all-positions --yes'))
    assert made and not os.path.exists(made[0]) and module._LEFT_RUNNING == []


def test_in_container_mode_the_arguments_are_translated_and_dockers_own_words_are_not():
    module, fake = load_helpers('container')
    asyncio.run(module.MMRHelpers.cli('close-all-positions --yes'))
    (run,) = fake.runs
    assert run.started_with == 'Popen' and run.argv[:2] == ['docker', 'exec']
    assert run.argv[run.argv.index('-w') + 1] == module._CONTAINER_ROOT
    assert run.cli_argv == ['close-all-positions', '--yes']


# --------------------------------------------------------------------------- the same requests as typed by hand

BOOK = [
    Holding('F', 9599491, 100.0, price=11.2, daily_pnl=14.0),
    Holding('BHP', 4036812, -34.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6, daily_pnl=-3.0),
    Holding('WDS', 122614856, 0.0, currency='AUD', exchange='ASX', primary='ASX', price=24.1),   # flat
    Holding('GOOGL', 208813719, 7.5, price=171.3, daily_pnl=2.0),
]
STOPS = [Resting(501, 9599491, 'F', 'SELL'), Resting(502, 4036812, 'BHP', 'BUY', quantity=34.0)]


def _requests(rpc) -> list:
    """Every request trader_service was sent, in order, with the order of each close."""
    return [(call.name, (int(call.kwargs['contract'].conId), call.kwargs['action'], call.kwargs['quantity'])
             if call.name == 'place_order_simple' else None) for call in rpc.calls]


def _the_helpers_temporary_directory_is(module, monkeypatch, place) -> None:
    """The HELPER MODULE's temporary directory is ``place``; the real ``mkstemp``
    makes (or fails to make) the file there. Only the module's: the stand-in
    for the command runs in this process and needs a directory of its own,
    which a real command - another process - would not take from the helper."""
    monkeypatch.setattr(module, 'tempfile', SimpleNamespace(gettempdir=lambda: str(place), mkstemp=tempfile.mkstemp))


def _gone(module, monkeypatch, tmp_path) -> None:
    _the_helpers_temporary_directory_is(module, monkeypatch, tmp_path / 'a-volume-that-went-away')


def _read_only(module, monkeypatch, tmp_path) -> None:
    place = tmp_path / 'read-only'
    place.mkdir()
    place.chmod(0o500)
    _the_helpers_temporary_directory_is(module, monkeypatch, place)


# The temporary directory when the helper is called -> what is done to it first.
OUTPUT_FILE = {'a place for the output file': None, 'the temporary directory is gone': _gone,
               'the temporary directory is read-only': _read_only}


@pytest.mark.parametrize('mode', ['host', 'container'])
@pytest.mark.parametrize('refuses', [(), (4036812,)], ids=['every close placed', 'one close refused'])
@pytest.mark.parametrize('place', OUTPUT_FILE)
def test_through_the_helper_the_liquidation_makes_the_requests_it_makes_typed_by_hand(mode, refuses, place,
                                                                                      monkeypatch, tmp_path):
    """The exit differential of the route: `cli('close-all-positions --yes')`, which
    now starts its command to run to its end, against `mmr close-all-positions
    --yes` - request for request, the cancel-all first and one close per non-zero
    position, a refused one included. (On the tree before the change the helper
    made the same requests through `subprocess.run`: the route decides who may
    END the command, not what it asks for.)

    And in the state the route added: a temporary directory that cannot take the
    output file. The tree before the unit needed no file and sent the
    liquidation; so does this one - the same requests, with nothing but the
    helper's ANSWER different (there is no text to give back: it says so)."""
    if place == 'the temporary directory is read-only' and os.geteuid() == 0:
        pytest.skip('root writes into a read-only directory')
    by_hand = AccountRpc(BOOK, working=STOPS, refuses=set(refuses))
    typed = run_mmr(['close-all-positions', '--yes'], sdk_over(by_hand))
    through = AccountRpc(BOOK, working=STOPS, refuses=set(refuses))
    module, fake = load_helpers(mode, respond=InProcessMmr(sdk_over(through)))
    if OUTPUT_FILE[place] is not None:
        OUTPUT_FILE[place](module, monkeypatch, tmp_path)
    answer = asyncio.run(module.MMRHelpers.cli('close-all-positions --yes'))
    assert fake.last.started_with == 'Popen' and fake.last.signals == []
    assert _requests(through) == _requests(by_hand)
    assert [name for name, _ in _requests(through)].count('place_order_simple') == 3
    assert through.working == by_hand.working == []
    if OUTPUT_FILE[place] is None:
        assert answer == typed.text.strip()
        return
    # Its own session, no standard input, and both streams to nowhere - not to a pipe.
    kwargs = fake.last.kwargs
    assert kwargs['stdout'] == subprocess.DEVNULL and kwargs['stderr'] == subprocess.STDOUT
    assert kwargs['stdin'] == subprocess.DEVNULL and kwargs['start_new_session'] is True
    assert answer.startswith(f'`close-all-positions` was started and has ended with exit status {typed.returncode} ')
    assert 'There is NO output file' in answer and module._LEFT_RUNNING == []


@pytest.mark.parametrize('line', ['close-all-positions --yes', 'resize-positions --max-bound 4000 --yes'])
def test_with_no_output_file_an_expiry_ends_nothing_and_says_that_nothing_is_kept(line, monkeypatch, tmp_path):
    module, fake = load_helpers(respond=outlives_its_budget)
    _gone(module, monkeypatch, tmp_path)
    answer = asyncio.run(module.MMRHelpers.cli(line))
    (run,) = fake.runs
    assert run.started_with == 'Popen' and run.signals == [] and run.waited == [120]
    assert run.kwargs['stdout'] == subprocess.DEVNULL
    verdict = _OPENING.format(command=line.split()[0], budget=120) + _AN_ORDER
    assert answer.startswith(verdict + ' The helper did NOT end the command: it runs on to its end. There is NO '
                                       'output file: the helper could not make one (FileNotFoundError')
    assert 'do not start the command again' in answer and 'Its output so far' not in answer
    assert [(process.run, sink) for process, sink in module._LEFT_RUNNING] == [(run, None)]
