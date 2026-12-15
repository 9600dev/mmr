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

The command does not write to that file itself: it writes to a pipe, and a
process of its own - the copier - writes the file for as long as the file takes
it. A file that was made and cannot be WRITTEN (its volume full, or gone) is
then a matter of the helper's answer and of nothing else: the liquidation makes
the requests it makes typed by hand, and the answer says that its output was
lost - it is never empty.

Here: the helper module over the recording subprocess layer - what is started,
with what, and what is done to it. The same runner over the real ``subprocess``,
with a stub command that outlives its budget, is
tests/test_helper_liquidation_outlives_its_budget.py.
"""
from __future__ import annotations

import asyncio
import builtins
import errno
import os
import stat
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace

import pytest

from agent_surface_harness import (PARSER, AccountRpc, Holding, InProcessMmr, Resting,  # noqa: F401 (fixtures)
                                   end_the_commands_left_running, load_helpers, no_role_from_the_shell,
                                   nothing_leaves_the_process, outlives_its_budget, run_mmr, sdk_over)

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
    end_the_commands_left_running()                      # a stand-in command a test left "running" ends here
    for name in os.listdir(tempfile.gettempdir()):
        if name.startswith('mmr-') and mine in name and name not in before:
            os.unlink(os.path.join(tempfile.gettempdir(), name))


# What a test made stand still in the temporary volume (`_does_not_answer`): it
# answers when the test ends, and the helper's thread that asked ends with it.
_STANDING_STILL: list = []


@pytest.fixture(autouse=True)
def a_volume_that_does_not_answer_answers_when_the_test_ends():
    yield
    while _STANDING_STILL:
        _STANDING_STILL.pop().set()
    for thread in threading.enumerate():
        if thread.name == 'mmr-liquidation-output-file':
            thread.join(15)
            assert not thread.is_alive(), 'the thread that asked the temporary volume did not end'


# --------------------------------------------------------------------------- over the recording layer

@pytest.mark.parametrize('line', TOLD_TO_ACT)
def test_a_liquidation_that_was_told_to_act_is_started_to_run_to_its_end(line):
    """Its own session, no standard input, both streams - through a pipe and the
    copier at its other end - to one file that only its owner can read, in the
    temporary directory, named with this process's id; and no budget anywhere
    in what it is started with."""
    module, fake = load_helpers()
    seen = {}

    def while_it_runs(run):
        seen.update(path=run.output_file, mode=stat.S_IMODE(os.stat(run.output_file).st_mode))
        return subprocess.CompletedProcess(run.argv, 0, stdout='\x1b[32mClose F: submitted\x1b[0m\n',
                                           stderr='  note: 1 working exit left\n\n')
    fake.respond = while_it_runs
    answer = asyncio.run(module.MMRHelpers.cli(line))
    (run,) = fake.runs
    assert run.started_with == 'Popen' and run.cli_argv == line.split()
    assert run.argv == module._py_prefix() + ['python', '-m', 'trader.mmr_cli'] + line.split()
    kwargs = dict(run.kwargs)
    # Not the file: a pipe. What becomes of the file cannot reach the command.
    assert isinstance(kwargs.pop('stdout'), int) and run.kwargs['stdout'] >= 0
    assert kwargs == {'stdin': subprocess.DEVNULL, 'stderr': subprocess.STDOUT, 'start_new_session': True,
                      'cwd': module._STARTED_IN, 'env': module._child_env()}
    # The copier: this interpreter, alone (no site, no environment variable of
    # Python's, no directory of the caller's on its path), the helper's program
    # and nothing else on its standard input, a session of its own; it is passed
    # the command's pipe, writes the file, and says a lost output on a pipe.
    (copier,) = fake.copiers
    (passed,) = copier.kwargs['pass_fds']
    assert copier.argv == [sys.executable, '-I', '-S', '-', str(module._OUTPUT_LOST),
                           str(module._COPIER_LAST_WRITE_S), str(passed)]
    assert run.copier.program == module._COPIER
    assert module._COPIER_LAST_WRITE_S < module._COPIER_GRACE_S      # the helper hears what became of a last write
    assert copier.kwargs['stdout'].name == seen['path'] and copier.kwargs['start_new_session'] is True
    assert sorted(copier.kwargs) == ['env', 'pass_fds', 'start_new_session', 'stderr', 'stdin', 'stdout']
    assert copier.kwargs['env'] == module._child_env()
    assert isinstance(copier.kwargs['stdin'], int) and isinstance(copier.kwargs['stderr'], int)
    assert len({copier.kwargs['stdin'], copier.kwargs['stderr'], passed, run.kwargs['stdout']}) == 4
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
        seen['path'] = run.output_file
        run.says('\x1b[32mAll open orders cancelled\x1b[0m\nClose F: submitted\n')
        raise subprocess.TimeoutExpired(run.argv, run.timeout)
    fake.respond = still_running
    answer = asyncio.run(module.MMRHelpers.cli(line))
    (run,) = fake.runs
    assert run.started_with == 'Popen' and run.signals == [] and run.waited == [120]
    verdict = _OPENING.format(command=TOLD_TO_ACT[line], budget=120) + _AN_ORDER
    assert answer.startswith(verdict + ' The helper did NOT end the command')
    assert seen['path'] in answer and 'do not start the command again' in answer
    assert answer.endswith('Its output so far:\nAll open orders cancelled\nClose F: submitted')
    # The file is there for the command's output to go on being written to, and was not
    # closed; the command's end of the pipe is open and the copier is at the other.
    assert os.path.exists(seen['path'])
    assert [sink.closed for _, sink in module._LEFT_RUNNING] == [False]
    assert [process.run for process, _ in module._LEFT_RUNNING] == [run]
    assert run.stream.closed is False and run.copier.poll() is None
    run.says('Close GOOGL: submitted\n')                 # ... and what it prints after that is in the file
    with open(seen['path']) as written:
        assert written.read().endswith('Close F: submitted\nClose GOOGL: submitted\n')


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
    `subprocess.run` - and the output file that was made for the command is gone,
    and so is the copier that was started for it (its pipe has ended)."""
    module, fake = load_helpers()
    start, copiers = fake.Popen, []

    def no_such_program(cmd, **kwargs):
        if cmd[0] == sys.executable:                     # the copier: it is there
            copiers.append(start(cmd, **kwargs))
            return copiers[-1]
        raise FileNotFoundError(2, 'No such file or directory', cmd[0])
    fake.Popen = no_such_program
    with pytest.raises(FileNotFoundError):
        asyncio.run(module.MMRHelpers.cli('close-all-positions --yes'))
    (made,) = [copier.kwargs['stdout'].name for copier in fake.copiers]
    assert not os.path.exists(made) and module._LEFT_RUNNING == []
    assert copiers[0].wait(10) == 0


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


class _NoRoomAfter:
    """A file on a volume with room for ``room`` more characters: a write up to
    there is taken, and the write that goes past it fails as a full volume's
    does - once what fitted has been written."""

    def __init__(self, file, room: int):
        self._file, self._room = file, room

    def write(self, text):
        fits = text[:self._room]
        self._file.write(fits)
        self._room -= len(fits)
        if len(fits) < len(text):
            self._file.flush()
            raise OSError(errno.ENOSPC, 'No space left on device')
        return len(text)

    def __getattr__(self, name):
        return getattr(self._file, name)


def _the_output_file_has_room_for(module, monkeypatch, room: int) -> None:
    """The file is MADE (the real ``mkstemp``, the real ``open``), and what is
    written to it afterwards meets :class:`_NoRoomAfter`. Reading it is as it was."""
    def opened(path, mode='r', *args, **kwargs):
        file = builtins.open(path, mode, *args, **kwargs)
        return _NoRoomAfter(file, room) if mode == 'w' else file
    monkeypatch.setattr(module, 'open', opened, raising=False)      # the module's own `open` only


def _made_and_full(module, monkeypatch, tmp_path) -> None:
    _the_output_file_has_room_for(module, monkeypatch, 0)


def _full_part_way(module, monkeypatch, tmp_path) -> None:
    _the_output_file_has_room_for(module, monkeypatch, ROOM_PART_WAY)


def _does_not_answer(module, monkeypatch, tmp_path) -> None:
    """The temporary volume neither fails nor answers: ``mkstemp`` stands still
    for longer than the test lasts (and then makes the file, as a volume that
    comes back does). The helper waits a fifth of a second for it here."""
    place = tmp_path / 'a-volume-that-hangs'
    place.mkdir()
    answers = threading.Event()
    _STANDING_STILL.append(answers)

    def mkstemp(*args, **kwargs):
        answers.wait(60)
        return tempfile.mkstemp(*args, **kwargs)
    monkeypatch.setattr(module, 'tempfile', SimpleNamespace(gettempdir=lambda: str(place), mkstemp=mkstemp))
    monkeypatch.setattr(module, '_OUTPUT_FILE_WAIT_S', 0.2)


ROOM_PART_WAY = 60
# The temporary directory when the helper is called -> what is done to it first.
NO_FILE = {'the temporary directory is gone': _gone, 'the temporary directory is read-only': _read_only,
           'the temporary directory does not answer': _does_not_answer}
# The output file was MADE -> what becomes of it while the command writes.
NOT_WRITTEN = {'the output file is made and nothing can be written to it': _made_and_full,
               'a write to the output file fails part-way': _full_part_way}
OUTPUT_FILE = {'a place for the output file': None, **NO_FILE, **NOT_WRITTEN}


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

    And in the states the route added: a temporary directory that cannot take the
    output file, and an output file that was made and cannot be WRITTEN (its
    volume full from the first line, or from somewhere in the middle). The tree
    before the unit needed no file and sent the liquidation; so does this one -
    the same requests, with nothing but the helper's ANSWER different (the text
    is not there to give back, or not all of it: it says so, and is not empty).

    And a temporary volume that neither fails nor answers: the tree before the
    unit never asked it for anything and sent the liquidation at once; this one
    asked it in the thread that starts the command, and sent nothing for as
    long as it stood still. The same requests, and the answer says that there
    is no output file because the directory did not answer."""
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
    ended = f'`close-all-positions` was started and has ended with exit status {typed.returncode} '
    if place in NOT_WRITTEN:
        # The command wrote to its pipe to the last word; the copier is what met the file.
        assert isinstance(fake.last.kwargs['stdout'], int) and fake.last.copier.poll() == module._OUTPUT_LOST
        assert answer.startswith(ended + '(0: it reported no failure). Its output is LOST or incomplete: the '
                                         f'output file {fake.last.output_file} could not be written (')
        assert 'look at `orders`, `trades` and `portfolio`' in answer and 'do not start it again blindly' in answer
        kept = typed.text[:ROOM_PART_WAY].strip() if place.endswith('part-way') else ''
        assert answer.endswith(f'What was kept of its output:\n{kept}' if kept
                               else 'Nothing of its output was kept.')
        assert not os.path.exists(fake.last.output_file) and module._LEFT_RUNNING == []
        return
    # Its own session, no standard input, and both streams to nowhere - not to a pipe.
    kwargs = fake.last.kwargs
    assert kwargs['stdout'] == subprocess.DEVNULL and kwargs['stderr'] == subprocess.STDOUT
    assert kwargs['stdin'] == subprocess.DEVNULL and kwargs['start_new_session'] is True
    assert answer.startswith(ended)
    assert 'There is NO output file' in answer and module._LEFT_RUNNING == []
    if place.endswith('does not answer'):
        assert 'the helper could not make one (the temporary directory did not answer within 0.2s)' in answer
        assert fake.copiers == []                        # nothing was started for a file that is not there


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


@pytest.mark.parametrize('line', ['close-all-positions --yes', 'resize-positions --max-bound 4000 --yes'])
@pytest.mark.parametrize('stands_still', ['mkstemp', 'open'])
def test_a_temporary_volume_that_does_not_answer_holds_nothing_back_and_its_late_file_is_removed(
        line, stands_still, monkeypatch, tmp_path):
    """The file is asked for in a thread of its own, and is waited for a bounded
    time. Making it (`mkstemp`) or opening it stands still for longer than the
    test lasts: the command is started with no output file - both streams to
    nowhere, no copier - and outlives its budget unended; the answer says that
    the directory did not answer. When the volume answers after all, the file
    that then arrives is removed: nobody is going to write to it or read it."""
    module, fake = load_helpers(respond=outlives_its_budget)
    place = tmp_path / 'a-volume-that-hangs'
    place.mkdir()
    answers = threading.Event()
    _STANDING_STILL.append(answers)
    asked = []

    def mkstemp(*args, **kwargs):
        asked.append(threading.current_thread().name)
        if stands_still == 'mkstemp':
            answers.wait(60)
        return tempfile.mkstemp(*args, **kwargs)

    def opened(path, mode='r', *args, **kwargs):
        if mode == 'w' and stands_still == 'open':
            answers.wait(60)
        return builtins.open(path, mode, *args, **kwargs)
    monkeypatch.setattr(module, 'tempfile', SimpleNamespace(gettempdir=lambda: str(place), mkstemp=mkstemp))
    monkeypatch.setattr(module, 'open', opened, raising=False)
    monkeypatch.setattr(module, '_OUTPUT_FILE_WAIT_S', 0.2)
    answer = asyncio.run(module.MMRHelpers.cli(line))
    (run,) = fake.runs
    assert run.started_with == 'Popen' and run.signals == [] and run.waited == [120]
    assert run.kwargs['stdout'] == subprocess.DEVNULL and run.kwargs['stdin'] == subprocess.DEVNULL
    assert run.kwargs['start_new_session'] is True and fake.copiers == []
    verdict = _OPENING.format(command=line.split()[0], budget=120) + _AN_ORDER
    assert answer.startswith(verdict + ' The helper did NOT end the command: it runs on to its end. There is NO '
                                       'output file: the helper could not make one (the temporary directory did '
                                       'not answer within 0.2s) and started the command all the same')
    assert [(process.run, sink) for process, sink in module._LEFT_RUNNING] == [(run, None)]
    # Asked in a thread of its own - never in the one that starts the command.
    assert asked == ['mmr-liquidation-output-file']
    # The volume answers: the file is made, or opened, after all - and is not left behind.
    assert len(list(place.iterdir())) == (1 if stands_still == 'open' else 0)
    answers.set()
    for thread in threading.enumerate():
        if thread.name == 'mmr-liquidation-output-file':
            thread.join(15)
    assert list(place.iterdir()) == []


def test_with_no_thread_to_ask_the_temporary_volume_in_nothing_is_asked_of_it_and_the_command_is_started(
        monkeypatch, tmp_path):
    """The process is out of threads. The file is not made in the thread that
    starts the command instead - that thread may not stand in a call the volume
    does not answer: there is no output file, the command is started and runs to
    its end, and the answer says why."""
    module, fake = load_helpers(respond=lambda run: subprocess.CompletedProcess(
        run.argv, 1, stdout='All open orders cancelled\nClose F: submitted\n', stderr=''))
    asked = []

    def mkstemp(*args, **kwargs):
        asked.append(threading.current_thread().name)
        return tempfile.mkstemp(*args, **kwargs)
    monkeypatch.setattr(module, 'tempfile', SimpleNamespace(gettempdir=lambda: str(tmp_path), mkstemp=mkstemp))
    monkeypatch.setattr(module, 'threading', _threads_but_not('mmr-liquidation-output-file'))
    answer = asyncio.run(module.MMRHelpers.cli('close-all-positions --yes'))
    (run,) = fake.runs
    assert run.started_with == 'Popen' and run.signals == [] and run.waited == [120]
    assert run.kwargs['stdout'] == subprocess.DEVNULL and fake.copiers == [] and asked == []
    assert answer.startswith('`close-all-positions` was started and has ended with exit status 1 (0: it reported '
                             "no failure). There is NO output file: the helper could not make one (RuntimeError: "
                             "can't start new thread)")
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize('interpreter', ['frozen', 'not named'])
def test_a_host_that_cannot_start_its_interpreter_a_second_time_gets_no_copier_and_no_output_file(
        interpreter, monkeypatch, tmp_path):
    """The copier is this interpreter, started a second time with the program on
    its standard input. In a frozen host `sys.executable` is the HOST program:
    started with the copier's words it would be a second agent, not a copier;
    and an interpreter with no name cannot be started at all. Nothing is
    started in the place of a copier: the command gets no output file - both
    streams to nowhere - and the answer says so. The file that was made for it
    is still there when the command is started (nothing is asked of the
    temporary volume in between) and is gone when the helper answers."""
    module, fake = load_helpers(respond=lambda run: subprocess.CompletedProcess(
        run.argv, 1, stdout='All open orders cancelled\nClose F: submitted\n', stderr=''))
    _the_helpers_temporary_directory_is(module, monkeypatch, tmp_path)
    if interpreter == 'frozen':
        monkeypatch.setattr(sys, 'frozen', True, raising=False)
    else:
        monkeypatch.setattr(sys, 'executable', '')
    start, there_at_the_start = fake.Popen, []

    def started(cmd, **kwargs):
        there_at_the_start.append(sorted(os.listdir(tmp_path)))
        return start(cmd, **kwargs)
    fake.Popen = started
    answer = asyncio.run(module.MMRHelpers.cli('close-all-positions --yes'))
    (run,) = fake.runs
    assert fake.copiers == [], 'something was started in the place of a copier'
    assert run.started_with == 'Popen' and run.signals == [] and run.waited == [120]
    assert run.kwargs['stdout'] == subprocess.DEVNULL and run.kwargs['stderr'] == subprocess.STDOUT
    assert answer.startswith('`close-all-positions` was started and has ended with exit status 1 (0: it reported '
                             'no failure). There is NO output file: the helper could not make one (RuntimeError: '
                             'this interpreter cannot be started a second time)')
    ((made,),) = there_at_the_start
    assert made.startswith(f'mmr-close-all-positions-{os.getpid()}-') and list(tmp_path.iterdir()) == []


# --------------------------------------------------------------------------- an output file that cannot be written

@pytest.mark.parametrize('line', ['close-all-positions --yes', 'resize-positions --max-bound 4000 --yes'])
@pytest.mark.parametrize('room, until_then', [(0, '(nothing)'), (26, 'All open orders cancelled')],
                         ids=['from its first line', 'after the cancel-all'])
def test_at_the_end_of_its_budget_an_output_file_that_cannot_be_written_is_said_and_ends_nothing(
        line, room, until_then, monkeypatch):
    """The command is still running when the helper stops waiting, and its output
    file has stopped taking what it prints. Nothing is done to the command; its
    end of the pipe is open and is read on; and the answer does not send the
    agent to a file that is not being written - it says that the output is not
    kept any more, and what there was of it."""
    module, fake = load_helpers()
    _the_output_file_has_room_for(module, monkeypatch, room)

    def still_running(run):
        run.says('All open orders cancelled\n')
        run.says('Close F: submitted\n')
        raise subprocess.TimeoutExpired(run.argv, run.timeout)
    fake.respond = still_running
    answer = asyncio.run(module.MMRHelpers.cli(line))
    (run,) = fake.runs
    assert run.signals == [] and run.waited == [120]
    verdict = _OPENING.format(command=line.split()[0], budget=120) + _AN_ORDER
    assert answer.startswith(verdict + ' The helper did NOT end the command: it runs on to its end. What it prints '
                                       f'is NOT being kept any more: {run.output_file} could not be written (')
    assert 'do not start the command again' in answer and 'everything it prints is in' not in answer
    assert answer.endswith(f'Its output until then:\n{until_then}')
    # The command goes on printing into its pipe, and nothing comes back at it.
    assert run.stream.closed is False and run.copier.poll() is None
    run.says('Close GOOGL: submitted\n' * 5000)
    assert [process.run for process, _ in module._LEFT_RUNNING] == [run]


@pytest.mark.parametrize('line', ['close-all-positions --yes', 'resize-positions --max-bound 4000 --yes'])
def test_a_command_that_printed_nothing_is_not_answered_with_nothing(line):
    """An agent that gets the empty string after a liquidation knows nothing - not
    even that it ran. A command that ended without a word is answered with that."""
    module, fake = load_helpers(respond=lambda run: subprocess.CompletedProcess(run.argv, 1, stdout='', stderr=''))
    answer = asyncio.run(module.MMRHelpers.cli(line))
    assert answer == (f'`{line.split()[0]}` was started and has ended with exit status 1 (0: it reported no '
                      f'failure). It printed nothing.')
    assert not os.path.exists(fake.last.output_file)


def _threads_but_not(name: str):
    """`threading` for a helper module in which the thread called ``name`` cannot
    be started (the process is out of threads at that moment); every other
    thread, lock and event is the real one."""
    class Thread(threading.Thread):
        def start(self):
            if self.name == name:
                raise RuntimeError("can't start new thread")
            super().start()
    return SimpleNamespace(Thread=Thread, Lock=threading.Lock, Event=threading.Event)


def test_with_no_thread_to_stand_behind_the_copier_the_command_is_started_and_answered_for(monkeypatch):
    """The helper's thread behind the copier is started AFTER the command. One
    that cannot be started (the process is out of threads) is no reason to
    answer a liquidation that is running with an exception."""
    module, fake = load_helpers(respond=lambda run: subprocess.CompletedProcess(
        run.argv, 0, stdout='All open orders cancelled\nClose F: submitted\n', stderr=''))
    monkeypatch.setattr(module, 'threading', _threads_but_not('mmr-liquidation-output'))
    answer = asyncio.run(module.MMRHelpers.cli('close-all-positions --yes'))
    assert fake.last.started_with == 'Popen' and fake.last.signals == [] and fake.last.waited == [120]
    assert answer == 'All open orders cancelled\nClose F: submitted'


def test_the_copiers_program_is_one_constant_of_the_file_and_nothing_of_a_callers():
    """tests/test_helper_vendor_programs.py holds that every program the helpers
    start with `python -c` - in the service's virtualenv - is put together from
    constants and ``repr()`` of a parameter, and that `-c` is written in one
    place. The copier is a second program and takes another door (its own
    interpreter's standard input), so the same is held for it here, read from
    the helper's source: ``_COPIER`` is bound once, at module level, to a plain
    string literal; what is written into the pipe the copier reads its program
    from is ``_COPIER.encode()`` and nothing else; and its command line carries
    module-level constants and the number of a descriptor."""
    import ast
    from agent_surface_harness import HELPERS_PATH
    tree = ast.parse(HELPERS_PATH.read_text())
    bound = [node for node in ast.walk(tree) if isinstance(node, (ast.Assign, ast.AnnAssign, ast.AugAssign))
             and any(isinstance(name, ast.Name) and name.id == '_COPIER'
                     for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
                     for name in ast.walk(target))]
    (binding,) = bound
    assert binding in tree.body and isinstance(binding.value, ast.Constant) and type(binding.value.value) is str
    (starts,) = [node for node in tree.body if isinstance(node, ast.FunctionDef)
                 and node.name == '_a_stream_that_cannot_fail']
    assert [ast.unparse(node) for node in ast.walk(starts)
            if isinstance(node, ast.Name) and node.id == '_COPIER'] == ['_COPIER']
    (text,) = [node for node in ast.walk(starts) if isinstance(node, ast.Assign)
               and ast.unparse(node.targets[0]) == 'text']
    assert ast.unparse(text.value) == '_COPIER.encode()'
    assert [ast.unparse(node) for node in ast.walk(starts) if isinstance(node, ast.Call)
            and ast.unparse(node.func) == 'os.write'] == ['os.write(to_program, text)']
    (started,) = [node for node in ast.walk(starts) if isinstance(node, ast.Call)
                  and ast.unparse(node.func) == 'subprocess.Popen']
    assert ast.unparse(started.args[0]) == ("[sys.executable, '-I', '-S', '-', str(_OUTPUT_LOST), "
                                            "str(_COPIER_LAST_WRITE_S), str(read_end)]")
    # ... and the program reads nothing but its three words and the pipe it is passed.
    module, _ = load_helpers()
    program = ast.parse(module._COPIER)
    assert sorted(alias.name for node in ast.walk(program) if isinstance(node, ast.Import)
                  for alias in node.names) == ['os', 'queue', 'signal', 'sys', 'threading']
    assert not [node for node in ast.walk(program) if isinstance(node, ast.ImportFrom)]
    assert not [node for node in ast.walk(program) if isinstance(node, ast.Call)
                and ast.unparse(node.func) in ('open', 'exec', 'eval', '__import__', 'os.system', 'os.popen')]
