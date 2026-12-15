"""A liquidation an agent helper started outlives the helper's budget: with the
REAL ``subprocess``. (Fix unit D78, the owner's decision 5a of 2026-12-13:
"close-all no longer dies at the helper's timeout".)

tests/test_helper_liquidation_runs_to_its_end.py holds what the runner is handed
and does, over a recording subprocess layer. This file starts a real process -
a shell script the test writes, in the place of `python -m trader.mmr_cli` -
that prints, takes longer than the helper waits, and prints again:

* the helper returns when ITS budget is over, with UNKNOWN, the path of the
  output file and the output so far;
* the command is alive then, in a session of its own, and runs to its end;
* what it printed after the helper returned is in the file;
* the output file is not a condition of STARTING the command: with a temporary
  directory that is gone, read-only, or not there at all, the liquidation and
  the resize are started all the same (the route before this one started them)
  and the answer says that there is no output file;
* nor is the temporary VOLUME's answer: one that neither fails nor answers
  (making the file, or opening it, does not return) is asked in a thread of its
  own and waited for two seconds at most; then the command is started with no
  output file, and the file that arrives late is removed;
* and it is not a condition of CARRYING IT OUT: a file that was made and that
  takes no write - from the first line, or from somewhere after the cancel-all -
  ends nothing. The command writes to a pipe; the process that copies the pipe
  to the file meets the failure, reads on, and the answer says that the output
  was lost. Here with real processes and a real failing ``write(2)``: no file
  may grow (``RLIMIT_FSIZE``), which fails a write to a file with an ``OSError``
  that is not a broken pipe - what a full volume, or one that went away, does -
  and leaves a pipe alone. With the stub; and with the REAL
  `close-all-positions --yes` over the harness's recording RPC, where every
  close the command sends when it is typed by hand is still sent;
* the answer is the command's own to its last line also when the command has
  ended before the copier is up (the helper waits for the copier's last write
  before it reads the file), and an output file that cannot be READ - it went
  away under the command - is said, when the command has ended and at the end
  of the budget: never `It printed nothing` for a closing report that is lost.

Because it starts a process it does not use the agent-surface harness (whose
tests are sealed against exactly that): the helper module is loaded here, by
path, with its real subprocess layer and the stub where `uv run` would be.
Nothing of the stack can be reached: the only command is the stub.
"""
from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import json
import os
import resource
import signal
import stat
import sys
import tempfile
import threading
import time
from pathlib import Path

import pytest

HELPERS_PATH = Path(__file__).resolve().parent.parent / 'skills' / 'mmr-skill' / 'scripts' / 'mmr_helpers.py'
CHILD = Path(__file__).resolve().parent / 'close_all_closed_output_child.py'
REPO = CHILD.parent.parent


def _the_output_is_in_the_file(before: set, within: float = 15.0) -> None:
    """The helper's thread that stands behind the copier has ended: the copier
    has, and with it the last write to the output file. ``before``: the threads
    there were before the helper was called (another test's are not this one's)."""
    for thread in set(threading.enumerate()) - before:
        if thread.name == 'mmr-liquidation-output':
            thread.join(within)
            assert not thread.is_alive(), 'the copier did not end with the command'


def _helpers_over_the_real_subprocess(stub_path: str):
    """The helper module with its real subprocess layer; the command it starts is
    ``stub_path`` (which is handed `python -m trader.mmr_cli <argv>` and ignores it)."""
    spec = importlib.util.spec_from_file_location('mmr_helpers_real_subprocess_d78', HELPERS_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module._DB_MARKER = Path('/nonexistent/d78/.db_in_container_volume')
    module._exec_mode_cache = 'host'
    module._exec_mode_host_fallback_at = None
    module._py_prefix = lambda: [stub_path]
    return module


@pytest.fixture
def stub(tmp_path):
    """A stand-in for the liquidation: it says the orders are cancelled, takes
    longer than the helper waits, and then says the close went out."""
    path = tmp_path / 'slow_liquidation.sh'
    path.write_text('#!/bin/sh\n'
                    'echo "All open orders cancelled"\n'
                    'sleep 2\n'
                    'echo "Close F: submitted"\n')
    path.chmod(0o755)
    return str(path)


def test_a_real_command_that_outlives_its_budget_is_alive_afterwards_and_finishes(stub):
    """The helper returns when its budget is over (not when the command is), with
    UNKNOWN; the command is alive then, in a session of its own, and what it
    printed AFTER the helper returned is in the file."""
    module = _helpers_over_the_real_subprocess(stub)
    budget = 0.5
    threads = set(threading.enumerate())
    started = time.monotonic()
    answer = module._run_cli_to_completion('close-all-positions', '--yes', timeout=budget)
    took = time.monotonic() - started
    ((process, sink),) = module._LEFT_RUNNING
    try:
        assert took < budget + 2.0
        assert answer.startswith('UNKNOWN: `close-all-positions` timed out after 0.5s in the helper, ')
        # (What it had printed by then is in the answer; how much that is depends on
        # the machine, and is held word for word over the recording layer.)
        assert sink.name in answer and 'Its output so far:\n' in answer
        assert process.poll() is None, 'the command was ended by the helper'
        assert os.getsid(process.pid) != os.getsid(0)
        assert process.wait(15) == 0
        _the_output_is_in_the_file(threads)
        with open(sink.name) as written:
            assert written.read() == 'All open orders cancelled\nClose F: submitted\n'
        assert stat.S_IMODE(os.stat(sink.name).st_mode) == 0o600
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(5)
        sink.close()
        os.unlink(sink.name)                             # left for the agent to read; here it is the test's


def test_a_real_command_that_ends_in_time_is_answered_with_what_it_printed(stub):
    module = _helpers_over_the_real_subprocess(stub)
    answer = module._run_cli_to_completion('close-all-positions', '--yes', timeout=30)
    assert answer == 'All open orders cancelled\nClose F: submitted'
    assert module._LEFT_RUNNING == []


# --------------------------------------------------------------------------- no output file: started all the same

NO_PLACE_FOR_A_FILE = ['the directory is gone', 'the directory is read-only', 'there is no temporary directory']
ACTING = ['close-all-positions --yes', 'resize-positions --max-bound 4000 --yes']


@pytest.fixture
def marked_stub(tmp_path):
    """A stand-in command that leaves a mark when it is STARTED and another when
    it has run to its end: ``(path of the stub, the started mark, the ended mark)``.
    ``MMR_D78_STUB_SLEEP`` (seconds) is how long it takes in between."""
    started, ended = tmp_path / 'started', tmp_path / 'ended'
    path = tmp_path / 'marked_liquidation.sh'
    path.write_text('#!/bin/sh\n'
                    f'echo started > "{started}"\n'
                    'echo "All open orders cancelled"\n'
                    'sleep "${MMR_D78_STUB_SLEEP:-0}"\n'
                    'echo "Close F: submitted"\n'
                    f'echo ended > "{ended}"\n'
                    'exit 1\n')
    path.chmod(0o755)
    return str(path), started, ended


def _no_place_for_a_file(monkeypatch, tmp_path, state: str) -> None:
    """Put the temporary directory in ``state`` for the rest of the test. `tempfile`
    remembers its directory for the life of a process (``tempfile.tempdir``), so
    a volume that goes away under a long-lived agent is exactly the first."""
    if state == 'there is no temporary directory':
        def none_usable():
            raise FileNotFoundError(2, 'No usable temporary directory found in [...]')
        monkeypatch.setattr(tempfile, 'gettempdir', none_usable)
        return
    place = tmp_path / 'the-temporary-directory'
    if state == 'the directory is read-only':
        if os.geteuid() == 0:
            pytest.skip('root writes into a read-only directory')
        place.mkdir()
        place.chmod(0o500)
    monkeypatch.setattr(tempfile, 'tempdir', str(place))     # 'gone': it was never made


@pytest.mark.parametrize('line', ACTING)
@pytest.mark.parametrize('state', NO_PLACE_FOR_A_FILE)
def test_with_no_place_for_the_output_file_the_command_is_started_all_the_same(marked_stub, monkeypatch, tmp_path,
                                                                                state, line):
    """The pin. `cli('close-all-positions --yes')` with a temporary directory that
    cannot take a file: the route before the unit (`subprocess.run`, a pipe)
    started the command; the unit's first version raised FileNotFoundError /
    PermissionError out of `mkstemp` and never started it - a liquidation that
    was not sent for want of a log file. It is started, runs to its end, and
    the answer says what there is: no output file, why, and the exit status."""
    stub, started, ended = marked_stub
    module = _helpers_over_the_real_subprocess(stub)
    _no_place_for_a_file(monkeypatch, tmp_path, state)
    answer = asyncio.run(module.MMRHelpers.cli(line))
    assert started.exists(), 'the command was never started'
    assert ended.exists() and module._LEFT_RUNNING == []
    command = line.split()[0]
    assert answer.startswith(f'`{command}` was started and has ended with exit status 1 ')
    assert 'There is NO output file: the helper could not make one (' in answer
    assert ('PermissionError' if state == 'the directory is read-only' else 'FileNotFoundError') in answer
    assert 'do not start it again blindly' in answer


@pytest.mark.parametrize('state', NO_PLACE_FOR_A_FILE)
def test_with_no_output_file_a_command_that_outlives_its_budget_is_not_ended_either(marked_stub, monkeypatch,
                                                                                      tmp_path, state):
    """No file and no time: UNKNOWN, the command alive in a session of its own,
    nothing done to it - and it runs to its end."""
    stub, started, ended = marked_stub
    module = _helpers_over_the_real_subprocess(stub)
    _no_place_for_a_file(monkeypatch, tmp_path, state)
    monkeypatch.setenv('MMR_D78_STUB_SLEEP', '2')
    answer = module._run_cli_to_completion('close-all-positions', '--yes', timeout=0.5)
    ((process, sink),) = module._LEFT_RUNNING
    try:
        assert sink is None
        assert answer.startswith('UNKNOWN: `close-all-positions` timed out after 0.5s in the helper, ')
        assert 'The helper did NOT end the command: it runs on to its end. There is NO output file' in answer
        assert 'do not start the command again' in answer
        assert process.poll() is None, 'the command was ended by the helper'
        assert os.getsid(process.pid) != os.getsid(0)
        assert process.wait(15) == 1
        assert started.exists() and ended.exists()
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(5)


def test_a_file_that_was_made_and_cannot_be_opened_is_removed_and_the_command_is_started(marked_stub, monkeypatch,
                                                                                         tmp_path):
    """`mkstemp` made the file and the second step failed (the disk filled, the
    volume went): the empty file is not left behind, and the command is started."""
    stub, started, ended = marked_stub
    module = _helpers_over_the_real_subprocess(stub)
    place = tmp_path / 'outputs'
    place.mkdir()
    monkeypatch.setattr(tempfile, 'tempdir', str(place))

    def cannot_open(path, *args, **kwargs):
        raise OSError(28, 'No space left on device', path)
    monkeypatch.setattr(module, 'open', cannot_open, raising=False)      # the module's own `open` only
    answer = module._run_cli_to_completion('close-all-positions', '--yes', timeout=30)
    assert started.exists() and ended.exists()
    assert 'There is NO output file' in answer and 'No space left on device' in answer
    assert list(place.iterdir()) == []


# --------------------------------------------------------------------------- a file that was made and takes no write

@contextlib.contextmanager
def _no_file_grows_past(size: int):
    """For this process and every process started inside the block: a write that
    would make a regular file larger than ``size`` bytes fails (the part up to
    ``size`` is written). A pipe is not a file. The limit is the soft one and is
    put back; a process that does not ignore the signal of it - a shell - is
    ended by the write."""
    soft, hard = resource.getrlimit(resource.RLIMIT_FSIZE)
    resource.setrlimit(resource.RLIMIT_FSIZE, (size, hard))
    try:
        yield
    finally:
        resource.setrlimit(resource.RLIMIT_FSIZE, (soft, hard))


@pytest.fixture
def wordless_marks_stub(tmp_path):
    """Like ``marked_stub``, for a world in which no file takes a write: its marks
    are directories. ``(path of the stub, the started mark, the ended mark)``.
    ``MMR_D78_STUB_LINES`` more lines are printed between the cancel-all and the close."""
    started, ended = tmp_path / 'started', tmp_path / 'ended'
    path = tmp_path / 'liquidation_on_a_full_volume.sh'
    path.write_text('#!/bin/sh\n'
                    f'mkdir "{started}"\n'
                    'echo "All open orders cancelled"\n'
                    'sleep "${MMR_D78_STUB_SLEEP:-0}"\n'
                    'i=0\n'
                    'while [ "$i" -lt "${MMR_D78_STUB_LINES:-0}" ]; do\n'
                    '  echo "Close $i: submitted, and a line of about a hundred characters to fill the pipe with '
                    '.............."\n'
                    '  i=$((i+1))\n'
                    'done\n'
                    'echo "Close F: submitted"\n'
                    f'mkdir "{ended}"\n'
                    'exit 1\n')
    path.chmod(0o755)
    return str(path), started, ended


# what the output file has room for -> what the answer ends with
ROOM = {'nothing can be written to it': (0, 'Nothing of its output was kept.'),
        'a write fails after the cancel-all': (len('All open orders cancelled\n'),
                                               'What was kept of its output:\nAll open orders cancelled')}


@pytest.mark.parametrize('line', ACTING)
@pytest.mark.parametrize('room', ROOM)
def test_an_output_file_that_was_made_and_takes_no_write_does_not_end_the_command(wordless_marks_stub, monkeypatch,
                                                                                    tmp_path, room, line):
    """The pin. The file is made - an empty file fits on a full volume - and a
    write to it fails. Until the command was given a pipe, its standard output
    WAS the file: it ended at that write (here: the shell is ended by the
    signal; the real command by an OSError its console does not answer), after
    the cancel-all and before the closes, and the helper answered with the
    empty string. The command runs to its end, and the answer says what became
    of its output and what there is of it."""
    stub, started, ended = wordless_marks_stub
    module = _helpers_over_the_real_subprocess(stub)
    place = tmp_path / 'outputs'
    place.mkdir()
    monkeypatch.setattr(tempfile, 'tempdir', str(place))
    size, kept = ROOM[room]
    with _no_file_grows_past(size):
        answer = asyncio.run(module.MMRHelpers.cli(line))
    assert started.exists(), 'the command was never started'
    assert ended.exists(), f'the command did not run to its end: {answer!r}'
    command = line.split()[0]
    assert answer.startswith(f'`{command}` was started and has ended with exit status 1 (0: it reported no '
                             f'failure). Its output is LOST or incomplete: the output file {place}')
    assert 'could not be written (a write to it failed' in answer and 'do not start it again blindly' in answer
    assert answer.endswith(kept)
    assert list(place.iterdir()) == [] and module._LEFT_RUNNING == []


def test_at_the_end_of_its_budget_a_file_that_takes_no_write_is_said_and_the_command_runs_on(wordless_marks_stub,
                                                                                              monkeypatch, tmp_path):
    """The same file and no time: UNKNOWN, nothing done to the command, and the
    answer says that its output is not being kept - while the command prints
    more than a pipe holds, and runs to its end."""
    stub, started, ended = wordless_marks_stub
    module = _helpers_over_the_real_subprocess(stub)
    place = tmp_path / 'outputs'
    place.mkdir()
    monkeypatch.setattr(tempfile, 'tempdir', str(place))
    monkeypatch.setenv('MMR_D78_STUB_SLEEP', '2')
    monkeypatch.setenv('MMR_D78_STUB_LINES', '3000')
    with _no_file_grows_past(0):
        answer = module._run_cli_to_completion('close-all-positions', '--yes', timeout=1.0)
    ((process, sink),) = module._LEFT_RUNNING
    try:
        assert answer.startswith('UNKNOWN: `close-all-positions` timed out after 1.0s in the helper, ')
        assert f'What it prints is NOT being kept any more: {sink.name} could not be written (' in answer
        assert answer.endswith('Its output until then:\n(nothing)')
        assert process.poll() is None, 'the command was ended by the helper'
        assert process.wait(30) == 1
        assert started.exists() and ended.exists()
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(5)
        sink.close()
        os.unlink(sink.name)


@pytest.mark.parametrize('line', ACTING)
def test_a_copier_that_is_gone_does_not_end_the_command_while_the_helper_lives(wordless_marks_stub, monkeypatch,
                                                                              tmp_path, line):
    """The copier is one more process, and may not be one more way for a
    liquidation to end. It dies as it comes up (here: its program is replaced by
    one that exits) and the command prints more than a pipe holds: with nobody
    at the other end that is a broken pipe at the next line - the stops
    cancelled, the closes not sent. The helper keeps its own end and reads it
    from the moment the copier is gone; the command runs to its end, and the
    answer says that its output was not written."""
    stub, started, ended = wordless_marks_stub
    module = _helpers_over_the_real_subprocess(stub)
    monkeypatch.setattr(module, '_COPIER', 'import sys\nsys.exit(7)\n')
    monkeypatch.setenv('MMR_D78_STUB_SLEEP', '1')            # the copier is gone before the lines come
    monkeypatch.setenv('MMR_D78_STUB_LINES', '3000')         # about 300 kB: more than any pipe holds
    answer = asyncio.run(module.MMRHelpers.cli(line))
    assert started.exists(), 'the command was never started'
    assert ended.exists(), f'the command did not run to its end: {answer!r}'
    assert answer.startswith(f'`{line.split()[0]}` was started and has ended with exit status 1 ')
    assert 'Its output is LOST or incomplete' in answer
    assert 'was not written to its end (the process that writes it ended early, with status 7)' in answer
    assert module._LEFT_RUNNING == []


def test_the_copier_reads_on_while_a_write_to_the_file_does_not_come_back(tmp_path):
    """A volume that HANGS: the write neither fails nor returns (here the "file"
    is a FIFO that nobody reads, and that is full after a few kilobytes). A
    copier that writes where it reads stands still in that write, the pipe
    behind it fills, and the liquidation stands still at its next line. It
    reads on - every write of the command is taken - and when the command has
    ended it gives the write up, says that the output is lost and ends."""
    module = _helpers_over_the_real_subprocess('not-started')
    hangs = tmp_path / 'a-file-on-a-volume-that-hangs'
    os.mkfifo(hangs)
    never_read = os.open(hangs, os.O_RDWR)               # open for writing at once, and never read
    module._COPIER_LAST_WRITE_S = 1.0
    copier, write_end, kept, hears = module._a_stream_that_cannot_fail(never_read)
    os.close(kept)                                       # the copier's end is the only one
    os.set_blocking(hears, True)
    taken = []

    def the_command_prints():
        for _ in range(3000):
            taken.append(os.write(write_end, b'Close F: submitted' + b'.' * 81 + b'\n'))
    try:
        writer = threading.Thread(target=the_command_prints, daemon=True)
        writer.start()
        writer.join(30)
        assert not writer.is_alive(), 'the copier stopped reading: the command stands still at a full pipe'
        assert taken == [100] * 3000
        assert copier.poll() is None
        os.close(write_end)
        write_end = None
        assert copier.wait(15) == module._OUTPUT_LOST
        assert os.read(hears, 100) == b'lost\n'
    finally:
        if write_end is not None:
            os.close(write_end)
        os.close(hears)
        os.close(never_read)
        if copier.poll() is None:
            copier.kill()
            copier.wait(5)


def test_the_copier_reads_to_the_commands_last_word_whatever_becomes_of_the_file(tmp_path):
    """The copier alone, as the process it is, and NOBODY else at its pipe (a
    helper whose process has ended): the file takes ten bytes and no more; the
    signals that end a session are sent to it; and the writer - the command -
    goes on to print more than a pipe holds. Every one of its writes is taken
    (a copier that ended at the failed write, or at a signal, is a broken pipe
    under the liquidation; one that stopped reading is a liquidation that
    stands still). It says that the output is lost, and ends when the writer
    does, with the status for a lost output."""
    module = _helpers_over_the_real_subprocess('not-started')
    out = tmp_path / 'out'
    with open(out, 'w') as output, _no_file_grows_past(10):
        copier, write_end, kept, hears = module._a_stream_that_cannot_fail(output)
    os.close(kept)                                       # the copier's end is the only one
    os.set_blocking(hears, True)
    taken = []

    def the_command_prints():
        for _ in range(3000):
            taken.append(os.write(write_end, b'Close F: submitted' + b'.' * 81 + b'\n'))
    try:
        os.write(write_end, b'0123456789')
        deadline = time.monotonic() + 15
        while out.stat().st_size < 10 and time.monotonic() < deadline:
            time.sleep(0.01)                             # it is up, and past the lines that ignore the signals
        assert out.read_bytes() == b'0123456789'
        for sent in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
            os.kill(copier.pid, sent)
        writer = threading.Thread(target=the_command_prints, daemon=True)
        writer.start()
        writer.join(30)
        assert not writer.is_alive(), 'the copier stopped reading: the command stands still at a full pipe'
        assert taken == [100] * 3000, 'a write of the command failed: the copier is gone'
        assert copier.poll() is None
        os.close(write_end)
        write_end = None
        assert copier.wait(15) == module._OUTPUT_LOST == 3
        assert os.read(hears, 100) == b'lost\n'
        assert out.read_bytes() == b'0123456789'
    finally:
        if write_end is not None:
            os.close(write_end)
        os.close(hears)
        if copier.poll() is None:
            copier.kill()
            copier.wait(5)


def test_the_copier_copies_everything_and_ends_with_0_when_the_file_takes_it(tmp_path):
    module = _helpers_over_the_real_subprocess('not-started')
    out = tmp_path / 'out'
    with open(out, 'w') as output:
        copier, write_end, kept, hears = module._a_stream_that_cannot_fail(output)
    os.close(kept)
    try:
        for _ in range(200):
            os.write(write_end, b'All open orders cancelled\n' * 100)
        os.close(write_end)
        assert copier.wait(30) == 0
        assert os.read(hears, 100) == b''                # ... and it said nothing
    finally:
        os.close(hears)
        if copier.poll() is None:
            copier.kill()
            copier.wait(5)
    assert out.read_bytes() == b'All open orders cancelled\n' * 20000


def test_with_no_copier_to_start_the_command_is_started_all_the_same(marked_stub, monkeypatch, tmp_path):
    """No interpreter to start a copier with: no output file, and the command -
    as with no place for the file."""
    stub, started, ended = marked_stub
    module = _helpers_over_the_real_subprocess(stub)
    place = tmp_path / 'outputs'
    place.mkdir()
    monkeypatch.setattr(tempfile, 'tempdir', str(place))
    monkeypatch.setattr(sys, 'executable', str(Path(stub).parent / 'no-such-interpreter'))
    answer = asyncio.run(module.MMRHelpers.cli('close-all-positions --yes'))
    assert started.exists() and ended.exists() and module._LEFT_RUNNING == []
    assert answer.startswith('`close-all-positions` was started and has ended with exit status 1 ')
    assert 'There is NO output file: the helper could not make one (FileNotFoundError' in answer
    assert list(place.iterdir()) == []                   # the file that was made for it is not left behind


# --------------------------------------------------------------------------- the real command, the real helper

CLOSES = sorted([['F', 'SELL', 100.0], ['BHP', 'BUY', 34.0], ['GOOGL', 'SELL', 7.5]])    # one per position, no other
NO_FILE_TAKES_A_WRITE = ['no file takes a write from the first line', 'no file takes a write from the cancel-all']


@pytest.mark.parametrize('scenario', ['every file takes a write'] + NO_FILE_TAKES_A_WRITE)
def test_the_real_liquidation_sends_every_close_when_no_file_takes_a_write(tmp_path, monkeypatch, scenario):
    """The exit differential of the route, with the real command: the helper's own
    `Popen` starts the real ``main()`` of `close-all-positions --yes` (a process;
    the harness's recording RPC under it; a long, a short, a fractional position
    and two working stops) and, from the first request or from the cancel-all, no
    write to a FILE succeeds in that process. Typed by hand - and through the
    route before this one, which read the command's pipe - that changes nothing:
    one cancel-all, one close per position. With the output file for standard
    output the command ended at its next line: before the cancel-all in the
    first case, and in the second AFTER it, with no close sent. The same
    requests, and the command's own words for an answer (the copier is another
    process: the file takes ITS writes)."""
    result_file = tmp_path / 'asked.json'
    home = tmp_path / 'home'
    home.mkdir()
    for name, value in {'MMR_PYTEST': '1', 'MMR_NO_CONTAINER_PROXY': '1', 'COLUMNS': '400', 'HOME': str(home),
                        'MMR_LOG_DIR': str(tmp_path / 'logs'), 'PYTHONPATH': str(REPO)}.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv('MMR_ROLE', raising=False)
    module = _helpers_over_the_real_subprocess(sys.executable)
    module._py_prefix = lambda: [sys.executable, str(CHILD), str(result_file), scenario]
    module._STARTED_IN = str(REPO)
    answer = asyncio.run(module.MMRHelpers.cli('close-all-positions --yes'))
    assert result_file.exists(), f'the command did not get as far as its handler:\n{answer[-3000:]}'
    asked = json.loads(result_file.read_text())
    assert sorted(asked['orders']) == CLOSES, answer[-3000:]
    assert asked['names'].count('cancel_all') == 1
    assert asked['names'].index('cancel_all') < asked['names'].index('place_order_simple')
    assert 'All open orders cancelled' in answer and module._LEFT_RUNNING == []


# --------------------------------------------------------------------------- a temporary volume that does not answer

@pytest.mark.parametrize('line', ACTING)
@pytest.mark.parametrize('stands_still', ['mkstemp does not return', 'open does not return'])
def test_a_temporary_volume_that_does_not_answer_does_not_hold_the_command_back(marked_stub, monkeypatch, tmp_path,
                                                                                 stands_still, line):
    """The pin. The temporary volume neither fails nor answers: making the output
    file, or opening it, does not return for longer than this test lasts. The
    route before the unit never asked that volume for anything and started the
    command at once; the unit made the file in the thread that starts the
    command, so the liquidation was started when the volume answered - and never
    if it never did. The file is asked for in a thread of its own and waited
    for two seconds at most: the command is started within that, runs to its
    end, and the answer says that there is no output file because the
    directory did not answer. The file that arrives when the volume answers
    after all is removed."""
    stub, started, ended = marked_stub
    module = _helpers_over_the_real_subprocess(stub)
    assert 0 < module._OUTPUT_FILE_WAIT_S <= 2.0
    place = tmp_path / 'outputs'
    place.mkdir()
    monkeypatch.setattr(tempfile, 'tempdir', str(place))
    answers = threading.Event()
    make = tempfile.mkstemp

    def mkstemp(*args, **kwargs):
        if stands_still.startswith('mkstemp'):
            answers.wait(40)
        return make(*args, **kwargs)

    def opened(path, mode='r', *args, **kwargs):
        if mode == 'w' and stands_still.startswith('open'):
            answers.wait(40)
        return open(path, mode, *args, **kwargs)
    monkeypatch.setattr(tempfile, 'mkstemp', mkstemp)
    monkeypatch.setattr(module, 'open', opened, raising=False)       # the module's own `open` only
    called = time.time()
    try:
        answer = asyncio.run(module.MMRHelpers.cli(line))
        took = time.time() - called
        assert started.exists(), 'the command was never started'
        assert started.stat().st_mtime - called < module._OUTPUT_FILE_WAIT_S + 3.0, 'the command waited for the volume'
        assert took < module._OUTPUT_FILE_WAIT_S + 8.0
        assert ended.exists() and module._LEFT_RUNNING == []
        assert answer.startswith(f'`{line.split()[0]}` was started and has ended with exit status 1 (0: it '
                                 f'reported no failure). There is NO output file: the helper could not make one '
                                 f'(the temporary directory did not answer within 2s) and started the command all '
                                 f'the same')
        assert 'do not start it again blindly' in answer
    finally:
        answers.set()                                    # the volume answers after all
        for thread in threading.enumerate():
            if thread.name == 'mmr-liquidation-output-file':
                thread.join(15)
    assert list(place.iterdir()) == []                   # ... and the file that arrived then is not left behind


# --------------------------------------------------------------------------- the last of a command's output

@pytest.fixture
def quick_stub(tmp_path):
    """A stand-in for a liquidation that has nothing to do and says so at once:
    it has ended before the copier's interpreter is up."""
    path = tmp_path / 'quick_liquidation.sh'
    path.write_text('#!/bin/sh\n'
                    'echo "All open orders cancelled"\n'
                    'echo "Closing report: 1 of 3 positions was NOT closed: BHP"\n'
                    'exit 1\n')
    path.chmod(0o755)
    return str(path)


def _threads_but_not(name: str):
    """`threading` for a helper module in which the thread called ``name`` cannot
    be started; every other thread, lock and event is the real one."""
    class Thread(threading.Thread):
        def start(self):
            if self.name == name:
                raise RuntimeError("can't start new thread")
            super().start()
    return type('threading', (), {'Thread': Thread, 'Lock': threading.Lock, 'Event': threading.Event})


@pytest.mark.parametrize('behind_the_copier', ['a thread of the helper', 'no thread to be had'])
def test_a_command_that_ends_at_once_is_answered_with_its_last_line(quick_stub, monkeypatch, tmp_path,
                                                                    behind_the_copier):
    """The command has ended; what it printed is in the pipe, and the copier - a
    process that is still coming up - has not written it to the file. The
    helper waits for the copier's last write before it reads the file (for its
    thread behind the copier; with no thread to be had, for the copier itself).
    Without that wait it read an empty file and answered `It printed nothing`
    after a liquidation whose closing report said that a position was NOT
    closed. Ten times: the answer is the command's own, to its last line."""
    module = _helpers_over_the_real_subprocess(quick_stub)
    place = tmp_path / 'outputs'
    place.mkdir()
    monkeypatch.setattr(tempfile, 'tempdir', str(place))
    if behind_the_copier == 'no thread to be had':
        monkeypatch.setattr(module, 'threading', _threads_but_not('mmr-liquidation-output'))
    answers = [module._run_cli_to_completion('close-all-positions', '--yes', timeout=30) for _ in range(10)]
    assert answers == ['All open orders cancelled\nClosing report: 1 of 3 positions was NOT closed: BHP'] * 10
    assert list(place.iterdir()) == [] and module._LEFT_RUNNING == []


# --------------------------------------------------------------------------- an output file that cannot be READ

@pytest.fixture
def stub_whose_output_file_goes(tmp_path):
    """A stand-in command under which the output file goes away (its volume was
    detached, somebody cleaned the temporary directory): ``(path of the stub, the
    directory the file is made in)``. The copier's writes succeed - it has the
    file open - and the helper is the one that cannot read it."""
    place = tmp_path / 'outputs'
    place.mkdir()
    path = tmp_path / 'liquidation_whose_output_file_goes.sh'
    path.write_text('#!/bin/sh\n'
                    f'rm -f "{place}"/mmr-*.out\n'
                    'echo "All open orders cancelled"\n'
                    'sleep "${MMR_D78_STUB_SLEEP:-0}"\n'
                    'echo "Closing report: 1 of 3 positions was NOT closed: BHP"\n'
                    'exit 1\n')
    path.chmod(0o755)
    return str(path), place


def test_an_output_file_that_cannot_be_read_when_the_command_has_ended_is_said(stub_whose_output_file_goes,
                                                                                monkeypatch):
    """The command ended with status 1 and a closing report; the file that report
    is in cannot be read. Answered `... exit status 1 ... It printed nothing`,
    the agent would take a liquidation that left a position open for one that
    had nothing to say. The answer says that the output is lost, and why."""
    stub, place = stub_whose_output_file_goes
    module = _helpers_over_the_real_subprocess(stub)
    monkeypatch.setattr(tempfile, 'tempdir', str(place))
    answer = module._run_cli_to_completion('close-all-positions', '--yes', timeout=30)
    assert answer.startswith('`close-all-positions` was started and has ended with exit status 1 (0: it reported no '
                             f'failure). Its output is LOST or incomplete: the output file {place}')
    assert 'could not be read (FileNotFoundError' in answer and 'It printed nothing' not in answer
    assert 'look at `orders`, `trades` and `portfolio`' in answer
    assert answer.endswith('Nothing of its output was kept.')
    assert list(place.iterdir()) == [] and module._LEFT_RUNNING == []


def test_an_output_file_that_cannot_be_read_at_the_end_of_the_budget_is_said(stub_whose_output_file_goes,
                                                                              monkeypatch):
    """The same file when the helper stops waiting: the answer does not send the
    agent to a file that is not there - it says that the output is not kept."""
    stub, place = stub_whose_output_file_goes
    module = _helpers_over_the_real_subprocess(stub)
    monkeypatch.setattr(tempfile, 'tempdir', str(place))
    monkeypatch.setenv('MMR_D78_STUB_SLEEP', '3')
    answer = module._run_cli_to_completion('close-all-positions', '--yes', timeout=1.0)
    ((process, sink),) = module._LEFT_RUNNING
    try:
        assert answer.startswith('UNKNOWN: `close-all-positions` timed out after 1.0s in the helper, ')
        assert (f'The helper did NOT end the command: it runs on to its end. What it prints is NOT being kept any '
                f'more: {sink.name} could not be read (FileNotFoundError') in answer
        assert 'everything it prints is in' not in answer and 'do not start the command again' in answer
        assert answer.endswith('Its output until then:\n(nothing)')
        assert process.poll() is None, 'the command was ended by the helper'
        assert process.wait(15) == 1
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(5)
        sink.close()
