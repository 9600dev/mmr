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
  and the answer says that there is no output file.

Because it starts a process it does not use the agent-surface harness (whose
tests are sealed against exactly that): the helper module is loaded here, by
path, with its real subprocess layer and the stub where `uv run` would be.
Nothing of the stack can be reached: the only command is the stub.
"""
from __future__ import annotations

import asyncio
import importlib.util
import os
import stat
import tempfile
import time
from pathlib import Path

import pytest

HELPERS_PATH = Path(__file__).resolve().parent.parent / 'skills' / 'mmr-skill' / 'scripts' / 'mmr_helpers.py'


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
