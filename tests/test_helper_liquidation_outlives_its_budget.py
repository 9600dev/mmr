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
* what it printed after the helper returned is in the file.

Because it starts a process it does not use the agent-surface harness (whose
tests are sealed against exactly that): the helper module is loaded here, by
path, with its real subprocess layer and the stub where `uv run` would be.
Nothing of the stack can be reached: the only command is the stub.
"""
from __future__ import annotations

import importlib.util
import os
import stat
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
