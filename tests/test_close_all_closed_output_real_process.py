"""`close-all-positions` whose reader went away, as a REAL process: it ends with
status 1 and says nothing about a broken pipe when the interpreter shuts down.
(Fix unit D78, rule 6 of the brief: "a failed write makes the console quiet and
the exit status 1".)

tests/test_close_all_despite_closed_output.py runs the command in the test's
own process, where the status is what ``main()`` raises. That cannot see what
the interpreter does AFTER ``main()``: it flushes standard output, and text a
``print`` left in the buffer is written then. Written to a closed pipe, the
process ends with status 120 and `Exception ignored ... BrokenPipeError` on
standard error - whatever ``main()`` said. Four lines of the unit exist for
that and no in-process test fails without them:

* the console's own answer to a closed stream points descriptor 1 at devnull
  (text and --json);
* the closing report of a liquidation with a close that was not confirmed, and
  the one after a cancel-all that raised, are written through a helper that
  meets the failure where the report is written (--json: a plain ``print``),
* which for that flushes what it printed.

Each case here starts tests/close_all_closed_output_child.py: the real
``main()`` over the harness's recording RPC, descriptor 1 a pipe whose reader
is closed while the cancel-all is carried out, the interpreter left to end by
itself. Every close is sent in every case - this is about how the process ENDS.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

CHILD = Path(__file__).resolve().parent / 'close_all_closed_output_child.py'
REPO = CHILD.parent.parent
CLOSES = sorted([['F', 'SELL', 100.0], ['BHP', 'BUY', 34.0], ['GOOGL', 'SELL', 7.5]])    # one per position, no other


def _the_command_as_a_process(tmp_path, scenario: str, *flags: str):
    """(exit status, standard error, the requests it made)."""
    result_file = tmp_path / 'asked.json'
    home = tmp_path / 'home'
    home.mkdir()
    environment = {**os.environ, 'MMR_PYTEST': '1', 'MMR_NO_CONTAINER_PROXY': '1', 'COLUMNS': '400',
                   'MMR_LOG_DIR': str(tmp_path / 'logs'), 'HOME': str(home), 'PYTHONPATH': str(REPO)}
    environment.pop('MMR_ROLE', None)
    ended = subprocess.run([sys.executable, str(CHILD), str(result_file), scenario, *flags],
                           stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                           text=True, cwd=str(REPO), env=environment, timeout=300)
    assert result_file.exists(), f'the command did not get as far as its handler:\n{ended.stderr[-3000:]}'
    asked = json.loads(result_file.read_text())
    asked['orders'].sort()
    return ended.returncode, ended.stderr, asked


def _ended_cleanly_with_1(status: int, stderr: str) -> bool:
    return status == 1 and 'BrokenPipeError' not in stderr and 'Exception ignored' not in stderr


def test_the_control_with_a_reader_the_process_ends_with_0(tmp_path):
    status, stderr, asked = _the_command_as_a_process(tmp_path, 'somebody reads')
    assert status == 0 and 'BrokenPipeError' not in stderr
    assert asked['orders'] == CLOSES and asked['names'].count('cancel_all') == 1


@pytest.mark.parametrize('flags', [(), ('--json',)], ids=['text', 'json'])
def test_with_a_close_not_confirmed_and_the_reader_gone_the_process_ends_with_1_and_no_broken_pipe(tmp_path, flags):
    """Text: the first line after the cancel-all cannot be written, and what stays
    in the buffer must not fail a second time at shutdown (descriptor 1 goes to
    devnull). --json: the lines for people go to standard error, so the FIRST
    write to the closed pipe is the one document, a plain ``print`` - which
    fails nowhere until it is flushed. Flushed by the interpreter, that is
    status 120 and a traceback; flushed where it is printed, it is status 1."""
    status, stderr, asked = _the_command_as_a_process(tmp_path, 'one close refused', *flags)
    assert asked['orders'] == CLOSES and asked['names'].count('cancel_all') == 1
    assert _ended_cleanly_with_1(status, stderr), (status, stderr[-2000:])


@pytest.mark.parametrize('flags', [(), ('--json',)], ids=['text', 'json'])
def test_after_a_cancel_all_that_raised_and_the_reader_gone_the_process_ends_with_1_and_no_broken_pipe(tmp_path,
                                                                                                         flags):
    """The other closing report (the cancel-all raised: every close, then one read
    of the orders left working, then the report)."""
    status, stderr, asked = _the_command_as_a_process(tmp_path, 'the cancel-all raised', *flags)
    assert asked['orders'] == CLOSES and asked['names'][-1] == 'get_trades'
    assert _ended_cleanly_with_1(status, stderr), (status, stderr[-2000:])
