"""CLIENT-10 (review of 2026-12-22) with REAL processes: what the script that ends a timed-out backtest
in the container does, and that a helper's command leaves the agent's standard input alone.

It starts processes, so it does not use the agent-surface harness (whose tests are sealed against
that); the helper module is loaded by path. No docker, no stack: `sleep` and `print` only.
"""
from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

HELPERS_PATH = Path(__file__).resolve().parent.parent / 'skills' / 'mmr-skill' / 'scripts' / 'mmr_helpers.py'
_spec = importlib.util.spec_from_file_location('mmr_helpers_with_real_processes', HELPERS_PATH)
helpers = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(helpers)


def _sleeper(ignores_sigint=False):
    code = 'import signal, sys, time\n' + ('signal.signal(signal.SIGINT, signal.SIG_IGN)\n' if ignores_sigint else '')
    child = subprocess.Popen([sys.executable, '-c', code + 'print(1, flush=True)\ntime.sleep(60)'],
                             stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    child.stdout.readline()
    return child


def test_what_carries_the_mark_is_ended_and_nothing_else(tmp_path):
    """The script itself, on real processes; the directory stands for the container's /proc."""
    mark = f'{helpers._MARK}=abc'
    ours, stubborn, of_another, unmarked = _sleeper(), _sleeper(ignores_sigint=True), _sleeper(), _sleeper()
    try:
        for child, said in ((ours, mark), (stubborn, mark), (of_another, mark + 'd'), (unmarked, 'NOTE=' + mark)):
            (tmp_path / str(child.pid)).mkdir()
            (tmp_path / str(child.pid) / 'environ').write_bytes(b'\0'.join([b'HOME=/', said.encode(), b'']))
        ending = subprocess.Popen(['sh', '-c', helpers._END_WHAT_IS_MARKED, 'sh', mark, str(tmp_path)])
        assert ours.wait(20) != 0
        ending.wait(40)
        assert stubborn.wait(20) == -9
        assert of_another.poll() is None and unmarked.poll() is None
    finally:
        for child in (ours, stubborn, of_another, unmarked):
            child.kill(), child.wait(), child.stdout.close()


def test_a_helpers_command_does_not_read_the_agents_standard_input():
    agent = ('import sys, importlib.util\n'
             f'spec = importlib.util.spec_from_file_location("h", {str(HELPERS_PATH)!r})\n'
             'h = importlib.util.module_from_spec(spec); spec.loader.exec_module(h); h._exec_mode_cache = "host"\n'
             'read = h._invoke([sys.executable, "-c", "import sys; print(repr(sys.stdin.read()))"], 60).stdout\n'
             'print("command:", read.strip()); print("agent:", repr(sys.stdin.readline()))')
    ran = subprocess.run([sys.executable, '-c', agent], input='the next line\n', capture_output=True, text=True, timeout=120)
    assert ran.stdout.splitlines() == ["command: ''", "agent: 'the next line\\n'"], ran.stderr
