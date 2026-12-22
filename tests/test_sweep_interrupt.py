"""Ctrl-C during `mmr sweep run`.

A terminal sends the signal to the whole foreground process group, so it
reached the children too: each died of its own KeyboardInterrupt while the
command said "waiting for in-flight jobs to finish". The first Ctrl-C now stops
nothing that is running, and the second one stops it.

Each test runs the real sweep loop in a session of its own, with a stand-in
for the child `mmr backtest`, and signals that session's process group the way
a terminal does.
"""

import json
import os
import signal
import subprocess
import sys
import time

import pytest

PARENT = '''
import json, signal, sys
from types import SimpleNamespace
from trader import mmr_cli as cli
from trader.container import Container
from trader.data.backtest_store import BacktestStore

stub, scratch = sys.argv[1:]
sys.executable = stub
database = scratch + '/main.duckdb'
Container.instance = classmethod(lambda cls: SimpleNamespace(config=lambda: {
    'duckdb_path': database, 'history_duckdb_path': database, 'universe_library': 'Universes'}))
before = signal.getsignal(signal.SIGINT)
cli._handle_sweep_run(cli.build_parser().parse_args(
    ['sweep', 'run', scratch + '/manifest.yaml', '--skip-freshness']))
sweep = BacktestStore(database).get_sweep(1)
json.dump({'status': sweep.status, 'successful': sweep.n_runs_successful,
           'handler_restored': signal.getsignal(signal.SIGINT) is before},
          open(scratch + '/record.json', 'w'))
'''

MANIFEST = '''
sweeps:
  - {name: n, strategy: s.py, class: C, conids: [1], days: 1, bar_size: 1 day,
     concurrency: 2, param_grid: {A: [1, 2, 3, 4]}}
'''


class Sweep:
    """The sweep command, and what its stand-in children leave behind."""

    def __init__(self, tmp_path, child_seconds):
        self.dir, self.out = tmp_path / 'children', tmp_path / 'record.json'
        self.dir.mkdir()
        (tmp_path / 'manifest.yaml').write_text(MANIFEST)
        stub = tmp_path / 'child.sh'
        stub.write_text('#!/bin/sh\n'
                        f'touch "{self.dir}/started.$$"\n'
                        f'sleep {child_seconds}\n'
                        f'touch "{self.dir}/finished.$$"\n'
                        'echo \'{"data": {"summary": {"run_id": 5}}}\'\n')
        stub.chmod(0o755)
        self.log = open(tmp_path / 'parent.log', 'w+')
        self.process = subprocess.Popen(
            [sys.executable, '-c', PARENT, str(stub), str(tmp_path)], start_new_session=True,
            env={**os.environ, 'HOME': str(tmp_path)}, stdout=self.log, stderr=self.log,
            stdin=subprocess.DEVNULL)

    def count(self, what):
        return len(list(self.dir.glob(f'{what}.*')))

    def said(self):
        with open(self.log.name) as text:
            return ' '.join(text.read().split())

    def wait_for(self, condition, seconds=60):
        end = time.monotonic() + seconds
        while not condition():
            assert self.process.poll() is None and time.monotonic() < end, self.said()
            time.sleep(0.05)

    def ctrl_c(self):
        os.killpg(self.process.pid, signal.SIGINT)

    def record(self, seconds=60):
        assert self.process.wait(timeout=seconds) == 0, self.said()
        return json.loads(self.out.read_text())


@pytest.fixture
def sweep(tmp_path):
    started = []

    def start(child_seconds):
        started.append(Sweep(tmp_path, child_seconds))
        started[0].wait_for(lambda: started[0].count('started') >= 2)
        return started[0]

    yield start
    for one in started:
        subprocess.run(['pkill', '-f', str(one.dir.parent)], check=False)
        if one.process.poll() is None:
            one.process.kill()
        one.process.wait()
        one.log.close()


def test_the_first_ctrl_c_lets_the_running_children_finish_and_starts_no_more(sweep):
    run = sweep(child_seconds=2)
    run.ctrl_c()
    record = run.record()
    assert run.count('started') == run.count('finished') == 2
    assert record['status'] == 'cancelled' and record['successful'] == 2
    assert 'waiting for in-flight jobs to finish' in run.said()


def test_the_second_ctrl_c_stops_them(sweep):
    run = sweep(child_seconds=600)
    run.ctrl_c()
    run.wait_for(lambda: 'waiting for in-flight jobs' in run.said())
    run.ctrl_c()
    record = run.record(seconds=30)
    assert run.count('finished') == 0
    assert record['status'] == 'cancelled' and record['successful'] == 0
    assert 'stopping 2 running job(s)' in run.said()


def test_the_handler_does_not_outlive_the_sweep(sweep):
    """At the prompt it would answer the next Ctrl-C for a sweep that is over."""
    assert sweep(child_seconds=0).record()['handler_restored'] is True
