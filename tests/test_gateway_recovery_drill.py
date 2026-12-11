"""scripts/gateway_recovery_drill.py: the stand-in statement writer of the paper drill.

It exists to make the REAL watchdog restart the PAPER gateway on purpose. So
what matters is what it refuses: a live gateway, a real directory nobody
confirmed, a directory that is not there.
"""

from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from gateway_statements import NOW
from gateway_watchdog_sandbox import Guard, said
from trader.trading import gateway_recovery as gr

ROOT = Path(__file__).resolve().parents[1]
DRILL = ROOT / 'scripts' / 'gateway_recovery_drill.py'


def _run(*arguments, timeout=120):
    env = {**os.environ, 'MMR_LOG_DIR': os.environ['MMR_LOG_DIR']}
    return subprocess.run([sys.executable, str(DRILL), *map(str, arguments)], capture_output=True, text=True,
                          timeout=timeout, env=env)


def _watchdog_state(directory, gateway='paper', policy='restart', reason='armed'):
    (directory / 'watchdog_state').write_text(
        f'mmr-watchdog-v1 at={int(time.time())} gateway={gateway} policy={policy} reason={reason} interval=300 '
        'checks=0 verdict=no-statement\n')


def test_it_writes_advancing_lost_statements_for_a_paper_gateway(tmp_path):
    # Three seconds for at least two statements: the count is asserted below,
    # and one write must not be able to use up the whole run on a busy disk.
    result = _run('--dir', tmp_path, '--seconds', '3', '--interval', '0.5', '--held', '700', '--need', '600')
    assert result.returncode == 0, said(result)
    statement = gr.parse((tmp_path / 'upstream_state').read_text())
    assert statement is not None
    assert (statement.state, statement.mode, statement.spell, statement.need) == ('lost', 'paper', 1, 600)
    assert statement.seq >= 2 and 700 <= statement.held <= 760
    assert abs(statement.at - time.time()) < 60 and statement.since == statement.at - statement.held
    lines = [line for line in result.stdout.splitlines() if line.startswith('seq ')]
    assert len(lines) == statement.seq and lines[0].startswith('seq 1 held 700s  watchdog: no state file')
    assert sorted(path.name for path in tmp_path.iterdir()) == ['upstream_state']     # nothing else, no litter


def test_off_linux_it_says_that_the_gateway_container_cannot_read_what_it_writes(tmp_path):
    """Paper gateway, 2026-12-12: run on the macOS host the stand-in never got the watchdog past
    one check - the container read `No such file` for a statement the host had just replaced.
    The tool says so wherever that can happen, and says nothing where it cannot."""
    result = _run('--dir', tmp_path, '--seconds', '0.2', '--interval', '0.1')
    assert result.returncode == 0, said(result)
    warned = 'Run the drill inside the mmr container' in result.stderr
    assert warned == (sys.platform != 'linux')


def test_it_never_creates_the_directory(tmp_path):
    result = _run('--dir', tmp_path / 'absent', '--seconds', '0.2', '--restart-the-paper-gateway')
    assert result.returncode == 2 and 'does not exist (the gateway watchdog creates it)' in result.stderr
    assert not (tmp_path / 'absent').exists()


@pytest.mark.parametrize('file', ['last_restart', 'watchdog_state'])
def test_a_real_recovery_directory_needs_the_flag_that_says_what_will_happen(tmp_path, file):
    if file == 'watchdog_state':
        _watchdog_state(tmp_path)
    else:
        (tmp_path / file).write_text('1796000000\n')
    result = _run('--dir', tmp_path, '--seconds', '0.2')
    assert result.returncode == 2, said(result)
    assert 'will RESTART THE PAPER GATEWAY. Pass --restart-the-paper-gateway to go on.' in result.stderr
    assert not (tmp_path / 'upstream_state').exists()
    result = _run('--dir', tmp_path, '--seconds', '0.3', '--interval', '0.1', '--restart-the-paper-gateway')
    assert result.returncode == 0, said(result)
    assert gr.parse((tmp_path / 'upstream_state').read_text()).mode == 'paper'
    if file == 'watchdog_state':
        assert 'watchdog: restart/armed checks=0 verdict=no-statement' in result.stdout


@pytest.mark.parametrize('gateway,policy,reason', [('live', 'report', 'live-not-armed'), ('live', 'restart', 'armed'),
                                                   ('both', 'off', 'dual-mode'), ('unknown', 'off', 'unknown-mode')])
def test_it_refuses_a_watchdog_that_is_not_on_a_paper_gateway(tmp_path, gateway, policy, reason):
    _watchdog_state(tmp_path, gateway, policy, reason)
    result = _run('--dir', tmp_path, '--seconds', '0.2', '--restart-the-paper-gateway')
    assert result.returncode == 2, said(result)
    assert f'runs on a {gateway} gateway: refusing' in result.stderr
    assert not (tmp_path / 'upstream_state').exists()


def test_it_refuses_when_it_cannot_tell_which_gateway_reads_the_directory(tmp_path):
    (tmp_path / 'watchdog_state').write_text('something else\n')
    result = _run('--dir', tmp_path, '--seconds', '0.2', '--restart-the-paper-gateway')
    assert result.returncode == 2 and 'is not a watchdog state line' in result.stderr
    assert not (tmp_path / 'upstream_state').exists()


@pytest.mark.parametrize('arguments', [('--need', '59'), ('--need', '86401'), ('--held', '-1'), ('--interval', '0')])
def test_it_refuses_numbers_the_statement_could_not_carry(tmp_path, arguments):
    result = _run('--dir', tmp_path, '--seconds', '0.2', *arguments)
    assert result.returncode == 2 and not (tmp_path / 'upstream_state').exists()


def test_there_is_no_way_to_ask_it_for_a_live_statement(tmp_path):
    """The whole of its safety on live is ``mode=paper``: a live gateway's
    watchdog refuses a statement for another mode (last test below)."""
    options = _run('--help').stdout
    assert '--mode' not in options and '--live' not in options
    env = {**os.environ, 'TRADING_MODE': 'live', 'MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE': '1'}
    result = subprocess.run([sys.executable, str(DRILL), '--dir', str(tmp_path), '--seconds', '0.2', '--interval',
                             '0.1'], capture_output=True, text=True, timeout=120, env=env)
    assert result.returncode == 0, said(result)
    assert gr.parse((tmp_path / 'upstream_state').read_text()).mode == 'paper'


def test_the_real_watchdog_counts_the_stand_in_s_statements_and_restarts(tmp_path, monkeypatch):
    """The drill, without a gateway: one run of the stand-in, its statement
    read by the real script at three checks five minutes apart."""
    guard = Guard(tmp_path)
    spec = importlib.util.spec_from_file_location('gateway_recovery_drill', DRILL)
    drill = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(drill)
    clock = {'mono': 5000.0, 'wall': float(NOW)}
    texts = []

    def between_two_checks(seconds):
        texts.append(guard.marker.read_text())                 # what a check five minutes apart would read
        clock['mono'] += 300
        clock['wall'] += 300
    monkeypatch.setattr(drill.time, 'monotonic', lambda: clock['mono'])
    monkeypatch.setattr(drill.time, 'time', lambda: clock['wall'])
    monkeypatch.setattr(drill.time, 'sleep', between_two_checks)
    assert drill.main(['--dir', str(guard.state), '--seconds', '900']) == 0
    monkeypatch.undo()
    assert len(texts) == 3
    statements = [gr.parse(text) for text in texts]
    assert [s.seq for s in statements] == [1, 2, 3] and [s.held for s in statements] == [700, 1000, 1300]
    assert len({s.boot for s in statements}) == 1 and {s.mode for s in statements} == {'paper'}

    result, _ = guard.run(texts, now=[NOW, NOW + 300, NOW + 600])
    assert result.returncode == 42, said(result)
    assert f'spell {statements[0].boot[:8]}/1' in said(result) and 'lost 1300s; 3 checks' in said(result)
    # ... and the same statements leave an armed LIVE gateway alone
    (tmp_path / 'live').mkdir()
    live = Guard(tmp_path / 'live')
    result, _ = live.run(texts, now=[NOW, NOW + 300, NOW + 600], mode='live', live_arm='1')
    assert result.returncode == 0 and 'is from a paper trader_service and this gateway is live' in said(result)
    assert not live.stamp.exists()
