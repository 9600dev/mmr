"""The bash watchdog held to its specification in Python.

``scripts/ib_gateway_watchdog.sh`` decides whether the gateway container is
restarted; ``trader/trading/gateway_recovery.py`` says what it must decide
(``parse`` / ``effective_policy`` / ``watchdog_step`` / ``watchdog_gate``).
Two implementations of one rule drift unless something holds them together.
Three things do, and this file is two of them:

1. the texts they must agree on are compared AS TEXT: the statement's pattern,
   the constants, and the two lines the watchdog writes for trader_service;
2. a differential test: a good run of three to five checks with up to two
   faults injected, the real script's exit code and published verdict against
   the model's. A SAMPLER, not the guard - faults are injected into a good run
   because a uniformly random history almost never reaches a restart;
3. (elsewhere) the table cases of ``tests/test_ib_gateway_watchdog_session.py``,
   one or more per gate, each tied to a named wrong script in
   ``scripts/watchdog_shell_mutants.py``. Those are the guard.

``MMR_WATCHDOG_DIFF_SEEDS`` sets how many histories are compared (default 30;
60 took about 100 s when the design was tested).
"""

from __future__ import annotations

import os
import random
import sys

import pytest

from gateway_statements import BOOT, NOW, OTHER_BOOT, lost_run, statement
from gateway_watchdog_sandbox import REPOSITORY_WATCHDOG, Guard, said
from trader.trading import gateway_marker, gateway_recovery as gr

pytestmark = pytest.mark.skipif(sys.platform == 'win32', reason='bash script')

SCRIPT = REPOSITORY_WATCHDOG.read_text()


# ---------------------------------------------------------------- one text, compared as text

def test_the_shell_and_the_module_use_one_pattern():
    line = next(line for line in SCRIPT.splitlines() if line.startswith("UPSTREAM_RE='"))
    assert line == "UPSTREAM_RE='^" + gr.STATEMENT_PATTERN + "$'"


def test_the_script_s_constants_are_the_module_s():
    def constant(name):
        line = next(line for line in SCRIPT.splitlines() if line.startswith(name + '='))
        return int(line.split('=', 1)[1].split()[0])
    assert constant('UPSTREAM_CHECKS') == gr.WATCH_CHECKS == 3
    assert constant('UPSTREAM_REACH_CHECKS') == gr.REACH_CHECKS == 2
    assert constant('UPSTREAM_MAX_AGE') == gr.STATEMENT_MAX_AGE_S == 120
    assert constant('RESTART_COOLDOWN') == gr.RESTART_COOLDOWN_S == 1800
    assert constant('CHECK_INTERVAL') == 300 and constant('FAIL_THRESHOLD') == 3
    assert constant('UPSTREAM_REACH_TIMEOUT') == 5
    assert constant('DRILL_INTERVAL_MIN') == 45 > 30                    # above trader_service's 30 s pulse
    # the one-story bounds are written out in the script
    assert '[ "$st_need" -lt 60 ] || [ "$st_need" -gt 86400 ]' in SCRIPT
    assert (gr.NEED_MIN_S, gr.NEED_MAX_S) == (60, 86_400)
    assert '[ "${#line}" -gt 200 ]' in SCRIPT


def test_the_script_names_the_files_the_trader_writes_and_reads():
    for name, constant in (('UPSTREAM_FILE', gateway_marker.STATEMENT_FILE), ('HOLD_FILE', gateway_marker.HOLD_FILE),
                           ('WATCHDOG_FILE', gateway_marker.WATCHDOG_FILE), ('RESTART_LOG', gateway_marker.RESTART_LOG)):
        assert f'{name}=$STATE_DIR/{constant} ' in SCRIPT, name
    assert gateway_marker.DEFAULT_DIRECTORY.endswith('/tws_settings/.mmr-recovery')
    assert 'STATE_DIR=${2:-${TWS_SETTINGS_PATH:-/home/ibgateway/tws_settings}/.mmr-recovery}' in SCRIPT


def test_the_trader_s_silence_limit_is_three_of_the_watchdog_s_checks():
    assert gateway_marker.WATCHDOG_SILENT_CHECKS == gr.WATCH_CHECKS == 3


# What the monitor writes for trader_service: each scenario ends on one verdict.
_ECHOES = {
    'started': dict(statements=[None], checks=0),
    'off': dict(statements=[None], policy='off'),
    'no-statement': dict(statements=[None]),
    'invalid': dict(statements=['junk\n']),
    'foreign': dict(statements=lost_run(1, mode='live')),
    'stale': dict(statements=[statement(seq=1, at=NOW - 500)]),
    'clock': dict(statements=lost_run(1), now=None),
    'says-ok': dict(statements=[statement(state='ok', seq=1)]),
    'says-down': dict(statements=[statement(state='down', seq=1)]),
    'says-partial': dict(statements=[statement(state='partial', seq=1)]),
    'counting': dict(statements=lost_run(2)),
    'held': dict(statements=lost_run(3), holds=[True]),
    'unreachable': dict(statements=lost_run(3), reach=[1]),
    'reach-unknown': dict(statements=lost_run(3), reach=[127]),
    'settling': dict(statements=lost_run(3), reach=[1, 1, 0]),
    'bad-restart-state': dict(statements=lost_run(3), stamp='junk\n'),
    'cooldown': dict(statements=lost_run(3), stamp=f'{NOW - 5}\n'),
    'would-restart': dict(statements=lost_run(3, mode='live'), mode='live'),
    'restart-requested': dict(statements=lost_run(3)),
    'api-port-closed': dict(statements=[None], codes=[1]),
    'probe-unavailable': dict(statements=[None], codes=[2]),
}


@pytest.mark.parametrize('verdict', sorted(_ECHOES))
def test_the_state_the_monitor_publishes_is_the_line_the_trader_reads(tmp_path, verdict):
    """``watchdog_state`` is written by bash and read by ``parse_watchdog_state``.
    A line the reader refused would make trader_service say "NO gateway
    watchdog is reading it" beside a monitor that is."""
    guard = Guard(tmp_path)
    scenario = dict(_ECHOES[verdict])
    stamp = scenario.pop('stamp', None)
    if stamp is not None:
        guard.stamp.write_text(stamp)
    result, _ = guard.run(scenario.pop('statements'), **scenario)
    state = gateway_marker.parse_watchdog_state(guard.echo.read_text())
    assert state is not None, guard.echo.read_text() + said(result)
    assert state.verdict == verdict, said(result)
    policy = gr.effective_policy(scenario.get('mode', 'paper'), False, scenario.get('policy') or '', '')
    assert (state.gateway, state.policy, state.reason) == (scenario.get('mode', 'paper'), policy.policy, policy.reason)
    assert state.interval == 300 and 0 <= state.checks <= 3
    assert state.at == (0 if scenario.get('now', NOW) is None else NOW)


def test_the_restart_record_is_the_line_the_trader_reads(tmp_path):
    guard = Guard(tmp_path)
    statements = lost_run(3)
    assert guard.run(statements)[0].returncode == 42
    record = gateway_marker.last_restart_record(guard.restart_log.read_text())
    assert record == gateway_marker.RestartRecord(NOW, 'upstream', 'restart', 'paper', statements[2].strip())
    assert gr.parse(record.statement + '\n') == gr.parse(statements[2])             # verbatim
    guard.stamp.unlink()
    assert guard.run([None] * 3, codes=[1, 1, 1], now=NOW + 7)[0].returncode == 42
    port = gateway_marker.last_restart_record(guard.restart_log.read_text())
    assert port == gateway_marker.RestartRecord(NOW + 7, 'api-port', 'restart', 'paper', '-')
    assert int(guard.stamp.read_text()) == port.at                                  # the stamp of the same request
    # report mode: a line that is NOT a restart
    (tmp_path / 'live').mkdir()
    live = Guard(tmp_path / 'live')
    assert live.run(lost_run(3, mode='live'), mode='live')[0].returncode == 0
    text = live.restart_log.read_text()
    assert gateway_marker.last_restart_record(text) is None
    would = gateway_marker.last_restart_record(text, action='would-restart')
    assert (would.cause, would.gateway, would.at) == ('upstream', 'live', NOW)


# ---------------------------------------------------------------- the shell against the model

FAULTS = ['none', 'none', 'absent', 'garbage', 'nul', 'ok', 'partial', 'stale', 'future', 'foreign', 'other-boot',
          'other-spell', 'frozen', 'immature', 'port-closed', 'probe-broken', 'hold', 'unreachable', 'reach-unknown']
STAMPS = [None, None, None, f'{NOW - 1800}\n', f'{NOW - 1799}\n', f'{NOW + 9}\n', 'junk\n', '']
POLICY_ENVS = [('paper', None, None)] * 4 + [('paper', 'report', None), ('paper', 'off', None), ('live', None, None),
                                               ('live', None, '1'), ('paper', 'bogus', None)]


def _case(seed):
    """The faults are drawn; the stamp and the policy environment are dealt in
    turn (8 and 9 of them: every pair comes up within 72 seeds), so a short run
    still meets each of them."""
    rng = random.Random(seed)
    checks = rng.choice([3, 4, 4, 5])
    faults = ['none'] * checks
    for _ in range(rng.choice([0, 0, 1, 1, 2])):
        faults[rng.randrange(checks)] = rng.choice(FAULTS)
    stamp = STAMPS[seed % len(STAMPS)]
    mode, raw, arm = POLICY_ENVS[seed % len(POLICY_ENVS)]
    return checks, faults, stamp, mode, raw, arm


def _world(faults, mode):
    """Per check: (statement text or None, probe code, hold, reach code)."""
    rows, seq = [], 10
    for index, fault in enumerate(faults):
        seq += 10
        held = 700 + 300 * index
        kw = dict(seq=seq, held=held, mode=mode)
        text, code, hold, reach = statement(**kw), 0, False, 0
        if fault == 'absent':
            text = None
        elif fault == 'garbage':
            text = statement(**kw).replace('held=', 'held=-')
        elif fault == 'nul':
            text = statement(**kw) + '\x00'
        elif fault == 'ok':
            text = statement(state='ok', seq=seq, mode=mode)
        elif fault == 'partial':
            text = statement(state='partial', **kw)
        elif fault == 'stale':
            text = statement(at=NOW - 121, **kw)
        elif fault == 'future':
            text = statement(at=NOW + 121, **kw)
        elif fault == 'foreign':
            text = statement(seq=seq, held=held, mode='live' if mode == 'paper' else 'paper')
        elif fault == 'other-boot':
            text = statement(boot=OTHER_BOOT, **kw)
        elif fault == 'other-spell':
            text = statement(spell=2, **kw)
        elif fault == 'frozen':
            seq -= 10
            text = statement(seq=seq, held=held, mode=mode)
        elif fault == 'immature':
            text = statement(seq=seq, held=599, mode=mode)
        elif fault == 'port-closed':
            code = 1
        elif fault == 'probe-broken':
            code = 2
        elif fault == 'hold':
            hold = True
        elif fault == 'unreachable':
            reach = 1
        elif fault == 'reach-unknown':
            reach = 127
        rows.append((text, code, hold, reach))
    return rows


def _model(rows, stamp, mode, raw, arm):
    """(exit code, last verdict, the reach probes that are made) by the reference model."""
    policy = gr.effective_policy(mode, False, raw or '', arm or '')
    watch, failures, verdict, probes = gr.NO_WATCH, 0, 'started', []
    for text, code, hold, reach_code in rows:
        if code == 1:
            failures += 1
            watch, verdict = gr.NO_WATCH, 'api-port-closed'
            # The API-port trigger enters the same block the gate models:
            # stamp, clock, cooldown - and no hold, reach or policy.
            if failures >= 3 and gr.watchdog_gate('restart', False, True, gr.REACH_CHECKS, stamp, NOW) == 'restart':
                return 42, verdict, probes
            continue
        failures = 0
        if code != 0:
            watch, verdict = gr.NO_WATCH, 'probe-unavailable'
            continue
        if policy.policy == 'off':
            verdict = 'off'
            continue
        reach = {0: True, 1: False}.get(reach_code)
        watch, verdict = gr.watchdog_step(watch, text is not None, gr.parse(text) if text is not None else None,
                                          NOW, mode, reach)
        if verdict in ('counting', 'due'):
            probes.append(reach_code)
        if verdict != 'due':
            continue
        verdict = gr.watchdog_gate(policy.policy, hold, reach, watch.reach_ok, stamp, NOW)
        if verdict == 'restart':
            return 42, 'restart-requested', probes
    return 0, verdict, probes


@pytest.mark.parametrize('seed', range(int(os.environ.get('MMR_WATCHDOG_DIFF_SEEDS', '30'))))
def test_the_real_script_agrees_with_the_reference_model(tmp_path, seed):
    checks, faults, stamp, mode, raw, arm = _case(seed)
    rows = _world(faults, mode)
    guard = Guard(tmp_path)
    if stamp is not None:
        guard.stamp.write_text(stamp)
    # The sandbox applies a hold from the check it is first set at; make the model see the same.
    holds, sticky = [], False
    for _, _, hold, _ in rows:
        sticky = sticky or hold
        holds.append(sticky)
    rows = [(text, code, holds[index], reach) for index, (text, code, _, reach) in enumerate(rows)]
    expected_code, expected_verdict, probes = _model(rows, stamp, mode, raw, arm)
    result, events = guard.run([row[0] for row in rows], codes=[row[1] for row in rows], holds=holds,
                               reach=probes or [0], mode=mode, policy=raw, live_arm=arm)
    context = f'seed {seed}: {faults} stamp={stamp!r} {mode}/{raw}/{arm}\n{said(result)}'
    assert result.returncode == expected_code, context
    assert guard.echo_fields()['verdict'] == expected_verdict, context
    # one reach probe per check the model says counts, no more and no fewer
    assert sum(row[0] == 'reach' for row in events) == len(probes), context
    if expected_code == 42:
        assert guard.stamp.read_text() == f'{NOW}\n', context               # the cooldown is reserved first
    elif stamp is None:
        assert not guard.stamp.exists(), context                            # nothing was spent
    else:
        assert guard.stamp.read_text() == stamp, context                    # what was there is untouched


def test_the_sampler_reaches_what_it_is_for():
    """A differential test that never sees a restart, a refusal or a count
    compares nothing. Over the default seeds the MODEL must visit all of them."""
    seen = set()
    for seed in range(30):
        _checks, faults, stamp, mode, raw, arm = _case(seed)
        rows = _world(faults, mode)
        code, verdict, _ = _model([(t, c, False, r) for t, c, _h, r in rows], stamp, mode, raw, arm)
        seen.add('exit-42' if code == 42 else verdict)
    assert {'exit-42', 'would-restart', 'counting', 'cooldown'} <= seen, seen
    assert len(seen) >= 8, seen
