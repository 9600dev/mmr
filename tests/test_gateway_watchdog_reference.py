"""The bash watchdog held to its specification in Python.

``scripts/ib_gateway_watchdog.sh`` decides whether the gateway container is
restarted; ``trader/trading/gateway_recovery.py`` says what it must decide
(``parse`` / ``effective_policy`` / ``watchdog_step`` / ``watchdog_gate``).
Two implementations of one rule drift unless something holds them together.
Three things do, and this file is two of them:

1. the texts they must agree on are compared AS TEXT: the statement's pattern,
   the constants, and the two lines the watchdog writes for trader_service;
2. a differential test: a good run of three to five checks with up to three
   faults injected (two drawn, one dealt) - in the statement, the API-port
   probe, the hold, reachability, the gateway's clock - the real script's exit
   code and what it publishes after EVERY check - the verdict and the count -
   against the model's. A SAMPLER, not the guard - faults are injected into a
   good run because a uniformly random history almost never reaches a restart;
3. (elsewhere) the table cases of ``tests/test_ib_gateway_watchdog_session.py``,
   one or more per gate, each tied to a named wrong script in
   ``scripts/watchdog_shell_mutants.py``. Those are the guard.

``MMR_WATCHDOG_DIFF_SEEDS`` sets how many histories are compared (default 30;
60 took about 100 s when the design was tested).
"""

from __future__ import annotations

import os
import random
import re
import sys

import pytest

from gateway_statements import BOOT, GATES_IN_ORDER, NOW, OTHER_BOOT, REASONS_IN_ORDER, lost_run, statement
from gateway_watchdog_sandbox import REPOSITORY_WATCHDOG, Guard, said
from trader import mmr_cli
from trader.trading import gateway_marker, gateway_recovery as gr, trading_runtime as runtime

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
    'restart-state-unavailable': dict(statements=lost_run(3), no_stamp_file=True),
    'would-restart': dict(statements=lost_run(3, mode='live'), mode='live'),
    'restart-requested': dict(statements=lost_run(3)),
    'api-port-closed': dict(statements=[None], codes=[1]),
    'probe-unavailable': dict(statements=[None], codes=[2]),
}


def test_every_verdict_the_script_can_publish_has_a_scenario_here():
    """The scenarios above are every verdict there is: read from the script,
    not from a list kept beside it. (`restart-state-unavailable` was missing
    until 2026-12-11, and with it the one test of that refusal.)"""
    published = set(re.findall(r'upstream_verdict=([a-z-]+)', SCRIPT))
    published |= set(re.findall(r'upstream_forget ([a-z-]+)', SCRIPT))
    published |= set(re.findall(r'declined ([a-z-]+)', SCRIPT))
    assert 'upstream_forget "says-$st_state"' in SCRIPT
    published |= {'says-ok', 'says-down', 'says-partial'}
    assert 'due' in published
    published.discard('due')                # internal: replaced before anything is published
    assert published == set(_ECHOES)
    # ... and trader_service has decided what each of them means for a
    # statement that is due: what it tells the operator the watchdog will do
    # is read from this verdict (Trader._gateway_prospect).
    assert set(gateway_marker.WATCHDOG_VERDICTS) == published


@pytest.mark.parametrize('verdict', sorted(_ECHOES))
def test_the_state_the_monitor_publishes_is_the_line_the_trader_reads(tmp_path, monkeypatch, verdict):
    """``watchdog_state`` is written by bash and read by ``parse_watchdog_state``.
    A line the reader refused would make trader_service say "NO gateway
    watchdog is reading it" beside a monitor that is.

    READ means all the way to what the operator is told, not only parsed.
    Final review of 2026-12-11: the line of a monitor whose clock cannot be
    read parsed (``at=0``) and was then taken for a line from 1970 - and the
    trader said exactly that sentence, and `mmr verify` advised restarting
    the gateway container to load a monitor that was running."""
    guard = Guard(tmp_path)
    scenario = dict(_ECHOES[verdict])
    stamp = scenario.pop('stamp', None)
    if stamp is not None:
        guard.stamp.write_text(stamp)
    if scenario.pop('no_stamp_file', False):
        guard.break_stamp_mktemp()
    result, _ = guard.run(scenario.pop('statements'), **scenario)
    state = gateway_marker.parse_watchdog_state(guard.echo.read_text())
    assert state is not None, guard.echo.read_text() + said(result)
    assert state.verdict == verdict, said(result)
    policy = gr.effective_policy(scenario.get('mode', 'paper'), False, scenario.get('policy') or '', '')
    assert (state.gateway, state.policy, state.reason) == (scenario.get('mode', 'paper'), policy.policy, policy.reason)
    assert state.interval == 300 and 0 <= state.checks <= 3
    no_clock = scenario.get('now', NOW) is None
    assert state.at == (0 if no_clock else NOW)
    # ... and what trader_service then tells the operator, twelve seconds
    # after the monitor wrote it: whatever the monitor concluded, it is
    # running - it has just said this - so the trader's word is never that
    # nobody is reading; and a line the monitor could not put a time on is
    # said as that.
    trader = object.__new__(runtime.Trader)
    trader._gateway_seen = {'error': None, 'watchdog': guard.echo.read_text(), 'restart_log': None,
                            'hold': guard.hold.exists()}
    monkeypatch.setattr(runtime.time, 'time', lambda: NOW + 12.0)
    prospect = trader._gateway_prospect()
    assert 'NO gateway watchdog is reading it' not in prospect, prospect
    assert (prospect == gateway_marker.WATCHDOG_NO_CLOCK) is no_clock, prospect
    block = {'state': 'ok', 'statement': 'written', 'hold': guard.hold.exists(), 'prospect': prospect,
             'watchdog': dict(state._asdict(), age_s=max(0, int(NOW + 12 - state.at)))}       # as status() builds it
    row = mmr_cli.gateway_recovery_row(block)[1]
    assert not row.startswith('no gateway watchdog is reading'), row
    assert row.startswith('the gateway watchdog has no clock') is no_clock, row


def test_a_spell_that_is_only_reported_for_an_hour_is_still_a_line_the_trader_reads(tmp_path):
    """Twelve checks of one spell on a live gateway that is not armed - the
    live default, for an hour. The count is published as one digit and read as
    one (``checks=([0-9])``): it has to stop at three, or from the tenth check
    trader_service reads no watchdog state at all and tells the operator that
    nothing is watching."""
    guard = Guard(tmp_path)
    result, _ = guard.run(lost_run(12, mode='live'), mode='live')
    assert result.returncode == 0, said(result)
    states = [gateway_marker.parse_watchdog_state(text) for text in guard.published()]
    assert None not in states, guard.published()
    assert [state.checks for state in states] == [0, 1, 2] + [3] * 10
    assert {state.verdict for state in states[3:]} == {'would-restart'}
    would = gateway_marker.last_restart_record(guard.restart_log.read_text(), action='would-restart')
    assert would is not None and (would.cause, would.gateway) == ('upstream', 'live')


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

FAULTS = ['none', 'none', 'absent', 'garbage', 'nul', 'ok', 'partial', 'port-closed', 'damaged-partial', 'stale',
          'future', 'foreign', 'other-boot', 'other-spell', 'frozen', 'immature', 'probe-broken', 'hold', 'unreachable',
          'reach-unknown',
          # The gateway's clock (added 2026-12-11: until then nothing here made it fail, and the script's
          # three readings of it were compared with the model at a readable clock only) ...
          'clock-gone', 'clock-late', 'clock-not-a-time',
          # ... and a port that closes and STAYS closed: the only way a history of three to five checks
          # brings the API-port trigger to its own third check, and to the block it shares with this one.
          'port-stays-closed']
# Each kind once, in this order. The sixth and the fifteenth are dealt to the
# seeds whose policy is `off` (5 and 14 of every nine): the two faults of the
# API-port probe, which is the only thing such a monitor still looks at.
DEALT = [fault for fault in dict.fromkeys(FAULTS) if fault != 'none']
# ... and the port that stays closed twice more, so that the API-port trigger
# meets the stamps and the policies dealt to those seeds: after a stamp in the
# future (seed 21), an empty one under policy `off` (23) and none at all on a
# live gateway that only reports (24: the API-port trigger restarts that one
# all the same - the policy is the other trigger's). Nothing is dealt to seed
# 22: it is the clean run of THIS trigger into an invalid stamp.
DEALT += [None, 'port-stays-closed', 'port-stays-closed']
STAMPS = [None, None, None, f'{NOW - 1800}\n', f'{NOW - 1799}\n', f'{NOW + 9}\n', 'junk\n', '']
POLICY_ENVS = [('paper', None, None)] * 4 + [('paper', 'report', None), ('paper', 'off', None), ('live', None, None),
                                               ('live', None, '1'), ('paper', 'bogus', None)]
DEFAULT_SEEDS = 30


def _case(seed):
    """The faults are drawn; the stamp and the policy environment are dealt in
    turn (8 and 9 of them: every pair comes up within 72 seeds), so a short run
    still meets each of them. And one fault per seed is DEALT as well, to the
    seeds ``DEALT`` names one for: each kind in turn, put between the first
    check and the last. Drawn alone, the first thirty histories held no absent
    statement between two counted checks - the one place the rule "three
    CONSECUTIVE checks" can be broken by keeping quiet.

    Two kinds are dealt where they can do what they are for: a clock that is
    gone at the LAST step only matters at a check that is due, so it goes to
    the last check; a port that stays closed needs three checks to bring the
    API-port trigger to its block, so it closes at the first."""
    rng = random.Random(seed)
    checks = rng.choice([3, 4, 4, 5])
    faults = ['none'] * checks
    for _ in range(rng.choice([0, 0, 1, 1, 2])):
        faults[rng.randrange(checks)] = rng.choice(FAULTS)
    dealt = DEALT[seed] if seed < len(DEALT) else None
    if dealt is not None:
        position = {'clock-late': checks - 1, 'port-stays-closed': 0}.get(dealt, 1 + seed % (checks - 2))
        faults[position] = dealt
    stamp = STAMPS[seed % len(STAMPS)]
    mode, raw, arm = POLICY_ENVS[seed % len(POLICY_ENVS)]
    return checks, faults, stamp, mode, raw, arm


def _world(faults, mode):
    """Per check: (statement text or None, probe code, hold, reach code, clock).
    A hold stays in place from the check it is first set at, as in the
    sandbox; so does a port that stays closed. ``clock``: 'ok', 'gone' (it
    cannot be read at this check), 'not-a-time' (it answers `soon`), or 'late'
    (readable at the check's first reading, gone at its second: for a
    statement that is due, and for a port closed for the third time, the
    second reading is the shared block's)."""
    rows, seq, held_off, closed = [], 10, False, False
    for index, fault in enumerate(faults):
        seq += 10
        held = 700 + 300 * index
        kw = dict(seq=seq, held=held, mode=mode)
        text, code, reach, clock = statement(**kw), 0, 0, 'ok'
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
        elif fault == 'damaged-partial':
            text = statement(state='partial', since=NOW - held + 1, **kw)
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
            held_off = True
        elif fault == 'unreachable':
            reach = 1
        elif fault == 'reach-unknown':
            reach = 127
        elif fault == 'clock-gone':
            clock = 'gone'
        elif fault == 'clock-late':
            clock = 'late'
        elif fault == 'clock-not-a-time':
            clock = 'not-a-time'
        elif fault == 'port-stays-closed':
            closed = True
        if closed and code == 0:
            code = 1
        rows.append((text, code, held_off, reach, clock))
    return rows


def _model(rows, stamp, mode, raw, arm):
    """By the reference model: (exit code, what the monitor publishes after
    each check it makes - ``(verdict, count)`` - and the reach probes it makes)."""
    policy = gr.effective_policy(mode, False, raw or '', arm or '')
    watch, failures, trace, probes = gr.NO_WATCH, 0, [], []
    for text, code, hold, reach_code, clock in rows:
        # The clock as the statement's age is read by it, and as the shared
        # block reads it. A clock that does not answer with a time is no clock.
        now_step = NOW if clock in ('ok', 'late') else None
        now_block = NOW if clock == 'ok' else None
        if code == 1:
            failures += 1
            watch = gr.NO_WATCH
            # The API-port trigger enters the same block the gate models:
            # stamp, clock, cooldown - and no hold, reach or policy. While it
            # counts, and when it restarts, the monitor's last word is
            # `api-port-closed`; when the block declines, it is the block's
            # reason - what trader_service then tells the operator.
            verdict = 'api-port-closed'
            if failures >= 3:
                gate = gr.watchdog_gate('restart', False, True, gr.REACH_CHECKS, stamp, now_block)
                if gate == 'restart':
                    trace.append((verdict, 0))
                    return 42, trace, probes
                verdict = gate
            trace.append((verdict, 0))
            continue
        failures = 0
        if code != 0:
            watch = gr.NO_WATCH
            trace.append(('probe-unavailable', 0))
            continue
        if policy.policy == 'off':
            trace.append(('off', watch.streak))
            continue
        reach = {0: True, 1: False}.get(reach_code)
        watch, verdict = gr.watchdog_step(watch, text is not None, gr.parse(text) if text is not None else None,
                                          now_step, mode, reach)
        if verdict in ('counting', 'due'):
            probes.append(reach_code)
        if verdict == 'due':
            verdict = gr.watchdog_gate(policy.policy, hold, reach, watch.reach_ok, stamp, now_block)
            if verdict == 'restart':
                trace.append(('restart-requested', watch.streak))
                return 42, trace, probes
        trace.append((verdict, watch.streak))
    return 0, trace, probes


def _clocks(rows):
    """The sandbox's clock for these checks: one reading per check (None: it
    cannot be read; a text: what it answers instead of a time), and the
    readings that fail by themselves."""
    readings = [{'gone': None, 'not-a-time': 'soon'}.get(row[4], NOW) for row in rows]
    late = [(index + 1, 2) for index, row in enumerate(rows) if row[4] == 'late']
    return readings, late


@pytest.mark.parametrize('seed', range(int(os.environ.get('MMR_WATCHDOG_DIFF_SEEDS', str(DEFAULT_SEEDS)))))
def test_the_real_script_agrees_with_the_reference_model(tmp_path, seed):
    checks, faults, stamp, mode, raw, arm = _case(seed)
    rows = _world(faults, mode)
    guard = Guard(tmp_path)
    if stamp is not None:
        guard.stamp.write_text(stamp)
    expected_code, trace, probes = _model(rows, stamp, mode, raw, arm)
    readings, late = _clocks(rows)
    result, events = guard.run([row[0] for row in rows], codes=[row[1] for row in rows],
                               holds=[row[2] for row in rows], reach=probes or [0], mode=mode, policy=raw,
                               live_arm=arm, now=readings, date_fail=late)
    context = f'seed {seed}: {faults} stamp={stamp!r} {mode}/{raw}/{arm}\n{said(result)}'
    assert result.returncode == expected_code, context
    # What the monitor concluded at EVERY check, and the count it published
    # with it - not only where it ended: a count kept across a gap, or one
    # that outgrew its one digit, shows here and nowhere in the exit code.
    published = [guard.echo_fields(text) for text in guard.published()[1:]]
    assert [(fields['verdict'], fields['checks']) for fields in published] == \
        [(verdict, str(count)) for verdict, count in trace], context
    # one reach probe per check the model says counts, no more and no fewer
    assert sum(row[0] == 'reach' for row in events) == len(probes), context
    if expected_code == 42:
        assert guard.stamp.read_text() == f'{NOW}\n', context               # the cooldown is reserved first
    elif stamp is None:
        assert not guard.stamp.exists(), context                            # nothing was spent
    else:
        assert guard.stamp.read_text() == stamp, context                    # what was there is untouched


def test_the_model_asks_in_the_order_the_script_is_held_to():
    """The sampler injects one fault per check and never meets two at once.
    Which of two reasons is NAMED is held by two tables that the script's own
    tests run it against (``REASONS_IN_ORDER`` and ``GATES_IN_ORDER`` in
    ``gateway_statements``); here the model is held to the same tables, so the
    two implementations cannot name different things."""
    for now, column in ((NOW, 1), (None, 2)):
        watch = gr.NO_WATCH
        for row in REASONS_IN_ORDER:
            text = row[0]
            watch, verdict = gr.watchdog_step(watch, text is not None, gr.parse(text) if text is not None else None,
                                              now, 'paper', True)
            assert verdict == row[column], (row, now)
    for hold, codes, stamp, clock, setting, verdict in GATES_IN_ORDER:
        watch = gr.NO_WATCH
        for index, text in enumerate(lost_run(3)):
            reach = {0: True, 1: False}.get(codes[min(index, len(codes) - 1)])
            watch, step = gr.watchdog_step(watch, True, gr.parse(text), NOW, 'paper', reach)
        assert step == 'due'
        policy = gr.effective_policy('paper', False, setting or '', '').policy
        gate = gr.watchdog_gate(policy, hold, reach, watch.reach_ok, stamp, NOW if clock else None)
        assert {'restart': 'restart-requested'}.get(gate, gate) == verdict, (hold, codes, stamp, clock, setting)


def test_the_sampler_reaches_what_it_is_for():
    """A differential test that never sees a restart, a refusal or a count
    compares nothing. Over the default seeds the MODEL must visit all of them
    - and a statement that is ABSENT between two counted checks, with the
    count starting again after it; a check with NO CLOCK between two counted
    ones; a clock that is gone only when the cooldown is checked; and the
    API-port trigger at its own third check, both restarting and declined."""
    ends, gaps, kinds = set(), 0, set()
    clock_gaps, late_clocks, port_restarts, port_declined = 0, 0, 0, set()
    for seed in range(DEFAULT_SEEDS):
        _checks, faults, stamp, mode, raw, arm = _case(seed)
        rows = _world(faults, mode)
        code, trace, _ = _model(rows, stamp, mode, raw, arm)
        ends.add('exit-42' if code == 42 else trace[-1][0])
        kinds.update(faults)
        gaps += any(before == ('counting', 1) and gap == ('no-statement', 0) and after == ('counting', 1)
                    for before, gap, after in zip(trace, trace[1:], trace[2:]))
        clock_gaps += any(before[0] == 'counting' and gap == ('clock', 0) and after == ('counting', 1)
                          for before, gap, after in zip(trace, trace[1:], trace[2:]))
        late_clocks += ('clock', 3) in trace
        # the checks the monitor made at which the port was closed for the third time running (or more):
        # the API-port trigger was due, and either restarted or published why not
        closed = [row[1] == 1 for row in rows[:len(trace)]]
        thirds = [index for index in range(2, len(closed)) if all(closed[index - 2:index + 1])]
        by_the_port = code == 42 and trace[-1] == ('api-port-closed', 0)
        port_restarts += by_the_port
        port_declined |= {trace[index][0] for index in (thirds[:-1] if by_the_port else thirds)}
    assert {'exit-42', 'would-restart', 'counting', 'cooldown'} <= ends, ends
    assert len(ends) >= 8, ends
    assert gaps >= 1 and clock_gaps >= 1 and late_clocks >= 1
    assert port_restarts >= 1
    assert {'cooldown', 'bad-restart-state', 'clock'} <= port_declined, port_declined
    assert 'api-port-closed' not in port_declined           # a declined port restart is never published as a closed port
    assert kinds == set(FAULTS)                                             # every kind of fault, within the default run
