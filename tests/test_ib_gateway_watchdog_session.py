"""The watchdog's SECOND trigger: logged out of IBKR while the API port is up.

2026-12-10: the paper gateway lost its IBKR session, ended behind a login
dialog, and stayed there for 1 h 45 min - the API port open, so the one thing
the watchdog tested stayed true. trader_service now states what IB told it in
``<state dir>/upstream_state`` and the watchdog acts on that statement, but
only when it can be believed: three consecutive checks of ONE live, advancing
statement that is old enough, nobody holding it off, IBKR reachable at this
check and the one before, the policy of THIS container's environment, and the
same cooldown / clock / persist block the API-port trigger has always used.

These tests EXECUTE ``scripts/ib_gateway_watchdog.sh`` (see
``gateway_watchdog_sandbox``). They are the guard: every gate has a case that
passes it and a case it stops, and each case exists because a specific wrong
script would pass without it - ``scripts/watchdog_shell_mutants.py`` holds
those wrong scripts and fails if any of them goes unnoticed (mutmut does not
reach bash). ``tests/test_gateway_watchdog_reference.py`` samples histories
against the reference model on top; it is not the guard.

``tests/test_ib_gateway_watchdog.py`` (the API-port trigger) is not edited:
the existing contract is shown intact by an untouched file.
"""

from __future__ import annotations

import os
import shutil
import sys

import pytest

from gateway_statements import BOOT, DAMAGED, NOW, OTHER_BOOT, POLICIES, lost_run, statement
from gateway_watchdog_sandbox import ROOT, Guard, said

pytestmark = pytest.mark.skipif(sys.platform == 'win32', reason='bash script')

HEALTHCHECK = ROOT / 'scripts/ib_gateway_healthcheck.sh'


@pytest.fixture
def guard(tmp_path):
    return Guard(tmp_path)


# ---------------------------------------------------------------- the trigger

def test_three_checks_of_one_advancing_mature_statement_request_the_restart(guard):
    statements = lost_run(3)
    result, events = guard.run(statements)
    assert result.returncode == 42, said(result)
    assert events == [['sleep', 300], ['probe', 0], ['reach', 'login.example.test:4001']] * 3
    assert guard.stamp.read_text() == f'{NOW}\n'                       # the SAME cooldown stamp, same format
    lines = guard.log_lines()
    assert lines == [f'mmr-restart-v1 at={NOW} cause=upstream action=restart gateway=paper policy=restart '
                     f'checks=3 :: {statements[2].strip()}']
    assert (f'IBKR session lost with the API port up (spell aaaaaaaa/1 since {NOW - 1300} lost 1300s; 3 checks); '
            'requesting gateway container restart') in said(result)
    assert '1/3 checks' in said(result) and '2/3 checks' in said(result) and '3/3 checks' in said(result)
    assert ('trader_service reports the IBKR session lost for 700s with the API port up '
            '(acts at 600s; 1/3 checks; IBKR login server: ok)') in said(result)
    assert guard.echo_fields() == {'at': str(NOW), 'gateway': 'paper', 'policy': 'restart', 'reason': 'armed',
                                   'interval': '300', 'checks': '3', 'verdict': 'restart-requested'}
    assert 'native API unavailable' not in said(result) and 'native API listener' not in said(result)


@pytest.mark.parametrize('count', [1, 2])
def test_fewer_than_three_checks_are_never_enough(guard, count):
    result, _ = guard.run(lost_run(count))
    assert result.returncode == 0, said(result)
    assert not guard.stamp.exists() and guard.log_lines() == []
    assert f'{count}/3 checks' in said(result)
    assert guard.echo_fields()['verdict'] == 'counting' and guard.echo_fields()['checks'] == str(count)


def test_no_statement_is_silence_not_an_error(guard):
    result, events = guard.run([None, None, None])
    assert result.returncode == 0
    assert not guard.stamp.exists()
    assert 'statement' not in said(result)
    assert not any(row[0] == 'reach' for row in events)
    assert guard.echo_fields()['verdict'] == 'no-statement'


def test_a_check_with_no_statement_at_all_breaks_the_count(guard):
    """Three CONSECUTIVE checks. A check at which the file was not there is
    not one that counted, and it does not keep what was counted before it: the
    statement that comes back starts again at one. (A monitor that only kept
    quiet about the gap acted a check early, on lost / absent / lost / lost.)"""
    result, events = guard.run(lost_run(2) + [None] + lost_run(2, start_seq=40))
    assert result.returncode == 0, said(result)
    assert not guard.stamp.exists() and guard.log_lines() == []
    assert '3/3 checks' not in said(result)
    assert said(result).count('1/3 checks') == 2 and said(result).count('2/3 checks') == 2
    assert sum(row[0] == 'reach' for row in events) == 4                # nothing is probed for a statement that is not there
    after = [guard.echo_fields(text) for text in guard.published()]
    assert [(fields['checks'], fields['verdict']) for fields in after] == [
        ('0', 'started'), ('1', 'counting'), ('2', 'counting'), ('0', 'no-statement'), ('1', 'counting'),
        ('2', 'counting')]
    assert 'statement unreadable' not in said(result)                   # and it is still silence, not an error


@pytest.mark.parametrize('third', [
    statement(seq=20, held=1300),                       # not advancing: the writer is not alive
    statement(seq=19, held=1300),                       # going backwards
    statement(seq=30, held=1300, boot=OTHER_BOOT),      # another process
    statement(seq=30, held=1300, spell=2),              # another spell: it was interrupted
])
def test_every_check_must_be_the_same_statement_advanced(guard, third):
    result, _ = guard.run(lost_run(2) + [third])
    assert result.returncode == 0, said(result)
    assert not guard.stamp.exists()
    assert '3/3 checks' not in said(result)
    assert said(result).count('1/3 checks') == 2          # the interloper starts again at one


def test_a_statement_that_is_not_old_enough_waits_and_keeps_its_place(guard):
    young = [statement(seq=10, held=0), statement(seq=20, held=299), statement(seq=30, held=599)]
    result, _ = guard.run(young)
    assert result.returncode == 0, said(result)
    assert not guard.stamp.exists()
    assert guard.echo_fields()['verdict'] == 'counting' and guard.echo_fields()['checks'] == '3'
    result, _ = guard.run(young + [statement(seq=40, held=600)])
    assert result.returncode == 42, said(result)


@pytest.mark.parametrize('held,need,fires', [(599, 600, False), (600, 600, True), (59, 60, False), (60, 60, True),
                                             (700, 900, False), (900, 900, True)])
def test_the_threshold_is_the_one_in_the_statement(guard, held, need, fires):
    result, _ = guard.run([statement(seq=10, held=held, need=need), statement(seq=20, held=held, need=need),
                           statement(seq=30, held=held, need=need)])
    assert (result.returncode == 42) is fires, said(result)


def test_three_checks_are_needed_whatever_the_statement_claims(guard):
    """A trader-side threshold cannot buy a restart on less than three checks."""
    result, _ = guard.run([statement(seq=10, held=9_000_000, need=60), statement(seq=20, held=9_000_000, need=60)])
    assert result.returncode == 0 and not guard.stamp.exists()


@pytest.mark.parametrize('withheld', ['cooldown', 'hold', 'report', 'unreachable'])
def test_the_count_stops_at_three_however_long_a_restart_is_withheld(guard, withheld):
    """A spell that is counted and not acted on - inside a cooldown, under a
    hold, on a gateway that only reports, with IBKR out of reach - is counted
    again at every check for as long as it lasts: 3/3, never 4/3. The count is
    published as ONE digit and trader_service reads it as one: left to grow,
    the tenth check (fifty minutes of an un-armed live gateway, which is the
    live default) wrote a line trader_service no longer read, and it said that
    NO watchdog was reading beside a monitor that was."""
    mode, kw = 'paper', {}
    if withheld == 'cooldown':
        guard.stamp.write_text(f'{NOW - 60}\n')
    elif withheld == 'hold':
        kw['holds'] = [True]
    elif withheld == 'report':
        mode = 'live'                                                   # not armed
    else:
        kw['reach'] = [1]
    result, _ = guard.run(lost_run(7, mode=mode), mode=mode, **kw)
    assert result.returncode == 0, said(result)
    assert said(result).count('3/3 checks') == 5 and '4/3 checks' not in said(result)
    after = [guard.echo_fields(text) for text in guard.published()]
    assert [fields['checks'] for fields in after] == ['0', '1', '2', '3', '3', '3', '3', '3']
    assert {fields['verdict'] for fields in after[3:]} == {
        {'cooldown': 'cooldown', 'hold': 'held', 'report': 'would-restart', 'unreachable': 'unreachable'}[withheld]}
    if withheld == 'report':                                            # the one line of the spell says three, too
        assert [line.split(' :: ')[0].split()[-1] for line in guard.log_lines()] == ['checks=3']


def test_a_restart_that_was_withheld_for_a_long_time_is_still_three_checks(guard):
    """Released at the seventh check: the request and its record say 3."""
    statements = lost_run(7)
    result, _ = guard.run(statements, holds=[True] * 6 + [False])
    assert result.returncode == 42, said(result)
    assert (f'IBKR session lost with the API port up (spell aaaaaaaa/1 since {NOW - 2500} lost 2500s; 3 checks); '
            'requesting gateway container restart') in said(result)
    assert guard.log_lines() == [f'mmr-restart-v1 at={NOW} cause=upstream action=restart gateway=paper policy=restart '
                                 f'checks=3 :: {statements[6].strip()}']
    assert guard.echo_fields()['checks'] == '3'


# ---------------------------------------------------------------- freshness

@pytest.mark.parametrize('offset,fires', [(0, True), (120, True), (-120, True), (121, False), (-121, False),
                                          (86_400, False), (-86_400, False)])
def test_a_statement_too_far_from_this_clock_is_not_live(guard, offset, fires):
    """A positive offset is a statement left behind; a negative one is a
    statement from the future (the two clocks disagree)."""
    at = NOW - offset
    result, _ = guard.run([statement(seq=10, at=at), statement(seq=20, at=at), statement(seq=30, at=at)])
    assert (result.returncode == 42) is fires, said(result)
    if not fires:
        assert said(result).count('from this clock (limit 120s)') == 1      # said once, not at every check
        assert f'IBKR-session statement is {offset}s from this clock (limit 120s): trader_service is not ' \
               'reporting, or the two clocks disagree; not counting' in said(result)
        assert guard.echo_fields()['verdict'] == 'stale'
        assert not guard.stamp.exists()


def test_a_stale_statement_is_reported_even_when_it_says_ok(guard):
    """So `mmr verify` can warn about clock skew long before an incident."""
    result, _ = guard.run([statement(state='ok', seq=10, at=NOW - 500)])
    assert result.returncode == 0
    assert guard.echo_fields()['verdict'] == 'stale'


def test_an_unreadable_clock_counts_nothing(guard):
    result, _ = guard.run(lost_run(4), now=None)
    assert result.returncode == 0, said(result)
    assert 'clock unavailable; IBKR-session statement not counted' in said(result)
    assert not guard.stamp.exists()


@pytest.mark.parametrize('state', ['ok', 'down', 'partial'])
def test_any_other_state_clears_the_count(guard, state):
    statements = lost_run(2) + [statement(state=state, seq=30)] + lost_run(2, start_seq=40)
    result, _ = guard.run(statements)
    assert result.returncode == 0, said(result)
    assert not guard.stamp.exists()
    assert f'no longer reports the IBKR session lost ({state}); count cleared' in said(result)
    assert '3/3 checks' not in said(result)


# ---------------------------------------------------------------- damaged statements

@pytest.mark.parametrize('name', sorted(DAMAGED))
def test_a_damaged_statement_never_counts_and_breaks_the_count(guard, name):
    """Most are otherwise fresh and due to act: only the damage stops them.
    The damaged ``ok`` / ``down`` / ``partial`` lines could never act; for
    those the point is the verdict - REFUSED as damaged, not read as "says
    partial" - because that verdict is what the operator is then told, and
    because ``gateway_recovery.parse`` refuses the same texts."""
    result, _ = guard.run(lost_run(2) + [DAMAGED[name]] + lost_run(2, start_seq=40))
    assert result.returncode == 0, name + '\n' + said(result)
    assert not guard.stamp.exists()
    assert 'IBKR-session statement unreadable or invalid; not counting' in said(result)
    assert guard.echo_fields(guard.published()[3])['verdict'] == 'invalid', name
    assert 'no longer reports the IBKR session lost' not in said(result) and 'from this clock' not in said(result)
    assert '3/3 checks' not in said(result)
    assert 'syntax error' not in said(result) and 'unbound variable' not in said(result)


@pytest.mark.parametrize('kind', ['FIFO', 'DIR'])
def test_only_a_regular_file_is_ever_opened(guard, kind):
    """A FIFO there would block the monitor for ever - and with it the API-port trigger."""
    result, _ = guard.run(lost_run(2) + [kind, kind])
    assert result.returncode == 0, said(result)
    assert 'IBKR-session statement unreadable or invalid; not counting' in said(result)
    assert guard.echo_fields()['verdict'] == 'invalid'


@pytest.mark.skipif(hasattr(os, 'geteuid') and os.geteuid() == 0, reason='root reads any file')
def test_a_statement_this_monitor_cannot_read_never_counts(guard):
    """trader_service under another uid, or a file left with the wrong mode."""
    guard.marker.write_text(statement(seq=10))
    guard.marker.chmod(0o000)
    try:
        result, events = guard.run(['KEEP'] * 4)
    finally:
        guard.marker.chmod(0o644)
    assert result.returncode == 0, said(result)
    assert said(result).count('IBKR-session statement unreadable or invalid; not counting') == 1
    assert guard.echo_fields()['verdict'] == 'invalid' and not guard.stamp.exists()
    assert not any(row[0] == 'reach' for row in events)
    # ... and it is not even opened: the shell's own "Permission denied" at
    # every check, for as long as it lasts, is not how the monitor says things
    assert result.stderr == '', result.stderr


def test_a_valid_statement_through_a_symlink_counts(guard):
    real = guard.settings / 'elsewhere'
    real.write_text(statement(seq=10))
    guard.marker.symlink_to(real)
    result, _ = guard.run(['KEEP'])
    assert '1/3 checks' in said(result)


def test_a_dangling_symlink_in_place_of_the_statement_is_invalid_not_absent(guard):
    guard.marker.symlink_to(guard.settings / 'nowhere')
    result, _ = guard.run(['KEEP'])
    assert 'IBKR-session statement unreadable or invalid; not counting' in said(result)
    assert guard.echo_fields()['verdict'] == 'invalid'


def test_a_statement_for_the_other_mode_is_foreign(guard):
    result, _ = guard.run(lost_run(3, mode='live'))
    assert result.returncode == 0, said(result)
    assert 'is from a live trader_service and this gateway is paper; not counting' in said(result)
    assert guard.echo_fields()['verdict'] == 'foreign'
    assert not guard.stamp.exists()


def test_a_paper_statement_never_restarts_an_armed_live_gateway(guard):
    """The drill tool writes ``mode=paper`` and nothing else, for this reason."""
    result, _ = guard.run(lost_run(3, mode='paper'), mode='live', live_arm='1')
    assert result.returncode == 0, said(result)
    assert 'is from a paper trader_service and this gateway is live; not counting' in said(result)
    assert not guard.stamp.exists()


# ---------------------------------------------------------------- the two triggers

@pytest.mark.parametrize('between', [1, 2, 127])
def test_a_closed_or_unassessable_port_between_checks_clears_the_count(guard, between):
    statements = lost_run(2) + ['KEEP'] + lost_run(2, start_seq=40, held=2000)
    result, _ = guard.run(statements, codes=[0, 0, between, 0, 0])
    assert result.returncode == 0, said(result)
    assert not guard.stamp.exists()
    assert '3/3 checks' not in said(result)


def test_the_port_trigger_is_unchanged_by_a_lost_statement(guard):
    result, events = guard.run(lost_run(3), codes=[1, 1, 1])
    assert result.returncode == 42, said(result)
    assert events == [['sleep', 300], ['probe', 1]] * 3                 # the reach probe is never made
    assert 'native API unavailable across three checks; requesting gateway container restart' in said(result)
    assert 'IBKR session lost with the API port up' not in said(result)
    assert 'trader_service reports' not in said(result)
    assert guard.log_lines() == [f'mmr-restart-v1 at={NOW} cause=api-port action=restart gateway=paper '
                                 'policy=restart checks=3 :: -']
    assert guard.echo_fields()['verdict'] == 'api-port-closed'


def test_a_healthy_port_clears_the_port_streak_as_before(guard):
    result, _ = guard.run([None] * 5, codes=[1, 1, 0, 1, 1])
    assert result.returncode == 0 and 'native API listener recovered' in said(result)


def test_two_closed_checks_and_a_lost_statement_do_not_add_up(guard):
    """Two failures of one trigger and one count of the other are not three of anything."""
    result, _ = guard.run(['KEEP', 'KEEP'] + lost_run(2), codes=[1, 1, 0, 0])
    assert result.returncode == 0, said(result)
    assert not guard.stamp.exists()
    result, _ = guard.run(lost_run(2) + ['KEEP', 'KEEP'], codes=[0, 0, 1, 1])
    assert result.returncode == 0, said(result)
    assert not guard.stamp.exists()


# ---------------------------------------------------------------- one cooldown for both

@pytest.mark.parametrize('age,fires', [(1799, False), (1800, True), (-3600, False)])
def test_the_shared_cooldown_holds_the_session_trigger(guard, age, fires):
    guard.stamp.write_text(f'{NOW - age}\n')
    result, _ = guard.run(lost_run(3))
    assert (result.returncode == 42) is fires, said(result)
    if not fires:
        assert 'restart suppressed by 1800s cooldown' in said(result)
        assert guard.stamp.read_text() == f'{NOW - age}\n'
        assert guard.echo_fields()['verdict'] == 'cooldown'
        assert guard.log_lines() == []


def test_the_stamp_this_trigger_writes_holds_the_port_trigger_off(guard):
    first, _ = guard.run(lost_run(3))
    assert first.returncode == 42
    second, _ = guard.run([None] * 4, codes=[1, 1, 1, 1], now=NOW + 1799)
    assert second.returncode == 0 and 'restart suppressed by 1800s cooldown' in said(second)
    third, _ = guard.run([None] * 3, codes=[1, 1, 1], now=NOW + 1800)
    assert third.returncode == 42


def test_the_stamp_the_port_trigger_writes_holds_this_trigger_off(guard):
    first, _ = guard.run([None] * 3, codes=[1, 1, 1])
    assert first.returncode == 42 and guard.stamp.read_text() == f'{NOW}\n'
    later = NOW + 1799
    second, _ = guard.run(lost_run(4, at=later), now=later)
    assert second.returncode == 0, said(second)
    assert said(second).count('restart suppressed by 1800s cooldown') == 2
    assert guard.stamp.read_text() == f'{NOW}\n'
    later = NOW + 1800
    third, _ = guard.run(lost_run(3, at=later), now=later)
    assert third.returncode == 42 and guard.stamp.read_text() == f'{later}\n'


def test_the_two_triggers_together_never_restart_twice_inside_one_cooldown(guard):
    """Three hours in which one trigger or the other is due at almost every
    check: lost for three checks, then the port closed for six, then lost for
    six, and so on. Every restart ends a monitor process and a new one starts
    (as a container restart does) on what is left of the timeline."""
    world = []                                   # (statement or None, probe code) at each check, 300 s apart
    seq = 0
    for phase, length in enumerate([3, 6, 6, 6, 6, 6, 3]):
        for _ in range(length):
            seq += 10
            clock = NOW + 300 * len(world)
            if phase % 2 == 0:
                world.append((statement(seq=seq, at=clock, held=5000), 0))
            else:
                world.append((None, 1))
    position, restarts = 0, 0
    while position < len(world):
        rest = world[position:]
        result, events = guard.run([row[0] for row in rest], codes=[row[1] for row in rest],
                                   now=[NOW + 300 * (position + index) for index in range(len(rest))])
        consumed = sum(row[0] == 'probe' for row in events)
        assert consumed >= 1, said(result)
        position += consumed
        if result.returncode == 42:
            restarts += 1
        else:
            assert result.returncode == 0 and position == len(world), said(result)
    stamps, causes = [], []
    for line in guard.log_lines():
        fields = dict(part.split('=', 1) for part in line.split(' :: ')[0].split()[1:])
        assert fields['action'] == 'restart'
        stamps.append(int(fields['at']))
        causes.append(fields['cause'])
    assert len(stamps) == restarts
    assert all(later - earlier >= 1800 for earlier, later in zip(stamps, stamps[1:])), stamps
    # ... and it is not a test of nothing: both triggers fired, as often as one cooldown allows
    assert stamps == [NOW + 600 + 1800 * index for index in range(len(stamps))] and len(stamps) >= 5, stamps
    assert set(causes) == {'upstream', 'api-port'}, causes
    assert int(guard.stamp.read_text()) == stamps[-1]


def test_a_suppressed_restart_keeps_its_place_and_goes_when_the_cooldown_ends(guard):
    guard.stamp.write_text(f'{NOW - 1799}\n')
    result, _ = guard.run(lost_run(4))
    assert result.returncode == 0 and said(result).count('restart suppressed by 1800s cooldown') == 2
    guard.stamp.write_text(f'{NOW - 1799}\n')
    clocks = [NOW, NOW, NOW, NOW + 1]                 # the fourth check is one second later: 1800 s since the stamp
    result, _ = guard.run(lost_run(3) + [statement(seq=40, held=1600, at=NOW + 1)], now=clocks)
    assert result.returncode == 42, said(result)
    assert guard.stamp.read_text() == f'{NOW + 1}\n'


@pytest.mark.parametrize('contents', ['', 'invalid\n', '-1\n', '1.5\n', '1\n2\n', '10000000000\n'])
def test_an_invalid_stamp_authorises_nothing(guard, contents):
    guard.stamp.write_text(contents)
    result, _ = guard.run(lost_run(3))
    assert result.returncode == 0, said(result)
    assert 'invalid restart state; not intervening' in said(result)
    assert guard.stamp.read_text() == contents
    assert guard.echo_fields()['verdict'] == 'bad-restart-state'
    assert guard.log_lines() == []


def test_a_fifo_in_place_of_the_stamp_does_not_block_the_monitor(guard):
    os.mkfifo(guard.stamp)
    result, _ = guard.run(lost_run(3))
    assert result.returncode == 0 and 'invalid restart state; not intervening' in said(result)
    # ... nor the API-port trigger, which reads the same stamp
    result, _ = guard.run([None] * 3, codes=[1, 1, 1])
    assert result.returncode == 0 and 'invalid restart state; not intervening' in said(result)


def test_a_stamp_that_cannot_be_written_authorises_nothing(guard):
    guard._executable(guard.bin / 'mv', 'raise SystemExit(1)\n')
    result, _ = guard.run(lost_run(3))
    assert result.returncode == 0, said(result)
    assert 'cannot persist restart cooldown; not intervening' in said(result)
    assert not guard.stamp.exists() and guard.log_lines() == []
    assert list(guard.state.glob('.last_restart.*')) == [] and list(guard.state.glob('.watchdog_state.*')) == []


def test_a_stamp_that_cannot_be_made_authorises_nothing(guard):
    """The other half of "a failed write authorises nothing": ``mktemp`` fails,
    so there is no file to write the cooldown into. (A state directory that is
    another uid's - which is why trader_service never creates it - or a full
    disk.) A restart requested here would have NO cooldown behind it, and the
    cooldown is the one bound on how often either trigger restarts a gateway."""
    guard.break_stamp_mktemp()
    result, _ = guard.run(lost_run(5))
    assert result.returncode == 0, said(result)
    assert said(result).count('restart state unavailable; not intervening') == 3    # at every due check: 3, 4, 5
    assert 'requesting gateway container restart' not in said(result)
    assert not guard.stamp.exists() and guard.log_lines() == []
    assert list(guard.state.glob('.last_restart.*')) == [] and list(guard.state.glob('.watchdog_state.*')) == []
    fields = guard.echo_fields()
    assert fields['verdict'] == 'restart-state-unavailable' and fields['checks'] == '3'
    # the same block, entered by the API-port trigger
    result, _ = guard.run([None] * 4, codes=[1, 1, 1, 1])
    assert result.returncode == 0, said(result)
    assert said(result).count('restart state unavailable; not intervening') == 2
    assert not guard.stamp.exists() and guard.log_lines() == []


def test_a_clock_that_fails_at_the_last_step_authorises_nothing(guard):
    """Readable for the statement's age, gone when the cooldown is checked:
    the second reading of the third check is the shared block's."""
    result, _ = guard.run(lost_run(3), date_fail=[(3, 2)])
    assert result.returncode == 0, said(result)
    assert '3/3 checks' in said(result) and 'clock unavailable; not intervening' in said(result)
    assert not guard.stamp.exists() and guard.log_lines() == []
    assert guard.echo_fields()['verdict'] == 'clock'
    # the same block, entered by the API-port trigger
    result, _ = guard.run([None] * 3, codes=[1, 1, 1], date_fail=[(3, 2)])
    assert result.returncode == 0, said(result)
    assert 'clock unavailable; not intervening' in said(result) and not guard.stamp.exists()


# ---------------------------------------------------------------- the operator's hold

def test_the_hold_file_holds_the_session_trigger_and_its_release_frees_it(guard):
    result, events = guard.run(lost_run(5), holds=[True, True, True, True, False])
    assert result.returncode == 42, said(result)
    assert said(result).count('held off by the operator') == 2          # checks 3 and 4
    assert f'held off by the operator ({guard.hold} exists); not intervening' in said(result)
    assert sum(row[0] == 'probe' for row in events) == 5


def test_a_hold_spends_no_cooldown_and_records_nothing(guard):
    result, _ = guard.run(lost_run(4), holds=[True])
    assert result.returncode == 0 and not guard.stamp.exists() and guard.log_lines() == []
    assert guard.echo_fields()['verdict'] == 'held'


def test_a_dangling_symlink_named_hold_still_holds(guard):
    guard.hold.symlink_to(guard.root / 'nowhere')
    result, _ = guard.run(lost_run(4))
    assert result.returncode == 0 and 'held off by the operator' in said(result)


def test_the_hold_does_not_hold_the_port_trigger(guard):
    result, _ = guard.run([None] * 3, codes=[1, 1, 1], holds=[True])
    assert result.returncode == 42


# ---------------------------------------------------------------- the policy

@pytest.mark.parametrize('mode,raw,arm,dual,policy,reason', POLICIES)
def test_the_policy_comes_from_the_gateway_environment_alone(guard, mode, raw, arm, dual, policy, reason):
    statements = lost_run(3, mode=mode if mode in ('paper', 'live') else 'paper')
    result, events = guard.run(statements, mode=mode, policy=raw, live_arm=arm, dual=dual)
    assert guard.echo_fields()['policy'] == policy and guard.echo_fields()['reason'] == reason, said(result)
    assert (result.returncode == 42) is (policy == 'restart'), said(result)
    if policy == 'off':
        assert not any(row[0] == 'reach' for row in events)             # the statement is not even read
        assert 'trader_service reports' not in said(result)
        assert guard.echo_fields()['verdict'] == 'off'
    if policy == 'report':
        assert 'REPORT ONLY' in said(result) and 'a restart would be requested now; not intervening' in said(result)
        assert not guard.stamp.exists()
        assert guard.echo_fields()['verdict'] == 'would-restart'


def test_report_mode_says_so_at_every_check_and_records_once_per_spell(guard):
    statements = lost_run(5, mode='live')
    result, _ = guard.run(statements, mode='live')
    assert result.returncode == 0, said(result)
    assert said(result).count('REPORT ONLY (live-not-armed)') == 3      # checks 3, 4, 5
    assert (f'REPORT ONLY (live-not-armed): IBKR session lost with the API port up (spell aaaaaaaa/1 since '
            f'{NOW - 1300} lost 1300s); a restart would be requested now; not intervening') in said(result)
    lines = guard.log_lines()
    assert len(lines) == 1 and ' cause=upstream action=would-restart gateway=live policy=report checks=3 :: ' in lines[0]
    assert lines[0].endswith(statements[2].strip())
    assert not guard.stamp.exists()                                     # nothing spent
    # another spell is another line
    result, _ = guard.run(lost_run(3, mode='live', spell=2), mode='live')
    assert len(guard.log_lines()) == 2


def test_report_mode_reports_only_what_would_really_happen(guard):
    guard.stamp.write_text(f'{NOW - 60}\n')
    result, _ = guard.run(lost_run(3), policy='report')
    assert 'restart suppressed by 1800s cooldown' in said(result)
    assert 'a restart would be requested now' not in said(result)
    assert guard.log_lines() == []


def test_the_start_lines_name_the_policy(guard):
    assert ('IBKR-session recovery: ARMED on this paper gateway (container restart when trader_service states the '
            'IBKR session lost: 3 checks, shared 1800s cooldown)') in said(guard.run([None])[0])
    assert 'IBKR-session recovery: REPORT ONLY on this live gateway (MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1 arms it)' \
        in said(guard.run([None], mode='live')[0])
    assert 'IBKR-session recovery: ARMED on this live gateway' in said(guard.run([None], mode='live', live_arm='1')[0])
    assert 'IBKR-session recovery: REPORT ONLY (MMR_GATEWAY_UPSTREAM_RECOVERY=report)' \
        in said(guard.run([None], policy='report')[0])
    assert 'REPORT ONLY - MMR_GATEWAY_UPSTREAM_RECOVERY is not restart, report or off' \
        in said(guard.run([None], policy='restrat')[0])
    assert 'IBKR-session recovery: off (MMR_GATEWAY_UPSTREAM_RECOVERY=off)' in said(guard.run([None], policy='off')[0])
    assert 'IBKR-session recovery: off (one monitor for two gateways)' in said(guard.run([None], mode='both')[0])
    assert 'IBKR-session recovery: off (TRADING_MODE is not paper or live)' in said(guard.run([None], mode='demo')[0])
    # the existing first line is unchanged in every one of them
    assert said(guard.run([None], mode='live')[0]).startswith(
        '[gateway recovery] monitor started: native API check every 300s; 3 failures before recovery\n')


# ---------------------------------------------------------------- can a restart log in at all?

@pytest.mark.parametrize('code', [1, 124, 137])
def test_an_unreachable_login_server_withholds_without_spending_the_cooldown(guard, code):
    result, events = guard.run(lost_run(4), reach=[code])
    assert result.returncode == 0, said(result)
    assert said(result).count('login.example.test:4001 is not reachable from the gateway container: '
                              'a restart could not log in; not intervening') == 2
    assert 'IBKR login server: unreachable)' in said(result)
    assert not guard.stamp.exists() and guard.log_lines() == []
    assert guard.echo_fields()['verdict'] == 'unreachable'
    assert sum(row[0] == 'reach' for row in events) == 4                # asked at every counted check


@pytest.mark.parametrize('code', [2, 125, 126, 127])
def test_a_probe_that_cannot_run_is_not_a_yes(guard, code):
    result, _ = guard.run(lost_run(3), reach=[code])
    assert result.returncode == 0, said(result)
    assert 'cannot tell whether IBKR is reachable login.example.test:4001; not intervening' in said(result)
    assert guard.echo_fields()['verdict'] == 'reach-unknown'
    assert not guard.stamp.exists()


@pytest.mark.parametrize('ini', [
    None,
    '',
    '[Communication]\nRegion=usr\n',
    '[Logon]\nPeer=login.example.test:4001\n',                           # the peer of another section
    '[Communication]\nPeer=login.example.test\n',                        # no port
    '[Communication]\nPeer=login.example.test:4001;rm -rf /\n',
    '[Communication]\nPeer=$(id):4001\n',
    '[Communication]\nPeer=login.example.test:400100\n',
    '[Communication]\n Peer=login.example.test:4001\n',                   # not at the start of the line
])
def test_without_a_usable_peer_the_trigger_never_acts(guard, ini):
    if ini is None:
        guard.jts.unlink()
    else:
        guard.jts.write_text(ini)
    result, events = guard.run(lost_run(3))
    assert result.returncode == 0, said(result)
    assert 'cannot tell whether IBKR is reachable (no Peer in jts.ini); not intervening' in said(result)
    assert not any(row[0] == 'reach' for row in events)
    assert not guard.stamp.exists()


def test_the_peer_is_read_with_windows_line_endings(guard):
    guard.jts.write_text('[Communication]\r\nPeer=login.example.test:4001\r\n')
    assert guard.run(lost_run(3))[0].returncode == 42


def test_the_peer_is_read_without_a_final_newline_and_the_last_one_wins(guard):
    guard.jts.write_text('[Communication]\nPeer=old.example.test:4000\nPeer=login.example.test:4001')
    result, events = guard.run(lost_run(3))
    assert result.returncode == 42 and events[2] == ['reach', 'login.example.test:4001']


def test_a_server_that_has_only_just_become_reachable_gets_one_more_check(guard):
    """After a network cut the gateway heals by itself within about 75 s of the
    network returning; a check that falls in that window must not restart it."""
    result, _ = guard.run(lost_run(4), reach=[1, 1, 0, 0])
    assert result.returncode == 42, said(result)
    assert said(result).count('has only just become reachable: the gateway gets one more check') == 1
    assert said(result).count('requesting gateway container restart') == 1


def test_a_gateway_that_healed_in_the_settling_check_is_left_alone(guard):
    statements = lost_run(3) + [statement(state='ok', seq=40)]
    result, _ = guard.run(statements, reach=[1, 1, 0, 0])
    assert result.returncode == 0, said(result)
    assert 'has only just become reachable' in said(result) and not guard.stamp.exists()
    assert guard.echo_fields()['verdict'] == 'says-ok'


def test_a_flapping_network_never_reaches_a_restart(guard):
    result, _ = guard.run(lost_run(7), reach=[0, 1, 0, 1, 0, 1, 0])
    assert result.returncode == 0 and not guard.stamp.exists()


# ---------------------------------------------------------------- the drill interval

def test_the_drill_interval_is_honoured_on_a_paper_gateway(guard):
    result, events = guard.run(lost_run(3), interval=45, extra_env={'MMR_GATEWAY_RECOVERY_DRILL_INTERVAL': '45'})
    assert result.returncode == 42, said(result)
    assert events[0] == ['sleep', 45]
    assert 'monitor started: native API check every 45s; 3 failures before recovery' in said(result)
    assert ('DRILL: checks every 45s instead of 300s (MMR_GATEWAY_RECOVERY_DRILL_INTERVAL) - remove it when the '
            'drill is over') in said(result)
    assert guard.echo_fields()['interval'] == '45'


@pytest.mark.parametrize('value', ['45', '46', '299', '300'])
def test_the_drill_interval_accepts_45_to_300(guard, value):
    result, events = guard.run([None], interval=int(value), extra_env={'MMR_GATEWAY_RECOVERY_DRILL_INTERVAL': value})
    assert events[0] == ['sleep', int(value)], said(result)
    assert 'ignored' not in said(result)


@pytest.mark.parametrize('mode,arm,value', [('live', '1', '45'), ('live', None, '45'), ('both', None, '45'),
                                            ('', None, '45'),
                                            ('paper', None, '44'), ('paper', None, '301'), ('paper', None, '5'),
                                            ('paper', None, '045'), ('paper', None, '45s'), ('paper', None, '-45'),
                                            ('paper', None, '$(id)'), ('paper', None, '1000'), ('paper', None, ' 45')])
def test_the_drill_interval_is_ignored_loudly_anywhere_else(guard, mode, arm, value):
    result, events = guard.run([None], mode=mode, live_arm=arm,
                               extra_env={'MMR_GATEWAY_RECOVERY_DRILL_INTERVAL': value})
    assert events[0] == ['sleep', 300], said(result)                    # the stub asserts the argument too
    assert ('MMR_GATEWAY_RECOVERY_DRILL_INTERVAL ignored (a single paper gateway only; 45..300 seconds)'
            in said(result))
    assert 'DRILL:' not in said(result)
    assert guard.echo_fields()['interval'] == '300'


def test_a_dual_mode_paper_gateway_gets_no_drill_interval(guard):
    result, events = guard.run([None], dual='yes', extra_env={'MMR_GATEWAY_RECOVERY_DRILL_INTERVAL': '45'})
    assert events[0] == ['sleep', 300] and 'MMR_GATEWAY_RECOVERY_DRILL_INTERVAL ignored' in said(result)


# ---------------------------------------------------------------- information only

def test_the_state_file_is_information_only(guard):
    guard.echo.mkdir()                                                   # cannot be replaced
    result, _ = guard.run(lost_run(3))
    assert result.returncode == 42, said(result)
    assert list(guard.echo.iterdir()) == []                              # and nothing is dropped into it


def test_the_restart_log_is_information_only_and_never_blocks(guard):
    os.mkfifo(guard.restart_log)
    result, _ = guard.run(lost_run(3))
    assert result.returncode == 42, said(result)
    assert guard.stamp.read_text() == f'{NOW}\n'


def test_the_restart_log_is_appended_not_replaced(guard):
    guard.restart_log.write_text('earlier line\n')
    assert guard.run(lost_run(3))[0].returncode == 42
    assert guard.log_lines()[0] == 'earlier line' and len(guard.log_lines()) == 2


def test_the_state_is_published_at_start_and_at_every_check(guard):
    result, _ = guard.run([statement(state='ok', seq=5)], checks=0)      # stopped before the first check
    assert guard.echo_fields() == {'at': str(NOW), 'gateway': 'paper', 'policy': 'restart', 'reason': 'armed',
                                   'interval': '300', 'checks': '0', 'verdict': 'started'}
    result, _ = guard.run([statement(state='ok', seq=5)])
    fields = guard.echo_fields()
    assert fields['verdict'] == 'says-ok' and fields['checks'] == '0' and fields['at'] == str(NOW)
    assert oct(guard.echo.stat().st_mode & 0o777) == '0o644'             # trader_service must be able to read it
    assert [path.name for path in guard.state.iterdir() if path.name.startswith('.')] == []


def test_the_state_says_what_the_port_trigger_saw(guard):
    guard.run([None], codes=[1])
    assert guard.echo_fields()['verdict'] == 'api-port-closed'
    guard.run([None], codes=[2])
    assert guard.echo_fields()['verdict'] == 'probe-unavailable'


def test_sigterm_between_checks_exits_without_a_request(guard):
    result, events = guard.run(lost_run(2))
    assert result.returncode == 0 and events[-1] == ['signal', 'TERM'] and not guard.stamp.exists()


def test_the_monitor_creates_its_directory_and_nothing_else_when_healthy(tmp_path):
    guard = Guard(tmp_path)
    shutil.rmtree(guard.state)
    result, _ = guard.run(['KEEP'] * 2)
    assert result.returncode == 0
    assert sorted(path.name for path in guard.state.iterdir()) == ['watchdog_state']


# ---------------------------------------------------------------- with the real API-port probe

def test_with_the_real_healthcheck_as_the_probe_both_triggers_work(guard):
    """The two real scripts together: ``timeout`` is the only stub between
    them and the world. The healthcheck's port probe (``-k 1 3``, Java's API
    port) and the watchdog's reach probe (``-k 1 5``, IBKR's login server) are
    told apart by their arguments; the port probe also plays the world, since
    the stub probe that usually does is not in use."""
    guard._executable(guard.bin / 'timeout', guard.common + f'''
assert sys.argv[1:3] == ['-k', '1'] and sys.argv[4] == 'bash', sys.argv
if sys.argv[3] == '3':                          # scripts/ib_gateway_healthcheck.sh
    assert sys.argv[-2:] == ['--', '4002'], sys.argv        # the paper gateway's API port
    index = sum(row[0] == 'port' for row in history)
    statements = control['statements']
    if index < len(statements) and statements[index] is not None:
        Path({str(guard.marker)!r}).write_text(statements[index])
    codes = control['codes']
    code = codes[min(index, len(codes) - 1)]
    record('port', code)
    raise SystemExit(code)
assert sys.argv[3] == '5' and sys.argv[-3] == '--', sys.argv        # the watchdog
record('reach', sys.argv[-2] + ':' + sys.argv[-1])
raise SystemExit(0)
''')

    lost, events = guard.run(lost_run(3), codes=[0, 0, 0], probe=HEALTHCHECK)       # port open, session lost
    assert lost.returncode == 42, said(lost)
    assert events == [['sleep', 300], ['port', 0], ['reach', 'login.example.test:4001']] * 3
    assert 'IBKR session lost with the API port up' in said(lost)
    assert guard.log_lines()[-1].startswith(f'mmr-restart-v1 at={NOW} cause=upstream action=restart ')
    guard.stamp.unlink()

    closed, events = guard.run([None] * 3, codes=[1, 1, 1], probe=HEALTHCHECK)      # port closed: the existing trigger
    assert closed.returncode == 42, said(closed)
    assert events == [['sleep', 300], ['port', 1]] * 3
    assert 'native API unavailable across three checks; requesting gateway container restart' in said(closed)
    assert guard.log_lines()[-1] == (f'mmr-restart-v1 at={NOW} cause=api-port action=restart gateway=paper '
                                     'policy=restart checks=3 :: -')
    guard.stamp.unlink()

    broken, _ = guard.run(lost_run(3), codes=[125, 125, 125], probe=HEALTHCHECK)    # the probe cannot run: neither
    assert broken.returncode == 0, said(broken)
    assert said(broken).count('probe unavailable (exit 2); failure streak cleared') == 3
    assert not guard.stamp.exists()
