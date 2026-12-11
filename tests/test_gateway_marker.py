"""The stateful half of the gateway recovery, without a Trader.

``UpstreamWatch`` (what one trader_service process knows about the gateway's
IBKR session), ``MarkerWriter`` (the only code that touches the directory the
gateway's watchdog reads), the setting, and the two readers of what the
watchdog leaves there. The decisions themselves are
``trader/trading/gateway_recovery.py``; the Trader's use of all this is
``tests/test_gateway_recovery_trader.py``.
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
import time

import pytest

from trader.trading import gateway_marker, gateway_recovery as gr
from trader.trading.gateway_marker import MarkerWriter, UpstreamWatch

BOOT = 'c' * 32
T0 = 1_796_924_087.0                    # the wall clock at a 1100
ALL_BROKEN = 64.0                       # every farm class had been broken for this long at the 1100


class _Connection:
    """Stands for an IB object: only its identity matters."""


def _lost_evidence(watch, connection, mono, *, farms_before=ALL_BROKEN, started=5000.0, tick_s=None, link=True):
    return watch.evidence(connection, True, link, (mono - started) + farms_before, tick_s, mono)


# ---------------------------------------------------------------- the setting

@pytest.mark.parametrize('raw,live,expected', [(600, False, 600), (600.0, True, 600), (0, False, 0), (0, True, 0),
                                               (0.0, True, 0), (60, False, 60), ('600', True, 600), ('0', False, 0),
                                               (86400, True, 86400), (86400, False, 86400), (601, True, 601)])
def test_lost_after_seconds_accepts(raw, live, expected):
    seconds = gateway_marker.lost_after_seconds(raw, live)
    assert seconds == expected and type(seconds) is int


@pytest.mark.parametrize('raw,live', [(59, False), (599, True), (60, True), (1, True), (1, False), (86401, False),
                                      (86401, True), (-1, False), (-600, True), (600.5, False), (True, False),
                                      (False, True), ('ten', False), ('', False), (None, False), (float('nan'), False),
                                      (float('inf'), False), (float('-inf'), True), ([600], False), (1e300, False)])
def test_lost_after_seconds_refuses(raw, live):
    with pytest.raises(ValueError, match='gateway_lost_after_s') as caught:
        gateway_marker.lost_after_seconds(raw, live)
    assert repr(raw) in str(caught.value)                       # the key AND the value


def test_the_refusal_names_the_range_for_the_mode():
    with pytest.raises(ValueError, match=r'outside 600\.\.86400 seconds for a live trader_service .*paper drill'):
        gateway_marker.lost_after_seconds(60, live=True)
    with pytest.raises(ValueError, match=r'outside 60\.\.86400 seconds for a paper trader_service'):
        gateway_marker.lost_after_seconds(59, live=False)
    with pytest.raises(ValueError, match=r'not a whole number of seconds .*otherwise 600\.\.86400'):
        gateway_marker.lost_after_seconds('soon', live=True)


def test_a_test_run_never_gets_the_live_directory():
    assert gateway_marker.marker_directory({'MMR_PYTEST': '1'}) is None
    assert gateway_marker.marker_directory({'MMR_PYTEST': '1', 'MMR_GATEWAY_RECOVERY_DIR': '/x/y'}) == '/x/y'
    assert gateway_marker.marker_directory({'MMR_PYTEST': '1', 'MMR_GATEWAY_RECOVERY_DIR': '   '}) is None
    assert gateway_marker.marker_directory({}).endswith('/.local/share/mmr/tws_settings/.mmr-recovery')
    assert not gateway_marker.marker_directory({}).startswith('~')
    assert gateway_marker.marker_directory({'MMR_GATEWAY_RECOVERY_DIR': '~/elsewhere'}) == os.path.expanduser('~/elsewhere')
    # this very run: conftest gave it a directory of its own, and it is not the live one
    here = gateway_marker.marker_directory()
    assert here is not None and 'mmr-pytest-recovery-' in here and os.path.isdir(here)
    assert os.path.realpath(here) != os.path.realpath(os.path.expanduser(gateway_marker.DEFAULT_DIRECTORY))


# ---------------------------------------------------------------- what the watchdog leaves beside the statement

WATCHDOG_LINE = 'mmr-watchdog-v1 at=1796924700 gateway=paper policy=restart reason=armed interval=300 checks=2 verdict=counting\n'


def test_the_watchdog_state_is_read_strictly():
    state = gateway_marker.parse_watchdog_state(WATCHDOG_LINE)
    assert state == gateway_marker.WatchdogState(1796924700, 'paper', 'restart', 'armed', 300, 2, 'counting')
    assert gateway_marker.parse_watchdog_state(WATCHDOG_LINE.rstrip('\n')) == state
    live = gateway_marker.parse_watchdog_state(
        'mmr-watchdog-v1 at=5 gateway=live policy=report reason=live-not-armed interval=300 checks=0 verdict=says-ok')
    assert (live.gateway, live.policy, live.reason, live.verdict) == ('live', 'report', 'live-not-armed', 'says-ok')


@pytest.mark.parametrize('text', [
    None, 5, b'mmr-watchdog-v1', '', 'junk',
    WATCHDOG_LINE + WATCHDOG_LINE,                                 # two lines
    ' ' + WATCHDOG_LINE,
    WATCHDOG_LINE.replace('v1', 'v2'),
    WATCHDOG_LINE.replace('gateway=paper', 'gateway=demo'),
    WATCHDOG_LINE.replace('policy=restart', 'policy=always'),
    WATCHDOG_LINE.replace('interval=300', 'interval=-300'),
    WATCHDOG_LINE.replace('interval=300', 'interval=30000'),
    WATCHDOG_LINE.replace('checks=2', 'checks=22'),
    WATCHDOG_LINE.replace('verdict=counting', 'verdict=Counting'),
    WATCHDOG_LINE.replace('at=1796924700', 'at=17969247000'),
    WATCHDOG_LINE.replace(' verdict=counting', ''),
    WATCHDOG_LINE.rstrip('\n') + ' extra=1\n',
])
def test_what_is_not_the_watchdog_s_line_is_nothing(text):
    assert gateway_marker.parse_watchdog_state(text) is None


STATEMENT_LINE = f'mmr-upstream-v1 state=lost mode=paper boot={BOOT} spell=1 seq=40 at=1796924689 since=1796923989 held=700 need=600'
RESTART_LOG = (
    'mmr-restart-v1 at=1796000000 cause=api-port action=restart gateway=paper policy=restart checks=3 :: -\n'
    f'mmr-restart-v1 at=1796924700 cause=upstream action=would-restart gateway=live policy=report checks=3 :: {STATEMENT_LINE}\n'
    f'mmr-restart-v1 at=1796924705 cause=upstream action=restart gateway=paper policy=restart checks=3 :: {STATEMENT_LINE}\n'
    'not a line of the log\n')


def test_the_newest_restart_is_read_from_the_log():
    record = gateway_marker.last_restart_record(RESTART_LOG)
    assert record == gateway_marker.RestartRecord(1796924705, 'upstream', 'restart', 'paper', STATEMENT_LINE)
    would = gateway_marker.last_restart_record(RESTART_LOG, action='would-restart')
    assert (would.at, would.gateway, would.action) == (1796924700, 'live', 'would-restart')
    first_only = gateway_marker.last_restart_record(RESTART_LOG.splitlines()[0])
    assert first_only == gateway_marker.RestartRecord(1796000000, 'api-port', 'restart', 'paper', '-')


@pytest.mark.parametrize('text', [None, 5, '', 'junk\n', 'mmr-restart-v1 at=5 cause=other action=restart gateway=paper '
                                  'policy=restart checks=3 :: -\n',
                                  'mmr-restart-v1 at=5 cause=upstream action=restart gateway=paper policy=restart '
                                  'checks=3 ::\n',
                                  # the tail of a log cut in the middle of a line
                                  'ion=restart gateway=paper policy=restart checks=3 :: -\n'])
def test_a_log_with_no_restart_line_has_no_record(text):
    assert gateway_marker.last_restart_record(text) is None


# ---------------------------------------------------------------- UpstreamWatch

def test_six_1100_lines_do_not_restart_the_clock():
    """2026-12-09 22:13:48-22:14:16: the gateway said 1100 five times in 28 s."""
    watch, ib = UpstreamWatch(BOOT, 'paper', 600), _Connection()
    watch.lost(ib, 5000.0, T0)
    for later in (1.2, 27.3, 28.3, 93.9, 94.0):
        watch.lost(ib, 5000.0 + later, T0 + later)
    assert watch.lost_since(ib) == (5000.0, T0)
    assert watch.evidence(ib, True, True, 700.0, None, 5100.0).lost_s == 100.0


def test_a_1100_from_another_ib_object_is_not_this_connection_s():
    watch, old, new = UpstreamWatch(BOOT, 'paper', 600), _Connection(), _Connection()
    watch.lost(old, 5000.0, T0)
    assert watch.lost_since(new) is None
    assert watch.evidence(new, True, True, 700.0, None, 5700.0).lost_s is None
    assert watch.observe(watch.evidence(new, True, True, 700.0, None, 5700.0), 5700.0, T0 + 700).statement.state == 'ok'
    # ... and a 1100 the NEW one delivers replaces the old one's, with its own clock
    watch.lost(new, 6000.0, T0 + 1000)
    assert watch.lost_since(new) == (6000.0, T0 + 1000) and watch.lost_since(old) is None


def test_a_farm_ok_from_another_ib_object_is_not_a_sign_of_life_here():
    watch, old, new = UpstreamWatch(BOOT, 'paper', 600), _Connection(), _Connection()
    watch.farm_ok(old, 4990.0)
    watch.lost(new, 5000.0, T0)
    assert watch.evidence(new, True, True, 700.0, None, 5600.0).farm_ok_s is None
    watch.farm_ok(new, 5590.0)
    assert watch.evidence(new, True, True, 700.0, None, 5600.0).farm_ok_s == 10.0


def test_a_closed_socket_is_never_evidence_of_a_connected_one():
    watch, ib = UpstreamWatch(BOOT, 'paper', 600), _Connection()
    watch.lost(ib, 5000.0, T0)
    for not_true in (False, None, 1, 'yes'):
        assert watch.evidence(ib, not_true, True, 700.0, None, 5700.0).socket_connected is False
    assert watch.evidence(ib, True, True, 700.0, None, 5700.0).socket_connected is True


def test_restored_withdraws_the_1100():
    watch, ib = UpstreamWatch(BOOT, 'paper', 600), _Connection()
    watch.lost(ib, 5000.0, T0)
    watch.restored()
    assert watch.lost_since(ib) is None
    watch.restored()                                               # a second 1102 is harmless
    watch.lost(ib, 6000.0, T0 + 1000)                              # and the next 1100 starts its own clock
    assert watch.lost_since(ib) == (6000.0, T0 + 1000)


def test_the_statement_counts_up_and_one_spell_stays_one_spell():
    watch, ib = UpstreamWatch(BOOT, 'paper', 600), _Connection()
    first = watch.observe(watch.evidence(ib, True, True, None, None, 4970.0), 4970.0, T0 - 30)
    assert first.statement == gr.Statement('ok', 'paper', BOOT, 0, 1, int(T0 - 30), 0, 0, 600) and first.alert == ''
    watch.lost(ib, 5000.0, T0)
    seen = []
    for pulse in range(1, 26):
        mono = 5000.0 + 30 * pulse
        observation = watch.observe(_lost_evidence(watch, ib, mono), mono, T0 + 30 * pulse)
        seen.append(observation)
        s = observation.statement
        assert (s.state, s.spell, s.seq, s.held, s.since) == ('lost', 1, pulse + 1, 30 * pulse, int(T0))
        assert observation.assessment.why == gr.WHY_1100
    assert [o.alert for o in seen] == [''] * 19 + ['lost'] + [''] * 5       # once, at 600 s


def test_three_missed_pulses_start_another_spell():
    """More than 90 s between two looks is not "continuously" (a suspended
    host, a wedged loop): the watchdog must start counting again."""
    watch, ib = UpstreamWatch(BOOT, 'paper', 600), _Connection()
    watch.lost(ib, 5000.0, T0)
    assert watch.observe(_lost_evidence(watch, ib, 5030.0), 5030.0, T0 + 30).statement.spell == 1
    assert watch.observe(_lost_evidence(watch, ib, 5120.0), 5120.0, T0 + 120).statement.spell == 1     # 90 s: the limit
    assert watch.observe(_lost_evidence(watch, ib, 5210.5), 5210.5, T0 + 210).statement.spell == 2     # 90.5 s
    assert watch.observe(_lost_evidence(watch, ib, 5240.5), 5240.5, T0 + 240).statement.spell == 2


def test_anything_but_lost_in_between_starts_another_spell():
    watch, ib = UpstreamWatch(BOOT, 'paper', 600), _Connection()
    watch.lost(ib, 5000.0, T0)
    assert watch.observe(_lost_evidence(watch, ib, 5030.0), 5030.0, T0 + 30).statement.spell == 1
    partial = watch.observe(_lost_evidence(watch, ib, 5060.0, link=False), 5060.0, T0 + 60)
    assert (partial.statement.state, partial.statement.spell, partial.statement.held) == ('partial', 1, 60)
    assert watch.observe(_lost_evidence(watch, ib, 5090.0), 5090.0, T0 + 90).statement.spell == 2
    # a tick: held went DOWN, so it is not the same spell either
    assert watch.observe(_lost_evidence(watch, ib, 5120.0, tick_s=4.0), 5120.0, T0 + 120).statement.spell == 3


def test_a_partial_before_any_lost_spell_carries_spell_zero():
    watch, ib = UpstreamWatch(BOOT, 'live', 900), _Connection()
    watch.lost(ib, 5000.0, T0)
    observation = watch.observe(watch.evidence(ib, True, True, None, None, 5045.0), 5045.0, T0 + 45)
    assert observation.statement == gr.Statement('partial', 'live', BOOT, 0, 1, int(T0 + 45), int(T0), 45, 900)
    assert observation.assessment == gr.Assessment('partial', 45.0, gr.WHY_FARMS)


def test_seq_and_spell_wrap_inside_the_widths_the_pattern_gives_them():
    watch, ib = UpstreamWatch(BOOT, 'paper', 600), _Connection()
    watch._seq, watch._spell = gr.MAX_SEQ, gr.MAX_SPELL
    watch.lost(ib, 5000.0, T0)
    observation = watch.observe(_lost_evidence(watch, ib, 5030.0), 5030.0, T0 + 30)
    assert (observation.statement.seq, observation.statement.spell) == (1, 1)
    assert gr.parse(gr.render(observation.statement)) == observation.statement
    watch._seq = gr.MAX_SEQ - 1
    assert watch.observe(_lost_evidence(watch, ib, 5060.0), 5060.0, T0 + 60).statement.seq == gr.MAX_SEQ


@pytest.mark.parametrize('epoch,at', [(0.0, gr.MAX_HELD), (-5.0, gr.MAX_HELD), (1e12, gr.MAX_EPOCH),
                                      (T0 + 0.9, int(T0))])
def test_a_wall_clock_the_statement_cannot_carry_is_clamped_not_raised(epoch, at):
    watch, ib = UpstreamWatch(BOOT, 'paper', 600), _Connection()
    assert watch.observe(watch.evidence(ib, True, True, None, None, 5000.0), 5000.0, epoch).statement.at == at


def test_the_error_is_due_once_at_maturity_and_again_every_half_hour():
    watch, ib = UpstreamWatch(BOOT, 'paper', 600), _Connection()
    watch.lost(ib, 5000.0, T0)
    alerts = {}
    for pulse in range(1, 3 * 120 + 1):                             # three hours of pulses
        mono = 5000.0 + 30 * pulse
        alert = watch.observe(_lost_evidence(watch, ib, mono), mono, T0 + 30 * pulse).alert
        if alert:
            alerts[30 * pulse] = alert
    assert alerts == {600: 'lost', 2400: 'lost', 4200: 'lost', 6000: 'lost', 7800: 'lost', 9600: 'lost'}


def test_an_unanswered_1100_that_is_not_stated_is_said_too_and_then_the_change_of_kind():
    watch, ib = UpstreamWatch(BOOT, 'paper', 600), _Connection()
    watch.lost(ib, 5000.0, T0)
    said = {}
    for pulse in range(1, 61):
        mono = 5000.0 + 30 * pulse
        # not every farm class is broken until the 40th pulse
        farms = None if pulse < 40 else (mono - (5000.0 + 30 * 40))
        observation = watch.observe(watch.evidence(ib, True, True, farms, None, mono), mono, T0 + 30 * pulse)
        if observation.alert:
            said[30 * pulse] = (observation.alert, observation.statement.state)
    # 600 s: unanswered, partial. 1200 s: every class broken, but only just. 1800 s: lost for 600 s.
    assert said == {600: ('unasserted', 'partial'), 1800: ('lost', 'lost')}


def test_over_is_said_once_when_what_was_said_ends_and_never_for_what_was_not():
    watch, ib = UpstreamWatch(BOOT, 'paper', 600), _Connection()
    watch.lost(ib, 5000.0, T0)
    watch.restored()                                                # healed before anything was said
    assert watch.observe(watch.evidence(ib, True, True, None, None, 5030.0), 5030.0, T0 + 30).alert == ''
    watch.lost(ib, 6000.0, T0 + 1000)
    assert watch.observe(_lost_evidence(watch, ib, 6600.0, started=6000.0), 6600.0, T0 + 1600).alert == 'lost'
    watch.restored()
    over = watch.observe(watch.evidence(ib, True, True, None, None, 6607.0), 6607.0, T0 + 1607)
    assert (over.alert, over.statement.state) == ('over', 'ok')
    assert watch.observe(watch.evidence(ib, True, True, None, None, 6637.0), 6637.0, T0 + 1637).alert == ''


def test_over_is_said_when_the_socket_closes_under_a_stated_loss():
    watch, ib = UpstreamWatch(BOOT, 'paper', 600), _Connection()
    watch.lost(ib, 5000.0, T0)
    assert watch.observe(_lost_evidence(watch, ib, 5600.0), 5600.0, T0 + 600).alert == 'lost'
    closed = watch.observe(watch.evidence(ib, False, True, 664.0, None, 5601.0), 5601.0, T0 + 601)
    assert (closed.alert, closed.statement.state) == ('over', 'down')


def test_a_new_1100_is_a_new_error_even_inside_the_half_hour():
    watch, ib = UpstreamWatch(BOOT, 'paper', 600), _Connection()
    watch.lost(ib, 5000.0, T0)
    assert watch.observe(_lost_evidence(watch, ib, 5600.0), 5600.0, T0 + 600).alert == 'lost'
    watch.restored()
    watch.lost(ib, 5700.0, T0 + 700)
    assert watch.observe(_lost_evidence(watch, ib, 6300.0, started=5700.0, farms_before=764.0), 6300.0,
                         T0 + 1300).alert == 'lost'


# ---------------------------------------------------------------- MarkerWriter

LINE = 'mmr-upstream-v1 state=ok mode=paper boot=' + BOOT + ' spell=0 seq=1 at=1796924087 since=0 held=0 need=600\n'


def test_the_writer_never_creates_the_directory_and_starts_when_it_appears(tmp_path, caplog):
    directory = tmp_path / 'not yet'
    writer = MarkerWriter(str(directory), logging.getLogger('test'))
    caplog.set_level(logging.INFO)
    writer.submit('first\n')
    writer.submit('second\n')
    assert not directory.exists()
    assert caplog.text.count('cannot write the gateway recovery statement') == 1     # said once
    assert 'the gateway watchdog will NOT restart the gateway for a lost IBKR upstream session' in caplog.text
    assert writer.seen['error'].startswith('FileNotFoundError: ') and 'the gateway watchdog creates it' in writer.seen['error']
    directory.mkdir()
    writer.submit('third\n')
    assert (directory / 'upstream_state').read_text() == 'third\n'
    assert caplog.text.count('the gateway recovery statement is being written again') == 1
    assert [p.name for p in directory.iterdir()] == ['upstream_state']               # no litter
    assert oct((directory / 'upstream_state').stat().st_mode & 0o777) == '0o644'     # the gateway's user reads it
    assert writer.seen == {'error': None, 'watchdog': None, 'restart_log': None, 'hold': False,
                           'read_at': writer.seen['read_at']}


@pytest.mark.skipif(hasattr(os, 'geteuid') and os.geteuid() == 0, reason='root writes anywhere')
def test_a_write_that_keeps_failing_is_said_once_not_at_every_pulse(tmp_path, caplog):
    """The system's own message names a different temporary file at every
    attempt; read as it stands that was one WARNING per pulse for ever."""
    directory = tmp_path / 'read only'
    directory.mkdir()
    directory.chmod(0o555)
    try:
        writer = MarkerWriter(str(directory), logging.getLogger('test'))
        caplog.set_level(logging.INFO)
        for _ in range(5):
            writer.submit(LINE)
        assert caplog.text.count('cannot write the gateway recovery statement') == 1
        assert writer.seen['error'] == f'PermissionError: Permission denied: {directory}'
    finally:
        directory.chmod(0o755)
    assert list(directory.iterdir()) == []
    writer.submit(LINE)
    assert (directory / 'upstream_state').read_text() == LINE and 'is being written again' in caplog.text


def test_no_directory_is_off_and_says_nothing(caplog):
    writer = MarkerWriter(None, logging.getLogger('test'))
    caplog.set_level(logging.DEBUG)
    writer.submit(LINE)
    assert writer.seen['error'] == 'off' and caplog.text == ''
    assert MarkerWriter('', logging.getLogger('test')).write(LINE)['error'] == 'off'


def test_a_statement_that_is_not_ascii_is_refused_not_half_written(tmp_path):
    writer = MarkerWriter(str(tmp_path))
    (tmp_path / 'upstream_state').write_text(LINE)
    result = writer.write('café\n')
    assert result['error'].startswith('UnicodeEncodeError')
    assert (tmp_path / 'upstream_state').read_text() == LINE                         # the old line is intact
    assert [p.name for p in tmp_path.iterdir()] == ['upstream_state']


def test_the_write_reads_what_the_watchdog_left_and_only_regular_files(tmp_path):
    writer = MarkerWriter(str(tmp_path))
    (tmp_path / 'watchdog_state').write_text(WATCHDOG_LINE)
    (tmp_path / 'restart_log').write_text(RESTART_LOG)
    result = writer.write(LINE)
    assert result['error'] is None and result['watchdog'] == WATCHDOG_LINE and result['restart_log'] == RESTART_LOG
    assert result['hold'] is False
    (tmp_path / 'hold').symlink_to(tmp_path / 'nowhere')            # a dangling symlink still holds, as for the watchdog
    assert writer.write(LINE)['hold'] is True
    # a FIFO or a directory of those names is never opened (a FIFO would block the writer thread for good)
    (tmp_path / 'watchdog_state').unlink()
    os.mkfifo(tmp_path / 'watchdog_state')
    (tmp_path / 'restart_log').unlink()
    (tmp_path / 'restart_log').mkdir()
    done = []
    thread = threading.Thread(target=lambda: done.append(writer.write(LINE)), daemon=True)
    thread.start()
    thread.join(10)
    assert done and done[0]['watchdog'] is None and done[0]['restart_log'] is None and done[0]['error'] is None


def test_a_fifo_named_restart_log_is_never_opened(tmp_path):
    """Opening a FIFO to read it waits until somebody writes to it. Here that
    is for good, on the one thread that writes the statement: the heartbeat
    stops, and with it the recovery. (The test above puts the FIFO in place of
    `watchdog_state`; `restart_log` has the same guard, and nothing held it.)"""
    writer = MarkerWriter(str(tmp_path))
    (tmp_path / 'watchdog_state').write_text(WATCHDOG_LINE)
    os.mkfifo(tmp_path / 'restart_log')
    done = []
    thread = threading.Thread(target=lambda: done.append(writer.write(LINE)), daemon=True)
    thread.start()
    thread.join(60)                 # milliseconds unless it is waiting on the FIFO
    waiting = thread.is_alive()
    if waiting:                     # let it go before failing: a writer makes the open return
        os.close(os.open(tmp_path / 'restart_log', os.O_WRONLY))
        thread.join(60)
    assert not waiting
    assert done[0]['restart_log'] is None and done[0]['watchdog'] == WATCHDOG_LINE and done[0]['error'] is None
    assert (tmp_path / 'upstream_state').read_text() == LINE


def test_the_statement_is_replaced_never_rewritten(tmp_path, monkeypatch):
    """The watchdog may open the file at any instant, and what it finds decides
    whether a gateway is restarted: it must be the old line or the new one,
    whole. So the new line is written to another file, synced, and put in
    place of the old one by name. A statement written in place is, for a
    moment, an empty file and then half a line."""
    writer = MarkerWriter(str(tmp_path))
    path = tmp_path / 'upstream_state'
    assert writer.write(LINE)['error'] is None
    witness = tmp_path / 'the file that is there now'
    os.link(path, witness)                                          # a second name for the SAME file
    steps = []
    fsync, replace = os.fsync, os.replace

    def watched_fsync(handle):
        steps.append(('synced', os.fstat(handle).st_size, oct(os.fstat(handle).st_mode & 0o777)))
        return fsync(handle)

    def watched_replace(source, target):
        source, target = str(source), str(target)
        steps.append(('replaced', os.path.dirname(source), os.path.basename(source).startswith('.upstream_state.'),
                      open(source).read(), oct(os.stat(source).st_mode & 0o777), open(target).read(),
                      os.path.basename(target)))
        return replace(source, target)
    monkeypatch.setattr(gateway_marker.os, 'fsync', watched_fsync)
    monkeypatch.setattr(gateway_marker.os, 'replace', watched_replace)
    newer = LINE.replace(' seq=1 ', ' seq=2 ')
    assert newer != LINE and writer.write(newer)['error'] is None
    assert path.read_text() == newer
    assert witness.read_text() == LINE                              # the old file was never written to
    # written in full, THEN synced, THEN named - and a reader of the name saw the old line until that instant
    assert steps == [('synced', len(newer), steps[0][2]),
                     ('replaced', str(tmp_path), True, newer, '0o644', LINE, 'upstream_state')]
    assert sorted(p.name for p in tmp_path.iterdir()) == ['the file that is there now', 'upstream_state']


def test_only_the_tail_of_a_long_restart_log_is_read(tmp_path):
    writer = MarkerWriter(str(tmp_path))
    lines = [f'mmr-restart-v1 at={1796000000 + index} cause=api-port action=restart gateway=paper policy=restart '
             f'checks=3 :: -\n' for index in range(500)]
    (tmp_path / 'restart_log').write_text(''.join(lines))
    (tmp_path / 'watchdog_state').write_text(WATCHDOG_LINE + 'x' * 5000)
    result = writer.write(LINE)
    assert len(result['restart_log']) == 4096 and len(result['watchdog']) == 512
    assert gateway_marker.last_restart_record(result['restart_log']).at == 1796000499


def test_the_newest_statement_wins_and_two_writes_never_overlap(tmp_path):
    writer = MarkerWriter(str(tmp_path))
    release, written, overlapping = threading.Event(), [], []
    busy = threading.Lock()
    original = writer.write

    def slow(text):
        if not busy.acquire(blocking=False):
            overlapping.append(text)
        try:
            written.append(text)
            if text == 'one\n':
                release.wait(10)
            return original(text)
        finally:
            if busy.locked():
                busy.release()
    writer.write = slow

    async def scenario():
        writer.submit('one\n')
        for _ in range(3000):                                       # until the thread has TAKEN 'one' (not a
            if written:                                             # fixed nap: a busy machine starts threads late)
                break
            await asyncio.sleep(0.01)
        assert written == ['one\n']
        for text in ('two\n', 'three\n', 'four\n', 'five\n'):
            writer.submit(text)                                     # while 'one' is out: only the newest waits
        release.set()
        for _ in range(1000):
            await asyncio.sleep(0.01)
            if written[-1] == 'five\n' and (tmp_path / 'upstream_state').read_text() == 'five\n':
                break
    asyncio.run(scenario())
    assert writer.drain(10.0)
    assert written == ['one\n', 'five\n'] and overlapping == []
    assert (tmp_path / 'upstream_state').read_text() == 'five\n'


def test_with_a_running_loop_the_caller_never_waits_for_the_disk(tmp_path):
    writer = MarkerWriter(str(tmp_path))
    release = threading.Event()
    original = writer.write

    def blocked(text):
        release.wait(10)
        return original(text)
    writer.write = blocked
    seen = []
    writer.on_seen = seen.append

    async def scenario():
        started = time.monotonic()
        writer.submit(LINE)
        assert time.monotonic() - started < 5.0                     # returned while the write (10 s) is still out
        assert not (tmp_path / 'upstream_state').exists()
        release.set()
        for _ in range(1000):
            await asyncio.sleep(0.01)
            if seen:
                break
    asyncio.run(scenario())
    assert (tmp_path / 'upstream_state').read_text() == LINE
    assert seen and seen[0]['error'] is None                        # handed to the loop when the write completed


def test_what_a_write_found_is_handed_to_the_loop_not_called_in_from_the_writer_thread(tmp_path):
    """The listener is the Trader (what the watchdog left beside the statement:
    its state, its restarts, the hold), and Trader state belongs to the event
    loop. The writer thread hands its result over; it does not call in."""
    writer = MarkerWriter(str(tmp_path))
    seen = []
    writer.on_seen = lambda result: seen.append((threading.get_ident(), result['error']))

    async def scenario():
        writer.submit(LINE)
        for _ in range(6000):
            await asyncio.sleep(0.01)
            if seen:
                break
        return threading.get_ident()
    loop_thread = asyncio.run(scenario())
    assert seen == [(loop_thread, None)]
    assert (tmp_path / 'upstream_state').read_text() == LINE


def test_a_writer_whose_loop_closes_with_a_write_outstanding_keeps_writing(tmp_path):
    """A writer that cleared its busy flag from a loop callback stopped for
    good here: the callback never ran."""
    writer = MarkerWriter(str(tmp_path))
    release = threading.Event()
    original = writer.write

    def blocked(text):
        release.wait(10)
        return original(text)
    writer.write = blocked

    async def leave_it_out():
        writer.submit('first\n')
    asyncio.run(leave_it_out())                                     # the loop is closed; the write is still out
    release.set()
    assert writer.drain(10.0)
    assert (tmp_path / 'upstream_state').read_text() == 'first\n'
    assert writer.seen['error'] is None                             # finished on the writer thread itself
    writer.write = original
    writer.submit('second\n')                                       # no loop: written where it stands
    assert (tmp_path / 'upstream_state').read_text() == 'second\n'

    async def again():
        writer.submit('third\n')
        await asyncio.sleep(0)
    asyncio.run(again())
    assert writer.drain(10.0) and (tmp_path / 'upstream_state').read_text() == 'third\n'


def test_a_thread_that_cannot_start_does_not_wedge_the_writer(tmp_path, monkeypatch, caplog):
    writer = MarkerWriter(str(tmp_path), logging.getLogger('test'))
    caplog.set_level(logging.WARNING)

    def no_threads(self):
        raise RuntimeError("can't start new thread")
    with monkeypatch.context() as patch:
        patch.setattr(threading.Thread, 'start', no_threads)

        async def refused():
            writer.submit('first\n')                                # must not raise into the pulse
        asyncio.run(refused())
    assert "gateway recovery statement not written: can't start new thread" in caplog.text
    assert writer.drain(0.5)                                        # nothing is out, nothing is waiting

    async def works():
        writer.submit('second\n')
        await asyncio.sleep(0)
    asyncio.run(works())
    assert writer.drain(10.0) and (tmp_path / 'upstream_state').read_text() == 'second\n'


def test_a_callback_that_raises_does_not_reach_the_caller(tmp_path, caplog):
    writer = MarkerWriter(str(tmp_path), logging.getLogger('test'))

    def boom(result):
        raise RuntimeError('listener bug')
    writer.on_seen = boom
    caplog.set_level(logging.WARNING)
    writer.submit(LINE)
    assert (tmp_path / 'upstream_state').read_text() == LINE
    assert 'gateway recovery: reading the watchdog state failed: listener bug' in caplog.text


def test_drain_times_out_while_a_write_is_out(tmp_path):
    writer = MarkerWriter(str(tmp_path))
    release = threading.Event()
    original = writer.write
    writer.write = lambda text: (release.wait(10), original(text))[1]

    async def leave_it_out():
        writer.submit(LINE)
    asyncio.run(leave_it_out())
    assert writer.drain(0.1) is False
    release.set()
    assert writer.drain(10.0) is True
