"""The trader's half of the gateway recovery, through the real Trader methods.

2026-12-10: the paper gateway was logged out of IBKR for 1 h 45 min with its
API port up. trader_service was the only party that heard IB say so (1100,
never answered; every class of farm broken) and did nothing with it but set a
flag. It now assesses that evidence at every pulse, states it in the directory
the gateway's watchdog reads, and says it in its own log.

The Traders here are built the way the suite builds them (``object.__new__``
and a handful of attributes; no connection, no service) and driven through
``_on_ib_error`` / ``_on_farm_ok`` / ``connected_event`` /
``disconnected_event`` / ``_log_pulse`` / ``status`` with IB's own texts from
the incident. A group near the end uses the real ``__init__``, ``connect``
and ``shutdown``; the last ones close the loop with the real bash watchdog
(``gateway_watchdog_sandbox``), check by check.

``scripts/gateway_glue_mutants.py`` holds the wrong versions of this glue that
a test here must each catch.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
import threading
from types import SimpleNamespace

import pytest
from eventkit import Event

from trader.trading import gateway_marker, gateway_recovery as gr, ib_farms, trading_runtime as runtime

Trader = runtime.Trader
BOOT = 'c' * 32
T0 = 1_796_924_087.0                    # the wall clock at the 1100
BROKEN = [(2157, 'Sec-def data farm connection is broken:secdefil'),
          (2103, 'Market data farm connection is broken:usfarm'),
          (2103, 'Market data farm connection is broken:afarm'),
          (2105, 'HMDS data farm connection is broken:ushmds'),
          (2105, 'HMDS data farm connection is broken:apachmds')]
LOST_TEXT = 'Connectivity between IBKR and Trader Workstation has been lost.'
RESTORED_TEXT = 'Connectivity between IBKR and Trader Workstation has been restored - data maintained.'
INACTIVE_TEXT = 'HMDS data farm connection is inactive but should be available upon demand.ushmds'


class Clock:
    """Both clocks the glue reads, moved together."""

    def __init__(self, monkeypatch, mono=5000.0, wall=T0):
        self.mono, self.wall = mono, wall
        monkeypatch.setattr(runtime.time, 'monotonic', lambda: self.mono)
        monkeypatch.setattr(runtime.time, 'time', lambda: self.wall)

    def advance(self, seconds):
        self.mono += seconds
        self.wall += seconds


def _ib(connected=True):
    ib = SimpleNamespace(connected=connected)
    ib.isConnected = lambda: ib.connected
    return ib


def _trader(directory, need=600, mode='paper'):
    trader = object.__new__(Trader)
    trader.client = SimpleNamespace(ib=_ib(), _md_last_tick_at=0.0)
    trader.data = object()
    trader._ib_upstream_connected = True
    trader._ib_upstream_error = ''
    trader._ib_upstream_ib = trader.client.ib
    trader._in_connected_event = True
    trader._reconnecting = True
    trader._invalidate_account_pnl = lambda: None
    trader._ensure_account_pnl_subscription = lambda: None
    trader._link_state = runtime._LinkState(True, 0.0, 0, '')
    trader._probe_link = lambda: None           # the pulse starts a live round trip; not here
    trader._proposal_sweep_counter = 1          # ... and sweeps stale proposals on its first beat; not here
    trader._gateway_watch = gateway_marker.UpstreamWatch(BOOT, mode, need)
    trader._gateway_marker = gateway_marker.MarkerWriter(str(directory), logging.getLogger('test'))
    trader._gateway_marker.on_seen = trader._gateway_files_seen
    return trader


def _error(trader, code, text):
    trader._on_ib_error(SimpleNamespace(errorCode=code, errorString=text))


def _statement(directory):
    return gr.parse((Path(directory) / 'upstream_state').read_text())


@pytest.fixture
def state(tmp_path):
    directory = tmp_path / '.mmr-recovery'
    directory.mkdir()
    return directory


def _incident(trader, clock):
    """The recorded opening of 2026-12-10: every farm class broken, 64 s later the 1100."""
    for code, text in BROKEN:
        _error(trader, code, text)
    clock.advance(64)
    _error(trader, 1100, LOST_TEXT)


def _on_a_loop_until_handed_over(trader, event):
    """Run one of the Trader's event coroutines on a loop, and keep that loop
    alive until what its statement's write FOUND has been handed back to the
    Trader - for a test that goes on to assert what the Trader did with it.

    ``asyncio.run(trader.disconnected_event())`` followed by ``drain()`` does
    not wait for that. The writer's thread hands its result to the loop with
    ``call_soon_threadsafe``, which raises only once the loop is CLOSED: a
    result that arrives after the loop's last iteration and before
    ``close()`` is accepted and never run. The statement is on disk and
    ``drain()`` returns True; ``_gateway_files_seen`` never happens. The
    window is microseconds wide and a busy machine finds it (final review of
    2026-12-11: twice in forty-five runs of this file, and with the write
    delayed by 0.4 ms three times in fifty-six) - which made a mutation run
    record two wrong watchdog scripts as killed that no test notices.

    The service does not have the window: its loop does not close under a
    write except at shutdown, and ``shutdown()`` waits for the write on the
    loop, as this does. ``drain()`` returns after the writer's thread has
    scheduled the hand-over, so the hand-over is ahead of it in the loop's
    queue; the last line gives the loop one more turn all the same.
    """
    async def scenario():
        await event()
        assert await asyncio.to_thread(trader._gateway_marker.drain, 10.0)
        await asyncio.sleep(0)
    asyncio.run(scenario())


def test_the_trader_s_part_is_the_nine_methods_the_documents_name():
    """CLAUDE.md ("Behaviours changed 2026-12-11", the bullet on what
    trader_service states) names the Trader's part of the recovery method by
    method. It said "five small methods" after two more had been added. A
    method added or renamed here fails until that sentence - and
    ``scripts/gateway_glue_mutants.py``, which holds each of them to a test -
    has been read again."""
    part = {name for name, value in vars(Trader).items() if 'gateway' in name and callable(value)} | {'_farm_epoch'}
    assert part == {'_publish_gateway_state', '_say_gateway_state', '_gateway_unstated_reason', '_gateway_prospect',
                    '_say_gateway_prospect_change', '_gateway_files_seen', '_gateway_pulse_text', '_gateway_status',
                    '_farm_epoch'}
    assert callable(Trader._farm_epoch)


# ---------------------------------------------------------------- the incident

def test_the_incident_pulse_by_pulse(state, monkeypatch, caplog):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    caplog.set_level(logging.INFO)
    trader._publish_gateway_state()
    assert _statement(state) == gr.Statement('ok', 'paper', BOOT, 0, 1, int(T0), 0, 0, 600)
    _incident(trader, clock)
    helds = []
    for _ in range(25):
        clock.advance(30)
        trader._publish_gateway_state()
        s = _statement(state)
        assert s.state == 'lost' and s.mode == 'paper' and s.boot == BOOT and s.spell == 1 and s.need == 600
        assert s.since == s.at - s.held == int(T0) + 64
        helds.append(s.held)
    assert helds == [30 * n for n in range(1, 26)]
    assert _statement(state).seq == 26                                       # one statement a look, from 1
    mature = [r for r in caplog.records if 'has been logged out of IBKR for' in r.getMessage()]
    assert len(mature) == 1 and mature[0].levelno == logging.ERROR          # once, at maturity
    assert mature[0].getMessage() == (
        'the gateway has been logged out of IBKR for 600s with its API port up: IB reported the connection lost '
        '(1100) at 17:35:51 UTC and has not restored it, every class of data farm is reported broken (afarm, '
        f'apachmds, secdefil, usfarm, ushmds) and no market data has arrived. Stated for the gateway watchdog (spell '
        f'{BOOT[:8]}/1): NO gateway watchdog is reading it (the gateway container has not been restarted since this '
        'was deployed, or its monitor is not running): nothing will be restarted. By hand: `docker restart` the '
        'ib-gateway container (on a live account the new login needs the IBKR Mobile approval). Do not restart '
        'trader_service instead: a new process has not heard the 1100, so it would report a healthy gateway and '
        'state nothing for the watchdog.')
    assert 'NOT being stated' not in caplog.text
    status = trader.status()
    block = status['gateway_recovery']
    assert (block['state'], block['held_s'], block['need_s'], block['why']) == ('lost', 750, 600, '1100')
    assert block['statement'] == 'written' and block['hold'] is False and block['unanswered_s'] == 750.0
    assert block['prospect'].startswith('NO gateway watchdog is reading it')
    assert 'watchdog' not in block and 'last_restart' not in block
    assert status['ib_upstream_down_s'] == 750.0
    assert status['ib_upstream_connected'] is False and status['ib_connected'] is True      # the existing flags are untouched
    assert status['ib_farms_down'] == ['afarm', 'apachmds', 'secdefil', 'usfarm', 'ushmds']
    assert trader._gateway_pulse_text() == ' gateway=lost:750s'


def test_the_pulse_carries_the_state_while_a_1100_stands_and_nothing_otherwise(state, monkeypatch, caplog):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    caplog.set_level(logging.INFO)
    trader._log_pulse()
    assert 'gateway=' not in caplog.text                                     # a healthy pulse reads as it always has
    _incident(trader, clock)
    clock.advance(30)
    trader._log_pulse()
    pulse = [r.getMessage() for r in caplog.records if r.getMessage().startswith('pulse ')][-1]
    assert pulse.endswith(' farms_down=[afarm,apachmds,secdefil,usfarm,ushmds] gateway=lost:30s')
    assert _statement(state).held == 30                                      # the pulse is what publishes
    clock.advance(7)
    _error(trader, 1102, RESTORED_TEXT)
    clock.advance(23)
    caplog.clear()
    trader._log_pulse()
    assert 'gateway=' not in caplog.text


def test_the_error_is_said_again_every_half_hour_while_it_stands(state, monkeypatch, caplog):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    caplog.set_level(logging.ERROR)
    _incident(trader, clock)
    for _ in range(int(3 * 3600 / 30)):
        clock.advance(30)
        trader._publish_gateway_state()
    said = [r for r in caplog.records if 'has been logged out of IBKR for' in r.getMessage()]
    assert len(said) == 6                                                    # at 600 s, then every 1800 s
    assert [r.getMessage().split(' for ')[1].split('s ')[0] for r in said] == ['600', '2400', '4200', '6000', '7800',
                                                                              '9600']


# ---------------------------------------------------------------- what withdraws it, at once

def test_1102_withdraws_the_statement_at_once(state, monkeypatch, caplog):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    caplog.set_level(logging.INFO)
    _incident(trader, clock)
    for _ in range(21):
        clock.advance(30)
        trader._publish_gateway_state()
    assert _statement(state).state == 'lost' and _statement(state).held == 630
    clock.advance(7)
    _error(trader, 1102, RESTORED_TEXT)                                      # no pulse in between
    assert _statement(state) == gr.Statement('ok', 'paper', BOOT, 0, 22, int(clock.wall), 0, 0, 600)
    assert 'the IBKR-session loss (1100) reported above is over: IB restored the connection' in caplog.text
    clock.advance(2)
    status = trader.status()
    assert 'ib_upstream_down_s' not in status and status['gateway_recovery']['unanswered_s'] is None
    assert trader._gateway_pulse_text() == ''


def test_1101_withdraws_it_too_and_still_reconnects(state, monkeypatch):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    reconnects = []
    trader._schedule_reconnect = lambda: reconnects.append(True)
    _incident(trader, clock)
    clock.advance(30)
    trader._publish_gateway_state()
    assert _statement(state).state == 'lost'
    _error(trader, 1101, 'Connectivity between IBKR and Trader Workstation has been restored - data lost.')
    assert _statement(state).state == 'ok' and reconnects == [True]


def test_a_healed_1100_that_was_never_said_is_not_announced_as_over(state, monkeypatch, caplog):
    """The common case (94 s at most on record): no ERROR, so no "is over"."""
    clock = Clock(monkeypatch)
    trader = _trader(state)
    caplog.set_level(logging.INFO)
    _incident(trader, clock)
    clock.advance(30)
    trader._publish_gateway_state()
    clock.advance(2)
    _error(trader, 1102, RESTORED_TEXT)
    assert _statement(state).state == 'ok'
    assert 'reported above is over' not in caplog.text and 'logged out of IBKR' not in caplog.text


def test_a_closed_socket_says_down_at_once_and_a_new_connection_starts_clean(state, monkeypatch, caplog):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    caplog.set_level(logging.WARNING)
    _incident(trader, clock)
    for _ in range(21):
        clock.advance(30)
        trader._publish_gateway_state()
    assert _statement(state).state == 'lost'
    trader.client.ib.connected = False
    asyncio.run(trader.disconnected_event())                                 # _reconnecting: no loop is started
    assert trader._gateway_marker.drain(10.0)
    assert _statement(state).state == 'down'
    assert 'the IBKR-session loss (1100) reported above is over: the gateway socket closed' in caplog.text
    # While the socket is down the 1100 and the farm list are the old connection's.
    clock.advance(30)
    trader._publish_gateway_state()
    assert _statement(state).state == 'down'
    clock.advance(2)
    assert 'ib_upstream_down_s' not in trader.status()
    trader.client.ib = _ib()
    asyncio.run(trader.connected_event())
    assert trader._gateway_marker.drain(10.0)
    assert _statement(state).state == 'ok'
    clock.advance(2)
    assert trader.status()['ib_farms_down'] == []
    for _ in range(30):
        clock.advance(30)
        trader._publish_gateway_state()
    assert _statement(state).state == 'ok'                                   # nothing is inherited over 15 minutes


def test_a_delayed_disconnect_event_of_a_replaced_ib_object_does_not_say_down(state, monkeypatch):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    trader._publish_gateway_state()
    clock.advance(1)
    asyncio.run(trader.disconnected_event())                                 # the socket is (again) connected
    assert trader._gateway_marker.drain(10.0)
    assert _statement(state).state == 'ok' and _statement(state).seq == 2


def test_a_farm_reported_ok_restarts_the_count_and_the_spell(state, monkeypatch):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    _incident(trader, clock)
    for _ in range(10):
        clock.advance(30)
        trader._publish_gateway_state()
    assert _statement(state).held == 300 and _statement(state).spell == 1
    clock.advance(5)
    # One of the two HMDS farms is back: the class is still broken (apachmds), but it is a sign of life.
    trader._on_farm_ok(2106, 'HMDS data farm connection is OK:ushmds')
    s = _statement(state)                                                    # rewritten at once
    assert s.state == 'lost' and s.held == 0 and s.spell == 2 and s.seq == 11
    clock.advance(30)
    trader._publish_gateway_state()
    assert _statement(state).held == 30 and _statement(state).spell == 2
    assert trader._gateway_observation.assessment.why == gr.WHY_FARM_OK


def test_a_farm_ok_while_nothing_is_stated_does_not_write(state, monkeypatch):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    trader._publish_gateway_state()
    clock.advance(5)
    trader._on_farm_ok(2104, 'Market data farm connection is OK:usfarm')
    assert _statement(state).seq == 1                                        # the next pulse will say what is true


def test_an_inactive_message_is_not_a_sign_of_life(state, monkeypatch):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    _incident(trader, clock)
    clock.advance(300)
    trader._publish_gateway_state()
    trader._on_farm_ok(2107, INACTIVE_TEXT)
    assert _statement(state).seq == 1                                        # nothing was rewritten
    clock.advance(30)
    trader._publish_gateway_state()
    s = _statement(state)
    assert s.state == 'lost' and s.held == 330 and s.spell == 1              # apachmds still holds the class
    assert trader._farms().down() == ['afarm', 'apachmds', 'secdefil', 'usfarm']


def test_today_s_farm_name_lets_one_inactive_message_blind_the_trigger(state, monkeypatch):
    """The defect the farm_name change closed, with that change taken out: a
    real 2107 text named no farm, so it cleared its whole class - and "every
    class of farm broken" stopped being true in the middle of the incident."""
    def farm_name_until_2026_12_11(message):
        text = str(message or '')
        return text.rsplit(':', 1)[1].strip() if ':' in text else ''
    monkeypatch.setattr(ib_farms, 'farm_name', farm_name_until_2026_12_11)
    clock = Clock(monkeypatch)
    trader = _trader(state)
    _incident(trader, clock)
    clock.advance(300)
    trader._publish_gateway_state()
    assert _statement(state).state == 'lost'
    trader._on_farm_ok(2107, INACTIVE_TEXT)
    clock.advance(30)
    trader._publish_gateway_state()
    assert _statement(state).state == 'partial'                              # both HMDS farms were dropped


def test_a_tick_restarts_the_count(state, monkeypatch):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    _incident(trader, clock)
    for _ in range(10):
        clock.advance(30)
        trader._publish_gateway_state()
    trader.client._md_last_tick_at = clock.wall - 4
    clock.advance(30)
    trader._publish_gateway_state()
    s = _statement(state)
    assert s.state == 'lost' and s.held == 34 and s.spell == 2
    assert trader._gateway_observation.assessment.why == gr.WHY_TICK


def test_a_tick_from_before_the_1100_changes_nothing(state, monkeypatch):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    trader.client._md_last_tick_at = clock.wall - 20                        # the last tick, 20 s before the farms broke
    _incident(trader, clock)
    clock.advance(600)
    trader._publish_gateway_state()
    assert (_statement(state).state, _statement(state).held) == ('lost', 600)


# ---------------------------------------------------------------- what is never stated

def test_1100_without_every_farm_class_is_said_once_and_never_stated(state, monkeypatch, caplog):
    """IBKR's nightly reset held open, or a history farm that was idle: not
    every class of farm is reported broken."""
    clock = Clock(monkeypatch)
    trader = _trader(state)
    caplog.set_level(logging.INFO)
    _error(trader, 2103, 'Market data farm connection is broken:usfarm')
    _error(trader, 1100, LOST_TEXT)
    for _ in range(25):
        clock.advance(30)
        trader._publish_gateway_state()
        assert _statement(state).state == 'partial'
    assert _statement(state).held == 750 and _statement(state).spell == 0
    said = [r for r in caplog.records if 'NOT being stated for automatic recovery' in r.getMessage()]
    assert len(said) == 1 and said[0].levelno == logging.ERROR
    assert said[0].getMessage() == (
        'IB reported its IBKR connection lost (1100) 600s ago and has not restored it, but this is NOT being stated '
        'for automatic recovery: not every class of data farm is reported broken (broken: usfarm). Check the gateway '
        '(VNC) and restart it by hand if it is logged out.')
    assert 'has been logged out of IBKR' not in caplog.text
    assert trader._gateway_pulse_text() == ' gateway=partial:750s'
    clock.advance(2)
    assert trader.status()['ib_upstream_down_s'] == 752.0                    # the REPL prompt's figure all the same


def test_the_reason_it_is_not_stated_is_named(state, monkeypatch, caplog):
    """A 1100 that has stood for the threshold and is not a statement the
    watchdog will act on. Two different things, said differently. A `partial`
    is NOT stated: a clause is missing, and nothing will count it. A `lost`
    whose count a sign of life started again is `lost`, and not old enough
    yet - with the reason, and with what the watchdog last said it does with
    a statement that IS old enough (here nothing: no watchdog is reading in
    this directory). (Until the second review of 2026-12-11 both read "NOT
    being stated", the second one beside a statement that said `lost` and a
    watchdog at 1/3 checks. Until the final one the second read "It is
    stated for automatic recovery ... the 600s the watchdog acts at are
    counted from there" - in this directory, where no watchdog acts at
    anything.)"""
    clock = Clock(monkeypatch)
    caplog.set_level(logging.ERROR)

    def after_ten_minutes(prepare):
        trader = _trader(state)
        trader._publish_gateway_state()                                      # as a service does when it connects
        caplog.clear()
        prepare(trader)
        clock.advance(600)
        trader._publish_gateway_state()
        said = [r.getMessage() for r in caplog.records]
        assert len(said) == 1
        return _statement(state).state, said[0]

    def not_stated(reason):
        return ('partial', 'IB reported its IBKR connection lost (1100) 600s ago and has not restored it, but this '
                           f'is NOT being stated for automatic recovery: {reason}. Check the gateway (VNC) and '
                           'restart it by hand if it is logged out.')

    def not_old_enough(unanswered, reason):
        return ('lost', f'IB reported its IBKR connection lost (1100) {unanswered}s ago and has not restored it. '
                        f"The gateway's state is `lost`, but not yet for long enough to be acted on: {reason}, and "
                        'the 600s a statement has to reach are counted from there. For a statement that has reached '
                        'them: NO gateway watchdog is reading it (the gateway container has not been restarted '
                        'since this was deployed, or its monitor is not running): nothing will be restarted. Check '
                        'the gateway (VNC) and restart it by hand if it is logged out.')

    assert after_ten_minutes(lambda t: _error(t, 1100, LOST_TEXT)) == \
        not_stated('not every class of data farm is reported broken (broken: none)')

    def silent(trader):
        _incident(trader, clock)
        trader._link_state = runtime._LinkState(False, clock.mono, 3, 'TimeoutError')
    assert after_ten_minutes(silent) == \
        not_stated('IB is not answering live requests on this socket, so a restored session could not be heard')

    def ticking(trader):
        _incident(trader, clock)
        trader.client._md_last_tick_at = clock.wall + 600 - 34
    assert after_ten_minutes(ticking) == not_old_enough(600, 'market data arrived 34s ago')

    def a_farm_came_back(trader):
        _incident(trader, clock)
        clock.advance(100)
        trader._on_farm_ok(2106, 'HMDS data farm connection is OK:ushmds')
        clock.advance(-100)
    assert after_ten_minutes(a_farm_came_back) == not_old_enough(600, 'a data farm was reported OK 500s ago')

    def farms_broke_late(trader):
        _error(trader, 1100, LOST_TEXT)
        clock.advance(590)
        for code, text in BROKEN:
            _error(trader, code, text)
        clock.advance(-590)
    assert after_ten_minutes(farms_broke_late) == \
        not_old_enough(600, 'every class of data farm has been reported broken for only 10s')


def test_a_silent_link_is_never_stated_as_lost(state, monkeypatch):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    _incident(trader, clock)
    trader._link_state = runtime._LinkState(False, clock.mono, 3, 'TimeoutError')
    clock.advance(700)
    trader._publish_gateway_state()
    assert _statement(state).state == 'partial'
    trader._link_state = None                                                # no probe has completed yet
    trader._publish_gateway_state()
    assert _statement(state).state == 'partial'


def test_farms_reported_by_an_older_connection_are_not_this_one_s_evidence(state, monkeypatch):
    """Every class broken on the old IB object, a 1100 on the new one: not lost."""
    clock = Clock(monkeypatch)
    trader = _trader(state)
    for code, text in BROKEN:
        _error(trader, code, text)
    old = trader.client.ib
    trader.client.ib = _ib()
    trader._gateway_watch.lost(trader.client.ib, clock.mono, clock.wall)     # (without going through _farm_epoch)
    clock.advance(700)
    assert trader._ib_farms_ib is old
    trader._publish_gateway_state()
    assert _statement(state).state == 'partial'


# ---------------------------------------------------------------- the two behaviour changes to the farm list

def test_a_connection_s_handshake_report_is_kept_and_an_older_one_s_is_dropped(state, monkeypatch):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    _error(trader, 2103, 'Market data farm connection is broken:usfarm')     # the OLD connection's
    assert trader.status()['ib_farms_down'] == ['usfarm']
    trader.client.ib = _ib()                                                 # reconnect: a new IB object ...
    clock.advance(2)
    _error(trader, 2105, 'HMDS data farm connection is broken:ushmds')       # ... states its farms in the handshake
    assert trader._farms().down() == ['ushmds']                              # the old list went at its first message
    asyncio.run(trader.connected_event())
    assert trader._farms().down() == ['ushmds']                              # and connected_event keeps the new one


def test_a_new_connection_that_said_nothing_is_reset_as_before(state, monkeypatch):
    Clock(monkeypatch)
    trader = _trader(state)
    for code, text in BROKEN:
        _error(trader, code, text)
    trader.client.ib = _ib()
    asyncio.run(trader.connected_event())
    assert trader._farms().down() == []


def test_a_reconnected_trader_can_state_what_its_handshake_was_told(state, monkeypatch):
    """What the two changes are for: a trader that reconnects to a gateway
    whose farms are broken, and is told 1100 on the new connection, can state
    it - before, its farm list was wiped at connected_event."""
    clock = Clock(monkeypatch)
    trader = _trader(state)
    trader.client.ib = _ib()
    for code, text in BROKEN:
        _error(trader, code, text)                                           # the handshake
    _error(trader, 1100, LOST_TEXT)
    asyncio.run(trader.connected_event())
    assert trader._gateway_marker.drain(10.0)
    clock.advance(600)
    trader._publish_gateway_state()
    assert (_statement(state).state, _statement(state).held) == ('lost', 600)


# ---------------------------------------------------------------- it cannot hurt the pulse

def test_a_trader_built_without_init_publishes_nothing_and_its_pulse_is_unchanged(caplog):
    trader = object.__new__(Trader)
    trader.client = SimpleNamespace(ib=_ib())
    trader._ib_upstream_connected = True
    trader._ib_upstream_error = ''
    trader.data = object()
    trader._probe_link = lambda: None
    trader._proposal_sweep_counter = 1
    caplog.set_level(logging.INFO)
    trader._log_pulse()
    assert 'gateway=' not in caplog.text and 'gateway recovery' not in caplog.text
    assert 'pulse ib_connected=True ib_upstream=True' in caplog.text
    status = trader.status()
    assert 'gateway_recovery' not in status and 'ib_upstream_down_s' not in status
    trader._on_ib_error(SimpleNamespace(errorCode=1100, errorString=LOST_TEXT))
    trader._on_farm_ok(2104, 'Market data farm connection is OK:usfarm')
    trader._publish_gateway_state()
    assert trader._gateway_status() is None and trader._gateway_pulse_text() == ''


def test_a_service_with_the_recovery_switched_off_states_nothing(state, monkeypatch):
    """gateway_lost_after_s: 0 - no watch, so nothing is assessed or written."""
    clock = Clock(monkeypatch)
    trader = _trader(state)
    trader._gateway_watch = None
    _incident(trader, clock)
    clock.advance(700)
    trader._log_pulse()
    assert not (state / 'upstream_state').exists()
    clock.advance(2)
    assert 'gateway_recovery' not in trader.status()


def test_an_exception_in_the_assessment_does_not_escape_the_pulse(state, monkeypatch, caplog):
    Clock(monkeypatch)
    trader = _trader(state)

    def boom():
        raise RuntimeError('boom')
    trader.client.ib.isConnected = boom
    caplog.set_level(logging.WARNING)
    trader._publish_gateway_state()                                          # must not raise
    assert 'gateway recovery assessment failed: boom' in caplog.text


def test_a_contract_violation_in_the_pure_code_is_a_warning_not_a_dead_pulse(state, monkeypatch, caplog):
    """The deal contracts are live in production. One that fires must cost a
    statement (the watchdog then sees a heartbeat that stopped), never the pulse."""
    Clock(monkeypatch)
    trader = _trader(state)
    monkeypatch.setattr(gr, '_age', lambda value: 5.0)                      # a broken assess: its contract fires
    caplog.set_level(logging.WARNING)
    trader._log_pulse()
    assert 'gateway recovery assessment failed' in caplog.text
    assert 'pulse failed' not in caplog.text and not (state / 'upstream_state').exists()


def test_a_status_block_that_cannot_be_built_does_not_take_status_down(state, monkeypatch, caplog):
    """Every client polls status(): the CLI before each IB command, the REPL
    prompt, strategy_service. The recovery block is information."""
    clock = Clock(monkeypatch)
    trader = _trader(state)
    trader._publish_gateway_state()

    def boom():
        raise RuntimeError('boom')
    trader._gateway_prospect = boom
    caplog.set_level(logging.WARNING)
    for _ in range(3):
        clock.advance(2)                                                     # status() is cached for a second
        status = trader.status()
        assert status['ib_connected'] is True and status['ib_farms_down'] == []
        assert 'gateway_recovery' not in status and 'ib_upstream_down_s' not in status
    assert caplog.text.count('gateway recovery: the status block could not be built (RuntimeError: boom)') == 1
    del trader._gateway_prospect
    clock.advance(2)
    assert trader.status()['gateway_recovery']['state'] == 'ok'
    trader._gateway_prospect = boom                                          # the same trouble again is news again
    clock.advance(2)
    assert 'gateway_recovery' not in trader.status()
    assert caplog.text.count('gateway recovery: the status block could not be built (RuntimeError: boom)') == 2


@pytest.mark.parametrize('code,text', [
    (1102, RESTORED_TEXT),
    (1101, 'Connectivity between IBKR and Trader Workstation has been restored - data lost.')])
def test_a_restored_session_is_withdrawn_even_when_the_account_calls_raise(state, monkeypatch, code, text):
    """IB said the session is back. Whatever else that branch does and fails
    at, the `lost` on disk goes NOW: left for the rest of a pulse, it is a
    statement the watchdog may read at its third check and act on."""
    clock = Clock(monkeypatch)
    trader = _trader(state)
    trader._schedule_reconnect = lambda: None
    _incident(trader, clock)
    for _ in range(21):
        clock.advance(30)
        trader._publish_gateway_state()
    assert _statement(state).state == 'lost'

    def boom():
        raise RuntimeError('the account feed is not there')
    trader._ensure_account_pnl_subscription = boom
    clock.advance(7)
    with pytest.raises(RuntimeError, match='the account feed is not there'):
        _error(trader, code, text)
    assert _statement(state) == gr.Statement('ok', 'paper', BOOT, 0, 22, int(clock.wall), 0, 0, 600)


def test_status_reads_no_file(state, monkeypatch):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    trader._publish_gateway_state()
    calls = []
    original = trader._gateway_marker.write
    trader._gateway_marker.write = lambda text: calls.append(text) or original(text)
    monkeypatch.setattr(runtime.os.path, 'isfile', lambda path: calls.append(path) or False)
    clock.advance(5)
    block = trader.status()['gateway_recovery']
    assert calls == [] and block['state'] == 'ok' and block['statement'] == 'written' and block['hold'] is False


# ---------------------------------------------------------------- what the watchdog will do, and what it did

def test_the_prospect_says_what_the_watchdog_will_do(state, monkeypatch):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    now = int(clock.wall)

    def watchdog(policy, reason, at=now, interval=300, verdict='says-ok'):
        (state / 'watchdog_state').write_text(
            f'mmr-watchdog-v1 at={at} gateway=paper policy={policy} reason={reason} interval={interval} '
            f'checks=0 verdict={verdict}\n')
        trader._publish_gateway_state()
        return trader._gateway_prospect()

    assert trader._gateway_prospect() == \
        'NO statement is being written (no recovery directory): nothing will be restarted'      # nothing written yet
    trader._publish_gateway_state()
    assert trader._gateway_prospect() == (
        'NO gateway watchdog is reading it (the gateway container has not been restarted since this was deployed, '
        'or its monitor is not running): nothing will be restarted')
    assert watchdog('restart', 'armed') == (
        'the watchdog restarts the gateway container once it has read this at 3 consecutive checks (one every 300s; '
        'at most one restart per 30 minutes)')
    assert watchdog('restart', 'armed', interval=45).startswith(
        'the watchdog restarts the gateway container once it has read this at 3 consecutive checks (one every 45s;')
    assert watchdog('report', 'live-not-armed') == (
        'the watchdog is REPORT ONLY on this gateway (live-not-armed) and will restart nothing; '
        'MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1 in .env and a gateway recreate arm it')
    assert watchdog('report', 'set-report') == \
        'the watchdog is REPORT ONLY on this gateway (set-report) and will restart nothing'
    assert watchdog('off', 'set-off') == \
        "the watchdog's IBKR-session recovery is off (set-off): nothing will be restarted"
    # silent for three checks and a minute: nobody is reading
    assert 'NO gateway watchdog is reading it' in watchdog('restart', 'armed', at=now - 961)
    assert 'restarts the gateway' in watchdog('restart', 'armed', at=now - 960)
    assert 'NO gateway watchdog is reading it' in watchdog('restart', 'armed', at=now - 196, interval=45)
    assert 'restarts the gateway' in watchdog('restart', 'armed', at=now - 195, interval=45)
    for verdict in ('stale', 'foreign', 'invalid', 'clock'):
        assert watchdog('restart', 'armed', verdict=verdict) == (
            f'the watchdog cannot use this statement (it last read it as {verdict}): nothing will be restarted '
            'until that is fixed')
    (state / 'hold').write_text('')
    assert watchdog('restart', 'armed') == \
        'an operator hold file is present: nothing will be restarted until it is removed'
    assert 'REPORT ONLY' in watchdog('report', 'set-report')                 # the policy says more than the hold
    watchdog('restart', 'armed')
    clock.advance(2)                                                         # status() is cached for a second
    block = trader.status()['gateway_recovery']
    assert block['hold'] is True and block['prospect'].startswith('an operator hold file is present')
    assert block['watchdog'] == {'at': now, 'gateway': 'paper', 'policy': 'restart', 'reason': 'armed',
                                 'interval': 300, 'checks': 0, 'verdict': 'says-ok', 'age_s': 2}


DEFAULT_PROSPECT = ('the watchdog restarts the gateway container once it has read this at 3 consecutive checks (one '
                    'every 300s; at most one restart per 30 minutes)')
REPORT_ONLY = ('the watchdog is REPORT ONLY on this gateway (live-not-armed) and will restart nothing; '
               'MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1 in .env and a gateway recreate arm it')
HELD = 'an operator hold file is present: nothing will be restarted until it is removed'
# The verdicts with which the watchdog is NOT restarting a gateway whose
# statement is due, and what trader_service then tells the operator. Until
# 2026-12-11 it told them DEFAULT_PROSPECT in every one of these.
OBSTACLES = {                # what is in the way, and what ends that on a gateway that restarts
    'unreachable': (
        "at its last check IBKR's login server could not be reached from the gateway container, so a restart - also "
        'one made by hand - could not log in',
        'It restarts the gateway once the server has answered at 2 consecutive checks'),
    'reach-unknown': (
        "it cannot tell whether IBKR's login server is reachable from the gateway container (no usable Peer in the "
        "gateway's jts.ini, or its probe cannot run; the gateway log says which)",
        'Nothing will be restarted until that is fixed'),
    'settling': (
        "IBKR's login server has only just become reachable from the gateway container, and the gateway gets one "
        'more check to recover by itself',
        'It restarts the gateway at its next check if this still stands'),
    'bad-restart-state': (
        'it cannot read its cooldown stamp (.mmr-recovery/last_restart is not a valid stamp)',
        'Nothing will be restarted, by either of its triggers, until that file is repaired or removed'),
    'restart-state-unavailable': (
        'it cannot write its cooldown stamp in .mmr-recovery',
        'Nothing will be restarted, by either of its triggers, until it can'),
    'cooldown': (
        'it is inside the 30-minute cooldown of its last restart of the gateway',
        'It restarts the gateway when the cooldown ends, if this still stands'),
    'api-port-closed': (
        "it found the gateway's API port closed at its last check, and it reads this statement only while the port "
        'is open',
        'Its API-port trigger restarts the gateway after three such checks'),
    'probe-unavailable': (
        'its own probe of the API port cannot run (`probe unavailable` in the gateway log), so it is not reading '
        'this statement',
        'Nothing will be restarted, by either of its triggers, until that is fixed'),
}
WITHHELD = {verdict: f'the watchdog is withholding the restart: {obstacle}. {ending}'
            for verdict, (obstacle, ending) in OBSTACLES.items()}
UNUSABLE = ('stale', 'foreign', 'invalid', 'clock')
# How "the gateway has been logged out of IBKR ..." ends: what a person can
# do - and, when the line has just said that a restart could not log in, that.
NOT_THE_TRADER = ('Do not restart trader_service instead: a new process has not heard the 1100, so it would report '
                  'a healthy gateway and state nothing for the watchdog.')
BY_HAND = ('By hand: `docker restart` the ib-gateway container (on a live account the new login needs the IBKR '
           'Mobile approval). ' + NOT_THE_TRADER)
NOT_BY_HAND = ('Do not restart the gateway by hand while that lasts: the new login could not complete either, and '
               'the session may resume by itself once the server can be reached. ' + NOT_THE_TRADER)
# Nothing is withheld that the policy and the hold file do not already say.
# (`held` is the watchdog's reading of a hold file the trader reads for itself:
# it may be gone since the check.)
PROCEEDING = ('started', 'off', 'no-statement', 'says-ok', 'says-down', 'says-partial', 'counting', 'held',
              'would-restart', 'restart-requested')


def _watchdog_line(at, verdict, policy='restart', reason='armed', checks=3):
    return (f'mmr-watchdog-v1 at={at} gateway=paper policy={policy} reason={reason} interval=300 checks={checks} '
            f'verdict={verdict}\n')


def test_every_verdict_the_watchdog_can_publish_is_one_of_three_kinds():
    """(tests/test_gateway_watchdog_reference.py holds the table to the verdicts the SCRIPT can publish.)"""
    assert set(gateway_marker.WATCHDOG_VERDICTS) == set(WITHHELD) | set(UNUSABLE) | set(PROCEEDING)
    assert len(gateway_marker.WATCHDOG_VERDICTS) == len(WITHHELD) + len(UNUSABLE) + len(PROCEEDING) == 22
    assert tuple(gateway_marker.WATCHDOG_UNUSABLE) == UNUSABLE


@pytest.mark.parametrize('verdict', sorted(gateway_marker.WATCHDOG_VERDICTS) + ['a-verdict-of-a-newer-watchdog'])
def test_the_prospect_is_what_the_watchdog_concluded_at_its_last_check(state, monkeypatch, verdict):
    clock = Clock(monkeypatch)
    trader = _trader(state)

    def prospect(policy, reason):
        (state / 'watchdog_state').write_text(_watchdog_line(int(clock.wall) - 12, verdict, policy, reason))
        trader._publish_gateway_state()
        return trader._gateway_prospect()

    unusable = (f'the watchdog cannot use this statement (it last read it as {verdict}): nothing will be restarted '
                'until that is fixed')
    # an armed gateway: the restart, or why it is not coming
    armed = prospect('restart', 'armed')
    if verdict in WITHHELD:
        assert armed == WITHHELD[verdict]
    elif verdict in UNUSABLE:
        assert armed == unusable
    else:
        assert armed == DEFAULT_PROSPECT
    # a gateway that only reports restarts nothing whatever it concluded - and
    # says so when an ARMED one would not be restarting either: report mode
    # is how the operator learns what arming would do (and, for a login
    # server that is out of reach, what a restart by hand would meet)
    report = prospect('report', 'live-not-armed')
    if verdict in UNUSABLE:
        assert report == unusable
    elif verdict in OBSTACLES:
        assert report == f'{REPORT_ONLY}. Armed, it would be withholding the restart as well: {OBSTACLES[verdict][0]}'
    else:
        assert report == REPORT_ONLY
    assert prospect('off', 'set-off') == (
        unusable if verdict in UNUSABLE
        else "the watchdog's IBKR-session recovery is off (set-off): nothing will be restarted")
    # the hold is read from the file itself, and it is the first thing the watchdog asks about
    (state / 'hold').write_text('')
    assert prospect('restart', 'armed') == (unusable if verdict in UNUSABLE else HELD)


def test_a_hold_that_has_gone_since_the_watchdog_s_check_is_no_longer_the_prospect(state, monkeypatch):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    (state / 'watchdog_state').write_text(_watchdog_line(int(clock.wall) - 12, 'held'))
    (state / 'hold').write_text('')
    trader._publish_gateway_state()
    assert trader._gateway_prospect() == HELD
    (state / 'hold').unlink()
    trader._publish_gateway_state()
    assert trader._gateway_prospect() == DEFAULT_PROSPECT                    # it goes at the next check


def test_a_restart_the_watchdog_withholds_is_said_when_the_trader_learns_of_it(state, monkeypatch, caplog):
    """The line "the gateway has been logged out ..." is said at maturity, with
    what the watchdog will do AS FAR AS IT HAS SAID BY THEN - which is before
    its third check. What it concludes at that check is said when it is read,
    once per answer; the line itself is only repeated half an hour later."""
    clock = Clock(monkeypatch)
    trader = _trader(state)
    caplog.set_level(logging.ERROR)

    def pulses(count, verdict):
        for _ in range(count):
            clock.advance(30)
            (state / 'watchdog_state').write_text(_watchdog_line(int(clock.wall) - 12, verdict))
            trader._publish_gateway_state()

    def errors():
        return [r.getMessage() for r in caplog.records]

    _incident(trader, clock)
    pulses(30, 'counting')                                                   # 900 s: said at 600 s, nothing since
    assert len(errors()) == 1 and f'(spell {BOOT[:8]}/1): {DEFAULT_PROSPECT}. By hand:' in errors()[0]
    pulses(1, 'unreachable')                                                 # the third check withheld it
    assert errors()[1:] == [
        f'the gateway is still logged out of IBKR (spell {BOOT[:8]}/1, 930s), and what its watchdog will do is no '
        f'longer what was said above: {WITHHELD["unreachable"]}']
    pulses(9, 'unreachable')                                                 # said once, not at every pulse
    assert len(errors()) == 2
    pulses(10, 'settling')                                                   # the network is back: one more check
    assert errors()[2:] == [
        f'the gateway is still logged out of IBKR (spell {BOOT[:8]}/1, 1230s), and what its watchdog will do is no '
        f'longer what was said above: {WITHHELD["settling"]}']
    pulses(20, 'unreachable')                                                # a flapping network is not a line per flap
    pulses(5, 'counting')
    assert len(errors()) == 3
    pulses(5, 'unreachable')                                                 # 2400 s: the line itself is due again ...
    assert len(errors()) == 4 and errors()[3].startswith('the gateway has been logged out of IBKR for 2400s')
    # ... and says what is true now - which is not "restart it by hand"
    assert errors()[3].endswith(f'(spell {BOOT[:8]}/1): {WITHHELD["unreachable"]}. {NOT_BY_HAND}')
    pulses(1, 'settling')                                                    # and what changes after it is news again
    assert len(errors()) == 5 and errors()[4].endswith(WITHHELD['settling'])


def test_nothing_is_said_about_the_watchdog_once_the_loss_is_over(state, monkeypatch, caplog):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    caplog.set_level(logging.ERROR)
    _incident(trader, clock)
    for _ in range(21):
        clock.advance(30)
        (state / 'watchdog_state').write_text(_watchdog_line(int(clock.wall) - 12, 'counting'))
        trader._publish_gateway_state()
    assert len(caplog.records) == 1
    clock.advance(7)
    _error(trader, 1102, RESTORED_TEXT)
    (state / 'watchdog_state').write_text(_watchdog_line(int(clock.wall), 'bad-restart-state'))
    for _ in range(5):
        clock.advance(30)
        trader._publish_gateway_state()
    assert len(caplog.records) == 1
    # ... nor about the NEXT loss before it has been said itself: "no longer
    # what was said above" needs a line above
    _error(trader, 1100, LOST_TEXT)
    for _ in range(19):
        clock.advance(30)
        (state / 'watchdog_state').write_text(_watchdog_line(int(clock.wall) - 12, 'bad-restart-state'))
        trader._publish_gateway_state()
    assert _statement(state).state == 'lost' and _statement(state).spell == 2 and len(caplog.records) == 1
    clock.advance(30)
    trader._publish_gateway_state()                                          # 600 s: its own line, with what is true
    assert len(caplog.records) == 2
    assert f'(spell {BOOT[:8]}/2): {WITHHELD["bad-restart-state"]}. By hand:' in caplog.records[1].getMessage()


def test_nothing_is_said_about_the_watchdog_while_the_loss_is_not_being_stated(state, monkeypatch, caplog):
    """A tick after the line was said: the count starts again, the trader says
    that the statement is not old enough to be acted on any more - and what
    the watchdog would do with a statement that is no longer due is not news."""
    clock = Clock(monkeypatch)
    trader = _trader(state)
    caplog.set_level(logging.ERROR)
    _incident(trader, clock)
    for _ in range(21):
        clock.advance(30)
        (state / 'watchdog_state').write_text(_watchdog_line(int(clock.wall) - 12, 'counting'))
        trader._publish_gateway_state()
    assert len(caplog.records) == 1
    trader.client._md_last_tick_at = clock.wall - 4
    for _ in range(5):
        clock.advance(30)
        (state / 'watchdog_state').write_text(_watchdog_line(int(clock.wall) - 12, 'cooldown'))
        trader._publish_gateway_state()
    said = [r.getMessage() for r in caplog.records]
    # (its own line ends with the watchdog's word as the trader had it when the line was said - `counting`,
    # read with the pulse before: the `cooldown` beside this pulse's statement is read after it is written)
    assert len(said) == 2 and ("The gateway's state is `lost`, but not yet for long enough to be acted on: market "
                               'data arrived 34s ago, and the 600s a statement has to reach are counted from there. '
                               f'For a statement that has reached them: {DEFAULT_PROSPECT}. Check the gateway (VNC) '
                               'and restart it by hand if it is logged out.') in said[1]


NO_STATEMENT = 'NO statement is being written (no recovery directory): nothing will be restarted'
NOBODY_READING = ('NO gateway watchdog is reading it (the gateway container has not been restarted since this was '
                  'deployed, or its monitor is not running): nothing will be restarted')
RECOVERY_OFF = "the watchdog's IBKR-session recovery is off (set-off): nothing will be restarted"
LOOK = 'Check the gateway (VNC) and restart it by hand if it is logged out.'
LOOK_NOT_BY_HAND = ('Check the gateway (VNC). Do not restart the gateway by hand while that lasts: the new login '
                    'could not complete either, and the session may resume by itself once the server can be reached.')
# What stands beside the trader's statement -> what the same status() says the
# watchdog will do with a statement that is due, and how the line then ends.
NOT_OLD_ENOUGH = {
    'the recovery directory does not exist': (None, LOOK),            # nothing is stated at all
    'no recovery directory is configured': (NO_STATEMENT, LOOK),
    'no watchdog is reading': (NOBODY_READING, LOOK),                 # every deployment until its gateway restarts
    'an operator hold': (HELD, LOOK),
    'the recovery is switched off': (RECOVERY_OFF, LOOK),
    'a live gateway that only reports': (REPORT_ONLY, LOOK),          # the live default
    'an armed gateway that is counting': (DEFAULT_PROSPECT, LOOK),
    'an armed gateway whose login server is out of reach': (WITHHELD['unreachable'], LOOK_NOT_BY_HAND),
}


@pytest.mark.parametrize('beside', list(NOT_OLD_ENOUGH))
def test_the_not_old_enough_error_ends_with_the_watchdog_s_last_word(tmp_path, monkeypatch, caplog, beside):
    """The incident, and something the trader counts as market data every two
    minutes: the statement says `lost` and never becomes old enough
    (docs/AUDIT_ROADMAP.md J15), so "... `lost`, but not yet for long enough
    to be acted on ..." is the ONLY ERROR the operator gets, once per half
    hour. What it says the watchdog does with a statement that is old enough
    is the `prospect` of the same status() - the watchdog's last word, as in
    the mature line - and the line ends with what a person can do, given that.

    Final review of 2026-12-11: the line said "It is stated for automatic
    recovery ... and the 600s the watchdog acts at are counted from there"
    from the assessment alone - the identical sentence in the first six
    states below, in each of which the same status() says that nothing will
    be restarted. In the first two nothing is stated at all; the sixth is
    the live default."""
    clock = Clock(monkeypatch)
    directory = tmp_path / '.mmr-recovery'
    directory.mkdir()
    live = beside == 'a live gateway that only reports'
    if beside == 'the recovery directory does not exist':
        trader = _trader(tmp_path / 'no such directory')
    else:
        trader = _trader(directory, mode='live' if live else 'paper')
    if beside == 'no recovery directory is configured':
        trader._gateway_marker = gateway_marker.MarkerWriter(None)
        trader._gateway_marker.on_seen = trader._gateway_files_seen
    if beside == 'an operator hold':
        (directory / 'hold').write_text('')
    line = {'an operator hold': ('counting', 'restart', 'armed'),
            'the recovery is switched off': ('off', 'off', 'set-off'),
            'a live gateway that only reports': ('counting', 'report', 'live-not-armed'),
            'an armed gateway that is counting': ('counting', 'restart', 'armed'),
            'an armed gateway whose login server is out of reach': ('unreachable', 'restart', 'armed')}.get(beside)
    caplog.set_level(logging.ERROR)
    _incident(trader, clock)
    for pulse in range(1, 21):
        clock.advance(30)
        if pulse % 4 == 0:
            trader.client._md_last_tick_at = clock.wall - 4                  # a tick every two minutes
        if line is not None:
            text = _watchdog_line(int(clock.wall) - 12, *line)
            (directory / 'watchdog_state').write_text(text.replace('gateway=paper', 'gateway=live') if live else text)
        trader._publish_gateway_state()
    said = [r.getMessage() for r in caplog.records]
    clock.advance(2)
    block = trader.status()['gateway_recovery']
    assert (block['state'], block['held_s'], block['unanswered_s']) == ('lost', 4, 602.0)   # 600 s after the 1100
    prospect, ending = NOT_OLD_ENOUGH[beside]
    if beside == 'the recovery directory does not exist':
        assert block['statement'].startswith('unwritable: FileNotFoundError: ')
        assert block['prospect'].startswith('the statement could NOT be written (FileNotFoundError: ')
        prospect = block['prospect']
    else:
        assert block['statement'] == ('off' if beside == 'no recovery directory is configured' else 'written')
    assert block['prospect'] == prospect
    assert said == [
        "IB reported its IBKR connection lost (1100) 600s ago and has not restored it. The gateway's state is "
        '`lost`, but not yet for long enough to be acted on: market data arrived 4s ago, and the 600s a statement '
        f'has to reach are counted from there. For a statement that has reached them: {prospect}. {ending}']
    # ... which, unless the gateway is armed and its watchdog is reading, is: nothing
    nothing = 'nothing will be restarted' in prospect or 'will restart nothing' in prospect
    assert nothing is (beside not in ('an armed gateway that is counting',
                                      'an armed gateway whose login server is out of reach'))


def test_a_partial_is_never_told_that_the_watchdog_will_restart(state, monkeypatch):
    """`mmr verify` prints the prospect behind "IB reported the IBKR session
    lost (partial, Ns):". A partial is never acted on, whatever the watchdog
    would do with a statement that said lost."""
    from trader.mmr_cli import gateway_recovery_row
    clock = Clock(monkeypatch)
    trader = _trader(state)
    _error(trader, 2103, 'Market data farm connection is broken:usfarm')
    _error(trader, 1100, LOST_TEXT)
    for _ in range(25):
        clock.advance(30)
        (state / 'watchdog_state').write_text(_watchdog_line(int(clock.wall) - 12, 'says-partial', checks=0))
        trader._publish_gateway_state()
    assert trader._gateway_prospect() == DEFAULT_PROSPECT                    # what a `lost` would get
    clock.advance(2)
    block = trader.status()['gateway_recovery']
    assert block['state'] == 'partial' and block['prospect'] == (
        'this is NOT being stated for automatic recovery - not every class of data farm is reported broken '
        '(broken: usfarm) - so nothing will be restarted')
    assert gateway_recovery_row(block) == ('WARN', 'IB reported the IBKR session lost (partial, 750s): '
                                           + block['prospect'])
    trader._link_state = runtime._LinkState(False, clock.mono, 3, 'TimeoutError')
    clock.advance(30)
    trader._publish_gateway_state()
    clock.advance(2)
    assert trader.status()['gateway_recovery']['prospect'] == (
        'this is NOT being stated for automatic recovery - IB is not answering live requests on this socket, so a '
        'restored session could not be heard - so nothing will be restarted')


def test_a_statement_that_cannot_be_written_is_said_in_the_prospect_and_the_status(tmp_path, monkeypatch):
    clock = Clock(monkeypatch)
    trader = _trader(tmp_path / 'no such directory')
    trader._publish_gateway_state()
    assert trader._gateway_prospect().startswith('the statement could NOT be written (FileNotFoundError: ')
    assert trader._gateway_prospect().endswith('nothing will be restarted')
    clock.advance(2)
    assert trader.status()['gateway_recovery']['statement'].startswith('unwritable: FileNotFoundError: ')
    trader._gateway_marker = gateway_marker.MarkerWriter(None)
    trader._gateway_marker.on_seen = trader._gateway_files_seen
    trader._publish_gateway_state()
    assert trader._gateway_prospect() == \
        'NO statement is being written (no recovery directory): nothing will be restarted'
    clock.advance(2)
    assert trader.status()['gateway_recovery']['statement'] == 'off'


def test_the_error_names_what_an_armed_watchdog_will_do(state, monkeypatch, caplog):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    caplog.set_level(logging.ERROR)
    _incident(trader, clock)
    for pulse in range(20):
        clock.advance(30)
        (state / 'watchdog_state').write_text(
            f'mmr-watchdog-v1 at={int(clock.wall) - 12} gateway=paper policy=restart reason=armed interval=300 '
            f'checks={min(pulse // 10, 3)} verdict=counting\n')
        trader._publish_gateway_state()
    said = [r.getMessage() for r in caplog.records if 'logged out of IBKR' in r.getMessage()]
    assert len(said) == 1
    assert (f'Stated for the gateway watchdog (spell {BOOT[:8]}/1): the watchdog restarts the gateway container once '
            'it has read this at 3 consecutive checks (one every 300s; at most one restart per 30 minutes). By hand:'
            ) in said[0]
    # ... and it ends with what a person can do, and the one thing not to do
    assert said[0].endswith(
        'By hand: `docker restart` the ib-gateway container (on a live account the new login needs the IBKR Mobile '
        'approval). Do not restart trader_service instead: a new process has not heard the 1100, so it would report '
        'a healthy gateway and state nothing for the watchdog.')


@pytest.mark.parametrize('policy,reason', [('restart', 'armed'), ('report', 'live-not-armed')])
def test_the_error_does_not_recommend_a_restart_by_hand_that_could_not_log_in(state, monkeypatch, caplog, policy,
                                                                              reason):
    """IBKR's login server is out of reach from the gateway container. The
    line says so - "a restart - also one made by hand - could not log in" -
    and until the second review of 2026-12-11 it went on, in the same breath,
    "By hand: `docker restart` the ib-gateway container". On a live account
    that advice is a phone prompt for a login that cannot complete. On a
    gateway that only reports the same sentence follows "Armed, it would be
    withholding the restart as well", and the same advice."""
    clock = Clock(monkeypatch)
    trader = _trader(state)
    caplog.set_level(logging.ERROR)
    _incident(trader, clock)
    for _ in range(20):
        clock.advance(30)
        (state / 'watchdog_state').write_text(_watchdog_line(int(clock.wall) - 12, 'unreachable', policy, reason))
        trader._publish_gateway_state()
    said = [r.getMessage() for r in caplog.records]
    assert len(said) == 1 and said[0].startswith('the gateway has been logged out of IBKR for 600s')
    assert 'so a restart - also one made by hand - could not log in' in said[0]
    assert said[0].endswith(
        'Do not restart the gateway by hand while that lasts: the new login could not complete either, and the '
        'session may resume by itself once the server can be reached. Do not restart trader_service instead: a new '
        'process has not heard the 1100, so it would report a healthy gateway and state nothing for the watchdog.')
    assert 'By hand:' not in said[0] and '`docker restart`' not in said[0]


def test_a_restart_by_the_watchdog_is_said_once_after_reconnecting(state, monkeypatch, caplog):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    trader._publish_gateway_state()
    caplog.set_level(logging.WARNING)
    statement = (f'mmr-upstream-v1 state=lost mode=paper boot={BOOT} spell=1 seq=40 at={int(clock.wall)} '
                 f'since={int(clock.wall) - 700} held=700 need=600')
    (state / 'restart_log').write_text(
        'mmr-restart-v1 at=5 cause=api-port action=restart gateway=paper policy=restart checks=3 :: -\n'
        f'mmr-restart-v1 at={int(clock.wall) + 10} cause=upstream action=restart gateway=paper policy=restart '
        f'checks=3 :: {statement}\n')
    clock.advance(40)
    trader._publish_gateway_state()
    trader._publish_gateway_state()
    said = [r for r in caplog.records if 'was restarted by its watchdog' in r.getMessage()]
    assert len(said) == 1 and said[0].levelno == logging.WARNING
    assert said[0].getMessage() == (
        'gateway recovery: the gateway container was restarted by its watchdog at 2026-12-10 17:34:57 UTC (the IBKR '
        f'session was lost with the API port up: {statement}) - that is why the IB socket disconnected')
    clock.advance(2)
    assert trader.status()['gateway_recovery']['last_restart'] == {
        'at': int(T0) + 10, 'cause': 'upstream', 'gateway': 'paper', 'age_s': 32}
    # the API-port trigger's restart is said the same way, with its own cause
    (state / 'restart_log').write_text(
        f'mmr-restart-v1 at={int(clock.wall)} cause=api-port action=restart gateway=paper policy=restart '
        'checks=3 :: -\n')
    trader._publish_gateway_state()
    said = [r.getMessage() for r in caplog.records if 'was restarted by its watchdog' in r.getMessage()]
    # ... and NOT as the reason the socket dropped: the port had been closed for three checks before it
    assert len(said) == 2 and said[1] == (
        'gateway recovery: the gateway container was restarted by its watchdog at 2026-12-10 17:35:29 UTC (the '
        'native API port was closed on three checks) - the IB socket disconnected before this restart, not because '
        'of it')


def test_a_would_restart_line_is_not_a_restart(state, monkeypatch, caplog):
    clock = Clock(monkeypatch)
    trader = _trader(state)
    trader._publish_gateway_state()
    caplog.set_level(logging.WARNING)
    (state / 'restart_log').write_text(
        f'mmr-restart-v1 at={int(clock.wall)} cause=upstream action=would-restart gateway=live policy=report '
        f'checks=3 :: mmr-upstream-v1 state=lost mode=live boot={BOOT} spell=1 seq=40 at={int(clock.wall)} '
        f'since={int(clock.wall) - 700} held=700 need=600\n')
    clock.advance(30)
    trader._publish_gateway_state()
    assert 'was restarted by its watchdog' not in caplog.text
    clock.advance(2)
    assert 'last_restart' not in trader.status()['gateway_recovery']


def test_an_old_restart_read_by_a_new_process_is_not_announced(state, monkeypatch, caplog):
    clock = Clock(monkeypatch)
    (state / 'restart_log').write_text(f'mmr-restart-v1 at={int(clock.wall) - 5000} cause=api-port action=restart '
                                       'gateway=paper policy=restart checks=3 :: -\n')
    trader = _trader(state)
    caplog.set_level(logging.WARNING)
    trader._publish_gateway_state()
    clock.advance(30)
    trader._publish_gateway_state()
    assert 'was restarted by its watchdog' not in caplog.text
    clock.advance(2)
    assert trader.status()['gateway_recovery']['last_restart']['age_s'] == 5032      # shown, not announced


def test_a_recent_restart_read_by_a_new_process_is_announced(state, monkeypatch, caplog):
    """trader_service restarted minutes after the watchdog restarted the gateway."""
    clock = Clock(monkeypatch)
    (state / 'restart_log').write_text(f'mmr-restart-v1 at={int(clock.wall) - 900} cause=api-port action=restart '
                                       'gateway=paper policy=restart checks=3 :: -\n')
    trader = _trader(state)
    caplog.set_level(logging.WARNING)
    trader._publish_gateway_state()
    assert caplog.text.count('was restarted by its watchdog') == 1


def test_an_old_restart_is_not_announced_when_the_first_writes_failed(tmp_path, monkeypatch, caplog):
    """The first READ is what makes a restart old news - not the first attempt."""
    clock = Clock(monkeypatch)
    directory = tmp_path / '.mmr-recovery'
    trader = _trader(directory)
    caplog.set_level(logging.WARNING)
    trader._publish_gateway_state()                                          # no directory yet: nothing is read
    directory.mkdir()
    (directory / 'restart_log').write_text(f'mmr-restart-v1 at={int(clock.wall) - 5000} cause=api-port action=restart '
                                           'gateway=paper policy=restart checks=3 :: -\n')
    clock.advance(30)
    trader._publish_gateway_state()
    assert _statement(directory).state == 'ok'
    assert 'was restarted by its watchdog' not in caplog.text


# ---------------------------------------------------------------- the real __init__, connect() and shutdown()

def _real_trader(tmp_path, **kw):
    return Trader('127.0.0.1', 7497, 5, 'DU0000000', str(tmp_path / 'trading.duckdb'), 'Universes',
                  'tcp://127.0.0.1', 1, 'tcp://127.0.0.1', 2, 'tcp://127.0.0.1', 3, 'tcp://127.0.0.1', 4,
                  history_duckdb_path=str(tmp_path / 'history.duckdb'), **kw)


def test_the_setting_is_read_once_at_construction(tmp_path, monkeypatch):
    warnings = []                # (not caplog: constructing a Trader configures logging, and its handler goes)
    monkeypatch.setattr(runtime.logging, 'warning', lambda text, *args: warnings.append(text % args))
    paper = _real_trader(tmp_path, paper_trading=True)
    assert (paper._gateway_watch.need_s, paper._gateway_watch.mode, paper._gateway_watch.boot) == \
        (600, 'paper', runtime._BOOT_ID)
    assert paper._gateway_marker is None                                     # the writer is connect()'s
    live = _real_trader(tmp_path, paper_trading=False, gateway_lost_after_s=900.0)
    assert (live._gateway_watch.need_s, live._gateway_watch.mode) == (900, 'live')
    drill = _real_trader(tmp_path, paper_trading=True, gateway_lost_after_s=60)
    assert drill._gateway_watch.need_s == 60
    assert not [text for text in warnings if 'gateway' in text]
    # 0 switches the trader's half off: no watch, so every hook is a no-op -
    # and the service says so when it starts, not only in `mmr verify`
    off = _real_trader(tmp_path, paper_trading=False, gateway_lost_after_s=0)
    assert off._gateway_watch is None
    assert [text for text in warnings if 'gateway' in text] == [
        'gateway recovery: gateway_lost_after_s is 0 - this trader_service states nothing for the gateway watchdog, '
        'so a gateway logged out of IBKR with its API port up will NOT be restarted']
    off.client = SimpleNamespace(ib=_ib())
    off._publish_gateway_state()
    assert off._gateway_observation is None and off._gateway_status() is None


@pytest.mark.parametrize('value,paper', [(60, False), (599, False), (59, True), (86401, True), (-1, True),
                                         (600.5, True), ('soon', True), (True, True), (float('nan'), False)])
def test_a_malformed_setting_refuses_to_construct_the_trader(tmp_path, value, paper):
    """A live trader_service does not start with a paper drill value."""
    with pytest.raises(ValueError, match='gateway_lost_after_s') as caught:
        _real_trader(tmp_path, paper_trading=paper, gateway_lost_after_s=value)
    assert repr(value) in str(caught.value)


def test_the_setting_reaches_the_trader_the_way_trader_service_resolves_it(test_config_file, monkeypatch):
    """Code default, then trader.yaml, then GATEWAY_LOST_AFTER_S (which compose
    passes through, empty when the host does not set it)."""
    from trader.container import Container, ContainerResolutionError
    monkeypatch.delenv('TRADER_CONFIG', raising=False)
    monkeypatch.delenv('GATEWAY_LOST_AFTER_S', raising=False)

    def need():
        watch = Container(test_config_file).resolve(Trader)._gateway_watch
        return None if watch is None else (watch.mode, watch.need_s)

    assert need() == ('paper', 600)                                          # in neither: the code default
    monkeypatch.setenv('GATEWAY_LOST_AFTER_S', '')
    assert need() == ('paper', 600)                                          # an empty value is unset
    monkeypatch.setenv('GATEWAY_LOST_AFTER_S', '60')
    assert need() == ('paper', 60)                                           # the paper drill
    monkeypatch.setenv('GATEWAY_LOST_AFTER_S', '0')
    assert need() is None                                                    # the trader's half is off
    monkeypatch.setenv('GATEWAY_LOST_AFTER_S', 'soon')
    with pytest.raises(ContainerResolutionError, match='GATEWAY_LOST_AFTER_S'):
        need()
    monkeypatch.delenv('GATEWAY_LOST_AFTER_S')
    config = Path(test_config_file)
    config.write_text(config.read_text() + 'gateway_lost_after_s: 900\n')
    assert need() == ('paper', 900)
    monkeypatch.setenv('GATEWAY_LOST_AFTER_S', '1200')
    assert need() == ('paper', 1200)                                         # the environment wins over the YAML
    # a live trader_service does not start with a drill value, wherever it came from
    config.write_text(config.read_text().replace('trading_mode: paper', 'trading_mode: live'))
    assert need() == ('live', 1200)
    monkeypatch.setenv('GATEWAY_LOST_AFTER_S', '60')
    with pytest.raises(ValueError, match='gateway_lost_after_s=60.0 is outside 600..86400 seconds for a live'):
        need()
    monkeypatch.delenv('GATEWAY_LOST_AFTER_S')
    config.write_text(config.read_text().replace('gateway_lost_after_s: 900', 'gateway_lost_after_s: 300'))
    with pytest.raises(ValueError, match='gateway_lost_after_s=300 is outside 600..86400 seconds for a live'):
        need()


class _EventIB:
    def __init__(self):
        self.connected = False
        self.connectedEvent = Event('connectedEvent')
        self.disconnectedEvent = Event('disconnectedEvent')
        self.disconnects = 0

    def isConnected(self):
        return self.connected

    def disconnect(self):
        self.disconnects += 1
        self.connected = False


def test_connect_states_down_before_it_connects(tmp_path, monkeypatch):
    """It replaces a previous process's last word before anything else can
    happen - also when the connection then fails."""
    directory = tmp_path / '.mmr-recovery'
    directory.mkdir()
    stale = f'mmr-upstream-v1 state=lost mode=paper boot={BOOT} spell=3 seq=900 at=5 since=0 held=5 need=600\n'
    (directory / 'upstream_state').write_text(stale)
    monkeypatch.setenv('MMR_GATEWAY_RECOVERY_DIR', str(directory))
    seen_at_connect = []

    class _Client:
        def __init__(self, **kw):
            self.ib = _EventIB()

        def is_connected(self):
            return False

        def connect(self):
            seen_at_connect.append((directory / 'upstream_state').read_text())
            raise RuntimeError('stop here: a test connects to nothing')

    monkeypatch.setattr(runtime, 'IBAIORx', _Client)
    trader = _real_trader(tmp_path, paper_trading=True)
    from trader.common.exceptions import TraderConnectionException
    with pytest.raises(TraderConnectionException):
        trader.connect()
    assert len(seen_at_connect) == 1                                         # written BEFORE client.connect()
    first = gr.parse(seen_at_connect[0])
    assert first == gr.Statement('down', 'paper', runtime._BOOT_ID, 0, 1, first.at, 0, 0, 600)
    assert trader._gateway_marker.directory == str(directory)
    # ... and what that write found reached the Trader: connect() is where the
    # writer is wired to it. Unwired, a running service reports `statement:
    # off`, its ERROR says "NO statement is being written" beside a file that
    # is, `mmr verify` WARNs, and no watchdog restart is ever announced.
    assert trader._gateway_seen['error'] is None and trader._gateway_seen['read_at'] > 0
    block = trader._gateway_status()
    assert (block['state'], block['statement']) == ('down', 'written')
    assert block['prospect'].startswith('NO gateway watchdog is reading it')        # not "NO statement is being written"
    # connect() is retried by backoff: the writer is built once, and the first word is not said twice
    with pytest.raises(TraderConnectionException):
        trader.connect()
    assert _statement(directory).seq == 1


def test_shutdown_leaves_down_on_disk(tmp_path, monkeypatch):
    directory = tmp_path / '.mmr-recovery'
    directory.mkdir()
    trader = _real_trader(tmp_path, paper_trading=True)
    ib = _EventIB()
    ib.connected = True
    shut = []

    async def client_shutdown():
        shut.append(True)
    trader.client = SimpleNamespace(ib=ib, shutdown=client_shutdown, _md_last_tick_at=0.0)
    trader.zmq_rpc_server = SimpleNamespace(close=lambda: None)
    trader._gateway_marker = gateway_marker.MarkerWriter(str(directory), logging.getLogger('test'))
    trader._gateway_marker.on_seen = trader._gateway_files_seen

    async def scenario():
        trader._publish_gateway_state()
        await asyncio.to_thread(trader._gateway_marker.drain, 10.0)
        assert _statement(directory).state == 'ok'
        await trader.shutdown()
    asyncio.run(scenario())
    assert ib.disconnects == 1 and shut == [True]
    # shutdown() waits two seconds for the write, which is its production
    # budget; on a busy machine the test waits for it to land, however long.
    assert trader._gateway_marker.drain(60.0)
    last = _statement(directory)
    assert (last.state, last.boot, last.seq) == ('down', runtime._BOOT_ID, 2)


def test_shutdown_returns_only_when_its_last_word_is_on_disk(tmp_path):
    """The process exits next. A `down` still out on the writer's daemon
    thread dies with it and leaves the statement of the last pulse behind -
    which, if that was `lost`, the watchdog goes on believing for two minutes
    and may act on at its next check. So shutdown() WAITS for the write (the
    test above waits for it itself, and passed without that)."""
    directory = tmp_path / '.mmr-recovery'
    directory.mkdir()
    trader = _real_trader(tmp_path, paper_trading=True)
    ib = _EventIB()
    ib.connected = True

    async def client_shutdown():
        return None
    trader.client = SimpleNamespace(ib=ib, shutdown=client_shutdown, _md_last_tick_at=0.0)
    trader.zmq_rpc_server = SimpleNamespace(close=lambda: None)
    writer = trader._gateway_marker = gateway_marker.MarkerWriter(str(directory), logging.getLogger('test'))
    writer.on_seen = trader._gateway_files_seen
    write, drain = writer.write, writer.drain
    somebody_waits, waited = threading.Event(), []

    def write_when_somebody_waits(text):
        somebody_waits.wait(120)
        return write(text)

    def waited_for(timeout=2.0):
        waited.append(timeout)
        somebody_waits.set()                     # nothing else lets the write through
        return drain(120.0)                      # 2 s is the production budget; a busy machine gets what it needs

    async def scenario():
        trader._publish_gateway_state()
        await asyncio.to_thread(drain, 120.0)
        assert _statement(directory).state == 'ok'
        writer.write, writer.drain = write_when_somebody_waits, waited_for
        await trader.shutdown()
        return _statement(directory)             # what is on disk at the moment shutdown() returns

    try:
        left = asyncio.run(scenario())
    finally:
        somebody_waits.set()                     # never leave the writer thread waiting
        drain(120.0)
    assert waited == [2.0]
    assert (left.state, left.boot, left.seq) == ('down', runtime._BOOT_ID, 2)


# ---------------------------------------------------------------- end to end, without a service or a gateway

def test_the_statement_the_trader_writes_is_the_one_the_watchdog_counts(tmp_path, monkeypatch, caplog):
    """The whole chain on the incident: the Trader hears what IB said on
    2026-12-10 and writes its statements through the real writer; the real
    bash watchdog reads the file at three checks five minutes apart and
    requests the restart; and the Trader, reading what the watchdog left,
    says why its socket is about to drop - with the spell of its own ERROR."""
    from gateway_watchdog_sandbox import Guard
    guard = Guard(tmp_path)
    clock = Clock(monkeypatch)
    trader = _trader(guard.state)
    caplog.set_level(logging.WARNING)
    _incident(trader, clock)
    texts, clocks = [], []
    for _check in range(3):
        for _ in range(10):                                                  # 300 s of pulses between two checks
            clock.advance(30)
            trader._publish_gateway_state()
        texts.append((guard.state / 'upstream_state').read_text())
        clocks.append(int(clock.wall) + 12)                                  # the check falls 12 s after a pulse
    result, events = guard.run(texts, now=clocks)
    assert result.returncode == 42, result.stdout + result.stderr
    assert [row[0] for row in events] == ['sleep', 'probe', 'reach'] * 3
    assert 'trader_service reports the IBKR session lost for 300s with the API port up (acts at 600s; 1/3 checks;' \
        in result.stdout
    assert (f'IBKR session lost with the API port up (spell {BOOT[:8]}/1 since {int(T0) + 64} lost 900s; 3 checks); '
            'requesting gateway container restart') in result.stdout
    assert int(guard.stamp.read_text()) == clocks[2]

    # ... and back: the next statement's write reads what the watchdog left.
    said = [r.getMessage() for r in caplog.records if 'has been logged out of IBKR' in r.getMessage()]
    assert len(said) == 1 and f'(spell {BOOT[:8]}/1)' in said[0]             # the ERROR that preceded the restart
    clock.advance(13)
    trader.client.ib.connected = False                                       # the container restarts: the socket drops
    _on_a_loop_until_handed_over(trader, trader.disconnected_event)          # what follows is what the write FOUND
    assert _statement(guard.state).state == 'down'
    announced = [r.getMessage() for r in caplog.records if 'was restarted by its watchdog' in r.getMessage()]
    assert announced == [
        'gateway recovery: the gateway container was restarted by its watchdog at 2026-12-10 17:51:03 UTC (the IBKR '
        f'session was lost with the API port up: {texts[2].strip()}) - that is why the IB socket disconnected']
    clock.advance(2)
    block = trader.status()['gateway_recovery']
    assert block['last_restart'] == {'at': clocks[2], 'cause': 'upstream', 'gateway': 'paper', 'age_s': 3}
    assert (block['watchdog']['verdict'], block['watchdog']['checks'], block['watchdog']['policy']) == \
        ('restart-requested', 3, 'restart')
    assert block['state'] == 'down'


def test_a_report_only_gateway_is_named_in_the_trader_s_error(tmp_path, monkeypatch, caplog):
    """Live, not armed: the watchdog publishes its policy at start, the
    trader reads it beside its statement, and the ERROR says nothing will be
    restarted and what would arm it."""
    from gateway_watchdog_sandbox import Guard
    guard = Guard(tmp_path)
    clock = Clock(monkeypatch)
    started, _ = guard.run([None], mode='live', now=int(clock.wall), checks=0)      # the monitor starts; no check yet
    assert 'IBKR-session recovery: REPORT ONLY on this live gateway' in started.stdout
    trader = _trader(guard.state, mode='live')
    caplog.set_level(logging.ERROR)
    _incident(trader, clock)
    for _ in range(20):
        clock.advance(30)
        trader._publish_gateway_state()
    said = [r.getMessage() for r in caplog.records if 'has been logged out of IBKR' in r.getMessage()]
    assert len(said) == 1
    assert ('the watchdog is REPORT ONLY on this gateway (live-not-armed) and will restart nothing; '
            'MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1 in .env and a gateway recreate arm it. By hand:') in said[0]
    # the watchdog, for its part, reads that statement and restarts nothing
    texts = []
    for _check in range(3):
        for _ in range(10):
            clock.advance(30)
            trader._publish_gateway_state()
        texts.append((guard.state / 'upstream_state').read_text())
    result, _ = guard.run(texts, mode='live', now=[int(clock.wall) - 600, int(clock.wall) - 300, int(clock.wall)])
    assert result.returncode == 0 and 'a restart would be requested now; not intervening' in result.stdout
    assert not guard.stamp.exists()


# ---------------------------------------------------------------- closed loop: the trader and the watchdog, check by check

def _through_checks(guard, monkeypatch, checks, published=None, mode='paper'):
    """One pass of a Trader over the incident: ten pulses, then a watchdog
    check twelve seconds after the tenth - ``checks`` times.

    ``published[k]`` is what the watchdog had published after its check ``k``
    (``[0]``: at its start); it is put where the trader reads it at the moment
    the watchdog wrote it. Returns the trader, its clock, the statement on disk
    at each check and the watchdog's clock at each check.
    """
    clock = Clock(monkeypatch)
    trader = _trader(guard.state, mode=mode)

    def publish(k):
        if published is not None:
            guard.echo.write_text(published[k])
    publish(0)
    _incident(trader, clock)
    texts, clocks = [], []
    for check in range(1, checks + 1):
        for _ in range(10):
            clock.advance(30)
            trader._publish_gateway_state()
        texts.append(guard.marker.read_text())
        clocks.append(int(clock.wall) + 12)
        publish(check)
    return trader, clock, texts, clocks


@pytest.mark.parametrize('scenario,verdict,line', [
    ('the login server is out of reach', 'unreachable',
     'IBKR login server login.example.test:4001 is not reachable from the gateway container: a restart could not '
     'log in; not intervening'),
    ('no Peer in jts.ini', 'reach-unknown',
     'cannot tell whether IBKR is reachable (no Peer in jts.ini); not intervening'),
    ('an invalid cooldown stamp', 'bad-restart-state', 'invalid restart state; not intervening'),
])
def test_what_the_trader_says_while_the_watchdog_withholds_the_restart(tmp_path, monkeypatch, caplog, scenario,
                                                                       verdict, line):
    """An armed paper gateway, the incident, forty minutes - and a watchdog
    that says `not intervening` at every check from the third on. In the last
    two scenarios it can never do anything else. Until 2026-12-11 the trader's
    ERROR (again at 2400 s), status() and `mmr verify` all went on saying
    "the watchdog restarts the gateway container once it has read this at 3
    consecutive checks", and the operator's guide said to wait for it.

    The loop is closed without running the two side by side: what the trader
    STATES does not depend on what the watchdog says, so the trader runs once
    to produce its statements, the real script reads them at eight checks, and
    the trader runs again with what the script published after each check put
    where it reads it."""
    from gateway_watchdog_sandbox import Guard, said
    from trader.mmr_cli import gateway_recovery_row
    guard = Guard(tmp_path)
    kw = {}
    if verdict == 'unreachable':
        kw['reach'] = [1]
    elif verdict == 'reach-unknown':
        guard.jts.write_text('[Communication]\nRegion=usr\n')
    else:
        guard.stamp.write_text('not a stamp\n')
    _, _, texts, clocks = _through_checks(guard, monkeypatch, 8)
    result, _ = guard.run(texts, now=clocks, **kw)
    assert result.returncode == 0, said(result)
    assert said(result).count(line) == 6 and said(result).count('not intervening') == 6     # checks 3 to 8
    published = guard.published()
    assert [guard.echo_fields(text)['verdict'] for text in published] == \
        ['started', 'counting', 'counting'] + [verdict] * 6

    caplog.clear()
    caplog.set_level(logging.ERROR)
    trader, clock, again, _ = _through_checks(guard, monkeypatch, 8, published)
    assert again == texts                                                    # the same statements: the loop is closed
    withheld = WITHHELD[verdict]
    errors = [r.getMessage() for r in caplog.records]
    assert len(errors) == 3, errors
    # at 600 s the watchdog had counted one check: what it will do is what it does when nothing is in the way
    assert errors[0].startswith('the gateway has been logged out of IBKR for 600s with its API port up')
    assert f'(spell {BOOT[:8]}/1): {DEFAULT_PROSPECT}. By hand:' in errors[0]
    # its third check (912 s) withheld the restart; the trader read that at its next pulse and said so
    assert errors[1] == (f'the gateway is still logged out of IBKR (spell {BOOT[:8]}/1, 930s), and what its watchdog '
                         f'will do is no longer what was said above: {withheld}')
    # ... and the line itself, due again at 2400 s, says what is true
    assert errors[2].startswith('the gateway has been logged out of IBKR for 2400s with its API port up')
    # (with the login server out of reach it has just said that a restart by hand could not log in either)
    assert errors[2].endswith(f'(spell {BOOT[:8]}/1): {withheld}. '
                              f'{NOT_BY_HAND if verdict == "unreachable" else BY_HAND}')
    clock.advance(2)
    block = trader.status()['gateway_recovery']
    assert (block['state'], block['prospect'], block['watchdog']['verdict']) == ('lost', withheld, verdict)
    assert gateway_recovery_row(block) == ('WARN', f'IB reported the IBKR session lost (lost, 2400s): {withheld}')
    if verdict == 'bad-restart-state':
        assert guard.stamp.read_text() == 'not a stamp\n'
    else:
        assert not guard.stamp.exists()


def test_a_report_only_gateway_says_what_would_be_in_an_armed_one_s_way(tmp_path, monkeypatch, caplog):
    """The live default, closed loop: a LIVE gateway that is not armed, the
    incident, and no `Peer` in its jts.ini. The watchdog restarts nothing
    because it only reports - and it would restart nothing if it were armed,
    because it cannot tell whether IBKR is reachable. Report mode is how the
    operator learns what arming would do: a `REPORT ONLY ... will restart
    nothing` that says no more leaves them to arm a watchdog that can never
    act. (Its own log says `cannot tell ...; not intervening` instead of `a
    restart would be requested now`, and `restart_log` gets no line.)"""
    from gateway_watchdog_sandbox import Guard, said
    from trader.mmr_cli import gateway_recovery_row
    guard = Guard(tmp_path)
    guard.jts.write_text('[Communication]\nRegion=usr\n')
    _, _, texts, clocks = _through_checks(guard, monkeypatch, 8, mode='live')
    result, _ = guard.run(texts, now=clocks, mode='live')
    assert result.returncode == 0, said(result)
    assert said(result).count('cannot tell whether IBKR is reachable (no Peer in jts.ini); not intervening') == 6
    assert 'a restart would be requested now' not in said(result) and guard.log_lines() == []
    published = guard.published()
    assert [guard.echo_fields(text)['verdict'] for text in published] == \
        ['started', 'counting', 'counting'] + ['reach-unknown'] * 6
    assert {guard.echo_fields(text)['policy'] for text in published} == {'report'}

    caplog.clear()
    caplog.set_level(logging.ERROR)
    trader, clock, again, _ = _through_checks(guard, monkeypatch, 8, published, mode='live')
    assert again == texts
    told = f'{REPORT_ONLY}. Armed, it would be withholding the restart as well: {OBSTACLES["reach-unknown"][0]}'
    errors = [r.getMessage() for r in caplog.records]
    assert len(errors) == 3, errors
    assert f'(spell {BOOT[:8]}/1): {REPORT_ONLY}. By hand:' in errors[0]                # at 600 s: one check counted
    assert errors[1] == (f'the gateway is still logged out of IBKR (spell {BOOT[:8]}/1, 930s), and what its watchdog '
                         f'will do is no longer what was said above: {told}')
    assert errors[2].startswith('the gateway has been logged out of IBKR for 2400s')
    assert f'(spell {BOOT[:8]}/1): {told}. By hand:' in errors[2]
    clock.advance(2)
    block = trader.status()['gateway_recovery']
    assert gateway_recovery_row(block) == ('WARN', f'IB reported the IBKR session lost (lost, 2400s): {told}')


@pytest.mark.parametrize('scenario,verdict,line,row', [
    ('an invalid cooldown stamp', 'bad-restart-state', 'invalid restart state; not intervening',
     ('WARN', 'the gateway watchdog could not act at its last check (bad-restart-state): .mmr-recovery/last_restart '
              'is not a valid cooldown stamp, so neither of its triggers restarts the gateway until that file is '
              'repaired or removed')),
    ('a stamp that cannot be made', 'restart-state-unavailable', 'restart state unavailable; not intervening',
     ('WARN', 'the gateway watchdog could not act at its last check (restart-state-unavailable): it cannot write '
              'its cooldown stamp in .mmr-recovery, so neither of its triggers restarts the gateway until it can')),
    # a cooldown ends by itself: the recovery is in place, and the row says what the monitor last concluded
    ('inside the cooldown', 'cooldown', 'restart suppressed by 1800s cooldown',
     ('PASS', 'armed on this paper gateway; watchdog checked 14s ago (cooldown)')),
])
def test_what_the_trader_says_when_the_watchdog_declines_to_restart_for_a_closed_port(tmp_path, monkeypatch, scenario,
                                                                                      verdict, line, row):
    """The OTHER trigger, closed loop. The gateway's API port is closed (a
    login that hung): trader_service has no socket and states `down`; after
    three checks the watchdog's API-port trigger is due - and the block it
    shares with the session trigger declines. In the first two scenarios
    NEITHER trigger can ever restart the gateway.

    Second review of 2026-12-11: the monitor published a declined restart's
    reason for the session trigger only, so here it went on publishing
    `api-port-closed`, the trader said "Its API-port trigger restarts the
    gateway after three such checks" for as long as it lasted, and `mmr verify`
    passed - while the gateway log said `not intervening` at every check."""
    from gateway_watchdog_sandbox import Guard, said
    from trader.mmr_cli import gateway_recovery_row
    guard = Guard(tmp_path)
    clock = Clock(monkeypatch)
    now = int(clock.wall)
    if verdict == 'bad-restart-state':
        guard.stamp.write_text('not a stamp\n')
    elif verdict == 'restart-state-unavailable':
        guard.break_stamp_mktemp()
    else:
        guard.stamp.write_text(f'{now - 60}\n')
    result, _ = guard.run([None] * 5, codes=[1] * 5, now=now)
    assert result.returncode == 0, said(result)
    assert said(result).count(line) == 3                                     # checks 3, 4 and 5
    published = guard.published()
    assert [guard.echo_fields(text)['verdict'] for text in published] == \
        ['started', 'api-port-closed', 'api-port-closed'] + [verdict] * 3

    # the trader has no socket: the port is closed
    trader = _trader(guard.state)
    trader.client.ib.connected = False

    def told(text):
        guard.echo.write_text(text)
        clock.advance(5)
        trader._publish_gateway_state()
        clock.advance(2)
        block = trader.status()['gateway_recovery']
        assert _statement(guard.state).state == block['state'] == 'down'
        return block

    # while the closed checks are still being counted, the watchdog's word is that it found the port closed ...
    block = told(published[2])
    assert block['prospect'] == WITHHELD['api-port-closed']
    assert gateway_recovery_row(block) == ('PASS', 'armed on this paper gateway; watchdog checked 7s ago '
                                                   '(api-port-closed)')
    # ... and at the third it is what stopped it
    block = told(published[5])
    assert block['watchdog']['verdict'] == verdict and block['prospect'] == WITHHELD[verdict]
    assert gateway_recovery_row(block) == row


NO_CLOCK = ("the gateway watchdog has no clock (the gateway container's `date` failed, or did not answer with a time, "
            'when it last wrote its state): nothing will be restarted, by either of its triggers, until it has one')
NO_CLOCK_ROW = ('WARN', "the gateway watchdog has no clock (the gateway container's `date` failed, or did not answer "
                        'with a time, when it last wrote its state): neither of its triggers restarts the gateway '
                        'until it has one')


@pytest.mark.parametrize('trigger', ['api-port', 'session'])
def test_what_the_trader_says_when_the_gateway_s_clock_cannot_be_read(tmp_path, monkeypatch, caplog, trigger):
    """The fourth way the shared block declines, closed loop, for either
    trigger: the gateway container has no clock (`date` fails at every
    reading). The monitor is running, says `clock unavailable` in the gateway
    log and restarts nothing - and everything it publishes carries `at=0`,
    because it has no time to put there.

    Final review of 2026-12-11: the trader read `at=0` as a TIME. A line
    "from 1970" is three checks and a minute old many times over, so the
    operator was told that NO gateway watchdog was reading and that its
    monitor was not running, and `mmr verify` advised a `docker restart` of
    the gateway "to load the new monitor" - a phone login on live, to load a
    monitor that was running and had said why it does nothing. `at=0` is the
    monitor's word for "I have no clock"."""
    from gateway_watchdog_sandbox import Guard, said
    from trader.mmr_cli import gateway_recovery_row
    guard = Guard(tmp_path)
    if trigger == 'api-port':
        # the API port closed for five checks: trader_service has no socket and states `down`
        clock = Clock(monkeypatch)
        result, _ = guard.run([None] * 5, codes=[1] * 5, now=None)
        assert result.returncode == 0, said(result)
        assert said(result).count('clock unavailable; not intervening') == 3     # checks 3, 4 and 5
        published = guard.published()
        assert [(fields['verdict'], fields['at']) for fields in map(guard.echo_fields, published)] == \
            [('started', '0'), ('api-port-closed', '0'), ('api-port-closed', '0')] + [('clock', '0')] * 3
        trader = _trader(guard.state)
        trader.client.ib.connected = False
        for text in (published[2], published[5]):                            # while it counts, and when it declines
            guard.echo.write_text(text)
            clock.advance(5)
            trader._publish_gateway_state()
            clock.advance(2)
            block = trader.status()['gateway_recovery']
            assert _statement(guard.state).state == block['state'] == 'down' and block['watchdog']['at'] == 0
            assert block['prospect'] == NO_CLOCK
            assert gateway_recovery_row(block) == NO_CLOCK_ROW
        return

    # the port open and the incident: the monitor reads the statement and cannot tell its age
    _, _, texts, clocks = _through_checks(guard, monkeypatch, 8)
    result, _ = guard.run(texts, now=None)
    assert result.returncode == 0, said(result)
    assert said(result).count('clock unavailable; IBKR-session statement not counted') == 1      # said once
    published = guard.published()
    assert [(fields['verdict'], fields['at']) for fields in map(guard.echo_fields, published)] == \
        [('started', '0')] + [('clock', '0')] * 8

    caplog.clear()
    caplog.set_level(logging.ERROR)
    trader, clock, again, _ = _through_checks(guard, monkeypatch, 8, published)
    assert again == texts                                                    # the same statements: the loop is closed
    errors = [r.getMessage() for r in caplog.records]
    assert len(errors) == 2, errors                                          # at 600 s and at 2400 s; nothing changed between
    for error, held in zip(errors, (600, 2400)):
        assert error.startswith(f'the gateway has been logged out of IBKR for {held}s with its API port up')
        assert error.endswith(f'(spell {BOOT[:8]}/1): {NO_CLOCK}. {BY_HAND}')
        assert 'NO gateway watchdog is reading it' not in error
    clock.advance(2)
    block = trader.status()['gateway_recovery']
    assert (block['state'], block['prospect']) == ('lost', NO_CLOCK)
    assert (block['watchdog']['verdict'], block['watchdog']['at']) == ('clock', 0)
    assert gateway_recovery_row(block) == ('WARN', f'IB reported the IBKR session lost (lost, 2400s): {NO_CLOCK}')
    # ... and with no loss standing the row is the monitor's word too, not "load the new monitor"
    clock.advance(5)
    _error(trader, 1102, RESTORED_TEXT)
    clock.advance(2)
    block = trader.status()['gateway_recovery']
    assert block['state'] == 'ok' and gateway_recovery_row(block) == NO_CLOCK_ROW


@pytest.mark.parametrize('last_word_s,restarted', [(23, True), (83, True), (113, True), (143, False), (203, False)])
def test_a_trader_that_dies_before_the_third_check_has_still_stated_it_for_two_minutes(tmp_path, monkeypatch,
                                                                                      last_word_s, restarted):
    """Two checks counted, and trader_service is KILLED (no shutdown: nothing
    is withdrawn) so that its last statement is ``last_word_s`` old when the
    third check reads it. A statement is believed for 120 s: inside that the
    restart IS requested, on what the trader said while it lived - the gateway
    was logged out by its account a minute or two ago, and nothing has said
    otherwise. Beyond it the statement is stale and nothing happens. (A
    trader_service that is STOPPED writes `down` before it exits -
    ``test_shutdown_returns_only_when_its_last_word_is_on_disk`` - and is in
    no window at all.)

    2026-12-11: the documents said a dead trader_service is never acted on.
    Killed 60 s and 1 s before the check (statements 83 s and 23 s old) it was."""
    from gateway_watchdog_sandbox import Guard, said
    guard = Guard(tmp_path)
    clock = Clock(monkeypatch)
    trader = _trader(guard.state)
    _incident(trader, clock)
    silent_pulses = (last_word_s - 23) // 30                                 # pulses it no longer made
    texts, clocks = [], []
    for check in range(3):
        pulses = 10 - (silent_pulses if check == 2 else 0)
        for _ in range(pulses):
            clock.advance(30)
            trader._publish_gateway_state()
        texts.append(guard.marker.read_text())
        clock.advance(30 * (10 - pulses))                                    # time goes on without it
        clocks.append(int(clock.wall) + 23)                                  # the check falls 23 s after a pulse
    assert clocks[2] - gr.parse(texts[2]).at == last_word_s and gr.parse(texts[2]).held >= 600
    result, _ = guard.run(texts, now=clocks)
    if restarted:
        assert result.returncode == 42, said(result)
        assert '3 checks); requesting gateway container restart' in said(result)
        assert int(guard.stamp.read_text()) == clocks[2]
    else:
        assert result.returncode == 0, said(result)
        assert (f'IBKR-session statement is {last_word_s}s from this clock (limit 120s): trader_service is not '
                'reporting, or the two clocks disagree; not counting') in said(result)
        assert guard.echo_fields()['verdict'] == 'stale' and not guard.stamp.exists()
