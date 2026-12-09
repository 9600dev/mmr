"""Is IB answering? (found live 2026-11-16)

With the network between MMR and the gateway black-holed for 140 seconds the
socket stayed "connected", no error code arrived - there was nobody to send
one - and the trader's pulse and `mmr status` said ib_connected=True
ib_upstream=True throughout. Only `mmr verify`'s live round trip knew. The
pulse now starts one such round trip each time and reports the last answer.
"""
from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace

import pytest

from trader.trading.trading_runtime import Trader, _named


def _trader(connected=True):
    trader = object.__new__(Trader)
    ib = SimpleNamespace(connected=connected)
    ib.isConnected = lambda: ib.connected
    trader.client = SimpleNamespace(ib=ib)
    trader.data = object()
    trader._ib_upstream_connected = True
    trader._ib_upstream_error = ''
    trader.reconnects = []
    trader._schedule_reconnect = lambda: trader.reconnects.append(True)
    return trader


def test_before_any_live_request_the_answer_is_unknown():
    assert _trader().link_state() == {'answering': None, 'silent_s': 0.0, 'error': ''}


def test_an_answered_request_says_so():
    trader = _trader()
    trader._record_link_probe(True, now=100.0)
    assert trader.link_state()['answering'] is True


def test_silence_is_measured_from_the_first_unanswered_request(monkeypatch):
    trader = _trader()
    trader._record_link_probe(True, now=100.0)
    trader._record_link_probe(False, 'TimeoutError: ', now=130.0)
    trader._record_link_probe(False, 'TimeoutError: ', now=160.0)
    trader._record_link_probe(False, 'TimeoutError: ', now=190.0)
    monkeypatch.setattr('trader.trading.trading_runtime.time.monotonic', lambda: 200.0)
    state = trader.link_state()
    assert state['answering'] is False and state['error'] == 'TimeoutError: '
    assert state['silent_s'] == pytest.approx(70.0)                      # since 130, not since the last probe


def test_one_missed_request_is_not_an_alarm_and_the_second_is_one_error(caplog):
    trader = _trader()
    caplog.set_level(logging.INFO)
    trader._record_link_probe(True, now=100.0)
    trader._record_link_probe(False, 'TimeoutError: ', now=130.0)
    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []
    trader._record_link_probe(False, 'TimeoutError: ', now=160.0)
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert errors[0].startswith('IB has not answered a live request for 30s (TimeoutError: ) '
                                'while the socket reports connected=True')
    assert 'A reconnect is forced after 4 unanswered requests in a row.' in errors[0]
    trader._record_link_probe(False, 'TimeoutError: ', now=190.0)
    assert len([r for r in caplog.records if r.levelno == logging.ERROR]) == 1        # said once


def test_the_error_names_a_missing_reason(caplog):
    trader = _trader()
    caplog.set_level(logging.INFO)
    trader._record_link_probe(False, '', now=10.0)
    trader._record_link_probe(False, '', now=40.0)
    assert 'for 30s (no reply)' in caplog.text


def test_recovery_is_announced_once_with_how_long_it_was_silent(caplog):
    trader = _trader()
    caplog.set_level(logging.INFO)
    trader._record_link_probe(True, now=100.0)
    for at in (130.0, 160.0, 190.0):
        trader._record_link_probe(False, 'TimeoutError: ', now=at)
    trader._record_link_probe(True, now=270.0)
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert warnings == ['IB is answering again after 140s of silence']
    assert trader.link_state() == {'answering': True, 'silent_s': 0.0, 'error': ''}
    trader._record_link_probe(True, now=300.0)
    assert len([r for r in caplog.records if r.levelno == logging.WARNING]) == 1


def test_a_single_miss_that_recovers_is_not_announced(caplog):
    trader = _trader()
    caplog.set_level(logging.INFO)
    trader._record_link_probe(True, now=100.0)
    trader._record_link_probe(False, 'TimeoutError: ', now=130.0)
    trader._record_link_probe(True, now=160.0)
    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []


def test_the_threshold_is_two():
    assert Trader.LINK_SILENT_PROBES_BEFORE_ERROR == 2


def test_status_carries_the_answer(monkeypatch):
    trader = _trader()
    assert trader.status()['ib_answering'] is None
    trader._status_cache_ts = 0.0
    trader._record_link_probe(True, now=100.0)
    status = trader.status()
    assert status['ib_answering'] is True and 'ib_silent_s' not in status
    trader._status_cache_ts = 0.0
    trader._record_link_probe(False, 'TimeoutError: ', now=130.0)
    monkeypatch.setattr('trader.trading.trading_runtime.time.monotonic', lambda: 172.34)
    status = trader.status()
    assert status['ib_connected'] is True and status['ib_upstream_connected'] is True     # the flags that cannot tell
    assert status['ib_answering'] is False
    assert status['ib_silent_s'] == 42.3 and status['ib_answering_error'] == 'TimeoutError: '


def test_the_pulse_reports_the_last_answer(caplog):
    trader = _trader()
    caplog.set_level(logging.INFO)
    trader._log_pulse()
    assert 'ib_answering=None' in caplog.text
    trader._record_link_probe(False, 'TimeoutError: ', now=1.0)
    trader._log_pulse()
    assert 'pulse ib_connected=True ib_upstream=True' in caplog.text and 'ib_answering=False' in caplog.text


@pytest.mark.asyncio
async def test_each_pulse_starts_one_live_request_and_keeps_its_answer(caplog):
    trader = _trader()
    calls = []

    async def ping_ib():
        calls.append(1)
        return {'ok': len(calls) != 2, 'error': 'TimeoutError: '}

    trader.ping_ib = ping_ib
    caplog.set_level(logging.INFO)
    trader._log_pulse()
    await trader._link_probe_task
    assert trader.link_state()['answering'] is True
    trader._log_pulse()
    await trader._link_probe_task
    assert trader.link_state()['answering'] is False and trader.link_state()['error'] == 'TimeoutError: '
    assert len(calls) == 2


@pytest.mark.asyncio
async def test_a_request_still_out_is_not_doubled():
    trader = _trader()
    started, release = [], asyncio.Event()

    async def ping_ib():
        started.append(1)
        await release.wait()
        return {'ok': True}

    trader.ping_ib = ping_ib
    trader._probe_link()
    await asyncio.sleep(0)
    trader._probe_link()
    trader._probe_link()
    await asyncio.sleep(0)
    assert len(started) == 1
    release.set()
    await trader._link_probe_task
    assert trader.link_state()['answering'] is True


def test_a_pulse_without_a_running_loop_still_logs(caplog):
    """The pulse must never raise (its absence is the wedge signal)."""
    trader = _trader()
    caplog.set_level(logging.INFO)
    trader._log_pulse()
    assert 'pulse ib_connected=True' in caplog.text


# ---------------------------------------------------------------- what a failure is called

def test_a_timeout_has_no_text_so_it_is_named():
    assert _named(asyncio.TimeoutError()) == 'TimeoutError (no reply within the request deadline)'
    assert _named(TimeoutError()) == 'TimeoutError (no reply within the request deadline)'


def test_an_exception_with_text_keeps_it():
    assert _named(ConnectionError('Not connected')) == 'ConnectionError: Not connected'
    assert _named(ValueError('  spaced  ')) == 'ValueError: spaced'


# --- sustained silence reconnects (AUDIT 2026-11-14 B1.16) --------------------
# A black-holed link heals with the network and the same socket resumes. A
# half-open socket never does: MMR waited on it for ever, strategies blind.

def _silence(trader, probes, start=130.0):
    trader._record_link_probe(True, now=100.0)
    for i in range(probes):
        trader._record_link_probe(False, 'TimeoutError: ', now=start + 30.0 * i)


def test_four_unanswered_requests_close_the_socket_once(caplog):
    trader = _trader()
    caplog.set_level(logging.INFO)
    _silence(trader, 3)
    assert trader.reconnects == []
    trader._record_link_probe(False, 'TimeoutError: ', now=220.0)
    assert trader.reconnects == [True]
    said = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR][-1]
    assert said.startswith('IB silent for 90s (4 unanswered requests) on a socket that reports connected: '
                           'closing it and reconnecting.')
    for at in (250.0, 280.0, 310.0):                       # 5, 6, 7: nothing more
        trader._record_link_probe(False, 'TimeoutError: ', now=at)
    assert trader.reconnects == [True]


def test_a_link_still_silent_after_the_reconnect_is_reconnected_again():
    trader = _trader()
    _silence(trader, 8)
    assert trader.reconnects == [True, True]               # at 4 and at 8, never trusted


def test_an_answer_resets_the_count():
    trader = _trader()
    _silence(trader, 3)
    trader._record_link_probe(True, now=230.0)
    for i in range(3):
        trader._record_link_probe(False, 'TimeoutError: ', now=260.0 + 30.0 * i)
    assert trader.reconnects == []


def test_a_reconnect_already_under_way_is_left_alone():
    trader = _trader()
    trader._reconnecting = True
    _silence(trader, 4)
    assert trader.reconnects == []


def test_a_socket_that_already_reports_disconnected_is_left_to_the_disconnect_path():
    trader = _trader(connected=False)
    _silence(trader, 4)
    assert trader.reconnects == []


def test_a_reported_upstream_loss_is_given_five_times_as_long(caplog):
    """The gateway SAID its IBKR connection is down (1100). Reconnecting the
    local socket cannot bring IBKR back and the "restored" code resumes the
    existing socket - but a socket that died during the outage can never
    deliver that code, so the wait is longer, not unbounded."""
    trader = _trader()
    trader._ib_upstream_connected = False
    trader._ib_upstream_error = 'Connectivity between IB and Trader Workstation has been lost.'
    caplog.set_level(logging.INFO)
    _silence(trader, 19)
    assert trader.reconnects == []
    trader._record_link_probe(False, 'TimeoutError: ', now=130.0 + 30.0 * 19)
    assert trader.reconnects == [True]
    said = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR][-1]
    assert '5x the usual wait because the gateway had reported its IBKR connection lost' in said


def test_it_can_be_switched_off_and_says_so(caplog, monkeypatch):
    monkeypatch.setenv(Trader.LINK_RECONNECT_ENV, '0')
    trader = _trader()
    trader._link_reconnect_after = Trader.link_reconnect_probes()
    caplog.set_level(logging.INFO)
    _silence(trader, 12)
    assert trader.reconnects == []
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1 and 'No reconnect is forced (MMR_LINK_RECONNECT_PROBES=0).' in errors[0]


@pytest.mark.parametrize(('raw', 'expected'), [(None, 4), ('', 4), ('  ', 4), ('0', 0), ('3', 3), (' 6 ', 6)])
def test_the_setting_is_read_strictly(monkeypatch, raw, expected):
    if raw is None:
        monkeypatch.delenv(Trader.LINK_RECONNECT_ENV, raising=False)
    else:
        monkeypatch.setenv(Trader.LINK_RECONNECT_ENV, raw)
    assert Trader.link_reconnect_probes() == expected


@pytest.mark.parametrize('raw', ['-1', 'four', '2.5', 'true'])
def test_a_malformed_setting_refuses_with_the_variable_and_the_value(monkeypatch, raw):
    monkeypatch.setenv(Trader.LINK_RECONNECT_ENV, raw)
    with pytest.raises(ValueError) as caught:
        Trader.link_reconnect_probes()
    assert Trader.LINK_RECONNECT_ENV in str(caught.value) and repr(raw) in str(caught.value)


def test_a_configured_count_is_the_one_used(monkeypatch):
    monkeypatch.setenv(Trader.LINK_RECONNECT_ENV, '3')
    trader = _trader()
    trader._link_reconnect_after = Trader.link_reconnect_probes()
    _silence(trader, 2)
    assert trader.reconnects == []
    trader._record_link_probe(False, 'TimeoutError: ', now=190.0)
    assert trader.reconnects == [True]
