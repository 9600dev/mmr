"""The silent-link count belongs to one connection (BUG-104, owner decision 17c).

"Four unanswered requests made on that connection; requests made while disconnected neither
counted nor reported."

Before: the count of unanswered live requests was reset only by an answer. The pulse went on
probing while the socket was down (each probe failed at once with "Not connected" and was
counted), nothing reset the count when the new connection was made, and so

    * the second pulse of every ordinary outage logged the dead-link ERROR ("IB has not
      answered a live request ... the link to the gateway may be dead");
    * a fresh connection could be closed for silence after ONE unanswered request of its own
      (seven carried failures, then one silent probe: 8 = 2 x 4);
    * ``status()['ib_answering']`` and the pulse went on giving an answer that was not the
      current connection's.

The rules (the numbers are the unit's):

    1. the count starts at zero on every new IB connection, and ``link_state()`` answers
       ``answering: None`` until that connection's first probe completes;
    2. no probe is started on a socket that reports disconnected; a result whose IB object is
       no longer the current one, or whose socket reports disconnected when it arrives, is
       neither counted nor logged;
    3. a connection is closed for silence after ``link_reconnect_probes()`` unanswered probes
       in a row made on it (five times that under a standing 1100);
    4. the ERROR after two unanswered requests and the WARNING when IB answers again are said
       only for probes made on a connected socket;
    5. ``link_state()`` answers ``answering: None`` while the socket is not connected.

The end-to-end pins on the real reconnect loop are in tests/test_reconnect_loop_retry.py
(``..._only_after_four_unanswered_requests_of_its_own``, ``..._does_not_raise_the_dead_link_alarm``);
what an exit meets beside all this is tests/test_exits_beside_the_silent_link_count.py. Here the
Trader's three methods are driven directly, on connections that are plain objects.
"""
from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from trader.trading.trading_runtime import Trader

SILENT = 'TimeoutError: '
UNKNOWN = {'answering': None, 'silent_s': 0.0, 'error': ''}


def _connection(connected=True):
    ib = SimpleNamespace(connected=connected)
    ib.isConnected = lambda: ib.connected
    return ib


def _trader(connected=True):
    trader = object.__new__(Trader)
    trader.client = SimpleNamespace(ib=_connection(connected))
    trader.data = object()
    trader._ib_upstream_connected = True
    trader._ib_upstream_error = ''
    trader.reconnects = []
    trader._schedule_reconnect = lambda: trader.reconnects.append(trader.client.ib)
    return trader


def _replace_the_connection(trader, connected=True):
    """What every reconnect does: the old IB object is closed and a new one takes its place."""
    old = trader.client.ib
    old.connected = False
    trader.client.ib = _connection(connected)
    return old


def _alarms(caplog):
    return [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]


# ---------------------------------------------------------------------------------------- rule 1

def test_a_new_connection_starts_from_nothing_whatever_the_old_one_had_counted(caplog):
    """Three unanswered requests on the old connection, and the socket replaced between two
    pulses - no pulse ever saw it down. One unanswered request on the new connection is ONE."""
    trader = _trader()
    caplog.set_level(logging.INFO)
    trader._record_link_probe(True, now=100.0)
    for at in (130.0, 160.0, 190.0):
        trader._record_link_probe(False, SILENT, now=at)
    assert trader._link_state.failures == 3
    _replace_the_connection(trader)
    caplog.clear()
    trader._record_link_probe(False, SILENT, now=220.0)
    assert trader._link_state.failures == 1 and trader.reconnects == []
    assert _alarms(caplog) == []                                          # one miss is not an alarm
    trader._record_link_probe(False, SILENT, now=250.0)
    assert len(_alarms(caplog)) == 1 and 'for 30s' in _alarms(caplog)[0]  # silent since 220, not since 130


def test_until_the_new_connection_has_been_asked_the_answer_is_unknown():
    trader = _trader()
    trader._record_link_probe(True, now=100.0)
    assert trader.link_state()['answering'] is True
    _replace_the_connection(trader)
    assert trader.link_state() == UNKNOWN                # not the old connection's True
    trader._record_link_probe(True, now=130.0)
    assert trader.link_state()['answering'] is True


def test_an_old_connections_silence_is_not_the_new_ones_either():
    trader = _trader()
    trader._record_link_probe(False, SILENT, now=100.0)
    assert trader.link_state()['answering'] is False
    _replace_the_connection(trader)
    assert trader.link_state() == UNKNOWN


# ---------------------------------------------------------------------------------------- rule 2

@pytest.mark.asyncio
async def test_no_live_request_is_started_on_a_socket_that_reports_disconnected():
    trader = _trader(connected=False)
    asked = []

    async def ping_ib():
        asked.append(1)
        return {'ok': False, 'error': 'ConnectionError: Not connected'}

    trader.ping_ib = ping_ib
    for _ in range(3):
        trader._probe_link()
        await asyncio.sleep(0)
    assert asked == [] and getattr(trader, '_link_probe_task', None) is None
    assert getattr(trader, '_link_state', None) is None


def test_a_pulse_on_a_trader_with_no_connection_object_does_not_raise():
    """The pulse calls the probe outside its own try, and an exception that escapes a pulse
    ends the pulse for good."""
    trader = object.__new__(Trader)
    trader._probe_link()
    trader.client = SimpleNamespace(ib=SimpleNamespace())                 # no isConnected at all
    trader._probe_link()


@pytest.mark.asyncio
async def test_the_answer_to_a_request_made_on_a_connection_since_replaced_is_dropped(caplog):
    """The request was out when the socket dropped; its failure arrives when the NEW connection
    is the current one, connected. It says nothing about the new one."""
    trader = _trader()
    caplog.set_level(logging.INFO)
    release = asyncio.Event()

    async def ping_ib():
        await release.wait()
        return {'ok': False, 'error': 'ConnectionError: Socket disconnect'}

    trader.ping_ib = ping_ib
    trader._probe_link()
    await asyncio.sleep(0)
    _replace_the_connection(trader)
    release.set()
    await trader._link_probe_task
    assert getattr(trader, '_link_state', None) is None and trader.link_state() == UNKNOWN
    assert _alarms(caplog) == [] and trader.reconnects == []


@pytest.mark.parametrize('old_still_reports_connected', [False, True])
@pytest.mark.parametrize('ok', [False, True])
def test_a_result_for_another_ib_object_is_neither_counted_nor_logged(caplog, ok, old_still_reports_connected):
    """Whatever the replaced object says of its own socket: it is not the connection."""
    trader = _trader()
    caplog.set_level(logging.INFO)
    for at in (100.0, 130.0, 160.0):
        trader._record_link_probe(False, SILENT, now=at)                  # the ERROR has been said (at two)
    old = _replace_the_connection(trader)
    old.connected = old_still_reports_connected
    trader._record_link_probe(True, now=190.0)                            # the new connection answers
    kept = trader._link_state
    caplog.clear()
    for at in (200.0, 201.0, 202.0, 203.0):
        trader._record_link_probe(ok, '' if ok else SILENT, now=at, ib=old)
    assert trader._link_state is kept and trader.link_state()['answering'] is True
    assert _alarms(caplog) == [] and trader.reconnects == []


@pytest.mark.parametrize('ok', [False, True])
def test_a_result_that_arrives_when_the_socket_reports_disconnected_is_neither_counted_nor_logged(caplog, ok):
    """Same IB object, socket gone: the request failed because the socket closed under it."""
    trader = _trader()
    caplog.set_level(logging.INFO)
    for at in (100.0, 130.0, 160.0):
        trader._record_link_probe(False, SILENT, now=at)
    kept = trader._link_state
    trader.client.ib.connected = False
    caplog.clear()
    for at in (190.0, 220.0, 250.0, 280.0, 310.0):
        trader._record_link_probe(ok, '' if ok else 'ConnectionError: Not connected', now=at)
    assert trader._link_state is kept and kept.failures == 3
    assert _alarms(caplog) == [] and trader.reconnects == []


# ---------------------------------------------------------------------------------------- rule 3

def test_a_fresh_connection_that_is_itself_silent_is_closed_at_its_own_fourth_unanswered_request(caplog):
    """The other direction of the change: seven failures 'carried' from an outage closed a
    half-open fresh socket at its first miss. It now takes four of its own - no fewer, no more."""
    trader = _trader()
    caplog.set_level(logging.INFO)
    trader._record_link_probe(True, now=100.0)
    trader.client.ib.connected = False
    for at in range(7):                                                   # seven pulses while it is down
        trader._record_link_probe(False, 'ConnectionError: Not connected', now=130.0 + 30.0 * at)
    _replace_the_connection(trader)
    fresh = trader.client.ib
    for at in (400.0, 430.0, 460.0):
        trader._record_link_probe(False, SILENT, now=at)
    assert trader.reconnects == []
    trader._record_link_probe(False, SILENT, now=490.0)
    assert trader.reconnects == [fresh]
    said = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR][-1]
    assert said.startswith('IB silent for 90s (4 unanswered requests) on a socket that reports connected: ')


def test_under_a_standing_1100_a_fresh_connection_is_given_twenty_of_its_own():
    trader = _trader()
    trader._ib_upstream_connected = False
    trader._ib_upstream_error = 'Connectivity between IB and Trader Workstation has been lost.'
    for at in range(19):
        trader._record_link_probe(False, SILENT, now=100.0 + 30.0 * at)   # nineteen on the old connection
    _replace_the_connection(trader)
    for at in range(19):
        trader._record_link_probe(False, SILENT, now=1000.0 + 30.0 * at)
    assert trader.reconnects == []
    trader._record_link_probe(False, SILENT, now=1000.0 + 30.0 * 19)
    assert trader.reconnects == [trader.client.ib]


# ---------------------------------------------------------------------------------------- rule 4

def test_an_outage_says_nothing_about_a_dead_link_and_its_end_is_not_a_recovery(caplog):
    """An answered request, the socket down for seven pulses, a new connection that answers:
    no ERROR "has not answered a live request", no WARNING "answering again"."""
    trader = _trader()
    caplog.set_level(logging.INFO)
    trader._record_link_probe(True, now=100.0)
    trader.client.ib.connected = False
    for at in range(7):
        trader._record_link_probe(False, 'ConnectionError: Not connected', now=130.0 + 30.0 * at)
    _replace_the_connection(trader)
    trader._record_link_probe(True, now=400.0)
    assert _alarms(caplog) == []
    assert trader.link_state()['answering'] is True


# ---------------------------------------------------------------------------------------- rule 5

def test_while_the_socket_is_down_the_answer_is_unknown_in_status_and_in_the_pulse(caplog):
    trader = _trader()
    caplog.set_level(logging.INFO)
    trader._record_link_probe(True, now=100.0)
    assert trader.status()['ib_answering'] is True
    trader.client.ib.connected = False
    trader._status_cache_ts = 0.0
    status = trader.status()
    assert status['ib_connected'] is False
    assert status['ib_answering'] is None, 'the old connection\'s True beside ib_connected=False'
    assert 'ib_silent_s' not in status and 'ib_answering_error' not in status
    assert trader.link_state() == UNKNOWN
    caplog.clear()
    trader._log_pulse()
    assert 'pulse ib_connected=False' in caplog.text and 'ib_answering=None' in caplog.text


def test_a_silent_connections_answer_is_not_kept_through_the_outage_that_follows_it():
    trader = _trader()
    for at in (100.0, 130.0, 160.0):
        trader._record_link_probe(False, SILENT, now=at)
    trader.client.ib.connected = False
    trader._status_cache_ts = 0.0
    status = trader.status()
    assert status['ib_answering'] is None and 'ib_silent_s' not in status


def test_the_repl_link_warning_reads_an_unknown_answer_as_no_warning_about_silence():
    """``mmr_cli.ib_link_warning`` counts only the boolean False: None beside a socket that is
    down is the socket's warning, not a silent link's."""
    from trader import mmr_cli
    trader = _trader()
    for at in (100.0, 130.0, 160.0):
        trader._record_link_probe(False, SILENT, now=at)
    assert mmr_cli.ib_link_warning(trader.status())[1] == 'IB SILENT'
    trader.client.ib.connected = False
    trader._status_cache_ts = 0.0
    assert mmr_cli.ib_link_warning(trader.status())[1] == 'IB DOWN'
    _replace_the_connection(trader)
    trader._status_cache_ts = 0.0
    assert mmr_cli.ib_link_warning(trader.status()) is None              # connected, not asked yet


# ------------------------------------------------------------------- over every sequence of pulses

ANSWERED, MISSED, SOCKET_DOWN, RECONNECTED = 'answered', 'missed', 'socket down', 'reconnected'


@settings(max_examples=300, deadline=None)
@given(st.lists(st.sampled_from([ANSWERED, MISSED, MISSED, SOCKET_DOWN, RECONNECTED]), max_size=40),
       st.sampled_from([4, 20]))
def test_a_socket_is_closed_exactly_when_its_own_last_four_or_twenty_requests_went_unanswered(pulses, patience):
    """One step per pulse: the request is answered, or not, or the socket has dropped (the
    pulse fires on a socket that is down), or a new connection has been made. The model is the
    owner's sentence: a count per connection, of requests made on it while it was connected."""
    trader = _trader()
    if patience == 20:
        trader._ib_upstream_connected = False
        trader._ib_upstream_error = '1100'
    records = []

    class Keep(logging.Handler):
        def emit(self, record):
            records.append(record)

    handler = Keep(level=logging.WARNING)
    logging.getLogger().addHandler(handler)
    try:
        in_a_row, clock = 0, 0.0
        for pulse in pulses:
            clock += 30.0
            ib = trader.client.ib
            closed_before, said_before = len(trader.reconnects), len(records)
            if pulse == SOCKET_DOWN:
                ib.connected = False
            elif pulse == RECONNECTED:
                _replace_the_connection(trader)
                in_a_row = 0
                assert trader.link_state() == UNKNOWN
                continue
            if not ib.connected:
                trader._record_link_probe(False, 'ConnectionError: Not connected', now=clock, ib=ib)
                assert len(trader.reconnects) == closed_before, 'closed for a request made while it was down'
                assert len(records) == said_before, records[-1].getMessage()
                assert trader.link_state() == UNKNOWN
                continue
            ok = pulse == ANSWERED
            trader._record_link_probe(ok, '' if ok else SILENT, now=clock, ib=ib)
            in_a_row = 0 if ok else in_a_row + 1
            due = in_a_row > 0 and in_a_row % patience == 0
            assert (len(trader.reconnects) == closed_before + 1) is due, (pulses, in_a_row)
            if due:
                assert trader.reconnects[-1] is ib
            assert trader.link_state()['answering'] is ok
            assert trader._link_state.failures == in_a_row
    finally:
        logging.getLogger().removeHandler(handler)
