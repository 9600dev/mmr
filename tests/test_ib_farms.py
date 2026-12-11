"""The data farms the gateway reports broken are tracked by name and shown.

Measured on the paper gateway 2026-12-09 with the gateway's internet cut for
five minutes and the API link left up: every farm was reported broken within a
minute, the gateway went on answering the liveness probe, and 1100 arrived
forty seconds AFTER the network came back. For those five minutes `status`
read connected, upstream connected, answering - and the farm messages, the
only signal there was, were kept in a dict nothing read.
"""

from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest

from trader.listeners.ibreactive import IBAIORxError
from trader.trading import ib_farms
from trader.trading.ib_farms import FarmStatus, farm_name
from trader.trading.trading_runtime import Trader

# What the gateway sent, in order, on 2026-12-09 (seconds after the cut).
CUT = [
    (37, 2105, 'HMDS data farm connection is broken:apachmds'),
    (44, 2103, 'Market data farm connection is broken:afarm'),
    (47, 2105, 'HMDS data farm connection is broken:ushmds'),
    (50, 2157, 'Sec-def data farm connection is broken:secdefil'),
    (59, 2103, 'Market data farm connection is broken:usfarm'),
]
BACK = [
    (330, 2158, 'Sec-def data farm connection is OK:secdefil'),
    (343, 2106, 'HMDS data farm connection is OK:apachmds'),
    (344, 2104, 'Market data farm connection is OK:afarm'),
    (349, 2106, 'HMDS data farm connection is OK:ushmds'),
    (367, 2104, 'Market data farm connection is OK:usfarm'),
]


def _replay(farms, events):
    for at, code, message in events:
        assert farms.note(code, message, float(at)) is True


class TestFarmName:
    @pytest.mark.parametrize(('message', 'name'), [
        ('Market data farm connection is broken:usfarm', 'usfarm'),
        ('HMDS data farm connection is OK:apachmds', 'apachmds'),
        ('Sec-def data farm connection is broken: secdefil ', 'secdefil'),
        ('a: b: cashfarm', 'cashfarm'),
        ('Market data farm connection is broken', ''),
        ('', ''),
        (None, ''),
    ])
    def test_it_is_what_follows_the_last_colon(self, message, name):
        assert farm_name(message) == name

    # IB's "inactive" messages as the gateway sends them (38 in three weeks of
    # logs): no colon, the farm after "upon demand.", and a name that can hold
    # a period itself.
    @pytest.mark.parametrize(('message', 'name'), [
        ('HMDS data farm connection is inactive but should be available upon demand.ushmds', 'ushmds'),
        ('Market data farm connection is inactive but should be available upon demand.cashfarm', 'cashfarm'),
        ('Market data farm connection is inactive but should be available upon demand.cafarm', 'cafarm'),
        ('Market data farm connection is inactive but should be available upon demand.usfarm.nj', 'usfarm.nj'),
        ('HMDS data farm connection is inactive but should be available upon demand. ushmds ', 'ushmds'),
        ('HMDS data farm connection is inactive but should be available upon demand.', ''),
        ('HMDS data farm connection is inactive but should be available upon demand', ''),
    ])
    def test_an_inactive_message_names_its_farm_after_upon_demand(self, message, name):
        assert farm_name(message) == name

    def test_a_colon_still_wins_over_upon_demand(self):
        # the invented form older tests use, and what ib_async would deliver
        # if IB ever appended the farm the way it does for the other codes
        assert farm_name('Market data farm connection is inactive but should be available '
                         'upon demand.usfarm:afarm') == 'afarm'


class TestFarmStatus:
    def test_nothing_reported_nothing_down(self):
        farms = FarmStatus()
        assert farms.down() == [] and farms.every_class_down_for(100.0) is None
        assert farms.alert(100.0) is None

    def test_broken_farms_are_listed_by_name(self):
        farms = FarmStatus()
        _replay(farms, CUT)
        assert farms.down() == ['afarm', 'apachmds', 'secdefil', 'usfarm', 'ushmds']

    def test_a_farm_that_comes_back_leaves_the_others_broken(self):
        farms = FarmStatus()
        _replay(farms, CUT)
        farms.note(2104, 'Market data farm connection is OK:afarm', 70.0)
        assert farms.down() == ['apachmds', 'secdefil', 'usfarm', 'ushmds']
        # usfarm is still broken, so the market-data class still is
        assert farms.every_class_down_for(120.0) is not None

    def test_one_farm_restored_does_not_clear_another_of_its_class(self):
        # the old dict was keyed by CODE: `afarm OK` cleared a broken usfarm
        farms = FarmStatus()
        farms.note(2103, 'Market data farm connection is broken:usfarm', 1.0)
        farms.note(2103, 'Market data farm connection is broken:afarm', 2.0)
        farms.note(2104, 'Market data farm connection is OK:afarm', 3.0)
        assert farms.down() == ['usfarm']

    @pytest.mark.parametrize(('code', 'message'), [
        (2104, 'Market data farm connection is OK:usfarm'),
        (2108, 'Market data farm connection is inactive but should be available upon demand.usfarm:usfarm'),
    ])
    def test_ok_and_inactive_both_end_a_broken_spell(self, code, message):
        farms = FarmStatus()
        farms.note(2103, 'Market data farm connection is broken:usfarm', 1.0)
        assert farms.note(code, message, 2.0) is True
        assert farms.down() == []

    @pytest.mark.parametrize(('code', 'message', 'left'), [
        (2107, 'HMDS data farm connection is inactive but should be available upon demand.ushmds',
         ['afarm', 'apachmds', 'secdefil', 'usfarm']),
        (2108, 'Market data farm connection is inactive but should be available upon demand.usfarm',
         ['afarm', 'apachmds', 'secdefil', 'ushmds']),
        # a farm that is not listed broken: nothing changes
        (2108, 'Market data farm connection is inactive but should be available upon demand.cashfarm',
         ['afarm', 'apachmds', 'secdefil', 'usfarm', 'ushmds']),
        (2108, 'Market data farm connection is inactive but should be available upon demand.usfarm.nj',
         ['afarm', 'apachmds', 'secdefil', 'usfarm', 'ushmds']),
    ])
    def test_a_real_inactive_message_ends_only_the_farm_it_names(self, code, message, left):
        """Read as naming no farm, it spoke for its whole class: with all five
        farms broken one real 2108 for cashfarm left no market-data farm
        listed, and "every class broken" stopped being true."""
        farms = FarmStatus()
        _replay(farms, CUT)
        assert farms.note(code, message, 70.0) is True
        assert farms.down() == left
        assert farms.every_class_down_for(120.0) is not None

    def test_connecting_is_not_connected(self):
        # what a farm says between broken and OK, after every 1100
        farms = FarmStatus()
        farms.note(2103, 'Market data farm connection is broken:usfarm', 1.0)
        assert farms.note(2119, 'Market data farm is connecting:usfarm', 2.0) is False
        assert farms.down() == ['usfarm']

    def test_the_sequence_the_gateway_sent_after_1100_ends_with_nothing_broken(self):
        # 2026-12-09 01:59:11 .. 01:59:20, in order
        farms = FarmStatus()
        _replay(farms, CUT)
        after_1100 = [
            (2103, 'Market data farm connection is broken:afarm'),
            (2103, 'Market data farm connection is broken:usfarm'),
            (2157, 'Sec-def data farm connection is broken:secdefil'),
            (2105, 'HMDS data farm connection is broken:apachmds'),
            (2105, 'HMDS data farm connection is broken:ushmds'),
            (2119, 'Market data farm is connecting:afarm'),
            (2119, 'Market data farm is connecting:usfarm'),
            (2106, 'HMDS data farm connection is OK:ushmds'),
            (2158, 'Sec-def data farm connection is OK:secdefil'),
            (2104, 'Market data farm connection is OK:usfarm'),
            (2106, 'HMDS data farm connection is OK:apachmds'),
            (2104, 'Market data farm connection is OK:afarm'),
        ]
        for step, (code, message) in enumerate(after_1100):
            farms.note(code, message, 400.0 + step)
        assert farms.down() == []
        assert farms.every_class_down_for(500.0) is None

    def test_each_class_is_ended_by_its_own_codes(self):
        farms = FarmStatus()
        _replay(farms, CUT)
        farms.note(2106, 'HMDS data farm connection is OK:usfarm', 70.0)       # wrong class for that name
        farms.note(2158, 'Sec-def data farm connection is OK:ushmds', 70.0)
        assert farms.down() == ['afarm', 'apachmds', 'secdefil', 'usfarm', 'ushmds']
        farms.note(2107, 'HMDS data farm connection is inactive:ushmds', 71.0)
        farms.note(2158, 'Sec-def data farm connection is OK:secdefil', 71.0)
        assert farms.down() == ['afarm', 'apachmds', 'usfarm']

    def test_a_message_that_names_no_farm_speaks_for_its_class(self):
        farms = FarmStatus()
        _replay(farms, CUT)
        farms.note(2104, 'Market data farm connection is OK', 70.0)
        assert farms.down() == ['apachmds', 'secdefil', 'ushmds']

    def test_an_unnamed_broken_farm_is_shown_by_its_code(self):
        farms = FarmStatus()
        farms.note(2157, 'Sec-def data farm connection is broken', 1.0)
        assert farms.down() == ['code 2157']

    @pytest.mark.parametrize('code', [1100, 1102, 10197, 2109, 200, 0])
    def test_other_codes_are_not_farm_messages(self, code):
        farms = FarmStatus()
        assert farms.note(code, 'something:else', 1.0) is False
        assert farms.down() == []

    def test_by_code_is_one_message_for_each_broken_class(self):
        farms = FarmStatus()
        _replay(farms, CUT)
        assert farms.by_code() == {
            2105: 'HMDS data farm connection is broken:apachmds',          # the first of its class to break
            2103: 'Market data farm connection is broken:afarm',
            2157: 'Sec-def data farm connection is broken:secdefil'}
        farms.note(2106, 'HMDS data farm connection is OK:apachmds', 70.0)
        assert farms.by_code()[2105] == 'HMDS data farm connection is broken:ushmds'
        farms.note(2106, 'HMDS data farm connection is OK:ushmds', 71.0)
        assert 2105 not in farms.by_code()

    def test_a_repeat_does_not_restart_the_clock(self):
        farms = FarmStatus()
        _replay(farms, CUT)
        farms.note(2103, 'Market data farm connection is broken:usfarm', 200.0)
        assert farms.every_class_down_for(259.0) == pytest.approx(259.0 - 50.0)

    def test_every_class_down_counts_from_the_moment_the_last_class_went(self):
        farms = FarmStatus()
        _replay(farms, CUT[:3])                            # market data and history: no sec-def yet
        assert farms.every_class_down_for(49.0) is None
        _replay(farms, CUT[3:])
        # history broke at 37, market data at 44, sec-def at 50: all three from 50
        assert farms.every_class_down_for(50.0) == 0.0
        assert farms.every_class_down_for(110.0) == 60.0

    def test_a_new_connection_starts_clean(self):
        farms = FarmStatus()
        _replay(farms, CUT)
        assert farms.alert(200.0) == 'lost'
        farms.reset()
        assert farms.down() == [] and farms.alert(201.0) is None

    def test_the_alert_is_said_once_after_a_minute_and_once_when_it_ends(self):
        farms = FarmStatus()
        _replay(farms, CUT)
        assert farms.alert(50.0 + ib_farms.ALL_CLASSES_DOWN_ALERT_S - 1) is None
        assert farms.alert(50.0 + ib_farms.ALL_CLASSES_DOWN_ALERT_S) == 'lost'
        assert farms.alert(200.0) is None                  # said once
        _replay(farms, BACK[:1])                           # sec-def is back: not every class any more
        assert farms.alert(331.0) == 'back'
        assert farms.alert(332.0) is None
        assert farms.down() == ['afarm', 'apachmds', 'usfarm', 'ushmds']

    def test_one_class_flapping_is_never_an_alert(self):
        farms = FarmStatus()
        for second in range(0, 600, 10):
            farms.note(2105, 'HMDS data farm connection is broken:apachmds', float(second))
            assert farms.alert(float(second) + 5) is None
            farms.note(2106, 'HMDS data farm connection is OK:apachmds', float(second) + 6)

    def test_a_second_spell_is_said_again(self):
        farms = FarmStatus()
        _replay(farms, CUT)
        assert farms.alert(200.0) == 'lost'
        _replay(farms, BACK)
        assert farms.alert(400.0) == 'back'
        _replay(farms, [(at + 1000, code, message) for at, code, message in CUT])
        assert farms.alert(1050.0 + 61) == 'lost'


def _trader():
    trader = object.__new__(Trader)
    trader.client = SimpleNamespace(ib=SimpleNamespace(isConnected=lambda: True))
    trader._ib_upstream_connected = True
    trader._ib_upstream_error = ''
    trader._ib_upstream_ib = trader.client.ib
    trader.data = object()
    return trader


def _error(code, message):
    return IBAIORxError(-1, code, message, None)


class TestTheTraderShowsThem:
    def test_farm_messages_do_not_touch_the_upstream_flag(self):
        trader = _trader()
        for _, code, message in CUT:
            trader._on_ib_error(_error(code, message))
        assert trader._ib_upstream_connected is True
        assert trader._farms().down() == ['afarm', 'apachmds', 'secdefil', 'usfarm', 'ushmds']

    def test_status_lists_the_broken_farms(self, monkeypatch):
        trader = _trader()
        monkeypatch.setattr(Trader, 'link_state', lambda self: {'answering': True, 'silent_s': 0.0, 'error': ''})
        monkeypatch.setattr(Trader, '_unsettled_reservation_count', lambda self: None)
        assert trader.status()['ib_farms_down'] == []
        trader._status_cache_ts = 0.0
        for _, code, message in CUT[:2]:
            trader._on_ib_error(_error(code, message))
        status = trader.status()
        assert status['ib_farms_down'] == ['afarm', 'apachmds']
        assert status['ib_upstream_connected'] is True

    def test_a_restored_farm_leaves_the_list(self):
        trader = _trader()
        trader._on_ib_error(_error(2103, 'Market data farm connection is broken:usfarm'))
        trader._on_farm_ok(2104, 'Market data farm connection is OK:usfarm')
        assert trader._farms().down() == []

    def test_the_ok_messages_come_from_the_listener_not_the_error_stream(self):
        """Found live, minutes after the first deploy: the gateway said OK for
        every farm and the list still read broken. IBAIORx logs the OK codes
        and does not put them on error_subject - so the code that paired 2104
        with 2103 had never once run."""
        from reactivex.subject import Subject
        from trader.listeners.ibreactive import IBAIORx

        rx = IBAIORx('127.0.0.1', 1, 1)
        seen = []
        rx.error_subject.subscribe(on_next=seen.append)
        trader = _trader()
        trader.client = rx
        trader._watch_ib_status()
        trader._watch_ib_status()                         # a second connect() registers nothing twice
        assert rx.farm_ok_listeners == [trader._on_farm_ok]

        import asyncio
        handle = rx._IBAIORx__handle_error
        asyncio.run(handle(-1, 2103, 'Market data farm connection is broken:usfarm', None))
        asyncio.run(handle(-1, 2105, 'HMDS data farm connection is broken:ushmds', None))
        assert trader._farms().down() == ['usfarm', 'ushmds']
        asyncio.run(handle(-1, 2104, 'Market data farm connection is OK:usfarm', None))
        asyncio.run(handle(-1, 2107, 'HMDS data farm connection is inactive but should be available upon demand.ushmds:ushmds', None))
        assert trader._farms().down() == []
        # the OK codes are still not errors to anybody else
        assert [error.errorCode for error in seen] == [2103, 2105]

    def test_a_listener_that_raises_does_not_stop_the_others_or_the_handler(self, caplog):
        from trader.listeners.ibreactive import IBAIORx
        import asyncio

        rx = IBAIORx('127.0.0.1', 1, 1)
        heard = []

        def broken(code, message):
            raise RuntimeError('listener bug')

        rx.farm_ok_listeners.extend([broken, lambda code, message: heard.append((code, message))])
        with caplog.at_level(logging.WARNING):
            asyncio.run(rx._IBAIORx__handle_error(-1, 2158, 'Sec-def data farm connection is OK:secdefil', None))
        assert heard == [(2158, 'Sec-def data farm connection is OK:secdefil')]
        assert 'farm status listener failed on 2158: listener bug' in caplog.text

    def test_a_wrapper_built_without_init_has_no_listeners_and_does_not_fail(self):
        from trader.listeners.ibreactive import IBAIORx
        import asyncio
        rx = object.__new__(IBAIORx)
        asyncio.run(rx._IBAIORx__handle_error(-1, 2104, 'Market data farm connection is OK:usfarm', None))

    def test_every_class_broken_for_a_minute_is_one_error(self, caplog):
        trader = _trader()
        for at, code, message in CUT:
            trader._farms().note(code, message, float(at))
        with caplog.at_level(logging.INFO):
            trader._say_farm_outage(now=100.0)             # 50 s in: not yet
            assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
            trader._say_farm_outage(now=111.0)
            trader._say_farm_outage(now=141.0)             # the next pulses say nothing more
            trader._say_farm_outage(now=171.0)
        errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
        assert errors == [
            'every class of IB data farm (market data, historical data, security definitions) has been '
            'reported broken for 61s: afarm, apachmds, secdefil, usfarm, ushmds. The gateway has probably '
            "lost its connection to IBKR. It still answers the liveness probe, and IB's own word for the "
            'loss (1100) can come a minute after the farms or only when the network returns - until then '
            'every status flag reads healthy.']

    def test_the_end_of_it_is_one_warning_naming_what_is_still_broken(self, caplog):
        trader = _trader()
        for at, code, message in CUT:
            trader._farms().note(code, message, float(at))
        trader._say_farm_outage(now=200.0)
        trader._farms().note(2158, 'Sec-def data farm connection is OK:secdefil', 330.0)
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            trader._say_farm_outage(now=331.0)
            trader._say_farm_outage(now=361.0)
        assert [r.getMessage() for r in caplog.records] == [
            'IB data farms are no longer all reported broken (still broken: afarm, apachmds, usfarm, ushmds)']

    def test_when_every_farm_is_back_it_says_only_that(self, caplog):
        trader = _trader()
        for at, code, message in CUT:
            trader._farms().note(code, message, float(at))
        trader._say_farm_outage(now=200.0)
        for at, code, message in BACK:
            trader._farms().note(code, message, float(at))
        caplog.clear()
        with caplog.at_level(logging.WARNING):
            trader._say_farm_outage(now=400.0)
        assert [r.getMessage() for r in caplog.records] == ['IB data farms are no longer all reported broken']

    def test_a_trader_built_without_init_still_has_a_tracker(self):
        trader = object.__new__(Trader)
        assert trader._farms().down() == []
        assert trader._farms() is trader._farms()


def _ib(connected=True):
    ib = SimpleNamespace(connected=connected)
    ib.isConnected = lambda: ib.connected
    return ib


def _connected_trader():
    """A Trader whose ``connected_event`` stops after the connection-status
    part (the subscription rebuild is coalesced away, as the reconnect tests
    do it)."""
    trader = _trader()
    trader.client = SimpleNamespace(ib=_ib())
    trader._ib_upstream_ib = trader.client.ib
    trader._in_connected_event = True
    return trader


class TestAFarmReportBelongsToTheConnectionThatMadeIt:
    """A gateway states its farms during the handshake - before
    ``connectedEvent`` - on every connection in three weeks of logs.
    ``connected_event`` used to reset the tracker after that, so a trader
    that reconnected to a gateway with broken farms showed none; and when the
    handshake carried a 1100 it skipped the reset, so the PREVIOUS
    connection's entries stayed, with their old times."""

    def test_a_connection_s_handshake_report_is_kept_and_an_older_one_s_is_dropped(self):
        import asyncio
        trader = _connected_trader()
        trader._on_ib_error(_error(2103, 'Market data farm connection is broken:usfarm'))    # the OLD connection's
        assert trader._farms().down() == ['usfarm']
        trader.client.ib = _ib()                                    # reconnect: a new IB object ...
        trader._on_ib_error(_error(2105, 'HMDS data farm connection is broken:ushmds'))      # ... states its farms
        assert trader._farms().down() == ['ushmds']                 # the old list went at its first message
        asyncio.run(trader.connected_event())
        assert trader._farms().down() == ['ushmds']                 # and connected_event keeps the new one

    def test_a_new_connection_that_said_nothing_is_reset_as_before(self):
        import asyncio
        trader = _connected_trader()
        for _, code, message in CUT:
            trader._on_ib_error(_error(code, message))
        assert len(trader._farms().down()) == 5
        trader.client.ib = _ib()
        asyncio.run(trader.connected_event())
        assert trader._farms().down() == []

    def test_old_entries_do_not_survive_a_reconnect_whose_handshake_carries_a_1100(self, monkeypatch):
        import asyncio
        from trader.trading import trading_runtime
        clock = [1000.0]
        monkeypatch.setattr(trading_runtime.time, 'monotonic', lambda: clock[0])
        trader = _connected_trader()
        for _, code, message in CUT:
            trader._on_ib_error(_error(code, message))               # every class broken since 1000
        clock[0] = 5000.0
        trader.client.ib = _ib()
        # connected_event skips its own reset when the new connection has
        # already said 1100: the old entries used to stay, 4000 s old.
        trader._on_ib_error(_error(1100, 'Connectivity between IBKR and Trader Workstation has been lost.'))
        assert trader._farms().down() == []
        trader._on_ib_error(_error(2103, 'Market data farm connection is broken:usfarm'))
        asyncio.run(trader.connected_event())
        assert trader._farms().down() == ['usfarm']
        assert trader._farms().every_class_down_for(5000.0) is None

    def test_a_farm_ok_from_the_new_connection_drops_the_old_list_too(self):
        trader = _connected_trader()
        for _, code, message in CUT:
            trader._on_ib_error(_error(code, message))
        trader.client.ib = _ib()
        trader._on_farm_ok(2104, 'Market data farm connection is OK:usfarm')
        assert trader._farms().down() == []

    def test_messages_from_one_connection_never_reset_its_own_list(self):
        import asyncio
        trader = _connected_trader()
        for _, code, message in CUT:
            trader._on_ib_error(_error(code, message))
        trader._on_ib_error(_error(200, 'No security definition has been found for the request'))
        trader._on_farm_ok(2106, 'HMDS data farm connection is OK:apachmds')
        asyncio.run(trader.connected_event())                         # the eventkit double-fire on one connection
        assert trader._farms().down() == ['afarm', 'secdefil', 'usfarm', 'ushmds']

    def test_a_disconnected_ib_object_is_not_taken_for_the_one_that_spoke(self):
        import asyncio
        trader = _connected_trader()
        trader._on_ib_error(_error(2103, 'Market data farm connection is broken:usfarm'))
        old = trader.client.ib
        trader.client.ib = _ib(connected=False)                       # a failed reconnection attempt
        asyncio.run(trader.connected_event())
        assert trader._ib_farms_ib is old                             # nothing was stamped for it
