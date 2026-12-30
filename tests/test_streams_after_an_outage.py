"""After an outage of IBKR the market data streams are asked for anew (2026-12-30).

The paper gateway lost IBKR at 06:47 for two minutes and said "restored - data maintained". Three hours later the nineteen
streams of trader_service told of new trades and of the bid and ask of 06:46: CAT at 585.31 to 586.70, traded at 574.75. The
gateway has one line for an instrument whoever reads it, so that a second connection was given no quote either; cancelled and
asked for again, in one breath, four of four had bid and ask within a second, and two that were left alone still had none."""
import asyncio
import logging
from types import SimpleNamespace

import pytest
from ib_async import Contract

from test_ib_farms import _error, _trader
from trader.common.orders_first import MANY
from trader.listeners.ibreactive import IBAIORx
from trader.trading import ib_farms
from trader.trading.ib_farms import StreamsOwed

LOST, BACK = 'Connectivity between IBKR and Trader Workstation has been lost.', 'Connectivity between IBKR and Trader Workstation has been restored - data maintained.'
OF_THAT_MORNING = [                                                 # seconds after 06:46:45
    (0.0, 2103, 'Market data farm connection is broken:usfuture'), (1.3, 2103, 'Market data farm connection is broken:afarm'),
    (15.6, 2103, 'Market data farm connection is broken:cashfarm'), (21.3, 2105, 'HMDS data farm connection is broken:cashhmds'),
    (38.3, 2103, 'Market data farm connection is broken:usfarm'), (38.3, 2105, 'HMDS data farm connection is broken:ushmds'),
    (38.3, 2157, 'Sec-def data farm connection is broken:secdefil'), (44.5, 1100, LOST),
    (44.6, 2108, 'Market data farm connection is inactive but should be available upon demand.usfuture'),
    (44.6, 2108, 'Market data farm connection is inactive but should be available upon demand.afarm'),
    (187.8, 2158, 'Sec-def data farm connection is OK:secdefil'), (188.3, 2119, 'Market data farm is connecting:usfarm'),
    (188.3, 2104, 'Market data farm connection is OK:usfarm'), (188.8, 2104, 'Market data farm connection is OK:usfuture'),
    (193.5, 1102, BACK), (223.7, 2105, 'HMDS data farm connection is broken:cashhmds'), (223.7, 2106, 'HMDS data farm connection is OK:cashhmds')]


def test_the_wait_begins_with_the_first_word_that_it_is_back_and_again_with_every_other():
    owed = StreamsOwed()
    assert [at for at, code, message in OF_THAT_MORNING if owed.note(code, message)] == [188.3, 188.8, 193.5]
    owed.asked()
    assert not owed.note(2104, 'Market data farm connection is OK:usfarm') and not owed.note(1102, BACK)              # nothing is owed any more


@pytest.mark.parametrize('said, owed', [
    ([(2103, 'x:usfarm'), (2104, 'x:usfarm')], True), ([(2103, 'x:usfarm'), (2104, 'x:afarm')], False), ([(2103, 'x:uscrypto'), (2108, 'x upon demand.uscrypto')], False),
    ([(2104, 'x:usfarm')], False), ([(1102, BACK)], False), ([(1100, LOST), (1102, BACK)], True), ([(1100, LOST), (2104, 'x:usfarm')], True),
    ([(2105, 'x:ushmds'), (2106, 'x:ushmds')], False), ([(2103, 'x:usfarm'), (2104, 'x:usfarm'), (2103, 'x:jfarm')], True),       # one that stays broken holds nothing up
    ([(1100, LOST), (1101, 'data lost')], False), ([(1100, LOST), (1101, 'data lost'), (2104, 'x:usfarm')], False), ([(10197, 'competing'), (2119, 'x:usfarm')], False)])
def test_what_is_an_outage_that_is_over(said, owed):
    watch = StreamsOwed()
    assert [watch.note(code, message) for code, message in said][-1] is owed


def _hears(trader, events, pace, after=0.0):
    """The trader is told what IB said, on a running loop, ``pace`` of a second for a second; what it did is returned with the time."""
    asked = []

    async def play():
        loop = asyncio.get_running_loop()
        began = loop.time()
        trader.client.renew_streams = lambda: asked.append((loop.time() - began) / pace) or 19
        for at, code, message in events:
            await asyncio.sleep(max(0.0, began + at * pace - loop.time()))
            (trader._on_farm_ok if code in (2104, 2106, 2107, 2158) else lambda c, m: trader._on_ib_error(_error(c, m)))(code, message)
        await asyncio.sleep((ib_farms.StreamsOwed.QUIET_S * 3 if not after else after))
    asyncio.run(play())
    return asked


@pytest.fixture
def quick(monkeypatch):
    monkeypatch.setattr(ib_farms.StreamsOwed, 'QUIET_S', 0.05)
    monkeypatch.setattr('trader.trading.trading_runtime.Trader._invalidate_account_pnl', lambda self: None)
    monkeypatch.setattr('trader.trading.trading_runtime.Trader._ensure_account_pnl_subscription', lambda self: None)
    monkeypatch.setattr('trader.trading.trading_runtime.Trader._publish_gateway_state', lambda self: None)
    return _trader()


def test_the_streams_are_asked_for_once_when_that_morning_is_over(quick, caplog):
    caplog.set_level(logging.INFO)
    asked = _hears(quick, OF_THAT_MORNING, 0.001)
    assert len(asked) == 1 and asked[0] >= 193.5
    assert 'asked IB anew for 19 market data streams' in caplog.text


def test_a_farm_alone_is_enough_and_a_quiet_day_asks_for_nothing(quick):
    assert len(_hears(quick, [(0, 2103, 'x:usfarm'), (5, 2104, 'x:usfarm')], 0.001)) == 1
    assert _hears(quick, [(0, 2104, 'x:usfarm'), (5, 2106, 'x:ushmds'), (6, 10197, 'competing')], 0.001) == []


def test_while_it_is_cut_nothing_is_asked_and_when_it_is_back_everything(quick):
    """The farm said OK, and the gateway is cut from IBKR once more before the wait is over."""
    cut = [(0, 2103, 'x:usfarm'), (5, 2104, 'x:usfarm'), (6, 1100, LOST)]
    assert _hears(quick, cut, 0.001) == []
    assert len(_hears(quick, [(0, 1102, BACK)], 0.001)) == 1


def test_a_connection_that_was_made_anew_has_streams_of_its_own(quick):
    async def play():
        quick.client.renew_streams = lambda: pytest.fail('asked')
        quick._on_ib_error(_error(2103, 'x:usfarm'))
        quick._on_farm_ok(2104, 'x:usfarm')
        quick.client.ib = SimpleNamespace(isConnected=lambda: True)
        await asyncio.sleep(0.15)
        quick._on_farm_ok(2104, 'x:usfarm')                         # what the old one owed is not owed by the new one
        await asyncio.sleep(0.15)
    asyncio.run(play())


def test_what_fails_there_is_said_and_costs_the_message_nothing(quick, caplog):
    async def play():
        def broken():
            raise ConnectionError('Not connected')
        quick.client.renew_streams = broken
        quick._on_ib_error(_error(1100, LOST))
        quick._on_ib_error(_error(1102, BACK))
        assert quick._ib_upstream_connected is True
        await asyncio.sleep(0.15)
    asyncio.run(play())
    assert 'could not be asked for anew after an outage' in caplog.text and 'Not connected' in caplog.text


def test_every_stream_is_cancelled_and_then_asked_for_behind_the_orders():
    """The cancel is what heals it: beside a request that lives IB is sent nothing."""
    from trader.common import orders_first
    rx = IBAIORx('tcp://127.0.0.1', 4002, ib_client_id=99)
    said = []
    rank = next(value for value in vars(orders_first).values() if type(value).__name__ == 'ContextVar')
    rx._streaming_contracts = {hash(each): each for each in (Contract(conId=1), Contract(conId=2))}
    rx._cancel_stream_quietly = lambda contract: said.append(('cancel', contract.conId, rank.get()))
    rx.ib.reqMktData = lambda **asked: said.append(('ask', asked['contract'].conId, rank.get()))
    rx._contracts_source.call_event_subscriber_sync = lambda fn, asend_result=False: fn()
    assert rx.renew_streams() == 2
    assert said == [('cancel', 1, MANY), ('ask', 1, MANY), ('cancel', 2, MANY), ('ask', 2, MANY)]
