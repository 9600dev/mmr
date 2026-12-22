"""Market data of a US stock is asked for through SMART.

The home listing's catalogue row names its listing exchange (``NYSE`` /
``NYSE``), and a stream or a history asked for with it holds that exchange's
trades and quotes alone. Measured on the paper stack on 2026-12-22 in session,
the same hour both ways: CAT 15,266 shares against 99,555, PLTR 133,115
against 750,237. The two US strategies watched a sixth of the market.
"""

import asyncio
import datetime as dt
from unittest.mock import MagicMock

import pytest
from hypothesis import given, strategies as st
from ib_async import BarData
from ib_async.contract import Contract

from reactivex.subject import Subject

from trader.common.ib_compat import is_inventory_listing_route, whole_market_route
from trader.listeners.ib_history_worker import IBHistoryWorker, WhatToShow
from trader.objects import BarSize
from trader.trading.trading_runtime import Trader

PLTR = dict(secType='STK', conId=444857009, symbol='PLTR', exchange='NASDAQ', primaryExchange='NASDAQ', currency='USD')
CAT = dict(secType='STK', conId=5437, symbol='CAT', exchange='NYSE', primaryExchange='NYSE', currency='USD')
BHP = dict(secType='STK', conId=4036812, symbol='BHP', exchange='ASX', primaryExchange='ASX', currency='AUD')
AS_IT_IS = [BHP, {**PLTR, 'exchange': 'SMART'}, {**CAT, 'exchange': 'ARCA'},
            dict(secType='CASH', conId=12087792, symbol='EUR', exchange='IDEALPRO', currency='USD'),
            dict(secType='FUT', conId=1, symbol='ES', exchange='CME', currency='USD')]


@pytest.mark.parametrize('row', [PLTR, CAT, {**PLTR, 'primaryExchange': ''}])
def test_a_listing_exchange_row_is_routed_and_the_callers_contract_is_left_alone(row):
    given_ = Contract(**row)
    routed = whole_market_route(given_)
    assert (routed.exchange, routed.primaryExchange) == ('SMART', row['exchange'])
    assert (routed.conId, routed.symbol, routed.currency) == (row['conId'], row['symbol'], row['currency'])
    assert (given_.exchange, given_.primaryExchange) == (row['exchange'], row['primaryExchange'])


@pytest.mark.parametrize('row', AS_IT_IS)
def test_any_other_contract_is_the_same_object(row):
    contract = Contract(**row)
    assert whole_market_route(contract) is contract


@given(st.sampled_from(['STK', 'OPT', 'FUT', 'CASH', '']),
       st.sampled_from(['', 'SMART', 'NYSE', 'nasdaq ', 'ARCA', 'ASX', 'SEHK', 'CME']),
       st.sampled_from(['', 'NYSE', 'NASDAQ', 'ARCA', 'ASX']))
def test_routing_twice_is_routing_once_and_never_changes_the_instrument(sec_type, exchange, primary):
    contract = Contract(secType=sec_type, conId=7, symbol='X', exchange=exchange, primaryExchange=primary)
    routed = whole_market_route(contract)
    assert whole_market_route(routed) is routed and not is_inventory_listing_route(routed)
    assert (routed.conId, routed.secType, routed.symbol) == (7, sec_type, 'X')


def _trader():
    trader = Trader.__new__(Trader)
    trader.client = MagicMock(contracts_subject=Subject())
    trader.zmq_pubsub_server = MagicMock()
    trader.zmq_pubsub_contracts, trader.zmq_pubsub_contract_filters = {}, {}
    trader.zmq_pubsub_published_contracts = {}
    trader.zmq_pubsub_contract_subscription = MagicMock()
    return trader


@pytest.mark.parametrize('row, exchange', [(PLTR, 'SMART'), (CAT, 'SMART'), (BHP, 'ASX')])
def test_the_stream_is_asked_for_there_and_so_is_its_replay_after_a_reconnect(row, exchange):
    trader = _trader()
    trader.publish_contract(Contract(**row), delayed=False)
    asked = trader.client.subscribe_contract_direct.call_args.args[0]
    replayed, delayed = trader.zmq_pubsub_published_contracts[row['conId']]
    assert (asked.exchange, asked.conId) == (exchange, row['conId'])
    assert replayed.exchange == exchange and delayed is False


@pytest.mark.parametrize('row, exchange', [(PLTR, 'SMART'), (CAT, 'SMART'), ({**CAT, 'exchange': ''}, 'SMART'), (BHP, 'ASX')])
def test_the_history_is_asked_for_there(row, exchange):
    first = dt.datetime(2026, 10, 5, 14, 0, tzinfo=dt.timezone.utc)
    asked = []

    class Broker:
        errorEvent = MagicMock(__contains__=lambda self, handler: True)

        def isConnected(self):
            return True

        async def reqHistoricalDataAsync(self, contract, **kw):
            asked.append(contract.exchange)
            return [BarData(date=first + dt.timedelta(minutes=i), open=10., high=10., low=10., close=10., volume=5.,
                            average=10., barCount=1) for i in range(5)] if len(asked) == 1 else []

    worker = IBHistoryWorker('127.0.0.1', 0, 0)
    setattr(worker, 'ib_client', Broker())
    worker.connected = True
    contract = Contract(**row)
    frame = asyncio.run(worker.get_contract_history(
        contract, WhatToShow.TRADES, BarSize.Mins1, first, first + dt.timedelta(minutes=4), filter_between_dates=False))
    assert set(asked) == {exchange} and frame.close.notna().sum() == 5
