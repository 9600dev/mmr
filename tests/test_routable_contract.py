"""Server-side emergency reductions must place an order-routable contract (review 2026-09-11).

IB reports a held contract in shapes that are not how an order should be
routed, measured against Gateway 10.53 on 2026-12-08:

* ``exchange=''``, listing in ``primaryExchange`` — a portfolio contract under
  ib_async 2. IB rejects ``placeOrder`` on it with error 321.
  ``emergency_close_position`` once placed the raw record and the executor
  retried the same failing shape forever while the position sat unprotected.
* listing exchange in ``exchange``, ``primaryExchange=''`` — every
  ``ib.positions()`` contract, and every portfolio contract under ib_async 3.
  IB ACCEPTS an order on it and sends it to that exchange directly, around
  SMART.

Every client path normalises via ``sdk._to_contract`` and the RPC boundary's
``_routed``; these are the server-side resolver's own rules.
"""
from types import SimpleNamespace

import pytest
from ib_async import Contract, Position, Stock

from trader.common.reactivex import SuccessFail
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.trading_runtime import Trader


def _position_record():
    return Contract(secType='STK', conId=4391, symbol='AMD', exchange='', primaryExchange='NASDAQ', currency='USD')


def test_stock_position_record_routes_smart_and_keeps_identity():
    routed = Trader.routable_contract(_position_record())
    assert (routed.exchange, routed.conId, routed.primaryExchange, routed.symbol) == ('SMART', 4391, 'NASDAQ', 'AMD')


def _inventory_record(exchange='NASDAQ', currency='USD', sec_type='STK'):
    """A position / portfolio contract as ib_async 3 delivers it."""
    return Contract(secType=sec_type, conId=4391, symbol='AMD', exchange=exchange, primaryExchange='',
                    currency=currency, localSymbol='AMD', tradingClass='NMS')


@pytest.mark.parametrize('listing', ['NASDAQ', 'NYSE', 'ARCA', 'AMEX', 'BATS'])
def test_a_us_stock_naming_only_its_listing_exchange_routes_smart(listing):
    # ib_async 3: without this a close built from the book went to the listing
    # exchange directly (no SMART, no overnight venue, direct-routing fees).
    routed = Trader.routable_contract(_inventory_record(listing))
    assert (routed.exchange, routed.primaryExchange, routed.conId) == ('SMART', listing, 4391)
    assert (routed.symbol, routed.currency, routed.secType) == ('AMD', 'USD', 'STK')


def test_a_home_listing_universe_row_routes_smart_too():
    # exchange == primaryExchange: what IB's contract details answer when
    # asked with the listing exchange, and the row the SDK's resolver prefers.
    # Found live 2026-12-08: `mmr sell AIG` went out as NYSE / NYSE.
    home = Contract(secType='STK', conId=4391, symbol='AMD', exchange='NASDAQ',
                    primaryExchange='NASDAQ', currency='USD')
    routed = Trader.routable_contract(home)
    assert (routed.exchange, routed.primaryExchange, routed.conId) == ('SMART', 'NASDAQ', 4391)


def test_a_smart_contract_and_two_different_venues_are_preserved():
    smart = Stock('AMD', 'SMART', 'USD', conId=4391, primaryExchange='NASDAQ')
    routed = Trader.routable_contract(smart)
    assert (routed.exchange, routed.primaryExchange) == ('SMART', 'NASDAQ')
    # Route and listing name different venues: a statement, not the shape.
    stated = Contract(secType='STK', conId=4391, symbol='AMD', exchange='ARCA',
                      primaryExchange='NASDAQ', currency='USD')
    assert Trader.routable_contract(stated).exchange == 'ARCA'


def test_a_non_us_listing_exchange_stays_the_route():
    # The listing venue is always a valid direct route outside the US; SMART
    # is a per-listing capability there (some SEHK names refuse it).
    for exchange, currency in (('ASX', 'AUD'), ('SEHK', 'HKD'), ('TSE', 'CAD'), ('LSE', 'GBP')):
        routed = Trader.routable_contract(_inventory_record(exchange, currency))
        assert (routed.exchange, routed.primaryExchange) == (exchange, ''), exchange


def test_only_stocks_are_rerouted():
    future = _inventory_record('CME', sec_type='FUT')
    option = _inventory_record('NASDAQ', sec_type='OPT')
    assert Trader.routable_contract(future).exchange == 'CME'
    assert Trader.routable_contract(option).exchange == 'NASDAQ'


def test_the_inventory_record_itself_is_not_mutated():
    record = _inventory_record('NYSE')
    Trader.routable_contract(record)
    assert (record.exchange, record.primaryExchange) == ('NYSE', '')


def test_cash_and_listed_derivatives_route_to_their_venues():
    assert Trader.routable_contract(Contract(secType='CASH', symbol='EUR', currency='USD')).exchange == 'IDEALPRO'
    future = Contract(secType='FUT', symbol='ES', primaryExchange='CME', currency='USD')
    assert Trader.routable_contract(future).exchange == 'CME'
    unknown = Contract(secType='FUT', symbol='ES', currency='USD')
    assert Trader.routable_contract(unknown).exchange == '', 'nothing is invented for an unknown venue'


def test_the_original_record_is_not_mutated():
    record = _position_record()
    Trader.routable_contract(record)
    assert record.exchange == ''


@pytest.mark.asyncio
async def test_emergency_close_places_a_routable_contract():
    record = _position_record()
    placed = []

    async def place_expressive_order(contract, action, quantity, spec, **kwargs):
        placed.append((contract, action, quantity, spec, kwargs))
        return SuccessFail.success(obj=[])

    trader = SimpleNamespace(
        ib_account='DU_FAKE',
        get_positions=lambda: [Position('DU_FAKE', record, 3.0, 100.0)],
        place_expressive_order=place_expressive_order,
        routable_contract=Trader.routable_contract)

    result = await TraderServiceApi(trader).emergency_close_position(4391, 3.0, 'orb_amd', 'emergency-1')

    assert result.is_success(), result.error
    (contract, action, quantity, spec, kwargs), = placed
    assert contract.exchange == 'SMART' and contract.conId == 4391
    assert (action, quantity, spec) == ('SELL', 3.0, {'order_type': 'MARKET'})
    assert kwargs['allow_open'] is False and kwargs['algo_name'] == 'orb_amd'
    assert kwargs['client_intent_id'] == 'emergency-1'


@pytest.mark.asyncio
async def test_emergency_close_of_an_ib_async_3_position_routes_smart():
    # The position record as measured live under ib_async 3: Decimal size and
    # cost, listing exchange in `exchange`.
    from decimal import Decimal
    record = _inventory_record('NYSE')
    placed = []

    async def place_expressive_order(contract, action, quantity, spec, **kwargs):
        placed.append((contract, action, quantity))
        return SuccessFail.success(obj=[])

    trader = SimpleNamespace(
        ib_account='DU_FAKE',
        get_positions=lambda: [Position('DU_FAKE', record, Decimal('11'), Decimal('75.97090909090909'))],
        place_expressive_order=place_expressive_order,
        routable_contract=Trader.routable_contract)

    result = await TraderServiceApi(trader).emergency_close_position(4391, 11.0, 'orb_amd', 'emergency-2')

    assert result.is_success(), result.error
    (contract, action, quantity), = placed
    assert (contract.exchange, contract.primaryExchange, contract.conId) == ('SMART', 'NYSE', 4391)
    assert (action, quantity) == ('SELL', 11.0) and type(quantity) is float


def test_the_rpc_boundary_reroutes_the_inventory_shape_and_nothing_else():
    from trader.messaging.trader_service_api import _routed
    trader = SimpleNamespace(routable_contract=Trader.routable_contract)
    record = _inventory_record('NASDAQ')
    routed = _routed(trader, record)
    assert routed is not record and (routed.exchange, routed.primaryExchange) == ('SMART', 'NASDAQ')
    # already routable: the caller's object is returned AS IS
    smart = Stock('AMD', 'SMART', 'USD', conId=4391, primaryExchange='NASDAQ')
    asx = _inventory_record('ASX', 'AUD')
    assert _routed(trader, smart) is smart and _routed(trader, asx) is asx
    assert _routed(trader, {'conId': 1}) == {'conId': 1}
