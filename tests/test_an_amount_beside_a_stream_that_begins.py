"""A trade that is stated in money is sized on the price that is known when it is sent, also where a stream of the instrument begins while its quote is asked for.

The quote ended as soon as IB said that it was complete, and the stream's later price was not heard: a sale for 9,000 USD sent 1,800 shares at 5.00 where it had sent
1,500 at 6.00, and a purchase of a share that the stream had just reported halted went out (the twenty-seventh review, 2026-12-24)."""

import asyncio

import pytest

from reconnect_harness import LinkWorld, stock
from trader.messaging.trader_service_api import TraderServiceApi

SHARE = stock(272093, 'MSFT')


@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch, order_path=True)
    world.hold(SHARE, 5_000.0, 5.0)
    world.gateway.acknowledge_orders = True
    world.gateway.quotes[SHARE.conId] = dict(bid=5.0, ask=5.01, last=5.0)
    monkeypatch.setattr(world.trader, 'fx_rates_to_base', lambda: {'USD': 1.25}, raising=False)       # the account's own currency is another one
    world.start()
    yield world
    world.close()


def _sold(world, begins, side='SELL'):
    async def both():
        placed = asyncio.ensure_future(TraderServiceApi(world.trader).place_order_simple(SHARE, side, 11_250.0, None, None, market_order=True, client_intent_id='by-amount'))
        while not any(name == 'mktData' and detail['snapshot'] for name, detail in world.gateway.session.requests):
            await asyncio.sleep(0)
        if begins is not None:
            await asyncio.sleep(begins)
            world.trader.publish_contract(SHARE, delayed=False)
            await asyncio.sleep(0)
            world.gateway.tick(SHARE.conId, bid=6.0, ask=6.01, last=6.0)
        return await placed
    result = world.run(both())
    assert result.is_success(), result
    return [float(detail['totalQuantity']) for name, detail in world.gateway.session.requests if name == 'placeOrder']


@pytest.mark.parametrize('begins, sold', [(None, 1800.0), (0.0, 1500.0), (0.035, 1500.0)], ids=['no stream', 'at once', '35 ms later'])
def test_a_sale_for_an_amount_is_of_the_newest_price(world, begins, sold):
    assert _sold(world, begins) == [sold]


@pytest.mark.parametrize('side, held, missing, traded', [('SELL', 5_000.0, 'bid', 1500.0), ('BUY', -5_000.0, 'ask', 1497.0)])
@pytest.mark.parametrize('says', [None, -1.0], ids=['nothing said', 'IB says -1'])
def test_an_exit_for_an_amount_waits_for_the_price_that_its_quote_does_not_have(tmp_path, monkeypatch, side, held, missing, traded, says):
    """The quote was ended without a bid, and the sale refused, 0.1 s after IB's word; the bid came with a stream at 0.25 s (the twenty-ninth and the thirtieth review)."""
    world = LinkWorld(tmp_path, monkeypatch, order_path=True)
    world.hold(SHARE, held, 5.0)
    world.gateway.acknowledge_orders = True
    world.gateway.quotes[SHARE.conId] = {name: price for name, price in {'last': 5.0, 'bid': 5.0, 'ask': 5.01, missing: says}.items() if price is not None}
    monkeypatch.setattr(world.trader, 'fx_rates_to_base', lambda: {'USD': 1.25}, raising=False)
    world.start()
    try:
        assert _sold(world, 0.25, side) == [traded]
    finally:
        world.close()
