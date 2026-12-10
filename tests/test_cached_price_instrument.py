"""The price an order is recorded at is its own instrument's.

Every submission is valued for the audit trail from prices already to hand:
the order's limit or stop, else the instrument's live Ticker in ib_async's
cache (``TradeExecutioner._cached_prices``). The daily turnover caps sum that
figure. The lookup walks the cache and keeps the Ticker whose conId is the
order's - and before this file no test's cache held two instruments, so
"the first Ticker, whoever it belongs to" and "the last one wins" passed
every test, and four existing tests record an order at a neighbour's price
under those implementations without noticing (gap G77).

Here the cache is ib_async's own (``tests/snapshot_path_harness.py``): three
live streams, the order's instrument in the MIDDLE, each filled by tick
messages with bid != ask != last != close, so a record taken from the wrong
Ticker, or from the wrong field of the right one, is a different number. The
order goes through the real Trader, gates and chokepoint of the review
harness; the quote it is valued on comes from the real quote path.
"""
import datetime as dt
from types import SimpleNamespace

import pytest
from ib_async import Option, Position, Stock

from review.test_review_order_contract import _stock, _trader
from snapshot_path_harness import Wire, stock
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskGate, RiskLimits

OWN = _stock()                                                         # conId 100, USD
CHEAP = stock(900_001, 'CHEAP')                                        # a neighbour at five cents
CHEAP_2 = stock(900_003, 'CHEAP2')                                     # and another
DEAR = stock(900_002, 'DEAR')                                          # a neighbour at five hundred
FOREIGN = Stock('NIPPON', 'SMART', 'JPY', conId=101, primaryExchange='TSEJ')
OPTION = Option('AUDIT', '20261218', 200, 'C', 'SMART', multiplier='100', conId=200, currency='USD')

OWN_QUOTE = dict(bid=9.0, ask=12.0, last=10.0, close=11.0, volume=1_000.0)
CHEAP_QUOTE = dict(bid=0.04, ask=0.06, last=0.05, close=0.07, volume=10.0)
DEAR_QUOTE = dict(bid=499.0, ask=502.0, last=500.0, close=501.0, volume=10.0)
JPY_TO_BASE = 0.0065


def _world(*, held=0, portfolio_value=1_000_000, streams=((CHEAP, CHEAP_QUOTE), (OWN, OWN_QUOTE), (DEAR, DEAR_QUOTE)),
           contract=OWN, limits=None):
    """The review harness's real Trader over ib_async's real ticker cache.

    ``streams`` are opened in order, so that order is the cache's; the
    default puts the order's instrument between two neighbours."""
    trader = _trader(held=0, gate_enabled=True, portfolio_value=portfolio_value)
    trader.startup_time = dt.datetime.now()      # the review fixture has none; a refusal's exception reads it
    if limits is not None:
        trader.risk_gate = RiskGate(limits, trader.event_store)
    if held:
        trader.get_positions = lambda: [Position(trader.ib_account, contract, held, 10)]
    wire = Wire(account=trader.ib_account)
    for instrument, quote in streams:
        wire.quote(wire.open_stream(instrument), **quote)
    trader.client.ib.tickers = wire.ib.tickers           # ib_async's cache, not a list a test wrote
    trader.client.get_snapshot = wire.rx.get_snapshot    # the real quote path (a live stream answers at once)
    trader.client.ib.accountValues = lambda: [
        SimpleNamespace(account=trader.ib_account, tag='NetLiquidation', currency='USD', value=str(portfolio_value)),
        SimpleNamespace(account=trader.ib_account, tag='ExchangeRate', currency='JPY', value=str(JPY_TO_BASE)),
        SimpleNamespace(account='DU_SOMEBODY_ELSE', tag='ExchangeRate', currency='JPY', value='99'),
    ]
    return trader, wire


async def _place(trader, path, contract, action, quantity, *, limit=None):
    if path == 'expressive':
        spec = {'order_type': 'LIMIT', 'limit_price': limit} if limit else {'order_type': 'MARKET'}
        return await trader.place_expressive_order(contract, action, quantity, spec)
    return await TraderServiceApi(trader).place_order_simple(
        contract, action, equity_amount=None, quantity=quantity, limit_price=limit, market_order=limit is None)


def _records(trader):
    return [event.metadata for event in trader.event_store.events if event.event_type == EventType.ORDER_SUBMITTED]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'direct'])
async def test_a_market_open_is_recorded_at_its_own_instruments_price_not_a_neighbours(path):
    trader, wire = _world()
    try:
        cached = [ticker.contract.conId for ticker in wire.ib.tickers()]
        assert cached == [CHEAP.conId, OWN.conId, DEAR.conId], 'the fixture: the order\'s Ticker is neither first nor last'
        result = await _place(trader, path, OWN, 'BUY', 100)
        assert result.is_success(), result.error
        (record,) = _records(trader)
        assert record['notional_evaluable'] is True and record['notional_currency'] == 'BASE'
        assert record['notional'] == 100 * 10.0, (
            '100 x the last trade of the ORDER\'s instrument; 5 would be CHEAP\'s price and 50,000 DEAR\'s')
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize('others', [
    ((CHEAP, CHEAP_QUOTE),), ((DEAR, DEAR_QUOTE),), ((CHEAP, CHEAP_QUOTE), (DEAR, DEAR_QUOTE)), (),
], ids=['one-cheap-neighbour', 'one-dear-neighbour', 'two-neighbours', 'empty-cache'])
async def test_an_instrument_with_no_stream_of_its_own_is_recorded_as_not_evaluable(others):
    """An exit (no price needed to place it) of an instrument nothing is
    streaming: there is no price to hand, and a neighbour's is not one."""
    trader, wire = _world(held=100, streams=others)
    try:
        result = await _place(trader, 'expressive', OWN, 'SELL', 100)
        assert result.is_success(), result.error
        (record,) = _records(trader)
        assert record['notional_evaluable'] is False and record['notional'] == 0.0
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize('quote, expected', [
    (dict(bid=9.0, ask=12.0, last=10.0, close=11.0), 10.0),         # the last trade first
    (dict(bid=9.0, ask=12.0, last=-1, close=11.0), 11.0),           # no last trade today (IBKR: -1): the close
    (dict(bid=9.0, ask=12.0), 12.0),                                # neither: the ask
    (dict(bid=9.0, ask=-1), 9.0),                                   # no offer (IBKR: -1): the bid
    (dict(bid=-1, ask=-1, last=-1), None),                          # IBKR has spoken and there is no price
], ids=['last', 'close', 'ask', 'bid', 'none'])
async def test_a_market_exit_is_recorded_at_the_first_real_price_of_its_own_ticker(quote, expected):
    """last, close, ask, bid - of the order's own Ticker, skipping what is not
    a price. The neighbours hold a real last throughout."""
    trader, wire = _world(held=100, streams=((CHEAP, CHEAP_QUOTE), (OWN, quote), (DEAR, DEAR_QUOTE)))
    try:
        result = await _place(trader, 'expressive', OWN, 'SELL', 100)
        assert result.is_success(), result.error
        (record,) = _records(trader)
        if expected is None:
            assert record['notional_evaluable'] is False and record['notional'] == 0.0
        else:
            assert record['notional_evaluable'] is True and record['notional'] == 100 * expected
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
async def test_a_limit_order_is_recorded_at_its_limit_whatever_is_streaming():
    trader, wire = _world(held=100)
    try:
        result = await _place(trader, 'expressive', OWN, 'SELL', 40, limit=13.5)
        assert result.is_success(), result.error
        (record,) = _records(trader)
        assert record['notional_evaluable'] is True and record['notional'] == 40 * 13.5
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize('contract, quote, quantity, expected', [
    (FOREIGN, dict(bid=2_990.0, ask=3_010.0, last=3_000.0, close=2_950.0), 100, 100 * 3_000.0 * JPY_TO_BASE),
    (OPTION, dict(bid=4.9, ask=5.1, last=5.0, close=4.5), 3, 3 * 5.0 * 100),
], ids=['a-yen-stock', 'an-option-x100'])
async def test_the_record_is_in_the_base_currency_and_counts_the_multiplier(contract, quote, quantity, expected):
    """Not a unit world: the instrument's own price, times its multiplier,
    converted at THIS account's rate (another account's rate is in the feed)."""
    trader, wire = _world(held=quantity, contract=contract,
                          streams=((CHEAP, CHEAP_QUOTE), (contract, quote), (DEAR, DEAR_QUOTE)))
    try:
        result = await _place(trader, 'expressive', contract, 'SELL', quantity)
        assert result.is_success(), result.error
        (record,) = _records(trader)
        assert record['notional_evaluable'] is True
        assert record['notional'] == pytest.approx(expected)
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'direct'])
async def test_the_daily_opening_budget_is_spent_at_the_orders_own_price(path):
    """The harm: the turnover cap sums the recorded figure. Two market opens
    of 100 shares at about 10 against a 1,500 daily budget - the second must
    be refused. Recorded at the five-cent neighbour's price the first open
    costs the budget 5 and the cap is exceeded without a word."""
    limits = RiskLimits(max_daily_open_notional=1_500.0)
    trader, wire = _world(limits=limits, streams=((CHEAP, CHEAP_QUOTE), (OWN, OWN_QUOTE), (CHEAP_2, CHEAP_QUOTE)))
    try:
        first = await _place(trader, path, OWN, 'BUY', 100)
        assert first.is_success(), first.error
        try:
            second = await _place(trader, path, OWN, 'BUY', 100)
            refusal = '' if second.is_success() else str(second.error)
        except Exception as ex:                  # noqa: BLE001 - the direct path raises its refusals
            refusal = str(ex)
        assert len(trader.placed) == 1, 'the second open went out: the day\'s budget was not charged for the first'
        assert 'turnover' in refusal.lower() or 'notional' in refusal.lower(), refusal
    finally:
        trader.order_tracker.close(timeout=1)
