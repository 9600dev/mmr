"""The boundary between ib_async 3's data model and MMR's (trader/common/ib_compat.py).

ib_async 3 reads order / execution / position / bar numbers as ``Decimal | None``
and writes ``None`` where 2.x wrote a sentinel. MMR's kernel is float. These
tests pin the conversion rules, against REAL ib_async objects wherever the
behaviour being relied on is ib_async's — so an upgrade that changes it fails
here rather than in a trade.
"""
import asyncio
import json
import math
import sys
from decimal import Decimal

import pytest
from ib_async import IB, Contract, IBDefaults, Order, OrderStatus, Stock, Ticker

from trader.common import ib_compat
from trader.common.ib_compat import (
    DEFAULT_TIF, IB_DEFAULTS, UNSET_DOUBLE, ensure_tif, forget_unanswered, is_inventory_listing_route,
    is_unset, new_ib,
    new_limit_order, new_market_order, new_order, new_stop_limit_order, new_stop_order, new_ticker,
    num, num_or_none, plain, reported, set_order_number,
)
from trader.trading.order_structure import rejection_for_order


# ---------------------------------------------------------------------------
# Reading numbers
# ---------------------------------------------------------------------------

class TestNum:
    def test_a_decimal_becomes_a_float(self):
        assert num(Decimal('75.97090909090909')) == 75.97090909090909
        assert type(num(Decimal('11'))) is float
        assert num('7.25') == 7.25 and num(5) == 5.0

    def test_none_takes_the_default(self):
        assert math.isnan(num(None))
        assert num(None, 0.0) == 0.0
        assert num_or_none(None) is None

    def test_the_ib_unset_sentinel_takes_the_default(self):
        # ib_async 2 wrote 1.797e308 into an order's unused price fields. A
        # hand-built or stored object can still carry it.
        assert UNSET_DOUBLE == sys.float_info.max
        assert math.isnan(num(UNSET_DOUBLE)) and num(UNSET_DOUBLE, 0.0) == 0.0
        assert num(Decimal(str(UNSET_DOUBLE)), 0.0) == 0.0
        assert num_or_none(UNSET_DOUBLE) is None

    def test_nan_and_infinity_are_values_not_absences(self):
        # A NaN turned into the default 0.0 would read "nothing filled".
        assert math.isnan(num(float('nan'), 0.0))
        assert num(float('inf'), 0.0) == float('inf')
        assert num(-float('inf'), 0.0) == -float('inf')
        assert math.isnan(num(Decimal('NaN'), 0.0))
        assert num(Decimal('Infinity'), 0.0) == float('inf')

    def test_zero_and_negative_are_values(self):
        assert num(0, 5.0) == 0.0 and num(Decimal('0'), 5.0) == 0.0
        assert num(-1, 5.0) == -1.0          # IB's "no quote" price

    def test_a_non_number_takes_the_default(self):
        assert num('abc', 3.0) == 3.0
        assert num(True, 3.0) == 3.0          # True is not a quantity
        assert num(object(), 3.0) == 3.0

    def test_num_or_none_hides_nan_and_keeps_infinity(self):
        assert num_or_none(float('nan')) is None
        assert num_or_none(Decimal('NaN')) is None
        assert num_or_none(float('inf')) == float('inf')
        assert num_or_none(Decimal('9.2')) == 9.2
        assert num_or_none(0) == 0.0

    @pytest.mark.parametrize('value, unset', [
        (None, True), (float('nan'), True), (UNSET_DOUBLE, True), ('x', True), (True, True),
        (0, False), (0.0, False), (Decimal('5'), False), (float('inf'), False), (-1, False),
    ])
    def test_is_unset(self, value, unset):
        assert is_unset(value) is unset


class TestReported:
    """``OrderStatus.filled`` / ``remaining`` / ``avgFillPrice``."""

    def test_a_real_orderstatus_is_none_until_ib_reports(self):
        # The fact the helper exists for. If ib_async goes back to 0.0 this
        # fails and the helper can go.
        status = OrderStatus(orderId=1, status='PendingSubmit')
        assert status.filled is None and status.remaining is None and status.avgFillPrice is None

    def test_only_none_takes_the_default(self):
        assert reported(None) == 0.0
        assert reported(None, 7.0) == 7.0
        assert reported(Decimal('40')) == 40.0 and type(reported(Decimal('40'))) is float

    def test_an_unbelievable_report_reaches_the_reader(self):
        assert math.isnan(reported(float('nan')))
        assert reported(float('inf')) == float('inf')
        assert reported(-1.0) == -1.0
        assert reported(UNSET_DOUBLE) == UNSET_DOUBLE

    def test_a_non_number_raises_as_float_does(self):
        with pytest.raises((TypeError, ValueError)):
            reported('abc')
        with pytest.raises(TypeError):
            reported(object())


class TestPlain:
    def test_decimal_to_float_everything_else_untouched(self):
        assert plain(Decimal('1.5')) == 1.5 and type(plain(Decimal('1.5'))) is float
        assert plain(None) is None and plain('x') == 'x' and plain(3) == 3
        assert math.isnan(plain(Decimal('NaN')))

    def test_the_point_of_it_json(self):
        with pytest.raises(TypeError):
            json.dumps({'position': Decimal('11')})
        assert json.dumps({'position': plain(Decimal('11'))}) == '{"position": 11.0}'


# ---------------------------------------------------------------------------
# Tickers
# ---------------------------------------------------------------------------

class TestTickerDefaults:
    def test_ib_async_itself_defaults_to_none(self):
        # Why IB_DEFAULTS exists: a plain Ticker's unset fields are None.
        assert Ticker().bid is None and IBDefaults().unset is None

    def test_mmr_tickers_are_unset_as_nan(self):
        ticker = new_ticker(Stock('AAPL', 'SMART', 'USD'))
        for name in ('bid', 'ask', 'last', 'close', 'volume', 'vwap', 'lastSize', 'halted', 'shortableShares'):
            assert math.isnan(getattr(ticker, name)), name
        assert ticker.contract.symbol == 'AAPL'
        assert ticker.time is None and ticker.marketDataType is None

    def test_fields_given_are_kept(self):
        ticker = new_ticker(None, bid=87.05, ask=87.06, lastSize=0)
        assert (ticker.bid, ticker.ask, ticker.lastSize) == (87.05, 87.06, 0)
        assert math.isnan(ticker.last)

    def test_ib_asyncs_constructor_would_have_lost_them(self):
        # Why new_ticker assigns after construction: with a non-None `unset`,
        # Ticker.__post_init__ overwrites what the constructor was given.
        assert math.isnan(Ticker(defaults=IB_DEFAULTS, bid=87.05).bid)
        with pytest.raises(AttributeError):
            new_ticker(None, no_such_field=1)     # slotted: a typo is refused

    def test_an_mmr_connection_builds_the_same_tickers(self):
        ib = new_ib()
        assert ib.wrapper.defaults is IB_DEFAULTS
        assert math.isnan(IB_DEFAULTS.unset)
        # ib_async's own values for a side with no quote, and its timezone, are untouched.
        assert (IB_DEFAULTS.emptyPrice, IB_DEFAULTS.emptySize) == (-1, 0)
        assert IB_DEFAULTS.timezone == IBDefaults().timezone

    def test_ib_async_reads_a_nan_unset_ticker_as_having_no_price(self):
        ticker = new_ticker(None)
        assert ticker.marketPrice() is None and ticker.midpoint() is None and not ticker.hasBidAsk()


# ---------------------------------------------------------------------------
# Orders
# ---------------------------------------------------------------------------

class TestOrderBuilders:
    def test_they_build_the_plain_order_ib_async_2_did(self):
        market = new_market_order('BUY', 100.0, account='DU1', orderRef='orb', outsideRth=True)
        assert (market.orderType, market.action, market.totalQuantity) == ('MKT', 'BUY', Decimal('100.0'))
        assert market.lmtPrice is None and market.auxPrice is None
        assert (market.account, market.orderRef, market.outsideRth) == ('DU1', 'orb', True)

        limit = new_limit_order('SELL', 5, 10.5, tif='GTC', parentId=7, transmit=False)
        assert (limit.orderType, limit.lmtPrice, limit.tif, limit.parentId, limit.transmit) == (
            'LMT', Decimal('10.5'), 'GTC', 7, False)

        stop = new_stop_order('SELL', 5, 9.25)
        assert (stop.orderType, stop.auxPrice, stop.lmtPrice) == ('STP', Decimal('9.25'), None)

        stop_limit = new_stop_limit_order('SELL', 5, 9.0, 9.25)
        assert (stop_limit.orderType, stop_limit.lmtPrice, stop_limit.auxPrice) == (
            'STP LMT', Decimal('9.0'), Decimal('9.25'))
        assert type(market) is type(limit) is type(stop) is type(stop_limit) is Order

    def test_keyword_forms_used_on_the_order_path(self):
        assert new_limit_order(action='BUY', totalQuantity=1, lmtPrice=2.5).lmtPrice == Decimal('2.5')
        assert new_stop_order(action='SELL', totalQuantity=1, stopPrice=2.5).auxPrice == Decimal('2.5')
        common = dict(action='BUY', totalQuantity=3, account='DU1', orderRef='x', tif='DAY', outsideRth=True)
        assert new_market_order(**common).totalQuantity == Decimal('3')

    def test_ib_asyncs_own_constructor_raises_where_ours_does_not(self):
        # The reason for the builders: the refusal of a malformed order has
        # one place (order_structure, at the chokepoint), and it is not an
        # exception out of an order constructor.
        from ib_async import MarketOrder
        with pytest.raises(ValueError):
            MarketOrder('BUY', float('nan'))
        order = new_market_order('BUY', float('nan'))
        assert order.totalQuantity is None

    @pytest.mark.parametrize('build', [
        lambda: new_market_order('BUY', float('nan')),
        lambda: new_market_order('BUY', float('inf')),
        lambda: new_market_order('BUY', 0),
        lambda: new_market_order('BUY', -5),
        lambda: new_market_order('HOLD', 5),
        lambda: new_limit_order('BUY', 5, 0),
        lambda: new_limit_order('BUY', 5, float('nan')),
        lambda: new_limit_order('BUY', 5, None),
        lambda: new_stop_order('SELL', 5, None),
        lambda: new_stop_order('SELL', 5, UNSET_DOUBLE),
        lambda: new_stop_limit_order('SELL', 5, 9.0, 0),
    ])
    def test_a_malformed_order_is_built_and_then_refused_by_name(self, build):
        reason = rejection_for_order(build())
        assert isinstance(reason, str) and reason

    def test_well_formed_orders_pass_the_structural_check(self):
        for order in (new_market_order('BUY', 100), new_limit_order('SELL', 1, 0.01),
                      new_stop_order('SELL', 3, 9.25), new_stop_limit_order('BUY', 3, 9.5, 9.25)):
            assert rejection_for_order(order) is None, order

    def test_new_order_is_the_constructor(self):
        trail = new_order(orderType='TRAIL', action='SELL', totalQuantity=3.0, tif='GTC')
        assert type(trail) is Order and trail.totalQuantity == Decimal('3.0') and trail.auxPrice is None


class TestTimeInForce:
    """An order with no time in force is REJECTED by TWS over the protobuf
    protocol (10052 "Invalid time in force:Empty", found live 2026-12-08).
    ib_async 2 sent the empty field and TWS applied the account preset (DAY)."""

    def test_an_empty_tif_is_left_off_the_wire(self):
        # The fact the default exists for. If ib_async starts sending a value
        # for an empty tif this fails, and the default can be reconsidered.
        from ib_async._proto.orders import createOrderProto
        order = new_market_order('SELL', 1)
        assert order.tif == ''
        assert not createOrderProto(order).HasField('tif')
        assert createOrderProto(new_market_order('SELL', 1, tif='DAY')).tif == 'DAY'

    def test_the_default_is_what_the_tws_preset_supplied(self):
        assert DEFAULT_TIF == 'DAY'

    def test_ensure_tif_fills_only_a_missing_one(self):
        order = new_market_order('SELL', 1)
        assert ensure_tif(order) is True and order.tif == 'DAY'
        assert ensure_tif(order) is False
        for stated in ('GTC', 'IOC', 'GTD', 'OPG'):
            order = new_limit_order('BUY', 1, 2.0, tif=stated)
            assert ensure_tif(order) is False and order.tif == stated
        blank = new_market_order('SELL', 1, tif='  ')
        assert ensure_tif(blank) is True and blank.tif == 'DAY'


class TestSetOrderNumber:
    def test_plain_assignment_is_not_coerced_which_is_the_problem(self):
        from ib_async._proto.orders import createOrderProto
        order = new_market_order('SELL', 100)
        order.totalQuantity = 33.333333333333336      # what a clamp computes
        assert type(order.totalQuantity) is float
        assert createOrderProto(order).totalQuantity == '33.333333333333336'

    def test_assignment_through_the_helper_matches_the_constructor(self):
        order = new_market_order('SELL', 100)
        set_order_number(order, 'totalQuantity', 60.0)
        assert order.totalQuantity == Decimal('60.0') and type(order.totalQuantity) is Decimal
        assert order.totalQuantity == new_market_order('SELL', 60.0).totalQuantity
        set_order_number(order, 'auxPrice', 9.25)
        set_order_number(order, 'trailingPercent', 2.0)
        assert (order.auxPrice, order.trailingPercent) == (Decimal('9.25'), Decimal('2.0'))

    def test_a_non_number_becomes_unset(self):
        order = new_limit_order('SELL', 100, 10.0)
        for bad in (float('nan'), float('inf'), None, UNSET_DOUBLE, ''):
            set_order_number(order, 'lmtPrice', bad)
            assert order.lmtPrice is None, bad

    def test_what_goes_on_the_wire(self):
        from ib_async._proto.orders import createOrderProto
        order = new_limit_order('SELL', 100, 10.0)
        set_order_number(order, 'totalQuantity', 7)
        set_order_number(order, 'lmtPrice', 10.25)
        proto = createOrderProto(order)
        assert (proto.totalQuantity, proto.lmtPrice) == ('7', 10.25)


# ---------------------------------------------------------------------------
# Routing
# ---------------------------------------------------------------------------

class TestInventoryListingRoute:
    @pytest.mark.parametrize('exchange', ['NYSE', 'NASDAQ', 'ARCA', 'AMEX', 'BATS', 'IEX', 'ISLAND', ' nasdaq '])
    def test_a_us_stock_naming_only_its_listing_exchange(self, exchange):
        assert is_inventory_listing_route(Contract(secType='STK', conId=1, exchange=exchange))

    def test_a_home_listing_row_is_the_same_shape(self):
        # Contract details asked for with the listing exchange answer
        # exchange == primaryExchange, and the SDK's resolver prefers that
        # row. Found live 2026-12-08: `mmr sell AIG` went out NYSE / NYSE.
        assert is_inventory_listing_route(Contract(secType='STK', conId=1, exchange='NYSE', primaryExchange='NYSE'))
        assert is_inventory_listing_route(Contract(secType='STK', conId=1, exchange='nasdaq', primaryExchange='NASDAQ'))

    def test_the_shapes_that_are_already_routes(self):
        smart = Contract(secType='STK', conId=1, exchange='SMART', primaryExchange='NASDAQ')
        blank = Contract(secType='STK', conId=1, exchange='', primaryExchange='NASDAQ')
        assert not any(is_inventory_listing_route(c) for c in (smart, blank))
        assert not is_inventory_listing_route(Contract(secType='STK', conId=1, exchange='SMART'))
        # Two DIFFERENT venues is somebody's statement, not this shape.
        assert not is_inventory_listing_route(
            Contract(secType='STK', conId=1, exchange='ARCA', primaryExchange='NYSE'))

    def test_only_us_stocks(self):
        # A non-US listing exchange is a valid direct route; SMART is a
        # per-listing capability there.
        assert not is_inventory_listing_route(Contract(secType='STK', conId=1, exchange='ASX', currency='AUD'))
        assert not is_inventory_listing_route(Contract(secType='STK', conId=1, exchange='SEHK'))
        assert not is_inventory_listing_route(Contract(secType='FUT', conId=1, exchange='CME'))
        assert not is_inventory_listing_route(Contract(secType='CASH', conId=1, exchange='IDEALPRO'))
        assert not is_inventory_listing_route(Contract(secType='OPT', conId=1, exchange='NASDAQ'))

    def test_it_reads_dicts_free_objects_and_missing_fields(self):
        from types import SimpleNamespace
        assert is_inventory_listing_route(SimpleNamespace(secType='STK', exchange='NYSE', primaryExchange=None))
        assert not is_inventory_listing_route(SimpleNamespace())
        assert not is_inventory_listing_route(None)


# ---------------------------------------------------------------------------
# Requests MMR gives up on
# ---------------------------------------------------------------------------

def _ib_with_recorded_clock():
    ib = IB()
    sent = []
    ib.client.reqCurrentTime = lambda: sent.append('currentTime')
    return ib, sent


class TestForgetUnanswered:
    """One lost reply must not make every later request of that kind fail."""

    @pytest.mark.asyncio
    async def test_ib_async_gives_the_next_answer_to_the_abandoned_request(self):
        # The behaviour being worked around, pinned: without the withdrawal
        # the reply to the SECOND request is discarded as the first's.
        ib, sent = _ib_with_recorded_clock()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ib.reqCurrentTimeAsync(), 0.05)
        second = ib.reqCurrentTimeAsync()
        ib.wrapper.currentTime(1_800_000_002)
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(second, 0.05)
        assert sent == ['currentTime', 'currentTime']

    @pytest.mark.asyncio
    async def test_a_withdrawn_request_leaves_the_next_one_answerable(self):
        ib, sent = _ib_with_recorded_clock()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ib.reqCurrentTimeAsync(), 0.05)
        assert forget_unanswered(ib, 'currentTime') is True
        second = ib.reqCurrentTimeAsync()
        ib.wrapper.currentTime(1_800_000_002)
        answer = await asyncio.wait_for(second, 0.5)
        assert answer.timestamp() == 1_800_000_002
        assert sent == ['currentTime', 'currentTime']

    @pytest.mark.asyncio
    async def test_single_flight_withdraws_what_it_gives_up_on(self):
        from trader.listeners.ibreactive import single_flight
        ib, sent = _ib_with_recorded_clock()
        with pytest.raises(asyncio.TimeoutError):
            await single_flight(ib, 'currentTime', ib.reqCurrentTimeAsync, 0.05)

        async def answered():
            future = ib.reqCurrentTimeAsync()
            ib.wrapper.currentTime(1_800_000_005)
            return await future

        answer = await single_flight(ib, 'currentTime', answered, 0.5)
        assert answer.timestamp() == 1_800_000_005

    @pytest.mark.asyncio
    async def test_positions_and_open_orders_use_the_same_keys(self):
        # The names single_flight is called with must be ib_async's keys.
        from ib_async._requests import SingletonKey
        ib = IB()
        ib.client.reqPositions = lambda: None
        ib.client.reqOpenOrders = lambda: None
        positions, orders = ib.reqPositionsAsync(), ib.reqOpenOrdersAsync()
        assert ib.wrapper.requests.get(SingletonKey('positions')) is not None
        assert ib.wrapper.requests.get(SingletonKey('openOrders')) is not None
        for future in (positions, orders):
            future.cancel()
        await asyncio.sleep(0)
        assert forget_unanswered(ib, 'positions') and forget_unanswered(ib, 'openOrders')
        again = ib.reqPositionsAsync()
        ib.wrapper.positionEnd()
        assert await asyncio.wait_for(again, 0.5) == []

    def test_an_unreachable_registry_is_reported_not_swallowed(self, caplog):
        import logging
        from types import SimpleNamespace
        caplog.set_level(logging.WARNING, logger='ib_compat')
        assert forget_unanswered(SimpleNamespace(wrapper=None), 'currentTime') is False
        assert 'could not withdraw' in caplog.text


def test_the_module_is_the_only_place_that_needs_ib_asyncs_private_registry():
    # forget_unanswered reaches into ib_async._requests. Keep that reach in
    # one module so an ib_async upgrade has one place to break.
    import pathlib
    root = pathlib.Path(ib_compat.__file__).resolve().parents[1]
    offenders = [str(path.relative_to(root)) for path in root.rglob('*.py')
                 if 'ib_async._requests' in path.read_text() and path.name != 'ib_compat.py']
    assert offenders == [], offenders
