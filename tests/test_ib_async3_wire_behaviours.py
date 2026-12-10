"""What ib_async 3 does with the orders MMR sends, measured at the wire.

``tests/test_ib_async3_port.py`` and ``tests/test_ib_compat.py`` pin the shapes
ib_async 3 hands MMR. This file pins the other direction and the behaviours in
between, on the installed library with a scripted gateway at the socket
(``tests/ib_boundary_harness.py``): what MMR's order path WRITES, and what the
library makes of the gateway's answers to it.

Each ``TestWhat...`` class below is one behaviour the order path relies on
that was pinned against a hand-built ``Trade`` or a mock, or not at all:

* the margin preview is a what-if on the wire and never an order;
* a refused cancel leaves the order as it was (it does not read ``Cancelled``);
* 321 ends an order TWS has not accepted, and leaves an accepted one live;
* a rejected modification reads ``Cancelled`` (10327) or stays live (201),
  whatever the broker did with the order itself;
* cancelling a staged ``transmit=False`` leg ends it locally, at once;
* a dropped socket marks live orders ``Disconnected`` and EMPTIES the session;
* a request MMR gives up on is withdrawn (the execution replay's).

A simulated ib_async change to any of them (a pytest plugin that patches the
library's tables in memory, as the 2026-12 assessment ran) fails a test here.
The codes are written out, not read from ib_async at collection time: a table
emptied by an upgrade must fail a test, not shrink its parametrisation.

The last class is a property: for the orders MMR builds, driven through the
real chokepoint and the real ``IB.placeOrder``, the quantity and the prices on
the wire are the decimals decided, a time in force is stated, and the account
is the pinned one.
"""
import asyncio
import logging
import re
import tempfile
from decimal import Decimal
from pathlib import Path

import pytest
from hypothesis import given, settings, strategies as st
from ib_async import Stock
from ib_async._pb import OpenOrder_pb2, OrderState_pb2

from ib_boundary_harness import (
    CANCEL_ORDER, IN_OPEN_ORDER, REQ_COMPLETED_ORDERS, close_trader, real_ib, trader_on_real_ib,
)
from ib3_harness import PLACE_ORDER
from review.test_review_order_contract import _stock
from trader.common.ib_compat import (
    ensure_tif, forget_unanswered, new_limit_order, new_market_order, new_order, new_stop_limit_order, new_stop_order,
)
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action
from trader.trading import order_acceptance as oa
from trader.trading.execution_replay import replay_execution_history
from trader.trading.order_lifecycle import OrderLifecycleTracker

ACCOUNT = 'DU_REVIEW_FAKE'
AAA = Stock('AAA', 'SMART', 'USD', conId=1)

# ib_async's own lists, written out (see the module docstring).
REFUSED_CANCEL_CODES = (136, 137, 161, 10148)
REFUSED_REQUEST_CODES = (110, 321)


def _stop(**fields):
    return new_stop_order('SELL', 10, 9.0, account=ACCOUNT, tif='GTC', **fields)


def _placed(factory=_stop):
    """``(ib, gateway, trade)`` for one order just handed to the real ``IB.placeOrder``."""
    ib, gateway = real_ib()
    return ib, gateway, ib.placeOrder(AAA, factory())


@pytest.fixture
def stack(tmp_path):
    made = []

    def build(**kwargs):
        trader, ib, gateway = trader_on_real_ib(tmp_path, **kwargs)
        trader.ACCEPTANCE_TIMEOUT_S = 2.0
        trader.executioner._cancel_wait_timeout = 0.3
        made.append(trader)
        return trader, ib, gateway

    yield build
    for trader in made:
        close_trader(trader)


def test_the_code_lists_above_are_ib_asyncs():
    import ib_async.wrapper as wrapper
    assert set(REFUSED_CANCEL_CODES) == wrapper._REFUSED_CANCEL_CODES
    assert set(REFUSED_REQUEST_CODES) == wrapper._REFUSED_REQUEST_CODES


# ---------------------------------------------------------------------------
# The margin preview
# ---------------------------------------------------------------------------

def _answer_with_margins(gateway):
    """The gateway answers a what-if as TWS does: the order echoed back with
    the margins in its order state."""
    def answer(request):
        gateway.push(IN_OPEN_ORDER, OpenOrder_pb2.OpenOrder(
            orderId=request.orderId, contract=request.contract, order=request.order,
            orderState=OrderState_pb2.OrderState(
                status='PreSubmitted', initMarginBefore=100.0, initMarginChange=20.5, initMarginAfter=120.5,
                equityWithLoanAfter=10000.25, commissionAndFees=1.25)))
    gateway.on_place = answer


class TestTheMarginPreviewIsAWhatIf:
    """``check_order_margin`` writes a ``PlaceOrderRequest``. The only thing
    between that frame and a live order is its what-if flag - and the open it
    previews has not passed a single gate yet."""

    def _preview_order(self):
        return new_limit_order('BUY', 100, 9.5, account=ACCOUNT, tif='DAY', orderRef='orb_x')

    @staticmethod
    def _the_only_order_frame(gateway):
        """The preview's frame, once every order frame written is known to be
        a what-if and there is exactly one of them."""
        requests = gateway.place_requests()
        flags = [request.order.whatIf for request in requests]
        assert flags == [True], f'the preview wrote {len(flags)} order frame(s) with what-if flags {flags}: a live order'
        return requests[0]

    @pytest.mark.asyncio
    async def test_the_frame_carries_the_flag_and_nothing_else_is_touched(self, stack):
        trader, ib, gateway = stack()
        del trader.check_order_margin              # the review harness stubs it; this is the real one
        _answer_with_margins(gateway)
        order = self._preview_order()

        margin = await trader.check_order_margin(_stock(), order)

        request = self._the_only_order_frame(gateway)
        assert (request.order.action, request.order.totalQuantity, request.order.lmtPrice) == ('BUY', '100', 9.5)
        # the caller's own order is not the one that was marked, and was given no id
        assert order.whatIf is False and order.orderId == 0
        # no order exists for it anywhere: not in the session, not in the journal, not in the audit trail
        assert ib.trades() == [] and ib.openTrades() == []
        assert trader.server_order_journal().reservations(ACCOUNT) == []
        assert [e for e in trader.event_store.events if e.event_type == EventType.ORDER_SUBMITTED] == []
        assert gateway.count(CANCEL_ORDER) == 0
        # and the answer is read from what the gateway said, as floats
        assert (margin['initMarginAfter'], margin['equityWithLoanAfter'], margin['commission']) == (120.5, 10000.25, 1.25)
        assert all(type(margin[key]) is float for key in ('initMarginAfter', 'equityWithLoanAfter', 'commission'))

    @pytest.mark.asyncio
    async def test_a_client_supplied_order_cannot_turn_the_preview_into_an_order(self, stack):
        # The RPC takes an Order from the wire. Whatever it says about itself,
        # what goes to the gateway is a what-if.
        trader, ib, gateway = stack()
        del trader.check_order_margin
        _answer_with_margins(gateway)
        order = self._preview_order()
        order.whatIf, order.transmit = False, True

        await TraderServiceApi(trader).check_order_margin(Stock('AUDIT', '', 'USD', conId=100, primaryExchange='NYSE'), order)

        request = self._the_only_order_frame(gateway)
        assert request.contract.exchange == 'SMART'          # and the RPC boundary routed the blank exchange
        assert ib.trades() == []

    @pytest.mark.asyncio
    async def test_a_preview_the_gateway_refuses_is_named(self, stack):
        trader, ib, gateway = stack()
        del trader.check_order_margin
        gateway.on_place = lambda request: gateway.error(
            request.orderId, 201, 'Order rejected - reason:MARGIN CALCULATION IS NOT SUPPORTED')
        with pytest.raises(ValueError, match='refused by the broker: 201 Order rejected'):
            await trader.check_order_margin(_stock(), self._preview_order())
        self._the_only_order_frame(gateway)
        assert ib.trades() == []

    @pytest.mark.asyncio
    async def test_a_preview_nobody_answers_is_bounded_and_was_still_a_what_if(self, stack):
        trader, ib, gateway = stack()
        del trader.check_order_margin
        trader.WHATIF_TIMEOUT_S = 0.05
        with pytest.raises(TimeoutError, match='no margin reply'):
            await trader.check_order_margin(_stock(), self._preview_order())
        self._the_only_order_frame(gateway)
        assert ib.trades() == []


# ---------------------------------------------------------------------------
# What an order-level error does to the order
# ---------------------------------------------------------------------------

class TestWhatARefusedCancelLeaves:
    """ib_async 2 marked the order ``Cancelled`` on any order-level error, a
    refused cancel included. 3 leaves it as it was."""

    @pytest.mark.parametrize('code', REFUSED_CANCEL_CODES)
    def test_the_order_stays_pending_cancel_and_is_not_done(self, code):
        ib, gateway, trade = _placed()
        gateway.accept(trade.order.orderId, 'PreSubmitted')
        ib.cancelOrder(trade.order)
        assert trade.orderStatus.status == 'PendingCancel'
        gateway.error(trade.order.orderId, code, 'OrderId 100 that needs to be cancelled cannot be cancelled, state: Filled.')
        assert trade.orderStatus.status == 'PendingCancel'
        assert not trade.isDone() and trade in ib.openTrades()
        assert gateway.cancel_requests() == [trade.order.orderId]

    @pytest.mark.parametrize('code', REFUSED_CANCEL_CODES)
    @pytest.mark.asyncio
    async def test_an_exit_behind_a_stop_whose_cancel_was_refused_sends_nothing_more(self, stack, code):
        # The coordinator cancels the caller's own stop to make room for a
        # close and waits for the broker to say it ended. A refused cancel is
        # not that: the stop is still working, and a close sent beside it is a
        # second executable SELL of the same shares.
        trader, ib, gateway = stack(held=100)
        gateway.acknowledge_orders('PreSubmitted')
        stop = await trader.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8)
        assert stop.is_success(), stop.error
        gateway.on_cancel = lambda order_id: gateway.error(
            order_id, code, f'OrderId {order_id} that needs to be cancelled cannot be cancelled, state: PreSubmitted.')

        result = await trader.place_expressive_order(
            _stock(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='global', client_intent_id='close-1')

        assert not result.is_success() and 'UNKNOWN: competing reduction cancellation not confirmed' in result.error
        assert [request.order.orderType for request in gateway.place_requests()] == ['STP']
        assert gateway.cancel_requests() == [stop.obj.order.orderId]
        assert stop.obj.orderStatus.status == 'PendingCancel'
        assert [t.order.orderId for t in trader.working_trades(_stock())] == [stop.obj.order.orderId]


class TestWhat321DoesToAnOrder:
    def test_it_ends_an_order_tws_has_not_accepted(self):
        # ib_async 2: ValidationError (a live status). 3: the order is over.
        ib, gateway, trade = _placed()
        gateway.error(trade.order.orderId, 321, "Error validating request.-'bN' : cause - Missing order exchange")
        assert trade.orderStatus.status == 'Cancelled' and trade.isDone()
        assert ib.openTrades() == []
        verdict, reason = oa.classify(trade)
        assert verdict == oa.REJECTED and 'Missing order exchange' in reason

    def test_it_leaves_an_accepted_order_live(self):
        ib, gateway, trade = _placed()
        gateway.accept(trade.order.orderId, 'PreSubmitted')
        gateway.error(trade.order.orderId, 321, 'validation failed for order modification')
        assert trade.orderStatus.status == 'ValidationError' and trade.isActive()
        assert trade in ib.openTrades()
        assert oa.classify(trade)[0] == oa.ACCEPTED

    def test_110_is_the_other_code_that_refuses_a_new_order(self):
        ib, gateway, trade = _placed()
        gateway.error(trade.order.orderId, 110, 'The price does not conform to the minimum price variation')
        assert trade.orderStatus.status == 'Cancelled'


class TestWhatARejectedModificationLooksLike:
    """Nothing in MMR modifies a working order today. These are what a path
    that starts to will meet: the status on the Trade is ib_async's reading of
    an error code, not the broker's word about the order."""

    def _modified(self):
        ib, gateway, trade = _placed()
        gateway.accept(trade.order.orderId, 'PreSubmitted')
        again = ib.placeOrder(trade.contract, trade.order)        # the same id: a modification
        assert again is trade and trade.modifyUnconfirmed is True
        assert len(gateway.place_requests()) == 2
        return ib, gateway, trade

    def test_10327_reads_cancelled_while_the_order_still_works_at_the_broker(self):
        # IB refuses the modification and keeps the order on its old terms.
        # ib_async ends the Trade: every reader of this session now sees no
        # working order where the broker has one.
        ib, gateway, trade = self._modified()
        gateway.error(trade.order.orderId, 10327, 'OCA group type revision is not allowed')
        assert trade.orderStatus.status == 'Cancelled'
        assert trade not in ib.openTrades()

    def test_201_leaves_the_order_live(self):
        ib, gateway, trade = self._modified()
        gateway.error(trade.order.orderId, 201, 'Order rejected - reason: invalid stop price')
        assert trade.orderStatus.status == 'ValidationError' and trade.isActive()
        assert trade in ib.openTrades()
        assert oa.classify(trade)[0] == oa.ACCEPTED

    def test_201_on_a_new_order_ends_it(self):
        ib, gateway, trade = _placed()
        gateway.error(trade.order.orderId, 201, 'Order rejected - reason: margin')
        assert trade.orderStatus.status == 'Cancelled'
        assert oa.classify(trade)[0] == oa.REJECTED


class TestWhatCancellingAStagedLegDoes:
    def test_it_is_cancelled_locally_at_once_without_the_brokers_word(self):
        # Bracket rollback cancels legs staged with transmit=False. ib_async
        # ends such a Trade itself; the cancel request still goes out.
        ib, gateway, trade = _placed(lambda: new_limit_order('BUY', 10, 9.0, account=ACCOUNT, tif='DAY', transmit=False))
        assert gateway.place_requests()[0].order.transmit is False
        ib.cancelOrder(trade.order)
        assert trade.orderStatus.status == 'Cancelled'
        assert gateway.cancel_requests() == [trade.order.orderId]

    def test_a_transmitted_order_waits_for_the_broker(self):
        ib, gateway, trade = _placed()
        ib.cancelOrder(trade.order)
        assert trade.orderStatus.status == 'PendingCancel'
        gateway.status(trade.order.orderId, 'Cancelled')
        assert trade.orderStatus.status == 'Cancelled'


# ---------------------------------------------------------------------------
# A dropped socket
# ---------------------------------------------------------------------------

class TestWhatADroppedSocketLeaves:
    def test_live_orders_are_marked_disconnected_and_the_session_is_emptied(self):
        ib, gateway, trade = _placed()
        gateway.accept(trade.order.orderId, 'Submitted')
        gateway.position(ACCOUNT, AAA, '10')
        gateway.portfolio(ACCOUNT, AAA, '10')
        assert ib.isConnected() and ib.openTrades() == [trade]
        assert [p.position for p in ib.positions()] == [Decimal('10')]
        assert [item.position for item in ib.portfolio()] == [Decimal('10')]

        gateway.drop_socket()

        assert not ib.isConnected()
        assert trade.orderStatus.status == 'Disconnected'
        assert not trade.isActive() and not trade.isDone()        # neither working nor finished
        # The wrapper is wiped. These do not raise; they answer EMPTY.
        assert ib.trades() == [] and ib.openTrades() == []
        assert ib.positions() == [] and ib.portfolio() == []

    @pytest.mark.asyncio
    async def test_what_mmrs_readers_make_of_the_emptied_session(self, stack, caplog):
        # TODAY'S BEHAVIOUR, pinned pending an owner decision (what an emptied
        # wrapper means after a socket drop): the position is still believed
        # (from MMR's own cache - not flat), the working order is not (the
        # session lists none and nothing raises), and nothing can be sent.
        trader, ib, gateway = stack(held=100)
        gateway.acknowledge_orders('PreSubmitted')
        stop = await trader.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8)
        assert stop.is_success(), stop.error
        assert [t.order.orderId for t in trader.working_trades(_stock())] == [stop.obj.order.orderId]
        assert trader._signed_position(100) == 100.0

        gateway.drop_socket()

        with caplog.at_level(logging.WARNING):
            assert trader.working_trades(_stock()) == []
        assert 'dropping 1 locally submitted trade(s) the current IB session does not track' in caplog.text
        assert [p.position for p in trader.get_positions()] == [Decimal('100')]
        assert trader._signed_position(100) == 100.0
        # An exit attempted now is not a second SELL beside the stop: the
        # transport refuses it before anything is written.
        before = gateway.count(PLACE_ORDER)
        result = await trader.place_expressive_order(
            _stock(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='global', client_intent_id='close-2')
        assert not result.is_success()
        assert gateway.count(PLACE_ORDER) == before


# ---------------------------------------------------------------------------
# A request MMR gives up on
# ---------------------------------------------------------------------------

class TestTheReplayWithdrawsTheRequestItGaveUpOn:
    """ib_async keeps expecting an abandoned ``completedOrders`` answer and
    discards the NEXT one as the abandoned request's. Replays are 30 s apart:
    without the withdrawal one lost reply keeps every later replay failing, and
    opens stay disabled until the next reconnect."""

    @pytest.mark.asyncio
    async def test_the_replay_after_a_lost_reply_is_answered(self):
        ib, gateway = real_ib()
        tracker = OrderLifecycleTracker(None)
        try:
            gateway.silent.add(REQ_COMPLETED_ORDERS)             # the gateway drops the request
            with pytest.raises(asyncio.TimeoutError):
                await replay_execution_history(ib, tracker, timeout=0.05)
            gateway.silent.clear()
            assert await asyncio.wait_for(replay_execution_history(ib, tracker, timeout=2.0), 5.0) == 0
            assert gateway.count(REQ_COMPLETED_ORDERS) == 2
        finally:
            tracker.close(timeout=1)

    def test_a_withdrawal_that_cannot_be_made_says_which_request_and_why(self, caplog):
        # An ib_async change that moves its request registry must be visible,
        # not a silent return to "the next answer is discarded".
        from types import SimpleNamespace
        with caplog.at_level(logging.WARNING, logger='ib_compat'):
            assert forget_unanswered(SimpleNamespace(wrapper=None), 'completedOrders') is False
        (record,) = [r for r in caplog.records if r.name == 'ib_compat']
        message = record.getMessage()
        assert record.levelno == logging.WARNING
        assert message.startswith("could not withdraw the abandoned 'completedOrders' request from ib_async (AttributeError: ")
        assert "'NoneType' object has no attribute 'requests'" in message
        assert message.endswith('its late or missing answer may be attributed to the next request')

    @pytest.mark.asyncio
    async def test_the_library_behaviour_the_withdrawal_answers(self):
        # Pinned so that the withdrawal can go when ib_async stops doing this.
        ib, gateway = real_ib()
        gateway.silent.add(REQ_COMPLETED_ORDERS)
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ib.reqCompletedOrdersAsync(False), 0.05)
        gateway.silent.clear()
        with pytest.raises(asyncio.TimeoutError):               # answered, and the answer was discarded
            await asyncio.wait_for(ib.reqCompletedOrdersAsync(False), 0.3)


# ---------------------------------------------------------------------------
# The order builders
# ---------------------------------------------------------------------------

_BUILDERS = [
    ('MKT', lambda **terms: new_market_order('SELL', 7, **terms), {}),
    ('LMT', lambda **terms: new_limit_order('SELL', 7, 10.25, **terms), {'lmtPrice': 10.25}),
    ('STP', lambda **terms: new_stop_order('SELL', 7, 9.5, **terms), {'auxPrice': 9.5}),
    ('STP LMT', lambda **terms: new_stop_limit_order('SELL', 7, 9.25, 9.5, **terms), {'lmtPrice': 9.25, 'auxPrice': 9.5}),
    ('TRAIL', lambda **terms: new_order(orderType='TRAIL', action='SELL', totalQuantity=7, **terms), {}),
]


class TestTheOrderBuildersOnTheWire:
    @pytest.mark.parametrize('order_type, build, prices', _BUILDERS, ids=[row[0] for row in _BUILDERS])
    def test_each_puts_its_prices_in_their_fields_and_carries_the_callers_terms(self, order_type, build, prices):
        ib, gateway = real_ib()
        ib.placeOrder(AAA, build(account=ACCOUNT, tif='GTC', orderRef='orb_x|mmr:intent', outsideRth=True,
                                 transmit=False, parentId=41))
        (request,) = gateway.place_requests()
        order = request.order
        assert (order.orderType, order.action, order.totalQuantity) == (order_type, 'SELL', '7')
        for field in ('lmtPrice', 'auxPrice', 'trailingPercent'):
            if field in prices:
                assert order.HasField(field) and getattr(order, field) == prices[field]
            else:
                assert not order.HasField(field)
        assert (order.account, order.tif, order.orderRef, order.outsideRth, order.transmit, order.parentId) == (
            ACCOUNT, 'GTC', 'orb_x|mmr:intent', True, False, 41)

    def test_an_order_object_with_no_time_in_force_field_is_given_one(self):
        from types import SimpleNamespace
        for order in (SimpleNamespace(), SimpleNamespace(tif=None), SimpleNamespace(tif=''), SimpleNamespace(tif='  ')):
            assert ensure_tif(order) is True and order.tif == 'DAY'
        stated = SimpleNamespace(tif='GTC')
        assert ensure_tif(stated) is False and stated.tif == 'GTC'


# ---------------------------------------------------------------------------
# What was decided is what was sent
# ---------------------------------------------------------------------------

# Quantities and prices as MMR computes them: floats, of ordinary size, with
# the digits a sizing or a clamp leaves behind.
_QUANTITY = st.one_of(
    st.integers(min_value=1, max_value=50_000).map(float),
    st.decimals(min_value=Decimal('0.0001'), max_value=Decimal('50000'), places=4).map(float),
    st.floats(min_value=0.001, max_value=50_000, allow_nan=False, allow_infinity=False),
)
_PRICE = st.one_of(
    st.decimals(min_value=Decimal('0.01'), max_value=Decimal('99999'), places=2).map(float),
    st.decimals(min_value=Decimal('0.0001'), max_value=Decimal('500'), places=4).map(float),
)
_PERCENT = st.decimals(min_value=Decimal('0.1'), max_value=Decimal('50'), places=2).map(float)
_KIND = st.sampled_from(['STP', 'TRAIL %', 'TRAIL amount', 'LMT', 'expressive MKT', 'expressive LMT',
                         'simple MKT', 'simple LMT'])
_PLAIN_NUMBER = re.compile(r'^\d+(\.\d+)?$')


async def _send_one(tmp, kind, side, quantity, price, percent, tif):
    """Place one exit of ``kind`` through the real stack; return the frames written for it."""
    held = 1_000_000 if side == 'SELL' else -1_000_000
    trader, ib, gateway = trader_on_real_ib(tmp, held=held)
    trader.ACCEPTANCE_TIMEOUT_S = 2.0
    gateway.acknowledge_orders('PreSubmitted')
    try:
        if kind == 'STP':
            result = await trader.place_standalone_order(_stock(), side, quantity, 'STP', aux_price=price, tif=tif)
        elif kind == 'TRAIL %':
            result = await trader.place_standalone_order(_stock(), side, quantity, 'TRAIL', trailing_percent=percent, tif=tif)
        elif kind == 'TRAIL amount':
            result = await trader.place_standalone_order(_stock(), side, quantity, 'TRAIL', aux_price=price, tif=tif)
        elif kind == 'LMT':
            result = await trader.place_standalone_order(_stock(), side, quantity, 'LMT', limit_price=price, tif=tif)
        elif kind == 'expressive MKT':
            result = await trader.place_expressive_order(
                _stock(), side, quantity, {'order_type': 'MARKET', 'tif': tif}, algo_name='orb_x', client_intent_id='wire-1')
        elif kind == 'expressive LMT':
            result = await trader.place_expressive_order(
                _stock(), side, quantity, {'order_type': 'LIMIT', 'limit_price': price, 'tif': tif},
                algo_name='orb_x', client_intent_id='wire-1')
        else:
            observable = await trader.place_order_simple(
                _stock(), Action.SELL if side == 'SELL' else Action.BUY, None, quantity,
                None if kind == 'simple MKT' else price, kind == 'simple MKT', 0.0, client_intent_id='wire-1')
            trade = await asyncio.wait_for(observable, 5.0)
            result = type('Result', (), {'is_success': lambda self: True, 'error': None, 'obj': trade})()
        assert result.is_success(), result.error
        return gateway.place_requests(), ib.trades()
    finally:
        close_trader(trader)


class TestWhatWasDecidedIsWhatWasSent:
    @settings(max_examples=60, deadline=None)
    @given(kind=_KIND, side=st.sampled_from(['SELL', 'BUY']), quantity=_QUANTITY, price=_PRICE, percent=_PERCENT,
           tif=st.sampled_from(['DAY', 'GTC']))
    def test_quantity_prices_time_in_force_and_account_reach_the_wire_as_decided(
            self, kind, side, quantity, price, percent, tif):
        with tempfile.TemporaryDirectory() as tmp:
            requests, trades = asyncio.run(_send_one(Path(tmp), kind, side, quantity, price, percent, tif))
        request, = requests
        order = request.order
        # the instrument and the side
        assert request.contract.conId == 100 and request.contract.exchange == 'SMART'
        assert order.action == side
        # the quantity, to the digit: the float through its printed form, never its binary expansion
        assert _PLAIN_NUMBER.match(order.totalQuantity), order.totalQuantity
        assert Decimal(order.totalQuantity) == Decimal(repr(quantity))
        # the prices: exactly the float decided, in the field its order type reads, and no other
        expected = {
            'STP': dict(auxPrice=price), 'TRAIL %': dict(trailingPercent=percent), 'TRAIL amount': dict(auxPrice=price),
            'LMT': dict(lmtPrice=price), 'expressive MKT': {}, 'expressive LMT': dict(lmtPrice=price),
            'simple MKT': {}, 'simple LMT': dict(lmtPrice=price),
        }[kind]
        for field in ('lmtPrice', 'auxPrice', 'trailingPercent', 'trailStopPrice'):
            if field in expected:
                assert order.HasField(field) and getattr(order, field) == expected[field], (field, getattr(order, field))
            else:
                assert not order.HasField(field), (field, getattr(order, field))
        assert order.orderType == {'STP': 'STP', 'TRAIL %': 'TRAIL', 'TRAIL amount': 'TRAIL', 'LMT': 'LMT',
                                   'expressive MKT': 'MKT', 'expressive LMT': 'LMT',
                                   'simple MKT': 'MKT', 'simple LMT': 'LMT'}[kind]
        # a time in force is stated (TWS rejects an order without one: 10052), and it is the one asked for
        assert order.tif == ('DAY' if kind.startswith('simple') else tif)
        # the account is the pinned one, and this is an order, not a preview
        assert order.account == ACCOUNT
        assert order.whatIf is False and order.transmit is True
        # what ib_async holds for the order agrees with what it wrote
        trade, = trades
        assert type(trade.order.totalQuantity) is Decimal and trade.order.totalQuantity == Decimal(order.totalQuantity)

    @pytest.mark.parametrize('reserved', [40, 33.3333])
    @pytest.mark.asyncio
    async def test_a_clamped_quantity_goes_out_as_the_number_the_clamp_computed(self, stack, reserved):
        # Another owner's working SELL holds part of 100 shares: the close is
        # clamped to what is left. That number is computed in floats
        # (held - reserved); what goes on the wire, and onto the Order, is
        # that float through its printed form - the same number, as a Decimal.
        # (Nothing rounds it to the contract's size increment: 100 - 33.3333
        # is 66.66669999999999 in floats, and that is what is sent.)
        trader, ib, gateway = stack(held=100)
        gateway.acknowledge_orders('Submitted')
        foreign = await trader.place_standalone_order(
            _stock(), 'SELL', reserved, 'LMT', limit_price=12, order_ref='orb_other')
        assert foreign.is_success(), foreign.error

        result = await trader.place_expressive_order(
            _stock(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb_x', client_intent_id='clamped')

        assert result.is_success(), result.error
        clamped = 100.0 - float(reserved)
        last = gateway.place_requests()[-1]
        assert last.order.orderType == 'MKT'
        assert _PLAIN_NUMBER.match(last.order.totalQuantity), last.order.totalQuantity
        assert Decimal(last.order.totalQuantity) == Decimal(repr(clamped))
        assert gateway.cancel_requests() == []                 # the other owner's order was not touched
        closing = [t for t in ib.trades() if t.order.orderType == 'MKT'][0]
        assert type(closing.order.totalQuantity) is Decimal
        assert closing.order.totalQuantity == Decimal(repr(clamped))
