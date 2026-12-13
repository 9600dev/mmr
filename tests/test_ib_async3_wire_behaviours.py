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

The last three classes say what reaches the wire, order path by order path:
for the orders MMR builds, driven through the real chokepoint and the real
``IB.placeOrder``, the quantity and the prices on the wire are the decimals
decided, a time in force is stated, and the account is the pinned one. The
orders are the eight kinds of exit on each side, the protective legs of an
entry that opens a position, the server resize's trim and the stop that is put
back after a rejected replacement. The exits are stated twice - as a property
over the numbers, and as a table of numbers that a rounding would change,
because a number rounded on one path is otherwise seen only by the run that
happens to draw it there; the rest as tables of such numbers. The first of
the three classes hands the orders to the Trader's methods; the second hands
them to the RPC order entries above those methods, which is where every
caller's order comes in - and where a number can be changed before the Trader
has seen it; the third hands them to the SDK methods above the entries, on
the caller's side of the RPC, for the orders whose numbers nothing else held
there (a protective order, an approved proposal, the emergency close, a
resize).
"""
import asyncio
import logging
import os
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
from trader.trading.order_reference import split_order_reference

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
    st.floats(min_value=0.0001, max_value=99_999, allow_nan=False, allow_infinity=False),
)
_PERCENT = st.one_of(
    st.decimals(min_value=Decimal('0.1'), max_value=Decimal('50'), places=2).map(float),
    st.floats(min_value=0.1, max_value=50, allow_nan=False, allow_infinity=False),
)
# The eight ways MMR sends an exit: the standalone protective orders (a stop,
# a trail by percent or by amount, a limit), the expressive path and the
# direct ("simple") path, each as a market and as a limit order.
_KINDS = ('STP', 'TRAIL %', 'TRAIL amount', 'LMT', 'expressive MKT', 'expressive LMT', 'simple MKT', 'simple LMT')
_SIDES = ('SELL', 'BUY')
_TIFS = ('DAY', 'GTC')
_PLAIN_NUMBER = re.compile(r'^\d+(\.\d+)?$')

# What no run leaves to chance. A number rounded on ONE order path is seen
# only by an example that is on that path AND carries a number the rounding
# changes, and whether sixty draws hold one is luck: a price with two decimals
# passes through `round(price, 2)` unharmed, and a limit price rounded to
# cents on the direct path alone passed seven seeded runs in twenty while kind
# and side were draws too. So every path - kind, side and, where the caller
# chooses it, the time in force - is sent with four rows of numbers:
_TYPED = (137.1234, 12.3456, 7.25)                  # as typed: shares; a price or a trail amount; a trailing percent
_COMPUTED = (100 - 33.3333, 0.1 + 0.2, 1.1 * 3)     # as arithmetic leaves them: 66.66669999999999, 0.30000000000000004,
#                                                     3.3000000000000003
_LARGE = (12345.678, 4321.0987, 37.125)             # the same digits behind four and five figures
_SMALL = (0.4567, 0.0067, 0.15)                     # under one share, under one cent, under one percent: what a FLOOR
#                                                     lifts (`max(price, 0.01)`, "at least one share") and no row
#                                                     above can show
_ROWS = {'typed': _TYPED, 'computed': _COMPUTED, 'large': _LARGE, 'small': _SMALL}
# The direct path takes no time in force from its caller (it states DAY).
_EVERY_PATH = [(kind, side, tif) for kind in _KINDS for side in _SIDES
               for tif in (_TIFS[:1] if kind.startswith('simple') else _TIFS)]

# ... and the legs of an entry that opens: (shares, the entry's limit, a price
# above it, a price below it, a trailing percent, a trailing amount). The gate
# values an opening at shares x price and allows a tenth of the account
# (10,000), so the row of large prices is a little over one share.
_LEG_ROWS = {
    'typed': (37.1234, 12.3456, 14.5678, 9.8765, 7.25, 1.2345),
    'computed': (100 - 33.3333, 1.1 * 3, 1.1 * 3 * 1.1, 0.1 + 0.2, 1.1 * 3, 0.1 + 0.2),
    'large': (1.2345, 4321.0987, 4567.8912, 4012.3456, 37.125, 1234.5678),
    'small': (0.4567, 0.0567, 0.0789, 0.0067, 0.15, 0.0061),
}
_LEG_KINDS = ('bracket', 'stop-loss leg', 'trailing leg %', 'trailing leg amount')
_EVERY_LEG_PATH = [(kind, side, tif) for kind in _LEG_KINDS for side in _SIDES for tif in _TIFS]

# The two tables are kept out of the mutation oracle. They vary only the
# numbers the order construction sites write - code in trading_runtime.py and
# executioner.py, none of it in the mutation scope - on sends the property
# makes on every path anyway; under mutmut they would add their seconds to the
# tests behind every surviving mutant of order_lifecycle, order_structure and
# ib_compat and constrain none. The property keeps there the sixty examples
# it had before kind and side became parameters: four on each of sixteen paths.
# (The two classes that hand the same orders in further up - to the RPC
# entries, to the SDK - are kept out as well: what they add is
# trader_service_api.py and sdk.py, neither of them in the scope.)
_UNDER_MUTMUT = 'MUTANT_UNDER_TEST' in os.environ
not_in_the_mutation_oracle = pytest.mark.skipif(
    _UNDER_MUTMUT, reason='order construction sites outside the mutation scope; not under mutmut')


def _position_record():
    """The held instrument as a caller of the RPC API holds it: a position
    record - no exchange, its listing in ``primaryExchange``."""
    return Stock('AUDIT', '', 'USD', conId=100, primaryExchange='NYSE')


# The RPC entry each kind of exit comes in through, one call above the
# Trader's method of the same name.
_RPC_ENTRY_OF = {
    'STP': 'place_standalone_order', 'TRAIL %': 'place_standalone_order', 'TRAIL amount': 'place_standalone_order',
    'LMT': 'place_standalone_order',
    'expressive MKT': 'place_expressive_order', 'expressive LMT': 'place_expressive_order',
    'simple MKT': 'place_order_simple', 'simple LMT': 'place_order_simple',
}
_RPC_INTENT = 'wire-rpc'


async def _through_its_rpc_entry(api, kind, side, quantity, price, percent, tif, owner):
    """The exit of ``kind`` handed to the RPC entry its callers use, as they
    hand it over: a position record, the side as text, the caller's intent
    id, and - when ``owner`` is given - the name of the strategy that owns
    the order (left out, the entry's own default stands)."""
    contract, entry = _position_record(), _RPC_ENTRY_OF[kind]
    if entry == 'place_standalone_order':
        terms = {'STP': dict(aux_price=price), 'TRAIL %': dict(trailing_percent=percent),
                 'TRAIL amount': dict(aux_price=price), 'LMT': dict(limit_price=price)}[kind]
        named = {} if owner is None else {'order_ref': owner}
        return await api.place_standalone_order(
            contract, side, quantity, kind.split()[0], tif=tif, client_intent_id=_RPC_INTENT, **terms, **named)
    named = {} if owner is None else {'algo_name': owner}
    if entry == 'place_expressive_order':
        spec = {'order_type': 'MARKET', 'tif': tif} if kind == 'expressive MKT' else {
            'order_type': 'LIMIT', 'limit_price': price, 'tif': tif}
        return await api.place_expressive_order(contract, side, quantity, spec, client_intent_id=_RPC_INTENT, **named)
    return await api.place_order_simple(
        contract, side, None, quantity, None if kind == 'simple MKT' else price,
        market_order=kind == 'simple MKT', client_intent_id=_RPC_INTENT, **named)


async def _send_one(tmp, kind, side, quantity, price, percent, tif, *, through_rpc=False, owner=None):
    """Place one exit of ``kind`` through the real stack; return the frames written for it.

    ``through_rpc`` hands it to the RPC order entry (``TraderServiceApi``)
    instead of the Trader's method behind that entry."""
    held = 1_000_000 if side == 'SELL' else -1_000_000
    trader, ib, gateway = trader_on_real_ib(tmp, held=held)
    trader.ACCEPTANCE_TIMEOUT_S = 2.0
    gateway.acknowledge_orders('PreSubmitted')
    try:
        if through_rpc:
            result = await _through_its_rpc_entry(
                TraderServiceApi(trader), kind, side, quantity, price, percent, tif, owner)
        elif kind == 'STP':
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


async def _send_opening(tmp, kind, side, quantity, entry, target, stop, percent, amount, tif, *, through_rpc=False):
    """Place one LIMIT entry that OPENS a position, with the protective legs
    of ``kind``, through the real stack; return the frames written for it.

    ``through_rpc`` hands it to the expressive RPC entry instead of the
    Trader's method behind it (the two take the same arguments)."""
    from trader.trading.risk_gate import RiskGate, RiskLimits
    trader, ib, gateway = trader_on_real_ib(tmp, held=0)
    trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)       # an opening order needs a gate to say yes
    gateway.acknowledge_orders('Submitted')
    spec = {'order_type': 'LIMIT', 'limit_price': entry, 'tif': tif, **{
        'bracket': dict(exit_type='BRACKET', take_profit_price=target, stop_loss_price=stop),
        'stop-loss leg': dict(exit_type='STOP_LOSS', stop_loss_price=stop),
        'trailing leg %': dict(exit_type='TRAILING_STOP', trailing_stop_percent=percent),
        'trailing leg amount': dict(exit_type='TRAILING_STOP', trailing_stop_amount=amount),
    }[kind]}
    try:
        door = TraderServiceApi(trader) if through_rpc else trader
        result = await door.place_expressive_order(
            _stock(), side, quantity, spec, algo_name='orb_x', client_intent_id='wire-legs')
        assert result.is_success(), result.error
        return gateway.place_requests(), ib.trades()
    finally:
        close_trader(trader)


def _assert_sent_as_decided(requests, trades, kind, side, quantity, price, percent, tif):
    """The frames written for one exit of ``kind`` are ONE order, and it says
    what was decided: the side, the quantity and the prices to the digit, the
    time in force asked for and the pinned account."""
    request, = requests
    order = request.order
    # the instrument and the side
    assert request.contract.conId == 100 and request.contract.exchange == 'SMART'
    assert order.action == side
    # the quantity, to the digit: the float through its printed form, never its binary expansion
    assert _PLAIN_NUMBER.match(order.totalQuantity), order.totalQuantity
    assert Decimal(order.totalQuantity) == Decimal(repr(quantity)), (
        f'{kind} {side}: {quantity!r} was decided and {order.totalQuantity} is on the wire')
    # the prices: exactly the float decided, in the field its order type reads, and no other
    expected = {
        'STP': dict(auxPrice=price), 'TRAIL %': dict(trailingPercent=percent), 'TRAIL amount': dict(auxPrice=price),
        'LMT': dict(lmtPrice=price), 'expressive MKT': {}, 'expressive LMT': dict(lmtPrice=price),
        'simple MKT': {}, 'simple LMT': dict(lmtPrice=price),
    }[kind]
    for field in ('lmtPrice', 'auxPrice', 'trailingPercent', 'trailStopPrice'):
        if field in expected:
            assert order.HasField(field) and getattr(order, field) == expected[field], (
                f'{kind} {side}: {field} {expected[field]!r} was decided and {getattr(order, field)!r} is on the wire')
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
    # what ib_async holds for the order agrees with what it wrote: the quantity ...
    trade, = trades
    assert type(trade.order.totalQuantity) is Decimal and trade.order.totalQuantity == Decimal(order.totalQuantity)
    # ... and each price, as the Decimal of the float decided (a restore re-sends a copy of this record)
    for field, decided in expected.items():
        held = getattr(trade.order, field)
        assert type(held) is Decimal and held == Decimal(repr(decided)), (field, held, decided)


def _assert_legs_sent_as_decided(requests, trades, kind, side, quantity, entry, target, stop, percent, amount, tif):
    """The frames written for one LIMIT entry that opens, with the legs of
    ``kind``: the entry and each leg say what was decided for them."""
    other_side = 'SELL' if side == 'BUY' else 'BUY'
    expected = [('LMT', side, dict(lmtPrice=entry), tif)] + {
        'bracket': [('LMT', other_side, dict(lmtPrice=target), 'GTC'), ('STP', other_side, dict(auxPrice=stop), 'GTC')],
        'stop-loss leg': [('STP', other_side, dict(auxPrice=stop), 'GTC')],
        'trailing leg %': [('TRAIL', other_side, dict(trailingPercent=percent), 'GTC')],
        'trailing leg amount': [('TRAIL', other_side, dict(auxPrice=amount), 'GTC')],
    }[kind]
    assert [(r.order.orderType, r.order.action) for r in requests] == [(kind_, action) for kind_, action, _, _ in expected]
    by_id = {trade.order.orderId: trade.order for trade in trades}
    for position, (request, (_, _, prices, leg_tif)) in enumerate(zip(requests, expected)):
        order = request.order
        assert _PLAIN_NUMBER.match(order.totalQuantity), order.totalQuantity
        assert Decimal(order.totalQuantity) == Decimal(repr(quantity)), (
            f'{kind} {side}, order {position}: {quantity!r} was decided and {order.totalQuantity} is on the wire')
        for field in ('lmtPrice', 'auxPrice', 'trailingPercent', 'trailStopPrice'):
            if field in prices:
                assert order.HasField(field) and getattr(order, field) == prices[field], (
                    f'{kind} {side}, order {position}: {field} {prices[field]!r} was decided and '
                    f'{getattr(order, field)!r} is on the wire')
                held = getattr(by_id[request.orderId], field)
                assert type(held) is Decimal and held == Decimal(repr(prices[field])), (field, held)
            else:
                assert not order.HasField(field), (position, field, getattr(order, field))
        # a leg outlives the session whatever the entry asked for; the entry is what was asked for
        assert order.tif == leg_tif
        assert order.account == ACCOUNT and order.whatIf is False
        # every order but the last is staged, and every leg hangs off the entry
        assert order.transmit is (position == len(requests) - 1)
        assert order.parentId == (0 if position == 0 else requests[0].orderId)


class TestWhatWasDecidedIsWhatWasSent:
    """Stated per order path. The kind of order and its side are pytest
    parameters, so every run sends every path; Hypothesis draws only the
    numbers and the time in force. The table under it is the part no run
    leaves to chance (see ``_ROWS`` above)."""

    @pytest.mark.parametrize('side', _SIDES)
    @pytest.mark.parametrize('kind', _KINDS)
    @settings(max_examples=4 if _UNDER_MUTMUT else 15, deadline=None)
    @given(quantity=_QUANTITY, price=_PRICE, percent=_PERCENT, tif=st.sampled_from(_TIFS))
    def test_quantity_prices_time_in_force_and_account_reach_the_wire_as_decided(
            self, kind, side, quantity, price, percent, tif):
        with tempfile.TemporaryDirectory() as tmp:
            requests, trades = asyncio.run(_send_one(Path(tmp), kind, side, quantity, price, percent, tif))
        _assert_sent_as_decided(requests, trades, kind, side, quantity, price, percent, tif)

    @not_in_the_mutation_oracle
    @pytest.mark.parametrize('quantity, price, percent', list(_ROWS.values()), ids=list(_ROWS))
    @pytest.mark.parametrize('kind, side, tif', _EVERY_PATH, ids=[' '.join(path) for path in _EVERY_PATH])
    def test_on_every_path_a_number_that_rounding_would_change_goes_out_unchanged(
            self, tmp_path, kind, side, tif, quantity, price, percent):
        requests, trades = asyncio.run(_send_one(tmp_path, kind, side, quantity, price, percent, tif))
        _assert_sent_as_decided(requests, trades, kind, side, quantity, price, percent, tif)

    def test_the_rows_are_numbers_that_rounding_changes(self):
        # What makes the table above an answer to "rounded on one path": the
        # typed and the large row lose digits to cents (a percent: to one
        # place; a quantity: to whole shares) ...
        for quantity, price, percent in (_TYPED, _LARGE):
            assert round(quantity, 2) != quantity and round(price, 2) != price and round(percent, 1) != percent
            assert int(quantity) != quantity
        assert all(number >= 1000 for number in _LARGE[:2]) and all(number < 1000 for number in _TYPED)
        # ... and the computed row to any rounding short of the float itself:
        # to any number of places up to thirteen, to six significant digits
        # (`:g`, how MMR prints a quantity), to a fixed four places, down to a cent.
        for number in _COMPUTED:
            assert all(round(number, places) != number for places in range(14)), number
            assert float(f'{number:g}') != number and float(f'{number:.4f}') != number
            assert int(number * 100) / 100 != number
        # ... and the small row to a FLOOR - at least one share, one cent, one percent - which lifts each of
        # its numbers and leaves the three rows above alone (it loses digits to a rounding as well)
        floors = (1.0, 0.01, 1.0)
        assert all(number < floor for number, floor in zip(_SMALL, floors))
        assert all(number >= floor for row in (_TYPED, _COMPUTED, _LARGE) for number, floor in zip(row, floors))
        quantity, price, percent = _SMALL
        assert round(quantity, 2) != quantity and round(price, 2) != price and 0 < round(percent, 1) != percent
        # and none of them rounds to nothing: a zero price or quantity is refused before the wire, which
        # would fail the table for another reason than the one it is there for
        assert all(round(number, 2) > 0 for row in _ROWS.values() for number in row)
        # the legs' rows: a bracket that is a valid one (or the legs are refused, not sent), in which
        # every number loses digits to cents and the percent to one place
        for quantity, entry, above, below, percent, amount in _LEG_ROWS.values():
            assert 0 < below < entry < above
            assert all(0 < round(number, 2) != number for number in (quantity, entry, above, below, amount))
            assert round(percent, 1) != percent
        # ... with a row whose every price has four figures before the point, and one in which a stop and a
        # trailing amount are under a cent, the shares under one and the percent under one
        assert all(number >= 1000 for number in _LEG_ROWS['large'][1:4] + _LEG_ROWS['large'][5:])
        quantity, _entry, _above, below, percent, amount = _LEG_ROWS['small']
        assert quantity < 1 and below < 0.01 and amount < 0.01 and 0 < round(percent, 1) != percent < 1
        # every path is in the table: each kind on both sides, and with both
        # times in force wherever the caller states one
        assert {(kind, side) for kind, side, _ in _EVERY_PATH} == {(kind, side) for kind in _KINDS for side in _SIDES}
        assert {(kind, tif) for kind, _, tif in _EVERY_PATH} == (
            {(kind, tif) for kind in _KINDS[:6] for tif in _TIFS} | {('simple MKT', 'DAY'), ('simple LMT', 'DAY')})

    # The other orders MMR builds: the protective legs of an entry that OPENS (a take-profit and a
    # stop, a stop alone, a trailing stop by percent or by amount). Each is a constructor of its own
    # in the expressive path, with a price of its own.
    @not_in_the_mutation_oracle
    @pytest.mark.parametrize('numbers', list(_LEG_ROWS.values()), ids=list(_LEG_ROWS))
    @pytest.mark.parametrize('kind, side, tif', _EVERY_LEG_PATH, ids=[' '.join(path) for path in _EVERY_LEG_PATH])
    def test_the_legs_of_an_opening_order_carry_their_numbers_unchanged(self, tmp_path, kind, side, tif, numbers):
        quantity, entry, above, below, percent, amount = numbers
        target, stop = (above, below) if side == 'BUY' else (below, above)      # a short's bracket is mirrored
        requests, trades = asyncio.run(_send_opening(tmp_path, kind, side, quantity, entry, target, stop, percent, amount, tif))
        _assert_legs_sent_as_decided(requests, trades, kind, side, quantity, entry, target, stop, percent, amount, tif)

    @pytest.mark.parametrize('held, target', [(100, 33.3333), (-250, -112.8766)], ids=['a long', 'a short'])
    @pytest.mark.asyncio
    async def test_a_resize_trim_goes_out_as_the_number_the_plan_computed(self, stack, held, target):
        # The last order MMR builds itself: the server resize's market order for the difference between
        # the position and the target. That difference is computed in floats (100 - 33.3333 is
        # 66.66669999999999) and is what goes out, on the side that reduces, for the day.
        trader, ib, gateway = stack(held=held)
        gateway.acknowledge_orders('Submitted')

        result = await trader.resize_position(_stock(), target)

        assert result.is_success(), result.error
        request, = gateway.place_requests()
        order = request.order
        trim = abs(float(held) - target)
        assert round(trim, 2) != trim                           # a number a rounding would change
        assert (order.orderType, order.action) == ('MKT', 'SELL' if held > 0 else 'BUY')
        assert _PLAIN_NUMBER.match(order.totalQuantity), order.totalQuantity
        assert Decimal(order.totalQuantity) == Decimal(repr(trim)), (
            f'a trim of {trim!r} was decided and {order.totalQuantity} is on the wire')
        assert not [field for field in ('lmtPrice', 'auxPrice', 'trailingPercent', 'trailStopPrice') if order.HasField(field)]
        assert (order.tif, order.account, order.whatIf, order.transmit) == ('DAY', ACCOUNT, False, True)
        assert result.obj['order_ids'] == [request.orderId]
        trade, = ib.trades()
        assert type(trade.order.totalQuantity) is Decimal and trade.order.totalQuantity == Decimal(repr(trim))

    @pytest.mark.asyncio
    async def test_a_stop_put_back_goes_out_for_what_remained_of_it_at_its_old_trigger(self, stack):
        # ... and the one order MMR sends without building it: the stop it re-places when the order that
        # displaced it is rejected - a copy of the old order with the quantity rewritten. A stop for
        # 137.1234 shares at 8.3756 has filled 40.4321; what goes back is 96.6913 at 8.3756, to the digit.
        trader, ib, gateway = stack(held=137.1234)

        def answer(request):
            if request.order.orderType == 'TRAIL':
                gateway.error(request.orderId, 321, "Error validating request.-'bN' : cause - Missing order exchange")
            else:
                gateway.accept(request.orderId, 'PreSubmitted')
        gateway.on_place = answer
        stop = await trader.place_standalone_order(_stock(), 'SELL', 137.1234, 'STP', aux_price=8.3756)
        assert stop.is_success(), stop.error
        stop_id = stop.obj.order.orderId
        gateway.status(stop_id, 'PreSubmitted', filled='40.4321', remaining='96.6913')
        gateway.position(trader.ib_account, _stock(), '96.6913')
        gateway.on_cancel = lambda order_id: gateway.status(order_id, 'Cancelled', filled='40.4321', remaining='96.6913')

        result = await trader.place_standalone_order(_stock(), 'SELL', 96.6913, 'TRAIL', trailing_percent=4.25)

        assert not result.is_success() and 're-placed' in result.error, result.error
        sent = gateway.place_requests()
        assert [request.order.orderType for request in sent] == ['STP', 'TRAIL', 'STP']
        again = sent[2].order
        assert _PLAIN_NUMBER.match(again.totalQuantity), again.totalQuantity
        assert Decimal(again.totalQuantity) == Decimal('96.6913'), (
            f'96.6913 shares remained of the stop and {again.totalQuantity} were put back')
        assert again.auxPrice == 8.3756 and not again.HasField('lmtPrice') and not again.HasField('trailingPercent')
        assert (again.action, again.tif, again.account, again.transmit) == ('SELL', 'GTC', ACCOUNT, True)
        assert [(t.order.orderType, t.order.totalQuantity) for t in ib.openTrades()] == [('STP', Decimal('96.6913'))]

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


# ---------------------------------------------------------------------------
# One call up: the RPC order entries
# ---------------------------------------------------------------------------

# The Trader's doors for an order. Whatever sends one - the CLI, the SDK, the
# auto-executor, the dashboard - comes into the trading service through an RPC
# endpoint that hands it to one of these four.
# (tests/test_rpc_surface_classification.py holds the whole RPC surface to
# its table; what is read here is which endpoints of it carry an order's
# numbers.)
_TRADER_ORDER_DOORS = ('place_standalone_order', 'place_expressive_order', 'place_order_simple', 'resize_position')
# The executor names the strategy that owns an order on every order it sends;
# `mmr protect`, `mmr close` and `mmr buy` name nobody.
_OWNERS = {'named by its owner': 'orb_x', 'not named': None}


def _rpc_endpoints_that_hand_the_trader_an_order():
    """Read from the source of ``TraderServiceApi``: the ``@rpcmethod``s in
    which ``self.trader.<one of the order doors>`` occurs."""
    import ast
    import inspect

    from trader.messaging import trader_service_api
    api = next(node for node in ast.parse(inspect.getsource(trader_service_api)).body
               if isinstance(node, ast.ClassDef) and node.name == 'TraderServiceApi')
    found = set()
    for method in api.body:
        if not isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if not any(isinstance(decorator, ast.Name) and decorator.id == 'rpcmethod' for decorator in method.decorator_list):
            continue
        if any(isinstance(node, ast.Attribute) and node.attr in _TRADER_ORDER_DOORS
               and isinstance(node.value, ast.Attribute) and node.value.attr == 'trader'
               for node in ast.walk(method)):
            found.add(method.name)
    return found


def _assert_names_its_intent_and_its_owner(order, owner):
    """The order carries the intent id its caller gave (what a retry of the
    same request is recognised by) and, when the caller named the strategy
    that owns it, that name (what its fill is attributed by)."""
    named, intent = split_order_reference(order.orderRef)
    assert intent == _RPC_INTENT, order.orderRef
    if owner is not None:
        assert named == owner, order.orderRef


def _assert_one_market_order(gateway, ib, side, quantity):
    """The one frame written is a market order of ``side`` for ``quantity``
    to the digit, for the day, on the pinned account."""
    request, = gateway.place_requests()
    order = request.order
    assert (request.contract.conId, request.contract.exchange) == (100, 'SMART')
    assert (order.orderType, order.action) == ('MKT', side)
    assert _PLAIN_NUMBER.match(order.totalQuantity), order.totalQuantity
    assert Decimal(order.totalQuantity) == Decimal(repr(quantity)), (
        f'{side} {quantity!r} was decided and {order.totalQuantity} is on the wire')
    assert not [field for field in ('lmtPrice', 'auxPrice', 'trailingPercent', 'trailStopPrice') if order.HasField(field)]
    assert (order.tif, order.account, order.whatIf, order.transmit) == ('DAY', ACCOUNT, False, True)
    trade, = ib.trades()
    assert type(trade.order.totalQuantity) is Decimal and trade.order.totalQuantity == Decimal(repr(quantity))
    return request


@not_in_the_mutation_oracle
class TestWhatAnRpcOrderEntryWasHandedIsWhatWasSent:
    """One call above the Trader's methods. The class above calls the Trader,
    so a number changed in an RPC ENTRY - a stop's trigger rounded to cents
    in ``place_standalone_order``, which every ``mmr protect --stop`` and
    every executor stop passes through - reached the wire changed with every
    test above passing. Here the same orders are handed to the entries, as
    their callers hand them over (a position record, the side as text, an
    intent id, the owner's name or none), and held to the same statement
    with the same rows of numbers: what the entry was handed is what was
    sent. Two entries also work a number out themselves - the emergency
    close its quantity, the direct entry the shares an amount buys when
    proposals are required - and that number is held to the digit too."""

    def test_the_entries_sent_through_here_are_every_rpc_endpoint_that_hands_the_trader_an_order(self):
        # The eight kinds of exit come in through three entries; the resize and the emergency close have
        # a test of their own below. An endpoint added tomorrow that places an order is one more place a
        # number can be changed on its way in: it fails here until it is sent through as well.
        assert set(_RPC_ENTRY_OF) == set(_KINDS)
        sent_through = set(_RPC_ENTRY_OF.values()) | {'resize_position', 'emergency_close_position'}
        assert _rpc_endpoints_that_hand_the_trader_an_order() == sent_through

    @pytest.mark.parametrize('owner', list(_OWNERS.values()), ids=list(_OWNERS))
    @pytest.mark.parametrize('quantity, price, percent', list(_ROWS.values()), ids=list(_ROWS))
    @pytest.mark.parametrize('kind, side, tif', _EVERY_PATH, ids=[' '.join(path) for path in _EVERY_PATH])
    def test_on_every_path_what_the_entry_was_handed_goes_out_unchanged(
            self, tmp_path, kind, side, tif, quantity, price, percent, owner):
        requests, trades = asyncio.run(_send_one(
            tmp_path, kind, side, quantity, price, percent, tif, through_rpc=True, owner=owner))
        _assert_sent_as_decided(requests, trades, kind, side, quantity, price, percent, tif)
        _assert_names_its_intent_and_its_owner(requests[0].order, owner)

    @pytest.mark.parametrize('side', _SIDES)
    @pytest.mark.parametrize('kind', _KINDS)
    @settings(max_examples=10, deadline=None)
    @given(quantity=_QUANTITY, price=_PRICE, percent=_PERCENT, tif=st.sampled_from(_TIFS),
           owner=st.sampled_from(tuple(_OWNERS.values())))
    def test_whatever_the_numbers_the_entry_hands_them_on_as_they_are(
            self, kind, side, quantity, price, percent, tif, owner):
        with tempfile.TemporaryDirectory() as tmp:
            requests, trades = asyncio.run(_send_one(
                Path(tmp), kind, side, quantity, price, percent, tif, through_rpc=True, owner=owner))
        _assert_sent_as_decided(requests, trades, kind, side, quantity, price, percent, tif)
        _assert_names_its_intent_and_its_owner(requests[0].order, owner)

    # The execution spec of the expressive entry carries four more prices: the legs of an entry that opens.
    @pytest.mark.parametrize('numbers', list(_LEG_ROWS.values()), ids=list(_LEG_ROWS))
    @pytest.mark.parametrize('kind, side, tif', _EVERY_LEG_PATH, ids=[' '.join(path) for path in _EVERY_LEG_PATH])
    def test_the_legs_of_an_opening_order_go_out_as_the_expressive_entry_was_handed_them(
            self, tmp_path, kind, side, tif, numbers):
        quantity, entry, above, below, percent, amount = numbers
        target, stop = (above, below) if side == 'BUY' else (below, above)      # a short's bracket is mirrored
        requests, trades = asyncio.run(_send_opening(
            tmp_path, kind, side, quantity, entry, target, stop, percent, amount, tif, through_rpc=True))
        _assert_legs_sent_as_decided(requests, trades, kind, side, quantity, entry, target, stop, percent, amount, tif)
        for request in requests:
            assert split_order_reference(request.order.orderRef) == ('orb_x', 'wire-legs')

    # The resize entry is handed a TARGET; what goes out is the difference between the position and it.
    # The third target is one as a caller computes it (a third of a hundred: 33.333333333333336).
    @pytest.mark.parametrize('held, target', [(100, 33.3333), (-250, -112.8766), (137.1234, 100 / 3)],
                             ids=['a long', 'a short', 'a computed target'])
    @pytest.mark.asyncio
    async def test_a_resize_trims_by_the_difference_to_the_target_its_entry_was_handed(self, stack, held, target):
        trader, ib, gateway = stack(held=held)
        gateway.acknowledge_orders('Submitted')

        result = await TraderServiceApi(trader).resize_position(_position_record(), target, client_intent_id=_RPC_INTENT)

        assert result.is_success(), result.error
        trim = abs(float(held) - target)
        assert round(trim, 2) != trim                           # a number a rounding would change
        request = _assert_one_market_order(gateway, ib, 'SELL' if held > 0 else 'BUY', trim)
        assert split_order_reference(request.order.orderRef)[1] == _RPC_INTENT
        assert result.obj['order_ids'] == [request.orderId] and result.obj['target_quantity'] == target

    # The emergency close computes its quantity in the entry itself: what was asked for, or what is held
    # when that is less. Both to the digit - a position of 137.1234 shares, a short of 83.4321.
    @pytest.mark.parametrize('held, asked, sent', [
        ('137.1234', 37.1234, 37.1234), ('137.1234', 100 / 3, 100 / 3), ('137.1234', 500.0, 137.1234),
        ('-83.4321', 33.3333, 33.3333), ('-83.4321', 500.0, 83.4321),
    ], ids=['part of a long', 'a computed part of a long', 'more than the long', 'part of a short', 'more than the short'])
    @pytest.mark.asyncio
    async def test_an_emergency_close_goes_out_for_what_was_asked_and_never_for_more_than_is_held(
            self, stack, held, asked, sent):
        trader, ib, gateway = stack(held=held)
        gateway.acknowledge_orders('Submitted')

        result = await TraderServiceApi(trader).emergency_close_position(100, asked, 'orb_x', _RPC_INTENT)

        assert result.is_success(), result.error
        request = _assert_one_market_order(gateway, ib, 'SELL' if Decimal(held) > 0 else 'BUY', sent)
        assert split_order_reference(request.order.orderRef) == ('orb_x', _RPC_INTENT)

    # The direct entry is also handed AMOUNTS: money in the account's currency, turned into whole shares at
    # the quote (10 here, on both sides). 1,239.999 buys 123 shares and a fraction; the same amount rounded
    # to cents is 1,240.00 - and 124 shares. With `require_proposal_approval` on, the entry sizes the amount
    # ITSELF, to ask how much of the order opens a position (none of it here: a close needs no proposal),
    # and hands the Trader the shares instead of the money: the same sum, written a second time.
    @pytest.mark.parametrize('proposals_required', [False, True], ids=['sized by the Trader', 'sized by the entry'])
    @pytest.mark.parametrize('limit', [None, 12.3456], ids=['at the market', 'at a limit'])
    @pytest.mark.parametrize('side', _SIDES)
    @pytest.mark.asyncio
    async def test_an_amount_handed_to_the_direct_entry_is_the_amount_that_is_sized(
            self, stack, side, limit, proposals_required):
        trader, ib, gateway = stack(held=1_000_000 if side == 'SELL' else -1_000_000)
        trader.require_proposal_approval = proposals_required
        gateway.acknowledge_orders('Submitted')

        result = await TraderServiceApi(trader).place_order_simple(
            _position_record(), side, 1239.999, None, limit, market_order=limit is None, client_intent_id=_RPC_INTENT)

        assert result.is_success(), result.error
        request, = gateway.place_requests()
        order = request.order
        assert (order.action, order.orderType) == (side, 'MKT' if limit is None else 'LMT')
        assert _PLAIN_NUMBER.match(order.totalQuantity), order.totalQuantity
        assert Decimal(order.totalQuantity) == 123, (
            f'1239.999 at a quote of 10 is 123 whole shares and {order.totalQuantity} are on the wire')
        if limit is None:
            assert not order.HasField('lmtPrice')
        else:
            assert order.HasField('lmtPrice') and order.lmtPrice == limit
        assert (order.tif, order.account) == ('DAY', ACCOUNT)


# ---------------------------------------------------------------------------
# One call further up: the SDK
# ---------------------------------------------------------------------------

_PROTECTIVE_PATHS = [path for path in _EVERY_PATH if _RPC_ENTRY_OF[path[0]] == 'place_standalone_order']
_EXPRESSIVE_PATHS = [path for path in _EVERY_PATH if _RPC_ENTRY_OF[path[0]] == 'place_expressive_order']
# An entry that opens, with each kind of legs, on each side: a BUY for the day, a SELL till cancelled.
_APPROVED_LEG_PATHS = [(kind, side, 'DAY' if side == 'BUY' else 'GTC') for kind in _LEG_KINDS for side in _SIDES]


def _sdk_over(trader):
    """The production SDK (``trader.sdk.MMR``) with ``trader``'s own RPC API
    as its trader_service, in process: ``command_harness.sdk_over`` binds
    every call the SDK makes against the real endpoint's signature and runs
    the endpoint to completion. The held instrument is in the SDK's cache as
    a portfolio read leaves it, and in the Trader's catalogue (production's
    resolver over an in-memory universe) for the one caller that looks it up
    by conId."""
    from command_harness import Listing, catalogue, sdk_over
    record = _position_record()
    trader.universe_accessor = catalogue(
        (Listing(record.conId, record.symbol, 'SMART', record.primaryExchange, record.currency),))
    mmr, _recorded = sdk_over(TraderServiceApi(trader))
    mmr._contract_map[record.symbol] = record
    return mmr


def _send_protective_from_the_sdk(tmp, kind, side, quantity, price, percent, tif, owner):
    """One protective order of ``kind`` handed to ``MMR.place_protective_order``.
    Named, it is handed over as the executor hands its stop over (the
    strategy's name and the executor's own intent id); not named, as
    `mmr protect` does (neither: the SDK makes the intent id up). Returns
    the frames written for it."""
    held = 1_000_000 if side == 'SELL' else -1_000_000
    trader, ib, gateway = trader_on_real_ib(tmp, held=held)
    trader.ACCEPTANCE_TIMEOUT_S = 2.0
    gateway.acknowledge_orders('PreSubmitted')
    try:
        prices = dict(aux_price=0.0, limit_price=0.0, trailing_percent=0.0)        # `mmr protect` states all three
        prices.update({'STP': dict(aux_price=price), 'TRAIL %': dict(trailing_percent=percent),
                       'TRAIL amount': dict(aux_price=price), 'LMT': dict(limit_price=price)}[kind])
        named = {} if owner is None else dict(order_ref=owner, client_intent_id=_RPC_INTENT)
        result = _sdk_over(trader).place_protective_order(
            symbol='AUDIT', action=side, quantity=quantity, order_type=kind.split()[0], tif=tif,
            exchange='', currency='USD', con_id=100, **prices, **named)
        assert result.is_success(), result.error
        return gateway.place_requests(), ib.trades()
    finally:
        close_trader(trader)


def _approve_from_the_sdk(tmp, held, side, quantity, execution):
    """One proposal of the strategy ``orb_x`` - ``side`` ``quantity`` with
    the execution spec ``execution`` - stored as `propose` stores it and
    handed to ``MMR.approve``. Returns the frames written for it and the
    intent id the SDK gives its order."""
    from trader.data.proposal_store import ProposalStore
    from trader.trading.proposal import ExecutionSpec, TradeProposal
    from trader.trading.risk_gate import RiskGate, RiskLimits
    trader, ib, gateway = trader_on_real_ib(tmp, held=held)
    trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)       # an opening order needs a gate to say yes
    gateway.acknowledge_orders('Submitted')
    try:
        mmr = _sdk_over(trader)
        mmr._prop_store = ProposalStore(str(tmp / 'proposals.duckdb'))
        proposal_id = mmr._prop_store.add(TradeProposal(
            symbol='AUDIT', action=side, quantity=quantity, execution=ExecutionSpec(**execution),
            metadata={'con_id': 100, 'strategy': 'orb_x'}))
        result = mmr.approve(proposal_id)
        assert result.is_success(), result.error
        return gateway.place_requests(), ib.trades(), f'proposal:{proposal_id}'
    finally:
        close_trader(trader)


@not_in_the_mutation_oracle
class TestWhatTheSdkWasHandedIsWhatWasSent:
    """One call further up again, on the caller's side of the RPC: the SDK
    methods that hand an order to those entries - ``place_protective_order``
    (every `mmr protect`, every executor stop), ``approve`` (every proposal;
    the executor's opens and closes are proposals), ``emergency_close_position``
    and ``execute_resize_plan``. What the SDK hands the RPC is the subject of
    the files on tests/command_harness.py and of the approve pipeline's spec,
    and for ``buy`` / ``sell`` they hold it with numbers that have digits.
    For a protective order they ask for a stop at 120, a take-profit at 180
    and a trail of 8, and a proposal's prices are all drawn through a
    rounding to cents - numbers a rounding leaves alone: the stop's trigger
    rounded to cents in ``place_protective_order``, or a proposal's prices
    in ``approve``, passed every test that reaches the method. So these
    orders are sent from the SDK method itself - the production ``MMR``, the
    real RPC entry, the real stack, the wire - and the emergency close and
    the resize plan with them."""

    @pytest.mark.parametrize('owner', list(_OWNERS.values()), ids=list(_OWNERS))
    @pytest.mark.parametrize('quantity, price, percent', list(_ROWS.values()), ids=list(_ROWS))
    @pytest.mark.parametrize('kind, side, tif', _PROTECTIVE_PATHS, ids=[' '.join(path) for path in _PROTECTIVE_PATHS])
    def test_a_protective_order_goes_out_as_the_sdk_was_handed_it(
            self, tmp_path, kind, side, tif, quantity, price, percent, owner):
        requests, trades = _send_protective_from_the_sdk(tmp_path, kind, side, quantity, price, percent, tif, owner)
        _assert_sent_as_decided(requests, trades, kind, side, quantity, price, percent, tif)
        named, intent = split_order_reference(requests[0].order.orderRef)
        if owner is None:
            assert named == '' and intent.startswith('protective:'), requests[0].order.orderRef
        else:
            assert (named, intent) == (owner, _RPC_INTENT), requests[0].order.orderRef

    # A proposal that CLOSES: what was reviewed - the quantity, the limit, the time in force - is what goes out.
    @pytest.mark.parametrize('quantity, price, percent', list(_ROWS.values()), ids=list(_ROWS))
    @pytest.mark.parametrize('kind, side, tif', _EXPRESSIVE_PATHS, ids=[' '.join(path) for path in _EXPRESSIVE_PATHS])
    def test_an_approved_proposal_that_closes_goes_out_as_it_was_stored(
            self, tmp_path, kind, side, tif, quantity, price, percent):
        execution = dict(order_type='MARKET', tif=tif) if kind == 'expressive MKT' else dict(
            order_type='LIMIT', limit_price=price, tif=tif)
        requests, trades, intent = _approve_from_the_sdk(
            tmp_path, 1_000_000 if side == 'SELL' else -1_000_000, side, quantity, execution)
        _assert_sent_as_decided(requests, trades, kind, side, quantity, price, percent, tif)
        assert split_order_reference(requests[0].order.orderRef) == ('orb_x', intent)

    # ... and one that OPENS, with its legs.
    @pytest.mark.parametrize('numbers', list(_LEG_ROWS.values()), ids=list(_LEG_ROWS))
    @pytest.mark.parametrize('kind, side, tif', _APPROVED_LEG_PATHS, ids=[' '.join(path) for path in _APPROVED_LEG_PATHS])
    def test_an_approved_proposal_that_opens_goes_out_with_the_legs_it_was_stored_with(
            self, tmp_path, kind, side, tif, numbers):
        quantity, entry, above, below, percent, amount = numbers
        target, stop = (above, below) if side == 'BUY' else (below, above)      # a short's bracket is mirrored
        execution = dict(order_type='LIMIT', limit_price=entry, tif=tif, **{
            'bracket': dict(exit_type='BRACKET', take_profit_price=target, stop_loss_price=stop),
            'stop-loss leg': dict(exit_type='STOP_LOSS', stop_loss_price=stop),
            'trailing leg %': dict(exit_type='TRAILING_STOP', trailing_stop_percent=percent),
            'trailing leg amount': dict(exit_type='TRAILING_STOP', trailing_stop_amount=amount),
        }[kind])
        requests, trades, intent = _approve_from_the_sdk(tmp_path, 0, side, quantity, execution)
        _assert_legs_sent_as_decided(requests, trades, kind, side, quantity, entry, target, stop, percent, amount, tif)
        for request in requests:
            assert split_order_reference(request.order.orderRef) == ('orb_x', intent)

    @pytest.mark.parametrize('held, asked, sent', [
        ('137.1234', 37.1234, 37.1234), ('137.1234', 100 / 3, 100 / 3), ('137.1234', 500.0, 137.1234),
        ('-83.4321', 33.3333, 33.3333), ('-83.4321', 500.0, 83.4321),
    ], ids=['part of a long', 'a computed part of a long', 'more than the long', 'part of a short', 'more than the short'])
    def test_an_emergency_close_goes_out_for_what_the_sdk_was_asked(self, stack, held, asked, sent):
        trader, ib, gateway = stack(held=held)
        gateway.acknowledge_orders('Submitted')

        result = _sdk_over(trader).emergency_close_position(100, asked, 'orb_x', _RPC_INTENT)

        assert result.is_success(), result.error
        request = _assert_one_market_order(gateway, ib, 'SELL' if Decimal(held) > 0 else 'BUY', sent)
        assert split_order_reference(request.order.orderRef) == ('orb_x', _RPC_INTENT)

    @pytest.mark.parametrize('held, target', [(100, 33.3333), (-250, -112.8766), (137.1234, 100 / 3)],
                             ids=['a long', 'a short', 'a computed target'])
    def test_a_resize_plan_trims_by_the_difference_to_the_target_it_names(self, stack, held, target):
        trader, ib, gateway = stack(held=held)
        gateway.acknowledge_orders('Submitted')
        plan = {'adjustments': [{'symbol': 'AUDIT', 'conId': 100, 'target_qty': target, 'client_intent_id': _RPC_INTENT}]}

        outcome = _sdk_over(trader).execute_resize_plan(plan)

        assert outcome['failures'] == [] and len(outcome['successes']) == 1, outcome
        request = _assert_one_market_order(gateway, ib, 'SELL' if held > 0 else 'BUY', abs(float(held) - target))
        assert split_order_reference(request.order.orderRef)[1] == _RPC_INTENT
        assert plan['adjustments'][0]['order_ids'] == [request.orderId]
