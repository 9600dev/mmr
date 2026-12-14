"""Which orders an exit names on the wire, checked against the real ib_async.

An IB cancel request carries ONE number, the order id, and it is applied in
the id space of the client whose connection it is written on. Order ids are
per client: client 9's order 100 and our order 100 are different orders, and
a manual TWS order has no API order id at all (ib_async files it under its
permId, with ``orderId`` 0). So "cancel the working order that competes with
this exit" is only safe when that order is one THIS session placed. Anything
else either lands on an unrelated order of ours that shares the number, or
names an id that is nobody's.

The repository's fakes cannot show any of this: they hold one list of trades
and cancel by bare order id. Here the broker is a script behind a real
``ib_async.IB`` (``tests/ib3_harness``): ib_async's own order registry, id
allocation and wire encoding are in force, every frame MMR writes is decoded,
and the script answers as IB does -- a cancel is applied to the order of THAT
number of THIS client, an open-orders request is answered with this client's
orders or with everybody's. Above it runs the real stack of the review
harness: ``Trader`` placement paths, the chokepoint, the coordinator, the
reservation journal and the lifecycle tracker.

Three defects are pinned as strict xfails:

* BUG-10 -- an order reported with order id 0 (a manual TWS / mobile order)
  is invisible to coordination, and several of them collapse into one row;
* BUG-11 -- a cancel aimed at another client's order is written on our
  connection and lands on our own order of that number;
* BUG-34 -- other clients' orders are only as fresh as the last all-clients
  read: one placed since is never seen (the half that stays pinned: owner
  decision 12 adds no read before every exit). The other half -- one that
  has ended kept reserving shares for the life of the connection -- is a
  plain test since D37: it stops counting once a later all-clients read no
  longer lists it.

What holds today is stated beside each (and over generated books at the
bottom): no cancel is written for an order of another owner or for an order
without an id, another client's order of ANOTHER owner defers the exit and is
left alone, two clients' orders that share a number are two orders, and the
connect-time read asks for every client's orders.

A working order here is a stop, a trailing stop, a limit or a market order
that has not filled: the cancel an exit writes for its owner's order does
not depend on which. Nor does it depend on what the exit is: a close at
market, or a stop, a trailing stop or a take-profit limit placed through
``protect``.

A strict xfail expects an ``AssertionError`` about the harm. What a test
needs to be true BEFORE it can show the harm (the other client's order is
believed working, the broker reports two manual orders) is checked with
``_require``, which raises ``HarnessError``: a test whose premise fails is
an error, never the expected failure.
"""
import asyncio
import copy
import struct
import tempfile
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
import reactivex.operators as ops
from hypothesis import HealthCheck, event, given, settings, strategies as st
from ib_async import Position, Stock
from ib_async._pb import CancelOrderRequest_pb2, ExecutionRequest_pb2, PlaceOrderRequest_pb2
from ib_async.order import OrderState

from ib3_harness import PLACE_ORDER, PROTOBUF_MSG_ID, make_ready
from review.test_review_order_contract import _coordinated_trader
from trader.common.ib_compat import new_limit_order, new_market_order, new_order, new_stop_order
from trader.listeners.ibreactive import IBAIORx
from trader.trading.approved_order import ExitReason, mint_approved_order
from trader.trading.executioner import TradeExecutioner
from trader.trading.trading_runtime import Trader

# IBKR message ids (ib_async._pb_msgids), as written to the socket.
CANCEL_ORDER, REQ_OPEN_ORDERS, REQ_EXECUTIONS, REQ_ALL_OPEN_ORDERS = 4, 5, 7, 16
REQ_POSITIONS, REQ_COMPLETED_ORDERS = 61, 99

ACCOUNT = 'DU_REVIEW_FAKE'          # the account the review harness pins
OWN, OTHER_CLIENT, TWS = 7, 9, 0
AAA = Stock('AAA', 'SMART', 'USD', conId=1001)
BBB = Stock('BBB', 'SMART', 'USD', conId=2002)
CONTRACTS = {AAA.conId: AAA, BBB.conId: BBB}
OPERATOR = ('', 'global', 'proposal', 'manual')
# What a working order is: a stop, a trailing stop, a limit, or a market
# order that has not filled.
KINDS = ('STP', 'TRAIL', 'LMT', 'MKT')


class HarnessError(Exception):
    """What a test needs to be true before it can show anything is not."""


def _require(condition, message):
    if not condition:
        raise HarnessError(message)


def _order_of(kind, action, quantity, **fields):
    """An order of this kind, priced on the side of a market near 10 where it
    rests: a stop beyond it, a limit at a profit."""
    selling = action == 'SELL'
    if kind == 'STP':
        return new_stop_order(action, quantity, 8.25 if selling else 13.75, **fields)
    if kind == 'LMT':
        return new_limit_order(action, quantity, 12.5 if selling else 7.5, **fields)
    if kind == 'TRAIL':
        return new_order(orderType='TRAIL', action=action, totalQuantity=quantity, trailingPercent=5.0, **fields)
    return new_market_order(action, quantity, **fields)


def _decode(frame):
    """(IBKR message id, protobuf payload) of one frame written to the socket."""
    (length,), body = struct.unpack('>I', frame[:4]), frame[4:]
    if len(body) != length or len(body) < 4:
        return None, b''                    # the handshake is not a protobuf frame
    (wire_id,) = struct.unpack('>I', body[:4])
    return wire_id - PROTOBUF_MSG_ID, body[4:]


class _Gateway:
    """IB, as the socket of ONE API client sees it.

    Reads every frame ``ib`` writes and answers the way TWS does. The orders
    of other clients and of TWS itself live in ``elsewhere``: the broker's
    truth, which this client only learns from an all-clients open-order read.
    """

    def __init__(self, ib, *, client_id=OWN, account=ACCOUNT, next_valid_id=100):
        self.ib, self.client_id, self.account = ib, client_id, account
        self.frames = make_ready(ib, client_id=client_id, next_valid_id=next_valid_id, account=account)
        ib.client.conn.sendMsg = self._on_frame
        self.requests: list = []            # message ids, in the order written
        self.placed: list = []              # PlaceOrderRequest protos
        self.cancels: list = []             # order ids named by CancelOrderRequests
        self.elsewhere: list = []           # (contract, Order, status) working at the broker, not ours
        self.without_status: list = []      # those of them TWS reports with no orderStatus callback

    # -- what other clients do -------------------------------------------------

    def other_order(self, contract, action, quantity, *, client_id=OTHER_CLIENT, order_id, owner='',
                    perm_id=None, status='Submitted', order_type='LMT', status_callback=True):
        """An order another API client (or TWS, ``client_id`` 0 and ``order_id``
        0) has working, of any of the ``KINDS`` -- or, under our own client
        id, one this client placed in an EARLIER session. Nothing is sent to
        us: IB does not push it. An open-order read reports it with an
        ``openOrder``, and with an ``orderStatus`` callback unless
        ``status_callback`` is off (IB does not guarantee one)."""
        order = _order_of(order_type, action, quantity, orderId=order_id, clientId=client_id,
                          permId=perm_id or 700000 + 1000 * client_id + order_id + len(self.elsewhere),
                          account=self.account, orderRef=owner, tif='GTC')
        self.elsewhere.append((contract, order, status))
        if not status_callback:
            self.without_status.append(order)
        return order

    def ends_elsewhere(self, order):
        """That client cancels its order, or it fills. We are told nothing."""
        self.elsewhere = [entry for entry in self.elsewhere if entry[1] is not order]

    # -- what IB answers to this client ----------------------------------------

    def _mine(self, order_id):
        return self.ib.wrapper.trades.get((self.client_id, order_id))

    def _on_frame(self, frame):
        self.frames.append(frame)
        message_id, payload = _decode(frame)
        self.requests.append(message_id)
        loop = asyncio.get_running_loop()
        status = self.ib.wrapper.orderStatus
        if message_id == PLACE_ORDER:
            request = PlaceOrderRequest_pb2.PlaceOrderRequest.FromString(payload)
            self.placed.append(request)
            working = 'PreSubmitted' if request.order.orderType in ('STP', 'TRAIL') else 'Submitted'
            loop.call_soon(status, request.orderId, working, Decimal(0), Decimal(request.order.totalQuantity),
                           Decimal(0), 500000 + request.orderId, 0, Decimal(0), self.client_id, '')
        elif message_id == CANCEL_ORDER:
            order_id = CancelOrderRequest_pb2.CancelOrderRequest.FromString(payload).orderId
            self.cancels.append(order_id)
            mine = self._mine(order_id)
            if mine is not None and not mine.isDone():
                # The number is applied in THIS client's id space, whatever
                # order the caller had in mind.
                loop.call_soon(status, order_id, 'Cancelled', mine.orderStatus.filled or Decimal(0), Decimal(0),
                               Decimal(0), mine.order.permId, 0, Decimal(0), self.client_id, '')
            else:
                loop.call_soon(self.ib.wrapper.error, order_id, 10147,
                               f'OrderId {order_id} that needs to be cancelled is not found.', '')
        elif message_id in (REQ_ALL_OPEN_ORDERS, REQ_OPEN_ORDERS):
            loop.call_soon(self._answer_open_orders, message_id == REQ_ALL_OPEN_ORDERS)
        elif message_id == REQ_POSITIONS:
            loop.call_soon(self.ib.wrapper.positionEnd)
        elif message_id == REQ_COMPLETED_ORDERS:
            loop.call_soon(self.ib.wrapper.completedOrdersEnd)
        elif message_id == REQ_EXECUTIONS:
            request = ExecutionRequest_pb2.ExecutionRequest.FromString(payload)
            loop.call_soon(self.ib.wrapper.execDetailsEnd, request.reqId)

    def _answer_open_orders(self, every_client):
        """Everybody's orders for an all-clients read; for the per-client
        request, the ones placed under this client id."""
        wrapper = self.ib.wrapper
        for contract, order, state in self.elsewhere:
            if not every_client and order.clientId != self.client_id:
                continue
            wrapper.openOrder(order.orderId, contract, order, OrderState(status=state))
            if any(order is quiet for quiet in self.without_status):
                continue
            wrapper.orderStatus(order.orderId, state, Decimal(0), Decimal(str(order.totalQuantity)), Decimal(0),
                                order.permId, 0, Decimal(0), order.clientId, '')
        wrapper.openOrderEnd()

    # -- what was written ------------------------------------------------------

    def placed_orders(self, since=0):
        """(orderId, conId, side, quantity as the decimal text on the wire)."""
        return [(request.orderId, request.contract.conId, request.order.action, request.order.totalQuantity)
                for request in self.placed[since:]]

    def placed_quantities(self, since=0):
        return [(request.contract.conId, request.order.action, Decimal(request.order.totalQuantity))
                for request in self.placed[since:]]

    def working_at_the_broker(self, contract, action):
        """Executable quantity on one side of one instrument, everybody's."""
        ours = sum(float(trade.orderStatus.remaining if trade.orderStatus.remaining is not None
                         else trade.order.totalQuantity)
                   for trade in self.ib.wrapper.trades.values()
                   if trade.order.clientId == self.client_id and trade.order.orderId > 0
                   and trade.contract.conId == contract.conId and trade.order.action == action
                   and not trade.isDone())
        theirs = sum(float(order.totalQuantity) for other, order, _state in self.elsewhere
                     if other.conId == contract.conId and order.action == action)
        return ours + theirs


class _Desk:
    """The review harness' coordinated Trader on top of a real ib_async session."""

    def __init__(self, home, positions):
        self.positions = dict(positions)        # conId -> signed quantity
        trader = _coordinated_trader(home, held=0)
        client = IBAIORx('127.0.0.1', 0, OWN, ACCOUNT)
        self.gateway = _Gateway(client.ib)
        self.ib = client.ib
        trader.client = client
        trader.get_positions = lambda: [Position(ACCOUNT, CONTRACTS[conid], quantity, 10.0)
                                        for conid, quantity in self.positions.items() if quantity]
        trader.executioner._cancel_wait_timeout = 0.3     # the gateway confirms an own cancel at once
        trader.ACCEPTANCE_TIMEOUT_S = 0.5
        # As Trader.setup_subscriptions wires it: the tracker hears every
        # order-status and execution event of the current session.
        self.ib.orderStatusEvent.connect(trader.order_tracker.on_trade, keep_ref=True)
        self.ib.execDetailsEvent.connect(trader.order_tracker.on_execution, keep_ref=True)
        self.trader = trader

    def close(self):
        self.trader.order_tracker.close(timeout=1)
        journal = getattr(self.trader, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()

    async def connect_time_read(self):
        """The open-order read ``Trader.setup_subscriptions`` makes at every
        connect: through the Trader's one all-clients read, which records what
        the answer lists (``Trader.reread_all_open_orders``, D37)."""
        return await self.trader.reread_all_open_orders(5)

    async def protect(self, contract, quantity, owner='', kind='STP'):
        """A working exit of ``owner`` that this session places itself, through
        the real path for its kind: a stop, a trailing stop or a take-profit
        limit through ``protect``; a market order through ``approve`` (the
        gateway fills nothing, so it stays working)."""
        held = self.positions[contract.conId]
        action = 'SELL' if held > 0 else 'BUY'
        if kind == 'MKT':
            result = await self.trader.place_expressive_order(
                contract, action, quantity, {'order_type': 'MARKET'}, algo_name=owner,
                client_intent_id=f'working-{len(self.gateway.placed)}')
            await asyncio.sleep(0)
        else:
            price = {'STP': {'aux_price': 8.25 if held > 0 else 13.75}, 'TRAIL': {'trailing_percent': 5.0},
                     'LMT': {'limit_price': 12.5 if held > 0 else 7.5}}[kind]
            result = await self.trader.place_standalone_order(contract, action, quantity, kind, order_ref=owner,
                                                              **price)
        _require(result.is_success(), f'the working {kind} order was not placed: {result.error}')
        trade = result.obj[0] if kind == 'MKT' else result.obj
        _require(trade.order.orderType == kind and trade.orderStatus.status in ('Submitted', 'PreSubmitted'),
                 f'expected a working {kind} order: {trade.order.orderType} {trade.orderStatus.status}')
        return trade

    async def exit(self, contract, quantity, owner, intent='the-exit', kind='MKT'):
        """The exit under test: a close at market through ``approve``, or --
        through ``protect`` -- a stop, a trailing stop or a take-profit limit."""
        held = self.positions[contract.conId]
        action = 'SELL' if held > 0 else 'BUY'
        if kind == 'MKT':
            result = await self.trader.place_expressive_order(
                contract, action, quantity, {'order_type': 'MARKET'}, algo_name=owner, client_intent_id=intent)
        else:
            price = {'STP': {'aux_price': 8.25 if held > 0 else 13.75}, 'TRAIL': {'trailing_percent': 5.0},
                     'LMT': {'limit_price': 12.5 if held > 0 else 7.5}}[kind]
            result = await self.trader.place_standalone_order(contract, action, quantity, kind, order_ref=owner,
                                                              client_intent_id=intent, **price)
        await asyncio.sleep(0)              # let the gateway's answers land
        return result

    def believed_working(self, contract):
        return sorted((trade.order.clientId, trade.order.orderId) for trade in self.trader.working_trades(contract))


@pytest.fixture
def desk(tmp_path):
    desks = []

    def build(aaa=100, bbb=50):
        """A desk holding ``aaa`` of AAA and ``bbb`` of BBB (signed)."""
        home = tmp_path / f'desk{len(desks)}'
        home.mkdir()
        made = _Desk(home, {AAA.conId: aaa, BBB.conId: bbb})
        desks.append(made)
        return made

    yield build
    for made in desks:
        made.close()


# ---------------------------------------------------------------------------
# The harness itself: an own order is displaced on the wire, by its own number
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('aaa,bbb', [(100, 50), (-80, -30)])
async def test_an_exit_cancels_its_owners_stop_by_the_number_this_session_gave_it(desk, aaa, bbb):
    d = desk(aaa, bbb)
    untouched = await d.protect(BBB, abs(bbb), owner='orb_bbb')
    stop = await d.protect(AAA, abs(aaa), owner='orb_aaa')
    before = len(d.gateway.placed)

    result = await d.exit(AAA, abs(aaa), 'orb_aaa')

    assert result.is_success(), result.error
    assert d.gateway.cancels == [stop.order.orderId]
    assert (stop.orderStatus.status, untouched.orderStatus.status) == ('Cancelled', 'PreSubmitted')
    side = 'SELL' if aaa > 0 else 'BUY'
    assert d.gateway.placed_quantities(before) == [(AAA.conId, side, abs(aaa))]
    assert d.gateway.working_at_the_broker(AAA, side) == abs(aaa)


@pytest.mark.asyncio
@pytest.mark.parametrize('aaa,bbb', [(100, 50), (-80, -30)])
@pytest.mark.parametrize('kind', ['LMT', 'TRAIL', 'MKT'])
async def test_an_exit_cancels_its_owners_working_order_of_any_kind_by_its_own_number(desk, aaa, bbb, kind):
    """The owner's working exit is a take-profit limit, a trailing stop or a
    market order that has not filled. It holds the whole position, so the
    exit writes ONE cancel, carrying that order's number, and then the
    close; the other strategy's order of the same kind on the other
    instrument is not named."""
    d = desk(aaa, bbb)
    untouched = await d.protect(BBB, abs(bbb), owner='orb_bbb', kind=kind)
    resting = await d.protect(AAA, abs(aaa), owner='orb_aaa', kind=kind)
    before = len(d.gateway.placed)

    result = await d.exit(AAA, abs(aaa), 'orb_aaa')

    assert result.is_success(), result.error
    assert d.gateway.cancels == [resting.order.orderId], (
        f'the working {kind} order {resting.order.orderId} was not displaced: cancels {d.gateway.cancels}')
    assert resting.orderStatus.status == 'Cancelled'
    assert untouched.orderStatus.status in ('Submitted', 'PreSubmitted')
    side = 'SELL' if aaa > 0 else 'BUY'
    assert d.gateway.placed_quantities(before) == [(AAA.conId, side, abs(aaa))]
    assert d.gateway.working_at_the_broker(AAA, side) == abs(aaa)


@pytest.mark.asyncio
@pytest.mark.parametrize('aaa,bbb', [(100, 50), (-80, -30)])
@pytest.mark.parametrize('resting', ['STP', 'LMT'])
@pytest.mark.parametrize('kind', ['STP', 'TRAIL', 'LMT'])
async def test_a_protective_order_of_any_kind_writes_one_cancel_for_the_order_it_replaces_and_then_itself(
        desk, aaa, bbb, resting, kind):
    """The exit is not always a market order. `protect` for shares the
    strategy's working exit (a stop, or a take-profit) already holds, with a
    stop, a trailing stop or a take-profit limit: ONE cancel is written,
    carrying that order's number, and then ONE order of the kind asked for.
    The two are never on the book together, and the other strategy's order
    on the other instrument is not named."""
    d = desk(aaa, bbb)
    untouched = await d.protect(BBB, abs(bbb), owner='orb_bbb', kind=resting)
    old = await d.protect(AAA, abs(aaa), owner='orb_aaa', kind=resting)
    before = len(d.gateway.placed)

    result = await d.exit(AAA, abs(aaa), 'orb_aaa', kind=kind)

    assert result.is_success(), result.error
    assert d.gateway.cancels == [old.order.orderId], (
        f'the working {resting} order {old.order.orderId} was not displaced: cancels {d.gateway.cancels}')
    side = 'SELL' if aaa > 0 else 'BUY'
    assert [(request.contract.conId, request.order.action, request.order.orderType,
             Decimal(request.order.totalQuantity)) for request in d.gateway.placed[before:]] == [
        (AAA.conId, side, kind, abs(aaa))]
    assert d.gateway.working_at_the_broker(AAA, side) == abs(aaa)
    assert old.orderStatus.status == 'Cancelled'
    assert untouched.orderStatus.status in ('Submitted', 'PreSubmitted')


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['STP', 'TRAIL', 'LMT'])
async def test_a_protective_order_of_any_kind_waits_behind_another_clients_order_and_writes_nothing(desk, kind):
    """Client 9's order (another owner's) holds the whole position. A stop, a
    trailing stop or a take-profit placed through `protect` is refused
    DEFERRED like any other exit: no cancel and no order is written."""
    d = desk()
    await d.protect(BBB, 50, owner='orb_bbb')                      # our order 100, on another instrument
    d.gateway.other_order(AAA, 'SELL', 100, order_id=100, owner='orb_theirs')
    await d.connect_time_read()
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, 'orb_aaa', kind=kind)

    assert not result.is_success() and 'DEFERRED' in result.error, result.error
    assert d.gateway.cancels == [], 'a cancel was written for an order another client owns'
    assert d.gateway.placed_orders(before) == []
    assert d.gateway.working_at_the_broker(AAA, 'SELL') == 100


@pytest.mark.asyncio
async def test_a_clamped_exit_goes_on_the_wire_at_the_clamped_quantity(desk):
    """Another owner's stop holds 33.5 of 100; an exit of 100 is clamped to
    what is left, and 66.5 is what the PlaceOrderRequest carries."""
    d = desk(100, 50)
    await d.protect(AAA, 33.5, owner='orb_other')
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, 'global')

    assert result.is_success(), result.error
    assert d.gateway.cancels == []
    assert d.gateway.placed_quantities(before) == [(AAA.conId, 'SELL', Decimal('66.5'))]
    assert d.gateway.working_at_the_broker(AAA, 'SELL') == 100


@pytest.mark.asyncio
@pytest.mark.parametrize('aaa', [100, -80])
async def test_an_order_on_the_other_side_holds_no_shares_and_is_not_cancelled(desk, aaa):
    """A resting order that would ADD to the position (client 9's, in the
    operator's class) is not a reduction: an operator close neither waits
    behind it nor cancels it."""
    d = desk(aaa, 50)
    adding = 'BUY' if aaa > 0 else 'SELL'
    d.gateway.other_order(AAA, adding, abs(aaa), order_id=41)
    d.gateway.other_order(AAA, adding, 5, client_id=TWS, order_id=0)
    await d.connect_time_read()
    before = len(d.gateway.placed)

    result = await d.exit(AAA, abs(aaa), 'global')

    assert result.is_success(), result.error
    assert d.gateway.cancels == []
    assert d.gateway.placed_quantities(before) == [(AAA.conId, 'SELL' if aaa > 0 else 'BUY', abs(aaa))]


@pytest.mark.asyncio
async def test_resending_a_working_stop_through_the_chokepoint_does_not_cancel_it(desk):
    """An order is not its own competitor ("in-place modifications retain
    their verified physical identity so they are not counted as a second
    order", STRATEGY_EXECUTION_CONTRACT). Handing the sink a working exit
    again -- same order id, here with a new trigger -- must not count the
    order against itself and cancel it to make room for itself."""
    d = desk()
    stop = await d.protect(AAA, 100, owner='orb_aaa')
    edit = copy.copy(stop.order)
    edit.auxPrice = Decimal('7.75')
    before = len(d.gateway.placed)

    observable = await d.trader.executioner.subscribe_place_order_direct(
        mint_approved_order(AAA, edit, is_exit=True, exit_reason=ExitReason.VALIDATED_STANDALONE))
    trade = await observable.pipe(ops.take(1))
    await asyncio.sleep(0)

    assert d.gateway.cancels == [], 'the stop was cancelled to make room for its own modification'
    assert trade is stop and stop.orderStatus.status == 'PreSubmitted'
    assert [(order_id, quantity) for order_id, _conid, _side, quantity in d.gateway.placed_orders(before)] == [
        (stop.order.orderId, '100')]


# ---------------------------------------------------------------------------
# Another client's order of ANOTHER owner: it holds its shares and is left alone
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('exit_owner,their_owner', [('orb_aaa', ''), ('global', 'orb_theirs'), ('orb_aaa', 'orb_theirs')])
async def test_another_clients_order_of_another_owner_defers_the_exit_and_is_never_cancelled(
        desk, exit_owner, their_owner):
    d = desk()
    await d.protect(BBB, 50, owner='orb_bbb')                      # our order 100, on another instrument
    d.gateway.other_order(AAA, 'SELL', 100, order_id=100, owner=their_owner)     # client 9's order 100
    await d.connect_time_read()
    assert d.believed_working(AAA) == [(OTHER_CLIENT, 100)]
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, exit_owner)

    assert not result.is_success() and 'DEFERRED' in result.error, result.error
    assert d.gateway.cancels == [], 'a cancel was written for an order another client owns'
    assert d.gateway.placed_orders(before) == []
    assert d.gateway.working_at_the_broker(AAA, 'SELL') == 100


@pytest.mark.asyncio
async def test_two_clients_orders_that_share_a_number_are_two_orders(desk):
    """Our stop is order 100; so is client 9's. Together they hold the whole
    position, so a third reduction has nothing left to take."""
    d = desk()
    ours = await d.protect(AAA, 60, owner='orb_aaa')
    theirs = d.gateway.other_order(AAA, 'SELL', 40, order_id=ours.order.orderId, owner='orb_theirs')
    await d.connect_time_read()
    assert d.believed_working(AAA) == [(OWN, 100), (OTHER_CLIENT, 100)]
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 30, 'global')

    assert not result.is_success() and 'DEFERRED' in result.error, result.error
    assert d.gateway.placed_orders(before) == [] and d.gateway.cancels == []
    assert d.gateway.working_at_the_broker(AAA, 'SELL') == 100
    assert theirs.orderId == ours.order.orderId == 100


# ---------------------------------------------------------------------------
# BUG-11: a cancel aimed at another client's order
# ---------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    "BUG-11: coordination picks the orders to displace by owner class only and calls "
    "ib.cancelOrder on another client's order; the request carries the bare number and lands "
    "on OUR order of that number (here another strategy's stop on another instrument)"))
@pytest.mark.asyncio
async def test_a_close_never_cancels_our_own_order_that_shares_a_number_with_another_clients(desk):
    """probe_b1 A / demo_cancel_other_client: the operator closes AAA beside
    client 9's working SELL #100 (blank orderRef, so the operator's class).
    Our order #100 is the stop of another strategy on BBB."""
    d = desk()
    bbb_stop = await d.protect(BBB, 50, owner='orb_bbb')
    d.gateway.other_order(AAA, 'SELL', 100, order_id=100)
    await d.connect_time_read()
    _require(bbb_stop.order.orderId == 100 and d.believed_working(AAA) == [(OTHER_CLIENT, 100)],
             f'premise: our BBB stop and client 9\'s AAA order are both #100 ({bbb_stop.order.orderId}, '
             f'{d.believed_working(AAA)})')

    await d.exit(AAA, 100, 'global')

    assert bbb_stop.orderStatus.status == 'PreSubmitted', (
        f'closing AAA wrote CancelOrderRequest {d.gateway.cancels}: the BBB stop of another strategy '
        f'is now {bbb_stop.orderStatus.status} and BBB is unprotected')
    assert d.gateway.cancels == []


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    "BUG-11: without an id collision the cancel is still written for an order id this client "
    "does not own, and the close then fails UNKNOWN waiting for a confirmation that cannot come"))
@pytest.mark.asyncio
async def test_a_close_never_writes_a_cancel_for_a_number_this_client_does_not_own(desk):
    """probe_b1 D: client 9's order is #55; we have no order 55."""
    d = desk()
    await d.protect(BBB, 50, owner='orb_bbb')
    d.gateway.other_order(AAA, 'SELL', 100, order_id=55)
    await d.connect_time_read()
    _require(d.believed_working(AAA) == [(OTHER_CLIENT, 55)] and (OWN, 55) not in d.ib.wrapper.trades,
             f'premise: client 9\'s #55 is believed working and we have no order 55 ({d.believed_working(AAA)})')

    result = await d.exit(AAA, 100, 'global')

    assert d.gateway.cancels == [], f'CancelOrderRequest written for order ids {d.gateway.cancels}'
    assert 'UNKNOWN' not in str(result.error), result.error


# ---------------------------------------------------------------------------
# Orders without an order id (manual TWS / mobile)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('exit_owner', ['global', '', 'orb_aaa'])
async def test_no_cancel_is_ever_written_for_an_order_that_has_no_order_id(desk, exit_owner):
    """A manual TWS stop has ``orderId`` 0: there is no number to cancel it
    by. ``CancelOrder(0)`` would be a request about nothing -- and the operator's
    own class is the class a blank-orderRef manual order falls in."""
    d = desk()
    await d.protect(BBB, 50, owner='orb_bbb')
    manual = d.gateway.other_order(AAA, 'SELL', 100, client_id=TWS, order_id=0, order_type='STP')
    await d.connect_time_read()
    reported, = [trade for trade in d.ib.openTrades() if trade.contract.conId == AAA.conId]
    assert (reported.order.orderId, reported.order.permId) == (0, manual.permId)

    await d.exit(AAA, 100, exit_owner)

    assert d.gateway.cancels == [], f'CancelOrderRequest written for order ids {d.gateway.cancels}'
    assert reported.orderStatus.status == 'Submitted', 'ib.cancelOrder was called on the manual order'


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-10: the competing set is filtered with t.order.orderId != order.orderId while the new '
    "order's id is still 0, so every working order reported with order id 0 is dropped and the "
    'exit is placed in full beside it'))
@pytest.mark.asyncio
@pytest.mark.parametrize('exit_owner', ['orb_aaa', 'global'])
async def test_an_exit_is_not_placed_in_full_beside_a_manual_order_for_the_same_shares(desk, exit_owner):
    """probe_extra_manual_order A / C, repro_zero_id_working E: 100 held, a
    manual SELL 100 working. A strategy exit, or an operator close, of 100."""
    d = desk()
    manual = d.gateway.other_order(AAA, 'SELL', 100, client_id=TWS, order_id=0, order_type='STP')
    await d.connect_time_read()
    _require([(trade.order.orderId, trade.order.permId) for trade in d.ib.openTrades()] == [(0, manual.permId)],
             'premise: the session reports the manual order, with order id 0')

    await d.exit(AAA, 100, exit_owner)

    working = d.gateway.working_at_the_broker(AAA, 'SELL')
    assert working <= 100, f'SELL {working:g} is working against 100 held'


@pytest.mark.asyncio
async def test_control_the_same_order_with_an_order_id_defers_a_strategy_exit(desk):
    """probe_extra_manual_order B: the identical book, the foreign order
    carrying a number. This is what the two cases above should look like."""
    d = desk()
    d.gateway.other_order(AAA, 'SELL', 100, client_id=OTHER_CLIENT, order_id=41, order_type='STP')
    await d.connect_time_read()
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, 'orb_aaa')

    assert not result.is_success() and 'DEFERRED' in result.error, result.error
    assert d.gateway.placed_orders(before) == [] and d.gateway.cancels == []
    assert d.gateway.working_at_the_broker(AAA, 'SELL') == 100


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'decision needed: 3 (the undecided part of BUG-10) - working_trades de-duplicates on (clientId, orderId); '
    'every manual order is (0, 0), so several of them on one instrument collapse into one row. That list is '
    'what reduction coordination reads, and what an exit does about orders this client did not place is the '
    "owner's. The concentration check no longer takes its count from it alone (Trader.every_working_order, "
    '2026-12: tests/test_every_working_order.py)'))
@pytest.mark.asyncio
async def test_two_manual_orders_on_one_instrument_are_two_working_orders(desk):
    """probe_manual_orders_collapse / repro_working_trades_key: ib_async keeps
    them apart (by permId); the working set MMR reads must too."""
    d = desk()
    first = d.gateway.other_order(AAA, 'SELL', 60, client_id=TWS, order_id=0, perm_id=9001)
    second = d.gateway.other_order(AAA, 'SELL', 40, client_id=TWS, order_id=0, perm_id=9002)
    await d.connect_time_read()
    _require(sorted(trade.order.permId for trade in d.ib.openTrades()) == [first.permId, second.permId],
             'premise: ib_async reports the two manual orders as two trades')

    seen = d.trader.working_trades(AAA)

    assert sorted(float(trade.order.totalQuantity) for trade in seen) == [40.0, 60.0], (
        f'the broker reports SELL 60 and SELL 40; working_trades returns '
        f'{[float(trade.order.totalQuantity) for trade in seen]}')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-10: two manual orders (order id 0) are invisible to the first pass of coordination AND collapse '
    'into one row of the working set, so an exit is placed in full beside orders that already hold nine '
    'tenths of the position'))
@pytest.mark.asyncio
@pytest.mark.parametrize('exit_owner', ['orb_aaa', 'global'])
@pytest.mark.parametrize('aaa', [100, -100])
async def test_what_is_working_beside_two_manual_orders_never_exceeds_the_position(desk, aaa, exit_owner):
    """The harm behind the test above, and nothing about how the working set
    is read: 100 held, a manual stop for 60 and a manual take-profit for 30
    are working, and an exit of everything is requested. Ten shares are
    free. Whatever the exit does about that -- goes out for the ten, or waits
    -- what can then execute at the broker is at most the position, and no
    cancel is written for an order that has no number.

    It takes BOTH halves of BUG-10 to get there, and the client-id test of
    BUG-11 with them. Seen by the first pass but still collapsed into one row
    (the 30), a strategy's exit is cut to 70: 160 working against 100. And an
    operator's exit, whose class a blank-orderRef manual order falls in,
    writes a cancel for order id 0."""
    d = desk(aaa, 50)
    side = 'SELL' if aaa > 0 else 'BUY'
    stop = d.gateway.other_order(AAA, side, 60, client_id=TWS, order_id=0, perm_id=9001, order_type='STP')
    target = d.gateway.other_order(AAA, side, 30, client_id=TWS, order_id=0, perm_id=9002, order_type='LMT')
    await d.connect_time_read()
    _require(sorted(trade.order.permId for trade in d.ib.openTrades()) == [stop.permId, target.permId]
             and d.gateway.working_at_the_broker(AAA, side) == 90,
             'premise: the broker reports the two manual orders, 90 between them')

    await d.exit(AAA, 100, exit_owner)

    working = d.gateway.working_at_the_broker(AAA, side)
    assert working <= 100, f'{side} {working:g} is working against 100 held'
    assert d.gateway.cancels == [], f'CancelOrderRequest written for order ids {d.gateway.cancels}'


# ---------------------------------------------------------------------------
# BUG-34: other clients' orders are only as fresh as the last all-clients read
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_control_an_order_in_the_connect_time_snapshot_defers_a_strategy_exit(desk):
    d = desk()
    d.gateway.other_order(AAA, 'SELL', 100, order_id=41)
    await d.connect_time_read()

    result = await d.exit(AAA, 100, 'orb_aaa')

    assert d.believed_working(AAA) == [(OTHER_CLIENT, 41)]
    assert not result.is_success() and 'DEFERRED' in result.error, result.error


@pytest.mark.asyncio
async def test_an_exit_is_not_deferred_behind_another_clients_order_that_has_ended(desk):
    """probe_b2 steps 2-4."""
    d = desk()
    theirs = d.gateway.other_order(AAA, 'SELL', 100, order_id=41)
    await d.connect_time_read()
    d.gateway.ends_elsewhere(theirs)            # filled or cancelled by its owner; we are told nothing
    _require(await d.connect_time_read() == [], 'premise: the broker now reports no open order at all')
    before = len(d.gateway.placed)

    result = await d.exit(AAA, 100, 'orb_aaa')

    # The harm, and nothing about how a fix reads the book: nothing holds
    # these shares at the broker, so the exit goes out, in full.
    assert result.is_success(), (
        f'{result.error} -- the broker reports no order at all; MMR still believes {d.believed_working(AAA)}')
    assert d.gateway.placed_quantities(before) == [(AAA.conId, 'SELL', 100)]
    assert d.gateway.cancels == []


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    "BUG-34, the accepted limit (owner decision 12, D37 state S5): an order another client places "
    'after the last all-clients read is not seen until the next one is made - by a connect or a '
    'reconcile. "The plan does not add a read before every exit, which is what seeing an order '
    'placed elsewhere since the last connect would need", so a full-size exit is placed beside it'))
@pytest.mark.asyncio
async def test_an_exit_is_not_placed_in_full_beside_an_order_another_client_placed_since_connect(desk):
    """probe_b2 step 5. The gateway answers any open-order request made while
    the exit is being placed with the truth; today none is made."""
    d = desk()
    await d.connect_time_read()
    d.gateway.other_order(AAA, 'SELL', 100, order_id=41)        # after our read; IB pushes nothing
    _require(d.gateway.working_at_the_broker(AAA, 'SELL') == 100, 'premise: client 9 has SELL 100 working')

    await d.exit(AAA, 100, 'orb_aaa')

    working = d.gateway.working_at_the_broker(AAA, 'SELL')
    assert working <= 100, f'SELL {working:g} is working against 100 held'


# ---------------------------------------------------------------------------
# The connect-time read itself
# ---------------------------------------------------------------------------

def _runtime(tmp_path):
    """A Trader built by its own constructor around a real ib_async session
    (no socket, no ZMQ): what ``connect()`` has when it calls
    ``setup_subscriptions``."""
    trader = Trader(
        ib_server_address='127.0.0.1', ib_server_port=0, trading_runtime_ib_client_id=OWN, ib_account=ACCOUNT,
        duckdb_path=str(tmp_path / 'trader.duckdb'), universe_library='Universes',
        zmq_pubsub_server_address='tcp://127.0.0.1', zmq_pubsub_server_port=0,
        zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=0,
        zmq_strategy_rpc_server_address='tcp://127.0.0.1', zmq_strategy_rpc_server_port=0,
        zmq_messagebus_server_address='tcp://127.0.0.1', zmq_messagebus_server_port=0)
    trader.client = IBAIORx('127.0.0.1', 0, OWN, ACCOUNT)
    trader.zmq_pubsub_server = SimpleNamespace(put=lambda message: None)
    return trader, _Gateway(trader.client.ib)


def _shutdown(trader):
    for disposable in trader.disposables:
        disposable.dispose()
    # This tracker has no event store, hence no worker to wait for.
    trader.order_tracker.close(timeout=0.01)


@pytest.mark.asyncio
async def test_the_connect_time_read_asks_for_every_clients_open_orders(tmp_path):
    """``Trader.setup_subscriptions`` is where other clients' orders enter
    MMR's view at all. It must ask IB for ALL open orders: the per-client
    request would answer with none of them and every exit would be placed as
    if nobody else were working."""
    trader, gateway = _runtime(tmp_path)
    theirs = gateway.other_order(AAA, 'SELL', 100, order_id=41)
    manual = gateway.other_order(BBB, 'BUY', 25, client_id=TWS, order_id=0)
    try:
        await asyncio.wait_for(trader.setup_subscriptions(), 20)

        assert REQ_ALL_OPEN_ORDERS in gateway.requests, f'requests written: {gateway.requests}'
        assert REQ_OPEN_ORDERS not in gateway.requests
        assert [(trade.order.clientId, trade.order.orderId) for trade in trader.working_trades(AAA)] == [
            (OTHER_CLIENT, 41)]
        assert [trade.order.permId for trade in trader.working_trades(BBB)] == [manual.permId]
        in_the_book = {(order.clientId, order.orderId, order.permId)
                       for orders in trader.book.get_orders().values() for order in orders}
        assert (OTHER_CLIENT, 41, theirs.permId) in in_the_book and (TWS, 0, manual.permId) in in_the_book
    finally:
        _shutdown(trader)


@pytest.mark.asyncio
async def test_cancel_and_cancel_all_write_cancels_only_for_orders_this_session_placed(tmp_path):
    """The operator's cancels, on the book the real event wiring fills: this
    session's order is cancelled by its number; client 9's order and the
    manual order are never named, whatever cancel-all reports (BUG-50)."""
    trader, gateway = _runtime(tmp_path)
    gateway.other_order(AAA, 'SELL', 100, order_id=41)
    gateway.other_order(BBB, 'BUY', 25, client_id=TWS, order_id=0)
    try:
        await asyncio.wait_for(trader.setup_subscriptions(), 20)
        trader.executioner = TradeExecutioner()
        trader.executioner.connect(trader)
        mine = trader.client.ib.placeOrder(AAA, new_stop_order('SELL', 10, 8.25, account=ACCOUNT, tif='GTC',
                                                             orderRef='orb_aaa'))
        await asyncio.sleep(0)

        assert trader.cancel_order(41) is None
        assert trader.cancel_order(0) is None
        assert gateway.cancels == []
        trader.cancel_all()
        await asyncio.sleep(0)

        assert gateway.cancels == [mine.order.orderId]
        assert mine.orderStatus.status == 'Cancelled'
    finally:
        _shutdown(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('status_callback', [True, False])
async def test_an_order_from_before_the_reconnect_can_be_cancelled_by_its_number(tmp_path, status_callback):
    """This client's stop from an earlier session is still working at the
    broker. The new session learns of it from the connect-time read: one
    ``openOrder``, usually followed by an ``orderStatus`` callback, which IB
    does not guarantee. With or without that callback the order is in the
    book, so the operator can cancel it by its number -- beside client 9's
    order that carries the same one."""
    trader, gateway = _runtime(tmp_path)
    gateway.other_order(BBB, 'SELL', 25, order_id=12, status_callback=status_callback)
    gateway.other_order(AAA, 'SELL', 100, client_id=OWN, order_id=12, owner='orb_aaa', order_type='STP',
                        status_callback=status_callback)
    try:
        await asyncio.wait_for(trader.setup_subscriptions(), 20)
        trader.executioner = TradeExecutioner()
        trader.executioner.connect(trader)
        _require((OWN, 12) in [(trade.order.clientId, trade.order.orderId) for trade in trader.client.ib.openTrades()],
                 'premise: the session reports the order this client placed before the reconnect')

        answer = trader.cancel_order(12)
        await asyncio.sleep(0)

        assert answer is not None, 'an own working order the connect-time read listed could not be cancelled'
        assert (answer.order.clientId, answer.contract.conId) == (OWN, AAA.conId)
        assert gateway.cancels == [12] and answer.orderStatus.status == 'Cancelled'
    finally:
        _shutdown(trader)


# ---------------------------------------------------------------------------
# Over generated books: what an exit writes
# ---------------------------------------------------------------------------

_OWNERS = OPERATOR + ('orb_aaa', 'orb_zzz')


def _class(owner):
    return 'operator' if owner in OPERATOR else owner


@st.composite
def _wire_books(draw):
    """A position in AAA (long or short) and one in BBB; working orders this
    session placed on either, on either side; working orders of client 9 and
    of TWS on AAA (either side, with a number that may collide with ours, or
    with none); every one of them a stop, a trailing stop, a limit or a
    market order; and an exit of AAA -- a close at market, or a stop, a
    trailing stop or a take-profit limit placed through `protect`.

    Supported domain: another client's order on the exit's side that carries
    a number belongs to another owner class than the exit. The complement is
    BUG-11, pinned above."""
    held = draw(st.integers(min_value=4, max_value=40)) * draw(st.sampled_from([1, -1]))
    bbb = draw(st.integers(min_value=4, max_value=40)) * draw(st.sampled_from([1, -1]))
    exit_owner = draw(st.sampled_from(_OWNERS))
    quantity = draw(st.integers(min_value=1, max_value=abs(held)))
    # Two times in three an order of this session belongs to the exit's own
    # owner class: those are the orders an exit may displace.
    mine = [owner for owner in _OWNERS if _class(owner) == _class(exit_owner)]
    own_owner = st.one_of(st.sampled_from(mine), st.sampled_from(mine), st.sampled_from(_OWNERS))
    ours = draw(st.lists(st.tuples(st.sampled_from(['AAA', 'AAA', 'BBB']), st.sampled_from(['same', 'same', 'opposite']),
                                   st.integers(min_value=1, max_value=40), own_owner, st.sampled_from(KINDS)),
                         max_size=4))
    theirs, numbers = [], set()
    for _ in range(draw(st.integers(min_value=0, max_value=4))):
        side = draw(st.sampled_from(['same', 'same', 'opposite']))
        client_id = draw(st.sampled_from([OTHER_CLIENT, TWS]))
        order_id = draw(st.sampled_from([0, 100, 101, 102, 55]))
        if order_id and (client_id, order_id) in numbers:
            continue                        # one client never has two orders with one number
        numbers.add((client_id, order_id))
        owners = [owner for owner in _OWNERS
                  if not (side == 'same' and order_id > 0 and _class(owner) == _class(exit_owner))]
        theirs.append((side, client_id, order_id, draw(st.integers(min_value=1, max_value=40)),
                       draw(st.sampled_from(owners)), draw(st.sampled_from(KINDS))))
    # Half the exits are a close at market; the others come in through
    # `protect` as a stop, a trailing stop or a take-profit limit.
    exit_kind = draw(st.sampled_from(('MKT', 'MKT', 'MKT', 'STP', 'TRAIL', 'LMT')))
    return held, bbb, exit_owner, quantity, ours, theirs, exit_kind


async def _play(home, held, bbb, exit_owner, quantity, ours, theirs, exit_kind='MKT'):
    d = _Desk(home, {AAA.conId: held, BBB.conId: bbb})
    try:
        reducing = {AAA.conId: 'SELL' if held > 0 else 'BUY', BBB.conId: 'SELL' if bbb > 0 else 'BUY'}
        other_side = {'SELL': 'BUY', 'BUY': 'SELL'}
        mine = []
        for symbol, side, size, owner, kind in ours:
            contract = AAA if symbol == 'AAA' else BBB
            action = reducing[contract.conId] if side == 'same' else other_side[reducing[contract.conId]]
            trade = d.ib.placeOrder(contract, _order_of(kind, action, size, account=ACCOUNT, tif='GTC',
                                                        orderRef=owner))
            mine.append((trade, contract, action, owner))
        for side, client_id, order_id, size, owner, kind in theirs:
            action = reducing[AAA.conId] if side == 'same' else other_side[reducing[AAA.conId]]
            d.gateway.other_order(AAA, action, size, client_id=client_id, order_id=order_id, owner=owner,
                                  order_type=kind)
        await d.connect_time_read()
        await asyncio.sleep(0)
        statuses = {id(trade): trade.orderStatus.status for trade, *_rest in mine}
        cancels, placed = len(d.gateway.cancels), len(d.gateway.placed)

        result = await d.exit(AAA, quantity, exit_owner, kind=exit_kind)
        await asyncio.sleep(0)

        return SimpleNamespace(
            result=result, side=reducing[AAA.conId], mine=mine, statuses=statuses,
            cancels=d.gateway.cancels[cancels:], placed=d.gateway.placed_quantities(placed),
            foreign_states=[(trade.order.clientId, trade.order.orderId, trade.orderStatus.status)
                            for trade in d.ib.trades() if trade.order.clientId != OWN or trade.order.orderId <= 0],
            working=d.gateway.working_at_the_broker(AAA, reducing[AAA.conId]))
    finally:
        d.close()


@settings(max_examples=120, deadline=None, derandomize=True,
          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
@given(book=_wire_books())
def test_every_cancel_an_exit_writes_names_an_order_this_session_placed_for_those_shares(book):
    """For ALL such books: every CancelOrderRequest the exit writes carries
    the number of an order THIS session placed, on the exit's instrument and
    side, for the exit's own owner; no order of another client or of TWS is
    touched, nor any order of ours on the other side or the other
    instrument; at most one order is placed, on that instrument and side,
    never larger than asked; and -- when every competing order carries a
    number -- what is then working at the broker does not exceed the
    position."""
    held, bbb, exit_owner, quantity, ours, theirs, exit_kind = book
    with tempfile.TemporaryDirectory() as home:
        seen = asyncio.run(_play(Path(home), held, bbb, exit_owner, quantity, ours, theirs, exit_kind))

    displaceable = {trade.order.orderId for trade, contract, action, owner in seen.mine
                    if contract is AAA and action == seen.side and _class(owner) == _class(exit_owner)}
    event(f'cancels written: {min(len(seen.cancels), 2)}{"+" if len(seen.cancels) > 2 else ""}')
    event('exit placed' if seen.placed else 'exit refused')
    event(f'the exit is a {exit_kind} order')
    if any(trade.order.orderType != 'STP' for trade, _c, _a, _o in seen.mine if trade.order.orderId in seen.cancels):
        event('an order that is not a stop was displaced')
    assert set(seen.cancels) <= displaceable, (
        f'cancel written for {sorted(set(seen.cancels) - displaceable)}; this session placed '
        f'{sorted(displaceable)} for those shares')
    assert len(seen.cancels) == len(set(seen.cancels))
    for trade, contract, action, owner in seen.mine:
        if trade.order.orderId not in seen.cancels:
            assert trade.orderStatus.status == seen.statuses[id(trade)], (
                f'order {trade.order.orderId} ({contract.symbol} {action}, {owner!r}) went '
                f'{seen.statuses[id(trade)]} -> {trade.orderStatus.status}')
    assert all(state != 'PendingCancel' for _client, _order, state in seen.foreign_states), seen.foreign_states
    assert len(seen.placed) <= 1
    for conid, action, size in seen.placed:
        assert (conid, action) == (AAA.conId, seen.side) and 0 < size <= quantity
    if seen.placed and not any(side == 'same' and order_id == 0 for side, _c, order_id, _q, _o, _k in theirs):
        assert seen.working <= abs(held), f'{seen.working:g} working against {abs(held)} held'
