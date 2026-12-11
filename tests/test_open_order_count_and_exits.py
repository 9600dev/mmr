"""The open-order count refuses opening orders and never reaches an exit.

``max_open_orders`` is read from the book: every order whose newest status
says it can still execute. ib_async marks a LIVE order that drew a warning
with the status ``ValidationError`` - the 2109 every MARKET / STOP order
draws, the 399 "held until the venue opens" notice - and keeps the marker
until IB's next status, which for a held order is hours away. Until 2026-12
the book did not list that status (nor ``ApiUpdate``), so such an order was
not counted (BUG-46, part b). Counting it can only refuse MORE, and what it
refuses has to be an opening order and nothing else: an exit is never
refusable.

This file follows the count through the real stack, entered at the RPC
handlers, and looks at what reaches the broker:

* fifteen live orders carrying the marker refuse an OPENING order on both
  order paths, in the gate's own words; fourteen do not, and neither do
  fifteen finished ones;
* every kind of EXIT writes exactly the same frames to the socket beside those
  fifteen as beside fifteen finished orders - a close, a partial close, a
  limit close, the cover of a short, a close beside the owner's working stop,
  a stop replaced by a trailing stop, a strategy's close and its stop, the
  emergency close, a resize trim, an option;
* an order that crosses the position keeps its reduction, frame for frame,
  and loses only its opening half.

WHAT IS REAL: ``TraderServiceApi``, ``Trader`` with its durable intent
journal, ``TradeExecutioner`` (the gates, reduction coordination, the
chokepoint), ``RiskGate``, ``Trader.gather_risk_inputs`` reading
NetLiquidation from the account rows and the count from a real
``BookSubject`` fed by the session's order events as
``Trader.setup_subscriptions`` feeds it, and a real ib_async ``IB`` whose
wrapper sets every status here (``tests/ib_boundary_harness.py``).
WHAT IS SCRIPTED: the gateway's answers, the margin preview and the day's PnL
(a healthy account), which are not this boundary.
"""
import asyncio
import datetime as dt
import re
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional

import pytest
from google.protobuf.json_format import MessageToDict
from ib_async import Option, Stock
from ib_async._pb import CancelOrderRequest_pb2, PlaceOrderRequest_pb2

from ib3_harness import PLACE_ORDER
from ib_boundary_harness import CANCEL_ORDER, close_trader, frame_message_id, trader_on_real_ib
from review.test_review_order_contract import _stock
from trader.common.ib_compat import new_limit_order
from trader.data.event_store import EventStore
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.book import BookSubject
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trader.trading.risk_gate import RiskGate, RiskLimits

OUTSIDE_RTH = ("Order Event Warning:Attribute 'Outside Regular Trading Hours' is ignored based on the order type "
               'and destination.')
# An option on the harness's stock: its own conId, one contract is 100 shares.
CALL = Option('AUDIT', '20270115', 10.0, 'C', 'SMART', multiplier='100', currency='USD', conId=400)

# What the fifteen other orders on the book are, per world.
FINISHED = 'Cancelled'                              # the control: fifteen orders that are over
MARKERS = ('ValidationError', 'ApiUpdate')          # live, and not counted before BUG-46 (b) was fixed
CAP = 15                                            # RiskLimits().max_open_orders


@dataclass
class Seen:
    """What one order request did: the reply, and every frame that places or
    cancels an order, in the order it was written."""
    ok: bool
    error: str
    traffic: list
    counted: int                    # the book's open-order count when the request arrived

    def orders(self) -> list:
        """The traffic in short: (order type, action, quantity) or ('cancel', which placed order)."""
        placed, out = [], []
        for kind, what in self.traffic:
            if kind == 'place':
                placed.append(what['orderId'])
                out.append((what['order']['orderType'], what['order']['action'], float(what['order']['totalQuantity'])))
            else:
                out.append(('cancel', placed.index(what)))
        return out


def _traffic(gateway, start: int) -> list:
    """Every PlaceOrderRequest (in full, as protobuf's own JSON form) and every
    cancel written to the socket after ``start``."""
    out = []
    for frame in gateway.sent[start:]:
        message_id, payload = frame_message_id(frame), frame[8:]
        if message_id == PLACE_ORDER:
            request = MessageToDict(PlaceOrderRequest_pb2.PlaceOrderRequest.FromString(payload))
            reference = request.get('order', {}).get('orderRef')
            if reference:
                # a server-generated intent id is a fresh uuid per request
                request['order']['orderRef'] = re.sub(r'[0-9a-f]{32}', '<intent>', reference)
            out.append(('place', request))
        elif message_id == CANCEL_ORDER:
            out.append(('cancel', CancelOrderRequest_pb2.CancelOrderRequest.FromString(payload).orderId))
    return out


def _use_the_real_event_store(trader, ib, path) -> None:
    """Production's DuckDB event store in place of the review harness's list
    (whose query cannot compare the lifecycle tracker's timestamps with the
    cutoff the gate's order-rate check asks for), with the lifecycle tracker
    re-seated on it and wired to the session as ``setup_subscriptions`` wires it."""
    old = trader.order_tracker
    ib.orderStatusEvent.disconnect(old.on_trade)
    ib.execDetailsEvent.disconnect(old.on_execution)
    old.close(timeout=1)
    if old._journal is not None:
        old._journal.close()
    if old._temporary is not None:
        old._temporary.cleanup()
    trader.event_store = EventStore(str(path))
    trader.order_tracker = OrderLifecycleTracker(trader.event_store)
    ib.orderStatusEvent.connect(trader.order_tracker.on_trade, keep_ref=True)
    ib.execDetailsEvent.connect(trader.order_tracker.on_execution, keep_ref=True)


async def _world(directory, *, held=100, calls_held=0, others: Optional[str] = FINISHED, how_many=CAP):
    """``(trader, api, ib, gateway)``: ``held`` shares of the stock (and
    ``calls_held`` option contracts) at the broker, and ``how_many`` orders in
    OTHER instruments on the book - each taken by the broker and then left in
    the status ``others`` (``None``: no other orders at all)."""
    directory.mkdir(parents=True, exist_ok=True)
    trader, ib, gateway = trader_on_real_ib(directory, held=held)
    trader.ACCEPTANCE_TIMEOUT_S = 0.5
    trader.executioner._cancel_wait_timeout = 0.5
    trader.startup_time = dt.datetime(2026, 12, 8, 9, 0)    # a refusal on the direct path reports it
    # The review harness stands in for the gate and its inputs; put the real ones back.
    _use_the_real_event_store(trader, ib, directory / 'events.duckdb')
    trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
    del trader.gather_risk_inputs                           # -> Trader.gather_risk_inputs
    trader._read_account_daily_pnl = lambda: (0.0, True)
    trader.book = BookSubject()
    await trader.book.subscribe_to_eventkit_event(          # as Trader.setup_subscriptions subscribes it
        [ib.orderStatusEvent, ib.orderModifyEvent, ib.newOrderEvent, ib.cancelOrderEvent, ib.openOrderEvent])
    if calls_held:
        gateway.position_rows.append((trader.ib_account, CALL, str(calls_held), 1.0))
        gateway.position(trader.ib_account, CALL, str(calls_held), 1.0)
    for index in range(how_many if others else 0):
        other = Stock(f'OTH{index:02d}', 'SMART', 'USD', conId=500 + index)
        trade = ib.placeOrder(other, new_limit_order('BUY', 1, 5.0, account=trader.ib_account, tif='GTC'))
        gateway.accept(trade.order.orderId, 'Submitted')
        if others == 'ValidationError':
            gateway.error(trade.order.orderId, 2109, OUTSIDE_RTH)      # ib_async's own marker, set by its wrapper
        else:
            gateway.status(trade.order.orderId, others)
        assert trade.orderStatus.status == others
        assert trade.isActive() is (others != FINISHED) and trade.isDone() is (others == FINISHED)
    gateway.acknowledge_orders('Submitted')                 # from here on: an ordinary, healthy gateway
    return trader, TraderServiceApi(trader), ib, gateway


async def _observe(directory, request: Callable[[Any, Any], Awaitable], **world) -> Seen:
    trader, api, ib, gateway = await _world(directory, **world)
    try:
        counted, start = trader.book.get_open_order_count(), len(gateway.sent)
        result = await request(trader, api)
        await asyncio.sleep(0)                               # let the gateway answer what was just sent
        return Seen(result.is_success(), re.sub(r'[0-9a-f]{32}', '<intent>', str(result.error or '')),
                    _traffic(gateway, start), counted)
    finally:
        close_trader(trader)


# --------------------------------------------------------------------------
# The requests. Each is what a caller sends to the RPC handler.
# --------------------------------------------------------------------------

def _expressive(action, quantity, spec=None, contract=None, **owner):
    return lambda trader, api: api.place_expressive_order(
        contract or _stock(), action, quantity, spec or {'order_type': 'MARKET'}, **owner)


def _direct(action, quantity, limit=None):
    return lambda trader, api: api.place_order_simple(
        _stock(), action, equity_amount=None, quantity=quantity, limit_price=limit, market_order=limit is None)


def _standalone(order_type, **order):
    return lambda trader, api: api.place_standalone_order(_stock(), 'SELL', 100, order_type, **order)


def _after(first, then):
    """``first`` (which must succeed) and then ``then``; the reply is ``then``'s."""
    async def both(trader, api):
        before = await first(trader, api)
        assert before.is_success(), before.error
        return await then(trader, api)
    return both


# name -> (the position held, the request, what it must send in the control world)
EXITS = {
    'close, expressive path': (dict(held=100), _expressive('SELL', 100, algo_name='global', client_intent_id='close-1'),
                               [('MKT', 'SELL', 100.0)]),
    'close, direct path': (dict(held=100), _direct('SELL', 100), [('MKT', 'SELL', 100.0)]),
    'partial close, expressive path': (dict(held=100), _expressive('SELL', 40, algo_name='global'),
                                       [('MKT', 'SELL', 40.0)]),
    'partial close, direct path': (dict(held=100), _direct('SELL', 40), [('MKT', 'SELL', 40.0)]),
    'limit close': (dict(held=100), _expressive('SELL', 100, {'order_type': 'LIMIT', 'limit_price': 11.0},
                                                algo_name='global'), [('LMT', 'SELL', 100.0)]),
    'cover of a short, expressive path': (dict(held=-100), _expressive('BUY', 100, algo_name='global'),
                                          [('MKT', 'BUY', 100.0)]),
    'cover of a short, direct path': (dict(held=-100), _direct('BUY', 100), [('MKT', 'BUY', 100.0)]),
    'close beside the owner\'s working stop': (
        dict(held=100), _after(_standalone('STP', aux_price=8), _expressive('SELL', 100, algo_name='global')),
        [('STP', 'SELL', 100.0), ('cancel', 0), ('MKT', 'SELL', 100.0)]),
    'stop replaced by a trailing stop': (
        dict(held=100), _after(_standalone('STP', aux_price=8), _standalone('TRAIL', trailing_percent=5)),
        [('STP', 'SELL', 100.0), ('cancel', 0), ('TRAIL', 'SELL', 100.0)]),
    'a strategy\'s close': (dict(held=100), _expressive('SELL', 100, algo_name='orb_x', client_intent_id='orb_x-exit-1'),
                            [('MKT', 'SELL', 100.0)]),
    'a strategy\'s stop': (dict(held=100), _standalone('STP', aux_price=9.2, order_ref='orb_x',
                                                       client_intent_id='orb_x-stop-1'), [('STP', 'SELL', 100.0)]),
    'emergency close': (dict(held=100), lambda trader, api: api.emergency_close_position(
        100, 100.0, 'orb_x', 'orb_x-emergency-1'), [('MKT', 'SELL', 100.0)]),
    'resize trim': (dict(held=100), lambda trader, api: api.resize_position(_stock(), 60.0, 'resize-1'),
                    [('MKT', 'SELL', 40.0)]),
    'close of an option': (dict(held=100, calls_held=2), _expressive('SELL', 2, contract=CALL, algo_name='global'),
                           [('MKT', 'SELL', 2.0)]),
}

# An order that crosses the position: SELL 150 against 100 held is a close of
# 100 and an opening short of 50.
FLIPS = {
    'expressive path': _expressive('SELL', 150, algo_name='global', client_intent_id='flip-1'),
    'direct path': _direct('SELL', 150),
}

OPENS = {
    'limit, expressive path': _expressive('BUY', 10, {'order_type': 'LIMIT', 'limit_price': 10.0}, algo_name='global'),
    'limit, direct path': _direct('BUY', 10, limit=10.0),
    'market, expressive path': _expressive('BUY', 10, algo_name='global'),
    'market, direct path': _direct('BUY', 10),
}


# --------------------------------------------------------------------------
# Exits
# --------------------------------------------------------------------------

_CONTROL: dict = {}


async def _control(tmp_path, name) -> Seen:
    """The exit ``name`` in the control world - fifteen FINISHED orders on the
    book, none of them open - observed once and kept (it is plain data)."""
    if name not in _CONTROL:
        position, request, _ = EXITS[name]
        _CONTROL[name] = await _observe(tmp_path / 'control', request, others=FINISHED, **position)
    return _CONTROL[name]


@pytest.mark.parametrize('name', sorted(EXITS))
@pytest.mark.asyncio
async def test_an_exit_is_sent_and_is_what_it_says(tmp_path, name):
    seen = await _control(tmp_path, name)
    assert seen.counted == 0
    assert seen.ok, seen.error
    assert seen.orders() == EXITS[name][2]


@pytest.mark.parametrize('marker', MARKERS)
@pytest.mark.parametrize('name', sorted(EXITS))
@pytest.mark.asyncio
async def test_an_exit_writes_the_same_frames_beside_fifteen_live_marked_orders(tmp_path, name, marker):
    # ... as beside fifteen finished ones: the count is at the cap in one
    # world and zero in the other, and not one field of the exit differs.
    position, request, expected = EXITS[name]
    control = await _control(tmp_path, name)
    beside = await _observe(tmp_path / 'marked', request, others=marker, **position)
    assert (control.counted, beside.counted) == (0, CAP)
    assert beside.ok, beside.error
    assert beside.traffic == control.traffic
    assert beside.orders() == expected


@pytest.mark.parametrize('name', sorted(EXITS))
@pytest.mark.asyncio
async def test_an_exit_is_sent_however_far_past_the_cap_the_book_is(tmp_path, name):
    position, request, expected = EXITS[name]
    seen = await _observe(tmp_path / 'far', request, others='ValidationError', how_many=3 * CAP, **position)
    assert seen.counted == 3 * CAP
    assert seen.ok, seen.error
    assert seen.orders() == expected


# --------------------------------------------------------------------------
# Opens
# --------------------------------------------------------------------------

@pytest.mark.parametrize('marker', MARKERS)
@pytest.mark.parametrize('name', sorted(OPENS))
@pytest.mark.asyncio
async def test_fifteen_live_marked_orders_refuse_an_opening_order(tmp_path, name, marker):
    seen = await _observe(tmp_path / 'marked', OPENS[name], held=0, others=marker)
    assert seen.counted == CAP
    assert not seen.ok
    assert f'max open orders exceeded: {CAP} >= {CAP}' in seen.error
    assert seen.traffic == []                               # nothing was placed and nothing was cancelled


@pytest.mark.parametrize('marker', MARKERS)
@pytest.mark.parametrize('name', sorted(OPENS))
@pytest.mark.asyncio
async def test_fourteen_do_not(tmp_path, name, marker):
    seen = await _observe(tmp_path / 'below', OPENS[name], held=0, others=marker, how_many=CAP - 1)
    assert seen.counted == CAP - 1
    assert seen.ok, seen.error
    assert [order[1:] for order in seen.orders()] == [('BUY', 10.0)]


@pytest.mark.parametrize('name', sorted(OPENS))
@pytest.mark.asyncio
async def test_fifteen_finished_orders_refuse_nothing(tmp_path, name):
    seen = await _observe(tmp_path / 'control', OPENS[name], held=0, others=FINISHED)
    assert seen.counted == 0
    assert seen.ok, seen.error
    assert [order[1:] for order in seen.orders()] == [('BUY', 10.0)]


@pytest.mark.parametrize('marker', MARKERS)
@pytest.mark.asyncio
async def test_an_open_beside_a_position_is_refused_and_the_close_of_that_position_is_not(tmp_path, marker):
    # The same book, the same instrument, one request after the other: the
    # open is refused for the count and the exit goes out.
    async def open_then_close(trader, api):
        opened = await OPENS['limit, expressive path'](trader, api)
        assert not opened.is_success() and f'max open orders exceeded: {CAP} >= {CAP}' in opened.error
        return await EXITS['close, expressive path'][1](trader, api)

    seen = await _observe(tmp_path / 'marked', open_then_close, held=100, others=marker)
    assert seen.counted == CAP
    assert seen.ok, seen.error
    assert seen.orders() == [('MKT', 'SELL', 100.0)]


# --------------------------------------------------------------------------
# An order that crosses the position
# --------------------------------------------------------------------------

@pytest.mark.parametrize('name', sorted(FLIPS))
@pytest.mark.asyncio
async def test_a_crossing_order_places_both_halves_when_nothing_else_is_open(tmp_path, name):
    seen = await _observe(tmp_path / 'control', FLIPS[name], held=100, others=FINISHED)
    assert seen.ok, seen.error
    assert seen.orders() == [('MKT', 'SELL', 100.0), ('MKT', 'SELL', 50.0)]


@pytest.mark.parametrize('marker', MARKERS)
@pytest.mark.parametrize('name', sorted(FLIPS))
@pytest.mark.asyncio
async def test_a_crossing_order_keeps_its_reduction_and_loses_only_its_opening_half(tmp_path, name, marker):
    control = await _observe(tmp_path / 'control', FLIPS[name], held=100, others=FINISHED)
    beside = await _observe(tmp_path / 'marked', FLIPS[name], held=100, others=marker)
    assert beside.counted == CAP
    # the reduction: the same frame as with nothing else open
    assert beside.traffic == control.traffic[:1]
    assert beside.orders() == [('MKT', 'SELL', 100.0)]
    # the opening half: refused by the count, which by then includes the
    # reduction itself. (Whether the reply as a whole reads as a failure is
    # each path's own convention: the expressive path fails it, the direct
    # path answers the reduction's receipt with the refusal beside it.)
    assert 'PARTIAL' in beside.error
    assert f'max open orders exceeded: {CAP + 1} >= {CAP}' in beside.error
