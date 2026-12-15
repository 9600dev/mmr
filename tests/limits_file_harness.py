"""A started trader_service with a broker behind it: orders through the real stack, read at the wire.

A harness, not a test. It exists for one question (BUG-89's exit safety): a service started
with ``--config X`` now judges with X's risk limits - does anything an EXIT sends to the broker
depend on which file the limits came from?

What is real: everything tests/trader_connect_harness.py makes real - the Container on a
trader.yaml on disk, ``Trader.__init__`` and ``Trader.connect()`` with the gate, the limits
loader, the on-disk filter, the tracker and its journal, the executioner, ``IBAIORx`` and the
``ib_async`` IB - and from there the order path itself: an order is handed to the
``TraderServiceApi`` method the RPC server would call, and travels through the Trader, the
executioner, the placement chokepoint and ib_async's own encoder.

What is not: the socket (and, as in the connect harness, the four ZMQ endpoint classes, which
are recorders: the handler is called directly). :class:`Broker` stands behind the socket. It is
the connect harness's scripted gateway, and in addition it

    * holds a book (a long with a protective stop under it, a long with nothing working, a
      short with a resting cover, a forex position) and lists the working orders to both of
      the open-order requests;
    * answers a quote snapshot, the account's daily PnL and - once, at the handshake - its net
      liquidation, so that an OPENING order can be judged at all;
    * answers a margin preview (a what-if order) with margins far inside every limit;
    * TAKES an order: it keeps the request exactly as it arrived on the wire and answers
      'Submitted'; a cancel is kept and answered 'Cancelled'.

It models no fill: a position never changes, and an order that was taken stays working. Every
order is therefore driven in a service of its own (:func:`drive`).

``started`` says how the service was started, which is what decides the file its limits are
read from: ``STANDARD`` (the default path, nothing exported - a host start, flagless),
``CONFIG_FLAG`` (``--config X``, nothing exported) and ``EXPORTED`` (TRADER_CONFIG names the
file - the container, or a launcher that exports it). In the last two the file at the DEFAULT
path states the other limits, so a service that read the wrong file would judge differently.

``TILDE_EXPORTED`` and ``TILDE_CONFIG_FLAG`` are ``EXPORTED`` and ``CONFIG_FLAG`` with a name
that begins with ``~`` and that no shell expanded: the file is below a directory literally
called ``~`` in the working directory, and where the name leads once the ``~`` IS expanded -
under the home directory, which is a directory of the stage - a third file states the other
limits too (``Container.resolve()`` expands such a name on its way to a constructor; the
Container and the limits loader open it as written).
"""
from __future__ import annotations

import os
import re
import shutil
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Optional

import pytest
from google.protobuf.json_format import MessageToDict
from ib_async import Contract, Stock
from ib_async._pb import (
    AccountValue_pb2, CancelOrderRequest_pb2, Contract_pb2, MarketDataRequest_pb2, OpenOrder_pb2, Order_pb2,
    OrderState_pb2, OrderStatus_pb2, PlaceOrderRequest_pb2, PnL_pb2, PnLRequest_pb2, Position_pb2, PositionEnd_pb2,
    TickPrice_pb2, TickSize_pb2, TickSnapshotEnd_pb2,
)

from ib3_harness import proto_frame
from trader.container import Container
from trader.trading.trading_runtime import Trader
from trader_connect_harness import PAPER_ACCOUNT, Gateway, Stage

# Ids of the messages a gateway SENDS (ib_async/decoder.py).
_TICK_PRICE, _TICK_SIZE, _ORDER_STATUS, _OPEN_ORDER, _ACCOUNT_VALUE, _SNAPSHOT_END, _POSITION, _POSITION_END, _PNL = (
    1, 2, 3, 5, 6, 57, 61, 62, 94)
_MARKET_DATA_TYPE = 58

AMD, MSFT, AAPL, EUR, NVDA = 4391, 272093, 265598, 12087792, 4815747
# What the account holds: (conId, symbol, security type, listing / venue, currency, quantity, average cost).
BOOK = (
    (AMD, 'AMD', 'STK', 'NASDAQ', 'USD', '140', 162.37),         # a long, with a protective stop under all of it
    (MSFT, 'MSFT', 'STK', 'NASDAQ', 'USD', '60', 401.12),        # a long with nothing working
    (AAPL, 'AAPL', 'STK', 'NASDAQ', 'USD', '-40', 344.17),       # a short, with a resting cover of part of it
    (EUR, 'EUR', 'CASH', 'IDEALPRO', 'USD', '20000', 1.0873),    # a forex position
)
# (bid, ask, last) of everything an order here names. NVDA is not held.
QUOTES = {AMD: (162.31, 162.42, 162.37), MSFT: (401.02, 401.21, 401.12), AAPL: (344.11, 344.24, 344.17),
          EUR: (1.0872, 1.0874, 1.0873), NVDA: (181.44, 181.57, 181.5)}
NET_LIQUIDATION = '1000000.00'
STOP_ORDER_ID, COVER_ORDER_ID = 41, 42
WORKING_AT_THE_BROKER = 2            # the stop and the cover: what the open-order count starts at

LOOSE = 99                           # max_open_orders far above anything here
TIGHT = WORKING_AT_THE_BROKER        # ... and exactly what is working: every OPENING order is refused
REFUSED_BY_THE_TIGHT_FILE = f'max open orders exceeded: {WORKING_AT_THE_BROKER} >= {TIGHT}'

STANDARD, CONFIG_FLAG, EXPORTED = 'no --config, nothing exported', '--config X, nothing exported', 'TRADER_CONFIG exported'
STARTS = (STANDARD, CONFIG_FLAG, EXPORTED)
# The file named by a name that begins with `~` (see the module docstring).
TILDE_NAME = '~/cfg/named.yaml'
TILDE_EXPORTED = f'TRADER_CONFIG={TILDE_NAME} exported, as written'
TILDE_CONFIG_FLAG = f'--config {TILDE_NAME} as written, nothing exported'
TILDE_STARTS = (TILDE_EXPORTED, TILDE_CONFIG_FLAG)


def working_orders(stop_owner: str) -> tuple:
    """The two orders working at the broker. ``stop_owner`` is the name the AMD stop was
    placed under: 'manual' (the operator's) or a strategy's."""
    return (
        dict(order_id=STOP_ORDER_ID, perm_id=880041, con_id=AMD, symbol='AMD', action='SELL', quantity='140',
             order_type='STP', aux_price=149.38, tif='GTC', order_ref=stop_owner, status='PreSubmitted'),
        dict(order_id=COVER_ORDER_ID, perm_id=880042, con_id=AAPL, symbol='AAPL', action='BUY', quantity='15',
             order_type='LMT', limit_price=338.9, tif='DAY', order_ref='manual', status='Submitted'),
    )


def instrument(con_id: int) -> Contract:
    """The contract a client names for ``con_id``: SMART for a stock, IDEALPRO for forex."""
    if con_id == EUR:
        return Contract(conId=EUR, symbol='EUR', secType='CASH', exchange='IDEALPRO', currency='USD')
    symbol = {AMD: 'AMD', MSFT: 'MSFT', AAPL: 'AAPL', NVDA: 'NVDA'}[con_id]
    return Stock(conId=con_id, symbol=symbol, exchange='SMART', currency='USD')


class Broker(Gateway):
    """The connect harness's gateway with a broker behind it (see the module docstring)."""

    def __init__(self, stop_owner: str = 'manual'):
        super().__init__([PAPER_ACCOUNT], orders=working_orders(stop_owner))
        self.placed: list = []           # every order taken, as the PlaceOrderRequest that arrived
        self.previews: list = []         # every margin preview asked for
        self.cancelled: list = []        # the order id of every cancel, in order

    def accept(self, ib, client_id: int) -> None:
        super().accept(ib, client_id)
        ib.client._onSocketHasData(proto_frame(_ACCOUNT_VALUE, AccountValue_pb2.AccountValue(
            key='NetLiquidation', value=NET_LIQUIDATION, currency='USD', accountName=self.managed[0])))

    def _replies(self, name: str, payload: bytes):
        if name == 'placeOrder':
            request = PlaceOrderRequest_pb2.PlaceOrderRequest.FromString(payload)
            if request.order.whatIf:
                self.previews.append(request)
                yield self._preview(request)
                return
            self.placed.append(request)
            yield proto_frame(_ORDER_STATUS, OrderStatus_pb2.OrderStatus(
                orderId=request.orderId, status='Submitted', filled='0', remaining=request.order.totalQuantity,
                permId=990000 + request.orderId, clientId=self.client_id))
        elif name == 'cancelOrder':
            order_id = CancelOrderRequest_pb2.CancelOrderRequest.FromString(payload).orderId
            self.cancelled.append(order_id)
            yield proto_frame(_ORDER_STATUS, OrderStatus_pb2.OrderStatus(
                orderId=order_id, status='Cancelled', filled='0', remaining='0',
                permId=880000 + order_id, clientId=self.client_id))
        elif name == 'message 1':                                       # a market-data request
            request = MarketDataRequest_pb2.MarketDataRequest.FromString(payload)
            quote = QUOTES.get(request.contract.conId)
            if quote is None or not request.snapshot:
                return
            bid, ask, last = quote
            # IBKR says of what type the data of a request is, before its first tick: live (1).
            # An order path asks (owner decision 7): a quote of no stated type is not known to
            # be live, and no opening is sized or valued on it.
            from ib_async._pb import MarketDataType_pb2
            yield proto_frame(_MARKET_DATA_TYPE, MarketDataType_pb2.MarketDataType(
                reqId=request.reqId, marketDataType=1))
            for tick_type, price in ((1, bid), (2, ask), (4, last), (9, last)):         # 9: the previous close
                yield proto_frame(_TICK_PRICE, TickPrice_pb2.TickPrice(
                    reqId=request.reqId, tickType=tick_type, price=price, size='100'))
            yield proto_frame(_TICK_SIZE, TickSize_pb2.TickSize(reqId=request.reqId, tickType=8, size='1250000'))
            yield proto_frame(_SNAPSHOT_END, TickSnapshotEnd_pb2.TickSnapshotEnd(reqId=request.reqId))
        elif name == 'pnl':
            request = PnLRequest_pb2.PnLRequest.FromString(payload)
            yield proto_frame(_PNL, PnL_pb2.PnL(reqId=request.reqId, dailyPnL=12.5, unrealizedPnL=3.0, realizedPnL=9.5))
        elif name == 'positions':
            for con_id, symbol, security_type, venue, currency, quantity, average_cost in BOOK:
                yield proto_frame(_POSITION, Position_pb2.Position(
                    account=self.managed[0], position=quantity, avgCost=average_cost,
                    contract=Contract_pb2.Contract(conId=con_id, symbol=symbol, secType=security_type,
                                                   exchange=venue, currency=currency)))
            yield proto_frame(_POSITION_END, PositionEnd_pb2.PositionEnd())
        elif name == 'message 5':                                       # this client's open orders
            yield from super()._replies('openOrders', payload)
        else:
            yield from super()._replies(name, payload)

    def _preview(self, request) -> bytes:
        """IB's answer to a what-if order: the order echoed with its margins. 2% of the account
        as initial margin - inside the leverage limit and the cushion, whatever the order."""
        return proto_frame(_OPEN_ORDER, OpenOrder_pb2.OpenOrder(
            orderId=request.orderId, contract=request.contract,
            order=Order_pb2.Order(
                clientId=self.client_id, orderId=request.orderId, action=request.order.action,
                totalQuantity=request.order.totalQuantity, orderType=request.order.orderType,
                account=request.order.account, whatIf=True),
            orderState=OrderState_pb2.OrderState(
                status='PreSubmitted', initMarginBefore=0.0, maintMarginBefore=0.0, equityWithLoanBefore=1000000.0,
                initMarginChange=20000.0, maintMarginChange=15000.0, equityWithLoanChange=0.0,
                initMarginAfter=20000.0, maintMarginAfter=15000.0, equityWithLoanAfter=1000000.0)))


def on_the_wire(request) -> dict:
    """A taken order as it arrived, field for field. The one part that is new at every run -
    the intent id inside the order reference - is replaced by a constant."""
    record = MessageToDict(request)
    order = record.get('order', {})
    if 'orderRef' in order:
        order['orderRef'] = re.sub(r'(\|mmr:\w+:)[0-9a-f]{32}', r'\1<intent>', order['orderRef'])
    return record


def said(result: Any) -> dict:
    """What the handler answered, without what is new at every run."""
    error = str(getattr(result, 'error', '') or '')
    error = re.sub(r'[0-9a-f]{32}', '<intent>', error.split('\nstartup_time:')[0])
    outcome = getattr(result, 'execution_outcome', None)
    if isinstance(outcome, dict):
        outcome = {half: {key: (re.sub(r'[0-9a-f]{32}', '<intent>', str(value).split('\nstartup_time:')[0])
                                if key == 'error' else value) for key, value in detail.items()}
                   for half, detail in outcome.items()}
    return {'success': bool(result.is_success()), 'error': error, 'outcome': outcome}


@dataclass
class Driven:
    """One order, driven through one service."""
    placed: list                     # on_the_wire() of every order the broker took, in order
    cancelled: list                  # the order id of every cancel the broker took, in order
    previews: int                    # how many margin previews were asked for
    answer: dict                     # said() of the handler's result
    limit_in_force: int              # max_open_orders of the gate the service judged with
    trader_config: Optional[str] = None
    requests: list = field(default_factory=list)

    def orders(self) -> list:
        """(symbol, security type, action, quantity, order type) of every order taken."""
        return [(order['contract']['symbol'], order['contract']['secType'], order['order']['action'],
                 float(order['order']['totalQuantity']), order['order']['orderType']) for order in self.placed]

    def to_json(self) -> dict:
        return {'placed': self.placed, 'cancelled': self.cancelled, 'previews': self.previews,
                'answer': self.answer, 'limit_in_force': self.limit_in_force}


def _a_file_below_a_directory_called_tilde(stage: Stage, in_force: int, other: int) -> str:
    """Write the service's file where ``TILDE_NAME`` leads AS WRITTEN from the working directory
    (which becomes the stage's), and a file that states the other limit where the name leads
    once the ``~`` is expanded (HOME becomes a directory of the stage: nothing under the real
    one is read). Returns the name, as written."""
    as_written = stage.tmp_path / TILDE_NAME
    as_written.parent.mkdir(parents=True)
    stage.write_config(path=as_written, max_open_orders=in_force)
    home = stage.tmp_path / 'home'
    expanded = home / TILDE_NAME[2:]
    expanded.parent.mkdir(parents=True)
    stage.write_config(path=expanded, max_open_orders=other, stores='under_home')
    stage.monkeypatch.setenv('HOME', str(home))
    stage.monkeypatch.chdir(stage.tmp_path)
    assert os.path.expanduser(TILDE_NAME) == str(expanded) and os.path.samefile(TILDE_NAME, as_written)
    return TILDE_NAME


def start_service(stage: Stage, started: str, in_force: int, stop_owner: str = 'manual') -> Trader:
    """Write the configuration, start the service that way and wait until it is up. ``in_force``
    is what the file the service is started with states; every other file states the other."""
    other = TIGHT if in_force == LOOSE else LOOSE
    path = ''
    if started == STANDARD:
        stage.write_config(max_open_orders=in_force)
    else:
        stage.write_config(max_open_orders=other, stores='default')            # the file at the default path
        if started in TILDE_STARTS:
            named = _a_file_below_a_directory_called_tilde(stage, in_force, other)
        else:
            named = stage.write_config(path=stage.tmp_path / 'named.yaml', max_open_orders=in_force)
        if started in (CONFIG_FLAG, TILDE_CONFIG_FLAG):
            path = named
        else:
            assert started in (EXPORTED, TILDE_EXPORTED), started
            stage.monkeypatch.setenv('TRADER_CONFIG', named)
    stage.gateway = Broker(stop_owner)
    stage.start_loop()
    trader = (Container(path) if path else Container()).resolve(Trader, simulation=False)
    trader.connect()
    assert stage.settle(lambda: trader.scheduler is not None), 'the first setup never finished'
    assert trader.book.get_open_order_count() == WORKING_AT_THE_BROKER
    return trader


def drive(tmp_path, send: Callable[[Any], Awaitable], started: str, in_force: int, stop_owner: str = 'manual') -> Driven:
    """Start a service (see :func:`start_service`), hand it one order - ``send(api)``, where
    ``api`` is the object whose methods the RPC server calls - and report what reached the
    broker. The service is closed afterwards and leaves nothing behind."""
    with pytest.MonkeyPatch.context() as patch:
        stage = Stage(tmp_path, patch)
        try:
            trader = start_service(stage, started, in_force, stop_owner)
            api = stage.endpoint('RPCServer').arguments['instance']
            before = len(stage.gateway.requests)

            async def hand_over():
                return await send(api)

            result = stage.run(hand_over())
            assert stage.unhandled == [], stage.unhandled
            broker = stage.gateway
            return Driven(
                placed=[on_the_wire(request) for request in broker.placed], cancelled=list(broker.cancelled),
                previews=len(broker.previews), answer=said(result),
                limit_in_force=trader.risk_gate.limits.max_open_orders,
                trader_config=getattr(trader, 'trader_config', None), requests=broker.requests[before:])
        finally:
            stage.close()
            # A start by a name that begins with `~` made a directory literally called `~`. It
            # does not outlive the service: left in pytest's temporary tree it would be one
            # `rm -rf ~`, typed there, away from a home directory.
            shutil.rmtree(tmp_path / '~', ignore_errors=True)


# ── the orders ──────────────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Order:
    """An order as a client hands it over. ``reaches`` is (symbol, security type, action,
    quantity, order type) of what must then be at the broker - ``None``: nothing may be."""
    send: Callable[[Any], Awaitable]
    reaches: Optional[tuple]
    stop_owner: str = 'manual'
    displaces: tuple = ()            # the working orders it must cancel to make room


def _simple(con_id, action, quantity, limit=None):
    return lambda api: api.place_order_simple(instrument(con_id), action, None, quantity, limit, market_order=limit is None)


EXITS = {
    'a plain close': Order(_simple(MSFT, 'SELL', 60), ('MSFT', 'STK', 'SELL', 60.0, 'MKT')),
    'a partial close at a limit': Order(_simple(MSFT, 'SELL', 25, 401.5), ('MSFT', 'STK', 'SELL', 25.0, 'LMT')),
    'the cover of a short': Order(_simple(AAPL, 'BUY', 40), ('AAPL', 'STK', 'BUY', 40.0, 'MKT'),
                                  displaces=(COVER_ORDER_ID,)),
    'a partial cover at a limit': Order(_simple(AAPL, 'BUY', 10, 344.5), ('AAPL', 'STK', 'BUY', 10.0, 'LMT')),
    'a close beside the operator\'s own stop': Order(_simple(AMD, 'SELL', 140), ('AMD', 'STK', 'SELL', 140.0, 'MKT'),
                                                     displaces=(STOP_ORDER_ID,)),
    'the close of a forex position': Order(_simple(EUR, 'SELL', 20000), ('EUR', 'CASH', 'SELL', 20000.0, 'MKT')),
    'a strategy\'s close beside its own stop': Order(
        lambda api: api.place_expressive_order(instrument(AMD), 'SELL', 140, {'order_type': 'MARKET'}, algo_name='orb_amd'),
        ('AMD', 'STK', 'SELL', 140.0, 'MKT'), stop_owner='orb_amd', displaces=(STOP_ORDER_ID,)),
    'a protective stop under an unprotected long': Order(
        lambda api: api.place_standalone_order(instrument(MSFT), 'SELL', 60, 'STP', aux_price=380.0),
        ('MSFT', 'STK', 'SELL', 60.0, 'STP')),
    'a resize that trims a long': Order(
        lambda api: api.resize_position(instrument(MSFT), 45.0), ('MSFT', 'STK', 'SELL', 15.0, 'MKT')),
    # An exit that is HELD today, and must be held the same way: the shares are reserved by a
    # stop that belongs to a strategy, which is left working.
    'the operator\'s close behind a strategy\'s stop': Order(_simple(AMD, 'SELL', 140), None, stop_owner='orb_amd'),
}

# A position-crossing order: its reduction is an exit, its remainder an opening.
FLIPS = {
    'a sell through a long': (_simple(MSFT, 'SELL', 100, 401.0),
                              ('MSFT', 'STK', 'SELL', 60.0, 'LMT'), ('MSFT', 'STK', 'SELL', 40.0, 'LMT')),
    'a buy through a short': (_simple(AAPL, 'BUY', 55, 344.5),
                              ('AAPL', 'STK', 'BUY', 40.0, 'LMT'), ('AAPL', 'STK', 'BUY', 15.0, 'LMT')),
}

OPENS = {
    'a new long at a limit': Order(_simple(NVDA, 'BUY', 5, 181.6), ('NVDA', 'STK', 'BUY', 5.0, 'LMT')),
    'more of a long that is held': Order(_simple(MSFT, 'BUY', 10, 401.3), ('MSFT', 'STK', 'BUY', 10.0, 'LMT')),
    'a new short at a limit': Order(_simple(NVDA, 'SELL', 5, 181.4), ('NVDA', 'STK', 'SELL', 5.0, 'LMT')),
    'an approved opening at the market': Order(
        lambda api: api.place_expressive_order(instrument(NVDA), 'BUY', 5, {'order_type': 'MARKET'}),
        ('NVDA', 'STK', 'BUY', 5.0, 'MKT')),
}
