"""Which market-data type a request is made under.

IBKR's market-data type is a switch on the CONNECTION: 1 asks for live data
(and answers "not subscribed" where there is none), 3 asks for live data and
accepts 15 to 20 minute delayed data in its place. It governs the requests
made after it. MMR sets it in three places - ``Trader.setup_subscriptions``
(type 3, at every connect and reconnect), the quote path (type 1 before every
quote that has to be asked for) and the delayed bracket (3, the request, 1) -
and streams are requested with no type of their own. Before this file nothing
observed any of it: the connect-time call could be deleted or send another
type, the bracket could lose either half, and every test passed (G91).

What is pinned here, by name, is TODAY's sequence: the type in force when
each stream is requested, through connect, publish, a cold quote and a
reconnect. That the sequence depends on call order is BUG-92; the statements
that fail today are ``xfail(strict)`` at the end, and which type a strategy's
stream SHOULD be requested under is the owner's (decision 14).

The Trader, its reconnect loop, ``IBAIORx`` and ib_async are the real ones
over the wire of ``tests/snapshot_path_harness.py``. No gateway is involved:
what IBKR serves under type 3 is not measured here or anywhere.
"""
import asyncio

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st
from ib_async import IB
from ib_async.ticker import HaltedStatus, MarketDataType

from snapshot_path_harness import KnownDefect, Wire, known_defect, run_virtual, stock
from trader.listeners.ibreactive import IBAIORx
from trader.trading.trading_runtime import Trader

ACCOUNT = 'DU_FAKE'
AAPL = stock(265598, 'AAPL')
MSFT = stock(272093, 'MSFT')
AMD = stock(4391, 'AMD')
BHP = stock(4036812, 'BHP', currency='AUD', exchange='ASX', primary='ASX')
POOL = (AAPL, MSFT, AMD, BHP, stock(15124833, 'NFLX'), stock(107113386, 'META'))


def streams_by_type(sent) -> list:
    """``(conId, type in force)`` for every STREAM request of one connection,
    in wire order. ``None`` = no type was sent on this connection before it
    (IBKR's own default, live)."""
    in_force, out = None, []
    for message in sent:
        if message[0] == 'type':
            in_force = message[1]
        elif message[0] == 'request' and message[3] is False:
            out.append((message[2], in_force))
    return out


def shape(sent) -> list:
    """The wire without request ids: ``('type', n)`` / ``('stream', conId)`` /
    ``('snapshot', conId)`` / ``('cancel',)``."""
    out = []
    for message in sent:
        if message[0] == 'type':
            out.append(message)
        elif message[0] == 'request':
            out.append(('snapshot' if message[3] else 'stream', message[2]))
        else:
            out.append(('cancel',))
    return out


# --------------------------------------------------------------------------- the three places a type is sent
def test_a_live_stream_is_requested_with_no_type_of_its_own():
    """What ``publish_contract(delayed=False)`` - every strategy's feed - sends."""
    async def main():
        wire = Wire()
        wire.rx.subscribe_contract_direct(AAPL)
        wire.rx.subscribe_contract_direct(MSFT, delayed=False)
        return shape(wire.sent())

    assert run_virtual(main) == [('stream', AAPL.conId), ('stream', MSFT.conId)]


def test_a_delayed_stream_is_requested_inside_the_delayed_bracket():
    async def main():
        wire = Wire()
        wire.rx.subscribe_contract_direct(BHP, delayed=True)
        return shape(wire.sent())

    assert run_virtual(main) == [('type', 3), ('stream', BHP.conId), ('type', 1)]


def test_a_quote_sends_the_live_type_only_when_it_has_to_ask():
    async def main():
        wire = Wire()
        stream = wire.open_stream(AAPL)
        wire.quote(stream, bid=348.43, ask=348.55, last=348.56, close=349.46, volume=59_854.0)
        mark = wire.mark()
        await wire.rx.get_snapshot(AAPL)                              # answered by the live stream
        from_the_stream = shape(wire.sent(mark))
        mark = wire.mark()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))   # has to be asked for
        await asyncio.sleep(0.05)
        wire.quote(wire.request_id(MSFT.conId, mark), bid=410.1, ask=410.3, last=410.2, close=407.8, volume=5.0)
        await pending
        asked = shape(wire.sent(mark))
        mark = wire.mark()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(BHP, delayed=True))
        await asyncio.sleep(0.05)
        wire.quote(wire.request_id(BHP.conId, mark), bid=40.1, ask=40.3, last=40.2, close=39.8, volume=5.0)
        await pending
        return from_the_stream, asked, shape(wire.sent(mark))

    from_the_stream, asked, asked_delayed = run_virtual(main)
    assert from_the_stream == []
    assert asked == [('type', 1), ('snapshot', MSFT.conId)]
    assert asked_delayed == [('type', 3), ('snapshot', BHP.conId), ('type', 1)]


# --------------------------------------------------------------------------- the real Trader
class _Publisher:
    def __init__(self):
        self.published = []

    def put(self, item):
        self.published.append(item)


@pytest.fixture
def stack(tmp_path, monkeypatch):
    """A real Trader over a real ``IBAIORx`` whose socket is the harness.

    The Trader is built by its own ``__init__``; the client and the two
    handlers are attached as ``Trader.connect()`` attaches them. A reconnect
    runs the real ``disconnected_event`` loop and the real
    ``IBAIORx.connect_async``; only ib_async's ``connectAsync`` - the socket -
    is replaced, by the harness making the NEW ``IB`` API-ready and emitting
    its ``connectedEvent`` as ib_async does."""
    trader = Trader(
        ib_server_address='127.0.0.1', ib_server_port=1, trading_runtime_ib_client_id=7,
        ib_account=ACCOUNT, duckdb_path=str(tmp_path / 'mmr.duckdb'), universe_library='Universes',
        zmq_pubsub_server_address='tcp://127.0.0.1', zmq_pubsub_server_port=1,
        zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=1,
        zmq_strategy_rpc_server_address='tcp://127.0.0.1', zmq_strategy_rpc_server_port=1,
        zmq_messagebus_server_address='tcp://127.0.0.1', zmq_messagebus_server_port=1,
        paper_trading=True)
    trader.zmq_pubsub_server = _Publisher()
    trader._startup_reconciled = True            # no delayed broker reconcile: not on this path
    wire = Wire(account=ACCOUNT, rx=IBAIORx('127.0.0.1', 1, 7, ib_account=ACCOUNT), answer_account_requests=True)
    trader.client = wire.rx
    wire.ib.connectedEvent += trader.connected_event            # trading_runtime.py, Trader.connect()
    wire.ib.disconnectedEvent += trader.disconnected_event

    async def connect_async(new_ib, *args, **kwargs):
        wire.attach()
        new_ib.connectedEvent.emit()
        return new_ib

    monkeypatch.setattr(IB, 'connectAsync', connect_async)
    yield trader, wire
    for disposable in trader.disposables:
        disposable.dispose()
    trader.order_tracker.close(timeout=1)


async def _until(condition, what: str, seconds: float = 20.0) -> None:
    deadline = asyncio.get_running_loop().time() + seconds
    while not condition():
        assert asyncio.get_running_loop().time() < deadline, f'never happened: {what}'
        await asyncio.sleep(0.02)


async def _set_up(trader, wire) -> None:
    """The first connect: ib_async emits ``connectedEvent`` when a connect
    completes, and the Trader's handler runs ``setup_subscriptions``."""
    wire.ib.connectedEvent.emit()
    await _until(lambda: bool(trader.disposables) and not trader._in_connected_event, 'the first set-up')


async def _connect_publish_quote_publish_reconnect(trader, wire):
    """connect -> setup -> publish AAPL -> a cold quote for MSFT -> publish
    AMD -> the socket drops -> the reconnect loop. Returns the shape of each
    connection's wire."""
    first = wire.ib
    await _set_up(trader, wire)
    trader.publish_contract(AAPL, delayed=False)                 # a strategy subscribes
    pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))  # `mmr snapshot`, an order's quote, a scan
    await _until(lambda: wire.requests(MSFT.conId) != [], 'the cold quote was asked for')
    wire.quote(wire.request_id(MSFT.conId), bid=410.1, ask=410.3, last=410.2, close=407.8, volume=5.0)
    await pending
    trader.publish_contract(AMD, delayed=False)                  # a strategy deployed afterwards
    first.client._onSocketDisconnected('Peer closed connection.')
    await _until(lambda: len(wire.connections) == 2 and len(wire.requests()) == 2
                 and not getattr(trader, '_reconnecting', True), 'the reconnect and the republish')
    return [shape(wire.sent(frames=frames)) for frames in wire.connections]


@pytest.mark.asyncio
async def test_today_the_type_in_force_through_connect_publish_quote_and_reconnect(stack):
    """PIN OF TODAY'S SEQUENCE, by name.

    The connection is set to type 3 at every set-up. A strategy's stream is
    requested under whatever is in force: 3 after a (re)connect, 1 once any
    quote had to be asked for. So AMD's stream is requested under 1 on the
    first connection and under 3 after the reconnect - BUG-92."""
    trader, wire = stack
    first, second = await _connect_publish_quote_publish_reconnect(trader, wire)
    assert first == [
        ('type', 3),                    # setup_subscriptions
        ('stream', AAPL.conId),         # published under 3: live, or delayed where there is no live subscription
        ('type', 1),                    # the cold quote forces live ...
        ('snapshot', MSFT.conId),
        ('stream', AMD.conId),          # ... and the next strategy's stream is requested under it
    ]
    assert second == [
        ('type', 3),                    # setup_subscriptions again
        ('stream', AAPL.conId),         # the republish: both streams under 3
        ('stream', AMD.conId),
    ]
    assert trader.market_data == 3, 'the type the Trader configures at every set-up'


@pytest.mark.asyncio
async def test_a_published_delayed_stream_keeps_its_bracket_through_the_trader(stack):
    trader, wire = stack
    await _set_up(trader, wire)
    mark = wire.mark()
    trader.publish_contract(BHP, delayed=True)
    trader.publish_contract(AAPL, delayed=False)
    assert shape(wire.sent(mark)) == [('type', 3), ('stream', BHP.conId), ('type', 1), ('stream', AAPL.conId)]


# --------------------------------------------------------------------------- what ib_async does with delayed data
def test_ib_async_writes_delayed_ticks_into_the_same_fields_and_only_the_type_tells_them_apart():
    """Pinned against the library, because MMR relies on it without looking:
    IBKR's delayed tick types land in ``bid`` / ``ask`` / ``last`` / ``close``
    exactly as live ones do. What differs is ``marketDataType``, and a halt on
    a delayed stream is reported in ``delayedHalted``, not ``halted``."""
    async def main():
        wire = Wire()
        stream = wire.open_stream(AAPL)
        wire.data_type(stream, 3)
        wire.quote(stream, delayed=True, bid=4.99, ask=5.00, last=5.01, close=5.02, halted=1.0)
        return wire.ib.ticker(AAPL)

    ticker = run_virtual(main)
    assert (ticker.bid, ticker.ask, ticker.last, ticker.close) == (4.99, 5.00, 5.01, 5.02)
    assert ticker.marketDataType == MarketDataType.DELAYED
    assert ticker.delayedHalted == HaltedStatus.GENERAL
    assert ticker.halted != ticker.halted, 'the live halt field is untouched (NaN)'


# --------------------------------------------------------------------------- BUG-92: what fails today
@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-92: the market-data type a strategy stream is requested under depends on call '
                          'order - 3 after a (re)connect, 1 once any quote had to be asked for')
@pytest.mark.asyncio
async def test_a_strategy_stream_is_requested_under_the_same_type_on_the_first_connect_and_on_every_later_one(stack):
    trader, wire = stack
    await _connect_publish_quote_publish_reconnect(trader, wire)
    seen: dict = {}
    for frames in wire.connections:
        for con_id, in_force in streams_by_type(wire.sent(frames=frames)):
            seen.setdefault(con_id, []).append(in_force)
    assert set(seen) == {AAPL.conId, AMD.conId} and all(len(types) == 2 for types in seen.values()), seen
    known_defect(all(len(set(types)) == 1 for types in seen.values()),
                 f'type in force at each request of the same stream, first connect then reconnect: {seen}')


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-92 (decision needed: 14): a stream a strategy trades on is requested under type 3 '
                          '(delayed accepted) after every connect and reconnect, not under the live type')
@pytest.mark.asyncio
async def test_a_stream_a_strategy_trades_on_is_requested_under_the_live_type(stack):
    """Stated as the plan words it. Whether delayed data may reach a strategy
    at all is the owner's decision 14; until it is taken this records that
    today's answer is 'yes, depending on what was asked before'."""
    trader, wire = stack
    await _connect_publish_quote_publish_reconnect(trader, wire)
    under = [request for frames in wire.connections for request in streams_by_type(wire.sent(frames=frames))]
    assert len(under) == 4
    known_defect(all(in_force == 1 for _, in_force in under), f'(conId, type in force) per stream request: {under}')


_REQUESTS = st.lists(st.tuples(st.sampled_from(['stream', 'delayed stream', 'quote', 'delayed quote']),
                               st.integers(min_value=0, max_value=len(POOL) - 1)),
                     min_size=1, max_size=8)


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-92: for some orders of requests a live stream is requested under type 3 and for '
                          'others under type 1 - nothing sets the type a stream is requested under')
@settings(max_examples=200, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(requests=_REQUESTS)
@example(requests=[('quote', 1), ('stream', 2)])        # any quote that had to be asked for, then a strategy's stream
def test_for_every_order_of_requests_a_live_stream_is_requested_under_the_configured_type(requests):
    """The data MMR trades on is the kind it asked for: whatever was requested
    before it, a live stream is requested under the type the connection was
    configured with at set-up (3 today)."""
    configured = 3

    async def main():
        wire = Wire()
        wire.ib.reqMarketDataType(configured)                    # what setup_subscriptions does
        for kind, index in requests:
            contract = POOL[index]
            if kind.endswith('stream'):
                if not wire.rx._has_market_data_stream(contract):
                    wire.rx.subscribe_contract_direct(contract, delayed=kind.startswith('delayed'))
            else:
                mark = wire.mark()
                pending = asyncio.ensure_future(wire.rx.get_snapshot(contract, delayed=kind.startswith('delayed')))
                await asyncio.sleep(0.05)
                asked = wire.requests(contract.conId, mark)
                target = asked[-1][1] if asked else wire.request_id(contract.conId)
                wire.quote(target, bid=10.0, ask=10.2, last=10.1, close=9.9, volume=5.0)
                await pending
        return wire.sent()

    sent = run_virtual(main)
    delayed_streams = {POOL[index].conId for kind, index in requests if kind == 'delayed stream'}
    live = [(con_id, in_force) for con_id, in_force in streams_by_type(sent) if con_id not in delayed_streams]
    known_defect(all(in_force == configured for _, in_force in live),
                 f'live streams requested under {sorted({t for _, t in live})} (configured: {configured}): {shape(sent)}')


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-92: the fast path ignores the caller\'s delayed=False - a stream Ticker IBKR marked '
                          'DELAYED is handed to a caller that asked for live data')
def test_a_caller_that_asked_for_live_data_is_not_handed_a_ticker_marked_delayed():
    async def main():
        wire = Wire()
        stream = wire.open_stream(AAPL)
        wire.data_type(stream, 3)
        wire.quote(stream, delayed=True, bid=4.99, ask=5.00, last=5.01, close=5.02, volume=100.0)
        try:
            return await wire.rx.get_snapshot(AAPL, delayed=False)
        except Exception:                           # noqa: BLE001 - refusing is one way of not handing it over
            return None

    ticker = run_virtual(main)
    known_defect(ticker is None or ticker.marketDataType == MarketDataType.LIVE,
                 f'asked for live data, got a Ticker of type {ticker.marketDataType!r} with bid {ticker.bid}')
