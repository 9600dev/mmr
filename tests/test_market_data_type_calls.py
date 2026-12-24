"""Which market-data type a request is made under.

IBKR's market-data type is a switch on the CONNECTION: 1 asks for live data
(and answers "not subscribed" where there is none), 3 asks for live data and
accepts 15 to 20 minute delayed data in its place. It governs the requests
served after it. MMR sets it in three places - ``Trader.setup_subscriptions``
(type 3, at every connect and reconnect), the quote path (type 1 before every
quote that has to be asked for) and the delayed bracket (3, the request, 1; for
a quote the 1 comes when IB has served it: ``IBAIORx.DELAYED_HELD_S``) -
and streams are requested with no type of their own. Before this file nothing
observed any of it: the connect-time call could be deleted or send another
type, the bracket could lose either half, and every test passed (G91).

What is pinned here, by name, is TODAY's sequence: the type in force when
each stream is requested, through connect, publish, a cold quote and a
reconnect. That the sequence depends on call order is BUG-92; the statements
that fail today are ``xfail(strict)`` at the end, and which type a strategy's
stream SHOULD be requested under is the owner's (decision 14).

The Trader, its reconnect loop, ``IBAIORx`` and ib_async are the real ones
over the wire of ``tests/snapshot_path_harness.py``. No gateway is involved.
What it does was measured on the paper gateway on 2026-12-23, for shares in
Tokyo without a subscription: it looks at the type when it serves a request,
0.27 s after it for one and 0.77 s for the last of three. With the 1 sent 0.05
or 0.2 s after the request it answered 354, with 0.5 or 1.0 s the delayed price.
The bracket of a quote used to be closed at once, and no request for delayed data
was one. That of a stream still is, as the specification states it
(``tests/invariants/test_ticker_publication_machine.py``): part of decision 14.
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
    ``('snapshot', conId)`` / ``('cancel',)`` - and ``('regulatory request',
    conId)`` for a request nothing here should ever write."""
    out = []
    for message in sent:
        if message[0] == 'type':
            out.append(message)
        elif message[0] == 'request':
            out.append(('snapshot' if message[3] else 'stream', message[2]))
        elif message[0] == 'cancel':
            out.append(('cancel',))
        else:
            out.append((message[0], message[2]))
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


async def _delayed_quote(wire, contract=BHP):
    """A quote with ``delayed`` is asked for, and answered 0.05 s later."""
    mark = wire.mark()
    pending = asyncio.ensure_future(wire.rx.get_snapshot(contract, delayed=True))
    await asyncio.sleep(0.05)
    wire.quote(wire.request_id(contract.conId, mark), bid=40.1, ask=40.3, last=40.2, close=39.8, volume=5.0)
    await pending


def test_a_delayed_quote_holds_the_type_until_ib_has_served_it():
    """IB reads the type when it serves the request, up to a second later: put back at once, every one of them was a request for live data."""
    async def main():
        wire = Wire()
        await _delayed_quote(wire)
        await asyncio.sleep(IBAIORx.DELAYED_HELD_S - 0.2)
        held = shape(wire.sent())
        await asyncio.sleep(0.3)
        return held, shape(wire.sent())

    held, after = run_virtual(main)
    assert held == [('type', 3), ('snapshot', BHP.conId)] and after == [*held, ('type', 1)] and IBAIORx.DELAYED_HELD_S >= 1.0


@pytest.mark.parametrize('next_one, sent', [
    ('live stream', [('type', 1), ('stream', MSFT.conId)]), ('live quote', [('type', 1), ('snapshot', MSFT.conId)]),
    ('delayed stream', [('type', 3), ('stream', MSFT.conId), ('type', 1)]), ('delayed quote', [('type', 3), ('snapshot', MSFT.conId), ('later',), ('type', 1)])])
def test_what_is_asked_for_while_delayed_data_are_still_accepted(next_one, sent):
    """A live request says that it is one, and nothing is sent when the time is over; a delayed quote holds the type for itself."""
    async def main():
        wire = Wire()
        await _delayed_quote(wire)
        await asyncio.sleep(1.0)
        mark = wire.mark()
        if next_one == 'live quote':
            pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
            await asyncio.sleep(0.05)
            wire.quote(wire.request_id(MSFT.conId, mark), bid=40.1, ask=40.3, last=40.2, close=39.8, volume=5.0)
            await pending
        elif next_one == 'delayed quote':
            await _delayed_quote(wire, MSFT)
        else:
            wire.rx.subscribe_contract_direct(MSFT, delayed=next_one == 'delayed stream')
        await asyncio.sleep(IBAIORx.DELAYED_HELD_S - 0.5)                 # that of the first one is over
        at_first = shape(wire.sent(mark))
        await asyncio.sleep(5.0)
        after = shape(wire.sent(mark))
        return at_first + ([('later',)] + after[len(at_first):] if after != at_first else [])

    assert run_virtual(main) == sent


def test_a_batch_of_delayed_quotes_says_it_once():
    """Half of what a scan sent said it again, and the gateway takes a second for every thirty messages."""
    async def main():
        wire, mark = Wire(), None
        pending = [asyncio.ensure_future(wire.rx.get_snapshot(contract, delayed=True)) for contract in POOL[1:]]
        await asyncio.sleep(0.05)
        for contract in POOL[1:]:
            wire.quote(wire.request_id(contract.conId, mark or 0), bid=40.1, ask=40.3, last=40.2, close=39.8, volume=5.0)
        await asyncio.gather(*pending)
        await asyncio.sleep(10.0)
        return shape(wire.sent())

    assert run_virtual(main) == [('type', 3), *(('snapshot', contract.conId) for contract in POOL[1:]), ('type', 1)]


def test_the_type_is_not_put_back_on_another_connection():
    """The one that was made meanwhile has a type of its own."""
    async def main():
        wire = Wire()
        await _delayed_quote(wire)
        wire.ib.client._startTime = object()
        await asyncio.sleep(10.0)
        return shape(wire.sent())

    assert run_virtual(main) == [('type', 3), ('snapshot', BHP.conId)]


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
        await asyncio.sleep(IBAIORx.DELAYED_HELD_S)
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


def _new_trader(duckdb_path: str) -> Trader:
    """A Trader built by its own ``__init__`` (which opens no storage: that
    is ``connect()``'s), with a publisher that only records."""
    trader = Trader(
        ib_server_address='127.0.0.1', ib_server_port=1, trading_runtime_ib_client_id=7,
        ib_account=ACCOUNT, duckdb_path=duckdb_path, universe_library='Universes',
        zmq_pubsub_server_address='tcp://127.0.0.1', zmq_pubsub_server_port=1,
        zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=1,
        zmq_strategy_rpc_server_address='tcp://127.0.0.1', zmq_strategy_rpc_server_port=1,
        zmq_messagebus_server_address='tcp://127.0.0.1', zmq_messagebus_server_port=1,
        paper_trading=True)
    trader.zmq_pubsub_server = _Publisher()
    return trader


@pytest.fixture
def stack(tmp_path, monkeypatch):
    """A real Trader over a real ``IBAIORx`` whose socket is the harness.

    The Trader is built by its own ``__init__``; the client and the two
    handlers are attached as ``Trader.connect()`` attaches them. A reconnect
    runs the real ``disconnected_event`` loop and the real
    ``IBAIORx.connect_async``; only ib_async's ``connectAsync`` - the socket -
    is replaced, by the harness making the NEW ``IB`` API-ready and emitting
    its ``connectedEvent`` as ib_async does."""
    trader = _new_trader(str(tmp_path / 'mmr.duckdb'))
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
# BUG-92 is that the type a strategy's stream is requested under depends on
# what happened to be asked before it. Two of the statements below say exactly
# that and no more - the first (through the real Trader, across a reconnect)
# and the third (for every order of requests). They do not choose WHICH type
# is the right one (owner decision 14): a repair that requests every strategy
# stream under the live type, and one that requests every one under the
# configured type, both make them pass. The second is the plan's own wording
# and does take a side - the live type; it carries the decision's number for
# that reason.
@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-92: the market-data type a strategy stream is requested under depends on call '
                          'order - 3 after a (re)connect, 1 once any quote had to be asked for')
@pytest.mark.asyncio
async def test_a_strategy_stream_is_requested_under_the_same_type_on_the_first_connect_and_on_every_later_one(stack):
    """Through the real Trader: the same stream, requested on the first
    connection and again by the republish after a reconnect, goes out under
    one type - whichever."""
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
    """Stated as the plan words it, and the one statement here that takes a
    side of owner decision 14: whether delayed data may reach a strategy at
    all. Until that is decided this records that today's answer is 'yes,
    depending on what was asked before'. If the decision is that it may (the
    connection stays configured for type 3 and every stream is requested
    under it), this statement is withdrawn rather than repaired; the one
    above and the one below are the ones that must hold either way."""
    trader, wire = stack
    await _connect_publish_quote_publish_reconnect(trader, wire)
    under = [request for frames in wire.connections for request in streams_by_type(wire.sent(frames=frames))]
    assert len(under) == 4
    known_defect(all(in_force == 1 for _, in_force in under), f'(conId, type in force) per stream request: {under}')


_REQUESTS = st.lists(st.tuples(st.sampled_from(['stream', 'delayed stream', 'quote', 'delayed quote']),
                               st.integers(min_value=0, max_value=len(POOL) - 1)),
                     min_size=1, max_size=8)


@pytest.fixture(scope='module')
def unopened_database(tmp_path_factory) -> str:
    """A database path for Traders that never connect (``Trader.__init__``
    opens no storage; ``connect()`` does, and is not called)."""
    return str(tmp_path_factory.mktemp('market-data-type') / 'mmr.duckdb')


def _live_streams(requests, duckdb_path: str) -> list:
    """``(conId, type in force)`` for every LIVE stream that ``requests`` - a
    list of ``(kind, index into POOL)`` - caused to be requested, on a
    connection that has just been set up.

    Set-up here is the one statement of ``Trader.setup_subscriptions`` that
    concerns market data: the Trader's configured type is sent (that it is,
    at every connect, is what the sequence test above pins through the real
    set-up). A stream is requested the way a strategy's is, through
    ``Trader.publish_contract``; a quote through the quote path, and answered."""
    async def main():
        trader = _new_trader(duckdb_path)
        wire = Wire(account=ACCOUNT)
        trader.client = wire.rx
        wire.ib.reqMarketDataType(trader.market_data)
        delayed_requests: set = set()
        for kind, index in requests:
            contract, delayed, mark = POOL[index], kind.startswith('delayed'), wire.mark()
            if kind.endswith('stream'):
                trader.publish_contract(contract, delayed=delayed)       # publishing an instrument again sends nothing
                if delayed:
                    delayed_requests |= {request[1] for request in wire.requests(contract.conId, mark)}
            else:
                pending = asyncio.ensure_future(wire.rx.get_snapshot(contract, delayed=delayed))
                await asyncio.sleep(0.05)
                asked = wire.requests(contract.conId, mark)
                # a quote for a streamed instrument sends nothing: what answers it is its stream
                wire.quote(asked[-1][1] if asked else wire.request_id(contract.conId),
                           bid=10.0, ask=10.2, last=10.1, close=9.9, volume=5.0)
                await pending
        in_force, live = None, []
        for message in wire.sent():
            if message[0] == 'type':
                in_force = message[1]
            elif message[0] == 'request' and message[3] is False and message[1] not in delayed_requests:
                live.append((message[2], in_force))
        return live

    return run_virtual(main)


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-92: the market-data type a live stream is requested under depends on what was '
                          'requested before it - a stream requested alone right after set-up goes out under one '
                          'type, the same stream after any quote that had to be asked for under another')
@settings(max_examples=200, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(requests=_REQUESTS)
@example(requests=[('quote', 1), ('stream', 2)])        # any quote that had to be asked for, then a strategy's stream
def test_whatever_was_requested_before_it_a_live_stream_is_requested_under_the_type_a_lone_stream_gets(
        unopened_database, requests):
    """The data MMR trades on is the kind it asked for - WHICHEVER kind that
    is. For every order of streams, delayed streams, quotes and delayed
    quotes, a live stream goes out under the type a live stream gets when it
    is the only thing requested after set-up.

    The reference is the implementation's own answer, not a number written
    here: which type a strategy's stream should be requested under is owner
    decision 14, and this statement holds under either answer. What it rules
    out is today's behaviour, where the answer is whatever ran last."""
    ((_, alone),) = _live_streams([('stream', 0)], unopened_database)
    live = _live_streams(requests, unopened_database)
    known_defect(all(in_force == alone for _, in_force in live),
                 f'a live stream requested alone after set-up goes out under type {alone}; after {requests} live '
                 f'streams went out under {sorted({in_force for _, in_force in live}, key=str)}')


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
    handed = None if ticker is None else (ticker.marketDataType, ticker.bid)       # None: it was refused
    known_defect(ticker is None or ticker.marketDataType == MarketDataType.LIVE,
                 f'asked for live data, got a Ticker of (market-data type, bid) {handed}')
