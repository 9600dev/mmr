"""What ib_async 3 does when a connection ends: the library behaviours every
reconnect in MMR rests on, pinned against the library itself.

``Trader.reconnect()`` is two lines: it closes the socket and returns. That a
reconnect FOLLOWS is ib_async's doing - a voluntary disconnect emits
``disconnectedEvent`` - and so is everything the reconnect loop takes for
granted while it runs: a peer close is announced the same way, a request that
was waiting for an answer is failed rather than left waiting, and a request
made on a closed connection is refused on the spot. None of that is MMR code,
and none of it was pinned: with any one of them changed in the library, every
test in the repository still passed and a 1101 ("restored, data lost") or a
silent link closed the socket for good.

Each test states one behaviour on a real ``ib_async.IB`` driven to API-ready
by ``tests/ib3_harness.py``. An ib_async upgrade that changes one fails here,
by name, instead of in a live session.

(``tests/test_ib_async3_port.py`` pins what a dropped socket does to an ORDER
- the ``Disconnected`` status. This file is about the connection.)
"""
import asyncio
from types import SimpleNamespace

import pytest
from ib_async import IB, Contract, Order

from ib3_harness import make_ready, order_ids_sent
from trader.trading import trading_runtime
from trader.trading.trading_runtime import Trader


def _ready_ib(**ready) -> IB:
    ib = IB()
    ib.frames = make_ready(ib, **ready)
    return ib


def _peer_closes(ib: IB, error: Exception | None = None) -> None:
    """What asyncio does when the far end closes the socket: it tells the
    protocol object, which is ib_async's ``Connection``."""
    ib.client.conn.connection_lost(error)


def _voluntary(ib: IB, error: Exception | None = None) -> None:
    ib.disconnect()


ENDINGS = [pytest.param(_voluntary, id='this side closes it'),
           pytest.param(_peer_closes, id='the gateway closes it')]

# The requests MMR waits on while it connects and re-subscribes (ib_async's
# own connect, Trader.setup_subscriptions, the execution replay, the ping).
WAITED_ON = [
    pytest.param(lambda ib: ib.reqPositionsAsync(), id='positions'),
    pytest.param(lambda ib: ib.reqAllOpenOrdersAsync(), id='all open orders'),
    pytest.param(lambda ib: ib.reqOpenOrdersAsync(), id='open orders'),
    pytest.param(lambda ib: ib.reqCompletedOrdersAsync(False), id='completed orders'),
    pytest.param(lambda ib: ib.reqExecutionsAsync(), id='executions'),
    pytest.param(lambda ib: ib.reqCurrentTimeAsync(), id='current time'),
]


# ------------------------------------------------------------------ the event (variants L1 and L4)

@pytest.mark.parametrize('end', ENDINGS)
def test_the_end_of_a_connection_is_announced_exactly_once(end):
    """Trader.connect() and the reconnect loop attach ``disconnected_event`` to
    this event and to nothing else. If a way of ending is silent, that ending
    is never followed by a reconnect."""
    ib = _ready_ib()
    heard = []
    ib.disconnectedEvent += lambda: heard.append('disconnected')
    assert ib.isConnected() is True

    end(ib)

    assert heard == ['disconnected']
    assert ib.isConnected() is False
    ib.disconnect()                      # closing what is closed says nothing more
    assert heard == ['disconnected']


def test_a_peer_close_with_an_error_is_announced_too():
    ib = _ready_ib()
    heard = []
    ib.disconnectedEvent += lambda: heard.append('disconnected')
    _peer_closes(ib, ConnectionResetError(54, 'Connection reset by peer'))
    assert heard == ['disconnected'] and ib.isConnected() is False


def test_a_connection_that_never_became_ready_ends_without_the_event():
    """The other half of the contract, so the reconnect loop's own failed
    attempts do not each start another loop: an IB object whose connect never
    reached API-ready announces nothing when it is closed."""
    ib = IB()
    heard = []
    ib.disconnectedEvent += lambda: heard.append('disconnected')
    ib.disconnect()
    _peer_closes(ib)
    assert heard == []


def test_the_handler_runs_after_the_connection_reads_closed():
    """disconnected_event looks at ``isConnected()`` first, to tell this
    connection's end from a late notice about one already replaced."""
    ib = _ready_ib()
    seen = []
    ib.disconnectedEvent += lambda: seen.append(ib.isConnected())
    _peer_closes(ib)
    assert seen == [False]


# --------------------------------------------------------- requests in flight (variant L2)

@pytest.mark.asyncio
@pytest.mark.parametrize('request_', WAITED_ON)
@pytest.mark.parametrize('end', ENDINGS)
async def test_a_request_waiting_for_its_answer_is_failed_when_the_connection_ends(end, request_):
    """setup_subscriptions notices a drop only because the request it is
    waiting on raises. Left pending, each wait would run out its own bound
    (30 s for positions and open orders) on a socket that is already gone -
    or, where there is no bound, never return."""
    ib = _ready_ib()
    waiting = asyncio.ensure_future(request_(ib))
    await asyncio.sleep(0)
    assert not waiting.done()

    end(ib)

    with pytest.raises(ConnectionError):
        await asyncio.wait_for(waiting, 1.0)


@pytest.mark.asyncio
async def test_every_waiter_of_a_shared_request_is_failed():
    """Several callers can wait on one positions (or ping) request."""
    ib = _ready_ib()
    waiting = [asyncio.ensure_future(ib.reqCurrentTimeAsync()) for _ in range(3)]
    await asyncio.sleep(0)
    _peer_closes(ib)
    results = await asyncio.wait_for(asyncio.gather(*waiting, return_exceptions=True), 1.0)
    assert [type(result) for result in results] == [ConnectionError] * 3


# ------------------------------------------- a request on a closed connection (variant L3)

@pytest.mark.asyncio
@pytest.mark.parametrize('request_', WAITED_ON)
@pytest.mark.parametrize('end', ENDINGS)
async def test_a_request_on_a_closed_connection_is_refused_instead_of_waiting(end, request_):
    ib = _ready_ib()
    end(ib)
    with pytest.raises(ConnectionError):
        await asyncio.wait_for(request_(ib), 1.0)


@pytest.mark.parametrize('end', ENDINGS)
def test_a_closed_connection_allocates_no_order_id(end):
    """reserve_broker_order asks for the id first; this refusal is what makes
    an order attempted while the socket is down a clean 'nothing was sent'."""
    ib = _ready_ib()
    end(ib)
    with pytest.raises(ConnectionError):
        ib.client.getReqId()


@pytest.mark.parametrize('end', ENDINGS)
def test_an_order_placed_on_a_closed_connection_raises_and_leaves_no_trade(end):
    """ib_async 3 sends before it records the Trade, so a refused send leaves
    nothing behind: ``ib.trades()`` is how MMR tells an order this session
    handed to the wire from one it did not (the phantom-reservation rule)."""
    ib = _ready_ib(next_valid_id=40)
    order = Order(orderId=41, action='SELL', totalQuantity=25, orderType='MKT', tif='DAY', account='DU_FAKE')
    contract = Contract(secType='STK', conId=4036818, symbol='BHP', exchange='ASX', currency='AUD')
    end(ib)
    before = len(ib.frames)

    with pytest.raises(ConnectionError):
        ib.placeOrder(contract, order)

    assert ib.trades() == [] and ib.openTrades() == []
    assert order_ids_sent(ib.frames[before:]) == []


@pytest.mark.parametrize('end', ENDINGS)
def test_a_market_data_request_on_a_closed_connection_is_refused(end):
    """publish_contract's request while the socket is down (and the reason a
    publish made then has to be replayed by the reconnect)."""
    ib = _ready_ib()
    end(ib)
    with pytest.raises(ConnectionError):
        ib.reqMktData(Contract(secType='STK', conId=265598, symbol='AAPL', exchange='SMART', currency='USD'),
                      '', False, False)
    assert ib.tickers() == []


# ------------------------------------------------------------ the chain MMR builds on them

def _driver(ib) -> Trader:
    """A trader with just the connection driver's state (nothing else is read
    before the reconnect loop's first wait)."""
    trader = object.__new__(Trader)
    trader.client = SimpleNamespace(ib=ib)
    trader.data = object()
    trader._ib_upstream_connected = True
    trader._ib_upstream_error = ''
    trader._ib_upstream_ib = ib
    trader._in_connected_event = True           # the re-subscription is another file's subject
    return trader


@pytest.mark.asyncio
@pytest.mark.parametrize('trigger', ['1101', 'reconnect()', 'the gateway closes the socket'])
async def test_closing_the_socket_of_a_real_connection_reaches_the_reconnect_loop(monkeypatch, trigger):
    """Trader._on_ib_error(1101) -> _schedule_reconnect -> reconnect() ->
    ib.disconnect() -> [ib_async] disconnectedEvent -> Trader.disconnected_event
    -> the wrapper is asked to connect again. Only that last hop is recorded
    instead of performed."""
    ib = _ready_ib()
    trader = _driver(ib)
    ib.disconnectedEvent += trader.disconnected_event        # what Trader.connect() does
    asked_to_connect = []

    async def connect_async():
        asked_to_connect.append(trader.client.ib.isConnected())
        trader.client.ib = _ready_ib()

    trader.client.connect_async = connect_async
    real_sleep = asyncio.sleep

    async def no_wait(delay):
        await real_sleep(0)

    monkeypatch.setattr(trading_runtime.asyncio, 'sleep', no_wait)

    if trigger == '1101':
        trader._on_ib_error(SimpleNamespace(
            errorCode=1101, errorString='Connectivity between IB and TWS has been restored - data lost.'))
    elif trigger == 'reconnect()':
        trader.reconnect()
    else:
        _peer_closes(ib)
    for _ in range(20):
        await real_sleep(0)

    assert ib.isConnected() is False, 'the old socket was not closed'
    assert asked_to_connect == [False], 'closing the socket did not start exactly one reconnect'
    assert trader.client.ib is not ib and trader.client.ib.isConnected() is True
    assert trader._reconnecting is False
