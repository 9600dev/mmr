"""A quote request ends the two subscriptions it made (BUG-106, decision 35).

Every quote that has to be asked for listens on two streams that every
request of the connection shares: the tick stream, through a relay of its
own, and the error stream, through a filter on its request id. Until this
change the caller disposed only its own subscription TO the relay; the relay
and the error filter stayed for the life of the connection, one of each per
quote, and each was called on every later tick and every later IB message -
on the event loop that holds the account order lock.

What is held here, beside the three statements of the spec
(``tests/invariants/test_quote_request_leaves_feed.py``):

* every way a quote can END - answered, answered in part, refused by IBKR,
  given up on, cancelled as a task - leaves the shared streams with the
  subscribers they had, and nothing in ``error_disposables``;
* nothing is written to IBKR for it: no market-data request is cancelled that
  was not cancelled before, and the answer is the answer it was;
* the two things released are the request's OWN. The Trader's publisher - the
  one subscription every strategy's feed and every exit rides - receives
  every tick once, before, during and after a quote of the same instrument,
  whichever of the two came first; and the cached, long-lived relay of
  ``subscribe_contract`` keeps listening.

Real ``IBAIORx`` and a real ``Trader.publish_contract`` over ib_async's own
registries, both directions of the wire real, on a virtual clock
(``tests/snapshot_path_harness.py``).
"""
import asyncio

import pytest

from snapshot_path_harness import Wire, run_virtual, stock
from trader.listeners.ibreactive import IBAIORx
from trader.trading.trading_runtime import Trader

ACCOUNT = 'DU_FAKE'
AAPL = stock(265598, 'AAPL')                    # a strategy's instrument
MSFT = stock(272093, 'MSFT')                    # nothing streams it

FULL = dict(bid=348.43, ask=348.55, last=348.56, close=349.46, volume=59_854.0)
PARTIAL = dict(last=348.56)


def _subscribers(wire: Wire) -> tuple:
    """(listeners on the shared tick stream, listeners on the error stream,
    error filters kept by request id)."""
    return (len(wire.rx._contracts_source.observers), len(wire.rx.error_subject.observers),
            len(wire.rx.error_disposables))


class _CountedError:
    """An IB message for no request of ours, which counts how many listeners
    looked at whose request it is for."""
    errorCode, errorString, contract = 2103, 'Market data farm connection is broken:usfarm', None

    def __init__(self) -> None:
        self.examined = 0

    @property
    def reqId(self) -> int:
        self.examined += 1
        return -1


def _prices(ticker) -> tuple:
    """What a quote handed back, read when it was handed back: the Ticker of a
    live stream is the stream's own object and goes on changing."""
    return ticker.bid, ticker.ask, ticker.last, ticker.close, ticker.volume


async def _one_quote(wire: Wire, contract, ending: str, stream_id) -> object:
    """One quote of ``contract`` run to the named end. Returns its outcome: the
    prices it handed back, or the exception it ended with."""
    mark = wire.mark()
    pending = asyncio.ensure_future(wire.rx.get_snapshot(contract))
    await asyncio.sleep(0.05)
    asked = wire.requests(contract.conId, mark)
    target = asked[-1][1] if asked else stream_id       # a streamed instrument is answered by its stream
    if ending == 'answered':
        wire.quote(target, **FULL)
    elif ending == 'answered in part':
        wire.quote(target, **PARTIAL)
    elif ending == 'refused':
        wire.error(target, 354, 'Requested market data is not subscribed.')
    elif ending == 'cancelled as a task':
        pending.cancel()
    else:
        assert ending == 'given up on'
    try:
        return _prices(await pending)
    except asyncio.CancelledError as cancelled:
        return cancelled
    except Exception as ex:                             # noqa: BLE001 - a refusal and a timeout are outcomes here
        return ex


# A request for an instrument with a live stream sends nothing, so IBKR has
# nothing to refuse: that one combination does not exist.
WAYS_OUT = [(instrument, ending)
            for instrument in ('no stream', 'a silent live stream')
            for ending in ('answered', 'answered in part', 'refused', 'given up on', 'cancelled as a task')
            if not (instrument == 'a silent live stream' and ending == 'refused')]


@pytest.mark.parametrize('instrument, ending', WAYS_OUT)
def test_every_way_a_quote_ends_leaves_the_shared_streams_as_they_were(instrument, ending):
    quotes = 3

    async def main():
        wire = Wire()
        stream_id = wire.open_stream(AAPL)
        published: list = []
        wire.rx.contracts_subject.subscribe(on_next=published.append)       # the feed's one subscriber
        contract = AAPL if instrument == 'a silent live stream' else MSFT
        before, mark = _subscribers(wire), wire.mark()
        outcomes, during = [], []
        for _ in range(quotes):
            outcomes.append(await _one_quote(wire, contract, ending, stream_id))
            during.append(_subscribers(wire))
        written = wire.sent(mark)
        filtered: list = []
        original = wire.rx._filter_contract
        wire.rx._filter_contract = lambda c, data: filtered.append(c.conId) or original(c, data)
        seen = len(published)
        wire.quote(stream_id, bid=348.44)               # ONE later tick of the strategy's instrument
        later_error = _CountedError()
        wire.rx.error_subject.on_next(later_error)      # ... and ONE later IB message, for nobody's request
        return (wire, before, during, outcomes, written, filtered, later_error.examined,
                published[seen:], wire.ib.ticker(AAPL))

    wire, before, during, outcomes, written, filtered, examined, delivered, live = run_virtual(main)
    assert before == (1, 0, 0), 'the fixture: the feed\'s subscriber and nothing else'
    assert during == [before] * quotes, (
        f'(tick-stream, error-stream, kept error filter) subscribers after each quote that was {ending}: {during}')
    assert filtered == [] and examined == 0, (
        f'one later tick was filtered {len(filtered)} times and one later IB message examined {examined} times '
        f'by quotes that had ended')
    # the feed is the feed it was, and the tick reached its subscriber once
    assert wire.stream_is_live(AAPL) and delivered == [live]
    # nothing was written to IBKR on the way out of a quote
    assert [m for m in written if m[0] == 'cancel'] == [], f'a market-data request was cancelled: {written}'
    expected_requests = 0 if instrument == 'a silent live stream' else quotes
    assert len([m for m in written if m[0] == 'request']) == expected_requests
    # ... and the answer is the answer it was
    if ending == 'answered':
        assert outcomes == [(FULL['bid'], FULL['ask'], FULL['last'], FULL['close'], FULL['volume'])] * quotes
    elif ending == 'answered in part':
        assert [prices[2] for prices in outcomes] == [PARTIAL['last']] * quotes
    elif ending == 'refused':
        assert all(isinstance(o, Exception) and '354' in str(o) for o in outcomes), outcomes
    elif ending == 'given up on':
        assert all(isinstance(o, TimeoutError) for o in outcomes), outcomes
    else:
        assert all(isinstance(o, asyncio.CancelledError) for o in outcomes), outcomes


def test_the_cached_relay_of_subscribe_contract_keeps_listening_through_quotes_of_its_instrument():
    """``subscribe_contract`` hands out a relay that is kept for the life of
    the connection: nothing releases it, and a quote of the same instrument -
    which makes and releases a relay of its own - does not end it."""
    async def main():
        wire = Wire()
        mark = wire.mark()
        seen: list = []
        wire.rx.subscribe_contract(AAPL).subscribe(on_next=seen.append)
        stream_id = wire.request_id(AAPL.conId, mark)
        before = _subscribers(wire)
        for ending in ('answered', 'given up on', 'cancelled as a task'):
            await _one_quote(wire, AAPL, ending, stream_id)
        await _one_quote(wire, MSFT, 'answered', None)
        received = len(seen)
        wire.quote(stream_id, bid=348.44)
        return before, _subscribers(wire), seen[received:], wire.ib.ticker(AAPL), stream_id in wire.cancels()

    before, after, delivered, live, cancelled = run_virtual(main)
    assert before == (1, 1, 1), 'the fixture: the cached relay and its error filter, kept'
    assert after == before, 'a quote released a subscription that was not its own'
    assert delivered == [live] and not cancelled


# --------------------------------------------------------------------------- the Trader's publisher
class _Publisher:
    def __init__(self) -> None:
        self.published: list = []

    def put(self, item) -> None:
        self.published.append(item)


@pytest.fixture
def trader(tmp_path):
    """A Trader built by its own ``__init__`` (which opens no storage), with a
    publisher that only records."""
    built = Trader(
        ib_server_address='127.0.0.1', ib_server_port=1, trading_runtime_ib_client_id=7,
        ib_account=ACCOUNT, duckdb_path=str(tmp_path / 'mmr.duckdb'), universe_library='Universes',
        zmq_pubsub_server_address='tcp://127.0.0.1', zmq_pubsub_server_port=1,
        zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=1,
        zmq_strategy_rpc_server_address='tcp://127.0.0.1', zmq_strategy_rpc_server_port=1,
        zmq_messagebus_server_address='tcp://127.0.0.1', zmq_messagebus_server_port=1,
        paper_trading=True)
    built.zmq_pubsub_server = _Publisher()
    yield built
    for disposable in built.disposables:
        disposable.dispose()
    built.order_tracker.close(timeout=1)


def _tick(wire: Wire, trader, stream_id: int, where: str, **fields) -> None:
    """One tick of the published stream: the publisher gets it exactly once."""
    published = trader.zmq_pubsub_server.published
    before = len(published)
    wire.quote(stream_id, **fields)
    new = published[before:]
    assert new == [('ticker', wire.ib.ticker(AAPL))], (
        f'{where}: the publisher received {len(new)} items for one tick of its stream')


@pytest.mark.parametrize('order', ['publish, quote, tick', 'quote, publish, tick'])
def test_the_publisher_receives_every_tick_once_around_a_quote_of_the_same_instrument(trader, order):
    """The feed every strategy reads - and every exit decided on a bar rides -
    is ONE subscription of the Trader to the shared tick stream. A quote of a
    published instrument listens to the same stream and then stops; what it
    stops is its own listening, whichever of the two was there first."""
    async def main():
        wire = Wire(account=ACCOUNT, rx=IBAIORx('127.0.0.1', 1, 7, ib_account=ACCOUNT))
        trader.client = wire.rx
        if order == 'publish, quote, tick':
            trader.publish_contract(AAPL, delayed=False)
            stream_id = wire.request_id(AAPL.conId)
            pending = asyncio.ensure_future(wire.rx.get_snapshot(AAPL))     # answered by the stream: sends nothing
            await asyncio.sleep(0.05)
            assert wire.requests(AAPL.conId) == [('request', stream_id, AAPL.conId, False, '')]
        else:
            pending = asyncio.ensure_future(wire.rx.get_snapshot(AAPL))     # nothing streams it yet: asked for
            await asyncio.sleep(0.05)
            mark = wire.mark()
            trader.publish_contract(AAPL, delayed=False)                    # a strategy subscribes mid-wait
            stream_id = wire.request_id(AAPL.conId, mark)
        _tick(wire, trader, stream_id, 'while the quote waits', **FULL)
        quoted = _prices(await pending)
        _tick(wire, trader, stream_id, 'after the quote ended', bid=348.44)
        for ending in ('given up on', 'cancelled as a task'):
            await _one_quote(wire, MSFT, ending, None)
            _tick(wire, trader, stream_id, f'after a quote of another instrument was {ending}', ask=348.60)
        return wire, stream_id, quoted

    wire, stream_id, quoted = run_virtual(main)
    assert quoted == (FULL['bid'], FULL['ask'], FULL['last'], FULL['close'], FULL['volume'])
    assert wire.stream_is_live(AAPL) and stream_id not in wire.cancels()
    assert len(wire.rx._contracts_source.observers) == 1, 'the publisher\'s subscription, and no quote\'s'
    assert len(wire.rx.error_subject.observers) == 0 and wire.rx.error_disposables == {}


@pytest.mark.parametrize('door', ['get_snapshot', 'subscribe_contract_direct'])
def test_what_is_asked_for_once_is_no_part_of_the_published_stream(trader, door):
    """A quote that was asked for before its instrument was streamed is filled for eleven seconds more, and strategies and triggers were given its prices for those
    of the stream: `BHP is at 100 (was 140)` from a quote of fifteen minutes ago (the twenty-third review)."""
    async def main():
        wire = Wire(account=ACCOUNT, rx=IBAIORx('127.0.0.1', 1, 7, ib_account=ACCOUNT))
        trader.client = wire.rx
        pending = asyncio.ensure_future(wire.rx.get_snapshot(AAPL, delayed=True)) if door == 'get_snapshot' else wire.rx.subscribe_contract_direct(AAPL, one_time_snapshot=True)
        await asyncio.sleep(0.05)
        once, mark = wire.request_id(AAPL.conId), wire.mark()
        trader.publish_contract(AAPL, delayed=False)
        stream_id = wire.request_id(AAPL.conId, mark)
        _tick(wire, trader, stream_id, 'its first', bid=140.0, ask=140.2, last=140.1)
        published = len(trader.zmq_pubsub_server.published)
        wire.quote(once, bid=99.9, ask=100.1, last=100.0, close=99.0, volume=5.0)
        assert trader.zmq_pubsub_server.published[published:] == []
        _tick(wire, trader, stream_id, 'and the stream goes on', last=140.3)
        if door == 'get_snapshot':
            await pending
    run_virtual(main)


def test_nor_is_one_that_still_waits_behind_a_thousand_others(trader):
    """The single quotes were remembered, the last thousand of them: behind as many the first was taken for the stream again (the twenty-fourth review)."""
    async def main():
        wire = Wire(account=ACCOUNT, rx=IBAIORx('127.0.0.1', 1, 7, ib_account=ACCOUNT))
        trader.client = wire.rx
        pending = asyncio.ensure_future(wire.rx.get_snapshot(AAPL, delayed=True))
        await asyncio.sleep(0.05)
        once, mark = wire.request_id(AAPL.conId), wire.mark()
        trader.publish_contract(AAPL, delayed=False)
        stream_id = wire.request_id(AAPL.conId, mark)
        live = asyncio.ensure_future(wire.rx.get_snapshots_batch([AAPL], False, True))
        others = [asyncio.ensure_future(wire.rx.get_snapshot(stock(10_000 + number, f'S{number}'))) for number in range(1200)]
        await asyncio.sleep(0.05)
        published = len(trader.zmq_pubsub_server.published)
        wire.quote(once, bid=99.9, ask=100.1, last=100.0, close=99.0, volume=5.0)
        await asyncio.sleep(0.05)
        assert trader.zmq_pubsub_server.published[published:] == [] and not live.done()
        _tick(wire, trader, stream_id, 'its first', bid=140.0, ask=140.2, last=140.1)
        assert [row['last'] for row in await live] == [140.1] and (await pending).last == 100.0
        for each in others:
            each.cancel()
        await asyncio.gather(*others, return_exceptions=True)
    run_virtual(main)


def test_the_quotes_of_others_are_no_sign_that_a_stream_is_back():
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(AAPL))
        await asyncio.sleep(0.02)
        once, mark = wire.request_id(AAPL.conId), wire.mark()
        wire.rx.subscribe_contract_direct(AAPL)
        wire.rx._md_lost_at = 1.0
        wire.quote(once, bid=9.9, ask=10.1, last=10.0, close=9.8, volume=5.0)
        before = wire.rx._md_streams_ticked_since_loss()
        wire.quote(wire.request_id(AAPL.conId, mark), last=10.1)
        await pending
        return before, wire.rx._md_streams_ticked_since_loss()
    before, after = run_virtual(main)
    assert before.startswith('0 of 1') and after.startswith('1 of 1'), (before, after)
