"""What a quote request puts on the wire, what it hands back, and what it
leaves behind.

``IBAIORx.get_snapshot`` is the function every price consumer calls: direct
sizing, the concentration value, the approver tier, ``approve``, the
rebalancer. Before this file no test of the suite executed it - every consumer
test replaces it - so it could ask for a stream instead of a one-time
snapshot, ask for delayed data, forget the live type, or ask for a regulatory
snapshot (billed per request), and nothing failed (gap G90 / G91 of the
verification plan).

Both directions of the wire are real (``tests/snapshot_path_harness.py``):
what is asserted about a request is the protobuf message ib_async wrote, and
prices arrive as the tick messages IBKR sends, decoded by ib_async into the
Ticker the caller gets back. Time is the harness's virtual clock, so "at once"
is "no time passed", not "under some number of milliseconds".
"""
import asyncio
import datetime as dt
import math

import pytest
from ib_async.ticker import MarketDataType

from snapshot_path_harness import LIVE_SIZE_TICKS, OUT_MKT_DATA, Wire, now, run_virtual, stock
from trader.common.ib_compat import new_ticker
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import TickList
from trader.trading.trading_runtime import Trader

AAPL = stock(265598, 'AAPL')
MSFT = stock(272093, 'MSFT')
BHP = stock(4036812, 'BHP', currency='AUD', exchange='ASX', primary='ASX')


def _api(wire: Wire) -> TraderServiceApi:
    """The RPC surface in front of the real quote path: the object the SDK's
    ``get_snapshot`` / ``get_snapshots_batch`` calls land on."""
    trader = object.__new__(Trader)
    trader.client = wire.rx
    return TraderServiceApi(trader)


async def _answered(wire: Wire, pending, con_id: int, since: int = 0, **fields):
    """Let the request go out, answer it for its own request id, return the result."""
    await asyncio.sleep(0.05)
    req_id = wire.request_id(con_id, since)
    wire.quote(req_id, **(fields or dict(bid=10.0, ask=10.2, last=10.1, close=9.9, volume=1234.0)))
    return req_id, await pending


# --------------------------------------------------------------------------- the request
def test_a_cold_quote_is_one_live_one_time_snapshot_request_for_that_instrument():
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        req_id, ticker = await _answered(wire, pending, MSFT.conId,
                                         bid=410.10, ask=410.30, last=410.25, close=407.80, volume=5_400.0)
        return wire, req_id, ticker

    wire, req_id, ticker = run_virtual(main)
    assert wire.sent() == [('type', 1), ('request', req_id, MSFT.conId, True, '')], (
        'the live type, then ONE request: a one-time snapshot, for this instrument, with no generic ticks')
    # what comes back is what IBKR sent for THAT request, on that instrument
    assert ticker.contract.conId == MSFT.conId
    assert (ticker.bid, ticker.ask, ticker.last, ticker.close, ticker.volume) == (410.10, 410.30, 410.25, 407.80, 5_400.0)
    # and nothing is left running: no stream, nothing for the 10197 loop to re-request
    assert not wire.rx._has_market_data_stream(MSFT)
    assert wire.rx._streaming_contracts == {}
    assert wire.ib.tickers() == []
    assert wire.cancels() == [], 'a snapshot ends by itself; nothing was opened that needs closing'


def test_a_delayed_quote_is_bracketed_by_the_delayed_type_and_then_the_live_type():
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(BHP, delayed=True))
        req_id, _ = await _answered(wire, pending, BHP.conId)
        await asyncio.sleep(wire.rx.DELAYED_HELD_S)          # the gateway reads the type when it serves the request
        return wire, req_id

    wire, req_id = run_virtual(main)
    assert wire.sent() == [('type', 3), ('request', req_id, BHP.conId, True, ''), ('type', 1)]


def test_a_live_quote_never_asks_for_delayed_data():
    """The other half of the bracket: with ``delayed`` left at its default the
    delayed type is never requested, whatever was asked before."""
    async def main():
        wire = Wire()
        first = asyncio.ensure_future(wire.rx.get_snapshot(BHP, delayed=True))
        await _answered(wire, first, BHP.conId)
        mark = wire.mark()
        second = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await _answered(wire, second, MSFT.conId, mark)
        return wire.types(mark)

    assert run_virtual(main) == [1]


def test_a_fully_quoted_live_stream_is_the_answer_and_nothing_is_sent():
    async def main():
        wire = Wire()
        stream = wire.open_stream(AAPL)
        wire.quote(stream, bid=348.43, ask=348.55, last=348.56, close=349.46, volume=59_854.0)
        live = wire.ib.ticker(AAPL)
        mark, started = wire.mark(), now()
        answers = [await wire.rx.get_snapshot(AAPL), await wire.rx.get_snapshot(AAPL, delayed=True)]
        return wire, live, answers, wire.sent(mark), now() - started

    wire, live, answers, sent, elapsed = run_virtual(main)
    assert all(answer is live for answer in answers)
    assert sent == [], 'no request, no type switch and above all no cancel'
    assert elapsed == 0.0, 'answered at once: the quote did not wait for anything'
    assert wire.stream_is_live(AAPL)


# --------------------------------------------------------------------------- never a regulatory snapshot
def _market_data_requests(wire: Wire) -> list:
    """Every ``reqMktData`` the client wrote, decoded HERE from the raw
    frames - not through ``Wire.sent()``, whose reading of the flag the test
    below is also a check of."""
    from ib_async._pb import MarketDataRequest_pb2
    written = filter(None, map(wire._decode, wire.frames))
    return [MarketDataRequest_pb2.MarketDataRequest.FromString(payload)
            for message_id, payload in written if message_id == OUT_MKT_DATA]


async def _stream(wire: Wire, contract, delayed: bool = False) -> None:
    wire.rx.subscribe_contract_direct(contract, delayed=delayed)        # what Trader.publish_contract calls


# kind of request -> (how it is made, how many market-data requests it writes)
_EVERY_KIND_OF_REQUEST = {
    'a cold quote': (lambda wire: wire.rx.get_snapshot(MSFT), 1),
    'a delayed quote': (lambda wire: wire.rx.get_snapshot(BHP, delayed=True), 1),
    'a quote through the RPC': (lambda wire: _api(wire).get_snapshot(MSFT, False), 1),
    'a batch': (lambda wire: _api(wire).get_snapshots_batch([AAPL, MSFT, BHP], False), 3),
    'a delayed batch': (lambda wire: _api(wire).get_snapshots_batch([AAPL, BHP], True), 2),
    'a generic-tick request': (lambda wire: wire.rx.get_shortable_shares(MSFT), 1),
    'a strategy stream': (lambda wire: _stream(wire, AAPL), 1),
    'a delayed strategy stream': (lambda wire: _stream(wire, BHP, delayed=True), 1),
}


@pytest.mark.parametrize('kind', sorted(_EVERY_KIND_OF_REQUEST))
def test_no_request_for_market_data_is_a_regulatory_snapshot(kind):
    """A REGULATORY snapshot is a request IBKR charges the account for, one
    by one. A quote, a batch of them, a generic-tick request and a stream are
    none of them that: the flag is off on every market-data request this
    path writes."""
    ask, expected = _EVERY_KIND_OF_REQUEST[kind]

    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(ask(wire))
        await asyncio.sleep(0.05)                                    # the request(s) go out
        written = _market_data_requests(wire)
        await asyncio.gather(pending, return_exceptions=True)        # nobody answers: each runs out its wait
        return wire, written

    wire, written = run_virtual(main)
    assert len(written) == expected, 'the fixture: this kind of request writes this many market-data requests'
    assert [request.regulatorySnapshot for request in written] == [False] * expected, (
        f'{kind} went out as a REGULATORY snapshot: IBKR bills each one')
    assert wire.regulatory() == [] and len(wire.requests()) == expected


def test_the_wire_record_tells_a_regulatory_snapshot_from_a_quote():
    """The control for the test above and for every other assertion about a
    request: written through ib_async with the flag ON, a snapshot is recorded
    as what it is - and is not the request a test would go on to answer."""
    async def main():
        wire = Wire()
        wire.ib.reqMktData(MSFT, '', True, True)                     # snapshot=True, regulatorySnapshot=True
        wire.ib.reqMktData(AAPL, '', True, False)                    # an ordinary one-time snapshot
        return wire

    wire = run_virtual(main)
    (regulatory, ordinary) = _market_data_requests(wire)
    assert regulatory.regulatorySnapshot is True and ordinary.regulatorySnapshot is False
    assert wire.sent() == [('regulatory request', regulatory.reqId, MSFT.conId, True, ''),
                           ('request', ordinary.reqId, AAPL.conId, True, '')]
    assert wire.regulatory() == [('regulatory request', regulatory.reqId, MSFT.conId, True, '')]
    # it IS a market-data request - "nothing was requested" must not be true of it ...
    assert wire.requests() == wire.sent() and wire.requests(MSFT.conId) == wire.regulatory()
    # ... and it is not one a test may go on to answer as if it were the quote
    assert wire.request_id(AAPL.conId) == ordinary.reqId
    with pytest.raises(AssertionError, match='is a REGULATORY snapshot'):
        wire.request_id(MSFT.conId)


# --------------------------------------------------------------------------- the layers above
@pytest.mark.parametrize('delayed, expected_types', [(False, [1]), (True, [3, 1])])
def test_the_rpc_quote_reaches_ib_as_the_snapshot_the_caller_asked_for(delayed, expected_types):
    """sdk -> RPC -> IBAIORx: ``delayed`` is the caller's, the request is a snapshot."""
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(_api(wire).get_snapshot(MSFT, delayed))
        req_id, ticker = await _answered(wire, pending, MSFT.conId, last=77.0, bid=76.9, ask=77.1,
                                         close=76.0, volume=10.0)
        await asyncio.sleep(wire.rx.DELAYED_HELD_S)
        return wire, req_id, ticker

    wire, req_id, ticker = run_virtual(main)
    assert wire.types() == expected_types
    assert wire.requests() == [('request', req_id, MSFT.conId, True, '')]
    assert ticker.last == 77.0


@pytest.mark.parametrize('delayed, expected_types', [(False, [1]), (True, [3, 1])])
def test_a_batch_asks_for_every_contract_as_a_snapshot_of_the_kind_the_caller_asked_for(delayed, expected_types):
    """``Trader.get_snapshots_batch`` hands the whole list and the caller's
    ``delayed`` to ``IBAIORx``; each member is its own one-time snapshot. Of what kind they are to be is said once, before the first:
    said before each it was half of what a scan sent (2026-12-24). A quote asked for alone says it every time, as the next test shows."""
    contracts = [AAPL, MSFT, BHP]

    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(_api(wire).get_snapshots_batch(contracts, delayed))
        await asyncio.sleep(0.05)
        for contract in contracts:
            price = float(contract.conId % 997)
            wire.quote(wire.request_id(contract.conId), bid=price - 0.1, ask=price + 0.1, last=price,
                       close=price - 1.0, volume=float(contract.conId % 89))
        rows = await pending
        await asyncio.sleep(wire.rx.DELAYED_HELD_S)
        return wire, rows

    wire, rows = run_virtual(main)
    assert wire.types() == expected_types and wire.sent()[0] == ('type', expected_types[0])
    assert sorted((kind, con_id, snapshot, ticks) for kind, _, con_id, snapshot, ticks in wire.requests()) == sorted(
        ('request', contract.conId, True, '') for contract in contracts)
    assert {row['conId']: row['last'] for row in rows} == {c.conId: float(c.conId % 997) for c in contracts}
    assert wire.rx._streaming_contracts == {} and wire.cancels() == []


def test_live_is_said_again_after_another_kind_after_two_seconds_and_for_a_quote_alone():
    async def ask(wire, contracts, delayed=False, alone=False):
        mark = wire.mark()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(contracts[0]) if alone else wire.rx.get_snapshots_batch(contracts, delayed, True))
        await asyncio.sleep(0.05)
        for contract in contracts:
            wire.quote(wire.request_id(contract.conId, mark), bid=9.9, ask=10.1, last=10.0, close=9.8, volume=5.0)
        await pending
        return [message[1] for message in wire.sent(mark) if message[0] == 'type']

    async def main():
        wire = Wire()
        said = [await ask(wire, [AAPL, MSFT]), await ask(wire, [AAPL, MSFT]), await ask(wire, [AAPL], alone=True), await ask(wire, [AAPL])]       # of one that is a batch of one as well
        said += [await ask(wire, [AAPL, MSFT], True), await ask(wire, [AAPL, MSFT])]
        await asyncio.sleep(2.1)
        return [*said, await ask(wire, [AAPL, MSFT])]
    assert run_virtual(main) == [[1], [], [1], [1], [3], [1], [1]]


def test_a_batch_row_names_where_its_instrument_is_listed_and_its_route_only_when_no_listing_is_known():
    """What `orders`, a scan and a sleeve's price list show beside each quote.
    SMART is a router, not a venue: the row of a stock routed through it names
    the exchange the stock is LISTED on, each row its own; a contract that
    names no listing is shown by its route."""
    unlisted = stock(72063691, 'BRK B', primary='')                 # routed through SMART, listing not stated
    contracts = [AAPL, BHP, unlisted]

    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshots_batch(contracts))
        await asyncio.sleep(0.05)
        for contract in contracts:
            wire.quote(wire.request_id(contract.conId), bid=9.9, ask=10.1, last=10.0, close=9.8, volume=5.0)
        return await pending

    rows = run_virtual(main)
    assert {row['conId']: row['exchange'] for row in rows} == {
        AAPL.conId: 'NASDAQ', BHP.conId: 'ASX', unlisted.conId: 'SMART'}


# --------------------------------------------------------------------------- what is left behind
def _relays(wire: Wire) -> list:
    """Record the relay each quote request listens through (the Subject
    ``__subscribe_contract`` hands back), so a test can count who is still
    listening to it."""
    relays: list = []
    subscribe = wire.rx._IBAIORx__subscribe_contract

    def recording(*args, **kwargs):
        relay = subscribe(*args, **kwargs)
        relays.append(relay)
        return relay

    wire.rx._IBAIORx__subscribe_contract = recording
    return relays


def test_the_callers_own_subscription_is_released_when_the_quote_is_answered():
    """A quote request listens to the instrument's ticks through a relay of its
    own. When the answer is in, the request stops listening to that relay.
    (The relay itself and the request's error filter are ended with it since
    BUG-106 was repaired: tests/invariants/test_quote_request_leaves_feed.py
    and tests/test_quote_request_releases_subscriptions.py.)"""
    async def main():
        wire = Wire()
        relays = _relays(wire)
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0.05)
        listening = [len(relay.observers) for relay in relays]
        await _answered(wire, pending, MSFT.conId)
        return listening, [len(relay.observers) for relay in relays]

    while_waiting, afterwards = run_virtual(main)
    assert while_waiting == [1], 'one relay, with the request listening to it'
    assert afterwards == [0], 'the answered request is still subscribed to its relay'


def test_the_callers_own_subscription_is_released_when_the_quote_is_given_up_on():
    """... and when no answer comes. (Until BUG-106 was repaired the relay of
    a request stayed subscribed to the shared tick stream for the life of the
    connection, so a request that was given up on and kept listening to its
    relay was called again by every later tick of that instrument. The relay
    is ended with the request now; this statement about the caller's own
    subscription stands by itself.)"""
    async def main():
        wire = Wire()
        relays = _relays(wire)
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0.05)
        listening = [len(relay.observers) for relay in relays]
        with pytest.raises(TimeoutError):
            await pending                                            # nobody answers: the hard wait runs out
        return listening, [len(relay.observers) for relay in relays]

    while_waiting, afterwards = run_virtual(main)
    assert while_waiting == [1], 'one relay, with the request listening to it'
    assert afterwards == [0], 'the request that was given up on is still subscribed to its relay'


def test_a_request_for_generic_ticks_is_never_answered_from_the_live_ticker_without_asking():
    """Shortable shares ride a generic tick. A fully quoted live stream answers
    a plain quote at once; it must not answer a generic-tick request that way,
    or the caller is handed a Ticker nobody asked that tick for as if the
    request had been made."""
    async def main():
        wire = Wire()
        stream = wire.open_stream(AAPL)
        wire.quote(stream, bid=348.43, ask=348.55, last=348.56, close=349.46, volume=59_854.0)
        mark, started = wire.mark(), now()
        ticker = await wire.rx._IBAIORx__get_single_mrkt_data(AAPL, tick_list=[TickList.Shortable], snapshot=False)
        return wire, ticker is wire.ib.ticker(AAPL), wire.sent(mark), now() - started

    wire, same, sent, elapsed = run_virtual(main)
    assert same
    # ib_async answers the second request for a streamed instrument with the
    # stream's Ticker and sends nothing, so on the wire the request shows only
    # as the wait for its answer to settle: time passed, and neither a request
    # nor a cancel was written. (Which market-data type the quote path
    # switches to on the way is tests/test_market_data_type_calls.py's
    # subject, not this test's.)
    assert elapsed > 0.0, 'answered from the live Ticker at once, as if the generic tick had been asked for'
    assert [message for message in sent if message[0] != 'type'] == []
    assert wire.stream_is_live(AAPL) and wire.cancels() == []


# --------------------------------------------------------------------------- what a quote holds beside its quote
# A Ticker carries more than bid, ask, last and close. What the rest holds is what an order path finds if it reaches
# past the quote, and tests/invariants/test_no_quote_is_not_a_price.py sends its orders on Tickers that hold these
# things: nothing; the instrument's minimum tick; IBKR's -1 in the previous quote. Each is shown here as ib_async
# itself leaves it, from the messages IBKR sends. (What comes WITH a quote - the sizes, the volume, the time of
# the answer - has the section after this one.)
OTHER_PRICES = ('prevBid', 'prevAsk', 'prevLast', 'open', 'high', 'low', 'vwap', 'markPrice')


def test_a_quote_holds_the_minimum_tick_ibkr_states_for_the_request_and_no_other_price():
    """IBKR opens its answer to a market-data request with the instrument's
    minimum tick - a small positive number that is no price. The quote that
    comes back carries it; and of the other prices a Ticker has room for it
    carries none: the previous quote needs a second tick on that side, the
    day's range was not sent, and the vwap and the mark price ride generic
    ticks the quote path does not ask for."""
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0.05)
        req_id = wire.request_id(MSFT.conId)
        wire.request_params(req_id, '0.01')
        wire.quote(req_id, bid=410.10, ask=410.30, last=410.25, close=407.80, volume=5_400.0)
        return wire, req_id, await pending

    wire, req_id, ticker = run_virtual(main)
    assert wire.sent() == [('type', 1), ('request', req_id, MSFT.conId, True, '')], 'a snapshot, and no generic tick'
    assert (ticker.bid, ticker.ask, ticker.last, ticker.close) == (410.10, 410.30, 410.25, 407.80)
    assert ticker.minTick == 0.01
    assert 0 < ticker.minTick < min(ticker.bid, ticker.ask, ticker.last, ticker.close), 'positive, and below the quote'
    unset = {name: getattr(ticker, name) for name in OTHER_PRICES}
    assert all(math.isnan(value) for value in unset.values()), f'a price beside the quote: {unset}'


def test_without_ibkrs_word_on_it_a_quote_has_no_minimum_tick():
    """The other half: the tick is there because IBKR sent it. A quote that
    was never told has none - and neither has the empty Ticker the direct
    order path puts in place of a request that failed (``new_ticker``)."""
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        _, ticker = await _answered(wire, pending, MSFT.conId)
        return ticker

    assert math.isnan(run_virtual(main).minTick)
    assert math.isnan(new_ticker(MSFT).minTick)


def test_a_side_that_comes_in_after_no_quote_has_ibkrs_minus_one_as_its_previous_quote():
    """After the close a stream's book is "no quote": a price of -1 with a
    size of 0, on both sides. ib_async moves a side's value to its previous
    quote when the next tick for that side arrives - whatever the value was.
    So the previous quote is -1 once "no quote" has been said twice, and it
    still is when the book comes back: a real bid and ask beside -1."""
    async def main():
        wire = Wire()
        stream = wire.open_stream(AAPL)
        wire.request_params(stream, '0.01')
        live = wire.ib.ticker(AAPL)

        def book():
            return live.bid, live.ask, live.prevBid, live.prevAsk

        wire.quote(stream, bid=-1, ask=-1, last=348.56, close=349.46, volume=59_854.0)
        said_once = book()
        wire.quote(stream, bid=-1, ask=-1)
        said_twice = book()
        wire.quote(stream, bid=348.43, ask=348.55)
        back = book()
        return live, said_once, said_twice, back, await wire.rx.get_snapshot(AAPL)

    live, said_once, said_twice, back, answer = run_virtual(main)
    assert said_once[:2] == (-1, -1) and all(math.isnan(previous) for previous in said_once[2:])
    assert said_twice == (-1, -1, -1, -1)
    assert back == (348.43, 348.55, -1, -1)
    # ... and that Ticker is what a quote for the instrument hands to an order path
    assert answer is live and (answer.prevBid, answer.prevAsk, answer.minTick) == (-1, -1, 0.01)
    assert all(math.isnan(getattr(answer, name)) for name in ('vwap', 'markPrice')), 'nobody asked for either'


# --------------------------------------------------------------------------- what comes WITH a quote
# The three things above are beside the quote. These come with it, and nobody has to ask for them: IBKR sends the
# size of a side in the message that carries its price, and the day's volume beside the last trade. "No quote on
# this side" is a price of -1 WITH A SIZE OF 0 (trader/sdk.py, normalize_ib_quote, has it from a closed ASX name,
# 2026-11-05). And ib_async keeps a record of the answer itself: when the packet arrived, and what kind of data
# IBKR said this is. An order path that reaches past the quote finds all of it, and
# tests/invariants/test_no_quote_is_not_a_price.py sends its orders on Tickers that hold it as it is left here.
SIZES = dict(bid=300.0, ask=700.0, last=200.0)                          # no two alike, and none of them 100
SIZES_AND_VOLUME = ('bidSize', 'askSize', 'lastSize', 'volume')


def test_a_quote_holds_the_size_ibkr_sends_with_each_side_and_the_days_volume():
    """A first snapshot of a name with a book and a last trade. The quote
    path asks for no generic tick, and the Ticker that comes back holds the
    size of each side beside its price, and the day's volume."""
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        req_id, ticker = await _answered(wire, pending, MSFT.conId, sizes=SIZES,
                                         bid=410.10, ask=410.30, last=410.25, close=407.80, volume=5_400.0)
        return wire, req_id, ticker

    wire, req_id, ticker = run_virtual(main)
    assert wire.sent() == [('type', 1), ('request', req_id, MSFT.conId, True, '')], 'a snapshot, and no generic tick'
    assert (ticker.bid, ticker.bidSize) == (410.10, 300.0)
    assert (ticker.ask, ticker.askSize) == (410.30, 700.0)
    assert (ticker.last, ticker.lastSize) == (410.25, 200.0)
    assert ticker.volume == 5_400.0


def test_no_quote_on_a_side_is_minus_one_with_a_size_of_zero_and_a_name_that_has_not_traded_has_a_volume_of_zero():
    """After the close a live stream holds -1 with a size of 0 on both sides
    of its book, beside the day's last trade, the size of that trade and the
    day's volume. A first snapshot of a name with a bid and nothing else
    holds the bid with its size, -1 with a size of 0 on the ask and in the
    last trade, and a volume of 0. A size of 0 is a number, not a missing
    one - it is what IBKR says about that side."""
    async def main():
        wire = Wire()
        stream = wire.open_stream(AAPL)
        live = wire.ib.ticker(AAPL)
        wire.quote(stream, sizes=SIZES, bid=-1, ask=-1, last=348.56, close=349.46, volume=59_854.0)
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0.05)
        wire.quote(wire.request_id(MSFT.conId), sizes=SIZES, bid=410.10, ask=-1, last=-1, close=-1, volume=0.0)
        return live, await wire.rx.get_snapshot(AAPL), await pending

    live, answer, first = run_virtual(main)
    assert (live.bid, live.bidSize, live.ask, live.askSize) == (-1, 0, -1, 0), 'no book: -1 with a size of 0, twice'
    assert (live.last, live.lastSize, live.volume) == (348.56, 200.0, 59_854.0)
    assert answer is live, 'and that Ticker is what a quote for the instrument hands to an order path'
    assert (first.bid, first.bidSize) == (410.10, 300.0)
    assert (first.ask, first.askSize, first.last, first.lastSize) == (-1, 0, -1, 0)
    assert (first.close, first.volume) == (-1, 0.0)
    assert not any(math.isnan(getattr(ticker, name)) for ticker in (live, first) for name in SIZES_AND_VOLUME), (
        'a size IBKR has sent is unset')


def test_a_zero_on_a_side_of_the_book_is_a_price_only_when_a_size_came_with_it():
    """A zero can arrive as a price. ib_async shows a bid or an ask of 0 as
    it came when it came with a size; with a size of 0 it reads the pair as
    "no quote" and shows IBKR's -1. So a Ticker that holds a zero on a side
    of its book holds a size beside it. A last trade of 0 with no size, and
    a previous close of 0, stay as they came."""
    async def main():
        wire = Wire()
        stream = wire.open_stream(AAPL)
        wire.quote(stream, sizes=dict(bid=300.0, ask=0.0, last=0.0), bid=0.0, ask=0.0, last=0.0, close=0.0, volume=0.0)
        return wire.ib.ticker(AAPL)

    live = run_virtual(main)
    assert (live.bid, live.bidSize) == (0.0, 300.0), 'a bid of 0 for 300: shown as it came'
    assert (live.ask, live.askSize) == (-1, 0), 'an ask of 0 for nothing: shown as no quote'
    assert (live.last, live.lastSize, live.close, live.volume) == (0.0, 0.0, 0.0, 0.0)


def test_a_ticker_that_ibkr_has_answered_holds_when_and_what_kind_and_one_it_has_not_holds_neither():
    """ib_async keeps more of an answer than its numbers: when the packet
    arrived (as a time and as a timestamp), the kind of data IBKR said this
    is, the exchange map and the snapshot permissions that come with the
    minimum tick, and the flags of the last price tick. None of it is a
    price - it says that IBKR has spoken, not what a share costs. The empty
    Ticker the direct order path puts in place of a request that failed
    (``new_ticker``) holds none of it, and no size."""
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0.05)
        req_id = wire.request_id(MSFT.conId)
        wire.receive(wire.type_frame(req_id, 1), wire.request_params_frame(req_id, '0.01'),
                     *wire.quote_frames(req_id, sizes=SIZES, bid=410.10, ask=-1, last=-1, close=-1, volume=0.0))
        return wire.ib.wrapper.lastTime, await pending

    received, ticker = run_virtual(main)
    assert ticker.time == received, 'stamped with the time ib_async read the packet'
    assert isinstance(ticker.timestamp, float)
    assert ticker.marketDataType == MarketDataType.LIVE
    assert (ticker.minTick, ticker.bboExchange, ticker.snapshotPermissions) == (0.01, 'a60001', 3)
    assert ticker.tickAttrib is not None
    # ... beside a quote that is one real side: nothing above is a price of it
    assert (ticker.bid, ticker.ask, ticker.last, ticker.close) == (410.10, -1, -1, -1)
    empty = new_ticker(MSFT)
    assert (empty.time, empty.timestamp, empty.marketDataType, empty.tickAttrib) == (None, None, None, None)
    assert (empty.bboExchange, empty.snapshotPermissions) == ('', 0)
    assert all(math.isnan(getattr(empty, name)) for name in SIZES_AND_VOLUME + ('minTick',))


def test_a_stream_on_which_ibkr_says_the_quote_twice_holds_it_as_its_previous_quote_sizes_and_all():
    """Each tick for a side moves what the side held to its previous quote,
    the size with the price - also when the tick says the same again. So
    after the close, once "no quote" has been said twice, a side holds -1
    with a size of 0 and has -1 with a size of 0 behind it; and a last trade
    that is repeated is its own previous one."""
    async def main():
        wire = Wire()
        stream = wire.open_stream(AAPL)
        live = wire.ib.ticker(AAPL)
        for _ in range(2):
            wire.quote(stream, sizes=SIZES, bid=-1, ask=-1, last=348.56, close=349.46, volume=59_854.0)
        return live

    live = run_virtual(main)
    assert (live.bid, live.bidSize, live.prevBid, live.prevBidSize) == (-1, 0, -1, 0)
    assert (live.ask, live.askSize, live.prevAsk, live.prevAskSize) == (-1, 0, -1, 0)
    assert (live.last, live.lastSize, live.prevLast, live.prevLastSize) == (348.56, 200.0, 348.56, 200.0)


def test_a_size_that_comes_alone_is_written_beside_whatever_price_is_there():
    """IBKR sends a size without a price when only the size has changed. A
    size of 0 for a side of the book empties it: ib_async shows -1 with a
    size of 0. The next size that comes alone is written beside that -1 -
    "no quote", for 500 - and a last-trade size of 0 is written beside a
    real last trade. So the sizes in a Ticker are not always the sizes of
    the prices next to them: a size says nothing about what a share costs,
    and not even whether the side has a price."""
    async def main():
        wire = Wire()
        stream = wire.open_stream(AAPL)
        live = wire.ib.ticker(AAPL)

        def bid_and_last():
            return live.bid, live.bidSize, live.last, live.lastSize

        wire.quote(stream, sizes=SIZES, bid=348.43, ask=348.55, last=348.56, close=349.46, volume=59_854.0)
        a_book = bid_and_last()
        wire.receive(wire.size_frame(stream, LIVE_SIZE_TICKS['bid'], 0.0))
        emptied = bid_and_last()
        wire.receive(wire.size_frame(stream, LIVE_SIZE_TICKS['bid'], 500.0),
                     wire.size_frame(stream, LIVE_SIZE_TICKS['last'], 0.0))
        return a_book, emptied, bid_and_last(), await wire.rx.get_snapshot(AAPL) is live

    a_book, emptied, afterwards, handed_to_an_order_path = run_virtual(main)
    assert a_book == (348.43, 300.0, 348.56, 200.0)
    assert emptied == (-1, 0, 348.56, 200.0), 'a size of 0 alone: the bid is shown as no quote'
    assert afterwards == (-1, 500.0, 348.56, 0.0), 'a real size beside -1, and a size of 0 beside a real last trade'
    assert handed_to_an_order_path


# --------------------------------------------------------------------------- owner decision 14, as the code stands
def test_today_a_live_streams_ticker_is_the_quote_whatever_its_age_halt_or_recorded_loss():
    """PIN OF TODAY'S BEHAVIOUR, not a statement that it is right.

    A stream whose last tick is six hours old, halted, on a connection that has
    recorded a market-data loss (10197) and seen no tick since, is handed back
    as the quote at once. Whether the snapshot path, or its consumers, should
    refuse such a quote is owner decision 14 (BUG-64); the order-level
    statement is tests/invariants/test_price_has_an_age.py, which fails today.
    This pin exists so that the day the fast path learns about age it is this
    test that says so.
    """
    async def main():
        wire = Wire()
        stream = wire.open_stream(AAPL)
        wire.quote(stream, bid=4.99, ask=5.00, last=5.01, close=5.02, volume=100.0, halted=1.0)
        wire.data_type(stream, 1)
        live = wire.ib.ticker(AAPL)
        received = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=6)
        live.time, live.timestamp = received, received.timestamp()      # the packet arrived six hours ago
        wire.rx._md_last_tick_at = received.timestamp()
        wire.error(stream, 10197, 'No market data during competing live session')
        await asyncio.sleep(0)                                          # IBAIORx's error handler runs as a task
        recorded = wire.rx._md_retry_action()
        mark, started = wire.mark(), now()
        ticker = await wire.rx.get_snapshot(AAPL)
        return live, ticker, received, recorded, wire.sent(mark), now() - started

    live, ticker, received, recorded, sent, elapsed = run_virtual(main)
    assert recorded == 'resubscribe', 'the loss is on record and no tick has arrived since'
    assert ticker is live and sent == [] and elapsed == 0.0
    assert int(ticker.halted) == 1 and int(ticker.marketDataType) == 1
    assert (ticker.bid, ticker.ask, ticker.last) == (4.99, 5.00, 5.01)
    assert ticker.time == received, 'handed back with the receive stamp it had: six hours before this test began'
