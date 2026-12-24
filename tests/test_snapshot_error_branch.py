"""An IB error for a quote request: who hears it, when, and what is left.

A venue with no market-data subscription, a contract IBKR does not know, a
competing session on a cold request - each is answered with an error message
carrying the REQUEST's id, not with ticks. The quote path arms a filter on
that id, ends its wait when a message passes it and raises the message to the
caller. Before this file no test delivered such a message: the filter could
be left unarmed (the order then waits out the whole hard wait under the
account order lock and reports a timeout), or the error swallowed (the caller
is handed nothing as if it were a quote), and the suite stayed green (G90).

The message is a real protobuf ``ErrorMessage`` pushed through ib_async's
client, decoder and wrapper, and on through ``IBAIORx``'s own error handler
(``tests/snapshot_path_harness.py``). Time is the harness's virtual clock.
"""
import asyncio
import logging
import math

import pytest

from snapshot_path_harness import Wire, now, run_virtual, stock
from trader.listeners.ibreactive import IBAIORxError

AAPL = stock(265598, 'AAPL')
MSFT = stock(272093, 'MSFT')
BHP = stock(4036812, 'BHP', currency='AUD', exchange='ASX', primary='ASX')

# The waits of the quote path, as test_snapshot_waits_bounds.py pins them.
PARTIAL, HARD = 4.0, 15.0


async def _outcome(pending):
    """(result, exception, seconds since the call was awaited)."""
    started = now()
    try:
        return await pending, None, now() - started
    except Exception as ex:                      # noqa: BLE001 - the exception IS the observation
        return None, ex, now() - started


def _error_of(ex: Exception) -> IBAIORxError:
    assert ex is not None, 'the quote request returned instead of raising'
    assert not isinstance(ex, (TimeoutError, asyncio.TimeoutError)), (
        f'the request ran out its wait instead of hearing the error: {ex}')
    assert ex.args and isinstance(ex.args[0], IBAIORxError), f'not an IB error: {ex!r}'
    return ex.args[0]


@pytest.mark.parametrize('code, text', [
    (354, 'Requested market data is not subscribed.'),
    (200, 'No security definition has been found for the request'),
    (10197, 'No market data during competing live session'),
    (10090, 'Part of requested market data is not subscribed.'),
])
def test_an_error_for_the_request_ends_the_wait_and_is_what_the_caller_gets(code, text):
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0.25)
        req_id = wire.request_id(MSFT.conId)
        wire.error(req_id, code, text)
        result, ex, waited = await _outcome(pending)
        return wire, req_id, result, ex, waited

    wire, req_id, result, ex, waited = run_virtual(main)
    error = _error_of(ex)
    assert (error.reqId, error.errorCode, error.errorString) == (req_id, code, text)
    assert error.contract.conId == MSFT.conId
    assert waited < 0.5, f'the error did not end the wait: the caller heard of it {waited:.1f}s later'
    assert f'errorCode: {code}' in str(ex)
    assert wire.cancels() == [] and wire.rx._streaming_contracts == {}


def test_an_error_for_another_request_or_for_no_request_does_not_end_this_one():
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0.05)
        req_id = wire.request_id(MSFT.conId)
        wire.error(req_id + 50, 354, 'Requested market data is not subscribed.')    # somebody else's request
        wire.error(-1, 2103, 'Market data farm connection is broken:usfarm')        # no request at all
        wire.error(-1, 1100, 'Connectivity between IBKR and Trader Workstation has been lost.')
        await asyncio.sleep(1.0)
        still_waiting = not pending.done()
        wire.quote(req_id, bid=410.10, ask=410.30, last=410.25, close=407.80, volume=5_400.0)
        result, ex, _ = await _outcome(pending)
        return still_waiting, result, ex

    still_waiting, ticker, ex = run_virtual(main)
    assert still_waiting, 'an error that was not for this request ended it'
    assert ex is None and (ticker.bid, ticker.ask, ticker.last) == (410.10, 410.30, 410.25)


def test_of_two_requests_in_flight_only_the_one_the_error_names_fails():
    """The filter is on the request id: a neighbour's error never reaches a
    quote that is still waiting, and never costs it its own answer."""
    async def main():
        wire = Wire()
        bad = asyncio.ensure_future(wire.rx.get_snapshot(BHP))
        good = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0.05)
        wire.error(wire.request_id(BHP.conId), 354, 'Requested market data is not subscribed.')
        await asyncio.sleep(0.5)
        good_still_waiting = not good.done()
        wire.quote(wire.request_id(MSFT.conId), bid=410.10, ask=410.30, last=410.25, close=407.80, volume=5_400.0)
        return good_still_waiting, await _outcome(bad), await _outcome(good)

    good_still_waiting, (_, bad_ex, _), (ticker, good_ex, _) = run_virtual(main)
    assert _error_of(bad_ex).contract.conId == BHP.conId
    assert good_still_waiting and good_ex is None
    assert ticker.contract.conId == MSFT.conId and ticker.last == 410.25


def test_without_the_error_the_same_request_runs_out_the_hard_wait():
    """The control for the tests above: silence is a TimeoutError at the hard
    wait - which is what a quote request whose error went unheard costs."""
    async def main():
        wire = Wire()
        return await _outcome(wire.rx.get_snapshot(MSFT))

    _, ex, waited = run_virtual(main)
    assert isinstance(ex, TimeoutError) and waited == pytest.approx(HARD)


@pytest.mark.parametrize('code, text', [
    (10167, 'Requested market data is not subscribed. Displaying delayed market data.'),
    (2109, 'Order Event Warning: Attribute "Outside Regular Trading Hours" is ignored based on the order type.'),
])
def test_today_a_notice_carrying_the_request_id_fails_the_quote_though_its_ticks_follow(code, text):
    """PIN OF TODAY'S BEHAVIOUR (owner decision 23), not a statement that it
    is right: the filter passes every message with the request's id, so a
    notice that precedes the ticks - 10167 says delayed data IS being
    displayed - fails the quote, and the answer that follows is never looked
    at. docs/AUDIT_2026-07.md records the question as open; this is the test
    that changes with the answer."""
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0.05)
        req_id = wire.request_id(MSFT.conId)
        wire.error(req_id, code, text)                                                          # the notice ...
        await asyncio.sleep(0.02)
        wire.quote(req_id, bid=410.10, ask=410.30, last=410.25, close=407.80, volume=5_400.0)   # ... and the answer
        return await _outcome(pending)

    result, ex, waited = run_virtual(main)
    assert result is None
    assert _error_of(ex).errorCode == code
    assert waited < 0.5


@pytest.mark.parametrize('batch', [False, True])
def test_delayed_data_that_were_asked_for_are_announced_and_then_come(batch, caplog):
    """10167 to a request that accepts delayed data says that they come. It failed every delayed quote of a share that IB had
    not announced before: a scan of Tokyo found names and no price (paper stack, 2026-12-23). What IB says of anything else still ends it."""
    text = 'Requested market data is not subscribed. Displaying delayed market data.'

    async def main(code):
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshots_batch([BHP], delayed=True) if batch else wire.rx.get_snapshot(BHP, delayed=True))
        await asyncio.sleep(0.05)
        req_id = wire.request_id(BHP.conId)
        wire.error(req_id, code, text)
        await asyncio.sleep(0.02)
        wire.quote(req_id, bid=40.10, ask=40.30, last=40.25, close=40.80, volume=5_400.0)
        return await _outcome(pending)

    with caplog.at_level(logging.INFO):
        result, ex, _ = run_virtual(lambda: main(10167))
    quote = result[0] if batch else {name: getattr(result, name) for name in ('bid', 'ask', 'last')}
    assert ex is None and (quote['bid'], quote['ask'], quote['last']) == (40.10, 40.30, 40.25)
    assert [record.levelname for record in caplog.records if '10167' in record.getMessage()] == ['INFO']
    result, ex, _ = run_virtual(lambda: main(354))
    assert result == [] if batch else _error_of(ex).errorCode == 354


def test_today_a_message_is_heard_for_as_long_as_the_request_is_still_listening_and_no_longer():
    """PIN OF TODAY'S BEHAVIOUR (owner decision 23). The request stops
    listening the moment its answer is complete. So the same message for the
    same request id fails the quote when it arrives while bid / ask / last, or
    the previous close and volume, are still awaited - and is not heard at all
    when it arrives after the complete answer, however little after."""
    async def after(**answer):
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0.05)
        req_id = wire.request_id(MSFT.conId)
        wire.quote(req_id, **answer)
        wire.error(req_id, 354, 'Requested market data is not subscribed.')
        return await _outcome(pending)

    async def main():
        return (await after(last=410.25),                                                   # the book still awaited
                await after(bid=410.10, ask=410.30, last=410.25),                           # close / volume still awaited
                await after(bid=410.10, ask=410.30, last=410.25, close=407.80, volume=5_400.0))   # complete

    partial, awaiting_extras, complete = run_virtual(main)
    assert _error_of(partial[1]).errorCode == 354
    assert _error_of(awaiting_extras[1]).errorCode == 354
    ticker, ex, _ = complete
    assert ex is None and (ticker.bid, ticker.ask, ticker.last, ticker.close) == (410.10, 410.30, 410.25, 407.80)


def test_an_error_on_a_stream_this_call_opened_leaves_no_stream_behind():
    """``get_shortable_shares`` is the one caller that opens a STREAM for its
    answer. Refused, the instrument must be left as it was found: no stream,
    nothing for the 10197 recovery loop to re-request."""
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_shortable_shares(BHP))
        await asyncio.sleep(0.05)
        request = wire.requests(BHP.conId)[-1]
        wire.error(request[1], 354, 'Requested market data is not subscribed.')
        result, ex, waited = await _outcome(pending)
        return wire, request, result, ex, waited

    wire, request, result, ex, waited = run_virtual(main)
    assert (request[0], request[3], request[4]) == ('request', False, '236'), (
        'a streaming request for the shortable tick')
    assert _error_of(ex).errorCode == 354 and waited < 0.5
    assert not wire.rx._has_market_data_stream(BHP)
    assert hash(BHP) not in wire.rx._streaming_contracts


def test_an_error_for_a_quote_beside_a_live_stream_cannot_exist_and_a_strangers_error_is_not_delivered():
    """A quote for a streamed instrument sends nothing, so it has no request
    id of its own: the id it would have used belongs to whichever request
    comes next, and that request's error must not fail this quote."""
    async def main():
        wire = Wire()
        stream = wire.open_stream(AAPL)
        wire.quote(stream, last=348.56, close=349.46, volume=59_854.0)       # a last and no book: the wait path
        would_have_used = wire.ib.client._reqIdSeq
        started = now()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(AAPL))
        await asyncio.sleep(0.05)
        wire.error(would_have_used, 200, 'No security definition has been found for the request')
        ticker, ex, _ = await _outcome(pending)
        return wire, ticker, ex, now() - started

    wire, ticker, ex, waited = run_virtual(main)
    assert ex is None and ticker is wire.ib.ticker(AAPL)
    assert ticker.last == 348.56 and math.isnan(ticker.bid)
    assert PARTIAL <= waited < HARD, (
        'the partly filled stream is returned when the partial wait is over: not failed, not cut short')
    assert wire.stream_is_live(AAPL) and wire.cancels() == []


@pytest.mark.parametrize('together', [False, True])
def test_delayed_data_are_named_so_before_ib_says_the_type_of_the_quote(together):
    """Its word on the type can be later than the prices: a quote of fifteen minutes ago was handed on without a word of it. What is said of one request is not
    said of the next one for the same share (the twentieth and the twenty-first review)."""
    async def main():
        wire, rows = Wire(), []
        for announced in (True, False):
            mark = wire.mark()
            pending = asyncio.ensure_future(wire.rx.get_snapshots_batch([BHP], delayed=True))
            await asyncio.sleep(0.05)
            request = wire.request_id(BHP.conId, mark)
            notice = [wire.error_frame(request, 10167, 'Requested market data is not subscribed. Displaying delayed market data.')] if announced else []
            quote = wire.quote_frames(request, bid=40.1, ask=40.3, last=40.2, close=39.8, volume=5.0)               # without the type, which has not come
            for packet in ([[*notice, *quote]] if together else [notice, quote]):
                if packet:
                    wire.receive(*packet)
                await asyncio.sleep(0.02)
            rows += await pending
        return [row.get('market_data') for row in rows]
    assert run_virtual(main) == ['delayed', None]


@pytest.mark.parametrize('live_first', [True, False])
def test_two_quotes_of_one_share_at_one_moment_have_each_its_own_answer(live_first):
    """A live one and a delayed one: the price of the delayed one ended both, and the live one was handed on with it and without a word (the twenty-second review)."""
    async def main():
        wire, asked = Wire(), {}
        for delayed in ([False, True] if live_first else [True, False]):
            mark = wire.mark()
            task = asyncio.ensure_future(wire.rx.get_snapshots_batch([BHP], delayed=delayed))
            await asyncio.sleep(0.02)
            asked[delayed] = (task, wire.request_id(BHP.conId, mark))
        wire.receive(wire.error_frame(asked[True][1], 10167, 'Requested market data is not subscribed. Displaying delayed market data.'),
                     *wire.quote_frames(asked[True][1], bid=99.9, ask=100.1, last=100.0, close=99.0, volume=5.0))
        await asyncio.sleep(0.5)
        assert asked[True][0].done() and not asked[False][0].done()
        wire.quote(asked[False][1], bid=139.9, ask=140.1, last=140.0, close=138.0, volume=7.0)
        return [(row['last'], row.get('market_data')) for delayed in (False, True) for row in await asked[delayed][0]]
    assert run_virtual(main) == [(140.0, None), (100.0, 'delayed')]


def test_a_stream_that_begins_meanwhile_answers_a_quote_as_well():
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(AAPL))
        await asyncio.sleep(0.02)
        mark = wire.mark()
        wire.rx.subscribe_contract_direct(AAPL)
        wire.quote(wire.request_id(AAPL.conId, mark), bid=9.9, ask=10.1, last=10.0, close=9.8, volume=5.0)
        return (await asyncio.wait_for(pending, 1.0)).last
    assert run_virtual(main) == 10.0


def test_a_quote_beside_a_stream_that_has_no_price_yet_waits_for_the_stream():
    """The delayed quote of a moment before answered it, without a word: `mmr orders` showed a price of fifteen minutes ago (the twenty-third review)."""
    async def main():
        wire = Wire()
        delayed = asyncio.ensure_future(wire.rx.get_snapshot(BHP, delayed=True))
        await asyncio.sleep(0.02)
        first, mark = wire.request_id(BHP.conId), wire.mark()
        wire.rx.subscribe_contract_direct(BHP)
        stream = wire.request_id(BHP.conId, mark)
        live = asyncio.ensure_future(wire.rx.get_snapshots_batch([BHP], False, True))
        await asyncio.sleep(0.02)
        wire.receive(wire.error_frame(first, 10167, 'Displaying delayed market data.'), *wire.quote_frames(first, bid=99.9, ask=100.1, last=100.0, close=99.0, volume=5.0))
        await asyncio.sleep(0.3)
        assert not live.done()
        wire.quote(stream, bid=139.9, ask=140.1, last=140.0, close=138.0, volume=7.0)
        return [(row['last'], row.get('market_data')) for row in await live], (await delayed).last
    assert run_virtual(main) == ([(140.0, None)], 100.0)
