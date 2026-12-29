"""A quote request for an instrument that already has a live stream.

ib_async 3 allows one streaming market-data request per instrument: while one
is live, ANY further ``reqMktData`` for it — a snapshot included — is answered
with the stream's Ticker and sends nothing to IB. Three things in MMR's
snapshot path depended on ib_async 2 sending a request every time:

* it waited for the request's ticks, which now never come when the stream is
  quiet (after hours: a last and no quote) — a TimeoutError beside a ticker
  that has data;
* on that timeout it called ``cancelMktData(contract)``, which under ib_async 3
  ends the LIVE stream strategies are reading;
* it filtered errors on the request id it expected the call to use; with
  nothing sent, that id belongs to whichever unrelated request comes next.

ib_async's own registry is real here (tests/ib3_harness.py); only what the
client would put on the wire is recorded.
"""
import asyncio
import math

import pytest
from ib_async import Contract

from ib3_harness import make_ready
from trader.listeners.ibreactive import IBAIORx

AAPL = Contract(secType='STK', conId=265598, symbol='AAPL', exchange='SMART', currency='USD')


@pytest.fixture
def a_loop_for_the_thread():
    """For a SYNCHRONOUS test that drives an ``IB`` object. ib_async asks eventkit for the
    thread's event loop on every send; after an async test there is none, so eventkit makes
    one, sets it for the thread - and nobody closes it: the next async test sets its own and
    the one eventkit made is left, unclosed and in a reference cycle, for the cycle collector.
    asyncio says 'unclosed event loop' when that frees it, in whatever test is running then.
    On 2026-12-15 that was the compile of a file in tests/test_sources_compile_clean.py, the
    next file of that process, which records every warning raised while a file compiles and
    failed for it. So the loop such a test runs on is made HERE, and closed here."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        yield loop
    finally:
        loop.close()
        asyncio.set_event_loop(None)


def _rx():
    rx = IBAIORx('127.0.0.1', 1, 1)
    make_ready(rx.ib)
    sent = []
    rx.ib.client.reqMktData = lambda req_id, contract, *args: sent.append(('reqMktData', req_id, args[1]))
    rx.ib.client.cancelMktData = lambda req_id: sent.append(('cancelMktData', req_id))
    rx.ib.client.reqMarketDataType = lambda kind: None
    return rx, sent


def _stream(rx):
    ticker = rx.ib.reqMktData(contract=AAPL, genericTickList='', snapshot=False, regulatorySnapshot=False)
    rx._streaming_contracts[hash(AAPL)] = AAPL
    return ticker


def _snapshot(rx, **kwargs):
    return rx._IBAIORx__get_single_mrkt_data(AAPL, snapshot=True, **kwargs)


@pytest.mark.asyncio
async def test_a_fully_quoted_live_stream_answers_at_once_and_sends_nothing():
    rx, sent = _rx()
    live = _stream(rx)
    live.bid, live.ask, live.last, live.close, live.volume = 348.43, 348.55, 348.56, 349.46, 59854.0
    before = len(sent)
    started = asyncio.get_running_loop().time()
    ticker = await _snapshot(rx)
    assert ticker is live
    assert len(sent) == before, 'no request, and above all no cancel'
    assert asyncio.get_running_loop().time() - started < 0.5


@pytest.mark.asyncio
async def test_a_quiet_partly_filled_stream_is_returned_not_timed_out(monkeypatch):
    # After hours: a last and a close, no bid/ask, and no further tick.
    rx, sent = _rx()
    live = _stream(rx)
    live.last, live.close, live.volume = 348.56, 349.46, 59854.0
    assert math.isnan(live.bid) and math.isnan(live.ask)
    ticker = await _snapshot(rx, wait_timeout=6.0)
    assert ticker is live and ticker.last == 348.56
    assert [kind for kind, *_ in sent] == ['reqMktData'], 'the live stream was neither re-requested nor cancelled'
    assert rx._has_market_data_stream(AAPL)


@pytest.mark.asyncio
@pytest.mark.parametrize('age, at_once', [(60.0, True), (6.0, True), (2.0, False), (None, False)])
async def test_a_stream_that_has_run_for_longer_than_the_wait_is_not_waited_for(monkeypatch, age, at_once):
    """A quiet name has no last trade all night: every quote of it took the whole wait
    (4.1 s each time, 2026-12-22). Of a stream made a moment ago, or one
    whose start is not known, the rest may still be on its way."""
    from trader.listeners import ibreactive
    monkeypatch.setattr(ibreactive, 'PARTIAL_WAIT', 2.4)
    monkeypatch.setattr(ibreactive, 'EXTRAS_GRACE', 0.8)
    rx, sent = _rx()
    live = _stream(rx)
    if age is not None:
        rx._note_stream(hash(AAPL), AAPL, delayed=False, made=True)
        rx._stream_made_at[hash(AAPL)] -= age * 3.2 / 6.0
    live.bid, live.ask, live.close = 64.49, 87.25, 75.87
    started = asyncio.get_running_loop().time()
    ticker = await _snapshot(rx)
    took = asyncio.get_running_loop().time() - started
    assert ticker is live and math.isnan(ticker.last) and (took < 1.6) is at_once, took
    assert [kind for kind, *_ in sent] == ['reqMktData'] and rx._has_market_data_stream(AAPL)


@pytest.mark.asyncio
async def test_an_empty_live_stream_times_out_without_cancelling_it():
    rx, sent = _rx()
    _stream(rx)
    with pytest.raises(TimeoutError, match='No market data received for AAPL'):
        await _snapshot(rx, wait_timeout=4.2)
    assert [kind for kind, *_ in sent] == ['reqMktData']
    assert rx._has_market_data_stream(AAPL), 'the strategy feed survives a failed quote request'


@pytest.mark.asyncio
async def test_a_snapshot_with_no_stream_is_a_request_of_its_own():
    rx, sent = _rx()
    task = asyncio.ensure_future(_snapshot(rx))
    await asyncio.sleep(0.05)
    (kind, req_id, is_snapshot), = sent
    assert (kind, is_snapshot) == ('reqMktData', True)
    # a private Ticker: not the instrument's live one
    assert rx.ib.ticker(AAPL) is None
    snapshot_ticker = rx.ib.stream(req_id).ticker
    snapshot_ticker.bid, snapshot_ticker.ask, snapshot_ticker.last = 1.0, 1.1, 1.05
    snapshot_ticker.close, snapshot_ticker.volume = 1.0, 10.0
    rx.ib.pendingTickersEvent.emit({snapshot_ticker})
    ticker = await asyncio.wait_for(task, 3)
    assert ticker is snapshot_ticker and ticker.last == 1.05
    assert all(kind != 'cancelMktData' for kind, *_ in sent)


@pytest.mark.asyncio
async def test_an_unqualified_contract_does_not_fail_on_the_lookup():
    # conId 0 is not hashable; the live-ticker lookup must answer "none".
    rx, sent = _rx()
    ticker, has_stream = rx._live_ticker(Contract(secType='STK', symbol='AAPL', exchange='SMART', currency='USD'))
    assert ticker is None and has_stream is False


def test_the_request_id_is_only_claimed_when_a_request_was_sent(a_loop_for_the_thread):
    rx, sent = _rx()
    peeked = rx.ib.client._reqIdSeq
    assert rx._sent_req_id(peeked) == -2          # nothing sent since the peek
    _stream(rx)
    assert rx._sent_req_id(peeked) == peeked      # the stream used it
    # A second request for the same instrument is deduplicated by ib_async:
    again = rx.ib.client._reqIdSeq
    rx.ib.reqMktData(contract=AAPL, genericTickList='', snapshot=False, regulatorySnapshot=False)
    assert rx._sent_req_id(again) == -2


def test_an_error_for_a_later_request_is_not_delivered_to_a_deduplicated_subscriber(a_loop_for_the_thread):
    from trader.listeners.ibreactive import IBAIORxError
    rx, sent = _rx()
    _stream(rx)
    errors = []
    rx.subscribe_contract_direct(AAPL).subscribe(on_next=errors.append)     # deduplicated: sends nothing
    next_id = rx.ib.client._reqIdSeq
    rx.error_subject.on_next(IBAIORxError(next_id, 200, 'No security definition', None))
    assert errors == []


@pytest.mark.asyncio
async def test_shortable_shares_closes_the_stream_it_opened():
    rx, sent = _rx()
    task = asyncio.ensure_future(rx.get_shortable_shares(AAPL))
    await asyncio.sleep(0.05)
    (kind, req_id, is_snapshot), = sent
    assert (kind, is_snapshot) == ('reqMktData', False)
    live = rx.ib.ticker(AAPL)
    live.bid, live.ask, live.last, live.close, live.volume, live.shortableShares = 1.0, 1.1, 1.05, 1.0, 10.0, 2_500_000.0
    rx.ib.pendingTickersEvent.emit({live})
    assert await asyncio.wait_for(task, 3) == 2_500_000.0
    assert sent[-1] == ('cancelMktData', req_id)
    assert not rx._has_market_data_stream(AAPL) and hash(AAPL) not in rx._streaming_contracts


@pytest.mark.asyncio
async def test_shortable_shares_leaves_an_existing_stream_alone():
    rx, sent = _rx()
    live = _stream(rx)
    live.bid, live.ask, live.last, live.close, live.volume = 1.0, 1.1, 1.05, 1.0, 10.0
    rx._IBAIORx__get_single_mrkt_data  # (uses the wait path: a tick list is requested)
    task = asyncio.ensure_future(rx.get_shortable_shares(AAPL))
    await asyncio.sleep(0.05)
    rx.ib.pendingTickersEvent.emit({live})
    shares = await asyncio.wait_for(task, 8)
    assert math.isnan(shares), 'the live stream did not ask for tick 236'
    assert [kind for kind, *_ in sent] == ['reqMktData']
    assert rx._has_market_data_stream(AAPL)


# ---------------------------------------------------------------------------- an index

SPX = Contract(secType='IND', conId=416904, symbol='SPX', exchange='CBOE', currency='USD')


def _an_index(prices=(7397.79, 7418.97)):
    """IB as it answered on 2026-12-29: a quote that is asked for once gets the time of a trade and no price; a stream has both."""
    rx, sent = _rx()

    def asked(req_id, contract, *args):
        sent.append(('reqMktData', req_id, args[1]))
        if args[1]:
            return

        def comes():
            ticker = rx.ib.ticker(contract)
            ticker.last, ticker.close = prices
            rx.ib.pendingTickersEvent.emit({ticker})
        asyncio.get_running_loop().call_later(0.02, comes)

    rx.ib.client.reqMktData = asked
    return rx, sent


@pytest.mark.asyncio
async def test_an_index_is_asked_for_as_a_stream_that_ends_with_the_answer():
    rx, sent = _an_index()
    began = asyncio.get_running_loop().time()
    ticker = await rx.get_snapshot(SPX)
    assert (ticker.last, ticker.close) == (7397.79, 7418.97)
    assert asyncio.get_running_loop().time() - began < 1.0                      # nobody bids for it: no four seconds for a bid
    assert [(what[0], *what[2:]) for what in sent] == [('reqMktData', False), ('cancelMktData',)]
    assert not rx._shortable_readers and hash(SPX) not in rx._streaming_contracts and rx.ib.ticker(SPX) is None


@pytest.mark.asyncio
async def test_two_who_ask_for_an_index_share_the_stream_and_the_last_one_ends_it():
    rx, sent = _an_index()
    first, second = await asyncio.gather(rx.get_snapshot(SPX), rx.get_snapshot(SPX))
    assert first.last == second.last == 7397.79
    assert [what[0] for what in sent] == ['reqMktData', 'cancelMktData']


@pytest.mark.asyncio
async def test_the_stream_of_an_index_that_somebody_reads_is_left_alone():
    rx, sent = _an_index()
    rx.ib.reqMktData(contract=SPX, genericTickList='', snapshot=False, regulatorySnapshot=False)
    rx._streaming_contracts[hash(SPX)] = SPX
    assert (await rx.get_snapshot(SPX)).last == 7397.79
    assert [what[0] for what in sent] == ['reqMktData'] and hash(SPX) in rx._streaming_contracts

    # And one that is subscribed while the question runs is no longer the question's to end.
    rx, sent = _an_index()
    asking = asyncio.create_task(rx.get_snapshot(SPX))
    await asyncio.sleep(0)
    rx.subscribe_contract(SPX)
    assert (await asking).last == 7397.79
    assert [what[0] for what in sent] == ['reqMktData'] and hash(SPX) in rx._streaming_contracts


@pytest.mark.asyncio
async def test_a_share_is_asked_for_once_as_before():
    rx, sent = _rx()
    asking = asyncio.create_task(rx.get_snapshot(AAPL))
    await asyncio.sleep(0.01)
    assert [(what[0], *what[2:]) for what in sent] == [('reqMktData', True)]
    asking.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asking
