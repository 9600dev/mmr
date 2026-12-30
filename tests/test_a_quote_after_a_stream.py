"""A quote of an instrument of which a stream was ended is asked for as a stream.

IB's gateway answers what is asked for once with the bid and the ask that the last stream had: for some twenty seconds, and for the
rest of the day where an own order stood in the instrument. The last price goes on, and the answer has the time of the moment. On
2026-12-30 a gold desk was told 3541.00 to 3541.25 at 13:00, the quote of 12:10, of a market at 3531. Measured on shares, futures,
currency pairs and spot gold. A new stream says the old pair first and the true one a moment later.

``Gateway`` answers as it did; ib_async's own books are real (tests/ib3_harness.py).
"""
import asyncio

import pytest
from ib_async import Contract

from ib3_harness import make_ready
from trader.listeners import ibreactive
from trader.listeners.ibreactive import IBAIORx

GOLD = Contract(secType='FUT', conId=765079312, symbol='1OZ', exchange='COMEX', currency='USD')
PAIR = Contract(secType='CASH', conId=14433401, symbol='AUD', exchange='IDEALPRO', currency='USD')
OLD, NOW = (3541.0, 3541.25), (3530.75, 3531.25)


class Gateway:
    """What the gateway said on 2026-12-30: ``old`` is the pair of the stream before, None where there was none."""

    def __init__(self, market=NOW, true_after=0.02, last=True):
        self.market, self.old, self.true_after, self.last, self.sent = market, None, true_after, last, []
        self.rx = IBAIORx('127.0.0.1', 1, 1)
        make_ready(self.rx.ib)
        self.rx.ib.client.reqMktData = self.asked
        self.rx.ib.client.cancelMktData = lambda req_id: self.sent.append(('cancel', req_id))
        self.rx.ib.client.reqMarketDataType = lambda kind: None

    def says(self, req_id, after, pair, whole):
        def comes():
            stream = self.rx.ib.stream(req_id)
            if stream is None:
                return
            ticker = stream.ticker
            ticker.bid, ticker.ask, ticker.marketDataType = *pair, 1
            if self.last and whole is not None:
                ticker.last = pair[0] if whole else self.market[0]
            if whole or not self.last:                       # spot gold had its close with the old pair already
                ticker.close = 3564.25
            if whole:
                if self.last:
                    ticker.volume = 47_334.0
            self.rx.ib.pendingTickersEvent.emit({ticker})
        asyncio.get_running_loop().call_later(after, comes)

    def asked(self, req_id, contract, *args):
        once = args[1]
        self.sent.append(('once' if once else 'stream', req_id))
        if once:
            self.says(req_id, 0.02, self.old or self.market, whole=self.old is None)
            return
        if self.old:
            self.says(req_id, 0.02, self.old, whole=None)
        self.says(req_id, 0.02 + self.true_after, self.market, whole=True)

    async def a_stream_that_ends(self, contract, pair):
        self.rx.subscribe_contract_direct(contract)
        assert self.rx.end_stream(contract)
        self.old = pair
        self.sent.clear()

    @property
    def kinds(self):
        return [kind for kind, _req_id in self.sent]


@pytest.mark.asyncio
async def test_the_old_quote_is_not_the_answer():
    gateway = Gateway()
    await gateway.a_stream_that_ends(GOLD, OLD)
    for _ in range(3):
        ticker = await gateway.rx.get_snapshot(GOLD)
        assert (ticker.bid, ticker.ask, ticker.last, ticker.volume) == (*NOW, NOW[0], 47_334.0)
    assert gateway.kinds == ['stream', 'cancel'] * 3
    rx = gateway.rx
    assert not rx._shortable_readers and hash(GOLD) not in rx._streaming_contracts and rx.ib.ticker(GOLD) is None


@pytest.mark.asyncio
async def test_without_a_stream_before_it_is_asked_for_once_as_ever():
    gateway = Gateway()
    ticker = await gateway.rx.get_snapshot(GOLD)
    assert (ticker.bid, ticker.ask) == NOW and gateway.kinds == ['once']


@pytest.mark.asyncio
async def test_a_batch_asks_so_only_for_the_ones_that_had_a_stream():
    gateway = Gateway(market=(0.6489, 0.6490))
    await gateway.a_stream_that_ends(PAIR, (0.6535, 0.6536))
    other = Contract(secType='STK', conId=8894, symbol='KO', exchange='SMART', currency='USD')
    gateway.old = None
    await gateway.rx.get_snapshots_batch([PAIR, other])
    assert sorted(gateway.kinds) == ['cancel', 'once', 'stream']


@pytest.mark.asyncio
@pytest.mark.parametrize('true_after, more', [(0.02, {}), (0.5, {}), (0.5, {'quote_only': True})])
async def test_a_pair_has_no_last_trade_and_waits_for_its_second_word(true_after, more):
    """Complete with a bid and an ask, it took the first of them: the old one."""
    gateway = Gateway(market=(0.6489, 0.6490), true_after=true_after, last=False)
    await gateway.a_stream_that_ends(PAIR, (0.6535, 0.6536))
    ticker = await gateway.rx.get_snapshot(PAIR, **more)
    assert (ticker.bid, ticker.ask) == (0.6489, 0.6490)


@pytest.mark.asyncio
async def test_a_quote_of_which_the_bid_ask_and_last_are_enough_waits_for_the_true_ones_too():
    gateway = Gateway(true_after=0.3)
    await gateway.a_stream_that_ends(GOLD, OLD)
    ticker = await gateway.rx.get_snapshot(GOLD, quote_only=True)
    assert (ticker.bid, ticker.ask) == NOW


@pytest.mark.asyncio
async def test_a_market_that_has_not_moved_is_told_after_a_moment(monkeypatch):
    monkeypatch.setattr(ibreactive, 'TRUE_WITHIN', 0.2)
    gateway = Gateway(market=(0.6489, 0.6490), last=False)
    await gateway.a_stream_that_ends(PAIR, (0.6489, 0.6490))
    began = asyncio.get_running_loop().time()
    ticker = await gateway.rx.get_snapshot(PAIR)
    assert (ticker.bid, ticker.ask) == (0.6489, 0.6490) and 0.2 < asyncio.get_running_loop().time() - began < 1.2


@pytest.mark.asyncio
async def test_two_quotes_at_once_share_the_stream_and_neither_has_the_old_one():
    gateway = Gateway(true_after=0.2)
    await gateway.a_stream_that_ends(GOLD, OLD)

    async def a_little_later():
        await asyncio.sleep(0.1)                             # the old pair is there, and the true one is not
        return await gateway.rx.get_snapshot(GOLD)
    first, second = await asyncio.gather(gateway.rx.get_snapshot(GOLD), a_little_later())
    assert (first.bid, first.ask) == (second.bid, second.ask) == NOW
    assert gateway.kinds == ['stream', 'cancel']


@pytest.mark.asyncio
async def test_a_stream_that_somebody_needs_meanwhile_goes_on():
    gateway = Gateway(true_after=0.1)
    await gateway.a_stream_that_ends(GOLD, OLD)
    quote = asyncio.ensure_future(gateway.rx.get_snapshot(GOLD))
    await asyncio.sleep(0.05)
    gateway.rx.subscribe_contract_direct(GOLD)
    assert (await quote).bid == NOW[0]
    assert gateway.kinds == ['stream'] and gateway.rx._has_market_data_stream(GOLD)
    live = gateway.rx.ib.ticker(GOLD)
    live.bid, live.ask = 3533.0, 3533.25
    gateway.sent.clear()
    assert (await gateway.rx.get_snapshot(GOLD)).bid == 3533.0 and gateway.kinds == [], 'the stream that runs is the answer'


@pytest.mark.asyncio
async def test_delayed_prices_are_asked_for_once_as_ever():
    gateway = Gateway()
    await gateway.a_stream_that_ends(GOLD, OLD)
    await gateway.rx.get_snapshot(GOLD, delayed=True)
    assert gateway.kinds == ['once']


@pytest.mark.asyncio
async def test_a_stream_that_says_nothing_is_ended_and_the_quote_fails_as_ever(monkeypatch):
    gateway = Gateway()
    await gateway.a_stream_that_ends(GOLD, OLD)
    gateway.rx.ib.client.reqMktData = lambda req_id, *_: gateway.sent.append(('stream', req_id))
    monkeypatch.setattr(ibreactive, 'PARTIAL_WAIT', 0.2)
    monkeypatch.setattr(ibreactive, 'HARD_WAIT', 0.8)
    with pytest.raises(TimeoutError, match='No market data received for 1OZ'):
        await gateway.rx._IBAIORx__get_single_mrkt_data(GOLD, in_place_of_one=True, wait_timeout=0.8)
    assert gateway.kinds == ['stream', 'cancel'] and not gateway.rx._has_market_data_stream(GOLD)
