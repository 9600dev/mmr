"""What counts as a quote: a request is answered without waiting exactly when
IBKR has SPOKEN for the bid, the ask and the last.

A quote request can be wrong about "complete" in two directions, and each
has a cost on the path to an order:

* too EAGER - a stream that holds only a last (after hours: a trade from an
  earlier session and no book), or a book and no last, handed back at once as
  if it were a quote. The request exists to give the missing side time to
  arrive; a consumer that sizes on the side that is not there gets nothing,
  and one that falls back gets a price from another session.
* too PATIENT - a side IBKR has reported as having NO quote (it sends -1) or
  a zero treated as "not arrived yet". IBKR has spoken; nothing more is
  coming. Every quote after the close then waits out the partial wait, and a
  direct order holds the account order lock while it does.

"Spoken" is not "a price": -1 and 0 are answers, an unset field (NaN, None)
is not. Whether an answer is a usable PRICE is a different question, asked by
the consumers (tests/invariants/test_no_quote_is_not_a_price.py).

This is an exhaustive table, not a sample: every combination of
{a price, IBKR's -1, zero, unset} for bid, ask and last, on both ways a quote
is obtained - from the instrument's live stream, and as a one-time snapshot.
The stream is ib_async's own, filled by tick messages; the clock is virtual
(tests/snapshot_path_harness.py), so "at once" is "no time passed".
"""
import asyncio
import itertools
import math

import pytest

from snapshot_path_harness import Wire, now, run_virtual, stock

AAPL = stock(265598, 'AAPL')
MSFT = stock(272093, 'MSFT')

# The documented waits (CLAUDE.md, "Snapshot completion is two-stage"; a request that hears nothing is given
# up on after 15 s). Written out, not read from the module: this file says how long the missing side is given,
# it does not agree with whatever the module says today.
PARTIAL_WAIT = 4.0      # for the bid, the ask and the last
HARD_WAIT = 15.0        # before a request that has heard nothing is given up on

PRICES = dict(bid=348.43, ask=348.55, last=348.56)
# How IBKR says each thing, and how it then reads on the Ticker.
SPOKEN = {
    'a price': lambda side: PRICES[side],
    'no quote (-1)': lambda side: -1.0,
    'zero': lambda side: 0.0,
}
SILENT_ON_THE_WIRE = ('unset',)                 # never ticked: NaN
SILENT_ON_A_TICKER = ('unset', 'None')          # ... and a field that holds None
SIDES = ('bid', 'ask', 'last')


def _table(silent_kinds):
    kinds = tuple(SPOKEN) + tuple(silent_kinds)
    return list(itertools.product(kinds, repeat=3))


def _spoken(combination) -> bool:
    return all(kind in SPOKEN for kind in combination)


def _fields(combination) -> dict:
    """The ticks IBKR would send for this combination (nothing for a silent side)."""
    return {side: SPOKEN[kind](side) for side, kind in zip(SIDES, combination) if kind in SPOKEN}


def _reads_as(ticker, combination) -> bool:
    for side, kind in zip(SIDES, combination):
        value = getattr(ticker, side)
        if kind in SPOKEN:
            if value != SPOKEN[kind](side):
                return False
        elif kind == 'None':
            if value is not None:
                return False
        elif not (isinstance(value, float) and math.isnan(value)):
            return False
    return True


def test_the_table_is_the_whole_domain():
    assert len(_table(SILENT_ON_A_TICKER)) == 5 ** 3 and len(_table(SILENT_ON_THE_WIRE)) == 4 ** 3
    assert sum(_spoken(c) for c in _table(SILENT_ON_A_TICKER)) == 3 ** 3


@pytest.mark.parametrize('combination', _table(SILENT_ON_A_TICKER), ids=lambda c: ' / '.join(c))
def test_a_live_stream_answers_at_once_exactly_when_ibkr_has_spoken_for_bid_ask_and_last(combination):
    """The instrument has a live stream (a strategy's feed, a published
    ticker). Its Ticker is the only source there is: ib_async sends nothing
    for a second request."""
    async def main():
        wire = Wire()
        # a neighbour's stream, fully quoted and first in ib_async's registry: its Ticker is not this instrument's quote
        wire.quote(wire.open_stream(MSFT), bid=410.10, ask=410.30, last=410.25, close=407.80, volume=5_400.0)
        stream = wire.open_stream(AAPL)
        wire.quote(stream, close=349.46, volume=59_854.0, **_fields(combination))
        live = wire.ib.ticker(AAPL)
        for side, kind in zip(SIDES, combination):
            if kind == 'None':
                setattr(live, side, None)
        assert _reads_as(live, combination), 'the fixture: the stream holds exactly this combination'
        mark, started = wire.mark(), now()
        ticker = await wire.rx.get_snapshot(AAPL)
        return wire, live, ticker, wire.sent(mark), now() - started

    wire, live, ticker, sent, waited = run_virtual(main)
    # The quote of a streamed instrument is what its stream holds: this instrument, these three sides, the
    # previous close and volume beside them. (Whether it is the stream's own Ticker object or another one that
    # says the same is not something a consumer can tell, and is not stated here.)
    assert ticker.contract.conId == AAPL.conId and _reads_as(ticker, combination), (
        f'the stream holds {combination}; the quote says {ticker.bid} / {ticker.ask} / {ticker.last} '
        f'for conId {ticker.contract.conId}')
    assert (ticker.close, ticker.volume) == (349.46, 59_854.0)
    assert _reads_as(live, combination), 'asking for a quote changed what the stream holds'
    assert wire.stream_is_live(AAPL) and wire.cancels() == []
    if _spoken(combination):
        assert waited == 0.0 and sent == [], (
            f'IBKR has spoken for all three ({combination}): the quote must be answered at once, '
            f'with nothing asked - it took {waited}s and sent {sent}')
    else:
        assert waited >= PARTIAL_WAIT, (
            f'a side is still unset ({combination}): the half-populated Ticker was handed back after '
            f'{waited}s, before the missing side had its {PARTIAL_WAIT}s to arrive')
        assert waited < HARD_WAIT, 'the stream had data: it is returned, not timed out'


def test_a_live_stream_that_holds_a_bid_an_ask_and_a_last_and_nothing_else_answers_at_once():
    """Bid, ask and last are ALL it takes. Every stream of the table above
    also holds a previous close and a volume; this one holds neither - a name
    in its first session, a pair that reports no volume - and it is a quote
    all the same. A request that held out for the close as well would make
    every order on such an instrument wait out the partial wait, under the
    order lock, for a field that is not coming."""
    async def main():
        wire = Wire()
        wire.quote(wire.open_stream(AAPL), **PRICES)
        live = wire.ib.ticker(AAPL)
        assert all(math.isnan(extra) for extra in (live.close, live.volume)), 'the fixture: no close, no volume'
        mark, started = wire.mark(), now()
        ticker = await wire.rx.get_snapshot(AAPL)
        return ticker, wire.sent(mark), now() - started

    ticker, sent, waited = run_virtual(main)
    assert waited == 0.0 and sent == [], f'it took {waited}s and sent {sent}'
    assert (ticker.bid, ticker.ask, ticker.last) == (PRICES['bid'], PRICES['ask'], PRICES['last'])


@pytest.mark.parametrize('combination', _table(SILENT_ON_THE_WIRE), ids=lambda c: ' / '.join(c))
def test_a_one_time_snapshot_returns_without_waiting_out_the_partial_wait_exactly_when_ibkr_has_spoken(combination):
    """No stream: the quote is a request of its own, answered by ticks. One
    packet, one second in, carrying this combination and the previous close
    and volume."""
    delivered_at = 1.0

    async def main():
        wire = Wire()
        started = now()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(delivered_at)
        wire.quote(wire.request_id(MSFT.conId), close=349.46, volume=59_854.0, **_fields(combination))
        ticker = await pending
        return ticker, now() - started

    ticker, waited = run_virtual(main)
    assert ticker.contract.conId == MSFT.conId and _reads_as(ticker, combination)
    if _spoken(combination):
        assert delivered_at <= waited < PARTIAL_WAIT, (
            f'IBKR has spoken for all three ({combination}) one second in: the request still waited {waited}s')
    else:
        assert PARTIAL_WAIT <= waited < HARD_WAIT, (
            f'a side never arrived ({combination}): the request returned after {waited}s instead of '
            f'giving it the partial wait')


@pytest.mark.parametrize('late', SIDES)
def test_a_snapshot_waits_for_whichever_of_the_three_comes_last(late):
    """The three need not arrive together (the price server and the quote
    server answer separately). Two of them are not a quote; the third, a
    second later, completes it - and is on the Ticker that is returned."""
    async def main():
        wire = Wire()
        started = now()
        pending = asyncio.ensure_future(wire.rx.get_snapshot(MSFT))
        await asyncio.sleep(0.5)
        req_id = wire.request_id(MSFT.conId)
        wire.quote(req_id, close=349.46, volume=59_854.0, **{side: PRICES[side] for side in SIDES if side != late})
        await asyncio.sleep(1.0)
        still_waiting = not pending.done()
        wire.quote(req_id, **{late: PRICES[late]})
        ticker = await pending
        return still_waiting, ticker, now() - started

    still_waiting, ticker, waited = run_virtual(main)
    assert still_waiting, f'two of three were taken for a quote: the request did not wait for the {late}'
    assert getattr(ticker, late) == PRICES[late]
    assert 1.5 <= waited < PARTIAL_WAIT
