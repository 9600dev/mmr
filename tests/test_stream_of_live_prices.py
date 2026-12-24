"""Which stream an order may be sized on instead of the quote that it read itself (``IBAIORx.stream_of``; the owner's decision of 2026-12-24).

One that has told of other than live prices is none, whatever it says of itself later: a sale of so much money was sized on delayed prices beside the word
`live`, and went through zero (the 36th and 37th review). Real ``IBAIORx`` over a wire that is only written to and read from (tests/snapshot_path_harness.py).
"""
import asyncio

import pytest

from snapshot_path_harness import Wire, run_virtual, stock

MSFT, AAPL = stock(272093, 'MSFT'), stock(265598, 'AAPL')
PRICES = dict(bid=410.1, ask=410.3, last=410.25, close=407.8)
DELAYED = dict(bid=4.0, ask=4.01, last=4.0)


def _after(*packets):
    """Whether the stream of MSFT is one after each packet; ``packets``: of the wire and the number of the stream."""
    async def main():
        wire = Wire()
        stream, seen = wire.open_stream(MSFT), []
        for packet in packets:
            wire.receive(*packet(wire, stream))
            await asyncio.sleep(0)
            seen.append(wire.rx.stream_of(MSFT) is wire.ib.ticker(MSFT))
        return seen, wire
    return run_virtual(main)


LIVE = lambda wire, stream: wire.quote_frames(stream, **PRICES)                                             # noqa: E731
LATE = lambda wire, stream: wire.quote_frames(stream, delayed=True, **DELAYED)                              # noqa: E731
SAYS_LIVE = lambda wire, stream: [wire.type_frame(stream, 1)]                                               # noqa: E731


@pytest.mark.parametrize('packets, seen', [
    ([LIVE, LIVE], [True, True]), ([LATE, SAYS_LIVE, LIVE], [False, False, False]), ([LIVE, LATE, SAYS_LIVE], [True, False, False]),
    ([lambda wire, stream: [*LATE(wire, stream), *SAYS_LIVE(wire, stream)]], [False]),
    ([lambda wire, stream: [wire.price_frame(stream, 75, 4.0), *SAYS_LIVE(wire, stream)]], [False])],
    ids=['live', 'delayed first', 'live first', 'in one packet', 'a close alone'])
def test_a_stream_that_has_told_of_other_than_live_prices_is_none(packets, seen):
    assert _after(*packets)[0] == seen


def test_a_new_one_of_the_instrument_is_one_again():
    async def main():
        wire = Wire()
        wire.receive(*LATE(wire, wire.open_stream(MSFT)))
        await asyncio.sleep(0)
        before = wire.rx.stream_of(MSFT)
        wire.rx._note_stream_made(hash(MSFT))
        return before, wire.rx.stream_of(MSFT) is wire.ib.ticker(MSFT)
    assert run_virtual(main) == (None, True)


def test_a_delayed_quote_that_is_asked_for_once_says_nothing_of_the_stream():
    async def main():
        wire = Wire()
        asking = asyncio.ensure_future(wire.rx.get_snapshot(MSFT, delayed=True))
        await asyncio.sleep(0)
        once = wire.request_id(MSFT.conId)
        stream = wire.open_stream(MSFT)
        wire.receive(*wire.quote_frames(stream, **PRICES))
        wire.receive(*wire.quote_frames(once, delayed=True, **DELAYED))
        await asyncio.sleep(0)
        asking.cancel()
        return wire.rx.stream_of(MSFT) is wire.ib.ticker(MSFT), wire.rx.stream_of(AAPL)
    assert run_virtual(main) == (True, None)
