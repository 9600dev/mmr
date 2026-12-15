"""Asking for a price never changes the feed.

A strategy trades on a live market-data stream; its exits and the broker-side
stop's re-arming hang off the same stream. A quote request - an order's, a
scan's, `mmr snapshot`, the rebalancer's batch - is made on the same
connection and, under ib_async 3, on the same Ticker: a second request for a
streamed instrument is answered with the stream's Ticker and sends nothing,
and a cancel for the instrument ends the STREAM. So a quote path that cancels
on its way out of a failure cancels the strategy's feed, and one that leaves
a stream behind spends IBKR's market-data lines one symbol at a time.

The invariant, for EVERY sequence of quote requests of every kind (a
one-time snapshot, a delayed one, a request for a generic tick) with every
kind of answer (complete, partial, refused, none):

* an instrument that had a live stream still has that stream - the same
  Ticker, still on record for the 10197 recovery loop, and no cancel was ever
  written for it;
* an instrument that had no stream has none afterwards.

Real ``IBAIORx`` over ib_async's own stream registry, both directions of the
wire real, on a virtual clock (tests/snapshot_path_harness.py): a refused or
silent request runs its real waits to their real ends.

One registered defect sits on this property and is stated at the bottom as
``xfail(strict)``: the generic-tick request can cancel a stream a strategy
subscribed to while it waited (BUG-112). The three statements before it were
a second one (BUG-106: every quote that had to be asked for left a subscriber
on the shared tick stream and one on the error stream); a quote request now
ends the two subscriptions it made, and they are plain tests.
"""
import asyncio

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st

from snapshot_path_harness import KnownDefect, Wire, known_defect, run_virtual, stock

STREAMED = stock(265598, 'AAPL')                # a strategy's instrument
COLD = stock(272093, 'MSFT')                    # nothing streams it
BYSTANDER = stock(4391, 'AMD')                  # another strategy's instrument

FULL = dict(bid=348.43, ask=348.55, last=348.56, close=349.46, volume=59_854.0)
PARTIAL = dict(last=348.56)
STREAM_STATES = {'silent': {}, 'a last and no book': PARTIAL, 'fully quoted': FULL}

KINDS = ('quote', 'delayed quote', 'generic tick')
ANSWERS = ('complete', 'partial', 'refused', 'nothing')
REQUESTS = st.lists(st.tuples(st.sampled_from(('streamed', 'cold')), st.sampled_from(KINDS), st.sampled_from(ANSWERS)),
                    min_size=1, max_size=6)


async def _request(wire: Wire, contract, kind: str, answer: str, stream_id) -> None:
    """One quote request of ``kind``, answered ``answer``, run to its end."""
    mark = wire.mark()
    if kind == 'generic tick':
        pending = asyncio.ensure_future(wire.rx.get_shortable_shares(contract))
    else:
        pending = asyncio.ensure_future(wire.rx.get_snapshot(contract, delayed=(kind == 'delayed quote')))
    await asyncio.sleep(0.05)
    asked = wire.requests(contract.conId, mark)
    # A request for a streamed instrument sends nothing: what answers it is its stream.
    target = asked[-1][1] if asked else stream_id
    if answer == 'complete':
        wire.quote(target, shortable=2_500_000.0, **FULL)
    elif answer == 'partial':
        wire.quote(target, **PARTIAL)
    elif answer == 'refused':
        # for a request that was not sent: the id it would have used, which is somebody else's
        wire.error(asked[-1][1] if asked else wire.ib.client._reqIdSeq, 10090,
                   'Part of requested market data is not subscribed.')
    try:
        await pending
    except Exception:                           # noqa: BLE001 - a refused or unanswered quote is an outcome here
        pass


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(stream=st.sampled_from(sorted(STREAM_STATES)), requests=REQUESTS)
@example(stream='silent', requests=[('streamed', 'generic tick', 'nothing')])
@example(stream='silent', requests=[('streamed', 'quote', 'nothing'), ('streamed', 'delayed quote', 'refused')])
@example(stream='a last and no book', requests=[('cold', 'generic tick', 'nothing'), ('cold', 'quote', 'refused')])
@example(stream='fully quoted', requests=[('cold', 'generic tick', 'complete'), ('streamed', 'generic tick', 'partial')])
def test_no_sequence_of_quote_requests_ends_a_live_stream_or_leaves_one_behind(stream, requests):
    async def main():
        wire = Wire()
        stream_id = wire.open_stream(STREAMED)
        bystander_id = wire.open_stream(BYSTANDER)
        if STREAM_STATES[stream]:
            wire.quote(stream_id, **STREAM_STATES[stream])
        live, bystander = wire.ib.ticker(STREAMED), wire.ib.ticker(BYSTANDER)
        for done, (which, kind, answer) in enumerate(requests, start=1):
            await _request(wire, STREAMED if which == 'streamed' else COLD, kind, answer, stream_id)
            where = f'after request {done} of {requests} beside a {stream} stream'
            # the strategy's feed is the feed it was
            assert wire.stream_is_live(STREAMED), f'the live stream is gone {where}'
            assert wire.ib.ticker(STREAMED) is live, f'the stream was replaced {where}'
            assert stream_id not in wire.cancels(), f'a cancel was written for the live stream {where}'
            # ... and so is its neighbour's
            assert wire.stream_is_live(BYSTANDER) and wire.ib.ticker(BYSTANDER) is bystander
            assert bystander_id not in wire.cancels()
            # nothing was left running for the instrument that had no stream
            assert not wire.rx._has_market_data_stream(COLD), f'a stream was left open {where}'
            assert hash(COLD) not in wire.rx._streaming_contracts, f'the recovery loop was left a stream to re-request {where}'
            assert wire.ib.ticker(COLD) is None

    run_virtual(main)


def test_a_generic_tick_request_closes_the_stream_it_had_to_open_and_no_other():
    """The one request that needs a STREAM for its answer. Named, because it is
    the case in which 'leave no stream behind' and 'never cancel a live stream'
    pull against each other: it must cancel exactly the stream it opened."""
    async def main():
        wire = Wire()
        stream_id = wire.open_stream(STREAMED)
        wire.quote(stream_id, **FULL)
        mark = wire.mark()
        pending = asyncio.ensure_future(wire.rx.get_shortable_shares(COLD))
        await asyncio.sleep(0.05)
        (opened,) = wire.requests(COLD.conId, mark)
        wire.quote(opened[1], shortable=2_500_000.0, **FULL)
        shares = await pending
        return wire, stream_id, opened, shares

    wire, stream_id, opened, shares = run_virtual(main)
    assert opened[0] == 'request', f'the stream was asked for as something IBKR bills per request: {opened}'
    assert opened[3] is False and opened[4] == '236'
    assert shares == 2_500_000.0
    assert wire.cancels() == [opened[1]], 'exactly the stream this request opened was closed'
    assert wire.stream_is_live(STREAMED) and not wire.rx._has_market_data_stream(COLD)


# --------------------------------------------------------------------------- what a request leaves listening
# The same property for what a request SUBSCRIBES, over every way it can end.
# One way more than above: the caller's task is cancelled while the request
# waits (an RPC that timed out, a batch that was abandoned).
ENDINGS = ANSWERS + ('cancelled mid-wait',)
ENDED_REQUESTS = st.lists(st.tuples(st.sampled_from(('streamed', 'cold')), st.sampled_from(KINDS),
                                    st.sampled_from(ENDINGS)), min_size=1, max_size=6)


async def _request_to_its_end(wire: Wire, contract, kind: str, ending: str, stream_id) -> None:
    """``_request``, or the same request cancelled as a task mid-wait."""
    if ending != 'cancelled mid-wait':
        await _request(wire, contract, kind, ending, stream_id)
        return
    if kind == 'generic tick':
        pending = asyncio.ensure_future(wire.rx.get_shortable_shares(contract))
    else:
        pending = asyncio.ensure_future(wire.rx.get_snapshot(contract, delayed=(kind == 'delayed quote')))
    await asyncio.sleep(0.05)
    pending.cancel()                            # no effect on one the live stream had already answered
    await asyncio.gather(pending, return_exceptions=True)


def _listeners(wire: Wire) -> tuple:
    """(on the shared tick stream, on the error stream, error filters kept by request id)."""
    return (len(wire.rx._contracts_source.observers), len(wire.rx.error_subject.observers),
            len(wire.rx.error_disposables))


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(stream=st.sampled_from(sorted(STREAM_STATES)), requests=ENDED_REQUESTS)
@example(stream='silent', requests=[('cold', 'quote', 'cancelled mid-wait')])
@example(stream='silent', requests=[('streamed', 'quote', 'cancelled mid-wait'), ('streamed', 'quote', 'partial')])
@example(stream='a last and no book', requests=[('cold', 'delayed quote', 'refused'), ('cold', 'quote', 'nothing')])
@example(stream='fully quoted', requests=[('cold', 'generic tick', 'cancelled mid-wait'),
                                          ('streamed', 'generic tick', 'nothing'), ('cold', 'quote', 'complete')])
def test_no_sequence_of_quote_requests_leaves_a_listener_on_the_shared_streams(stream, requests):
    """Whatever was asked and however each request ended - answered, answered
    in part, refused, given up on, cancelled mid-wait; for an instrument with
    a stream and for one without - the shared tick stream and the error
    stream have the listeners they had before the first request, no error
    filter is kept for a request that is over, and the stream that was open
    before still delivers its next tick to its own subscriber, once."""
    async def main():
        wire = Wire()
        stream_id = wire.open_stream(STREAMED)
        if STREAM_STATES[stream]:
            wire.quote(stream_id, **STREAM_STATES[stream])
        delivered: list = []
        wire.rx.contracts_subject.subscribe(on_next=delivered.append)      # the feed's own subscriber
        before = _listeners(wire)
        assert before == (1, 0, 0), 'the fixture: the feed\'s subscriber and nothing else'
        for done, (which, kind, ending) in enumerate(requests, start=1):
            await _request_to_its_end(wire, STREAMED if which == 'streamed' else COLD, kind, ending, stream_id)
            assert _listeners(wire) == before, (
                f'(tick-stream, error-stream, kept error filter) listeners are {_listeners(wire)}, were {before}, '
                f'after request {done} of {requests} beside a {stream} stream')
        seen = len(delivered)
        wire.quote(stream_id, bid=348.44)
        assert delivered[seen:] == [wire.ib.ticker(STREAMED)], (
            f'the stream\'s next tick reached its subscriber {len(delivered) - seen} times after {requests}')
        assert wire.stream_is_live(STREAMED) and stream_id not in wire.cancels()

    run_virtual(main)


# --------------------------------------------------------------------------- registered defects
class _CountedError:
    """An IB error message for no request of ours, which counts how many
    listeners looked at whose request it is for."""
    errorCode, errorString, contract = 2103, 'Market data farm connection is broken:usfarm', None

    def __init__(self) -> None:
        self.examined = 0

    @property
    def reqId(self) -> int:
        self.examined += 1
        return -1


def test_the_number_of_subscribers_on_the_shared_streams_is_what_it_was():
    """The third clause of the property. Each leftover subscriber is a filter
    call on EVERY later tick, and another on every later error message, on
    the event loop that holds the account order lock; a 60-name rebalance
    status or a scan adds one of each per name."""
    quotes = 25

    async def main():
        wire = Wire()
        stream_id = wire.open_stream(STREAMED)
        before = (len(wire.rx._contracts_source.observers), len(wire.rx.error_subject.observers),
                  len(wire.rx.error_disposables))
        for _ in range(quotes):
            mark = wire.mark()
            pending = asyncio.ensure_future(wire.rx.get_snapshot(COLD))
            await asyncio.sleep(0.01)
            req_id = wire.request_id(COLD.conId, mark)
            wire.quote(req_id, **FULL)
            await pending
            wire.snapshot_end(req_id)                   # IBKR ends the snapshot
        after = (len(wire.rx._contracts_source.observers), len(wire.rx.error_subject.observers),
                 len(wire.rx.error_disposables))
        filtered = []
        original = wire.rx._filter_contract
        wire.rx._filter_contract = lambda contract, data: filtered.append(contract.conId) or original(contract, data)
        wire.quote(stream_id, bid=348.44)               # ONE tick of the strategy's instrument
        later_error = _CountedError()
        wire.rx.error_subject.on_next(later_error)      # ... and ONE error message, for nobody's request
        return before, after, len(filtered), later_error.examined

    before, after, filter_calls, error_examinations = run_virtual(main)
    assert before == (0, 0, 0), 'the fixture: nothing subscribed before the first quote'
    # The harm, and nothing but: what ONE later tick and ONE later error cost. The subscriber counts behind it
    # are in the message for whoever repairs this, not in the condition - a repair that stops listening and
    # keeps a spent entry in a dictionary has repaired it.
    known_defect(filter_calls == 0 and error_examinations == 0,
                 f'after {quotes} answered quotes one later tick of another instrument was filtered {filter_calls} '
                 f'times and one later error was examined {error_examinations} times ((tick-stream, error-stream, '
                 f'kept error) subscribers: {after})')


@pytest.mark.parametrize('ending', ['refused', 'given up on'])
def test_a_quote_that_is_refused_or_given_up_on_leaves_no_subscriber_behind_either(ending):
    """The defect is about every quote that has to be ASKED for, not only the
    ones that are answered: a scan of a venue the account is not subscribed
    to is refused name by name, a quote on a dark feed is given up on, and
    each leaves its listeners behind like any other. Stated apart from the
    statement above, so that a repair on the way out of an answered quote
    does not read as the repair of the defect while the other two ways out
    still leak."""
    quotes = 6

    async def main():
        wire = Wire()
        stream_id = wire.open_stream(STREAMED)
        for _ in range(quotes):
            mark = wire.mark()
            pending = asyncio.ensure_future(wire.rx.get_snapshot(COLD))
            await asyncio.sleep(0.01)
            if ending == 'refused':
                wire.error(wire.request_id(COLD.conId, mark), 354, 'Requested market data is not subscribed.')
            (outcome,) = await asyncio.gather(pending, return_exceptions=True)     # 'given up on': the hard wait
            assert isinstance(outcome, Exception), f'the fixture: the quote was to be {ending}, and got {outcome!r}'
        filtered = []
        original = wire.rx._filter_contract
        wire.rx._filter_contract = lambda contract, data: filtered.append(contract.conId) or original(contract, data)
        wire.quote(stream_id, bid=348.44)               # ONE tick of the strategy's instrument
        later_error = _CountedError()
        wire.rx.error_subject.on_next(later_error)      # ... and ONE error message, for nobody's request
        return len(filtered), later_error.examined

    filter_calls, error_examinations = run_virtual(main)
    known_defect(filter_calls == 0 and error_examinations == 0,
                 f'after {quotes} quotes that were {ending} one later tick of another instrument was filtered '
                 f'{filter_calls} times and one later error was examined {error_examinations} times')


@pytest.mark.xfail(strict=True, raises=KnownDefect,
                   reason='BUG-112: get_shortable_shares decides before its wait whether the instrument has a '
                          'stream - a strategy subscription that arrives during the wait is cancelled with it')
def test_a_stream_a_strategy_subscribes_to_during_a_generic_tick_request_survives_it():
    """Latent: the only caller is an RPC nothing in the repository calls.
    ib_async puts the strategy's subscription on the stream the request
    opened (nothing is sent), and the request then closes 'its' stream."""
    async def main():
        wire = Wire()
        pending = asyncio.ensure_future(wire.rx.get_shortable_shares(COLD))
        await asyncio.sleep(0.05)
        (opened,) = wire.requests(COLD.conId)
        wire.rx.subscribe_contract_direct(COLD)         # Trader.publish_contract, for a strategy, mid-wait
        subscribed = wire.stream_is_live(COLD)
        wire.quote(opened[1], shortable=2_500_000.0, **FULL)
        await pending
        return wire, subscribed

    wire, subscribed = run_virtual(main)
    assert subscribed, 'the fixture: the strategy\'s subscription was live while the request waited'
    known_defect(wire.stream_is_live(COLD),
                 f'the strategy\'s feed is gone (cancels written: {wire.cancels()}; on record for recovery: '
                 f'{hash(COLD) in wire.rx._streaming_contracts})')
