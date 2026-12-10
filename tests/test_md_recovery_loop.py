"""The 10197 recovery LOOP, run: while a lost feed stays dark every stream is
asked for again each minute; once ticks flow it says so and stops.

IB revokes market data when the same login opens another session (and the
gateway's own reconnect to IBKR produces the same burst): every stream goes
silent and nothing asks again. ``tests/test_md_recovery.py`` pins the pieces -
the tri-state decision, the mark, which contracts a pass re-requests, the
cancel-first rule - and drives the loop once, through its 'recovered' branch.
The branch that does the recovering ("still dark: ask again") was executed by
no test: a loop that re-requested nothing, gave up after one pass or forgot
the loss passed the suite. That is the 2026-07-27 outage ("detection worked;
recovery re-armed nothing") one line further down.

Here the real loop runs on its real 60 s interval over real ib_async
(``tests/reconnect_harness.py``; the clock is virtual), and what is asserted
is what the gateway received: a cancel and a new request per stream per
minute while dark, nothing once ticks flow, never a stream for an instrument
that was only ever snapshotted.
"""
import logging

import pytest

from reconnect_harness import LinkWorld, Wire, stock

AAPL = stock(265598, 'AAPL')                                    # streamed through the publisher's door
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')     # streamed through the cached door
NVDA = stock(4815747, 'NVDA')                                   # only ever snapshotted
COMPETING = 'No market data during competing live session'


@pytest.fixture
def wire(monkeypatch):
    wire = Wire(monkeypatch)
    yield wire
    wire.close()


def _streaming(wire):
    """A connected wrapper with two live streams, made through the two doors
    production uses, and its feed just lost."""
    client = wire.wrapper()
    wire.run(client.connect_async())
    client.subscribe_contract_direct(AAPL)                      # Trader.publish_contract's path
    client.subscribe_contract(BHP)                              # the cached path
    wire.settle()
    return client, wire.gateway.session


def _lose_the_feed(wire, session) -> None:
    """IB sends one 10197 per subscription."""
    for req_id in list(session.market_data):
        wire.gateway.error(10197, COMPETING, req_id=req_id)
    wire.settle()


def _stream_requests(session):
    return [detail['conId'] for detail in session.asked('mktData') if not detail['snapshot']]


# ----------------------------------------------------------------------------- still dark: ask again

@pytest.mark.parametrize('minutes', [1, 2, 3, 5])
def test_while_no_tick_arrives_every_stream_is_asked_for_again_each_minute(wire, minutes):
    client, session = _streaming(wire)
    first = [detail['reqId'] for detail in session.asked('mktData')]
    _lose_the_feed(wire, session)

    wire.advance(60 * minutes + 1)

    # every pass cancels the dark request and sends a new one, for both streams
    assert len(session.asked('cancelMktData')) == 2 * minutes
    assert session.asked('cancelMktData')[:2] == first
    assert _stream_requests(session) == [AAPL.conId, BHP.conId] * (1 + minutes)
    # ... and never holds more than one line per instrument at the gateway
    assert session.streams() == {AAPL.conId: 1, BHP.conId: 1}
    assert client._md_retry_action() == 'resubscribe'


def test_each_pass_is_a_minute_after_the_last(wire):
    client, session = _streaming(wire)
    _lose_the_feed(wire, session)
    lost_at = wire.loop.time()
    wire.advance(200)
    assert [at - lost_at for at in session.times('cancelMktData')] == [60, 60, 120, 120, 180, 180]


def test_a_loss_recorded_before_a_reconnect_is_still_worked_on_after_it(tmp_path, monkeypatch):
    """The feed is not known to be back just because the socket is: the
    reconnect asks for the tickers again, and until one of them ticks the
    loop goes on asking, now on the new connection."""
    world = LinkWorld(tmp_path, monkeypatch)
    try:
        world.start()
        world.publish(AAPL)
        world.publish(BHP, delayed=True)
        _lose_the_feed(world, world.gateway.session)
        world.advance(10)
        world.drop()
        world.reconnected()
        fresh = world.gateway.session
        assert fresh.streams() == {AAPL.conId: 1, BHP.conId: 1}
        assert fresh.asked('cancelMktData') == []
        world.advance(61)
        assert len(fresh.asked('cancelMktData')) == 2, 'the dark streams were not asked for again'
        assert fresh.streams() == {AAPL.conId: 1, BHP.conId: 1}
        world.gateway.tick(AAPL.conId, bid=150.10, ask=150.14, last=150.12)
        world.advance(61)
        assert world.client._md_retry_action() == 'idle'
        assert len(fresh.asked('cancelMktData')) == 2
    finally:
        world.close()


# ------------------------------------------------------------------------- ticks flow: say so, stop

def test_once_a_tick_arrives_it_says_recovered_once_and_stops_asking(wire, caplog):
    client, session = _streaming(wire)
    _lose_the_feed(wire, session)
    wire.advance(61)                                            # one dark pass
    assert len(session.asked('cancelMktData')) == 2
    assert wire.gateway.tick(AAPL.conId, bid=150.10, ask=150.14, last=150.12) == 1
    wire.settle()

    caplog.clear()
    with caplog.at_level(logging.WARNING):
        wire.advance(60)
        said = [r.getMessage() for r in caplog.records if 'RECOVERED' in r.getMessage()]
        assert said == ['market data RECOVERED after competing-session loss (10197) — 2 subscriptions live again']
        assert client._md_lost_at is None and client._md_retry_action() == 'idle'
        wire.advance(300)                                       # five more minutes: nothing is said or sent
    assert [r.getMessage() for r in caplog.records if 'RECOVERED' in r.getMessage()] == said
    assert not [r for r in caplog.records if 'still dark' in r.getMessage()]
    assert len(session.asked('cancelMktData')) == 2 and len(_stream_requests(session)) == 4


def test_a_tick_that_arrived_before_the_loss_is_not_recovery(wire):
    """The trap: the feed was alive right up to the moment it was taken."""
    client, session = _streaming(wire)
    wire.gateway.tick(AAPL.conId, bid=150.10, ask=150.14, last=150.12)
    wire.advance(5)
    _lose_the_feed(wire, session)
    wire.advance(61)
    assert len(session.asked('cancelMktData')) == 2 and client._md_lost_at is not None


def test_a_second_loss_after_a_recovery_is_worked_on_again(wire):
    client, session = _streaming(wire)
    _lose_the_feed(wire, session)
    wire.advance(61)
    wire.gateway.tick(BHP.conId, bid=45.10, ask=45.30, last=45.20)
    wire.advance(60)
    assert client._md_retry_action() == 'idle'
    cancelled = len(session.asked('cancelMktData'))

    wire.advance(600)
    _lose_the_feed(wire, session)
    wire.advance(61)
    assert len(session.asked('cancelMktData')) == cancelled + 2


# ----------------------------------------------------------------------- what counts as a stream

def test_an_instrument_that_was_only_snapshotted_never_becomes_a_stream(wire):
    """IB allows about a hundred market-data lines. A recovery pass that
    re-requested every instrument ever quoted would turn each `mmr snapshot`
    and scan row into a permanent stream."""
    client, session = _streaming(wire)
    wire.gateway.quotes[NVDA.conId] = dict(bid=131.10, ask=131.14, last=131.12)
    ticker = wire.run(client.get_snapshot(NVDA))
    assert (ticker.bid, ticker.ask, ticker.last) == (131.10, 131.14, 131.12)
    wire.advance(30)
    _lose_the_feed(wire, session)

    wire.advance(181)                                           # three passes

    assert NVDA.conId not in _stream_requests(session)
    assert session.streams() == {AAPL.conId: 1, BHP.conId: 1}
    assert [d['conId'] for d in session.asked('mktData') if d['snapshot']] == [NVDA.conId]


def test_a_stream_made_through_the_publishers_door_is_asked_for_again(wire):
    """The first live trial (2026-07-27) re-requested zero subscriptions once
    a minute: it read a cache only one of the two doors fills."""
    client, session = _streaming(wire)
    _lose_the_feed(wire, session)
    wire.advance(61)
    assert _stream_requests(session)[2:] == [AAPL.conId, BHP.conId]


@pytest.mark.xfail(strict=True, reason=(
    'BUG-103: a stream request the library refuses is still written to the list the recovery loop '
    're-requests (it is recorded BEFORE reqMktData is called), so the next recovery pass opens a stream '
    'nobody has.'))
def test_a_stream_request_that_was_refused_is_not_asked_for_by_the_recovery_loop(wire):
    client = wire.wrapper()
    with pytest.raises(ConnectionError):
        client.subscribe_contract_direct(NVDA)                  # the socket is not up yet: refused, nothing sent
    wire.run(client.connect_async())
    client.subscribe_contract_direct(AAPL)
    session = wire.gateway.session
    _lose_the_feed(wire, session)
    wire.advance(61)
    assert _stream_requests(session) == [AAPL.conId, AAPL.conId]


def test_today_any_tick_ends_the_outage_even_a_snapshot_of_another_instrument(wire, caplog):
    """Pinned by name, not endorsed. Recovery is judged for the connection,
    not per stream: one tick of any kind after the loss - here the snapshot of
    an instrument that has no stream - is announced as RECOVERED and ends the
    re-requests, while the two streams have not ticked.

    The assessment asks for the opposite here ("'recovered' is not announced
    on a tick of another kind", X02 property 5). No defect is registered for
    it and no owner decision carries it, so it cannot be a strict expected
    failure yet: it is on the list for the owner in the package report, and
    becomes one when it has a number."""
    client, session = _streaming(wire)
    wire.gateway.quotes[NVDA.conId] = dict(bid=131.10, ask=131.14, last=131.12)
    _lose_the_feed(wire, session)
    wire.advance(10)
    wire.run(client.get_snapshot(NVDA))
    with caplog.at_level(logging.WARNING):
        wire.advance(120)
    assert [r.getMessage() for r in caplog.records if 'RECOVERED' in r.getMessage()]
    assert session.asked('cancelMktData') == [], 'the dark streams were asked for again after all'


# ----------------------------------------------------------------------- the loop's own lifetime

def test_the_loop_ends_when_the_wrapper_is_shut_down(wire):
    client, session = _streaming(wire)
    _lose_the_feed(wire, session)
    task = client._md_retry_task
    assert task is not None and not task.done()
    wire.run(client.shutdown())
    wire.advance(61)
    assert task.done(), 'the recovery loop outlived the wrapper'


def test_a_loss_reported_after_the_loop_has_ended_starts_it_again(wire):
    """However the loop ended - here it is cancelled - the next 10197 must
    find recovery running, not a finished task standing in its place."""
    client, session = _streaming(wire)
    _lose_the_feed(wire, session)
    client._md_retry_task.cancel()
    wire.settle()
    assert client._md_retry_task.done()

    _lose_the_feed(wire, session)

    assert not client._md_retry_task.done()
    wire.advance(61)
    assert len(session.asked('cancelMktData')) == 2


def test_one_10197_per_subscription_starts_one_loop(wire):
    client, session = _streaming(wire)
    _lose_the_feed(wire, session)
    task = client._md_retry_task
    _lose_the_feed(wire, session)
    assert client._md_retry_task is task
    wire.advance(61)
    assert len(session.asked('cancelMktData')) == 2             # one pass, not one per 10197


# ----------------------------------------------------------- through the trader, to the publisher

def test_streams_the_trader_publishes_are_recovered_and_their_ticks_go_out_once(tmp_path, monkeypatch, caplog):
    world = LinkWorld(tmp_path, monkeypatch)
    try:
        world.start()
        world.publish(AAPL)
        world.publish(BHP, delayed=True)
        session = world.gateway.session
        _lose_the_feed(world, session)
        world.advance(61)
        assert len(session.asked('cancelMktData')) == 2 and session.streams() == {AAPL.conId: 1, BHP.conId: 1}

        world.publisher.clear()
        world.gateway.tick(AAPL.conId, bid=150.10, ask=150.14, last=150.12)
        world.gateway.tick(BHP.conId, bid=45.10, ask=45.30, last=45.20)
        world.settle()
        assert len(world.publisher.tickers(AAPL.conId)) == 1 and len(world.publisher.tickers(BHP.conId)) == 1
        with caplog.at_level(logging.WARNING):
            world.advance(60)
        assert len([r for r in caplog.records if 'RECOVERED' in r.getMessage()]) == 1
    finally:
        world.close()
