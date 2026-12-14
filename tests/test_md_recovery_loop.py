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
from hypothesis import given, settings
from hypothesis import strategies as st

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


RECOVERED = 'market data RECOVERED after competing-session loss (10197) - '


def _recovered(caplog):
    return [r.getMessage() for r in caplog.records if 'RECOVERED' in r.getMessage()]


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
        said = _recovered(caplog)
        assert said == [RECOVERED + '1 of 2 streams have ticked since the loss; not yet: BHP (conId 4036818)']
        assert client._md_lost_at is None and client._md_retry_action() == 'idle'
        wire.advance(300)                                       # five more minutes: nothing is said or sent
    assert _recovered(caplog) == said
    assert not [r for r in caplog.records if 'still dark' in r.getMessage()]
    assert len(session.asked('cancelMktData')) == 2 and len(_stream_requests(session)) == 4


# --------------------------------------------------- what the RECOVERED line says of each stream
#
# BUG-297. The line used to end "N subscriptions live again", where N was the
# number of streams registered with the IB library: nothing had looked at
# whether any of them had ticked, and a stream that was still dark was counted
# as live in the one line the operator's guide says to wait for. It now says
# how many of the streams have ticked since the loss and names the others.
# (When the loop may stop asking is not decided here: it still stops at the
# first tick of anything, and asks for nothing again.)

def test_the_recovered_line_names_the_stream_that_has_not_ticked_since_the_loss(wire, caplog):
    client, session = _streaming(wire)
    _lose_the_feed(wire, session)
    wire.advance(10)
    assert wire.gateway.tick(AAPL.conId, bid=150.10, ask=150.14, last=150.12) == 1
    wire.settle()
    with caplog.at_level(logging.WARNING):
        wire.advance(60)
    assert _recovered(caplog) == [
        RECOVERED + '1 of 2 streams have ticked since the loss; not yet: BHP (conId 4036818)']
    assert [r.levelno for r in caplog.records if 'RECOVERED' in r.getMessage()] == [logging.WARNING]
    assert session.asked('cancelMktData') == [], 'the line is a report: nothing is asked for again because of it'


def test_when_every_stream_has_ticked_the_recovered_line_names_none(wire, caplog):
    client, session = _streaming(wire)
    _lose_the_feed(wire, session)
    wire.advance(10)
    wire.gateway.tick(AAPL.conId, bid=150.10, ask=150.14, last=150.12)
    wire.advance(5)
    wire.gateway.tick(BHP.conId, bid=45.10, ask=45.30, last=45.20)
    wire.settle()
    with caplog.at_level(logging.WARNING):
        wire.advance(60)
    assert _recovered(caplog) == [RECOVERED + '2 of 2 streams have ticked since the loss']


def test_a_quote_of_an_instrument_that_has_no_stream_is_not_counted_as_a_stream_that_ticked(wire, caplog):
    """The outage is ended by the snapshot of a third instrument (the rule of
    today, pinned below). The line must not let that read as one of the two
    streams having come back: neither has."""
    client, session = _streaming(wire)
    wire.gateway.quotes[NVDA.conId] = dict(bid=131.10, ask=131.14, last=131.12)
    _lose_the_feed(wire, session)
    wire.advance(10)
    wire.run(client.get_snapshot(NVDA))
    with caplog.at_level(logging.WARNING):
        wire.advance(60)
    assert _recovered(caplog) == [
        RECOVERED + '0 of 2 streams have ticked since the loss; not yet: AAPL (conId 265598), BHP (conId 4036818)']


def test_a_stream_whose_last_tick_was_before_the_last_10197_has_not_ticked_since_the_loss(wire, caplog):
    """IB cuts the streams one after another. BHP ticks after AAPL's 10197 -
    a loss is on record by then - and is cut a moment later: that tick is not
    "since the loss", which is as late as its last 10197."""
    client, session = _streaming(wire)
    first_cut, cut_last = list(session.market_data)             # AAPL's request, then BHP's
    wire.gateway.error(10197, COMPETING, req_id=first_cut)
    wire.advance(0.01)
    assert wire.gateway.tick(BHP.conId, bid=45.10, ask=45.30, last=45.20) == 1
    wire.advance(0.01)
    wire.gateway.error(10197, COMPETING, req_id=cut_last)
    wire.advance(10)
    assert wire.gateway.tick(AAPL.conId, bid=150.10, ask=150.14, last=150.12) == 1
    wire.settle()
    with caplog.at_level(logging.WARNING):
        wire.advance(60)
    assert _recovered(caplog) == [
        RECOVERED + '1 of 2 streams have ticked since the loss; not yet: BHP (conId 4036818)']


def test_which_instrument_ticked_is_kept_only_while_a_loss_is_on_record(wire, caplog):
    """The note is on the path of every tick. With no outage it writes one
    timestamp and keeps nothing per instrument; what an outage made it keep
    is dropped when the outage is closed."""
    client, session = _streaming(wire)
    wire.gateway.tick(AAPL.conId, bid=150.10, ask=150.14, last=150.12)
    wire.gateway.tick(BHP.conId, bid=45.10, ask=45.30, last=45.20)
    wire.settle()
    assert client._md_ticked_at == {} and client._md_last_tick_at > 0

    wire.advance(5)
    _lose_the_feed(wire, session)
    wire.advance(10)
    wire.gateway.tick(BHP.conId, bid=45.12, ask=45.32, last=45.22)
    wire.settle()
    assert list(client._md_ticked_at) == [hash(BHP)]
    with caplog.at_level(logging.WARNING):
        wire.advance(60)
    assert len(_recovered(caplog)) == 1 and client._md_retry_action() == 'idle'
    assert client._md_ticked_at == {}

    wire.gateway.tick(AAPL.conId, bid=150.20, ask=150.24, last=150.22)
    wire.settle()
    assert client._md_ticked_at == {}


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


# ----------------------------------------------------------------------- for as long as it stays dark
#
# The longest dark stretch above is five minutes. A loop that asked ten times
# and then stopped - the feed never asked for again, with "retry every 60s
# until ticks flow" as its last word - passed all of it. A competing session
# is a phone left logged in: it lasts until someone notices.

A_DAY = 24 * 60 * 60


def _a_competing_session_stays_logged_in(wire, session) -> None:
    """While the other session is open IB answers EVERY stream request with
    10197 - the first burst, and each re-request after it (2026-11-06: about
    thirty lines in 30 ms, "and again on every resubscribe pass")."""
    seen = 0

    def refuse_market_data() -> None:
        nonlocal seen
        new, seen = session.requests[seen:], len(session.requests)
        for name, detail in new:
            if name == 'mktData' and not detail['snapshot']:
                wire.gateway.error(10197, COMPETING, req_id=detail['reqId'], session=session)

    wire.gateway.observers.append(refuse_market_data)
    refuse_market_data()
    wire.settle()


@pytest.mark.parametrize('ib_says_10197_again_each_time', [
    pytest.param(True, id='IB answers every re-request with 10197'),
    pytest.param(False, id='IB says nothing after the first burst'),
])
def test_a_feed_that_stays_dark_for_a_day_is_asked_for_again_every_minute_of_that_day(
        wire, caplog, ib_says_10197_again_each_time):
    client, session = _streaming(wire)
    told = []
    client.error_subject.subscribe(on_next=lambda error: told.append(error.errorCode))
    lost_at = wire.loop.time()
    if ib_says_10197_again_each_time:
        _a_competing_session_stays_logged_in(wire, session)
    else:
        _lose_the_feed(wire, session)
    loop_task = client._md_retry_task

    with wire.quietly():
        wire.advance(60 * 60 + 1)                               # looked at once after the first hour, so that a
        assert len(session.asked('cancelMktData')) == 2 * 60    # loop that has turned into a storm fails here
        wire.advance(A_DAY - 60 * 60)

    passes = A_DAY // 60
    cancelled = [at - lost_at for at in session.times('cancelMktData')]
    assert len(cancelled) == 2 * passes, (
        f'the streams were asked for again {len(cancelled) // 2} times in a day; '
        f'the last time was {(A_DAY - cancelled[-1]) / 60:.0f} minutes before the end of it')
    assert cancelled == [60 * minute for minute in range(1, passes + 1) for _stream in (AAPL, BHP)]
    assert _stream_requests(session) == [AAPL.conId, BHP.conId] * (1 + passes)
    assert told == [10197] * (2 * (1 + passes) if ib_says_10197_again_each_time else 2)
    # at the end of the day it is where it was after the first minute: one line each, dark, and asking
    assert session.streams() == {AAPL.conId: 1, BHP.conId: 1}
    assert client._md_retry_action() == 'resubscribe'
    assert client._md_retry_task is loop_task and not loop_task.done(), 'the loop of the first minute is not running'
    assert wire.errors == []

    # ... and the day's first tick ends it, as the first minute's would have
    assert wire.gateway.tick(BHP.conId, bid=45.10, ask=45.30, last=45.20) == 1
    with caplog.at_level(logging.WARNING):
        wire.advance(60)
        wire.advance(600)
    assert len([r for r in caplog.records if 'RECOVERED' in r.getMessage()]) == 1
    assert client._md_retry_action() == 'idle' and len(session.asked('cancelMktData')) == 2 * passes


def test_a_tick_that_arrives_between_the_10197s_of_one_burst_is_not_recovery(wire):
    """IB cuts the streams one after another, milliseconds apart, and one that
    has not been cut yet can still tick. The loss is as late as its LAST
    10197: measured from the first, that tick reads as "ticks flowed after
    the loss", RECOVERED is said, and nothing is asked for again - with every
    stream dark."""
    client, session = _streaming(wire)
    first_cut, cut_last = list(session.market_data)             # AAPL's request, then BHP's
    wire.gateway.error(10197, COMPETING, req_id=first_cut)
    wire.advance(0.01)
    assert wire.gateway.tick(BHP.conId, bid=45.10, ask=45.30, last=45.20) == 1
    wire.advance(0.01)
    wire.gateway.error(10197, COMPETING, req_id=cut_last)
    wire.advance(61)
    assert client._md_retry_action() == 'resubscribe', 'a tick from before the last 10197 was taken for recovery'
    assert len(session.asked('cancelMktData')) == 2
    assert session.streams() == {AAPL.conId: 1, BHP.conId: 1}


# ------------------------------------------------------------------ two listings of one ticker
#
# Every stream above has a ticker of its own. What a pass asks for again is
# read from a record of the streams that were requested; if that record - or
# the pass over it - knows an instrument by its TICKER, then of two listings
# that share one only the listing asked for last is asked for again. The other
# stays dark for as long as the outage lasts, and is counted among the
# "re-requested" subscriptions in the log line all the while.
#
# Woodside is WDS in Sydney (AUD) and WDS in New York (USD). The second pair
# is made up to be the hard case: TWN / SMART / EUR twice, differing in
# nothing but the conId - which is the only thing that tells two instruments
# apart.

WDS = stock(563256563, 'WDS', exchange='ASX', currency='AUD')
WDS_NEW_YORK = stock(571234567, 'WDS', exchange='NYSE', currency='USD')
TWIN_A = stock(12_442_771, 'TWN', exchange='SMART', currency='EUR')
TWIN_B = stock(29_612_193, 'TWN', exchange='SMART', currency='EUR')
DOORS = ["the publisher's door", 'the cached door']


def _ask(client, contract, door, delayed=False) -> None:
    if door == "the publisher's door":
        client.subscribe_contract_direct(contract, delayed=delayed)     # Trader.publish_contract's path
    else:
        client.subscribe_contract(contract, delayed=delayed)


@pytest.mark.parametrize('door', DOORS)
def test_a_dark_pass_asks_again_for_both_listings_of_one_ticker(wire, door):
    client = wire.wrapper()
    wire.run(client.connect_async())
    streams = [WDS, AAPL, WDS_NEW_YORK, TWIN_A, TWIN_B]
    for contract in streams:
        _ask(client, contract, door)
    wire.settle()
    session = wire.gateway.session
    first = [detail['reqId'] for detail in session.asked('mktData')]
    assert _stream_requests(session) == [contract.conId for contract in streams]
    _lose_the_feed(wire, session)

    wire.advance(61)

    # each of the five dark requests is cancelled, and each instrument asked for again
    assert session.asked('cancelMktData') == first, 'a dark stream was left as it was: not cancelled, not asked for again'
    assert _stream_requests(session) == [contract.conId for contract in streams] * 2
    assert session.streams() == {contract.conId: 1 for contract in streams}
    # ... and so on each minute, both listings of each ticker
    wire.advance(120)
    assert _stream_requests(session) == [contract.conId for contract in streams] * 4
    assert session.streams() == {contract.conId: 1 for contract in streams}
    assert client._md_retry_action() == 'resubscribe'


def test_through_the_trader_both_listings_of_a_ticker_come_back_from_a_reconnect_and_from_a_dark_pass(
        tmp_path, monkeypatch, caplog):
    """The whole path a strategy's feed takes, with two listings of one ticker
    on it: asked for through the trader, asked for again by the reconnect,
    lost, asked for again by the recovery pass on the new connection - and
    the tick that ends the outage is published once, as the listing it is
    for. (With the publications remembered by ticker AND the streams recorded
    by ticker, the Sydney listing was dark after the reconnect, the pass asked
    for three of five, and every flag was green.)

    The account HOLDS both listings of Woodside as well, long in Sydney and
    short in New York: each holding has its own PnL feed on the new
    connection, as each has its own ticks."""
    world = LinkWorld(tmp_path, monkeypatch)
    try:
        world.hold(WDS, 1200.0, 24.1)
        world.hold(WDS_NEW_YORK, -75.0, 16.9)
        world.start()
        published = [NVDA, WDS, WDS_NEW_YORK, TWIN_A, TWIN_B]
        for contract in published:
            world.publish(contract, delayed=contract is TWIN_A)
        every = {contract.conId: 1 for contract in published}
        world.drop()
        world.reconnected()
        fresh = world.gateway.session
        assert fresh.streams() == every, 'a listing was not asked for again by the reconnect'
        assert sorted(fresh.asked('pnlSingle')) == [WDS.conId, WDS_NEW_YORK.conId]
        assert sorted((p.contract.conId, float(p.position)) for p in world.trader.get_positions()) == [
            (WDS.conId, 1200.0), (WDS_NEW_YORK.conId, -75.0)]

        _lose_the_feed(world, fresh)
        world.advance(61)
        assert len(fresh.asked('cancelMktData')) == 5, 'a dark listing was not asked for again by the recovery pass'
        assert _stream_requests(fresh) == [contract.conId for contract in published] * 2
        assert fresh.streams() == every

        world.publisher.clear()
        assert world.gateway.tick(WDS.conId, bid=24.61, ask=24.63, last=24.62) == 1
        world.settle()
        assert [(t.contract.conId, t.bid, t.ask, t.last) for t in world.publisher.tickers()] == [
            (WDS.conId, 24.61, 24.63, 24.62)]
        with caplog.at_level(logging.WARNING):
            world.advance(60)
        # ... and of the two listings of WDS it is the one in New York that has not ticked
        assert _recovered(caplog) == [
            RECOVERED + '1 of 5 streams have ticked since the loss; not yet: NVDA (conId 4815747), '
            'WDS (conId 571234567), TWN (conId 12442771), TWN (conId 29612193)']
        assert len(fresh.asked('cancelMktData')) == 5
    finally:
        world.close()


ALPHABET = [AAPL, BHP, NVDA, WDS, WDS_NEW_YORK, TWIN_A, TWIN_B]


@settings(max_examples=40, deadline=None)
@given(asks=st.lists(st.tuples(st.integers(min_value=0, max_value=len(ALPHABET) - 1), st.sampled_from(DOORS),
                               st.booleans()), min_size=1, max_size=10),
       minutes=st.integers(min_value=1, max_value=3))
def test_for_any_streams_asked_for_each_dark_pass_asks_again_for_every_instrument_once(asks, minutes):
    """The rule the examples are instances of. Whatever was asked for -
    through either door, live or delayed, some of it more than once, some of
    it another listing of a ticker already streaming - the INSTRUMENTS that
    are streaming are the distinct conIds, in the order they were first asked
    for; and each minute the feed stays dark every one of them is cancelled
    and asked for again once. Never fewer (a listing left dark), never more
    (a second line for an instrument)."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        wire = Wire(monkeypatch)
        try:
            client = wire.wrapper()
            wire.run(client.connect_async())
            for index, door, delayed in asks:
                _ask(client, ALPHABET[index], door, delayed)
            wire.settle()
            session = wire.gateway.session
            instruments = list(dict.fromkeys(ALPHABET[index].conId for index, _door, _delayed in asks))
            assert _stream_requests(session) == instruments
            _lose_the_feed(wire, session)

            wire.advance(60 * minutes + 1)

            assert _stream_requests(session) == instruments * (1 + minutes)
            assert len(session.asked('cancelMktData')) == len(instruments) * minutes
            assert session.streams() == {con_id: 1 for con_id in instruments}
            assert wire.errors == []
        finally:
            wire.close()


def test_a_stream_asked_for_as_delayed_is_requested_with_delayed_data_allowed(tmp_path, monkeypatch):
    """What "asked for as delayed" is on the wire, where the next test reads
    it: the request goes out between 'delayed data allowed' (market-data type
    3) and 'live' (1), so 3 is the type in force for it - and the connection
    is left on 1."""
    world = LinkWorld(tmp_path, monkeypatch)
    try:
        world.start()
        world.publish(BHP, delayed=True)
        session = world.gateway.session
        assert session.stream_requests() == [(BHP.conId, 3)]
        assert session.asked('marketDataType')[-1] == 1
    finally:
        world.close()


@pytest.mark.xfail(strict=True, reason=(
    'NEW-WP-22-1: the 10197 recovery pass asks again for every recorded stream with a bare reqMktData under '
    'whatever market-data type the connection was left in, so a stream that was asked for as DELAYED (type 3) '
    'is asked for again live-only (type 1, where every delayed request leaves the connection) - which a '
    'reconnect, remembering how each stream was asked for, never does.'))
def test_a_dark_pass_asks_for_a_delayed_stream_again_with_delayed_data_allowed(tmp_path, monkeypatch):
    """A reconnect asks for each instrument the way it was asked for (the
    publication machine's DELAYED FOR LIVE). The recovery pass is the other
    place the trader asks again, and it has only the contract to go by. (What
    IBKR serves for a live-only request where the account has no live
    subscription is not measured here; a client asks for delayed data when it
    has none.)"""
    world = LinkWorld(tmp_path, monkeypatch)
    try:
        world.start()
        world.publish(BHP, delayed=True)
        session = world.gateway.session
        _lose_the_feed(world, session)
        world.advance(61)
        (_first, asked_as), (again, asked_again_as) = session.stream_requests()
        assert (again, asked_again_as) == (BHP.conId, asked_as), (
            f'asked for under market-data type {asked_as}, asked for again under {asked_again_as}')
    finally:
        world.close()
