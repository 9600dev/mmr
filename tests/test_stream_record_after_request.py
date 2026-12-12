"""A stream is on the 10197 recovery list once its request has been MADE.

``IBAIORx._streaming_contracts`` is what the recovery pass asks IB for again
when a competing session takes the market data (10197): one cancel and one
new request per entry, every minute, for as long as the feed stays dark. Two
doors write it - ``subscribe_contract_direct`` (the trader's ticker
publication) and ``subscribe_contract`` (the cached door) - and a third,
``get_shortable_shares``, writes it and takes it out again. Nothing clears it
at a reconnect: an entry is a stream requested on this connection or on an
earlier one.

Until 2026-12-13 the entry was written BEFORE ``reqMktData`` was called
(BUG-103). A request the library refuses - ib_async's own ``ConnectionError:
Not connected`` on a closed socket - made no stream and stayed on the list for
good, so the next recovery pass opened a stream nobody had made.

What must hold. Each line has a wrong implementation that it stops, found by
making the change and running this file:

* a request that did not return leaves no entry (the record written first);
* a request that DID return always leaves one, written straight after it - a
  stream missing from the list is a stream the recovery pass leaves dark (the
  record never written; written at the end of the function; written only when
  a new request went out on the wire);
* an unqualified contract is refused before anything is requested, as it
  always was (its key taken after the request);
* a one-time snapshot - the request an ORDER makes for its price - is no
  stream: no entry, and no key is taken for it, so the quote request for a
  contract that has no conId yet still reaches IB (the key taken for every
  request).

The system under test is the real ``IBAIORx`` over real ib_async and the
in-memory gateway of ``tests/reconnect_harness.py``; what is asserted is the
list itself and what the gateway received.
"""
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from ib_async import Contract

from reconnect_harness import LinkWorld, Wire, stock

AAPL = stock(265598, 'AAPL')
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')
NVDA = stock(4815747, 'NVDA')
WDS = stock(563256563, 'WDS', exchange='ASX', currency='AUD')
WDS_NEW_YORK = stock(571234567, 'WDS', exchange='NYSE', currency='USD')     # the same ticker, another instrument
# What a client can ask for that has no hash: a contract with no conId.
UNQUALIFIED = Contract(secType='STK', symbol='XYZ', exchange='SMART', currency='USD')
COMPETING = 'No market data during competing live session'
DOORS = ["the publisher's door", 'the cached door']
HOW = [pytest.param(False, id='live'), pytest.param(True, id='delayed')]


@pytest.fixture
def wire(monkeypatch):
    wire = Wire(monkeypatch)
    yield wire
    wire.close()


def _ask(client, contract, door, delayed=False, snapshot=False):
    if door == "the publisher's door":
        return client.subscribe_contract_direct(contract, one_time_snapshot=snapshot, delayed=delayed)
    return client.subscribe_contract(contract, one_time_snapshot=snapshot, delayed=delayed)


def _connected(wire):
    client = wire.wrapper()
    wire.run(client.connect_async())
    return client, wire.gateway.session


def _recorded(client):
    """The conIds on the recovery list (the list is keyed by the contract's hash)."""
    assert all(key == hash(contract) for key, contract in client._streaming_contracts.items())
    return sorted(contract.conId for contract in client._streaming_contracts.values())


def _stream_requests(session):
    return [detail['conId'] for detail in session.asked('mktData') if not detail['snapshot']]


def _lose_the_feed(wire, session) -> None:
    """IB sends one 10197 per subscription."""
    for req_id in list(session.market_data):
        wire.gateway.error(10197, COMPETING, req_id=req_id)
    wire.settle()


# ------------------------------------------------------------- a request that did not return

@pytest.mark.parametrize('delayed', HOW)
@pytest.mark.parametrize('door', DOORS)
def test_a_stream_request_made_before_the_first_connection_is_not_recorded(wire, door, delayed):
    client = wire.wrapper()                                     # the socket is not up yet
    with pytest.raises(ConnectionError):
        _ask(client, NVDA, door, delayed)
    assert _recorded(client) == []


@pytest.mark.parametrize('delayed', HOW)
@pytest.mark.parametrize('door', DOORS)
def test_a_stream_request_refused_by_a_dropped_socket_is_not_recorded_and_the_earlier_one_stays(wire, door, delayed):
    client, session = _connected(wire)
    _ask(client, AAPL, door)
    wire.gateway.down = True
    wire.drop()
    wire.settle()
    with pytest.raises(ConnectionError):
        _ask(client, NVDA, door, delayed)
    assert _recorded(client) == [AAPL.conId], 'only the stream that was made is on the recovery list'
    assert _stream_requests(session) == [AAPL.conId]


def test_a_stream_request_refused_through_the_cached_door_is_not_asked_for_by_the_recovery_loop(wire):
    """The twin of test_md_recovery_loop's pin, which goes through the
    publisher's door: what the wrong record costs is a request for a stream
    nobody has, once a minute, for as long as a feed stays dark."""
    client = wire.wrapper()
    with pytest.raises(ConnectionError):
        client.subscribe_contract(NVDA)                         # refused, nothing sent
    wire.run(client.connect_async())
    client.subscribe_contract(AAPL)
    session = wire.gateway.session
    _lose_the_feed(wire, session)
    wire.advance(121)                                           # two passes
    assert _stream_requests(session) == [AAPL.conId] * 3
    assert session.streams() == {AAPL.conId: 1}


def test_a_shortable_shares_request_on_a_closed_socket_leaves_the_list_as_it_found_it(wire):
    """The third door takes its own entry out when it ends. Refused before it
    wrote one, it has nothing to take out - and what another door recorded is
    not its to remove."""
    client, _session = _connected(wire)
    client.subscribe_contract_direct(AAPL)
    wire.gateway.down = True
    wire.drop()
    wire.settle()
    with pytest.raises(ConnectionError):
        wire.run(client.get_shortable_shares(BHP))
    assert _recorded(client) == [AAPL.conId]


# --------------------------------------------------------------- a request that did return

@pytest.mark.parametrize('delayed', HOW)
@pytest.mark.parametrize('door', DOORS)
def test_a_stream_request_that_returned_is_recorded_as_the_instrument_it_was_made_for(wire, door, delayed):
    client, session = _connected(wire)
    _ask(client, BHP, door, delayed)
    _ask(client, WDS, door, delayed)
    _ask(client, WDS_NEW_YORK, door, delayed)                   # a second listing of a ticker is an entry of its own
    assert session.streams() == {BHP.conId: 1, WDS.conId: 1, WDS_NEW_YORK.conId: 1}
    assert _recorded(client) == sorted([BHP.conId, WDS.conId, WDS_NEW_YORK.conId])
    assert client._streaming_contracts[hash(WDS)] is WDS and client._streaming_contracts[hash(WDS_NEW_YORK)] is WDS_NEW_YORK


@pytest.mark.parametrize('door', DOORS)
def test_a_request_answered_with_a_stream_that_was_already_there_is_recorded_too(wire, door):
    """ib_async answers a request for an instrument that has a live stream
    with that stream's Ticker and sends nothing. The stream exists, so the
    recovery pass has to know it - whoever made it. (Wrong implementation this
    stops: the record written only when a new request went out.)"""
    client, session = _connected(wire)
    client.ib.reqMktData(BHP)                                   # a stream made behind the wrapper's back
    assert _recorded(client) == [] and session.streams() == {BHP.conId: 1}
    _ask(client, BHP, door)
    assert len(session.asked('mktData')) == 1, 'a second line was asked for'
    assert _recorded(client) == [BHP.conId]


@pytest.mark.parametrize('door', DOORS)
def test_a_stream_that_was_made_is_recorded_even_when_the_call_that_made_it_then_fails(wire, door):
    """A delayed request is bracketed: 'delayed data allowed' (market-data
    type 3), the request, 'live again' (1). When the last step fails the
    caller gets the error - and the stream is at IB all the same. Missing from
    the list it would stay dark through every recovery pass. (Wrong
    implementation this stops: the record written at the end of the function
    instead of straight after the request.)"""
    client, session = _connected(wire)
    switch = client.ib.reqMarketDataType

    def live_again_fails(kind):
        if kind == 1:
            raise ConnectionError('Not connected')
        switch(kind)

    client.ib.reqMarketDataType = live_again_fails
    with pytest.raises(ConnectionError):
        _ask(client, BHP, door, delayed=True)
    assert session.streams() == {BHP.conId: 1}, 'the fixture: the stream request reached IB'
    assert _recorded(client) == [BHP.conId]


def test_an_instrument_refused_while_the_socket_was_down_is_recovered_with_the_rest_once_it_streams(
        tmp_path, monkeypatch):
    """Through the trader, the whole way round. A publish request the closed
    socket refuses is remembered by the trader; the reconnect asks for it
    again, and from that request on it is on the recovery list - so a feed
    lost afterwards is asked for again for EVERY published instrument. No
    recovery pass loses a stream because its first request was refused."""
    world = LinkWorld(tmp_path, monkeypatch)
    try:
        world.start()
        world.publish(AAPL)
        world.gateway.down = True
        world.drop()
        world.settle()
        with pytest.raises(ConnectionError):
            world.publish(NVDA)
        with pytest.raises(ConnectionError):
            world.publish(BHP, delayed=True)
        assert _recorded(world.client) == [AAPL.conId], 'a request that was refused is on the recovery list'
        world.gateway.down = False
        world.reconnected()
        fresh = world.gateway.session
        every = {AAPL.conId: 1, NVDA.conId: 1, BHP.conId: 1}
        assert fresh.streams() == every
        assert _recorded(world.client) == sorted(every)

        _lose_the_feed(world, fresh)
        world.advance(61)
        assert len(fresh.asked('cancelMktData')) == 3
        assert _stream_requests(fresh) == [AAPL.conId, NVDA.conId, BHP.conId] * 2
        assert fresh.streams() == every
    finally:
        world.close()


# ------------------------------------------------------- refused before anything is requested

@pytest.mark.parametrize('door', DOORS + ['the shortable-shares door'])
def test_a_stream_for_a_contract_with_no_conid_is_refused_before_the_library_is_asked(wire, door):
    """As it always was: the contract has no hash, and the key is taken
    before the request. No market-data request reaches IB and ib_async is not
    asked for one either - it would refuse too, after handing out a request
    id. (Wrong implementation this stops: the key taken after the request.
    The cached door refuses even earlier, at its own cache; the third door is
    the other way into the function behind it.)"""
    client, session = _connected(wire)
    next_request_id = client.ib.client._reqIdSeq
    with pytest.raises(ValueError, match="can't be hashed"):
        if door == 'the shortable-shares door':
            wire.run(client.get_shortable_shares(UNQUALIFIED))
        else:
            _ask(client, UNQUALIFIED, door)
    assert session.asked('mktData') == []
    assert client.ib.client._reqIdSeq == next_request_id, 'the library was asked for a stream'
    assert _recorded(client) == []


# ------------------------------------------------------------------- a snapshot is no stream

@pytest.mark.parametrize('door', DOORS)
def test_a_one_time_snapshot_is_never_recorded(wire, door):
    client, session = _connected(wire)
    _ask(client, NVDA, door, snapshot=True)
    assert [(detail['conId'], detail['snapshot']) for detail in session.asked('mktData')] == [(NVDA.conId, True)]
    assert _recorded(client) == []


def test_the_quote_request_for_a_contract_that_has_no_conid_yet_still_reaches_ib(wire):
    """The request an order makes for its price is a one-time snapshot, and a
    snapshot is the one request ib_async takes for an unqualified contract.
    No key is taken for it: a lookup must never be what fails a quote request.
    (Wrong implementation this stops: the key taken for every request, which
    answers this one with "can't be hashed".)"""
    client, session = _connected(wire)
    wire.gateway.quotes[0] = dict(bid=24.61, ask=24.63, last=24.62)

    ticker = wire.run(client.get_snapshot(UNQUALIFIED))

    assert (ticker.bid, ticker.ask, ticker.last) == (24.61, 24.63, 24.62)
    assert [(detail['conId'], detail['snapshot']) for detail in session.asked('mktData')] == [(0, True)]
    assert _recorded(client) == []
    # ... and through the publisher's door as well
    client.subscribe_contract_direct(UNQUALIFIED, one_time_snapshot=True)
    assert [detail['snapshot'] for detail in session.asked('mktData')] == [True, True]
    assert _recorded(client) == []


# ---------------------------------------------------------------------------- for any sequence

ALPHABET = [AAPL, BHP, NVDA, WDS, WDS_NEW_YORK, UNQUALIFIED]
ASK = st.tuples(st.just('ask'), st.integers(min_value=0, max_value=len(ALPHABET) - 1), st.sampled_from(DOORS),
                st.booleans(), st.booleans())
LINK = st.sampled_from([('drop',), ('come back',)])
STEPS = st.lists(st.one_of(ASK, ASK, ASK, LINK), min_size=1, max_size=14)


@settings(max_examples=60, deadline=None)
@given(steps=STEPS)
def test_for_any_requests_the_list_holds_exactly_the_streams_whose_request_returned(steps):
    """The rule the examples are instances of. Whatever is asked for -
    through either door, live or delayed, as a stream or as a one-time
    snapshot, for an instrument or for a contract with no conId, while the
    socket is up or down, before and after any number of reconnects - the
    recovery list holds an instrument exactly when a STREAM request for it has
    returned, on this connection or an earlier one. Never more (a request that
    was refused), never fewer (a stream the recovery pass would leave dark)."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        wire = Wire(monkeypatch)
        try:
            client, _session = _connected(wire)
            up, returned, cached = True, set(), set()
            for step in steps:
                if step[0] == 'drop':
                    wire.gateway.down = True
                    wire.drop()
                    wire.settle()
                    up = False
                elif step[0] == 'come back':
                    wire.gateway.down = False
                    if not up:
                        wire.run(client.connect_async())
                    up = True
                else:
                    _kind, index, door, delayed, snapshot = step
                    contract = ALPHABET[index]
                    streams_before = _stream_requests(wire.gateway.session)
                    try:
                        _ask(client, contract, door, delayed, snapshot)
                    except (ConnectionError, ValueError):
                        made = False
                    else:
                        # the cached door answers a repeat from its cache: no request, no record
                        made = not (door == 'the cached door' and contract.conId in cached)
                        if door == 'the cached door':
                            cached.add(contract.conId)
                    if made and not snapshot:
                        returned.add(contract.conId)
                    if not up:
                        assert not made, 'a request returned while the socket was down'
                    if not up or snapshot:
                        assert _stream_requests(wire.gateway.session) == streams_before
                assert _recorded(client) == sorted(returned), (
                    f'after {step}: streams whose request returned {sorted(returned)}; on the recovery list '
                    f'{_recorded(client)}')
            assert wire.errors == []
        finally:
            wire.close()
