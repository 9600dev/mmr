"""A recovery pass asks for a DELAYED stream again the way it was made (BUG-149).

IBKR's market-data type is a switch of the CONNECTION: 1 asks for live data
only, 3 accepts 15 to 20 minute delayed data where the account has no live
subscription. A stream asked for as delayed goes out inside a bracket - type
3, the request, type 1 - so every delayed request leaves the connection
live-only. The 10197 recovery pass (``IBAIORx._resubscribe_market_data``) had
only the contract to go by and re-requested every recorded stream with a bare
request: a delayed stream came back live-only, which on a venue with no live
subscription is no data - and which a reconnect, remembering how each stream
was asked for, never does. (Fix unit D62; the log's unnumbered row beside
owner decision 33.)

What must hold:

* a stream that was MADE as delayed is asked for again inside the delayed
  bracket, stated after the cancel and immediately before the request, and
  the connection is left in type 1;
* how a stream was made is how the request that really went out was made:
  ib_async answers a request for an instrument that already has a stream with
  that stream and sends nothing, so asking again another way changes nothing
  (a strategy's live stream does not become delayed-allowed because somebody
  asked for its shortable shares as delayed);
* a stream that is closed again leaves no record of how it was made;
* a stream that was made live, or that the pass has no record of, is
  requested as it always was (which type THAT goes out under is BUG-92, and
  is not changed here).

The real ``IBAIORx`` and real ib_async over the in-memory gateway of
``tests/reconnect_harness.py``; the Trader-level test runs the real recovery
loop on its real interval (the clock is virtual).
"""
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from reconnect_harness import LinkWorld, Wire, stock

AAPL = stock(265598, 'AAPL')
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')
NVDA = stock(4815747, 'NVDA')
WDS = stock(563256563, 'WDS', exchange='ASX', currency='AUD')
POOL = [AAPL, BHP, NVDA, WDS]
COMPETING = 'No market data during competing live session'
DOORS = ["the publisher's door", 'the cached door']
LIVE, DELAYED = 1, 3


@pytest.fixture
def wire(monkeypatch):
    wire = Wire(monkeypatch)
    yield wire
    wire.close()


def _connected(wire):
    client = wire.wrapper()
    wire.run(client.connect_async())
    return client, wire.gateway.session


def _ask(client, contract, door, delayed=False):
    if door == "the publisher's door":
        return client.subscribe_contract_direct(contract, delayed=delayed)     # Trader.publish_contract's path
    return client.subscribe_contract(contract, delayed=delayed)


def _lose_the_feed(wire, session) -> None:
    """IB sends one 10197 per subscription."""
    for req_id in list(session.market_data):
        wire.gateway.error(10197, COMPETING, req_id=req_id)
    wire.settle()


def written(session, since: int = 0) -> list:
    """What the client wrote about market data on this connection, in order:
    ``('type', n)``, ``('stream', conId)``, ``('snapshot', conId)``, ``('cancel',)``."""
    out = []
    for name, detail in session.requests[since:]:
        if name == 'marketDataType':
            out.append(('type', detail))
        elif name == 'mktData':
            out.append(('snapshot' if detail['snapshot'] else 'stream', detail['conId']))
        elif name == 'cancelMktData':
            out.append(('cancel',))
    return out


def _delayed_on_record(client) -> list:
    """The conIds of the recorded streams that were made as delayed."""
    assert client._streaming_delayed <= set(client._streaming_contracts), 'a record of a stream that is not listed'
    return sorted(contract.conId for key, contract in client._streaming_contracts.items()
                  if key in client._streaming_delayed)


# --------------------------------------------------------------------------- the pass
@pytest.mark.parametrize('door', DOORS)
def test_a_dark_pass_asks_for_a_delayed_stream_inside_its_bracket_after_the_cancel(wire, door):
    """A cancel is not a request: the type belongs immediately before the
    request it governs, and the bracket is closed after it."""
    client, session = _connected(wire)
    _ask(client, BHP, door, delayed=True)
    wire.settle()
    mark = len(session.requests)
    assert client._resubscribe_market_data() == 1
    wire.settle()
    assert written(session, mark) == [('cancel',), ('type', DELAYED), ('stream', BHP.conId), ('type', LIVE)]


def test_a_stream_that_was_made_live_is_requested_by_the_pass_as_it_always_was(wire):
    """No type of its own (BUG-92, not changed here): after the delayed
    stream's bracket has closed, that is the live type."""
    client, session = _connected(wire)
    client.subscribe_contract_direct(BHP, delayed=True)
    client.subscribe_contract_direct(AAPL)
    wire.settle()
    mark = len(session.requests)
    assert client._resubscribe_market_data() == 2
    wire.settle()
    assert written(session, mark) == [
        ('cancel',), ('type', DELAYED), ('stream', BHP.conId), ('type', LIVE),
        ('cancel',), ('stream', AAPL.conId)]


def test_through_the_trader_a_reconnect_and_a_dark_pass_both_ask_for_a_delayed_stream_as_delayed(
        tmp_path, monkeypatch):
    """The two places the trader asks again. A reconnect republishes with the
    remembered ``delayed`` of each publication; the recovery pass, on the new
    connection, replays how each stream was made. Both leave the connection
    in type 1."""
    world = LinkWorld(tmp_path, monkeypatch)
    try:
        world.start()
        world.publish(AAPL)
        world.publish(BHP, delayed=True)
        world.publish(NVDA)

        def delayed_streams(session):
            return [con_id for con_id, in_force in session.stream_requests() if in_force == DELAYED]

        world.drop()
        world.reconnected()
        fresh = world.gateway.session
        assert [con_id for con_id, _in_force in fresh.stream_requests()] == [AAPL.conId, BHP.conId, NVDA.conId]
        assert BHP.conId in delayed_streams(fresh)
        _lose_the_feed(world, fresh)
        world.advance(61)
        again = fresh.stream_requests()[3:]
        assert again == [(AAPL.conId, LIVE), (BHP.conId, DELAYED), (NVDA.conId, LIVE)], (
            'the recovery pass asked for a stream another way than it was made')
        assert fresh.asked('marketDataType')[-1] == LIVE
        assert fresh.streams() == {AAPL.conId: 1, BHP.conId: 1, NVDA.conId: 1}
    finally:
        world.close()


def test_a_bracket_that_cannot_be_opened_is_a_warning_and_the_other_streams_are_still_asked_for(wire, caplog):
    """As for a request that fails: one stream's failure is said and does not
    end the pass."""
    import logging
    client, session = _connected(wire)
    client.subscribe_contract_direct(BHP, delayed=True)
    client.subscribe_contract_direct(AAPL)
    wire.settle()
    real = client.ib.reqMarketDataType

    def refused(kind):
        if kind == DELAYED:
            raise RuntimeError('the type message could not be written')
        return real(kind)

    client.ib.reqMarketDataType = refused
    mark = len(session.requests)
    with caplog.at_level(logging.WARNING):
        assert client._resubscribe_market_data() == 2
        wire.settle()
    assert written(session, mark) == [('cancel',), ('cancel',), ('stream', AAPL.conId)]
    assert [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING] == [
        'the stream of BHP could not be asked for again: the type message could not be written']


# --------------------------------------------------------------------------- the record
def test_a_stream_asked_for_again_another_way_is_still_the_stream_that_was_made(wire):
    """A later ask for a live stream as delayed (here through the
    shortable-shares door, which shares a strategy's live stream) does not
    make the next recovery pass ask for the strategy's stream with delayed
    data allowed - nor does asking for a delayed stream again as live make
    the pass ask for it live-only."""
    client, session = _connected(wire)
    client.subscribe_contract_direct(AAPL)                              # a strategy's stream: live
    client.subscribe_contract_direct(BHP, delayed=True)
    wire.settle()
    for con_id in (AAPL.conId, BHP.conId):
        wire.gateway.tick(con_id, bid=10.0, ask=10.2, last=10.1)
    wire.settle()
    wire.run(client.get_shortable_shares(AAPL, delayed=True))           # answered by the live stream
    client.subscribe_contract_direct(BHP)                               # asked again, live this time: nothing is sent
    wire.settle()
    assert session.stream_requests() == [(AAPL.conId, LIVE), (BHP.conId, DELAYED)]
    assert _delayed_on_record(client) == [BHP.conId]
    client._resubscribe_market_data()
    wire.settle()
    assert session.stream_requests()[2:] == [(AAPL.conId, LIVE), (BHP.conId, DELAYED)]


@pytest.mark.parametrize('delayed', [False, True], ids=['live', 'delayed'])
def test_a_stream_that_was_closed_again_leaves_no_record_of_how_it_was_made(wire, delayed):
    """``get_shortable_shares`` closes the stream it opened and takes it off
    the recovery list; how it was made goes with it."""
    client, session = _connected(wire)
    with pytest.raises(TimeoutError):                                   # the gateway has no figure to give
        wire.run(client.get_shortable_shares(NVDA, delayed=delayed))
    assert session.stream_requests() == [(NVDA.conId, DELAYED if delayed else LIVE)]
    assert session.streams() == {}
    assert client._streaming_contracts == {} and client._streaming_delayed == set()


STREAM = st.tuples(st.just('stream'), st.integers(min_value=0, max_value=len(POOL) - 1), st.sampled_from(DOORS),
                   st.booleans())
STEPS = st.lists(st.one_of(STREAM, STREAM, st.just(('reconnect',)), st.just(('dark pass',))), min_size=1, max_size=10)


@settings(max_examples=60, deadline=None)
@given(steps=STEPS)
def test_for_any_streams_a_dark_pass_brackets_exactly_the_ones_that_were_made_as_delayed(steps):
    """The rule the examples are instances of. Whatever is asked for - through
    either door, live or delayed, some of it more than once, before and after
    any number of reconnects and passes - a pass asks for a recorded stream
    inside the delayed bracket exactly when the request that made it went out
    inside one, and every bracket it opens is closed: after a pass that wrote
    a type the connection is in type 1."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        wire = Wire(monkeypatch)
        try:
            client, session = _connected(wire)
            made_as_delayed: dict = {}           # conId -> how the stream on record was MADE
            for step in steps:
                mark = len(session.requests)
                if step[0] == 'reconnect':
                    wire.drop()
                    wire.settle()
                    wire.run(client.connect_async())
                    session, mark = wire.gateway.session, 0
                elif step[0] == 'stream':
                    _kind, index, door, delayed = step
                    _ask(client, POOL[index], door, delayed)
                else:
                    client._resubscribe_market_data()
                wire.settle()
                messages = written(session, mark)
                for index, message in enumerate(messages):
                    if message[0] != 'stream':
                        continue
                    bracketed = (index > 0 and messages[index - 1] == ('type', DELAYED)
                                 and messages[index + 1:index + 2] == [('type', LIVE)])
                    if step[0] == 'stream':
                        assert bracketed == step[-1]
                        made_as_delayed[message[1]] = step[-1]
                    else:
                        assert bracketed == made_as_delayed.get(message[1], False), (
                            f'after {steps}, at {step}: conId {message[1]} was made '
                            f'{"delayed" if made_as_delayed.get(message[1]) else "live"}: {messages}')
                types = [message[1] for message in messages if message[0] == 'type']
                assert not types or types[-1] == LIVE, f'at {step}: the connection was left in type {types[-1]}'
                assert _delayed_on_record(client) == sorted(
                    con_id for con_id, delayed in made_as_delayed.items() if delayed), f'at {step}'
            assert wire.errors == []
        finally:
            wire.close()
