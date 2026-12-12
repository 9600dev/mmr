"""Every ticker a client asked for is being streamed on the CURRENT connection,
once, as it was asked for - and one tick from IB is published once.

The strategy side asks the trader to publish an instrument's ticks; the trader
asks IB and fans what arrives out to every subscriber. The request lives on
one IB connection. When that connection is replaced - a dropped socket, a
gateway restart, IB's 1101 - the trader must ask again for everything, or the
strategies go blind with every status flag green (the 2026-07-27 outage, and
the reason ``Trader._republish_ticker_subscriptions`` exists).

THE HARMS

* DARK: an instrument a client asked for has no live request on the current
  connection. Its strategy sees no bars: no signals, and no time exits.
* DOUBLED: one tick from IB is put on the publisher more than once. Every
  subscriber builds its bars from duplicated ticks, and the bounded publisher
  queue fills twice as fast.
* DELAYED FOR LIVE (or the reverse): an instrument asked for as live comes
  back from a reconnect requested as delayed data, or a delayed one as live.
* LEAKED LINE: more than one streaming request for an instrument, or one for
  an instrument nobody asked for. IB allows about a hundred lines.

The system under test is the real stack (``tests/reconnect_harness.py``): the
real ``Trader`` and its RPC method, the real ``IBAIORx``, real ib_async, a
gateway in memory that records every request each connection received. The
properties are read off that record and off the publisher - never off the
trader's own bookkeeping.

In one region the property was FALSE until 2026-12-13: a publish request that
IB refuses while NOTHING is being published (BUG-103). The three pinned tests
at the end state the property for exactly that region; they were strict
expected failures until the repair, and are plain tests since.

Since the repair the machine generates that region as well - a client that
asks while the socket is down and nothing is published, one that asks for a
contract IB will not stream before anything is published, and a chain error
while the socket is down (the rebuild then asks for everything and is refused
every time) - and three more properties hold at every step:

* the tick stream has at most one observer, and exactly one while something
  is streaming. A second one is DOUBLED before a tick arrives to show it, and
  it is what turns one chain error into DARK: each observer spends one of the
  five rebuilds a minute allows;
* one tick of a live stream reaches the publisher once (the tick rule, at
  every step instead of when it is drawn);
* the list the 10197 recovery pass asks IB for again holds an instrument
  exactly when a stream request for it has returned, on this connection or
  an earlier one. A request the closed socket refused is a LEAKED LINE one
  outage later; a stream missing from the list stays DARK through it.

The first and the third are read off the wrapper (the tick stream's own
observers, the recovery list) because the harm they forbid is not on the wire
or on the publisher until later. Neither is the trader's bookkeeping.
"""
from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

import pytest
from hypothesis import Phase, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, precondition, rule
from ib_async import Contract

from reconnect_harness import LinkWorld, stock

AAPL = stock(265598, 'AAPL')
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')
NVDA = stock(4815747, 'NVDA')
WDS = stock(563256563, 'WDS', exchange='ASX', currency='AUD')
TOYOTA = stock(13_100_211, '7203', exchange='TSEJ', currency='JPY')
INSTRUMENTS = {contract.conId: contract for contract in (AAPL, BHP, NVDA, WDS, TOYOTA)}
# What a client can ask for that ib_async will not stream: a contract with no conId.
UNQUALIFIED = Contract(secType='STK', symbol='XYZ', exchange='SMART', currency='USD')
PRICES = {AAPL.conId: (150.10, 150.14, 150.12), BHP.conId: (45.10, 45.30, 45.20),
          NVDA.conId: (131.10, 131.14, 131.12), WDS.conId: (24.61, 24.63, 24.62),
          TOYOTA.conId: (2890.5, 2891.0, 2890.5)}

# TWO LISTINGS OF ONE TICKER are two instruments, and what tells them apart is
# the conId and nothing else. Woodside is WDS in Sydney (in AUD) and WDS in New
# York (in USD). The second pair is made up to be the hard case: TWN twice,
# both routed SMART, both in EUR - the same ticker, the same exchange field,
# the same currency, as two listings look to a client that carries no primary
# exchange. A trader that remembers, replays or re-requests "by ticker" (or by
# ticker and currency, or ticker and exchange) asks IB for ONE of each pair
# and leaves the other DARK, with every status flag green. The alphabet above
# had no such pair, so none of the properties below was ever checked where a
# ticker-level identity breaks it.
WDS_NEW_YORK = stock(571234567, 'WDS', exchange='NYSE', currency='USD')
TWIN_A = stock(12_442_771, 'TWN', exchange='SMART', currency='EUR')
TWIN_B = stock(29_612_193, 'TWN', exchange='SMART', currency='EUR')
OTHER_LISTING = {WDS.conId: WDS_NEW_YORK.conId, WDS_NEW_YORK.conId: WDS.conId,
                 TWIN_A.conId: TWIN_B.conId, TWIN_B.conId: TWIN_A.conId}
INSTRUMENTS.update({contract.conId: contract for contract in (WDS_NEW_YORK, TWIN_A, TWIN_B)})
PRICES.update({WDS_NEW_YORK.conId: (16.42, 16.44, 16.43), TWIN_A.conId: (4.511, 4.513, 4.512),
               TWIN_B.conId: (88.14, 88.18, 88.16)})


def publications(session):
    """(conId, 'live' | 'delayed') for each ticker stream asked for on a
    connection, in order: a delayed request is the one the client brackets
    with 'delayed data allowed' (market-data type 3) and 'live again' (1)."""
    out, requests = [], session.requests
    for index, (name, detail) in enumerate(requests):
        if name != 'mktData' or detail['snapshot']:
            continue
        before = requests[index - 1] if index else (None, None)
        after = requests[index + 1] if index + 1 < len(requests) else (None, None)
        delayed = before == ('marketDataType', 3) and after == ('marketDataType', 1)
        out.append((detail['conId'], 'delayed' if delayed else 'live'))
    return out


def copies_of_one_tick(world, con_id: int) -> int:
    """IB sends one packet of prices for the instrument; how many times does
    it reach the publisher?"""
    world.publisher.clear()
    bid, ask, last = PRICES[con_id]
    world.gateway.tick(con_id, bid=bid, ask=ask, last=last)
    world.settle()
    published = world.publisher.tickers(con_id)
    assert all((t.bid, t.ask, t.last) == (bid, ask, last) for t in published)
    assert world.publisher.tickers() == published, 'a tick was published under another instrument'
    return len(published)


class TickerPublication(RuleBasedStateMachine):
    """publish / publish again / a refused request / a chain error / the
    socket drops / the gateway comes back / time passes / a tick arrives."""

    @initialize()
    def a_trader_connected_with_nothing_published(self) -> None:
        self.directory = Path(tempfile.mkdtemp(prefix='ticker-publication-'))
        self.monkeypatch = pytest.MonkeyPatch()
        self.world = LinkWorld(self.directory, self.monkeypatch)
        self.world.hold(AAPL, 100.0, 150.25)
        self.world.hold(BHP, -40.0, 45.5)
        self.world.start()
        self.up = True
        # The model: what clients asked for (conId -> the flag of the LATEST
        # request), and how each stream on the current connection was made.
        self.asked: dict[int, bool] = {}
        self.on_this_connection: dict[int, bool] = {}
        self.streaming_before_the_drop: set[int] = set()
        self.rebuilds: list[float] = []
        # Every instrument whose stream request has RETURNED, on this
        # connection or an earlier one (a refused request is not among them).
        self.streamed_ever: set[int] = set()
        self.ticks_sent = 0

    def teardown(self) -> None:
        world = getattr(self, 'world', None)
        if world is not None:
            world.close()
            self.monkeypatch.undo()
            shutil.rmtree(self.directory, ignore_errors=True)

    # -- what clients do -----------------------------------------------------------------------
    @precondition(lambda self: self.up)
    @rule(con_id=st.sampled_from(sorted(INSTRUMENTS)), delayed=st.booleans())
    def a_client_asks_for_an_instrument(self, con_id, delayed) -> None:
        trader, session = self.world.trader, self.world.gateway.session
        already = con_id in self.on_this_connection
        before = len(session.requests)
        known = trader.zmq_pubsub_contracts.get(con_id)
        stream = trader.publish_contract(INSTRUMENTS[con_id], delayed)
        if already:
            # a repeat asks IB for nothing and answers with the same error stream
            assert len(session.requests) == before, 'an instrument already streaming was requested again'
            assert stream is known
        else:
            self.on_this_connection[con_id] = delayed
            self.streamed_ever.add(con_id)
        self.asked[con_id] = delayed

    @precondition(lambda self: self.up and self.on_this_connection)
    @rule(data=st.data())
    def a_client_asks_again_the_other_way_for_an_instrument_that_is_streaming(self, data) -> None:
        """Live for one that was last asked for delayed, or the reverse.
        Nothing is sent now and the stream stays as it was made; it is the
        NEXT connection that must ask the way the instrument was last asked
        for. (Left to the rule above, a sequence seldom asks twice for one
        instrument with the other flag and then loses the connection.)"""
        con_id = data.draw(st.sampled_from(sorted(self.on_this_connection)))
        self.a_client_asks_for_an_instrument(con_id=con_id, delayed=not self.asked[con_id])

    @precondition(lambda self: self.up)
    @rule(con_id=st.sampled_from(sorted(OTHER_LISTING)), delayed=st.booleans(), other_delayed=st.booleans())
    def clients_ask_for_both_listings_of_a_ticker(self, con_id, delayed, other_delayed) -> None:
        """One listing and then the other instrument under the same ticker,
        each with a flag of its own. Whichever of them was not streaming is a
        line of its own, asked for now - not a repeat of its namesake - and
        from here on both must be there after every reconnect. (Left to the
        first rule, a sequence seldom asks for both listings of one ticker
        and then loses the connection: measured on the unchanged trader, 14
        runs of 20 never did. With this rule every run of 20 did, between 3
        and 49 times.)"""
        session = self.world.gateway.session
        new = [each for each in (con_id, OTHER_LISTING[con_id]) if each not in self.on_this_connection]
        lines = len(session.asked('mktData'))
        self.a_client_asks_for_an_instrument(con_id=con_id, delayed=delayed)
        self.a_client_asks_for_an_instrument(con_id=OTHER_LISTING[con_id], delayed=other_delayed)
        assert len(session.asked('mktData')) == lines + len(new), 'a listing was taken for a repeat of its namesake'

    @precondition(lambda self: not self.up and self.streaming_before_the_drop)
    @rule(con_id=st.sampled_from(sorted(INSTRUMENTS)), delayed=st.booleans())
    def a_client_asks_while_the_socket_is_down(self, con_id, delayed) -> None:
        """Only when something was being published before the drop: with
        nothing published this is BUG-103's region (pinned below). An
        instrument that was streaming is answered quietly; a new one is
        refused by the closed socket. Either way it is remembered."""
        if con_id in self.streaming_before_the_drop:
            assert self.world.publish(INSTRUMENTS[con_id], delayed) is True
        else:
            with pytest.raises(ConnectionError):
                self.world.publish(INSTRUMENTS[con_id], delayed)
        self.asked[con_id] = delayed

    @precondition(lambda self: self.up and self.on_this_connection)
    @rule(delayed=st.booleans())
    def a_client_asks_for_a_contract_ib_will_not_stream(self, delayed) -> None:
        """Only while something is already being published: with nothing
        published this is BUG-103's region (pinned below)."""
        session = self.world.gateway.session
        before = len(session.asked('mktData'))
        with pytest.raises(ValueError):
            self.world.publish(UNQUALIFIED, delayed)
        assert len(session.asked('mktData')) == before

    # -- BUG-103's region: a request IB refuses while nothing is being published ---------------
    @precondition(lambda self: not self.up and not self.streaming_before_the_drop)
    @rule(con_id=st.sampled_from(sorted(INSTRUMENTS)), delayed=st.booleans())
    def a_client_asks_while_the_socket_is_down_and_nothing_is_published(self, con_id, delayed) -> None:
        """The region the machine left out until BUG-103 was repaired. With
        nothing published every request meets the closed socket: refused,
        and remembered. (strategy_service asks a trader that has just
        restarted like this, on every reconcile cycle, until the socket is
        back.) Measured over 20 runs: drawn in 14 of them, up to 37 times -
        the socket has to be down first - so the region is also stated
        without a draw, by the pinned sequences at the end."""
        with pytest.raises(ConnectionError):
            self.world.publish(INSTRUMENTS[con_id], delayed)
        self.asked[con_id] = delayed

    @precondition(lambda self: self.up and not self.on_this_connection)
    @rule(delayed=st.booleans())
    def a_client_asks_for_a_contract_ib_will_not_stream_while_nothing_is_published(self, delayed) -> None:
        """The same region with the socket up: refused by ib_async with
        nothing requested, and remembered - so it is refused again, FIRST,
        by every republish (which asks in the order it was asked)."""
        session = self.world.gateway.session
        before = len(session.asked('mktData'))
        with pytest.raises(ValueError):
            self.world.publish(UNQUALIFIED, delayed)
        assert len(session.asked('mktData')) == before

    @precondition(lambda self: not self.up and len(self.rebuilds) < 4)
    @rule()
    def the_shared_ticker_chain_errors_while_the_socket_is_down(self) -> None:
        """The rebuild asks again for everything that was asked for, and the
        closed socket refuses every request: the region, entered by the
        trader itself. (Measured before the repair with eight instruments
        remembered: eight observers on the tick stream, and ONE chain error
        after the reconnect left the whole broadcast down.) The trader comes
        out of it with nothing published, and answers from here on as one
        that has nothing published. Counted as a rebuild, like any other.
        (Drawn in 15 of 20 measured runs; the last pinned sequence of this
        file is the same thing without a draw.)"""
        self.world.ib.pendingTickersEvent.emit('not a set of tickers')
        self.world.settle()
        self.rebuilds.append(self.world.loop.time())
        self.streaming_before_the_drop = set()

    # -- what the link does --------------------------------------------------------------------
    @precondition(lambda self: self.up)
    @rule(gateway_stays_down=st.booleans())
    def the_socket_drops(self, gateway_stays_down) -> None:
        self.world.settle()
        self.world.gateway.down = gateway_stays_down
        self.world.drop()
        self.world.settle()
        self.streaming_before_the_drop = set(self.on_this_connection)
        self.on_this_connection = {}
        if gateway_stays_down:
            self.up = False
        else:
            self._reconnected()

    @precondition(lambda self: not self.up)
    @rule()
    def the_gateway_comes_back(self) -> None:
        self.world.gateway.down = False
        self._reconnected()

    def _reconnected(self) -> None:
        self.world.reconnected()
        self.up = True
        self.on_this_connection = dict(self.asked)          # asked for again, each with its latest flag
        self.streamed_ever.update(self.asked)

    @precondition(lambda self: self.up)
    @rule()
    def ib_says_1101_data_lost(self) -> None:
        """Every subscription was dropped upstream: the trader bounces the
        socket itself."""
        self.world.gateway.error(1101, 'Connectivity between IB and TWS has been restored - data lost.')
        self.world.settle()
        self.on_this_connection = {}
        self._reconnected()

    @precondition(lambda self: self.up and self.on_this_connection and len(self.rebuilds) < 4)
    @rule()
    def the_shared_ticker_chain_errors(self) -> None:
        """A malformed batch kills the Rx chain every published contract
        shares; the trader rebuilds it - at most five times a minute, counted
        across reconnects, after which the broadcast is deliberately left
        down. The machine stays under that bound."""
        self.world.ib.pendingTickersEvent.emit('not a set of tickers')
        self.world.settle()
        self.rebuilds.append(self.world.loop.time())

    @rule(seconds=st.sampled_from([1.0, 31.0, 61.0]))
    def time_passes(self, seconds) -> None:
        self.world.advance(seconds)
        now = self.world.loop.time()
        self.rebuilds = [at for at in self.rebuilds if now - at < 60.0]

    # -- what IB sends -------------------------------------------------------------------------
    @precondition(lambda self: self.up and self.on_this_connection)
    @rule(data=st.data())
    def one_tick_arrives_and_is_published_once(self, data) -> None:
        con_id = data.draw(st.sampled_from(sorted(self.on_this_connection)))
        assert copies_of_one_tick(self.world, con_id) == 1

    # -- the properties ------------------------------------------------------------------------
    @precondition(lambda self: getattr(self, 'up', False))
    @invariant()
    def every_instrument_asked_for_has_exactly_one_live_stream_and_nothing_else_does(self) -> None:
        session = self.world.gateway.session
        assert session.open
        assert session.streams() == {con_id: 1 for con_id in self.on_this_connection}, (
            f'asked for {sorted(self.on_this_connection)}; live streams {session.streams()}')
        assert set(self.on_this_connection) == set(self.asked)

    @precondition(lambda self: getattr(self, 'up', False))
    @invariant()
    def each_stream_was_requested_as_it_was_asked_for(self) -> None:
        made = dict(publications(self.world.gateway.session))
        expected = {con_id: ('delayed' if delayed else 'live')
                    for con_id, delayed in self.on_this_connection.items()}
        assert made == expected

    @precondition(lambda self: getattr(self, 'up', False))
    @invariant()
    def each_instrument_was_requested_once_on_this_connection(self) -> None:
        requested = [con_id for con_id, _ in publications(self.world.gateway.session)]
        assert sorted(requested) == sorted(self.on_this_connection)

    @invariant()
    def nothing_failed_where_nobody_was_looking(self) -> None:
        world = getattr(self, 'world', None)
        if world is not None:
            assert world.errors == []

    @invariant()
    def the_tick_stream_has_at_most_one_observer_and_one_while_something_is_streaming(self) -> None:
        """DOUBLED before a tick arrives to show it, with the socket up or
        down - and the state in which one chain error spends the whole
        rebuild allowance. The count is the tick stream's own: nothing but
        the trader's publication subscribes to it in this machine. None
        while instruments are streaming would be DARK: ticks arrive and are
        published to nobody."""
        world = getattr(self, 'world', None)
        if world is None:
            return
        watching = len(world.client._contracts_source.observers)
        assert watching <= 1, f'{watching} observers on the tick stream: every tick would be published {watching} times'
        if self.up and self.on_this_connection:
            assert watching == 1, f'{sorted(self.on_this_connection)} are streaming and nothing publishes their ticks'

    @invariant()
    def the_recovery_list_holds_exactly_the_instruments_whose_stream_request_returned(self) -> None:
        """What the 10197 recovery pass asks IB for again, once a minute
        while a feed stays dark. Nothing clears it at a reconnect, so it is
        every instrument whose stream request has returned on this connection
        or an earlier one - no more (a request the closed socket refused: a
        line nobody has, asked for on the next connection's first dark pass)
        and no fewer (a stream the pass would leave dark)."""
        world = getattr(self, 'world', None)
        if world is None:
            return
        listed = sorted(contract.conId for contract in world.client._streaming_contracts.values())
        assert listed == sorted(self.streamed_ever), (
            f'stream requests that returned: {sorted(self.streamed_ever)}; on the recovery list: {listed}')

    @precondition(lambda self: getattr(self, 'up', False) and self.on_this_connection)
    @invariant()
    def a_tick_of_a_live_stream_is_published_once_at_every_step(self) -> None:
        """The tick rule as a property of every state the machine is in, not
        only of the states in which the rule is drawn: DOUBLED and DARK are
        seen at the step that causes them. One instrument a step, in turn."""
        streaming = sorted(self.on_this_connection)
        self.ticks_sent += 1
        con_id = streaming[self.ticks_sent % len(streaming)]
        assert copies_of_one_tick(self.world, con_id) == 1


# No shrinking: every example boots a trader, and a failing sequence of at most
# fourteen steps is short enough to read as it is (the pinned tests below state
# the same harms one sequence at a time).
TickerPublication.TestCase.settings = settings(
    max_examples=25, stateful_step_count=14, deadline=None,
    phases=(Phase.explicit, Phase.reuse, Phase.generate))
TestTickerPublication = TickerPublication.TestCase


# --------------------------------------------------------------------- pinned sequences

@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch)
    world.hold(AAPL, 100.0, 150.25)
    world.hold(BHP, -40.0, 45.5)
    world.start()
    yield world
    world.close()


def _reconnect(world) -> None:
    world.drop()
    world.reconnected()


def test_pinned_a_reconnect_asks_again_for_every_ticker_as_it_was_asked_for_and_publishes_once(world):
    world.publish(NVDA, delayed=False)
    world.publish(BHP, delayed=True)
    world.publish(TOYOTA, delayed=True)
    for _ in range(3):
        _reconnect(world)
        session = world.gateway.session
        assert session.streams() == {NVDA.conId: 1, BHP.conId: 1, TOYOTA.conId: 1}
        assert publications(session) == [(NVDA.conId, 'live'), (BHP.conId, 'delayed'), (TOYOTA.conId, 'delayed')]
        assert [copies_of_one_tick(world, con_id) for con_id in (NVDA.conId, BHP.conId, TOYOTA.conId)] == [1, 1, 1]


def test_pinned_the_latest_way_an_instrument_was_asked_for_is_the_one_a_reconnect_uses(world):
    world.publish(NVDA, delayed=True)
    world.publish(NVDA, delayed=False)                      # asked again, live this time: nothing is sent now
    assert publications(world.gateway.session) == [(NVDA.conId, 'delayed')]
    _reconnect(world)
    assert publications(world.gateway.session) == [(NVDA.conId, 'live')]


def test_pinned_an_instrument_already_streaming_is_not_asked_for_again(world):
    first = world.trader.publish_contract(BHP, True)
    session = world.gateway.session
    asked = len(session.requests)
    again = world.trader.publish_contract(BHP, True)
    assert len(session.requests) == asked, 'a repeat must send IB nothing - not even a market-data type switch'
    assert again is first
    assert session.streams() == {BHP.conId: 1} and copies_of_one_tick(world, BHP.conId) == 1


def test_pinned_a_contract_ib_refuses_does_not_stop_the_ones_after_it(world):
    world.publish(NVDA)
    with pytest.raises(ValueError):
        world.publish(UNQUALIFIED)                          # remembered; refused again on every reconnect
    world.publish(WDS, delayed=True)
    world.publish(AAPL)
    for _ in range(2):
        _reconnect(world)
        assert world.gateway.session.streams() == {NVDA.conId: 1, WDS.conId: 1, AAPL.conId: 1}
        assert copies_of_one_tick(world, WDS.conId) == 1


def test_pinned_an_instrument_asked_for_while_the_socket_was_down_is_streamed_once_it_is_back(world):
    world.publish(NVDA)
    world.gateway.down = True
    world.drop()
    world.settle()
    with pytest.raises(ConnectionError):
        world.publish(WDS, delayed=True)                    # refused now, remembered
    world.gateway.down = False
    world.reconnected()
    assert world.gateway.session.streams() == {NVDA.conId: 1, WDS.conId: 1}
    assert publications(world.gateway.session) == [(NVDA.conId, 'live'), (WDS.conId, 'delayed')]
    assert copies_of_one_tick(world, WDS.conId) == 1 and copies_of_one_tick(world, NVDA.conId) == 1


def test_pinned_a_chain_error_rebuilds_publication_without_another_request_or_a_second_copy(world):
    world.publish(NVDA)
    world.publish(BHP, delayed=True)
    session = world.gateway.session
    streams_asked = len(session.asked('mktData'))
    world.ib.pendingTickersEvent.emit('not a set of tickers')
    world.settle()
    assert len(session.asked('mktData')) == streams_asked and session.streams() == {NVDA.conId: 1, BHP.conId: 1}
    assert copies_of_one_tick(world, NVDA.conId) == 1 and copies_of_one_tick(world, BHP.conId) == 1


def test_pinned_chain_errors_minutes_apart_are_each_rebuilt_however_many_there_have_been(world):
    """The rebuild is bounded so that a source that errors on every subscribe
    cannot spin: more than five in a MINUTE and the broadcast is left down for
    the next reconnect. Only a minute counts. (Wrong implementation, found by
    seeding it: the allowance never comes back, so the sixth chain error of
    the process's life - on any day - leaves every published instrument
    streaming at IB and published to nobody. The machine stays under the
    bound, as it must, and passed with it in four runs of four.) Four a
    minute, the most the machine itself allows, for three minutes."""
    world.publish(NVDA)
    world.publish(BHP, delayed=True)
    session = world.gateway.session
    for minute in range(3):
        for error in range(4):
            world.ib.pendingTickersEvent.emit('not a set of tickers')
            world.settle()
            assert [copies_of_one_tick(world, con_id) for con_id in (NVDA.conId, BHP.conId)] == [1, 1], (
                f'chain error {4 * minute + error + 1} of the session was not rebuilt')
        world.advance(61)
    assert len(session.asked('mktData')) == 2 and session.streams() == {NVDA.conId: 1, BHP.conId: 1}


# ------------------------------------------------------------------ two listings of one ticker

# In the order they are asked for: each ticker's second listing after an
# unrelated instrument, one pair differing in exchange and currency, the other
# in nothing but the conId; each pair asked for one way and the other.
LISTINGS = [(WDS, 'delayed'), (TWIN_A, 'live'), (NVDA, 'live'), (WDS_NEW_YORK, 'live'), (TWIN_B, 'delayed')]


def test_pinned_two_listings_of_one_ticker_are_two_instruments_now_and_after_every_reconnect(world):
    """DARK and LEAKED LINE where a ticker-level identity breaks them, as one
    sequence, so that it does not depend on a draw. Both listings of WDS and
    both instruments called TWN are asked for. Each is a request of its own
    when it is asked for, and after each of three reconnects each has exactly
    one line again, requested once, the way it was asked for, in the order it
    was asked for - and a tick of each reaches the publisher once, as that
    instrument, at that instrument's price.

    (Wrong implementations this fails for: what clients asked for remembered
    by ticker; the replay after a reconnect made one request per ticker;
    either of them with the currency or the exchange added to the ticker -
    each of which passed every test here before - and a request for the
    second listing taken for a repeat of the first.)"""
    for contract, how in LISTINGS:
        world.publish(contract, delayed=how == 'delayed')
    asked = [(contract.conId, how) for contract, how in LISTINGS]
    session = world.gateway.session
    assert publications(session) == asked, 'the second listing of a ticker was taken for a repeat of the first'
    assert session.streams() == {con_id: 1 for con_id, _how in asked}
    for reconnect in (1, 2, 3):
        _reconnect(world)
        session = world.gateway.session
        assert session.streams() == {con_id: 1 for con_id, _how in asked}, (
            f'after reconnect {reconnect}: a listing has no line (or two); live lines {session.streams()}')
        assert publications(session) == asked
        assert [copies_of_one_tick(world, con_id) for con_id, _how in asked] == [1, 1, 1, 1, 1]


def test_pinned_a_listing_asked_for_while_the_socket_was_down_is_added_to_the_one_that_was_streaming(world):
    """The other door into the memory of what clients asked for: the request
    is refused by the closed socket and remembered for the next connection.
    Remembered BESIDE the listing of the same ticker that was streaming before
    the drop - not in its place."""
    world.publish(TWIN_A, delayed=True)
    world.publish(WDS)
    world.gateway.down = True
    world.drop()
    world.settle()
    with pytest.raises(ConnectionError):
        world.publish(TWIN_B)
    with pytest.raises(ConnectionError):
        world.publish(WDS_NEW_YORK, delayed=True)
    world.gateway.down = False
    world.reconnected()
    session = world.gateway.session
    assert publications(session) == [(TWIN_A.conId, 'delayed'), (WDS.conId, 'live'),
                                     (TWIN_B.conId, 'live'), (WDS_NEW_YORK.conId, 'delayed')]
    assert session.streams() == {TWIN_A.conId: 1, WDS.conId: 1, TWIN_B.conId: 1, WDS_NEW_YORK.conId: 1}
    assert [copies_of_one_tick(world, contract.conId) for contract in (TWIN_A, TWIN_B, WDS, WDS_NEW_YORK)] == [
        1, 1, 1, 1]


def test_pinned_asking_again_for_one_listing_changes_nothing_about_the_other(world):
    """Each listing is asked for again the way IT was last asked for. One TWN
    is asked for delayed and then again live; the other TWN delayed, once.
    After the reconnect the first is live and the second is still delayed."""
    world.publish(TWIN_A, delayed=True)
    world.publish(TWIN_B, delayed=True)
    session = world.gateway.session
    sent = len(session.requests)
    world.publish(TWIN_A, delayed=False)                # a repeat: nothing is sent now
    assert len(session.requests) == sent
    _reconnect(world)
    assert publications(world.gateway.session) == [(TWIN_A.conId, 'live'), (TWIN_B.conId, 'delayed')]


# ------------------------------------------- BUG-103: a request refused while nothing is published
#
# What was wrong (repaired 2026-12-13): publish_contract subscribes to the
# shared ticker stream when nothing is published yet and only then asks IB;
# when the ask raised, no filter was recorded, so the next publish subscribed
# again and the earlier subscriber was never disposed - every leaked subscriber
# republished every tick. The republish empties the filters itself, so a
# remembered contract that is refused before one succeeds leaked one more
# subscriber on EVERY reconnect.


def test_publishes_refused_while_the_socket_is_down_do_not_multiply_the_ticks(world):
    world.gateway.down = True
    world.drop()
    world.settle()
    for contract in (NVDA, BHP, WDS):                       # strategy_service asks for its instruments meanwhile
        with pytest.raises(ConnectionError):
            world.publish(contract)
    world.gateway.down = False
    world.reconnected()
    assert world.gateway.session.streams() == {NVDA.conId: 1, BHP.conId: 1, WDS.conId: 1}
    assert copies_of_one_tick(world, NVDA.conId) == 1


def test_a_contract_refused_before_anything_is_published_does_not_double_the_next_one(world):
    with pytest.raises(ValueError):
        world.publish(UNQUALIFIED)
    world.publish(NVDA)
    assert copies_of_one_tick(world, NVDA.conId) == 1


def test_a_refused_contract_remembered_first_does_not_add_a_copy_on_every_reconnect(world):
    with pytest.raises(ValueError):
        world.publish(UNQUALIFIED)
    world.publish(NVDA)
    copies = []
    for _ in range(3):
        _reconnect(world)
        copies.append(copies_of_one_tick(world, NVDA.conId))
    assert copies == [1, 1, 1]


def test_pinned_a_rebuild_refused_while_the_socket_is_down_then_one_chain_error_leaves_each_tick_published_once(world):
    """DOUBLED turning into DARK, as one sequence, so that it does not
    depend on a draw. Eight instruments are streaming - each ticker's two
    listings among them - when the socket drops; the shared chain errors
    while it is down, so the rebuild asks for all eight and every request is
    refused. The reconnect asks again and all eight stream. Then ONE chain
    error.

    (Measured before the repair of BUG-103: each refused request of the
    rebuild left an observer on the tick stream, so after the reconnect one
    tick was published eight times - and the one chain error, which each of
    the eight observers heard, spent the five rebuilds a minute allows and
    left every instrument streaming at IB and published to nobody.)"""
    instruments = (NVDA, BHP, WDS, AAPL, TOYOTA, WDS_NEW_YORK, TWIN_A, TWIN_B)
    for contract in instruments:
        world.publish(contract, delayed=contract.currency != 'USD')
    world.gateway.down = True
    world.drop()
    world.settle()
    world.ib.pendingTickersEvent.emit('not a set of tickers')
    world.settle()
    world.gateway.down = False
    world.reconnected()
    every = {contract.conId: 1 for contract in instruments}
    assert world.gateway.session.streams() == every
    assert [copies_of_one_tick(world, contract.conId) for contract in instruments] == [1] * 8

    world.ib.pendingTickersEvent.emit('not a set of tickers')
    world.settle()

    assert world.gateway.session.streams() == every
    assert [copies_of_one_tick(world, contract.conId) for contract in instruments] == [1] * 8, (
        'one chain error left instruments streaming at IB and published to nobody')
