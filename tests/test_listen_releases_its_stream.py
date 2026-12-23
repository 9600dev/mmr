"""A stream that only a viewer asked for ends with the viewer; one that anybody needs never does.

``mmr listen BHP`` left BHP streaming after Ctrl+C until trader_service restarted: it used
``publish_contract``, which is for strategies and holdings and has no counterpart. A viewer has a
lease now (``Trader.view_contract`` / ``release_view``), renewed while it looks. The harm to rule
out is the other one: a stream ended that a strategy's bars or a holding's time exit rides.

The stack is the real one (tests/reconnect_harness.py); what is asserted is read off the requests
the gateway in memory received and the streams it is feeding.
"""
import sys
import time
from collections import Counter
from pathlib import Path

import pytest
from hypothesis import HealthCheck, Phase, settings
from hypothesis import strategies as st
from hypothesis.stateful import invariant, precondition, rule, run_state_machine_as_test

sys.path.insert(0, str(Path(__file__).parent / 'invariants'))

from reconnect_harness import LinkWorld, stock                                                  # noqa: E402
from test_ticker_publication_machine import INSTRUMENTS, UNQUALIFIED, TickerPublication, publications      # noqa: E402

from trader.sdk import MMR                                                                      # noqa: E402

BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')
AAPL = stock(265598, 'AAPL')


@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch)
    world.start()
    yield world
    world.close()


def view(world, contract, viewer='me', delayed=False):
    return world.trader.view_contract(contract, delayed, viewer)


def streaming(world):
    world.settle()
    return set(world.gateway.session.streams())


def pulse(world):
    world.trader._log_pulse()


# ── what a viewer opened is closed ───────────────────────────────────────────

def test_the_last_viewer_ends_the_stream_and_leaves_nothing_behind(world):
    view(world, BHP, 'one')
    view(world, BHP, 'two')
    assert streaming(world) == {BHP.conId} and len(world.gateway.session.asked('mktData')) == 1
    world.trader.release_view(BHP.conId, 'one')
    assert streaming(world) == {BHP.conId}
    world.trader.release_view(BHP.conId, 'two')
    assert streaming(world) == set() and len(world.gateway.session.asked('cancelMktData')) == 1
    assert world.trader.zmq_pubsub_contracts == {} and world.trader.zmq_pubsub_published_contracts == {}
    assert world.trader.client._streaming_contracts == {}            # the 10197 recovery would ask for it again
    world.drop()
    world.reconnected()
    assert streaming(world) == set(), 'a reconnect opened it again'
    view(world, BHP, 'three')                                        # and it can be asked for again
    assert streaming(world) == {BHP.conId}


def test_a_viewer_that_was_killed_is_noticed_and_one_that_renews_is_not(world):
    view(world, BHP, 'killed')
    view(world, AAPL, 'alive')
    for _ in range(6):
        world.advance(30.0)
        view(world, AAPL, 'alive')
        pulse(world)
    assert streaming(world) == {AAPL.conId}


def test_a_viewed_stream_comes_back_with_the_connection_and_still_ends(world):
    view(world, BHP)
    world.drop()
    world.reconnected()
    assert streaming(world) == {BHP.conId}
    world.trader.release_view(BHP.conId, 'me')
    assert streaming(world) == set()


def test_a_viewer_that_renews_through_an_outage_has_its_stream_back_after_it(world):
    view(world, BHP)
    world.gateway.down = True
    world.drop()
    world.settle()
    view(world, BHP)                                                 # a renewal, with the socket down
    with pytest.raises(ConnectionError):
        view(world, AAPL)                                            # a first look
    world.gateway.down = False
    world.reconnected()
    assert streaming(world) == {BHP.conId}, 'the renewed stream, and not the look that was refused'
    world.trader.release_view(BHP.conId, 'me')
    assert streaming(world) == set()


def test_a_first_look_that_ib_refuses_is_not_remembered(world):
    with pytest.raises(ValueError):
        view(world, UNQUALIFIED)
    assert world.trader.zmq_pubsub_published_contracts == {} and world.trader._stream_viewers == {}


# ── what anybody needs is not ────────────────────────────────────────────────

@pytest.mark.parametrize('first', ['the strategy', 'the viewer'])
def test_a_stream_a_strategy_asked_for_is_never_a_viewers_to_end(world, first):
    if first == 'the strategy':
        world.publish(BHP)
        view(world, BHP)
    else:
        view(world, BHP)
        world.publish(BHP)
    world.trader.release_view(BHP.conId, 'me')
    world.advance(200.0)
    pulse(world)
    assert streaming(world) == {BHP.conId}
    assert world.gateway.session.asked('cancelMktData') == [] and len(world.gateway.session.asked('mktData')) == 1
    world.drop()
    world.reconnected()
    assert streaming(world) == {BHP.conId}


def test_a_viewer_does_not_turn_a_strategys_live_stream_into_a_delayed_one(world):
    world.publish(BHP, delayed=False)
    view(world, BHP, delayed=True)
    assert world.trader.zmq_pubsub_published_contracts[BHP.conId][1] is False


def test_a_stream_a_quote_is_waiting_on_ends_only_after_the_quote(world):
    """The quote of an order is answered from the live stream and asks IB for nothing: with the
    stream ended under it, it would wait out its 15 seconds for a tick that cannot come."""
    view(world, BHP)
    world.settle()
    client, contract = world.trader.client, world.trader.zmq_pubsub_published_contracts[BHP.conId][0]
    quote = world.loop.create_task(client.get_snapshot(contract))
    world.settle()
    world.trader.release_view(BHP.conId, 'me')
    assert streaming(world) == {BHP.conId}, 'the stream was ended under a waiting quote'
    world.gateway.tick(BHP.conId, bid=45.1, ask=45.3, last=45.2)
    world.advance(5.0)
    assert quote.done()
    assert (quote.result().bid, quote.result().ask, quote.result().last) == (45.1, 45.3, 45.2)
    assert client._quote_waits == {}
    pulse(world)
    assert streaming(world) == set()


def test_a_failure_to_end_a_stream_does_not_end_the_pulse(world, monkeypatch):
    view(world, BHP)
    monkeypatch.setattr(world.trader.client, 'end_stream', lambda contract: 1 / 0)
    world.advance(200.0)
    pulse(world)


# ── the owner's specification, with viewers coming and going ─────────────────

class PublicationWithViewers(TickerPublication):
    """Every rule and every property of the specification of published streams, and viewers beside
    them: whoever looks, and however they leave, a client that asked keeps its stream."""

    def _ended(self) -> Counter:
        """How often a viewer opened and closed each instrument, by connection."""
        return self.__dict__.setdefault('ended_by_viewers', Counter())

    # Two properties of the specification count every request a connection ever saw. A stream a
    # viewer opened and closed is one of those and is over: it is taken out of the count, and
    # nothing else is. (That no line is left is the property above them, unchanged.)
    @precondition(lambda self: getattr(self, 'up', False))
    @invariant()
    def each_instrument_was_requested_once_on_this_connection(self) -> None:
        session = self.world.gateway.session
        requested = Counter(con_id for con_id, _ in publications(session))
        requested.subtract({con_id: times for (index, con_id), times in self._ended().items() if index == session.index})
        assert +requested == Counter(self.on_this_connection.keys()) and min(requested.values(), default=0) >= 0

    @precondition(lambda self: getattr(self, 'up', False))
    @invariant()
    def each_stream_was_requested_as_it_was_asked_for(self) -> None:
        made = {con_id: how for con_id, how in publications(self.world.gateway.session) if con_id in self.on_this_connection}
        assert made == {con_id: ('delayed' if delayed else 'live') for con_id, delayed in self.on_this_connection.items()}

    @precondition(lambda self: self.up)
    @rule(con_id=st.sampled_from(sorted(INSTRUMENTS)), viewer=st.sampled_from('ab'), delayed=st.booleans())
    def a_viewer_looks_and_goes(self, con_id, viewer, delayed) -> None:
        wanted = con_id in self.on_this_connection
        before = len(self.world.gateway.session.requests)
        self.world.trader.view_contract(INSTRUMENTS[con_id], delayed, viewer)
        self.world.settle()
        assert con_id in self.world.gateway.session.streams()
        self.world.trader.release_view(con_id, viewer)
        self.world.settle()
        assert (con_id in self.world.gateway.session.streams()) is wanted
        if wanted:
            assert len(self.world.gateway.session.requests) == before, 'a viewer touched a stream somebody needs'
        else:
            self._ended()[self.world.gateway.session.index, con_id] += 1

    @precondition(lambda self: self.up)
    @rule(con_id=st.sampled_from(sorted(INSTRUMENTS)), delayed=st.booleans(), leaves=st.booleans())
    def a_client_asks_for_what_is_being_viewed(self, con_id, delayed, leaves) -> None:
        trader = self.world.trader
        if con_id not in self.on_this_connection:
            trader.view_contract(INSTRUMENTS[con_id], delayed, 'v')
            self.world.settle()
            self.on_this_connection[con_id] = delayed       # the line is there: the client's request is a repeat
            self.streamed_ever.add(con_id)
        self.a_client_asks_for_an_instrument(con_id=con_id, delayed=delayed)
        if leaves:
            trader.release_view(con_id, 'v')
            self.world.settle()

    @invariant()
    def only_what_was_asked_for_is_remembered(self) -> None:
        if getattr(self, 'world', None) is not None and self.up:
            remembered = set(self.world.trader.zmq_pubsub_published_contracts) - {0}
            assert remembered == set(self.asked), 'a viewer left something to be asked for again'


def test_the_specification_of_published_streams_holds_with_viewers_beside_it():
    run_state_machine_as_test(PublicationWithViewers, settings=settings(
        max_examples=25, stateful_step_count=25, deadline=None, suppress_health_check=list(HealthCheck),
        phases=(Phase.explicit, Phase.reuse, Phase.generate)))      # no shrinking, as in the specification


# ── the SDK's side ───────────────────────────────────────────────────────────

class _Service:
    """The trader service as subscribe_ticks sees it."""

    def __init__(self, lease=90.0, knows_views=True):
        self.calls, self.lease, self.knows_views, self.down = [], lease, knows_views, False

    def rpc(self, **_):
        return self

    def view_contract(self, contract, delayed, viewer):
        self.calls.append(('view', viewer))
        if not self.knows_views:
            raise AttributeError("RPC method 'view_contract' is not a registered @rpcmethod endpoint")
        if self.down:
            raise ConnectionError('restarting')
        return self.lease

    def release_view(self, con_id, viewer):
        self.calls.append(('release', viewer))
        return True

    def publish_contract(self, contract, delayed):
        self.calls.append(('publish', None))


def _listen(monkeypatch, service):
    mmr = object.__new__(MMR)
    monkeypatch.setattr(MMR, '_rpc', property(lambda self: service))
    mmr._resolve_contract = lambda *a, **k: BHP
    mmr._pubsub_address, mmr._pubsub_port, mmr._subscriptions = 'tcp://127.0.0.1', 1, []
    return mmr.subscribe_ticks('BHP', lambda tick: None)


def _until(condition, within=8.0):
    end = time.monotonic() + within
    while not condition() and time.monotonic() < end:
        time.sleep(0.02)
    assert condition()


def test_a_subscription_renews_its_view_and_releases_it_when_it_stops(monkeypatch):
    service = _Service(lease=0.3)
    subscription = _listen(monkeypatch, service)
    _until(lambda: len(service.calls) >= 3)
    service.down = True                                              # a restart of the service is lived through
    _until(lambda: len(service.calls) >= 5)
    service.down = False
    subscription.stop()
    assert not subscription.is_active()
    assert {name for name, _ in service.calls[:-1]} == {'view'} and service.calls[-1][0] == 'release'
    assert len({viewer for _, viewer in service.calls}) == 1


def test_a_service_from_before_views_is_asked_as_it_always_was(monkeypatch):
    service = _Service(knows_views=False)
    subscription = _listen(monkeypatch, service)
    subscription.stop()
    assert [name for name, _ in service.calls] == ['view', 'publish']


# ── who comes first (2026-12-23) ─────────────────────────────────────────────

def test_the_last_streams_are_not_a_viewers(world, monkeypatch):
    """Seventy strategies and thirty triggers had all of IB's lines, and the next strategy got no bars."""
    monkeypatch.setattr(type(world.trader), 'STREAMS_VIEWED_UP_TO', 1)
    view(world, BHP)
    with pytest.raises(ValueError, match='the last ones are for strategies and holdings'):
        view(world, AAPL)
    assert streaming(world) == {BHP.conId} and AAPL.conId not in world.trader.zmq_pubsub_published_contracts
    view(world, BHP), view(world, BHP, 'another')                                  # one that is there is seen by whoever asks
    world.trader.publish_contract(AAPL, False)
    assert streaming(world) == {BHP.conId, AAPL.conId}


@pytest.mark.parametrize('health, complete', [({'pending': 1, 'replay_required': False}, False), ({'pending': 0, 'replay_required': True}, False), ({'pending': 0, 'replay_required': False}, True)])
def test_the_status_says_whether_all_that_was_heard_of_the_orders_is_written_down(world, monkeypatch, health, complete):
    from types import SimpleNamespace
    world.settle()
    assert isinstance(world.trader.status()['order_log_complete'], bool)
    with monkeypatch.context() as patch:
        patch.setattr(world.trader, 'order_tracker', SimpleNamespace(health={'healthy': True, 'error': '', 'pending_submissions': 0, **health}))
        assert world.trader.status()['order_log_complete'] is complete              # at once: not the answer of a second ago


def test_whoever_needs_a_stream_takes_the_place_of_who_only_looks(world, monkeypatch):
    """Thirty triggers first and then seventy-one strategies: the last of them got no bars, and all thirty went on."""
    monkeypatch.setattr(type(world.trader), 'STREAMS_IN_ALL', 2)
    view(world, BHP), view(world, AAPL)
    needed = stock(272093, 'MSFT')
    world.trader.publish_contract(needed, False)
    assert streaming(world) == {AAPL.conId, needed.conId}                         # the one that was opened first has ended
    world.trader.publish_contract(needed, False)
    assert streaming(world) == {AAPL.conId, needed.conId}
    another = stock(4815747, 'NVDA')
    world.trader.publish_contract(another, False), world.trader.publish_contract(stock(756733, 'SPY'), False)
    assert streaming(world) == {needed.conId, another.conId, 756733}              # nobody who needs one is refused
