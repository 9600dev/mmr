"""A publish request that IB refuses leaves no second observer on the tick stream.

``Trader.publish_contract`` puts ONE observer on the tick stream every
published instrument shares, the first time something is published, and from
then on only asks IB for each further instrument. "The first time" is read
off the per-instrument filters: none recorded means nothing is published.

Until 2026-12-13 that was the whole rule, and it was wrong in one case
(BUG-103): the observer is subscribed BEFORE IB is asked, and a filter is
recorded only AFTER IB has answered. A request IB refuses - ib_async's own
``ConnectionError: Not connected`` on a closed socket, ``ValueError`` for a
contract with no conId - left the observer subscribed and no filter recorded,
so the next publish subscribed a second one and dropped the only reference to
the first. Each leftover observer

* puts every tick on the publisher once more (bars built from doubled ticks,
  the 1,024-slot publisher queue filling N times as fast), and
* spends one unit of the five-per-minute rebuild budget on every stream
  error - with five or more of them ONE malformed batch leaves the whole
  broadcast down until the next reconnect: every strategy blind, no bars, no
  time exits.

The repair ends the subscription the trader holds immediately before it makes
another one. It does NOT end it when the request fails, and the last section
says why: there is one state in which a subscription left by a refused
publish is all that publishes the streams still live at IB.

The system under test is the real stack of ``tests/reconnect_harness.py``:
the real ``Trader`` and its RPC method, the real ``IBAIORx``, real ib_async,
a gateway in memory. What is asserted is what reaches the publisher, what the
gateway received, and how many observers the tick stream has (in these worlds
nothing but the trader's publication subscribes to it).

The same statements for every sequence - any mix of refused and accepted
requests, drops, reconnects and chain errors - are properties of
``tests/invariants/test_ticker_publication_machine.py``.
"""
import logging

import pytest
from ib_async import Contract

from reconnect_harness import LinkWorld, stock
from trader.messaging.trader_service_api import TraderServiceApi

AAPL = stock(265598, 'AAPL')                                    # held long, USD
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')     # held short, AUD
NVDA = stock(4815747, 'NVDA')
WDS = stock(563256563, 'WDS', exchange='ASX', currency='AUD')
# What a client can ask for that ib_async will not stream: a contract with no conId.
UNQUALIFIED = Contract(secType='STK', symbol='XYZ', exchange='SMART', currency='USD')
# Eight instruments a strategy roster asks for (the measured worst case).
EIGHT = [stock(900_001 + n, f'R{n}', exchange='ASX' if n % 2 else 'SMART', currency='AUD' if n % 2 else 'USD')
         for n in range(8)]
MALFORMED_BATCH = 'not a set of tickers'


@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch)
    world.hold(AAPL, 100.0, 150.25)
    world.hold(BHP, -40.0, 45.5)
    world.start()
    yield world
    world.close()


def observers(world) -> int:
    """Observers on the tick stream. Nothing but the trader's publication
    subscribes to it in these worlds (no quote is requested)."""
    return len(world.client._contracts_source.observers)


def copies_of_one_tick(world, con_id: int) -> int:
    """IB sends one packet of prices for the instrument; how many times does
    it reach the publisher?"""
    world.publisher.clear()
    assert world.gateway.tick(con_id, bid=24.61, ask=24.63, last=24.62) == 1, 'the instrument has no one live stream'
    world.settle()
    published = world.publisher.tickers(con_id)
    assert world.publisher.tickers() == published, 'a tick was published under another instrument'
    return len(published)


def _down(world) -> None:
    world.gateway.down = True
    world.drop()
    world.settle()


def _back(world) -> None:
    world.gateway.down = False
    world.reconnected()


def _chain_error(world) -> None:
    """A malformed batch on the shared stream: terminal for the chain every
    published instrument shares; the trader rebuilds it."""
    world.ib.pendingTickersEvent.emit(MALFORMED_BATCH)
    world.settle()


# ------------------------------------------------------------ one observer, whatever was refused

def test_publishes_refused_while_the_socket_is_down_leave_one_observer_and_then_one_copy(world):
    """strategy_service asks for its instruments while the trader's socket is
    down and nothing is published yet (a trader that has just restarted)."""
    _down(world)
    for contract in (NVDA, BHP, WDS, NVDA, WDS):                # asked again every reconcile cycle
        with pytest.raises(ConnectionError):
            world.publish(contract)
        assert observers(world) <= 1, 'a refused publish left a second observer on the tick stream'
    _back(world)
    assert observers(world) == 1
    assert world.gateway.session.streams() == {NVDA.conId: 1, BHP.conId: 1, WDS.conId: 1}
    assert [copies_of_one_tick(world, contract.conId) for contract in (NVDA, BHP, WDS)] == [1, 1, 1]


def test_a_contract_refused_before_anything_is_published_leaves_one_observer_for_the_next(world):
    for _ in range(3):
        with pytest.raises(ValueError):
            world.publish(UNQUALIFIED)
        assert observers(world) <= 1
    world.publish(NVDA)
    world.publish(BHP, delayed=True)
    assert observers(world) == 1
    assert [copies_of_one_tick(world, contract.conId) for contract in (NVDA, BHP)] == [1, 1]


def test_a_refused_contract_remembered_first_leaves_one_observer_after_every_reconnect_and_rebuild(world):
    """The republish empties the filters itself, so a remembered contract
    that is refused before one succeeds is BUG-103's state again on every
    reconnect and on every rebuild after a chain error."""
    with pytest.raises(ValueError):
        world.publish(UNQUALIFIED)                              # remembered first; refused again every time
    world.publish(NVDA)
    world.publish(BHP, delayed=True)
    for round_ in range(1, 4):
        world.drop()
        world.reconnected()
        assert observers(world) == 1, f'after reconnect {round_}'
        _chain_error(world)
        assert observers(world) == 1, f'after the rebuild that followed reconnect {round_}'
        assert [copies_of_one_tick(world, contract.conId) for contract in (NVDA, BHP)] == [1, 1]
        world.advance(61)                                       # the rebuild allowance is per minute


def test_the_caller_of_a_refused_publish_is_told_what_it_was_told_before(world):
    """Nothing about the answer changes: the same exception reaches the RPC
    caller (strategy_service retries on it), the request is remembered for
    the reconnect, and the trader does not say it publishes the instrument."""
    api = TraderServiceApi(world.trader)
    with pytest.raises(ValueError, match="can't be hashed"):
        api.publish_contract(UNQUALIFIED, False)
    _down(world)
    with pytest.raises(ConnectionError, match='Not connected'):
        api.publish_contract(NVDA, False)
    assert api.get_published_contracts() == []
    assert sorted(world.trader.zmq_pubsub_published_contracts) == [0, NVDA.conId]
    _back(world)
    assert api.get_published_contracts() == [NVDA.conId]
    assert api.publish_contract(NVDA, False) is True


# ------------------------------------------------------------------------ the measured worst case

HOW_THE_REPUBLISH_IS_REFUSED = ['a chain error while the socket is down', 'a republish while the socket is down']


@pytest.mark.parametrize('how', HOW_THE_REPUBLISH_IS_REFUSED)
def test_measured_worst_case_eight_refused_republishes_then_one_stream_error_is_one_rebuild(world, caplog, how):
    """Measured on the tree before the repair, with these eight instruments:
    every request of one republish refused -> 8 observers on the tick stream;
    a good republish -> still 8, and one tick published 8 times; then ONE
    malformed batch -> the rebuild allowance of five a minute spent by that
    one error, 'Live ticker broadcast is DOWN', 0 observers, and a tick
    afterwards published 0 times while all eight streams are live at IB.

    Now: one observer throughout, the one error is one rebuild, and the
    broadcast is up - each tick once."""
    for contract in EIGHT:
        world.publish(contract, delayed=contract.currency == 'AUD')
    _down(world)
    if how == 'a chain error while the socket is down':
        _chain_error(world)                                     # the rebuild republishes: every request refused
    else:
        world.trader._republish_ticker_subscriptions()
    assert observers(world) <= 1, 'the refused republish left more than one observer'

    _back(world)                                                # the good republish
    every = {contract.conId: 1 for contract in EIGHT}
    assert world.gateway.session.streams() == every
    assert observers(world) == 1
    assert [copies_of_one_tick(world, contract.conId) for contract in EIGHT] == [1] * 8

    caplog.clear()
    with caplog.at_level(logging.ERROR):
        _chain_error(world)                                     # ONE stream error
    said = [record.getMessage() for record in caplog.records]
    assert len([line for line in said if 'ticker publish stream errored' in line]) == 1, said
    assert not [line for line in said if 'DOWN' in line], said
    assert observers(world) == 1
    assert world.gateway.session.streams() == every, 'the rebuild asked IB for a second line'
    assert [copies_of_one_tick(world, contract.conId) for contract in EIGHT] == [1] * 8
    # ... and that one error cost one rebuild of the five a minute allows: three more are each rebuilt
    for _ in range(3):
        _chain_error(world)
        assert copies_of_one_tick(world, EIGHT[0].conId) == 1
    assert world.errors == []


# ------------------------------------ under chain errors: the trader that never met a refusal

ENTERED = ['published and never refused', 'a republish refused while the socket was down',
           'a rebuild refused while the socket was down']


def _through_seven_chain_errors(directory, entered):
    """Eight instruments published as ``entered`` says. Then: a chain error;
    a minute later five more, a second apart; a publish for an instrument
    that is streaming (what `mmr listen` sends); a seventh chain error; half
    a minute of quiet; a reconnect. Copies of one tick after each step."""
    directory.mkdir()
    with pytest.MonkeyPatch.context() as monkeypatch:
        world = LinkWorld(directory, monkeypatch)
        try:
            world.start()
            for contract in EIGHT:
                world.publish(contract)
            if entered != ENTERED[0]:
                _down(world)
                if entered == 'a rebuild refused while the socket was down':
                    _chain_error(world)
                else:
                    world.trader._republish_ticker_subscriptions()
                _back(world)
            world.advance(61)                                   # whatever was rebuilt so far is a minute old
            start, seen = world.loop.time(), []

            def at(seconds, what=None):
                world.advance(start + seconds - world.loop.time())
                if what is not None:
                    what()
                seen.append(copies_of_one_tick(world, EIGHT[0].conId))

            at(0, lambda: _chain_error(world))
            for second in (61, 62, 63, 64, 65):
                at(second, lambda: _chain_error(world))
            at(65.5, lambda: world.publish(EIGHT[0]))
            at(66, lambda: _chain_error(world))
            at(96)
            world.drop()
            world.reconnected()
            at(world.loop.time() - start)
            assert world.errors == []
            return seen
        finally:
            world.close()


@pytest.mark.parametrize('entered', ENTERED[1:])
def test_under_chain_errors_a_trader_whose_requests_were_refused_is_the_trader_that_never_met_a_refusal(
        tmp_path, entered):
    """The rebuild allowance - five a minute; a sixth chain error inside the
    minute leaves the broadcast down until the next reconnect, on purpose -
    is spent per error HEARD, one per observer. With one observer, a trader
    whose republish was refused request by request goes through seven chain
    errors exactly as a trader that never met a refusal: up through the
    first six, down at the seventh (the sixth inside a minute), back at the
    reconnect.

    This is also where "the repair can only leave the feed more alive" has
    its limit, so it is written down. Measured on the tree before the repair
    for the same schedule: 0 copies at the FIRST error (eight observers heard
    it and spent the allowance), 0 through the next five (a trader with no
    observer hears nothing, so they cost it nothing), 1 after the publish
    (which subscribes again), and 1 after the seventh - its five rebuilds
    were a minute old by then. From that seventh error to the next reconnect
    the old tree published and the repaired one does not; from the first
    error to the publish, 65 seconds, the other way round. What the repaired
    trader does here is what the allowance does to every trader with one
    observer - the old tree included, when nothing was refused."""
    ordinary = _through_seven_chain_errors(tmp_path / 'ordinary', ENTERED[0])
    assert ordinary == [1, 1, 1, 1, 1, 1, 1, 0, 0, 1], (
        'the fixture: five rebuilds a minute; the sixth error in a minute leaves the broadcast down; a reconnect '
        'brings it back')
    assert _through_seven_chain_errors(tmp_path / 'refused', entered) == ordinary


# ------------------------------------------------------------- a subscription that cannot be ended

def test_a_held_subscription_that_cannot_be_ended_does_not_stop_the_publish(world):
    """Ending the previous subscription is guarded. A publish that would have
    gone through before the repair must go through after it, whatever the
    state of the thing it replaces: the instrument is asked for, and its
    ticks are published."""
    with pytest.raises(ValueError):
        world.publish(UNQUALIFIED)                              # leaves a subscription held and no filter

    class CannotBeEnded:
        def dispose(self):
            raise RuntimeError('already gone')

    world.trader.zmq_pubsub_contract_subscription = CannotBeEnded()

    assert world.publish(NVDA) is True
    assert world.gateway.session.streams() == {NVDA.conId: 1}
    assert TraderServiceApi(world.trader).get_published_contracts() == [NVDA.conId]
    world.publisher.clear()
    world.gateway.tick(NVDA.conId, bid=131.10, ask=131.14, last=131.12)
    world.settle()
    assert world.publisher.tickers(NVDA.conId), 'the publish went through and nothing is published'
    assert world.errors == []


# ------------------------------------------- the state in which a refused publish is the broadcast

def _spend_the_rebuild_allowance(world) -> None:
    """Six chain errors inside a minute: five rebuilds, and the sixth leaves
    the broadcast down for the next reconnect - deliberately (a source that
    errors on every subscribe must not spin)."""
    for _ in range(6):
        _chain_error(world)


def test_today_a_refused_publish_is_what_publishes_again_after_the_rebuild_allowance_is_spent(world):
    """Pinned by name, not endorsed.

    After the allowance is spent the trader holds no subscription and no
    filter, while every stream it asked for is still live at IB: ticks arrive
    and are published to nobody until the next reconnect. In that state the
    observer a publish subscribes carries EVERY live stream - it is not
    per-instrument - and it is subscribed before IB is asked. So a publish
    request that IB refuses brings the whole broadcast back, by accident:
    the trader then says it publishes nothing, and publishes everything.

    That is why the repair of BUG-103 does not end the subscription of a
    refused publish (the first design did: measured in this state, 0 copies
    of each tick against 1 before it - and a holding's time exits ride this
    feed). Whether the broadcast SHOULD come back here, and through what, is
    not decided anywhere; this test is where a change to it becomes visible."""
    world.publish(NVDA)
    world.publish(BHP, delayed=True)
    _spend_the_rebuild_allowance(world)
    live = {NVDA.conId: 1, BHP.conId: 1}
    assert world.gateway.session.streams() == live, 'the fixture: the streams are still live at IB'
    assert [copies_of_one_tick(world, con_id) for con_id in live] == [0, 0], 'the fixture: the broadcast is down'
    assert observers(world) == 0

    with pytest.raises(ValueError):
        world.publish(UNQUALIFIED)                              # IB refuses it; nothing is recorded as published

    assert [copies_of_one_tick(world, con_id) for con_id in live] == [1, 1]
    assert TraderServiceApi(world.trader).get_published_contracts() == []
    assert world.gateway.session.streams() == live


def test_further_refused_publishes_in_that_state_do_not_add_copies(world):
    """The same state, and what the repair changes in it: before, the second
    refused publish put every tick on the publisher twice, the third three
    times. It stays at the one copy the first one brought back - never fewer."""
    world.publish(NVDA)
    world.publish(BHP, delayed=True)
    _spend_the_rebuild_allowance(world)
    for _ in range(3):
        with pytest.raises(ValueError):
            world.publish(UNQUALIFIED)
        assert observers(world) == 1
        assert [copies_of_one_tick(world, con_id) for con_id in (NVDA.conId, BHP.conId)] == [1, 1]
    # an instrument that IS streaming, asked for again: recorded, and still one copy of everything
    assert world.publish(NVDA) is True
    assert observers(world) == 1
    assert [copies_of_one_tick(world, con_id) for con_id in (NVDA.conId, BHP.conId)] == [1, 1]
    # and the next reconnect leaves it as any reconnect does
    world.advance(61)
    world.drop()
    world.reconnected()
    assert observers(world) == 1 and world.gateway.session.streams() == {NVDA.conId: 1, BHP.conId: 1}
    assert [copies_of_one_tick(world, con_id) for con_id in (NVDA.conId, BHP.conId)] == [1, 1]
