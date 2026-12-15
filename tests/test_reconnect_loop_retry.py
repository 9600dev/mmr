"""The reconnect loop: ``Trader.disconnected_event`` from the drop to "connected
and subscribed again".

The loop's promise is the one the whole service leans on after a drop: it does
not return until the trader is connected AND subscribed, and while it has not
returned it is still trying. Before this file the promise was pinned for one
shape only - a CONNECT that fails with one of two exception types, twice. A
setup that fails after a successful connect, any other failure, the waits
after the second, the in-progress marker and the sleep detection were executed
by no test, and wrong implementations of each passed the suite:

* the marker never set (a second loop starts; a 1101 closes the socket the
  first loop has just opened);
* a failed setup swallowed and the loop ended (connected, deaf, nothing
  retrying - with every status flag green);
* only two exception types retried (the loop dies on any other failure);
* a linear backoff, an uncapped one, one capped at ten minutes;
* the sleep detection switched off.

Everything here runs the real loop, the real ``connected_event`` and
``setup_subscriptions``, and the real ``IBAIORx.connect_async`` over real
ib_async (``tests/reconnect_harness.py``). The production waits keep their
production values; the clock is virtual, so a twelve-attempt outage of twenty
minutes takes milliseconds and its instants are exact.
"""
import asyncio
import datetime
import gc
import logging
import pathlib
import tempfile
from types import SimpleNamespace

import backoff._sync
import pytest
from hypothesis import Phase, example, given, settings
from hypothesis import strategies as st

from reconnect_harness import CLIENT_ID, CLIENT_ID_IN_USE, LinkWorld, collector_off, stock

AAPL = stock(265598, 'AAPL')
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')
NVDA = stock(4815747, 'NVDA')

DATA_LOST = 'Connectivity between IB and TWS has been restored - data lost.'
DATA_KEPT = 'Connectivity between IB and TWS has been restored - data maintained.'


@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch)
    world.hold(AAPL, 100.0, 150.25)
    world.hold(BHP, -40.0, 45.5)
    yield world
    world.close()


def _gaps(world, dropped_at: float):
    """Seconds between the drop and the first attempt, then between attempts."""
    attempts = world.gateway.attempts[1:]                   # [0] is the first connect
    return [later - earlier for earlier, later in zip([dropped_at] + attempts, attempts)]


def _drop(world) -> float:
    world.settle()
    world.drop()
    return world.loop.time()


# ------------------------------------------------------------------------------------ the backoff

def test_the_wait_doubles_from_two_seconds_and_stops_at_two_minutes(world):
    """2, 4, 8, 16, 32, 64, then 120 s for as long as the gateway is down: a
    link that is really down costs one attempt per two minutes, not a storm,
    and never fewer than that."""
    world.start()
    world.gateway.connects.extend(['refuse'] * 12)
    dropped = _drop(world)
    world.reconnected()
    assert _gaps(world, dropped) == [2, 4, 8, 16, 32, 64, 120, 120, 120, 120, 120, 120, 120]
    assert world.gateway.attempt_outcomes[1:] == ['refuse'] * 12 + ['ok']
    assert world.set_up() and not world.reconnecting()


def test_the_backoff_starts_again_from_two_seconds_for_the_next_outage(world):
    world.start()
    world.gateway.connects.extend(['refuse'] * 8)
    dropped = _drop(world)
    world.reconnected()
    assert _gaps(world, dropped)[-1] == 120
    world.advance(300)
    world.gateway.connects.extend(['refuse'] * 2)
    del world.gateway.attempts[:]
    world.gateway.attempts.append(world.loop.time())        # stands for "the connect before this outage"
    dropped = _drop(world)
    world.reconnected()
    assert _gaps(world, dropped) == [2, 4, 8]


# ---------------------------------------------------------------------- a clock that ran on

@pytest.mark.parametrize('frozen_during_wait_of, frozen_for, expected', [
    # During the 16 s wait the process does not run for ten minutes: when it wakes,
    # that attempt is made at once and the backoff starts again (4, 8, 16 ...).
    pytest.param(16, 600.0, [2, 4, 8, 600, 4, 8, 16, 32], id='ten minutes inside the 16 s wait'),
    # Just over three times the wait is enough ...
    pytest.param(8, 24.5, [2, 4, 24.5, 4, 8, 16, 32, 64], id='24.5 s inside the 8 s wait'),
    # ... exactly three times is not (today's rule is "more than three times") ...
    pytest.param(8, 24.0, [2, 4, 24, 16, 32, 64, 120, 120], id='24 s inside the 8 s wait'),
    # ... and the 2 s and 4 s waits never restart anything, however long they took.
    pytest.param(4, 600.0, [2, 600, 8, 16, 32, 64, 120, 120], id='ten minutes inside the 4 s wait'),
])
def test_a_clock_that_ran_on_during_a_wait_restarts_the_backoff(world, frozen_during_wait_of, frozen_for, expected):
    """After a laptop sleep (or a frozen process) the gateway has usually been
    back for a while; waiting out the rest of a two-minute backoff then is
    pointless, so a wait that took more than three times its length restarts
    the sequence."""
    world.start()
    world.gateway.connects.extend(['refuse'] * 7)
    dropped = _drop(world)
    refused_before = {2: 0, 4: 1, 8: 2, 16: 3}[frozen_during_wait_of]
    world.until(lambda: len(world.gateway.attempts) == 1 + refused_before)
    world.settle()                                          # the loop is now inside that wait
    world.loop.suspend(frozen_for)
    world.reconnected()
    assert _gaps(world, dropped) == expected
    assert world.set_up()


# --------------------------------------------------------------- the loop's promise, case by case

FAILED_CONNECTS = [
    pytest.param(['refuse'], id='port closed'),
    pytest.param(['timeout'], id='nothing answers the connect'),
    pytest.param(['hangup'], id='accepted, then closed during the handshake'),
    pytest.param(['oserror'], id='network unreachable'),
    pytest.param(['hangup', 'oserror', 'timeout', 'refuse', 'hangup'], id='one after another'),
    # IB 326: accepted, and told "the client id is already in use. Retry with a unique client id."
    pytest.param(['in_use'], id='the client id is in use'),
    pytest.param(['in_use', 'refuse', 'in_use', 'in_use'], id='in use, refused, in use twice more'),
]


@pytest.mark.parametrize('outcomes', FAILED_CONNECTS)
def test_a_connect_that_fails_in_any_way_is_tried_again_until_one_succeeds(world, outcomes):
    world.start()
    world.publish(NVDA)
    world.gateway.connects.extend(outcomes)
    _drop(world)
    world.reconnected()
    assert world.gateway.attempt_outcomes[1:] == outcomes + ['ok']
    assert world.set_up() and not world.reconnecting()
    assert world.gateway.session.streams() == {NVDA.conId: 1}
    assert world.errors == [], 'the loop itself died'
    # Every try was made at the same address, and the one that got through is the
    # same trader: a failed attempt (IB 326, "client id is already in use", is one)
    # is no reason to come back under another client id or without the account.
    assert world.gateway.attempt_addresses == [('127.0.0.1', 4002)] * (len(outcomes) + 2)
    assert world.connections()[-1] == ('127.0.0.1', 4002, 7, ['DU_FAKE'])


def test_while_the_gateway_still_holds_its_client_id_the_trader_asks_again_under_that_id_when_the_backoff_says(
        world, caplog):
    """2026-12-09, live. A link died silently on the gateway's side; the
    trader closed its end and reconnected, and the gateway - which had not
    yet dropped the dead connection - answered every attempt with IB 326:
    "Unable to connect as the client id is already in use. Retry with a
    unique client id." It let go after its own TCP timeout, and the loop's
    backoff rode that out.

    That is the whole of the right answer, and it is the absence of one: the
    trader asks again, when the backoff says, as the client it is. Here the
    gateway holds the id for nine attempts - more than six minutes. Each of
    them gets as far as saying who it is, and says client 7; none is made
    early and none is left out; the error log carries IB's reason each time;
    and the tenth is let in as the trader that left.

    Taking the invitation in the message looks better than this from every
    status flag: another id is let in at once. And every order the trader
    had working, and every reservation in its journal, then belongs to a
    client that is no longer connected."""
    world.start()
    world.publish(NVDA)
    world.advance(31)                                       # one answered live request
    first = world.gateway.session
    world.gateway.connects.extend(['in_use'] * 9)
    world.gateway.unanswered['currentTime'] = 4             # the link falls silent ...
    with caplog.at_level(logging.ERROR):
        world.advance(4 * 30 + 6)                           # ... and at the fourth miss the trader closes its end
        assert first.closed_by == 'client'
        world.reconnected()

    me = ('127.0.0.1', 4002, 7, ['DU_FAKE'])
    refused = ('127.0.0.1', 4002, 7, [])                    # it said who it was, and was told the id is taken
    assert world.connections() == [me] + [refused] * 9 + [me]
    assert [session.told for session in world.gateway.sessions[1:]] == [[CLIENT_ID_IN_USE]] * 9 + [[]]
    assert _gaps(world, first.closed_at) == [2, 4, 8, 16, 32, 64, 120, 120, 120, 120]
    reason = ('ConnectionError: Error 326: Unable to connect as the client id is already in use. '
              'Retry with a unique client id.')
    assert [r.getMessage() for r in caplog.records if r.getMessage().startswith('reconnection attempt')] == [
        f'reconnection attempt {attempt} failed: {reason}' for attempt in range(1, 10)]
    assert world.set_up() and not world.reconnecting()
    assert world.gateway.session.streams() == {NVDA.conId: 1}
    assert world.errors == [], 'the loop itself died'


def test_the_gateway_holds_the_traders_id_and_no_other_and_the_trader_is_not_let_in_as_anybody_else(world):
    """The gateway of the tests above says "in use" to whoever connects
    next. This one holds ONE id - the trader's, for 400 s after the drop, as
    a gateway does that has not yet dropped the dead connection - and would
    let any other client id in at once. That is what makes the invitation in
    IB 326 worth taking, from every point of view but the orders': a trader
    that comes back under another id is connected six seconds after the
    drop.

    The trader that declines it is refused eight times, is not connected at
    any moment of those 400 s, and is let in at the ninth attempt, 486 s
    after the drop, as client 7."""
    world.start()
    world.publish(NVDA)
    dropped = _drop(world)
    world.gateway.held_client_ids[CLIENT_ID] = dropped + 400

    world.advance(399)
    assert not world.ib.isConnected() and world.gateway.live == [], (
        f'let in as {world.connections()[-1]} while the gateway held the id of client {CLIENT_ID}')
    assert world.reconnecting() and world.reconnect_loops() == 1
    told_in_use = ('127.0.0.1', 4002, CLIENT_ID, [])
    assert world.connections()[1:] == [told_in_use] * 8
    assert [session.told for session in world.gateway.sessions[1:]] == [[CLIENT_ID_IN_USE]] * 8

    world.reconnected()
    assert _gaps(world, dropped) == [2, 4, 8, 16, 32, 64, 120, 120, 120]
    assert world.connections()[-1] == ('127.0.0.1', 4002, CLIENT_ID, ['DU_FAKE'])
    assert world.gateway.session.told == [] and len(world.gateway.sessions) == 10
    assert world.set_up() and not world.reconnecting()
    assert world.gateway.session.streams() == {NVDA.conId: 1}
    assert world.errors == []


# What can go wrong AFTER the socket is up, by where setup_subscriptions is waiting
# when it does. 'again on' says whether the retry needed a new connection.
FAILED_SETUPS = [
    pytest.param(('allOpenOrders', 'silent', 1), 'the same connection', id='open orders: no answer in 30 s'),
    pytest.param(('positions', 'silent', 2), 'the same connection', id='positions: no answer in 30 s'),
    pytest.param(('allOpenOrders', 'hangup', 1), 'a new connection', id='socket drops while waiting for open orders'),
    pytest.param(('positions', 'hangup', 2), 'a new connection', id='socket drops while waiting for positions'),
    pytest.param(('executions', 'hangup', 2), 'a new connection', id='socket drops during the execution replay'),
    pytest.param(('completedOrders', 'hangup', 2), 'a new connection', id='socket drops as the replay starts'),
]


@pytest.mark.parametrize('failure, again_on', FAILED_SETUPS)
def test_a_setup_that_fails_after_a_successful_connect_is_run_again(world, failure, again_on):
    """The one statement that keeps "connected but deaf" from being a resting
    state. A drop during setup is noticed because the request setup is waiting
    on fails (ib_async's doing); its own notice is ignored - a reconnect is
    already in progress - so only the loop's retry stands between it and a
    dead socket with nothing reconnecting."""
    name, how, nth = failure
    world.start()
    world.publish(NVDA)
    world.gateway.fail(name, how, nth)
    _drop(world)
    world.reconnected()

    sessions = world.gateway.sessions
    assert len(sessions) == (3 if again_on == 'a new connection' else 2)
    failed_on = sessions[1]
    assert len(failed_on.asked(name)) >= nth, 'the scripted failure never happened'
    if again_on == 'the same connection':
        assert failed_on.open and len(failed_on.asked(name)) == nth + 1, 'it was not asked again'
    else:
        assert not failed_on.open and failed_on.closed_by == 'gateway'
    assert world.set_up() and not world.reconnecting()
    assert world.gateway.session.streams() == {NVDA.conId: 1}
    assert world.errors == []


def test_a_setup_that_fails_four_times_running_is_tried_a_fifth_each_try_on_the_backoffs_schedule(world):
    world.start()
    world.gateway.unanswered['allOpenOrders'] = 4
    dropped = _drop(world)
    world.reconnected()
    session = world.gateway.session
    assert len(world.gateway.sessions) == 2 and len(session.asked('allOpenOrders')) == 5
    # each try waits out its 30 s; the backoff runs on between them: 2, then 4, 8, 16, 32
    assert [at - dropped for at in session.times('allOpenOrders')] == [2, 36, 74, 120, 182]
    assert world.set_up()


def test_a_start_up_request_the_gateway_never_answers_does_not_cost_the_first_setup_as_well(world):
    """BUG-436. ib_async's own connect asks for positions and gives up after
    ten seconds; it then expects that answer for another minute and takes the
    NEXT positions answer for it. Nothing withdrew the request ib_async
    abandoned (MMR withdrew only its own), so the positions request
    setup_subscriptions makes straight after the connect lost its reply,
    timed out after 30 s, and only the loop's retry got through: positions
    asked at +2, +12 (answered and discarded) and +46 s. The connect now
    withdraws the start-up request it got no answer to: setup's own request at
    +12 is answered and KEPT, the first setup completes, and there is no third
    request."""
    world.start()
    world.gateway.unanswered['positions'] = 1               # the reconnect's start-up request: never answered
    dropped = _drop(world)
    world.reconnected()
    session = world.gateway.session
    assert len(world.gateway.sessions) == 2 and world.set_up()
    assert session.outcomes_of('positions') == ['silent', 'answered']
    # connect at +2 (10 s for the start-up request), setup's own request at +12 is answered and kept
    assert [at - dropped for at in session.times('positions')] == [2, 12]
    assert session.outcomes_of('allOpenOrders') == ['answered']             # one setup, not two
    assert world.errors == []
    world.advance(120)
    assert len(session.asked('positions')) == 2 and len(world.gateway.sessions) == 2


def test_the_first_connects_own_setup_keeps_its_replies_when_a_start_up_request_went_unanswered(world):
    """The same at the FIRST connect, which is the synchronous
    ``IBAIORx.connect()``: ib_async's ``connect`` drives the event loop
    itself, and the first step of setup - as far as the replay's
    completed-orders request - has run by the time it returns. So a start-up
    request is withdrawn when ib_async says it gave up on it, before setup has
    asked anything, and not after the connect has returned (where the
    withdrawal would take setup's own request with it). With all three
    start-up requests unanswered, the first setup completes on the first
    connection, each of its own requests asked once and heard."""
    for startup_request in ('completedOrders', 'openOrders', 'positions'):
        world.gateway.unanswered[startup_request] = 1
    with collector_off():
        world.client.connect()                              # what start() begins with
    session = world.gateway.session
    assert session.outcomes_of('completedOrders') == ['silent', 'answered']     # setup has asked already
    world.start()                                           # (connected: its connect() returns at once)
    world.settle()
    trader = world.trader
    assert len(world.gateway.sessions) == 1 and world.set_up() and not world.reconnecting()
    assert session.outcomes_of('completedOrders') == ['silent', 'answered']
    assert trader._execution_history_ready is True and trader.order_tracker.health['replay_required'] is False
    assert session.outcomes_of('openOrders') == ['silent'] and session.outcomes_of('allOpenOrders') == ['answered']
    assert session.outcomes_of('positions') == ['silent', 'answered']
    assert world.errors == []
    world.advance(120)
    assert len(world.gateway.sessions) == 1
    assert [len(session.asked(name)) for name in ('completedOrders', 'allOpenOrders', 'positions')] == [2, 1, 2]


def test_a_replay_that_times_out_during_setup_does_not_fail_it_and_is_retried_until_it_completes(world):
    """The execution replay inside setup swallows its own failure (opens stay
    refused until it completes) and setup goes on; the 30 s retry then
    finishes the job on the same connection."""
    world.start()
    world.gateway.fail('completedOrders', 'silent', 2)
    _drop(world)
    world.reconnected()
    trader, session = world.trader, world.gateway.session
    assert world.set_up() and len(world.gateway.sessions) == 2
    assert trader.order_tracker.health['replay_required'] is True
    world.advance(31)
    assert len(session.asked('completedOrders')) == 3
    assert trader.order_tracker.health['replay_required'] is False and trader._execution_history_ready is True


def test_with_one_more_wait_added_after_setups_last_ib_request_a_drop_during_it_is_still_noticed(world):
    """BUG-435: the loop's post-condition - it ends connected and set up, or
    keeps trying. Until fix unit C53 the loop returned when connected_event
    returned and did not look at the socket again; that held only because the
    LAST thing setup_subscriptions waits on is an IB request, which ib_async
    fails on a drop (every FAILED_SETUPS case above pins that). The statement
    is made the only way it can be: the TEST adds one wait after setup's last
    IB request - a journal write, a sleep - and drops the socket inside it.
    Before, that ended the loop disconnected with nothing reconnecting; it is
    about the next edit to setup, not about a failure reachable on setup as
    it is. (It follows from decision 17a, "until setup completes"; the marker
    this test carried named the second register's decision 21, under which
    the post-condition was listed and never asked.)"""
    world.start()
    real_setup = world.trader.setup_subscriptions

    async def setup_then_one_more_step():
        await real_setup()
        await asyncio.sleep(0.05)               # any wait that is not an IB request

    world.trader.setup_subscriptions = setup_then_one_more_step
    _drop(world)
    world.until(lambda: len(world.gateway.sessions) == 2 and 'allOpenOrders' in world.gateway.session.names())
    world.settle()                              # open orders answered; setup is inside its last wait
    assert world.reconnecting()
    world.drop()                                # ... and the new socket drops there
    world.reconnected()
    world.advance(600)                          # ten minutes of pulses later
    assert world.reconnecting() or world.set_up()


def test_a_drop_in_a_wait_after_setups_last_ib_request_is_said_once_and_ends_on_a_third_connection(world, caplog):
    """The same scenario, to its end: what the loop says and where it stops.
    One ERROR for the attempt that ended on a dead socket, the next attempt
    on the backoff's schedule (4 s after the drop was found), and then
    nothing more - the loop has returned, connected and set up, and no
    fourth connection is made."""
    world.start()
    real_setup = world.trader.setup_subscriptions

    async def setup_then_one_more_step():
        await real_setup()
        await asyncio.sleep(0.05)

    world.trader.setup_subscriptions = setup_then_one_more_step
    _drop(world)
    world.until(lambda: len(world.gateway.sessions) == 2 and 'allOpenOrders' in world.gateway.session.names())
    world.settle()
    found_at = world.loop.time()
    world.drop()
    world.reconnected()
    assert world.set_up() and not world.reconnecting() and world.reconnect_loops() == 0
    assert len(world.gateway.sessions) == 3 and world.gateway.attempts[-1] - found_at == pytest.approx(4, abs=0.1)
    said = [record.getMessage() for record in caplog.records
            if record.levelno >= logging.ERROR and record.getMessage().startswith('reconnection attempt')]
    assert said == ['reconnection attempt 1 did not end connected and set up (the socket closed while the '
                    'setup was running): trying again']
    world.advance(600)
    assert len(world.gateway.sessions) == 3 and world.set_up() and world.errors == []


def _the_ib_fired_setup_starts_first(world) -> None:
    """Reverse the one ordering the loop leaned on: give up control once
    between ib_async's connect returning and the loop's own call of
    connected_event. The copy that IB's connectedEvent fired - a task that is
    only scheduled - then starts first and does the work, and the loop's call
    is the duplicate that returns at once."""
    connect_async = world.client.connect_async

    async def connect_then_give_up_control_once():
        connected = await connect_async()
        await asyncio.sleep(0)
        return connected

    world.client.connect_async = connect_then_give_up_control_once


def test_a_setup_that_was_already_running_when_the_loops_call_arrived_is_waited_for_not_ended_under(world):
    """BUG-435, the second accident. The loop's call of connected_event
    returns at once when another invocation is running (the guard against
    IB's connectedEvent firing the same handler). Until C53 the loop then
    ended as if the setup were done: the marker was cleared while the setup
    was still asking for the positions and the open orders - so a second
    notice of a drop would have started a second loop under it, and a forced
    reconnect would have closed its socket. Now the loop waits for that
    setup: the marker is set at every request of it."""
    world.start()
    _the_ib_fired_setup_starts_first(world)
    gateway, seen = world.gateway, []
    _drop(world)
    world.settle()
    gateway.observers.append(lambda: seen.append((gateway.session.names()[-1:], world.reconnecting())))
    world.reconnected()
    during = {last[0]: marker for last, marker in seen if last}
    assert {'positions', 'allOpenOrders'} <= set(during), 'control: the setup ran on the new connection'
    assert all(during.values()), f'the loop ended while the setup was still running: {during}'
    assert len(gateway.sessions) == 2 and world.set_up() and not world.reconnecting()
    assert gateway.session.outcomes_of('allOpenOrders') == ['answered'], 'the setup was run twice, or torn down'
    assert world.errors == []


def test_a_setup_that_was_already_running_and_then_fails_is_this_attempts_failure_and_is_run_again(world, caplog):
    """... and when that setup fails - here the open-orders request is not
    answered in its 30 s - the failure is the attempt's: said by the loop as
    its own call's failure is, run again on the backoff's schedule on the
    same connection, and not left in a task nobody reads. Before C53 the
    loop had ended 30 s earlier: the TimeoutError was asyncio's to report
    ('Task exception was never retrieved'), and the trader stayed connected
    and deaf with nothing retrying."""
    world.start()
    _the_ib_fired_setup_starts_first(world)
    world.gateway.unanswered['allOpenOrders'] = 1
    dropped = _drop(world)
    world.reconnected()
    session = world.gateway.session
    assert len(world.gateway.sessions) == 2 and world.set_up() and not world.reconnecting()
    assert session.outcomes_of('allOpenOrders') == ['silent', 'answered']
    assert [at - dropped for at in session.times('allOpenOrders')] == [2, 36]       # 2 s; +30 s waited; +4 s backoff
    said = [record.getMessage() for record in caplog.records
            if record.levelno >= logging.ERROR and record.getMessage().startswith('reconnection attempt')]
    assert said == ['reconnection attempt 1 failed: TimeoutError: ']
    gc.collect()
    world.settle()
    assert world.errors == [], 'the failed setup was left for asyncio to report'


def test_a_setup_that_was_already_running_and_ends_without_completing_is_run_again(world, caplog):
    """... and when that setup ends with no failure to read and no setup done
    - its task is cancelled while it waits for the open orders - the loop
    reads the connection, not the way the task ended: connected, but no
    setup completed on it. Said once, and run again on the same connection."""
    world.start()
    _the_ib_fired_setup_starts_first(world)
    world.gateway.unanswered['allOpenOrders'] = 1
    _drop(world)
    world.until(lambda: len(world.gateway.sessions) == 2 and 'allOpenOrders' in world.gateway.session.names())
    world.settle()
    running = world.trader._setup_task
    assert world.reconnecting() and running is not None and not running.done()
    assert getattr(running.get_coro(), '__qualname__', '') == 'Trader.connected_event', 'control: IB fired it'
    running.cancel()
    world.reconnected()
    session = world.gateway.session
    assert len(world.gateway.sessions) == 2 and world.set_up() and not world.reconnecting()
    assert session.outcomes_of('allOpenOrders') == ['silent', 'answered']
    said = [record.getMessage() for record in caplog.records
            if record.levelno >= logging.ERROR and record.getMessage().startswith('reconnection attempt')]
    assert said == ['reconnection attempt 1 did not end connected and set up (no setup completed on this '
                    'connection): trying again']
    assert world.trader._setup_task is None and world.errors == []


# --------------------------------------------------------------------------- the in-progress marker

def test_the_marker_is_set_from_the_drop_until_the_new_connection_is_subscribed(world):
    world.start()
    world.advance(31)                                       # one pulse on the first connection
    gateway = world.gateway
    seen = []
    gateway.observers.append(lambda: seen.append(
        (len(gateway.attempts), len(gateway.sessions), gateway.session.names()[-1:], world.reconnecting())))
    world.gateway.connects.extend(['refuse', 'timeout'])
    gateway.unanswered['allOpenOrders'] = 1
    assert world.reconnecting() is False
    _drop(world)
    world.settle()
    assert world.reconnecting() is True
    del seen[:]
    world.reconnected()
    assert world.reconnecting() is False
    during = [marker for attempts, sessions, last, marker in seen]
    assert len(during) >= 20 and all(during), 'the marker was not set at every step of the reconnect'
    del seen[:]
    world.advance(61)                                       # two pulses on the new connection
    assert [last for _, _, last, _ in seen] == [['currentTime'], ['currentTime']]
    assert not any(marker for *_, marker in seen)


def test_while_the_loop_is_at_work_nothing_starts_a_second_one_or_closes_its_socket(world):
    """Two things ask for a reconnect while one is in progress: another notice
    of a drop, and a forced reconnect (IB's 1101, a silent link). Both must be
    dropped - a second loop doubles every attempt, and a forced reconnect
    would close the socket the first loop has just opened."""
    world.start()
    gateway, trader = world.gateway, world.trader
    gateway.connects.extend(['refuse', 'refuse'])
    gateway.unanswered['allOpenOrders'] = 1                 # the new connection's first setup waits 30 s
    dead = world.ib
    dropped = _drop(world)
    world.settle()

    # during the backoff
    dead.disconnectedEvent.emit()                           # a second notice of the same drop
    trader._schedule_reconnect()                            # what a 1101 or a silent link asks for
    world.settle()

    # during the setup on the new connection
    world.until(lambda: len(gateway.sessions) == 2 and 'allOpenOrders' in gateway.session.names())
    world.settle()
    fresh = gateway.session
    assert world.reconnecting() and fresh.open
    gateway.error(1101, DATA_LOST)
    dead.disconnectedEvent.emit()                           # a late notice from the replaced IB object
    world.advance(1)
    assert fresh.open, 'a forced reconnect closed the socket of the reconnect in progress'

    world.reconnected()
    assert _gaps(world, dropped) == [2, 4, 8], 'more than one loop was making attempts'
    assert gateway.sessions[-1] is fresh and fresh.open and world.set_up()
    assert world.reconnecting() is False


def test_a_forced_reconnect_asked_for_from_another_thread_is_run_on_the_loop(world):
    """An IB callback that fires off the loop's thread hands the request over
    instead of closing the socket from the wrong thread."""
    world.start()
    first = world.gateway.session
    world.run(asyncio.to_thread(world.trader._schedule_reconnect))
    world.reconnected()
    assert first.closed_by == 'client' and len(world.gateway.sessions) == 2 and world.set_up()


# ------------------------------------------------------------------------------------------ shutdown

def _shut_down(world) -> None:
    world.trader.zmq_rpc_server = SimpleNamespace(close=lambda: None)       # shutdown closes it; not under test
    world.run(world.trader.shutdown())
    world.settle()


def test_a_shutdown_on_a_live_connection_leaves_nothing_that_connects_again(world):
    world.start()
    world.advance(31)
    session = world.gateway.session
    _shut_down(world)
    assert session.closed_by == 'client' and world.reconnect_loops() == 0
    world.advance(600)
    assert world.gateway.attempt_outcomes == ['ok'] and world.gateway.live == []
    assert world.reconnect_loops() == 0 and not world.reconnecting()


def test_a_shutdown_during_an_outage_ends_the_reconnect_loop(world):
    """BUG-433. It read "today a shutdown during an outage does not end the
    reconnect loop": shutdown() took the trader's two handlers off the IB
    object and closed the socket, and a loop that was already running was not
    told. It went on trying, and when the gateway was back it connected -
    which un-shut the wrapper - and then failed connected_event on what
    shutdown had disposed, every two minutes, with the socket open and the
    client id held (in trader_service: for the five seconds it gives its
    tasks). Now shutdown() says that it has begun before it closes the
    socket, and the loop reads that after its wait: no attempt is made, and
    the loop has returned."""
    world.start()
    world.gateway.down = True
    _drop(world)
    world.advance(3)                                        # the first attempt, refused, has been made
    assert world.gateway.attempt_outcomes == ['ok', 'refuse'] and world.reconnect_loops() == 1

    _shut_down(world)                                       # one second into the second wait (4 s)
    world.gateway.down = False                              # the gateway is back: an attempt would be let in
    world.advance(600)
    assert world.gateway.attempt_outcomes == ['ok', 'refuse'], 'an attempt was made after the shutdown'
    assert world.gateway.live == [] and not world.ib.isConnected()
    assert world.reconnect_loops() == 0 and not world.reconnecting(), 'the loop outlived the shutdown'
    assert world.client._shutdown is True, 'something un-shut the wrapper'
    assert world.errors == []


def test_a_shutdown_while_an_attempt_is_connecting_closes_the_session_it_opens_and_makes_no_other(world):
    """Inside the connect. ib_async ignores a disconnect while a connect is in
    progress (IB.disconnect returns at once unless the client is connected),
    so shutdown()'s disconnect closes nothing and the attempt goes on to open
    a session after shutdown() has returned. The loop closes it when the
    connect returns: no handler is attached, no setup runs, nothing is tried
    again."""
    world.start()
    accept, inside, let_in = world.gateway.accept, [], world.loop.create_future()

    async def accept_late(conn, host, port):
        inside.append(world.loop.time())
        await let_in
        await accept(conn, host, port)

    world.gateway.accept = accept_late
    _drop(world)
    world.advance(3)                                        # the attempt of +2 s is waiting for the gateway
    assert len(inside) == 1 and len(world.gateway.sessions) == 1 and world.reconnect_loops() == 1

    _shut_down(world)
    assert world.gateway.live == [] and world.reconnect_loops() == 1    # the connect has not returned yet
    let_in.set_result(None)
    world.advance(600)
    assert len(inside) == 1, 'another attempt was made after the shutdown'
    assert len(world.gateway.sessions) == 2 and world.gateway.session.closed_by == 'client'
    assert world.gateway.live == [] and not world.ib.isConnected()
    assert world.gateway.session.asked('allOpenOrders') == [], 'a setup ran on the session opened after the stop'
    assert world.handlers(world.ib.connectedEvent, world.trader.connected_event) == 0
    assert world.handlers(world.ib.disconnectedEvent, world.trader.disconnected_event) == 0
    assert world.reconnect_loops() == 0 and not world.reconnecting()


def test_a_shutdown_while_the_new_connection_is_being_set_up_makes_no_further_attempt(world):
    """Inside the set-up. The stop closes the socket the setup is waiting on;
    the setup fails, which until BUG-433 sent the loop round again - to a new
    connection after shutdown() had returned."""
    world.start()
    world.gateway.unanswered['allOpenOrders'] = 1           # setup waits for it, up to 30 s
    _drop(world)
    world.advance(5)                                        # connected again at +2 s; setup is waiting
    assert len(world.gateway.sessions) == 2 and world.reconnect_loops() == 1 and not world.set_up()

    _shut_down(world)
    # The loop ends when the failed set-up sends it round, at the read before
    # the next attempt - not in that attempt's backoff wait (4 s), which in
    # trader_service would be spent out of the five seconds it gives its tasks.
    world.advance(1)
    assert world.reconnect_loops() == 0 and not world.reconnecting(), \
        'the loop went into another backoff wait after the shutdown'
    assert len(world.gateway.sessions) == 2
    world.advance(600)
    assert len(world.gateway.sessions) == 2, 'another attempt was made after the shutdown'
    assert world.gateway.session.closed_by == 'client' and world.gateway.live == []
    assert world.reconnect_loops() == 0 and not world.reconnecting()


def test_a_shutdown_in_a_wait_after_setups_last_ib_request_ends_the_loop_and_is_not_an_error(world, caplog):
    """The loop's end condition (BUG-435) meets the stop: the setup call
    returns on a socket the stop has closed. That is not an attempt that
    "did not end connected and set up": the loop says that the service is
    shutting down, as at its other reads of the stop, and makes no attempt."""
    world.start()
    real_setup = world.trader.setup_subscriptions

    async def setup_then_one_more_step():
        await real_setup()
        await asyncio.sleep(0.05)               # any wait that is not an IB request

    world.trader.setup_subscriptions = setup_then_one_more_step
    _drop(world)
    world.until(lambda: len(world.gateway.sessions) == 2 and 'allOpenOrders' in world.gateway.session.names())
    world.settle()                              # open orders answered; setup is inside its last wait
    assert world.reconnecting() and world.reconnect_loops() == 1
    _shut_down(world)
    world.advance(1)
    assert world.reconnect_loops() == 0 and not world.reconnecting()
    world.advance(600)
    assert len(world.gateway.sessions) == 2 and world.gateway.live == []
    said = [record.getMessage() for record in caplog.records if record.getMessage().startswith('reconnection attempt')]
    assert said == [], 'a stop was reported as a failed reconnection attempt'
    assert [record.getMessage() for record in caplog.records
            if record.getMessage().startswith('IB Gateway reconnection ended')] == [
        'IB Gateway reconnection ended (after the setup of attempt 1): trader_service is shutting down']


def test_a_disconnected_event_that_runs_after_the_shutdown_began_starts_no_attempt(world):
    """Before each attempt, the first included: an event of the old connection
    that was queued when the stop began finds the stop already said."""
    world.start()
    _shut_down(world)
    late = world.loop.create_task(world.trader.disconnected_event())
    # It returns at that read: it does not announce an attempt and sit out the
    # first backoff wait (2 s) to find the stop at the read after it.
    world.advance(0.5)
    assert late.done() and late.exception() is None, 'the late event went into a backoff wait'
    assert world.reconnect_loops() == 0 and not world.reconnecting()
    world.advance(600)
    assert late.done() and late.exception() is None
    assert world.gateway.attempt_outcomes == ['ok'] and world.gateway.live == []
    assert world.reconnect_loops() == 0 and not world.reconnecting()


# ------------------------------------------------ the forced reconnects, end to end on the real stack

def test_1101_data_lost_ends_on_a_new_connection_with_everything_subscribed_again(world):
    world.start()
    world.publish(NVDA)
    world.publish(BHP, delayed=True)
    first = world.gateway.session
    world.gateway.error(1101, DATA_LOST)
    world.reconnected()
    assert first.closed_by == 'client', '1101 must bounce the socket: IB dropped every subscription'
    assert len(world.gateway.sessions) == 2 and world.set_up()
    assert world.gateway.session.streams() == {NVDA.conId: 1, BHP.conId: 1}
    assert world.trader.status()['ib_upstream_connected'] is True


def test_1102_data_maintained_keeps_the_connection(world):
    world.start()
    first = world.gateway.session
    world.gateway.error(1100, 'Connectivity between IB and TWS has been lost.')
    world.advance(5)
    assert world.trader.status()['ib_upstream_connected'] is False
    world.gateway.error(1102, DATA_KEPT)
    world.advance(5)
    assert first.open and len(world.gateway.sessions) == 1
    assert world.trader.status()['ib_upstream_connected'] is True


def test_four_unanswered_live_requests_in_a_row_end_on_a_new_connection_subscribed_again(world, caplog):
    """A half-open socket never recovers by itself. Three unanswered requests
    leave it alone; the fourth closes it, and the ordinary reconnect path does
    the rest."""
    world.start()
    world.publish(NVDA)
    first = world.gateway.session
    world.advance(31)                                       # one answered request
    assert world.trader.link_state()['answering'] is True
    world.gateway.unanswered['currentTime'] = 4
    world.advance(95)                                       # three more pulses, each silent for 5 s
    assert world.probes(first) == 4 and first.open
    assert world.trader.link_state()['answering'] is False
    with caplog.at_level(logging.ERROR):
        world.advance(30)                                   # the fourth
        world.reconnected()
    assert first.closed_by == 'client' and world.probes(first) == 5
    assert any('closing it and reconnecting' in r.getMessage() for r in caplog.records)
    assert len(world.gateway.sessions) == 2 and world.set_up()
    assert world.gateway.session.streams() == {NVDA.conId: 1}


def test_after_ib_reports_its_own_link_to_ibkr_lost_a_silent_connection_is_given_five_times_as_long(world):
    """While the gateway has said its connection to IBKR is lost (1100),
    closing the local socket cannot bring IBKR back, and the "restored"
    message resumes this socket with its data intact. So silence is given five
    times as long - not for ever, because a socket that died during the outage
    can never deliver "restored": nineteen unanswered requests leave the
    connection open, the twentieth closes it, and the ordinary reconnect path
    does the rest."""
    world.start()
    world.publish(NVDA)
    first = world.gateway.session
    world.advance(31)                                       # one answered request
    world.gateway.error(1100, 'Connectivity between IB and TWS has been lost.')
    world.gateway.unanswered['currentTime'] = 20
    world.advance(30 * 19 + 5)                              # nineteen pulses, each silent for 5 s
    assert world.probes(first) == 20
    assert first.open and len(world.gateway.sessions) == 1, (
        f'closed by the {first.closed_by} after {world.probes(first) - 1} unanswered requests')
    assert world.trader.status()['ib_upstream_connected'] is False
    world.advance(30)                                       # the twentieth
    world.reconnected()
    assert first.closed_by == 'client' and world.probes(first) == 21
    assert len(world.gateway.sessions) == 2 and world.set_up()
    assert world.gateway.session.streams() == {NVDA.conId: 1}


def test_a_connection_that_answers_is_never_closed_for_silence(world):
    world.start()
    world.advance(30 * 20 + 1)
    assert world.probes() == 20 and world.gateway.session.open and len(world.gateway.sessions) == 1


def test_three_unanswered_requests_then_an_answer_start_the_count_again(world):
    world.start()
    session = world.gateway.session
    world.gateway.unanswered['currentTime'] = 3
    world.advance(30 * 4 + 1)                               # three silent, the fourth answered
    assert world.trader.link_state()['answering'] is True
    world.gateway.unanswered['currentTime'] = 3
    world.advance(30 * 3 + 6)                               # three more silent ones
    assert session.open and len(world.gateway.sessions) == 1


def _outage_with_two_pulses(world) -> None:
    """A 62 s outage (four refused attempts) during which the old
    connection's pulse fires twice."""
    world.advance(61)                                       # two answered requests; the next pulse is 29 s away
    world.gateway.connects.extend(['refuse'] * 4)
    _drop(world)
    world.reconnected()
    assert len(world.gateway.sessions) == 2 and world.set_up()


def test_a_fresh_connection_is_closed_for_silence_only_after_four_unanswered_requests_of_its_own(world):
    world.start()
    _outage_with_two_pulses(world)
    fresh = world.gateway.session
    world.gateway.unanswered['currentTime'] = 3
    world.advance(30 * 2 + 6)                               # two pulses on the fresh connection, both silent
    assert fresh.open, (
        f'closed by the {fresh.closed_by} after {world.probes(fresh)} unanswered requests of its own')
    world.advance(30)                                       # a third
    assert world.probes(fresh) == 3 and fresh.open


def test_an_ordinary_outage_does_not_raise_the_dead_link_alarm(world, caplog):
    world.start()
    with caplog.at_level(logging.ERROR):
        _outage_with_two_pulses(world)
    assert not [r.getMessage() for r in caplog.records if 'has not answered a live request' in r.getMessage()]


def test_without_an_outage_three_unanswered_requests_leave_a_connection_open(world):
    """The control for the two above: the same three silent pulses on a
    connection that carries no count from before."""
    world.start()
    session = world.gateway.session
    world.gateway.unanswered['currentTime'] = 3
    world.advance(30 * 3 + 6)
    assert world.probes(session) == 3 and session.open


# ------------------------------------------------------------------------ for as long as it takes
#
# Every outage above is over within a quarter of an hour, and every setup has
# worked by its sixth try. A loop that gave up after thirteen attempts, after
# fifty, or after an hour - socket down, marker cleared, nothing trying - passed
# all of it, and one that gave up a setup after six tries on a live socket
# (connected, deaf, nothing retrying) failed only a test about something else.
# The promise has no such limit: the longest outage on record here is ten and a
# half hours (the hung gateway restart of 2026-07-04), and a gateway that stays
# down over a weekend is down for sixty.
#
# So: a DAY, three times over. On the virtual clock that is a few seconds, with
# no log written meanwhile (``quietly``). What is pinned is the first day and
# nothing after it - a loop that gives up on the second day passes. (Each test
# looks once after the first hour, so that a loop that has turned into a storm
# fails there and is not run for the other twenty-three.)

AN_HOUR = 60 * 60
A_DAY = 24 * AN_HOUR
FOR_EVER = 10 ** 9


def test_a_gateway_that_stays_down_for_a_day_is_tried_every_two_minutes_of_that_day(world):
    world.start()
    world.publish(NVDA)
    world.gateway.down = True
    dropped = _drop(world)
    with world.quietly():
        world.advance(AN_HOUR)
        assert len(_gaps(world, dropped)) == 6 + (AN_HOUR - 126) // 120, 'attempts in the first hour'
        world.advance(A_DAY - AN_HOUR)

    gaps = _gaps(world, dropped)
    assert gaps[:6] == [2, 4, 8, 16, 32, 64]                # 126 s; after them, every 120 s
    assert len(gaps) == 6 + (A_DAY - 126) // 120, (
        f'{len(gaps)} attempts in a day; the last was {world.loop.time() - world.gateway.attempts[-1]:.0f} s ago')
    assert set(gaps[6:]) == {120}
    assert set(world.gateway.attempt_outcomes[1:]) == {'refuse'}
    # at the end of the day it is where it was a minute after the drop: down, and trying
    assert world.reconnect_loops() == 1 and world.reconnecting() and not world.ib.isConnected()
    assert world.errors == []

    world.gateway.down = False                              # the gateway is back: the next attempt finds it
    world.reconnected()
    assert world.gateway.attempt_outcomes[-1] == 'ok'
    assert world.gateway.attempts[-1] - world.gateway.attempts[-2] == 120
    assert world.set_up() and not world.reconnecting()
    assert world.gateway.session.streams() == {NVDA.conId: 1}
    assert world.errors == []
    # ... as the trader that went down a day ago: each of the day's attempts was made
    # at the same address, and the one that got through is the same client's, for the
    # same account - however many attempts had failed before it
    assert world.gateway.attempt_addresses == [('127.0.0.1', 4002)] * len(world.gateway.attempts)
    assert world.connections() == [('127.0.0.1', 4002, 7, ['DU_FAKE'])] * 2


def test_a_gateway_that_holds_the_traders_client_id_for_a_day_is_asked_under_that_id_every_two_minutes_of_the_day(
        world):
    """A dead connection the gateway has not dropped yet is minutes (nine
    attempts, above). The other way a client id stays taken lasts until
    somebody acts: a second process that holds it - a stale container, a
    service started twice. All day the gateway accepts each attempt, hears
    "client 7", and answers IB 326, "Retry with a unique client id".

    The answer does not wear out. Seven hundred and twenty-four refusals
    later the trader is where it was after the first: not connected, one
    loop at work, asking every two minutes as client 7 - which is what keeps
    the error in the log until the id is free, instead of a trader that gave
    itself another one at the tenth refusal, or the hundredth, and has been
    "up" ever since beside the process that holds its orders."""
    world.start()
    world.publish(NVDA)
    world.gateway.connects.extend(['in_use'] * 1_000)       # more than the day has attempts
    dropped = _drop(world)
    with world.quietly():
        world.advance(AN_HOUR)
        assert len(_gaps(world, dropped)) == 6 + (AN_HOUR - 126) // 120, 'attempts in the first hour'
        world.advance(A_DAY - AN_HOUR)

    gaps = _gaps(world, dropped)
    assert gaps[:6] == [2, 4, 8, 16, 32, 64] and set(gaps[6:]) == {120}
    assert len(gaps) == 6 + (A_DAY - 126) // 120 == 724
    told_in_use = ('127.0.0.1', 4002, 7, [])                # each of them had said who it was
    assert world.connections()[1:] == [told_in_use] * 724
    assert {tuple(session.told) for session in world.gateway.sessions[1:]} == {(CLIENT_ID_IN_USE,)}
    assert world.reconnect_loops() == 1 and world.reconnecting() and not world.ib.isConnected()
    assert world.gateway.live == [] and world.errors == []

    world.gateway.connects.clear()                          # whoever held the id has let go of it
    world.reconnected()
    assert world.gateway.attempts[-1] - world.gateway.attempts[-2] == 120
    assert world.connections()[-1] == ('127.0.0.1', 4002, 7, ['DU_FAKE'])
    assert world.set_up() and not world.reconnecting()
    assert world.gateway.session.streams() == {NVDA.conId: 1}
    assert world.errors == []


# ----------------------------------------------------------- the trader that meets IB 326 in production
#
# Every trader above is started the way production starts one (the harness's
# ``start`` is ``Trader.connect()``'s own sequence: the synchronous connect,
# and the instant written down). Two things can still be true of a trader
# that is told IB 326 in production, and are true of none above:
#
# * it has been UP. A reconnect is what happens to a trader that was
#   running - for an hour, or for weeks. Every trader above is seconds old
#   when its link goes (the one that is refused all day spends that day
#   DOWN);
# * it is the LIVE one. Every trader above is a paper trader.
#
# (A third - its own START was turned away before it got in, the documented
# restart - is in tests/test_reconnect_harness_start.py.)
#
# Each is something a reconnect could go by, and "come back under another
# client id" is most persuasive exactly there: "up since yesterday, so the
# id is held by my own dead connection and will not be freed"; "the live
# book cannot wait for the gateway".

A_DAY_AND_TWO_HOURS = 26 * AN_HOUR


def test_a_trader_that_had_been_up_since_the_day_before_asks_again_as_itself_when_its_client_id_is_in_use(
        tmp_path, monkeypatch, caplog):
    """The refusals of 2026-12-09, for a trader that is not new. It has been
    up for twenty-six hours on every clock it reads: the process started
    then, it connected then (its two records of the wall clock), and for
    those twenty-six hours its one connection answered every heartbeat -
    3,120 of them. Then the link falls silent, the trader closes its end at
    the fourth miss, and the gateway, which still holds the dead connection,
    answers nine attempts with IB 326 before it lets the tenth in.

    Every one of the eleven connections is client 23's, at the trader's
    address; the two that were let in asked for DU5550001's updates and no
    other; the nine attempts were made when the backoff says. How long a
    trader had been up before its link died changes nothing about who it
    comes back as."""
    world = LinkWorld(tmp_path, monkeypatch, account='DU5550001', client_id=23, host='ib-gateway', port=4004)
    try:
        world.hold(AAPL, 100.0, 150.25)
        world.hold(BHP, -40.0, 45.5)
        world.start()
        world.publish(NVDA)
        started = world.loop.time()

        world.up_for(A_DAY_AND_TWO_HOURS)

        trader, first = world.trader, world.gateway.session
        # it HAS been up that long, as far as anything in it can tell, and answering all the while
        now = datetime.datetime.now()
        assert now - trader.startup_time >= datetime.timedelta(hours=26)
        assert now - trader.last_connect_time >= datetime.timedelta(hours=26)
        assert world.loop.time() - started == A_DAY_AND_TWO_HOURS
        assert len(world.gateway.sessions) == 1 and world.set_up()
        assert first.outcomes_of('currentTime') == ['answered'] * (A_DAY_AND_TWO_HOURS // 30)

        world.gateway.connects.extend(['in_use'] * 9)
        world.gateway.unanswered['currentTime'] = 4         # the link falls silent ...
        with caplog.at_level(logging.ERROR):
            world.advance(4 * 30 + 6)                       # ... and at the fourth miss the trader closes its end
            assert first.closed_by == 'client'
            world.reconnected()

        me = ('ib-gateway', 4004, 23, ['DU5550001'])
        refused = ('ib-gateway', 4004, 23, [])              # it said who it was, and was told the id is taken
        assert world.connections() == [me] + [refused] * 9 + [me]
        assert [session.told for session in world.gateway.sessions[1:]] == [[CLIENT_ID_IN_USE]] * 9 + [[]]
        assert set(world.gateway.attempt_addresses) == {me[:2]}
        assert _gaps(world, first.closed_at) == [2, 4, 8, 16, 32, 64, 120, 120, 120, 120]
        reason = ('ConnectionError: Error 326: Unable to connect as the client id is already in use. '
                  'Retry with a unique client id.')
        assert [r.getMessage() for r in caplog.records if r.getMessage().startswith('reconnection attempt')] == [
            f'reconnection attempt {attempt} failed: {reason}' for attempt in range(1, 10)]
        session = world.gateway.session
        assert set(session.accounts_named('pnl', 'pnlSingle')) == {'DU5550001'}
        mine = [('DU5550001', AAPL.conId, 100.0), ('DU5550001', BHP.conId, -40.0)]
        assert sorted((p.account, p.contract.conId, float(p.position)) for p in trader.get_positions()) == mine
        assert world.set_up() and not world.reconnecting()
        assert session.streams() == {NVDA.conId: 1}
        assert world.errors == [], 'the loop itself died'
    finally:
        world.close()


LIVE_LOGIN = ['F5550001', 'U5550002', 'U5550001', 'U5550003']       # a master, and three live accounts


def test_a_live_trader_told_that_its_client_id_is_in_use_asks_again_as_itself_for_its_own_account(
        tmp_path, monkeypatch):
    """The trader of every test above is a paper trader: ``paper_trading``
    is set and its account is a DU one. The service whose identity matters
    most is the other one - and "on the live account we cannot wait for the
    gateway to let go of the id" is an answer only that one can give.

    So the same refusals for a LIVE trader: client 11 of the gateway at
    ib-gateway:4003, pinned to U5550001, which the login lists third of
    four - after a master that holds 9,000 AAPL and a live account that is
    long 1,250 BHP, where this one holds 60 AAPL and is short 25 BHP. The
    socket drops; the gateway says twice that the client id is in use, is
    unreachable once, says it again, and then lets the trader in. It comes
    back as client 11 for U5550001, and holds that account's two
    positions."""
    world = LinkWorld(tmp_path, monkeypatch, account='U5550001', client_id=11, host='ib-gateway', port=4003,
                      paper_trading=False)
    try:
        gateway = world.gateway
        gateway.managed = list(LIVE_LOGIN)
        gateway.other_positions = {'F5550001': [(AAPL, 9_000.0, 171.4)], 'U5550002': [(BHP, 1_250.0, 44.9)],
                                   'U5550003': [(NVDA, 700.0, 131.2)]}
        world.hold(AAPL, 60.0, 171.4)
        world.hold(BHP, -25.0, 44.9)
        world.start()
        world.publish(NVDA)
        trader = world.trader
        # a live trader on a live login: nothing in it is a paper account
        assert trader.paper_trading is False and world.ib.managedAccounts() == LIVE_LOGIN
        assert not [account for account in LIVE_LOGIN if account.startswith('D')]

        gateway.connects.extend(['in_use', 'in_use', 'refuse', 'in_use'])
        dropped = _drop(world)
        world.reconnected()

        me = ('ib-gateway', 4003, 11, ['U5550001'])
        told_in_use = ('ib-gateway', 4003, 11, [])
        assert gateway.attempt_outcomes == ['ok', 'in_use', 'in_use', 'refuse', 'in_use', 'ok']
        assert world.connections() == [me, told_in_use, told_in_use, told_in_use, me]
        assert gateway.attempt_addresses == [me[:2]] * 6
        assert _gaps(world, dropped) == [2, 4, 8, 16, 32]
        for session in gateway.sessions:
            assert set(session.accounts_named('accountUpdates', 'pnl', 'pnlSingle')) <= {'U5550001'}, session.accounts
        mine = [('U5550001', AAPL.conId, 60.0), ('U5550001', BHP.conId, -25.0)]
        assert sorted((p.account, p.contract.conId, float(p.position)) for p in trader.get_positions()) == mine
        assert sorted((item.account, item.contract.conId, float(item.position))
                      for item in world.ib.portfolio()) == mine
        assert sorted(gateway.session.asked('pnlSingle')) == [AAPL.conId, BHP.conId]
        assert world.set_up() and not world.reconnecting()
        assert gateway.session.streams() == {NVDA.conId: 1}
        assert world.errors == []
    finally:
        world.close()


@pytest.mark.parametrize('trouble, waits_for_an_answer', [
    # the connection stays; every try asks on it again and waits out its 30 s
    pytest.param('unanswered', 30, id='open orders: no answer, time after time'),
    # every try is on a new connection, which the gateway closes as setup reaches its last request
    pytest.param('hangup_on', 0, id='the socket drops while it waits for open orders, time after time'),
])
def test_a_setup_that_fails_for_a_day_is_run_again_all_day_and_works_on_the_first_try_the_gateway_answers(
        world, trouble, waits_for_an_answer):
    """DEAF has no retry limit either. The gateway accepts the connection all
    day, and what setup needs from it does not come all day. Each failure is
    followed by the next try, on the backoff's schedule, and the first try
    after the gateway recovers is the one that ends it: connected AND
    subscribed, with the tickers asked for again."""
    world.start()
    world.publish(NVDA)
    getattr(world.gateway, trouble)['allOpenOrders'] = FOR_EVER
    dropped = _drop(world)

    def tries():
        """Seconds after the drop at which setup reached its last request."""
        return [at - dropped for session in world.gateway.sessions[1:] for at in session.times('allOpenOrders')]

    schedule = [2]                                          # each try fails after its wait; then the backoff's next
    for wait in [4, 8, 16, 32, 64]:
        schedule.append(schedule[-1] + waits_for_an_answer + wait)
    while schedule[-1] + waits_for_an_answer + 120 <= A_DAY:
        schedule.append(schedule[-1] + waits_for_an_answer + 120)
    assert len(schedule) > 500

    with world.quietly():
        world.advance(AN_HOUR)
        assert tries() == [at for at in schedule if at <= AN_HOUR], 'tries in the first hour'
        world.advance(A_DAY - AN_HOUR)

    tried = tries()
    assert tried == schedule, f'setup was tried {len(tried)} times in a day, the last time at +{tried[-1]:.0f} s'
    assert len(world.gateway.sessions) == (2 if trouble == 'unanswered' else 1 + len(schedule))
    # at the end of the day: not subscribed, and still at it
    assert not world.set_up()
    assert world.reconnect_loops() == 1 and world.reconnecting()
    assert world.errors == []

    getattr(world.gateway, trouble)['allOpenOrders'] = 0    # the gateway recovers
    world.reconnected()
    assert world.set_up() and not world.reconnecting()
    assert world.gateway.session.streams() == {NVDA.conId: 1}
    assert world.errors == []
    # every connection of that day - two, or more than seven hundred - was made as
    # the same trader: the same address, the same client id, the same account
    assert world.connections() == [('127.0.0.1', 4002, 7, ['DU_FAKE'])] * len(world.gateway.sessions)


# ---------------------------------------- told IB 326 in a state the reconnect path itself goes by
#
# In every 326 test above ONE thing is true of the trader when an attempt of
# its is told that its client id is in use: its link is gone. The reconnect
# path knows more than that about a link and about an outage, and ACTS on
# what it knows - so each of these is something "come back under another
# client id" could go by as well, at the moment it is most persuasive:
#
# * the loop has detected a SLEEP. A wait that took more than three times
#   its length restarts the backoff (above) - the one thing the loop does
#   differently in mid-outage. A laptop that wakes, a container that was
#   paused, is exactly where the gateway still holds the connection that
#   died while the process was not running: "we slept, so nobody is going
#   to free the id";
# * IB had said 1100 on the link that died. The trader keeps that as the
#   cause through the drop, and gives a silent link five times the patience
#   under it: "the gateway has lost IBKR and will not tidy up";
# * farms were reported broken on it, which the trader keeps by name until
#   the gateway says anything to a new connection (a refusal included); its
#   market data had gone to a competing session (10197): "the other session
#   has our id as well";
# * and inside the outage itself: the trader had been let in once already,
#   and lost that connection while it was being set up.
#
# Until 2026-12-12 no attempt of any test was told 326 in any of these
# states. A reconnect loop that took another client id on 326 only once it
# had detected a sleep, or only when IB had said 1100 on the link that died,
# passed every test of the package (299 passed) - and the trader of a closed
# laptop lid, or of a gateway that had lost IBKR, came back as client 25.
#
# So: each state by itself, by example; and then the rule, for any of them
# together.

SOMEBODY = {'account': 'DU5550001', 'client_id': 23, 'host': 'ib-gateway', 'port': 4004}
ME = ('ib-gateway', 4004, 23, ['DU5550001'])
TOLD_IN_USE = ('ib-gateway', 4004, 23, [])                  # it said who it was, and was told the id is taken
IBKR_LOST = 'Connectivity between IB and TWS has been lost.'
SOCKET_GONE = 'IB Gateway socket disconnected'              # the cause the trader gives when IB gave none
BROKEN_FARMS = [(2103, 'Market data farm connection is broken:usfarm'),
                (2105, 'HMDS data farm connection is broken:ushmds'),
                (2157, 'Sec-def data farm connection is broken:secdefil')]


@pytest.fixture
def somebody(tmp_path, monkeypatch):
    """Not the harness's defaults: client 23 of the gateway at
    ib-gateway:4004, pinned to DU5550001 - long 100 AAPL, short 40 BHP, NVDA
    streaming - started as production starts it, and subscribed."""
    world = LinkWorld(tmp_path, monkeypatch, **SOMEBODY)
    world.hold(AAPL, 100.0, 150.25)
    world.hold(BHP, -40.0, 45.5)
    world.start()
    world.publish(NVDA)
    world.settle()
    yield world
    world.close()


def _came_back_as_itself(world, refusals: int) -> None:
    """The gateway told ``refusals`` attempts in a row that the client id is
    in use, and let the next one in. Every connection it has seen is client
    23's, at the trader's address; each of the refused ones had said so, and
    was told IB 326; the first connection was the start's and every one
    since the reconnect loop's; and the one that got through asks for
    DU5550001 and holds its two positions - on a connection it can send
    orders on, with the history client beside it where it was."""
    gateway = world.gateway
    assert world.connections() == [ME] + [TOLD_IN_USE] * refusals + [ME], world.connections()
    assert [session.told for session in gateway.sessions[1:]] == [[CLIENT_ID_IN_USE]] * refusals + [[]]
    assert set(gateway.attempt_addresses) == {ME[:2]}
    assert gateway.attempt_ways == ['connect'] + ['connect_async'] * (refusals + 1)
    session = gateway.session
    assert set(session.accounts_named('pnl', 'pnlSingle')) == {'DU5550001'}
    mine = [('DU5550001', AAPL.conId, 100.0), ('DU5550001', BHP.conId, -40.0)]
    assert sorted((p.account, p.contract.conId, float(p.position)) for p in world.trader.get_positions()) == mine
    assert world.set_up() and not world.reconnecting() and world.errors == []
    assert session.streams() == {NVDA.conId: 1}
    _it_can_trade_and_its_history_client_has_not_moved(world, 23)


def _it_can_trade_and_its_history_client_has_not_moved(world, client_id: int) -> None:
    """Coming back "as itself" is more than the three things a connection
    says of itself. A connection made read-only says the same client id and
    asks for the same account - and no order can be sent on it; ib_async asks
    such a connection for no open orders when it connects, which is how the
    wire shows it. And the wrapper's second client, for history, stays on
    the id next to the trader's."""
    assert 'openOrders' in world.gateway.session.names(), 'the trader came back on a read-only connection'
    assert world.client.history_worker.ib_client_id == client_id + 1


def test_a_gateway_that_holds_the_client_id_until_it_lets_go_says_326_to_every_attempt_until_then(somebody):
    """The gateway of the driver machine's long 326 outage, by itself
    (``turning_away = 'in_use'``: the scripted 'in_use', lasting). For as
    long as it stands EVERY attempt is accepted, says who it is, and is told
    IB 326 and closed - here for five minutes, seven attempts - and what a
    test has scripted for later attempts stays where it is. When the
    gateway lets go (``down = False``, as for one that was down) the next
    attempt meets what was scripted, and the one after it is let in.

    A harness in which this closed the port instead - nothing said, no
    connection for the trader to have named itself on - or in which letting
    go did not end it, would make that outage something else than its rule
    says, with every property still green."""
    world = somebody
    gateway = world.gateway
    gateway.connects.append('hangup')                       # scripted: for the first attempt after the hold
    gateway.turning_away = 'in_use'
    dropped = _drop(world)
    world.advance(300)
    assert gateway.down is True
    assert gateway.attempt_outcomes[1:] == ['in_use'] * 7 and list(gateway.connects) == ['hangup']
    assert [at - dropped for at in gateway.attempts[1:]] == [2, 6, 14, 30, 62, 126, 246]
    assert world.connections()[1:] == [TOLD_IN_USE] * 7
    assert [session.told for session in gateway.sessions[1:]] == [[CLIENT_ID_IN_USE]] * 7
    assert world.reconnecting() and not world.ib.isConnected() and gateway.live == []

    gateway.down = False
    assert gateway.turning_away is None and gateway.down is False
    world.reconnected()
    assert gateway.attempt_outcomes[8:] == ['hangup', 'ok'] and not gateway.connects
    assert [at - dropped for at in gateway.attempts[8:]] == [366, 486]
    hung_up_on = ME[:2] + (None, [])                        # it had not yet said who it was
    assert world.connections() == [ME] + [TOLD_IN_USE] * 7 + [hung_up_on, ME]
    assert world.set_up() and world.errors == []

    gateway.down = True                                     # ... and "down" is still the port closed
    assert gateway.turning_away == 'refuse'
    _drop(world)
    world.advance(3)
    assert gateway.attempt_outcomes[10:] == ['refuse'] and len(gateway.sessions) == 10


@pytest.mark.parametrize('asleep, expected', [
    # (attempts refused before the process stops running, for how long it does not run) ...
    # During the 16 s wait, for ten minutes: the loop sees it and starts its backoff again.
    pytest.param([(3, 600.0)], [2, 4, 8, 600, 4, 8, 16], id='ten minutes inside the 16 s wait'),
    pytest.param([(2, 24.5)], [2, 4, 24.5, 4, 8, 16, 32], id='24.5 s inside the 8 s wait'),
    # ... twice in one outage ...
    pytest.param([(3, 600.0), (5, 100.0)], [2, 4, 8, 600, 4, 100, 4], id='asleep twice'),
    # ... and a sleep the loop does NOT go by is a sleep all the same: exactly three
    # times the wait, or any length of time inside the 2 s and 4 s waits.
    pytest.param([(2, 24.0)], [2, 4, 24, 16, 32, 64, 120], id='24 s inside the 8 s wait'),
    pytest.param([(1, 600.0)], [2, 600, 8, 16, 32, 64, 120], id='ten minutes inside the 4 s wait'),
    pytest.param([(0, 3600.0)], [3600, 4, 8, 16, 32, 64, 120], id='an hour inside the first wait'),
])
def test_a_trader_that_slept_while_the_gateway_held_its_client_id_wakes_and_asks_again_as_itself(
        somebody, asleep, expected):
    """A laptop lid, a paused container. The link drops, the gateway goes on
    holding the connection that dropped, and attempts are told IB 326 when
    the backoff says; then the process does not run for a while. When it
    wakes, the gateway holds the id as before - nothing there has slept.

    The loop's own answer to a sleep is about WHEN it asks: an attempt at
    once, and the waits from the start again. Who asks is not part of it.
    Six attempts are told 326, before and after the sleep; every one of them
    had said client 23; the seventh is let in as client 23, for DU5550001.

    "We slept, so the id is held by our own dead connection and nobody will
    free it soon: take another" is let in at the first attempt after the
    one that woke - as client 25, beside the orders of client 23."""
    world = somebody
    gateway = world.gateway
    gateway.connects.extend(['in_use'] * 6)
    dropped = _drop(world)
    for refused_before, asleep_for in asleep:
        world.until(lambda: len(gateway.attempts) == 1 + refused_before)
        world.settle()                                      # the loop is inside its next wait
        assert gateway.attempt_outcomes[1:] == ['in_use'] * refused_before and world.reconnecting()
        world.loop.suspend(asleep_for)
    world.reconnected()
    assert _gaps(world, dropped) == expected
    _came_back_as_itself(world, 6)


def test_a_trader_whose_dead_link_had_carried_ibs_1100_is_told_326_and_asks_again_as_itself(somebody):
    """IB says 1100 - the gateway has lost IBKR - and then the socket itself
    drops. The trader keeps IB's own word as the cause for as long as it is
    down (a socket that died during such an outage can never deliver
    "restored"), and its attempts are told 326: five of them, when the
    backoff says. The sixth is let in, as client 23 - and the new connection
    is believed only for what IT has said, which is nothing."""
    world = somebody
    gateway = world.gateway
    gateway.error(1100, IBKR_LOST)
    world.settle()
    assert world.trader.status()['ib_upstream_connected'] is False
    gateway.connects.extend(['in_use'] * 5)
    dropped = _drop(world)
    world.until(lambda: len(gateway.attempts) == 1 + 2)
    world.settle()
    # two attempts refused, and the cause the trader gives is still IB's, not the socket's
    assert gateway.attempt_outcomes[1:] == ['in_use'] * 2
    assert world.trader.status()['ib_upstream_error'] == IBKR_LOST
    world.reconnected()
    assert _gaps(world, dropped) == [2, 4, 8, 16, 32, 64]
    _came_back_as_itself(world, 5)
    assert world.trader.status()['ib_upstream_connected'] is True


def test_a_silent_link_closed_under_a_standing_1100_is_told_326_and_the_trader_asks_again_as_itself(somebody):
    """The other way into the refusals of 2026-12-09: the link falls silent
    and the trader closes its own end - here while IB's 1100 stands, so
    after twenty unanswered requests and not four. The gateway, which has
    not dropped the dead connection, says 326 to three attempts and lets the
    fourth in."""
    world = somebody
    gateway = world.gateway
    world.advance(31)                                       # one answered live request
    first = gateway.session
    gateway.error(1100, IBKR_LOST)
    world.settle()
    gateway.connects.extend(['in_use'] * 3)
    gateway.unanswered['currentTime'] = 20
    world.advance(19 * 30 + 6)
    assert first.open and world.probes(first) == 1 + 19, 'closed before five times the usual patience'
    world.advance(30)                                       # the twentieth
    assert first.closed_by == 'client' and world.probes(first) == 1 + 20
    assert world.trader.status()['ib_upstream_error'] == IBKR_LOST
    world.reconnected()
    assert _gaps(world, first.closed_at) == [2, 4, 8, 16]
    _came_back_as_itself(world, 3)


def _ib_says(world, what: str) -> None:
    """One thing IB can say on a live link that the trader keeps."""
    gateway = world.gateway
    if what == '1100':
        gateway.error(1100, IBKR_LOST)
    elif what == '1102':
        gateway.error(1102, DATA_KEPT)
    elif what == 'a farm is broken':
        gateway.error(*BROKEN_FARMS[0])
    elif what == 'every farm is broken':
        for code, text in BROKEN_FARMS:
            gateway.error(code, text)
    elif what == '10197':
        stream = [request for request in gateway.session.asked('mktData') if not request['snapshot']][0]
        gateway.error(10197, 'No market data during competing live session', req_id=stream['reqId'])
    else:
        raise AssertionError(f'IB does not say {what!r} here')
    world.settle()


def _what_the_trader_knows(world) -> tuple:
    """(the cause it gives for being down, the farms it holds broken, whether
    it holds its market data lost to a competing session) - read while it is
    down."""
    status = world.trader.status()
    return (status['ib_upstream_error'], status['ib_farms_down'], world.client._md_retry_action() == 'resubscribe')


@pytest.mark.parametrize('said, known_while_down', [
    pytest.param(['a farm is broken'], (SOCKET_GONE, ['usfarm'], False), id='one farm reported broken'),
    pytest.param(['every farm is broken'], (SOCKET_GONE, ['secdefil', 'usfarm', 'ushmds'], False),
                 id='every class of farm reported broken'),
    pytest.param(['10197'], (SOCKET_GONE, [], True), id='market data lost to a competing session'),
    pytest.param(['1100', '1102'], (SOCKET_GONE, [], False), id='IBKR lost, and restored'),
    pytest.param(['every farm is broken', '10197', '1100'], (IBKR_LOST, ['secdefil', 'usfarm', 'ushmds'], True),
                 id='all of it at once: the farms, the market data, IBKR'),
])
def test_whatever_ib_had_said_on_the_link_that_died_a_trader_told_326_asks_again_as_itself(
        somebody, said, known_while_down):
    """What IB says on a link stays with the trader after the link has died:
    the farms it reported broken, the market data a competing session took
    (10197), its own connectivity. Each is in force when the trader starts
    asking again - read off it once the link has died, before anything has
    answered an attempt - and four attempts are told IB 326; none of it
    changes who makes the fifth.

    The farms stay until the gateway says ANYTHING to a new connection, and
    IB 326 is something said. A farm report belongs to the connection that
    made it: what an older IB object was told is dropped at the first
    message from a new one (``Trader._farm_epoch``, since 2026-12-11, when a
    new connection's own report - stated inside its handshake - stopped
    being wiped by ``connected_event``). So the first refusal empties the
    list, before the loop has seen that attempt fail - the FIRST, two
    seconds into the outage, and no later one: read one refusal in, the
    trader holds no farm broken, and read again two refusals in it holds
    none still - and the cause it gives and the market data it holds lost
    are as they were."""
    world = somebody
    gateway = world.gateway
    for what in said:
        _ib_says(world, what)
    gateway.connects.extend(['in_use'] * 4)
    dropped = _drop(world)
    world.settle()
    assert _what_the_trader_knows(world) == known_while_down    # the link has died; nothing has answered an attempt
    cause, _the_dead_links_farms, market_data_lost = known_while_down
    world.until(lambda: len(gateway.attempts) == 1 + 1)
    world.settle()
    assert gateway.attempt_outcomes[1:] == ['in_use']
    assert _what_the_trader_knows(world) == (cause, [], market_data_lost)   # ONE refusal in: the first 326 ended it
    world.until(lambda: len(gateway.attempts) == 1 + 2)
    world.settle()
    assert gateway.attempt_outcomes[1:] == ['in_use'] * 2
    assert _what_the_trader_knows(world) == (cause, [], market_data_lost)   # Trader._farm_epoch: gone at the first 326
    world.reconnected()
    assert _gaps(world, dropped) == [2, 4, 8, 16, 32]
    _came_back_as_itself(world, 4)


@pytest.mark.parametrize('silently', [
    pytest.param('refuse', id='the port closed'),
    pytest.param('oserror', id='the network unreachable'),
    pytest.param('timeout', id='nobody answering'),
    pytest.param('hangup', id='hung up on during the handshake'),
])
@pytest.mark.parametrize('said, known_while_down', [
    pytest.param(['a farm is broken'], (SOCKET_GONE, ['usfarm'], False), id='one farm reported broken'),
    pytest.param(['every farm is broken'], (SOCKET_GONE, ['secdefil', 'usfarm', 'ushmds'], False),
                 id='every class of farm reported broken'),
    pytest.param(['every farm is broken', '10197', '1100'], (IBKR_LOST, ['secdefil', 'usfarm', 'ushmds'], True),
                 id='all of it at once: the farms, the market data, IBKR'),
])
def test_an_attempt_that_fails_without_a_word_leaves_the_trader_holding_the_farms_of_the_link_that_died(
        somebody, caplog, said, known_while_down, silently):
    """The other half of the rule of the test above (``Trader._farm_epoch``:
    a farm report belongs to the connection that made it). What ends the
    dead link's report is something the gateway SAYS to a new connection -
    and nothing else that happens in an outage: not an attempt made, not an
    attempt that failed, not a heartbeat that finds the socket down, not a
    reading of the status, not time going by, not a sleep the loop detects.

    The farms are reported broken and the socket drops. Four attempts fail
    with nothing said to them - the port closed, the network unreachable,
    nobody answering, hung up on before the handshake is over - and half a
    minute or more into the outage, a heartbeat later, the trader holds the
    farms as it did when the link died, and says of its link that it is
    down. Then the process does not run for a thousand seconds. Awake, the
    loop asks at once and starts its backoff again; that attempt fails
    without a word as well, and the trader holds the farms still. The next
    is told IB 326 - the first thing said since the link died - and it holds
    none. The one after it is let in, as client 23.

    In the outages above every failed attempt is TOLD something, so there
    the list is rightly empty from the first of them on, and a trader that
    ALSO forgot the report for a reason that says nothing - whenever an
    attempt fails, whenever one is made, at a heartbeat with the socket
    down, when its status is read, when it wakes - reads there exactly as
    this one does. Here it does not."""
    world = somebody
    gateway = world.gateway
    for what in said:
        _ib_says(world, what)
    gateway.connects.extend([silently] * 5 + ['in_use'])
    took = 10 if silently == 'timeout' else 0                   # an attempt nobody answers costs its ten seconds
    cause, _the_dead_links_farms, market_data_lost = known_while_down

    def knows() -> tuple:
        # read while the trader says it is down: what it holds, it holds of the link that died
        assert world.trader.status()['ib_connected'] is False and world.reconnecting()
        return _what_the_trader_knows(world)

    def said_since_the_link_died() -> list:
        return [message for session in gateway.sessions[1:] for message in session.told]

    with caplog.at_level(logging.INFO):
        dropped = _drop(world)
        world.until(lambda: len(gateway.attempts) == 1 + 4)
        world.advance(took)                                     # the fourth has failed as well: the 32 s wait has begun
    assert gateway.attempt_outcomes[1:] == [silently] * 4 and said_since_the_link_died() == []
    assert [r for r in caplog.records if r.getMessage().startswith('pulse ib_connected=False')], (
        'no heartbeat has found the socket down yet')
    assert knows() == known_while_down

    world.loop.suspend(1000.0)                                  # asleep inside that wait; awake, the loop asks at once
    world.until(lambda: len(gateway.attempts) == 1 + 5)
    world.advance(took)
    assert gateway.attempt_outcomes[1:] == [silently] * 5 and said_since_the_link_died() == []
    assert knows() == known_while_down

    world.until(lambda: len(gateway.attempts) == 1 + 6)
    world.settle()
    assert said_since_the_link_died() == [CLIENT_ID_IN_USE]
    assert knows() == (cause, [], market_data_lost)

    world.reconnected()
    # the wait the process slept through took its thousand seconds, and the waits began again: 4 s, 8 s
    assert _gaps(world, dropped) == [2, 4 + took, 8 + took, 16 + took, 1000 + took, 4 + took, 8]
    hung_up_on = ME[:2] + (None, [])                            # it had not yet said who it was
    assert world.connections() == [ME] + [hung_up_on] * (5 if silently == 'hangup' else 0) + [TOLD_IN_USE, ME]
    assert set(gateway.attempt_addresses) == {ME[:2]}
    assert world.set_up() and not world.reconnecting() and world.errors == []
    _it_can_trade_and_its_history_client_has_not_moved(world, 23)


def test_a_trader_that_was_let_in_and_lost_the_connection_during_setup_is_told_326_and_asks_again_as_itself(
        somebody):
    """Inside ONE outage. The socket drops; the first attempt is told 326;
    the second is let in - and the gateway closes that connection while
    setup is waiting for its open orders; the next two are told 326; the
    fifth is let in and stays. "We were in a moment ago and the gateway
    threw us out: it will not have us under this id" is the invitation once
    more, and the trader that declines it makes all five as client 23 -
    the two that were let in for DU5550001 - on one backoff from the drop."""
    world = somebody
    gateway = world.gateway
    gateway.connects.extend(['in_use', 'ok', 'in_use', 'in_use'])
    gateway.fail('allOpenOrders', 'hangup', 1)              # ... on the next connection that gets as far
    dropped = _drop(world)
    world.reconnected()

    assert gateway.attempt_outcomes == ['ok', 'in_use', 'ok', 'in_use', 'in_use', 'ok']
    assert world.connections() == [ME, TOLD_IN_USE, ME, TOLD_IN_USE, TOLD_IN_USE, ME]
    lost_during_setup = gateway.sessions[2]
    assert lost_during_setup.outcomes_of('allOpenOrders') == ['hangup'] and lost_during_setup.closed_by == 'gateway'
    assert gateway.failures_pending() == []
    assert [session.told for session in gateway.sessions] == [
        [], [CLIENT_ID_IN_USE], [], [CLIENT_ID_IN_USE], [CLIENT_ID_IN_USE], []]
    assert _gaps(world, dropped) == [2, 4, 8, 16, 32]
    assert set(gateway.attempt_addresses) == {ME[:2]}
    mine = [('DU5550001', AAPL.conId, 100.0), ('DU5550001', BHP.conId, -40.0)]
    assert sorted((p.account, p.contract.conId, float(p.position)) for p in world.trader.get_positions()) == mine
    assert world.set_up() and not world.reconnecting() and world.errors == []
    assert gateway.session.streams() == {NVDA.conId: 1}
    _it_can_trade_and_its_history_client_has_not_moved(world, 23)


# ... and the rule. The examples above hold one state at a time (and one of
# them three), and a reconnect can go by two together - "we slept AND the
# gateway had lost IBKR". What can be true of a trader when an attempt of its
# is told 326 is drawn, each thing independently of the others:
#
#   who it is            a paper trader, another paper trader, the live one
#   its start            let in at once, or turned away with 326 first (the documented restart)
#   how long it was up   seconds, or three hours
#   what IB had said     any run of: 1100, 1102, a farm broken, every farm broken, 10197
#   how the link ends    the socket drops; the trader closes a link that fell silent; IB says 1101
#   the outage           any run of failed attempts with at least one 326 in it - refused, unreachable,
#                        hung up on, never answered, let in and lost during setup (and, on that
#                        connection, told by IB that IBKR is lost and every farm broken - or nothing)
#   asleep               the process does not run for a while, once or twice, at any point of it

A_PAPER_TRADER = SOMEBODY
ANOTHER_PAPER_TRADER = {'account': 'DU5550002', 'client_id': 4111, 'host': '10.0.4.17', 'port': 7497}
THE_LIVE_TRADER = {'account': 'U5550001', 'client_id': 11, 'host': 'ib-gateway', 'port': 4003, 'paper_trading': False}
LET_IN_AND_LOST = 'let in, and the socket drops during setup'
LET_IN_TOLD_AND_LOST = 'let in, told that IBKR is lost and every farm broken, and the socket drops during setup'
FARMS_SAID_BROKEN = {'a farm is broken': {'usfarm'}, 'every farm is broken': {'usfarm', 'ushmds', 'secdefil'}}
THE_SOCKET_DROPS = 'the socket drops'
FALLS_SILENT = 'the link falls silent and the trader closes it'
DATA_LOST_1101 = 'IB says 1101: data lost'


def _when_the_backoff_says(died_at: float, outcomes: list, asleep: dict) -> list:
    """The instant of every attempt of one outage - the model, in the rule's
    own arithmetic and not the loop's code.

    The loop waits 2, 4, 8, 16, 32, 64 and then 120 s before its attempts. A
    wait that took MORE than three times its length (and is one of 8 s or
    more) means the process slept: the attempt is made at once and the
    waits start again. An attempt nothing answers costs its ten seconds;
    every other failure is immediate. ``asleep[n]`` is how long the process
    did not run from the instant its nth attempt of the outage had been
    made (0: from the instant the link died) - inside the wait that follows
    it, or, when nothing was answering that attempt, inside its ten
    seconds."""
    made, wait_began, unanswered, count = [], died_at, False, 0
    for n, outcome in enumerate(outcomes + ['ok']):
        count += 1
        wait = [2, 4, 8, 16, 32, 64][count - 1] if count <= 6 else 120
        slept = asleep.get(n, 0.0)
        if unanswered:                                      # the sleep fell inside the attempt before this wait
            wait_began += max(10.0, slept)
            took = wait
        else:
            took = max(wait, slept)
        if took > 3 * wait and wait > 4:
            count = 1
        made.append(wait_began + took)
        wait_began, unanswered = made[-1], outcome == 'timeout'
    return made


@pytest.mark.parametrize('outcomes, asleep, expected', [
    (['in_use'] * 6, {3: 600.0}, [2, 6, 14, 614, 618, 626, 642]),               # detected: the waits start again
    (['in_use'] * 4, {2: 24.0}, [2, 6, 30, 46, 78]),                            # exactly three times: late, no more
    (['refuse'] * 3, {1: 600.0}, [2, 602, 610, 626]),                           # the 4 s wait never restarts anything
    (['timeout', 'in_use'], {}, [2, 16, 24]),                                   # an unanswered attempt costs 10 s
    (['timeout', 'in_use', 'in_use'], {1: 600.0}, [2, 606, 614, 630]),          # asleep inside those 10 s: no restart
    (['in_use'] * 8, {}, [2, 6, 14, 30, 62, 126, 246, 366, 486]),
])
def test_the_model_of_an_outage_with_a_sleep_in_it(outcomes, asleep, expected):
    assert _when_the_backoff_says(0.0, outcomes, asleep) == expected


def _a_trader(directory, monkeypatch, who: dict) -> LinkWorld:
    """Long 100 AAPL and short 40 BHP in its own account, whoever it is; the
    live one on a login of live accounts, each with a book of its own."""
    world = LinkWorld(directory, monkeypatch, **who)
    if not who.get('paper_trading', True):
        world.gateway.managed = list(LIVE_LOGIN)
        world.gateway.other_positions = {'F5550001': [(AAPL, 9_000.0, 171.4)], 'U5550002': [(BHP, 1_250.0, 44.9)],
                                         'U5550003': [(NVDA, 700.0, 131.2)]}
    world.hold(AAPL, 100.0, 150.25)
    world.hold(BHP, -40.0, 45.5)
    return world


# No shrinking: every example boots a trader, and a failing one is short enough to read as it is.
#
# What is drawn is shaped by what it is for. The loop can see a sleep only in a wait of 8 s or more -
# after two attempts - and what matters is the attempt it then makes at once being told 326. So a
# generated outage has at least three failed attempts; there is always a sleep, and it falls after so
# many attempts COUNTED ROUND the outage's length (every sleep drawn is inside it); and each list begins
# with the values an example should have most often (what is drawn leans a little toward the head of a
# list). Counted over ten runs of forty draws of what the link said, how it ended, the outage and the
# sleeps: 5 to 14 a run had a sleep the loop detects followed by a 326, and 1 to 5 had that on a link
# with IB's 1100 standing. (Drawn the plain way - outages of any length, a sleep at any attempt up to
# the seventh or none - 0 to 2, and none of both in nine runs of ten.) The short outages, and no sleep at
# all, are the examples'.
@settings(max_examples=40, deadline=None, phases=(Phase.explicit, Phase.reuse, Phase.generate))
@given(who=st.sampled_from([A_PAPER_TRADER, THE_LIVE_TRADER, ANOTHER_PAPER_TRADER]),
       turned_away_at_its_start=st.sampled_from([0, 1, 0, 2]),
       up_for=st.sampled_from([0.0, 3 * 3600.0, 0.0]),
       said=st.lists(st.sampled_from(['1100', 'every farm is broken', '10197', 'a farm is broken', '1102']),
                     max_size=4),
       ends=st.sampled_from([THE_SOCKET_DROPS, FALLS_SILENT, DATA_LOST_1101]),
       outcomes=st.lists(st.sampled_from(['in_use', 'in_use', 'refuse', 'oserror', 'hangup', 'timeout',
                                          LET_IN_AND_LOST, LET_IN_TOLD_AND_LOST]), min_size=3, max_size=7).filter(
                                              lambda outcomes: 'in_use' in outcomes),
       asleep=st.lists(st.tuples(st.sampled_from([2, 3, 4, 5, 6, 0, 1]), st.sampled_from([600.0, 3600.0, 30.0, 9.0])),
                       min_size=1, max_size=2))
# not left to a draw - each state of the examples above by itself, as the rule sees it ...
@example(who=A_PAPER_TRADER, turned_away_at_its_start=0, up_for=0.0, said=[], ends=THE_SOCKET_DROPS,
         outcomes=['in_use'] * 6, asleep=[(3, 600.0)])
@example(who=A_PAPER_TRADER, turned_away_at_its_start=0, up_for=0.0, said=['1100'], ends=THE_SOCKET_DROPS,
         outcomes=['in_use', 'in_use'], asleep=[])
@example(who=A_PAPER_TRADER, turned_away_at_its_start=0, up_for=0.0, said=['1100'], ends=FALLS_SILENT,
         outcomes=['in_use'] * 3, asleep=[])
@example(who=A_PAPER_TRADER, turned_away_at_its_start=0, up_for=0.0, said=['every farm is broken', '10197'],
         ends=THE_SOCKET_DROPS, outcomes=['in_use', 'in_use'], asleep=[])
@example(who=A_PAPER_TRADER, turned_away_at_its_start=0, up_for=0.0, said=[], ends=DATA_LOST_1101,
         outcomes=['timeout', 'in_use', LET_IN_AND_LOST, 'in_use'], asleep=[])
@example(who=ANOTHER_PAPER_TRADER, turned_away_at_its_start=0, up_for=0.0, said=[], ends=THE_SOCKET_DROPS,
         outcomes=['in_use', LET_IN_TOLD_AND_LOST, 'in_use', 'in_use'], asleep=[])
# ... and all of them together, for the trader whose identity matters most: the live one, restarted while
# the gateway held its id, up for three hours; every farm broken, its market data gone to a competing
# session, IBKR lost; the link falls silent; let in once and thrown out; asleep through the 16 s wait
@example(who=THE_LIVE_TRADER, turned_away_at_its_start=1, up_for=3 * 3600.0,
         said=['every farm is broken', '10197', '1100'], ends=FALLS_SILENT,
         outcomes=['in_use', LET_IN_AND_LOST, 'in_use', 'in_use', 'refuse', 'in_use'],
         asleep=[(3, 600.0), (5, 100.0)])
def test_whatever_is_true_of_a_trader_when_it_is_told_326_every_attempt_is_made_when_the_backoff_says_and_as_itself(
        who, turned_away_at_its_start, up_for, said, ends, outcomes, asleep):
    """No failed attempt is a reason to come back as somebody else - in any
    state the trader can be in when one fails, and with any of them
    together. However it was started and however long it had been up;
    whatever IB had said on the link; however the link ended; whatever each
    attempt of the outage met (at least one of them IB 326); and wherever in
    the outage the process slept:

    * the attempts are made when the backoff says, started again by a sleep
      it detects - the one thing the loop does differently in mid-outage -
      and each failure is followed by the next attempt until one is let in;
    * every one of them goes to the trader's gateway, every connection that
      gets as far as saying who it is says the trader's client id, and the
      ones that are let in ask for the trader's account and no other;
    * and what the trader holds at the end is its own two positions, on a
      connection it can send orders on.

    What the trader knows is read off it in mid-outage, so that the states
    this is about are known to have been there."""
    # after how many attempts of the outage the process stops running (round its length), and for how long
    asleep = {after % (len(outcomes) + 1): seconds for after, seconds in asleep}
    with tempfile.TemporaryDirectory(prefix='told-326-') as directory, pytest.MonkeyPatch.context() as monkeypatch:
        # a start that is turned away is retried by the synchronous connect itself, after a wait that is not slept here
        monkeypatch.setattr(backoff._sync, 'time', SimpleNamespace(sleep=lambda seconds: None))
        world = _a_trader(pathlib.Path(directory), monkeypatch, who)
        try:
            gateway, account = world.gateway, who['account']
            me = (who['host'], who['port'], who['client_id'], [account])
            told_in_use = me[:3] + ([],)                    # it had said who it was, and got no further
            said_nothing = me[:2] + (None, [])              # hung up on before it had said who it was

            gateway.connects.extend(['in_use'] * turned_away_at_its_start)
            world.start()
            world.publish(NVDA)
            if up_for:
                world.up_for(up_for)
            for what in said:
                _ib_says(world, what)
            first, before = gateway.session, len(gateway.attempts)

            # ---- the link dies, with the outage scripted
            seen_as = {'in_use': told_in_use, 'hangup': said_nothing, LET_IN_AND_LOST: me, LET_IN_TOLD_AND_LOST: me}
            thrown_out = (LET_IN_AND_LOST, LET_IN_TOLD_AND_LOST)
            spoken_to, connection = [], len(gateway.sessions)       # the connections IB speaks to during setup
            for outcome in outcomes:
                if outcome in thrown_out:
                    gateway.fail('allOpenOrders', 'hangup', 1)
                if outcome == LET_IN_TOLD_AND_LOST:
                    spoken_to.append(connection)
                connection += outcome in seen_as
            to_be_spoken_to = list(spoken_to)

            def ib_speaks_while_those_are_being_set_up() -> None:
                for index in [index for index in to_be_spoken_to
                              if len(gateway.sessions) > index and 'pnl' in gateway.sessions[index].names()]:
                    to_be_spoken_to.remove(index)
                    for code, text in [(1100, IBKR_LOST)] + BROKEN_FARMS:
                        gateway.error(code, text, session=gateway.sessions[index])

            gateway.observers.append(ib_speaks_while_those_are_being_set_up)
            scripted = ['ok' if outcome in thrown_out else outcome for outcome in outcomes]
            gateway.connects.extend(scripted)
            ibkr_lost = [what for what in said if what in ('1100', '1102')][-1:] == ['1100']
            world.settle()
            if ends == THE_SOCKET_DROPS:
                world.drop()
            elif ends == DATA_LOST_1101:
                gateway.error(1101, DATA_LOST)              # the trader closes the socket itself; IBKR is back
                ibkr_lost = False
            else:
                # four unanswered requests close a link - twenty while IB's 1100 stands
                gateway.unanswered['currentTime'] = 20 if ibkr_lost else 4
            world.until(lambda: not first.open, within=900.0)
            world.settle()
            died_at = first.closed_at
            assert first.closed_by == ('gateway' if ends == THE_SOCKET_DROPS else 'client')
            assert gateway.unanswered['currentTime'] == 0 and world.reconnecting()

            # ---- what the trader knows of the link that died, read while it is down
            farms = sorted(set().union(*(FARMS_SAID_BROKEN.get(what, set()) for what in said)))
            assert _what_the_trader_knows(world) == (IBKR_LOST if ibkr_lost else SOCKET_GONE, farms, '10197' in said)

            # ---- the outage: the process sleeps where it is told to
            for n in sorted(asleep):
                world.until(lambda: len(gateway.attempts) == before + n)
                world.settle()
                world.loop.suspend(asleep[n])
            world.reconnected()

            # each failure was followed by the next attempt, until one was let in - and each when the backoff says
            assert gateway.attempt_outcomes[before:] == scripted + ['ok'] and gateway.failures_pending() == []
            assert gateway.attempts[before:] == _when_the_backoff_says(died_at, outcomes, asleep)
            assert [[code for code, _text in gateway.sessions[index].told] for index in spoken_to] == (
                [[1100, 2103, 2105, 2157]] * len(spoken_to)), 'IB did not speak on a connection that was let in'
            # every one of them as this trader
            assert world.connections() == ([told_in_use] * turned_away_at_its_start + [me]
                                           + [seen_as[outcome] for outcome in outcomes if outcome in seen_as] + [me])
            assert set(gateway.attempt_addresses) == {me[:2]}
            assert gateway.attempt_ways == (['connect'] * (turned_away_at_its_start + 1)
                                            + ['connect_async'] * (len(outcomes) + 1))
            for session in gateway.sessions:
                assert set(session.accounts_named('accountUpdates', 'pnl', 'pnlSingle')) <= {account}, session.accounts
            session = gateway.session
            assert set(session.accounts_named('pnl', 'pnlSingle')) == {account}
            mine = [(account, AAPL.conId, 100.0), (account, BHP.conId, -40.0)]
            assert sorted((p.account, p.contract.conId, float(p.position)) for p in world.trader.get_positions()) == mine
            assert sorted((item.account, item.contract.conId, float(item.position))
                          for item in world.ib.portfolio()) == mine
            assert world.set_up() and not world.reconnecting() and world.errors == []
            assert session.streams() == {NVDA.conId: 1}
            _it_can_trade_and_its_history_client_has_not_moved(world, who['client_id'])
        finally:
            world.close()
