"""After anything the link can do, the trader is connected AND subscribed on the
connection it has now - or it is still trying, on schedule.

A trading service that is "connected" and deaf is worse than one that is
down: the socket is up, every status flag is green, and no fill, no order
status, no position and no tick arrives. The connection driver exists to make
that state unreachable. It does so through statement order and two flags, and
until this file nothing checked it for a sequence longer than one failed
connect.

THE HARMS

* DEAF: the socket is up, nothing is retrying, and the current connection was
  never (re)subscribed - no order tracker on its events, positions not read
  from it, open orders not read, no heartbeat.
* IDLE: the socket is down (or the gateway is unreachable) and nothing is
  trying to reconnect, or the tries stop coming.
* STORM / STALL: the waits between attempts are not 2, 4, 8, 16, 32, 64 and
  then 120 s - shorter hammers a gateway that is restarting, longer leaves the
  book unwatched for no reason; after the process itself was frozen for more
  than three times a wait (of 8 s or more), the sequence starts again.
* TWICE: more than one reconnect at work, or more than one heartbeat, order
  tracker or driver handler on the live connection.
* INHERITED: the new connection is believed to have said what the old one
  said - its broken farms, its "IBKR connection lost".
* TRIGGER-HAPPY: a connection is closed for silence before four requests in a
  row went unanswered ON IT - whether or not it had answered one, and whatever
  an earlier connection, or the outage before it, left unanswered.
* UNDEAD: after shutdown, something connects again.
* STRANGER: a connection made somewhere else, under another client id, or for
  no account or another one. The orders the service placed belong to the
  client id it journals them under, and the login manages a master account
  beside the one the trader is pinned to (the gateway lists it first): a
  trader that comes back as somebody else is up, subscribed, green - and
  watching the wrong book, or none.
  No failed attempt is a reason to, and one of them says it is: an attempt
  can be answered with IB 326, "the client id is already in use. Retry with
  a unique client id" (the gateway still holds a connection of the same
  client). The trader asks again as itself.
  Nothing the trader knows of the link that died, or of the outage it is
  in, makes it a reason either - least of all what its own reconnect goes
  by: that IB had said 1100 on that link (the cause the trader keeps while
  it is down, and five times the patience for a silent link); that the
  process slept through part of the outage (the loop then asks at once and
  starts its waits again, and does nothing else differently).
  Nor is the login's own list a guide to the account. It manages four here:
  the master, a sibling sub-account, the trader's, another sibling - each
  with a book of its own - so the trader's account is not the first the
  login lists, nor the last, nor the first or the last that is not a
  master. An account picked from that list is somebody else's.

The system under test is the real driver on the real stack
(``tests/reconnect_harness.py``): ``Trader.connected_event``,
``setup_subscriptions``, ``disconnected_event``, ``reconnect``, the pulse and
its link probe, ``IBAIORx.connect_async``, and all of ib_async, over a gateway
in memory. Every production wait keeps its value; the clock is virtual. The
model is a few lines of arithmetic written here (the backoff table and the
sleep rule), not imported from the implementation.

THE TRADER is one production could be running, as far as its connections go.
Its FIRST connection is made the way ``Trader.connect()`` makes it - by the
synchronous ``IBAIORx.connect()``, after which the instant is written down
(``last_connect_time``) - and every one after it by ``connect_async``, called
by the reconnect loop. That is production's sequence, and the only one it
has. Until 2026-12-12 the harness made the first connection with
``connect_async`` as well, and every harm above was then stated for a trader
no process has ever been. For STRANGER it mattered: a trader that takes
another client id on IB 326 ONCE IT HAS BEEN STARTED - told by a mark the
synchronous connect leaves, or by ``last_connect_time`` - passed this machine
and every pinned sequence below, 326 and all. So the sequence is itself
checked after every step
(``the_trader_connects_the_way_a_production_trader_does``): the statements
here cannot go back to being about that other trader without this file
saying so.

One region is deliberately not generated, because the property is false
there today and is pinned elsewhere as a strict expected failure: the book's
handler being attached more than once (BUG-105 - so TWICE does not count the
book). (Until owner decision 17c - "four unanswered requests made on that
connection; requests made while disconnected neither counted nor reported" -
there was a second: the unanswered-probe count was carried into a fresh
connection, BUG-104, and TRIGGER-HAPPY was stated only for a connection that
had answered at least once. It is stated for every connection now.) The first
connect is made cleanly: a setup
that fails at the FIRST connect is another package's subject (owner decision
17a: in a trader that ``Trader.connect()`` started it is said at ERROR and
the reconnect path is forced to run it again -
``tests/test_first_connect_setup.py``; this harness wires its trader by hand).
And the service is shut down only while it is connected, so UNDEAD is stated
for that case alone: a shutdown DURING an outage does not end the reconnect
loop today (pinned by name, as it behaves, in
``tests/test_reconnect_loop_retry.py``).
"""
from __future__ import annotations

import datetime
import shutil
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import Phase, settings
from hypothesis import strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, precondition, rule

from reconnect_harness import LinkWorld, stock
from reconnect_harness import CLIENT_ID_IN_USE

AAPL = stock(265598, 'AAPL')
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')
NVDA = stock(4815747, 'NVDA')
SILENT_PROBES_BEFORE_RECONNECT = 4

FARMS = {2103: 'Market data farm connection is broken:usfarm',
         2105: 'HMDS data farm connection is broken:ushmds',
         2157: 'Sec-def data farm connection is broken:secdefil'}
FARM_NAME = {2103: 'usfarm', 2105: 'ushmds', 2157: 'secdefil'}

# How a connection attempt can fail, and what goes wrong after one succeeds
# (the request setup_subscriptions is waiting on, what happens to it, which
# one of that name on the connection it is).
CONNECT_FAILURES = ['refuse', 'timeout', 'hangup', 'oserror']
SETUP_FAILURES = [('allOpenOrders', 'silent', 1), ('positions', 'silent', 2),
                  ('allOpenOrders', 'hangup', 1), ('positions', 'hangup', 2),
                  ('executions', 'hangup', 2), ('completedOrders', 'hangup', 2)]
# One more way an attempt can fail, and the only one whose message asks the
# trader to be somebody else. The gateway accepts the connection, hears who
# it is, and answers IB 326 - "Unable to connect as the client id is already
# in use. Retry with a unique client id." - before it closes: it still holds a
# connection of that client (live, 2026-12-09: one that had died on the
# gateway's side). STRANGER is the property that says what to do about it:
# nothing but ask again.
CONNECT_FAILURES += ['in_use']


def wait_before(attempt: int) -> int:
    """The spec's table: seconds the loop waits before its nth attempt."""
    return [2, 4, 8, 16, 32, 64][attempt - 1] if attempt <= 6 else 120


class Outage:
    """The attempts an outage must show while every one of them is refused -
    the model, in the spec's own arithmetic."""

    def __init__(self, dropped_at: float, first_attempt_index: int) -> None:
        self.attempt = 1                        # the attempt whose wait is in progress
        self.wait_started = dropped_at
        self.first = first_attempt_index        # index into gateway.attempts
        self.expected: list[float] = []

    def time_passed_until(self, now: float) -> None:
        while self.wait_started + wait_before(self.attempt) <= now:
            self._attempted(self.wait_started + wait_before(self.attempt))

    def woke_at(self, now: float) -> None:
        """The clock jumped to ``now`` with nothing running in between."""
        wait = wait_before(self.attempt)
        if self.wait_started + wait > now:
            return                              # the freeze ended inside the wait: nothing is late
        if now - self.wait_started > wait * 3 and wait > 4:
            self.attempt = 1                    # "we slept": start the sequence again
        self._attempted(now)

    def _attempted(self, at: float) -> None:
        self.expected.append(at)
        self.attempt += 1
        self.wait_started = at


class ReconnectDriver(RuleBasedStateMachine):

    @initialize()
    def a_trader_connected_and_subscribed(self) -> None:
        self.directory = Path(tempfile.mkdtemp(prefix='reconnect-driver-'))
        self.monkeypatch = pytest.MonkeyPatch()
        self.world = world = LinkWorld(self.directory, self.monkeypatch)
        world.hold(AAPL, 100.0, 150.25)
        world.hold(BHP, -40.0, 45.5)
        world.trader.zmq_rpc_server = SimpleNamespace(close=lambda: None)    # shutdown closes it; not under test
        world.start()
        world.publish(NVDA)
        world.publish(BHP, delayed=True)
        self.outage: Outage | None = None       # set while the gateway is unreachable
        self.shut_down = False
        self.farms_reported: set[str] = set()   # on the CURRENT connection
        self.upstream_lost = False              # 1100 received on the CURRENT connection
        self.forced: set[int] = set()           # connections the machine itself had closed (1101, shutdown)
        self.frozen_recently = False
        self.attempts_at_shutdown: int | None = None
        self.connections_seen = len(world.gateway.sessions)

    def teardown(self) -> None:
        world = getattr(self, 'world', None)
        if world is not None:
            world.close()
            self.monkeypatch.undo()
            shutil.rmtree(self.directory, ignore_errors=True)

    # -- helpers ---------------------------------------------------------------------------------
    @property
    def gateway(self):
        return self.world.gateway

    def _note_new_connections(self) -> None:
        """The model's half of INHERITED: whatever the previous connection
        said is forgotten the moment there is a new one."""
        if len(self.gateway.sessions) != self.connections_seen:
            self.connections_seen = len(self.gateway.sessions)
            self.farms_reported = set()
            self.upstream_lost = False

    def _reach_quiescence(self) -> None:
        """Let time pass until the reconnect loop (if any) has returned -
        which it must, within two hours, whenever the gateway is reachable."""
        self.world.reconnected(within=7_200.0)
        self._note_new_connections()

    # -- the link ----------------------------------------------------------------------------------
    @precondition(lambda self: self.outage is None and not self.shut_down)
    @rule(connect_failures=st.lists(st.sampled_from(CONNECT_FAILURES), max_size=3),
          setup_failures=st.lists(st.sampled_from(SETUP_FAILURES), max_size=2, unique=True))
    def the_socket_drops_and_the_reconnect_meets_trouble(self, connect_failures, setup_failures) -> None:
        self.world.settle()
        self.gateway.connects.extend(connect_failures)
        for name, how, nth in setup_failures:
            self.gateway.fail(name, how, nth)
        before = len(self.gateway.attempts)
        self.world.drop()
        self._reach_quiescence()
        # Of two failures aimed at one request, the second can still be
        # waiting: when the first left the request unanswered, setup was run
        # again on the SAME connection, which was already past it. It is met
        # here, on the next connection, so that no rule leaves trouble behind
        # for another (the outage rules count attempts exactly).
        for _ in setup_failures:
            if not self.gateway.failures_pending():
                break
            self.world.drop()
            self._reach_quiescence()
        assert self.gateway.failures_pending() == []                        # every scripted failure was met
        attempts = self.gateway.attempts[before:]
        assert len(attempts) >= len(connect_failures) + 1
        # no wait between tries is longer than two minutes plus the try itself
        # (a connect nobody answers takes 10 s; a setup nobody answers 30 s)
        gaps = [later - earlier for earlier, later in zip(attempts, attempts[1:])]
        assert all(2 <= gap <= 120 + 10 + 30 + 30 for gap in gaps), gaps
        assert self.gateway.connects == type(self.gateway.connects)()       # every scripted failure was met

    @precondition(lambda self: self.outage is None and not self.shut_down)
    @rule()
    def the_gateway_goes_down(self) -> None:
        self.world.settle()
        self.gateway.down = True
        self.outage = Outage(self.world.loop.time(), len(self.gateway.attempts))
        self.world.drop()
        self.world.settle()

    @precondition(lambda self: self.outage is not None)
    @rule()
    def the_gateway_comes_back(self) -> None:
        outage = self.outage
        self.gateway.down = False
        sessions = len(self.gateway.sessions)
        self.world.until(lambda: len(self.gateway.sessions) > sessions, within=300.0)
        outage.time_passed_until(self.world.loop.time())
        self._reach_quiescence()
        assert self.gateway.attempts[outage.first:] == outage.expected, (
            'the attempts of this outage were not made when the backoff says')
        self.outage = None

    @rule(seconds=st.sampled_from([1.0, 29.0, 31.0, 61.0, 125.0, 400.0]))
    def time_passes(self, seconds) -> None:
        world = self.world
        world.settle()
        session = self.gateway.session
        steady = self.outage is None and not self.shut_down and world.set_up()
        probes_before = world.probes(session)
        world.advance(seconds)
        if self.outage is not None:
            self.outage.time_passed_until(world.loop.time())
            return
        if self.shut_down:
            return
        self._reach_quiescence()                # a silent link may have been closed and reconnected meanwhile
        if steady and self.gateway.session is session and not self.frozen_recently:
            # ONE heartbeat: a live request every 30 s, neither none nor two
            sent = world.probes(session) - probes_before
            assert seconds // 30 <= sent <= seconds // 30 + 1, (
                f'{sent} live requests in {seconds:.0f}s on one connection')
        self.frozen_recently = False

    @precondition(lambda self: not self.shut_down)
    @rule(seconds=st.sampled_from([5.0, 20.0, 50.0, 200.0, 1000.0]))
    def the_process_is_frozen(self, seconds) -> None:
        """The clock moves and nothing ran: a laptop lid, a paused container."""
        world = self.world
        world.settle()
        world.loop.suspend(seconds)
        if self.outage is not None:
            self.outage.woke_at(world.loop.time())
            world.settle()
            self.outage.time_passed_until(world.loop.time())
        else:
            world.settle()
            self._reach_quiescence()
        self.frozen_recently = True

    # -- for as long as it takes -------------------------------------------------------------------
    # IDLE and DEAF name no number of attempts and no number of hours, and the
    # rules above reach neither far: time passes by at most 400 s a step, a
    # reconnect meets at most three failing connects and two failing setups,
    # and a long outage is made of freezes, each of which starts the loop's
    # own count again. Measured on the unchanged driver, ten runs: 255 of 319
    # generated outages saw at most one attempt and none more than sixteen,
    # so a loop that gave up after thirteen attempts passed in ten runs of
    # ten; and one that gave up a setup after six tries on a live socket
    # could not fail at all, since no reconnect above meets more than five
    # failures. The two rules below are the same two troubles, lasting.

    @precondition(lambda self: self.outage is not None and getattr(self, 'hours_down', 0) < 3)
    @rule(hours=st.sampled_from([1, 2]))
    def the_gateway_stays_down_for_hours(self, hours) -> None:
        """An outage is not over because it has lasted: thirty attempts an
        hour, each when the backoff says, for as many hours as it takes.
        (At most four hours in one generated sequence: what bounds it is the
        cost of a run, nothing in the property. The pinned sequence below is
        ten hours long, and tests/test_reconnect_loop_retry.py lets a day
        pass.)"""
        world = self.world
        world.settle()
        with world.quietly():
            world.advance(hours * 3600.0)
        self.outage.time_passed_until(world.loop.time())
        self.hours_down = getattr(self, 'hours_down', 0) + hours

    @precondition(lambda self: self.outage is None and not self.shut_down)
    @rule(tries=st.integers(min_value=3, max_value=24))
    def the_socket_drops_and_the_gateway_leaves_open_orders_unanswered_time_after_time(self, tries) -> None:
        """The gateway is reachable, and what setup needs from it does not
        come. Setup fails ``tries`` times in a row on a socket that stays up;
        every failure is followed by the next try, no later than the backoff
        says, until one works."""
        world = self.world
        world.settle()
        self.gateway.unanswered['allOpenOrders'] += tries
        before = len(self.gateway.sessions)
        world.drop()
        # each try waits 30 s for its answer; then the backoff's next wait
        with world.quietly():
            world.advance(sum(wait_before(n) for n in range(1, tries + 2)) + 30.0 * tries + 1.0)
        self._reach_quiescence()
        session = self.gateway.sessions[before]
        asked = session.times('allOpenOrders')
        assert session.outcomes_of('allOpenOrders') == ['silent'] * tries + ['answered'], (
            f'setup was tried {len(asked)} times on a connection that never answered, and then no more')
        assert all(later - earlier <= 30 + 120 for earlier, later in zip(asked, asked[1:]))
        assert self.gateway.unanswered['allOpenOrders'] == 0                # none left behind for another rule

    # -- the gateway still holds the trader's client id --------------------------------------------
    # 'in_use' among CONNECT_FAILURES is the refusal as the reconnect rule above
    # can script it: the next attempt is told IB 326 whatever id it says, and a
    # generated sequence meets it only when it happens to be drawn (measured
    # with the wrapper taking another client id when IB says 326: the machine
    # alone failed in 9 runs of 12; with the rule below, in 12 of 12). The rule
    # below is the same refusal by a gateway that knows WHOSE id it holds, which
    # is what makes the message's advice worth taking: any other id is let in
    # at once.

    @precondition(lambda self: self.outage is None and not self.shut_down)
    @rule(held_for=st.sampled_from([5.0, 20.0, 61.0, 130.0, 400.0]))
    def the_socket_drops_and_the_gateway_goes_on_holding_the_traders_client_id(self, held_for) -> None:
        """The connection that dropped is still there on the gateway's side
        for ``held_for`` seconds, and the trader's client id with it: an
        attempt that says client 7 before then is told IB 326 ("the client
        id is already in use. Retry with a unique client id") and closed,
        and one that says any other id would be accepted. The trader asks
        as client 7 when the backoff says, is let in by the first attempt
        made after the gateway has let go of the id, and by none before."""
        world = self.world
        world.settle()
        before = len(self.gateway.sessions)
        dropped = world.loop.time()
        self.gateway.held_client_ids[7] = dropped + held_for
        world.drop()
        self._reach_quiescence()
        # the model: an attempt after each of the table's waits, the last of them
        # the first that is made when the id is free again
        expected: list[float] = []
        while not expected or expected[-1] < dropped + held_for:
            expected.append((expected[-1] if expected else dropped) + wait_before(len(expected) + 1))
        made = self.gateway.sessions[before:before + len(expected)]
        assert [session.opened_at for session in made] == expected, (
            f'attempts {[session.opened_at - dropped for session in made]} s after the drop; '
            f'the backoff says {[at - dropped for at in expected]}')
        assert [session.outcomes_of('startApi') for session in made] == (
            [['refused']] * (len(expected) - 1) + [['answered']]), (
            'the trader was let in while the gateway held its client id, or turned away after')

    # -- ... for as long as it takes, with the trader's own state changing meanwhile ---------------
    # The two rules that tell an attempt 326 run to the end of their outage in
    # one step, and the process is frozen (above) inside an outage only while
    # the gateway is DOWN - where an attempt is refused before it has said who
    # it is. So no attempt of any sequence was told 326 by a trader whose loop
    # had detected a sleep, which is the one thing the loop does differently
    # in mid-outage: with a loop that takes another client id on 326 ONCE IT
    # HAS DETECTED A SLEEP - a laptop lid, a paused container: exactly where
    # the gateway still holds the connection that died meanwhile - this
    # machine passed in 10 runs of 10, and every pinned sequence with it.
    #
    # The rule below makes the second way a gateway keeps a trader out a state
    # of its own, as the first is: it is UP, and for as long as it lasts it
    # answers every attempt with IB 326. Time passes inside it, hours pass,
    # the process is frozen and wakes, each attempt is due when the backoff
    # says - the model is the same arithmetic as for a gateway that is down,
    # since being told 326 takes an attempt no longer than being refused - and
    # every property is checked after every step of it.
    #
    # The other state the reconnect path goes by is one of the LINK: IB had
    # said 1100 on it. The trader keeps that as the cause for as long as it is
    # down, and gives a silent link five times the patience under it.
    #
    # So what is drawn for the rule below is how such an outage BEGINS: on a
    # link IB had just said 1100 on, or had not; with none, or up to five, of
    # its attempts told 326 before the step is over; and with the process then
    # asleep for a while, or awake. What follows is the other rules'.
    # (Each list begins with the values a run should meet most. What a
    # generated run draws from a list is not even: counted over ten runs, the
    # first of five values made 41% of the draws, the first of six 25%. The
    # loop sees a sleep only in a wait of 8 s or more, that is after two
    # attempts; so those come first, and the long sleep before the rest.)

    def _the_outage_has_seen(self, attempts: int) -> None:
        """Time passes until so many attempts of the outage in progress have
        been made (and the model has been told how late it is)."""
        outage, world = self.outage, self.world
        world.until(lambda: len(self.gateway.attempts) >= outage.first + attempts)
        world.settle()
        outage.time_passed_until(world.loop.time())

    @precondition(lambda self: self.outage is None and not self.shut_down)
    @rule(ib_had_said_1100=st.booleans(),
          told_326_at_once=st.sampled_from([3, 2, 0, 4, 1, 5]),
          then_asleep_for=st.sampled_from([1000.0, 0.0, 400.0, 50.0]))
    def the_socket_drops_and_the_gateway_holds_the_traders_client_id_until_it_lets_go(
            self, ib_had_said_1100=False, told_326_at_once=0, then_asleep_for=0.0) -> None:
        """Another process has the id, or the connection that dropped is
        still there on the gateway's side, and nobody knows for how long:
        every attempt is accepted, says "client 7", is told IB 326 ("Retry
        with a unique client id") and closed - until the gateway lets go,
        which is ``the_gateway_comes_back``. Until then the trader is where
        it is while a gateway is down: not connected, one loop at work, an
        attempt whenever the backoff says. And each of them client 7's."""
        if ib_had_said_1100:
            self.ib_reports_its_own_connectivity(code=1100)
        self.world.settle()
        self.gateway.turning_away = 'in_use'
        self.outage = Outage(self.world.loop.time(), len(self.gateway.attempts))
        self.held_since = len(self.gateway.sessions)        # the first connection of this outage, when there is one
        self.world.drop()
        self.world.settle()
        self._the_outage_has_seen(told_326_at_once)
        if then_asleep_for:
            self.the_process_is_frozen(seconds=then_asleep_for)

    # ... and the same outage once more as ONE step, from the 1100 to the
    # gateway letting go - because what a generated run draws is not spread
    # evenly over the rules. Counted over ten runs (the seeds 4100 to 4109,
    # thirty-odd sequences each), one and the same rule of this machine was
    # drawn anywhere between not once and thirty-two times in a run; a state
    # that only one rule can reach is then missing from a run whenever that
    # rule is. So each of the two states can be reached through either rule:
    # there with 1100 drawn, here with 1100 always and, beside it, the farms
    # the trader holds broken and more attempts before and after the sleep.
    #
    # Measured the way this file measures (above: 9 runs of 12 was not enough)
    # with a loop that takes another client id on 326 only once it has
    # detected a sleep, and with one that takes another only when IB had said
    # 1100 on the link that died. Before these two rules the machine failed
    # in 0 runs of 10 with the first and in 2 of 10 with the second; with the
    # rule above alone and nothing drawn for it, in 5 and 4 of 10; with both
    # rules and their values listed in no particular order, in 10 and 10 of
    # 10 - and in 8 and 10 of 10 on the seeds 5200 to 5209; as they are, in
    # 30 of 30 with each (ten runs from each of the seeds 4100, 5200, 6300).

    @precondition(lambda self: self.outage is None and not self.shut_down)
    @rule(farms_broken=st.sampled_from([(2103, 2105, 2157), (), (2105,)]),
          told_326_before_the_sleep=st.sampled_from([2, 3, 6, 0, 4, 1, 5]),
          asleep_for=st.sampled_from([1000.0, 0.0, 400.0, 50.0]),
          told_326_after_it=st.integers(min_value=1, max_value=4))
    def ib_says_1100_and_the_link_that_said_so_dies_with_the_gateway_holding_the_traders_client_id(
            self, farms_broken, told_326_before_the_sleep, asleep_for, told_326_after_it) -> None:
        """IB reports no farm broken, or one, or every class of them, and
        then that its own link to IBKR is lost (1100) - and the trader holds
        all of it. The socket drops, and the gateway holds the trader's
        client id. So many attempts are told IB 326; the process does not
        run for a while (or does: 0 s), in whichever wait that leaves it in;
        so many more are told 326 after it; the gateway lets go.

        Every attempt was due when the backoff says - started again by a
        sleep it detects, and by nothing else - each was told 326, and the
        trader is let in by the first attempt after the gateway let go. That
        every one of them was client 7's is STRANGER, after the step."""
        for code in farms_broken:
            self.a_farm_is_reported_broken(code=code)
        self.the_socket_drops_and_the_gateway_holds_the_traders_client_id_until_it_lets_go(
            ib_had_said_1100=True, told_326_at_once=told_326_before_the_sleep, then_asleep_for=asleep_for)
        self._the_outage_has_seen(len(self.gateway.attempts) - self.outage.first + told_326_after_it)
        self.connected_and_subscribed_or_still_trying()
        self.an_attempt_made_while_the_gateway_holds_the_client_id_says_who_it_is_and_is_told_so()
        self.the_gateway_comes_back()

    # -- what IB says ------------------------------------------------------------------------------
    @precondition(lambda self: self.outage is None and not self.shut_down)
    @rule(silent=st.integers(min_value=1, max_value=5))
    def the_next_live_requests_get_no_answer(self, silent) -> None:
        self.gateway.unanswered['currentTime'] += silent

    @precondition(lambda self: self.outage is None and not self.shut_down)
    @rule(code=st.sampled_from(sorted(FARMS)))
    def a_farm_is_reported_broken(self, code) -> None:
        self.gateway.error(code, FARMS[code])
        self.world.settle()
        self.farms_reported.add(FARM_NAME[code])

    @precondition(lambda self: self.outage is None and not self.shut_down)
    @rule(code=st.sampled_from([1100, 1102, 1101]))
    def ib_reports_its_own_connectivity(self, code) -> None:
        session = self.gateway.session
        self.gateway.error(code, {1100: 'Connectivity between IB and TWS has been lost.',
                                  1102: 'Connectivity between IB and TWS has been restored - data maintained.',
                                  1101: 'Connectivity between IB and TWS has been restored - data lost.'}[code])
        self.world.settle()
        if code == 1100:
            self.upstream_lost = True
        elif code == 1102:
            self.upstream_lost = False
        else:                                   # data lost: the trader bounces the socket itself
            self.forced.add(session.index)
            self._reach_quiescence()
            assert session.closed_by == 'client' and self.gateway.session is not session

    @precondition(lambda self: self.outage is None and not self.shut_down)
    @rule()
    def the_service_shuts_down(self) -> None:
        world = self.world
        world.settle()
        self.forced.add(self.gateway.session.index)
        world.run(world.trader.shutdown())
        world.settle()
        self.shut_down = True
        self.attempts_at_shutdown = len(self.gateway.attempts)

    # -- the properties --------------------------------------------------------------------------
    @invariant()
    def connected_and_subscribed_or_still_trying(self) -> None:
        world = getattr(self, 'world', None)
        if world is None or self.shut_down:
            return
        if self.outage is None:
            assert world.reconnect_loops() == 0 and not world.reconnecting(), 'a reconnect never finished'
            assert world.ib.isConnected(), 'IDLE: disconnected with nothing reconnecting'
            assert world.set_up(), 'DEAF: connected, nothing retrying, and this connection was never subscribed'
            session = self.gateway.session
            assert session.streams() == {NVDA.conId: 1, BHP.conId: 1}, 'the tickers were not asked for again'
            assert sorted(session.asked('pnlSingle')) == [AAPL.conId, BHP.conId]
        else:
            assert not world.ib.isConnected()
            assert world.reconnect_loops() == 1, 'IDLE: the gateway is unreachable and nothing is trying'
            assert world.reconnecting(), 'the in-progress marker is not set while the loop is at work'
            made = self.gateway.attempts[self.outage.first:]
            assert made == self.outage.expected[:len(made)] and len(made) == len(self.outage.expected), (
                f'attempts at {made}, the backoff says {self.outage.expected}')

    @invariant()
    def nothing_is_there_twice(self) -> None:
        world = getattr(self, 'world', None)
        if world is None or self.shut_down or self.outage is not None:
            return
        trader, ib = world.trader, world.ib
        assert world.reconnect_loops() <= 1
        for event, handler in ((ib.connectedEvent, trader.connected_event),
                               (ib.disconnectedEvent, trader.disconnected_event),
                               (ib.orderStatusEvent, trader.order_tracker.on_trade),
                               (ib.execDetailsEvent, trader.order_tracker.on_execution),
                               (ib.errorEvent, world.client._IBAIORx__handle_error),
                               (ib.pendingTickersEvent, world.client._note_market_data)):
            assert world.handlers(event, handler) == 1
        # the account PnL feed: one callback - none while IB says its own link to IBKR is lost
        assert len(ib.pnlEvent) == (0 if self.upstream_lost else 1)
        assert len(self.gateway.live) == 1, 'more than one socket is open at the gateway'

    @invariant()
    def the_current_connection_is_believed_only_for_what_it_said(self) -> None:
        world = getattr(self, 'world', None)
        if world is None or self.shut_down or self.outage is not None:
            return
        trader = world.trader
        assert trader._farms().down() == sorted(self.farms_reported), 'INHERITED: farms'
        assert trader._ib_upstream_connected is (not self.upstream_lost), 'INHERITED: IBKR connectivity'
        assert trader._positions_synced_ib is world.ib

    @invariant()
    def a_connection_that_answered_is_closed_for_silence_only_after_four_misses_in_a_row(self) -> None:
        world = getattr(self, 'world', None)
        if world is None:
            return
        for session in self.gateway.sessions:
            if session.closed_by != 'client' or session.index in self.forced:
                continue
            outcomes = session.outcomes_of('currentTime')
            assert outcomes and outcomes[-1] == 'silent', (
                f'connection {session.index} was closed by the trader while IB was answering it: {outcomes}')
            last_answer = len(outcomes) - 1 - outcomes[::-1].index('answered') if 'answered' in outcomes else -1
            assert len(outcomes) - 1 - last_answer >= SILENT_PROBES_BEFORE_RECONNECT, (
                f'connection {session.index} was closed by the trader after fewer than four unanswered '
                f'requests in a row of its own: {outcomes}')

    @invariant()
    def after_shutdown_nothing_connects_again(self) -> None:
        world = getattr(self, 'world', None)
        if world is None or not self.shut_down:
            return
        assert len(self.gateway.attempts) == self.attempts_at_shutdown, 'UNDEAD: a connection attempt after shutdown'
        assert self.gateway.live == [] and world.reconnect_loops() == 0

    @invariant()
    def every_connection_was_made_as_this_trader(self) -> None:
        """STRANGER. Who the trader is, in the model's own words - where its
        gateway is, the client id it journals its orders under, the account
        it is pinned to - and every connection the gateway has seen, however
        the one before it ended and whatever the attempts in between met."""
        world = getattr(self, 'world', None)
        if world is None:
            return
        trader = world.trader
        me = ('127.0.0.1', 4002, 7, ['DU_FAKE'])
        assert (trader.ib_server_address, trader.ib_server_port,
                trader.trading_runtime_ib_client_id, [trader.ib_account]) == me
        assert set(self.gateway.attempt_addresses) == {me[:2]}, 'STRANGER: an attempt was made somewhere else'
        for session in self.gateway.sessions:
            # a connection that ended inside its handshake had not yet said who it was
            assert session.client_id in (None, me[2]), (
                f'STRANGER: connection {session.index} was made as client {session.client_id}')
            assert session.asked('accountUpdates') in ([], me[3]), (
                f'STRANGER: connection {session.index} asked for the updates of {session.asked("accountUpdates")}')
            assert set(session.accounts_named('pnl', 'pnlSingle', 'placeOrder')) <= set(me[3]), (
                f'STRANGER: connection {session.index} named {session.accounts}')
        if self.outage is None and not self.shut_down:
            assert world.connections()[-1] == me, (
                f'STRANGER: the trader is connected as {world.connections()[-1]}')

    @invariant()
    def an_attempt_made_while_the_gateway_holds_the_client_id_says_who_it_is_and_is_told_so(self) -> None:
        """Not a harm: what makes STRANGER a statement about IB 326 in an
        outage of the kind the gateway makes by holding the id. Each attempt
        of such an outage was accepted, said which client it was, and was
        answered with IB 326 and nothing else - so a trader that is still
        client 7 at the end of it has declined the invitation once for
        every attempt it made, asleep or awake in between."""
        world = getattr(self, 'world', None)
        if world is None or self.outage is None or self.gateway.turning_away != 'in_use':
            return
        made = self.gateway.sessions[self.held_since:]
        assert len(made) == len(self.gateway.attempts) - self.outage.first, (
            'an attempt made while the gateway held the client id did not get as far as saying who it was')
        for session in made:
            assert session.outcomes_of('startApi') == ['refused'] and session.told == [CLIENT_ID_IN_USE], (
                f'connection {session.index} was not told that its client id is in use: '
                f'{session.outcomes_of("startApi")}, {session.told}')

    @invariant()
    def the_trader_connects_the_way_a_production_trader_does(self) -> None:
        """Not a harm: what makes the harms above statements about the
        trader that runs. Of every attempt the gateway has seen, the first
        was made by the synchronous connect of a starting service and each
        one after it by ``connect_async`` - nothing else is a sequence
        production has - and the trader carries the instant its start
        connected, which ``Trader.connect()`` writes down and nothing else
        does. A reconnect can go by either to tell a trader that has been up
        from one that has not; so a machine whose trader lacks them proves
        what it proves about a trader that has never been started."""
        world = getattr(self, 'world', None)
        if world is None:
            return
        ways = self.gateway.attempt_ways
        assert ways[:1] == ['connect'], (
            f'the first connection of this trader was made by {ways[:1]}: no production trader starts so')
        assert set(ways[1:]) <= {'connect_async'}, (
            f'a connection after the first was made by {sorted(set(map(str, ways[1:])))}')
        assert isinstance(getattr(world.trader, 'last_connect_time', None), datetime.datetime), (
            'the trader does not carry the instant it connected: no production trader is without it')

    @invariant()
    def nothing_failed_where_nobody_was_looking(self) -> None:
        world = getattr(self, 'world', None)
        if world is not None and not self.shut_down:
            assert world.errors == []


# No shrinking: every example boots a trader, and a failing sequence of at most
# twelve steps is short enough to read as it is.
ReconnectDriver.TestCase.settings = settings(
    max_examples=30, stateful_step_count=12, deadline=None,
    phases=(Phase.explicit, Phase.reuse, Phase.generate))
TestReconnectDriver = ReconnectDriver.TestCase


# ------------------------------------------------------------------------------- pinned sequences

INVARIANTS = ('connected_and_subscribed_or_still_trying', 'nothing_is_there_twice',
              'the_current_connection_is_believed_only_for_what_it_said',
              'a_connection_that_answered_is_closed_for_silence_only_after_four_misses_in_a_row',
              'after_shutdown_nothing_connects_again', 'nothing_failed_where_nobody_was_looking')
INVARIANTS += ('every_connection_was_made_as_this_trader',)
INVARIANTS += ('the_trader_connects_the_way_a_production_trader_does',)
INVARIANTS += ('an_attempt_made_while_the_gateway_holds_the_client_id_says_who_it_is_and_is_told_so',)


def _run(*steps) -> ReconnectDriver:
    """One sequence, by hand: every property is checked after every step."""
    state = ReconnectDriver()
    try:
        state.a_trader_connected_and_subscribed()
        for step in (lambda machine: None,) + steps:
            step(state)
            for name in INVARIANTS:
                getattr(state, name)()
    finally:
        state.teardown()
    return state


@pytest.mark.parametrize('request_name, nth', [('allOpenOrders', 1), ('positions', 2)])
def test_trouble_scripted_for_one_reconnect_is_met_there_and_not_in_a_later_outage(request_name, nth):
    """Found by the machine, against its own first draft. Setup's request is
    left unanswered, so setup is run again on the SAME connection - and the
    hangup aimed at that request is still waiting. Left behind, it struck the
    first connection of a LATER outage, whose attempts are counted exactly:
    one attempt was expected and two were made (a false alarm about the
    driver, raised by the model). The rule now meets it where it was asked
    for: the unanswered request, a second drop, the hangup, a clean setup."""
    def trouble(machine):
        before = len(machine.gateway.sessions)
        machine.the_socket_drops_and_the_reconnect_meets_trouble(
            connect_failures=[], setup_failures=[(request_name, 'silent', nth), (request_name, 'hangup', nth)])
        new = machine.gateway.sessions[before:]
        # the unanswered request, then - on the next connection - the hangup, then a clean one
        assert [session.outcomes_of(request_name)[nth - 1] for session in new] == ['silent', 'hangup', 'answered']

    state = _run(trouble,
                 lambda machine: machine.the_gateway_goes_down(),
                 lambda machine: machine.time_passes(seconds=29.0),
                 lambda machine: machine.the_gateway_comes_back())
    assert state.gateway.failures_pending() == []


def test_a_hangup_and_then_an_unanswered_request_are_met_within_one_outage():
    def trouble(machine):
        before = len(machine.gateway.sessions)
        machine.the_socket_drops_and_the_reconnect_meets_trouble(
            connect_failures=['refuse'], setup_failures=[('allOpenOrders', 'hangup', 1), ('allOpenOrders', 'silent', 1)])
        new = machine.gateway.sessions[before:]
        assert [session.outcomes_of('allOpenOrders') for session in new] == [['hangup'], ['silent', 'answered']]

    _run(trouble, lambda machine: machine.the_gateway_goes_down(), lambda machine: machine.the_gateway_comes_back())


def test_pinned_one_answer_then_four_unanswered_requests_close_the_connection_at_the_fourth():
    """TRIGGER-HAPPY as one sequence, because the machine seldom draws it: a
    connection closed for silence AFTER it had answered needs an answered
    request, then four unanswered ones, then two minutes, in that order.
    Measured on the unchanged driver, ten runs: 7 of 413 generated sequences
    got there; with the rule wrong (three misses for four) the machine alone
    failed in 4 runs of 16. So the same statement where it does not depend on
    a draw: one answered request, four unanswered - the trader closes the
    link at the fourth and not before, and ends connected and subscribed on a
    new one."""
    state = _run(lambda machine: machine.time_passes(seconds=31.0),
                 lambda machine: machine.the_next_live_requests_get_no_answer(silent=4),
                 lambda machine: machine.time_passes(seconds=125.0))
    first, second = state.gateway.sessions
    assert first.closed_by == 'client' and first.index not in state.forced
    assert first.outcomes_of('currentTime') == ['answered', 'silent', 'silent', 'silent', 'silent']
    assert second.closed_by is None


def test_pinned_a_fresh_connection_is_not_closed_for_what_the_outage_before_it_left_unanswered():
    """TRIGGER-HAPPY for a connection that has not answered yet (BUG-104, owner
    decision 17c), as one sequence: two answered requests; the socket drops
    and four attempts are refused, a 62 s outage in which the old connection's
    heartbeat fires twice; then the fresh connection's first three live
    requests get no answer. Until the count belonged to one connection the
    two requests made while the socket was down were counted ("Not
    connected"), and the fresh connection was closed at its SECOND unanswered
    request: ['silent', 'silent']. Three of its own leave it open, and the
    fourth request is answered on it."""
    state = _run(lambda machine: machine.time_passes(seconds=61.0),
                 lambda machine: machine.the_socket_drops_and_the_reconnect_meets_trouble(
                     connect_failures=['refuse'] * 4, setup_failures=[]),
                 lambda machine: machine.the_next_live_requests_get_no_answer(silent=3),
                 lambda machine: machine.time_passes(seconds=125.0))
    first, fresh = state.gateway.sessions
    assert first.closed_by != 'client'
    assert fresh.closed_by is None, f'closed by the {fresh.closed_by} after {fresh.outcomes_of("currentTime")}'
    assert fresh.outcomes_of('currentTime')[:4] == ['silent', 'silent', 'silent', 'answered']


def test_pinned_three_unanswered_requests_and_then_an_answer_close_nothing_however_often():
    """The other side of the same line: the count is of misses IN A ROW. Three
    unanswered requests and an answer, twice over - six misses in five minutes
    - and the connection is the one the trader started with."""
    state = _run(lambda machine: machine.time_passes(seconds=31.0),
                 lambda machine: machine.the_next_live_requests_get_no_answer(silent=3),
                 lambda machine: machine.time_passes(seconds=125.0),
                 lambda machine: machine.the_next_live_requests_get_no_answer(silent=3),
                 lambda machine: machine.time_passes(seconds=125.0))
    session, = state.gateway.sessions
    assert session.closed_by is None
    three_missed_and_an_answer = ['silent', 'silent', 'silent', 'answered']
    assert session.outcomes_of('currentTime') == ['answered'] + three_missed_and_an_answer * 2


def test_pinned_a_gateway_down_for_ten_hours_is_being_tried_every_two_minutes_at_the_end_of_them():
    """IDLE as one sequence, so that it does not depend on a draw: the gateway
    goes down and stays down for five hours; the process is then frozen for a
    thousand seconds (the sequence of waits starts again, which is the rule);
    five more hours; the gateway comes back. Every attempt of those ten hours
    is made when the backoff says - more than three hundred of them - and
    after every step exactly one loop is at work with its marker set. A loop
    that gives up after thirteen attempts, after fifty, or after an hour of
    trying fails here every time."""
    outage = {}

    def at_the_end_of_it(machine):
        outage['made'] = machine.gateway.attempts[machine.outage.first:]
        outage['the backoff says'] = list(machine.outage.expected)

    state = _run(lambda machine: machine.the_gateway_goes_down(),
                 lambda machine: machine.the_gateway_stays_down_for_hours(hours=5),
                 lambda machine: machine.the_process_is_frozen(seconds=1000.0),
                 lambda machine: machine.the_gateway_stays_down_for_hours(hours=5),
                 at_the_end_of_it,
                 lambda machine: machine.the_gateway_comes_back())
    assert outage['made'] == outage['the backoff says'] and len(outage['made']) > 300
    waits = [later - earlier for earlier, later in zip(outage['made'], outage['made'][1:])]
    # two minutes apart, all but the two runs of 4 .. 64 s and the one attempt the freeze made late
    assert waits.count(120) == len(waits) - 11 and waits[-1] == 120
    assert [session.closed_by for session in state.gateway.sessions] == ['gateway', None]


def test_pinned_a_setup_that_fails_forty_times_on_a_live_socket_is_run_a_forty_first_time():
    """DEAF as one sequence: the new connection is up and open orders go
    unanswered forty times in a row - an hour and three quarters. The
    forty-first try is made, works, and leaves the trader subscribed. A loop
    that gives a setup up after a handful of tries ends connected, deaf and
    idle, and fails here every time."""
    state = _run(lambda machine: machine.the_socket_drops_and_the_gateway_leaves_open_orders_unanswered_time_after_time(
        tries=40))
    first, second = state.gateway.sessions
    assert len(second.asked('allOpenOrders')) == 41 and second.closed_by is None
    asked = second.times('allOpenOrders')
    assert asked[-1] - asked[0] == (4 + 8 + 16 + 32 + 64) + 120 * 35 + 30 * 40


def test_pinned_the_hundredth_reconnect_leaves_the_trader_as_the_first_did():
    """IDLE, DEAF and TWICE for a link that keeps failing, rather than for one
    long failure. A generated sequence is twelve steps, so nothing here saw
    more than a dozen reconnects of one trader. A hundred and two of them, in
    the three ways a link can end while the gateway is reachable - the socket
    drops, IB says 1101, four live requests in a row go unanswered - with
    every property checked after every step. A trader that reconnects ten
    times and not an eleventh, or leaves one more heartbeat or handler behind
    now and then, fails here every time."""
    def the_socket_drops(machine):
        machine.the_socket_drops_and_the_reconnect_meets_trouble(connect_failures=[], setup_failures=[])

    def ib_says_data_lost(machine):
        machine.ib_reports_its_own_connectivity(code=1101)

    def a_minute_passes(machine):                           # ONE heartbeat: two or three live requests, both answered
        machine.time_passes(seconds=61.0)

    def the_next_four_live_requests_get_no_answer(machine):
        machine.the_next_live_requests_get_no_answer(silent=4)

    def two_minutes_pass(machine):                          # ... and at the fourth the trader closes the socket itself
        machine.time_passes(seconds=125.0)

    three_reconnects = [the_socket_drops, ib_says_data_lost,
                        a_minute_passes, the_next_four_live_requests_get_no_answer, two_minutes_pass]
    state = _run(*three_reconnects * 34)
    sessions = state.gateway.sessions
    assert [session.closed_by for session in sessions] == ['gateway', 'client', 'client'] * 34 + [None]
    silent = [session for session in sessions[2::3] if session.index not in state.forced]
    assert len(silent) == 34
    assert {tuple(session.outcomes_of('currentTime')) for session in silent} == {
        ('answered', 'answered', 'silent', 'silent', 'silent', 'silent')}


def test_pinned_however_its_connections_end_the_trader_comes_back_as_itself():
    """STRANGER as one sequence, so that it does not depend on a draw. The
    socket drops and the reconnect meets a refused attempt, an attempt that
    is hung up on inside its handshake, and a setup cut by a second drop; the
    gateway is down for two minutes; IB says 1101; a link falls silent and is
    closed by the trader. After every step, every connection the gateway has
    seen was made at the trader's address, under its client id and for its
    account - and seven were made in all, six of them complete.

    A trader that comes back under another client id after a failed attempt
    (the tempting answer to IB 326), that names its account on the first
    connection only, or that names the first account the login manages, fails
    here every time."""
    def trouble(machine):
        machine.the_socket_drops_and_the_reconnect_meets_trouble(
            connect_failures=['refuse', 'hangup'], setup_failures=[('positions', 'hangup', 2)])

    state = _run(trouble,
                 lambda machine: machine.the_gateway_goes_down(),
                 lambda machine: machine.time_passes(seconds=125.0),
                 lambda machine: machine.the_gateway_comes_back(),
                 lambda machine: machine.ib_reports_its_own_connectivity(code=1101),
                 lambda machine: machine.time_passes(seconds=61.0),
                 lambda machine: machine.the_next_live_requests_get_no_answer(silent=4),
                 lambda machine: machine.time_passes(seconds=125.0))
    me = ('127.0.0.1', 4002, 7, ['DU_FAKE'])
    hung_up_on = ('127.0.0.1', 4002, None, [])              # it had not yet said who it was
    assert state.world.connections() == [me, hung_up_on, me, me, me, me, me]
    # thirteen attempts in all (six of them refused: one scripted, five while the gateway was down)
    assert state.gateway.attempt_addresses == [me[:2]] * 13
    assert [session.closed_by for session in state.gateway.sessions] == [
        'gateway', 'gateway', 'gateway', 'gateway', 'client', 'client', None]


def test_pinned_a_trader_told_that_its_client_id_is_in_use_asks_again_as_itself_until_it_is_let_in():
    """STRANGER, for the one failed attempt that asks for it in so many
    words. The socket drops; the gateway, which has not yet let go of the
    connection that dropped, answers the next three attempts with IB 326 -
    "Unable to connect as the client id is already in use. Retry with a
    unique client id." - and lets the fourth in. A minute later IB says 1101,
    the trader closes the socket itself, and the same happens again. After
    every step, every connection the gateway has seen was made as client 7:
    nine in all, and each of the six it refused had said so.

    A trader that answers 326 by taking another client id - in the wrapper's
    error handler, in the trader's own watcher of IB's messages, or in the
    reconnect loop when an attempt fails with that reason - fails here every
    time, at the first attempt it makes as somebody else."""
    def the_socket_drops_and_the_gateway_still_holds_the_id(machine):
        machine.the_socket_drops_and_the_reconnect_meets_trouble(
            connect_failures=['in_use', 'in_use', 'in_use'], setup_failures=[])

    def ib_says_data_lost_and_the_gateway_still_holds_the_id(machine):
        machine.gateway.connects.extend(['in_use', 'in_use', 'in_use'])
        machine.ib_reports_its_own_connectivity(code=1101)

    state = _run(the_socket_drops_and_the_gateway_still_holds_the_id,
                 lambda machine: machine.time_passes(seconds=61.0),
                 ib_says_data_lost_and_the_gateway_still_holds_the_id,
                 lambda machine: machine.time_passes(seconds=61.0))
    me = ('127.0.0.1', 4002, 7, ['DU_FAKE'])
    told_in_use = ('127.0.0.1', 4002, 7, [])                # it had said who it was, and got no further
    assert state.world.connections() == [me] + [told_in_use] * 3 + [me] + [told_in_use] * 3 + [me]
    sessions = state.gateway.sessions
    refused = [session for session in sessions if session.outcomes_of('startApi') == ['refused']]
    assert [session.index for session in refused] == [1, 2, 3, 5, 6, 7]
    assert [session.told for session in refused] == [[CLIENT_ID_IN_USE]] * 6
    assert [session.closed_by for session in sessions] == ['gateway'] * 4 + ['client'] + ['gateway'] * 3 + [None]
    assert state.gateway.connects == type(state.gateway.connects)()     # every refusal scripted was met


def test_pinned_while_the_gateway_holds_its_client_id_the_trader_is_let_in_as_nobody_else():
    """The same, with a gateway that knows whose id it holds - the rule
    ``the_socket_drops_and_the_gateway_goes_on_holding_the_traders_client_id``
    as one sequence. The socket drops and the gateway holds client 7's id for
    400 s: any other client would be let in at once, and the trader is
    refused eight times, when the backoff says, before the ninth attempt
    (486 s after the drop) is let in. A minute later the same again with the
    id held for 61 s: four refusals, and the attempt at 62 s is let in.
    Fifteen connections in all, every one of them client 7's.

    A trader that takes the advice in the message is connected six seconds
    after the first drop, as somebody else, and fails here at that step."""
    def held(seconds):
        return lambda machine: machine.the_socket_drops_and_the_gateway_goes_on_holding_the_traders_client_id(
            held_for=seconds)

    state = _run(held(400.0), lambda machine: machine.time_passes(seconds=61.0), held(61.0))
    me = ('127.0.0.1', 4002, 7, ['DU_FAKE'])
    told_in_use = ('127.0.0.1', 4002, 7, [])
    assert state.world.connections() == [me] + [told_in_use] * 8 + [me] + [told_in_use] * 4 + [me]
    sessions = state.gateway.sessions
    first_drop, second_drop = sessions[0].closed_at, sessions[9].closed_at
    assert [session.opened_at - first_drop for session in sessions[1:10]] == [2, 6, 14, 30, 62, 126, 246, 366, 486]
    assert [session.opened_at - second_drop for session in sessions[10:]] == [2, 6, 14, 30, 62]
    assert [session.told for session in sessions if session.outcomes_of('startApi') == ['refused']] == (
        [[CLIENT_ID_IN_USE]] * 12)


def test_pinned_the_trader_is_one_of_four_accounts_of_its_login_and_comes_back_for_that_one():
    """STRANGER, where the login itself would mislead. The trader of this
    machine is pinned to DU_FAKE, and its login manages four accounts: the
    master, listed first; a sibling sub-account; DU_FAKE; another sibling,
    listed last. Each has a book of its own - the master 9,000 of the AAPL
    the trader holds 100 of, the last sibling LONG 1,250 of the BHP the
    trader is short 40 of.

    So the sequence of the test above (trouble on a reconnect, an outage, a
    1101, a silent link: seven connections) is run where "the account the
    login lists last", "the first", "the first that is not a master", "the
    last that is not one" and the alphabetically first and last of the
    sub-accounts are each a different account from the trader's. The
    property is checked after every step; at the end, what the trader holds
    and what its wrapper was given is DU_FAKE's two positions.

    The first half is a statement about the fixture, kept here on purpose:
    with the master as the only other account - which is how this machine
    ran before - a reconnect that named the last account of the list, or
    the first sub-account, named the right one, and STRANGER held of it."""
    def trouble(machine):
        machine.the_socket_drops_and_the_reconnect_meets_trouble(
            connect_failures=['refuse', 'hangup'], setup_failures=[('positions', 'hangup', 2)])

    seen = {}

    def at_the_end_of_it(machine):
        world = machine.world
        seen['managed'] = world.ib.managedAccounts()
        seen['the wrapper holds'] = sorted(
            (item.account, item.contract.conId, float(item.position)) for item in world.ib.portfolio())
        seen['the trader holds'] = sorted(
            (position.account, position.contract.conId, float(position.position))
            for position in world.trader.get_positions())
        seen['every account holds'] = sorted(
            (position.account, position.contract.conId, float(position.position)) for position in world.ib.positions())

    state = _run(trouble,
                 lambda machine: machine.the_gateway_goes_down(),
                 lambda machine: machine.time_passes(seconds=125.0),
                 lambda machine: machine.the_gateway_comes_back(),
                 lambda machine: machine.ib_reports_its_own_connectivity(code=1101),
                 lambda machine: machine.time_passes(seconds=61.0),
                 lambda machine: machine.the_next_live_requests_get_no_answer(silent=4),
                 lambda machine: machine.time_passes(seconds=125.0),
                 at_the_end_of_it)
    mine = 'DU_FAKE'
    managed = seen['managed']
    assert managed == ['DF_MASTER', 'DU_SIBLING', 'DU_FAKE', 'DU_ELDER']
    sub_accounts = [account for account in managed if not account.startswith(('F', 'DF'))]
    for picked_from_the_list in (managed[0], managed[-1], sub_accounts[0], sub_accounts[-1],
                                 min(sub_accounts), max(sub_accounts)):
        assert picked_from_the_list != mine
    # and every one of them has something the trader must not take for its own
    books = seen['every account holds']
    assert {account for account, _con_id, _quantity in books} == set(managed)
    assert ('DF_MASTER', AAPL.conId, 9000.0) in books and ('DU_ELDER', BHP.conId, 1250.0) in books
    assert ('DU_SIBLING', NVDA.conId, 700.0) in books
    # seven connections, six of them complete; each complete one asked for DU_FAKE's updates and no other
    me = ('127.0.0.1', 4002, 7, [mine])
    assert [made for made in state.world.connections() if made[2] is not None] == [me] * 6
    assert len(state.gateway.sessions) == 7
    mine_only = [(mine, AAPL.conId, 100.0), (mine, BHP.conId, -40.0)]
    assert seen['the wrapper holds'] == mine_only and seen['the trader holds'] == mine_only


def test_pinned_a_trader_that_had_been_up_since_the_day_before_is_told_326_and_asks_again_as_itself():
    """STRANGER for the trader that meets IB 326 in production: one that has
    been UP. The trader of every sequence above is seconds old when its link
    goes; a reconnect is what happens to a trader that was running, for an
    hour or for weeks. "Up since yesterday, so the id is held by my own dead
    connection and will not be freed: take another" is the invitation of IB
    326 at its most reasonable, and it can only be accepted by a trader
    that is old.

    So this one is: started the way production starts it, and then up for
    twenty-six hours on every clock it has - its own two records of the wall
    clock (when the process started, when it connected) and the clock
    everything else in it reads, on which its one connection answers 3,120
    heartbeats. Then what was seen on 2026-12-09: four heartbeats go
    unanswered, the trader closes its end, and the gateway - which still
    holds the dead connection - says 326 to three attempts before it lets
    the fourth in. A minute later the socket drops and the gateway holds
    the id for 400 s.

    Fourteen connections, every one of them client 7's; the three that were
    let in asked for DU_FAKE's updates and no other. And the sequence was
    production's: the first connection by the synchronous connect, the
    thirteen after it by ``connect_async``."""
    def it_has_been_up_for_twenty_six_hours(machine):
        machine.world.up_for(26 * 3600.0)
        machine._reach_quiescence()

    def the_link_falls_silent_and_the_gateway_still_holds_the_id(machine):
        machine.gateway.connects.extend(['in_use', 'in_use', 'in_use'])
        machine.the_next_live_requests_get_no_answer(silent=4)
        machine.time_passes(seconds=125.0)

    age = {}

    def how_old_it_is(machine):
        trader, now = machine.world.trader, datetime.datetime.now()
        age['since the process started'] = now - trader.startup_time
        age['since it connected'] = now - trader.last_connect_time

    state = _run(it_has_been_up_for_twenty_six_hours,
                 how_old_it_is,
                 the_link_falls_silent_and_the_gateway_still_holds_the_id,
                 lambda machine: machine.time_passes(seconds=61.0),
                 lambda machine: machine.the_socket_drops_and_the_gateway_goes_on_holding_the_traders_client_id(
                     held_for=400.0))
    a_day_and_two_hours = datetime.timedelta(hours=26)
    assert age['since the process started'] >= a_day_and_two_hours and age['since it connected'] >= a_day_and_two_hours
    me = ('127.0.0.1', 4002, 7, ['DU_FAKE'])
    told_in_use = ('127.0.0.1', 4002, 7, [])
    assert state.world.connections() == [me] + [told_in_use] * 3 + [me] + [told_in_use] * 8 + [me]
    sessions = state.gateway.sessions
    first = sessions[0]
    assert first.closed_by == 'client' and first.index not in state.forced
    assert first.outcomes_of('currentTime') == ['answered'] * (26 * 120) + ['silent'] * 4
    assert [session.told for session in sessions if session.outcomes_of('startApi') == ['refused']] == (
        [[CLIENT_ID_IN_USE]] * 11)
    assert state.gateway.attempt_ways == ['connect'] + ['connect_async'] * 13
    assert state.gateway.connects == type(state.gateway.connects)()     # every refusal scripted was met


def _the_gateway_holds_the_id_until_it_lets_go(machine):
    machine.the_socket_drops_and_the_gateway_holds_the_traders_client_id_until_it_lets_go()


def _ib_says_its_link_to_ibkr_is_lost(machine):
    machine.ib_reports_its_own_connectivity(code=1100)
    status = machine.world.trader.status()
    assert status['ib_upstream_connected'] is False and status['ib_upstream_error'].endswith('has been lost.')


def test_pinned_a_trader_that_slept_while_the_gateway_held_its_client_id_wakes_and_asks_again_as_itself():
    """STRANGER where the reconnect loop itself changes what it does: after
    a sleep. The socket drops and the gateway goes on holding the trader's
    client id; three attempts are told IB 326, at 2, 6 and 14 s. Then the
    process does not run for a thousand seconds - a laptop lid - in the
    middle of the 16 s wait. It wakes; the loop sees that the wait took more
    than three times its length, asks at once and starts its waits again;
    and the gateway, where nothing has slept, says 326 as before. Half a
    minute later the same, for two hundred seconds inside the 32 s wait.
    Then an hour goes by, and the gateway lets go.

    Forty-one attempts are told 326, each due when the backoff says - with
    its two restarts - and each of them client 7's; the forty-second, two
    minutes after the forty-first, is let in as client 7, for DU_FAKE.

    A loop that takes another client id on 326 once it has detected a sleep
    - "nobody is going to free the id of a connection that died while we
    were asleep" - makes its second attempt after waking as somebody else,
    and fails here at that step. (The 2 s and 4 s waits restart nothing
    however long they took, and a sleep there is a sleep all the same: that
    side of the line is in tests/test_reconnect_loop_retry.py.)"""
    outage = {}

    def at_the_end_of_it(machine):
        outage['made'] = machine.gateway.attempts[machine.outage.first:]
        outage['the backoff says'] = list(machine.outage.expected)

    state = _run(_the_gateway_holds_the_id_until_it_lets_go,
                 lambda machine: machine.time_passes(seconds=29.0),             # told 326 at 2, 6 and 14 s
                 lambda machine: machine.the_process_is_frozen(seconds=1000.0),  # asleep in the 16 s wait, and on
                 lambda machine: machine.time_passes(seconds=29.0),             # awake: at once, then after 4, 8, 16 s
                 lambda machine: machine.the_process_is_frozen(seconds=200.0),   # ... and again, in the 32 s wait
                 lambda machine: machine.the_gateway_stays_down_for_hours(hours=1),
                 at_the_end_of_it,
                 lambda machine: machine.the_gateway_comes_back())
    sessions = state.gateway.sessions
    dropped = sessions[0].closed_at
    assert outage['made'] == outage['the backoff says'] and len(outage['made']) == 41
    after_the_drop = [at - dropped for at in outage['made']]
    assert after_the_drop[:13] == [2, 6, 14, 1029, 1033, 1041, 1057, 1258, 1262, 1270, 1286, 1318, 1382]
    assert {later - earlier for earlier, later in zip(after_the_drop[12:], after_the_drop[13:])} == {120}
    me = ('127.0.0.1', 4002, 7, ['DU_FAKE'])
    told_in_use = ('127.0.0.1', 4002, 7, [])                # it had said who it was, each time
    assert state.world.connections() == [me] + [told_in_use] * 41 + [me]
    assert [session.told for session in sessions[1:-1]] == [[CLIENT_ID_IN_USE]] * 41
    assert sessions[-1].opened_at - sessions[-2].opened_at == 120 and sessions[-1].closed_by is None
    assert state.gateway.attempt_ways == ['connect'] + ['connect_async'] * 42


def test_pinned_a_link_that_had_carried_ibs_1100_dies_and_the_trader_told_326_asks_again_as_itself():
    """STRANGER for a link IB itself had given up on. The reconnect path
    goes by that state twice over: the trader keeps IB's 1100 as the cause
    for as long as it is down, and a link that falls silent under a standing
    1100 is given five times the patience before the trader closes it. "The
    gateway has lost IBKR; it will not tidy up the connection that holds our
    id: take another" goes by it a third time.

    So IB says 1100, and then the link that said so dies, in the three ways
    it can - each time with the gateway holding the trader's client id:

    * the socket drops, and the id is held until the gateway lets go, two
      minutes later (five refusals; this gateway says 326 to whoever asks);
    * the socket drops, and the id - client 7's and no other - is held for
      400 s (eight);
    * the link falls silent, the trader closes it at the twentieth
      unanswered request - not the fourth - and three attempts are told
      326.

    Twenty connections, every one of them client 7's; the four that were
    let in asked for DU_FAKE's updates and no other."""
    def held_for_400_seconds(machine):
        machine.the_socket_drops_and_the_gateway_goes_on_holding_the_traders_client_id(held_for=400.0)

    def the_next_twenty_live_requests_get_no_answer_and_the_gateway_will_say_326_three_times(machine):
        machine.gateway.connects.extend(['in_use', 'in_use', 'in_use'])
        machine.the_next_live_requests_get_no_answer(silent=20)

    state = _run(_ib_says_its_link_to_ibkr_is_lost,
                 _the_gateway_holds_the_id_until_it_lets_go,
                 lambda machine: machine.time_passes(seconds=125.0),            # told 326 at 2, 6, 14, 30 and 62 s
                 lambda machine: machine.the_gateway_comes_back(),
                 lambda machine: machine.time_passes(seconds=61.0),
                 _ib_says_its_link_to_ibkr_is_lost,
                 held_for_400_seconds,
                 lambda machine: machine.time_passes(seconds=31.0),             # one answered heartbeat
                 _ib_says_its_link_to_ibkr_is_lost,
                 the_next_twenty_live_requests_get_no_answer_and_the_gateway_will_say_326_three_times,
                 lambda machine: machine.time_passes(seconds=400.0),            # thirteen unanswered: still open
                 lambda machine: machine.time_passes(seconds=400.0))            # the twentieth; 326, 326, 326; let in
    me = ('127.0.0.1', 4002, 7, ['DU_FAKE'])
    told_in_use = ('127.0.0.1', 4002, 7, [])
    assert state.world.connections() == [me] + [told_in_use] * 5 + [me] + [told_in_use] * 8 + [me] + [told_in_use] * 3 + [me]
    sessions = state.gateway.sessions
    assert [session.closed_by for session in sessions] == ['gateway'] * 15 + ['client'] + ['gateway'] * 3 + [None]
    assert [session.told[-1:] for session in sessions if session.outcomes_of('startApi') == ['refused']] == (
        [[CLIENT_ID_IN_USE]] * 16)
    silent = sessions[15]                                   # closed by the trader, and not as IB's 1101 has it closed
    assert silent.index not in state.forced
    heartbeats = silent.outcomes_of('currentTime')
    assert heartbeats[-20:] == ['silent'] * 20 and set(heartbeats[:-20]) == {'answered'}
    # IB had said 1100 on each of the three links that died, and on none of the sixteen refused ones
    assert [code for session in sessions for code, _text in session.told if code == 1100] == [1100] * 3
    assert [[code for code, _text in session.told] for session in (sessions[0], sessions[6], sessions[15])] == [[1100]] * 3
    assert state.gateway.connects == type(state.gateway.connects)()     # every refusal scripted was met
    assert state.gateway.attempt_ways == ['connect'] + ['connect_async'] * 19


def test_pinned_whatever_the_trader_knows_when_it_is_told_326_it_asks_again_as_itself():
    """The two sequences above hold one thing at a time, and a reconnect can
    go by two together - "we slept AND the gateway had lost IBKR". So, in
    one outage: every class of farm is reported broken; IB says 1100; the
    socket drops and the gateway holds the trader's client id until it lets
    go; the process sleeps for a thousand seconds through the 16 s wait;
    seven attempts are told 326 before the gateway lets go.

    And then the one thing an outage can add to that by itself: the trader
    is let in - and thrown out while its setup is waiting for the open
    orders - between two refusals. "It had us a moment ago and closed on
    us: it will not have us under this id" is the invitation of 326 once
    more.

    Fourteen connections, every one of them client 7's."""
    def every_farm_is_reported_broken(machine):
        for code in sorted(FARMS):
            machine.a_farm_is_reported_broken(code=code)

    def let_in_and_thrown_out_between_refusals(machine):
        machine.the_socket_drops_and_the_reconnect_meets_trouble(
            connect_failures=['in_use', 'ok', 'in_use', 'in_use'], setup_failures=[('allOpenOrders', 'hangup', 1)])

    known = {}

    def what_the_trader_knows_when_the_link_has_died(machine):
        known['the farms it holds broken when the link has died'] = machine.world.trader.status()['ib_farms_down']

    def what_the_trader_knows_in_mid_outage(machine):
        status = machine.world.trader.status()
        known['the cause it gives'] = status['ib_upstream_error']
        known['the farms it holds broken'] = status['ib_farms_down']

    state = _run(every_farm_is_reported_broken,
                 _ib_says_its_link_to_ibkr_is_lost,
                 _the_gateway_holds_the_id_until_it_lets_go,
                 what_the_trader_knows_when_the_link_has_died,                  # nothing has answered an attempt yet
                 lambda machine: machine.time_passes(seconds=29.0),             # told 326 at 2, 6 and 14 s
                 lambda machine: machine.the_process_is_frozen(seconds=1000.0),  # asleep; awake: 326 at once
                 what_the_trader_knows_in_mid_outage,
                 lambda machine: machine.time_passes(seconds=29.0),             # ... and after 4, 8 and 16 s
                 lambda machine: machine.the_gateway_comes_back(),
                 lambda machine: machine.time_passes(seconds=61.0),
                 let_in_and_thrown_out_between_refusals)
    # The cause is the dead link's for as long as the trader is down. The farms
    # are the dead link's only until the gateway says anything to a new
    # connection: a farm report belongs to the connection that made it, and
    # what an older IB object was told is dropped at the first message from a
    # new one (Trader._farm_epoch, since 2026-12-11). IB 326 is such a message,
    # so the first refusal, 2 s into the outage, left the trader holding none.
    assert known == {'the farms it holds broken when the link has died': ['secdefil', 'usfarm', 'ushmds'],
                     'the cause it gives': 'Connectivity between IB and TWS has been lost.',
                     'the farms it holds broken': []}
    me = ('127.0.0.1', 4002, 7, ['DU_FAKE'])
    told_in_use = ('127.0.0.1', 4002, 7, [])
    assert state.world.connections() == [me] + [told_in_use] * 7 + [me, told_in_use, me, told_in_use, told_in_use, me]
    sessions = state.gateway.sessions
    dropped = sessions[0].closed_at
    assert [session.opened_at - dropped for session in sessions[1:9]] == [2, 6, 14, 1029, 1033, 1041, 1057, 1089]
    thrown_out = sessions[10]
    assert thrown_out.outcomes_of('allOpenOrders') == ['hangup'] and thrown_out.closed_by == 'gateway'
    assert [session.told[-1:] for session in sessions if session.outcomes_of('startApi') == ['refused']] == (
        [[CLIENT_ID_IN_USE]] * 10)
    assert state.gateway.attempt_ways == ['connect'] + ['connect_async'] * 13


# ------------------------------------------------------------------------- the model's own arithmetic

def test_the_backoff_table_is_two_doubling_to_sixty_four_then_two_minutes():
    assert [wait_before(n) for n in range(1, 11)] == [2, 4, 8, 16, 32, 64, 120, 120, 120, 120]


@pytest.mark.parametrize('frozen_for, expected', [
    (600.0, [2, 6, 14, 614, 618, 626, 642]),        # inside the 16 s wait: late, and the sequence restarts
    (10.0, [2, 6, 14, 30, 62]),                     # the freeze ended inside the wait: nothing changes
    (48.0, [2, 6, 14, 62, 94]),                     # exactly three times the wait: late, no restart
    (48.5, [2, 6, 14, 62.5, 66.5, 74.5, 90.5]),     # just over: restart
])
def test_the_models_sleep_rule(frozen_for, expected):
    outage = Outage(0.0, 0)
    outage.time_passed_until(14.0)                  # three refused attempts; the 16 s wait has just begun
    outage.woke_at(14.0 + frozen_for)
    outage.time_passed_until(100.0 if frozen_for < 100 else 650.0)
    assert outage.expected == expected
