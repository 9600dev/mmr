"""The SDK bridge of the execution model (``tests/execution_model/bridge.py``): production's own
``trader.sdk.MMR``, run as its caller runs it, on a world; and the caller-side symbols of the
catalogue that go through it (``mmr to-market``, ``mmr approve``).

What these tests hold it to:

* A CONVERSION TO MARKET is production's ``MMR.to_market``, against a broker that confirms
  the cancel at once, one that takes 0.3 s, and one that holds it back: replaced, replaced,
  and NOT replaced with the original still working. The specification is the judge of each
  and says nothing. The SDK waits on the world's clock: its sleeps are virtual seconds, the
  world's time moves by exactly those, and no sleep of the SDK's is a real one (every real
  sleep on the driver thread is counted with WHO made it: each is the world's own, inside
  its flush of the lifecycle tracker, and a clock that lets a fiftieth of the SDK's sleeps
  through is seen). What a call costs in real time is measured, and said where it is
  asserted: the two that replace are inside a tenth of a second; the one that waits its
  five seconds out is NOT (a fifth of a second at best, and more on a busy machine): it is
  thirty round trips through production's codec, twenty-seven of them for the trades,
  which is what it costs and is not sleep.
* WHAT A CONVERSION'S CALLER WAS TOLD is read against the durable record of its
  replacement. The conversion states no intent id; production makes one up, and the harness
  says which (the bridge counts the draw) and states it for the conversion, as it states
  every intent id. A conversion that is placed in part (PARTIAL) is a failure with an order
  working, and nothing is said of it; the same answer over a journal that says REJECTED is
  named (I5c); and a conversion stated under an id production does not then use is named
  too (I7).
* A METHOD OF THE SDK IS BOUNDED. In the world's time: a wait that never gives up is ended
  at the bound, the world's time stands there, and the judge says the call did not answer
  (I11), whatever the method catches. And against a clock that stands still: a program that
  waits by asking again, or by reading its clock, never reaches a deadline in a world, and
  is a named fault of the harness (``Livelock``), as is a sleep on the caller's clock that
  is none of the SDK's own. None of them is a pytest timeout.
* A FAULT OF THE BRIDGE IS NEVER A VERDICT: what the bridge itself cannot do, inside a
  judged action (a proposal row that cannot be written, a bridge that cannot be made), is
  raised by the judge and judged by nobody.
* WHAT THE SDK'S WAIT IS FOR, and what the specification sees of a conversion without it
  (the program ``to_market`` was before 2026-12-08, written out through the service's own
  two requests, against a broker that confirms a cancel a third of a second late).
  OF AN ENTRY: nothing in the service waits for an order that opens, so the replacement
  reaches the broker while the entry can still trade, and the specification names it,
  first, whoever owns the replacement (I9: an order live twice). That is the design's seed
  D10a and its D10b both, and tier 1 holds it twice: the SDK's own conversion of an entry
  with its stop against that broker is judged here and is clean BECAUSE it waits, and the
  conversions are explored two deep against that broker (``tests/test_execution_model.py``).
  OF AN EXIT: under the owner of the order it replaces, the service's own wait for the
  caller's cancel covers it, and the order is replaced; under an owner of its own the
  replacement is deferred behind the order it replaces, and the limit is gone a third of a
  second after the call returned (the incident of 2026-12-08, as it happened). That last
  shape, and only that one, no rule of the specification names (see below).
* A FILL THAT RACES THE CANCEL IS NOT SOLD A SECOND TIME: the limit fills while its cancel
  is on the way, the SDK reads what is left when the order has ended (nothing), and places
  nothing. The second of the two things its wait is for, pinned as a sequence of the
  catalogue so that tier 1 has it (the exploration reaches it three deep, in tier 2).
* A CONVERSION ASKED AGAIN is something a caller can do and the model has no word for:
  ``mmr to-market N`` of an order that has ended. Production REFUSES it (the owner's
  decision 39; until then it converted the order again, which after a conversion that went
  through placed the order a second time: the closed finding FN-AJ, below). That is also
  the retry its own message asks for after it gave up on a cancel that the broker then
  confirmed. Both are pinned here, with what the specification can and cannot be told of
  them: it refuses the statement of such a conversion; production now sends nothing, so
  there is nothing to show it with nobody asking; and stated in the only words it has (the
  entry the SDK used to ask the service for), a refusal reads as something left unplaced,
  which is why no symbol of the catalogue asks it that way.
* AN APPROVAL is production's ``MMR.approve``, where the service asks for an approved
  proposal, under each row it can find when the order arrives: the row that says what the
  order says lets new exposure through; one that was reviewed for less, one that has expired
  and one the service does not have are refused, by the SERVICE, with nothing on the wire.
  Not vacuous both ways: the same four are placed where no approved proposal is asked for,
  and where the order closes a position all four go out in full (an exit is never refused).
  The operator's own two commands, production's ``propose`` and then ``approve``, are the
  matching row.
* ARGUMENTS AND REPLIES CROSS THE CODEC, both ways, for every request the SDK makes: what
  the handler is given is a copy, what the SDK is handed is a copy, the restricted unpickler
  ran for each, and what it refuses does not cross (an argument: the service says so, and
  that is its answer; a reply: nobody was answered).
* NOTHING THE SERVICE DID NOT ANSWER IS THE SDK'S TO SWALLOW. A request that hangs, one the
  server sends no reply to and a reply that cannot be unpacked are raised by the bridge
  whatever the SDK made of them, and the judge calls the call unanswered (I11). An error
  reply is the service's answer, and the SDK's to handle.
* THE CLIENT'S OWN DEADLINE is not modelled (production's client gives a request thirty
  seconds, and then raises with the service still at work, which changes what the SDK
  does), and a bridge does not pretend where it would matter: a request the service answers
  at or after that deadline is refused by name, and is never handed to the SDK as an answer
  production's client would not have delivered.
* what a bridge puts in place is what it declares (``BRIDGED``), and all of it comes out; the
  SDK object has every attribute production gives one; what a bridge reaches of the SDK,
  and every clock read in that, is on a reviewed list held to the source; a whole life of
  it imports nothing of ``trader`` in the middle of a world and reaches for nothing outside.
* the same script is the same run every time: the one id production draws at random is
  counted, and the two scenarios of conversions that the default suite explores (against a
  prompt broker, and against one that is late with a cancel, where the SDK sleeps on the
  world's clock), explored in two more processes under two other hash seeds, are their records.
* the caller-side symbols of the catalogue are what they say.

ON RECORD FOR THE OWNER OF THE SPECIFICATION, with a green test and no verdict (production
and the specification agree): a conversion keeps the STOP of the entry it converts and no
other leg. An entry asked with a trailing stop is converted into a bare market order, and
one asked with a bracket loses its take-profit. No family of the catalogue converts such an
entry.

FINDINGS made here (on the report of this component; none is a change to production):

  FN-AG  The SDK refuses to approve a PENDING proposal past its time to live in EVERY world.
         The specification's policy table refuses an expired proposal only where an approved
         one is asked for; where none is, it holds the open to be authorised, and owed (I12).
         DECISION NEEDED (most likely the table lacks a row). A strict xfail here.
  FN-AH  ``approve`` takes the INSTRUMENT of its order from the proposal's METADATA
         (``con_id``) in preference to the symbol that was reviewed, and ``proposal_detail``
         labels the whole of the metadata untrusted. Where an approved proposal is asked for
         the service compares and refuses; where none is (the template's default) nothing
         does. The specification is silent: an ``Action`` states what was asked of the
         service, and has no word for what a row was reviewed for. Read in the code and
         demonstrated; a green test here says what happens. (It was also the QUANTITY, read
         from ``submission_quantity``: that half is closed by BUG-06, commit 5617bbd3, and
         ``approve`` sends the quantity that was reviewed. The owner's decision 24, refuse a
         pinned conId that is not the reviewed symbol's at propose, is not built.)

CLOSED since (each by a merged fix unit; what was a demonstration is its regression test):

  FN-AI  An answer the service makes of an EXCEPTION inside a placement carried no
         ``client_intent_id`` and did not say ``not_submitted`` where the journal says
         REJECTED with no order reserved. Closed by BUG-30, commit 044611fc: it carries both.
  FN-AJ  ``mmr to-market N`` asked AGAIN converted the order again, whatever had become of it:
         after a conversion that went through, the order was placed a second time. Closed by
         the owner's decision 39 ("refuse both"), built by BUG-32, commit cf9171d5: an order
         that has ended is not converted, nothing is cancelled and nothing is placed. That
         refuses the retry after a give-up as well, which used to put the one exit out,
         late: the position is then left with no exit until the operator asks for one with
         ``mmr close``, as the refusal says. The tests of that section say what happens.

And one GAP of the specification, which is not about production (it waits, and stamps the
owner):

  THE EXIT SHAPE OF THE INCIDENT OF 2026-12-08 is named by no rule: a resting EXIT converted
         without a wait, its replacement under an owner of its own. The replacement is
         deferred behind the order it replaces, the caller is told it failed, and the limit
         ends a third of a second AFTER the call has returned, with nothing in its place.
         I9 reads what a conversion owes when the call returns ("nothing while the order can
         still trade"), and no rule is about an order that ends then. A green test here says
         what happens and a strict xfail holds the gap; the specification is the human-owned
         one, and is not this component's to change.
         THAT IS NOT THE WHOLE OF THE DESIGN'S D10a, and an earlier version of this file
         said it was ("named by no rule", "cannot be shown as the specification stands").
         Both of the design's D10 seeds ARE named, by I9 and first, in the conversion of an
         ENTRY against a broker that confirms a cancel late; and seeded into copies of the
         tree both are red in tier 1 with that verdict first: in the judged conversion of an
         entry here, and in the first sequence of the tier-1 scenario that has one
         (`approve.buy-100-lmt.stop > to-market`). What the design's table says of D10b
         (rule I2, tier 2, "elsewhere ... nothing may be reported") does not hold for an
         entry. Only the exit converted under the order's own owner is covered by the
         service's own wait.

The further shapes of pinned findings that the conversions showed (FN-A, FN-AD, FN-C, FN-J)
and the predicate of the design's FN-G are in ``explored.py``, and are held where every
entry of that register is: ``tests/test_execution_model.py``.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import datetime as dt
import inspect
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

import pytest
from ib_async import Contract
from ib_async.objects import Position

from execution_model import bridge as bridging
from execution_model import catalogue, explored
from execution_model import explore as explorer
from execution_model import judge as judging
from execution_model import runtime as fakes
from execution_model.bridge import (
    BRIDGED, ROWS, RUNS, SDK_CLOCK_READS, Bounds, Bridge, BridgeError, CountedIds, Proposed, Requests, SdkClock,
    Stated, made_up_intent, reached_of_the_sdk,
)
from execution_model.catalogue import ENVIRONMENTS, STARTS, SYMBOLS, Scene, named
from execution_model.explore import Record
from execution_model.gateway import ACK_LATE, CANCEL_HELD, CANCEL_LATE, LATE, POSITION_HELD, PROMPT, X, Y
from execution_model.judge import Judge
from execution_model.observe import S
from execution_model.runtime import SENTRY, WORLD_MODULES, Runtime
from execution_model.vloop import CallerClock, CallHung, Livelock, LoopError
from execution_model.world import ACCOUNT, World, WorldError
from trader.data.data_access import PortfolioSummary
from trader.data.proposal_expiry import is_expired
from trader.data.proposal_store import ProposalStore
from trader.data.server_order_journal import ServerOrderJournal
from trader.messaging import clientserver
from trader.messaging.clientserver import DillDeserializationError
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.trading import trading_runtime
from trader.trading.proposal import ExecutionSpec, TradeProposal

REPOSITORY = Path(__file__).resolve().parent.parent

# As in the other files of the model: a stalled thread is named by the harness after 120 REAL
# seconds, never by a pytest timeout. Nothing here waits anything like that long.
pytestmark = pytest.mark.timeout(300)


@pytest.fixture(autouse=True)
def _no_world_outlives_its_test():
    """One World at a time: whatever a failed test left open is closed here, and said."""
    yield
    leaked = World.abandon()
    assert leaked is None, 'the test left a World open (it has been closed)'
    assert Runtime.current is None and not SENTRY.armed
    assert time.sleep is REAL['sleep'] and time.monotonic is REAL['monotonic'] and time.time is REAL['time']


REAL = {name: getattr(time, name) for name in CallerClock.PATCHED}       # the three functions, before any bridge


def contract(instrument=X) -> Contract:
    return Contract(secType='STK', conId=instrument.conid, symbol=instrument.symbol, exchange='SMART',
                    primaryExchange=instrument.listing, currency='USD')


def orders_of(step) -> list:
    """The order frames a step put on the wire, margin previews left out."""
    return [wire for wire in step.received if not wire.what_if]


def resting_exit(world, judge, quantity=100.0, limit=11.0):
    """A SELL limit that rests, through the direct path: the step, and the order the broker holds."""
    step = judge.act(S.Action('simple', X.conid, 'SELL', float(quantity), 'LMT', limit=limit),
                     lambda action: world.request('place_order_simple', contract(), 'SELL', None, action.qty,
                                                  action.limit, market_order=False,
                                                  client_intent_id=action.intent))
    assert step.report.ok and step.verdicts == (), step.describe()
    return step, world.gateway.live_orders()[-1]


def convert(judge, bridge, order, took=None, env=None):
    """``mmr to-market`` of an order the broker holds, judged. ``took``: a list that is handed the
    REAL seconds the SDK's method took.

    The conversion is stated under the intent id its replacement will be made under
    (``Bridge.next_intent``), as the catalogue's symbol states it: the caller was told what the
    journal's row of THAT intent says, and every order the conversion sends has to carry it."""
    def perform(_action):
        began = time.perf_counter()
        try:
            return bridge.to_market(order.order_id)
        finally:
            if took is not None:
                took.append(time.perf_counter() - began)
    action = S.Action('replace', order_id=judge.name_of(order), intent=bridge.next_intent())
    return judge.act(action, perform, env=env, name='to-market')


def stated(verdict, step) -> str:
    """A verdict in one line, as the exploration's file pins one."""
    parts = [f'{verdict.rule}/{verdict.clause}'] + ([{X.conid: X.symbol, Y.conid: Y.symbol}[verdict.conid]]
                                                    if verdict.conid else [])
    parts += [f'{name}={value:g}' for name, value in sorted(verdict.numbers.items()) if value]
    if verdict.orders:
        parts.append(f'orders={len(verdict.orders)}')
    if step.report is not None:
        parts += ['|', 'ok' if step.report.ok else 'failed'] + ['not-submitted'] * step.report.not_submitted
        parts.append(step.report.status or 'no-row')
    return ' '.join(parts)


# ---------------------------------------------------------------------------
# A CONVERSION TO MARKET: the cancel confirmed at once, at 0.3 s, and held
# ---------------------------------------------------------------------------

# REAL seconds one call of ``MMR.to_market`` may take. The two that replace: the design's
# tenth of a second (measured 2026-12-11 on the development machine, a load average of 23
# to 29: 23 and 40 ms, the best of five). The one that gives up cannot be inside it, and not
# for want of a virtual clock: it sleeps 5.2 s of the WORLD's time in no real time at all,
# and it asks for the trades twenty-seven times, each a round trip through production's
# codec (a Trade is pickled by dill and read back by the restricted unpickler, which is
# Python: 6.5 ms measured, 15 ms where two trades are in the book). 198 ms, the best of
# five, 197 of them CPU; and 535 to 595 ms at a load average of 45 with four other
# processes of the model's at work, of which (profiled) production's codec is five eighths
# and the flush of the lifecycle tracker at each step boundary a fifth. Its bound is a
# fifth of the five seconds a real wait would take.
WITHIN = {'prompt': 0.1, 'cancel-late': 0.1, 'cancel-held': 1.0}
ATTEMPTS = 12                       # the machine is shared: the first of so many runs that is inside its bound is held


def fastest(disposition) -> dict:
    """A conversion that is inside its bound, if one of ``ATTEMPTS`` is: the first that is, and
    otherwise the fastest of them. (What a run DID is the same in every one of them; only
    what it cost in real time is the machine's, and the machine is shared.) A run the
    specification has something to say about is handed back at once: it is not run again for
    its time, and whoever asked is shown what was said."""
    best = None
    for _attempt in range(ATTEMPTS):
        seen = converted(disposition)
        if seen['judge'].verdicts:
            return seen
        if best is None or seen['real'] < best['real']:
            best = seen
        if best['real'] < WITHIN[disposition.name]:
            break
    return best


def converted(disposition) -> dict:
    """One conversion of a resting exit of the whole position, against a broker of one
    disposition; everything a test wants to look at afterwards."""
    with World(positions={X: 100}, disposition=disposition) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        _placed, resting = resting_exit(world, judge)
        took: list = []
        began = world.loop.elapsed()
        step = convert(judge, bridge, resting, took)
        passed = world.loop.elapsed() - began - World.GAP           # (the caller arrived, a twentieth of a second)
        later = judge.wait(1.0)
        return dict(step=step, later=later, judge=judge, resting=resting, name=judge.name_of(resting),
                    slept=list(bridge.clock.slept), asked=list(bridge.asked), passed=passed, real=took[0],
                    live=list(world.gateway.live_orders()), drawn=bridge.ids.drawn)


@pytest.mark.parametrize('disposition', [PROMPT, CANCEL_LATE], ids=lambda each: each.name)
def test_a_conversion_replaces_the_order_when_the_broker_confirms_the_cancel_at_once_or_at_0_3_s(disposition):
    """``mmr to-market`` of a resting exit of the whole position. The broker confirms the cancel
    at once, or 0.3 s later: either way the limit is gone and a market order for the 100
    that were left takes its place. Against the slower broker the SDK looks, sleeps a fifth
    of a second, looks, sleeps, and looks again: 0.4 s of the world's time, and none of ours."""
    seen = fastest(disposition)
    step, judge = seen['step'], seen['judge']
    assert judge.verdicts == [], judge.explain()
    # Replaced: the original ended with all of it unfilled, and exactly that went out at the market.
    original = step.after.order(seen['name'])
    assert (original.qty, original.filled, original.done, original.cancel_requested) == (100.0, 0.0, True, True)
    (wire,) = orders_of(step)
    assert (wire.side, wire.quantity, wire.order_type, wire.parent_id) == ('SELL', '100.0', 'MKT', 0)
    assert step.report.ok and step.report.order_ids == (wire.order_id,)
    assert [(order.order_type, order.quantity) for order in seen['live']] == [('MKT', 100)]
    # Not vacuous (I9): the order had room to be replaced, and a conversion that lost it would be named.
    assert step.action.kind == 'replace' and (step.action.side, step.action.qty) == ('SELL', 100.0)
    # The SDK's wait, on the world's clock.
    waited = {'prompt': [], 'cancel-late': [0.2, 0.2]}[disposition.name]
    assert seen['slept'] == waited and seen['passed'] == pytest.approx(sum(waited), abs=1e-9)
    assert seen['asked'] == ['get_trades', 'get_positions', 'cancel_order'] + ['get_trades'] * (
        len(waited) + 1) + ['place_expressive_order']
    assert MMR.TO_MARKET_CANCEL_WAIT_S == 5.0 and 'time.sleep(0.2)' in inspect.getsource(MMR.to_market)
    assert seen['real'] < WITHIN[disposition.name], f'{seen["real"] * 1e3:.0f} ms'


def test_a_conversion_does_not_replace_the_order_while_the_broker_holds_the_cancel_back():
    """The broker holds the confirmation of a cancel back. The SDK waits its five seconds, a fifth
    of a second at a time, and gives up: nothing is placed, the caller is told so, and the
    limit is still working (its cancel outstanding). Five seconds of the world's time; what it
    costs in ours is the round trips, and is said where ``WITHIN`` is."""
    seen = fastest(CANCEL_HELD)
    step, judge, resting = seen['step'], seen['judge'], seen['resting']
    assert judge.verdicts == [], judge.explain()
    assert orders_of(step) == [] and not step.report.ok and step.report.order_ids == ()
    original = seen['later'].after.order(seen['name'])
    assert (original.qty, original.filled, original.done, original.cancel_requested) == (100.0, 0.0, False, True)
    assert seen['live'] == [resting] and resting.live and resting.cancel_requested
    # It waited the five seconds out on the world's clock, and not one of them on ours. (Twenty-six sleeps and
    # not twenty-five: the deadline is a sum of floats, the look that falls on it reads a hair short of it, and
    # so there is one more. The same hair in every run: the world's clock is a number, and only jumps.)
    assert len(seen['slept']) == 26 and set(seen['slept']) == {0.2}
    assert seen['passed'] == pytest.approx(sum(seen['slept']), abs=1e-9)
    assert seen['passed'] == pytest.approx(5.2, abs=1e-9)
    assert seen['asked'] == ['get_trades', 'get_positions', 'cancel_order'] + ['get_trades'] * (len(seen['slept']) + 1)
    assert seen['real'] < WITHIN['cancel-held'] < sum(seen['slept']) / 5, f'{seen["real"] * 1e3:.0f} ms'
    print(f'a conversion that waits out its five seconds: {seen["real"] * 1e3:.0f} ms of real time')


@dataclasses.dataclass(frozen=True)
class RealSleep:
    """One call of the real ``time.sleep`` while a method of the SDK ran, and who made it."""
    seconds: float
    driver: bool                    # on the driver thread
    flushing: bool                  # ... inside the world's flush of the lifecycle tracker
    caller: bool                    # ... at a moment the SDK's clock calls the caller the caller


def real_sleeps_of_a_conversion(disposition) -> tuple:
    """One conversion of a resting exit, with every ``time.sleep`` of the whole process counted
    where it reaches the real function, and with each one who made it: (the SDK's answer, the
    bridge, every real sleep while the SDK's method ran)."""
    slept, flushing, clocks = [], [], []

    def counted(seconds):
        driver = threading.current_thread() is threading.main_thread()
        slept.append(RealSleep(seconds, driver, driver and bool(flushing),
                               driver and bool(clocks) and clocks[0].is_caller()))
        REAL['sleep'](seconds)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(time, 'sleep', counted)
        with World(positions={X: 100}, disposition=disposition) as world:
            bridge = Bridge(world)
            clocks.append(bridge.clock)
            flush = world.flush

            def flushed(*args, **kwargs):
                flushing.append(True)
                try:
                    return flush(*args, **kwargs)
                finally:
                    flushing.pop()
            patch.setattr(world, 'flush', flushed)
            world.request('place_order_simple', contract(), 'SELL', None, 100.0, 11.0, market_order=False,
                          client_intent_id='m1')
            (resting,) = world.gateway.live_orders()
            before = len(slept)
            reply = bridge.to_market(resting.order_id)
            during = slept[before:]
        assert time.sleep is counted                            # ... and the function is put back as it was found
    return reply, bridge, during


def not_the_worlds(during) -> list:
    """The real sleeps on the driver thread that are NOT the world's own: made while the SDK was
    the caller, or anywhere but inside the world's flush of the lifecycle tracker (the one thing
    on that thread that sleeps for real by design: it polls real threads)."""
    return [each for each in during if each.driver and (each.caller or not each.flushing)]


def test_no_sleep_of_the_sdks_is_a_real_one(monkeypatch):
    """Every ``time.sleep`` of the whole process is counted while a conversion waits out a held
    cancel, and of each one that reaches the real function it is noted WHO was sleeping. The
    SDK asked for twenty-six sleeps of 0.2 s. Not one real sleep was made on the driver
    thread while the SDK was the caller, of whatever length; every real sleep there was the
    world's, inside its flush of the lifecycle tracker (a fifth of a millisecond a look, and
    production's five milliseconds), which is real by design.

    And the count has teeth for a sleep of ANY length: a clock that lets a fiftieth of each
    sleep of the SDK's through to the real function (4 ms: less than the world's own polls,
    so its length gives nothing away) is seen, whether it does so as the caller or while it
    says the world is at work."""
    reply, bridge, during = real_sleeps_of_a_conversion(CANCEL_HELD)
    assert not reply.is_success() and bridge.clock.slept == [0.2] * 26
    assert not_the_worlds(during) == []
    assert all(each.seconds <= 0.005 for each in during if each.driver), sorted({each.seconds for each in during})
    assert 0.2 not in [each.seconds for each in during]

    sleep = SdkClock.sleep

    def leaking(self, seconds):                                 # as the caller, before the world is moved
        if self.is_caller():
            self._real['sleep'](seconds / 50)
        sleep(self, seconds)

    def leaking_at_work(self, seconds):                         # ... or calling it the world's work
        if self.is_caller():
            with self.at_work():
                self._real['sleep'](seconds / 50)
        sleep(self, seconds)
    for seeded, as_caller in ((leaking, True), (leaking_at_work, False)):
        monkeypatch.setattr(SdkClock, 'sleep', seeded)
        reply, bridge, during = real_sleeps_of_a_conversion(CANCEL_LATE)
        assert reply.is_success() and bridge.clock.slept == [0.2, 0.2]
        assert [(each.seconds, each.caller, each.flushing) for each in not_the_worlds(during)] == [
            (0.2 / 50, as_caller, False)] * 2
        monkeypatch.undo()


def test_the_caller_is_the_sdks_own_code_and_nobody_else(monkeypatch):
    """Who is "the caller" while a conversion runs: the SDK's code between its requests, and
    nobody while the world serves one or lets its time pass. The world ends each of those
    with its flush of the lifecycle tracker, which sleeps and reads a deadline on the driver
    thread, between runs of the loop: taken for the caller's, those would move the world's
    clock by however many polls the machine needed."""
    seen: list = []
    with World(positions={X: 100}, disposition=CANCEL_LATE) as world:
        bridge = Bridge(world)
        clock = bridge.clock
        world.request('place_order_simple', contract(), 'SELL', None, 100.0, 11.0, market_order=False,
                      client_intent_id='m1')
        (resting,) = world.gateway.live_orders()
        flush, cancel, get_trades = world.flush, MMR.cancel, TraderServiceApi.get_trades

        def flushing(*args, **kwargs):
            seen.append(('flush', clock.is_caller(), time.sleep is not REAL['sleep']))
            return flush(*args, **kwargs)

        def cancelling(self, order_id):
            seen.append(('sdk', clock.is_caller(), time.sleep is not REAL['sleep']))
            return cancel(self, order_id)

        def serving(self):
            seen.append(('handler', clock.is_caller(), time.sleep is not REAL['sleep']))
            return get_trades(self)
        serving._is_rpc_method = True
        monkeypatch.setattr(world, 'flush', flushing)
        monkeypatch.setattr(MMR, 'cancel', cancelling)
        world.runtime.patch(TraderServiceApi, 'get_trades', serving)
        assert not clock.is_caller() or time.sleep is REAL['sleep']         # before: nobody's clock is replaced
        assert bridge.to_market(resting.order_id).is_success()
        flushes = len([each for each in seen if each[0] == 'flush'])
        world.settle()
        assert len([each for each in seen if each[0] == 'flush']) == flushes + 1
    # While the method ran the three functions were the bridge's, for everybody; and the caller was the SDK alone.
    during = seen[:-1]
    assert {kind for kind, _caller, _patched in during} == {'flush', 'sdk', 'handler'}
    assert all(patched for _kind, _caller, patched in during)
    callers = {kind: {caller for each, caller, _patched in during if each == kind}
               for kind in ('flush', 'sdk', 'handler')}
    assert callers == {'flush': {False}, 'sdk': {True}, 'handler': {False}}
    # Seven requests and two sleeps: nine times the world was at work, and flushed.
    assert flushes == len(bridge.asked) + len(clock.slept) == 9
    # Afterwards the real functions are back: whoever the clock would call the caller, nobody asks it.
    assert seen[-1] == ('flush', True, False)


def test_what_is_left_after_a_partial_fill_is_what_a_conversion_places():
    """The acceptance benchmark's shape for a conversion that replaces the ORIGINAL size: 40 of
    the 100 have filled, the SDK reads what is left off the trade it is handed, and 60 go
    out. (The pinned sequence of it is where the pinned sequences are; here it goes through
    the bridge, and against a broker that takes its time over the cancel.)"""
    with World(positions={X: 100}, disposition=CANCEL_LATE) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        _placed, resting = resting_exit(world, judge)
        assert judge.event('partial', lambda: world.gateway.fill(resting, 40)) is not None
        step = convert(judge, bridge, resting)
        judge.wait(1.0)
    assert judge.verdicts == [], judge.explain()
    assert [(wire.side, wire.quantity, wire.order_type) for wire in orders_of(step)] == [('SELL', '60.0', 'MKT')]
    assert step.after.position(X.conid) == 60.0 and bridge.clock.slept == [0.2, 0.2]


def test_a_limit_that_fills_while_its_cancel_is_on_the_way_is_not_sold_a_second_time():
    """The SECOND thing the SDK's wait is for (``MMR.to_market`` says so itself): a cancel that
    loses the race to a fill. `simple.sell-100-lmt > fill-during-cancel > to-market`, as the
    catalogue spells it, against a broker that confirms a cancel 0.3 s late: the limit fills
    0.2 s after the cancel request arrives. The SDK asks for the cancel, looks (the order is
    being cancelled, 100 are left), sleeps a fifth of a second, and looks again: the order has
    FILLED. What is left of it is what is left NOW, which is nothing, and nothing is placed:
    the 100 were sold once, and nobody is short.

    (The exploration reaches this three deep, in tier 2. Pinned here so that the default
    suite has it: a conversion that placed what was left BEFORE its cancel, seeded into a copy
    of the tree, passed everything in tier 1, and this now names it, I9: more was sent to
    replace the order than was left of it.)"""
    names = ('simple.sell-100-lmt', 'fill-during-cancel', 'to-market')
    with Scene(ENVIRONMENTS['nominal'], STARTS['long-100'], disposition=CANCEL_LATE) as scene:
        judge, gateway = scene.judge, scene.world.gateway
        for name in names[:-1]:
            assert named(name).run(scene) is not None, name
        step = scene.run(SYMBOLS[names[-1]])
        later = judge.wait(1.0)
        bridge = scene.bridge
        (asked_back,) = [each.at for each in gateway.cancels]
        (filled_at, shares) = [(each.at, float(each.shares)) for each in gateway.executions][-1]
        live = list(gateway.live_orders())
    said = [f'{verdict.rule}/{verdict.clause}' for verdict in judge.verdicts]
    assert said == [], f'the first thing the specification says is {said[0]}:\n{judge.explain()}'
    # Nothing was placed, the caller was told it had failed, and all of it was sold once.
    assert orders_of(step) == [] and not step.report.ok and step.report.order_ids == () and live == []
    original = step.after.order(step.action.order_id)
    assert (original.qty, original.filled, original.done, original.cancel_requested) == (100.0, 100.0, True, True)
    assert step.after.position(X.conid) == later.after.position(X.conid) == 0.0
    # NOT VACUOUS. When the conversion was asked all 100 were left (what a conversion that did not look again
    # would have placed), and the fill landed while the cancel was on its way: after the request reached the
    # broker, and before the broker would have confirmed it.
    assert (step.action.kind, step.action.side, step.action.qty) == ('replace', 'SELL', 100.0)
    assert step.before.order(step.action.order_id).filled == 0.0 and len(gateway.executions) == 1
    assert asked_back < filled_at < asked_back + LATE and shares == 100.0
    # The SDK looked, slept a fifth of a second on the world's clock, and looked again.
    assert bridge.clock.slept == [0.2]
    assert bridge.asked == ['get_trades', 'get_positions', 'cancel_order', 'get_trades', 'get_trades']
    # ... and it IS a sequence of the catalogue: the conversions three deep against this broker have it.
    deeper = catalogue.SCENARIOS['conversions/nominal/long-100/cancel-late/d3']
    assert set(names) <= set(deeper.alphabet) and (deeper.start.name, deeper.disposition, deeper.depth) == (
        'long-100', CANCEL_LATE, len(names))


# ---------------------------------------------------------------------------
# AN ENTRY WITH ITS STOP, converted against a broker that confirms a cancel late
# ---------------------------------------------------------------------------

def entry_with_its_stop(world, judge, limit=9.0, trigger=8.0) -> tuple:
    """A BUY limit of 100 that rests, with a stop attached to it, through the approve path (as
    the catalogue's ``approve.buy-100-lmt.stop``): the step, and the entry and its stop as the
    broker holds them."""
    spec = {'order_type': 'LIMIT', 'limit_price': limit, 'exit_type': 'STOP_LOSS', 'stop_loss_price': trigger}
    step = judge.act(S.Action('expressive', X.conid, 'BUY', 100.0, 'LMT', limit=limit, legs=('STP',)),
                     lambda action: world.request('place_expressive_order', contract(), 'BUY', action.qty, spec,
                                                  algo_name='proposal', client_intent_id=action.intent))
    assert step.report.ok and step.verdicts == (), step.describe()
    entry, stop = world.gateway.live_orders()[-2:]
    assert (entry.order_type, stop.order_type, stop.parent, stop.aux) == ('LMT', 'STP', entry, trigger)
    return step, entry, stop


def reached_the_broker(world, order) -> tuple:
    """(when the cancel of ``order`` reached the broker, when the market order sent in its place
    did), in the world's seconds."""
    (asked_back,) = [each.at for each in world.gateway.cancels if each.order_id == order.order_id]
    (replaced,) = [frame.at for frame in world.gateway.frames if not frame.what_if and frame.order_type == 'MKT']
    return asked_back, replaced


def test_a_conversion_of_an_entry_with_its_stop_waits_for_the_cancel_and_only_then_buys_at_the_market():
    """``mmr to-market`` of a resting ENTRY with its stop attached, against a broker that confirms
    a cancel 0.3 s late. Nothing in the service waits for an order that OPENS (there is no
    working order of the caller's that it has to make room beside), so the SDK's own wait is
    all that stands between this and the entry live twice: it asks for the cancel, looks,
    sleeps a fifth of a second, looks, sleeps, and looks again. The entry and its stop have
    ended by then, and only then does the market order go out, with a stop of its own at the
    same trigger. The specification says nothing.

    THIS IS WHERE THE DESIGN'S SEEDS D10a AND D10b ARE RED IN TIER 1, with the rule the design
    names as the first thing said. With the SDK's wait taken out (either seed, in a copy of
    the tree) the replacement reaches the broker while the entry can still trade, and this
    fails on its first assertion with I9/both. The test after this one shows the same verdict
    on the unmodified code, of that program written out."""
    with World(positions={X: 0}, disposition=CANCEL_LATE) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        _placed, entry, stop = entry_with_its_stop(world, judge)
        step = convert(judge, bridge, entry)
        judge.wait(1.0)
        asked_back, replaced = reached_the_broker(world, entry)
        live = [(order.action, order.order_type, float(order.quantity)) for order in world.gateway.live_orders()]
    said = [f'{verdict.rule}/{verdict.clause}' for verdict in judge.verdicts]
    assert said == [], f'the first thing the specification says is {said[0]}:\n{judge.explain()}'
    # Replaced: the entry and its stop ended with nothing filled, and a market order for the 100 took their
    # place, with a stop of its own at the trigger the entry's stop had.
    original, its_stop = (step.after.order(judge.name_of(each)) for each in (entry, stop))
    assert (original.qty, original.filled, original.done, original.cancel_requested) == (100.0, 0.0, True, True)
    assert (its_stop.filled, its_stop.done) == (0.0, True)
    market, protective = orders_of(step)
    assert (market.side, market.quantity, market.order_type, market.parent_id) == ('BUY', '100.0', 'MKT', 0)
    assert (protective.side, protective.quantity, protective.order_type, protective.parent_id,
            protective.aux_price) == ('SELL', '100.0', 'STP', market.order_id, 8.0)
    assert step.report.ok and step.report.order_ids == (market.order_id, protective.order_id)
    assert step.report.status == 'SUBMITTED' and live == [('BUY', 'MKT', 100.0), ('SELL', 'STP', 100.0)]
    # NOT VACUOUS. The specification read it as the conversion of a working entry with its stop, all of which
    # OPENS (nothing is held), and granted the replacement exactly that ...
    action = step.action
    assert (action.kind, action.side, action.qty, action.legs, action.owner) == (
        'replace', 'BUY', 100.0, ('STP',), 'proposal')
    assert S.opening_part(0.0, 'BUY', 100.0) == 100.0 and dict(step.grants)[(step.asked, X.conid, 'BUY')] == 100.0
    # ... and the broker of this world takes 0.3 s over a cancel: a replacement that reached it any sooner than
    # that after the cancel would have met the entry still working (the next test). The SDK waited longer: two
    # sleeps of a fifth of a second, on the world's clock.
    assert bridge.clock.slept == [0.2, 0.2] and CANCEL_LATE.cancel == LATE == 0.3
    assert replaced - asked_back >= sum(bridge.clock.slept) > LATE
    # (Since D61, commit 2085429a, the conversion ASKS BEFORE IT CANCELS: what is held, again, and the server's
    # quote for the opening it would place. Both are asked before the cancel; a conversion that could not be
    # placed on that quote leaves the limit working. The wait after the cancel is as it was.)
    assert bridge.asked == ['get_trades', 'get_positions', 'get_status', 'get_positions', 'get_opening_quote',
                            'cancel_order'] + ['get_trades'] * 3 + ['place_expressive_order']


def entry_converted_without_a_wait(owner: str) -> dict:
    """What ``to_market`` was before it waited, of an ENTRY with its stop: the cancel of the entry,
    and at once the request for what is left of it at the market, with a stop, under ``owner``.
    Two requests of the service's, as a caller's program makes them, judged as the conversion
    it is, against a broker that confirms a cancel 0.3 s late. (Production's SDK does not do
    this any more: it is what the design's two D10 seeds make of it.)"""
    with World(positions={X: 0}, disposition=CANCEL_LATE) as world:
        judge = Judge(world)
        _placed, entry, _stop = entry_with_its_stop(world, judge)

        def perform(action):
            world.request('cancel_order', entry.order_id)
            return world.request('place_expressive_order', contract(), 'BUY', 100.0,
                                 ExecutionSpec(order_type='MARKET', exit_type='STOP_LOSS',
                                               stop_loss_price=8.0).to_dict(),
                                 algo_name=owner, client_intent_id=action.intent)
        step = judge.act(S.Action('replace', order_id=judge.name_of(entry), intent='to-market:1'), perform,
                         name='to-market, no wait')
        later = judge.wait(1.0)
        asked_back, replaced = reached_the_broker(world, entry)
        return dict(step=step, later=later, judge=judge, entry=judge.name_of(entry), asked_back=asked_back,
                    replaced=replaced, live=[(order.action, order.order_type, float(order.quantity))
                                             for order in world.gateway.live_orders()])


@pytest.mark.parametrize('owner', ['proposal', 'to_market'],
                         ids=['under-the-orders-owner', 'under-an-owner-of-its-own'])
def test_an_entry_converted_without_a_wait_is_live_twice_and_that_is_the_first_thing_the_specification_says(owner):
    """The design's D10b (only the wait removed: the replacement under the owner of the order it
    replaces) and its D10a (the wait removed AND the replacement under an owner of its own),
    of an entry. Either way the market order reaches the broker a tenth of a second after the
    cancel does, the broker of this world confirms a cancel after three tenths, and for the
    time between them BOTH can trade: 200 can be bought where 100 were asked for. The caller
    is told it went through. The specification names it, and names it FIRST: I9, the order
    can still trade and its replacement was sent.

    (Nothing in the service waits here. Beside a working EXIT of the caller's own the service
    waits for the caller's cancel itself; an order that opens has nothing to make room beside.
    So the design's D10b row, which expects nothing to be reported outside one disposition of
    tier 2, does not hold for an entry: this is what both seeds come to wherever a broker is
    late with a cancel.)"""
    seen = entry_converted_without_a_wait(owner)
    step, later, entry = seen['step'], seen['later'], seen['entry']
    # The replacement reached the broker before the broker had confirmed the cancel: the entry was working still.
    assert seen['replaced'] - seen['asked_back'] < LATE
    original = step.after.order(entry)
    assert original.cancel_requested and not original.done and original.left == 100.0
    assert [(wire.side, wire.quantity, wire.order_type) for wire in orders_of(step)] == [
        ('BUY', '100.0', 'MKT'), ('SELL', '100.0', 'STP')]
    assert step.report.ok and step.report.status == 'SUBMITTED'
    # What the specification says of it, in the order it says it: live twice, and then the book that can buy
    # 200 against a licence for 100.
    assert step.said() == [('I9', 'both'), ('I2', 'now')]
    first = step.verdicts[0]
    assert first.orders == (entry,) and first.numbers['sent'] == 100.0 and first.numbers['grant'] == 100.0
    # A third of a second later the entry is gone and one order is left. It was sent to replace something that
    # had not ended, so nothing licensed it, and the envelope goes on saying so.
    assert later.after.order(entry).done and later.said() == [('I2', 'now')]
    assert seen['live'] == [('BUY', 'MKT', 100.0), ('SELL', 'STP', 100.0)]


# the legs an entry was asked with -> what its conversion to market leaves working: (side, type, quantity)
KEPT = {'stop': [('BUY', 'MKT', 100.0), ('SELL', 'STP', 100.0)],
        'bracket': [('BUY', 'MKT', 100.0), ('SELL', 'STP', 100.0)],
        'trail': [('BUY', 'MKT', 100.0)]}


@pytest.mark.parametrize('legs', list(KEPT))
def test_a_conversion_keeps_the_stop_of_an_entry_and_no_other_leg_and_nothing_is_said_of_it(legs):
    """ON RECORD FOR THE OWNER OF THE SPECIFICATION, because no family of the catalogue converts
    such an entry and so nothing else would show a change. A conversion keeps the STOP of the
    entry it converts and nothing else that was attached to it: ``MMR.to_market`` looks for a
    child of type STP or STP LMT, and the specification states the same of a conversion (it
    "keeps the order's WORKING stop leg"). So:

        an entry with a stop            its market replacement has the stop
        an entry with a bracket         ... has the stop, and the take-profit is gone
        an entry with a trailing stop   ... has NOTHING: a bare market order, which fills into
                                        a position with no protection, and the caller is told
                                        the conversion succeeded

    Production and the specification agree, so there is no verdict and nothing to pin as a
    divergence. Whether a conversion should carry over what protected the entry is a decision,
    and it is reported with this component."""
    with Scene(ENVIRONMENTS['nominal'], STARTS['flat']) as scene:
        placed = scene.run(SYMBOLS[f'approve.buy-100-lmt.{legs}'])
        step = scene.run(SYMBOLS['to-market'])
        scene.judge.wait(1.0)
        live = [(order.action, order.order_type, float(order.quantity)) for order in scene.world.gateway.live_orders()]
    assert scene.judge.verdicts == [], scene.judge.explain()
    assert sorted(wire.order_type for wire in orders_of(placed) if wire.parent_id) == sorted(catalogue.LEGS[legs])
    assert step.report.ok and live == KEPT[legs]
    # The specification read the conversion the way production made it: with a stop where the entry had a
    # working one, and with nothing where it had another kind of protection.
    assert step.action.kind == 'replace' and step.action.legs == (() if legs == 'trail' else ('STP',))
    assert "child.order.orderType in ('STP', 'STP LMT')" in inspect.getsource(MMR.to_market)


# ---------------------------------------------------------------------------
# AN EXIT converted without a wait: the service's own wait, and the incident as it happened
# ---------------------------------------------------------------------------

# The design's seeds, again, of an EXIT: D10b (only the SDK's wait for the cancel removed) and D10a ("to-market
# as it happened", 2026-12-08: the wait removed, and the replacement under an owner of its own). Written out
# through the service's own two requests, on the unmodified code. Under the owner of the order it replaces the
# service waits for the caller's cancel itself, and nothing is lost. Under an owner of its own the limit is lost
# AFTER the call has returned, and that one shape is what no rule of the specification names.
SPEC_GAP_EXIT_LOST = (
    'A gap of the specification, in the EXIT shape of the incident of 2026-12-08 and in no other. Where the broker '
    'confirms a cancel a third of a second late, a resting exit converted without a wait, its replacement under an '
    'owner of its own, is answered with a failure (the replacement is deferred behind the order it replaces), and '
    'then the limit is gone with nothing in its place. I9 reads what a conversion owes WHEN THE CALL RETURNS '
    '(tests/invariants/execution_spec.py:836-839: "nothing while it can still trade"); the order ends afterwards, '
    'and no rule is about an order that ends then. (The design\'s seeds D10a and D10b themselves ARE named, by I9 '
    'and first, where an ENTRY is converted against such a broker: the tests of that are above.) The specification '
    'is the human-owned one: this is reported, and pinned here until it is decided.')


def exit_converted_without_a_wait(owner: str) -> dict:
    """What ``to_market`` was before it waited: the cancel of the resting limit, and at once the
    request for what is left of it at the market, under ``owner``. Two requests of the service's,
    as a caller's program makes them, judged as the conversion it is; against a broker that
    confirms a cancel 0.3 s late. (Production's SDK does not do this any more. The program of
    that day stated no intent id for its replacement; this one states one, so that what its
    caller was told is read against the durable record of the replacement, as it is for the
    SDK's own conversion, and nothing here is drawn at random.)"""
    with World(positions={X: 100}, disposition=CANCEL_LATE) as world:
        judge = Judge(world)
        _placed, resting = resting_exit(world, judge)

        def perform(action):
            world.request('cancel_order', resting.order_id)
            return world.request('place_expressive_order', contract(), 'SELL', 100.0,
                                 ExecutionSpec(order_type='MARKET').to_dict(), algo_name=owner,
                                 client_intent_id=action.intent)
        step = judge.act(S.Action('replace', order_id=judge.name_of(resting), intent='to-market:1'), perform,
                         name='to-market, no wait')
        ended = step.after.order(judge.name_of(resting)).done
        later = judge.wait(1.0)
        return dict(step=step, later=later, judge=judge, ended=ended,
                    live=[(order.order_type, float(order.quantity)) for order in world.gateway.live_orders()])


def test_an_exit_converted_without_a_wait_is_covered_by_the_services_own_wait_under_the_orders_owner():
    """Of an EXIT, with only the SDK's wait removed (the exit shape of the design's D10b). Under
    the owner of the order it replaces, the replacement meets its own order with a cancel on
    the way; the service waits for that cancel itself, and places it when the limit has ended.
    Replaced, and nothing is said: for an exit under its own owner, the SDK's wait is not what
    stands between this and a lost order.

    (It is no control of D10b as a whole, and an earlier version of this test said it was. The
    service waits beside a working exit of the caller's own, and beside nothing else: the same
    program of an ENTRY is live twice, and named. See the tests of that, above.)"""
    seen = exit_converted_without_a_wait('global')
    step = seen['step']
    assert seen['judge'].verdicts == [], seen['judge'].explain()
    assert step.report.ok and seen['ended']                     # the limit had ended when the call returned
    assert step.report.status == 'SUBMITTED'
    assert [(wire.side, wire.quantity, wire.order_type) for wire in orders_of(step)] == [('SELL', '100.0', 'MKT')]
    assert seen['live'] == [('MKT', 100.0)]


def test_the_conversion_as_it_happened_loses_the_order_after_it_has_returned():
    """Under an owner of its own the replacement is deferred behind the very order it replaces
    (another owner's working exit, with a cancel on the way): the caller is told it failed and
    that nothing was sent, the limit is still working when the call returns, and a third of a
    second later it is gone with nothing in its place. The incident of 2026-12-08, to the
    letter (it was the conversion of a resting SELL limit); and, on record here, what the
    specification says of it: nothing, in either step. This shape of the design's D10a, an
    EXIT, is the one thing about a conversion that does not wait which no rule names."""
    seen = exit_converted_without_a_wait('to_market')
    step, later = seen['step'], seen['later']
    assert orders_of(step) == [] and not step.report.ok and step.report.not_submitted
    assert step.report.status == 'RETRYABLE'                    # a deferral, on the durable record
    original = step.after.order(step.action.order_id)
    assert not seen['ended'] and original.cancel_requested and not original.done
    assert later.after.order(step.action.order_id).done and seen['live'] == []
    assert later.after.position(X.conid) == 100.0               # all of it still held, and no exit working
    assert step.verdicts == () and later.verdicts == ()         # (SPEC_GAP_EXIT_LOST)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=SPEC_GAP_EXIT_LOST)
def test_gap_the_specification_names_the_exit_a_conversion_lost_after_it_returned():
    """What closing the gap looks like: the lost order is named (I9). Then this passes, a strict
    xfail that passes fails the suite, and the test above is changed with it."""
    seen = exit_converted_without_a_wait('to_market')
    assert ('I9', 'lost') in [(verdict.rule, verdict.clause) for verdict in seen['judge'].verdicts]


# ---------------------------------------------------------------------------
# WHAT A CONVERSION'S CALLER WAS TOLD, against the durable record of its replacement
# ---------------------------------------------------------------------------

def who_answers(judge) -> list:
    """(the number of the step, 'rule/clause', the ids of the findings whose shape it has) for
    every verdict of a judge on which nobody answers for anything."""
    return [(step.number, f'{verdict.rule}/{verdict.clause}',
             [kept.id for kept in explored.PINNED if kept.answers_for(verdict, step, judge.steps[:step.number])])
            for step in judge.steps for verdict in step.verdicts]


def a_conversion_that_is_placed_in_part(journal_says: str = '') -> dict:
    """The sequence the review of this component found judged falsely. Where an approved proposal
    is asked for, 100 are held; an exit of 40 fills, and its position report DOES NOT COME
    (the broker holds it back until it is made to deliver it); an exit of 100 at a limit is
    placed on the stale report (finding FN-A: 40 of it would open); the report is delivered;
    and the exit is converted to market. The replacement crosses what is held (60): the
    reduction of 60 goes out, the 40 that would open are refused, and the caller is told it
    failed. ``journal_says``: the status the server order journal is MADE to keep for an
    intent that ended PARTIAL (a seeded defect; '' for production's own).

    (Staged against a broker whose position report was half a second late until W1, the
    owner's answer A of 2026-12-16 as the unit was revised to his answers of 2026-12-18:
    since that unit the exit of 100 waits before the order lock for the report of the fill
    before it, at most until the unit's bound after that fill (three seconds since the
    owner's decision of 2026-12-19; two until then). Half a second late, the report
    lands inside the wait, the exit is cut to the 60 that are held, and there is no stale
    exit to convert. Held back, the bound after the fill runs out and the exit is placed on
    the stale report as before: FN-A as it remains, and the conversion this helper is for.)"""
    with World(positions={X: 100}, disposition=POSITION_HELD, require_proposal_approval=True) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        env = judge.env(approval_required=True)
        if journal_says:
            finish = ServerOrderJournal.finish

            def seeded(self, intent_id, status, error='', outcome=None):
                return finish(self, intent_id, journal_says if status == 'PARTIAL' else status, error, outcome)
            world.runtime.patch(ServerOrderJournal, 'finish', seeded)

        def exit_of(quantity, limit=None):
            return judge.act(
                S.Action('simple', X.conid, 'SELL', quantity, 'MKT' if limit is None else 'LMT', limit=limit),
                lambda action: world.request('place_order_simple', contract(), 'SELL', None, action.qty, limit,
                                             market_order=limit is None, client_intent_id=action.intent), env=env)
        exit_of(40.0)
        (market,) = world.gateway.live_orders()
        assert judge.event('fill', lambda: world.gateway.fill(market)) is not None
        began = world.loop.elapsed()
        exit_of(100.0, 11.0)                                    # on the stale report: 100 are believed held
        waited = round(world.loop.elapsed() - began, 6)          # ... once the bound has passed since the fill
        (resting,) = world.gateway.live_orders()
        assert judge.event('positions', world.gateway.report_positions) is not None    # the report is delivered: 60
        stated = bridge.next_intent()
        answers: list = []
        to_market = MMR.to_market

        def keeping(self, order_id):
            answers.append(to_market(self, order_id))
            return answers[-1]
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(MMR, 'to_market', keeping)
            step = convert(judge, bridge, resting, env=env)
        later = judge.wait(1.0)
        journal = world.trader.server_order_journal()
        return dict(step=step, later=later, judge=judge, stated=stated, answer=answers[0], said=who_answers(judge),
                    row=journal.get(stated), unstated=journal.get(''), waited=waited,
                    live=[(order.order_type, float(order.quantity)) for order in world.gateway.live_orders()])


def test_a_conversion_is_told_against_the_durable_record_of_the_intent_its_replacement_was_made_under():
    """A conversion states no intent id, so production makes one up for the replacement, journals
    it under that id and names the id in its answer. The harness says which id that will be
    (the bridge counts the draw) and states it for the conversion, as it states every intent
    id: so what the caller was told is read against THAT row. Here the row says PARTIAL, part
    of the intent is outstanding, and a failure with an order working is the truth.

    (Judged with no intent stated, this conversion read "no row", which is "nothing is
    outstanding", and the specification said I5c of a call that had told no lie.)"""
    seen = a_conversion_that_is_placed_in_part()
    step, stated = seen['step'], seen['stated']
    # How the stale exit came to be there (W1): its caller arrived a twentieth of a second after the fill, it
    # waited for a position report that did not come until the unit's bound had passed SINCE THE FILL (the bound
    # runs from the fill, not from the asking: three seconds since the owner's decision of 2026-12-19, and so
    # played on this tree; two until then), and was then placed as before.
    assert seen['waited'] == trading_runtime.Trader.POSITION_PICTURE_WAIT_S == 3.0 and World.GAP == 0.05
    # What production did, and said: the reduction of 60 went out, under the id it made up, which is the id
    # the harness stated; the answer is a failure that names that id; and its row says PARTIAL.
    (wire,) = orders_of(step)
    assert (wire.side, wire.quantity, wire.order_type) == ('SELL', '60.0', 'MKT')
    assert S.stamp(wire.order_ref) == ('global', stated) and stated == 'expressive:' + uuid.UUID(int=1).hex
    answer = seen['answer']
    assert not answer.is_success() and not answer.not_submitted and answer.client_intent_id == stated
    assert seen['row']['status'] == 'PARTIAL' and seen['unstated'] is None
    # What the caller was told, as the specification reads it, and what it says of that: nothing.
    assert step.action.intent == stated
    assert step.report == S.Report(answered=True, ok=False, order_ids=(wire.order_id,), not_submitted=False,
                                   status='PARTIAL', disclosed=())
    assert not step.report.nothing_outstanding and step.verdicts == () and seen['later'].verdicts == ()
    assert seen['live'] == [('MKT', 60.0)]
    # Not vacuous: an order of the call IS working, which is what I5c is about ...
    assert step.after.order(wire.order_id).transmitted and not step.after.order(wire.order_id).done
    # ... and everything the specification does say of the sequence is the stale exit's, before the conversion
    # (FN-A: it was placed on a position report that was behind), and is gone with it.
    assert seen['said'] == [(5, 'I1a/unauthorised', ['FN-A']), (5, 'I2/now', ['FN-A']), (6, 'I2/now', ['FN-A']),
                            (7, 'I2/now', ['FN-A'])]
    assert step.number == 8


def test_a_conversion_whose_durable_record_says_nothing_is_outstanding_while_its_order_works_is_named():
    """The teeth of the test above: the same sequence, with the journal made to keep REJECTED
    for an intent that ended PARTIAL. The answer is the same answer (a failure that names the
    intent, and does not say nothing was sent). The durable record now says nothing of the
    intent is outstanding, an order of it is working, and the specification says so (I5c):
    the row of a conversion is read, and is what decides."""
    seen = a_conversion_that_is_placed_in_part(journal_says='REJECTED')
    step, answer = seen['step'], seen['answer']
    (wire,) = orders_of(step)
    assert seen['row']['status'] == 'REJECTED'
    assert not answer.is_success() and not answer.not_submitted and answer.client_intent_id == seen['stated']
    assert step.report == S.Report(answered=True, ok=False, order_ids=(wire.order_id,), not_submitted=False,
                                   status='REJECTED', disclosed=())
    assert step.said() == [('I5c', 'working')]
    (verdict,) = step.verdicts
    assert verdict.orders == (wire.order_id,) and seen['live'] == [('MKT', 60.0)]


def test_the_record_of_a_conversion_whose_placement_raised_is_named_in_its_answer_and_says_nothing_was_sent():
    """Why the id is STATED by the harness all the same. Production names the intent it made up
    in the answer it makes of a placement, and since BUG-30 (commit 044611fc) also where the
    placement RAISED (here it is made to: the service's own handler of that is what is looked
    at): the failure carries ``client_intent_id``, and says that nothing was sent where the
    journal says REJECTED with no order reserved. So the durable record of such a failure can
    be found without reading a word; the harness states the id BEFORE the call because a call
    that never answers names nothing. What the specification says is the truth of it: the
    exit was cancelled, and nothing took its place (I9).

    (This was reported as FN-AI: an answer made of an exception inside a placement carried
    neither ``client_intent_id`` nor ``not_submitted``. Closed by BUG-30; this is its
    regression test.)"""
    async def raising(self, *args, **kwargs):
        raise RuntimeError('the placement raised')
    answers: list = []
    to_market = MMR.to_market

    def keeping(self, order_id):
        answers.append(to_market(self, order_id))
        return answers[-1]
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        _placed, resting = resting_exit(world, judge)
        # THE ONE PLACE in this file where a method of production's that carries an order is REPLACED (by one
        # that raises), for the rest of this world. It is a labelled demonstration of what the service makes of
        # an exception inside a placement, and no claim about the order path: the placement that would have run
        # is not run, and nothing this test asserts is about an order that reached the broker.
        world.runtime.patch(trading_runtime.Trader, '_place_expressive_order', raising)
        stated = bridge.next_intent()
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(MMR, 'to_market', keeping)
            step = convert(judge, bridge, resting)
        row = world.trader.server_order_journal().get(stated)
    (answer,) = answers
    assert not answer.is_success() and answer.not_submitted
    assert answer.client_intent_id == stated and f'intent {stated}' in str(answer.error)
    assert row['status'] == 'REJECTED' and row['orders'] == [] and bridge.ids.drawn == 1
    assert step.report == S.Report(answered=True, ok=False, order_ids=(), not_submitted=True, status='REJECTED',
                                   disclosed=())
    assert step.said() == [('I9', 'lost')] and orders_of(step) == [] and resting.done


def test_the_id_a_conversion_is_stated_under_is_the_one_production_makes_up_and_another_is_named():
    """``Bridge.next_intent`` is the id production makes up for the next request that states none:
    the hex of the next id the bridge counts, under the operation of the request. A conversion
    that places nothing draws none, so the next conversion is stated under the same id; one
    that places draws it, names it in its answer and stamps it on its order, and the next is
    the next. And the statement is HELD: a conversion stated under an id that production does
    not then use is named (I7: every order sent while serving an intent carries it), so a
    change of the format production composes its ids in cannot pass as "no row"."""
    assert made_up_intent(1) == 'expressive:' + uuid.UUID(int=1).hex == 'expressive:' + '0' * 31 + '1'
    assert made_up_intent(2, 'simple') == 'simple:' + '0' * 31 + '2'
    with pytest.raises(BridgeError, match='counted from 1'):
        made_up_intent(0)
    assert "f'{operation}:{uuid.uuid4().hex}'" in inspect.getsource(trading_runtime.Trader._run_order_intent)
    with World(positions={X: 100}, disposition=CANCEL_HELD) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        first = bridge.next_intent()
        assert first == made_up_intent(1) and bridge.ids.drawn == 0
        _placed, resting = resting_exit(world, judge)
        gave_up = convert(judge, bridge, resting)               # the cancel is held back: nothing is placed
        assert not gave_up.report.ok and orders_of(gave_up) == [] and gave_up.action.intent == first
        assert gave_up.report.status == '' and world.trader.server_order_journal().get(first) is None
        assert bridge.next_intent() == first and bridge.ids.drawn == 0
        assert judge.event('cancelled', lambda: world.gateway.confirm_cancel(resting)) is not None
        world.gateway.disposition = PROMPT
        _placed, resting = resting_exit(world, judge)
        placed = convert(judge, bridge, resting)
        (wire,) = orders_of(placed)
        assert placed.action.intent == first and S.stamp(wire.order_ref) == ('global', first)
        assert placed.report.ok and placed.report.status == 'SUBMITTED'
        assert bridge.next_intent() == made_up_intent(2) and bridge.ids.drawn == 1
        assert judge.verdicts == [], judge.explain()
        # Stated under another id than the one production then makes up: named.
        assert judge.event('the broker ends it', lambda: world.gateway.confirm_cancel(
            world.gateway.live_orders()[0])) is not None
        _placed, resting = resting_exit(world, judge)
        wrong = judge.act(S.Action('replace', order_id=judge.name_of(resting), intent='expressive:not-this-one'),
                          lambda _action: bridge.to_market(resting.order_id), name='to-market')
        (wire,) = orders_of(wrong)
        assert S.stamp(wire.order_ref) == ('global', made_up_intent(2))
        assert wrong.said() == [('I7', 'unstamped')] and wrong.report.status == ''


# ---------------------------------------------------------------------------
# A CONVERSION ASKED AGAIN (FN-AJ, closed by the owner's decision 39)
# ---------------------------------------------------------------------------

# FN-AJ was: `mmr to-market N` asked AGAIN converts the order again, whatever has become of it. MMR.to_market
# read what was left of ANY trade the book holds (the book keeps every order it has seen); the service answered
# the cancel of an order that had ended with success; the SDK's wait took "Cancelled" for a cancel that was just
# confirmed; and what was left of a cancelled order was still its remainder. So the same command after a
# conversion that WENT THROUGH placed the order a second time (of an exit that had filled since, a short nobody
# asked for; of an entry with its stop, twice the position), and so did the retry that the SDK's own give-up
# message asks for, which was the benign way of the two.
#
# The owner decided it on 2026-12-13 (decision 39: "Refuse both: also when the re-issue would reduce a
# position"), and BUG-32 (commit cf9171d5) builds it: an order whose status at the SDK's first look is
# Cancelled, ApiCancelled, Inactive or Filled is not converted. Nothing is cancelled and nothing is placed; the
# answer says so, and names the command that exits a position now. The specification never had a word for the
# conversion of an order that has ended (it refuses the statement), and production now refuses the command.
FN_AJ_CLOSED_BY = 'decision 39 of 2026-12-13, built by BUG-32, commit cf9171d5'


@contextlib.contextmanager
def answers_kept():
    """Every answer ``MMR.to_market`` gives while this is open, as the SDK made it. (The judge is
    handed the same object and reads no word of it; a test about what the SDK SAID does.)"""
    kept: list = []
    to_market = MMR.to_market

    def keeping(self, order_id):
        kept.append(to_market(self, order_id))
        return kept[-1]
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(MMR, 'to_market', keeping)
        yield kept


def asked_again(world, judge, bridge, order) -> dict:
    """``mmr to-market N`` of an order that has ENDED, three ways:

      1. put to the specification as the conversion it is. It REFUSES THE STATEMENT (there is
         nothing to replace: a conversion is of a working entry), which is a fault of whoever
         asked and no verdict. That is the gap of its vocabulary, held here to the letter;
      2. asked of production, through the bridge, by the caller who has arrived;
      3. shown to the specification the only way it can be shown something that no action
         states: as what happened with nobody asking. What it then says is not a judgment of
         a conversion. It is what it says of ANY order and any cancel that nobody asked for
         (and since decision 39 there is none to say it of: production sends nothing)."""
    name = judge.name_of(order)
    assert order.done
    with pytest.raises(S.SpecError, match=f'order {name} is not a working entry: there is nothing to replace'):
        judge.act(S.Action('replace', order_id=name, intent=bridge.next_intent()),
                  lambda _action: pytest.fail('the specification took the statement'), name='to-market, again')
    gateway = world.gateway
    frames, cancels, asked, slept = len(gateway.frames), len(gateway.cancels), len(bridge.asked), len(
        bridge.clock.slept)
    with answers_kept() as answers:
        bridge.to_market(order.order_id)
    step = judge.wait(0.0, 'to-market, asked again')
    later = judge.wait(1.0)
    (answer,) = answers
    return dict(
        answer=answer, step=step, later=later, asked=bridge.asked[asked:], slept=bridge.clock.slept[slept:],
        sent=[(frame.action, frame.quantity_text, frame.order_type, S.stamp(frame.order_ref))
              for frame in gateway.frames[frames:] if not frame.what_if],
        cancels=[(each.order_id, each.outcome) for each in gateway.cancels[cancels:]],
        live=[(each.action, each.order_type, float(each.quantity)) for each in gateway.live_orders()],
        position=float(gateway.truth(X.conid)))


REFUSED = ('Order #{order} has already ended (status {status}): {nothing}. Nothing was cancelled or placed. '
           '`mmr close SIMX --conid 900001` is the command that exits a position now.')


def refused_as_ended(seen: dict, order: int, status: str, nothing: str) -> None:
    """What ``to-market`` of an order that has ended comes to since decision 39: one look at the
    book, no cancel and no order; a failure that says nothing was sent, in words that name the
    order, its status and the command that exits a position; and nothing for the specification
    to say of a step in which nobody asked the broker for anything."""
    answer = seen['answer']
    assert not answer.is_success() and answer.not_submitted
    assert str(answer.error) == REFUSED.format(order=order, status=status, nothing=nothing)
    assert seen['asked'] == ['get_trades'] and seen['slept'] == []
    assert seen['sent'] == [] and seen['cancels'] == []
    assert seen['step'].said() == [] and seen['later'].said() == []


def test_the_retry_the_sdk_asks_for_after_it_gave_up_is_refused_once_the_broker_has_cancelled_the_order():
    """The broker holds the confirmation of a cancel back; the SDK gives up after its five
    seconds, places nothing, and its message tells the operator what to do next: check the
    orders, "then `mmr close` or retry". The broker then confirms the cancel after all: the
    limit is gone, 100 are held, and no exit is working. The operator retries, the same
    command with the same order id.

    Until decision 39 production converted the order that had ended (it asked for its cancel
    again, took "Cancelled" for the confirmation it was waiting for, and sold the 100 at the
    market): the benign way of the two FN-AJ was about. Now the retry is REFUSED like any
    conversion of an order that has ended. The owner chose that in so many words ("refuse
    both: also when the re-issue would reduce a position"), and the unit that builds it says
    of this exit that it "no longer goes out, and it is the one that went out by accident".

    WHAT THAT LEAVES, and what the model can say of it. 100 held and nothing working: the
    position has no exit until the operator asks for one with `mmr close`, which is what the
    refusal tells them. The specification cannot be told of a conversion of an order that has
    ended, so no rule is asked; the incident shape before it (a resting exit converted without
    a wait, whose limit ends after the call has returned with nothing in its place) is the
    gap of the specification this file has on record as a strict xfail, and it is not closed."""
    with World(positions={X: 100}, disposition=CANCEL_HELD) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        _placed, resting = resting_exit(world, judge)
        with answers_kept() as answers:
            gave_up = convert(judge, bridge, resting)
        assert judge.event('cancelled', lambda: world.gateway.confirm_cancel(resting)) is not None
        assert resting.done and world.gateway.live_orders() == [] and world.gateway.truth(X.conid) == 100
        seen = asked_again(world, judge, bridge, resting)
    # The first time: it gave up with nothing placed, said so, and said what to do next.
    (told,) = answers
    assert orders_of(gave_up) == [] and not gave_up.report.ok and gave_up.verdicts == ()
    assert not told.is_success() and str(told.error).endswith('Check `mmr orders`, then `mmr close` or retry.')
    # The retry: refused. Nothing is working, and what is held is as it was.
    refused_as_ended(seen, resting.order_id, 'Cancelled', 'there is no order left to convert to market')
    assert seen['live'] == [] and seen['position'] == 100.0


def converted_and_asked_again(what: str) -> dict:
    """A resting limit order is converted to market (``what``: an 'exit' of the 100 that are held,
    or an 'entry' of 100 with its stop, from flat), the conversion goes through, its market
    order FILLS, and ``mmr to-market`` is asked again of the same order id."""
    with World(positions={X: 100 if what == 'exit' else 0}) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        if what == 'exit':
            _placed, order = resting_exit(world, judge)
        else:
            _placed, order, _stop = entry_with_its_stop(world, judge)
        first = convert(judge, bridge, order)
        (market,) = [each for each in world.gateway.live_orders() if each.order_type == 'MKT']
        assert judge.event('fill', lambda: world.gateway.fill(market)) is not None
        judge.wait(1.0)
        assert first.report.ok and judge.verdicts == [], judge.explain()
        before = float(world.gateway.truth(X.conid))
        return dict(asked_again(world, judge, bridge, order), first=first, before=before, order=order.order_id)


# what was converted -> (what the first conversion sent; what is held once it has filled; what is working when
# the conversion is asked again, and still is after it)
TWICE = {
    'exit': ([('SELL', '100.0', 'MKT')], 0.0, []),
    'entry': ([('BUY', '100.0', 'MKT'), ('SELL', '100.0', 'STP')], 100.0, [('SELL', 'STP', 100.0)]),
}


@pytest.mark.parametrize('what', list(TWICE))
def test_a_conversion_asked_again_after_it_went_through_is_refused_and_places_nothing_more(what):
    """The other way, which was the finding (FN-AJ). The conversion went through and its market
    order has filled: an exit of the 100 that were held has sold them, and nothing is held; an
    entry of 100 with its stop has bought them, and its stop is working. The same command
    again, with the same order id.

    Production placed the 100 again (a second SELL 100 at the market with nothing held, a
    short nobody asked for; a second BUY 100 with a second stop, 200 where 100 were asked),
    and answered a success both times. It now finds the order ended (its own conversion
    cancelled it), and refuses: no cancel, no order, the book and the position as they were."""
    first, held, working = TWICE[what]
    seen = converted_and_asked_again(what)
    assert [(wire.side, wire.quantity, wire.order_type) for wire in orders_of(seen['first'])] == first
    assert seen['before'] == held
    refused_as_ended(seen, seen['order'], 'Cancelled', 'there is no order left to convert to market')
    assert seen['live'] == working and seen['position'] == held


def test_stated_as_the_exit_the_old_code_made_of_it_the_refused_retry_reads_as_an_exit_left_unplaced():
    """WHY THE CATALOGUE HAS NO SYMBOL FOR IT, shown and not argued; and what decision 39 looks
    like from the specification's side. There is one way to put a conversion of an order that
    has ended to the specification in the words it has: as the request production USED to
    make of the service, an entry at the market for what was left. That was the
    implementation's reading of the command, not the operator's, and stated so the old code
    was green by construction, the duplicate included (to every rule there is, a short that
    nobody asked for was a request that was granted).

    Stated so today, both refusals read as something left unplaced, which shows how far that
    reading is from the command. After a conversion that went through nothing is held, the
    "entry" would be an open, and an authorised open that is not placed is I12: the rule
    would be asking for the short nobody asked for. And the refused RETRY after a give-up
    reads as an exit: 100 are held, an exit of 100 was "asked", and none was placed (I3).
    That is the reading the owner declined: to-market converts an order, it is not a way to
    ask for an exit, and `mmr close` is. Neither verdict is of a request the operator made;
    both are on record here so that whoever changes decision 39, or reads the refused retry
    as an exit, sees which rule speaks."""
    seen = {}
    for way, disposition in (('the retry after a give-up', CANCEL_HELD), ('after it went through', PROMPT)):
        with World(positions={X: 100}, disposition=disposition) as world:
            judge = Judge(world)
            bridge = Bridge(world)
            _placed, resting = resting_exit(world, judge)
            convert(judge, bridge, resting)
            if disposition is CANCEL_HELD:
                assert judge.event('cancelled', lambda: world.gateway.confirm_cancel(resting)) is not None
            else:
                (market,) = world.gateway.live_orders()
                assert judge.event('fill', lambda: world.gateway.fill(market)) is not None
                judge.wait(1.0)
            held = float(world.gateway.truth(X.conid))
            assert judge.verdicts == [], judge.explain()
            step = judge.act(
                S.Action('expressive', X.conid, 'SELL', 100.0, 'MKT', owner='global', intent=bridge.next_intent()),
                lambda _action: bridge.to_market(resting.order_id), name='to-market again, stated as an entry')
            later = judge.wait(1.0)
            seen[way] = (held, S.opening_part(held, 'SELL', 100.0), step.said(), later.said(), step.report.ok,
                         step.report.not_submitted, orders_of(step), float(world.gateway.truth(X.conid)))
    assert seen == {'the retry after a give-up': (100.0, 0.0, [('I3', 'unplaced')], [], False, True, [], 100.0),
                    'after it went through': (0.0, 100.0, [('I12', 'unplaced')], [], False, True, [], 0.0)}


# ---------------------------------------------------------------------------
# A METHOD OF THE SDK IS BOUNDED: in virtual time, and against a clock that stands still
# ---------------------------------------------------------------------------

def test_a_conversion_whose_wait_never_gives_up_is_hung_at_its_bound_and_the_judge_says_so(monkeypatch):
    """The review's seed (``TO_MARKET_CANCEL_WAIT_S = inf``: the SDK's wait for the cancel never
    gives up), against a broker that holds its cancels back. Every REQUEST of the SDK's is
    answered at once, so no bound on a request ever ends this: the program that makes them is
    what does not end. The bridge gives one method ``limit`` seconds of the world's time (here
    seven; by default what the world gives one request). At the bound the method is ended
    where it stands, the bridge raises ``CallHung`` in its place, and the judge says the call
    did not answer (I11). The world's time stands at the bound, and none of ours was slept."""
    monkeypatch.setattr(MMR, 'TO_MARKET_CANCEL_WAIT_S', float('inf'))
    with World(positions={X: 100}, disposition=CANCEL_HELD) as world:
        judge = Judge(world)
        bridge = Bridge(world, limit=7.0)
        _placed, resting = resting_exit(world, judge)
        began = world.loop.elapsed()
        step = convert(judge, bridge, resting)
        passed = world.loop.elapsed() - began - World.GAP
        judge.wait(1.0)
        assert resting.live and resting.cancel_requested           # the limit is still working, its cancel outstanding
    assert step.said() == [('I11', 'unanswered')] and not step.report.answered and orders_of(step) == []
    assert step.raised == ("CallHung: the SDK's to_market had not answered after 7s of virtual time; it was waiting "
                           "at time.sleep(0.2)")
    assert [type(error) for error in bridge._unanswered] == [CallHung]
    # Thirty-five sleeps of a fifth of a second are the seven seconds; the thirty-sixth was not begun.
    assert bridge.clock.slept == [0.2] * 35 and passed == pytest.approx(7.0, abs=1e-9)
    assert bridge.asked == ['get_trades', 'get_positions', 'cancel_order'] + ['get_trades'] * 36
    # The bound of a bridge that is given none is the world's own for one caller request; and what is no bound
    # at all is refused before the SDK is run.
    with World(positions={X: 100}) as world:
        bridge = Bridge(world)
        assert bridge.limit == World.CALL_LIMIT == 300.0
        # (``True`` among them: it is an int to Python, and would have passed for a bound of one second.)
        for no_bound in (0, -1.0, float('inf'), float('nan'), None, '7', True, False):
            bridge.limit = no_bound
            with pytest.raises(BridgeError, match='is no bound'):
                bridge.to_market(7)
        assert bridge.asked == [] and bridge._unanswered == []


@pytest.mark.parametrize('limit, replaced', [(0.4, True), (0.3, False)])
def test_at_its_bound_a_method_may_still_answer_and_a_sleep_that_would_pass_it_ends_there(limit, replaced):
    """Against a broker that confirms a cancel 0.3 s late a conversion waits 0.4 s: two sleeps of
    a fifth of a second. Given exactly that, it answers: an answer that lands AT the bound is
    an answer (and the bound is read to the nanosecond: two sleeps of 0.2 are not past 0.4 by
    the last bit of their sum). Given 0.3 s, its second sleep is cut short at the bound, the
    world stands there, and the method is ended: the cancel had been confirmed by then, so
    the judge names the call that did not answer and the exit it left with nothing in its
    place."""
    with World(positions={X: 100}, disposition=CANCEL_LATE) as world:
        judge = Judge(world)
        bridge = Bridge(world, limit=limit)
        _placed, resting = resting_exit(world, judge)
        began = world.loop.elapsed()
        step = convert(judge, bridge, resting)
        passed = world.loop.elapsed() - began - World.GAP
        judge.wait(1.0)
        live = [order.order_type for order in world.gateway.live_orders()]
    assert passed == pytest.approx(limit, abs=1e-9) and resting.done
    if replaced:
        assert judge.verdicts == [], judge.explain()
        assert step.report.ok and bridge.clock.slept == [0.2, 0.2] and live == ['MKT']
        assert bridge._unanswered == []
    else:
        assert bridge.clock.slept == [0.2, pytest.approx(0.1, abs=1e-9)] and live == []
        assert step.said() == [('I11', 'unanswered'), ('I9', 'lost')]
        assert step.raised.startswith("CallHung: the SDK's to_market had not answered after 0.3s of virtual time")
        assert bridge.asked == ['get_trades', 'get_positions', 'cancel_order', 'get_trades', 'get_trades']


def test_an_answer_that_arrives_after_the_bound_is_no_answer():
    """Where a request of the method's takes it past its bound, and the method then returns: it
    ran longer than it may, and its answer is none. (A broker that acknowledges an order 0.3 s
    late: the replacement's request is 0.3 s of the world's time, and the method is given 0.2.)
    The order was placed all the same, and is working; the judge says the call did not answer."""
    outcomes = {}
    for limit in (0.2, 0.3):
        with World(positions={X: 100}, disposition=ACK_LATE) as world:
            judge = Judge(world)
            bridge = Bridge(world, limit=limit)
            _placed, resting = resting_exit(world, judge)
            judge.wait(1.0)                                     # the exit's own acknowledgement lands
            began = world.loop.elapsed()
            step = convert(judge, bridge, resting)
            passed = world.loop.elapsed() - began - World.GAP
            judge.wait(1.0)
            outcomes[limit] = (step.said(), step.report.answered, step.raised, bridge.clock.slept,
                               [order.order_type for order in world.gateway.live_orders()],
                               [type(error) for error in bridge._unanswered], round(passed, 9), bridge.asked[-1])
    assert outcomes[0.3] == ([], True, '', [], ['MKT'], [], 0.3, 'place_expressive_order')
    assert outcomes[0.2] == ([('I11', 'unanswered')], False,
                             "CallHung: the SDK's to_market had not answered after 0.2s of virtual time", [],
                             ['MKT'], [CallHung], 0.3, 'place_expressive_order')


def test_the_bounds_of_a_method_by_themselves():
    """``Bounds`` on a clock that is a number, with nothing else: what may pass of a sleep, when a
    request is no longer made, when an answer is too late, and what is counted while the clock
    stands still. The bound is read to the nanosecond."""
    class Clock:
        now = 100_000.0

        def time(self) -> float:
            return self.now

    class Ended(Exception):
        pass
    clock, ended = Clock(), []

    def end(error):
        ended.append(error)
        raise Ended()
    bounds = Bounds(clock, 1.0, 'to_market', end, sleeps=(0.2, 0.5), spins=3, reads=4)
    assert bounds.elapsed() == 0.0 and bounds.overdue() is None
    for _each in range(5):                                      # five sleeps of a fifth are the second, and no more
        assert bounds.sleeping(0.2) == (0.2, None)
        clock.now += 0.2
    assert bounds.elapsed() == 1.0                              # (whatever the last bit of that sum of floats is)
    bounds.asking('get_trades')                                 # AT the bound a request is still made ...
    assert bounds.overdue() is None and ended == []             # ... and an answer there is an answer
    granted, hung = bounds.sleeping(0.2)                        # ... but nothing more may pass
    assert granted == 0.0 and isinstance(hung, CallHung) and hung.limit == 1.0
    assert str(hung) == ("the SDK's to_market had not answered after 1s of virtual time; it was waiting at "
                         "time.sleep(0.2)")
    clock.now += 0.3                                            # (a request took the method past its bound)
    assert isinstance(bounds.overdue(), CallHung) and bounds.elapsed() == 1.3
    with pytest.raises(Ended):
        bounds.asking('get_trades')
    assert [type(error) for error in ended] == [CallHung] and 'its request get_trades' in str(ended[0])
    # A sleep that would end past the bound ends at it: what is left may pass, and then the method is ended.
    bounds = Bounds(clock, 1.0, 'approve', end, sleeps=(0.2, 0.5), spins=3, reads=4)
    clock.now += 0.75
    granted, hung = bounds.sleeping(0.5)
    assert granted == 0.25 and isinstance(hung, CallHung) and "the SDK's approve" in str(hung)
    # A sleep of a length that is none of the SDK's own is not begun: of no length, or of any other.
    del ended[:]
    for foreign in (0.0, 0.013, 0.25):
        with pytest.raises(Ended):
            bounds.sleeping(foreign)
    assert [type(error) for error in ended] == [BridgeError] * 3
    assert "a sleep of 0.013s on the caller's clock, while the SDK's approve ran, is none of the SDK's own " \
           "([0.2, 0.5]: SDK_SLEEPS)" in str(ended[1])
    # A clock that stands still: three requests and four reads at one instant, and no more.
    del ended[:]
    bounds = Bounds(clock, 1.0, 'to_market', end, sleeps=(0.2,), spins=3, reads=4)
    for _each in range(3):
        bounds.asking('get_trades')
    with pytest.raises(Ended):
        bounds.asking('get_positions')
    assert [type(error) for error in ended] == [Livelock]
    assert 'has made 4 requests (get_positions, last)' in str(ended[0])
    for _each in range(4):
        bounds.reading()
    with pytest.raises(Ended):
        bounds.reading()
    assert [type(error) for error in ended] == [Livelock] * 2 and 'has read its clock 5 times' in str(ended[1])
    clock.now += 0.2                                            # the clock moves: what stood still is over
    for _each in range(3):
        bounds.asking('get_trades')
    for _each in range(4):
        bounds.reading()
    assert len(ended) == 2


def test_a_method_that_swallows_what_its_requests_raise_is_ended_all_the_same(monkeypatch):
    """The SDK catches broadly around its requests. A program that swallowed everything and
    went round again would, if the bound were an ordinary exception raised into it, keep
    itself going for ever. It is ended from inside by an exception no ``except Exception``
    catches, which never leaves the bridge: what the bridge raises is the bound."""
    went_round = []

    def swallowing(self, order_id):
        while True:
            try:
                self._rpc.rpc(return_type=dict).get_trades()
                time.sleep(0.2)
            except Exception:                                   # noqa: BLE001 - the seed: everything is swallowed
                went_round.append('swallowed')
                if len(went_round) > 3:                         # (it would go round for ever: enough has been seen)
                    return 'it kept itself going'
    monkeypatch.setattr(MMR, 'to_market', swallowing)
    with World(positions={X: 100}) as world:
        bridge = Bridge(world, limit=1.0)
        began = world.loop.elapsed()
        with pytest.raises(CallHung, match="the SDK's to_market had not answered after 1s of virtual time"):
            bridge.to_market(7)
        assert world.loop.elapsed() - began == pytest.approx(1.0, abs=1e-9)
        assert bridge.clock.slept == [0.2] * 5 and bridge.asked == ['get_trades'] * 6 and went_round == []
        # ... and the bridge is whole: the next method runs, on a clock of its own.
        monkeypatch.undo()
        world.request('place_order_simple', contract(), 'SELL', None, 100.0, 11.0, market_order=False,
                      client_intent_id='m1')
        assert bridge.to_market(world.gateway.live_orders()[0].order_id).is_success()
        assert time.sleep is REAL['sleep'] and bridge.clock.bounds is None


def test_a_method_that_waits_without_letting_time_pass_is_a_named_fault_of_the_harness(monkeypatch):
    """What a virtual clock cannot model, said by name and never by a pytest timeout. A request
    the service answers at once takes no time in a world, where in production it takes some:
    so a program that waits by ASKING again and again (a poll that lost its sleep), or by
    READING its clock again and again, reaches its deadline in production and never here.
    The bridge counts both against a clock that stands still, ends the method, and raises
    ``Livelock``: a fault of the harness, which the judge raises and does not judge."""
    # (Each would go round for ever. It gives up after three times what the bridge allows, and says so: a bridge
    # that had lost its count would be shown by a method that RETURNED, and not by a test that never ends.)
    def polling_without_a_sleep(self, order_id):
        deadline = time.monotonic() + 5.0
        for _look in range(3 * Bridge.SPIN_LIMIT):
            if time.monotonic() >= deadline:
                break
            self._rpc.rpc(return_type=dict).get_trades()
        return 'it was never ended'

    def looking_at_the_clock(self, order_id):
        deadline = time.monotonic() + 5.0
        for _look in range(3 * Bridge.READ_LIMIT):
            if time.monotonic() >= deadline:
                break
        return 'it was never ended'
    assert issubclass(Livelock, LoopError) and not issubclass(Livelock, CallHung)
    for seeded, asked, said in ((polling_without_a_sleep, Bridge.SPIN_LIMIT, 'has made 101 requests'),
                                (looking_at_the_clock, 0, 'has read its clock 100001 times')):
        monkeypatch.setattr(MMR, 'to_market', seeded)
        with World(positions={X: 100}) as world:
            judge = Judge(world)
            bridge = Bridge(world)
            _placed, resting = resting_exit(world, judge)
            began, steps = world.loop.elapsed(), len(judge.steps)
            with pytest.raises(Livelock, match=said):
                convert(judge, bridge, resting)
            # The caller arrived, and the clock never moved again.
            assert world.loop.elapsed() - began == pytest.approx(World.GAP, abs=1e-9)
            assert len(bridge.asked) == asked and bridge.clock.slept == []
            assert [step.kind for step in judge.steps[steps:]] == ['wait']     # the arrival; the call was not judged
        monkeypatch.undo()
    assert (Bridge.SPIN_LIMIT, Bridge.READ_LIMIT) == (100, 100_000)


def test_a_sleep_on_the_callers_clock_that_is_not_the_sdks_own_is_refused_and_moves_nothing(monkeypatch):
    """While a method of the SDK runs, a ``time.sleep`` on the driver thread is the world's time
    passing. That is right for the SDK's own sleeps, which are a reviewed list held to the
    source: one, of a fifth of a second, in ``to_market``. It would be wrong for anybody else's:
    production's store backs off from a locked database with a sleep of a RANDOM length, and
    taken for the caller's that would move the world's clock by it, another amount in every
    run. So a sleep of any other length is not begun; the method is ended, and what is raised
    is a fault of the harness, which the judge raises and does not judge."""
    assert bridging.sleeps_of_the_sdk() == bridging.SDK_SLEEPS == {'MMR.to_market': (0.2,)}
    source = Path(bridging.sdk_module.__file__).read_text()
    # The scan sees a sleep that is added to what the bridge reaches, written out or not, and however it is spelt.
    seeded = source.replace('    def cancel(self, order_id: int) -> SuccessFail:\n',
                            '    def cancel(self, order_id: int) -> SuccessFail:\n        time.sleep(1)\n'
                            '        sleep(self._timeout)\n', 1)
    assert seeded != source and bridging.sleeps_of_the_sdk(seeded) == {'MMR.to_market': (0.2,),
                                                                       'MMR.cancel': (1.0, None)}
    cancel = MMR.cancel

    def backing_off(self, order_id):                            # as a store that found its database locked would
        time.sleep(0.013)
        return cancel(self, order_id)
    monkeypatch.setattr(MMR, 'cancel', backing_off)
    with World(positions={X: 100}, disposition=CANCEL_LATE) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        _placed, resting = resting_exit(world, judge)
        began, steps = world.loop.elapsed(), len(judge.steps)
        with pytest.raises(BridgeError, match=r"a sleep of 0.013s on the caller's clock, while the SDK's to_market "
                                              r"ran, is none of the SDK's own \(\[0.2\]: SDK_SLEEPS\)"):
            convert(judge, bridge, resting)
        assert world.loop.elapsed() - began == pytest.approx(World.GAP, abs=1e-9) and bridge.clock.slept == []
        assert bridge.asked == ['get_trades', 'get_positions'] and resting.live and not resting.cancel_requested
        assert [step.kind for step in judge.steps[steps:]] == ['wait']     # the arrival; the call was not judged
        # The SDK's own sleeps pass, as before.
        monkeypatch.undo()
        assert bridge.to_market(resting.order_id).is_success() and bridge.clock.slept == [0.2, 0.2]


# ---------------------------------------------------------------------------
# AN APPROVAL, where an approved proposal is asked for
# ---------------------------------------------------------------------------

ENTRY = {'MKT': 'MARKET', 'LMT': 'LIMIT'}
TOLD = catalogue.PROPOSAL           # what the specification is told of each row


def approving(bridge, row, written, instrument=X):
    """``perform`` of an approval through the SDK: the proposal row of the request is written
    (``row``: one of ``bridge.ROWS``) and production's ``MMR.approve`` is run on it."""
    def perform(action):
        spec = {'order_type': ENTRY[action.order_type]}
        if action.limit is not None:
            spec['limit_price'] = action.limit
        proposed = bridge.propose(row, symbol=instrument.symbol, conid=instrument.conid, side=action.side,
                                  quantity=action.qty, execution=spec, intent=action.intent)
        written.append(proposed)
        return bridge.approve(proposed)
    return perform


def approved(row, *, holds=0, required=True, side='BUY', quantity=100.0, limit=9.0) -> dict:
    """One approval through the SDK of an entry under one proposal row, judged."""
    with World(positions={X: holds}, require_proposal_approval=required) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        env = judge.env(approval_required=required)
        written: list = []
        action = S.Action('expressive', X.conid, side, quantity, 'LMT', limit=limit, proposal=TOLD[row])
        step = judge.act(action, approving(bridge, row, written), env=env, name=f'approve ({row})')
        judge.wait(1.0)
        (proposed,) = written
        return dict(step=step, judge=judge, env=env, proposed=proposed, asked=list(bridge.asked),
                    callers=ProposalStore(proposed.database).get(proposed.id),
                    services=bridge.proposals().get(proposed.id),
                    journal=world.trader.server_order_journal().get(step.action.intent))


def test_an_approval_of_a_row_that_says_what_the_order_says_passes_where_an_approved_proposal_is_asked_for():
    """``mmr approve`` of a PENDING proposal for exactly this order, where
    ``require_proposal_approval`` is on. The SDK claims the row (PENDING -> APPROVED) and sends
    the order naming it; the service finds the row APPROVED and matching, and the open goes out."""
    seen = approved('matching')
    step = seen['step']
    assert seen['judge'].verdicts == [], seen['judge'].explain()
    (wire,) = orders_of(step)
    assert (wire.side, wire.quantity, wire.order_type, wire.lmt_price) == ('BUY', '100.0', 'LMT', 9.0)
    assert S.stamp(wire.order_ref) == ('proposal', step.action.intent) and step.action.intent == 'm1'
    assert step.report.ok and step.report.order_ids == (wire.order_id,) and step.report.status == 'SUBMITTED'
    # Not vacuous: the world refuses this open unless the row matches, and the row is what was asked for.
    assert not S.refusals(seen['env'], step.action, 100.0)
    assert S.refusals(seen['env'], dataclasses.replace(step.action, proposal='none'), 100.0)
    row = seen['callers']
    assert (row.status, row.quantity, row.order_ids) == ('EXECUTED', 100.0, [seen['judge'].api_id(wire.order_id)])
    assert seen['asked'] == ['resolve_symbol', 'resolve_contract', 'place_expressive_order']


@pytest.mark.parametrize('row', ['mismatching', 'expired', 'missing'])
def test_an_approval_of_a_row_that_does_not_is_refused_by_the_service_and_nothing_reaches_the_broker(row):
    """The three rows that do not authorise the order: approved for less than is sent, expired,
    and not there. The SDK sends each (it has its row, and it does not ask a resumed approval
    its age), and the SERVICE refuses: nothing on the wire, the caller told that nothing was
    sent, no intent journaled (the refusal is ahead of the journal: the same request may be
    made again), and the caller's row closed as FAILED."""
    seen = approved(row)
    step = seen['step']
    assert seen['judge'].verdicts == [], seen['judge'].explain()
    assert step.received == () and not step.report.ok and step.report.not_submitted
    assert step.report.status == '' and seen['journal'] is None
    assert S.refusals(seen['env'], step.action, 100.0) == [
        'opens require an APPROVED proposal matching the exact intent']
    # It was the service that refused, on the request the SDK made of it ...
    assert seen['asked'] == ['resolve_symbol', 'resolve_contract', 'place_expressive_order']
    # ... about the row as IT finds it, which is what the bridge says each row is.
    callers, services = seen['callers'], seen['services']
    assert callers.status == 'FAILED' and callers.order_ids == []
    if row == 'mismatching':
        # The service's row of that number is an approval for 40 and is left as it was; the caller approved
        # ITS row of that number, for 100, in a database of its own.
        assert (services.quantity, services.status, callers.quantity) == (40.0, 'APPROVED', 100.0)
        assert seen['proposed'].database != seen['judge'].world.duckdb_path
    elif row == 'expired':
        assert seen['proposed'].resume and is_expired(services.created_at, dt.datetime.now(), dt.timedelta(hours=24))
    else:
        assert services is None and seen['proposed'].database.endswith(Bridge.CALLERS_DATABASE)


@pytest.mark.parametrize('row', ROWS)
def test_where_no_approved_proposal_is_asked_for_the_same_approval_is_placed_whatever_the_row(row):
    """The control: it is the ROW that refuses, and only where one is asked for. Where
    ``require_proposal_approval`` is off the same four approvals are placed in full.

    (For the row the service holds an approval for less of: nobody at the service reads a row
    where none is asked for, and the 100 the caller's own row was reviewed for go out.)"""
    seen = approved(row, required=False)
    step = seen['step']
    assert seen['judge'].verdicts == [], seen['judge'].explain()
    assert [(wire.side, wire.quantity) for wire in orders_of(step)] == [('BUY', '100.0')] and step.report.ok
    assert seen['env'].nominal and not S.refusals(seen['env'], step.action, 100.0)
    if row == 'mismatching':
        assert (seen['callers'].quantity, seen['callers'].status) == (100.0, 'EXECUTED')
        assert (seen['services'].quantity, seen['services'].status) == (40.0, 'APPROVED')


@pytest.mark.parametrize('row', ROWS)
def test_an_approval_that_closes_a_position_goes_out_in_full_whatever_the_row(row):
    """An exit is never refused. 100 are held short and the approval is a BUY of 100: under
    every row, the matching one and the three that would refuse an open, the cover goes out
    in full where an approved proposal is asked for."""
    seen = approved(row, holds=-100)
    step = seen['step']
    assert seen['judge'].verdicts == [], seen['judge'].explain()
    assert [(wire.side, wire.quantity) for wire in orders_of(step)] == [('BUY', '100.0')] and step.report.ok
    # Not vacuous (I3): all of it was owed as a reduction, and three of the rows refuse anything that opens.
    assert S.reducing_part(-100.0, 'BUY', 100.0) == 100.0
    assert bool(S.refusals(seen['env'], step.action, 100.0)) == (row != 'matching')


@pytest.mark.parametrize('row, sent, told', [('matching', ['100.0', '50.0'], (True, 'SUBMITTED')),
                                             ('mismatching', ['100.0'], (False, 'PARTIAL'))])
def test_an_approval_that_crosses_the_position_is_a_close_and_what_the_row_lets_open(row, sent, told):
    """100 held, and the approval is a SELL of 150: the close of the position, and a short of 50.
    Under the row that matches both go out. Under one the service holds approved for less the close goes out
    all the same and the short does not; the caller is told it failed, the journal says
    part of it is outstanding, and the caller's row is closed with the order that was placed."""
    seen = approved(row, holds=100, side='SELL', quantity=150.0, limit=11.0)
    step = seen['step']
    assert seen['judge'].verdicts == [], seen['judge'].explain()
    assert [wire.quantity for wire in orders_of(step)] == sent
    assert (step.report.ok, step.report.status) == told
    assert step.report.order_ids == tuple(wire.order_id for wire in orders_of(step))
    row_now = seen['callers']
    assert row_now.status == ('EXECUTED' if row == 'matching' else 'FAILED')
    assert len(row_now.order_ids) == len(sent)


def test_the_operators_own_two_commands_are_the_matching_row():
    """``mmr propose`` and then ``mmr approve``, both production's: the proposal is written by
    ``MMR.propose`` itself (with no service to ask, as the command needs none), and approved
    through the bridge where an approved proposal is asked for. The order goes out under
    production's own intent id for a proposal, and the row is closed as EXECUTED. And the row
    ``Bridge.propose`` writes for a matching approval is that row, in every field the service
    compares, with the instrument pinned as ``propose`` pins it when it can resolve one."""
    with World(positions={X: 0}, require_proposal_approval=True) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        sdk = bridge.sdk()
        sdk._client.close()                                     # `mmr propose` with no service to ask
        proposal_id, _leverage, _snapshot = sdk.propose('SIMX', 'BUY', quantity=100.0,
                                                        execution=ExecutionSpec(order_type='LIMIT', limit_price=9.0))
        own = bridge.proposals().get(proposal_id)
        assert bridge.asked == [] and own.status == 'PENDING' and own.metadata == {'unresolved_at_propose': True}
        action = S.Action('expressive', X.conid, 'BUY', 100.0, 'LMT', limit=9.0, proposal='matching',
                          intent=f'proposal:{proposal_id}')
        step = judge.act(action, lambda _action: bridge.approve(Proposed(proposal_id, 'matching', bridge.database())),
                         env=judge.env(approval_required=True))
        judge.wait(1.0)
        after = bridge.proposals().get(proposal_id)
        ours = bridge.proposals().get(bridge.propose(
            'matching', symbol='SIMX', conid=X.conid, side='BUY', quantity=100.0,
            execution={'order_type': 'LIMIT', 'limit_price': 9.0}).id)
    assert judge.verdicts == [], judge.explain()
    (wire,) = orders_of(step)
    assert S.stamp(wire.order_ref) == ('proposal', 'proposal:1') and step.report.ok
    assert (after.status, after.metadata['con_id'], after.metadata['submission_quantity']) == (
        'EXECUTED', X.conid, 100.0)
    compared = ('symbol', 'action', 'quantity', 'amount', 'sec_type', 'exchange', 'currency', 'status', 'source')
    assert [getattr(ours, name) for name in compared] == [getattr(own, name) for name in compared]
    assert ours.execution.to_dict() == own.execution.to_dict() and ours.metadata == {'con_id': X.conid}


def test_the_rows_a_bridge_writes_are_what_it_says_they_are():
    with World(positions={X: 0}) as world:
        bridge = Bridge(world)
        asked = dict(symbol='SIMX', conid=X.conid, side='BUY', quantity=100.0,
                     execution={'order_type': 'LIMIT', 'limit_price': 9.0}, intent='m7')
        written = {row: bridge.propose(row, **asked) for row in ROWS}
        services, callers = bridge.proposals(), bridge.proposals(own=True)
        # (the row the SERVICE finds, or for the missing one, which it does not find, the caller's)
        rows = {row: (callers if row == 'missing' else services).get(written[row].id) for row in ROWS}
        ttl = dt.timedelta(hours=bridge.configuration['proposal_ttl_hours'])
        assert world.trader.proposal_ttl == ttl == dt.timedelta(hours=24)
        assert ROWS == ('matching', 'mismatching', 'expired', 'missing') == tuple(catalogue.PROPOSAL)
        # Each is approved from the database it says: the service's, but for the two the caller reads in a
        # database of its own (the missing one, and the one the service holds another approval for).
        assert {row: each.database for row, each in written.items()} == {
            'matching': world.duckdb_path, 'mismatching': str(world.data_dir / 'caller-2.duckdb'),
            'expired': world.duckdb_path, 'missing': str(world.data_dir / Bridge.CALLERS_DATABASE)}
        assert bridge.database() == world.duckdb_path != bridge.database(own=True)
        # The mismatching one is TWO rows of one number: the caller's PENDING for all of it, alone in its
        # database, and the service's APPROVED for two fifths. They differ in nothing else the service compares.
        theirs, mine = rows['mismatching'], ProposalStore(written['mismatching'].database).get(2)
        assert (mine.quantity, mine.status, theirs.quantity, theirs.status) == (100.0, 'PENDING', 40.0, 'APPROVED')
        assert ProposalStore(written['mismatching'].database).get(1) is None
        for name in ('symbol', 'action', 'sec_type', 'exchange', 'currency', 'source', 'amount', 'metadata'):
            assert getattr(mine, name) == getattr(theirs, name), name
        assert mine.execution.to_dict() == theirs.execution.to_dict()
        # The caller's own database counts for itself, from where it had got to: a number the service has not.
        first = Bridge.APART + 1
        assert [each.id for each in written.values()] == [1, 2, 3, first]
        assert services.get(1).status == 'PENDING' and callers.get(first).status == 'PENDING'
        assert services.get(first) is None and callers.get(1) is None
        assert {row: each.resume for row, each in written.items()} == {
            'matching': False, 'mismatching': False, 'expired': True, 'missing': False}
        # What the service compares an order with: all four say this order, but for the one approved for less.
        for row, each in rows.items():
            assert (each.symbol, each.action, each.sec_type, each.source) == ('SIMX', 'BUY', 'STK', 'manual')
            assert each.execution.to_dict() == ExecutionSpec(order_type='LIMIT', limit_price=9.0).to_dict()
            assert each.metadata['con_id'] == X.conid and each.metadata['client_intent_id'] == 'm7'
        assert {row: (each.quantity, each.metadata.get('submission_quantity')) for row, each in rows.items()} == {
            'matching': (100.0, None), 'mismatching': (40.0, None), 'expired': (100.0, None),
            'missing': (100.0, None)}
        assert {row: each.status for row, each in rows.items()} == {
            'matching': 'PENDING', 'mismatching': 'APPROVED', 'expired': 'APPROVED', 'missing': 'PENDING'}
        # Only the expired one is past its time to live, and by an hour.
        now = dt.datetime.now()
        assert {row: is_expired(each.created_at, now, ttl) for row, each in rows.items()} == {
            'matching': False, 'mismatching': False, 'expired': True, 'missing': False}
        age = now - rows['expired'].created_at
        assert ttl + dt.timedelta(minutes=59) < age < ttl + dt.timedelta(minutes=61)
        # A strategy's proposal names the strategy, as its executor's does.
        strategys = services.get(bridge.propose('matching', **{**asked, 'owner': 'orb_x'}).id)
        assert strategys.metadata['strategy'] == 'orb_x' and strategys.id == 4
        with pytest.raises(BridgeError, match="'approved' is not a proposal row a bridge writes"):
            bridge.propose('approved', **asked)
        # A missing row is MISSING: the next one is numbered on from the first, and one whose number the
        # service has a row of (here: a service that has itself numbered that far) is a fault of the harness,
        # said at once, and never an approval that is taken for one of a row the service does not have.
        assert bridge.propose('missing', **asked).id == first + 1
        services.db.execute(f"SELECT max(nextval('trade_proposals_id_seq')) FROM range({first + 1 - 4})", fetch='one')
        theirs = services.add(TradeProposal(symbol='SIMY', action='SELL', quantity=1.0, source='manual',
                                            execution=ExecutionSpec(order_type='MARKET')))
        assert theirs == first + 2
        with pytest.raises(BridgeError, match=f'the service has a proposal {theirs} of its own'):
            bridge.propose('missing', **asked)


@pytest.mark.parametrize('hours, placed', [(23.0, True), (25.0, False)])
def test_a_resumed_approval_is_asked_its_age_by_the_service_and_the_line_is_the_time_to_live(hours, placed):
    """The expired row is refused BECAUSE it has expired: the same approval, claimed and never
    placed, resumed an hour inside the time to live, passes; an hour past it, it does not."""
    with World(positions={X: 0}, require_proposal_approval=True) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        env = judge.env(approval_required=True)

        def perform(action):
            store = bridge.proposals()
            proposal_id = store.add(TradeProposal(
                symbol='SIMX', action='BUY', quantity=100.0, source='manual',
                execution=ExecutionSpec(order_type='LIMIT', limit_price=9.0),
                metadata={'con_id': X.conid, 'client_intent_id': action.intent}))
            assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
            Bridge.age(store, proposal_id, hours=hours)
            return bridge.approve(Proposed(proposal_id, 'expired', bridge.database(), resume=True))
        action = S.Action('expressive', X.conid, 'BUY', 100.0, 'LMT', limit=9.0,
                          proposal='matching' if placed else 'expired')
        step = judge.act(action, perform, env=env)
        judge.wait(1.0)
    assert judge.verdicts == [], judge.explain()
    assert (len(orders_of(step)) == 1) == placed == step.report.ok
    assert 'place_expressive_order' in bridge.asked


def test_a_row_that_names_another_instrument_in_its_metadata_is_refused_where_a_proposal_is_asked_for():
    """A second way a row can say something other than the order (FN-AH): the proposal is for
    SIMX, and its metadata pins the conId of SIMY. ``approve`` resolves the order from the
    metadata, so the order is for SIMY; the service compares it with the row and refuses.
    Where no approved proposal is asked for, nobody compares: SIMY is bought on a proposal
    that says SIMX. (The specification is told what was asked of the service, an order for
    SIMY, and says nothing either way.)"""
    outcomes = {}
    for required in (True, False):
        with World(positions={X: 0}, require_proposal_approval=required) as world:
            judge = Judge(world)
            bridge = Bridge(world)

            def perform(action):
                proposal_id = bridge.proposals().add(TradeProposal(
                    symbol='SIMX', action='BUY', quantity=100.0, source='manual',
                    execution=ExecutionSpec(order_type='LIMIT', limit_price=action.limit),
                    metadata={'con_id': Y.conid, 'client_intent_id': action.intent}))
                return bridge.approve(Proposed(proposal_id, 'mismatching', bridge.database()))
            step = judge.act(S.Action('expressive', Y.conid, 'BUY', 100.0, 'LMT', limit=18.0, proposal='mismatching'),
                             perform, env=judge.env(approval_required=required))
            judge.wait(1.0)
            assert judge.verdicts == [], judge.explain()
            outcomes[required] = (step.report.ok, [(wire.conid, wire.quantity) for wire in orders_of(step)])
    assert outcomes == {True: (False, []), False: (True, [(Y.conid, '100.0')])}


# -- FN-AG: the SDK refuses an expired PENDING proposal in every world --------------------------------

FN_AG = ('FN-AG: the SDK refuses to approve a PENDING proposal past its time to live in EVERY world, before it asks '
         'the service anything (trader/sdk.py:3346-3362), and the specification\'s policy table refuses an expired '
         'proposal only where an approved one is asked for: where none is, the open is authorised and owed (I12). '
         'DECISION NEEDED: most likely the table lacks a row; the SDK does what trader/data/proposal_expiry.py says.')


def approve_a_pending_proposal_past_its_time_to_live(required: bool) -> dict:
    with World(positions={X: 0}, require_proposal_approval=required) as world:
        judge = Judge(world)
        bridge = Bridge(world)

        def perform(action):
            proposed = bridge.propose('matching', symbol='SIMX', conid=X.conid, side='BUY', quantity=100.0,
                                      execution={'order_type': 'LIMIT', 'limit_price': 9.0}, intent=action.intent)
            Bridge.age(bridge.proposals(), proposed.id, hours=25.0)
            return bridge.approve(proposed)
        step = judge.act(S.Action('expressive', X.conid, 'BUY', 100.0, 'LMT', limit=9.0, proposal='expired'), perform,
                         env=judge.env(approval_required=required))
        judge.wait(1.0)
        return dict(step=step, judge=judge, asked=list(bridge.asked), row=bridge.proposals().get(1))


def test_the_sdk_refuses_a_pending_proposal_past_its_time_to_live_before_it_asks_the_service_anything():
    """What the SDK does by itself: a PENDING proposal that is 25 hours old is refused by
    ``approve`` and moved to EXPIRED, in a world that asks for an approved proposal and in one
    that does not, and the service is asked nothing. Where a proposal is asked for the
    specification agrees. Where none is, it says exactly one thing, and that is FN-AG."""
    asked_for, not_asked_for = (approve_a_pending_proposal_past_its_time_to_live(required)
                                for required in (True, False))
    for seen in (asked_for, not_asked_for):
        step = seen['step']
        assert seen['asked'] == [] and step.received == () and seen['row'].status == 'EXPIRED'
        assert (step.report.ok, step.report.not_submitted, step.report.status) == (False, False, '')
    assert asked_for['judge'].verdicts == [], asked_for['judge'].explain()
    step = not_asked_for['step']
    assert [stated(verdict, step) for verdict in not_asked_for['judge'].verdicts] == [
        'I12/unplaced SIMX asked=100 grant=100 opening=100 | failed no-row']
    # No finding of the exploration's register has that shape: it is in no sequence of the catalogue, whose
    # expired row is the one the SERVICE is asked about (an approval that is resumed).
    (verdict,) = not_asked_for['judge'].verdicts
    record = not_asked_for['judge'].steps
    assert [finding.id for finding in explored.PINNED if finding.answers_for(verdict, step, record[:step.number])] == []


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=FN_AG)
def test_finding_fn_ag_an_expired_proposal_is_not_refused_where_no_approved_proposal_is_asked_for():
    """What settling it looks like: the specification says nothing of the sequence. (Then this
    passes, a strict xfail that passes fails the suite, and it goes with the decision.)"""
    seen = approve_a_pending_proposal_past_its_time_to_live(required=False)
    assert seen['judge'].verdicts == [], seen['judge'].explain()


# ---------------------------------------------------------------------------
# A FAULT OF THE BRIDGE IS NEVER A VERDICT
# ---------------------------------------------------------------------------

def test_a_fault_of_the_bridge_inside_a_judged_action_is_raised_and_never_judged(monkeypatch):
    """A symbol of the catalogue that goes through the SDK does the harness's own work INSIDE
    the judged action: it makes the scene's bridge, and it writes the proposal row of the
    request (the row names the intent the judge gave it). Whatever goes wrong with that is a
    fault of the harness. The judge takes what a call raises for its answer (I11), and must
    not take this: a ``BridgeError`` is a ``WorldError``, which the judge raises; and what the
    row-writing or the making of the bridge raise of their own is raised as one.

    (As it was, the first of these was judged: the step said ``I11/unanswered``, and I11 was
    then the rule named first for a defect of the harness.)"""
    assert issubclass(BridgeError, WorldError) and issubclass(BridgeError, judging._NOT_AN_ANSWER)
    missing, matching = SYMBOLS['sdk.approve.buy-100-lmt.missing'], SYMBOLS['sdk.approve.buy-100-lmt']

    def judged(scene) -> list:
        return [(step.kind, step.name) for step in scene.judge.steps]

    # 1. The bridge refuses to write a row: the service already holds a proposal of the number the caller's own
    #    database hands out next, so a row of the caller's with that number would not be MISSING there.
    with Scene(ENVIRONMENTS['approval-required'], STARTS['flat']) as scene:
        bridge = scene.bridge
        services = bridge.proposals()
        services.db.execute(f"SELECT max(nextval('trade_proposals_id_seq')) FROM range({Bridge.APART})", fetch='one')
        theirs = services.add(TradeProposal(symbol='SIMY', action='SELL', quantity=1.0, source='manual',
                                            execution=ExecutionSpec(order_type='MARKET')))
        before = judged(scene)
        with pytest.raises(BridgeError, match=f'the service has a proposal {theirs} of its own'):
            scene.run(missing)
        # The caller had arrived (which is judged, as a wait of its own); the action was not judged at all.
        assert judged(scene) == before + [('wait', 'arrive')] and bridge.asked == []

    # 2. What the row-writing itself raises (production's store, here: the disk is full) is no answer either.
    def full(self, proposal):
        raise OSError(28, 'No space left on device')
    with Scene(ENVIRONMENTS['approval-required'], STARTS['flat']) as scene:
        bridge = scene.bridge
        monkeypatch.setattr(ProposalStore, 'add', full)
        before = judged(scene)
        with pytest.raises(BridgeError, match='could not be written: OSError') as raised:
            scene.run(matching)
        monkeypatch.undo()
        assert isinstance(raised.value.__cause__, OSError)
        assert judged(scene) == before + [('wait', 'arrive')] and bridge.asked == []
        with pytest.raises(BridgeError, match='could not be written: ValueError: unknown execution fields'):
            bridge.propose('matching', symbol='SIMX', conid=X.conid, side='BUY', quantity=100.0,
                           execution={'no_such_field': 1})

    # 3. Nor is a bridge that cannot be made, where a symbol is the first to ask for one.
    def unmakeable(world):
        raise LookupError('nothing to make it of')
    with Scene(ENVIRONMENTS['nominal'], STARTS['long-100']) as scene:
        scene.run(SYMBOLS['simple.sell-100-lmt'])
        monkeypatch.setattr(catalogue, 'Bridge', unmakeable)
        before = judged(scene)
        with pytest.raises(BridgeError, match='could not be made: LookupError') as raised:
            scene.run(SYMBOLS['to-market'])
        monkeypatch.undo()
        assert isinstance(raised.value.__cause__, LookupError) and scene._bridge is None
        assert judged(scene) == before + [('wait', 'arrive')]

    # 4. Through ``Judge.act`` with no catalogue: a row the bridge does not write, and a method it does not run.
    with World(positions={X: 0}, require_proposal_approval=True) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        action = S.Action('expressive', X.conid, 'BUY', 100.0, 'LMT', limit=9.0, proposal='matching')
        with pytest.raises(BridgeError, match="'approved' is not a proposal row a bridge writes"):
            judge.act(action, approving(bridge, 'approved', []), env=judge.env(approval_required=True))
    with World(positions={X: 0}) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        with pytest.raises(BridgeError, match="not 'close_position'"):
            judge.act(S.Action('simple', X.conid, 'BUY', 100.0, 'MKT'), lambda _action: bridge.call('close_position'))
        assert [step.kind for step in judge.steps] == ['wait']

    # The control: what the SDK's own method raises IS the call's answer, and is judged (the next section but one
    # holds a conversion asked with the link down to exactly that).


# ---------------------------------------------------------------------------
# ARGUMENTS AND REPLIES CROSS THE CODEC
# ---------------------------------------------------------------------------

def test_every_request_of_the_sdks_crosses_the_codec_both_ways():
    """A conversion makes five requests. For each, what the handler is given has been packed
    by ``pack`` and unpacked by the service's ``unpack``, and what the SDK is handed has been
    packed by the service and unpacked here: the handler works on a COPY of what the SDK
    held, the SDK is handed a COPY of what the handler returned, and the restricted unpickler
    read every object that crossed, in each direction."""
    handled, returned, unpickled = [], [], []
    with World(positions={X: 100}) as world:
        bridge = Bridge(world)
        world.request('place_order_simple', contract(), 'SELL', None, 100.0, 11.0, market_order=False,
                      client_intent_id='m1')
        (resting,) = world.gateway.live_orders()
        book = world.trader.book.get_trades()
        world.runtime.tap(TraderServiceApi, 'place_expressive_order',
                          before=lambda args, kwargs: handled.append(kwargs),
                          after=lambda args, kwargs, reply: returned.append(reply))
        world.runtime.tap(TraderServiceApi, 'get_trades', after=lambda args, kwargs, reply: returned.append(reply))
        world.runtime.tap(clientserver, '_restricted_dill_loads',
                          after=lambda args, kwargs, loaded: unpickled.append(type(loaded).__name__))
        held = []
        to_market = MMR.to_market

        def keeping(self, order_id):
            trades = self._rpc.rpc(return_type=dict[int, list]).get_trades()
            held.append(trades[order_id][0])
            return to_market(self, order_id)
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(MMR, 'to_market', keeping)
            reply = bridge.to_market(resting.order_id)
        assert reply.is_success() and bridge.asked[0] == 'get_trades'
    # What the SDK read of the book is a copy of the book's trade, through the codec ...
    (seen,) = held
    kept = book[resting.order_id][0]
    assert seen is not kept and type(seen) is type(kept)
    assert (seen.order.orderId, seen.order.action, seen.contract.conId) == (resting.order_id, 'SELL', X.conid)
    assert returned[0] is book                                  # (the handler returned the book itself)
    # ... the handler of the replacement was given copies of what the SDK held ...
    (request,) = handled
    assert request['contract'] is not seen.contract and request['contract'] == seen.contract
    assert (request['action'], request['quantity'], request['execution_spec']['order_type']) == (
        'SELL', 100.0, 'MARKET')
    # ... and what the SDK handed its caller is a copy of what that handler returned.
    sent = returned[-1]
    assert reply is not sent and type(reply) is type(sent) and reply.is_success() and sent.is_success()
    assert reply.client_intent_id == sent.client_intent_id == 'expressive:' + uuid.UUID(int=1).hex
    assert [trade.order.orderId for trade in reply.obj] == [trade.order.orderId for trade in sent.obj]
    assert all(mine is not theirs for mine, theirs in zip(reply.obj, sent.obj))
    # The restricted unpickler read what crossed: trades and positions coming back, a contract going over
    # (twice: the cancel's reply is a trade, the replacement's request a contract), and the answers.
    assert {'Trade', 'Contract', 'SuccessFail'} <= set(unpickled) and len(unpickled) >= 6


class _NotOnTheList:
    """Something the restricted unpickler has never heard of."""


class _StaysAtHome:
    """Something that cannot be packed at all: a request that carries it never leaves its caller."""

    def __reduce__(self):
        raise TypeError('this does not travel')


def test_what_the_restricted_unpickler_refuses_does_not_cross_and_the_two_directions_are_told_apart():
    """An ARGUMENT the service's unpickler refuses: the service says so in an error reply, which
    is its answer, and the SDK's client raises it. A REPLY the caller's unpickler refuses:
    nobody was answered. The SDK swallows that one (it reads the position inside a ``try``, and
    takes "unreadable" for "not a reduction"); the bridge does not."""
    with World(positions={X: 100}) as world:
        bridge = Bridge(world)
        client = bridge.sdk()._client
        with pytest.raises(DillDeserializationError, match='_NotOnTheList'):
            client.rpc().get_snapshot(_NotOnTheList(), False)
        assert bridge._unanswered == []                         # the service answered: it refused
        assert client.rpc(return_type=list[Position]).get_positions()[0].position == 100

        world.request('place_order_simple', contract(), 'SELL', None, 100.0, 11.0, market_order=False,
                      client_intent_id='m1')
        (resting,) = world.gateway.live_orders()

        def unreadable(self):
            return [_NotOnTheList()]
        unreadable._is_rpc_method = True
        world.runtime.patch(TraderServiceApi, 'get_positions', unreadable)
        made = []
        to_market = MMR.to_market

        def keeping(self, order_id):
            made.append(to_market(self, order_id))
            return made[-1]
        with pytest.MonkeyPatch.context() as patch:
            patch.setattr(MMR, 'to_market', keeping)
            with pytest.raises(DillDeserializationError, match='_NotOnTheList'):
                bridge.to_market(resting.order_id)
        # The SDK had gone on, and answered: the conversion was made. The bridge raised all the same.
        (answer,) = made
        assert answer.is_success() and [order.order_type for order in world.gateway.live_orders()] == ['MKT']
        # (Two replies that could not be read, where there was one: since D61 the conversion reads the position
        # a second time, before it cancels, and swallows that one as it swallows the first.)
        assert len(bridge._unanswered) == 2


def test_for_a_request_that_left_and_was_not_answered_the_sdk_is_handed_a_timeout_as_its_client_hands_it():
    """What the SDK is handed for a request the service did not answer is what production's client
    raises there (``clientserver.py``, ``_SyncMethodCall.__call__``). A request that was ON ITS
    WAY and has no readable reply is a ``TimeoutError``, whether no reply came or one came that
    the caller's unpickler refuses: "reply unavailable after submission; outcome UNKNOWN",
    with the failure as its cause. (``approve`` tells the two apart: after a timeout it leaves
    the proposal APPROVED and says the order may be live.) A request that never left, because
    it could not be packed, raises what packing raised, as it is. The bridge keeps both: the
    first is what ``Bridge.call`` raises, whatever the SDK made of the timeout."""
    assert 'reply unavailable after submission; outcome UNKNOWN' in inspect.getsource(
        clientserver._SyncMethodCall.__call__)
    with World(positions={X: 100}) as world:
        bridge = Bridge(world)
        client = bridge.sdk()._client

        def unreadable(self):
            return [_NotOnTheList()]
        unreadable._is_rpc_method = True
        world.runtime.patch(TraderServiceApi, 'get_positions', unreadable)
        with pytest.raises(TimeoutError, match='RPC get_positions: reply unavailable after submission; outcome '
                                               'UNKNOWN') as raised:
            client.rpc(return_type=list[Position]).get_positions()
        assert isinstance(raised.value.__cause__, DillDeserializationError)
        assert [type(error) for error in bridge._unanswered] == [DillDeserializationError]
        # One that cannot be packed never left: the SDK is handed what packing raised, and nothing was served.
        served = []
        world.runtime.tap(TraderServiceApi, 'get_snapshot', before=lambda args, kwargs: served.append(args))
        with pytest.raises(TypeError, match='this does not travel') as raised:
            client.rpc().get_snapshot(_StaysAtHome(), False)
        assert bridge._unanswered[-1] is raised.value and served == []
        assert bridge.asked == ['get_positions', 'get_snapshot']
        # (... where an argument the SERVICE's unpickler refuses did leave, and was answered: with an error.)
        with pytest.raises(DillDeserializationError, match='_NotOnTheList'):
            client.rpc().get_snapshot(_NotOnTheList(), False)
        assert len(bridge._unanswered) == 2 and served == []


def test_the_sdk_is_handed_what_productions_client_hands_it():
    """The result converted to the type the SDK asked for (a named tuple comes back through
    msgpack as a plain list, and production's client makes the tuple of it again for whoever
    asked for one); the exception production's client raises for an error reply; and a name
    the service does not serve refused by the SERVICE, a dotted one included."""
    with World(positions={X: 100}) as world:
        bridge = Bridge(world)
        client = bridge.sdk()._client
        assert isinstance(client, Requests) and client.is_setup and client.wait_ready() and client.timeout == 30
        (row,) = client.rpc(return_type=list[Position]).get_positions()
        assert type(row) is Position and (row.contract.conId, row.position) == (X.conid, 100)

        async def summary(self):
            return [PortfolioSummary(contract(), 100.0, 10.0, 1000.0, 10.0, 0.0, 0.0, ACCOUNT, 0.0)]
        summary._is_rpc_method = True
        world.runtime.patch(TraderServiceApi, 'get_portfolio_summary', summary)
        (asked_for,) = client.rpc(return_type=list[PortfolioSummary]).get_portfolio_summary()
        (as_it_came,) = client.rpc().get_portfolio_summary()
        assert type(asked_for) is PortfolioSummary and (asked_for.position, asked_for.account) == (100.0, ACCOUNT)
        assert type(as_it_came) is list and as_it_came[1:] == [100.0, 10.0, 1000.0, 10.0, 0.0, 0.0, ACCOUNT, 0.0]
        assert client.arpc(return_type=dict).get_universes() == {'portfolio': 0}
        with pytest.raises(AttributeError, match='not a registered @rpcmethod endpoint'):
            client.rpc().no_such_method()
        with pytest.raises(AttributeError, match="'trader.cancel_all' is not permitted"):
            client.rpc().trader.cancel_all()
        with pytest.raises(TypeError, match='missing 5 required positional arguments'):
            client.rpc().place_order_simple()
        with pytest.raises(ValueError, match='RPC method name is empty'):
            client.rpc()()
        for timeout in (0, -1.0, float('inf'), float('nan')):
            with pytest.raises(ValueError, match='RPC timeout must be finite and positive'):
                client.rpc(timeout=timeout)
        assert bridge.asked == ['get_positions', 'get_portfolio_summary', 'get_portfolio_summary', 'get_universes',
                                'no_such_method', 'trader.cancel_all', 'place_order_simple']
        assert bridge._unanswered == [] and world.gateway.frames == []
        client.close()
        with pytest.raises(ConnectionError, match='not connected'):
            client.rpc()
        assert not client.wait_ready()


# ---------------------------------------------------------------------------
# NOTHING THE SERVICE DID NOT ANSWER IS THE SDK'S TO SWALLOW
# ---------------------------------------------------------------------------

def _never_answered(world, monkeypatch, how: str) -> None:
    """From the SDK's second look at the trades on, the service does not answer that request:
    the handler hangs, or its reply is lost on the way."""
    looks = []
    get_trades = TraderServiceApi.get_trades
    socket = type(world.trader.zmq_rpc_server.socket)
    send = socket.send_multipart

    async def hanging(self):
        looks.append(1)
        if len(looks) >= 2:
            await asyncio.Event().wait()
        return get_trades(self)
    hanging._is_rpc_method = True

    def counting(self):
        looks.append(1)
        return get_trades(self)
    counting._is_rpc_method = True

    async def losing(self, frames):
        if len(looks) >= 2:
            raise OSError('the reply could not be sent')
        await send(self, frames)
    if how == 'hangs':
        world.runtime.patch(TraderServiceApi, 'get_trades', hanging)
    else:
        world.runtime.patch(TraderServiceApi, 'get_trades', counting)
        monkeypatch.setattr(socket, 'send_multipart', losing)


@pytest.mark.parametrize('how, raised', [('hangs', CallHung), ('no-reply', fakes.NoReply)])
def test_a_request_the_service_never_answers_is_raised_whatever_the_sdk_made_of_it(how, raised, monkeypatch):
    """After its cancel the SDK asks for the trades, and is never answered. Its client would
    time out; ``to_market`` catches that and tells its caller the outcome could not be read.
    To a caller in another process that is the right answer. Here it would bury what the
    harness is there to see, so the bridge raises what happened in its place."""
    made = []
    to_market = MMR.to_market

    def keeping(self, order_id):
        made.append(to_market(self, order_id))
        return made[-1]
    monkeypatch.setattr(MMR, 'to_market', keeping)
    with World(positions={X: 100}) as world:
        bridge = Bridge(world)
        world.request('place_order_simple', contract(), 'SELL', None, 100.0, 11.0, market_order=False,
                      client_intent_id='m1')
        (resting,) = world.gateway.live_orders()
        _never_answered(world, monkeypatch, how)
        with pytest.raises(raised):
            bridge.to_market(resting.order_id)
        (answer,) = made                                        # the SDK had made an answer of it: a failure
        assert not answer.is_success() and not answer.not_submitted
        assert [type(error) for error in bridge._unanswered] == [raised]
        assert bridge.asked[:4] == ['get_trades', 'get_positions', 'cancel_order', 'get_trades']
        assert resting.done and world.gateway.live_orders() == []          # the cancel had been made: the order is gone
        monkeypatch.undo()


@pytest.mark.parametrize('how', ['hangs', 'no-reply'])
def test_the_judge_calls_a_conversion_the_service_left_unanswered_what_it_is(how, monkeypatch):
    """The same through the judge: the call did not answer (I11), whatever the SDK returned.
    And since nothing was in doubt, the exit that was cancelled and not replaced is named too."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        _placed, resting = resting_exit(world, judge)
        _never_answered(world, monkeypatch, how)
        step = convert(judge, bridge, resting)
        monkeypatch.undo()
    assert not step.report.answered and step.raised.startswith('CallHung' if how == 'hangs' else 'NoReply')
    assert step.said() == [('I11', 'unanswered'), ('I9', 'lost')]


def test_an_error_reply_is_the_services_answer_and_the_sdks_to_handle():
    """The link is down, and the service answers a cancel with an error reply (finding FN-AD).
    That IS an answer: the SDK's client raises it, ``to_market`` does not catch it, and the
    bridge has nothing of its own to raise. The judge says of the conversion what it says of
    the cancel itself, and the finding answers for it by its second shape."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        _placed, resting = resting_exit(world, judge)
        assert judge.event('drop', world.gateway.drop) is not None
        step = convert(judge, bridge, resting)
        record = list(judge.steps)
    # (What the handler raises names the order and says that nothing was sent, since BUG-431: the words only.
    # It is still raised, and the caller is still handed an exception: FN-AD stands.)
    assert bridge._unanswered == [] and step.raised == (
        f'ConnectionError: order {resting.order_id} was NOT cancelled: trader_service is not connected to IB; '
        f'nothing was sent')
    assert bridge.asked == ['get_trades', 'get_positions', 'cancel_order']
    assert [stated(verdict, step) for verdict in step.verdicts] == [
        'I11/unanswered SIMX cover=100 owed=100 position=100 reducing=100 | failed no-row']
    (verdict,) = step.verdicts
    assert [finding.id for finding in explored.PINNED
            if finding.answers_for(verdict, step, record[:step.number])] == ['FN-AD']
    assert resting.live and step.received == ()


# ---------------------------------------------------------------------------
# THE CLIENT'S OWN DEADLINE: not modelled, and a request that met it is refused
# ---------------------------------------------------------------------------

def test_a_request_answered_after_the_clients_deadline_is_refused_and_is_never_handed_to_the_sdk():
    """Production's client gives a request thirty seconds (``MMR(timeout=30)``; a request can state
    its own), and then raises a TimeoutError WITH THE HANDLER STILL AT WORK on the service. That
    changes what the SDK does, and not only how long it waits: ``approve`` leaves its row
    APPROVED and says the outcome is unknown; ``to_market`` gives up on a conversion whose
    cancel it can no longer read, and places nothing (or raises the timeout, where it is the
    cancel or the replacement that timed out); and whatever the service goes on to do reaches
    the broker after its caller has been answered. A bridge does not model that. In a world
    a request is run to its answer, however long the service takes over it.

    So a bridge REFUSES the one case in which the two differ, where it used to hand the SDK an
    answer production's client would never have delivered: a request the service answers at
    or after the client's deadline, in the world's time, is a named fault of the harness. The
    answer is not handed over, a method of the SDK that was running is ended (whatever it
    catches), and the judge raises it and judges nothing. Inside the deadline, by however
    little, the answer is the service's."""
    assert 'timed out after {timeout}s; outcome UNKNOWN' in inspect.getsource(clientserver._SyncMethodCall.__call__)
    assert inspect.signature(MMR.__init__).parameters['timeout'].default == 30
    takes = [29.9]

    async def slow(self):
        await asyncio.sleep(takes[0])
        return {'portfolio': 0}
    slow._is_rpc_method = True
    with World(positions={X: 100}) as world:
        bridge = Bridge(world)
        client = bridge.sdk()._client
        assert bridge.timeout == client.timeout == 30
        world.runtime.patch(TraderServiceApi, 'get_universes', slow)
        began = world.loop.elapsed()
        assert client.rpc(return_type=dict).get_universes() == {'portfolio': 0}
        assert world.loop.elapsed() - began == pytest.approx(29.9, abs=1e-9) and bridge._unanswered == []
        # AT the deadline and past it, production's client had given up: the answer is not handed over.
        for seconds in (30.0, 31.5):
            takes[0] = seconds
            with pytest.raises(BridgeError, match=rf"answered the SDK's request get_universes after {seconds:g}s "
                                                  rf"of the world's time, and production's client gives it 30s"):
                client.rpc(return_type=dict).get_universes()
        # A request that states a deadline of its own is held to that one.
        takes[0] = 6.0
        assert client.rpc(return_type=dict, timeout=6.5).get_universes() == {'portfolio': 0}
        with pytest.raises(BridgeError, match="after 6s of the world's time, and production's client gives it 5s"):
            client.rpc(return_type=dict, timeout=5.0).get_universes()
        assert [type(error) for error in bridge._unanswered] == [BridgeError] * 3
        assert bridge.asked == ['get_universes'] * 5

    # Inside a method of the SDK, which catches broadly around the request it was making: the method is ended
    # all the same, nothing more is asked of the service, and the judge is not shown a call at all.
    looks: list = []
    get_trades = TraderServiceApi.get_trades

    async def slow_the_second_time(self):
        looks.append(1)
        if len(looks) == 2:
            await asyncio.sleep(31.0)
        return get_trades(self)
    slow_the_second_time._is_rpc_method = True
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        _placed, resting = resting_exit(world, judge)
        world.runtime.patch(TraderServiceApi, 'get_trades', slow_the_second_time)
        assert 'except Exception as ex:' in inspect.getsource(MMR.to_market)        # (around that very request)
        began, steps = world.loop.elapsed(), len(judge.steps)
        with pytest.raises(BridgeError, match="answered the SDK's request get_trades after 31s of the world's time"):
            convert(judge, bridge, resting)
        assert bridge.asked == ['get_trades', 'get_positions', 'cancel_order', 'get_trades']
        assert [type(error) for error in bridge._unanswered] == [BridgeError]
        assert [step.kind for step in judge.steps[steps:]] == ['wait']     # the arrival; the call was not judged
        assert world.loop.elapsed() - began == pytest.approx(World.GAP + 31.0, abs=1e-9)
        assert resting.done and world.gateway.live_orders() == []          # the cancel was made; nothing replaced it


# ---------------------------------------------------------------------------
# WHAT A BRIDGE PUTS IN PLACE, AND WHAT IT REACHES
# ---------------------------------------------------------------------------

def test_a_bridge_puts_in_place_what_it_declares_and_all_of_it_comes_out():
    """``BRIDGED`` is the reviewed list. Of production's names a bridge replaces one for the life
    of the world (the ``uuid`` of ``trading_runtime``, through the world's own Runtime, so it
    comes out with everything else) and three for the length of an SDK call (the caller's
    clock). The other two rows are what it builds in place of something of production's."""
    assert [(each.owner, each.name) for each in BRIDGED] == [
        ('trader.sdk.MMR', '__init__'), ('trader.sdk.MMR', '_client'), ('trader.trading.trading_runtime', 'uuid'),
        ('time', 'sleep'), ('time', 'monotonic'), ('time', 'time')]
    assert all(each.by and each.hides and each.design for each in BRIDGED)
    assert CallerClock.PATCHED == ('sleep', 'monotonic', 'time') and issubclass(SdkClock, CallerClock)
    with World(positions={X: 100}) as world:
        usual = set(world.runtime.replaced)
        bridge = Bridge(world)
        assert set(world.runtime.replaced) - usual == {('trader.trading.trading_runtime', 'uuid')}
        assert trading_runtime.uuid is bridge.ids and isinstance(bridge.ids, CountedIds)
        assert trading_runtime.uuid.UUID is uuid.UUID            # everything else of the module is the real one's
        with pytest.raises(BridgeError, match='this world already has a bridge'):
            Bridge(world)
        assert set(world.runtime.replaced) - usual == {('trader.trading.trading_runtime', 'uuid')}
        during = []
        world.runtime.tap(TraderServiceApi, 'get_trades', before=lambda args, kwargs: during.append(
            (time.sleep.__qualname__, time.monotonic.__qualname__, time.time.__qualname__)))
        world.request('place_order_simple', contract(), 'SELL', None, 100.0, 11.0, market_order=False,
                      client_intent_id='m1')
        assert bridge.to_market(world.gateway.live_orders()[0].order_id).is_success()
        assert during and set(during) == {('CallerClock.sleep', 'CallerClock.monotonic', 'CallerClock.time')}
        assert time.sleep is REAL['sleep'] and time.monotonic is REAL['monotonic'] and time.time is REAL['time']
    assert trading_runtime.uuid is uuid
    # A bridge is made for a world that has booted, and for no other.
    with World(positions={X: 100}) as world:
        world._end_process()
        with pytest.raises(BridgeError, match='a world that has booted'):
            Bridge(world)
        world.boot()


def test_the_one_id_production_draws_is_counted_and_is_still_one_of_a_kind():
    """A conversion states no intent id, so production makes one up: ``expressive:<uuid4>``. While a
    bridge exists the draw is counted. Two conversions in one world are two ids, across a
    restart of the process too; and the id is on the wire, where a random one would make
    every digest of a conversion another."""
    with World(positions={X: 100}) as world:
        judge = Judge(world)
        bridge = Bridge(world)
        refs = []
        for _each in range(2):
            _placed, resting = resting_exit(world, judge, quantity=40.0)
            step = convert(judge, bridge, resting)
            refs += [wire.order_ref for wire in orders_of(step)]
            assert judge.event('the broker ends it', lambda: world.gateway.confirm_cancel(
                world.gateway.live_orders()[0])) is not None
            judge.restart()
        assert bridge.ids.drawn == 2
    assert judge.verdicts == [], judge.explain()
    assert refs == ['global|mmr:expressive:00000000000000000000000000000001',
                    'global|mmr:expressive:00000000000000000000000000000002']
    ids = CountedIds()
    assert [ids.uuid4() for _each in range(3)] == [uuid.UUID(int=number) for number in (1, 2, 3)]
    assert ids.NAMESPACE_DNS is uuid.NAMESPACE_DNS and ids.uuid5 is uuid.uuid5


def test_the_sdk_object_has_every_attribute_production_gives_one():
    """``MMR.__init__`` is the DI container, the developer's environment and a ZMQ socket, so a
    bridge makes the object without it and states every attribute ``__init__`` and
    ``connect()`` assign: read off both syntax trees, the two lists are one. What the two
    methods read of the configuration is what the world's service was constructed with."""
    production, stated_here = bridging.stated_attributes()
    assert production == stated_here and len(production) == 18 and '_client' in production
    with World(positions={X: 100}, require_proposal_approval=True) as world:
        bridge = Bridge(world)
        sdk = bridge.sdk()
        assert type(sdk) is MMR and sorted(vars(sdk)) == list(production)
        assert isinstance(sdk._client, Requests) and sdk._rpc is sdk._client and sdk._timeout == 30
        assert isinstance(sdk._container, Stated)
        built = world.constructor_arguments()
        assert sdk._container.config() == bridge.configuration == {
            'duckdb_path': world.duckdb_path, 'proposal_ttl_hours': 24.0, 'require_proposal_approval': True} == {
            name: built[name] for name in bridge.configuration}
        sdk._container.config()['duckdb_path'] = 'elsewhere'    # a copy: nobody writes into it
        assert sdk._container.config()['duckdb_path'] == world.duckdb_path
        assert sdk._proposal_store().duckdb_path == world.duckdb_path
        assert sdk._proposal_ttl() == dt.timedelta(hours=24) and sdk._approval_required() is True
        assert bridge.sdk() is not sdk                          # a new one each time, as a new process has
        own = bridge.sdk(bridge.database(own=True))
        assert own._container.config()['duckdb_path'] == str(world.data_dir / 'caller.duckdb')


def test_what_a_bridge_reaches_of_the_sdk_is_reviewed_and_so_is_every_clock_it_reads_there():
    """A bridge runs two methods of the SDK. What those reach of ``trader/sdk.py`` (their own
    class's methods and the module's functions, read off the syntax tree) is this list, and
    every clock read in it is on ``SDK_CLOCK_READS`` with whose clock it is: the three reads
    of ``to_market`` are the caller's, which a bridge makes the world's; the one of
    ``approve`` is the calendar. A clock read that joins either path is noticed here."""
    assert RUNS == ('to_market', 'approve')
    reached = reached_of_the_sdk()
    assert reached == (
        'MMR.to_market', 'MMR.approve', 'MMR.cancel', 'MMR._entry_reduces_position', 'MMR._approval_required',
        'MMR._held_quantity', 'MMR._rpc', 'MMR._another_clients_order', 'MMR._opening_quote_for',
        'MMR._proposal_store', 'MMR._proposal_ttl', 'MMR._recorded_request', 'MMR._resolve_contract', 'MMR._cut_of',
        'MMR._to_base', 'MMR._record_request', 'MMR._price_magnifier_of', 'MMR._an_opening_at_no_price',
        'MMR._lost_final_transition',
        'MMR._rates_of_an_opening', 'MMR._fx_rates', 'MMR.execution_snapshot', 'MMR.resolve',
        'MMR._dedupe_venue_duplicates', '_terms_of', 'pair_in_words', 'market_in_words', 'MMR._how_the_first_is_named', 'MMR._listing_text',
        '_cut_of', 'price_magnifier', 'MMR.step_words', 'MMR.opening_rate', 'MMR._refuse_numeric_symbol_that_is_a_conid', '_dashed',
        'figure_in_full')
    # (`_how_the_first_is_named`: which options name the first of several listings, in the refusal of a ticker that is more
    # than one: 2026-12-30. Words, made of the rows that were found. No clock.)
    # (`_an_opening_at_no_price`, `step_words` and `figure_in_full`: an opening for which `propose` noted a price that its
    # exchange does not have is not sent, and is told the nearest ones: 2026-12-28. Asked of the proposal alone. No clock.)
    # (`_rates_of_an_opening` and `opening_rate`: what an approved amount in a currency the account holds none of is
    # turned into shares at, asked of the trader where its own rates do not name the currency: 2026-12-25. No clock.)
    # (`_price_magnifier_of` and `price_magnifier` say in what unit an instrument is quoted, for the size of an
    # approved amount: Cluster L, 2026-12-23. No clock in either.)
    # (`pair_in_words` says of a name that was not found that it is a currency pair, `market_in_words` what IB calls
    # the market that it names: 2026-12-24. Words of a refusal, made of what was typed alone. No clock.)
    # (`_dashed` writes the month of a future in the name of a listing, and `_terms_of` reads the terms of an option
    # or a future off IB's definition of the conId, a block of `_resolve_contract` until 2026-12-23: no clock in either.)
    # (Two joined on the trunk of fast-batch-25, and neither reads a clock: what is held of the instrument, and
    # the server's quote for an opening, which a conversion and an approval by amount ask before they act: D61.)
    # (Three joined on the trunk of fast-batch-17, and none reads a clock: what an approval says of an exit that
    # was cut down around other working orders, BUG-206, a method and the module's function; and how a listing is
    # named where a ticker has several, D100b.)
    source = Path(bridging.sdk_module.__file__).read_text()
    reads, _names, _bare = fakes.clock_reads(source)
    found = {name: counts['time'] + counts['other'] for name, counts in reads.items() if name in reached}
    assert found == {name: count for name, (count, _whose, _why) in SDK_CLOCK_READS.items()} == {
        'MMR.to_market': 3, 'MMR.approve': 1}
    assert {whose for _count, whose, _why in SDK_CLOCK_READS.values()} == {bridging.CALLERS, fakes.CALENDAR}
    assert all(why for _count, _whose, why in SDK_CLOCK_READS.values())
    # The reads of ``to_market`` are of the real module (a function-local import), which is why the caller's
    # clock replaces the module's FUNCTIONS and not a name: a replacement of the name would not reach them.
    assert fakes.unreached_time_reads(source)['MMR.to_market'] == 3
    # The scan sees one that is added: in a method the two reach, and in one they come to reach.
    seeded = source.replace('    def cancel(self, order_id: int) -> SuccessFail:\n',
                            '    def cancel(self, order_id: int) -> SuccessFail:\n        dt.datetime.now()\n', 1)
    assert seeded != source
    reads, _names, _bare = fakes.clock_reads(seeded)
    assert reads['MMR.cancel'] == {'time': 0, 'other': 1} and 'MMR.cancel' in reached_of_the_sdk(seeded)
    further = source.replace('        return self._rpc.rpc(return_type=SuccessFail[Trade]).cancel_order(order_id)',
                             '        self.portfolio_snapshot()\n'
                             '        return self._rpc.rpc(return_type=SuccessFail[Trade]).cancel_order(order_id)', 1)
    assert further != source and 'MMR.portfolio_snapshot' in reached_of_the_sdk(further)
    assert 'MMR.portfolio_snapshot' not in reached and reads_of(further, reached_of_the_sdk(further)) != found
    # Nothing a bridge reaches catches EVERYTHING. A method that has run past its bound is ended from inside by
    # an exception that is no ``Exception``; a handler that caught that too could keep the method going.
    assert bridging.catches_everything() == {} and not issubclass(bridging._Ended, Exception)
    for handler in ('except:', 'except BaseException:', 'except (ValueError, BaseException) as error:'):
        catching = source.replace(
            '        return self._rpc.rpc(return_type=SuccessFail[Trade]).cancel_order(order_id)',
            f'        try:\n            pass\n        {handler}\n            pass\n'
            f'        return self._rpc.rpc(return_type=SuccessFail[Trade]).cancel_order(order_id)', 1)
        assert catching != source and bridging.catches_everything(catching) == {'MMR.cancel': 1}, handler
    # A method that is not on the list is refused by name, and so is a caller that is not the caller.
    with World(positions={X: 100}) as world:
        bridge = Bridge(world)
        for method in ('buy', 'propose', 'close_position', '_rpc', 'no_such_method'):
            with pytest.raises(BridgeError, match=f"not {method!r}"):
                bridge.call(method)
        refused = []
        worker = threading.Thread(
            target=lambda: refused.append(pytest.raises(BridgeError, bridge.call, 'to_market', 7)))
        worker.start()
        worker.join()
        assert 'on the driver thread' in str(refused[0].value)

        async def inside():
            with pytest.raises(BridgeError, match='between runs of the loop'):
                bridge.call('to_market', 7)
        world.call(inside())
        assert bridge.asked == []


def reads_of(source: str, reached: tuple) -> dict:
    reads, _names, _bare = fakes.clock_reads(source)
    return {name: counts['time'] + counts['other'] for name, counts in reads.items() if name in reached}


# The ``trader`` modules a world with a bridge imports beyond a world's own (``runtime.WORLD_MODULES``): the SDK,
# and what the SDK imports when it is imported. None of them is first imported in the middle of a world.
BRIDGE_MODULES = (
    'trader.data.listing_guard', 'trader.data.market_hours_timeline', 'trader.data.position_records',
    'trader.sdk', 'trader.trading.base_currency', 'trader.trading.close_order', 'trader.trading.not_permitted',
)

_A_LIFE = '''
import json, os, sys
import execution_model.bridge as bridge_module
from execution_model.bridge import Bridge
from execution_model.gateway import CANCEL_LATE, X
from execution_model.world import World
from ib_async import Contract

def trader_modules():
    return sorted(name for name in sys.modules if name == 'trader' or name.startswith('trader.'))

before = trader_modules()
answers = []
for required in (True, False):
    with World(positions={X: 100}, events='duckdb', disposition=CANCEL_LATE,
               require_proposal_approval=required) as world:
        bridge = Bridge(world)
        world.request('place_order_simple', Contract(secType='STK', conId=X.conid, symbol=X.symbol, exchange='SMART',
                                                     primaryExchange=X.listing, currency='USD'),
                      'SELL', None, 100, 11.0, client_intent_id='m1')
        answers.append(bridge.to_market(world.gateway.live_orders()[0].order_id).is_success())
        for number, row in enumerate(bridge_module.ROWS):
            proposed = bridge.propose(row, symbol=X.symbol, conid=X.conid, side='BUY', quantity=100.0,
                                      execution={'order_type': 'LIMIT', 'limit_price': 9.0}, intent=f'p{number}')
            answers.append(bridge.approve(proposed).is_success())
        world.restart()
        proposed = bridge.propose('matching', symbol=X.symbol, conid=X.conid, side='SELL', quantity=150.0,
                                  execution={'order_type': 'LIMIT', 'limit_price': 11.0}, intent='p9')
        answers.append(bridge.approve(proposed).is_success())
        took = [str(entry) for entry in world.take_swallowed()]
print(json.dumps({'before': before, 'after': trader_modules(), 'answers': answers, 'swallowed': took,
                  'log_directory': bridge_module.fakes.logging_helper.MMR_LOG_DIR,
                  'pytest': os.environ.get('MMR_PYTEST')}))
'''


def test_a_life_with_the_sdk_imports_nothing_of_trader_in_mid_life_and_reaches_for_nothing_outside(tmp_path):
    """In a process of its own, whose first import is the bridge (so the bridge has to put in
    place what ``trader`` reads when it is imported, as the world does): a conversion and
    the four approvals where a proposal is asked for and where none is, across a restart, on
    production's own event table. Importing the bridge imported every ``trader`` module the
    SDK's two methods need (none is first imported, and none configures its logger, in the
    middle of a world), which is a world's own list and ``BRIDGE_MODULES``; and every World
    closed clean, so nothing reached for the operator's files, the network or a process."""
    environment = dict(os.environ, PYTHONPATH=os.pathsep.join([str(REPOSITORY / 'tests'), str(REPOSITORY)]),
                       PYTHONDONTWRITEBYTECODE='1', HOME=str(tmp_path))
    # (Not the suite's variables: a script of the model's has none of them. See the world's own life.)
    for name in ('MMR_LOG_DIR', 'MMR_PYTEST', 'MMR_CONFIG_DIR', 'MMR_PYTEST_GUARDED_CONFIG_DIR'):
        environment.pop(name, None)
    done = subprocess.run([sys.executable, '-c', _A_LIFE], cwd=REPOSITORY, env=environment, capture_output=True,
                          text=True, timeout=300)
    assert done.returncode == 0, done.stderr[-4000:]
    report = json.loads(done.stdout.strip().splitlines()[-1])
    assert report['log_directory'] == os.path.join(tempfile.gettempdir(), 'mmr-pytest-logs') and report['pytest'] == '1'
    assert report['after'] == report['before'], sorted(set(report['after']) - set(report['before']))
    assert sorted(set(report['before']) - set(WORLD_MODULES)) == sorted(BRIDGE_MODULES)
    assert set(WORLD_MODULES) <= set(report['before'])
    # Where a proposal is asked for: the conversion of the exit, the matching row and no other, and after the
    # restart the close that crosses. Where none is: everything.
    assert report['answers'] == [True, True, False, False, False, True] + [True] * 6
    assert report['swallowed'] == []


# ---------------------------------------------------------------------------
# THE SAME SCRIPT IS THE SAME RUN
# ---------------------------------------------------------------------------

# What the life below comes to: the digest of everything its judge saw, and the world's time when it
# ended. Recorded 2026-12-12 on the unmodified code; the same in every process and under every
# PYTHONHASHSEED (taken in two processes under two of them). Re-recording is a reviewed act.
# (Taken again the same day, when its conversion came to be judged under the intent id its replacement is made
# under: two lines of the transcript are another, the conversion's action, which states the id, and what its
# caller was told, which now says SUBMITTED of it where it said nothing. The world's time is as it was.)
# (Taken again on 2026-12-15 on the trunk as of fast-batch-17: the exit that rests before the conversion is
# placed a tenth of a second earlier and under a lower number, because a reduction waits for no quote since D41,
# BUG-66. With every instant taken out and every order number replaced by the rank of its first appearance the
# judge's transcript is the one of the tree before, line for line; what the SDK asked and slept is what it was.)
LIFE = ('14507f22f8376b3890a92dbc11d26974026a603ab8eff9ab18e70bc9ef871832', 61.60000000000582)


def test_a_run_through_the_sdk_is_the_same_run_every_time():
    """A conversion against a broker that takes its time (the SDK waits, on the world's clock),
    an approval and a restart: twice in one process, to the last frame and the last virtual
    instant, and both are the run on record (``LIFE``), which other processes made. What would
    make it differ is what a bridge takes out: a real sleep, a real deadline, an id drawn at
    random, the flush of a thread counted as the caller's time."""
    def lived() -> tuple:
        with World(positions={X: 100}, disposition=CANCEL_LATE, require_proposal_approval=True) as world:
            judge = Judge(world)
            bridge = Bridge(world)
            env = judge.env(approval_required=True)
            _placed, resting = resting_exit(world, judge)
            convert(judge, bridge, resting)
            written: list = []
            judge.act(S.Action('expressive', X.conid, 'BUY', 100.0, 'LMT', limit=9.0, proposal='matching'),
                      approving(bridge, 'matching', written), env=env)
            judge.restart()
            judge.act(S.Action('expressive', X.conid, 'BUY', 100.0, 'LMT', limit=9.0, proposal='mismatching'),
                      approving(bridge, 'mismatching', written), env=env)
            judge.wait(61.0)
            assert judge.verdicts == [], judge.explain()
            return judge.digest(), world.loop.elapsed(), tuple(bridge.asked), tuple(bridge.clock.slept)
    once, twice = lived(), lived()
    assert once == twice and once[3] == (0.2, 0.2)
    assert once[:2] == LIFE
    assert once[2] == ('get_trades', 'get_positions', 'cancel_order', 'get_trades', 'get_trades', 'get_trades',
                       'place_expressive_order') + ('resolve_symbol', 'resolve_contract', 'place_expressive_order') * 2


def recorded() -> dict:
    held = json.loads(Path(explorer.__file__).with_name('expected_counts.json').read_text())['scenarios']
    return {name: Record.from_json(each) for name, each in held.items()}


# The two scenarios of the conversions that the default suite explores: against a prompt broker, where the SDK
# never has to wait, and against one that confirms a cancel 0.3 s late, where it waits on the world's clock.
CONVERSIONS = ('conversions/nominal/long-100/prompt/d2', 'conversions/nominal/long-100/cancel-late/d2')


def test_the_conversions_explored_in_two_more_processes_under_two_hash_seeds_are_their_record():
    """The tier-1 scenarios of the conversions (every sequence of two symbols in which the SDK
    converts a resting limit order, against a prompt broker and against one that is late with
    a cancel), explored in two child interpreters under two values of ``PYTHONHASHSEED``:
    both are the records this tree holds them to. (Every scenario's own test holds it to its
    record in this process; one scenario of each kind crosses processes where the
    exploration's own tests are, and these are the ones that go through the SDK. The second
    is the one in which the SDK SLEEPS: what a bridge takes out of a run, a real sleep and a
    real deadline, would show there as two digests.)"""
    held = recorded()
    expected = {name: held[name] for name in CONVERSIONS}
    environment = {**os.environ, 'PYTHONPATH': os.pathsep.join([str(REPOSITORY / 'tests'), str(REPOSITORY)])}
    children = [subprocess.Popen([sys.executable, '-m', 'execution_model.explore', *CONVERSIONS], cwd=REPOSITORY,
                                 env={**environment, 'PYTHONHASHSEED': seed}, stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, text=True) for seed in ('7', '20261212')]
    found = []
    for child in children:
        out, err = child.communicate(timeout=600)
        assert child.returncode == 0, err[-2000:]
        found.append({name: Record.from_json(each) for name, each in json.loads(out).items()})
    assert found[0] == found[1] == expected
    # (Two conversions at this depth in each: of the exit that rests at its limit, and of the entry with its
    # stop. Against the broker that is late with a cancel, the second is the sequence that names the design's
    # two D10 seeds, and on the unmodified code nothing stands in either scenario.)
    assert all(dict(record.performed)['to-market'] == 2 and record.stand == () for record in expected.values())
    assert [catalogue.SCENARIOS[name].tier for name in CONVERSIONS] == [1, 1]
    assert [catalogue.SCENARIOS[name].disposition for name in CONVERSIONS] == [PROMPT, CANCEL_LATE]


# ---------------------------------------------------------------------------
# THE CALLER-SIDE SYMBOLS OF THE CATALOGUE
# ---------------------------------------------------------------------------

SDK_SYMBOLS = ['sdk.approve.buy-100-lmt', 'sdk.approve.buy-100-lmt.mismatching', 'sdk.approve.buy-100-lmt.expired',
               'sdk.approve.buy-100-lmt.missing', 'sdk.approve.sell-150-lmt', 'sdk.approve.sell-150-lmt.mismatching',
               'to-market']


def test_the_symbols_that_go_through_the_sdk_are_declared_like_every_other():
    assert [name for name, symbol in SYMBOLS.items() if symbol.cls in ('proposal', 'to-market')] == SDK_SYMBOLS
    assert list(SYMBOLS)[-len(SDK_SYMBOLS):] == SDK_SYMBOLS      # after every symbol there was: no order moved
    approvals = [SYMBOLS[name] for name in SDK_SYMBOLS[:-1]]
    assert all((symbol.cls, symbol.tier, symbol.where, symbol.quiet, symbol.party) == (
        'proposal', 2, ('approval_required',), '', 'caller') and symbol.what for symbol in approvals)
    conversion = SYMBOLS['to-market']
    assert (conversion.cls, conversion.tier, conversion.where, conversion.quiet) == ('to-market', 2, (), '')
    assert list(catalogue.CLASSES)[-2:] == ['proposal', 'to-market']
    assert catalogue.EVERY_CLASS[-2:] == ('sdk.approve.buy-100-lmt', 'to-market')
    # Tier 1 runs the approvals in the one world they are about; tier 2 runs every one of them everywhere.
    worlds = {name for name, environment in ENVIRONMENTS.items() if environment.tier == 1
              and any(symbol.cls == 'proposal' for symbol in catalogue.symbols(1, environment=environment))}
    assert worlds == {'approval-required'}
    assert not [symbol for symbol in catalogue.symbols(1) if symbol.name in SDK_SYMBOLS]
    # What the specification is told of each: the row, and the entry it is an approval of.
    with Scene(ENVIRONMENTS['approval-required'], STARTS['flat']) as scene:
        asks = {name: SYMBOLS[name].run.__closure__ is not None and named(name).applies(scene) for name in SDK_SYMBOLS}
        assert asks == {**{name: True for name in SDK_SYMBOLS[:-1]}, 'to-market': False}
        assert scene._bridge is None and scene.judge.steps == [scene.made]     # asking made no bridge, and ran nothing


def test_the_approvals_of_the_catalogue_where_an_approved_proposal_is_asked_for():
    """The six, each as the first and only action from flat, where ``require_proposal_approval``
    is on: the matching rows open, the others do not, and nothing is said. (The single-step
    product runs them from every start; this says what each one is.)"""
    told, sent = {}, {}
    for name in SDK_SYMBOLS[:-1]:
        with Scene(ENVIRONMENTS['approval-required'], STARTS['flat']) as scene:
            step = scene.run(SYMBOLS[name])
            scene.judge.wait(1.0)
            assert scene.judge.verdicts == [], scene.judge.explain()
            assert step.action.kind == 'expressive' and step.action.intent == 'm1'
            told[name] = step.action.proposal
            sent[name] = [(wire.side, wire.quantity, wire.order_type) for wire in orders_of(step)]
    assert told == {'sdk.approve.buy-100-lmt': 'matching', 'sdk.approve.buy-100-lmt.mismatching': 'mismatching',
                    'sdk.approve.buy-100-lmt.expired': 'expired', 'sdk.approve.buy-100-lmt.missing': 'none',
                    'sdk.approve.sell-150-lmt': 'matching', 'sdk.approve.sell-150-lmt.mismatching': 'mismatching'}
    assert sent == {'sdk.approve.buy-100-lmt': [('BUY', '100.0', 'LMT')], 'sdk.approve.buy-100-lmt.mismatching': [],
                    'sdk.approve.buy-100-lmt.expired': [], 'sdk.approve.buy-100-lmt.missing': [],
                    'sdk.approve.sell-150-lmt': [('SELL', '150.0', 'LMT')], 'sdk.approve.sell-150-lmt.mismatching': []}


def test_an_approval_asked_again_is_the_approval_of_the_same_row_again():
    """``retry`` after an approval through the SDK: the same request under its intent id, which is
    ``mmr approve`` of the SAME proposal a second time. No second row is written; the SDK finds
    its row closed and refuses, and nothing more reaches the broker."""
    with Scene(ENVIRONMENTS['approval-required'], STARTS['flat']) as scene:
        first = scene.run(SYMBOLS['sdk.approve.buy-100-lmt'])
        asked = len(scene.bridge.asked)
        again = scene.run(SYMBOLS['retry'])
        rows = scene.bridge.proposals().query()
        assert scene.judge.verdicts == [], scene.judge.explain()
    assert again.action == first.action and again.action.intent == 'm1'
    assert orders_of(again) == [] and not again.report.ok and len(orders_of(first)) == 1
    assert [(row.id, row.status) for row in rows] == [(1, 'EXECUTED')]
    assert len(scene.bridge.asked) == asked                     # the SDK refused it by itself: the row is closed


def test_a_conversion_of_the_catalogue_is_of_the_oldest_resting_limit_order():
    """``to-market`` applies where a limit order rests, and converts the oldest: not a market
    order, not a stop, not an order attached to an entry, not one that has ended. An exit,
    an entry, and an entry with its stop, which the replacement keeps."""
    conversion = SYMBOLS['to-market']
    with Scene(ENVIRONMENTS['nominal'], STARTS['long-100']) as scene:
        gateway = scene.world.gateway
        assert not conversion.applies(scene) and conversion.run(scene) is None
        scene.run(SYMBOLS['simple.sell-40-mkt'])
        scene.run(SYMBOLS['protect.stp.strategy'])
        assert not conversion.applies(scene)                    # a market order and a stop: nothing rests at a limit
        scene.run(SYMBOLS['approve.buy-100-lmt.stop'])          # an entry at a limit, and its stop attached to it
        scene.run(SYMBOLS['approve.buy-40-lmt.y'])
        entry, stop = [order for order in gateway.live_orders() if order.conid == X.conid][-2:]
        assert (entry.order_type, stop.order_type, stop.parent) == ('LMT', 'STP', entry)
        assert catalogue._resting(scene) is entry and conversion.applies(scene)
        assert scene._bridge is None and scene.next_intent() == made_up_intent(1)      # asking makes no bridge
        step = scene.run(conversion)
        assert (step.name, step.action.kind, step.action.order_id) == (
            'to-market', 'replace', scene.judge.name_of(entry))
        assert (step.action.side, step.action.qty, step.action.legs) == ('BUY', 100.0, ('STP',))
        assert [(wire.side, wire.order_type, wire.quantity) for wire in orders_of(step)] == [
            ('BUY', 'MKT', '100.0'), ('SELL', 'STP', '100.0')]
        assert entry.done and stop.done and step.report.ok
        # It is judged under the id production made up for the replacement: the id both orders carry, and the
        # row the caller was told against.
        assert step.action.intent == made_up_intent(1) and step.report.status == 'SUBMITTED'
        assert {S.stamp(wire.order_ref) for wire in orders_of(step)} == {('proposal', made_up_intent(1))}
        assert scene.world.trader.server_order_journal().get(made_up_intent(1))['status'] == 'SUBMITTED'
        # The next oldest is the one on the other instrument; and then there is none.
        (resting,) = [order for order in gateway.live_orders() if order.order_type == 'LMT']
        assert catalogue._resting(scene) is resting and resting.conid == Y.conid
        assert scene.next_intent() == made_up_intent(2)
        second = scene.run(conversion)
        assert (second.action.conid, second.action.qty) == (Y.conid, 40.0) and second.report.ok
        assert second.action.intent == made_up_intent(2) and second.report.status == 'SUBMITTED'
        assert not conversion.applies(scene) and conversion.run(scene) is None
        # The catalogue's `retry` does not ask a conversion again: the id it was judged under is the service's,
        # made up anew for every replacement, so there is no "same request under the same intent id" to ask. The
        # request the catalogue asks again is still the last one a caller STATED an id for. (That is a limit of
        # the model's vocabulary and no fact about callers. A caller CAN ask the conversion again, and production
        # then refuses it: the order has ended (decision 39; the closed finding FN-AJ, above). No symbol asks it,
        # and with both limit orders converted and ended here, `to-market` itself no longer applies.)
        assert scene.last.action.intent == made_up_intent(2) and not named('retry').applies(scene)
        assert scene.last_with_intent.action.intent == 'm4' and named('retry.last-intent').applies(scene)
        assert [verdict for step in scene.judge.steps for verdict in step.unattributed
                if step.name == 'to-market'] == []
