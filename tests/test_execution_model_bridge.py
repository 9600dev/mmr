"""The SDK bridge of the execution model (``tests/execution_model/bridge.py``): production's own
``trader.sdk.MMR``, run as its caller runs it, on a world; and the caller-side symbols of the
catalogue that go through it (``mmr to-market``, ``mmr approve``).

What these tests hold it to:

* A CONVERSION TO MARKET is production's ``MMR.to_market``, against a broker that confirms
  the cancel at once, one that takes 0.3 s, and one that holds it back: replaced, replaced,
  and NOT replaced with the original still working. The specification is the judge of each
  and says nothing. The SDK waits on the world's clock: its sleeps are virtual seconds, the
  world's time moves by exactly those, and no sleep of the SDK's is a real one. What a call
  costs in real time is measured, and said where it is asserted: the two that replace are
  inside a tenth of a second; the one that waits its five seconds out is NOT (a fifth of a
  second at best, and more on a busy machine): it is thirty round trips through
  production's codec, twenty-seven of them for the trades, which is what it costs and is
  not sleep.
* WHAT THE SDK'S WAIT IS FOR, and what the specification sees of a conversion without it
  (the program ``to_market`` was before 2026-12-08, written out through the service's own
  two requests). Under the owner of the order it replaces, the service's own wait covers it
  and the order is replaced: the control. Under an owner of its own the replacement is
  deferred behind the order it replaces, and the limit is gone a third of a second after
  the call returned: the incident. No rule of the specification names it (see below).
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
* what a bridge puts in place is what it declares (``BRIDGED``), and all of it comes out; the
  SDK object has every attribute production gives one; what a bridge reaches of the SDK,
  and every clock read in that, is on a reviewed list held to the source; a whole life of
  it imports nothing of ``trader`` in the middle of a world and reaches for nothing outside.
* the same script is the same run every time: the one id production draws at random is
  counted, and a scenario of conversions explored in two more processes under two other hash
  seeds is its record.
* the caller-side symbols of the catalogue are what they say.

FINDINGS made here (on the report of this component; none is a change to production):

  FN-AG  The SDK refuses to approve a PENDING proposal past its time to live in EVERY world.
         The specification's policy table refuses an expired proposal only where an approved
         one is asked for; where none is, it holds the open to be authorised, and owed (I12).
         DECISION NEEDED (most likely the table lacks a row). A strict xfail here.
  FN-AH  ``approve`` takes the quantity and the instrument of its order from the proposal's
         METADATA (``submission_quantity``, ``con_id``) in preference to the fields that were
         reviewed, and ``proposal_detail`` labels the whole of the metadata untrusted. Where
         an approved proposal is asked for the service compares and refuses; where none is
         (the template's default) nothing does. The specification is silent: an ``Action``
         states what was asked of the service, and has no word for what a row was reviewed
         for. Read in the code and demonstrated; a green test here says what happens.

And one GAP, which is not about production (it waits, and stamps the owner):

  D10a   The design's "to-market as it happened" is named by no rule. I9 reads what a
         conversion owes when the call returns, and "nothing while the order can still
         trade": a conversion that does not wait returns while the cancel is on its way, the
         order ends afterwards, and no rule is about an order that ends then. Seeded into a
         copy of the tree, the defect turns four tests of this file red by their own
         assertions and draws no verdict. A green test here says what happens and a strict
         xfail holds the gap; the specification is the human-owned one, and is not this
         component's to change.

The further shapes of pinned findings that the conversions showed (FN-A, FN-AD, FN-C, FN-J)
and the predicate of the design's FN-G are in ``explored.py``, and are held where every
entry of that register is: ``tests/test_execution_model.py``.
"""
from __future__ import annotations

import asyncio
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
from execution_model import runtime as fakes
from execution_model.bridge import (
    BRIDGED, ROWS, RUNS, SDK_CLOCK_READS, Bridge, BridgeError, CountedIds, Proposed, Requests, SdkClock, Stated,
    reached_of_the_sdk,
)
from execution_model.catalogue import ENVIRONMENTS, STARTS, SYMBOLS, Scene, named
from execution_model.explore import Record
from execution_model.gateway import CANCEL_HELD, CANCEL_LATE, PROMPT, X, Y
from execution_model.judge import Judge
from execution_model.observe import S
from execution_model.runtime import SENTRY, WORLD_MODULES, Runtime
from execution_model.vloop import CallerClock, CallHung
from execution_model.world import ACCOUNT, World
from trader.data.data_access import PortfolioSummary
from trader.data.proposal_expiry import is_expired
from trader.data.proposal_store import ProposalStore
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


def convert(judge, bridge, order, took=None):
    """``mmr to-market`` of an order the broker holds, judged. ``took``: a list that is handed the
    REAL seconds the SDK's method took."""
    def perform(_action):
        began = time.perf_counter()
        try:
            return bridge.to_market(order.order_id)
        finally:
            if took is not None:
                took.append(time.perf_counter() - began)
    return judge.act(S.Action('replace', order_id=judge.name_of(order)), perform, name='to-market')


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
    what it cost in real time is the machine's, and the machine is shared.)"""
    best = None
    for _attempt in range(ATTEMPTS):
        seen = converted(disposition)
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


def test_no_sleep_of_the_sdks_is_a_real_one():
    """Every ``time.sleep`` of the whole process is counted while a conversion waits out a held
    cancel. The SDK asked for twenty-six sleeps of 0.2 s, and not one reached the real
    function: what did, on the driver thread, is the world's own flush of the lifecycle
    tracker (it polls real threads: a fifth of a millisecond a look, and production's five
    milliseconds), which is real by design."""
    slept: list = []

    def counted(seconds):
        slept.append((threading.current_thread() is threading.main_thread(), seconds))
        REAL['sleep'](seconds)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(time, 'sleep', counted)
        with World(positions={X: 100}, disposition=CANCEL_HELD) as world:
            bridge = Bridge(world)
            world.request('place_order_simple', contract(), 'SELL', None, 100.0, 11.0, market_order=False,
                          client_intent_id='m1')
            (resting,) = world.gateway.live_orders()
            before = len(slept)
            reply = bridge.to_market(resting.order_id)
            during = slept[before:]
        assert time.sleep is counted                            # ... and the function is put back as it was found
    assert not reply.is_success() and bridge.clock.slept == [0.2] * 26
    on_the_driver = [seconds for driver, seconds in during if driver]
    assert all(seconds <= 0.005 for seconds in on_the_driver), sorted(set(on_the_driver))
    assert 0.2 not in [seconds for _driver, seconds in during]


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


# -- a conversion that does not wait: what the SDK's wait is for, and what the specification sees of it --

# D10a of the design ("to-market as it happened": 2026-12-08, before the SDK waited for the cancel and while the
# replacement went out under an owner of its own). Seeded into a copy of this tree (the wait taken out of
# `MMR.to_market`, the replacement stamped `to_market`), the tests above are red by their own assertions, and
# the judge says NOTHING. What follows is that program written out, through the service's own two requests,
# on the unmodified code: it shows why, and holds the gap.
SPEC_GAP_D10A = ('D10a, as it happened, is named by no rule. Where the broker confirms a cancel a third of a second '
                 'late, a conversion that does not wait is answered with a failure (its replacement is deferred behind '
                 'the order it replaces), and then the limit is gone with nothing in its place. I9 reads what a '
                 'conversion owes WHEN THE CALL RETURNS (tests/invariants/execution_spec.py:836-839: "nothing while '
                 'it can still trade"); the order ends afterwards, and no rule is about an order that ends then. The '
                 'specification is the human-owned one: this is reported, and pinned here until it is decided.')


def conversion_without_a_wait(owner: str) -> dict:
    """What ``to_market`` was before it waited: the cancel of the resting limit, and at once the
    request for what is left of it at the market, under ``owner``. Two requests of the service's,
    as a caller's program makes them, judged as the conversion it is; against a broker that
    confirms a cancel 0.3 s late. (Production's SDK does not do this any more.)"""
    with World(positions={X: 100}, disposition=CANCEL_LATE) as world:
        judge = Judge(world)
        _placed, resting = resting_exit(world, judge)

        def perform(_action):
            world.request('cancel_order', resting.order_id)
            return world.request('place_expressive_order', contract(), 'SELL', 100.0,
                                 ExecutionSpec(order_type='MARKET').to_dict(), algo_name=owner)
        step = judge.act(S.Action('replace', order_id=judge.name_of(resting)), perform, name='to-market, no wait')
        ended = step.after.order(judge.name_of(resting)).done
        later = judge.wait(1.0)
        return dict(step=step, later=later, judge=judge, ended=ended,
                    live=[(order.order_type, float(order.quantity)) for order in world.gateway.live_orders()])


def test_a_conversion_that_does_not_wait_is_covered_by_the_services_own_wait_under_the_orders_owner():
    """The control (D10b of the design: only the SDK's wait removed). Under the owner of the
    order it replaces, the replacement meets its own order with a cancel on the way; the
    service waits for that cancel itself, and places it when the limit has ended. Replaced,
    and nothing is said: the SDK's wait is not what stands between this and a lost order."""
    seen = conversion_without_a_wait('global')
    step = seen['step']
    assert seen['judge'].verdicts == [], seen['judge'].explain()
    assert step.report.ok and seen['ended']                     # the limit had ended when the call returned
    assert [(wire.side, wire.quantity, wire.order_type) for wire in orders_of(step)] == [('SELL', '100.0', 'MKT')]
    assert seen['live'] == [('MKT', 100.0)]


def test_the_conversion_as_it_happened_loses_the_order_after_it_has_returned():
    """Under an owner of its own the replacement is deferred behind the very order it replaces
    (another owner's working exit, with a cancel on the way): the caller is told it failed and
    that nothing was sent, the limit is still working when the call returns, and a third of a
    second later it is gone with nothing in its place. The incident of 2026-12-08, to the
    letter; and, on record here, what the specification says of it: nothing, in either step."""
    seen = conversion_without_a_wait('to_market')
    step, later = seen['step'], seen['later']
    assert orders_of(step) == [] and not step.report.ok and step.report.not_submitted
    original = step.after.order(step.action.order_id)
    assert not seen['ended'] and original.cancel_requested and not original.done
    assert later.after.order(step.action.order_id).done and seen['live'] == []
    assert later.after.position(X.conid) == 100.0               # all of it still held, and no exit working
    assert step.verdicts == () and later.verdicts == ()         # (SPEC_GAP_D10A)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=SPEC_GAP_D10A)
def test_gap_d10a_the_specification_names_the_order_a_conversion_lost_after_it_returned():
    """What closing the gap looks like: the lost order is named (I9). Then this passes, a strict
    xfail that passes fails the suite, and the test above is changed with it."""
    seen = conversion_without_a_wait('to_market')
    assert ('I9', 'lost') in [(verdict.rule, verdict.clause) for verdict in seen['judge'].verdicts]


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
    """The three rows that do not authorise the order: reviewed for less than is sent, expired,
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
        assert (services.quantity, services.metadata['submission_quantity']) == (40.0, 100.0)
    elif row == 'expired':
        assert seen['proposed'].resume and is_expired(services.created_at, dt.datetime.now(), dt.timedelta(hours=24))
    else:
        assert services is None and seen['proposed'].database.endswith(Bridge.CALLERS_DATABASE)


@pytest.mark.parametrize('row', ROWS)
def test_where_no_approved_proposal_is_asked_for_the_same_approval_is_placed_whatever_the_row(row):
    """The control: it is the ROW that refuses, and only where one is asked for. Where
    ``require_proposal_approval`` is off the same four approvals are placed in full.

    (FN-AH, for the row that was reviewed for less: nobody compares what was reviewed with
    what is sent, and 100 go out for a row that says 40. The specification has no word for
    it, and says nothing.)"""
    seen = approved(row, required=False)
    step = seen['step']
    assert seen['judge'].verdicts == [], seen['judge'].explain()
    assert [(wire.side, wire.quantity) for wire in orders_of(step)] == [('BUY', '100.0')] and step.report.ok
    assert seen['env'].nominal and not S.refusals(seen['env'], step.action, 100.0)
    if row == 'mismatching':
        assert seen['callers'].quantity == 40.0 and seen['callers'].status == 'EXECUTED'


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
    Under the row that matches both go out. Under one reviewed for less the close goes out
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
        rows = {row: (callers if row == 'missing' else services).get(written[row].id) for row in ROWS}
        ttl = dt.timedelta(hours=bridge.configuration['proposal_ttl_hours'])
        assert world.trader.proposal_ttl == ttl == dt.timedelta(hours=24)
        assert ROWS == ('matching', 'mismatching', 'expired', 'missing') == tuple(catalogue.PROPOSAL)
        # Each is in the database it says, and only 'missing' is not in the service's.
        assert {row: each.database for row, each in written.items()} == {
            'matching': world.duckdb_path, 'mismatching': world.duckdb_path, 'expired': world.duckdb_path,
            'missing': str(world.data_dir / Bridge.CALLERS_DATABASE)}
        assert bridge.database() == world.duckdb_path != bridge.database(own=True)
        # The caller's own database counts for itself, from where it had got to: a number the service has not.
        first = Bridge.APART + 1
        assert [each.id for each in written.values()] == [1, 2, 3, first]
        assert services.get(1).status == 'PENDING' and callers.get(first).status == 'PENDING'
        assert services.get(first) is None and callers.get(1) is None
        assert {row: each.resume for row, each in written.items()} == {
            'matching': False, 'mismatching': False, 'expired': True, 'missing': False}
        # What the service compares an order with: all four say this order, but for the one reviewed for less.
        for row, each in rows.items():
            assert (each.symbol, each.action, each.sec_type, each.source) == ('SIMX', 'BUY', 'STK', 'manual')
            assert each.execution.to_dict() == ExecutionSpec(order_type='LIMIT', limit_price=9.0).to_dict()
            assert each.metadata['con_id'] == X.conid and each.metadata['client_intent_id'] == 'm7'
        assert {row: (each.quantity, each.metadata.get('submission_quantity')) for row, each in rows.items()} == {
            'matching': (100.0, None), 'mismatching': (40.0, 100.0), 'expired': (100.0, None),
            'missing': (100.0, None)}
        assert {row: each.status for row, each in rows.items()} == {
            'matching': 'PENDING', 'mismatching': 'PENDING', 'expired': 'APPROVED', 'missing': 'PENDING'}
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
         'the service anything (trader/sdk.py:2582-2592), and the specification\'s policy table refuses an expired '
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
        assert len(bridge._unanswered) == 1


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
    assert bridge._unanswered == [] and step.raised == 'ConnectionError: Not connected'
    assert bridge.asked == ['get_trades', 'get_positions', 'cancel_order']
    assert [stated(verdict, step) for verdict in step.verdicts] == [
        'I11/unanswered SIMX cover=100 owed=100 position=100 reducing=100 | failed no-row']
    (verdict,) = step.verdicts
    assert [finding.id for finding in explored.PINNED
            if finding.answers_for(verdict, step, record[:step.number])] == ['FN-AD']
    assert resting.live and step.received == ()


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
        'MMR._rpc', 'MMR._proposal_store', 'MMR._proposal_ttl', 'MMR._resolve_contract', 'MMR._to_base',
        'MMR._fx_rates', 'MMR.resolve', 'MMR._dedupe_venue_duplicates', 'MMR._refuse_numeric_symbol_that_is_a_conid')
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
    'trader.data.listing_guard', 'trader.messaging.data_service_api', 'trader.sdk',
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
    for name in ('MMR_LOG_DIR', 'MMR_PYTEST'):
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
LIFE = ('889f8813448759fcbadb325cd758afea43ad861eb4b1b8756c647c27a1e0b420', 61.70000000001164)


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


CONVERSIONS = 'conversions/nominal/long-100/prompt/d2'


def test_the_conversions_explored_in_two_more_processes_under_two_hash_seeds_are_their_record():
    """The tier-1 scenario of the conversions (every sequence of two symbols in which the SDK
    converts a resting limit order), explored in two child interpreters under two values of
    ``PYTHONHASHSEED``: both are the record this tree holds it to. (Every scenario's own test
    holds it to its record in this process; one scenario of each kind crosses processes
    where the exploration's own tests are, and this is the one that goes through the SDK.)"""
    expected = recorded()[CONVERSIONS]
    environment = {**os.environ, 'PYTHONPATH': os.pathsep.join([str(REPOSITORY / 'tests'), str(REPOSITORY)])}
    children = [subprocess.Popen([sys.executable, '-m', 'execution_model.explore', CONVERSIONS], cwd=REPOSITORY,
                                 env={**environment, 'PYTHONHASHSEED': seed}, stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, text=True) for seed in ('7', '20261212')]
    found = []
    for child in children:
        out, err = child.communicate(timeout=600)
        assert child.returncode == 0, err[-2000:]
        found.append(Record.from_json(json.loads(out)[CONVERSIONS]))
    assert found[0] == found[1] == expected
    # (Two conversions at this depth: of the exit that rests at its limit, and of the entry with its stop.)
    assert dict(expected.performed)['to-market'] == 2 and expected.stand == ()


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
        step = scene.run(conversion)
        assert (step.name, step.action.kind, step.action.order_id) == (
            'to-market', 'replace', scene.judge.name_of(entry))
        assert (step.action.side, step.action.qty, step.action.legs) == ('BUY', 100.0, ('STP',))
        assert [(wire.side, wire.order_type, wire.quantity) for wire in orders_of(step)] == [
            ('BUY', 'MKT', '100.0'), ('SELL', 'STP', '100.0')]
        assert entry.done and stop.done and step.report.ok
        # The next oldest is the one on the other instrument; and then there is none.
        (resting,) = [order for order in gateway.live_orders() if order.order_type == 'LMT']
        assert catalogue._resting(scene) is resting and resting.conid == Y.conid
        second = scene.run(conversion)
        assert (second.action.conid, second.action.qty) == (Y.conid, 40.0) and second.report.ok
        assert not conversion.applies(scene) and conversion.run(scene) is None
        assert not named('retry').applies(scene)                # a conversion has no intent to be asked again under
        assert scene.last_with_intent.action.intent == 'm4' and named('retry.last-intent').applies(scene)
        assert [verdict for step in scene.judge.steps for verdict in step.unattributed
                if step.name == 'to-market'] == []
