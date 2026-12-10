"""Pinned scenarios of the executor's holding lifecycle: what a holding survives.

Each scenario drives a REAL AutoExecutor (temporary DuckDB + SQLite journal,
its own queue and worker dispatch) against the model broker of
tests/executor_model_broker.py - two instruments, an order book whose fills,
cancels and lost replies are separate events, and one clock for both sides, so
nothing here depends on the wall clock.

They are the reproductions of the 2026-12 verification review turned into
tests. Until now each of these was a wrong implementation that passed every
test that executed it:

* a holding given up on the CLOSE path while the broker still has it, because
  the position report trails the fill (the fix of the 2026-12-09 incident was
  tested on the reconcile path only);
* a broker reply that does not SAY its position list is complete, believed;
* an externally closed holding retired without its stop being cancelled;
* fills of a working entry never applied once an older cancelled intent of the
  same instrument has settled;
* a second close sent beside one that is in flight but has no order id yet;
* an exit that proceeds past (or waits for) an entry with no broker evidence.

One family is exhaustive rather than an example: the service is killed at EVERY
call a close makes to the trader, before and after the call takes effect, and
restarted - never two closes, never the manual shares, and exactly one point
at which the exit is left to an operator (pinned as today's behaviour).

A second review (2026-12-11) wrote thirty more wrong implementations. Ten of the
executor's still passed every test of this package - four of them every
pre-existing test that reaches the executor as well - and two more were caught
only by what a lifecycle machine happened to explore. What they had in common
is what the first set of scenarios never put side by side:

* a close that is IN FLIGHT and has no order id in a status other than WORKING
  (the trader cannot state its fills: UNKNOWN; it died mid-submission:
  SUBMITTING) - each of the three statuses now blocks a second close by itself;
* an unresolved close BESIDE another holding - the same strategy's other
  instrument, the other strategy's shares of the same one. It holds back
  nothing of that other holding: not its exit, not the rest of a part-filled
  exit, not its stop;
* a deferred exit and an order of the other strategy that its deferral did NOT
  name;
* and six rules that only a pre-existing test or a lifecycle machine's sample
  caught: the age of the NEWEST opening fill, an exit sized after its stop has
  traded, an exit request that outlives the holding while an entry it covers
  is still working, a reply that does not carry the trader's retry proof, a
  recovered reduction the trader cannot answer for, a BUY beside an unresolved
  exit.

Closing that review turned up one more of the same kind, which no test that
reaches the executor caught: the retry proof as the EMERGENCY path reads it.
Its scenario is here, with what becomes of an exit whose one emergency request
never arrived.

Three tests pin TODAY'S behaviour where the intended outcome is the owner's to
state; their names begin ``test_today_`` and their docstrings say what is
undecided: an exit that waits for an entry which left no broker evidence, a
close whose approval never reached the trader (no stop, no exit, until an
operator resolves it), and an exit whose emergency request never reached the
trader (left to the next signal; the instrument reserved until a restart).

Two defects are pinned as strict xfails (tests/invariants/README.md, policy 2):
BUG-16 (an external retirement cancels only the tracked stop: three routes to an
order left working with no holding behind it, and two consequences - the next
entry adopts it, another strategy's entry is sold by it; one route and one
consequence were found by the lifecycle machine) and BUG-54 (a disaster stop
that cannot be priced is silently absent). A third strict xfail has no number
yet: the lifecycle machine found, on unmodified code, an exit that was deferred
while its own position report trailed and is then held for as long as another
strategy keeps its stop on the instrument.

Each strict xfail expects an AssertionError, and only from the statements in
its body that state the correct behaviour. Everything that leads up to them is
set-up, and a set-up that stops arriving at the defect is an error, not an
expected failure (see ``PremiseNotMet``).
"""
import collections
import contextlib
import logging
from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, Phase, given, settings, strategies as st

from executor_model_broker import ALPHA, BRAVO, ExecutorHarness, ProcessDies
from trader.strategy import auto_executor as auto_executor_module

OWNER = 'orb_alpha'
OTHER = 'vwap_bravo'


@pytest.fixture
def harness():
    with ExecutorHarness() as built:
        yield built


def _statuses(harness, strategy=OWNER, conid=ALPHA.conid):
    return [row[2] for row in harness.rows() if (row[0], row[1]) == (strategy, conid)]


def _own_sells(harness, strategy=OWNER, conid=ALPHA.conid):
    """Every SELL carrying the strategy's reference that can still execute."""
    return harness.broker.working(owner=strategy, conid=conid, action='SELL')


def _open_owned(harness, quantity=140, strategy=OWNER, instrument=ALPHA, **fields):
    harness.buy(strategy, instrument.conid, quantity, **fields)
    held = harness.holding(strategy, instrument.conid)
    assert held is not None and held['quantity'] == quantity
    return held


class PremiseNotMet(Exception):
    """The set-up of a pinned defect no longer arrives where its test needs it to be.

    Deliberately NOT an AssertionError. pytest reports an AssertionError raised while a
    strict xfail is being SET UP as "XFAIL at setup": a fixture that stopped reaching the
    defect would keep its marker green for the wrong reason, and the marker would never
    expire. Every strict xfail in this file therefore expects ``raises=AssertionError`` -
    the statement in its body - and everything before that statement runs under
    ``_premises``, which re-raises an AssertionError (a plain assert, or a contract deep
    inside the executor) as this. Then: defect present = XFAIL; defect fixed =
    XPASS(strict), a failure; set-up broken = an ERROR, never an expected failure.
    """


@contextlib.contextmanager
def _premises(of):
    """``with _premises(...):`` around set-up, or a decorator under ``@pytest.fixture``."""
    try:
        yield
    except AssertionError as exc:
        raise PremiseNotMet(f'{of}: {exc}') from exc


# ---------------------------------------------------------------------------
# A holding the broker still has is never given up (the close path).
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('exit_request', ['sell signal', 'operator close'])
def test_a_close_right_after_the_fill_does_not_give_up_the_holding(harness, exit_request):
    """The broker reports an execution before the position it creates.

    Found live 2026-12-09 on the reconcile path. The close path asks the same
    question - "is there anything left to sell?" - and a wrong answer there
    retires the holding with 140 shares at the broker: no stop (none can be
    planned until the position is listed), no exit and no attribution.
    """
    broker = harness.broker
    broker.hold_manual(BRAVO.conid, 5)          # the account holds something else: the book is not empty
    broker.report_lag = True                    # ...and this fill's position report trails it
    _open_owned(harness)
    assert broker.position(ALPHA.conid) == 140
    assert [row['conId'] for row in broker.position_rows()] == [BRAVO.conid]
    assert broker.working_stops(OWNER, ALPHA.conid) == []

    harness.clock.advance(50)                   # the next bar completes; the fill is still under a minute old
    if exit_request == 'sell signal':
        harness.sell(OWNER, ALPHA.conid)
    else:
        report = harness.operator_close(OWNER, ALPHA.conid, 'flatten before the close')
        assert report['status'] == 'PENDING'

    assert _statuses(harness) == ['OPEN'], 'the holding was given up while the broker still has it'
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140
    close, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
    assert close['status'] == 'WAITING'
    assert broker.placed(owner=OWNER, action='SELL') == []

    broker.deliver_position_reports()           # the report arrives
    harness.manage()

    sold, = broker.placed(owner=OWNER, conid=ALPHA.conid, action='SELL', kinds=('close',))
    assert sold['totalQuantity'] == 140 and sold['status'] == 'Filled'
    assert broker.position(ALPHA.conid) == 0 and broker.position(BRAVO.conid) == 5
    assert harness.holding(OWNER, ALPHA.conid) is None and _statuses(harness) == ['CLOSED']
    assert broker.violations == []


def test_a_management_pass_right_after_the_fill_does_not_give_up_the_holding(harness):
    """The same gap on the RECONCILE path - the 2026-12-09 incident itself (3 BHP bought, a
    complete position read 0.38 s later did not list them).

    No signal and no operator is involved: a management pass looks at every holding, finds
    this one missing from a complete, non-empty position read, and the entry has FILLED, so
    no working intent says "still filling" either. Only the age of the fill stands between
    the holding and its retirement. Removing that check on this path passed every test of
    this file and the lifecycle machine's default run (2026-12-10 review of this package).
    """
    broker = harness.broker
    broker.hold_manual(BRAVO.conid, 5)
    broker.report_lag = True
    _open_owned(harness)
    assert [row['conId'] for row in broker.position_rows()] == [BRAVO.conid]
    assert harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='OPEN', active=True) == [], (
        'premise: the entry has filled - no working intent says the position is still arriving')

    harness.manage()                            # the pass that came 0.38 s after the fill
    harness.clock.advance(50)
    harness.manage()                            # ...and the next one, still inside the minute

    assert _statuses(harness) == ['OPEN'], 'the holding was given up while the broker still has it'
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140
    assert harness.retirements == [] and broker.cancel_calls == []
    assert broker.position(ALPHA.conid) == 140

    broker.deliver_position_reports()           # the report arrives: now the holding can be protected
    harness.manage()

    stop, = broker.working_stops(OWNER, ALPHA.conid)
    assert broker.remainder(stop) == 140 and harness.holding(OWNER, ALPHA.conid)['protective_order_id'] == stop['orderId']
    assert _statuses(harness) == ['OPEN'] and broker.violations == []


def test_a_management_pass_right_after_a_re_entry_does_not_give_up_the_new_holding(harness):
    """The same gap, the second time round. The strategy bought, sold an hour later, and has
    just bought again: its journal now holds TWO opening fills of the instrument, and the one
    whose age decides whether "absent" may be believed is the newest. Measured from the first -
    an hour old - the read that does not list the new shares yet is taken at its word and the
    new holding is retired with 140 shares at the broker.

    Among this package's tests that wrong implementation was caught only by one lifecycle
    machine's default exploration, which is a sample (2026-12-11 review; pre-existing
    tests/test_auto_executor.py pins the newest fill across STRATEGIES on a hand-made journal).
    """
    broker = harness.broker
    broker.hold_manual(BRAVO.conid, 5)
    _open_owned(harness)
    harness.clock.advance(3600)
    harness.sell(OWNER, ALPHA.conid)
    assert _statuses(harness) == ['CLOSED'] and broker.position(ALPHA.conid) == 0
    harness.clock.advance(60)
    broker.report_lag = True                    # this fill's position report trails it
    _open_owned(harness)
    assert [row['conId'] for row in broker.position_rows()] == [BRAVO.conid]
    assert [row['status'] for row in harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='OPEN')] \
        == ['FILLED', 'FILLED'], 'premise: both entries have filled - the first an hour before the second'

    harness.manage()                            # the pass that came right after the fill
    harness.clock.advance(50)
    harness.manage()                            # ...and the next one, still inside the minute

    assert _statuses(harness) == ['CLOSED', 'OPEN'], 'the new holding was given up while the broker still has it'
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.position(ALPHA.conid) == 140
    assert not any(row['status'] == 'CLOSED_EXTERNALLY' for row in harness.retirements)

    broker.deliver_position_reports()           # the report arrives: now the holding can be protected
    harness.manage()

    stop, = broker.working_stops(OWNER, ALPHA.conid)
    assert broker.remainder(stop) == 140 and harness.holding(OWNER, ALPHA.conid)['protective_order_id'] == stop['orderId']
    assert _statuses(harness) == ['CLOSED', 'OPEN'] and broker.violations == []


def test_a_holding_closed_elsewhere_long_after_its_fill_is_retired_by_the_close_path(harness):
    """The twin: the same read an hour after the fill IS evidence, and the exit ends there."""
    broker = harness.broker
    broker.hold_manual(BRAVO.conid, 5)
    _open_owned(harness)
    harness.clock.advance(3600)
    broker.external_flatten(ALPHA.conid)        # sold in TWS; the strategy's stop is still working

    harness.sell(OWNER, ALPHA.conid)

    assert _statuses(harness) == ['CLOSED_EXTERNALLY']
    assert harness.holding(OWNER, ALPHA.conid) is None
    assert broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency')) == []
    assert _own_sells(harness) == [], 'the close path cancels every own stop before it asks'
    close, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
    assert close['status'] == 'RESOLVED' and close['payload']['never_submitted'] is True
    assert broker.position(BRAVO.conid) == 5 and broker.violations == []


def test_a_position_read_that_does_not_say_it_is_complete_retires_nothing(harness):
    """A reply without ``positions_complete`` (an older trader build, a new adapter) is incomplete.

    Every fake in the suite supplied the flag, so its fail-closed default could
    be flipped unnoticed: the reply below would then read "complete, and the
    instrument is absent", an hour after the fill.
    """
    broker = harness.broker
    _open_owned(harness)
    stop, = broker.working_stops(OWNER, ALPHA.conid)
    harness.clock.advance(3600)
    answer = broker.execution_snapshot

    def without_the_flag(intent_id='', order_ids=None):
        reply = answer(intent_id=intent_id, order_ids=order_ids)
        del reply['positions_complete']
        reply['positions'] = []
        return reply

    broker.execution_snapshot = without_the_flag
    harness.executor._snapshot_cache = None
    assert harness.executor._position_snapshot() == ({}, False)

    harness.manage()

    assert _statuses(harness) == ['OPEN'] and harness.holding(OWNER, ALPHA.conid)['quantity'] == 140
    assert broker.cancel_calls == [] and _own_sells(harness) == [stop]
    assert broker.position(ALPHA.conid) == 140


def test_a_position_read_with_a_quantity_that_is_not_a_number_retires_nothing(harness):
    """The reply SAYS its position list is complete, and one row of it carries a quantity that
    is not a number (an unset sentinel through a conversion, a Decimal that did not parse). A
    list with a hole in it is not evidence that an instrument it does not name is gone - and
    the holding here is missing from it, an hour after its fill. Believing such a read passed
    every test of this package (catalogue D25_c, found still standing on 2026-12-10)."""
    broker = harness.broker
    _open_owned(harness)
    stop, = broker.working_stops(OWNER, ALPHA.conid)
    harness.clock.advance(3600)
    answer = broker.execution_snapshot

    def with_an_unreadable_row(intent_id='', order_ids=None):
        reply = answer(intent_id=intent_id, order_ids=order_ids)
        assert reply['positions_complete'] is True
        reply['positions'] = [dict(conId=BRAVO.conid, position=float('nan'), avgCost=BRAVO.price,
                                   account=broker.ACCOUNT)]
        return reply

    broker.execution_snapshot = with_an_unreadable_row
    harness.executor._snapshot_cache = None
    read, complete = harness.executor._position_snapshot()
    assert set(read) == {BRAVO.conid} and complete is False

    harness.manage()

    assert _statuses(harness) == ['OPEN'] and harness.holding(OWNER, ALPHA.conid)['quantity'] == 140
    assert broker.cancel_calls == [] and _own_sells(harness) == [stop]
    assert harness.retirements == [] and broker.position(ALPHA.conid) == 140


# ---------------------------------------------------------------------------
# A retired holding leaves nothing working (reconcile path).
# ---------------------------------------------------------------------------

def test_an_external_close_retires_the_holding_and_takes_its_tracked_stop_with_it(harness):
    """The stop here is still working at the broker when reconciliation runs
    (tests/test_seams.py's trim-to-zero test passes when reconcile cancels nothing:
    its stop is already gone by then)."""
    broker = harness.broker
    broker.hold_manual(BRAVO.conid, 5)
    held = _open_owned(harness)
    stop, = broker.working_stops(OWNER, ALPHA.conid)
    assert held['protective_order_id'] == stop['orderId']
    harness.clock.advance(3600)
    broker.external_flatten(ALPHA.conid)
    assert _own_sells(harness) == [stop], 'premise: nobody cancelled the stop when the position was sold'

    harness.manage()

    assert _statuses(harness) == ['CLOSED_EXTERNALLY']
    assert broker.cancel_calls == [stop['orderId']]
    assert _own_sells(harness) == [], 'a GTC stop was left working with no position behind it'
    assert broker.violations == []


@pytest.mark.parametrize('cancel', ['refused', 'requested and not yet confirmed'])
def test_an_external_close_does_not_retire_the_holding_while_its_stop_cannot_be_cancelled(harness, cancel):
    """Retiring first and cancelling "later" is the same orphan by another route: once the
    holding is retired nothing looks at its stop again. The holding stays OPEN - attributed,
    visible, retried every pass - until the broker says the stop is gone."""
    broker = harness.broker
    broker.hold_manual(BRAVO.conid, 5)
    _open_owned(harness)
    stop, = broker.working_stops(OWNER, ALPHA.conid)
    harness.clock.advance(3600)
    broker.external_flatten(ALPHA.conid)
    broker.faults['cancel'] = 'refuse' if cancel == 'refused' else 'pending'

    harness.manage()

    assert broker.cancel_calls == [stop['orderId']], 'premise: the retirement did ask for the cancel'
    assert _statuses(harness) == ['OPEN'], 'retired while a GTC stop in its name can still execute'
    assert _own_sells(harness) == [stop]
    assert harness.holding(OWNER, ALPHA.conid)['protective_order_id'] == stop['orderId']
    assert harness.retirements == []

    if cancel == 'refused':
        harness.manage()                        # asked again, and this time the trader answers
        assert broker.cancel_calls == [stop['orderId']] * 2
    else:
        broker.confirm_cancel(stop['orderId'])  # the broker confirms the cancel it was sent
        harness.manage()
        assert broker.cancel_calls == [stop['orderId']]

    assert _statuses(harness) == ['CLOSED_EXTERNALLY'] and harness.holding(OWNER, ALPHA.conid) is None
    assert _own_sells(harness) == [] and stop['status'] == 'Cancelled'
    assert broker.position(BRAVO.conid) == 5 and broker.violations == []


@pytest.fixture
@_premises('BUG-16, route (a)')
def stop_whose_reply_was_lost(harness):
    """BUG-16, route (a): the stop is working, its placement reply never arrived, and the
    position is sold elsewhere before a later pass records the stop's id on the holding."""
    broker = harness.broker
    broker.hold_manual(BRAVO.conid, 5)
    broker.faults['protective'] = 'lose_reply'
    _open_owned(harness)
    stop, = broker.working_stops(OWNER, ALPHA.conid)
    assert stop['auxPrice'] == 92.0
    assert harness.holding(OWNER, ALPHA.conid)['protective_order_id'] is None
    harness.clock.advance(3600)
    broker.external_flatten(ALPHA.conid)
    for _ in range(3):
        harness.manage()
    assert _statuses(harness) == ['CLOSED_EXTERNALLY']
    return stop


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-16: an external retirement cancels only the tracked stop - a stop '
                          'whose placement reply was lost stays working with no position behind it')
def test_no_stop_outlives_an_external_retirement_when_its_placement_reply_was_lost(
        harness, stop_whose_reply_was_lost):
    assert _own_sells(harness) == [], (
        f"order {stop_whose_reply_was_lost['orderId']} is a GTC SELL STP for 140 with no position behind it")


@pytest.fixture
@_premises('BUG-16, route (b)')
def two_stops_for_one_holding(harness):
    """BUG-16, route (b): another authorised workflow replaced the stop with two halves that
    carry the strategy's reference; the holding records one of them."""
    broker = harness.broker
    broker.hold_manual(BRAVO.conid, 5)
    _open_owned(harness)
    original, = broker.working_stops(OWNER, ALPHA.conid)
    broker.broker_cancels(original['orderId'])
    halves = [broker.stop_placed_elsewhere(OWNER, ALPHA.conid, 70, 92.0) for _ in range(2)]
    harness.manage()
    assert harness.holding(OWNER, ALPHA.conid)['protective_order_id'] in halves
    assert sorted(row['orderId'] for row in broker.working_stops(OWNER, ALPHA.conid)) == halves
    harness.clock.advance(3600)
    broker.external_flatten(ALPHA.conid)
    for _ in range(2):
        harness.manage()
    assert _statuses(harness) == ['CLOSED_EXTERNALLY']
    return halves


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-16: an external retirement cancels only the tracked stop - the other '
                          'half of a two-stop protection stays working')
def test_no_stop_outlives_an_external_retirement_when_the_holding_had_two(harness, two_stops_for_one_holding):
    assert _own_sells(harness) == []


@pytest.fixture
@_premises('BUG-16, route (c)')
def close_order_resting_when_the_position_is_sold_elsewhere(harness):
    """BUG-16, route (c), found by the lifecycle machine's model (2026-12-10): the strategy's own
    close was accepted and is resting unfilled - a market order sent after the close is held by
    IB until the next open - when the operator sells the position by hand."""
    broker = harness.broker
    broker.hold_manual(BRAVO.conid, 5)
    _open_owned(harness)
    harness.clock.advance(60)
    broker.fill_next = 0                        # accepted, not executed
    harness.sell(OWNER, ALPHA.conid)
    broker.fill_next = None
    resting, = broker.working_closes(OWNER, ALPHA.conid)
    assert resting['totalQuantity'] == 140 and broker.working_stops(OWNER, ALPHA.conid) == []
    harness.clock.advance(3600)
    broker.external_flatten(ALPHA.conid)
    for _ in range(3):
        harness.manage()
    assert _statuses(harness) == ['CLOSED_EXTERNALLY'] and broker.position(ALPHA.conid) == 0
    return resting


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-16: an external retirement cancels only the tracked stop - the '
                          'holding\'s own resting close order stays working and sells short when '
                          'it executes')
def test_no_close_order_outlives_an_external_retirement(
        harness, close_order_resting_when_the_position_is_sold_elsewhere):
    assert _own_sells(harness) == [], (
        f"order {close_order_resting_when_the_position_is_sold_elsewhere['orderId']} is a SELL 140 MKT in the "
        f"strategy's name with no position behind it")


@pytest.fixture
@_premises('BUG-16, the consequence of route (c)')
def another_strategy_enters_beside_an_orphan_close(
        harness, close_order_resting_when_the_position_is_sold_elsewhere):
    """BUG-16, the consequence of route (c), found by the lifecycle machine at its long budget
    (2026-12-10): the other strategy buys the instrument, and then the market opens and
    everything still working in the retired holding's name executes."""
    broker = harness.broker
    harness.clock.advance(60)
    bought = _open_owned(harness, 40, strategy=OTHER)
    assert broker.position(ALPHA.conid) == 40 and broker.owned_by(OTHER, ALPHA.conid) == 40
    for order in _own_sells(harness):
        broker.fill(order['orderId'])
    return bought


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason="BUG-16: the retired holding's resting close order executes later and sells "
                          "the shares ANOTHER strategy has bought since")
def test_another_strategys_entry_is_never_sold_by_an_order_left_from_a_retired_holding(
        harness, another_strategy_enters_beside_an_orphan_close):
    broker = harness.broker
    assert broker.position(ALPHA.conid) == 40, (
        f'{OTHER} bought 40 and nobody asked to sell them; the account now holds '
        f'{broker.position(ALPHA.conid):g}, sold by an order in the name of {OWNER}')


@pytest.fixture
@_premises('BUG-16, the consequence of route (a)')
def reentry_beside_an_orphan_stop(harness, stop_whose_reply_was_lost):
    """BUG-16, the consequence: the strategy re-enters at half the price."""
    broker = harness.broker
    broker.instruments[ALPHA.conid] = ALPHA._replace(price=50.0)
    harness.clock.advance(60)
    _open_owned(harness)
    harness.manage()
    held = harness.holding(OWNER, ALPHA.conid)
    assert held['avg_cost'] == 50.0
    assert _own_sells(harness), 'premise: the new holding has a stop working in its name'
    return held


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-16: the orphan stop of the earlier holding is adopted by the next '
                          'entry by quantity alone - a stop ABOVE the new entry price')
def test_a_new_entry_is_never_protected_by_a_stop_priced_off_an_earlier_holding(
        harness, reentry_beside_an_orphan_stop):
    cost = reentry_beside_an_orphan_stop['avg_cost']
    for stop in _own_sells(harness):
        assert 0 < stop['auxPrice'] < cost, (
            f"SELL STP at {stop['auxPrice']} for an entry at {cost}: that is an immediate exit, not protection")


# ---------------------------------------------------------------------------
# Every working intent is reconciled, whatever sorts before it.
# ---------------------------------------------------------------------------

def test_a_later_fill_is_applied_although_an_older_cancelled_intent_has_settled(harness):
    """Five minutes after the day's first cancelled stop there is a settled intent in the
    journal, and it sorts before everything updated later. Stopping at it meant the fills
    of every later entry were never applied by management: no holding, no stop, no time exit."""
    broker = harness.broker
    _open_owned(harness)
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    assert _statuses(harness) == ['CLOSED']
    harness.clock.advance(301)
    harness.manage()
    settled = [row for row in harness.intents(strategy=OWNER, conid=ALPHA.conid)
               if row['status'] == 'CANCELLED' and row['payload'].get('reconciled_terminal')]
    assert len(settled) == 1 and settled[0]['kind'] == 'PROTECTIVE', 'premise: the cancelled stop has settled'

    broker.fill_next = 40                       # the next entry is accepted and partly filled
    harness.buy(OWNER, ALPHA.conid, 140)
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 40
    entry = broker.placed(owner=OWNER, conid=ALPHA.conid, action='BUY')[-1]
    order = [row['intent_id'] for row in harness.intents(strategy=OWNER, conid=ALPHA.conid)]
    assert order.index(settled[0]['intent_id']) < order.index(entry['clientIntentId']), (
        'premise: the settled intent is read before the working entry')
    broker.fill(entry['orderId'], 60)           # more of it fills later
    harness.manage()

    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 100
    assert sum(broker.remainder(stop) for stop in broker.working_stops(OWNER, ALPHA.conid)) == 100
    assert broker.violations == []


def test_a_later_fill_is_applied_although_an_entry_the_trader_refused_is_read_before_it(harness):
    """The third kind of intent the sweep must step over, not stop at: one that ended without
    ever reaching the broker. Yesterday's refused entry stays in the journal and sorts before
    everything written after it (catalogue D68_d, found still standing on 2026-12-10)."""
    broker = harness.broker
    broker.faults['approve'] = 'refuse'
    harness.buy(OWNER, ALPHA.conid, 140)
    refused, = harness.intents(strategy=OWNER, conid=ALPHA.conid)
    assert (refused['kind'], refused['status']) == ('OPEN', 'REJECTED') and harness.holding(OWNER, ALPHA.conid) is None
    assert broker.placed(owner=OWNER) == []

    harness.clock.advance(61)
    broker.fill_next = 40                       # the next entry is accepted and partly filled
    harness.buy(OWNER, ALPHA.conid, 140)
    broker.fill_next = None
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 40
    entry, = broker.placed(owner=OWNER, action='BUY')
    assert [row['intent_id'] for row in harness.intents(strategy=OWNER, conid=ALPHA.conid)][0] == refused['intent_id'], (
        'premise: the refused intent is read first')
    broker.fill(entry['orderId'], 60)           # more of it fills later
    harness.manage()

    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 100
    assert sum(broker.remainder(stop) for stop in broker.working_stops(OWNER, ALPHA.conid)) == 100
    assert broker.violations == []


def test_a_resting_entry_that_fills_is_applied_although_a_working_stop_is_read_before_it(harness):
    """A WORKING intent sorting first must not end the pass either (the settled one above is
    skipped; this one is read). The entry here rests unfilled, so its instrument has no
    holding yet and nothing but the management pass's one sweep over every intent will ever
    read its order: no per-holding repair, no bar. If the sweep stops after the stop of the
    OTHER instrument - the first live intent it meets - the shares that entry buys are never
    attributed: no holding, no stop, no exit. A wrong implementation doing exactly that
    passed every test of this package (2026-12-10 review)."""
    broker = harness.broker
    _open_owned(harness, 140, OWNER, ALPHA)
    harness.clock.advance(60)
    broker.fill_next = 0                        # the next entry is accepted and rests
    harness.buy(OWNER, BRAVO.conid, 16)
    broker.fill_next = None
    entry, = broker.placed(owner=OWNER, conid=BRAVO.conid, action='BUY')
    assert entry['status'] == 'Submitted' and harness.holding(OWNER, BRAVO.conid) is None
    assert [(row['kind'], row['conid']) for row in harness.intents() if row['status'] == 'WORKING'] \
        == [('PROTECTIVE', ALPHA.conid), ('OPEN', BRAVO.conid)], 'premise: the stop is read before the entry'

    harness.clock.advance(30)
    broker.fill(entry['orderId'])               # the market reaches it
    harness.manage()

    held = harness.holding(OWNER, BRAVO.conid)
    assert held is not None and held['quantity'] == 16, 'shares were bought and never attributed'
    stop, = broker.working_stops(OWNER, BRAVO.conid)
    assert broker.remainder(stop) == 16 and stop['auxPrice'] == 34.27
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140
    assert broker.violations == []


# ---------------------------------------------------------------------------
# One executable close per holding.
# ---------------------------------------------------------------------------

def _fault_the_durable_close_once(harness, monkeypatch):
    """The durable close's position read raises once, so the journal-independent
    emergency path takes the exit over (as a storage or transport fault does)."""
    read = harness.executor._position_snapshot
    state = {'fail': True}

    def flaky():
        if state['fail']:
            state['fail'] = False
            raise RuntimeError('positions read failed mid-close')
        return read()

    monkeypatch.setattr(harness.executor, '_position_snapshot', flaky)


@pytest.mark.parametrize('fill_quantity', ['known', 'unknown'])
def test_a_close_in_flight_without_an_order_id_keeps_a_second_close_from_being_sent(
        harness, monkeypatch, fill_quantity):
    """The emergency reduction is working at the broker and can be read back by its reference
    only (order id 0). It has no order id to show - and still owns the holding's reduction.

    ``unknown``: nor can the trader say how much of it has filled - its tracker restored a
    checkpoint after a restart, or IB delivered the order without a quantity. The real
    tracker reports such an order with ``fillQuantityKnown`` false and the status 'Unknown'
    (tests/test_native_zero_id_emergency_reservation.py builds that row on the native stack,
    for an order that has ended), and the executor then files the restored close UNKNOWN,
    not WORKING. It reserves the reduction just the same: a second SELL of 140 beside an
    order that can still sell 140 is two closes for one holding. With every order reported
    as "quantity known", the UNKNOWN entry of the executor's list of in-flight statuses could
    be deleted and nothing failed - not this file, not the lifecycle machines, not the 96
    pre-existing test files that reach the executor (2026-12-11 review).
    """
    broker = harness.broker
    _open_owned(harness)
    broker.fill_next = 0                        # the reduction is accepted and rests unfilled
    _fault_the_durable_close_once(harness, monkeypatch)
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    broker.fill_next = None
    emergency, = broker.placed(owner=OWNER, kinds=('emergency',))
    assert emergency['totalQuantity'] == 140 and emergency['status'] == 'Submitted'
    order_id = emergency['orderId']
    broker.report_by_reference_only(order_id)
    if fill_quantity == 'unknown':
        broker.lose_track_of_fills(order_id)

    for _ in range(3):
        harness.manage()

    closes = {row['intent_id']: row for row in harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')}
    restored = closes.pop(emergency['clientIntentId'])
    durable, = closes.values()
    assert (restored['status'], restored['payload']['order_ids']) == (
        'WORKING' if fill_quantity == 'known' else 'UNKNOWN', [])
    assert durable['status'] == 'WAITING' and not durable['payload'].get('order_ids')
    assert broker.placed(owner=OWNER, kinds=('close',)) == [], 'a second close was sent beside the first'
    assert [row['permId'] for row in broker.working_closes(OWNER, ALPHA.conid)] == [emergency['permId']]
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.position(ALPHA.conid) == 140
    assert broker.violations == []

    # The market reaches the one reduction that was sent: that is the exit, and the request
    # that waited behind it is retired without ever having sent anything.
    assert broker.fill(order_id) == 140
    harness.manage()

    assert harness.holding(OWNER, ALPHA.conid) is None and _statuses(harness) == ['CLOSED']
    assert broker.position(ALPHA.conid) == 0
    assert [(row['totalQuantity'], row['status']) for row in broker.placed(owner=OWNER, action='SELL',
                                                                           kinds=('close', 'emergency'))] \
        == [(140, 'Filled')], 'the exit took more than the one order'
    assert harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE', active=True) == []
    assert _own_sells(harness) == [] and broker.violations == []


@pytest.mark.parametrize('status, order_ids', [('WAITING', [777]), ('SUBMITTING', []), ('UNKNOWN', []), ('WORKING', [])],
                         ids=['an order id, in a status that is not in flight', 'SUBMITTING, no order id',
                              'UNKNOWN, no order id', 'WORKING, no order id'])
def test_another_close_of_the_holding_reserves_its_reduction_by_an_order_id_or_by_being_in_flight(
        harness, status, order_ids):
    """The same rule on a hand-made journal row, one reason at a time.

    Another close of the holding owns its reduction when it HOLDS A BROKER ORDER ID - whatever
    its status: no path of the current executor leaves a close outside SUBMITTING / UNKNOWN /
    WORKING while it holds one, but a row restored from a backup or written by another build
    can - or when it is IN FLIGHT, in any of those three statuses, order id or not. A close
    that died after claiming its submission and before proposing anything is SUBMITTING with
    no order id; one whose fills the trader cannot state is UNKNOWN (pinned on its real route
    above); one read back by reference alone is WORKING. Each is a submission whose outcome
    is not known to be "nothing sent", and a second submitter beside it is the failure the
    rule exists to prevent. (Each status is one entry of a list: deleting SUBMITTING or
    UNKNOWN from it passed every test until 2026-12-11.)

    The other close here is a restored emergency reduction the trader has no record of, so
    it sends nothing itself: whatever is sent in this test, the durable close sent it.
    """
    broker = harness.broker
    held = _open_owned(harness)
    broker.faults['cancel'] = 'refuse'          # the stop cannot be cancelled: the close stays pending
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    durable, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
    assert durable['status'] == 'WAITING' and len(broker.working_stops(OWNER, ALPHA.conid)) == 1
    assert broker.faults == {}, 'premise: nothing but the other close stands in the way from here on'
    other = harness.executor.intents.restore_exit(
        'emergency-restored-from-another-build', OWNER, ALPHA.conid,
        dict(bar_ts=durable['payload']['bar_ts'], reason='restored', order_ids=order_ids, emergency=True,
             ownership_epoch=held['ownership_epoch'], ownership_started_at=held['ownership_started_at'],
             exit_request_active=True))
    harness.executor.intents.update(other, status=status)

    for _ in range(3):
        harness.manage()

    assert broker.placed(owner=OWNER, kinds=('close', 'emergency')) == [], 'a second submitter went ahead'
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.position(ALPHA.conid) == 140
    assert len(broker.working_stops(OWNER, ALPHA.conid)) == 1, 'and its own stop was left in place meanwhile'
    still, = [row for row in harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
              if row['intent_id'] == other['intent_id']]
    assert (still['status'], still['payload']['order_ids']) == (status, order_ids), (
        'premise: the other close is as it was made - it is what the durable close waited for')
    assert broker.violations == []


# ---------------------------------------------------------------------------
# An exit and an entry that left no broker evidence.
# ---------------------------------------------------------------------------

def test_today_an_exit_waits_for_an_entry_that_left_no_broker_evidence(harness):
    """PINS TODAY'S BEHAVIOUR - the intended outcome is the owner's to state.

    A pyramid add whose submission vanished (no reply, no order, no claim at the
    trader) leaves an entry intent with no broker order id. A SELL then waits:
    the size of the exit is not final while that entry might still fill. The
    alternative - sell what is held now and keep the request for the add - is
    equally defensible; what must not happen unnoticed is a silent change from
    one to the other, which is what this test is for. While it waits the
    holding keeps its stop, and nothing is logged about the wait (recorded in
    the 2026-12 review as an observability gap).
    """
    broker = harness.broker
    _open_owned(harness, pyramid_max_adds=1)
    harness.clock.advance(60)
    broker.faults['approve'] = 'vanish'
    harness.buy(OWNER, ALPHA.conid, 140, pyramid_max_adds=1)
    stuck, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='OPEN', active=True)
    assert stuck['status'] == 'UNKNOWN' and not stuck['payload'].get('order_ids')
    assert broker.position(ALPHA.conid) == 140

    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    for _ in range(5):
        harness.manage()

    close, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
    assert close['status'] == 'WAITING' and not close['payload'].get('order_ids')
    assert broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency')) == []
    assert broker.cancel_calls == []
    stop, = broker.working_stops(OWNER, ALPHA.conid)
    assert broker.remainder(stop) == 140
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.position(ALPHA.conid) == 140
    assert harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='OPEN', active=True)[0]['intent_id'] \
        == stuck['intent_id']
    assert broker.violations == []


def test_an_exit_cancels_an_entry_that_is_still_working_and_sells_what_it_bought(harness):
    """The contrast: an entry WITH a broker order is cancelled first, its fills are applied,
    and the exit is sized on what was really bought - 40, not the 140 asked for."""
    broker = harness.broker
    broker.hold_manual(ALPHA.conid, 100)        # shares in the same instrument that are not the strategy's
    broker.fill_next = 40
    harness.buy(OWNER, ALPHA.conid, 140)
    entry, = broker.placed(owner=OWNER, action='BUY')
    assert entry['status'] == 'Submitted' and harness.holding(OWNER, ALPHA.conid)['quantity'] == 40
    broker.fill_next = None

    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)

    assert entry['status'] == 'Cancelled' and entry['filled'] == 40
    sold, = broker.placed(owner=OWNER, action='SELL', kinds=('close',))
    assert sold['totalQuantity'] == 40
    assert broker.position(ALPHA.conid) == 100, 'the manual shares are not the strategy\'s to sell'
    assert harness.holding(OWNER, ALPHA.conid) is None and _own_sells(harness) == []
    assert broker.violations == []


def test_an_exit_sells_what_is_left_once_its_own_stop_has_traded_while_being_cancelled(harness):
    """The other moving part of an exit's size: the stop it cancels first. A cancel is a
    request, and the stop can trade while it is on its way - here 3 of the 140. The close is
    for the 137 the strategy still owns. Sized on the holding as it was read BEFORE the
    cancel, it would be a SELL of 140 against 137 owned, and beside 100 manual shares the
    account has the other 3 to give.

    Among this package's tests only one lifecycle machine's default exploration caught that
    (a sample, 2026-12-11 review); pre-existing tests/test_advance_close_contract_gaps.py pins
    it on a hand-built executor over one instrument.
    """
    broker = harness.broker
    broker.hold_manual(ALPHA.conid, 100)        # shares in the same instrument that are not the strategy's
    _open_owned(harness)
    stop, = broker.working_stops(OWNER, ALPHA.conid)
    harness.clock.advance(60)
    broker.faults['cancel'] = ('fill', 3.0)     # the stop trades 3 while its cancel is on the way

    harness.sell(OWNER, ALPHA.conid)

    assert (stop['filled'], stop['status']) == (3, 'Cancelled'), 'premise: the stop traded during its cancel'
    sold, = broker.placed(owner=OWNER, action='SELL', kinds=('close',))
    assert sold['totalQuantity'] == 137 and sold['status'] == 'Filled'
    assert broker.position(ALPHA.conid) == 100, 'the manual shares are not the strategy\'s to sell'
    assert harness.holding(OWNER, ALPHA.conid) is None and _own_sells(harness) == []
    assert broker.violations == []


def test_an_exit_asked_for_while_an_add_was_working_sells_the_add_when_it_fills_later(harness):
    """An exit request is for everything the strategy has in the instrument when it is made:
    the holding AND an entry that is still at the broker. With the journal healthy the working
    entry is cancelled first (two tests up). With the journal down the exit takes the
    journal-independent reduce-only path, which sells what is held and can cancel nothing: the
    add stays working. The request is then not finished. When the add fills, an hour later,
    its 140 shares are sold too, with no further signal.

    Consuming the request the moment the holding is gone - "nothing left to do" - leaves those
    shares with nobody asking for them to be sold. No test of this package failed for that;
    the lifecycle machine's rules can express the sequence and its default budget does not
    reach it (2026-12-11 review; pre-existing tests/test_execution_exit_scope.py pins it on
    the one-instrument snapshot fake, with a hand-made journal row for the request).
    """
    broker = harness.broker
    _open_owned(harness, pyramid_max_adds=1)
    harness.clock.advance(60)
    broker.fill_next = 0                        # the pyramid add is accepted and rests
    harness.buy(OWNER, ALPHA.conid, 140, pyramid_max_adds=1)
    broker.fill_next = None
    _first, add = broker.placed(owner=OWNER, action='BUY')
    assert (add['status'], add['filled']) == ('Submitted', 0)
    harness.clock.advance(60)
    harness.break_journal()                     # the SELL takes the journal-independent path
    harness.sell(OWNER, ALPHA.conid)
    harness.mend_journal()
    emergency, = broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency'))
    assert broker.fact(emergency)['kind'] == 'emergency'
    assert (emergency['totalQuantity'], emergency['status']) == (140, 'Filled') and broker.position(ALPHA.conid) == 0
    harness.clock.advance(5)
    harness.manage()
    assert harness.holding(OWNER, ALPHA.conid) is None and add['status'] == 'Submitted', (
        'premise: what was held is sold, and the add is still working at the broker')

    harness.clock.advance(3600)
    assert broker.fill(add['orderId']) == 140   # the add fills, long after the exit that covered it
    for _ in range(3):
        harness.clock.advance(61)
        harness.manage()

    assert harness.holding(OWNER, ALPHA.conid) is None, 'the exit request was consumed: the add\'s shares stay'
    assert broker.position(ALPHA.conid) == 0 and broker.owned_by(OWNER, ALPHA.conid) == 0
    assert [(row['totalQuantity'], row['status'])
            for row in broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency'))] \
        == [(140, 'Filled'), (140, 'Filled')]
    assert _own_sells(harness) == [] and broker.violations == []


# ---------------------------------------------------------------------------
# One entry at a time.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('first_entry', ['accepted and resting', 'placed, its reply lost'])
def test_a_second_buy_beside_an_entry_that_has_not_ended_sends_nothing(harness, first_entry):
    """The strategy signals BUY again on the next bar while its first entry is still at the
    broker, unfilled. Nothing may go out: not a second order, and not the first one again -
    the trader holds an order for that intent, and an approval repeated for it is a second
    submission of an order whose outcome the executor does not know (review property M0; a
    wrong implementation that lets the second BUY through was caught by nothing but the
    lifecycle machine's default run, which is not a fixed set of runs)."""
    broker = harness.broker
    broker.fill_next = 0                        # accepted, resting unfilled
    if first_entry == 'placed, its reply lost':
        broker.faults['approve'] = 'lose_reply'
    harness.buy(OWNER, ALPHA.conid, 140)
    broker.fill_next = None
    entry, = broker.placed(owner=OWNER, action='BUY')
    assert entry['status'] == 'Submitted' and harness.holding(OWNER, ALPHA.conid) is None
    first, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='OPEN', active=True)
    assert first['payload']['order_ids'] == [entry['orderId']], 'premise: the entry is known by its order'

    harness.clock.advance(61)
    harness.buy(OWNER, ALPHA.conid, 140)        # the next bar says BUY again

    assert broker.placed(owner=OWNER, action='BUY') == [entry], 'a second entry was sent beside the first'
    assert broker.approve_calls == [(100, False)], 'the first entry was submitted a second time'
    assert [row['intent_id'] for row in harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='OPEN')] \
        == [first['intent_id']]
    assert broker.violations == []

    broker.fill(entry['orderId'])               # the first entry fills: that is the holding, once
    harness.manage()
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.position(ALPHA.conid) == 140
    stop, = broker.working_stops(OWNER, ALPHA.conid)
    assert broker.remainder(stop) == 140 and broker.violations == []


@pytest.mark.parametrize('close', ['accepted and resting', 'its approval never reached the trader'])
def test_a_buy_beside_an_exit_that_has_not_ended_sends_nothing(harness, close):
    """The strategy asked to be flat; the close is at the broker unfilled, or was sent into a
    silence only an operator can end (pinned below). The next bar says BUY - an add its own
    pyramid setting allows, so nothing about the holding's size refuses it. It is refused all
    the same: an entry beside an unresolved exit buys what the strategy is in the middle of
    selling, and how much it then holds depends on which of the two the market reaches first.

    A wrong implementation in which only unresolved ENTRIES reserve the instrument passed
    every test of this package (2026-12-11 review; pre-existing
    tests/test_executor_admission_observability.py pins the resting case on one instrument).
    """
    broker = harness.broker
    _open_owned(harness, pyramid_max_adds=1)
    harness.clock.advance(60)
    if close == 'accepted and resting':
        broker.fill_next = 0
    else:
        broker.faults['approve'] = 'vanish'
    harness.sell(OWNER, ALPHA.conid)
    broker.fill_next = None
    exit_, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE', active=True)
    resting = broker.working_closes(OWNER, ALPHA.conid)
    assert (exit_['status'], len(resting)) == (('WORKING', 1) if close == 'accepted and resting' else ('UNKNOWN', 0))
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140, 'premise: nothing has been sold yet'
    entries = broker.placed(owner=OWNER, action='BUY')
    proposed = len(broker.propose_calls)

    harness.clock.advance(61)
    harness.buy(OWNER, ALPHA.conid, 140, pyramid_max_adds=1)    # the next bar says BUY: an allowed add

    assert broker.placed(owner=OWNER, action='BUY') == entries, 'an entry was sent beside an unresolved exit'
    assert len(broker.propose_calls) == proposed, 'and not so much as proposed'
    assert harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='OPEN', active=True) == []
    assert broker.working_closes(OWNER, ALPHA.conid) == resting and broker.position(ALPHA.conid) == 140
    assert broker.violations == []

    if resting:                                 # the market reaches the exit: flat, as asked, and nothing bought since
        broker.fill(resting[0]['orderId'])
        harness.manage()
        assert harness.holding(OWNER, ALPHA.conid) is None and broker.position(ALPHA.conid) == 0
        assert _own_sells(harness) == [] and broker.violations == []


# ---------------------------------------------------------------------------
# A time exit belongs to the entry it was set for.
# ---------------------------------------------------------------------------

def test_a_timer_queued_for_an_earlier_entry_never_closes_the_entry_held_now(harness):
    """max_hold_bars is 2. The first entry was held for one bar and sold; the strategy bought
    again. Timer work queued for the FIRST entry keeps arriving - three more of its bars,
    past its limit if they counted - and the entry held now has not seen one bar of its own.
    Nothing asked for it to be sold (review property M5; a wrong implementation that lets
    such a timer through passed every test of this package, 2026-12-10)."""
    broker = harness.broker
    first = _open_owned(harness, max_hold_bars=2)
    harness.clock.advance(60)
    assert harness.bar(OWNER, ALPHA.conid) is not None          # one bar of the first entry: 1 of 2
    assert harness.holding(OWNER, ALPHA.conid) is not None, 'closed after one bar of the two it may be held'
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    assert _statuses(harness) == ['CLOSED']
    first_close, = broker.placed(owner=OWNER, action='SELL', kinds=('close',))
    harness.clock.advance(60)
    second = _open_owned(harness, max_hold_bars=2)
    assert second['entry_bar_ts'] != first['entry_bar_ts'] and second['max_hold_bars'] == 2
    stop, = broker.working_stops(OWNER, ALPHA.conid)

    for _ in range(3):
        harness.clock.advance(60)
        assert harness.bar(OWNER, ALPHA.conid, entry_bar_ts=first['entry_bar_ts'], due=lambda *_: False) is not None

    assert _statuses(harness) == ['CLOSED', 'OPEN'], 'a timer of the first entry closed the second'
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.position(ALPHA.conid) == 140
    assert broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency')) == [first_close]
    assert _own_sells(harness) == [stop]
    assert broker.violations == []

    # The entry held now still has its own timer: two bars of ITS OWN close it, and only then.
    harness.clock.advance(60)
    harness.bar(OWNER, ALPHA.conid)
    assert _statuses(harness) == ['CLOSED', 'OPEN'], 'closed after one bar of the two it may be held'
    harness.clock.advance(60)
    harness.bar(OWNER, ALPHA.conid)
    assert _statuses(harness) == ['CLOSED', 'CLOSED'] and broker.position(ALPHA.conid) == 0
    assert _own_sells(harness) == [] and broker.violations == []


# ---------------------------------------------------------------------------
# The service dies while it closes: every point at which it can.
# ---------------------------------------------------------------------------

def _die_while_closing(index, when, rests):
    """140 owned beside 100 manual shares; SELL; the service dies at its ``index``-th call to
    the trader (``before`` it takes effect / ``after``); it is restarted; the market fills what
    rests; six management passes with five minutes between. None once ``index`` is past the
    last call the close makes."""
    with ExecutorHarness() as harness:
        broker = harness.broker
        broker.hold_manual(ALPHA.conid, 100)
        _open_owned(harness)
        harness.clock.advance(60)
        broker.fill_next = 0 if rests else None
        calls = broker.die_at(index, when)
        try:
            harness.sell(OWNER, ALPHA.conid)
        except ProcessDies:
            pass
        else:
            broker.live()
            return None
        broker.fill_next = None
        left_behind = harness.executor.intents.all(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
        harness.restart()
        for _ in range(6):
            for row in broker.working_closes(OWNER, ALPHA.conid):
                broker.fill(row['permId'] - 10_000)
            harness.clock.advance(301)
            harness.manage()
        held = harness.holding(OWNER, ALPHA.conid)
        return SimpleNamespace(
            died_in=calls[-1], claim=left_behind[0] if left_behind else None,
            sent=bool(left_behind) and broker.claims.get(left_behind[0]['intent_id']) == 'SENT',
            held=held['quantity'] if held else 0.0, position=broker.position(ALPHA.conid),
            closes=[(row['totalQuantity'], row['status']) for row in broker.placed(kinds=('close', 'emergency'))],
            stops=[broker.remainder(row) for row in broker.working_stops(OWNER, ALPHA.conid)],
            own_sells=_own_sells(harness), violations=list(broker.violations),
            pending=[(row['kind'], row['status']) for row in harness.intents(strategy=OWNER, active=True)])


@pytest.mark.parametrize('rests', [False, True], ids=['close-fills-at-once', 'close-rests-then-fills'])
@pytest.mark.parametrize('when', ['before', 'after'])
def test_the_service_dying_at_any_call_of_a_close_never_sells_twice_and_loses_only_what_it_says(when, rests):
    """Every call the close makes to the trader, one death each (about a dozen), then a restart.

    Whatever the point: at most ONE close order ever exists, it is for the 140 the strategy
    owns, and the 100 manual shares are never touched. What becomes of the EXIT depends on
    how far it got, and there are exactly three cases:

    * not yet claimed in the journal - the request was only in the dead process's memory.
      Nothing was sent, the holding keeps its stop, and a later signal or bar asks again;
    * claimed - the exit completes after the restart with no further signal, whether or
      not the order had already been placed when the service died;
    * PINS TODAY'S BEHAVIOUR: proposed, and the approval never left the process. The close
      stays SUBMITTING for good: its proposal says a submission may have begun and the trader
      has no record that proves it did not, so nothing re-sends it - and the stop was
      cancelled before the close was proposed. The holding sits with no stop and no exit
      until an operator resolves the intent (`mmr strategies resolve-intent`). An entry in
      the same state is released by proof (its proposal is still PENDING); a close has no
      such proof today. Reported in the 2026-12 verification, not fixed here.
    """
    seen = collections.Counter()
    for index in range(40):
        outcome = _die_while_closing(index, when, rests)
        if outcome is None:
            break
        where = f'died {when} call {index} ({outcome.died_in})'
        assert outcome.violations == [], where
        assert len(outcome.closes) <= 1 and outcome.position in (100.0, 240.0), where
        claim = outcome.claim
        if claim is None:
            seen['not yet claimed'] += 1
            assert (outcome.held, outcome.position, outcome.closes, outcome.stops) == (140.0, 240.0, [], [140.0]), where
            assert outcome.pending == [('PROTECTIVE', 'WORKING')], where
        elif claim['status'] == 'SUBMITTING' and claim['payload'].get('proposal_id') and not outcome.sent:
            seen['approval never left'] += 1
            assert (outcome.held, outcome.position, outcome.closes) == (140.0, 240.0, []), where
            assert outcome.stops == [] and outcome.pending == [('CLOSE', 'SUBMITTING')], where
        else:
            seen['claimed'] += 1
            assert (outcome.held, outcome.position, outcome.closes) == (0.0, 100.0, [(140.0, 'Filled')]), where
            assert outcome.own_sells == [] and outcome.pending == [], where
    else:
        pytest.fail('the close never completed without dying: the enumeration did not end')
    assert index >= 10, 'the close made implausibly few calls: the enumeration is not looking at it'
    assert seen['not yet claimed'] >= 1 and seen['claimed'] >= 4, seen
    assert seen['approval never left'] == (1 if when == 'before' else 0), seen


def test_today_a_close_whose_approval_never_reached_the_trader_waits_for_an_operator(harness):
    """PINS TODAY'S BEHAVIOUR - the same state as "the approval never left the process" above,
    reached with nothing dying: the approve call gets no answer because the request never
    arrived (the trader service restarting, an RPC lost before receipt).

    The executor cannot tell that from a reply lost AFTER the order was placed, so it files
    the close UNKNOWN and waits for the trader's proof that nothing was sent - and the
    trader gives that proof only for an intent it has a record of (``retry_safe`` is false
    when it has none; trading_runtime.execution_snapshot). So the proof never comes. The
    stop was cancelled before the close was proposed and is not put back while a close is
    unresolved: the holding sits with NO stop and NO exit, through every management pass and
    every further SELL, until an operator resolves the intent. Then the request, which was
    never withdrawn, goes out once. Whether "no record at the trader" should release it by
    itself after a bounded wait is the owner's decision (2026-12 verification); what this
    test is for is that neither a second close nor a silent release appears unnoticed.
    """
    broker = harness.broker
    broker.hold_manual(ALPHA.conid, 100)
    _open_owned(harness)
    harness.clock.advance(60)
    broker.faults['approve'] = 'vanish'
    harness.sell(OWNER, ALPHA.conid)

    stuck, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
    assert stuck['status'] == 'UNKNOWN' and stuck['payload']['proposal_id'] and not stuck['payload'].get('order_ids')
    assert stuck['intent_id'] not in broker.claims, 'premise: the trader has no record of the request'
    assert broker.working_stops(OWNER, ALPHA.conid) == [], 'premise: the stop went before the close was proposed'

    for _ in range(6):
        harness.clock.advance(301)
        harness.manage()
    harness.clock.advance(61)
    harness.sell(OWNER, ALPHA.conid)            # the strategy asks again
    harness.manage()

    waiting, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
    assert (waiting['intent_id'], waiting['status']) == (stuck['intent_id'], 'UNKNOWN')
    assert broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency')) == []
    assert broker.approve_calls == [(100, False), (101, False)], 'nothing was sent a second time'
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.position(ALPHA.conid) == 240
    assert _own_sells(harness) == [], 'and no stop is put back meanwhile'
    assert harness.executor.status_metrics()['unprotected_positions'] == 1

    # What releases it today: `mmr strategies resolve-intent` (refused while IB shows an order for it).
    harness.executor.resolve_execution_intent(stuck['intent_id'], 'checked at IB: no order carries this intent')
    harness.drain()

    sold, = broker.placed(owner=OWNER, action='SELL', kinds=('close',))
    assert sold['totalQuantity'] == 140 and sold['status'] == 'Filled'
    assert harness.holding(OWNER, ALPHA.conid) is None and _statuses(harness) == ['CLOSED']
    assert broker.position(ALPHA.conid) == 100, 'the manual shares are not the strategy\'s to sell'
    assert broker.violations == []


def test_a_reply_that_does_not_say_a_retry_is_safe_is_not_proof_that_nothing_was_sent(harness):
    """The twin of the position read that does not say it is complete. The close below got no
    answer from the trader, and what releases a second attempt is the trader's statement that
    the first sent nothing (``retry_safe``). A reply WITHOUT that key - an older trader build,
    a new adapter - states nothing, and re-sending on it is a second submission of an order
    whose outcome the executor does not know.

    Every fake in the suite sends the key, so its fail-closed default could be flipped and no
    test of this package noticed (2026-12-11 review; pre-existing
    tests/test_execution_exit_handoff.py does, across a restart).
    """
    broker = harness.broker
    _open_owned(harness)
    harness.clock.advance(60)
    broker.faults['approve'] = 'vanish'
    harness.sell(OWNER, ALPHA.conid)
    stuck, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
    assert stuck['status'] == 'UNKNOWN' and stuck['payload']['proposal_id'] and not stuck['payload'].get('order_ids')
    answer = broker.execution_snapshot

    def without_the_proof(intent_id='', order_ids=None):
        reply = answer(intent_id=intent_id, order_ids=order_ids)
        del reply['retry_safe']
        return reply

    broker.execution_snapshot = without_the_proof
    for _ in range(3):
        harness.clock.advance(301)
        harness.manage()

    waiting, = harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
    assert (waiting['intent_id'], waiting['status']) == (stuck['intent_id'], 'UNKNOWN')
    assert broker.approve_calls == [(100, False), (101, False)], 'the close was sent again without proof'
    assert broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency')) == []
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.position(ALPHA.conid) == 140
    assert broker.violations == []


def test_a_reduction_recovered_from_the_broker_is_not_sent_again_while_the_trader_cannot_answer_for_it(monkeypatch):
    """The emergency reduction is at the broker; the executor learns of it from the
    account-wide order list, by reference alone (order id 0), and the trader's intent-scoped
    read - the one that would say how much of it has filled and whether it was ever sent -
    does not answer. The recovered close then has no order id, no proposal and no fill checkpoint:
    nothing but the fact that it was recovered from a broker order says "this was sent". That
    fact is enough. It is not submitted again while the trader cannot answer for it, and when
    the trader can, the answer is that an order exists.

    Without the disaster stop (``MMR_PROTECTIVE_STOP_PCT=0``), so that the stop's own
    unanswered read is not what holds the second submission back. Treating a recovered
    reduction like a claim that never proposed anything passed every test of this package
    (2026-12-11 review; pre-existing tests/test_restored_emergency_working_reservation.py pins
    it on the native stack).
    """
    with ExecutorHarness(protective_pct='0') as harness:
        broker = harness.broker
        broker.hold_manual(ALPHA.conid, 100)
        _open_owned(harness)
        assert broker.working_stops(OWNER, ALPHA.conid) == [], 'premise: no disaster stop in this configuration'
        broker.fill_next = 0                    # the reduction is accepted and rests unfilled
        _fault_the_durable_close_once(harness, monkeypatch)
        harness.clock.advance(60)
        harness.sell(OWNER, ALPHA.conid)
        broker.fill_next = None
        emergency, = broker.placed(owner=OWNER, kinds=('emergency',))
        order_id, identity = emergency['orderId'], emergency['clientIntentId']
        broker.report_by_reference_only(order_id)
        answer = broker.execution_snapshot
        unanswered = []

        def intent_scoped_reads_get_no_answer(intent_id='', order_ids=None):
            if intent_id:
                unanswered.append(intent_id)
                raise ConnectionError('intent-scoped read: no answer from the trader')
            return answer(intent_id=intent_id, order_ids=order_ids)

        broker.execution_snapshot = intent_scoped_reads_get_no_answer
        approvals, proposals = list(broker.approve_calls), len(broker.propose_calls)

        for _ in range(3):
            harness.clock.advance(5)
            harness.manage()

        recovered, = [row for row in harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE')
                      if row['intent_id'] == identity]
        assert identity in unanswered, 'premise: the executor did ask the trader about the recovered intent'
        assert recovered['status'] not in ('FILLED', 'CANCELLED', 'REJECTED', 'RESOLVED')
        assert not recovered['payload'].get('order_ids') and not recovered['payload'].get('proposal_id')
        assert 'cumulative_filled' not in recovered['payload'], (
            'premise: nothing about this order has been read yet - only that it exists')
        assert broker.approve_calls == approvals and len(broker.propose_calls) == proposals, (
            'the recovered reduction was proposed or submitted again')
        assert [row['permId'] for row in broker.placed(owner=OWNER, action='SELL')] == [emergency['permId']]
        assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.position(ALPHA.conid) == 240
        assert broker.violations == []

        # The trader answers again and the market reaches the one order: that was the exit.
        broker.execution_snapshot = answer
        assert broker.fill(order_id) == 140
        harness.manage()

        assert harness.holding(OWNER, ALPHA.conid) is None and _statuses(harness) == ['CLOSED']
        assert broker.position(ALPHA.conid) == 100, 'the manual shares are not the strategy\'s to sell'
        assert [row['permId'] for row in broker.placed(owner=OWNER, action='SELL')] == [emergency['permId']]
        assert broker.approve_calls == approvals and broker.violations == []


@pytest.mark.parametrize('unanswered', ['the request never reached the trader',
                                        'the trader refused it, and its replies carry no retry proof'])
def test_an_emergency_reduction_nobody_can_account_for_is_not_asked_for_again_and_the_exit_is_handed_back(
        harness, monkeypatch, unanswered):
    """The journal-independent path asked the trader for a reduction ONCE and has nothing to
    show for it: no order at the broker, and no statement from the trader that none was sent -
    it has no record of the request, or it is a build whose replies do not carry
    ``retry_safe``. Two things then hold together:

    * the reduction is not asked for a second time - an order might still appear, and the
      durable close stands back for as long as that attempt is unaccounted for, leaving the
      holding behind its stop;
    * the exit is not lost - that wait is bounded (two minutes), and when it is over the
      durable close takes the exit, cancels the stop then and not before, and sells the 140
      once. The 100 manual shares stay.

    The same fail-closed default as two tests up, read by the other path. Flipping it THERE
    passed every test of this package and all 96 pre-existing test files that reach the
    executor (measured while closing the 2026-12-11 review).
    """
    broker = harness.broker
    broker.hold_manual(ALPHA.conid, 100)
    _open_owned(harness)
    stop, = broker.working_stops(OWNER, ALPHA.conid)
    _fault_the_durable_close_once(harness, monkeypatch)
    if unanswered == 'the request never reached the trader':
        broker.faults['emergency'] = 'vanish'
    else:
        broker.faults['emergency'] = 'refuse'
        answer = broker.execution_snapshot

        def without_the_proof(intent_id='', order_ids=None):
            reply = answer(intent_id=intent_id, order_ids=order_ids)
            del reply['retry_safe']
            return reply

        broker.execution_snapshot = without_the_proof
    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)
    asked, = broker.emergency_calls
    assert (asked['con_id'], asked['quantity'], asked['strategy_name']) == (ALPHA.conid, 140, OWNER)
    assert broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency')) == [], 'premise: nothing was placed'

    for _ in range(5):                          # 100 of the 120 seconds the attempt is given
        harness.clock.advance(20)
        harness.manage()

    assert broker.emergency_calls == [asked], 'the reduction was asked for again without proof that the first sent nothing'
    assert broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency')) == [], (
        'a second submitter went ahead while the first attempt was unaccounted for')
    assert _own_sells(harness) == [stop], 'and the holding keeps its stop meanwhile'
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.position(ALPHA.conid) == 240

    harness.clock.advance(30)                   # the two minutes are over
    harness.manage()

    assert [(broker.fact(row)['kind'], row['totalQuantity'], row['status'])
            for row in broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency'))] \
        == [('close', 140, 'Filled')], 'the exit was not handed back to the durable close'
    assert broker.emergency_calls == [asked]
    assert harness.holding(OWNER, ALPHA.conid) is None and _statuses(harness) == ['CLOSED']
    assert broker.position(ALPHA.conid) == 100, 'the manual shares are not the strategy\'s to sell'
    assert _own_sells(harness) == [] and broker.violations == []


def test_today_an_exit_whose_emergency_request_never_reached_the_trader_is_left_to_the_next_signal(harness):
    """PINS TODAY'S BEHAVIOUR - the intended outcome is the owner's to state.

    The same lost request, with the journal DOWN when the strategy says SELL - which is when
    the journal-independent path is taken in earnest. Now there is no durable close to hand
    the exit back to: there was no journal to write one in. The executor does not ask the
    trader again (above), and when the journal is back nothing else asks either. The holding
    stays open - behind its stop, which is the difference from the close whose approval never
    arrived - through every management pass, until the strategy says SELL again; a strategy
    that signals an exit once has, in effect, lost it.

    The unanswered request also stays on the executor's books, in memory, where no operator
    command reaches it (``resolve-intent`` works on journal rows), and reserves the instrument:
    after the exit has completed, every new entry of this strategy in it is refused until the
    strategy service is restarted. Whether an attempt the trader has no record of should be
    released after a bounded wait - as the durable close is released from waiting for it - is
    the owner's decision; this test is there so that neither a second reduction nor a silent
    release appears unnoticed. Found while closing the 2026-12-11 review; reported, not fixed.
    """
    broker = harness.broker
    _open_owned(harness)
    stop, = broker.working_stops(OWNER, ALPHA.conid)
    harness.clock.advance(60)
    harness.break_journal()                     # the SELL takes the journal-independent path...
    broker.faults['emergency'] = 'vanish'       # ...and its one request never reaches the trader
    harness.sell(OWNER, ALPHA.conid)
    harness.mend_journal()
    asked, = broker.emergency_calls
    assert asked['client_intent_id'] not in broker.claims, 'premise: the trader has no record of the request'
    assert harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE') == [], 'premise: no durable close exists'

    for _ in range(6):
        harness.clock.advance(61)
        harness.manage()

    assert broker.emergency_calls == [asked], 'the reduction was asked for again without proof'
    assert broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency')) == []
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140 and broker.position(ALPHA.conid) == 140
    assert _own_sells(harness) == [stop], 'the holding is behind its stop all the while'
    assert harness.executor.status_metrics()['emergency_exit_intents'] == 1

    harness.clock.advance(61)
    harness.sell(OWNER, ALPHA.conid)            # the strategy asks again: this is what completes the exit

    assert [(broker.fact(row)['kind'], row['totalQuantity'], row['status'])
            for row in broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency'))] \
        == [('close', 140, 'Filled')]
    assert harness.holding(OWNER, ALPHA.conid) is None and broker.position(ALPHA.conid) == 0
    assert broker.emergency_calls == [asked] and _own_sells(harness) == []

    harness.clock.advance(600)
    harness.buy(OWNER, ALPHA.conid, 140)        # ten minutes later the strategy wants back in
    assert len(broker.placed(owner=OWNER, action='BUY')) == 1, 'today: refused while the old request is on the books'
    assert harness.executor.status_metrics()['emergency_exit_intents'] == 1
    harness.restart()                           # what releases it today
    harness.clock.advance(61)
    harness.buy(OWNER, ALPHA.conid, 140)
    assert len(broker.placed(owner=OWNER, action='BUY')) == 2 and harness.holding(OWNER, ALPHA.conid)['quantity'] == 140
    assert broker.violations == []


# ---------------------------------------------------------------------------
# Two strategies, two instruments: one holding's exit touches nothing else.
# ---------------------------------------------------------------------------

def test_closing_one_holding_leaves_the_other_strategy_and_the_other_instrument_alone(harness):
    broker = harness.broker
    _open_owned(harness, 140, OWNER, ALPHA)
    _open_owned(harness, 30, OTHER, ALPHA)
    _open_owned(harness, 16, OWNER, BRAVO)
    assert broker.position(ALPHA.conid) == 170 and broker.position(BRAVO.conid) == 16
    before = {(row['orderRef'], row['conId']): (broker.remainder(row), row['auxPrice'])
              for row in broker.working_stops()}
    assert before == {(OWNER, ALPHA.conid): (140, 92.0), (OTHER, ALPHA.conid): (30, 92.0),
                      (OWNER, BRAVO.conid): (16, 34.27)}

    harness.clock.advance(60)
    harness.sell(OWNER, ALPHA.conid)

    sold, = broker.placed(action='SELL', kinds=('close',))
    assert (sold['orderRef'], sold['conId'], sold['totalQuantity']) == (OWNER, ALPHA.conid, 140)
    assert broker.position(ALPHA.conid) == 30 and broker.position(BRAVO.conid) == 16
    assert harness.holding(OWNER, ALPHA.conid) is None
    assert harness.holding(OTHER, ALPHA.conid)['quantity'] == 30
    assert harness.holding(OWNER, BRAVO.conid)['quantity'] == 16
    after = {(row['orderRef'], row['conId']): (broker.remainder(row), row['auxPrice'])
             for row in broker.working_stops()}
    assert after == {key: value for key, value in before.items() if key != (OWNER, ALPHA.conid)}
    assert broker.violations == []


# The test above closes a holding whose order fills at once: no close is ever IN FLIGHT beside
# another holding. Below, one is - and it is that holding's business alone. "The other
# holding" is the same strategy's holding of the other instrument, or the other strategy's
# shares of the same instrument: an executor that looks for unresolved closes by strategy
# alone, or by instrument alone, fails one of the two.
ELSEWHERE = {'the same strategy, another instrument': (OWNER, BRAVO),
             'another strategy, the same instrument': (OTHER, ALPHA)}


def _two_holdings_and_the_other_ones_close_unresolved(harness, elsewhere, state='accepted and resting'):
    """OWNER holds 24 of ALPHA; the other holding (16 shares) has asked for its exit, and that
    close is unresolved: accepted and resting unfilled (a market order sent after the close is
    held by IB until the next open), or sent into a silence only an operator can end. Returns
    (the other holding's key, its close as the journal has it, its close orders at the broker)."""
    broker = harness.broker
    strategy, instrument = ELSEWHERE[elsewhere]
    _open_owned(harness, 24, OWNER, ALPHA)
    _open_owned(harness, 16, strategy, instrument)
    harness.clock.advance(60)
    if state == 'accepted and resting':
        broker.fill_next = 0
    else:
        broker.faults['approve'] = 'vanish'
    harness.sell(strategy, instrument.conid)
    broker.fill_next = None
    unresolved, = harness.intents(strategy=strategy, conid=instrument.conid, kind='CLOSE', active=True)
    resting = broker.working_closes(strategy, instrument.conid)
    assert (unresolved['status'], len(resting)) == (
        ('WORKING', 1) if state == 'accepted and resting' else ('UNKNOWN', 0)), 'premise: the other close is unresolved'
    assert harness.holding(strategy, instrument.conid)['quantity'] == 16
    return (strategy, instrument.conid), unresolved, resting


def _the_other_holding_is_as_it_was(harness, key, unresolved, resting):
    still, = harness.intents(strategy=key[0], conid=key[1], kind='CLOSE', active=True)
    assert (still['intent_id'], still['status'], still['payload'].get('order_ids')) \
        == (unresolved['intent_id'], unresolved['status'], unresolved['payload'].get('order_ids'))
    assert harness.broker.working_closes(*key) == resting and all(row['filled'] == 0 for row in resting)
    assert harness.holding(*key)['quantity'] == 16 and harness.broker.owned_by(*key) == 16
    assert len(harness.broker.placed(owner=key[0], conid=key[1], action='SELL', kinds=('close', 'emergency'))) == len(resting)


@pytest.mark.parametrize('state', ['accepted and resting', 'its approval never reached the trader'])
@pytest.mark.parametrize('elsewhere', sorted(ELSEWHERE))
def test_an_unresolved_close_of_another_holding_does_not_hold_this_exit_back(harness, elsewhere, state):
    """This holding's exit goes out at once, for its own 24, whatever the other holding's close
    is waiting for.

    If it waited instead, it would wait for as long as the other close does - and a close the
    trader never answered waits for an operator (pinned above): one stuck exit would hold
    every other exit of the strategy, or of the instrument, with it. An executor that looked
    for a competing close by strategy alone passed every test of this package, both lifecycle
    profiles and the 96 pre-existing files that reach it (2026-12-11 review): the only close
    beside another holding in any of them filled before anything looked.
    """
    broker = harness.broker
    key, unresolved, resting = _two_holdings_and_the_other_ones_close_unresolved(harness, elsewhere, state)
    before = broker.position(ALPHA.conid)

    harness.clock.advance(5)
    harness.sell(OWNER, ALPHA.conid)

    assert [(row['totalQuantity'], row['status'])
            for row in broker.placed(owner=OWNER, conid=ALPHA.conid, action='SELL', kinds=('close',))] \
        == [(24, 'Filled')], 'the exit was held back, or was not for its own shares'
    assert harness.holding(OWNER, ALPHA.conid) is None and broker.position(ALPHA.conid) == before - 24
    assert harness.intents(strategy=OWNER, conid=ALPHA.conid, kind='CLOSE', active=True) == []
    assert _own_sells(harness) == []
    _the_other_holding_is_as_it_was(harness, key, unresolved, resting)
    assert broker.violations == []


@pytest.mark.parametrize('elsewhere', sorted(ELSEWHERE))
def test_the_rest_of_an_exit_is_asked_for_again_whatever_another_holdings_close_is_doing(harness, elsewhere):
    """This holding's close fills 9 of its 24 and the broker then ends the order. The exit
    was not fulfilled: the other 15 are asked for again, by the next management pass - not
    once the other holding's resting close has gone. (Pre-existing
    tests/test_execution_close_lifetime_contract_gaps.py pins both halves with a hand-made
    journal row for the other close and nothing at the broker; here it is a resting order.)"""
    broker = harness.broker
    key, unresolved, resting = _two_holdings_and_the_other_ones_close_unresolved(harness, elsewhere)
    before = broker.position(ALPHA.conid)
    broker.fill_next = 9                        # this holding's close fills 9 and rests
    harness.clock.advance(5)
    harness.sell(OWNER, ALPHA.conid)
    broker.fill_next = None
    first, = broker.working_closes(OWNER, ALPHA.conid)
    assert (first['totalQuantity'], first['filled']) == (24, 9)
    broker.broker_cancels(first['orderId'])     # the broker ends it: 15 are still held

    harness.manage()

    closes = broker.placed(owner=OWNER, conid=ALPHA.conid, action='SELL', kinds=('close',))
    assert [(row['totalQuantity'], row['filled'], row['status']) for row in closes] \
        == [(24, 9, 'Cancelled'), (15, 15, 'Filled')], 'the rest of the exit is still waiting'
    assert harness.holding(OWNER, ALPHA.conid) is None and broker.position(ALPHA.conid) == before - 24
    _the_other_holding_is_as_it_was(harness, key, unresolved, resting)
    assert broker.violations == []


@pytest.mark.parametrize('elsewhere', sorted(ELSEWHERE))
def test_a_holdings_stop_is_put_back_whatever_another_holdings_close_is_doing(harness, elsewhere):
    """The broker ends this holding's stop. Nothing is closing THIS holding, so the next
    management pass protects it again - a close in flight for another holding does not leave
    this one without its stop for as long as that close rests. (Pre-existing
    tests/test_auto_executor.py pins both halves on the native stack, with a close that has
    been claimed and not yet advanced; here it is a resting order.)"""
    broker = harness.broker
    key, unresolved, resting = _two_holdings_and_the_other_ones_close_unresolved(harness, elsewhere)
    stop, = broker.working_stops(OWNER, ALPHA.conid)
    broker.broker_cancels(stop['orderId'])      # the broker ends this holding's stop
    harness.clock.advance(5)

    harness.manage()

    replacement, = broker.working_stops(OWNER, ALPHA.conid)
    assert replacement['orderId'] != stop['orderId'] and broker.remainder(replacement) == 24
    assert 0 < replacement['auxPrice'] < ALPHA.price
    assert harness.holding(OWNER, ALPHA.conid)['protective_order_id'] == replacement['orderId']
    _the_other_holding_is_as_it_was(harness, key, unresolved, resting)
    assert broker.violations == []


@pytest.fixture
@_premises('an exit deferred inside the gap between a fill and its position report')
def exit_deferred_while_its_position_report_trailed(harness):
    """Two strategies hold one instrument. OTHER's entry has just filled; IB has reported the
    execution and not yet the position it creates (0.38 s on 2026-12-09), so the account the
    executor reads still shows OWNER's 7 shares - every one of them reserved by OWNER's own
    stop. OTHER's SELL arrives inside that gap and is deferred, nothing sent: every share the
    account is seen to hold is already spoken for."""
    broker = harness.broker
    _open_owned(harness, 7)
    owners_stop, = broker.working_stops(OWNER, ALPHA.conid)
    harness.clock.advance(20)
    broker.report_lag = True
    _open_owned(harness, 140, strategy=OTHER)
    broker.report_lag = False
    harness.clock.advance(5)
    harness.sell(OTHER, ALPHA.conid)
    waiting, = harness.intents(strategy=OTHER, conid=ALPHA.conid, kind='CLOSE', active=True)
    assert waiting['status'] == 'WAITING', waiting
    assert f"[{owners_stop['orderId']} (owner {OWNER})]" in waiting['payload']['deferred_reason']
    assert broker.placed(owner=OTHER, action='SELL', kinds=('close',)) == [], 'premise: nothing was sent'
    return owners_stop


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason="NEW (found by WP-12's lifecycle machine, no BUG number yet): an exit deferred "
                          "while its own position report trailed waits for as long as ANOTHER "
                          "strategy's stop on the instrument keeps working, although the account "
                          "now holds the shares")
def test_an_exit_deferred_while_its_position_report_trailed_goes_out_once_it_has_arrived(
        harness, exit_deferred_while_its_position_report_trailed):
    """The report arrives a moment later: the account holds 147 and OWNER's stop reserves 7 of
    them. Neither time (every deferral backoff, many times over) nor a fresh SELL is allowed to
    leave the exit waiting for OWNER to give up a stop that has nothing to do with it."""
    broker, owners_stop = harness.broker, exit_deferred_while_its_position_report_trailed
    broker.deliver_position_reports()
    with _premises('the position report has arrived'):
        assert broker.position(ALPHA.conid) == 147
    for _ in range(6):
        harness.clock.advance(301)
        harness.manage()
    harness.clock.advance(61)
    harness.sell(OTHER, ALPHA.conid)
    harness.manage()

    assert harness.holding(OTHER, ALPHA.conid) is None, (
        f"an exit was asked for and {OTHER} still holds 140: the close waits on order "
        f"{owners_stop['orderId']}, the stop of {OWNER}'s own 7 shares")
    assert broker.position(ALPHA.conid) == 7 and harness.holding(OWNER, ALPHA.conid)['quantity'] == 7
    assert broker.working_stops(OWNER, ALPHA.conid) == [owners_stop]
    assert broker.violations == []


def test_a_deferred_exit_goes_out_once_the_order_it_was_deferred_behind_is_gone(
        harness, exit_deferred_while_its_position_report_trailed):
    """The control of the case above, true today and after its fix: the deferred request is
    not lost. What releases it today is the order id it named ceasing to work (here the broker
    ends OWNER's stop, and OWNER's holding is given a new one)."""
    broker, owners_stop = harness.broker, exit_deferred_while_its_position_report_trailed
    broker.deliver_position_reports()
    broker.broker_cancels(owners_stop['orderId'])
    for _ in range(3):
        harness.clock.advance(301)
        harness.manage()

    sold, = broker.placed(owner=OTHER, action='SELL', kinds=('close',))
    assert sold['totalQuantity'] == 140 and harness.holding(OTHER, ALPHA.conid) is None
    assert broker.position(ALPHA.conid) == 7 and harness.holding(OWNER, ALPHA.conid)['quantity'] == 7
    replacement, = broker.working_stops(OWNER, ALPHA.conid)
    assert replacement['orderId'] != owners_stop['orderId'] and broker.remainder(replacement) == 7
    assert broker.violations == []


def test_a_deferred_exit_is_released_by_the_order_it_named_whatever_else_that_owner_has_working_since(
        harness, exit_deferred_while_its_position_report_trailed):
    """What the control above cannot tell apart: "the order the deferral named is gone" and
    "the other strategy has nothing working any more". There the exit goes out in the very
    pass that replaces OWNER's stop. Here the replacement is already working while the
    deferral is still inside its first backoff step - and when the step is over the exit goes
    out all the same. The deferral named ONE order and that order is gone; the new stop
    reserves 7 of the 147 the account holds.

    Waiting for ANY working SELL of another owner would never end: a protected holding always
    has one. That wrong implementation passed every test of this package and the 96
    pre-existing files that reach the executor (2026-12-11 review).
    """
    broker, owners_stop = harness.broker, exit_deferred_while_its_position_report_trailed
    broker.deliver_position_reports()
    broker.broker_cancels(owners_stop['orderId'])
    harness.clock.advance(1)                    # well inside the deferral's first backoff step
    harness.manage()
    replacement, = broker.working_stops(OWNER, ALPHA.conid)
    assert replacement['orderId'] != owners_stop['orderId'] and broker.remainder(replacement) == 7, (
        'premise: OWNER has a NEW stop working on the instrument')
    assert broker.placed(owner=OTHER, action='SELL', kinds=('close',)) == [] \
        and harness.holding(OTHER, ALPHA.conid)['quantity'] == 140, 'premise: the exit is still waiting out its backoff'

    harness.clock.advance(301)                  # longer than every backoff step
    harness.manage()

    assert [(row['totalQuantity'], row['status']) for row in broker.placed(owner=OTHER, action='SELL', kinds=('close',))] \
        == [(140, 'Filled')], f"the exit waits for order {replacement['orderId']}, which its deferral never named"
    assert harness.holding(OTHER, ALPHA.conid) is None
    assert broker.position(ALPHA.conid) == 7 and harness.holding(OWNER, ALPHA.conid)['quantity'] == 7
    assert broker.working_stops(OWNER, ALPHA.conid) == [replacement]
    assert broker.violations == []


# ---------------------------------------------------------------------------
# The stop follows the account, not the attribution.
# ---------------------------------------------------------------------------

def test_a_stop_never_covers_more_than_the_account_holds_when_the_executor_attributes_more(harness):
    """Part of a position is sold outside. Nothing tells the executor whose shares went, so it
    goes on attributing all 140 (documented: external trading can require ownership
    reconciliation). What it may not do is ask for a SELL the account does not hold: the stop
    is cut to what is left, and cut again when the stop itself has sold some of that.

    The lifecycle machine's long run reported exactly this state as an oversell (a stop for
    53 on an account holding 7) - wrongly: its model was still showing the executor a
    position report from before the stop had fired. The model was corrected; this is the
    executor's side of it, which was right."""
    broker = harness.broker
    _open_owned(harness)
    first, = broker.working_stops(OWNER, ALPHA.conid)
    assert broker.remainder(first) == 140

    harness.clock.advance(3600)
    broker.external_sell(ALPHA.conid, 100)      # the operator sells 100 of them in TWS
    harness.manage()

    second, = broker.working_stops(OWNER, ALPHA.conid)
    assert broker.remainder(second) == 40 and first['status'] == 'Cancelled'
    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140, 'premise: the attribution is unchanged'

    broker.fill(second['orderId'], 25)          # the stop triggers and 25 of the 40 trade
    assert broker.position(ALPHA.conid) == 15
    harness.manage()

    assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 115
    assert sum(broker.remainder(stop) for stop in broker.working_stops(OWNER, ALPHA.conid)) == 15
    assert broker.placed(owner=OWNER, action='SELL', kinds=('close', 'emergency')) == []
    assert broker.violations == []


# ---------------------------------------------------------------------------
# BUG-54: a disaster stop that cannot be priced.
# ---------------------------------------------------------------------------

class _Heard(logging.Handler):
    """Every record the executor's own logger emits, kept as (level, message)."""

    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append((record.levelno, record.getMessage()))


@_premises('a priced holding, and what an operator is told about its protection')
def _protection_seen(pct, price):
    """A priced holding under a given stop percentage, after three management passes: its
    working stops, and every WARNING-or-louder line of the executor that mentions protection."""
    heard = _Heard()
    executor_log = auto_executor_module.logging
    executor_log.addHandler(heard)
    try:
        with ExecutorHarness(protective_pct=pct, quiet=False) as harness:
            harness.broker.instruments[ALPHA.conid] = ALPHA._replace(price=price)
            held = _open_owned(harness)
            for _ in range(3):
                harness.manage()
            stops = harness.broker.working_stops(OWNER, ALPHA.conid)
            assert harness.holding(OWNER, ALPHA.conid)['quantity'] == 140
            assert harness.broker.position(ALPHA.conid) == 140
    finally:
        executor_log.removeHandler(heard)
    # The holding is real and its cost is known: nothing about it is "pending".
    assert held['cost_evaluable'] and held['avg_cost'] == price
    assert any('OPENED' in message for _level, message in heard.records), 'premise: the executor is being heard'
    # ...and a stop that IS working is the disaster stop: one order, the whole holding, strictly
    # between zero and the entry. (Stated here so that a wrong stop can never pass for BUG-54.)
    assert len(stops) <= 1 and all(
        (stop['orderType'], stop['action'], stop['totalQuantity']) == ('STP', 'SELL', 140)
        and 0 < stop['auxPrice'] < price for stop in stops), stops
    warnings = [message for level, message in heard.records
                if level >= logging.WARNING and any(word in message.lower() for word in ('protect', 'stop'))]
    return SimpleNamespace(price=price, stops=stops, warnings=warnings)


@pytest.fixture
def protection_seen_by_an_operator(request):
    return _protection_seen(*request.param)


@pytest.mark.parametrize('protection_seen_by_an_operator', [('8', 100.0), ('99', 100.0), ('8', 0.02)],
                         ids=['default', 'ninety-nine-percent', 'two-cent-entry'], indirect=True)
def test_a_holding_whose_stop_can_be_priced_has_one(protection_seen_by_an_operator):
    seen = protection_seen_by_an_operator
    stop, = seen.stops
    assert stop['totalQuantity'] == 140 and 0 < stop['auxPrice'] < seen.price
    assert stop['orderType'] == 'STP' and stop['action'] == 'SELL'


@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-54: when no stop price strictly between 0 and the entry exists the '
                          'executor places nothing and logs nothing - the only dead-feed protection '
                          'is silently absent')
@pytest.mark.parametrize('protection_seen_by_an_operator', [('100', 100.0), ('150', 100.0), ('8', 0.0101)],
                         ids=['hundred-percent', 'above-hundred-percent', 'sub-cent-stop'], indirect=True)
def test_a_holding_without_a_stop_says_why(protection_seen_by_an_operator):
    """For a holding with a readable quantity and cost: a stop, or a WARNING naming why none can be."""
    seen = protection_seen_by_an_operator
    assert seen.stops or seen.warnings, 'no disaster stop and not a word about it at WARNING or above'


# No shrinking: the failure is expected, so the smallest example of it buys nothing and cost
# 14 s on every run of this file (and of every mutant that reaches the executor).
@pytest.mark.xfail(strict=True, raises=AssertionError,
                   reason='BUG-54: when no stop price strictly between 0 and the entry exists the '
                          'executor places nothing and logs nothing')
@settings(max_examples=20, derandomize=True, deadline=None, database=None, phases=[Phase.generate],
          suppress_health_check=[HealthCheck.too_slow])
@given(pct=st.one_of(st.integers(1, 99), st.integers(100, 250)).map(str),
       price=st.sampled_from([0.0101, 0.02, 1.37, 37.25, 100.0, 4810.5]))
def test_for_any_stop_percentage_and_entry_price_a_holding_has_a_stop_or_says_why(pct, price):
    """The same statement over every configured percentage and a spread of entry prices.
    (That a stop which IS placed protects the holding is a premise of ``_protection_seen``.)"""
    seen = _protection_seen(pct, price)
    assert seen.stops or seen.warnings, f'pct={pct} entry={price}: no disaster stop and not a word about it'
