"""How much the emergency reduction asks the trader to sell.

When the executor's own journal cannot carry an exit (a storage fault, a read
that fails mid-close) the exit is not dropped: it goes out through a
journal-independent, reduce-only endpoint. Its size is computed from what is in
memory - the last published holding, plus opening fills and minus reducing
fills the broker shows beyond the published checkpoints - and then clamped to
the live broker position.

That clamp is what stands between an emergency exit and a short. It is the
proven ``reducible_quantity``, but until this file every test of it on this
path had the broker flat or absent: a clamp applied ONLY when the broker holds
nothing passed all of them. The partial case is the one that happens - eighty
of 140 shares sold by hand, a stop that part-filled unseen - and asking for 140
against 60 at the broker sells 80 shares nobody owns.

Also pinned: a durable close the trader DEFERRED (nothing was sent for it) does
not block the emergency reduction. That branch had no test at all.

Real executor, real state store and intent journal; the snapshot-bearing fake
SDK plays the broker and a recorder plays the reduce-only endpoint (it records
the request and answers UNKNOWN, so no fill is invented). Written before the
sizing moved into ``trader/trading/emergency_quantity.py``; it must read the
same after.
"""
import itertools
import math

import pandas as pd
import pytest

from test_emergency_retry_restoration_contract import (  # noqa: F401  (retry_owner is a fixture)
    pending_add, remember, retry_owner,
)
from test_execution_recovery import recovery  # noqa: F401  (the fixture retry_owner is built on)
from test_intent_support import CONID, OWNER, FakeResult, SnapshotSDK, TS, build_executor, make_work, open_owned
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutionError


def _endpoint(sdk):
    """The journal-independent reduce-only endpoint: records, never fills."""
    calls = []

    def emergency_close_position(**kwargs):
        calls.append(kwargs)
        return FakeResult(ok=False, error='UNKNOWN: acknowledgement lost')

    sdk.emergency_close_position = emergency_close_position
    return calls


def _sell_through_a_faulting_journal(executor, monkeypatch):
    """A SELL whose durable close faults once, so the emergency path takes over."""
    read = executor._position_snapshot
    state = dict(fail=True)

    def faulting():
        if state['fail']:
            state['fail'] = False
            raise RuntimeError('positions read failed mid-close')
        return read()

    monkeypatch.setattr(executor, '_position_snapshot', faulting)
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))


def _emergency(tmp_path, monkeypatch, *, attributed=140, broker):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor, attributed)
    calls = _endpoint(sdk)
    if broker is None:
        sdk.broker.pop(CONID)
    else:
        sdk.broker[CONID] = broker
    _sell_through_a_faulting_journal(executor, monkeypatch)
    return executor, sdk, calls


@pytest.mark.parametrize('broker,asked', [
    (60.0, 60.0),        # 80 of the 140 were sold outside the executor
    (139.0, 139.0),
    (0.5, 0.5),          # a fractional remainder is still a remainder
    (60.25, 60.25),
    (140.0, 140.0),
    (200.0, 140.0),      # 60 manual shares in the same instrument are not ours to sell
    (1e9, 140.0),
])
def test_the_emergency_reduction_is_cut_to_what_the_broker_holds_and_to_what_is_owned(
        tmp_path, monkeypatch, broker, asked):
    executor, sdk, calls = _emergency(tmp_path, monkeypatch, broker=broker)

    request, = calls
    assert request['quantity'] == asked
    assert request['quantity'] <= broker and request['quantity'] <= 140
    assert (request['con_id'], request['strategy_name']) == (CONID, OWNER)
    assert request['client_intent_id'].startswith('emergency-')
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140, 'attribution waits for a real fill'


@pytest.mark.parametrize('broker', [0.0, -50.0, None, float('nan'), float('inf'), float('-inf')],
                         ids=['flat', 'short', 'absent', 'nan', 'inf', '-inf'])
def test_nothing_is_asked_for_when_the_broker_holds_nothing_reducible_or_readable(tmp_path, monkeypatch, broker):
    executor, sdk, calls = _emergency(tmp_path, monkeypatch, broker=broker)
    assert calls == []
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140
    assert executor.status_metrics()['emergency_exit_intents'] == 1, 'the exit request is kept, not dropped'


def test_one_attempt_is_not_repeated_without_the_traders_proof(tmp_path, monkeypatch):
    executor, sdk, calls = _emergency(tmp_path, monkeypatch, broker=60.0)
    assert [call['quantity'] for call in calls] == [60.0]
    for _ in range(3):
        executor._snapshot_cache = None
        executor._retry_emergency_exits()
    assert [call['quantity'] for call in calls] == [60.0]


# -- fills the published holding has not caught up with, with manual shares in the book --------------

@pytest.mark.parametrize('retry_owner', [60], indirect=True)
@pytest.mark.parametrize('broker,asked', [(160.0, 60.0), (45.0, 45.0), (60.0, 60.0), (59.0, 59.0)])
def test_an_unseen_opening_fill_is_included_and_still_clamped(retry_owner, broker, asked):
    """Published: 40 of a BUY 60 (100 manual shares beside it). The broker then
    reports the BUY filled: 20 more are owned although nothing is published."""
    ctx = retry_owner
    remember(ctx, timer=True)
    ctx.sdk.accepted[0].update(filled=60, status='Filled')
    ctx.sdk.broker[CONID] = broker
    ctx.executor._snapshot_cache = None

    ctx.executor._retry_emergency_exits()

    assert [call['quantity'] for call in ctx.calls] == [asked]
    assert ctx.executor.state.open_position(OWNER, CONID)['quantity'] == 40, 'the view is not rewritten here'
    assert ctx.faults == []


@pytest.mark.parametrize('broker,asked', [(125.0, 25.0), (20.0, 20.0), (25.0, 25.0)])
def test_an_unseen_reducing_fill_is_subtracted_before_the_clamp(retry_owner, broker, asked):
    """Published: 40. A working stop of the same holding has sold 15 of them
    since: 25 are left to sell, however many shares the account still shows."""
    ctx = retry_owner
    position = ctx.executor.state.open_position(OWNER, CONID)
    stop = dict(orderId=991, clientId=7, permId=1991, clientIntentId='protective:adopted', orderRef=OWNER,
                conId=CONID, action='SELL', orderType='STP', totalQuantity=40, filled=0, avgFillPrice=0.0,
                status='Submitted', fillQuantityKnown=True,
                brokerIntentCreatedAt=position['ownership_started_at'] + 1.0)
    ctx.sdk.accepted.append(stop)
    ctx.executor._snapshot_cache = None
    ctx.executor._adopt_observed_protectives(OWNER, CONID)
    protective, = ctx.executor.intents.all(kind='PROTECTIVE', active=True)
    assert protective['payload']['attribution_unresolved'] is False
    remember(ctx, timer=True)
    stop.update(filled=15, avgFillPrice=95.0)
    ctx.sdk.broker[CONID] = broker
    ctx.executor._snapshot_cache = None

    ctx.executor._retry_emergency_exits()

    assert [call['quantity'] for call in ctx.calls] == [asked]
    assert ctx.faults == []


def test_fills_of_an_adopted_stop_that_are_already_published_are_not_subtracted_again(retry_owner):
    """Published: 40, and a stop adopted from the broker - known there by its
    own wire id ('protective:adopted'), not by the id of the intent that tracks
    it. The stop sells 10 and a management pass publishes them: 30 owned, and
    the checkpoint says 10 of that stop's fills are in the 30. It then sells 5
    more that nobody has published: 25 are left to sell.

    What is already published is remembered per INTENT id. Looked up by the
    wire id the checkpoint is not found, all 15 are taken off the 30, and the
    emergency exit asks for 15 - ten shares stay behind with no exit. (No
    other scenario here has published fills on an intent whose wire id differs
    from its intent id, so that lookup could be swapped with all of them green;
    one test of the older suite noticed.)"""
    ctx = retry_owner
    position = ctx.executor.state.open_position(OWNER, CONID)
    stop = dict(orderId=991, clientId=7, permId=1991, clientIntentId='protective:adopted', orderRef=OWNER,
                conId=CONID, action='SELL', orderType='STP', totalQuantity=40, filled=0, avgFillPrice=0.0,
                status='Submitted', fillQuantityKnown=True,
                brokerIntentCreatedAt=position['ownership_started_at'] + 1.0)
    ctx.sdk.accepted.append(stop)
    ctx.executor._snapshot_cache = None
    ctx.executor._adopt_observed_protectives(OWNER, CONID)
    protective, = ctx.executor.intents.all(kind='PROTECTIVE', active=True)
    assert protective['payload']['broker_intent_id'] == 'protective:adopted'
    assert protective['intent_id'] != 'protective:adopted', 'the wire id is not the intent id'

    stop.update(filled=10, avgFillPrice=95.0)
    ctx.sdk.broker[CONID] -= 10
    ctx.executor._snapshot_cache = None
    ctx.executor.manage_positions()
    assert ctx.executor.state.open_position(OWNER, CONID)['quantity'] == 30
    published, = [row for row in ctx.executor._managed_view if (row['strategy_name'], row['conid']) == (OWNER, CONID)]
    assert published['quantity'] == 30 and published['fill_checkpoints'][protective['intent_id']] == 10
    assert 'protective:adopted' not in published['fill_checkpoints']

    remember(ctx, timer=True)
    stop.update(filled=15)
    ctx.sdk.broker[CONID] -= 5
    ctx.executor._snapshot_cache = None

    ctx.executor._retry_emergency_exits()

    assert [call['quantity'] for call in ctx.calls] == [25] and ctx.faults == []


def test_an_opening_fill_and_a_reducing_fill_that_could_cross_flat_send_nothing(retry_owner):
    """Published 40; the stop has since sold all 40 AND a later add filled 20.
    Which holding the 20 belong to is not knowable from memory: refuse."""
    ctx = retry_owner
    position = ctx.executor.state.open_position(OWNER, CONID)
    stop = dict(orderId=991, clientId=7, permId=1991, clientIntentId='protective:adopted', orderRef=OWNER,
                conId=CONID, action='SELL', orderType='STP', totalQuantity=40, filled=0, avgFillPrice=0.0,
                status='Submitted', fillQuantityKnown=True,
                brokerIntentCreatedAt=position['ownership_started_at'] + 1.0)
    ctx.sdk.accepted.append(stop)
    ctx.executor._snapshot_cache = None
    ctx.executor._adopt_observed_protectives(OWNER, CONID)
    addition, _opening = pending_add(ctx)
    remember(ctx)
    stop.update(filled=40, status='Filled', avgFillPrice=95.0)
    addition.update(filled=20, status='Filled')
    ctx.sdk.broker[CONID] = 120
    ctx.executor._snapshot_cache = None

    ctx.executor._retry_emergency_exits()

    assert ctx.calls == []
    assert len(ctx.faults) == 1 and isinstance(ctx.faults[0][1], AutoExecutionError)
    assert str(ctx.faults[0][1]) == 'ownership may have crossed flat; refresh its epoch before emergency reduction'


# -- what refuses to size at all, and what it says ------------------------------------------------

def _spoil_the_opening_receipt(ctx, **cells):
    ctx.sdk.accepted[0].update(cells)


@pytest.mark.parametrize('cells,kind,message', [
    (dict(identityAmbiguous=True), AutoExecutionError, 'ambiguous broker identity; ownership requires reconciliation'),
    (dict(filled=-1), AutoExecutionError, 'unreadable emergency fill quantities'),
    (dict(filled=float('nan')), AutoExecutionError, 'unreadable emergency fill quantities'),
    (dict(filled=float('inf')), AutoExecutionError, 'unreadable emergency fill quantities'),
    # A cell that is not a number at all surfaces as the conversion error it is.
    (dict(filled=None), TypeError, None),
    (dict(filled='forty'), ValueError, None),
], ids=['ambiguous-identity', 'negative-fill', 'nan-fill', 'infinite-fill', 'missing-fill', 'text-fill'])
def test_a_broker_receipt_that_cannot_be_read_sizes_nothing_and_says_why(retry_owner, cells, kind, message):
    ctx = retry_owner
    remember(ctx)
    _spoil_the_opening_receipt(ctx, **cells)
    ctx.executor._snapshot_cache = None

    ctx.executor._retry_emergency_exits()

    assert ctx.calls == []
    (_logged, fault), = ctx.faults
    assert type(fault) is kind
    if message is not None:
        assert str(fault) == message
    assert ctx.executor.state.open_position(OWNER, CONID)['quantity'] == 40 and ctx.sdk.broker[CONID] == 140


def test_a_stop_whose_placement_reply_was_lost_holds_the_emergency_back(retry_owner, monkeypatch):
    """It may be working at the broker with fills nobody has seen."""
    ctx = retry_owner
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
    monkeypatch.setattr(ctx.sdk, 'place_protective_order',
                        lambda **kwargs: FakeResult(ok=False, error='UNKNOWN: placement timeout'))
    ctx.executor._ensure_protective(OWNER, CONID)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '0')
    remember(ctx)
    ctx.executor._snapshot_cache = None

    ctx.executor._retry_emergency_exits()

    assert ctx.calls == []
    (_logged, fault), = ctx.faults
    assert type(fault) is AutoExecutionError
    assert str(fault) == 'unresolved broker execution; emergency exit remains pending'


def test_a_reducing_order_of_unproven_ownership_holds_the_emergency_back(retry_owner):
    ctx = retry_owner
    ctx.sdk.accepted.append(dict(orderId=991, clientId=7, permId=1991, clientIntentId='protective:missing-origin',
                                 orderRef=OWNER, conId=CONID, action='SELL', orderType='STP', totalQuantity=40,
                                 filled=10, avgFillPrice=95, status='Submitted', fillQuantityKnown=True))
    ctx.sdk.broker[CONID] -= 10
    ctx.executor._snapshot_cache = None
    ctx.executor._adopt_observed_protectives(OWNER, CONID)
    remember(ctx)

    ctx.executor._retry_emergency_exits()

    assert ctx.calls == []
    (_logged, fault), = ctx.faults
    assert type(fault) is AutoExecutionError
    assert str(fault) == 'reducing order ownership requires reconciliation'


@pytest.mark.parametrize('retry_owner', [60], indirect=True)
def test_an_opening_fill_the_captured_sell_never_covered_holds_the_emergency_back(retry_owner):
    """An explicit SELL captured the holding it may flatten. A late fill of an
    OLDER entry is not part of it, and is not silently sold with it."""
    ctx = retry_owner
    old_open = ctx.sdk.accepted[0]
    old_intent = next(item for item in ctx.executor.intents.all(kind='OPEN')
                      if item['intent_id'] == old_open['clientIntentId'])
    ctx.sdk.cancel(old_open['orderId'])
    ctx.executor._snapshot_cache = None
    ctx.executor._reconcile_intent(old_intent)
    ctx.executor._execute_close_durable(OWNER, CONID, TS + pd.Timedelta(seconds=20), 40, 'old holding close',
                                        entry_bar_ts=TS)
    ctx.executor.manage_positions()
    ctx.executor._process_signal(make_work(quantity=30, bar_ts=TS + pd.Timedelta(seconds=30)))
    remember(ctx)
    old_open.update(filled=41, status='Cancelled')
    ctx.sdk.broker[CONID] += 1
    ctx.executor._snapshot_cache = None

    ctx.executor._retry_emergency_exits()

    assert ctx.calls == []
    assert [str(fault) for _logged, fault in ctx.faults if isinstance(fault, AutoExecutionError)] == \
        ['opening fill outside captured explicit exit authority']


# -- a deferred durable close ---------------------------------------------------------------------

DEFERRED = ('DEFERRED: SELL 140 not placed: 100 of 140 held are held back by working reductions owned '
            'elsewhere [555 (owner proposal)]; that owner must retire them first')


def test_a_close_the_trader_deferred_does_not_block_the_emergency_reduction(tmp_path, monkeypatch):
    """The durable close was submitted, DEFERRED by the trader (nothing sent)
    and waits for another owner's order. It has no order at the broker to
    reconcile, so it is not "an unresolved broker execution": an emergency exit
    for the same holding must still be sized and sent."""
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor)
    sdk.accepted.append(dict(orderId=555, orderRef='proposal', conId=CONID, status='Submitted', action='SELL',
                             orderType='STP', totalQuantity=100.0, filled=0.0, clientIntentId='proposal:12'))
    approve = sdk.approve

    def deferring(pid, **kwargs):
        if sdk.propose_calls[-1]['action'] != 'SELL':
            return approve(pid)
        sdk.approve_calls.append(pid)
        return FakeResult(ok=False, error=DEFERRED)

    monkeypatch.setattr(sdk, 'approve', deferring)
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    close, = executor.intents.all(kind='CLOSE')
    assert close['status'] == 'WAITING' and close['payload']['deferred_at'] is not None
    assert close['payload']['proposal_id'] is None and not close['payload'].get('order_ids')
    assert close['payload']['submitted_at'], 'it WAS submitted once: not a never-started request'
    calls = _endpoint(sdk)

    executor._remember_emergency_exit(OWNER, CONID, TS + pd.Timedelta(minutes=2),
                                      'time exit (local state unavailable)',
                                      entry_bar_ts=TS, capture_explicit=False)
    executor._snapshot_cache = None
    executor._retry_emergency_exits()

    assert [(call['quantity'], call['strategy_name'], call['con_id']) for call in calls] == [(140.0, OWNER, CONID)]
    assert executor.intents.get(close['intent_id'])['status'] == 'WAITING', 'the durable request is untouched'


def test_the_sized_quantity_is_a_plain_finite_number(tmp_path, monkeypatch):
    executor, sdk, calls = _emergency(tmp_path, monkeypatch, attributed=7, broker=3.0)
    quantity = calls[0]['quantity']
    assert type(quantity) is float and math.isfinite(quantity) and quantity == 3.0


@pytest.mark.parametrize('retry_owner', [60], indirect=True)
def test_a_broker_row_known_only_by_its_order_number_still_counts(retry_owner):
    """Completed-order history can keep an order's number and lose its
    reference. The BUY of 60 (40 published) is such a row now, and shows 60
    filled: the 20 unseen shares are found through the order id the intent
    recorded and are sold with the rest. With the reference gone and the
    recorded ids not consulted, the same opening reads as an order nobody can
    account for and the exit is held back.

    (Every broker row in these files carried its reference, so matching by the
    recorded order ids could be dropped with all of them green.)"""
    ctx = retry_owner
    remember(ctx, timer=True)
    row = ctx.sdk.accepted[0]
    opening, = ctx.executor.intents.all(kind='OPEN')
    assert opening['payload']['order_ids'] == [row['orderId']]
    row.update(filled=60, status='Filled')
    del row['clientIntentId']
    ctx.sdk.broker[CONID] = 160
    ctx.executor._snapshot_cache = None

    ctx.executor._retry_emergency_exits()

    assert [call['quantity'] for call in ctx.calls] == [60] and ctx.faults == []


# -- receipts that belong to another holding period -------------------------------------------------

@pytest.mark.parametrize('broker,asked', [(60.0, 60.0), (200.0, 60.0), (50.0, 50.0)])
def test_a_late_fill_on_an_earlier_holdings_stop_is_not_taken_off_the_current_holding(
        tmp_path, monkeypatch, broker, asked):
    """A first holding of 140 was opened, protected and closed. The strategy
    then opened 60 - a new holding, with its own ownership epoch and its own
    stop. Now the broker reports 15 shares against the FIRST holding's stop
    that nobody has applied. That receipt carries the first holding's epoch: it
    says nothing about the 60 owned now, and the emergency exit for them asks
    for 60, not 45.

    Every earlier test had one holding period, so "a reducing order that is
    bound to ANY epoch counts against the current holding" passed them all."""
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    executor.cooldown_seconds = 0
    open_owned(executor, 140)
    first = executor.state.open_position(OWNER, CONID)
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0
    second_bar = TS + pd.Timedelta(minutes=2)
    executor._process_signal(make_work(quantity=60, bar_ts=second_bar))
    second = executor.state.open_position(OWNER, CONID)
    assert second['quantity'] == 60 and second['ownership_epoch'] != first['ownership_epoch']
    old_stop, new_stop = executor.intents.all(kind='PROTECTIVE')
    assert old_stop['payload']['ownership_epoch'] == first['ownership_epoch']
    assert new_stop['payload']['ownership_epoch'] == second['ownership_epoch']
    # The broker's row for the first stop: cancelled when its holding was
    # closed, and now reported with 15 filled - late, applied by nobody.
    stop_id, = old_stop['payload']['order_ids']
    placed = sdk.cancelled_stops.pop(stop_id)
    sdk.accepted.append(dict(orderId=stop_id, orderRef=placed['order_ref'], conId=CONID, status='Cancelled',
                             action='SELL', orderType='STP', totalQuantity=placed['quantity'], filled=15.0,
                             avgFillPrice=95.0, clientIntentId=placed.get('client_intent_id', '')))
    sdk.broker[CONID] = broker
    calls = _endpoint(sdk)

    executor._remember_emergency_exit(OWNER, CONID, TS + pd.Timedelta(minutes=3),
                                      'time exit (local state unavailable)',
                                      entry_bar_ts=second_bar, capture_explicit=False)
    executor._snapshot_cache = None
    executor._retry_emergency_exits()

    assert [(call['quantity'], call['strategy_name'], call['con_id']) for call in calls] == [(asked, OWNER, CONID)]
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 60


def test_a_timer_made_obsolete_by_a_later_entry_is_let_go_not_kept(retry_owner):
    """Published: 40, from the entry the timer was armed for. A LATER entry has
    since filled one share nobody has published: the holding period is that
    entry's now, and its own exits apply. The old timer's request sells nothing
    and is released - kept, it would reserve the instrument against every later
    open and be re-sized on every pass for nothing."""
    ctx = retry_owner
    addition, _opening = pending_add(ctx, quantity=1)
    remember(ctx, timer=True)
    addition.update(filled=1, status='Filled')
    ctx.sdk.broker[CONID] += 1
    ctx.executor._snapshot_cache = None
    assert ctx.executor.status_metrics()['emergency_exit_intents'] == 1

    ctx.executor._retry_emergency_exits()

    assert ctx.calls == [] and ctx.faults == []
    assert ctx.executor.status_metrics()['emergency_exit_intents'] == 0, 'the obsolete request is gone'
    ctx.executor._retry_emergency_exits()
    assert ctx.calls == [] and ctx.executor.state.open_position(OWNER, CONID)['quantity'] == 40


def test_TODAY_a_request_already_attempted_is_kept_when_a_later_entry_makes_it_obsolete(retry_owner):
    """PINNED AS FOUND, not blessed - for the owner, and for the package that
    owns the holding lifecycle. The other branch of the supersession above.

    The timer's request went out once (40 asked for, the reply lost) while a
    later add was still unfilled. The trader then proves that attempt sent
    nothing, and the add fills one share nobody has published: the holding
    period is the later entry's now, exactly as above. But this request was
    ATTEMPTED, and an attempted request is not released: it stays in the
    mailbox, sells nothing, and is sized again on every pass.

    Nothing states what an attempted request must do once it is obsolete.
    Released like an unattempted one, every test of the suite passed; kept,
    it goes on reserving the instrument against the next open."""
    ctx = retry_owner
    addition, _opening = pending_add(ctx, quantity=1)
    remember(ctx, timer=True)
    ctx.executor._retry_emergency_exits()
    attempt, = ctx.calls
    assert attempt['quantity'] == 40 and ctx.faults == []
    ctx.retry_safe_ids.add(attempt['client_intent_id'])
    addition.update(filled=1, status='Filled')
    ctx.sdk.broker[CONID] += 1
    ctx.executor._snapshot_cache = None

    for _ in range(2):
        ctx.executor._retry_emergency_exits()
        ctx.executor._snapshot_cache = None

    assert len(ctx.calls) == 1 and ctx.faults == [], 'nothing more is sent, and nothing is refused'
    assert ctx.executor.status_metrics()['emergency_exit_intents'] == 1, 'the obsolete request is still there'
    assert ctx.executor.state.open_position(OWNER, CONID)['quantity'] == 40


# ---------------------------------------------------------------------------
# The sizing is trader/trading/emergency_quantity.py; the executor reads the
# facts. These pin the hand-off and the contract (they need the new module).
# ---------------------------------------------------------------------------

import deal  # noqa: E402
from hypothesis import example, given, settings, strategies as st  # noqa: E402

from trader.strategy import auto_executor as auto_executor_module  # noqa: E402
from trader.trading import emergency_quantity as emergency_quantity_module  # noqa: E402
from trader.trading.emergency_quantity import (  # noqa: E402
    CROSSED_FLAT, AsReached, EmergencySizing, IntentObservation, OnDemand, emergency_inventory,
    emergency_inventory_as_reached, emergency_reduction_quantity,
)


def _as_read(book):
    """What the sizing read of a book, intent by intent: {fact: value}. The
    broker rows behind an intent are left out; their ``filled`` cells are shown."""
    shown = []
    for seen in book.reached():
        facts = seen.read()
        facts.pop('matched', None)
        if 'fills' in facts:
            facts['fills'] = tuple(facts['fills'])
        shown.append(facts)
    return shown


@pytest.fixture
def sized(monkeypatch):
    """Every book the executor hands to the sizing: what the sizing read of it,
    and its answer (None when a read raised)."""
    calls = []

    def inventory(owned, observations, scoped, expected_entry):
        answer = None
        try:
            answer = emergency_inventory(owned, observations, scoped, expected_entry)
            return answer
        finally:
            calls.append(('inventory', owned, _as_read(observations), scoped, expected_entry, answer))

    def reduction(owned_now, broker_quantity):
        answer = emergency_reduction_quantity(owned_now, broker_quantity)
        calls.append(('reduction', owned_now, broker_quantity, answer))
        return answer

    monkeypatch.setattr(emergency_quantity_module, 'emergency_inventory', inventory)
    monkeypatch.setattr(auto_executor_module, 'emergency_reduction_quantity', reduction)
    return calls


def _observation(**changes):
    quiet = dict(opening=False, unsubmitted_close=False, ownership_proven=True, current_holding=True,
                 terminal=False, unsent_waiting_close=False, fills=(), ambiguous=False, checkpoint=0.0,
                 covered=False, entry=None)
    return IntentObservation(**dict(quiet, **changes))


ENTRY = '2026-07-06T10:39:00+00:00'


class TestTheExecutorHandsTheSizingTheFactsItAsksFor:
    """The book as the sizing read it: intent by intent in journal order, and
    of each intent only the facts that decided something."""

    def test_a_filled_opening_its_working_stop_and_the_close_that_faulted(self, tmp_path, monkeypatch, sized):
        executor, sdk, calls = _emergency(tmp_path, monkeypatch, broker=60.0)
        (_inventory, owned, read, scoped, expected_entry, answer), reduction = sized
        assert (owned, scoped, expected_entry) == (140.0, True, None)
        assert read == [
            # the BUY: filled 140, all of it published, inside the SELL's captured authority.
            # Not read: its status (a row matched) and its entry bar (nothing unseen).
            dict(opening=True, fills=(140.0,), ambiguous=False, checkpoint=140.0, covered=True),
            # its stop: a reducing order of the current holding, working, nothing filled
            dict(opening=False, unsubmitted_close=False, ownership_proven=True, current_holding=True,
                 fills=(0.0,), ambiguous=False, checkpoint=0.0, covered=False),
            # the durable close that faulted before anything was submitted: nothing else is asked
            dict(opening=False, unsubmitted_close=True),
        ]
        assert answer == EmergencySizing(140.0, None, False)
        assert reduction == ('reduction', 140.0, 60.0, 60.0)
        assert [call['quantity'] for call in calls] == [60.0]

    @pytest.mark.parametrize('retry_owner', [60], indirect=True)
    def test_a_timer_request_carries_its_entry_and_no_scope(self, retry_owner, sized):
        """A BUY of 60 with 40 filled and published; the broker then shows 60.
        The 20 unseen shares are the one case in which the entry bar is read."""
        ctx = retry_owner
        remember(ctx, timer=True)
        ctx.sdk.accepted[0].update(filled=60, status='Filled')
        ctx.sdk.broker[CONID] = 160.0
        ctx.executor._snapshot_cache = None
        ctx.executor._retry_emergency_exits()
        (_inventory, owned, read, scoped, expected_entry, answer), reduction = sized
        assert (owned, scoped, expected_entry) == (40.0, False, ENTRY)
        assert read == [dict(opening=True, fills=(60,), ambiguous=False, checkpoint=40.0, covered=False,
                             entry=ENTRY)]
        assert answer == EmergencySizing(60.0, None, False) and reduction == ('reduction', 60.0, 160.0, 60.0)

    def test_a_deferred_close_is_read_as_waiting_and_unsent(self, tmp_path, monkeypatch, sized):
        test_a_close_the_trader_deferred_does_not_block_the_emergency_reduction(tmp_path, monkeypatch)
        (_inventory, _owned, read, _scoped, _entry, answer), _reduction = sized
        deferred = [facts for facts in read if facts.get('unsent_waiting_close')]
        # No broker row and not finished: only then is "was it ever sent?" asked.
        assert deferred == [dict(opening=False, unsubmitted_close=False, ownership_proven=True,
                                 current_holding=True, fills=(), terminal=False, unsent_waiting_close=True)]
        assert answer == EmergencySizing(140.0, None, False)

    def test_an_intent_that_finished_with_no_broker_row_is_asked_for_its_status_and_nothing_more(
            self, retry_owner, sized):
        ctx = retry_owner
        remember(ctx, timer=True)
        ctx.sdk.report_orders = False            # the broker no longer lists the filled BUY
        ctx.executor._snapshot_cache = None
        ctx.executor._retry_emergency_exits()
        (_inventory, _owned, read, _scoped, _entry, answer), _reduction = sized
        assert read == [dict(opening=True, fills=(), terminal=True)]
        assert answer == EmergencySizing(40.0, None, False)

    def test_the_broker_is_not_read_when_the_sizing_refuses(self, retry_owner, sized, monkeypatch):
        ctx = retry_owner
        remember(ctx)
        ctx.sdk.accepted[0]['identityAmbiguous'] = True
        ctx.executor._snapshot_cache = None
        reads = []
        position_snapshot = ctx.executor._position_snapshot
        monkeypatch.setattr(ctx.executor, '_position_snapshot', lambda: reads.append(1) or position_snapshot())
        ctx.executor._retry_emergency_exits()
        assert [call[0] for call in sized] == ['inventory'] and reads == []
        # ...and the refusal came before the ambiguous row's fill was looked at
        assert sized[0][2] == [dict(opening=True, fills=(40.0,), ambiguous=True)]

    def test_an_intent_past_the_refusal_is_never_reached(self, retry_owner, sized, monkeypatch):
        """Two intents follow the opening in the journal: a stop of unproven
        ownership, then one more. The sizing stops at the stop."""
        ctx = retry_owner
        ctx.sdk.accepted.append(dict(orderId=991, clientId=7, permId=1991, clientIntentId='protective:missing-origin',
                                     orderRef=OWNER, conId=CONID, action='SELL', orderType='STP', totalQuantity=40,
                                     filled=10, avgFillPrice=95, status='Submitted', fillQuantityKnown=True))
        ctx.executor._snapshot_cache = None
        ctx.executor._adopt_observed_protectives(OWNER, CONID)
        remember(ctx, timer=True)
        ctx.executor._snapshot_cache = None
        cached = ctx.executor.intents.cached
        later = dict(intent_id='a-later-opening', strategy=OWNER, conid=CONID, kind='OPEN', status='WORKING',
                     payload=dict(bar_ts=ENTRY, order_ids=[]))
        monkeypatch.setattr(ctx.executor.intents, 'cached', lambda: cached() + [dict(later)])
        assert [intent['kind'] for intent in ctx.executor.intents.cached()] == ['OPEN', 'PROTECTIVE', 'OPEN']
        ctx.executor._retry_emergency_exits()
        (_inventory, _owned, read, _scoped, _entry, answer), = sized
        assert [facts['opening'] for facts in read] == [True, False], 'the add after the stop was not reached'
        assert read[1] == dict(opening=False, unsubmitted_close=False, ownership_proven=False)
        assert answer == EmergencySizing(0.0, 'reducing order ownership requires reconciliation', False)

    def test_the_executors_facts_are_the_fields_of_an_observation(self, retry_owner):
        """Every fact the sizing may ask for has a reader, under the name the
        sizing uses - and reading them all at once gives the plain observation."""
        ctx = retry_owner
        intent, = ctx.executor.intents.cached()
        position = ctx.executor.state.open_position(OWNER, CONID)
        rows = ctx.sdk.trades().to_dict('records')
        facts = ctx.executor._emergency_facts(
            intent, rows, lambda row, intent_id, ids=(): row['clientIntentId'] == intent_id,
            dict(ownership_epoch=position['ownership_epoch']), {intent['intent_id']: 25.0}, None)
        assert isinstance(facts, OnDemand) and facts.read() == {}, 'building the facts reads nothing'
        everything = {name: getattr(facts, name) for name in IntentObservation._fields if name != 'current_holding'}
        everything['fills'] = tuple(everything['fills'])
        assert everything == dict(
            opening=True, unsubmitted_close=False, ownership_proven=False, terminal=True,
            unsent_waiting_close=False, fills=(40.0,), ambiguous=False, checkpoint=25.0, covered=False, entry=ENTRY)
        # the one fact with no answer for an opening: it has no ownership epoch to compare
        with pytest.raises(KeyError):
            facts.current_holding
        assert set(facts.read()) == set(IntentObservation._fields) - {'current_holding'} | {'matched'}


# ---------------------------------------------------------------------------
# Facts read on demand: the two carriers and the entry point
# ---------------------------------------------------------------------------

class TestFactsReadOnDemand:
    def test_a_fact_is_read_when_asked_for_once_and_never_otherwise(self):
        reads = []
        facts = OnDemand(opening=lambda: reads.append('opening') or True,
                         terminal=lambda: reads.append('terminal') or False)
        assert reads == [] and facts.read() == {}
        assert facts.opening is True and facts.opening is True
        assert reads == ['opening'] and facts.read() == dict(opening=True)
        assert facts.terminal is False
        assert reads == ['opening', 'terminal'] and facts.read() == dict(opening=True, terminal=False)

    def test_what_was_read_is_shown_as_a_copy(self):
        facts = OnDemand(opening=lambda: True)
        facts.opening
        facts.read()['opening'] = 'tampered'
        facts.read()['invented'] = 1
        assert facts.read() == dict(opening=True) and facts.opening is True

    def test_a_fact_that_cannot_be_read_raises_to_whoever_asked_and_is_read_again_next_time(self):
        attempts = []

        def entry():
            attempts.append(1)
            if len(attempts) == 1:
                raise KeyError('bar_ts')
            return ENTRY

        facts = OnDemand(entry=entry)
        with pytest.raises(KeyError, match='bar_ts'):
            facts.entry
        assert facts.read() == {}, 'a failed read is not an answer'
        assert facts.entry == ENTRY and len(attempts) == 2

    @pytest.mark.parametrize('name', ['quantity', '_sources_', '_private', '__deepcopy__', 'read_'])
    def test_a_name_that_is_not_one_of_its_facts_is_no_attribute(self, name):
        facts = OnDemand(opening=lambda: True, _private=lambda: 1)
        with pytest.raises(AttributeError, match=name):
            getattr(facts, name)
        assert not hasattr(facts, name) and facts.read() == {}

    def test_a_falsy_fact_is_still_read_only_once(self):
        reads = []
        facts = OnDemand(fills=lambda: reads.append(1) or (), checkpoint=lambda: reads.append(2) or 0.0,
                         entry=lambda: reads.append(3))
        assert (facts.fills, facts.fills, facts.checkpoint, facts.checkpoint, facts.entry, facts.entry) == \
            ((), (), 0.0, 0.0, None, None)
        assert reads == [1, 2, 3]


class TestABookReadAsFarAsItIsReached:
    # More items than any book here holds. Every read "to the end" in this
    # class stops there, so a book that has NO end fails the comparison it is
    # read for instead of being collected until the machine is out of memory.
    # That is not hypothetical. Two of the nine mutants mutmut makes of
    # ``AsReached.__iter__`` have no end: ``position += 1`` -> ``position = 1``
    # repeats the second item of a two-item book for ever, and ``append(None)``
    # in place of ``append(next(self._source))`` never asks the source at all.
    # The one test here that read such a book with a bare ``list(book)`` passed
    # 1 GB in under four seconds alone, and held 12 GB of a shared machine in a
    # mutation run before it was killed by hand (review of 2026-12). Whether
    # that test or a bounded one ran first - "killed", or a runaway that the
    # score does not count - was decided by microseconds of timing noise.
    BOUND = 16

    @classmethod
    def _to_the_end(cls, book):
        """Everything ``book`` yields - cut off at BOUND items, which is more
        than any expected answer below has."""
        return list(itertools.islice(book, cls.BOUND))

    @staticmethod
    def _source(taken, items=('a', 'b', 'c')):
        for item in items:
            taken.append(item)
            yield item

    def test_nothing_is_taken_until_it_is_iterated_and_then_one_at_a_time(self):
        taken = []
        book = AsReached(self._source(taken))
        assert taken == [] and book.reached() == ()
        reader = iter(book)
        assert next(reader) == 'a' and taken == ['a'] and book.reached() == ('a',)
        assert next(reader) == 'b' and taken == ['a', 'b'] and book.reached() == ('a', 'b')

    def test_reading_again_replays_what_was_reached_and_then_takes_on(self):
        taken = []
        book = AsReached(self._source(taken))
        first = iter(book)
        assert [next(first), next(first)] == ['a', 'b']
        again = iter(book)
        assert next(again) == 'a' and next(again) == 'b' and taken == ['a', 'b'], 'replayed, not taken twice'
        assert next(again) == 'c' and taken == ['a', 'b', 'c']
        assert next(first) == 'c', 'the first reader sees what the second one took'
        assert next(first, 'ended') == 'ended' and next(again, 'ended') == 'ended', \
            'both readers end where the source ends'
        assert self._to_the_end(book) == ['a', 'b', 'c'] and self._to_the_end(book) == ['a', 'b', 'c']
        assert taken == ['a', 'b', 'c']
        assert book.reached() == ('a', 'b', 'c')

    def test_an_empty_book_and_a_plain_sequence(self):
        assert self._to_the_end(AsReached(())) == [] and AsReached(()).reached() == ()
        book = AsReached(['x', 'y'])
        assert self._to_the_end(book) == ['x', 'y'] and self._to_the_end(book) == ['x', 'y']

    @settings(max_examples=300, deadline=None)
    @given(items=st.lists(st.integers(-9, 9), max_size=12), turns=st.lists(st.booleans(), max_size=40))
    @example(items=[7, 9], turns=[False, False, False])           # two items, one reader, read past its end
    @example(items=[4], turns=[True, False, True, False])
    @example(items=[3, 3, 3], turns=[False] * 5 + [True] * 5)     # items that cannot be told apart
    @example(items=[], turns=[False, True])
    def test_a_book_ends_where_its_source_ends_for_every_reader_and_on_every_replay(self, items, turns):
        """For ANY book of up to a dozen items and two readers advanced in ANY
        order: each reader is given the source's items, in order, and then the
        end - never an item twice, never one more; nothing is taken from the
        source ahead of the reader that is furthest along; and a replay, read
        to the end, is the same items again. No read here can run away."""
        taken = []
        book = AsReached(self._source(taken, items))
        readers, given_to = [iter(book), iter(book)], [[], []]
        for turn in turns:
            reader = int(turn)
            item = next(readers[reader], 'ended')
            if item == 'ended':
                assert given_to[reader] == items, 'a reader ended before it had been given every item'
            else:
                given_to[reader].append(item)
                assert given_to[reader] == items[:len(given_to[reader])], 'an item out of order, twice, or too many'
            assert taken == items[:max(len(given_to[0]), len(given_to[1]))], 'taken ahead of the readers, or twice'
        assert self._to_the_end(book) == items and self._to_the_end(book) == items
        assert taken == items and book.reached() == tuple(items)

    def test_a_source_that_fails_fails_the_reader_and_keeps_what_was_reached(self):
        def source():
            yield 'a'
            raise KeyError('strategy')

        book = AsReached(source())
        reader = iter(book)
        assert next(reader) == 'a'
        with pytest.raises(KeyError, match='strategy'):
            next(reader)
        assert book.reached() == ('a',) and self._to_the_end(book) == ['a']


def _on_demand(observation, log, index):
    """A plain observation behind readers that record each read as (index, fact)."""
    def reader(name):
        def read():
            log.append((index, name))
            return getattr(observation, name)
        return read
    return OnDemand(**{name: reader(name) for name in IntentObservation._fields})


def _read_by_the_inline_loop(seen, scoped, expected_entry):
    """The facts the loop that stood in ``_retry_emergency_exits`` read of one
    intent, in its order - and whether it stopped there. Written out from that
    loop, not from the function under test."""
    read = ['opening']
    if not seen.opening:
        read.append('unsubmitted_close')
        if seen.unsubmitted_close:
            return read, False
        read.append('ownership_proven')
        if not seen.ownership_proven:
            return read, True
        read.append('current_holding')
        if not seen.current_holding:
            return read, False
    read.append('fills')
    if not seen.fills:
        read.append('terminal')
        if seen.terminal:
            return read, False
        read.append('unsent_waiting_close')
        return read, not seen.unsent_waiting_close
    read.append('ambiguous')
    if seen.ambiguous or not all(math.isfinite(fill) and fill >= 0 for fill in seen.fills):
        return read, True
    read += ['checkpoint', 'covered']
    unseen = max(0.0, sum(seen.fills) - seen.checkpoint)
    if unseen > 0 and seen.opening and not seen.covered:
        if scoped:
            return read, True
        if expected_entry is not None:
            read.append('entry')
            return read, seen.entry > expected_entry
    return read, False


_NUMBER = st.one_of(st.integers(0, 200).map(float), st.sampled_from([float('nan'), float('inf'), -1.0]))
_OBSERVATION = st.builds(
    IntentObservation, opening=st.booleans(), unsubmitted_close=st.booleans(), ownership_proven=st.booleans(),
    current_holding=st.booleans(), terminal=st.booleans(), unsent_waiting_close=st.booleans(),
    fills=st.lists(_NUMBER, max_size=3).map(tuple), ambiguous=st.booleans(),
    checkpoint=st.integers(0, 200).map(float), covered=st.booleans(),
    entry=st.sampled_from(['2026-07-06T10:39:00+00:00', '2026-07-06T10:40:00+00:00', '2026-07-06T10:41:00+00:00']))
_BOOK = st.lists(_OBSERVATION, max_size=6).map(tuple)
# Mostly receipts that count, so that the reads past the first few facts are reached often.
_COUNTED = st.builds(
    IntentObservation, opening=st.booleans(), unsubmitted_close=st.just(False), ownership_proven=st.just(True),
    current_holding=st.just(True), terminal=st.booleans(), unsent_waiting_close=st.just(True),
    fills=st.lists(st.integers(0, 60).map(float), max_size=2).map(tuple), ambiguous=st.just(False),
    checkpoint=st.integers(0, 60).map(float), covered=st.booleans(),
    entry=st.sampled_from(['2026-07-06T10:39:00+00:00', '2026-07-06T10:40:00+00:00', '2026-07-06T10:41:00+00:00']))
_BOOKS = st.one_of(_BOOK, st.lists(st.one_of(_COUNTED, _OBSERVATION), max_size=6).map(tuple))
_EXPECTED = st.one_of(st.none(), st.just('2026-07-06T10:40:00+00:00'))


class TestTheSizingReadsWhatTheInlineLoopRead:
    @settings(max_examples=600, deadline=None)
    @given(owned=st.integers(0, 200).map(float), book=_BOOKS, scoped=st.booleans(), expected_entry=_EXPECTED)
    def test_on_demand_gives_the_plain_answer_and_reads_each_fact_the_loop_read_once_in_its_order(
            self, owned, book, scoped, expected_entry):
        """For ANY book: read on demand, the sizing answers what it answers for
        the same book as plain values; it reads exactly the facts the inline
        loop read, in that loop's order, each once; and nothing past the intent
        at which the loop stopped."""
        log = []
        source = (_on_demand(seen, log, index) for index, seen in enumerate(book))
        answer = emergency_inventory_as_reached(owned, source, scoped, expected_entry)
        assert answer == emergency_inventory(owned, book, scoped, expected_entry)
        expected_reads, stopped = [], False
        for index, seen in enumerate(book):
            facts, stopped = _read_by_the_inline_loop(seen, scoped, expected_entry)
            expected_reads += [(index, fact) for fact in facts]
            if stopped:
                break
        assert log == expected_reads
        if stopped:
            assert answer.quantity == 0.0 and (answer.refusal is not None or answer.superseded)
        else:
            # read to the end: sized, unless the fills may have crossed flat
            assert not answer.superseded and answer.refusal in (None, CROSSED_FLAT)

    def test_the_source_is_not_advanced_past_a_refusal(self):
        taken = []

        def source():
            for index, seen in enumerate([_observation(opening=True, terminal=True, fills=(40.0,), checkpoint=40.0),
                                          _observation(ownership_proven=False),
                                          _observation(opening=True, terminal=True)]):
                taken.append(index)
                yield _on_demand(seen, [], index)

        answer = emergency_inventory_as_reached(40.0, source(), False, None)
        assert answer.refusal == 'reducing order ownership requires reconciliation' and taken == [0, 1]

    def test_the_source_is_not_advanced_past_a_supersession(self):
        taken = []
        later = '2026-07-06T10:41:00+00:00'

        def source():
            for index, seen in enumerate([_observation(opening=True, terminal=True, fills=(20.0,), entry=later),
                                          _observation(ownership_proven=False)]):
                taken.append(index)
                yield _on_demand(seen, [], index)

        assert emergency_inventory_as_reached(40.0, source(), False, ENTRY) == EmergencySizing(0.0, None, True)
        assert taken == [0]

    FAULTS = [KeyError('bar_ts'), AttributeError("'NoneType' object has no attribute 'get'"), IndexError('row'),
              LookupError('x'), ArithmeticError('y'), OSError('z'),
              TypeError('declared'), ValueError('declared'), OverflowError('declared')]

    @staticmethod
    def _facts_with_an_unreadable_checkpoint(fault):
        def unreadable():
            raise fault

        return OnDemand(opening=lambda: True, fills=lambda: (20.0,), ambiguous=lambda: False,
                        checkpoint=unreadable, covered=lambda: False, entry=lambda: ENTRY)

    @pytest.mark.parametrize('fault', FAULTS, ids=[type(fault).__name__ for fault in FAULTS])
    def test_a_fact_that_cannot_be_read_surfaces_as_the_exception_its_read_raised(self, fault):
        """...and not as a contract error: the inline loop let a failed read
        reach the executor's handler as itself. The very object, raised once."""
        facts = self._facts_with_an_unreadable_checkpoint(fault)
        with pytest.raises(type(fault)) as raised:
            emergency_inventory_as_reached(40.0, iter([facts]), False, None)
        assert raised.value is fault and not isinstance(raised.value, deal.ContractError)
        assert raised.value.__context__ is None, 'raised as itself, not while handling a contract error'

    @pytest.mark.parametrize('fault', FAULTS, ids=[type(fault).__name__ for fault in FAULTS])
    def test_the_contracted_sizing_alone_relabels_a_fault_it_does_not_declare(self, fault):
        """Why the entry point above exists: deal turns every exception a
        contract does not declare into a contract error."""
        facts = self._facts_with_an_unreadable_checkpoint(fault)
        declared = type(fault) in (TypeError, ValueError, OverflowError)
        with pytest.raises(type(fault) if declared else deal.RaisesContractError) as raised:
            emergency_inventory(40.0, (facts,), False, None)
        assert raised.value is fault or raised.value.__cause__ is fault

    def test_a_cause_the_failed_read_carried_is_kept(self):
        def unreadable():
            try:
                raise OSError('journal read failed')
            except OSError as underlying:
                raise KeyError('bar_ts') from underlying

        facts = OnDemand(opening=lambda: True, fills=lambda: (20.0,), ambiguous=lambda: False, checkpoint=lambda: 0.0,
                         covered=lambda: False, entry=unreadable)
        with pytest.raises(KeyError) as raised:
            emergency_inventory_as_reached(40.0, [facts], False, ENTRY)
        assert isinstance(raised.value.__cause__, OSError) and str(raised.value.__cause__) == 'journal read failed'

    def test_a_contract_violation_is_not_mistaken_for_a_failed_read(self, monkeypatch):
        """Only the re-labelling of an undeclared exception is undone. A
        postcondition that objects to the answer still stops it."""
        contracts = getattr(emergency_inventory, '__deal_contract')
        monkeypatch.setattr(contracts, 'func', lambda owned, book, scoped, entry: EmergencySizing(1e9, None, False))
        with pytest.raises(deal.PostContractError) as stopped:
            emergency_inventory_as_reached(40.0, [], False, None)
        assert stopped.value.message == \
            'the holding never owns more than was published plus the opening fills seen since'


class TestAnOpeningsEntryBar:
    """The one comparison in the sizing: is this opening later than the entry
    the request was armed for? None is not an answer to that."""

    def _opening(self, **changes):
        return _observation(**dict(dict(opening=True, terminal=True, fills=(60.0,), checkpoint=40.0, entry=None),
                                   **changes))

    def test_an_entry_of_none_where_it_must_be_compared_raises_and_sizes_nothing(self):
        with pytest.raises(TypeError, match="'>' not supported between instances of 'NoneType' and 'str'"):
            emergency_inventory(40.0, (self._opening(),), False, ENTRY)

    @pytest.mark.parametrize('change,request_entry,scoped,sizing', [
        (dict(checkpoint=60.0), ENTRY, False, EmergencySizing(40.0, None, False)),      # nothing unseen
        (dict(covered=True), ENTRY, False, EmergencySizing(60.0, None, False)),         # inside the authority
        (dict(), None, False, EmergencySizing(60.0, None, False)),                      # a request bound to no entry
        (dict(), ENTRY, True, EmergencySizing(0.0, 'opening fill outside captured explicit exit authority', False)),
    ], ids=['nothing-unseen', 'covered', 'no-entry-to-compare-with', 'refused-as-outside-the-authority-first'])
    def test_it_is_not_looked_at_where_it_decides_nothing(self, change, request_entry, scoped, sizing):
        assert emergency_inventory(40.0, (self._opening(**change),), scoped, request_entry) == sizing

    def test_a_refusal_earlier_in_the_book_comes_first(self):
        book = (_observation(ownership_proven=False), self._opening())
        sizing = emergency_inventory(40.0, book, False, ENTRY)
        assert sizing.refusal == 'reducing order ownership requires reconciliation'


def _check_on_generated_inputs(function, count):
    """deal's own Hypothesis run over inputs drawn from the annotations - without
    Hypothesis' 200 ms deadline: on a loaded machine a slow example is not a finding."""
    import hypothesis
    deal.cases(function, count=count, settings=hypothesis.settings(
        database=None, max_examples=count, deadline=None, report_multiple_bugs=False, print_blob=True,
        suppress_health_check=[hypothesis.HealthCheck.filter_too_much]))()


def _objections(function, arguments, result):
    deal.introspection.init_all(function)
    messages = []
    for contract in deal.introspection.get_contracts(function):
        if isinstance(contract, deal.introspection.Ensure):
            try:
                contract.validate(**arguments, result=result)
            except contract.exception_type as violation:
                messages.append(violation.message)
    return messages


class TestTheContractOnTheSizing:
    BOOK = (_observation(opening=True, terminal=True, fills=(60.0,), checkpoint=40.0, covered=True),
            _observation(fills=(15.0,)))
    ARGS = dict(owned_quantity=40.0, observations=BOOK, scoped=True, expected_entry=None)

    def test_the_real_answer_satisfies_it(self):
        assert emergency_inventory(**self.ARGS) == EmergencySizing(45.0, None, False)
        assert _objections(emergency_inventory, self.ARGS, EmergencySizing(45.0, None, False)) == []
        # the most the contract allows: published plus the opening fill seen since
        assert _objections(emergency_inventory, self.ARGS, EmergencySizing(60.0, None, False)) == []

    @pytest.mark.parametrize('wrong,objection', [
        (EmergencySizing(60.5, None, False),
         'the holding never owns more than was published plus the opening fills seen since'),
        (EmergencySizing(1e9, None, False),
         'the holding never owns more than was published plus the opening fills seen since'),
        (EmergencySizing(45.0, 'unreadable emergency fill quantities', False),
         'a refused or superseded request sizes nothing'),
        (EmergencySizing(45.0, None, True), 'a refused or superseded request sizes nothing'),
        (EmergencySizing(0.0, 'unreadable emergency fill quantities', True),
         'a request is refused or superseded, never both'),
    ])
    def test_a_wrong_sizing_is_objected_to_by_name(self, wrong, objection):
        assert objection in _objections(emergency_inventory, self.ARGS, wrong)

    def test_sizing_past_an_unproven_reducing_order_is_objected_to(self):
        book = self.BOOK + (_observation(ownership_proven=False, fills=(5.0,)),)
        arguments = dict(self.ARGS, observations=book)
        assert _objections(emergency_inventory, arguments, EmergencySizing(40.0, None, False)) == [
            "nothing is sized while a reducing order's ownership is unproven"]
        assert emergency_inventory(**arguments).refusal == 'reducing order ownership requires reconciliation'

    def test_a_refusal_nobody_has_heard_of_is_objected_to(self):
        assert _objections(emergency_inventory, self.ARGS, EmergencySizing(0.0, 'because', False)) != []

    @pytest.mark.parametrize('owned,broker,wrong,objection', [
        (140.0, 60.0, 140.0, 'the emergency reduction would OVERSELL the live broker position'),
        (140.0, 60.0, 60.5, 'the emergency reduction would OVERSELL the live broker position'),
        (140.0, float('nan'), 1.0, 'the emergency reduction would OVERSELL the live broker position'),
        (40.0, 60.0, 60.0, 'the emergency reduction exceeds what the holding owns'),
        (float('nan'), 60.0, 1.0, 'the emergency reduction exceeds what the holding owns'),
        (140.0, 60.0, -1.0, 'an emergency reduction is never negative'),
        # ...and the other direction: an exit that could be sized is not refused
        (140.0, 60.0, 0.0, 'a readable holding against a readable position is reduced by the smaller of the two'),
        (140.0, 60.0, 59.0, 'a readable holding against a readable position is reduced by the smaller of the two'),
        (40.0, 60.0, 39.5, 'a readable holding against a readable position is reduced by the smaller of the two'),
    ])
    def test_a_wrong_reduction_is_objected_to_by_name(self, owned, broker, wrong, objection):
        arguments = dict(owned_now=owned, broker_quantity=broker)
        assert objection in _objections(emergency_reduction_quantity, arguments, wrong)
        assert _objections(emergency_reduction_quantity, arguments, emergency_reduction_quantity(owned, broker)) == []

    def test_it_runs_on_every_call(self, monkeypatch):
        contracts = getattr(emergency_reduction_quantity, '__deal_contract')   # where deal keeps the contracts
        monkeypatch.setattr(contracts, 'func', lambda owned_now, broker_quantity: owned_now)   # no clamp at all
        assert emergency_reduction_quantity(40.0, 60.0) == 40.0
        with pytest.raises(deal.PostContractError) as stopped:
            emergency_reduction_quantity(140.0, 60.0)
        assert stopped.value.message == 'the emergency reduction would OVERSELL the live broker position'

    def test_a_cell_that_is_not_a_number_surfaces_as_the_conversion_error(self):
        """Declared in the contract (deal.raises), so it is not rewrapped."""
        with pytest.raises(TypeError):
            emergency_inventory(40.0, (_observation(opening=True, terminal=True, fills=(None,)),), False, None)
        with pytest.raises(ValueError):
            emergency_inventory(40.0, (_observation(opening=True, terminal=True, fills=('forty',)),), False, None)

    def test_the_clamp_contract_holds_on_generated_inputs(self):
        _check_on_generated_inputs(emergency_reduction_quantity, 300)

    @pytest.mark.parametrize('broker', [None, 'sixty', object(), [60.0]])
    def test_a_broker_quantity_that_is_not_a_number_at_all_answers_nothing_without_raising(self, broker):
        """The clamp's own rule (order_math.reducible_quantity), and a
        postcondition must never be what raises. The executor cannot hand one
        over - it builds the broker map with float() - a direct caller can."""
        assert emergency_reduction_quantity(140.0, broker) == 0.0


def _result_of(function, arguments, named=None):
    try:
        return 'value', repr(function(*arguments, **(named or {})))
    except deal.ContractError as violation:
        return 'contract', type(violation).__name__
    except Exception as raised:   # noqa: BLE001 - the kind of failure is the datum
        return 'raised', type(raised).__name__


def _odd_calls_of_decide():
    """Every single input, every pair of inputs and the lot-bound triple of the
    decision replaced by values of the wrong type, NaN and the infinities."""
    import itertools
    from decimal import Decimal

    nan, inf = float('nan'), float('inf')
    beyond = 10 ** 400              # a whole number no float can hold: math.isnan / isfinite raise on it
    core = dict(action='BUY', auto_execute=True, state_running=True, paper_only=False, signal_quantity=0.0,
                pyramid_max_adds=0, bar_size_seconds=60.0, kill_switch=False, paper_trading=True, held_qty=0.0,
                already_executed_bar=False, cooldown_active=False, bar_age_seconds=10.0, stale_bar_multiple=3.0,
                live_armed=False, held_lots=0, bar_label='b', action_label='BUY')
    flag = [True, False, None, 1, '', 'x', nan]
    odd = dict(
        action=['BUY', 'SELL', '', None, 5],
        auto_execute=flag, state_running=flag, paper_only=flag, kill_switch=flag, paper_trading=flag,
        already_executed_bar=flag, cooldown_active=flag, live_armed=flag,
        signal_quantity=[25.0, -1.0, nan, inf, None, Decimal('5'), True, 'x', beyond],
        pyramid_max_adds=[1, 2, -1, nan, None, 2.5, inf, Decimal('2'), True, beyond],
        bar_size_seconds=[0.0, -5.0, nan, inf, 1e200, None, Decimal('60'), 'x', beyond],
        held_qty=[100.0, 0.5, -3.0, nan, inf, -inf, None, Decimal('7'), Decimal('NaN'), 'x', beyond, -beyond],
        bar_age_seconds=[None, 180.0, 180.001, nan, inf, -inf, 1e300, Decimal('10'), 'x', beyond, -beyond],
        stale_bar_multiple=[0.0, -1.0, nan, inf, 1e200, None, Decimal('3'), beyond],
        held_lots=[1, 2, 3, -1, nan, None, 2.5, Decimal('1'), inf, beyond],
    )
    for name, values in odd.items():
        for value in values:
            yield dict(core, **{name: value})
    for (first, values), (second, others) in itertools.combinations(odd.items(), 2):
        for value, other in itertools.product(values, others):
            yield dict(core, **{first: value, second: other})
    # A holding, with every lot bound and lot count: the pyramid branch.
    for held, bound, lots in itertools.product(
            [0.5, 100.0, nan], odd['pyramid_max_adds'] + [0], odd['held_lots'] + [0]):
        yield dict(core, held_qty=held, pyramid_max_adds=bound, held_lots=lots)


def _odd_books(count):
    """Books of up to three observations in which any cell - and the holding
    itself - may be of the wrong type, or a whole number too large for a float
    (``math.isnan`` and ``math.isfinite`` raise OverflowError on one; a clause
    that used either on the holding raised where the body answers, and went
    unnoticed because no holding drawn here was such a number). Seeded: the
    same books every run."""
    import random
    from decimal import Decimal

    nan, inf = float('nan'), float('inf')
    rng = random.Random(20261210)
    flags = [True, False, True, False, None, 1, 'yes']
    fills = [(), (10.0,), (60.0,), (30.0, 30.0), (nan,), (-1.0,), (inf,), (None,), ('forty',), ('40',),
             (Decimal('10'),), (True,), (10 ** 400,), [10.0], (1e308, 1e308)]
    for _ in range(count):
        book = tuple(
            IntentObservation(
                opening=rng.choice(flags), unsubmitted_close=rng.choice(flags), ownership_proven=rng.choice(flags),
                current_holding=rng.choice(flags), terminal=rng.choice(flags),
                unsent_waiting_close=rng.choice(flags), fills=rng.choice(fills), ambiguous=rng.choice(flags),
                checkpoint=rng.choice([0.0, 10.0, 40.0, None, nan, inf, -inf, '40', Decimal('40'), True, 10 ** 400]),
                covered=rng.choice(flags), entry=rng.choice([None, ENTRY, '2026-07-06T10:41:00+00:00', 5]))
            for _ in range(rng.randint(0, 3)))
        owned = rng.choice([40.0, 140.0, 0.0, 40.0, nan, inf, -inf, -5.0, None, '40', Decimal('40'), 40, True, [],
                            1e308, 10 ** 400, -(10 ** 400), 10 ** 400])
        yield owned, book, rng.choice(flags), rng.choice([None, ENTRY, '2026-07-06T10:40:00+00:00', 5])


def test_a_contract_never_changes_what_a_call_does():
    """A postcondition that raises where the body answers - or objects to an
    answer the body gives - is a behaviour change hiding in a decorator: deal
    contracts run on every call in production. Three have been written and
    withdrawn in this package on 2026-12-10: a clause that read a broker
    quantity of None with math.isfinite, the lot-bound clause of the decision
    worded as the complement of the body's test (false for a NaN lot bound,
    where the body opens), and a bound that read a holding of None with
    math.isnan. A fourth was found in review the day after: the same bound,
    guarded by type by then, still asked math.isnan about a holding that is an
    int too large for a float - OverflowError, where the body hands the
    holding back. The holdings drawn below held no such number; they do now.

    For EVERY contracted function of the three pure modules, over inputs of the
    wrong type as well as the right one: the contracted function and its bare
    body give the same value, or raise the same kind of exception."""
    import itertools

    from trader.trading import signal_decision as decision_module
    from trader.trading import submission_outcome as outcome_module

    odd = [None, '', 'x', 0, 1, -1, 1.5, float('nan'), float('inf'), -float('inf'), True, False, (),
           ('APPROVED',), [], object(), b'DEFERRED: x', 'DEFERRED: a UNKNOWN: b DEFERRED: c', 10 ** 400]
    facts = [True, False, None]
    odd_facts = [True, False, None, 1, '']
    texts = ['', 'rejected', 'DEFERRED: x', 'UNKNOWN: a DEFERRED: b', 'timeout refused', 'risk gate', None, 5,
             b'DEFERRED: x', 'REJECTED: intent a: DEFERRED: y', 'İ']
    claim_rows = [None, *itertools.product(
        ['REJECTED', 'RETRYABLE', 'CLAIMED', 'SUBMITTED', 'UNKNOWN', 'rejected', None, 5, []],
        [0, 1, -1, 0.0, float('nan'), None, '0', False, 10 ** 400])]
    cases = {
        'deferral_text': itertools.product(odd),
        'approval_reached': itertools.product(odd),
        'predates_process': itertools.product(odd, odd),
        'emergency_reduction_quantity': itertools.product(odd, odd),
        'never_submitted_verdict': itertools.product(
            facts, [(), ('APPROVED',), ('PENDING',), (None,), ('x', 'FAILED')], [True, False, None, 1],
            [True, False, None, 'yes'], [None, 'x', True, False, 1.0, float('nan')], [True, False, None, 0]),
        'submission_outcome': itertools.product(['OPEN', 'CLOSE', 'PROTECTIVE', 'X', None], *([facts] * 7)),
        'classify_submission': itertools.product(
            ['OPEN', 'CLOSE', 'PROTECTIVE', 'X', None, 5], odd_facts, odd_facts, texts, odd_facts, odd_facts),
        'emergency_inventory': _odd_books(20000),
        'decide': _odd_calls_of_decide(),
        # opening_rules (fix unit D23, decision 14a): the executor's own flag and what the trader stated, each
        # of any type - a whole statement, one with a field missing or of the wrong type, and no mapping at all.
        'opening_rules': itertools.product(
            [True, False, None, 1, 'paper'],
            [None, {}, [], 'paper', 5, object(),
             *({'account': account, 'paper_account': flag, 'mode': mode, 'boot_id': boot}
               for account in ('DU1', 'U1', '', None, 7)
               for flag in (True, False, None, 1, 'true')
               for mode in ('paper', 'live', 'Paper', None, 7)
               for boot in ('b', '', None)),
             {'account': 'DU1', 'paper_account': True, 'mode': 'paper'},
             {'paper_account': True, 'mode': 'paper', 'boot_id': 'b'}]),
        # claim_never_sent (fix unit D09, decision 18; the case was added when batch 8 was integrated - the unit
        # landed the contracted function and not its row here): whether the durable journal answered, of any
        # type, and the two claim rows - none, or a (status, reserved orders) pair holding values of any type.
        'claim_never_sent': itertools.product([True, False, None, 1, '', 'yes', 0, float('nan')],
                                              claim_rows, claim_rows),
        # stop_release_refusal (fix unit D06, decision 1): a kind and three statements of any type, the marks of
        # no row to two rows (each a boolean, None or something else), and the two quantities as its one
        # caller hands them (AutoExecutor._stated_fill: None or a float; a holding's quantity: a float).
        'stop_release_refusal': itertools.product(
            ['OPEN', 'CLOSE', 'PROTECTIVE', 'X', None], [True, False, None, 1], [True, False, None, 1],
            [(), (False,), (True,), (None,), (False, False), (False, True), (False, None), (0,), ('',)],
            [True, False, None, 1],
            [None, float('nan'), float('inf'), -float('inf'), -1.0, 0.0, 15.0, 40.0, 41.0],
            [40.0, 0.0, float('nan'), float('inf')]),
        # trader_proof (fix unit D10, decisions 18 and 19): the kind, whose process, the claim's status, its
        # reserved orders and whether an order is shown - each of any type. Its body compares and never raises.
        'trader_proof': itertools.product(
            ['OPEN', 'CLOSE', 'PROTECTIVE', 'X', None, 5, []], odd_facts,
            ['REJECTED', 'RETRYABLE', 'CLAIMED', 'SUBMITTED', 'UNKNOWN', 'rejected', None, 5, []],
            [0, 1, -1, 0.0, float('nan'), None, '0', False, 10 ** 400], [True, False, None, 0, '']),
    }
    contracted = {}
    for module in (decision_module, outcome_module, emergency_quantity_module):
        for name, function in vars(module).items():
            if '__mutmut' in name:
                continue        # the mutation run keeps a copy of each function per mutant, under such names
            if (callable(function) and getattr(function, '__module__', None) == module.__name__
                    and deal.introspection.unwrap(function) is not function):
                contracted[name] = function
    assert sorted(contracted) == sorted(cases), 'every contracted function of the three modules, and no other'

    counts = {}
    for name, calls in cases.items():
        function = contracted[name]
        bare = deal.introspection.unwrap(function)
        count = 0
        for arguments in calls:
            if isinstance(arguments, dict):
                assert _result_of(function, (), arguments) == _result_of(bare, (), arguments), (name, arguments)
            else:
                assert _result_of(function, arguments) == _result_of(bare, arguments), (name, arguments)
            count += 1
        counts[name] = count
    assert all(count >= 19 for count in counts.values()), counts
    assert counts['decide'] > 5000 and counts['classify_submission'] > 15000 and counts['emergency_inventory'] == 20000

    # A claim row that is NOT a pair (fix unit D09; integration of batch 8). Its one caller,
    # Trader.execution_snapshot, hands None or (str, int) and nothing else, so the rows above are every row
    # there is. Stated rather than left undrawn: the bare body raises on such a row where it reads it
    # (IndexError, TypeError), and claim_never_sent - alone of the functions above whose body can raise at
    # all - declares deal.safe, under which an exception of the body is reported as RaisesContractError. The
    # KIND of the failure differs there and nowhere else; an ANSWER of the body is never changed.
    function = contracted['claim_never_sent']
    bare = deal.introspection.unwrap(function)
    not_a_pair = [(), ('REJECTED',), ['RETRYABLE'], 5, 1.5, True, object()]
    a_pair = [None, ('REJECTED', 0), ('RETRYABLE', 0), ('RETRYABLE', 1), ('SUBMITTED', 1)]
    raised = answered = 0
    for read in (True, False, None, 1):
        for durable, memory in itertools.chain(itertools.product(not_a_pair, a_pair + not_a_pair),
                                               itertools.product(a_pair, not_a_pair)):
            of_the_body = _result_of(bare, (read, durable, memory))
            if of_the_body[0] == 'raised':
                assert of_the_body[1] in ('IndexError', 'TypeError'), (read, durable, memory)
                assert _result_of(function, (read, durable, memory)) == ('contract', 'RaisesContractError'), (
                    read, durable, memory)
                raised += 1
            else:
                assert _result_of(function, (read, durable, memory)) == of_the_body, (read, durable, memory)
                answered += 1
    assert (raised, answered) == (105, 371)     # it raises only when the durable journal answered (True)


def test_the_books_put_beside_their_bodies_hold_holdings_no_float_can_hold():
    """The comparison above says nothing about a kind of input it never draws:
    that is how the fourth clause got through. Of its 20,000 books, how many
    have a holding beyond the float range, and how many of those does the
    sizing answer (no receipt touches the holding) rather than refuse or fail?"""
    beyond = [(owned, book, scoped, expected) for owned, book, scoped, expected in _odd_books(20000)
              if isinstance(owned, int) and not isinstance(owned, bool) and abs(owned) > 1e308]
    assert len(beyond) > 2000
    bare = deal.introspection.unwrap(emergency_inventory)
    answered = [arguments for arguments in beyond if _result_of(bare, arguments)[0] == 'value']
    assert len(answered) > 500
    assert any(bare(*arguments).refusal is None and not bare(*arguments).superseded for arguments in answered)


def test_a_holding_that_is_a_whole_number_too_large_for_a_float_comes_back_as_it_went_in():
    """The fourth clause, by name. ``math.isnan(10 ** 400)`` raises OverflowError
    ("int too large to convert to float"). The sizing does no arithmetic on a
    holding that no receipt touches - it hands it back - and the contract's
    bound must not be what raises: NaN is the one number that differs from
    itself, and asking that converts nothing. Not reachable from the executor,
    which converts the published quantity with float() before it calls."""
    beyond = 10 ** 400
    untouched = (_observation(unsubmitted_close=True), _observation(terminal=True),
                 _observation(current_holding=False, fills=(5.0,)))
    for sizing in (emergency_inventory, deal.introspection.unwrap(emergency_inventory)):
        assert sizing(beyond, (), False, None) == EmergencySizing(beyond, None, False)
        assert sizing(-beyond, (), True, ENTRY) == EmergencySizing(-beyond, None, False)
        assert sizing(beyond, untouched, True, ENTRY) == EmergencySizing(beyond, None, False)
        # A receipt that counts needs arithmetic such a holding cannot do: the
        # body's own error (declared by the contract), with or without it.
        with pytest.raises(OverflowError):
            sizing(beyond, (_observation(opening=True, terminal=True, fills=(1.0,)),), False, None)
    assert emergency_inventory_as_reached(beyond, [], False, None) == EmergencySizing(beyond, None, False)
    # ...and a NaN holding is still not held to the bound (it compares with nothing).
    unreadable = emergency_inventory(float('nan'), (), False, None)
    assert unreadable.quantity != unreadable.quantity and unreadable.refusal is None


@pytest.mark.parametrize('evidence', [dict(proposal_id=101), dict(order_ids=[777])],
                         ids=['it-recorded-a-proposal', 'it-recorded-an-order-id'])
def test_a_waiting_close_that_got_as_far_as_a_proposal_or_an_order_holds_the_emergency_back(
        tmp_path, monkeypatch, evidence):
    """The other side of the deferred close above. A WAITING close is provably
    unsent only while it has NO proposal and NO order id. Once it records
    either, something may be at the broker that nobody has reconciled: the
    emergency exit stays pending rather than selling beside it.

    (Found by mutating the hand-off: ignoring either clause passed every test.)"""
    import sys

    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor)
    sdk.accepted.append(dict(orderId=555, orderRef='proposal', conId=CONID, status='Submitted', action='SELL',
                             orderType='STP', totalQuantity=100.0, filled=0.0, clientIntentId='proposal:12'))
    approve = sdk.approve

    def deferring(pid, **kwargs):
        if sdk.propose_calls[-1]['action'] != 'SELL':
            return approve(pid)
        sdk.approve_calls.append(pid)
        return FakeResult(ok=False, error=DEFERRED)

    monkeypatch.setattr(sdk, 'approve', deferring)
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    close, = executor.intents.all(kind='CLOSE')
    executor.intents.update(close, **evidence)
    close = executor.intents.get(close['intent_id'])
    assert close['status'] == 'WAITING'
    assert bool(close['payload'].get('proposal_id')) != bool(close['payload'].get('order_ids')), 'exactly one of them'
    calls = _endpoint(sdk)
    faults = []
    monkeypatch.setattr('trader.strategy.auto_executor.logging.exception',
                        lambda message, *args, **kwargs: faults.append(sys.exc_info()[1]))

    executor._remember_emergency_exit(OWNER, CONID, TS + pd.Timedelta(minutes=2),
                                      'time exit (local state unavailable)',
                                      entry_bar_ts=TS, capture_explicit=False)
    executor._snapshot_cache = None
    executor._retry_emergency_exits()

    assert calls == [], 'nothing is sold while that close is unaccounted for'
    assert [(type(fault), str(fault)) for fault in faults] == [
        (AutoExecutionError, 'unresolved broker execution; emergency exit remains pending')]
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140
