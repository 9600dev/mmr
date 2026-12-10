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


# ---------------------------------------------------------------------------
# The sizing is trader/trading/emergency_quantity.py; the executor reads the
# facts. These pin the hand-off and the contract (they need the new module).
# ---------------------------------------------------------------------------

import deal  # noqa: E402

from trader.strategy import auto_executor as auto_executor_module  # noqa: E402
from trader.trading.emergency_quantity import (  # noqa: E402
    EmergencySizing, IntentObservation, emergency_inventory, emergency_reduction_quantity,
)


@pytest.fixture
def sized(monkeypatch):
    """Every book the executor hands to the sizing, with the answers."""
    calls = []

    def inventory(owned, observations, scoped, expected_entry):
        answer = emergency_inventory(owned, observations, scoped, expected_entry)
        calls.append(('inventory', owned, observations, scoped, expected_entry, answer))
        return answer

    def reduction(owned_now, broker_quantity):
        answer = emergency_reduction_quantity(owned_now, broker_quantity)
        calls.append(('reduction', owned_now, broker_quantity, answer))
        return answer

    monkeypatch.setattr(auto_executor_module, 'emergency_inventory', inventory)
    monkeypatch.setattr(auto_executor_module, 'emergency_reduction_quantity', reduction)
    return calls


def _observation(**changes):
    quiet = dict(opening=False, unsubmitted_close=False, ownership_proven=True, current_holding=True,
                 terminal=False, unsent_waiting_close=False, fills=(), ambiguous=False, checkpoint=0.0,
                 covered=False, entry=None)
    return IntentObservation(**dict(quiet, **changes))


class TestTheExecutorHandsTheSizingTheFactsAsTheyAre:
    def test_a_filled_opening_its_working_stop_and_the_close_that_faulted(self, tmp_path, monkeypatch, sized):
        """The book of the pinned case, intent by intent, in journal order."""
        executor, sdk, calls = _emergency(tmp_path, monkeypatch, broker=60.0)
        (_inventory, owned, observations, scoped, expected_entry, answer), reduction = sized
        assert (owned, scoped, expected_entry) == (140.0, True, None)
        entry = '2026-07-06T10:39:00+00:00'
        assert observations == (
            # the BUY: filled 140, all of it published
            _observation(opening=True, ownership_proven=False, current_holding=False, terminal=True,
                         fills=(140.0,), checkpoint=140.0, covered=True, entry=entry),
            # its stop: working at the broker, nothing filled
            _observation(fills=(0.0,)),
            # the durable close that faulted before anything was submitted
            _observation(unsubmitted_close=True, unsent_waiting_close=True, ownership_proven=False,
                         current_holding=False),
        )
        assert answer == EmergencySizing(140.0, None, False)
        assert reduction == ('reduction', 140.0, 60.0, 60.0)
        assert [call['quantity'] for call in calls] == [60.0]

    @pytest.mark.parametrize('retry_owner', [60], indirect=True)
    def test_a_timer_request_carries_its_entry_and_no_scope(self, retry_owner, sized):
        """A BUY of 60 with 40 filled and published; the broker then shows 60."""
        ctx = retry_owner
        remember(ctx, timer=True)
        ctx.sdk.accepted[0].update(filled=60, status='Filled')
        ctx.sdk.broker[CONID] = 160.0
        ctx.executor._snapshot_cache = None
        ctx.executor._retry_emergency_exits()
        (_inventory, owned, observations, scoped, expected_entry, answer), reduction = sized
        assert (owned, scoped, expected_entry) == (40.0, False, '2026-07-06T10:39:00+00:00')
        opening, = observations
        assert (opening.fills, opening.checkpoint, opening.covered, opening.terminal) == ((60,), 40.0, False, False)
        assert opening.entry == '2026-07-06T10:39:00+00:00' and opening.opening is True
        assert answer == EmergencySizing(60.0, None, False) and reduction == ('reduction', 60.0, 160.0, 60.0)

    def test_a_deferred_close_is_handed_over_as_waiting_and_unsent(self, tmp_path, monkeypatch, sized):
        test_a_close_the_trader_deferred_does_not_block_the_emergency_reduction(tmp_path, monkeypatch)
        (_inventory, _owned, observations, _scoped, _entry, answer), _reduction = sized
        deferred = [seen for seen in observations if seen.unsent_waiting_close]
        assert deferred == [_observation(unsent_waiting_close=True)]
        assert answer == EmergencySizing(140.0, None, False)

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
        deal.cases(emergency_reduction_quantity, count=300)()

    @pytest.mark.parametrize('broker', [None, 'sixty', object(), [60.0]])
    def test_a_broker_quantity_that_is_not_a_number_at_all_answers_nothing_without_raising(self, broker):
        """The clamp's own rule (order_math.reducible_quantity), and a
        postcondition must never be what raises. The executor cannot hand one
        over - it builds the broker map with float() - a direct caller can."""
        assert emergency_reduction_quantity(140.0, broker) == 0.0


def test_a_contract_never_changes_what_a_call_does():
    """A postcondition that raises where the body answers is a behaviour change
    hiding in a decorator (one such clause was written and withdrawn on
    2026-12-10: it read a broker quantity of None with math.isfinite).

    For every contracted function of the two pure modules whose arguments are
    not all numbers, over inputs of the wrong type as well as the right one:
    the contracted function and its bare body give the same value, or raise
    the same kind of exception."""
    import itertools

    from trader.trading import submission_outcome as outcome_module

    def result_of(function, arguments):
        try:
            return 'value', repr(function(*arguments))
        except deal.ContractError as violation:
            return 'contract', type(violation).__name__
        except Exception as raised:   # noqa: BLE001 - the kind of failure is the datum
            return 'raised', type(raised).__name__

    odd = [None, '', 'x', 0, 1, -1, 1.5, float('nan'), float('inf'), -float('inf'), True, False, (),
           ('APPROVED',), [], object(), b'DEFERRED: x', 'DEFERRED: a UNKNOWN: b DEFERRED: c', 10 ** 400]
    facts = [True, False, None]
    cases = [
        (outcome_module.deferral_text, itertools.product(odd)),
        (outcome_module.approval_reached, itertools.product(odd)),
        (outcome_module.predates_process, itertools.product(odd, odd)),
        (emergency_reduction_quantity, itertools.product(odd, odd)),
        (outcome_module.never_submitted_verdict, itertools.product(
            facts, [(), ('APPROVED',), ('PENDING',), (None,), ('x', 'FAILED')], [True, False, None, 1],
            [True, False, None, 'yes'], [None, 'x', True, False, 1.0, float('nan')], [True, False, None, 0])),
        (outcome_module.submission_outcome, itertools.product(
            ['OPEN', 'CLOSE', 'PROTECTIVE', 'X', None], *([facts] * 7))),
    ]
    for function, calls in cases:
        bare = deal.introspection.unwrap(function)
        assert bare is not function
        count = 0
        for arguments in calls:
            assert result_of(function, arguments) == result_of(bare, arguments), (function.__name__, arguments)
            count += 1
        assert count >= 19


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
