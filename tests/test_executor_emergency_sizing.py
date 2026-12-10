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
