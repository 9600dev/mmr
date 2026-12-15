"""A strategy exit that is waiting says so: once, with what it waits for and what releases it (BUG-168).

``AutoExecutor._advance_close`` can leave a close unsent for as long as an
operator takes to notice, and each of these was a bare ``return``:

1. behind an entry or add of the strategy's own that has no broker order;
2. behind a protective stop attempt with no order number;
3. after its stop was cancelled, while the account position cannot be read;
4. as a submission whose outcome is unknown, waiting for the trader's proof;
5. while the trader's position read or order snapshot stays incomplete
   (an ordinary moment - said only once it has lasted a minute).

Measured for the first on the tree before this file: a SELL signal and four
management passes, no SELL at the broker and no record at INFO or above.

Each now writes ONE line per close and cause in the strategy log, and the
PENDING answer of `mmr close` carries the same sentence (``waits_for``; the
``detail`` it always had is unchanged). `mmr strategies intents` says what
really waits. Nothing else changes: every test below also states what was
sent, cancelled and filed, which is what it was before.

The lines are NOT written to the executor's decision log: its rows are
compared whole by the landed tests of these very waits.
"""
import datetime as dt
import logging

import pandas as pd
import pytest

from review.test_review_strategy_contract import FakeResult, TS, make_work
from test_auto_executor import _native_submit_read_intents, native_submit_owner  # noqa: F401 - the fixture
from test_intent_support import CONID, OWNER, SnapshotSDK, build_executor, clock as fake_clock, open_owned  # noqa: F401
from test_intent_unknown_after_clean_refusal import (  # noqa: F401 - fixtures
    _need, _sells, clock, owner)
from test_protective_unknown_reservation import CONID as STOP_CONID, OWNER as STOP_OWNER
from test_protective_unknown_reservation import unknown_protection  # noqa: F401 - the fixture
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module

WAITING = 'is WAITING and has NOT been sent'
LOGGER = auto_executor_module.logging.name


def _waits(caplog, close_id=None):
    """The lines that say a close is waiting (optionally: this close)."""
    return [record for record in caplog.records
            if WAITING in record.getMessage() and (close_id is None or close_id in record.getMessage())]


def _decision_rows(executor):
    return executor.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log ORDER BY created', fetch='all')


# --------------------------------------------------------------------------- 1. behind an entry

def _an_open_the_trader_has_not_reached_yet(ctx, monkeypatch, **work):
    """An add whose reply was given up on while its request was still queued at
    the trader: the executor files it UNKNOWN with no order ids, and the
    trader's journal holds no claim for it and no order - nothing that proves
    it was never sent (the state of ``test_an_open_the_trader_had_not_reached_
    yet_is_not_taken_for_one_that_was_never_sent`` in the file the fixtures
    come from). The request is never served here: the add stays as it is."""
    place = ctx.rpc.place_expressive_order
    queued = []
    before = len(ctx.server.placed)

    def given_up_on(**kwargs):
        queued.append(kwargs)
        raise TimeoutError('RPC place_expressive_order timed out after 30s; outcome UNKNOWN')

    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', given_up_on)
    ctx.manager._process_signal(ctx.work(**work))
    monkeypatch.setattr(ctx.rpc, 'place_expressive_order', place)
    _need(len(queued) == 1 and len(ctx.server.placed) == before, 'the request was not left queued')
    unknown = [i for i in _native_submit_read_intents(ctx) if i['status'] == 'UNKNOWN']
    _need(len(unknown) == 1, 'the executor did not file exactly one UNKNOWN open')
    intent = unknown[0]
    _need(intent['kind'] == 'OPEN' and not intent['payload'].get('order_ids'), 'the executor recorded order ids')
    broker_intent = intent['payload'].get('broker_intent_id') or intent['intent_id']
    _need(ctx.server.server_order_journal().get(broker_intent) is None, 'the trader holds a claim for the add')
    return intent


def _a_stack_and_a_phantom_add(ctx, monkeypatch, clock):
    """A filled first lot and an add with no broker order that the close waits
    behind.

    Integration, batch 15, for fix unit D10 (BUG-85; the owner's decisions 18
    and 19: "open and close are resolved (the close retried) once the trader's
    journal shows the claim ended with no reserved order"). The add was staged
    as a CLEAN REFUSAL whose reply was lost - the trader's journal shows its
    claim REJECTED with nothing reserved. D10 retires exactly that add on the
    executor's next pass ("An exit of a pyramiding holding that waited behind
    an add that never left now goes out on the next pass"), so a close behind
    it no longer waits and there was nothing left for these tests to hear. The
    add is now one the trader had NOT REACHED when its reply was given up on:
    no claim, no order, no proof - the close still waits behind it, as D10
    keeps it ("the trader shows nothing for it" is not proof). Every assertion
    of the two tests that use this is the one it was."""
    ctx.manager._process_signal(ctx.work(quantity=4, pyramid_max_adds=2))
    opening, = ctx.server.placed
    ctx.fill(opening)
    ctx.manager.manage_positions()
    _need(ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4, 'no filled first lot')
    clock['now'] += pd.Timedelta(minutes=5)
    add = _an_open_the_trader_has_not_reached_yet(
        ctx, monkeypatch, quantity=4, pyramid_max_adds=2, bar_ts=TS + pd.Timedelta(minutes=5))
    clock['now'] += pd.Timedelta(minutes=5)
    return add


def test_a_close_behind_an_entry_with_no_broker_order_says_so_once(owner, monkeypatch, clock, caplog):
    ctx = owner
    add = _a_stack_and_a_phantom_add(ctx, monkeypatch, clock)
    decided = _decision_rows(ctx.manager)
    sell_bar = TS + pd.Timedelta(minutes=10)

    with caplog.at_level(logging.INFO, logger=LOGGER):
        ctx.manager._process_signal(ctx.work(action=Action.SELL, quantity=0, pyramid_max_adds=2, bar_ts=sell_bar))
        for _ in range(4):
            ctx.manager.manage_positions()

    close, = ctx.manager.intents.all(kind='CLOSE', active=True)
    said = _waits(caplog, close['intent_id'])
    assert len(said) == 1, 'one line per waiting close and cause, however many passes'
    line = said[0].getMessage()
    assert said[0].levelno == logging.WARNING
    assert add['intent_id'] in line and 'no broker order on record' in line
    assert f'mmr strategies resolve-intent {add["intent_id"]}' in line
    assert f'mmr strategies intents --strategy {ctx.owner} --conid {ctx.contract.conId}' in line
    # nothing else changed: the close still waits, nothing was sold, and the
    # report is not a decision (a row could mark the bar as executed)
    assert close['status'] == 'WAITING' and _sells(ctx) == []
    assert _decision_rows(ctx.manager) == decided
    assert not ctx.manager.state.executed_for_bar(ctx.owner, ctx.contract.conId, sell_bar)


def test_the_control_without_a_phantom_add_says_nothing(owner, clock, caplog):
    ctx = owner
    ctx.manager._process_signal(ctx.work(quantity=4, pyramid_max_adds=2))
    opening, = ctx.server.placed
    ctx.fill(opening)
    ctx.manager.manage_positions()
    clock['now'] += pd.Timedelta(minutes=10)
    with caplog.at_level(logging.INFO, logger=LOGGER):
        ctx.manager._process_signal(ctx.work(action=Action.SELL, quantity=0, pyramid_max_adds=2,
                                             bar_ts=TS + pd.Timedelta(minutes=10)))
        ctx.manager.manage_positions()
    assert _sells(ctx) == [4.0]
    assert _waits(caplog) == []


def test_mmr_close_of_a_holding_behind_such_an_entry_names_the_entry(owner, monkeypatch, clock, caplog):
    ctx = owner
    add = _a_stack_and_a_phantom_add(ctx, monkeypatch, clock)

    with caplog.at_level(logging.INFO, logger=LOGGER):
        report = ctx.manager._operator_close_on_worker(ctx.owner, ctx.contract.conId, 'operator says so')

    assert report['status'] == 'PENDING' and report['order_ids'] == [] and _sells(ctx) == []
    assert report['detail'] == ('the close is a durable request and is retried every management pass; '
                                f'`mmr strategies intents --strategy {ctx.owner}` shows what it waits for'), (
        'the detail it always had')
    assert add['intent_id'] in report['waits_for']
    assert f'mmr strategies resolve-intent {add["intent_id"]}' in report['waits_for']
    line, = _waits(caplog, report['intent_id'])
    assert report['waits_for'] in line.getMessage(), 'the answer and the log carry the same sentence'


# --------------------------------------------------------------------------- 4. the close itself unknown

def _a_close_filed_unknown(tmp_path, monkeypatch):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor)
    original = sdk.approve

    def approve(pid, **kwargs):
        if sdk.propose_calls[-1]['action'] == 'SELL':
            sdk.approve_calls.append(pid)
            return FakeResult(ok=False, error=f'Proposal #{pid} not found')
        return original(pid)

    monkeypatch.setattr(sdk, 'approve', approve)
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    close, = executor.intents.all(kind='CLOSE', active=True)
    _need(close['status'] == 'UNKNOWN' and close['payload'].get('proposal_id') == 101, f'filed: {close}')
    return sdk, executor, close


def test_a_close_filed_unknown_says_once_that_it_waits_for_the_traders_proof(
        tmp_path, monkeypatch, fake_clock, caplog):
    sdk, executor, close = _a_close_filed_unknown(tmp_path, monkeypatch)
    sent = list(sdk.approve_calls)

    with caplog.at_level(logging.INFO, logger=LOGGER):
        for _ in range(4):
            executor.manage_positions()

    said = _waits(caplog, close['intent_id'])
    assert len(said) == 1 and said[0].levelno == logging.WARNING
    line = said[0].getMessage()
    assert 'proposal #101' in line and 'the trader has not proved that nothing was sent' in line
    assert 'the holding may have NO stop' in line
    assert f'mmr strategies resolve-intent {close["intent_id"]}' in line
    assert sdk.approve_calls == sent and not sdk.active_stops, 'nothing was sent again, no stop was put back'
    still, = executor.intents.all(kind='CLOSE', active=True)
    assert still['intent_id'] == close['intent_id'] and still['status'] == 'UNKNOWN'

    row, = [row for row in executor.list_execution_intents(OWNER, CONID) if row['kind'] == 'CLOSE']
    assert 'is not retried until the trader proves nothing was sent or an operator resolves it' in row['blocking']
    assert row['blocking'].startswith('blocks opens; exit pending')

    report = executor._operator_close_report(OWNER, CONID, 140.0)
    assert report['status'] == 'PENDING'
    assert report['waits_for'] in line, 'the PENDING answer carries the same sentence'
    assert report['detail'] == 'Proposal #101 not found', 'the detail it always had'


# --------------------------------------------------------------------------- 2. behind a stop attempt

def test_a_close_behind_a_stop_attempt_with_no_order_number_says_so_once(unknown_protection, caplog):
    ctx = unknown_protection
    executor = ctx.executor
    executor._snapshot_cache = None

    with caplog.at_level(logging.INFO, logger=LOGGER):
        executor._execute_close(STOP_OWNER, STOP_CONID, ctx.entry + dt.timedelta(minutes=1),
                                40, 'explicit close while protective outcome is unknown')
        for _ in range(3):
            executor.manage_positions()

    close, = executor.intents.all(kind='CLOSE', active=True)
    said = _waits(caplog, close['intent_id'])
    assert len(said) == 1 and said[0].levelno == logging.WARNING
    line = said[0].getMessage()
    assert ctx.protective['intent_id'] in line and 'no order number on record' in line
    assert f'mmr strategies resolve-intent {ctx.protective["intent_id"]}' in line
    assert ctx.proposals == [] and ctx.trader.placed == [] and len(ctx.attempts) == 1, 'nothing new was sent'
    blocks = {row['kind']: row['blocking'] for row in executor.list_execution_intents(STOP_OWNER, STOP_CONID)}
    assert 'blocks exits and its own repair' in blocks['PROTECTIVE']
    assert blocks['PROTECTIVE'].startswith('blocks opens (protective placement not yet acknowledged)')


# --------------------------------------------------------------------------- 3. stop cancelled, position unreadable

class _PositionsGoDark(SnapshotSDK):
    """The trader's position read becomes incomplete once the stop is cancelled."""

    def __init__(self):
        super().__init__()
        self.positions_complete = True

    def cancel(self, oid):
        result = super().cancel(oid)
        self.positions_complete = False
        return result

    def execution_snapshot(self, intent_id='', order_ids=None):
        return dict(super().execution_snapshot(intent_id, order_ids), positions_complete=self.positions_complete)


def test_a_close_whose_stop_is_cancelled_while_the_position_cannot_be_read_says_the_holding_has_no_stop(
        tmp_path, monkeypatch, fake_clock, caplog):
    sdk = _PositionsGoDark()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor)
    stop = executor.state.open_position(OWNER, CONID)['protective_order_id']

    with caplog.at_level(logging.INFO, logger=LOGGER):
        executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        for _ in range(4):
            fake_clock.advance(30)          # well past the interval of the incomplete-read line
            executor.manage_positions()

    close, = executor.intents.all(kind='CLOSE', active=True)
    said = _waits(caplog, close['intent_id'])
    assert len(said) == 1, 'one line while it lasts - also from the passes that stop at the first position read'
    line = said[0].getMessage()
    assert said[0].levelno == logging.WARNING
    assert f'order(s) {stop}' in line and 'has been cancelled for this close' in line
    assert 'the holding has NO protective stop until the position reads again' in line
    assert 'positions_complete=False' in line
    assert sdk.cancel_calls == [stop] and sdk.approve_calls == [100], 'the stop was cancelled once, nothing sold'
    assert executor._operator_close_report(OWNER, CONID, 140.0)['waits_for'] in line

    sdk.positions_complete = True
    caplog.clear()
    with caplog.at_level(logging.INFO, logger=LOGGER):
        executor.manage_positions()
    assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0, 'the close went out'
    assert _waits(caplog) == []
    assert not executor._close_wait_sentences and not executor._waits_said, 'the wait is forgotten with the close'


# --------------------------------------------------------------------------- 5. a read that stays incomplete

@pytest.mark.parametrize('what', ['the order snapshot', 'the position read'])
def test_a_read_that_stays_incomplete_is_said_once_after_a_minute_and_not_before(
        tmp_path, monkeypatch, fake_clock, caplog, what):
    sdk = _PositionsGoDark()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor)
    stop = executor.state.open_position(OWNER, CONID)['protective_order_id']
    if what == 'the order snapshot':
        sdk.complete = False
    else:
        sdk.positions_complete = False

    with caplog.at_level(logging.INFO, logger=LOGGER):
        executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        for _ in range(5):
            fake_clock.advance(10)
            executor.manage_positions()
        assert _waits(caplog) == [], 'fifty seconds is an ordinary moment'
        for _ in range(5):
            fake_clock.advance(10)
            executor.manage_positions()

    close, = executor.intents.all(kind='CLOSE', active=True)
    said = _waits(caplog, close['intent_id'])
    assert len(said) == 1 and said[0].levelno == logging.WARNING
    line = said[0].getMessage()
    assert 'has stayed incomplete for longer than 60s' in line
    assert ('complete=False' if what == 'the order snapshot' else 'positions_complete=False') in line
    assert 'wait for a complete read' in line
    assert stop in sdk.active_stops and sdk.cancel_calls == [] and sdk.approve_calls == [100], (
        'the stop still works, nothing was cancelled or sold')

    sdk.complete = sdk.positions_complete = True
    monkeypatch.setattr(sdk, 'cancel', lambda oid: SnapshotSDK.cancel(sdk, oid))    # the read stays complete
    executor.manage_positions()
    assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0, 'the close went out'


def test_a_report_that_fails_is_never_a_reason_for_the_close_to_fail(tmp_path, monkeypatch, fake_clock):
    """Three of the returns stand inside the try whose handler starts an
    EMERGENCY exit: a report that raised there would add a second submitter."""
    sdk = _PositionsGoDark()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor)

    def broken(*args, **kwargs):
        raise RuntimeError('the report is broken')

    monkeypatch.setattr(executor, '_say_wait', broken)
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    executor.manage_positions()
    close, = executor.intents.all(kind='CLOSE', active=True)
    assert close['status'] == 'WAITING' and executor._emergency_exits == {}
    sdk.positions_complete = True
    monkeypatch.setattr(sdk, 'cancel', lambda oid: SnapshotSDK.cancel(sdk, oid))
    executor.manage_positions()
    assert executor.state.open_position(OWNER, CONID) is None and sdk.approve_calls == [100, 101]


def test_a_read_that_comes_back_within_the_minute_is_never_mentioned(tmp_path, monkeypatch, fake_clock, caplog):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor)
    sdk.complete = False
    with caplog.at_level(logging.INFO, logger=LOGGER):
        executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        fake_clock.advance(30)
        executor.manage_positions()
        sdk.complete = True
        fake_clock.advance(40)
        executor.manage_positions()
    assert executor.state.open_position(OWNER, CONID) is None
    assert _waits(caplog) == []
