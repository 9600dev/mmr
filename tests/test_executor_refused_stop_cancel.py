"""When the trader REFUSES to cancel a strategy's stop, the close that waits on it says so (BUG-271).

A strategy's close cancels the holding's own protective stop before it is
sent. When the trader refuses that cancel (not: has not confirmed it yet) the
executor asks again on every management pass for as long as the cause lasts.

As found on the tree before this file: N passes, N cancel requests, N
WARNINGs "protective cancellation remains pending: 900 (...)" - the line of a
cancel that is slow - no line naming the close, the CLOSE intent WAITING.

Now: the same N cancel requests (the retry is untouched) and ONE ERROR that
names the close, the stop, the trader's reason and that the close has NOT
been sent; it is said again every ``CLOSE_WAIT_REPEAT_S`` while it lasts. A
cancel that is merely unconfirmed still writes the WARNING and no ERROR.
"""
import logging

import pandas as pd

from review.test_review_strategy_contract import FakeResult, TS, make_work
from test_intent_support import CONID, OWNER, SnapshotSDK, build_executor, clock, open_owned  # noqa: F401
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy.auto_executor import AutoExecutor

LOGGER = auto_executor_module.logging.name
REASON = 'order 900 was NOT cancelled: no order 900 is known to this trader session; nothing was sent'
PENDING = 'protective cancellation remains pending'


def _a_holding_whose_stop_cancel_is_refused(tmp_path, monkeypatch):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor)
    stop = executor.state.open_position(OWNER, CONID)['protective_order_id']
    assert stop == 900
    state = dict(refuse=True)
    cancel = sdk.cancel

    def refused(oid):
        if state['refuse'] and oid == stop:
            sdk.cancel_calls.append(oid)
            return FakeResult(ok=False, error=REASON)
        return cancel(oid)

    monkeypatch.setattr(sdk, 'cancel', refused)
    return sdk, executor, stop, state


def _records(caplog, level):
    return [record.getMessage() for record in caplog.records if record.levelno == level]


def test_a_close_waiting_on_a_refused_stop_cancel_says_so_in_one_error(tmp_path, monkeypatch, clock, caplog):
    sdk, executor, stop, _ = _a_holding_whose_stop_cancel_is_refused(tmp_path, monkeypatch)

    with caplog.at_level(logging.INFO, logger=LOGGER):
        executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        for _ in range(3):
            clock.advance(1)
            executor.manage_positions()

    close, = executor.intents.all(kind='CLOSE', active=True)
    assert close['status'] == 'WAITING' and not close['payload'].get('order_ids')
    assert sdk.cancel_calls == [stop] * 4, 'the cancel is asked on every pass, as before'
    assert stop in sdk.active_stops and sdk.approve_calls == [100], 'the stop still works; nothing was sold'
    error, = _records(caplog, logging.ERROR)
    assert close['intent_id'] in error and 'is WAITING and has NOT been sent' in error
    assert f"REFUSED to cancel the holding's protective stop {stop}" in error and REASON in error
    assert 'the CLOSE is waiting on that cancel and goes out as soon as it is made' in error
    assert not [line for line in _records(caplog, logging.WARNING) if PENDING in line], (
        'a refusal is not the line of a cancel that is slow')
    assert executor._operator_close_report(OWNER, CONID, 140.0)['waits_for'] in error


def test_the_error_is_said_again_at_intervals_and_the_close_goes_out_when_the_cancel_is_made(
        tmp_path, monkeypatch, clock, caplog):
    sdk, executor, stop, state = _a_holding_whose_stop_cancel_is_refused(tmp_path, monkeypatch)

    with caplog.at_level(logging.INFO, logger=LOGGER):
        executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        for _ in range(4):
            clock.advance(AutoExecutor.CLOSE_WAIT_REPEAT_S / 2)       # two intervals in four passes
            executor.manage_positions()
        errors = _records(caplog, logging.ERROR)
        assert len(errors) == 3 and '(still)' not in errors[0] and all('(still)' in line for line in errors[1:])
        assert sdk.cancel_calls == [stop] * 5

        state['refuse'] = False
        caplog.clear()
        executor.manage_positions()
    assert sdk.approve_calls == [100, 101] and executor.state.open_position(OWNER, CONID) is None
    assert sdk.broker[CONID] == 0 and not sdk.active_stops
    assert _records(caplog, logging.ERROR) == []


def test_a_cancel_that_is_merely_unconfirmed_is_still_the_warning_and_no_error(
        tmp_path, monkeypatch, clock, caplog):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor)
    stop = executor.state.open_position(OWNER, CONID)['protective_order_id']
    monkeypatch.setattr(executor, 'CANCEL_CONFIRM_POLLS', 0)

    def accepted_and_not_confirmed(oid):
        sdk.cancel_calls.append(oid)
        return FakeResult(ok=True)

    monkeypatch.setattr(sdk, 'cancel', accepted_and_not_confirmed)
    with caplog.at_level(logging.INFO, logger=LOGGER):
        executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        executor.manage_positions()

    assert sdk.cancel_calls == [stop] * 2
    assert len([line for line in _records(caplog, logging.WARNING) if PENDING in line]) == 2
    assert _records(caplog, logging.ERROR) == []
    assert 'waits_for' not in executor._operator_close_report(OWNER, CONID, 140.0)


def test_a_refused_cancel_that_no_close_waits_on_is_one_error_too(tmp_path, monkeypatch, clock, caplog):
    sdk, executor, stop, _ = _a_holding_whose_stop_cancel_is_refused(tmp_path, monkeypatch)

    with caplog.at_level(logging.INFO, logger=LOGGER):
        for _ in range(3):
            assert executor._cancel_protective(OWNER, CONID, stop, 'resize protective to actual fills') is False

    error, = _records(caplog, logging.ERROR)
    assert f"REFUSED to cancel the holding's protective stop {stop} (resize protective to actual fills)" in error
    assert REASON in error and 'what it was for has not been done' in error and 'CLOSE' not in error
    assert not [line for line in _records(caplog, logging.WARNING) if PENDING in line]
    assert sdk.cancel_calls == [stop] * 3 and stop in sdk.active_stops
