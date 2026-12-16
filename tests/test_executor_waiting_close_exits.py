"""Exits in the states unit C40 newly reports on: what reaches the broker is what reached it before.

C40 (BUG-168, BUG-271, BUG-270) adds log lines and report fields at the
places where ``AutoExecutor._advance_close`` leaves a strategy's close unsent,
and words a deferral the executor predicted as its own. It must send, cancel,
retry and file nothing differently.

Each scenario below drives a real ``AutoExecutor`` through one exit in one of
those states - while it waits, and again once what it waited for is gone -
and records what was proposed, approved and cancelled, the stops placed and
working, the account position, the holding and the executor's intents.
``BEFORE`` is that record as produced by the tree BEFORE the unit
(d34c447b, a scratch worktree, the same scenario functions): the test is that
the tree as it is now produces the same.
"""
import pandas as pd
import pytest

from review.test_review_strategy_contract import FakeResult, TS, make_work
from test_intent_support import CONID, OWNER, SnapshotSDK, build_executor, clock, open_owned  # noqa: F401
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module


class _Broker(SnapshotSDK):
    def __init__(self):
        super().__init__()
        self.positions_complete = True
        self.refuse_cancel = False
        self.dark_after_cancel = False
        self.lose_the_sell = False

    def cancel(self, oid):
        if self.refuse_cancel:
            self.cancel_calls.append(oid)
            return FakeResult(ok=False, error=f'order {oid} was NOT cancelled: no order {oid} is known')
        result = super().cancel(oid)
        if self.dark_after_cancel:
            self.positions_complete = False
        return result

    def approve(self, pid, **kwargs):
        if self.lose_the_sell and self.propose_calls[-1]['action'] == 'SELL':
            self.approve_calls.append(pid)
            return FakeResult(ok=False, error=f'Proposal #{pid} not found')
        return super().approve(pid)

    def execution_snapshot(self, intent_id='', order_ids=None):
        return dict(super().execution_snapshot(intent_id, order_ids), positions_complete=self.positions_complete)


def _seen(sdk, executor):
    holding = executor.state.open_position(OWNER, CONID)
    return dict(
        proposed=[(call['action'], call.get('quantity')) for call in sdk.propose_calls],
        approved=list(sdk.approve_calls), cancelled=list(sdk.cancel_calls),
        stops_placed=len(sdk.protective_calls), working_stops=sorted(sdk.active_stops),
        account=sdk.broker.get(CONID), holding=holding['quantity'] if holding else None,
        tracked_stop=holding['protective_order_id'] if holding else None,
        intents=sorted((intent['kind'], intent['status'], sorted(intent['payload'].get('order_ids') or []))
                       for intent in executor.intents.all()))


def _sell(executor):
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))


def _passes(executor, clock, count=3, seconds=1.0):
    for _ in range(count):
        clock.advance(seconds)
        executor.manage_positions()


def _nothing_in_the_way(sdk, executor, clock):
    _sell(executor)
    return [_seen(sdk, executor)]


def _stop_cancel_refused_then_made(sdk, executor, clock):
    sdk.refuse_cancel = True
    _sell(executor)
    _passes(executor, clock)
    waiting = _seen(sdk, executor)
    _passes(executor, clock, count=2, seconds=400)       # past the interval at which the line is repeated
    still = _seen(sdk, executor)
    sdk.refuse_cancel = False
    _passes(executor, clock, count=1)
    return [waiting, still, _seen(sdk, executor)]


def _operators_close_under_an_incomplete_order_snapshot(sdk, executor, clock):
    sdk.complete = False
    report = executor._operator_close_on_worker(OWNER, CONID, 'operator says so')
    _passes(executor, clock, count=3, seconds=40)        # past the minute after which the wait is said
    waiting = dict(_seen(sdk, executor), answered=(report['status'], report['order_ids'], report['detail']))
    sdk.complete = True
    _passes(executor, clock, count=1)
    return [waiting, _seen(sdk, executor)]


def _stop_cancelled_and_the_position_unreadable(sdk, executor, clock):
    sdk.dark_after_cancel = True
    _sell(executor)
    _passes(executor, clock, count=3, seconds=40)
    waiting = _seen(sdk, executor)
    sdk.dark_after_cancel, sdk.positions_complete = False, True
    _passes(executor, clock, count=1)
    return [waiting, _seen(sdk, executor)]


def _behind_another_owners_order(sdk, executor, clock):
    foreign = dict(orderId=555, orderRef='proposal', conId=CONID, status='Submitted', action='SELL',
                   orderType='STP', totalQuantity=140.0, filled=0.0, clientIntentId='proposal:12')
    sdk.accepted.append(foreign)
    _sell(executor)
    _passes(executor, clock, count=2, seconds=auto_executor_module.DEFERRED_RETRY_SECONDS[0] + 1)
    report = executor._operator_close_report(OWNER, CONID, 140.0)
    waiting = dict(_seen(sdk, executor), answered=(report['status'], report['order_ids']))
    foreign['status'] = 'Cancelled'
    _passes(executor, clock, count=1)
    return [waiting, _seen(sdk, executor)]


def _filed_unknown(sdk, executor, clock):
    sdk.lose_the_sell = True
    _sell(executor)
    _passes(executor, clock, count=4)
    waiting = _seen(sdk, executor)
    report = executor._operator_close_on_worker(OWNER, CONID, 'operator says so')
    _passes(executor, clock, count=2, seconds=400)
    return [waiting, dict(_seen(sdk, executor), answered=(report['status'], report['order_ids'], report['detail']))]


def _a_time_exit_behind_a_refused_stop_cancel(sdk, executor, clock):
    sdk.refuse_cancel = True
    executor._execute_close(OWNER, CONID, executor._now_utc(), 140.0, reason='time exit: max_hold_bars')
    _passes(executor, clock)
    waiting = _seen(sdk, executor)
    sdk.refuse_cancel = False
    _passes(executor, clock, count=1)
    return [waiting, _seen(sdk, executor)]


SCENARIOS = {
    "a strategy's close with nothing in the way": _nothing_in_the_way,
    "a strategy's close whose stop cancel the trader refuses, then makes": _stop_cancel_refused_then_made,
    "an operator's close under an incomplete order snapshot": _operators_close_under_an_incomplete_order_snapshot,
    "a strategy's close whose stop is cancelled while the position cannot be read":
        _stop_cancelled_and_the_position_unreadable,
    "a strategy's close behind another owner's order": _behind_another_owners_order,
    "a strategy's close filed unknown, then asked for by the operator": _filed_unknown,
    'a time exit behind a refused stop cancel': _a_time_exit_behind_a_refused_stop_cancel,
}


def run(name, tmp_path, monkeypatch, clock):
    sdk = _Broker()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor)
    return SCENARIOS[name](sdk, executor, clock)


OPENED = ('OPEN', 'FILLED', [1000])
CLOSE_SENT = dict(
    proposed=[('BUY', 140.0), ('SELL', 140.0)], approved=[100, 101], cancelled=[900], stops_placed=1,
    working_stops=[], account=0.0, holding=None, tracked_stop=None,
    intents=[('CLOSE', 'FILLED', [1010]), OPENED, ('PROTECTIVE', 'CANCELLED', [900])])
HELD = dict(proposed=[('BUY', 140.0)], approved=[100], stops_placed=1, working_stops=[900], account=140.0,
            holding=140.0, tracked_stop=900)
STOP_WORKING = [('CLOSE', 'WAITING', []), OPENED, ('PROTECTIVE', 'WORKING', [900])]
STOP_CANCELLED = [('CLOSE', 'WAITING', []), OPENED, ('PROTECTIVE', 'CANCELLED', [900])]
FILED_UNKNOWN = [('CLOSE', 'UNKNOWN', []), OPENED, ('PROTECTIVE', 'CANCELLED', [900])]
DURABLE_REQUEST = ('the close is a durable request and is retried every management pass; '
                   '`mmr strategies intents --strategy orb_test` shows what it waits for')

#: What the tree BEFORE the unit did (d34c447b), scenario by scenario.
BEFORE = {
    "a strategy's close with nothing in the way": [CLOSE_SENT],
    "a strategy's close whose stop cancel the trader refuses, then makes": [
        dict(HELD, cancelled=[900] * 4, intents=STOP_WORKING),
        dict(HELD, cancelled=[900] * 6, intents=STOP_WORKING),
        dict(CLOSE_SENT, cancelled=[900] * 7)],
    "an operator's close under an incomplete order snapshot": [
        # (the stop's own record is UNKNOWN while the order snapshot is incomplete - as it was)
        dict(HELD, cancelled=[], intents=[('CLOSE', 'WAITING', []), OPENED, ('PROTECTIVE', 'UNKNOWN', [900])],
             answered=('PENDING', [], DURABLE_REQUEST)),
        CLOSE_SENT],
    "a strategy's close whose stop is cancelled while the position cannot be read": [
        dict(HELD, cancelled=[900], working_stops=[], tracked_stop=None, intents=STOP_CANCELLED),
        CLOSE_SENT],
    "a strategy's close behind another owner's order": [
        dict(HELD, cancelled=[], intents=STOP_WORKING, answered=('DEFERRED', [])),
        CLOSE_SENT],
    "a strategy's close filed unknown, then asked for by the operator": [
        dict(HELD, proposed=[('BUY', 140.0), ('SELL', 140.0)], approved=[100, 101], cancelled=[900],
             working_stops=[], tracked_stop=None,
             intents=FILED_UNKNOWN),
        dict(HELD, proposed=[('BUY', 140.0), ('SELL', 140.0)], approved=[100, 101], cancelled=[900],
             working_stops=[], tracked_stop=None,
             intents=FILED_UNKNOWN,
             answered=('PENDING', [], 'Proposal #101 not found'))],
    'a time exit behind a refused stop cancel': [
        dict(HELD, cancelled=[900] * 4, intents=STOP_WORKING),
        dict(CLOSE_SENT, cancelled=[900] * 5)],
}


@pytest.mark.parametrize('name', list(SCENARIOS))
def test_an_exit_in_a_state_the_unit_reports_on_is_sent_cancelled_and_filed_as_before(
        name, tmp_path, monkeypatch, clock):
    assert run(name, tmp_path, monkeypatch, clock) == BEFORE[name]
