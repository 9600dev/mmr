"""Exits beside an intent that has finished: what reaches the broker, before unit D15 and with it.

D15 (BUG-117, BUG-118; the owner's decision 64, "Keep finished finished in the
store; late fills still applied") gives ``IntentStore.update`` its one rule
about where a status may go: a status that has ended (FILLED, CANCELLED,
REJECTED, RESOLVED) is never replaced by one that has not. The executor wrote
UNKNOWN over such an intent itself (``_reconcile_intent``, whenever the
intent's own broker snapshot read incomplete), and the exit path reads "the
outstanding intents of this holding" before it sends.

Each scenario below drives a real ``AutoExecutor`` through one exit in a state
the rule touches - a strategy's close, an operator's close, a time exit, a
partial close, a close sent again, each beside a working stop - and records
what was proposed, approved and cancelled, the stops placed and working, the
account position, the holding and the executor's intents. ``BEFORE`` is that
record as produced by the tree BEFORE the unit (05c81f0f, a scratch worktree,
the same scenario functions). (The executor is long-only and never sends an
order that crosses a position; the intent store is the executor's alone, so
no order the trader places for an operator passes through the rule.)

``NOW`` holds the exits that differ, with the record the tree gives now and
the reason. Every other exit is sent, cancelled and filed exactly as before.
"""
import json

import pandas as pd
import pytest

from review.test_review_strategy_contract import TS, make_work
from test_intent_support import CONID, OWNER, SnapshotSDK, build_executor, clock, open_owned  # noqa: F401
from trader.objects import Action
from trader.strategy.execution_intents import IntentStore

EPOCH_BAR = '2026-07-06T10:39:00+00:00'


class _Broker(SnapshotSDK):
    """The snapshot of ONE intent can read incomplete while the account-wide one is complete:
    a timed-out read on one of the two calls, an ambiguous order identity after a reconnect."""

    def __init__(self):
        super().__init__()
        self.incomplete_for = set()         # order numbers whose scoped snapshot reads incomplete

    def execution_snapshot(self, intent_id='', order_ids=None):
        snapshot = super().execution_snapshot(intent_id, order_ids)
        if intent_id and self.incomplete_for & set(order_ids or ()):
            snapshot.update(complete=False, orders_complete=False, executions_complete=False)
        return snapshot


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


def _sell(executor, minutes=1):
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=minutes)))


def _passes(executor, clock, count=3, seconds=1.0):
    for _ in range(count):
        clock.advance(seconds)
        executor.manage_positions()


def _stop_cancelled_by_hand_and_replaced(sdk, executor, clock):
    """Stop 900 is cancelled by hand; the executor reads it ended and places 901. Then the
    OLD stop's own snapshot reads incomplete."""
    open_owned(executor)
    sdk.cancel(900)
    sdk.cancel_calls.clear()                # the operator's cancel is not the executor's
    _passes(executor, clock, count=2)
    assert sorted(sdk.active_stops) == [901]
    sdk.incomplete_for = {900}
    _passes(executor, clock, count=2, seconds=70)       # past the interval at which an ended intent is read again


# -- the exits ------------------------------------------------------------------

def _a_strategys_close_with_nothing_finished_in_the_way(sdk, executor, clock):
    open_owned(executor)
    _sell(executor)
    return [_seen(sdk, executor)]


def _a_strategys_close_beside_a_replaced_stop(sdk, executor, clock):
    _stop_cancelled_by_hand_and_replaced(sdk, executor, clock)
    _sell(executor)
    _passes(executor, clock)
    waiting = _seen(sdk, executor)
    sdk.incomplete_for = set()
    _passes(executor, clock, count=1)
    return [waiting, _seen(sdk, executor)]


def _an_operators_close_beside_a_replaced_stop(sdk, executor, clock):
    _stop_cancelled_by_hand_and_replaced(sdk, executor, clock)
    report = executor._operator_close_on_worker(OWNER, CONID, 'operator says so')
    _passes(executor, clock)
    waiting = dict(_seen(sdk, executor), answered=(report['status'], report['order_ids']))
    sdk.incomplete_for = set()
    _passes(executor, clock, count=1)
    return [waiting, _seen(sdk, executor)]


def _a_time_exit_beside_a_replaced_stop(sdk, executor, clock):
    _stop_cancelled_by_hand_and_replaced(sdk, executor, clock)
    executor._execute_close(OWNER, CONID, executor._now_utc(), 140.0, reason='time exit: max_hold_bars')
    _passes(executor, clock)
    waiting = _seen(sdk, executor)
    sdk.incomplete_for = set()
    _passes(executor, clock, count=1)
    return [waiting, _seen(sdk, executor)]


def _a_close_of_what_a_part_filled_entry_bought(sdk, executor, clock):
    """40 of 140 filled and the rest cancelled: the entry's intent is CANCELLED and still read
    for late fills. Its own snapshot then reads incomplete, and the strategy sells."""
    sdk.fill_next = 40.0
    executor._process_signal(make_work(quantity=140))
    sdk.accepted[0]['status'] = 'Cancelled'
    sdk.fill_next = None
    _passes(executor, clock, count=2)
    sdk.incomplete_for = {1000}
    _passes(executor, clock, count=2, seconds=70)
    _sell(executor)
    _passes(executor, clock)
    waiting = _seen(sdk, executor)
    sdk.incomplete_for = set()
    _passes(executor, clock, count=1)
    return [waiting, _seen(sdk, executor)]


def _a_close_resent_after_the_broker_cancelled_the_first(sdk, executor, clock):
    """The first SELL is accepted and cancelled by the broker unfilled; management sends a
    second, which rests. The FIRST sell's own snapshot then reads incomplete, and the broker
    cancels the second as well: the exit has to be sent a third time."""
    open_owned(executor)
    sdk.fill_next = 0
    _sell(executor)
    first = sdk.accepted[-1]
    assert first['action'] == 'SELL'
    first['status'] = 'Cancelled'
    _passes(executor, clock, count=3, seconds=70)
    second = sdk.accepted[-1]
    assert second is not first and second['action'] == 'SELL'
    resent = _seen(sdk, executor)
    sdk.incomplete_for = {first['orderId']}
    _passes(executor, clock, count=2, seconds=70)
    second['status'] = 'Cancelled'
    sdk.fill_next = None
    _passes(executor, clock, count=3, seconds=70)
    waiting = _seen(sdk, executor)
    sdk.incomplete_for = set()
    _passes(executor, clock, count=2, seconds=70)
    return [resent, waiting, _seen(sdk, executor)]


def _write_a_stop_intent_older_than_ownership_epochs(executor, status, **payload):
    """As the executor wrote one before ownership epochs existed: no epoch on it."""
    with executor.intents.journal.transaction() as conn:
        conn.execute('INSERT INTO execution_intents VALUES (?, ?, ?, ?, ?, ?, ?)',
                     ['auto-before-epochs', OWNER, CONID, 'PROTECTIVE', status,
                      json.dumps(dict(bar_ts=EPOCH_BAR, order_ids=[850], **payload)), 1.0])


def _a_close_beside_a_finished_stop_older_than_ownership_epochs(sdk, executor, clock):
    """A stop intent written before ownership epochs existed, CANCELLED and never read since."""
    open_owned(executor)
    _write_a_stop_intent_older_than_ownership_epochs(executor, 'CANCELLED')
    _passes(executor, clock, count=2, seconds=70)
    before = _seen(sdk, executor)
    _sell(executor)
    _passes(executor, clock)
    return [before, _seen(sdk, executor)]


def _a_close_beside_a_stop_older_than_ownership_epochs_already_held_unresolved(sdk, executor, clock):
    """The same stop intent as a journal that has been read since ownership epochs exist holds
    it: UNKNOWN and marked unresolved. That is not a finished intent and nothing about it moves."""
    open_owned(executor)
    _write_a_stop_intent_older_than_ownership_epochs(executor, 'UNKNOWN', attribution_unresolved=True)
    _sell(executor)
    _passes(executor, clock)
    return [_seen(sdk, executor)]


def _a_close_whose_intent_another_writer_finished_before_it_was_sent(sdk, executor, clock):
    """A second writer on the journal (the contract excludes one) resolves the close's intent
    between this pass's read of it and its submission."""
    open_owned(executor)
    other = IntentStore(executor.state.db.db_path)
    submit = executor._submit_intent

    def finished_by_another_writer_first(intent):
        if intent['kind'] == 'CLOSE' and not other.get(intent['intent_id'])['payload'].get('operator_reason'):
            other.update({'intent_id': intent['intent_id']}, status='RESOLVED', operator_reason='another writer')
        return submit(intent)

    executor._submit_intent = finished_by_another_writer_first
    try:
        _sell(executor)
        that_pass = _seen(sdk, executor)
        executor._submit_intent = submit
        _passes(executor, clock)
        return [that_pass, _seen(sdk, executor)]
    finally:
        other.journal.close()


SCENARIOS = {
    "a strategy's close with nothing finished in the way": _a_strategys_close_with_nothing_finished_in_the_way,
    "a strategy's close beside a stop re-placed after a cancel by hand": _a_strategys_close_beside_a_replaced_stop,
    "an operator's close beside a stop re-placed after a cancel by hand": _an_operators_close_beside_a_replaced_stop,
    'a time exit beside a stop re-placed after a cancel by hand': _a_time_exit_beside_a_replaced_stop,
    'a partial close: what a part-filled, cancelled entry bought': _a_close_of_what_a_part_filled_entry_bought,
    'a close sent again after the broker cancelled the first': _a_close_resent_after_the_broker_cancelled_the_first,
    'a close beside a finished stop older than ownership epochs':
        _a_close_beside_a_finished_stop_older_than_ownership_epochs,
    'a close beside a stop older than ownership epochs that is already held unresolved':
        _a_close_beside_a_stop_older_than_ownership_epochs_already_held_unresolved,
    'a close whose intent another writer finished before it was sent':
        _a_close_whose_intent_another_writer_finished_before_it_was_sent,
}


def run(name, tmp_path, monkeypatch, clock):
    sdk = _Broker()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    return SCENARIOS[name](sdk, executor, clock)


OPENED = ('OPEN', 'FILLED', [1000])
HELD = dict(proposed=[('BUY', 140)], approved=[100], account=140, holding=140.0)
CLOSED = dict(proposed=[('BUY', 140), ('SELL', 140.0)], approved=[100, 101], account=0.0, holding=None,
              tracked_stop=None, working_stops=[])

# -- one stop, never touched by hand
CLOSE_SENT = dict(CLOSED, cancelled=[900], stops_placed=1,
                  intents=[('CLOSE', 'FILLED', [1010]), OPENED, ('PROTECTIVE', 'CANCELLED', [900])])

# -- stop 900 cancelled by hand, 901 placed for it
REPLACED_STOP_CANCELLED_NO_EXIT = dict(
    HELD, cancelled=[901], stops_placed=2, tracked_stop=None, working_stops=[],
    intents=[('CLOSE', 'WAITING', []), OPENED, ('PROTECTIVE', 'CANCELLED', [901]), ('PROTECTIVE', 'UNKNOWN', [900])])
REPLACED_STOP_CLOSE_SENT = dict(
    CLOSED, cancelled=[901], stops_placed=2,
    intents=[('CLOSE', 'FILLED', [1010]), OPENED, ('PROTECTIVE', 'CANCELLED', [900]),
             ('PROTECTIVE', 'CANCELLED', [901])])

# -- 40 of 140 bought
PART_SOLD = dict(proposed=[('BUY', 140), ('SELL', 40.0)], approved=[100, 101], cancelled=[900], stops_placed=1,
                 account=0.0, holding=None, tracked_stop=None, working_stops=[])
ENTRY_OUTSTANDING_AGAIN = [('CLOSE', 'FILLED', [1010]), ('OPEN', 'UNKNOWN', [1000]), ('PROTECTIVE', 'CANCELLED', [900])]
ENTRY_FINISHED = [('CLOSE', 'FILLED', [1010]), ('OPEN', 'CANCELLED', [1000]), ('PROTECTIVE', 'CANCELLED', [900])]

# -- a close the broker cancels
SENT_TWICE = dict(proposed=[('BUY', 140), ('SELL', 140.0), ('SELL', 140.0)], approved=[100, 101, 102],
                  cancelled=[900], stops_placed=1, account=140, holding=140.0, tracked_stop=None, working_stops=[])
SECOND_SELL_RESTS = dict(SENT_TWICE, intents=[('CLOSE', 'CANCELLED', [1010]), ('CLOSE', 'WORKING', [1020]), OPENED,
                                              ('PROTECTIVE', 'CANCELLED', [900])])
SENT_A_THIRD_TIME = dict(
    SENT_TWICE, proposed=SENT_TWICE['proposed'] + [('SELL', 140.0)], approved=[100, 101, 102, 103], account=0.0,
    holding=None, intents=[('CLOSE', 'CANCELLED', [1010]), ('CLOSE', 'CANCELLED', [1020]), ('CLOSE', 'FILLED', [1030]),
                           OPENED, ('PROTECTIVE', 'CANCELLED', [900])])

# -- a stop intent older than ownership epochs
STOP_KEPT = dict(HELD, cancelled=[], stops_placed=1, tracked_stop=900, working_stops=[900])
HELD_UNRESOLVED = [OPENED, ('PROTECTIVE', 'UNKNOWN', [850]), ('PROTECTIVE', 'WORKING', [900])]
KEPT_FINISHED = [OPENED, ('PROTECTIVE', 'CANCELLED', [850]), ('PROTECTIVE', 'WORKING', [900])]

#: What the tree BEFORE the unit did (05c81f0f), scenario by scenario.
BEFORE = {
    "a strategy's close with nothing finished in the way": [CLOSE_SENT],
    "a strategy's close beside a stop re-placed after a cancel by hand": [
        REPLACED_STOP_CANCELLED_NO_EXIT, REPLACED_STOP_CLOSE_SENT],
    "an operator's close beside a stop re-placed after a cancel by hand": [
        dict(REPLACED_STOP_CANCELLED_NO_EXIT, answered=('PENDING', [])), REPLACED_STOP_CLOSE_SENT],
    'a time exit beside a stop re-placed after a cancel by hand': [
        REPLACED_STOP_CANCELLED_NO_EXIT, REPLACED_STOP_CLOSE_SENT],
    'a partial close: what a part-filled, cancelled entry bought': [
        dict(PART_SOLD, intents=ENTRY_OUTSTANDING_AGAIN), dict(PART_SOLD, intents=ENTRY_FINISHED)],
    'a close sent again after the broker cancelled the first': [
        SECOND_SELL_RESTS,
        dict(SENT_TWICE, intents=[('CLOSE', 'CANCELLED', [1020]), ('CLOSE', 'UNKNOWN', [1010]), OPENED,
                                  ('PROTECTIVE', 'CANCELLED', [900])]),
        SENT_A_THIRD_TIME],
    'a close beside a finished stop older than ownership epochs': [
        dict(STOP_KEPT, intents=HELD_UNRESOLVED), dict(STOP_KEPT, intents=[('CLOSE', 'WAITING', [])] + HELD_UNRESOLVED)],
    'a close beside a stop older than ownership epochs that is already held unresolved': [
        dict(STOP_KEPT, intents=[('CLOSE', 'WAITING', [])] + HELD_UNRESOLVED)],
    'a close whose intent another writer finished before it was sent': [CLOSE_SENT, CLOSE_SENT],
}

#: The exits that differ: why, and what the tree does now.
NOW = {
    # The register's case (BUG-117). The live stop was cancelled for the exit and the exit then
    # waited behind the DEAD stop's intent - 140 held, no exit and no stop - until that intent's
    # own snapshot read complete. It goes out in the pass that asks for it. Decision 64: "Keep
    # finished finished in the store".
    "a strategy's close beside a stop re-placed after a cancel by hand": (
        'the exit that was withheld goes out', [REPLACED_STOP_CLOSE_SENT, REPLACED_STOP_CLOSE_SENT]),
    "an operator's close beside a stop re-placed after a cancel by hand": (
        'the exit that was withheld goes out',
        [dict(REPLACED_STOP_CLOSE_SENT, answered=('SUBMITTED', [1010])), REPLACED_STOP_CLOSE_SENT]),
    'a time exit beside a stop re-placed after a cancel by hand': (
        'the exit that was withheld goes out', [REPLACED_STOP_CLOSE_SENT, REPLACED_STOP_CLOSE_SENT]),
    # Nothing at the broker differs - the same SELL 40, the same cancel. The entry's intent is
    # not UNKNOWN again in between.
    'a partial close: what a part-filled, cancelled entry bought': (
        "the same orders; the finished entry's intent is not outstanding again in between",
        [dict(PART_SOLD, intents=ENTRY_FINISHED), dict(PART_SOLD, intents=ENTRY_FINISHED)]),
    # "An exit the broker cancelled and management re-sent" (the brief's words): the third send
    # waited behind the FIRST sell's intent, outstanding again - 140 held, its stop cancelled,
    # no exit working. Decision 64, the same sentence.
    'a close sent again after the broker cancelled the first': (
        'the exit that was withheld goes out', [SECOND_SELL_RESTS, SENT_A_THIRD_TIME, SENT_A_THIRD_TIME]),
    # The owner's answer does not speak of this state (the plan's "Not covered 16"); it follows
    # from the store rule. A FINISHED stop intent written before ownership epochs existed, and
    # never read since, was made UNKNOWN and "attribution unresolved" by the first pass that read
    # it, and from then on held this holding's exits - and left its working stop where it was -
    # until `mmr strategies adopt`. It stays finished: the exit goes out, cancelling the working
    # stop first as every exit does. A journal that has been read since epochs exist holds such
    # an intent as UNKNOWN already - the next scenario - and that is held exactly as before.
    'a close beside a finished stop older than ownership epochs': (
        'a finished stop intent older than ownership epochs no longer holds the exit',
        [dict(STOP_KEPT, intents=KEPT_FINISHED),
         dict(CLOSE_SENT, intents=[('CLOSE', 'FILLED', [1010]), OPENED, ('PROTECTIVE', 'CANCELLED', [850]),
                                   ('PROTECTIVE', 'CANCELLED', [900])])]),
    # Rule 4 of the unit, and the one exit that goes out LATER: by one management pass. It needs
    # a second writer on the journal, which the contract excludes. That writer finished the
    # close's intent after this pass read it; before, the SELL went out under the finished
    # intent (the store let SUBMITTING be written over RESOLVED). With the store rule and without
    # this stop the order would go out under an intent that is never read again, and its fill
    # would never reach the holding. So nothing is sent under it, and the durable exit request
    # gets a new intent - and its order - at the next pass.
    'a close whose intent another writer finished before it was sent': (
        'not sent under the finished intent; sent under a new one at the next pass',
        [dict(HELD, cancelled=[900], stops_placed=1, tracked_stop=None, working_stops=[],
              intents=[('CLOSE', 'RESOLVED', []), OPENED, ('PROTECTIVE', 'CANCELLED', [900])]),
         dict(CLOSE_SENT, intents=[('CLOSE', 'FILLED', [1010]), ('CLOSE', 'RESOLVED', []), OPENED,
                                   ('PROTECTIVE', 'CANCELLED', [900])])]),
}

UNCHANGED = [name for name in SCENARIOS if name not in NOW]
LATER_BY_ONE_PASS = 'a close whose intent another writer finished before it was sent'


def test_every_scenario_is_accounted_for():
    assert set(BEFORE) == set(SCENARIOS) and set(NOW) < set(SCENARIOS)
    assert UNCHANGED == ["a strategy's close with nothing finished in the way",
                         'a close beside a stop older than ownership epochs that is already held unresolved']
    assert all(record != BEFORE[name] for name, (_why, record) in NOW.items()), 'listed as differing, and the same'


@pytest.mark.parametrize('name', UNCHANGED)
def test_an_exit_the_rule_does_not_touch_is_sent_cancelled_and_filed_as_before(name, tmp_path, monkeypatch, clock):
    assert run(name, tmp_path, monkeypatch, clock) == BEFORE[name]


@pytest.mark.parametrize('name', list(NOW))
def test_an_exit_beside_a_finished_intent_differs_only_as_stated(name, tmp_path, monkeypatch, clock):
    _why, record = NOW[name]
    assert run(name, tmp_path, monkeypatch, clock) == record


@pytest.mark.parametrize('name', [name for name in NOW if name != LATER_BY_ONE_PASS])
def test_where_the_records_differ_the_exit_is_out_no_later_and_no_smaller(name):
    """Step by step the account holds no more than it did, every SELL that went out before goes
    out now with the same size, and the last step is the same: flat, nothing working."""
    _why, record = NOW[name]
    for before, now in zip(BEFORE[name], record):
        assert now['account'] <= before['account']
        sold_before = [order for order in before['proposed'] if order[0] == 'SELL']
        sold_now = [order for order in now['proposed'] if order[0] == 'SELL']
        assert sold_now[:len(sold_before)] == sold_before
    last_before, last_now = BEFORE[name][-1], record[-1]
    if name != 'a close beside a finished stop older than ownership epochs':      # (held before: never sent)
        assert {key: value for key, value in last_now.items() if key != 'intents'} == {
            key: value for key, value in last_before.items() if key != 'intents'}
    assert last_now['account'] == 0.0 and last_now['holding'] is None and not last_now['working_stops']


def test_the_one_exit_that_goes_out_later_goes_out_whole_at_the_next_pass():
    _why, (that_pass, next_pass) = NOW[LATER_BY_ONE_PASS]
    assert that_pass['proposed'] == [('BUY', 140)] and that_pass['account'] == 140
    assert {key: value for key, value in next_pass.items() if key != 'intents'} == {
        key: value for key, value in BEFORE[LATER_BY_ONE_PASS][-1].items() if key != 'intents'}
