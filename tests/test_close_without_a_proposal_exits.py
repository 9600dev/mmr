"""Exits while no proposal can be created: what reaches the broker, before unit D51 and with it.

D51 (BUG-42; the owner's decision 47, "Back off, then emergency close after the
first failed retry") changes one place: the handler of ``AutoExecutor._submit_intent``
for a CLOSE that failed by raising BEFORE approval began. Such a close was filed
REJECTED and nothing else: every management pass (one a second) then made a new
close intent, cancelled the holding's stop, failed again and re-placed the stop,
and the exit never went out. It now counts as a failed close for the retry
spacing; when the first retry cannot create a proposal either, the exit is
handed to the emergency close.

Each scenario below drives a real ``AutoExecutor`` through one exit - a
strategy's close, an operator's close of a strategy holding, a time exit, a
partial close, a close beside manual shares of the same instrument, every one
beside the holding's working stop - in the states the change touches (``propose``
raises for a SELL, or the proposal's number cannot be written) and in the state
beside them (the store works), and records what was proposed, approved and
cancelled, the stops placed and working, the emergency closes, the account
position, the holding and the executor's intents. ``BEFORE`` is that record as
produced by the tree BEFORE the unit (8872f274, a scratch worktree, the same
scenario functions).

(The executor is long-only and never sends an order that crosses a position, and
the changed handler is the executor's alone: an order the trader places for an
operator - `mmr close` of shares no strategy owns, `mmr sell`, the reduction half
of a position-crossing order - does not pass through it. No file of the trader's
is changed by the unit.)

``NOW`` holds the exits that differ, with the record the tree gives now and the
sentence that accepts the difference. Every other exit is sent, cancelled and
filed exactly as before.
"""
import time as _time
from collections import Counter

import pandas as pd
import pytest

from review.test_review_strategy_contract import TS, make_work
from test_intent_support import CONID, OWNER, FakeResult, SnapshotSDK, build_executor
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module


class _Clock:
    """The executor module's ``time``: the wall clock and the monotonic clock move together."""

    def __init__(self):
        self.now = _time.time()

    def time(self):
        return self.now

    def monotonic(self):
        return self.now

    @staticmethod
    def sleep(seconds):
        return None

    def advance(self, seconds):
        self.now += seconds


@pytest.fixture
def clock(monkeypatch):
    fake = _Clock()
    monkeypatch.setattr(auto_executor_module, 'time', fake)
    return fake


class _Broker(SnapshotSDK):
    """A proposal store that can be down for SELLs, and the trader's emergency endpoint."""

    def __init__(self):
        super().__init__()
        self.store_down = 0             # how many more SELL proposals cannot be created; None: none can
        self.sell_attempts = 0
        self.emergency_calls = []

    def propose(self, **kwargs):
        if kwargs['action'] == 'SELL':
            self.sell_attempts += 1
            if self.store_down is None:
                raise OSError('proposal store is locked')
            if self.store_down > 0:
                self.store_down -= 1
                raise OSError('proposal store is locked')
        return super().propose(**kwargs)

    def emergency_close_position(self, **kwargs):
        """Reduce-only, sized min(requested, held) at the trader; accepted, and it fills."""
        self.emergency_calls.append(kwargs)
        quantity = min(kwargs['quantity'], self.broker.get(CONID, 0))
        self.broker[CONID] -= quantity
        number = 7700 + len(self.emergency_calls)
        self.accepted.append(dict(orderId=number, orderRef=kwargs['strategy_name'], conId=CONID, action='SELL',
                                  status='Filled', totalQuantity=quantity, filled=quantity,
                                  avgFillPrice=self.avg_cost, clientIntentId=kwargs['client_intent_id']))
        return FakeResult(obj=[number])


def _seen(sdk, executor):
    holding = executor.state.open_position(OWNER, CONID)
    return dict(
        proposed=[(call['action'], call.get('quantity')) for call in sdk.propose_calls],
        sell_attempts=sdk.sell_attempts, approved=list(sdk.approve_calls), cancelled=list(sdk.cancel_calls),
        stops_placed=len(sdk.protective_calls), working_stops=sorted(sdk.active_stops),
        emergency=[(call['quantity'], call['strategy_name']) for call in sdk.emergency_calls],
        account=sdk.broker.get(CONID), holding=holding['quantity'] if holding else None,
        tracked_stop=holding['protective_order_id'] if holding else None,
        intents=sorted(Counter((intent['kind'], intent['status']) for intent in executor.intents.all()).items()))


def _open(executor, quantity=140):
    executor._process_signal(make_work(quantity=quantity))
    assert executor.state.open_position(OWNER, CONID)['protective_order_id'] == 900


def _sell(executor, minutes=1):
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=minutes)))


def _passes(executor, clock, count, seconds=1.0):
    for _ in range(count):
        clock.advance(seconds)
        executor.manage_positions()


def _steps(sdk, executor, clock):
    """The exit has been asked for. Then: the next pass (a second later), four more passes (five
    seconds in all), and the pass a second after that."""
    asked = _seen(sdk, executor)
    _passes(executor, clock, 1)
    next_pass = _seen(sdk, executor)
    _passes(executor, clock, 4)
    five_seconds = _seen(sdk, executor)
    _passes(executor, clock, 1)
    return [asked, next_pass, five_seconds, _seen(sdk, executor)]


# -- the exits ------------------------------------------------------------------

def _a_strategys_close_with_the_store_working(sdk, executor, clock):
    _open(executor)
    _sell(executor)
    return _steps(sdk, executor, clock)


def _a_strategys_close_whose_first_proposal_cannot_be_created(sdk, executor, clock):
    _open(executor)
    sdk.store_down = 1
    _sell(executor)
    return _steps(sdk, executor, clock)


def _a_strategys_close_while_no_proposal_can_be_created(sdk, executor, clock):
    _open(executor)
    sdk.store_down = None
    _sell(executor)
    return _steps(sdk, executor, clock)


def _an_operators_close_while_no_proposal_can_be_created(sdk, executor, clock):
    _open(executor)
    sdk.store_down = None
    report = executor._operator_close_on_worker(OWNER, CONID, 'operator says so')
    steps = _steps(sdk, executor, clock)
    steps[0] = dict(steps[0], answered=(report['status'], report['order_ids']))
    return steps


def _a_time_exit_while_no_proposal_can_be_created(sdk, executor, clock):
    _open(executor)
    sdk.store_down = None
    executor._execute_close(OWNER, CONID, executor._now_utc(), 140.0, reason='time exit: max_hold_bars')
    return _steps(sdk, executor, clock)


def _a_partial_close_while_no_proposal_can_be_created(sdk, executor, clock):
    """40 of 140 filled and the rest cancelled: the holding is 40, and so is its exit."""
    sdk.fill_next = 40.0
    executor._process_signal(make_work(quantity=140))
    sdk.accepted[0]['status'] = 'Cancelled'
    sdk.fill_next = None
    _passes(executor, clock, 2)
    sdk.store_down = None
    _sell(executor)
    return _steps(sdk, executor, clock)


def _a_close_beside_manual_shares_while_no_proposal_can_be_created(sdk, executor, clock):
    """The account holds 60 shares of the instrument that are not the strategy's."""
    sdk.broker[CONID] = 60.0
    _open(executor)
    sdk.store_down = None
    _sell(executor)
    return _steps(sdk, executor, clock)


def _a_close_whose_proposal_number_cannot_be_written(sdk, executor, clock):
    """``propose`` returns and the write of the proposal's number raises, twice: a PENDING SELL
    proposal exists each time. The third attempt writes it."""
    _open(executor)
    update = executor.intents.update
    left = dict(failures=2)

    def number_not_written(intent, **fields):
        if intent['kind'] == 'CLOSE' and fields.get('proposal_id') is not None and left['failures']:
            left['failures'] -= 1
            raise OSError('intent journal busy')
        return update(intent, **fields)

    executor.intents.update = number_not_written
    _sell(executor)
    return _steps(sdk, executor, clock)


SCENARIOS = {
    "a strategy's close with the proposal store working": _a_strategys_close_with_the_store_working,
    "a strategy's close whose first proposal cannot be created":
        _a_strategys_close_whose_first_proposal_cannot_be_created,
    "a strategy's close while no proposal can be created": _a_strategys_close_while_no_proposal_can_be_created,
    "an operator's close of the holding while no proposal can be created":
        _an_operators_close_while_no_proposal_can_be_created,
    'a time exit while no proposal can be created': _a_time_exit_while_no_proposal_can_be_created,
    'a partial close (40 of 140 bought) while no proposal can be created':
        _a_partial_close_while_no_proposal_can_be_created,
    'a close beside manual shares of the instrument while no proposal can be created':
        _a_close_beside_manual_shares_while_no_proposal_can_be_created,
    "a close whose proposal is created and whose number cannot be written, twice":
        _a_close_whose_proposal_number_cannot_be_written,
}


def run(name, tmp_path, monkeypatch, clock):
    sdk = _Broker()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    executor.cooldown_seconds = 0
    return SCENARIOS[name](sdk, executor, clock)


OPENED = (('OPEN', 'FILLED'), 1)
STOP_CANCELLED = (('PROTECTIVE', 'CANCELLED'), 1)
STOP_WORKING = (('PROTECTIVE', 'WORKING'), 1)
HELD = dict(proposed=[('BUY', 140)], approved=[100], emergency=[], account=140, holding=140.0)

# -- the store works: one SELL, the stop cancelled for it
CLOSE_SENT = dict(proposed=[('BUY', 140), ('SELL', 140.0)], sell_attempts=1, approved=[100, 101], cancelled=[900],
                  stops_placed=1, working_stops=[], emergency=[], account=0.0, holding=None, tracked_stop=None,
                  intents=[(('CLOSE', 'FILLED'), 1), OPENED, STOP_CANCELLED])
# -- the first attempt: the stop cancelled, no proposal, the close filed REJECTED
FIRST_ATTEMPT_FAILED = dict(HELD, sell_attempts=1, cancelled=[900], stops_placed=1, working_stops=[],
                            tracked_stop=None, intents=[(('CLOSE', 'REJECTED'), 1), OPENED, STOP_CANCELLED])
SENT_AT_THE_RETRY = dict(CLOSE_SENT, sell_attempts=2,
                         intents=[(('CLOSE', 'FILLED'), 1), (('CLOSE', 'REJECTED'), 1), OPENED, STOP_CANCELLED])


def _storm(attempts, **other):
    """BEFORE the unit: ``attempts`` passes are that many CLOSE intents, each cancelling the stop
    placed after the one before, and the holding is where it was."""
    return dict(HELD, sell_attempts=attempts, cancelled=list(range(900, 900 + attempts - 1)), stops_placed=attempts,
                working_stops=[900 + attempts - 1], tracked_stop=900 + attempts - 1,
                intents=[(('CLOSE', 'REJECTED'), attempts), OPENED, (('PROTECTIVE', 'CANCELLED'), attempts - 1),
                         STOP_WORKING], **other)


def _sold_by_the_emergency_close(quantity=140.0, left=0.0, **other):
    """NOW: two attempts, then the holding sold by ONE emergency close; the stop cancelled once."""
    return dict(proposed=[('BUY', 140)], sell_attempts=2, approved=[100], cancelled=[900], stops_placed=1,
                working_stops=[], emergency=[(quantity, OWNER)], account=left, holding=None, tracked_stop=None,
                intents=[(('CLOSE', 'FILLED'), 1), (('CLOSE', 'REJECTED'), 2), OPENED, STOP_CANCELLED], **other)


def _partial(record):
    """The same record for the holding of 40 that a part-filled, cancelled entry bought."""
    changed = dict(record, intents=[(('OPEN', 'CANCELLED'), 1) if row == OPENED else row for row in record['intents']])
    if changed['holding'] is not None:
        changed.update(account=40.0, holding=40.0)
    return changed


def _beside_manual_shares(record):
    return dict(record, account=record['account'] + 60.0)


NEVER_SENT = [FIRST_ATTEMPT_FAILED, _storm(2), _storm(6), _storm(7)]
SOLD = _sold_by_the_emergency_close()

# -- the proposal's number cannot be written: two PENDING SELL proposals, then the third is approved
NUMBER_NOT_WRITTEN_ONCE = dict(FIRST_ATTEMPT_FAILED, proposed=[('BUY', 140), ('SELL', 140.0)])
NUMBER_NOT_WRITTEN_TWICE = dict(HELD, proposed=[('BUY', 140), ('SELL', 140.0), ('SELL', 140.0)], sell_attempts=2,
                                cancelled=[900], stops_placed=2, working_stops=[901], tracked_stop=901,
                                intents=[(('CLOSE', 'REJECTED'), 2), OPENED, STOP_CANCELLED, STOP_WORKING])
SENT_AT_THE_THIRD_ATTEMPT = dict(
    proposed=[('BUY', 140), ('SELL', 140.0), ('SELL', 140.0), ('SELL', 140.0)], sell_attempts=3, approved=[100, 103],
    cancelled=[900, 901], stops_placed=2, working_stops=[], emergency=[], account=0.0, holding=None,
    tracked_stop=None, intents=[(('CLOSE', 'FILLED'), 1), (('CLOSE', 'REJECTED'), 2), OPENED,
                                (('PROTECTIVE', 'CANCELLED'), 2)])

STRATEGY, OPERATOR, TIMER, PARTIAL, MANUAL, NUMBER = list(SCENARIOS)[2:]

#: What the tree BEFORE the unit did (8872f274), scenario by scenario.
BEFORE = {
    "a strategy's close with the proposal store working": [CLOSE_SENT] * 4,
    "a strategy's close whose first proposal cannot be created": [FIRST_ATTEMPT_FAILED] + [SENT_AT_THE_RETRY] * 3,
    STRATEGY: NEVER_SENT,
    OPERATOR: [dict(FIRST_ATTEMPT_FAILED, answered=('PENDING', []))] + NEVER_SENT[1:],
    TIMER: NEVER_SENT,
    PARTIAL: [_partial(record) for record in NEVER_SENT],
    MANUAL: [_beside_manual_shares(record) for record in NEVER_SENT],
    NUMBER: [NUMBER_NOT_WRITTEN_ONCE, NUMBER_NOT_WRITTEN_TWICE, SENT_AT_THE_THIRD_ATTEMPT, SENT_AT_THE_THIRD_ATTEMPT],
}

#: The exits that differ: why, and what the tree does now.
NOW = {
    # The register's case (BUG-42). The exit never went out: every second a new close intent, the
    # stop cancelled and placed again. Now the retry at the next pass is the last one that needs
    # the proposal store: the holding is sold, whole, by the emergency close. Decision 47.
    STRATEGY: ('the exit that never went out goes out, through the emergency close',
               [FIRST_ATTEMPT_FAILED, SOLD, SOLD, SOLD]),
    OPERATOR: ('the exit that never went out goes out, through the emergency close',
               [dict(FIRST_ATTEMPT_FAILED, answered=('PENDING', [])), SOLD, SOLD, SOLD]),
    TIMER: ('the exit that never went out goes out, through the emergency close',
            [FIRST_ATTEMPT_FAILED, SOLD, SOLD, SOLD]),
    # ... with the size the holding has: 40, not the 140 that was asked for at the entry.
    PARTIAL: ('the exit that never went out goes out, through the emergency close',
              [_partial(FIRST_ATTEMPT_FAILED)] + [_partial(_sold_by_the_emergency_close(40.0))] * 3),
    # ... and the 60 shares that are not the strategy's stay where they are.
    MANUAL: ('the exit that never went out goes out, through the emergency close',
             [_beside_manual_shares(FIRST_ATTEMPT_FAILED)] + [_sold_by_the_emergency_close(left=60.0)] * 3),
    # The one exit that goes out LATER. A proposal exists each time (its number could not be
    # written), so this failure is never handed to the emergency close: that PENDING proposal
    # stays approvable, and approved after an emergency close it would sell the shares again. It
    # is a failed close for the spacing like any other: the first retry at once, the second five
    # seconds after it - where every pass used to try, and the third attempt went out a second
    # after the second. "Back off": the same sentence of decision 47.
    NUMBER: ('retried on the backoff, never handed over: the third attempt goes out five seconds after the '
             'second, not at the next pass',
             [NUMBER_NOT_WRITTEN_ONCE, NUMBER_NOT_WRITTEN_TWICE, NUMBER_NOT_WRITTEN_TWICE, SENT_AT_THE_THIRD_ATTEMPT]),
}

UNCHANGED = [name for name in SCENARIOS if name not in NOW]


def test_every_scenario_is_accounted_for():
    assert set(BEFORE) == set(SCENARIOS) and set(NOW) < set(SCENARIOS)
    assert UNCHANGED == ["a strategy's close with the proposal store working",
                         "a strategy's close whose first proposal cannot be created"]
    assert all(record != BEFORE[name] for name, (_why, record) in NOW.items()), 'listed as differing, and the same'
    assert all(len(record) == len(BEFORE[name]) == 4 for name, (_why, record) in NOW.items())


@pytest.mark.parametrize('name', UNCHANGED)
def test_an_exit_the_unit_does_not_touch_is_sent_cancelled_and_filed_as_before(name, tmp_path, monkeypatch, clock):
    assert run(name, tmp_path, monkeypatch, clock) == BEFORE[name]


@pytest.mark.parametrize('name', list(NOW))
def test_an_exit_without_a_proposal_differs_only_as_stated(name, tmp_path, monkeypatch, clock):
    _why, record = NOW[name]
    assert run(name, tmp_path, monkeypatch, clock) == record


@pytest.mark.parametrize('name', [name for name in NOW if name != NUMBER])
def test_where_no_proposal_can_be_created_the_exit_is_out_whole_and_nothing_else_is_sold(name):
    """Step by step the account holds no more than it did; what the emergency close sells is the
    holding, whole and no more ("emergency close after the first failed retry"); and the stop is
    cancelled once, not once a second."""
    _why, record = NOW[name]
    for before, now in zip(BEFORE[name], record):
        assert now['account'] <= before['account']
        assert now['proposed'] == before['proposed'] and now['approved'] == before['approved']
        assert len(now['cancelled']) <= len(before['cancelled']) and now['stops_placed'] <= before['stops_placed']
    asked, sold = record[0], record[-1]
    assert sold['emergency'] == [(asked['holding'], OWNER)] and sold['holding'] is None
    assert sold['account'] == asked['account'] - asked['holding']
    assert BEFORE[name][-1]['account'] == asked['account'], 'before, it was never sold'


def test_the_one_exit_that_goes_out_later_goes_out_whole_and_ends_the_same():
    _why, record = NOW[NUMBER]
    assert record[:2] == BEFORE[NUMBER][:2] and record[-1] == BEFORE[NUMBER][-1] == SENT_AT_THE_THIRD_ATTEMPT
    assert all(step['emergency'] == [] for step in record), 'never handed over with a proposal in hand'
    # While it waits the holding is protected: the stop placed after the second failure works.
    assert record[2]['working_stops'] == [901] and record[2]['holding'] == 140.0
