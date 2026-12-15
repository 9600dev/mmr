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

So is the close of the NEXT holding of the strategy and instrument, however the
one before it ended and also when it is asked for before the holding's fill can
be read (the two sections after that) - with ONE exception, stated with both
trees' records in the last section: after a holding whose close was refused by
the trader, could then not be proposed, and which ended without an accepted
SELL, the next holding's refused close is retried SOONER than before (the
refusal that used to be carried over to it is not). Never later.
"""
import time as _time
from collections import Counter

import pandas as pd
import pytest

from review.test_review_strategy_contract import TS, make_work
from test_intent_support import CONID, OWNER, FakeResult, SnapshotSDK, age_opening_fills, build_executor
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


# -- the holding AFTER one whose close could not be proposed ---------------------------
#
# The spacing the unit arms is the holding's whose close failed, as its count is. The holding
# before this one met a proposal store that failed twice: before the unit it was sold by its
# third attempt (an accepted SELL has always cleared the spacing); now it is sold by the
# emergency close at the second failure, which is not an accepted SELL of the durable close. Left
# armed, the two failures would be counted against the NEXT holding of the strategy and
# instrument: its first close that the trader refuses cleanly would be retried ten seconds
# later, where it was retried at the next pass.

def _refuse_the_next_sell_once(sdk, refusals=1):
    """The trader refuses the next SELL (``refusals`` of them) it is asked to approve and states
    that nothing was sent."""
    approve = sdk.approve
    left = dict(refusals=refusals)

    def refusing(pid, **kwargs):
        if sdk.propose_calls[-1]['action'] != 'SELL' or not left['refusals']:
            return approve(pid)
        left['refusals'] -= 1
        sdk.approve_calls.append(pid)
        result = FakeResult(ok=False, error='No valid quantity')
        result.not_submitted = True
        return result

    sdk.approve = refusing


def _sold_while_the_proposal_store_failed(sdk, executor, clock, failures):
    """The first holding: ``failures`` proposals for its close cannot be created."""
    _open(executor)
    sdk.store_down = failures
    _sell(executor)
    _passes(executor, clock, 3)
    assert sdk.sell_attempts >= failures


def _sold_elsewhere_with_a_proposal_in_hand(sdk, executor, clock):
    """The first holding: twice a proposal for its close is created and its number cannot be
    written. Before the third attempt the shares are sold outside MMR."""
    _open(executor)
    update = executor.intents.update

    def number_not_written(intent, **fields):
        if intent['kind'] == 'CLOSE' and fields.get('proposal_id') is not None:
            raise OSError('intent journal busy')
        return update(intent, **fields)

    executor.intents.update = number_not_written
    _sell(executor)
    _passes(executor, clock, 1)
    assert sdk.sell_attempts == 2 and sdk.emergency_calls == []
    sdk.broker[CONID] = 0.0
    age_opening_fills(executor)
    _passes(executor, clock, 6)
    executor.intents.update = update


def _refused_by_the_trader_and_then_no_proposal(sdk, executor, clock, failures):
    """The first holding: its close is refused once by the trader (nothing sent), and then
    ``failures`` proposals for it cannot be created."""
    _open(executor)
    _refuse_the_next_sell_once(sdk)
    _sell(executor)
    assert len(sdk.approve_calls) == 2 and sdk.broker[CONID] == 140, 'refused: nothing sold'
    sdk.store_down = failures
    _passes(executor, clock, 8)
    assert sdk.sell_attempts >= 1 + failures


def _the_close_of_the_next_holding_refused_once_by_the_trader(sdk, executor, clock):
    """What happens to the SECOND holding, counted from the moment it is opened: its close is
    asked for and refused once; then the next pass; then nine more (ten seconds in all)."""
    assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0, 'the first holding is sold'
    clock.advance(600.0)
    # (The cooldown between executions compares the real wall clock with the executor's record,
    # which was written on this test's clock: not the subject here.)
    executor._last_exec.clear()
    executor._process_signal(make_work(quantity=60, bar_ts=TS + pd.Timedelta(minutes=2)))
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 60
    proposed, approved, emergencies = len(sdk.propose_calls), len(sdk.approve_calls), len(sdk.emergency_calls)

    def seen():
        holding = executor.state.open_position(OWNER, CONID)
        return dict(sells_proposed=[call.get('quantity') for call in sdk.propose_calls[proposed:]],
                    approvals_asked=len(sdk.approve_calls) - approved,
                    emergency=[call['quantity'] for call in sdk.emergency_calls[emergencies:]],
                    account=sdk.broker.get(CONID), holding=holding['quantity'] if holding else None,
                    working_stops=len(sdk.active_stops))

    _refuse_the_next_sell_once(sdk)
    _sell(executor, minutes=3)
    asked = seen()
    _passes(executor, clock, 1)
    next_pass = seen()
    _passes(executor, clock, 9)
    return [asked, next_pass, seen()]


REFUSED_ONCE = dict(sells_proposed=[60.0], approvals_asked=1, emergency=[], account=60.0, holding=60.0, working_stops=0)
SOLD_AT_THE_NEXT_PASS = dict(sells_proposed=[60.0, 60.0], approvals_asked=2, emergency=[], account=0.0, holding=None,
                             working_stops=0)
#: What the tree BEFORE the unit did (8872f274): the same whatever the holding before it met.
NEXT_HOLDING_BEFORE = [REFUSED_ONCE, SOLD_AT_THE_NEXT_PASS, SOLD_AT_THE_NEXT_PASS]


#: How the holding before it ended, and the emergency closes that took NOW (BEFORE the unit:
#: none, and the third of these was sold by its third attempt). The last one is the spacing
#: armed with a proposal in hand, which is never handed over: it ends with the holding too.
FIRST_HOLDINGS = {
    'sold by its durable close, the proposal store working': (
        lambda sdk, executor, clock: _sold_while_the_proposal_store_failed(sdk, executor, clock, 0), 0),
    'sold by its durable close at the retry': (
        lambda sdk, executor, clock: _sold_while_the_proposal_store_failed(sdk, executor, clock, 1), 0),
    'sold by the emergency close after the hand-over': (
        lambda sdk, executor, clock: _sold_while_the_proposal_store_failed(sdk, executor, clock, 2), 1),
    'sold elsewhere while its close was spaced with a proposal in hand': (_sold_elsewhere_with_a_proposal_in_hand, 0),
    # Its close was refused once by the trader as well, before the proposal store failed twice.
    # Before the unit it was sold by its fourth attempt, and that accepted SELL cleared the
    # trader's refusal with everything else. The hand-over's emergency SELL clears the same.
    'refused once by the trader, then sold by the emergency close after the hand-over': (
        lambda sdk, executor, clock: _refused_by_the_trader_and_then_no_proposal(sdk, executor, clock, 2), 1),
}


@pytest.mark.parametrize('first', list(FIRST_HOLDINGS))
def test_after_a_hand_over_sold_the_holding_a_later_holdings_first_refused_close_is_retried_at_the_next_pass(
        first, tmp_path, monkeypatch, clock):
    """... as before the unit, and so after every other end of the holding before it."""
    sdk = _Broker()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    executor.cooldown_seconds = 0
    first_holding, hand_overs = FIRST_HOLDINGS[first]
    first_holding(sdk, executor, clock)
    assert len(sdk.emergency_calls) == hand_overs
    assert _the_close_of_the_next_holding_refused_once_by_the_trader(sdk, executor, clock) == NEXT_HOLDING_BEFORE


# -- the next holding, when its close is asked for before its fill can be read -----------
#
# A close asked for while the opening of its holding is over at the broker and the quantity it
# bought cannot be read yet is not sent: its request stays, and is taken up at the pass that
# reads the fill - by AutoExecutor._finish_close_request, which honours the close spacing. No
# close of the new holding has entered _submit_intent by then, so the clearing above (a CLOSE of
# another holding) has not happened. Left armed, the spacing of the holding before it held this
# exit back until its deadline: three seconds after a plain hand-over, forty-three after a long
# streak with a proposal in hand, where the SELL went out at the pass that read the fill. It ends
# where the next holding begins: at the OPEN for the pair that finds no holding of the one the
# spacing was armed for.

def _sold_elsewhere_after_a_long_streak_with_a_proposal_in_hand(sdk, executor, clock):
    """The first holding: for a minute and a half a proposal for its close is created and its
    number cannot be written (never handed over; the last wait is a minute). Then the shares are
    sold outside MMR."""
    _open(executor)
    update = executor.intents.update

    def number_not_written(intent, **fields):
        if intent['kind'] == 'CLOSE' and fields.get('proposal_id') is not None:
            raise OSError('intent journal busy')
        return update(intent, **fields)

    executor.intents.update = number_not_written
    _sell(executor)
    _passes(executor, clock, 90)
    assert sdk.emergency_calls == []
    sdk.broker[CONID] = 0.0
    age_opening_fills(executor)
    _passes(executor, clock, 2)
    executor.intents.update = update


def _the_close_of_the_next_holding_asked_before_its_fill_is_read(sdk, executor, clock, ended):
    """The SECOND holding: its BUY of 60 is accepted with no fill known; the broker then shows the
    order over (``ended``: 'Filled' or 'Cancelled') with a filled quantity that cannot be read; a
    SELL signal arrives; then the fill (60) can be read. What is seen when the SELL is asked for,
    at the pass that reads the fill, and four passes after it."""
    assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0, 'the first holding is sold'
    executor._last_exec.clear()
    sdk.fill_next = 0
    executor._process_signal(make_work(quantity=60, bar_ts=TS + pd.Timedelta(minutes=2)))
    sdk.fill_next = None
    opening = sdk.accepted[-1]
    assert opening['action'] == 'BUY' and executor.state.open_position(OWNER, CONID) is None
    proposed, approved, emergencies = len(sdk.propose_calls), len(sdk.approve_calls), len(sdk.emergency_calls)

    def seen():
        holding = executor.state.open_position(OWNER, CONID)
        return dict(sells_proposed=[call.get('quantity') for call in sdk.propose_calls[proposed:]],
                    approvals_asked=len(sdk.approve_calls) - approved,
                    emergency=[call['quantity'] for call in sdk.emergency_calls[emergencies:]],
                    account=sdk.broker.get(CONID), holding=holding['quantity'] if holding else None,
                    working_stops=len(sdk.active_stops))

    opening.update(status=ended, filled=float('nan'))
    _sell(executor, minutes=3)
    asked = seen()
    opening.update(filled=60.0)
    sdk.broker[CONID] = 60.0
    _passes(executor, clock, 1)
    fill_read = seen()
    _passes(executor, clock, 4)
    return [asked, fill_read, seen()]


NOT_SENT_YET = dict(sells_proposed=[], approvals_asked=0, emergency=[], account=0.0, holding=None, working_stops=0)
SOLD_WHEN_THE_FILL_IS_READ = dict(sells_proposed=[60.0], approvals_asked=1, emergency=[], account=0.0, holding=None,
                                  working_stops=0)
#: What the tree BEFORE the unit did (8872f274): the same whatever the holding before it met.
UNREAD_FILL_BEFORE = [NOT_SENT_YET, SOLD_WHEN_THE_FILL_IS_READ, SOLD_WHEN_THE_FILL_IS_READ]


def _sold_with_the_store_failing(failures):
    def first_holding(sdk, executor, clock):
        _open(executor)
        sdk.store_down = failures
        _sell(executor)
        _passes(executor, clock, 2)
    return first_holding


#: How the holding before it ended (two passes before the next holding's BUY), and the emergency
#: closes that took NOW.
FIRST_HOLDINGS_BEFORE_AN_UNREAD_FILL = {
    'sold by its durable close, the proposal store working': (_sold_with_the_store_failing(0), 0),
    'sold by the emergency close after the hand-over': (_sold_with_the_store_failing(2), 1),
    'sold elsewhere after ninety seconds of a close spaced with a proposal in hand': (
        _sold_elsewhere_after_a_long_streak_with_a_proposal_in_hand, 0),
}


@pytest.mark.parametrize('ended', ['Filled', 'Cancelled'])
@pytest.mark.parametrize('first', list(FIRST_HOLDINGS_BEFORE_AN_UNREAD_FILL))
def test_a_later_holdings_close_asked_before_its_fill_is_read_goes_out_when_the_fill_is_read(
        first, ended, tmp_path, monkeypatch, clock):
    """... as before the unit: the spacing of the holding before it is not this holding's."""
    sdk = _Broker()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    executor.cooldown_seconds = 0
    first_holding, hand_overs = FIRST_HOLDINGS_BEFORE_AN_UNREAD_FILL[first]
    first_holding(sdk, executor, clock)
    assert len(sdk.emergency_calls) == hand_overs
    record = _the_close_of_the_next_holding_asked_before_its_fill_is_read(sdk, executor, clock, ended)
    assert record == UNREAD_FILL_BEFORE


# -- the ONE close of a later holding that differs: it goes out SOONER -------------------
#
# The spacing is one count for the strategy and instrument. A close the trader refuses cleanly
# has always been counted in it, and only an accepted SELL of the durable close ever cleared it:
# a holding that ended another way (sold elsewhere, stopped out) left its refusals counted
# against the next holding. The unit's failure joins that count (rule 1 of its brief: it "counts
# as a failed close for the retry spacing"), and the count ends with the holding (rule 4: "The
# count is per (strategy, instrument) and is cleared when a proposal is created for the pair or
# the holding closes") - WHOLE, the trader's refusals of that holding with the unit's failures.
#
# So where the holding before this one had its close refused by the trader AND a proposal for it
# could not be created, and it then ended without an accepted SELL, the tree before the unit
# carried one refusal over to this holding and the tree now carries none: this holding's close,
# refused by the trader, is retried at the next pass instead of five seconds later (refused
# twice: sold after six seconds instead of fifteen), and fewer stops are placed and cancelled
# while it waits. The exit is never later, the same shares are sold, and no stop is cancelled
# that stayed working before.
#
# There is no choice that equals the tree before the unit everywhere. Taking only the unit's own
# failures out of the count would keep this case as it was and make the close of the holding
# after 'refused once by the trader, then sold by the emergency close after the hand-over'
# (above) LATER than before the unit, where an accepted SELL cleared everything. Of the two, the
# one that never holds an exit back is built. The owner's answer speaks of the close that failed
# and not of the holding after it: this difference is listed for the owner.

def _refused_by_the_trader_then_no_proposal_then_sold_elsewhere(sdk, executor, clock):
    """The first holding: its close is refused once by the trader, the retry at the next pass
    cannot create a proposal, and the shares are then sold outside MMR."""
    _open(executor)
    _refuse_the_next_sell_once(sdk)
    _sell(executor)
    sdk.store_down = None
    _passes(executor, clock, 1)
    assert sdk.sell_attempts == 2 and sdk.emergency_calls == [] and sdk.broker[CONID] == 140
    sdk.broker[CONID] = 0.0
    age_opening_fills(executor)
    _passes(executor, clock, 3)
    sdk.store_down = 0
    assert sdk.emergency_calls == [], 'never handed over: one close without a proposal'


def _the_close_of_the_next_holding_refused_by_the_trader(sdk, executor, clock, refusals):
    """The SECOND holding (60), opened ten minutes later: its close is refused ``refusals`` times
    by the trader and then accepted. Sixteen passes; what is seen is summed up as: the pass at
    which each approval was asked for, the pass at which the account was flat, the stops placed
    and cancelled on the way, and the end."""
    assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0, 'the first holding is sold'
    clock.advance(600.0)
    executor._last_exec.clear()
    executor._process_signal(make_work(quantity=60, bar_ts=TS + pd.Timedelta(minutes=2)))
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 60 and len(sdk.active_stops) == 1
    proposed, approved, emergencies = len(sdk.propose_calls), len(sdk.approve_calls), len(sdk.emergency_calls)
    stops, cancels = len(sdk.protective_calls), len(sdk.cancel_calls)
    _refuse_the_next_sell_once(sdk, refusals)
    _sell(executor, minutes=3)
    asked_at, flat_at, never_unprotected = [0], None, True
    for second in range(1, 17):
        before = len(sdk.approve_calls)
        _passes(executor, clock, 1)
        asked_at += [second] * (len(sdk.approve_calls) - before)
        if flat_at is None and sdk.broker[CONID] == 0:
            flat_at = second
        if sdk.broker[CONID] and not sdk.active_stops:
            never_unprotected = False
    return dict(approvals_asked_at=asked_at, flat_at=flat_at,
                sells_proposed=[call.get('quantity') for call in sdk.propose_calls[proposed:]],
                approvals_asked=len(sdk.approve_calls) - approved,
                stops_placed=len(sdk.protective_calls) - stops, stops_cancelled=len(sdk.cancel_calls) - cancels,
                held_with_a_stop_after_every_pass=never_unprotected,
                emergency=[call['quantity'] for call in sdk.emergency_calls[emergencies:]],
                account=sdk.broker.get(CONID), holding=executor.state.open_position(OWNER, CONID),
                working_stops=len(sdk.active_stops))


def _sold(asked_at, stops_placed):
    return dict(approvals_asked_at=asked_at, flat_at=asked_at[-1], sells_proposed=[60.0] * len(asked_at),
                approvals_asked=len(asked_at), stops_placed=stops_placed, stops_cancelled=1 + stops_placed,
                held_with_a_stop_after_every_pass=True, emergency=[], account=0.0, holding=None, working_stops=0)


#: The close of the holding AFTER one whose close was refused by the trader, could then not be
#: proposed, and which was sold elsewhere - by how often the trader refuses this one.
#: BEFORE the unit (8872f274): one refusal is carried over, so the first refusal here is spaced
#: as a second one (five seconds), the second as a third (ten more).
CARRIED_OVER_BEFORE = {1: _sold([0, 5], stops_placed=1), 2: _sold([0, 5, 15], stops_placed=2)}
#: NOW: none is carried over. The first retry is the immediate one; the second, five seconds on.
CARRIED_OVER_NOW = {1: _sold([0, 1], stops_placed=0), 2: _sold([0, 1, 6], stops_placed=1)}


@pytest.mark.parametrize('refusals', [1, 2])
def test_after_a_holding_refused_by_the_trader_and_then_without_a_proposal_the_next_close_is_retried_sooner(
        refusals, tmp_path, monkeypatch, clock):
    sdk = _Broker()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    executor.cooldown_seconds = 0
    _refused_by_the_trader_then_no_proposal_then_sold_elsewhere(sdk, executor, clock)
    record = _the_close_of_the_next_holding_refused_by_the_trader(sdk, executor, clock, refusals)
    assert record == CARRIED_OVER_NOW[refusals]


@pytest.mark.parametrize('refusals', [1, 2])
def test_the_close_that_is_retried_sooner_is_the_same_exit_and_is_never_later(refusals):
    before, now = CARRIED_OVER_BEFORE[refusals], CARRIED_OVER_NOW[refusals]
    assert now != before, 'listed as differing, and the same'
    assert now['flat_at'] < before['flat_at']
    assert all(sooner <= was for sooner, was in zip(now['approvals_asked_at'], before['approvals_asked_at']))
    # The same exit: as many SELLs of the same 60 proposed and approved, none through the
    # emergency close, the account flat and the holding closed at the end.
    same = ('sells_proposed', 'approvals_asked', 'emergency', 'account', 'holding', 'working_stops')
    assert {key: now[key] for key in same} == {key: before[key] for key in same}
    # Its stops: fewer placed and fewer cancelled (each wait puts the stop back and each attempt
    # cancels it), and after every pass at which shares are held a stop is working, as before.
    assert now['stops_placed'] < before['stops_placed'] and now['stops_cancelled'] < before['stops_cancelled']
    assert now['held_with_a_stop_after_every_pass'] and before['held_with_a_stop_after_every_pass']
