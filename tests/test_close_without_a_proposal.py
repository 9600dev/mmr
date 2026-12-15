"""A close whose proposal cannot be created: spaced, then handed to the emergency close.

BUG-42 and the owner's decision 47 ("Back off, then emergency close after the
first failed retry"). The rules, as ``AutoExecutor._submit_intent`` keeps them
for a CLOSE that failed by raising BEFORE approval began:

1. it is filed REJECTED and counts as a failed close for the retry spacing;
2. its first retry is immediate (the spacing's first step);
3. when that retry cannot create a proposal either - and only with NO proposal
   in hand - the exit is handed, once, to the emergency close;
3a. after the hand-over the two routes coexist under the rule that was there:
   the durable close waits ``EMERGENCY_HANDOFF_SECONDS`` behind an emergency
   ATTEMPT and not at all behind one that was never attempted;
4. the count is per holding and starts again when a proposal is created for it;
5. a failure after approval began is not touched: UNKNOWN, as it was.

Rules 1, 2 and the first half of 3 are pinned in tests/test_executor_close_backoff.py
(the test that was BUG-42's strict xfail); what reaches the broker, before and
after, in tests/test_close_without_a_proposal_exits.py - and there, that the
SPACING of rule 1 ends with the holding as the count of rule 4 does (the close
of the next holding is retried as before the unit; in one case stated there,
sooner; never later). The rest is here.
"""
import logging

import pandas as pd

from review.test_review_strategy_contract import TS, make_work
from test_close_without_a_proposal_exits import (  # noqa: F401
    _Broker, _open, _passes, _refuse_the_next_sell_once, _seen, _sell, clock)
from test_intent_support import CONID, OWNER, FakeResult, age_opening_fills, build_executor
from trader.objects import Action
from trader.strategy.auto_executor import EMERGENCY_HANDOFF_SECONDS

OTHER = 'z_other_owner'
HANDED_OVER = 'the exit is handed to the emergency close'


def _executor(tmp_path, monkeypatch):
    sdk = _Broker()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    executor.cooldown_seconds = 0
    return executor, sdk


def _hand_overs(caplog):
    return [record for record in caplog.records if HANDED_OVER in record.getMessage()]


def _refuse_sells(sdk, monkeypatch):
    """The trader refuses every SELL it is asked to approve and states that nothing was sent."""
    original = sdk.approve

    def approve(pid, **kwargs):
        if sdk.propose_calls[-1]['action'] != 'SELL':
            return original(pid)
        sdk.approve_calls.append(pid)
        result = FakeResult(ok=False, error='No valid quantity')
        result.not_submitted = True
        return result

    monkeypatch.setattr(sdk, 'approve', approve)


# -- rule 3: only with no proposal in hand -------------------------------------------

def test_a_close_whose_proposal_exists_is_retried_on_the_backoff_and_never_handed_over(
        tmp_path, monkeypatch, clock, caplog):
    """``propose`` returns and the write of the proposal's number raises - every time. A PENDING
    SELL proposal carrying the intent's id exists after each attempt and stays approvable:
    approved after an emergency close had sold the shares, it would sell them again."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    _open(executor)
    update = executor.intents.update

    def number_not_written(intent, **fields):
        if intent['kind'] == 'CLOSE' and fields.get('proposal_id') is not None:
            raise OSError('intent journal busy')
        return update(intent, **fields)

    executor.intents.update = number_not_written
    caplog.set_level(logging.ERROR)

    _sell(executor)
    _passes(executor, clock, 1)                 # the immediate retry
    assert sdk.sell_attempts == 2 and executor._retry_blocked('close', OWNER, CONID) is True
    _passes(executor, clock, 4)                 # inside the five seconds: nothing
    assert sdk.sell_attempts == 2
    _passes(executor, clock, 1)                 # the next step of the backoff
    assert sdk.sell_attempts == 3
    _passes(executor, clock, 9)
    assert sdk.sell_attempts == 3, 'and ten seconds to the one after it'
    _passes(executor, clock, 1)
    assert sdk.sell_attempts == 4

    assert sdk.emergency_calls == [] and not _hand_overs(caplog) and not executor._emergency_exits
    assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL', 'SELL', 'SELL', 'SELL']
    assert sdk.broker[CONID] == 140 and executor.state.open_position(OWNER, CONID)['quantity'] == 140


def test_a_failure_with_a_proposal_in_hand_is_not_one_of_the_two(tmp_path, monkeypatch, clock, caplog):
    """The first attempt creates a proposal whose number cannot be written; the retry cannot
    create one. That is ONE close for which no proposal could be created, and it is not handed
    over: the failure before it had a proposal in hand and does not count."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    _open(executor)
    update = executor.intents.update
    left = dict(failures=1)

    def number_not_written_once(intent, **fields):
        if intent['kind'] == 'CLOSE' and fields.get('proposal_id') is not None and left['failures']:
            left['failures'] -= 1
            raise OSError('intent journal busy')
        return update(intent, **fields)

    executor.intents.update = number_not_written_once
    caplog.set_level(logging.ERROR)

    _sell(executor)                             # a proposal, and its number not written
    assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL'] and sdk.sell_attempts == 1
    sdk.store_down = None
    _passes(executor, clock, 1)                 # the immediate retry: no proposal
    assert sdk.sell_attempts == 2

    assert sdk.emergency_calls == [] and not _hand_overs(caplog) and not executor._emergency_exits
    assert sdk.broker[CONID] == 140 and executor.state.open_position(OWNER, CONID)['quantity'] == 140


# -- rule 5: a failure after approval began ------------------------------------------

def test_a_close_whose_approval_raised_is_unknown_as_it_was_and_is_never_handed_over(
        tmp_path, monkeypatch, clock, caplog):
    """The order may be at the broker: an emergency close beside it would sell the holding twice."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    _open(executor)
    original = sdk.approve

    def approve(pid, **kwargs):
        if sdk.propose_calls[-1]['action'] != 'SELL':
            return original(pid)
        sdk.approve_calls.append(pid)
        raise ConnectionError('no reply from the trader')

    monkeypatch.setattr(sdk, 'approve', approve)
    caplog.set_level(logging.ERROR)

    _sell(executor)
    _passes(executor, clock, 8)

    closes = executor.intents.all(strategy=OWNER, kind='CLOSE')
    assert [close['status'] for close in closes] == ['UNKNOWN'] and sdk.sell_attempts == 1
    assert sdk.emergency_calls == [] and not _hand_overs(caplog) and not executor._emergency_exits
    assert not [key for key in executor._volatile('_retry_backoff', dict) if key[0].startswith('close')], (
        'an UNKNOWN close is not a failed close for the spacing, and is not counted')


# -- rule 4: the count -------------------------------------------------------------

def test_a_proposal_created_for_the_holding_starts_the_count_again(tmp_path, monkeypatch, clock, caplog):
    """One failure, then a proposal (which the trader refuses), then - five seconds later - one
    more failure: that is a first failure again, not the second, and nothing is handed over.
    The one after it is the second."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    _open(executor)
    _refuse_sells(sdk, monkeypatch)
    caplog.set_level(logging.ERROR)

    sdk.store_down = 1
    _sell(executor)                             # no proposal: one
    _passes(executor, clock, 1)                 # a proposal, refused by the trader
    assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL'] and sdk.sell_attempts == 2

    sdk.store_down = 1
    _passes(executor, clock, 5)                 # no proposal: one again
    assert sdk.sell_attempts == 3
    assert sdk.emergency_calls == [] and not _hand_overs(caplog), 'a later, unrelated failure is not the second'

    sdk.store_down = None
    _passes(executor, clock, 10)                # no proposal: two
    assert sdk.sell_attempts == 4
    assert [(call['quantity'], call['strategy_name']) for call in sdk.emergency_calls] == [(140.0, OWNER)]
    assert len(_hand_overs(caplog)) == 1 and sdk.broker[CONID] == 0


def test_the_count_ends_with_the_holding(tmp_path, monkeypatch, clock, caplog):
    """The first holding was sold by the emergency close after two failures. The first failure
    of the NEXT holding of the same instrument is a first failure."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    _open(executor)
    caplog.set_level(logging.ERROR)
    sdk.store_down = None
    _sell(executor)
    _passes(executor, clock, 2)
    assert len(sdk.emergency_calls) == 1 and executor.state.open_position(OWNER, CONID) is None

    sdk.store_down = 0
    executor._process_signal(make_work(quantity=60, bar_ts=TS + pd.Timedelta(minutes=2)))
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 60
    sdk.store_down = None
    attempts = sdk.sell_attempts
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=3)))
    assert sdk.sell_attempts == attempts + 1
    assert len(sdk.emergency_calls) == 1 and len(_hand_overs(caplog)) == 1, 'one failure is not handed over'

    # The spacing ends with the holding as the count does: this is a first failure for the
    # spacing too, and its retry is the immediate one - the next pass, not ten seconds on.
    _passes(executor, clock, 1)
    assert sdk.sell_attempts == attempts + 2
    assert [(call['quantity'], call['strategy_name']) for call in sdk.emergency_calls] == [
        (140.0, OWNER), (60.0, OWNER)]
    assert len(_hand_overs(caplog)) == 2 and sdk.broker[CONID] == 0


def _number_never_written(executor):
    """A proposal for the close is created each time and its number cannot be written: the close
    is spaced and never handed over."""
    update = executor.intents.update

    def number_not_written(intent, **fields):
        if intent['kind'] == 'CLOSE' and fields.get('proposal_id') is not None:
            raise OSError('intent journal busy')
        return update(intent, **fields)

    executor.intents.update = number_not_written


def test_an_add_to_the_holding_whose_close_is_spaced_clears_nothing(tmp_path, monkeypatch, clock):
    """The spacing ends where the NEXT holding begins (an OPEN that finds the spaced holding
    gone). A pyramiding add is an OPEN for the same holding: its close stays spaced."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    executor._process_signal(make_work(quantity=140, pyramid_max_adds=1))
    epoch = executor.state.open_position(OWNER, CONID)['ownership_epoch']
    _number_never_written(executor)
    _sell(executor)
    _passes(executor, clock, 1)                 # the immediate retry: five seconds to the next
    assert sdk.sell_attempts == 2 and executor._retry_blocked('close', OWNER, CONID) is True

    # (An add is not decided while an exit of the holding is asked for; the OPEN is handed to
    # _submit_intent as _execute_open hands it over, with the first entry's own record.)
    first = executor.intents.all(strategy=OWNER, kind='OPEN')[0]['payload']
    add = executor.intents.create(OWNER, CONID, 'OPEN', dict(
        {key: first[key] for key in ('probability', 'risk', 'close_by_time', 'max_hold_bars', 'bar_size_seconds',
                                     'session_tz', 'deployment_generation', 'ident')},
        bar_ts=(TS + pd.Timedelta(minutes=2)).isoformat(), quantity=20, amount=None))
    executor._submit_intent(add)
    assert sdk.propose_calls[-1]['action'] == 'BUY' and sdk.propose_calls[-1]['quantity'] == 20, (
        'the add went through _submit_intent')
    assert executor.state.open_position(OWNER, CONID)['ownership_epoch'] == epoch, 'and it is the same holding'

    assert executor._retry_blocked('close', OWNER, CONID) is True
    assert executor._volatile('_retry_backoff', dict)[('close', OWNER, CONID)][0] == 2
    _passes(executor, clock, 3)
    assert sdk.sell_attempts == 2, 'inside the five seconds: no close is proposed, as without the add'
    assert sdk.emergency_calls == []


def test_an_opening_that_cannot_read_the_holding_is_sent_and_does_not_keep_the_spacing(tmp_path, monkeypatch, clock):
    """The spaced holding is gone and the store of holdings cannot be read at the moment the
    next BUY is submitted. The BUY is sent as it would have been, and the spacing is not kept on
    a guess: an exit of the new holding is not held back by it."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    _open(executor)
    sdk.store_down = None
    _sell(executor)
    _passes(executor, clock, 2)
    assert len(sdk.emergency_calls) == 1 and executor.state.open_position(OWNER, CONID) is None
    assert executor._retry_blocked('close', OWNER, CONID) is True, 'the spacing of the holding that is gone'

    import sys
    read = executor.state.open_position
    unreadable = []

    def open_position(strategy, conid):
        if sys._getframe(1).f_code.co_name == '_submit_intent':
            unreadable.append((strategy, conid))
            raise OSError('holdings cannot be read')
        return read(strategy, conid)

    executor.state.open_position = open_position
    sdk.store_down = 0
    executor._last_exec.clear()
    executor._process_signal(make_work(quantity=60, bar_ts=TS + pd.Timedelta(minutes=2)))
    executor.state.open_position = read

    assert unreadable == [(OWNER, CONID)]
    assert sdk.propose_calls[-1]['action'] == 'BUY' and executor.state.open_position(OWNER, CONID)['quantity'] == 60
    assert executor._retry_blocked('close', OWNER, CONID) is False
    assert ('close', OWNER, CONID) not in executor._volatile('_retry_backoff', dict)


def test_a_close_of_another_holding_that_no_opening_announced_starts_without_the_spacing(
        tmp_path, monkeypatch, clock):
    """The spacing also ends where a CLOSE of ANOTHER holding comes through ``_submit_intent``.
    The opening of the next holding (the two tests above) is not always there to end it first: an
    add submitted while the first holding was open, and before any close of it failed, can be
    over at the broker with a quantity that cannot be read yet. When the first holding has ended
    and the fill is read, those shares are a NEW holding - and no OPEN for the pair has come
    through since the spacing was armed. Its first close, refused cleanly by the trader, is a
    first failure and is retried at the next pass, as before the unit: not ten seconds on, as
    the third failure of a holding that is gone."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    executor._process_signal(make_work(quantity=140, pyramid_max_adds=1))
    first = executor.state.open_position(OWNER, CONID)
    sdk.fill_next = 0                           # the add: accepted, no fill known ...
    executor._process_signal(make_work(quantity=20, pyramid_max_adds=1, bar_ts=TS + pd.Timedelta(minutes=2)))
    sdk.fill_next = None
    add = sdk.accepted[-1]
    assert (add['action'], add['totalQuantity']) == ('BUY', 20)
    add.update(status='Filled', filled=float('nan'))    # ... then over at the broker, quantity unreadable
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140

    # The first holding's time exit: a proposal each time, its number never written. Spaced.
    update = executor.intents.update
    _number_never_written(executor)
    executor._execute_close(OWNER, CONID, executor._now_utc(), 140.0, reason='time exit: max_hold_bars',
                            entry_bar_ts=first['entry_bar_ts'], explicit=False)
    _passes(executor, clock, 1)                 # the immediate retry: five seconds to the next
    assert sdk.sell_attempts == 2 and executor._retry_blocked('close', OWNER, CONID) is True

    # Its shares are sold outside MMR: the holding ends with no accepted SELL of its own, and
    # the exit that was bound to it ends with it.
    sdk.broker[CONID] = 0.0
    age_opening_fills(executor)
    _passes(executor, clock, 5)
    executor.intents.update = update
    assert executor.state.open_position(OWNER, CONID) is None and sdk.sell_attempts == 2

    # The add's fill can be read: the next holding, begun by no OPEN that came after the spacing.
    add.update(filled=20.0)
    sdk.broker[CONID] = 20.0
    _passes(executor, clock, 1)
    second = executor.state.open_position(OWNER, CONID)
    assert second['quantity'] == 20 and second['ownership_epoch'] != first['ownership_epoch']
    assert [call['action'] for call in sdk.propose_calls].count('BUY') == 2, 'the entry and the add: no OPEN since'
    assert executor._volatile('_close_spacing_epoch', dict) == {(OWNER, CONID): first['ownership_epoch']}
    assert executor._volatile('_retry_backoff', dict)[('close', OWNER, CONID)][0] == 2, (
        'the two failures of the holding that is gone are still counted when the close below comes through')

    _refuse_the_next_sell_once(sdk)
    approvals = len(sdk.approve_calls)
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=5)))
    assert len(sdk.approve_calls) == approvals + 1 and sdk.broker[CONID] == 20, 'refused: nothing sold'
    assert executor._volatile('_retry_backoff', dict)[('close', OWNER, CONID)][0] == 1, 'a first failure'
    assert not executor._volatile('_close_spacing_epoch', dict)

    _passes(executor, clock, 1)                 # the immediate retry
    assert len(sdk.approve_calls) == approvals + 2 and sdk.propose_calls[-1]['quantity'] == 20
    assert sdk.broker[CONID] == 0 and executor.state.open_position(OWNER, CONID) is None
    assert sdk.emergency_calls == []


def test_the_count_is_one_strategys_for_one_instrument(tmp_path, monkeypatch, clock, caplog):
    """Two strategies hold the instrument and each close fails once: two first failures."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    _open(executor)
    executor._process_signal(make_work(strategy_name=OTHER, quantity=30))
    assert executor.state.open_position(OTHER, CONID)['quantity'] == 30
    caplog.set_level(logging.ERROR)

    sdk.store_down = None
    _sell(executor)
    executor._process_signal(make_work(action=Action.SELL, strategy_name=OTHER, bar_ts=TS + pd.Timedelta(minutes=1)))

    assert sdk.sell_attempts == 2
    assert sdk.emergency_calls == [] and not _hand_overs(caplog) and sdk.broker[CONID] == 170


# -- rule 3a: after the hand-over ------------------------------------------------------

def test_behind_an_emergency_attempt_no_proposal_is_tried_for_the_handoff_time(tmp_path, monkeypatch, clock, caplog):
    """The emergency close was ATTEMPTED and its acknowledgement lost: its order may exist. The
    durable close waits ``EMERGENCY_HANDOFF_SECONDS`` behind it, and it is not sent again."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    _open(executor)
    calls = []

    def acknowledgement_lost(**kwargs):
        calls.append(kwargs)
        return FakeResult(ok=False, error='UNKNOWN: acknowledgement lost')

    sdk.emergency_close_position = acknowledgement_lost
    caplog.set_level(logging.ERROR)
    sdk.store_down = None
    _sell(executor)
    _passes(executor, clock, 1)
    assert sdk.sell_attempts == 2 and len(calls) == 1 and len(_hand_overs(caplog)) == 1

    _passes(executor, clock, int(EMERGENCY_HANDOFF_SECONDS) - 2)
    assert sdk.sell_attempts == 2, 'no durable proposal while the emergency attempt awaits reconciliation'
    assert len(calls) == 1, 'exactly one emergency close while it is pending'

    _passes(executor, clock, 3)
    assert sdk.sell_attempts == 3, 'the wait is bounded: the durable close tries again'
    assert len(calls) == 1 and len(_hand_overs(caplog)) == 1, 'and its failure is not a second hand-over'
    assert sdk.broker[CONID] == 140 and executor.state.open_position(OWNER, CONID)['quantity'] == 140


def test_behind_an_emergency_close_that_cannot_be_sent_the_durable_close_keeps_trying_on_the_backoff(
        tmp_path, monkeypatch, clock, caplog):
    """The emergency path cannot send at all (the trader has no such endpoint). Nothing waits for
    it: the durable close proposes again at the backoff's steps - not once a second - and when
    the proposal store is back the exit goes out through it. The request is never lost."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    _open(executor)
    sdk.emergency_close_position = None
    caplog.set_level(logging.ERROR)
    sdk.store_down = None
    _sell(executor)
    _passes(executor, clock, 1)
    assert sdk.sell_attempts == 2 and len(_hand_overs(caplog)) == 1
    assert (OWNER, CONID) in executor._emergency_exits and not executor._emergency_exits[(OWNER, CONID)]['attempted']

    _passes(executor, clock, 4)
    assert sdk.sell_attempts == 2, 'not once a second'
    _passes(executor, clock, 1)
    assert sdk.sell_attempts == 3, 'five seconds after the second failure'
    _passes(executor, clock, 9)
    assert sdk.sell_attempts == 3
    assert len(_hand_overs(caplog)) == 1, 'one hand-over for the exit request, however often propose fails'

    sdk.store_down = 0                          # the proposal store is back
    _passes(executor, clock, 1)
    assert sdk.sell_attempts == 4 and sdk.propose_calls[-1]['action'] == 'SELL'
    assert sdk.propose_calls[-1]['quantity'] == 140
    assert sdk.broker[CONID] == 0 and executor.state.open_position(OWNER, CONID) is None
    _passes(executor, clock, 2)
    assert not executor._emergency_exits, 'the request that was never attempted is released with the holding'
    assert _seen(sdk, executor)['working_stops'] == []
