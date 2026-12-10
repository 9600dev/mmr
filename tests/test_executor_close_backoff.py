"""A refused close is retried - once at once, then spaced - and never as a storm.

A close the trader REFUSED (nothing was sent) keeps its exit request: the next
management pass mints a new CLOSE intent, cancels the holding's stop, proposes
and approves again, and re-places the stop when that is refused too. Management
runs every second. Without spacing, a cause that lasts ten minutes is six
hundred cancel / re-place cycles of the only protection the holding has, six
hundred journal rows and six hundred orders against the broker's rate limit.
``RETRY_BACKOFF_S`` (0, 5, 10, 20, 40, 60 s) is the spacing; these tests pin its
two ends for closes, which no test did:

* ``_submit_intent`` ARMS it when a close is filed REJECTED,
* ``_finish_close_request`` HONOURS it before minting the next attempt,
* a close that is accepted CLEARS it, so the next holding starts afresh.

The clock is the executor module's own ``time`` with ``monotonic`` under the
test's control: nothing here waits and nothing depends on how long a pass takes.

BUG-42 (strict xfail below): a close whose ``propose`` RAISES is filed REJECTED
by the exception path, which never arms the backoff. Reproduced by
/tmp/mmr_verify/skeptic_S11/exp/exp_close_storm.py: six passes, six CLOSE
intents, six cancels, six stop placements.
"""
import time as _time

import pandas as pd
import pytest

from test_intent_support import CONID, OWNER, FakeResult, SnapshotSDK, TS, build_executor, make_work
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy.auto_executor import AutoExecutor

OTHER = 'z_other_owner'


class _Clock:
    """The executor module's ``time``: wall clock real, ``monotonic`` controlled."""

    def __init__(self, start=1000.0):
        self.now = start

    def monotonic(self):
        return self.now

    @staticmethod
    def time():
        return _time.time()

    @staticmethod
    def sleep(seconds):
        return None


@pytest.fixture
def clock(monkeypatch):
    fake = _Clock()
    monkeypatch.setattr(auto_executor_module, 'time', fake)
    return fake


def _bar(minutes):
    return TS + pd.Timedelta(minutes=minutes)


def _signal(executor, monkeypatch, *, minutes, **kwargs):
    """One signal on the bar ``minutes`` after TS, judged ten seconds later."""
    bar = _bar(minutes)
    monkeypatch.setattr(AutoExecutor, '_now_utc',
                        lambda self: (bar.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())
    executor._process_signal(make_work(bar_ts=bar, **kwargs))


def _holding(tmp_path, monkeypatch, *, quantity=140):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    executor.cooldown_seconds = 0
    _signal(executor, monkeypatch, minutes=0, quantity=quantity)
    position = executor.state.open_position(OWNER, CONID)
    assert position['quantity'] == quantity and position['protective_order_id'] == 900
    return executor, sdk


def _refuse_closes(sdk, monkeypatch, *, owner=OWNER, error='No valid quantity', not_submitted=True):
    """The trader refuses every SELL of ``owner`` and states that nothing was sent."""
    original = sdk.approve
    state = dict(refuse=True)

    def approve(pid, **kwargs):
        proposal = sdk.proposals[pid]
        if (state['refuse'] and sdk.propose_calls[-1]['action'] == 'SELL'
                and proposal.metadata['strategy'] == owner):
            sdk.approve_calls.append(pid)
            result = FakeResult(ok=False, error=error)
            result.not_submitted = not_submitted
            return result
        return original(pid)

    monkeypatch.setattr(sdk, 'approve', approve)
    return state


def _counts(executor, sdk, owner=OWNER):
    closes = executor.intents.all(strategy=owner, kind='CLOSE')
    return dict(closes=len(closes), statuses=sorted({close['status'] for close in closes}),
                sells=sum(1 for call in sdk.propose_calls
                          if call['action'] == 'SELL' and call['metadata']['strategy'] == owner),
                cancels=len(sdk.cancel_calls), stops=len(sdk.protective_calls))


def _armed(executor, owner=OWNER):
    """Is a close backoff on record for the holding - whether or not its wait is over?

    ``_retry_blocked`` cannot answer that: the first step of the schedule is
    0 s, so a backoff armed once reads "not blocked" exactly like none at all.
    """
    return ('close', owner, CONID) in executor._volatile('_retry_backoff', dict)


def test_a_refused_close_is_retried_at_once_then_waits_out_the_backoff(tmp_path, monkeypatch, clock):
    executor, sdk = _holding(tmp_path, monkeypatch)
    _refuse_closes(sdk, monkeypatch)

    assert not _armed(executor)
    _signal(executor, monkeypatch, minutes=1, action=Action.SELL)
    # Attempt 1: the stop is cancelled, the close proposed, refused, filed REJECTED.
    assert _counts(executor, sdk) == dict(closes=1, statuses=['REJECTED'], sells=1, cancels=1, stops=1)
    assert executor._retry_blocked('close', OWNER, CONID) is False, 'the first retry is immediate'
    assert _armed(executor), 'but the refusal is on record: the next one waits'

    executor.manage_positions()
    # Attempt 2, at once. Refused again: the stop is put back and the wait begins.
    after_retry = dict(closes=2, statuses=['REJECTED'], sells=2, cancels=1, stops=2)
    assert _counts(executor, sdk) == after_retry
    assert list(sdk.active_stops) == [901] and executor._retry_blocked('close', OWNER, CONID) is True

    for _ in range(6):
        executor.manage_positions()
    assert _counts(executor, sdk) == after_retry, 'inside the window: no new CLOSE, no cancel, no stop'
    assert list(sdk.active_stops) == [901], 'the stop that protects the holding is left alone'

    clock.now = 1000.0 + 5.0 - 1e-3
    executor.manage_positions()
    assert _counts(executor, sdk) == after_retry, 'a millisecond short of the window is still inside it'

    clock.now = 1000.0 + 5.0
    executor.manage_positions()
    # Exactly one more attempt, with the stop cancelled first and re-placed after.
    assert _counts(executor, sdk) == dict(closes=3, statuses=['REJECTED'], sells=3, cancels=2, stops=3)
    assert list(sdk.active_stops) == [902]
    for _ in range(3):
        executor.manage_positions()
    assert _counts(executor, sdk)['closes'] == 3, 'one retry per window, not one per pass'
    # Nothing was ever sold and the holding is intact throughout.
    assert sdk.broker[CONID] == 140 and executor.state.open_position(OWNER, CONID)['quantity'] == 140


def test_successive_refusals_wait_longer_each_time_up_to_a_minute(tmp_path, monkeypatch, clock):
    executor, sdk = _holding(tmp_path, monkeypatch)
    _refuse_closes(sdk, monkeypatch)
    _signal(executor, monkeypatch, minutes=1, action=Action.SELL)
    executor.manage_positions()          # the immediate retry
    assert _counts(executor, sdk)['closes'] == 2

    waits = []
    for expected in (5.0, 10.0, 20.0, 40.0, 60.0, 60.0, 60.0):
        failed_at = clock.now
        clock.now = failed_at + expected - 1e-3
        executor.manage_positions()
        before = _counts(executor, sdk)['closes']
        clock.now = failed_at + expected
        executor.manage_positions()
        after = _counts(executor, sdk)['closes']
        waits.append((expected, after - before))
    assert waits == [(5.0, 1), (10.0, 1), (20.0, 1), (40.0, 1), (60.0, 1), (60.0, 1), (60.0, 1)]
    assert _counts(executor, sdk)['closes'] == 9
    assert sdk.broker[CONID] == 140


def test_an_accepted_close_clears_the_backoff_for_the_next_holding(tmp_path, monkeypatch, clock):
    """The spacing belongs to one run of refusals. Left behind after the close
    finally went through, it would delay the first retry of a refused close of
    the NEXT holding of the same instrument by ten seconds or more."""
    executor, sdk = _holding(tmp_path, monkeypatch)
    state = _refuse_closes(sdk, monkeypatch)
    _signal(executor, monkeypatch, minutes=1, action=Action.SELL)
    executor.manage_positions()
    assert executor._retry_blocked('close', OWNER, CONID) is True

    state['refuse'] = False              # the cause clears
    clock.now += 5.0
    executor.manage_positions()
    assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0
    assert executor._retry_blocked('close', OWNER, CONID) is False

    # A new holding of the same instrument, whose close is refused in turn.
    _signal(executor, monkeypatch, minutes=2, quantity=60)
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 60
    state['refuse'] = True
    before = _counts(executor, sdk)['closes']
    _signal(executor, monkeypatch, minutes=3, action=Action.SELL)
    assert _counts(executor, sdk)['closes'] == before + 1
    executor.manage_positions()
    assert _counts(executor, sdk)['closes'] == before + 2, 'the first retry of a new run is immediate again'
    executor.manage_positions()
    assert _counts(executor, sdk)['closes'] == before + 2 and executor._retry_blocked('close', OWNER, CONID)


def test_the_backoff_of_one_holding_does_not_delay_another_strategys_close(tmp_path, monkeypatch, clock):
    """Two strategies hold the same instrument. Only one of them is refused."""
    executor, sdk = _holding(tmp_path, monkeypatch)
    _signal(executor, monkeypatch, minutes=0, strategy_name=OTHER, quantity=30)
    assert executor.state.open_position(OTHER, CONID)['quantity'] == 30 and sdk.broker[CONID] == 170
    _refuse_closes(sdk, monkeypatch, owner=OWNER)
    _signal(executor, monkeypatch, minutes=1, action=Action.SELL)
    executor.manage_positions()
    assert executor._retry_blocked('close', OWNER, CONID) is True
    assert executor._retry_blocked('close', OTHER, CONID) is False

    _signal(executor, monkeypatch, minutes=1, action=Action.SELL, strategy_name=OTHER)

    assert executor.state.open_position(OTHER, CONID) is None
    assert sdk.broker[CONID] == 140, "only the other strategy's 30 shares were sold"
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140


def test_an_unknown_close_is_not_a_refusal_and_arms_nothing(tmp_path, monkeypatch, clock):
    """UNKNOWN is never re-sent on a timer: only the trader's proof releases it.

    "Arms nothing" is read off the backoff table itself. Asking
    ``_retry_blocked`` proved nothing: it answers False for a backoff armed
    once (the first step is 0 s), so arming one for an UNKNOWN close as well
    passed this test."""
    executor, sdk = _holding(tmp_path, monkeypatch)
    _refuse_closes(sdk, monkeypatch, error='UNKNOWN: reply lost', not_submitted=False)
    _signal(executor, monkeypatch, minutes=1, action=Action.SELL)
    assert _counts(executor, sdk) == dict(closes=1, statuses=['UNKNOWN'], sells=1, cancels=1, stops=1)
    assert executor._retry_blocked('close', OWNER, CONID) is False
    assert not _armed(executor), 'an UNKNOWN close is not a refusal: no backoff is on record for it'

    clock.now += 3600.0
    for _ in range(3):
        executor.manage_positions()
    assert _counts(executor, sdk) == dict(closes=1, statuses=['UNKNOWN'], sells=1, cancels=1, stops=1)
    assert not _armed(executor)


def test_the_first_refusal_after_an_unknown_close_is_still_retried_at_once(tmp_path, monkeypatch, clock):
    """What an UNKNOWN close must not leave behind, as the holding sees it.

    The reply to a close is lost (UNKNOWN). The trader then proves that attempt
    sent nothing, the same close is resumed - and this time refused outright.
    That is the FIRST refusal of the run, so the next pass retries at once. Had
    the UNKNOWN attempt armed the backoff as well, this refusal would count as
    the second and the exit would wait five seconds it does not owe."""
    executor, sdk = _holding(tmp_path, monkeypatch)
    reply = dict(error='UNKNOWN: reply lost', not_submitted=False)
    original = sdk.approve

    def approve(pid, **kwargs):
        if sdk.propose_calls[-1]['action'] != 'SELL':
            return original(pid)
        sdk.approve_calls.append(pid)
        result = FakeResult(ok=False, error=reply['error'])
        result.not_submitted = reply['not_submitted']
        return result

    monkeypatch.setattr(sdk, 'approve', approve)
    _signal(executor, monkeypatch, minutes=1, action=Action.SELL)
    assert _counts(executor, sdk)['statuses'] == ['UNKNOWN']

    sdk.retry_safe = True                                        # the trader: that attempt sent nothing
    reply.update(error='No valid quantity', not_submitted=True)  # ...and it refuses the next one
    executor._snapshot_cache = None

    executor.manage_positions()

    # One pass: the resumed close is refused (the first refusal), retried at
    # once with a new CLOSE intent, refused again - and only now does it wait.
    assert _counts(executor, sdk) == dict(closes=2, statuses=['REJECTED'], sells=2, cancels=1, stops=2)
    assert executor._retry_blocked('close', OWNER, CONID) is True
    for _ in range(3):
        executor.manage_positions()
    assert _counts(executor, sdk)['closes'] == 2, 'inside the window nothing more is attempted'
    assert sdk.broker[CONID] == 140 and executor.state.open_position(OWNER, CONID)['quantity'] == 140


@pytest.mark.xfail(strict=True, reason='BUG-42: a close whose propose raises is filed REJECTED without arming '
                                       'the close backoff, so it is retried - stop cancelled and re-placed - '
                                       'on every management pass')
def test_a_close_whose_propose_raises_is_spaced_like_any_other_refusal(tmp_path, monkeypatch, clock):
    executor, sdk = _holding(tmp_path, monkeypatch)
    original = sdk.propose

    def propose(**kwargs):
        if kwargs['action'] == 'SELL':
            raise OSError('proposal store unavailable')
        return original(**kwargs)

    monkeypatch.setattr(sdk, 'propose', propose)
    _signal(executor, monkeypatch, minutes=1, action=Action.SELL)
    executor.manage_positions()          # the immediate retry, as for a refused result
    closes = len(executor.intents.all(strategy=OWNER, kind='CLOSE'))
    cancels, stops = len(sdk.cancel_calls), len(sdk.protective_calls)
    assert (closes, cancels, stops) == (2, 1, 2)

    for _ in range(6):
        executor.manage_positions()

    assert len(executor.intents.all(strategy=OWNER, kind='CLOSE')) == closes, 'a new CLOSE intent on every pass'
    assert len(sdk.cancel_calls) == cancels, 'the stop is cancelled on every pass'
    assert len(sdk.protective_calls) == stops, 'and re-placed on every pass'
