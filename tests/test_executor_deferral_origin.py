"""Who made a deferral decides how it is examined again (BUG-121, owner decision 67).

A strategy's close can be deferred by two parties. The TRADER defers it when
working reductions owned elsewhere reserve the shares; its verdict names
them. The EXECUTOR predicts that verdict itself when it can already see one
foreign working reduction covering the whole position, BEFORE it cancels its
own stop - so that the holding never sits protected by the foreign order alone
(tests/test_executor_deferred_close.py).

Until this decision both were retried the same way: when due, and only once
the orders the verdict named were no longer observed working. For the trader's
verdict that is right - the trader counts capacity the executor cannot see.
For the executor's own prediction it is not: the prediction was made from the
account position it read at that moment, and a position report trails its fill
(0.38 s measured live, 2026-12-09). Predicted inside that gap - the account
still shown as 7 shares, all of them reserved by another strategy's stop,
while it held 147 - the close then waited for as long as that stop kept
working: thirty hours in the probe, with the exit never asked of the trader.

The owner's answer (decisions_log 67): "Re-examine and retry (recommended,
narrow release): executor-predicted deferrals re-examined on a fresh complete
read; trader-issued deferrals keep the wait". As rules a test can hold:

  1. A deferral records whether the executor predicted it or the trader
     issued it.
  2. Trader-issued: retried when due, and only once the orders it named are
     no longer observed working. Unchanged.
  3. Predicted: at each due retry the prediction is made again from a complete
     position read and a complete order snapshot. While foreign working
     reductions still cover the whole position the close goes on waiting, and
     the deferral's clock, count and log line are NOT renewed. Once they do
     not, the close proceeds on its ordinary path and the trader decides.
  4. A read that is not complete: wait.
  5. A deferral stored before origins were recorded is a predicted one exactly
     when its reason ends with the words the prediction closes with.

One thing the answer does not speak of, and so does not change: a deferred
request that has nothing left to sell (its holding was sold elsewhere, or by
its own stop, while it waited). Rule 3 is for a close that still has shares to
sell; such a request is examined as it always was - see "The prediction is
about shares that can be sold" below, and why.

Two more, found by the review of 2026-12-14 (each left an exit waiting that
used to leave, or cancelled a stop that could not be put back). "Cover" in
rule 3 is said of the largest single foreign order; while no single order
covers the position and the foreign orders TOGETHER still reserve all of it,
the close is examined as it always was ("while the foreign orders together
reserve the position", below). And a close let out while the order its
prediction named still works never leaves later than that order would have
let it, whatever the trader answers ("Released while the order the prediction
named still works", at the end).

Every test here drives the real ``AutoExecutor`` (temporary DuckDB and SQLite
journal) against the suite's ``SnapshotSDK``; the same rules through an order
book with a trailing position report, and through the real trader, are in
tests/test_executor_deferral_exits.py.
"""
import json
import logging
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from review.test_review_strategy_contract import TS, make_work
from review.test_review_strategy_contract import FakeResult
from test_executor_deferred_close import FOREIGN, VERDICT, _deferred_warnings, _deferring_approve, _foreign_reduction
from test_intent_support import CONID, OWNER, SnapshotSDK, build_executor, clock  # noqa: F401
from test_intent_support import open_owned
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy.auto_executor import AutoExecutor

ENDING = '(predicted before cancelling own protection)'
BACKOFF = auto_executor_module.DEFERRED_RETRY_SECONDS


def _deferral_rows(executor):
    """How many deferrals the audit log holds (``close_deferred`` decisions)."""
    return executor.state.db.execute(
        "SELECT count(*) FROM auto_exec_bar_log WHERE decision = 'close_deferred'", fetch='one')[0]


def _sell(executor, minutes=1):
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=minutes)))


def _close(executor):
    close, = executor.intents.all(kind='CLOSE')
    return close


def _holds(executor, close=None):
    """``_deferral_still_holds`` as the next pass would ask it: on a read of its own."""
    executor._snapshot_cache = None
    return executor._deferral_still_holds(_close(executor) if close is None else close)


def _deferred(tmp_path, monkeypatch, origin):
    """A holding of 140 whose close waits, deferred by ``origin``.

    ``predicted``: a foreign working SELL covers all 140, so the executor defers the close
    itself. The trader is never asked and the holding keeps its own stop.

    ``trader``: the foreign order covers 100, so the executor predicts nothing: it cancels its
    stop and asks, and the trader's verdict names the order. One pass inside the backoff then
    puts the stop back (a deferred close does not hold protection up).

    Either way the next pass that is due finds: one close WAITING, one deferral in the log, one
    WARNING, a working stop of the holding's own.
    """
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor)
    foreign = _foreign_reduction(sdk, 140 if origin == 'predicted' else 100)
    trader = _deferring_approve(sdk, monkeypatch, wrap=False)
    _sell(executor)
    executor.manage_positions()
    close = _close(executor)
    assert close['status'] == 'WAITING' and close['payload']['deferred_count'] == 1
    assert sdk.approve_calls == ([100] if origin == 'predicted' else [100, 101])
    stop, = sdk.active_stops
    return SimpleNamespace(executor=executor, sdk=sdk, foreign=foreign, trader=trader, stop=stop,
                           payload=dict(close['payload']), approvals=list(sdk.approve_calls),
                           cancels=list(sdk.cancel_calls))


# ---------------------------------------------------------------------------
# Rule 1: the origin is recorded.
# ---------------------------------------------------------------------------

def test_a_deferral_the_executor_predicted_is_recorded_as_its_own(tmp_path, monkeypatch, clock):
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    assert was.payload['deferred_predicted'] is True
    assert was.payload['deferred_reason'].endswith(ENDING)
    assert was.cancels == [], 'a prediction is made before the own stop is cancelled'


@pytest.mark.parametrize('arrival', ['a failed result', 'behind the server wrapper', 'a raised exception'])
def test_a_deferral_the_trader_issued_is_recorded_as_the_traders(tmp_path, monkeypatch, clock, arrival):
    sdk = SnapshotSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor)
    _foreign_reduction(sdk, 100)
    if arrival == 'a raised exception':
        approve = sdk.approve

        def raising(pid, **kwargs):
            if sdk.propose_calls[-1]['action'] != 'SELL':
                return approve(pid)
            sdk.approve_calls.append(pid)
            raise RuntimeError(VERDICT)

        monkeypatch.setattr(sdk, 'approve', raising)
    else:
        _deferring_approve(sdk, monkeypatch, wrap=arrival == 'behind the server wrapper')

    _sell(executor)

    payload = _close(executor)['payload']
    assert payload['deferred_predicted'] is False
    assert payload['deferred_reason'] == VERDICT and not VERDICT.endswith(ENDING)


def test_the_origin_is_stated_at_every_deferral_not_remembered_from_the_last_one(tmp_path, monkeypatch, clock):
    """One request can be deferred by both parties in turn. Each deferral states its own origin."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    close = _close(was.executor)

    was.executor._defer_close(close, VERDICT)
    assert was.executor.intents.get(close['intent_id'])['payload']['deferred_predicted'] is False

    was.executor._defer_close(close, was.payload['deferred_reason'], predicted=True)
    assert was.executor.intents.get(close['intent_id'])['payload']['deferred_predicted'] is True


def test_a_deferral_leaves_one_unsent_request_and_resets_what_the_attempt_before_it_left_behind(
        tmp_path, monkeypatch, clock):
    """What a deferral writes besides its origin - unchanged, and now written down. The
    proposal the attempt used is retired and the next attempt proposes afresh, without
    ``resume``; a fresh SELL's request to skip the backoff is spent, so the new deferral's
    backoff is waited out."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    executor = was.executor
    close = _close(executor)
    executor.intents.update(close, proposal_id=4242, resume_approval=True, deferred_retry_requested=True)

    executor._defer_close(close, VERDICT)

    stored = executor.intents.get(close['intent_id'])
    payload = stored['payload']
    assert stored['status'] == 'WAITING'
    assert (payload['proposal_id'], payload['resume_approval'], payload['deferred_retry_requested']) \
        == (None, False, False)
    assert payload['deferred_proposal_ids'] == [4242] and payload['deferred_count'] == 2
    assert payload['deferred_reason'] == payload['error'] == VERDICT and payload['deferred_predicted'] is False


# ---------------------------------------------------------------------------
# Rules 2 to 4: the table.
# ---------------------------------------------------------------------------

FOREIGN_AT_THE_RETRY = {
    'covers all': dict(totalQuantity=140.0),
    'covers part': dict(totalQuantity=100.0),
    'gone': dict(status='Cancelled'),
}
READS = ('complete', 'orders incomplete', 'positions incomplete')


def _proceeds(origin, foreign, reads='complete'):
    """The decision, as the owner stated it."""
    if reads != 'complete':
        return False                                    # rule 4
    if origin == 'predicted':
        return foreign != 'covers all'                  # rule 3: the prediction, made again
    return foreign == 'gone'                            # rule 2: the order the trader named


def _fault(patch, sdk, reads):
    if reads == 'orders incomplete':
        patch.setattr(sdk, 'complete', False)
    elif reads == 'positions incomplete':
        answer = sdk.execution_snapshot
        patch.setattr(sdk, 'execution_snapshot',
                      lambda **scope: dict(answer(**scope), positions_complete=False))


def _has_waited(was):
    """Nothing was asked of the trader, nothing was cancelled, and the deferral is the one
    it was: same clock, same count, same reason, same origin, one row, one WARNING."""
    executor, sdk = was.executor, was.sdk
    close = _close(executor)
    assert sdk.approve_calls == was.approvals, 'the close was sent'
    assert sdk.cancel_calls == was.cancels and list(sdk.active_stops) == [was.stop], \
        'the own stop was cancelled although the close waits'
    assert close['status'] == 'WAITING'
    assert {key: close['payload'][key] for key in was.payload if key.startswith('deferred_')} \
        == {key: value for key, value in was.payload.items() if key.startswith('deferred_')}, \
        'the deferral was renewed'
    assert _deferral_rows(executor) == 1
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140 and sdk.broker[CONID] == 140


def _has_proceeded(was):
    """The own stop was cancelled, then ONE close for the whole holding was asked of the
    trader and filled. The request is the one that was deferred, and it was deferred once."""
    executor, sdk = was.executor, was.sdk
    close = _close(executor)
    assert sdk.approve_calls == was.approvals + [was.approvals[-1] + 1]
    assert (sdk.propose_calls[-1]['action'], sdk.propose_calls[-1]['quantity']) == ('SELL', 140)
    assert sdk.cancel_calls == was.cancels + [was.stop] and not sdk.active_stops
    assert close['status'] == 'FILLED' and close['payload']['deferred_at'] is None
    assert close['payload']['deferred_count'] == 1 and _deferral_rows(executor) == 1
    assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0


@pytest.mark.parametrize('reads', READS)
@pytest.mark.parametrize('foreign', list(FOREIGN_AT_THE_RETRY))
@pytest.mark.parametrize('origin', ['predicted', 'trader'])
def test_a_due_retry_proceeds_or_waits_by_who_deferred_it_what_is_in_the_way_and_what_can_be_read(
        tmp_path, monkeypatch, caplog, clock, origin, foreign, reads):
    """(origin) x (the foreign order at the retry) x (the reads): 18 cells, 3 of which proceed.

    A cell that waits on a read that is not complete is then given a complete one: the SAME
    deferral - never renewed in between - is examined, and the cell ends as its complete-read
    neighbour does."""
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        was = _deferred(tmp_path, monkeypatch, origin)
        clock.advance(BACKOFF[0] + 1)
        was.foreign.update(FOREIGN_AT_THE_RETRY[foreign])
        was.trader['defer'] = False                     # the trader would place it now, if asked

        with monkeypatch.context() as patch:
            _fault(patch, was.sdk, reads)
            was.executor.manage_positions()
            if _proceeds(origin, foreign, reads):
                _has_proceeded(was)
            else:
                _has_waited(was)

        if reads != 'complete':
            was.executor.manage_positions()
            if _proceeds(origin, foreign):
                _has_proceeded(was)
            else:
                _has_waited(was)
    assert len(_deferred_warnings(caplog)) == 1, 'one WARNING per deferral'


def test_three_cells_of_the_table_proceed_and_they_are_the_decision():
    proceeding = sorted((origin, foreign, reads) for origin in ('predicted', 'trader')
                        for foreign in FOREIGN_AT_THE_RETRY for reads in READS if _proceeds(origin, foreign, reads))
    assert proceeding == [('predicted', 'covers part', 'complete'), ('predicted', 'gone', 'complete'),
                          ('trader', 'gone', 'complete')]


def test_a_predicted_deferral_that_still_holds_waits_pass_after_pass_and_goes_the_moment_it_does_not(
        tmp_path, monkeypatch, caplog, clock):
    """Twenty due passes behind an order that covers everything: nothing is sent, the stop
    stays, and it is still ONE deferral with the clock it started with. The order then shrinks
    and the very next pass sends the close - there is no backoff left to wait out, because none
    was re-armed."""
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        was = _deferred(tmp_path, monkeypatch, 'predicted')
        was.trader['defer'] = False                     # the trader would place it, if asked
        clock.advance(BACKOFF[0] + 1)
        for _ in range(20):
            was.executor.manage_positions()
            clock.advance(1)
        _has_waited(was)

        was.foreign['filled'] = 1.0                     # 139 of the 140 held are reserved now
        was.executor.manage_positions()
        _has_proceeded(was)
    assert len(_deferred_warnings(caplog)) == 1


def test_a_predicted_deferral_waits_behind_whichever_foreign_order_covers_the_position_now(
        tmp_path, monkeypatch, caplog, clock):
    """The order the prediction named has gone and ANOTHER foreign order covers everything.
    The prediction, made again, still answers - so the close goes on waiting, and it is still
    the one deferral it was. (Before the decision the retry was let through because the named
    order was gone, was predicted afresh a few lines later and started a second deferral with
    a longer backoff, from which the exit then left later.) When that order goes too, the
    very next pass sends the close."""
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        was = _deferred(tmp_path, monkeypatch, 'predicted')
        was.trader['defer'] = False                     # the trader would place it, if asked
        was.foreign['status'] = 'Cancelled'
        another = dict(orderId=556, orderRef='global', conId=CONID, status='Submitted', action='SELL',
                       orderType='LMT', totalQuantity=140.0, filled=0.0, clientIntentId='direct:9')
        was.sdk.accepted.append(another)
        clock.advance(BACKOFF[0] + 1)
        for _ in range(3):
            was.executor.manage_positions()
            clock.advance(1)
        _has_waited(was)

        another['status'] = 'Cancelled'
        was.executor.manage_positions()
        _has_proceeded(was)
    assert len(_deferred_warnings(caplog)) == 1


@pytest.mark.parametrize('origin', ['predicted', 'trader'])
def test_before_its_backoff_step_is_over_a_deferral_is_not_examined_at_all(tmp_path, monkeypatch, clock, origin):
    """The retry schedule is unchanged: inside the step nothing is read and nothing is sent,
    whatever has become of the foreign order."""
    was = _deferred(tmp_path, monkeypatch, origin)
    was.foreign['status'] = 'Cancelled'
    was.trader['defer'] = False
    clock.advance(BACKOFF[0] - 1)

    was.executor.manage_positions()
    _has_waited(was)

    clock.advance(2)
    was.executor.manage_positions()
    _has_proceeded(was)


def test_a_fresh_explicit_sell_has_a_predicted_deferral_examined_at_once(tmp_path, monkeypatch, clock):
    """A fresh SELL skips the backoff, as it always did - and what it meets is the prediction
    made again, not the wait for an order that reserves nothing any more."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    was.foreign['totalQuantity'] = 100.0                # still working; 40 of the 140 are free
    was.trader['defer'] = False                         # the trader would place it, if asked

    _sell(was.executor, minutes=2)

    _has_proceeded(was)


def test_a_fresh_explicit_sell_behind_an_order_that_still_covers_everything_changes_nothing(
        tmp_path, monkeypatch, clock):
    was = _deferred(tmp_path, monkeypatch, 'predicted')

    _sell(was.executor, minutes=2)

    close = _close(was.executor)
    assert close['payload']['deferred_retry_requested'] is True
    was.payload['deferred_retry_requested'] = True      # the one field a fresh SELL writes
    _has_waited(was)


def test_released_and_then_deferred_by_the_trader_the_close_waits_for_the_order_the_trader_named(
        tmp_path, monkeypatch, caplog, clock):
    """'The trader decides.' The prediction no longer holds (the foreign order covers 100 of
    140), so the executor cancels its stop and asks - and the trader, which counts capacity
    the executor cannot see, defers. That is a deferral of the trader's now: it waits for the
    order the verdict named for as long as it works, and is not re-examined on what the
    executor can see."""
    with caplog.at_level(logging.WARNING, logger='auto_executor'):
        was = _deferred(tmp_path, monkeypatch, 'predicted')
        executor, sdk = was.executor, was.sdk
        was.foreign['totalQuantity'] = 100.0
        clock.advance(BACKOFF[0] + 1)

        executor.manage_positions()                     # released, asked, deferred by the trader

        close = _close(executor)
        assert sdk.approve_calls == [100, 101] and sdk.cancel_calls == [was.stop]
        assert close['status'] == 'WAITING' and close['payload']['deferred_predicted'] is False
        assert close['payload']['deferred_count'] == 2 and close['payload']['deferred_reason'] == VERDICT
        assert _deferral_rows(executor) == 2 and len(_deferred_warnings(caplog)) == 2

        executor.manage_positions()                     # protection is put back meanwhile
        repaired, = sdk.active_stops
        clock.advance(BACKOFF[1] + 1)
        for _ in range(3):                              # due; the named order works; 40 are free
            executor.manage_positions()
        assert sdk.approve_calls == [100, 101] and list(sdk.active_stops) == [repaired]
        assert _deferral_rows(executor) == 2

        was.foreign['status'] = 'Cancelled'
        was.trader['defer'] = False
        executor.manage_positions()
        assert sdk.approve_calls == [100, 101, 102]
        assert _close(executor)['status'] == 'FILLED' and executor.state.open_position(OWNER, CONID) is None
    assert len(_deferred_warnings(caplog)) == 2


# ---------------------------------------------------------------------------
# Rule 4, at the function: what counts as a read that says nothing.
# ---------------------------------------------------------------------------

def _released_but_for_the_read(tmp_path, monkeypatch):
    """A predicted deferral whose foreign order covers 100 of 140: on a complete read it no
    longer holds."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    was.foreign['totalQuantity'] = 100.0
    assert _holds(was.executor) is False
    return was


@pytest.mark.parametrize('answer', [
    'the trader does not answer', 'orders incomplete', 'positions incomplete', 'no completeness stated',
    'no position completeness stated'])
def test_a_predicted_deferral_is_not_released_on_a_read_that_is_not_complete(tmp_path, monkeypatch, clock, answer):
    was = _released_but_for_the_read(tmp_path, monkeypatch)
    snapshot = was.sdk.execution_snapshot

    def unreadable(**scope):
        if answer == 'the trader does not answer':
            raise ConnectionError('trader service did not answer')
        reply = dict(snapshot(**scope))
        if answer == 'orders incomplete':
            reply['complete'] = False
        elif answer == 'positions incomplete':
            reply['positions_complete'] = False
        elif answer == 'no completeness stated':
            del reply['complete']
        else:
            del reply['positions_complete']
        return reply

    monkeypatch.setattr(was.sdk, 'execution_snapshot', unreadable)

    assert _holds(was.executor) is True


@pytest.mark.parametrize('unreadable', ['positions', 'orders'])
def test_nor_through_an_adapter_whose_position_or_order_read_fails(tmp_path, monkeypatch, clock, unreadable):
    """The compatibility path (an SDK adapter without the snapshot RPC) reads positions and
    orders separately; either one failing is 'cannot see the book'."""
    from review.test_review_strategy_contract import LifecycleSDK

    sdk = LifecycleSDK()
    executor, _ = build_executor(tmp_path, sdk, monkeypatch)
    open_owned(executor)
    foreign = _foreign_reduction(sdk, 140)
    _sell(executor)
    close = _close(executor)
    assert close['payload']['deferred_predicted'] is True
    foreign['totalQuantity'] = 100.0
    assert executor._deferral_still_holds(close) is False

    def fails():
        raise ConnectionError('trader service did not answer')

    monkeypatch.setattr(sdk, 'positions' if unreadable == 'positions' else 'trades', fails)

    assert executor._deferral_still_holds(close) is True


@pytest.mark.parametrize('examined', ['a deferral of the trader\'s', 'a predicted one with nothing left to sell'])
def test_a_deferral_examined_by_the_order_it_named_waits_while_the_trader_does_not_answer(
        tmp_path, monkeypatch, clock, examined):
    """The old rule's own "cannot see the book": the order the deferral named has gone, and
    nobody can tell - the read raises. Keep waiting rather than cancel the stop for nothing.
    (No test held this line before; a deferral examined as it always was passes it too.)"""
    was = _deferred(tmp_path, monkeypatch, 'trader' if examined.endswith('trader\'s') else 'predicted')
    if examined.startswith('a predicted'):
        was.executor.state.record_close(OWNER, CONID, 'CLOSED_EXTERNALLY', 'sold elsewhere while the close waited')
    was.foreign['status'] = 'Cancelled'
    assert _holds(was.executor) is False, 'premise: readable, it no longer holds'

    def does_not_answer(**scope):
        raise ConnectionError('trader service did not answer')

    monkeypatch.setattr(was.sdk, 'execution_snapshot', does_not_answer)

    assert _holds(was.executor) is True


# ---------------------------------------------------------------------------
# Rule 2, at the function: the order the trader named.
# ---------------------------------------------------------------------------

def test_a_deferral_of_the_traders_holds_only_while_the_order_it_named_is_a_working_sell_owned_elsewhere(
        tmp_path, monkeypatch, clock):
    """Unchanged, and now written down: the named order counts while it is THAT order, on
    this instrument, a SELL, somebody else's, and working - whatever it covers (here 100 of
    140, which a prediction made again would let through)."""
    was = _deferred(tmp_path, monkeypatch, 'trader')
    executor, order = was.executor, was.foreign
    close = _close(executor)

    assert _holds(executor, close) is True
    for field, value in (('orderId', 556), ('conId', 2222), ('action', 'BUY'), ('orderRef', OWNER),
                         ('orderRef', f'{OWNER}|mmr:auto-1'), ('status', 'Filled')):
        before = order[field]
        order[field] = value
        assert _holds(executor, close) is False, f'{field}={value!r} still counted'
        order[field] = before
        assert _holds(executor, close) is True
    order.update(status='Cancelled', brokerStatus='Submitted')          # either field says working
    assert _holds(executor, close) is True


@pytest.mark.parametrize('unnumbered', [dict(orderId=0), dict(orderId=None), dict()],
                         ids=['order id 0', 'order id None', 'no order id'])
def test_an_order_reported_without_a_number_is_never_the_order_a_deferral_named(
        tmp_path, monkeypatch, clock, unnumbered):
    """The trader named order 1 (order numbers start there), and that order has gone. Another
    owner's working SELL on the instrument is reported without a number - IB gives order id 0
    to an order placed by hand in TWS that no client has bound. It is not order 1."""
    was = _deferred(tmp_path, monkeypatch, 'trader')
    close = _close(was.executor)
    was.executor.intents.update(close, deferred_reason=VERDICT.replace(f'[{FOREIGN} (owner', '[1 (owner'))
    by_reference = dict(orderRef='global', conId=CONID, status='Submitted', action='SELL', orderType='LMT',
                        totalQuantity=140.0, filled=0.0, **unnumbered)
    snapshot = was.sdk.execution_snapshot

    def with_an_unnumbered_order(**scope):
        reply = dict(snapshot(**scope))
        reply['orders'] = [row for row in reply['orders'] if row['orderId'] != FOREIGN] + [by_reference]
        return reply

    monkeypatch.setattr(was.sdk, 'execution_snapshot', with_an_unnumbered_order)

    assert _holds(was.executor, close) is False


# ---------------------------------------------------------------------------
# Rule 3, at the function: what the prediction is made from.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('held, reserved, holds', [
    (140.0, 140.0, True),           # all of it
    (140.0, 139.0, False),          # one share is free: the trader decides
    (147.0, 7.0, False),            # BUG-121: the report has arrived
    (7.0, 7.0, True),               # ... and before it had
    (100.0, 140.0, True),           # the position shrank under the order
    (0.5, 0.5, True),
    (1.0, 0.5, False),
])
def test_the_prediction_is_made_again_from_the_position_and_the_orders_of_this_pass(
        tmp_path, monkeypatch, clock, held, reserved, holds):
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    was.sdk.broker[CONID] = held
    was.foreign['totalQuantity'] = reserved

    assert _holds(was.executor) is holds


def test_only_orders_of_this_instrument_owned_elsewhere_and_still_working_are_in_the_way(
        tmp_path, monkeypatch, clock):
    """The prediction made again is the prediction: the same rows count as the first time."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    executor, order = was.executor, was.foreign
    close = _close(executor)

    assert _holds(executor, close) is True
    for field, value in (('conId', 2222), ('action', 'BUY'), ('orderRef', OWNER), ('status', 'Filled')):
        before = order[field]
        order[field] = value
        assert _holds(executor, close) is False, f'{field}={value!r} still counted'
        order[field] = before
        assert _holds(executor, close) is True


def _a_foreign_order(sdk, order_id, quantity, **fields):
    row = dict(orderId=order_id, orderRef='global', conId=CONID, status='Submitted', action='SELL',
               orderType='LMT', totalQuantity=quantity, filled=0.0, clientIntentId=f'direct:{order_id}')
    row.update(fields)
    sdk.accepted.append(row)
    return row


# what becomes of the order the prediction named (555), the other foreign orders, does the deferral
# hold, and was the close let out while the order it named still works
TOGETHER = {
    'cut to 100, another for 40: together all 140': (dict(totalQuantity=100.0), [40.0], True, False),
    'cut to 100, two others for 20 each': (dict(totalQuantity=100.0), [20.0, 20.0], True, False),
    'cut to 100, another for 39: one share is free': (dict(totalQuantity=100.0), [39.0], False, True),
    'cut to 100, another part-filled down to 39': (dict(totalQuantity=100.0), [dict(totalQuantity=60.0, filled=21.0)],
                                                   False, True),
    'cut to 100, another whose size cannot be read': (dict(totalQuantity=100.0), ['?'], True, False),
    'cut to 100, another whose size is not a number': (dict(totalQuantity=100.0), [float('nan')], True, False),
    'cut to 100, another for 40 that has ended': (dict(totalQuantity=100.0), [dict(totalQuantity=40.0, status='Cancelled')],
                                                  False, True),
    'cut to 100, another for 40 on another instrument': (dict(totalQuantity=100.0), [dict(totalQuantity=40.0, conId=2222)],
                                                         False, True),
    'cut to 100, a BUY for 40 beside it': (dict(totalQuantity=100.0), [dict(totalQuantity=40.0, action='BUY')],
                                           False, True),
    'cut to 100, the strategy\'s own SELL for 40 beside it': (
        dict(totalQuantity=100.0), [dict(totalQuantity=40.0, orderRef=OWNER)], False, True),
    'gone, two others together all 140': (dict(status='Cancelled'), [100.0, 40.0], False, False),
    'cut to 100, another for 140: either is enough': (dict(totalQuantity=100.0), [140.0], True, False),
}


@pytest.mark.parametrize('case', sorted(TOGETHER))
def test_while_the_foreign_orders_together_reserve_the_position_the_close_waits_as_it_always_did(
        tmp_path, monkeypatch, clock, case):
    """The prediction is about the LARGEST SINGLE foreign order: one that covers the position is
    a deferral the trader is certain to issue. Made again, it can stop answering while the
    foreign orders TOGETHER still reserve every share - the order it named cut to 100, another
    for 40 beside it. The trader adds those up and would defer; put to it, the close became a
    deferral of the trader's that named both, after the holding's own stop had been cancelled
    for the attempt, and an exit that left when the order the prediction named went was left
    waiting behind the other (review of 2026-12-14: an operator's order and another strategy's
    ordinary stop). The owner's answer releases a close whose foreign orders "no longer cover
    the position"; of this book it says nothing. So here the close is examined as it always
    was - by the order its deferral names: it waits while that order works and leaves when it
    has gone. Nothing is asked, cancelled, renewed or written."""
    named, others, holds, let_out_early = TOGETHER[case]
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    was.foreign.update(named)
    for number, other in enumerate(others):
        fields = dict(other) if isinstance(other, dict) else dict(totalQuantity=other)
        _a_foreign_order(was.sdk, 556 + number, fields.pop('totalQuantity'), **fields)

    assert _holds(was.executor) is holds
    close = _close(was.executor)
    assert (close['payload'].get('deferred_ahead_of') is not None) is let_out_early
    if not let_out_early:
        assert close['payload'] == was.payload, 'the deferral was touched'
    assert (was.sdk.approve_calls, was.sdk.cancel_calls) == (was.approvals, was.cancels)


# ---------------------------------------------------------------------------
# The prediction is about shares that can be sold.
# ---------------------------------------------------------------------------
# It is made again only for a close that still has some: the strategy's holding
# is there and is the one the close was asked for, and the account is seen to
# hold the instrument. A request with nothing left to sell is examined as it
# always was - by the order its reason names - because against a position of
# zero ANY foreign working SELL "covers" it. Made again there, the prediction
# kept such a request waiting behind orders it never named, and with it the
# strategy's next entry (measured before these guards were written: the
# sequences under "Nothing left to sell" in tests/test_executor_deferral_exits.py).
#
# Each case below is a book in which the order the prediction named (555) and
# another foreign order (556) are, independently, working or not - chosen so
# that the two rules answer four of the six differently.

def _another_foreign_order(sdk, quantity):
    row = dict(orderId=556, orderRef='global', conId=CONID, status='Submitted', action='SELL',
               orderType='LMT', totalQuantity=float(quantity), filled=0.0, clientIntentId='direct:9')
    sdk.accepted.append(row)
    return row


# case -> (what becomes of the named order, another foreign order's size or None, the account's
#          position or None for "not listed", does the deferral hold BY THE ORDER ITS REASON NAMES)
AS_IT_ALWAYS_WAS = {
    'the named order works and covers a part': (dict(totalQuantity=100.0), None, 140.0, True),
    'the named order works beside more shares': (dict(), None, 240.0, True),
    'the named order is gone, another covers everything': (dict(status='Cancelled'), 140.0, 140.0, False),
    'the named order is gone, another rests on a flat instrument': (dict(status='Cancelled'), 10.0, None, False),
    'the named order is gone and nothing else is there': (dict(status='Cancelled'), None, 140.0, False),
    'the named order works on a flat instrument': (dict(), None, None, True),
}
# ... and what a prediction made again answers for the same book.
A_PREDICTION_MADE_AGAIN = {
    'the named order works and covers a part': False,
    'the named order works beside more shares': False,
    'the named order is gone, another covers everything': True,
    'the named order is gone, another rests on a flat instrument': True,
    'the named order is gone and nothing else is there': False,
    'the named order works on a flat instrument': True,
}


def _book(was, case):
    named, another, position, holds = AS_IT_ALWAYS_WAS[case]
    was.foreign.update(named)
    if another is not None:
        _another_foreign_order(was.sdk, another)
    if position is None:
        del was.sdk.broker[CONID]
    else:
        was.sdk.broker[CONID] = position
    return holds


def test_the_cases_tell_the_two_rules_apart():
    assert set(AS_IT_ALWAYS_WAS) == set(A_PREDICTION_MADE_AGAIN)
    differing = [case for case, book in AS_IT_ALWAYS_WAS.items() if book[-1] is not A_PREDICTION_MADE_AGAIN[case]]
    assert len(differing) == 4


@pytest.mark.parametrize('case', [case for case, book in AS_IT_ALWAYS_WAS.items() if book[2] is not None])
def test_with_its_holding_there_and_the_instrument_held_the_prediction_is_made_again(
        tmp_path, monkeypatch, clock, case):
    """The control of the tests below: the same books, with something to sell."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    _book(was, case)

    assert _holds(was.executor) is A_PREDICTION_MADE_AGAIN[case]


@pytest.mark.parametrize('case', list(AS_IT_ALWAYS_WAS))
def test_a_request_whose_holding_has_been_retired_is_examined_as_it_always_was(tmp_path, monkeypatch, clock, case):
    """The holding went another way while its close waited - sold elsewhere, its own stop
    filled. Whatever the account still holds of the instrument is not this strategy's."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    holds = _book(was, case)
    was.executor.state.record_close(OWNER, CONID, 'CLOSED_EXTERNALLY', 'sold elsewhere while the close waited')
    assert was.executor.state.open_position(OWNER, CONID) is None

    assert _holds(was.executor) is holds


@pytest.mark.parametrize('case', list(AS_IT_ALWAYS_WAS))
def test_so_is_one_whose_holding_is_not_the_one_the_close_was_asked_for(tmp_path, monkeypatch, clock, case):
    """A time exit bound to an entry the strategy no longer holds: on its ordinary path it
    is retired without a prediction, so none is made again for it."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    holds = _book(was, case)
    close = _close(was.executor)
    was.executor.intents.update(close, explicit_exit_scope=None, policy_entry_bar_ts='2026-07-06T09:00:00+00:00')
    assert not was.executor._close_entry_matches(close, was.executor.state.open_position(OWNER, CONID))

    assert _holds(was.executor, close) is holds


@pytest.mark.parametrize('case', list(AS_IT_ALWAYS_WAS))
def test_so_is_one_whose_holding_cannot_be_read(tmp_path, monkeypatch, clock, case):
    """A storage outage is not a reason to release a close or to hold one: the gate answers
    as it did before, and the ordinary path deals with the outage as it always did."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    holds = _book(was, case)

    def unreadable(strategy, conid):
        raise OSError('database is locked')

    monkeypatch.setattr(was.executor.state, 'open_position', unreadable)

    assert _holds(was.executor) is holds


@pytest.mark.parametrize('case', [case for case, book in AS_IT_ALWAYS_WAS.items() if book[2] is None])
def test_so_is_one_whose_instrument_a_complete_read_does_not_list(tmp_path, monkeypatch, clock, case):
    """The holding is still attributed and the account is seen to hold none of the
    instrument (sold elsewhere and not retired yet; a report that trails a first entry).
    Nothing can be sold, so there is nothing a prediction could release."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    holds = _book(was, case)
    assert was.executor.state.open_position(OWNER, CONID)['quantity'] == 140

    assert _holds(was.executor) is holds


@pytest.mark.parametrize('position, holds', [(0.0, False), (-5.0, False), (1.0, True), (0.25, True)])
def test_the_instrument_is_held_when_the_account_is_long_any_of_it(tmp_path, monkeypatch, clock, position, holds):
    """The named order is gone and another foreign order (10) rests. Beside any long position
    it covers, the prediction is made again and holds; at zero - or short - it is not made."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    was.foreign['status'] = 'Cancelled'
    _another_foreign_order(was.sdk, 10.0)
    was.sdk.broker[CONID] = position

    assert _holds(was.executor) is holds


# ---------------------------------------------------------------------------
# Rule 5: a deferral stored before origins were recorded.
# ---------------------------------------------------------------------------

def _stored_without_an_origin(executor, close, **changes):
    """Rewrite the journal row as a build before this decision left it: no origin field."""
    payload = dict(close['payload'], **changes)
    del payload['deferred_predicted']
    with executor.intents.journal.transaction() as conn:
        conn.execute('UPDATE execution_intents SET payload=? WHERE intent_id=?',
                     [json.dumps(payload), close['intent_id']])
    stored = executor.intents.get(close['intent_id'])
    assert 'deferred_predicted' not in stored['payload']
    return stored


@pytest.mark.parametrize('foreign', list(FOREIGN_AT_THE_RETRY))
@pytest.mark.parametrize('origin', ['predicted', 'trader'])
def test_a_deferral_stored_before_origins_were_recorded_is_read_by_how_its_reason_ends(
        tmp_path, monkeypatch, clock, origin, foreign):
    """The six complete-read cells of the table again, for rows an earlier build wrote."""
    was = _deferred(tmp_path, monkeypatch, origin)
    _stored_without_an_origin(was.executor, _close(was.executor))
    del was.payload['deferred_predicted']
    clock.advance(BACKOFF[0] + 1)
    was.foreign.update(FOREIGN_AT_THE_RETRY[foreign])
    was.trader['defer'] = False

    was.executor.manage_positions()

    if _proceeds(origin, foreign):
        _has_proceeded(was)
    else:
        _has_waited(was)


@pytest.mark.parametrize('reason, predicted', [
    (f'DEFERRED: SELL 140 not placed: all 140 held are reserved [{FOREIGN} (owner proposal)] {ENDING}', True),
    (ENDING, True),
    (f'{VERDICT} {ENDING} and more', False),            # the words are not the END of it
    (f'{VERDICT} {ENDING[:-1]}', False),
    (f'{VERDICT} {ENDING.upper()}', False),
    (VERDICT, False),
    ('', False),
    (None, False),
])
def test_a_stored_deferral_is_a_predicted_one_exactly_when_its_reason_ends_with_the_predictions_words(
        tmp_path, monkeypatch, clock, reason, predicted):
    """Told apart by what each origin does with a foreign order that works and covers 100 of
    140: a prediction made again finds 40 free (does not hold); the wait for a named order goes
    on (holds). A reason that names no order at all holds nobody up either way."""
    was = _deferred(tmp_path, monkeypatch, 'trader')
    stored = _stored_without_an_origin(was.executor, _close(was.executor), deferred_reason=reason)
    names_the_order = f'{FOREIGN} (owner ' in str(reason)

    assert _holds(was.executor, stored) is (names_the_order and not predicted)

    was.foreign['totalQuantity'] = 140.0                # ... and with everything covered
    assert _holds(was.executor, stored) is (predicted or names_the_order)


@pytest.mark.parametrize('recorded, reason, predicted', [
    (True, VERDICT, True),
    (False, f'{VERDICT} {ENDING}', False),
    ('yes', f'{VERDICT} {ENDING}', False),              # not a recorded origin, and not absent
    (1, f'{VERDICT} {ENDING}', False),
    (0, f'{VERDICT} {ENDING}', False),
])
def test_a_recorded_origin_decides_whatever_the_reason_says(tmp_path, monkeypatch, clock, recorded, reason, predicted):
    """Since origins are recorded the wording decides nothing - so a later change of the
    prediction's words cannot turn a predicted deferral into a wait for a named order. A value
    that is neither True nor absent is not the executor's own: the wait stands."""
    was = _deferred(tmp_path, monkeypatch, 'trader')
    close = _close(was.executor)
    was.executor.intents.update(close, deferred_predicted=recorded, deferred_reason=reason)

    assert _holds(was.executor, close) is (not predicted)


def test_the_prediction_closes_with_the_words_a_stored_deferral_is_recognised_by():
    verdict = AutoExecutor._foreign_reservation_covering(None, OWNER, CONID, 140.0, [dict(
        orderId=FOREIGN, orderRef='proposal', conId=CONID, status='Submitted', action='SELL',
        totalQuantity=140.0, filled=0.0)])
    assert verdict.endswith(ENDING) and auto_executor_module._PREDICTED_DEFERRAL_ENDING == ENDING


def test_nothing_but_the_executor_writes_those_words():
    """Rule 5 reads a stored reason; a trader verdict that ended the same way would be taken
    for the executor's own. No module the trader's verdicts come from contains the words."""
    package = Path(auto_executor_module.__file__).resolve().parents[1]
    elsewhere = sorted(str(path.relative_to(package)) for path in package.rglob('*.py')
                       if 'predicted before cancelling' in path.read_text(encoding='utf-8'))
    assert elsewhere == ['strategy/auto_executor.py']


# ---------------------------------------------------------------------------
# Released while the order the prediction named still works.
# ---------------------------------------------------------------------------
# The rule a deferral was always examined by lets the close out when the order
# it named has stopped working. A prediction made again can let it out earlier,
# while that order still works - and the trader, which counts capacity the
# executor cannot see (an order's journaled size after it was reduced outside
# MMR, sends it has not seen confirmed), may defer it. That verdict names every
# order the trader counted; waiting for all of them, an exit that used to leave
# when the order the prediction named went was left behind another strategy's
# stop (review of 2026-12-14). So a close let out early remembers the deferral
# it left (``deferred_ahead_of``: its reason, clock and count), and whatever
# the trader answers meanwhile, it leaves no later than that deferral would
# have let it: at the first pass that sees the order it named not working, due
# or not - and from there it is that deferral again.

BOTH = VERDICT.replace(f'[{FOREIGN} (owner proposal)]', f'[{FOREIGN} (owner proposal), 556 (owner global)]')


def _let_out_early_and_deferred_by_the_trader(tmp_path, monkeypatch, clock):
    """Order 555 covers all 140: predicted. The account then holds 240 and another foreign order
    rests for 40: what the executor sees reserves 180 of 240, so at the due retry the close is put
    to the trader - which defers it, naming both orders."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    _a_foreign_order(was.sdk, 556, 40.0)
    was.sdk.broker[CONID] = 240.0
    inner = was.sdk.approve

    def approve(pid, **kwargs):
        if was.sdk.propose_calls[-1]['action'] == 'SELL' and was.trader['defer']:
            was.sdk.approve_calls.append(pid)
            return FakeResult(ok=False, error=BOTH)
        return inner(pid, **kwargs)

    monkeypatch.setattr(was.sdk, 'approve', approve)
    clock.advance(BACKOFF[0] + 1)
    was.executor.manage_positions()
    close = _close(was.executor)
    assert was.sdk.approve_calls == was.approvals + [101], 'premise: the trader was asked once'
    assert close['status'] == 'WAITING' and close['payload']['deferred_reason'] == BOTH
    assert close['payload']['deferred_predicted'] is False and close['payload']['deferred_count'] == 2
    return was


def test_a_close_let_out_early_remembers_the_deferral_it_left(tmp_path, monkeypatch, clock):
    was = _let_out_early_and_deferred_by_the_trader(tmp_path, monkeypatch, clock)
    assert _close(was.executor)['payload']['deferred_ahead_of'] == dict(
        reason=was.payload['deferred_reason'], at=was.payload['deferred_at'], count=1)


def test_it_leaves_when_the_order_the_prediction_named_has_gone_whatever_the_trader_named(
        tmp_path, monkeypatch, clock):
    was = _let_out_early_and_deferred_by_the_trader(tmp_path, monkeypatch, clock)
    asked = list(was.sdk.approve_calls)

    clock.advance(1)                                    # inside the trader's backoff, order 555 working
    was.executor.manage_positions()
    assert was.sdk.approve_calls == asked

    clock.advance(BACKOFF[1] + 1)                       # due, and both orders the trader named work
    was.executor.manage_positions()
    assert was.sdk.approve_calls == asked

    was.foreign['status'] = 'Cancelled'                 # the order the prediction named goes ...
    was.trader['defer'] = False
    clock.advance(BACKOFF[2] + 1)                       # (the second verdict would be due here, were there one)
    was.executor.manage_positions()                     # ... and 556, which the trader named too, still works
    assert was.sdk.approve_calls == asked + [102]
    close = _close(was.executor)
    assert close['status'] != 'WAITING' and close['payload']['order_ids'], close


def test_and_it_does_not_wait_out_the_traders_backoff_for_that(tmp_path, monkeypatch, clock):
    """As it always did: the deferral it left was due when it was let out, so the moment the
    order that deferral named stops working is the moment the close leaves."""
    was = _let_out_early_and_deferred_by_the_trader(tmp_path, monkeypatch, clock)
    was.foreign['status'] = 'Cancelled'
    was.trader['defer'] = False

    clock.advance(1)                                    # nine seconds of the trader's backoff are left
    was.executor.manage_positions()

    assert was.sdk.approve_calls == was.approvals + [101, 102]
    assert _close(was.executor)['payload']['order_ids']


def test_from_there_it_is_the_deferral_it_left_again(tmp_path, monkeypatch, clock):
    """The order the prediction named has gone and the trader, asked, defers once more. That is
    the verdict the close would have met anyway: it is the second deferral, not the third, it is
    the trader's, and it keeps the trader's wait for both orders."""
    was = _let_out_early_and_deferred_by_the_trader(tmp_path, monkeypatch, clock)
    was.foreign['status'] = 'Cancelled'
    clock.advance(1)
    was.executor.manage_positions()

    close = _close(was.executor)
    assert was.sdk.approve_calls == was.approvals + [101, 102]
    assert close['status'] == 'WAITING' and close['payload']['deferred_count'] == 2
    assert close['payload']['deferred_predicted'] is False and close['payload']['deferred_ahead_of'] is None

    clock.advance(BACKOFF[1] + 1)                       # due: order 556, which the verdict named, still works
    was.executor.manage_positions()
    clock.advance(1)
    was.executor.manage_positions()
    assert was.sdk.approve_calls == was.approvals + [101, 102]


def test_a_close_let_out_when_the_order_it_named_had_gone_left_nothing_behind(tmp_path, monkeypatch, clock):
    """The other way round: the order the prediction named has already gone when the close is
    let out - as it always was. The trader's verdict is then the one it would have met, and it
    waits that verdict's wait: there is no earlier deferral to leave by."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    was.foreign['status'] = 'Cancelled'
    _a_foreign_order(was.sdk, 556, 40.0)
    clock.advance(BACKOFF[0] + 1)
    was.executor.manage_positions()                     # the trader (which defers every SELL here) is asked
    close = _close(was.executor)
    assert was.sdk.approve_calls == was.approvals + [101] and close['payload']['deferred_count'] == 2
    assert close['payload'].get('deferred_ahead_of') is None

    clock.advance(1)                                    # inside the backoff of that verdict
    was.executor.manage_positions()
    assert was.sdk.approve_calls == was.approvals + [101]


def test_a_release_that_cannot_be_recorded_is_not_made(tmp_path, monkeypatch, clock):
    """Let out early and unrecorded, the close could be held by the trader's verdict for longer
    than the deferral it left would have held it. The journal cannot take the record: it waits,
    as that deferral does while the order it named works."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    was.sdk.broker[CONID] = 240.0
    update = was.executor.intents.update

    def failing(intent, **fields):
        if 'deferred_ahead_of' in fields:
            raise RuntimeError('the journal cannot be written')
        return update(intent, **fields)

    monkeypatch.setattr(was.executor.intents, 'update', failing)
    assert _holds(was.executor) is True

    monkeypatch.setattr(was.executor.intents, 'update', update)
    assert _holds(was.executor) is False


def test_a_close_that_was_let_out_early_before_waits_in_the_band_while_the_order_it_left_works(
        tmp_path, monkeypatch, clock):
    """Let out early once, deferred, and predicted again behind another order (557), which has
    since gone. The order the first prediction named (555, cut to 100) and another (556, 40) now
    reserve all 140 together. By the order the current deferral names the close would be put to
    a trader that defers it; by the deferral it left, it waits - as it always did."""
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    close = _close(was.executor)
    left = dict(reason=was.payload['deferred_reason'], at=was.payload['deferred_at'], count=1)
    was.executor.intents.update(
        close, deferred_ahead_of=left, deferred_count=3,
        deferred_reason=was.payload['deferred_reason'].replace(f'[{FOREIGN} (owner', '[557 (owner'))
    was.foreign['totalQuantity'] = 100.0
    _a_foreign_order(was.sdk, 556, 40.0)

    assert _holds(was.executor, close) is True
    assert close['payload']['deferred_ahead_of'] == left

    was.foreign['status'] = 'Cancelled'                 # the order it left by goes: so does the close
    assert _holds(was.executor, close) is False
    assert close['payload']['deferred_ahead_of'] is None and close['payload']['deferred_count'] == 1


def test_an_exit_that_goes_out_leaves_no_record_of_a_deferral_behind(tmp_path, monkeypatch, clock):
    was = _deferred(tmp_path, monkeypatch, 'predicted')
    was.sdk.broker[CONID] = 240.0
    was.trader['defer'] = False
    seen = []
    update = was.executor.intents.update

    def recording(intent, **fields):
        seen.append(fields.get('deferred_ahead_of'))
        return update(intent, **fields)

    monkeypatch.setattr(was.executor.intents, 'update', recording)
    clock.advance(BACKOFF[0] + 1)
    was.executor.manage_positions()

    close = _close(was.executor)
    assert close['payload']['order_ids'], 'premise: the exit went out'
    assert any(isinstance(record, dict) for record in seen), 'premise: it was let out early'
    assert close['payload']['deferred_ahead_of'] is None
