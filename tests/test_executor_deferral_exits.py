"""Examining a predicted deferral again changes one exit and no other (BUG-121's exit safety).

Owner decision 67: a deferral the executor PREDICTED is examined again at every due retry,
on a fresh position read and order snapshot; one the TRADER issued keeps its wait for the
orders it named (tests/test_executor_deferral_origin.py holds the rules). The change is one
gate, ``AutoExecutor._deferral_still_holds``, which every deferred close passes on its way
out. This file is the measurement behind "and nothing else": each exit a holding can take is
driven twice - with the executor as built, and with that gate as it was before the decision
(a verbatim copy, below) - and the two runs are compared.

OVER THE MODEL BROKER (a real AutoExecutor, tests/executor_model_broker.py). Compared: every
call the executor makes to the trader (name and arguments, in order), every order at the
broker, the executor's own tables, its intent journal, and the model clock at the end - which
moves on every reading, so one more or one fewer clock read would show.

  * UNCHANGED, in every one of those: a SELL signal, an operator's close, a time exit, a close
    clamped to what the account still holds, the journal-independent emergency path, an exit
    that first cancels a working entry, one of two strategies selling beside the other's stop,
    a predicted deferral that still holds (until the order goes; asked again by a fresh SELL
    and by the operator; across a restart; while the trader cannot be read), and a deferral
    the trader issued (kept while ONE of the orders it named works, and while the order it
    named no longer covers the position).
  * CHANGED, as decided: an exit the executor deferred itself goes out once the foreign
    orders no longer cover the position - the position report arrived, the foreign order
    shrank, the position grew - at the next due retry, or at once when a fresh SELL or the
    operator asks again. With the old gate it waits, in each of them, for as long as the order
    the prediction named keeps working.
  * EARLIER, never later: when the named order has gone and ANOTHER foreign order covers the
    position, the close waits behind that one without starting a second deferral, and leaves
    the moment it goes (the old gate let the retry through, predicted afresh and started a
    longer backoff).
  * UNCHANGED, where the answer does not speak: the prediction compares the largest single
    foreign order with the position. When that order is cut down and a second foreign order
    makes up the rest, no single order covers the position and TOGETHER they still reserve
    all of it - the trader, which adds them up, would defer. There the close is examined as
    it always was, by the order its deferral names: nothing is asked or cancelled while that
    order works, and the exit leaves when it has gone (review of 2026-12-14: put to the
    trader in this book, the close came back as a deferral naming both orders, its own stop
    cancelled for the attempt, and waited behind the second one - an exit that used to leave).
  * NEVER LATER, when the trader counts more than the executor can see: a close let out
    while the order its prediction named still works can be deferred by the trader on
    capacity that is in no order row (the journaled size of an order reduced outside MMR,
    sends it has not seen confirmed). Whatever that verdict names, the close leaves at the
    first pass that sees the order the prediction named not working - the pass it left at
    with the gate as it was - and from there waits and counts as it would have. (What is not
    as it was: the holding's own stop is cancelled for the attempt the trader defers, as on
    every close. Protective repair asks for it again; the model broker places it, the real
    trader only where the capacity it counts leaves room.)
  * UNCHANGED too: a deferred request that has NOTHING LEFT TO SELL - its holding sold
    elsewhere, or by its own stop, while it waited. The owner's answer is about exits and
    these send none, so they are examined as they always were; with the prediction made
    again for them as well, each of three sequences left the request waiting behind an order
    it never named and the strategy's next entry skipped.

THROUGH THE REAL SDK AND TRADER (``stale_state_support.native_stack``: MMR's propose, approve,
protect and cancel, the RPC handlers, the Trader's coordinator, journals and risk gate over a
fake broker transport): the BUG-121 state itself, where the real trader places the exit the
old gate never asked it for; a predicted deferral behind an operator's order, released by its
cancel; a deferral the real trader issued; a plain close beside the holding's own stop; and
the four sequences of the review of 2026-12-14 (at the end of the file): an operator's order
and another strategy's ordinary stop that reserve everything between them, with the holding
unprotected and with its stop working; BUG-121's state with a third holder; and an order
reduced outside MMR, where the real trader defers a close the executor let out.
"""
import asyncio
import contextlib
import re
from unittest import mock

import pytest

from executor_model_broker import ALPHA, ExecutorHarness
from executor_model_broker import Reply
from stale_state_support import Clock, executor_environment, native_stack
from test_intent_support import age_opening_fills
from test_executor_unpriceable_stop_exits import _everything, _record_calls
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy.auto_executor import AutoExecutor
from trader.trading.order_reference import split_order_reference

A, B, C = 'orb_alpha', 'vwap_bravo', 'macd_charlie'
PREDICTED = '(predicted before cancelling own protection)'
BACKOFF = auto_executor_module.DEFERRED_RETRY_SECONDS


# ---------------------------------------------------------------------------
# The gate as it was.
# ---------------------------------------------------------------------------

_ORDER_ID_NAMED = re.compile(r'(\d+) \(owner ')
_WORKING_THEN = frozenset({'PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel'})


def _deferral_still_holds_before_decision_67(self, intent):
    """``AutoExecutor._deferral_still_holds`` at 4e44d43, the commit this decision was built
    on, with its two module constants written out. Whoever made the deferral, it waits for as
    long as an order its reason names is still observed working."""
    named = {int(match) for match in _ORDER_ID_NAMED.findall(str(intent['payload'].get('deferred_reason') or ''))}
    if not named:
        return False
    try:
        rows = self._records(self._execution_snapshot().get('orders', []))
    except Exception:
        return True  # cannot see the book; keep waiting rather than churn protection
    return any(int(row.get('orderId', 0) or 0) in named
               and int(row.get('conId', 0) or 0) == int(intent['conid'])
               and str(row.get('action', '')).upper() == 'SELL'
               and split_order_reference(row.get('orderRef'))[0] != intent['strategy']
               and any(row.get(field) in _WORKING_THEN for field in ('status', 'brokerStatus'))
               for row in rows)


def _the_gate_as_it_was():
    return mock.patch.object(AutoExecutor, '_deferral_still_holds', _deferral_still_holds_before_decision_67)


# ---------------------------------------------------------------------------
# The exits, over the model broker.
# ---------------------------------------------------------------------------

def _open(h, strategy=A, quantity=140, **fields):
    h.buy(strategy, ALPHA.conid, quantity, **fields)
    held = h.holding(strategy, ALPHA.conid)
    assert held is not None and held['quantity'] == quantity, held


def _passes(h, count, apart=1.0):
    for _ in range(count):
        h.clock.advance(apart)
        h.manage()


def _waiting(h, strategy):
    close, = h.intents(strategy=strategy, conid=ALPHA.conid, kind='CLOSE', active=True)
    assert close['status'] == 'WAITING' and close['payload']['deferred_at'] is not None, close
    assert h.broker.placed(owner=strategy, action='SELL', kinds=('close',)) == [], 'premise: nothing was sent'
    return close


# -- exits that never meet the gate ----------------------------------------------------------

def _sell_signal(h):
    _open(h)
    h.manage()
    h.clock.advance(60)
    h.sell(A, ALPHA.conid)
    h.manage()


def _operator_close(h):
    _open(h)
    h.manage()
    h.clock.advance(3600)
    h.operator_close(A, ALPHA.conid, 'flatten before the close')
    h.drain()
    h.manage()


def _time_exit(h):
    _open(h, max_hold_bars=2)
    for _ in range(3):
        h.clock.advance(60)
        h.bar(A, ALPHA.conid)
    h.manage()


def _close_clamped_to_what_the_account_still_holds(h):
    _open(h)
    h.clock.advance(3600)
    h.broker.external_sell(ALPHA.conid, 80)             # the operator sold 80 of the 140 in TWS
    h.manage()
    h.clock.advance(60)
    h.sell(A, ALPHA.conid)
    h.manage()


def _emergency_exit(h):
    _open(h)
    h.manage()
    h.clock.advance(60)
    h.break_journal()                                   # the SELL takes the journal-independent path
    h.sell(A, ALPHA.conid)
    h.mend_journal()
    _passes(h, 3, 5)


def _exit_that_first_cancels_a_working_entry(h):
    h.broker.hold_manual(ALPHA.conid, 100)
    h.broker.fill_next = 40                             # the entry is accepted and 40 of 140 trade
    h.buy(A, ALPHA.conid, 140)
    h.broker.fill_next = None
    h.clock.advance(60)
    h.sell(A, ALPHA.conid)
    h.manage()


def _one_of_two_strategies_sells_beside_the_others_stop(h):
    _open(h, A, 7)
    h.clock.advance(20)
    _open(h, B, 140)                                    # its position report is on time
    h.manage()
    h.clock.advance(60)
    h.sell(B, ALPHA.conid)                              # A's stop reserves 7 of the 147: nothing to defer
    h.manage()


# -- a deferral the executor predicted, which still holds --------------------------------------

def _predicted_behind_an_order_for_everything(h):
    """An operator's resting SELL reserves all 140. The strategy's SELL is deferred by the
    executor itself: nothing is asked of the trader and the holding keeps its stop."""
    _open(h)
    h.manage()
    h.clock.advance(60)
    foreign = h.broker.foreign_sell_order(ALPHA.conid, 140)
    h.sell(A, ALPHA.conid)
    close = _waiting(h, A)
    assert close['payload']['deferred_reason'].endswith(PREDICTED)
    assert f'[{foreign} (owner order)]' in close['payload']['deferred_reason']
    return foreign


def _predicted_until_the_order_goes(h):
    foreign = _predicted_behind_an_order_for_everything(h)
    _passes(h, 12)                                      # every backoff step of the first minute begins in here
    h.broker.broker_cancels(foreign)
    _passes(h, 3)
    _passes(h, 2, 301)


def _predicted_and_asked_again_while_it_holds(h):
    foreign = _predicted_behind_an_order_for_everything(h)
    h.clock.advance(61)
    h.sell(A, ALPHA.conid)                              # a fresh SELL skips the backoff, not the order
    h.operator_close(A, ALPHA.conid, 'flatten')         # so does the operator
    h.drain()
    _passes(h, 7)
    h.broker.broker_cancels(foreign)
    _passes(h, 3)


def _predicted_across_a_restart(h):
    foreign = _predicted_behind_an_order_for_everything(h)
    _passes(h, 2)
    h.restart()                                         # the deferral, and who made it, are in the journal
    _passes(h, 8)
    h.broker.broker_cancels(foreign)
    _passes(h, 3)


def _predicted_while_the_trader_cannot_be_read(h):
    foreign = _predicted_behind_an_order_for_everything(h)
    h.clock.advance(BACKOFF[0] + 1)
    for fault in ('raise', 'incomplete', 'positions_incomplete'):
        h.broker.snapshot_fault = fault
        _passes(h, 2)
    h.broker.snapshot_fault = None
    _passes(h, 2)
    h.broker.broker_cancels(foreign)
    _passes(h, 3)


# -- a deferral the trader issued --------------------------------------------------------------

def _deferred_by_the_trader_behind_two_orders(h):
    """Two resting SELLs of 80: neither covers the 140 by itself, so the executor predicts
    nothing, cancels its stop and asks - and the trader, which adds them up, defers and names
    both."""
    _open(h)
    h.manage()
    h.clock.advance(60)
    first = h.broker.foreign_sell_order(ALPHA.conid, 80)
    second = h.broker.foreign_sell_order(ALPHA.conid, 80, order_type='STP')
    h.sell(A, ALPHA.conid)
    close = _waiting(h, A)
    assert not close['payload']['deferred_reason'].endswith(PREDICTED)
    assert f'{first} (owner order), {second} (owner order)' in close['payload']['deferred_reason']
    return first, second


def _trader_issued_one_named_order_goes_then_the_other(h):
    first, second = _deferred_by_the_trader_behind_two_orders(h)
    _passes(h, 7)
    h.broker.broker_cancels(first)                      # 80 of the 140 reserved: 60 are free
    _passes(h, 7)                                       # ... and the other order it named still works
    h.broker.broker_cancels(second)
    _passes(h, 3)
    _passes(h, 2, 301)


def _trader_issued_the_position_grows_under_the_orders(h):
    first, second = _deferred_by_the_trader_behind_two_orders(h)
    _passes(h, 7)
    h.broker.hold_manual(ALPHA.conid, 100)              # 240 held, 160 reserved: the trader would place it
    _passes(h, 14)                                      # ... but it named two orders, and they work
    for order in (first, second):
        h.broker.broker_cancels(order)
    _passes(h, 3)


def _two_orders_reserve_it_together(first_to_go):
    """The operator cuts the order the prediction named to 100 and rests another for the other
    40: neither covers the 140, together they reserve all of it."""
    def scenario(h):
        named = _predicted_behind_an_order_for_everything(h)
        _passes(h, 7)
        row = h.broker.orders[named]
        row['totalQuantity'] = row['remaining'] = 100.0
        other = h.broker.foreign_sell_order(ALPHA.conid, 40, order_type='STP')
        _passes(h, 14)
        first, last = (named, other) if first_to_go == 'named' else (other, named)
        h.broker.broker_cancels(first)
        _passes(h, 30)
        h.broker.broker_cancels(last)
        _passes(h, 3)
        _passes(h, 2, 301)
    return scenario


UNCHANGED = {
    'predicted, then two orders reserve it together, the named one goes first': _two_orders_reserve_it_together('named'),
    'sell signal': _sell_signal,
    'operator close': _operator_close,
    'time exit': _time_exit,
    'close clamped to the account': _close_clamped_to_what_the_account_still_holds,
    'emergency exit': _emergency_exit,
    'exit that first cancels a working entry': _exit_that_first_cancels_a_working_entry,
    'two strategies, one sells': _one_of_two_strategies_sells_beside_the_others_stop,
    'predicted, until the order goes': _predicted_until_the_order_goes,
    'predicted, asked again while it holds': _predicted_and_asked_again_while_it_holds,
    'predicted, across a restart': _predicted_across_a_restart,
    'predicted, while the trader cannot be read': _predicted_while_the_trader_cannot_be_read,
    'trader-issued, one named order goes, then the other': _trader_issued_one_named_order_goes_then_the_other,
    'trader-issued, the position grows': _trader_issued_the_position_grows_under_the_orders,
}
# What the scenario must have sent for the strategy that exits, as (kind, type, quantity, status).
SOLD = {
    'predicted, then two orders reserve it together, the named one goes first': (
        A, [('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]),
    'sell signal': (A, [('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]),
    'operator close': (A, [('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]),
    'time exit': (A, [('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]),
    'close clamped to the account': (A, [('stop', 'STP', 140, 'Cancelled'), ('stop', 'STP', 60, 'Cancelled'),
                                         ('close', 'MKT', 60, 'Filled')]),
    'emergency exit': (A, [('stop', 'STP', 140, 'Cancelled'), ('emergency', 'MKT', 140, 'Filled')]),
    'exit that first cancels a working entry': (A, [('stop', 'STP', 40, 'Cancelled'), ('close', 'MKT', 40, 'Filled')]),
    'two strategies, one sells': (B, [('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]),
    'predicted, until the order goes': (A, [('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]),
    'predicted, asked again while it holds': (A, [('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]),
    'predicted, across a restart': (A, [('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]),
    'predicted, while the trader cannot be read': (A, [('stop', 'STP', 140, 'Cancelled'),
                                                       ('close', 'MKT', 140, 'Filled')]),
    # The stop is cancelled for the attempt the trader defers, put back while the close waits,
    # and cancelled again for the attempt that goes out.
    'trader-issued, one named order goes, then the other': (A, [
        ('stop', 'STP', 140, 'Cancelled'), ('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]),
    'trader-issued, the position grows': (A, [
        ('stop', 'STP', 140, 'Cancelled'), ('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]),
}


def run_exit(scenario, *, as_it_was=False):
    """Drive one scenario; return everything that can be compared."""
    with contextlib.ExitStack() as stack:
        if as_it_was:
            stack.enter_context(_the_gate_as_it_was())
        h = stack.enter_context(ExecutorHarness())
        calls = _record_calls(h.broker)
        scenario(h)
        return _everything(h, calls)


def _sells(run, strategy):
    return [(row['kind'], row['orderType'], row['totalQuantity'], row['status'])
            for row in run['orders'] if row['orderRef'] == strategy and row['action'] == 'SELL']


def _deferrals(run):
    return [row for row in run['decisions'] if 'close_deferred' in row]


def test_every_exit_has_a_statement_of_what_it_sends():
    assert set(SOLD) == set(UNCHANGED)


@pytest.mark.parametrize('name', sorted(UNCHANGED))
def test_an_exit_reaches_the_broker_the_same_with_the_gate_as_built_as_with_the_gate_as_it_was(name):
    strategy, sold = SOLD[name]

    built = run_exit(UNCHANGED[name])
    before = run_exit(UNCHANGED[name], as_it_was=True)

    # The scenario is the one it claims to be: the exit went out in full, nothing harmful was asked for...
    assert _sells(built, strategy) == sold
    assert built['violations'] == [] and [row for row in built['owned'] if row[0] == strategy and row[2]] == []
    # ...and not one call, order, row or clock reading differs.
    assert built == before


@pytest.mark.parametrize('name', sorted(name for name in UNCHANGED if name.startswith(('predicted', 'trader'))))
def test_those_of_them_that_were_deferred_were_deferred_once_and_met_the_gate(name):
    """The comparison above is of something: the deferred scenarios really pass the gate (the
    old one is called, and a gate that always let the close through would change them)."""
    calls = []

    def recording(self, intent):
        calls.append(_deferral_still_holds_before_decision_67(self, intent))
        return calls[-1]

    with mock.patch.object(AutoExecutor, '_deferral_still_holds', recording):
        run = run_exit(UNCHANGED[name])
    assert True in calls and False in calls, 'the gate was never asked, or never answered both ways'
    assert len(_deferrals(run)) == 1

    with mock.patch.object(AutoExecutor, '_deferral_still_holds', lambda self, intent: False):
        let_through = run_exit(UNCHANGED[name])
    assert let_through != run


def test_the_comparison_can_tell_two_runs_apart():
    """The control of the comparison itself: one more management pass while the close waits
    is NOT equal - so "equal" above is not an accident of what is compared."""
    def one_more_pass(h):
        foreign = _predicted_behind_an_order_for_everything(h)
        _passes(h, 13)
        h.broker.broker_cancels(foreign)
        _passes(h, 3)
        _passes(h, 2, 301)

    assert run_exit(one_more_pass) != run_exit(_predicted_until_the_order_goes)


# -- the exit the decision was made for ---------------------------------------------------------

def _deferred_inside_a_reporting_gap(h):
    """A holds 7 under its stop. B's entry of 140 fills and its position report trails (0.38 s
    on 2026-12-09), so the account is still seen to hold 7 - all reserved by A's stop. B's SELL
    arrives inside that gap and the executor defers it, nothing sent."""
    _open(h, A, 7)
    stop, = h.broker.working_stops(A, ALPHA.conid)
    h.clock.advance(20)
    h.broker.report_lag = True
    _open(h, B, 140)
    h.broker.report_lag = False
    h.clock.advance(5)
    h.sell(B, ALPHA.conid)
    close = _waiting(h, B)
    assert close['payload']['deferred_reason'].endswith(PREDICTED)
    assert f"[{stop['orderId']} (owner {A})]" in close['payload']['deferred_reason']


def _the_report_arrives(h):
    _deferred_inside_a_reporting_gap(h)
    h.broker.deliver_position_reports()
    _passes(h, 8)
    _passes(h, 2, 301)


def _the_report_arrives_and_the_operator_closes(h):
    _deferred_inside_a_reporting_gap(h)
    h.broker.deliver_position_reports()
    h.operator_close(B, ALPHA.conid, 'flatten')
    h.drain()
    _passes(h, 2)


def _the_report_arrives_and_the_strategy_sells_again(h):
    _deferred_inside_a_reporting_gap(h)
    h.broker.deliver_position_reports()
    h.clock.advance(1)
    h.sell(B, ALPHA.conid)
    _passes(h, 2)


def _the_report_arrives_while_positions_cannot_be_read(h):
    _deferred_inside_a_reporting_gap(h)
    h.broker.deliver_position_reports()
    h.broker.snapshot_fault = 'positions_incomplete'
    _passes(h, 8)                                       # due, and not readable: nobody is released
    assert h.broker.placed(owner=B, action='SELL', kinds=('close',)) == [], 'released on an incomplete read'
    h.broker.snapshot_fault = None
    _passes(h, 2)


def _the_foreign_order_shrinks(h):
    foreign = _predicted_behind_an_order_for_everything(h)
    _passes(h, 7)
    row = h.broker.orders[foreign]
    row['totalQuantity'] = row['remaining'] = 100.0     # the operator cuts the order to 100
    _passes(h, 2)
    _passes(h, 2, 301)


def _the_position_grows_under_the_foreign_order(h):
    _predicted_behind_an_order_for_everything(h)
    _passes(h, 7)
    h.broker.hold_manual(ALPHA.conid, 100)              # 240 held, 140 reserved
    _passes(h, 2)
    _passes(h, 2, 301)


# name -> (the scenario, which strategy's exit it is)
RELEASED = {
    'the report arrives': (_the_report_arrives, B),
    'the report arrives and the operator closes': (_the_report_arrives_and_the_operator_closes, B),
    'the report arrives and the strategy sells again': (_the_report_arrives_and_the_strategy_sells_again, B),
    'the report arrives while positions cannot be read': (_the_report_arrives_while_positions_cannot_be_read, B),
    'the foreign order shrinks': (_the_foreign_order_shrinks, A),
    'the position grows under the foreign order': (_the_position_grows_under_the_foreign_order, A),
}


@pytest.mark.parametrize('name', sorted(RELEASED))
def test_an_exit_the_executor_deferred_itself_goes_out_once_nothing_covers_the_position(name):
    scenario, strategy = RELEASED[name]

    built = run_exit(scenario)
    before = run_exit(scenario, as_it_was=True)

    # As it was: the exit waits on the order the prediction named, to the end of the run.
    assert [sell for sell in _sells(before, strategy) if sell[0] == 'close'] == []
    assert [row for row in before['owned'] if row[0] == strategy and row[2]] == [[strategy, ALPHA.conid, 140.0]]
    # As built: the strategy's own stop is cancelled, then ONE close for all it owns is filled...
    sells = _sells(built, strategy)
    assert sells[-1] == ('close', 'MKT', 140, 'Filled') and [sell[0] for sell in sells].count('close') == 1
    assert all(sell[0] == 'stop' and sell[3] == 'Cancelled' for sell in sells[:-1])
    assert [row for row in built['owned'] if row[0] == strategy and row[2]] == []
    # ...it was deferred ONCE (the same single deferral in both runs)...
    assert len(_deferrals(built)) == len(_deferrals(before)) == 1
    # ...nothing harmful was asked for, and nobody else's order or share was touched.
    assert built['violations'] == before['violations'] == []
    others = lambda run: [(row['kind'], row['orderRef'], row['totalQuantity'], row['status'])   # noqa: E731
                          for row in run['orders'] if row['orderRef'] != strategy]
    assert others(built) == others(before)
    assert [row for row in built['owned'] if row[0] != strategy] == [row for row in before['owned'] if row[0] != strategy]


def test_the_other_strategys_stop_and_shares_are_as_they_were_when_the_exit_goes_out():
    """BUG-121's own numbers, written out: B's 140 are sold, A still holds its 7 under the
    stop that was there all along, and the account holds exactly those 7."""
    built = run_exit(_the_report_arrives)
    assert _sells(built, B)[-1] == ('close', 'MKT', 140, 'Filled')
    assert _sells(built, A) == [('stop', 'STP', 7, 'Submitted')]
    assert built['positions'] == [[ALPHA.conid, 7.0]]
    assert [row for row in built['owned'] if row[2]] == [[A, ALPHA.conid, 7.0]]


# -- earlier, never later -----------------------------------------------------------------------

def _the_named_order_is_replaced_by_another_that_covers_everything(h):
    first = _predicted_behind_an_order_for_everything(h)
    h.clock.advance(1)
    h.broker.broker_cancels(first)
    second = h.broker.foreign_sell_order(ALPHA.conid, 140)
    _passes(h, 8)
    assert h.broker.placed(owner=A, action='SELL', kinds=('close',)) == [], 'premise: still covered'
    h.broker.broker_cancels(second)
    _passes(h, 14)
    _passes(h, 2, 301)


def test_behind_a_second_order_that_covers_everything_the_exit_waits_without_a_second_deferral_and_leaves_no_later():
    built = run_exit(_the_named_order_is_replaced_by_another_that_covers_everything)
    before = run_exit(_the_named_order_is_replaced_by_another_that_covers_everything, as_it_was=True)

    # The same orders reach the broker, in the same order, with the same outcome...
    orders = lambda run: [(row['kind'], row['orderRef'], row['action'], row['totalQuantity'], row['status'])  # noqa: E731
                          for row in run['orders']]
    assert orders(built) == orders(before)
    assert _sells(built, A) == [('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]
    assert built['violations'] == before['violations'] == []
    # ...as built it is still the ONE deferral; as it was, a second one with a longer backoff...
    assert (len(_deferrals(built)), len(_deferrals(before))) == (1, 2)
    # ...which is why the exit leaves earlier as built: at the first pass after the second order
    # went (it was placed, eight passes a second apart found it covering, it was cancelled). As
    # it was, the second deferral began at the fifth of those passes and ran its 10 s.
    sent = lambda run: next(row['placed_at'] for row in run['orders'] if row['kind'] == 'close')   # noqa: E731
    second = [row['placed_at'] for row in built['orders'] if row['kind'] == 'foreign'][-1]
    assert sent(built) - second == pytest.approx(8 + 1, abs=0.1)
    assert sent(before) - second == pytest.approx(4 + BACKOFF[1], abs=0.1)


# -- two orders that reserve it together -------------------------------------------------------------
#
# The prediction compares the LARGEST SINGLE foreign order with the position: a lower bound on
# what the trader reserves whatever the OCA grouping, which the executor cannot see. Made again,
# it can stop answering while the foreign orders TOGETHER still reserve everything. The owner's
# answer releases a close whose foreign orders no longer cover the position; this book it does
# not speak of, and the close is examined in it as it always was: while the order the prediction
# named works nothing is asked, and when it goes the exit leaves (that scenario is in the table
# of exits that reach the broker the same, above). When the OTHER order goes first the two no
# longer reserve everything - "the foreign order shrank" - and the exit leaves then, where with
# the gate as it was it waited on for the order the prediction named.

@pytest.mark.parametrize('first_to_go, left_as_built, left_as_it_was', [
    ('named', 14 + 1, 14 + 1),
    ('other', 14 + 1, 14 + 30 + 1),
])
def test_while_two_orders_reserve_it_together_the_trader_is_not_asked_and_the_exit_leaves_no_later(
        first_to_go, left_as_built, left_as_it_was):
    built = run_exit(_two_orders_reserve_it_together(first_to_go))
    before = run_exit(_two_orders_reserve_it_together(first_to_go), as_it_was=True)

    for run, left in ((built, left_as_built), (before, left_as_it_was)):
        cut = [row for row in run['orders'] if row['kind'] == 'foreign'][1]['placed_at']
        # The trader is asked ONCE, and places: the holding's stop is cancelled once, for the
        # exit that goes out - not for an attempt the trader defers...
        assert [call[0] for call in run['calls']].count('approve') == 2, 'the entry, and the exit'
        assert _sells(run, A) == [('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]
        # ...it is still the ONE deferral, the executor's own...
        deferral, = _deferrals(run)
        assert PREDICTED in str(deferral)
        # ...and the exit leaves at the first pass after the two stopped reserving everything.
        sent = next(row['placed_at'] for row in run['orders'] if row['kind'] == 'close')
        assert sent - cut == pytest.approx(left, abs=0.1)
        assert run['violations'] == []


# -- let out early, and the trader counts more than the executor sees --------------------------------
#
# A close the prediction no longer holds is put to the trader while the order the prediction
# named still works. The trader can defer it on capacity that is in no order row. Its verdict
# then names every order it counted - and with the gate as it was, the close was not asked
# for at all until the order the prediction named went, and left then. So that nothing the
# trader answers makes it leave later, the close keeps the deferral it left
# (tests/test_executor_deferral_origin.py, "Released while the order the prediction named
# still works").

def _the_trader_counts(h, shares):
    """From here the trader holds ``shares`` against a SELL that are in no order row (it has
    not seen an earlier send confirmed). Returns the dict to change that with."""
    hidden, approve, broker = dict(shares=float(shares)), h.broker.approve, h.broker

    def counting(proposal_id, resume=False):
        proposal = broker.proposals[proposal_id]
        foreign = broker.working(conid=ALPHA.conid, action='SELL', kinds=('foreign',))
        held = broker.position(ALPHA.conid)
        if (proposal['action'] == 'SELL' and hidden['shares']
                and sum(broker.remainder(row) for row in foreign) + hidden['shares'] >= held > 0):
            broker.approve_calls.append((proposal_id, bool(resume)))
            intent_id = str(proposal['metadata'].get('client_intent_id') or f'proposal:{proposal_id}')
            broker.claims[intent_id] = 'RETRYABLE'
            proposal['status'] = 'FAILED'
            named = ', '.join(f"{row['orderId']} (owner {row['orderRef'] or 'operator'})" for row in foreign)
            return Reply(ok=False, not_submitted=True, error=(
                f"REJECTED: intent {intent_id}: DEFERRED: SELL {proposal['quantity']:g} not placed: all {held:g} "
                f"held are reserved by working reductions owned elsewhere [{named}] and {hidden['shares']:g} by "
                f"unconfirmed earlier sends; that owner must retire them (or cancel them explicitly) before this close"))
        return approve(proposal_id, resume)

    h.broker.approve = counting
    return hidden


def _let_out_early_to_a_trader_that_counts_more(h, shares):
    """Deferred by the executor behind an order for all 140. The account then holds 240 and a
    second foreign order rests for 40: 180 of 240 reserved as the executor sees it. At the next
    pass the close is put to the trader, which counts ``shares`` more and defers, naming both
    orders. Returns (the order the prediction named, the other, the trader's hidden count)."""
    named = _predicted_behind_an_order_for_everything(h)
    _passes(h, 7)
    hidden = _the_trader_counts(h, shares)
    h.broker.hold_manual(ALPHA.conid, 100)
    other = h.broker.foreign_sell_order(ALPHA.conid, 40, order_type='STP')
    _passes(h, 3)
    return named, other, hidden


def _the_named_order_goes_inside_the_traders_backoff(h):
    named, _other, hidden = _let_out_early_to_a_trader_that_counts_more(h, 60)
    h.broker.broker_cancels(named)                      # 3 s into the 10 s of the trader's verdict
    hidden['shares'] = 0.0                              # ... and what the trader counted is confirmed
    _passes(h, 3)
    _passes(h, 2, 301)


def _the_named_order_goes_and_the_other_the_trader_named_stays(h):
    named, _other, hidden = _let_out_early_to_a_trader_that_counts_more(h, 60)
    _passes(h, 20)                                      # due again and again: both orders it named work
    h.broker.broker_cancels(named)
    hidden['shares'] = 0.0
    _passes(h, 3)
    _passes(h, 2, 301)


def _the_named_order_goes_and_the_trader_defers_once_more(h):
    """The trader counts everything the account holds, so it defers the close again when the
    order the prediction named has gone - with the gate as it was, that is the first time it is
    asked. Two seconds later its count is confirmed."""
    named, other, hidden = _let_out_early_to_a_trader_that_counts_more(h, 240)
    h.broker.broker_cancels(named)
    h.broker.broker_cancels(other)
    _passes(h, 2)
    hidden['shares'] = 0.0
    _passes(h, 45)
    _passes(h, 2, 301)


# name -> (the scenario, deferrals as built, deferrals with the gate as it was)
LET_OUT_EARLY = {
    'the named order goes inside the backoff of the trader\'s verdict': (
        _the_named_order_goes_inside_the_traders_backoff, 2, 1),
    'the named order goes, the other order the trader named stays': (
        _the_named_order_goes_and_the_other_the_trader_named_stays, 2, 1),
    'the named order goes and the trader defers once more': (
        _the_named_order_goes_and_the_trader_defers_once_more, 3, 2),
}


@pytest.mark.parametrize('name', sorted(LET_OUT_EARLY))
def test_let_out_early_and_deferred_by_the_trader_the_exit_leaves_when_it_did_with_the_gate_as_it_was(name):
    scenario, deferred_built, deferred_before = LET_OUT_EARLY[name]

    built = run_exit(scenario)
    before = run_exit(scenario, as_it_was=True)

    sent = lambda run: next(row['placed_at'] for row in run['orders'] if row['kind'] == 'close')   # noqa: E731
    # As built the trader was asked while the order the prediction named still worked, and
    # deferred: one deferral more than with the gate as it was, and the stop cancelled for it.
    assert (len(_deferrals(built)), len(_deferrals(before))) == (deferred_built, deferred_before)
    assert PREDICTED in str(_deferrals(built)[0]) and PREDICTED not in str(_deferrals(built)[1])
    assert 'unconfirmed earlier sends' in str(_deferrals(built)[1])
    # The exit - all 140, once - leaves at the same pass in both.
    for run in (built, before):
        assert _sells(run, A)[-1] == ('close', 'MKT', 140, 'Filled')
        assert [sell[0] for sell in _sells(run, A)].count('close') == 1
        assert run['violations'] == [] and [row for row in run['owned'] if row[0] == A and row[2]] == []
    assert sent(built) == pytest.approx(sent(before), abs=0.1)
    # Nobody else's order is touched.
    others = lambda run: [(row['kind'], row['orderRef'], row['totalQuantity'], row['status'])    # noqa: E731
                          for row in run['orders'] if row['orderRef'] != A]
    assert others(built) == others(before)


# -- nothing left to sell -------------------------------------------------------------------------
#
# A deferred request can outlive what it was asked for: the holding is sold elsewhere, or its
# own stop fills, while the close waits. The owner's answer is about exits; these requests
# send none. They are examined as they always were (tests/test_executor_deferral_origin.py,
# "The prediction is about shares that can be sold"), and this is the measurement: with the
# prediction made again for them too, each of the three sequences below ended differently -
# the request stayed WAITING behind an order its deferral never named, and the strategy's next
# entry was skipped ('unresolved execution intent reserves exposure').

def _sold_flat_elsewhere_and_another_foreign_order_rests(h):
    """Deferred behind an order for everything. The operator then sells the instrument flat
    in TWS and cancels that order - and has a second, small SELL resting on the instrument."""
    _open(h)
    h.manage()
    h.clock.advance(120)
    first = h.broker.foreign_sell_order(ALPHA.conid, 140)       # covers everything: the prediction names it
    h.broker.foreign_sell_order(ALPHA.conid, 10)                # a second, small one
    h.sell(A, ALPHA.conid)
    close = _waiting(h, A)
    assert f'[{first} (owner order)]' in close['payload']['deferred_reason']
    h.broker.external_flatten(ALPHA.conid)
    h.broker.broker_cancels(first)
    _passes(h, 8)
    assert h.holding(A, ALPHA.conid) is None, 'premise: the holding was retired as closed elsewhere'
    h.clock.advance(60)
    h.buy(A, ALPHA.conid, 140)                                  # the strategy signals a new entry


def _its_own_stop_fills_and_the_other_holders_stop_is_replaced(h):
    """BUG-121's two strategies. B's exit is deferred inside the gap; the report arrives and
    B's stop is resized to its 140; then, before the retry is due, the market takes that stop.
    A's stop - the one the deferral named - is ended by the broker and A is given a new one,
    which covers every share the account still holds: A's 7."""
    _deferred_inside_a_reporting_gap(h)
    named, = h.broker.working_stops(A, ALPHA.conid)
    h.broker.deliver_position_reports()
    h.manage()                                                  # not due yet; B's stop now covers its 140
    stop, = h.broker.working_stops(B, ALPHA.conid)
    assert h.broker.remainder(stop) == 140
    h.broker.fill(stop['orderId'])                              # the disaster stop fires
    h.manage()
    assert h.holding(B, ALPHA.conid) is None, 'premise: the stop sold the holding'
    h.broker.broker_cancels(named['orderId'])
    _passes(h, 8)
    replacement, = h.broker.working_stops(A, ALPHA.conid)
    assert replacement['orderId'] != named['orderId'] and h.broker.position(ALPHA.conid) == 7
    h.clock.advance(60)
    h.buy(B, ALPHA.conid, 140)                                  # the strategy signals a new entry


def _sold_flat_elsewhere_while_still_attributed(h):
    """As the first, twenty seconds after the entry filled: for a minute after its own fill
    the executor does not believe "absent at the broker", so the holding stays attributed
    while the account is seen to hold none of the instrument."""
    _open(h)
    h.manage()
    h.clock.advance(20)
    first = h.broker.foreign_sell_order(ALPHA.conid, 140)
    second = h.broker.foreign_sell_order(ALPHA.conid, 10)
    h.sell(A, ALPHA.conid)
    _waiting(h, A)
    h.broker.external_flatten(ALPHA.conid)
    h.broker.broker_cancels(first)
    _passes(h, 8)
    assert h.holding(A, ALPHA.conid) is not None, 'premise: absence is not believed yet'
    _passes(h, 3, 20)
    assert h.holding(A, ALPHA.conid) is None, 'premise: ... and then it is'
    h.broker.broker_cancels(second)
    _passes(h, 3, 20)
    h.clock.advance(60)
    h.buy(A, ALPHA.conid, 140)


# name -> (the scenario, whose request it is, what that strategy's SELLs came to)
NOTHING_LEFT_TO_SELL = {
    'sold flat elsewhere, another foreign order rests': (
        _sold_flat_elsewhere_and_another_foreign_order_rests, A,
        [('stop', 'STP', 140, 'Cancelled'), ('stop', 'STP', 140, 'Submitted')]),
    'its own stop fills, the other holder\'s stop is replaced': (
        _its_own_stop_fills_and_the_other_holders_stop_is_replaced, B,
        [('stop', 'STP', 7, 'Cancelled'), ('stop', 'STP', 140, 'Filled'), ('stop', 'STP', 140, 'Submitted')]),
    'sold flat elsewhere while still attributed': (
        _sold_flat_elsewhere_while_still_attributed, A,
        [('stop', 'STP', 140, 'Cancelled'), ('stop', 'STP', 140, 'Submitted')]),
}


@pytest.mark.parametrize('name', sorted(NOTHING_LEFT_TO_SELL))
def test_a_request_with_nothing_left_to_sell_ends_as_it_always_did_and_the_next_entry_opens(name):
    scenario, strategy, sells = NOTHING_LEFT_TO_SELL[name]

    built = run_exit(scenario)
    before = run_exit(scenario, as_it_was=True)

    # The request was retired without ever being sent, and the entry signalled after it opened...
    request, = [intent for intent in built['intents'] if (intent['strategy'], intent['kind']) == (strategy, 'CLOSE')]
    assert request['status'] == 'RESOLVED' and request['payload']['never_submitted'] is True
    assert _sells(built, strategy) == sells, 'a close was sent, or the stops are not as stated'
    entries = [(row['totalQuantity'], row['status']) for row in built['orders']
               if row['kind'] == 'open' and row['orderRef'] == strategy]
    assert entries == [(140, 'Filled'), (140, 'Filled')], 'the entry after the request was skipped'
    assert built['violations'] == []
    # ...and not one call, order, row or clock reading differs from the gate as it was.
    assert built == before


def test_the_prediction_made_again_for_such_a_request_would_have_kept_it_waiting():
    """What the comparison above is a comparison with. The first sequence, under a gate that
    makes the prediction again whatever the request has left to sell: against a position of
    zero the small resting order "covers" it, the request goes on WAITING, and the entry is
    skipped."""
    def for_every_predicted_deferral(self, intent):
        broker, _complete = self._position_snapshot()
        return self._foreign_reservation_covering(
            intent['strategy'], int(intent['conid']), broker.get(int(intent['conid']), 0.0),
            self._records(self._execution_snapshot().get('orders'))) is not None

    with mock.patch.object(AutoExecutor, '_deferral_still_holds', for_every_predicted_deferral):
        run = run_exit(_sold_flat_elsewhere_and_another_foreign_order_rests)

    request, = [intent for intent in run['intents'] if (intent['strategy'], intent['kind']) == (A, 'CLOSE')]
    assert request['status'] == 'WAITING'
    assert [row['status'] for row in run['orders'] if row['kind'] == 'open'] == ['Filled'], 'the entry went out'


# ---------------------------------------------------------------------------
# Through the real SDK and trader.
# ---------------------------------------------------------------------------

class _Seconds:
    """``time`` for the executor module: the real clock, moved forward on request."""

    def __init__(self):
        import time
        self._time, self._ahead = time, 0.0

    def time(self):
        return self._time.time() + self._ahead

    def monotonic(self):
        return self._time.monotonic() + self._ahead

    def sleep(self, _seconds):
        pass

    def advance(self, seconds):
        self._ahead += float(seconds)


@contextlib.contextmanager
def real_stack(tmp_path, *, held, protective_pct, as_it_was):
    """Both services on one trading database, the review fake as the broker transport, and
    every request the executor makes of the trader in ``ctx.asked``."""
    with contextlib.ExitStack() as stack:
        if as_it_was:
            stack.enter_context(_the_gate_as_it_was())
        patch = stack.enter_context(pytest.MonkeyPatch.context())
        clock, seconds = Clock(), _Seconds()
        executor_environment(patch, clock, protective_pct=protective_pct)
        patch.setattr(auto_executor_module, 'time', seconds)
        ctx = native_stack(tmp_path / ('before' if as_it_was else 'built'), patch, held=held, owner=A)
        stack.callback(ctx.stop)
        ctx.clock, ctx.seconds, ctx.asked = clock, seconds, []
        for name in ('place_expressive_order', 'place_standalone_order', 'cancel_order'):
            original = getattr(ctx.rpc, name)

            def asked(*args, _name=name, _original=original, **kwargs):
                reply = _original(*args, **kwargs)
                what = (f"{kwargs['action']} {kwargs['quantity']:g}" if kwargs else f'order {args[0]}')
                ctx.asked.append(f"{_name}: {what} -> {'ok' if reply.is_success() else str(reply.error)[:60]}")
                return reply

            setattr(ctx.rpc, name, asked)
        yield ctx


def _at_the_broker(ctx):
    return [(split_order_reference(trade.order.orderRef)[0], trade.order.orderType, trade.order.action,
             float(trade.order.totalQuantity), trade.orderStatus.status) for trade in ctx.server.placed]


def _enter(ctx, strategy, quantity, *, report_trails=False):
    """The strategy's entry is placed by the real trader and filled; with ``report_trails``
    the account goes on showing the position as it was before the fill."""
    ctx.executor._process_signal(ctx.work(strategy_name=strategy, quantity=quantity, bar_ts=ctx.clock.next_bar()))
    entry = ctx.server.placed[-1]
    assert (entry.order.action, float(entry.order.totalQuantity)) == ('BUY', float(quantity)), _at_the_broker(ctx)
    ctx.fill(entry)
    if report_trails:
        ctx.server.inventory -= quantity
    return entry


def _signal_sell(ctx, strategy):
    ctx.executor._process_signal(ctx.work(strategy_name=strategy, action=Action.SELL, bar_ts=ctx.clock.next_bar()))


def _due_passes(ctx, count=2):
    ctx.seconds.advance(BACKOFF[0] + 1)
    for _ in range(count):
        ctx.executor.manage_positions()


def _close_of(ctx, strategy):
    close, = ctx.executor.intents.all(strategy=strategy, conid=ctx.contract.conId, kind='CLOSE')
    return close


def _real_reporting_gap(ctx):
    """BUG-121 against the real trader: A's 7 under its stop, B's 140 filled and not yet in
    the position read, B's SELL deferred by the executor; then the report arrives."""
    _enter(ctx, A, 7)
    ctx.executor.manage_positions()                             # A's stop: placed by the real trader
    _enter(ctx, B, 140, report_trails=True)
    _signal_sell(ctx, B)
    close = _close_of(ctx, B)
    assert close['status'] == 'WAITING' and close['payload']['deferred_reason'].endswith(PREDICTED), close
    assert _at_the_broker(ctx) == [(A, 'MKT', 'BUY', 7.0, 'Filled'), (A, 'STP', 'SELL', 7.0, 'Submitted'),
                                   (B, 'MKT', 'BUY', 140.0, 'Filled')]
    ctx.server.inventory += 140                                 # the position report arrives: 147
    _due_passes(ctx)


def _real_predicted_behind_an_operators_order(ctx):
    """100 manual shares and the strategy's 40, no stops (percentage 0). The operator's resting
    limit SELL for all 140 goes through the real trader; the strategy's SELL is then deferred
    by the executor, and goes out once the operator has cancelled the order."""
    _enter(ctx, A, 40)
    ctx.executor.manage_positions()
    resting = asyncio.run(ctx.api.place_standalone_order(
        contract=ctx.contract, action='SELL', quantity=140, order_type='LMT', limit_price=12.0))
    assert resting.is_success(), resting.error
    order_id = ctx.server.placed[-1].order.orderId
    _signal_sell(ctx, A)
    close = _close_of(ctx, A)
    assert close['status'] == 'WAITING' and close['payload']['deferred_reason'].endswith(PREDICTED), close
    _due_passes(ctx)
    assert _close_of(ctx, A)['status'] == 'WAITING', 'premise: it waits while the order covers everything'
    assert ctx.api.cancel_order(order_id).is_success()
    _due_passes(ctx)


def _real_deferred_by_the_trader(ctx):
    """The operator's order for all 140 arrives after the executor has read the book and
    before its close reaches the trader: the executor predicts nothing and the REAL trader
    defers, naming the order. The operator then buys 100 more by hand - the order no longer
    covers the position - and the close still waits for the order the trader named, until it
    is cancelled."""
    _enter(ctx, A, 40)
    ctx.executor.manage_positions()
    send, state = ctx.rpc.place_expressive_order, {}

    def after_the_operators_order(**kwargs):
        if kwargs['action'] == 'SELL' and not state:
            resting = asyncio.run(ctx.api.place_standalone_order(
                contract=ctx.contract, action='SELL', quantity=140, order_type='LMT', limit_price=12.0))
            assert resting.is_success(), resting.error
            state['order_id'] = ctx.server.placed[-1].order.orderId
        return send(**kwargs)

    ctx.rpc.place_expressive_order = after_the_operators_order
    _signal_sell(ctx, A)
    close = _close_of(ctx, A)
    assert close['status'] == 'WAITING' and not close['payload']['deferred_reason'].endswith(PREDICTED), close
    assert f"[{state['order_id']} (owner " in close['payload']['deferred_reason']
    ctx.server.inventory += 100                                 # 240 held, 140 reserved
    _due_passes(ctx)
    assert _close_of(ctx, A)['status'] == 'WAITING', 'premise: a deferral of the trader keeps its wait'
    assert ctx.api.cancel_order(state['order_id']).is_success()
    ctx.seconds.advance(BACKOFF[1] + 1)
    _due_passes(ctx)


def _real_plain_close_beside_its_own_stop(ctx):
    _enter(ctx, A, 40)
    ctx.executor.manage_positions()                             # the stop
    _signal_sell(ctx, A)
    ctx.executor.manage_positions()


# name -> (the scenario, manual shares, stop percentage, what reached the broker as built,
#          whether the old gate sends the same)
REAL = {
    'the BUG-121 state': (_real_reporting_gap, 0, '8', [
        (A, 'MKT', 'BUY', 7.0, 'Filled'), (A, 'STP', 'SELL', 7.0, 'Submitted'),
        (B, 'MKT', 'BUY', 140.0, 'Filled'), (B, 'MKT', 'SELL', 140.0, 'Submitted')], False),
    'predicted behind an operator\'s order': (_real_predicted_behind_an_operators_order, 100, '0', [
        (A, 'MKT', 'BUY', 40.0, 'Filled'), ('', 'LMT', 'SELL', 140.0, 'Cancelled'),
        (A, 'MKT', 'SELL', 40.0, 'Submitted')], True),
    'deferred by the real trader': (_real_deferred_by_the_trader, 100, '0', [
        (A, 'MKT', 'BUY', 40.0, 'Filled'), ('', 'LMT', 'SELL', 140.0, 'Cancelled'),
        (A, 'MKT', 'SELL', 40.0, 'Submitted')], True),
    'a plain close beside its own stop': (_real_plain_close_beside_its_own_stop, 100, '8', [
        (A, 'MKT', 'BUY', 40.0, 'Filled'), (A, 'STP', 'SELL', 40.0, 'Cancelled'),
        (A, 'MKT', 'SELL', 40.0, 'Submitted')], True),
}


def _real_run(tmp_path, name, *, as_it_was):
    scenario, held, pct, _sent, _same = REAL[name]
    with real_stack(tmp_path, held=held, protective_pct=pct, as_it_was=as_it_was) as ctx:
        scenario(ctx)
        return _at_the_broker(ctx), list(ctx.asked)


@pytest.mark.parametrize('name', sorted(REAL))
def test_what_the_real_trader_is_asked_and_what_it_places(tmp_path, name):
    _scenario, _held, _pct, sent, same = REAL[name]

    placed, asked = _real_run(tmp_path, name, as_it_was=False)
    placed_before, asked_before = _real_run(tmp_path, name, as_it_was=True)

    assert placed == sent
    if same:
        assert (placed_before, asked_before) == (placed, asked)
    else:
        # BUG-121: the real trader was never asked for the exit, and B's 140 got a stop instead.
        assert placed_before == sent[:-1] + [(B, 'STP', 'SELL', 140.0, 'Submitted')]
        assert [line for line in asked_before if line.startswith('place_expressive_order: SELL')] == []
        assert asked[-1] == 'place_expressive_order: SELL 140 -> ok'


# -- the sequences of the review of 2026-12-14 ---------------------------------------------------
#
# Only orders placed through MMR, and positions moved the way an account's positions move. In
# the first two an operator's resting order and another strategy's ordinary stop reserve every
# share between them and neither covers the position alone; in the third the same is true of
# two strategies' stops inside BUG-121's reporting gap; in the fourth the operator has reduced
# its order outside MMR, which the real trader does not yet count.

def _operators_order(ctx, quantity):
    resting = asyncio.run(ctx.api.place_standalone_order(
        contract=ctx.contract, action='SELL', quantity=quantity, order_type='LMT', limit_price=12.0))
    assert resting.is_success(), resting.error
    return ctx.server.placed[-1]


def _enter_and_protect(ctx, strategy, quantity):
    """The entry fills and its stop is placed right after, as the strategy's own signal
    processing does when the fill is seen in time."""
    _enter(ctx, strategy, quantity)
    ctx.executor._snapshot_cache = None
    ctx.executor._reconcile_intents(strategy, ctx.contract.conId)
    ctx.executor._ensure_protective(strategy, ctx.contract.conId)


def _passes_after(ctx, seconds, count=3):
    ctx.seconds.advance(seconds)
    for _ in range(count):
        ctx.executor.manage_positions()


def _real_another_strategys_stop_beside_the_operators_order(ctx):
    """100 manual shares and A's 40. The operator's resting SELL for all 140 is there before A
    has a stop (the trader defers that stop behind it) and A's SELL is deferred by the executor.
    C then enters 40 and gets its stop: 140 + 40 reserve all 180. The operator cancels its order."""
    _enter(ctx, A, 40)
    resting = _operators_order(ctx, 140)
    ctx.executor.manage_positions()
    _signal_sell(ctx, A)
    assert _close_of(ctx, A)['payload']['deferred_reason'].endswith(PREDICTED)
    _enter_and_protect(ctx, C, 40)
    ctx.executor.manage_positions()
    _due_passes(ctx)
    ctx.steps['before the cancel'] = _at_the_broker(ctx)
    assert ctx.api.cancel_order(resting.order.orderId).is_success()
    _passes_after(ctx, 1)
    ctx.steps['at the first passes after the cancel'] = _at_the_broker(ctx)
    _passes_after(ctx, BACKOFF[2] + 1)
    _passes_after(ctx, 301)


def _real_the_holdings_own_stop_in_that_book(ctx):
    """140 manual shares, A's 40 under its stop, the operator's resting SELL for 100, C's 40
    under its stop. The operator sells 120 by hand: 100 held, all covered by its order - A's
    SELL is deferred by the executor, A's stop untouched. It buys 40 back: 140 held, the order
    (100) and C's stop (40) reserve all of it."""
    _enter(ctx, A, 40)
    ctx.executor.manage_positions()
    _operators_order(ctx, 100)
    _enter_and_protect(ctx, C, 40)
    ctx.executor.manage_positions()
    age_opening_fills(ctx.executor)
    ctx.server.inventory -= 120
    _signal_sell(ctx, A)
    assert _close_of(ctx, A)['payload']['deferred_reason'].endswith(PREDICTED)
    ctx.server.inventory += 40
    _due_passes(ctx)
    _passes_after(ctx, BACKOFF[1] + 1)
    _passes_after(ctx, 301)


def _real_a_third_holder_inside_the_reporting_gap(ctx):
    """BUG-121's state: A's 7 under its stop, B's 140 filled and unreported, B's SELL deferred
    by the executor. C enters 50 and gets its stop: the account is seen to hold 57, and the two
    stops reserve all of it. B's retry comes due while its report still trails; then the report
    arrives; much later A's stop - the order the prediction named - is ended."""
    _enter(ctx, A, 7)
    ctx.executor.manage_positions()
    named = ctx.server.placed[-1]
    _enter(ctx, B, 140, report_trails=True)
    _signal_sell(ctx, B)
    assert _close_of(ctx, B)['payload']['deferred_reason'].endswith(PREDICTED)
    _enter_and_protect(ctx, C, 50)
    _due_passes(ctx)
    ctx.steps['due inside the gap'] = _at_the_broker(ctx)
    ctx.server.inventory += 140
    _passes_after(ctx, BACKOFF[1] + 1)
    ctx.steps['after the report arrived'] = _at_the_broker(ctx)
    _passes_after(ctx, 301)
    assert ctx.api.cancel_order(named.order.orderId).is_success()
    _passes_after(ctx, 301)
    _passes_after(ctx, 301)


def _real_the_operators_order_is_reduced_outside_mmr(ctx):
    """The first book, and the operator reduces its order from 140 to 100 in TWS: what the
    executor sees reserves 140 of the 180 held, while the real trader still holds the order's
    journaled size against the exit. Then the operator cancels the order."""
    _enter(ctx, A, 40)
    resting = _operators_order(ctx, 140)
    ctx.executor.manage_positions()
    _signal_sell(ctx, A)
    assert _close_of(ctx, A)['payload']['deferred_reason'].endswith(PREDICTED)
    _enter_and_protect(ctx, C, 40)
    resting.order.totalQuantity = 100
    resting.orderStatus.remaining = 100
    ctx.server.order_tracker.on_trade(resting)
    ctx.server.order_tracker.flush(2)
    _due_passes(ctx)
    ctx.steps['before the cancel'] = _at_the_broker(ctx)
    assert ctx.api.cancel_order(resting.order.orderId).is_success()
    _passes_after(ctx, 1, count=1)                      # one pass, nine seconds inside the trader's backoff
    ctx.steps['at the first pass after the cancel'] = _at_the_broker(ctx)
    _passes_after(ctx, BACKOFF[1] + 1)
    _passes_after(ctx, 301)


def _reviewed_run(tmp_path, scenario, held, *, as_it_was):
    with real_stack(tmp_path, held=held, protective_pct='8', as_it_was=as_it_was) as ctx:
        ctx.steps = {}
        scenario(ctx)
        return _at_the_broker(ctx), list(ctx.asked), ctx.steps


def _asked_for_the_exit(asked):
    return [line[:len('place_expressive_order: SELL 40 -> DEFERRED')] for line in asked
            if line.startswith('place_expressive_order: SELL')]


def test_behind_an_operators_order_and_another_strategys_stop_the_real_trader_is_asked_when_the_order_goes(tmp_path):
    scenario = _real_another_strategys_stop_beside_the_operators_order
    placed, asked, steps = _reviewed_run(tmp_path, scenario, 100, as_it_was=False)
    placed_before, asked_before, steps_before = _reviewed_run(tmp_path, scenario, 100, as_it_was=True)

    exit_of_a = (A, 'MKT', 'SELL', 40.0, 'Submitted')
    assert placed == [(A, 'MKT', 'BUY', 40.0, 'Filled'), ('', 'LMT', 'SELL', 140.0, 'Cancelled'),
                      (C, 'MKT', 'BUY', 40.0, 'Filled'), (C, 'STP', 'SELL', 40.0, 'Submitted'), exit_of_a]
    assert exit_of_a not in steps['before the cancel']
    assert exit_of_a in steps['at the first passes after the cancel']
    assert _asked_for_the_exit(asked) == ['place_expressive_order: SELL 40 -> ok'], 'asked once, and placed'
    assert (placed, asked, steps) == (placed_before, asked_before, steps_before)


def test_in_that_book_the_holdings_own_stop_stays_working_and_nothing_is_asked(tmp_path):
    scenario = _real_the_holdings_own_stop_in_that_book
    placed, asked, _steps = _reviewed_run(tmp_path, scenario, 140, as_it_was=False)
    placed_before, asked_before, _steps = _reviewed_run(tmp_path, scenario, 140, as_it_was=True)

    assert placed == [(A, 'MKT', 'BUY', 40.0, 'Filled'), (A, 'STP', 'SELL', 40.0, 'Submitted'),
                      ('', 'LMT', 'SELL', 100.0, 'Submitted'),
                      (C, 'MKT', 'BUY', 40.0, 'Filled'), (C, 'STP', 'SELL', 40.0, 'Submitted')]
    assert [line for line in asked if line.startswith(('cancel_order', 'place_expressive_order: SELL'))] == []
    assert (placed, asked) == (placed_before, asked_before)


def test_with_a_third_holder_in_the_gap_the_exit_goes_out_when_the_report_arrives_and_is_not_asked_before(tmp_path):
    scenario = _real_a_third_holder_inside_the_reporting_gap
    placed, asked, steps = _reviewed_run(tmp_path, scenario, 0, as_it_was=False)
    placed_before, asked_before, steps_before = _reviewed_run(tmp_path, scenario, 0, as_it_was=True)

    exit_of_b = (B, 'MKT', 'SELL', 140.0, 'Submitted')
    # Inside the gap the two stops reserve all 57 the account is seen to hold: nothing is asked.
    assert steps['due inside the gap'] == steps_before['due inside the gap']
    # The report arrives: 57 of 197 reserved. As built the exit goes out; as it was, B got a stop.
    assert exit_of_b in steps['after the report arrived']
    assert exit_of_b not in steps_before['after the report arrived']
    assert (B, 'STP', 'SELL', 140.0, 'Submitted') in steps_before['after the report arrived']
    # The trader was asked for the exit once, and placed it - in both; as it was, only once the
    # order the prediction named had ended.
    assert _asked_for_the_exit(asked) == _asked_for_the_exit(asked_before) == ['place_expressive_order: SELL 140 -> ok']
    assert exit_of_b in placed and exit_of_b in placed_before


def test_let_out_to_a_real_trader_that_still_counts_the_orders_old_size_the_exit_leaves_when_the_order_goes(tmp_path):
    scenario = _real_the_operators_order_is_reduced_outside_mmr
    placed, asked, steps = _reviewed_run(tmp_path, scenario, 100, as_it_was=False)
    placed_before, asked_before, steps_before = _reviewed_run(tmp_path, scenario, 100, as_it_was=True)

    exit_of_a = (A, 'MKT', 'SELL', 40.0, 'Submitted')
    # As built the real trader is asked while the operator's order works, and defers ...
    assert _asked_for_the_exit(asked) == ['place_expressive_order: SELL 40 -> DEFERRED',
                                          'place_expressive_order: SELL 40 -> ok']
    assert _asked_for_the_exit(asked_before) == ['place_expressive_order: SELL 40 -> ok']
    # ... and the same orders reach the broker, the exit at the first pass after the cancel.
    assert placed == placed_before == [
        (A, 'MKT', 'BUY', 40.0, 'Filled'), ('', 'LMT', 'SELL', 100.0, 'Cancelled'),
        (C, 'MKT', 'BUY', 40.0, 'Filled'), (C, 'STP', 'SELL', 40.0, 'Submitted'), exit_of_a]
    for run in (steps, steps_before):
        assert exit_of_a not in run['before the cancel']
        assert run['at the first pass after the cancel'][-1] == exit_of_a
