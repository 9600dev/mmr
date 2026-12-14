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
  * LATER, in one sequence, and by the trader's rule: the prediction compares the largest
    single foreign order with the position. When that order is cut down and a second foreign
    order makes up the rest, the prediction no longer answers and the close is put to the
    trader - which adds the two up and defers it (the holding's own stop is cancelled for the
    attempt and put back in the same pass). From then on it is a deferral the trader issued,
    waiting for BOTH orders: if the order the prediction named is the first to go, the exit
    that used to leave then - beside the other order - now waits for that one as well. A
    close first asked for in such a book has always waited so ("trader-issued deferrals keep
    the wait"); what is new is that a close deferred earlier now gets there.
  * UNCHANGED too: a deferred request that has NOTHING LEFT TO SELL - its holding sold
    elsewhere, or by its own stop, while it waited. The owner's answer is about exits and
    these send none, so they are examined as they always were; with the prediction made
    again for them as well, each of three sequences left the request waiting behind an order
    it never named and the strategy's next entry skipped.

THROUGH THE REAL SDK AND TRADER (``stale_state_support.native_stack``: MMR's propose, approve,
protect and cancel, the RPC handlers, the Trader's coordinator, journals and risk gate over a
fake broker transport): the BUG-121 state itself, where the real trader places the exit the
old gate never asked it for; a predicted deferral behind an operator's order, released by its
cancel; a deferral the real trader issued; and a plain close beside the holding's own stop.
"""
import asyncio
import contextlib
import re
from unittest import mock

import pytest

from executor_model_broker import ALPHA, ExecutorHarness
from stale_state_support import Clock, executor_environment, native_stack
from test_executor_unpriceable_stop_exits import _everything, _record_calls
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy.auto_executor import AutoExecutor
from trader.trading.order_reference import split_order_reference

A, B = 'orb_alpha', 'vwap_bravo'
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


UNCHANGED = {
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


# -- released, and the trader defers --------------------------------------------------------------
#
# The prediction compares the LARGEST SINGLE foreign order with the position: a lower bound on
# what the trader reserves whatever the OCA grouping, which the executor cannot see. Made again,
# it can stop answering while the foreign orders TOGETHER still reserve everything - here the
# operator cuts the order the prediction named to 100 and rests another for the other 40. The
# close then "proceeds on its ordinary path and the trader decides": the holding's own stop is
# cancelled, the trader adds the two orders up and defers, and the stop is put back in the same
# pass. From there it is a deferral the TRADER issued and keeps the trader's wait - for every
# order the trader named - which is what a close first asked for in this book has always done
# (the two "trader-issued" exits above).
#
# It is also the one sequence found in which the exit leaves LATER than it did. As it was, the
# close did not meet the trader while the order the prediction named was working, and left when
# that order went - beside the other one, which by then reserved 40 of the 140. As built it was
# put to the trader while the two orders reserved everything, and waits for both. The owner's
# sentence for that wait: "trader-issued deferrals keep the wait".

def _released_to_a_trader_that_defers(first_to_go):
    def scenario(h):
        named = _predicted_behind_an_order_for_everything(h)
        _passes(h, 7)
        row = h.broker.orders[named]
        row['totalQuantity'] = row['remaining'] = 100.0     # the operator cuts the order to 100...
        other = h.broker.foreign_sell_order(ALPHA.conid, 40, order_type='STP')     # ...and rests another for the 40
        _passes(h, 14)
        first, last = (named, other) if first_to_go == 'the order the prediction named' else (other, named)
        h.broker.broker_cancels(first)
        _passes(h, 30)
        h.broker.broker_cancels(last)
        _passes(h, 3)
        _passes(h, 2, 301)
    return scenario


@pytest.mark.parametrize('first_to_go, left_as_it_was, left_as_built', [
    ('the order the prediction named', 14 + 1, 14 + 30 + 1),    # later as built: it waits for the other order too
    ('the other order', 14 + 30 + 1, 14 + 30 + 1),              # the same: both wait for the order the prediction named
])
def test_released_to_a_trader_that_defers_the_exit_keeps_the_traders_wait_for_every_order_it_named(
        first_to_go, left_as_it_was, left_as_built):
    scenario = _released_to_a_trader_that_defers(first_to_go)

    built = run_exit(scenario)
    before = run_exit(scenario, as_it_was=True)

    foreign = [row for row in built['orders'] if row['kind'] == 'foreign']
    cut = foreign[1]['placed_at']                               # when the second foreign order was placed
    left = lambda run: next(row['placed_at'] for row in run['orders'] if row['kind'] == 'close') - cut   # noqa: E731

    # As it was: the one deferral, the executor's own. The trader is asked once, when the order
    # the prediction named has gone, and places the exit - also beside the other order.
    assert len(_deferrals(before)) == 1 and PREDICTED in str(_deferrals(before)[0])
    assert _sells(before, A) == [('stop', 'STP', 140, 'Cancelled'), ('close', 'MKT', 140, 'Filled')]
    assert left(before) == pytest.approx(left_as_it_was, abs=0.1)

    # As built: at the first pass after the cut the prediction no longer answers (100 < 140) and
    # the trader is asked. It defers, naming both orders...
    own, traders = _deferrals(built)
    assert PREDICTED in str(own) and PREDICTED not in str(traders)
    assert f"[{foreign[0]['orderId']} (owner order), {foreign[1]['orderId']} (owner order)]" in str(traders)
    # ...the stop cancelled for that attempt is back within the pass that asked...
    stops = [row for row in built['orders'] if row['kind'] == 'stop']
    assert [(row['totalQuantity'], row['status']) for row in stops] == [(140, 'Cancelled'), (140, 'Cancelled')]
    assert stops[1]['placed_at'] - cut == pytest.approx(1, abs=0.1)
    # ...and the exit leaves once BOTH orders the trader named have gone.
    assert _sells(built, A) == [('stop', 'STP', 140, 'Cancelled'), ('stop', 'STP', 140, 'Cancelled'),
                                ('close', 'MKT', 140, 'Filled')]
    assert left(built) == pytest.approx(left_as_built, abs=0.1)

    # Either way the whole holding is sold once, nothing harmful was asked for, and nobody
    # else's order or share is touched.
    for run in (built, before):
        assert run['violations'] == [] and [row for row in run['owned'] if row[2]] == []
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
