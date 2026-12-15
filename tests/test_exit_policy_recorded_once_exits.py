"""What exits a holding once its exit policy is recorded with it (D76, owner decision 58).

A holding adopted with ``mmr strategies adopt``, or attributed before exit
policies were recorded, has no bar interval and no session of its own: the
runtime takes both from the strategy LOADED under its name, and with none
loaded its time exits are deferred. After a restart in which that strategy
does not load - its entry refused (decision 22), removed, or failing inside
the loader - the holding therefore had no time exit at all.

The unit writes the interval and session the runtime used into the holding's
own record, once, while its strategy is loaded, and a later START of the
service reads them where it would otherwise defer: with no strategy loaded
under the holding's name. (A strategy that does load again is what the time
exits are evaluated on, as before, whatever was recorded: the last section of
this file, compared by WHEN the SELL goes out.)
This file is the differential of exits for it. It RUNS ON
BOTH TREES: ``WITH_THE_UNIT`` says which one it is running on, and what
reaches the broker - orders, quantities, stops placed and cancelled - is
compared with a table for each. Six exits:

* the time exit (``max_hold_bars``) - a strategy's close by its own rule;
* the same time exit beside a working broker stop;
* a plain close by the operator;
* the close of what a sale outside MMR left (a partial close);
* the strategy's own SELL;
* the reduction of a SELL for more than is held (9 against 5);

of three holdings - adopted while its strategy is loaded; adopted under a name
nothing is loaded for; opened by the executor (policy recorded with it, the
reference) - in five states of what happens next: its entry removed in the
SAME process, and a RESTART of the service with the entry sound, refused,
removed, or failing inside the loader.

The two tables differ in exactly these rows, and in no other
(``test_no_other_row_differs``): the two time exits of the holding that was
adopted while its strategy was loaded, after a restart in which that strategy
does not load. Before: no order, the holding kept (and, beside the stop, the
stop still working). After: the SELL, on the interval and session of the
strategy that WAS loaded with the holding. The sentence that accepts it is
decision 22's "retired (no more signals; time exits and stop remain)", which
decision 58's "then strict" must not cost (the question D.N15, settled for
"record the interval and session once, while the strategy is loaded").

Every other row is the same on both trees: every pass of the process that
recorded the policy (the retired deployment carries the rule there, as
before), every operator close, every SELL of the strategy's own, the holding
whose strategy was never loaded with it (deferred, as before: nothing is taken
from an entry that did not load), and the holding the executor opened.

The harness is that of tests/test_runtime_conid_exits.py: the real
``StrategyRuntime`` and the real ``AutoExecutor`` on one database; a restart
is a new runtime and a new executor on it.
"""
import datetime as dt

import pytest

from test_intent_support import inline_worker
from test_runtime_authority_machine import _armed_and_running, _environment  # noqa: F401  (an autouse fixture)
from test_runtime_conid_exits import (  # noqa: F401  (running, _no_history_left_over: fixtures)
    NUMERIC, _adopted, _bars, _no_history_left_over, _opened_by_the_executor, _orders, _the_service_restarts,
    _tick_of_the_service, running)
from test_runtime_holding_feeds_exits import _signal
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor
from trader.trading.strategy import StrategyState

#: The tree this file is running on: with the unit, or before it.
WITH_THE_UNIT = hasattr(AutoExecutor, 'record_exit_policy')

ADOPTED_BESIDE_ITS_STRATEGY = 'adopted while its strategy is loaded'
ADOPTED_UNDER_NO_STRATEGY = 'adopted under a name nothing is loaded for'
OPENED_BY_THE_EXECUTOR = 'opened by the executor, its policy recorded with it'
HOLDINGS = [ADOPTED_BESIDE_ITS_STRATEGY, ADOPTED_UNDER_NO_STRATEGY, OPENED_BY_THE_EXECUTOR]

SAME_PROCESS_REMOVED = 'the same process, its entry removed'
RESTART_SOUND = 'a restart, its entry sound'
RESTART_REFUSED = 'a restart, its entry refused'
RESTART_REMOVED = 'a restart, its entry removed'
RESTART_FAILS_INSIDE = 'a restart, its entry failing inside the loader'
THEN = [SAME_PROCESS_REMOVED, RESTART_SOUND, RESTART_REFUSED, RESTART_REMOVED, RESTART_FAILS_INSIDE]
NOT_LOADED_AFTER_A_RESTART = (RESTART_REFUSED, RESTART_REMOVED, RESTART_FAILS_INSIDE)

TIME_EXIT = 'the time exit'
TIME_EXIT_BESIDE_A_STOP = 'the time exit beside a working broker stop'
OPERATOR_CLOSE = 'a plain close by the operator'
WHAT_A_SALE_OUTSIDE_LEFT = 'the close of what a sale outside left'
OWN_SELL = "the strategy's own SELL"
SELL_FOR_MORE_THAN_IS_HELD = 'the reduction of a SELL for more than is held'
EXITS = [TIME_EXIT, TIME_EXIT_BESIDE_A_STOP, OPERATOR_CLOSE, WHAT_A_SALE_OUTSIDE_LEFT, OWN_SELL,
         SELL_FOR_MORE_THAN_IS_HELD]
TIME_EXITS = (TIME_EXIT, TIME_EXIT_BESIDE_A_STOP)

HOLD_BARS = 3


def _beta(stack, **changes):
    return stack.entry('beta', conids=[NUMERIC], **changes)


def _the_holding(stack, holding, rule):
    """'beta' comes to hold 5 of the listing (RIO at the broker)."""
    if holding != ADOPTED_UNDER_NO_STRATEGY:
        stack.entries['beta'] = _beta(stack)
        stack.apply()
        assert stack.runtime.enable_strategy('beta') == StrategyState.RUNNING
    if holding == OPENED_BY_THE_EXECUTOR:
        _opened_by_the_executor(stack, name='beta', conid=NUMERIC, quantity=5, **rule)
    else:
        _adopted(stack, name='beta', conid=NUMERIC, quantity=5, **rule)
    # Two seconds of the running service: the runtime's pass over the holding,
    # and the executor's management pass after it.
    _tick_of_the_service(stack)
    _tick_of_the_service(stack)


def _what_happens_next(stack, then):
    if then == SAME_PROCESS_REMOVED:
        stack.entries.pop('beta', None)
        stack.apply()
        _tick_of_the_service(stack)
        return
    if then == RESTART_SOUND:
        stack.entries['beta'] = _beta(stack)
    elif then == RESTART_REFUSED:
        stack.entries['beta'] = _beta(stack, class_name='')
    elif then == RESTART_FAILS_INSIDE:
        stack.entries['beta'] = _beta(stack, bar_size='1 week')
    else:
        stack.entries.pop('beta', None)
    stack.write()                                        # the operator's edit while the service is down
    _the_service_restarts(stack)


def _the_exit(stack, trader, the_exit):
    loaded = stack.runtime.get_strategy('beta')
    if the_exit in TIME_EXITS:
        _bars(stack, trader, 6, NUMERIC)
    elif the_exit == OPERATOR_CLOSE:
        inline_worker(stack.executor).operator_close('beta', NUMERIC, 'flatten')
        stack.run_executor()
    elif the_exit == WHAT_A_SALE_OUTSIDE_LEFT:
        stack.sdk.broker[NUMERIC] = 2.0
        inline_worker(stack.executor).operator_close('beta', NUMERIC, 'flatten what is left')
        stack.run_executor()
    elif loaded is not None:                             # no code is loaded under its name: no signal comes
        _signal(stack, Action.SELL, 5 if the_exit == OWN_SELL else 9, name='beta', conid=NUMERIC)


def _run(running, monkeypatch, holding, then, the_exit):
    """One stack, one holding, one thing that happens next, one exit; what reached the broker."""
    if the_exit == TIME_EXIT_BESIDE_A_STOP:
        monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
    stack, trader = running(numeric_ticker=True)
    _armed_and_running(stack)
    _the_holding(stack, holding, dict(max_hold_bars=HOLD_BARS) if the_exit in TIME_EXITS else {})
    _what_happens_next(stack, then)
    _the_exit(stack, trader, the_exit)
    sdk = stack.sdk
    return dict(orders=[order[:3] for order in _orders(stack)], held=sdk.broker.get(NUMERIC),
                stops_placed=[(call['action'], call['quantity']) for call in sdk.protective_calls],
                stops_cancelled=len(sdk.cancel_calls), stops_working=len(sdk.active_stops),
                flat=stack.flat('beta', NUMERIC))


# Every exit of the holding the unit writes a record for; the two time exits of
# the other two, which it writes nothing for. (All ninety rows were run on both
# trees when the unit was built: the forty left out here - an operator's close
# and a SELL of the strategy's own, of a holding nothing is recorded for - are
# the same on both, as ``_expected`` states them.)
CASES = [(holding, then, the_exit) for holding in HOLDINGS for then in THEN for the_exit in EXITS
         if holding == ADOPTED_BESIDE_ITS_STRATEGY or the_exit in TIME_EXITS]

#: The rows in which the two trees differ, each with the sentence that accepts it.
ACCEPTED = {
    (ADOPTED_BESIDE_ITS_STRATEGY, then, the_exit):
        'retired (no more signals; time exits and stop remain) - decision 22, which "then strict" '
        '(decision 58) must not cost; D.N15 settled for the record made once, while the strategy is loaded'
    for then in NOT_LOADED_AFTER_A_RESTART for the_exit in TIME_EXITS}


def _expected(holding, then, the_exit, with_the_unit):
    """What reaches the broker: on the tree with the unit, or before it."""
    stop = [('SELL', 5.0)] if the_exit == TIME_EXIT_BESIDE_A_STOP else []
    sold = dict(orders=[('SELL', 'RIO', 5.0)], held=0.0, stops_placed=stop, stops_cancelled=len(stop),
                stops_working=0, flat=True)
    kept = dict(orders=[], held=5.0, stops_placed=stop, stops_cancelled=0, stops_working=len(stop), flat=False)
    if the_exit == OPERATOR_CLOSE:
        return sold
    if the_exit == WHAT_A_SALE_OUTSIDE_LEFT:
        # The 2 the broker still holds are sold; the 3 sold outside are still
        # attributed until the next management pass retires them.
        return dict(sold, orders=[('SELL', 'RIO', 2.0)], flat=False)
    if the_exit in (OWN_SELL, SELL_FOR_MORE_THAN_IS_HELD):
        # Its code is loaded and was enabled: only after a restart on a sound
        # entry, for a holding whose strategy had been enabled before it.
        its_code_runs = then == RESTART_SOUND and holding != ADOPTED_UNDER_NO_STRATEGY
        return sold if its_code_runs else kept
    # The two time exits.
    if holding == OPENED_BY_THE_EXECUTOR:
        return sold                                      # its policy was recorded with it, always
    if holding == ADOPTED_UNDER_NO_STRATEGY:
        # Nothing was ever recorded: evaluated only once a strategy of that
        # name is loaded - the restart on a sound entry - and deferred otherwise.
        return sold if then == RESTART_SOUND else kept
    if then in NOT_LOADED_AFTER_A_RESTART:
        return sold if with_the_unit else kept           # the rows of ACCEPTED
    return sold                                          # loaded again, or carried by the retired deployment


@pytest.mark.parametrize('holding,then,the_exit', CASES)
def test_what_reaches_the_broker(running, monkeypatch, holding, then, the_exit):
    seen = _run(running, monkeypatch, holding, then, the_exit)
    seen['orders'] = [tuple(order) for order in seen['orders']]
    assert seen == _expected(holding, then, the_exit, WITH_THE_UNIT), seen


def test_no_other_row_differs():
    every_row = [(holding, then, the_exit) for holding in HOLDINGS for then in THEN for the_exit in EXITS]
    differing = {case for case in every_row if _expected(*case, True) != _expected(*case, False)}
    assert differing == set(ACCEPTED)
    assert len(differing) == 6 and differing <= set(CASES), 'each of them is run'


def test_every_accepted_row_is_a_time_exit_that_did_not_go_out_and_now_does():
    """No row in which an exit that went out is refused, delayed, resized or
    lost, and no stop that stayed working is cancelled without its exit."""
    for case in ACCEPTED:
        before, after = _expected(*case, False), _expected(*case, True)
        assert before['orders'] == [] and before['held'] == 5.0
        assert after['orders'] == [('SELL', 'RIO', 5.0)] and after['held'] == 0.0 and after['flat']
        assert after['stops_placed'] == before['stops_placed'], 'no stop is placed that was not'
        assert after['stops_cancelled'] == len(after['stops_placed']), 'cancelled only by the exit that replaces it'


# -- a restart in which its strategy loads AGAIN, on other bars or another session -----------
#
# The record is read only where the base tree defers: with NO strategy loaded
# under the holding's name. A strategy that does load is what the holding's
# time exits are evaluated on, exactly as before the unit - whatever an earlier
# process recorded with the holding. These rows are compared by WHEN the SELL
# goes out (one-minute bars fed until it does), and that is the same on both
# trees. Reading the record beside a loaded strategy sent the first row's SELL
# twelve minutes LATER than the base tree and the second's twelve minutes
# earlier.

SYDNEY = {'THRESHOLD': 5, 'SESSION_TZ': 'Australia/Sydney'}
#: name -> (the entry beside which the holding is adopted, the entry the service restarts on, the holding's
#: rule, the one-minute bar at which the SELL goes out - measured on the base tree, and the same on this one)
LOADED_AGAIN_OTHERWISE = {
    'recorded on five-minute bars, restarted on one-minute bars':
        (dict(bar_size='5 mins'), dict(bar_size='1 min'), dict(max_hold_bars=HOLD_BARS), 4),
    'recorded on one-minute bars, restarted on five-minute bars':
        (dict(bar_size='1 min'), dict(bar_size='5 mins'), dict(max_hold_bars=HOLD_BARS), 16),
    # The harness starts at 00:39 UTC: 20:39 on the New York clock (the session
    # of an entry that states none), 10:39 in Sydney.
    'recorded on the New York clock, restarted on the Sydney clock':
        (dict(), dict(params=SYDNEY), dict(close_by_time=dt.time(10, 44)), 6),
    'recorded on the Sydney clock, restarted on the New York clock':
        (dict(params=SYDNEY), dict(), dict(close_by_time=dt.time(10, 44)), 2),
}
STAYS_LOADED = 'and it stays loaded'
# The deployment that process retired carries the rule, on what IT declared - as
# before the unit: the record is not read in a process that had a strategy
# loaded under the holding's name.
THEN_REMOVED_IN_THAT_PROCESS = 'and its entry is then removed in that process'
MOST_BARS = 24


def _bars_until_sold(stack, trader):
    for bar in range(1, MOST_BARS + 1):
        _bars(stack, trader, 1, NUMERIC)
        if _orders(stack):
            return bar
    return None


@pytest.mark.parametrize('and_then', [STAYS_LOADED, THEN_REMOVED_IN_THAT_PROCESS])
@pytest.mark.parametrize('case', sorted(LOADED_AGAIN_OTHERWISE))
def test_when_the_time_exit_goes_out_after_a_restart_on_other_bars_or_another_session(running, case, and_then):
    beside, restarted_on, rule, sold_at_bar = LOADED_AGAIN_OTHERWISE[case]
    stack, trader = running(numeric_ticker=True)
    _armed_and_running(stack)
    stack.entries['beta'] = _beta(stack, **beside)
    stack.apply()
    assert stack.runtime.enable_strategy('beta') == StrategyState.RUNNING
    _adopted(stack, name='beta', conid=NUMERIC, quantity=5, **rule)
    _tick_of_the_service(stack)
    _tick_of_the_service(stack)

    stack.entries['beta'] = _beta(stack, **restarted_on)
    stack.write()                                        # the operator's edit while the service is down
    _the_service_restarts(stack)
    assert stack.runtime.get_strategy('beta') is not None, 'its entry is sound: it loads'
    if and_then == THEN_REMOVED_IN_THAT_PROCESS:
        stack.entries.pop('beta')
        stack.apply()
        _tick_of_the_service(stack)

    sold_at = _bars_until_sold(stack, trader)

    assert sold_at == sold_at_bar, 'the SELL went out at bar {}, on the base tree at bar {}'.format(
        sold_at, sold_at_bar)
    assert [order[:3] for order in _orders(stack)] == [('SELL', 'RIO', 5.0)]
