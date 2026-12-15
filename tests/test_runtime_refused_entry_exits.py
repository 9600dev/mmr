"""What an exit does when strategy_runtime.yaml holds something the runtime refuses (decision 22).

The owner's answer: "well-formed entries applied, refused ones named; the
refused entry's deployment retired (no more signals; time exits and stop
remain); a file with no strategies list refused like an unparseable one; never
stop the service". The change is in the loader and in the reconcile pass - the
pass that keeps every feed alive - and it retires a deployment that used to go
on trading. This file is the differential of exits for it: seven exits of a
strategy's holding, driven through the real runtime and a real ``AutoExecutor``
(tests/test_runtime_authority_machine.py's ``Stack``), in each state the file
can be put into:

* ``sound`` - the file rewritten as it was: the reference;
* another entry, AHEAD of the holding's own, refused before the loader;
* the holding's OWN entry refused before the loader (no ``class_name``);
* the holding's own entry failing INSIDE the loader (weekly bars);
* the file emptied.

IT RUNS ON BOTH TREES. ``DECISION_22`` says which one it is running on, and
what reaches the broker - orders, quantities, stops placed and cancelled, in
order - is compared with a table for each. The two tables differ in exactly
the rows the answer accepts, and in no other:

1. Own entry refused, the strategy's OWN SELL (computed before the file
   changed and delivered after it, or computed on a later bar). Before: the
   file was refused whole, the old deployment kept trading and its SELL closed
   the holding. After: the deployment is retired; its code is handed no more
   bars and a signal it had already computed is dropped, as for every other
   retirement (an edit, a removal). "retired (no more signals ...)".
2. Own entry refused, then a restart of the strategy service. Before: nothing
   of the file was applied (this harness's start is a reconcile pass; the real
   service did not start at all). After: the same holding, the same time exit.
   No difference in what reaches the broker - listed because the state exists
   only since the change.
3. A trader restart after which the re-subscription of a LOADED strategy
   raises (the trader cannot publish another instrument it declares; neither
   a timeout nor a lost connection), with the file EMPTIED. Before: an emptied
   file was accepted, the pass left at that error before it had asked for the
   holdings' exit feeds, and the time exit had no bars. After: the file is
   refused, and the holding's exit feed is asked for however the
   re-subscription ends - as the pass that refused an unparseable file always
   did before it returned. "a file with no strategies list refused like an
   unparseable one". An exit that did not go out and now does.
4. The same restart with a SOUND file. Before: no exit feed, as in 3. After:
   the exit feed is asked for. This is not a state decision 22 is about. The
   branch that returned after a refused file was the one place where a
   holding's exit feed did not depend on the strategies' own re-subscription;
   with the pass going on, that place is the end of the pass, which every pass
   reaches. Narrowing it to refused files would keep this row as it was and
   need a condition whose only effect is a holding without bars. The owner's
   decision 58 ("every attributed holding gets its own exit feed"), on which
   decision 22's "time exits ... remain" rests, is the sentence it is listed
   under. An exit that did not go out and now does.

In the states in between - another entry or its own refused, its own failing
inside the loader - that row is the same on both trees: the unit as first
built LOST the exit there (another entry refused: the pass no longer returned
before the re-subscription that raises), which is what the row is for.

Every other time exit, every operator close and every broker stop is the same
on both trees in every state: ``test_no_other_row_differs`` holds that for the
tables themselves.
"""
import os

import pandas as pd
import pytest

import trader.strategy.strategy_runtime as runtime_module
from test_intent_support import inline_worker
from test_runtime_authority_machine import (  # noqa: F401  (autouse)
    BASE, LISTINGS, Stack, _EXECUTOR_NOW, _asx, _environment)
from test_runtime_disable_not_saved import HELD, _a_signal_comes_back, _holding, _orders
from trader.objects import Action

#: The tree this file is running on: with the owner's decision 22, or before it.
DECISION_22 = hasattr(runtime_module, 'StrategyEntriesRefused')

SOUND = 'sound'
ANOTHER_REFUSED = 'another entry refused ahead of it'
OWN_REFUSED = 'its own entry refused'
OWN_FAILS_INSIDE = 'its own entry fails inside the loader'
EMPTIED = 'the file emptied'
STATES = [SOUND, ANOTHER_REFUSED, OWN_REFUSED, OWN_FAILS_INSIDE, EMPTIED]

OPENED = ('BUY', 'BHP', 7.0)
CLOSED = ('SELL', 'BHP', 7.0)


class _Trader:
    """A trader service that has just restarted: a new boot id, and a record of
    what it is asked to publish from then on."""

    def __init__(self):
        self.published = []

    def rpc(self, *args, **kwargs):
        return self

    def get_status(self):
        return {'boot_id': 'restarted'}

    def resolve_symbol(self, conid):
        return [_asx(conid)] if conid in LISTINGS else []

    def publish_contract(self, contract, delayed=False):
        self.published.append(int(contract.conId))


class Run:
    """One stack, one state of the file."""

    def __init__(self, directory, state, monkeypatch):
        self.state, self.monkeypatch = state, monkeypatch
        self.stack = Stack(directory)

    def the_file_changes(self):
        """The operator's edit, and the reconcile pass that reads it."""
        stack = self.stack
        if self.state == EMPTIED:
            stack.config.write_text('')
            stack._mtime += 10
            os.utime(stack.config, (stack._mtime, stack._mtime))
            stack.runtime._reconcile_sync()
            return
        if self.state == ANOTHER_REFUSED:
            stack.entries = {'beta': stack.entry('beta', class_name=''), **stack.entries}
        elif self.state == OWN_REFUSED:
            stack.entries['alpha'] = stack.entry('alpha', class_name='')
        elif self.state == OWN_FAILS_INSIDE:
            stack.entries['alpha'] = stack.entry('alpha', bar_size='1 week')
        stack.apply()

    def a_pass(self):
        self.stack.runtime._reconcile_sync()

    def a_bar(self, conid=HELD):
        """One more minute: a reconcile pass, the management loop's second (it
        is what gives a holding whose strategy is not loaded the exit policy
        recorded with it), the bar, and the executor's turn."""
        self.a_pass()
        self.stack.runtime._refresh_management_contexts()
        self.stack.bar(conid)
        _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=self.stack.minute, seconds=70)
        self.stack.run_executor()

    def seen(self, **more):
        sdk = self.stack.sdk
        return dict(
            orders=_orders(self.stack), broker=dict(sdk.broker),
            stops_placed=[(call['action'], call['quantity'], call['con_id']) for call in sdk.protective_calls],
            stops_cancelled=len(sdk.cancel_calls), stops_working=len(sdk.active_stops),
            flat=self.stack.flat('alpha', HELD), **more)


def _the_time_exit(run):
    _holding(run.stack, max_hold_bars=2)
    run.the_file_changes()
    for _ in range(4):
        run.a_bar()
    return run.seen()


def _an_operator_close(run):
    _holding(run.stack)
    run.the_file_changes()
    run.a_pass()
    _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=run.stack.minute, seconds=70)
    report = inline_worker(run.stack.executor).operator_close('alpha', HELD, 'the operator closes it')
    return run.seen(closed=report['status'] in ('SUBMITTED', 'CLOSED'))


def _the_broker_stop_and_the_exit_beside_it(run):
    """The disaster stop is placed when the holding opens. Nothing the file or
    a pass does may cancel it, replace it or place another; the time exit that
    closes the holding cancels it first, as always."""
    run.monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
    _holding(run.stack, max_hold_bars=3)
    run.stack.executor.manage_positions()
    run.the_file_changes()
    for _ in range(2):
        run.a_pass()
        _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=run.stack.minute, seconds=70)
        run.stack.executor.manage_positions()
    protected = (len(run.stack.sdk.protective_calls), len(run.stack.sdk.cancel_calls), len(run.stack.sdk.active_stops))
    for _ in range(4):
        run.a_bar()
    return run.seen(protected=protected)


def _a_sell_its_code_had_already_computed(run):
    _holding(run.stack)
    run.stack.bar(HELD)                                  # the next bar is with the strategy's code
    waiting, = run.stack.in_flight()
    run.the_file_changes()
    _a_signal_comes_back(run.stack, waiting, Action.SELL)
    run.a_pass()
    return run.seen()


def _its_own_sell_on_a_later_bar(run):
    _holding(run.stack)
    run.the_file_changes()
    before = len(run.stack.in_flight())
    run.stack.bar(HELD)
    run.stack.bar(HELD)
    computing = run.stack.in_flight()[before:]
    if computing:
        _a_signal_comes_back(run.stack, computing[-1], Action.SELL)
    return run.seen(bars_with_its_code=bool(computing))


def _a_service_restart_then_the_time_exit(run):
    _holding(run.stack, max_hold_bars=3)
    run.the_file_changes()
    run.a_bar()
    run.stack.start()
    for _ in range(5):
        run.a_bar()
    return run.seen()


def _a_trader_restart_then_the_time_exit(run):
    _holding(run.stack, max_hold_bars=3)
    run.the_file_changes()
    trader = run.stack.runtime.trader_client = _Trader()
    for _ in range(5):
        run.a_bar()
    return run.seen(exit_feed_asked_again=HELD in trader.published)


UNPUBLISHABLE = 1111                                     # WDS: 'alpha' declares it ahead of the held BHP


class _TraderThatFailsOnePublish(_Trader):
    """Restarted, and its answer for ANOTHER instrument the strategy declares
    is an error that is neither a timeout nor a lost connection."""

    def publish_contract(self, contract, delayed=False):
        if int(contract.conId) == UNPUBLISHABLE:
            raise RuntimeError('cannot publish {}'.format(contract.conId))
        super().publish_contract(contract, delayed)


def _a_trader_restart_that_fails_another_feed_then_the_time_exit(run):
    """The re-subscription of a LOADED strategy raises at the other instrument
    at every pass (the service's loop logs it and goes on to the next pass).
    The holding gets a bar only once the restarted trader has been asked to
    publish its instrument: a time exit is evaluated on bars."""
    _holding(run.stack, max_hold_bars=3)
    run.the_file_changes()
    trader = run.stack.runtime.trader_client = _TraderThatFailsOnePublish()
    for _ in range(5):
        try:
            run.a_pass()
        except RuntimeError:
            pass
        run.stack.runtime._refresh_management_contexts()
        if HELD in trader.published:
            run.stack.bar(HELD)
        _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=run.stack.minute, seconds=70)
        run.stack.run_executor()
    return run.seen(exit_feed_asked_again=HELD in trader.published)


SCENARIOS = {
    'the time exit': _the_time_exit,
    'an operator close': _an_operator_close,
    'the broker stop, and the time exit beside it': _the_broker_stop_and_the_exit_beside_it,
    'a SELL its code had already computed': _a_sell_its_code_had_already_computed,
    'its own SELL on a later bar': _its_own_sell_on_a_later_bar,
    'a service restart, then the time exit': _a_service_restart_then_the_time_exit,
    'a trader restart, then the time exit': _a_trader_restart_then_the_time_exit,
    'a trader restart that fails another feed, then the time exit':
        _a_trader_restart_that_fails_another_feed_then_the_time_exit,
}

_EXITED = dict(orders=[OPENED, CLOSED], broker={HELD: 0.0}, stops_placed=[], stops_cancelled=0, stops_working=0,
               flat=True)
_HELD_ON = dict(orders=[OPENED], broker={HELD: 7.0}, stops_placed=[], stops_cancelled=0, stops_working=0,
                flat=False)
_STOPPED_OUT_OF = dict(_EXITED, stops_placed=[('SELL', 7.0, HELD)], stops_cancelled=1, protected=(1, 0, 1))


def _expected(scenario, state, with_the_decision):
    """What reaches the broker: on the tree with decision 22, or before it."""
    if scenario == 'the time exit' or scenario == 'a service restart, then the time exit':
        return dict(_EXITED)
    if scenario == 'an operator close':
        return dict(_EXITED, closed=True)
    if scenario == 'the broker stop, and the time exit beside it':
        return dict(_STOPPED_OUT_OF)
    if scenario == 'a trader restart, then the time exit':
        return dict(_EXITED, exit_feed_asked_again=True)
    if scenario == 'a trader restart that fails another feed, then the time exit':
        # The holdings' exit feeds are asked for AFTER the re-subscription of
        # the loaded strategies, and that one raises here. Before the
        # decision, only a pass that refused the file asked for them first
        # (and returned): with the strategy loaded from a file that pass
        # ACCEPTED - a sound one, and an emptied one - the holding had no
        # bars. Since it, they are asked for however the re-subscription ends.
        accepted_with_it_loaded = state in (SOUND, EMPTIED)
        if accepted_with_it_loaded and not with_the_decision:
            return dict(_HELD_ON, exit_feed_asked_again=False)
        return dict(_EXITED, exit_feed_asked_again=True)
    # The strategy's own SELL: it closes the holding while its deployment is
    # the one that is loaded. A deployment that failed inside the loader was
    # always retired; one whose entry is refused is retired since decision 22.
    retired = state == OWN_FAILS_INSIDE or (state == OWN_REFUSED and with_the_decision)
    if scenario == 'a SELL its code had already computed':
        return dict(_HELD_ON) if retired else dict(_EXITED)
    assert scenario == 'its own SELL on a later bar'
    if retired:
        return dict(_HELD_ON, bars_with_its_code=False)
    return dict(_EXITED, bars_with_its_code=True)


#: The rows in which the two trees differ, each with the sentence that accepts it.
ACCEPTED = {
    ('a SELL its code had already computed', OWN_REFUSED): 'retired (no more signals; time exits and stop remain)',
    ('its own SELL on a later bar', OWN_REFUSED): 'retired (no more signals; time exits and stop remain)',
    # Two time exits that did NOT go out and now do.
    ('a trader restart that fails another feed, then the time exit', EMPTIED):
        'a file with no strategies list refused like an unparseable one',
    ('a trader restart that fails another feed, then the time exit', SOUND):
        'every attributed holding gets its own exit feed (decision 58, on which "time exits ... remain" rests)',
}


@pytest.fixture
def directory(tmp_path_factory):
    return tmp_path_factory.mktemp('refused-entry-exits')


@pytest.mark.parametrize('state', STATES)
@pytest.mark.parametrize('scenario', sorted(SCENARIOS))
def test_what_reaches_the_broker(directory, monkeypatch, scenario, state):
    run = Run(directory, state, monkeypatch)
    try:
        seen = SCENARIOS[scenario](run)
    finally:
        run.stack.close()
    assert seen == _expected(scenario, state, DECISION_22)


def test_no_other_row_differs():
    differing = {(scenario, state) for scenario in SCENARIOS for state in STATES
                 if _expected(scenario, state, True) != _expected(scenario, state, False)}
    assert differing == set(ACCEPTED)
    for scenario in ('the time exit', 'an operator close', 'the broker stop, and the time exit beside it',
                     'a service restart, then the time exit', 'a trader restart, then the time exit'):
        for state in STATES:
            assert _expected(scenario, state, True) == _expected(scenario, state, False) == _expected(
                scenario, SOUND, True), 'a time exit, an operator close and a stop are the same in every state'
    # The exit that depends on the holding's own feed: since the decision it
    # goes out in every state, and no state lost it.
    for state in STATES:
        row = 'a trader restart that fails another feed, then the time exit'
        assert _expected(row, state, True) == dict(_EXITED, exit_feed_asked_again=True)
        assert _expected(row, state, False) in (_expected(row, state, True),
                                                dict(_HELD_ON, exit_feed_asked_again=False))


def test_the_states_are_the_ones_the_change_is_about(directory, monkeypatch):
    """A control on the harness: in each state the runtime is where this file
    says it is - so that a row that passes is a row about that state."""
    loaded = {}
    for state in STATES:
        run = Run(directory / state.replace(' ', '-'), state, monkeypatch)
        try:
            _holding(run.stack)
            run.the_file_changes()
            current = run.stack.runtime.get_strategy('alpha')
            loaded[state] = current is not None and current.state.name
        finally:
            run.stack.close()
    assert loaded == {SOUND: 'RUNNING', ANOTHER_REFUSED: 'RUNNING', EMPTIED: 'RUNNING',
                      OWN_FAILS_INSIDE: False, OWN_REFUSED: False if DECISION_22 else 'RUNNING'}
