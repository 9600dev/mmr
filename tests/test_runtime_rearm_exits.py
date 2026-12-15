"""What an exit does while a strategy disarmed for want of a PASS is re-examined (decision 49).

The owner's answer: "Only enable or reload; the reconcile never arms by
itself". The change is in the loader and in ``enable_strategy``: for a
deployment that asked to be armed and was loaded DISARMED because its source
had no gauntlet PASS, an ``enable`` and the operator's reload now ask the gate
first and, on a yes, REPLACE the deployment - retired, loaded again, armed,
under a new generation, as for any edit of its entry.

It adds no refusal and touches no order path. What it adds is a moment at
which a deployment that holds something is retired and replaced, so this file
is the differential of exits for it: five exits of the strategy's holding,
driven through the real runtime and a real ``AutoExecutor``
(tests/test_runtime_authority_machine.py's ``Stack``), in each state the acts
can meet. The holding is opened while the strategy is armed; enforcement is
then switched on and its source edited, so the reconcile pass loads it again
DISARMED - RUNNING, opening nothing, still closing what it holds. Then:

* no PASS, and nothing is asked: the reference;
* no PASS, ``enable``; no PASS, the operator's reload: the gate says no;
* the PASS recorded, a reconcile pass; the PASS recorded, the reload a deploy
  of another strategy confirms itself with: neither re-examines;
* the PASS recorded, ``enable``; the PASS recorded, the operator's reload: the
  two states in which the deployment is replaced.

Both acts are made as the operator makes them: through the service's RPC
endpoints (``StrategyServiceApi.enable_strategy`` / ``reload_strategies``).

IT RUNS ON BOTH TREES. ``DECISION_49`` says which one it is running on (before
the decision the operator's reload is the reload there was), and what reaches
the broker - orders, quantities, stops placed and cancelled - is compared with
a table for each. The two tables differ in ONE row, about the strategy's OWN
code at the moment its deployment is replaced, and only in the two states in
which it is replaced:

    A SELL the disarmed deployment's code had already computed when the
    operator acted, delivered after it (the PASS recorded; ``enable`` or the
    operator's reload). Before: the deployment was not replaced and its SELL
    closed the holding. After: the deployment that computed it is retired and
    its signal is dropped, as for every other retirement (an edit, a removal).

There the holding keeps its time exit, its stop and the operator's close, and
the deployment that replaced the disarmed one is handed the very next bar: its
own SELL then closes the holding. The brief of the unit, under "Exits and
protective orders": "a re-arm is a replacement load, made only after the gate
has answered yes: the disarmed deployment is retired and a new one takes its
name, as for any edit. Its holdings keep time exits, stop and operator close
through the replacement as they do for an edit today."

A row that DID differ and no longer does: the strategy's own SELL on a bar
between an ``enable`` that replaced its deployment and the service's next
reconcile pass (every 30 seconds). Retirement takes a deployment out of every
subscriber list and only a pass subscribes its replacement, so after such an
enable the strategy's code was handed no bar until the service's next pass,
where before the decision the same deployment, still subscribed, was handed
it. No sentence of the brief accepts that ("No exit is refused or delayed"),
so the enable endpoint now runs the pass itself when it replaced the
deployment, as the reload endpoint always did, and the row reads the same on
both trees. ``test_a_replacement_is_subscribed_when_the_act_returns`` holds it
directly.

Every time exit, every operator close, every broker stop and the strategy's
own SELL on a later bar - before or after a pass - are the same on both trees
in every state: ``test_no_other_row_differs`` holds that for the tables
themselves.
"""
import asyncio
import inspect

import pandas as pd
import pytest

from test_runtime_authority_machine import BASE, LISTINGS, _EXECUTOR_NOW, _asx, _environment  # noqa: F401  (autouse)
from test_runtime_disable_not_saved import HELD, _a_signal_comes_back, _holding
from test_runtime_refused_entry_exits import _EXITED, _HELD_ON, _STOPPED_OUT_OF, SCENARIOS as _DECISION_22_SCENARIOS
from test_runtime_refused_entry_exits import Run as _Run
from trader.data.backtest_store import compute_strategy_hash
from trader.data.gauntlet_store import GauntletRecord, GauntletStore
from trader.messaging.strategy_service_api import StrategyServiceApi
from trader.objects import Action
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.strategy import StrategyState

#: The tree this file is running on: with the owner's decision 49, or before it.
DECISION_49 = 'recheck_arming' in inspect.signature(StrategyRuntime.load_strategy).parameters


def _enable(runtime):
    answer = asyncio.run(StrategyServiceApi(runtime).enable_strategy('alpha'))
    assert answer.is_success() and answer.obj == StrategyState.RUNNING, answer.error


def _the_operators_reload(runtime):
    keywords = {'recheck_arming': True} if DECISION_49 else {}
    assert asyncio.run(StrategyServiceApi(runtime).reload_strategies(**keywords)).is_success()


def _the_reload_of_a_deploy(runtime):
    assert asyncio.run(StrategyServiceApi(runtime).reload_strategies()).is_success()


def _a_reconcile_pass(runtime):
    runtime._reconcile_sync()


def _nothing(runtime):
    pass


# state: (is the PASS recorded, what is asked)
STATES = {
    'no PASS, nothing asked': (False, _nothing),
    'no PASS, enable': (False, _enable),
    "no PASS, the operator's reload": (False, _the_operators_reload),
    'the PASS, a reconcile pass': (True, _a_reconcile_pass),
    'the PASS, the reload of a deploy': (True, _the_reload_of_a_deploy),
    'the PASS, enable': (True, _enable),
    "the PASS, the operator's reload": (True, _the_operators_reload),
}
#: The states in which, since the decision, the deployment is replaced by an armed one.
REPLACED = ('the PASS, enable', "the PASS, the operator's reload")


class Run(_Run):
    """One stack, one state. ``the_file_changes`` - the step the scenarios
    shared with decision 22's file take between opening the holding and its
    exit - is here: disarmed for want of a PASS, then what the state asks."""

    def __init__(self, directory, state, monkeypatch):
        monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)    # the holding is opened armed
        super().__init__(directory, state, monkeypatch)

    def disarmed(self):
        stack = self.stack
        self.monkeypatch.setenv('MMR_GAUNTLET_ENFORCE', '1')
        module = stack.modules['alpha']
        module.write_text(module.read_text() + '\n# edited after the holding was opened\n')
        stack.runtime._reconcile_sync()
        strategy = stack.runtime.get_strategy('alpha')
        assert strategy.state == StrategyState.RUNNING and strategy.ctx.auto_execute is False
        assert stack.executor.state.open_position('alpha', HELD)['quantity'] == 7.0
        return strategy

    def the_operator_acts(self):
        stack = self.stack
        recorded, act = STATES[self.state]
        if recorded:
            module = str(stack.modules['alpha'])
            GauntletStore(stack.database).record(GauntletRecord(
                strategy_name='alpha', module_path=module, class_name='V1',
                code_hash=compute_strategy_hash(module), verdict='PASS'))
        act(stack.runtime)

    def the_file_changes(self):
        self.disarmed()
        self.the_operator_acts()


def _a_sell_the_disarmed_deployment_had_already_computed(run):
    _holding(run.stack)
    run.disarmed()
    before = len(run.stack.in_flight())
    run.stack.bar(HELD)                                  # the next bar is with the disarmed deployment's code
    waiting, = run.stack.in_flight()[before:]
    run.the_operator_acts()
    _a_signal_comes_back(run.stack, waiting, Action.SELL)
    run.a_pass()
    return run.seen()


def _the_time_exit_on_bars_before_the_next_reconcile_pass(run):
    """No reconcile pass between the operator's act and the bars: the service
    runs one every 30 seconds, and a time exit is evaluated on every bar."""
    _holding(run.stack, max_hold_bars=2)
    run.the_file_changes()
    for _ in range(4):
        run.stack.runtime._refresh_management_contexts()
        run.stack.bar(HELD)
        _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=run.stack.minute, seconds=70)
        run.stack.run_executor()
    return run.seen()


def _its_own_sell_once_a_reconcile_pass_has_run(run):
    _holding(run.stack)
    run.the_file_changes()
    run.a_pass()                                         # the service's next pass, at most 30 seconds later
    before = len(run.stack.in_flight())
    run.stack.bar(HELD)
    run.stack.bar(HELD)
    computing = run.stack.in_flight()[before:]
    if computing:
        _a_signal_comes_back(run.stack, computing[-1], Action.SELL)
    return run.seen(bars_with_its_code=bool(computing))


IN_FLIGHT = 'a SELL its code had already computed'
BEFORE_THE_PASS = 'its own SELL on a bar before the next reconcile pass'

SCENARIOS = {
    'the time exit': _DECISION_22_SCENARIOS['the time exit'],
    'the time exit on bars before the next reconcile pass': _the_time_exit_on_bars_before_the_next_reconcile_pass,
    'an operator close': _DECISION_22_SCENARIOS['an operator close'],
    'the broker stop, and the time exit beside it':
        _DECISION_22_SCENARIOS['the broker stop, and the time exit beside it'],
    IN_FLIGHT: _a_sell_the_disarmed_deployment_had_already_computed,
    BEFORE_THE_PASS: _DECISION_22_SCENARIOS['its own SELL on a later bar'],
    'its own SELL once a reconcile pass has run': _its_own_sell_once_a_reconcile_pass_has_run,
}


def _expected(scenario, state, with_the_decision):
    """What reaches the broker: on the tree with decision 49, or before it."""
    if scenario in ('the time exit', 'the time exit on bars before the next reconcile pass'):
        return dict(_EXITED)
    if scenario == 'an operator close':
        return dict(_EXITED, closed=True)
    if scenario == 'the broker stop, and the time exit beside it':
        return dict(_STOPPED_OUT_OF)
    if scenario == 'its own SELL once a reconcile pass has run':
        return dict(_EXITED, bars_with_its_code=True)
    # The strategy's own code, at the moment its deployment is replaced.
    if scenario == IN_FLIGHT:
        # Either act that replaces it retires the deployment that computed it.
        return dict(_HELD_ON) if with_the_decision and state in REPLACED else dict(_EXITED)
    assert scenario == BEFORE_THE_PASS
    # Either act that replaces the deployment runs a reconcile pass itself (the
    # reload endpoint always did; the enable endpoint does when it replaced
    # it), so the deployment that replaced the disarmed one is subscribed
    # before the next bar and its SELL closes the holding, as before.
    return dict(_EXITED, bars_with_its_code=True)


_AS_FOR_ANY_EDIT = ('a re-arm is a replacement load, made only after the gate has answered yes: the disarmed '
                    'deployment is retired and a new one takes its name, as for any edit. Its holdings keep time '
                    'exits, stop and operator close through the replacement as they do for an edit today')

#: The rows in which the two trees differ, each with the sentence that accepts it.
ACCEPTED = {(IN_FLIGHT, state): _AS_FOR_ANY_EDIT for state in REPLACED}


@pytest.fixture
def directory(tmp_path_factory):
    return tmp_path_factory.mktemp('rearm-exits')


@pytest.mark.parametrize('state', sorted(STATES))
@pytest.mark.parametrize('scenario', sorted(SCENARIOS))
def test_what_reaches_the_broker(directory, monkeypatch, scenario, state):
    run = Run(directory, state, monkeypatch)
    try:
        seen = SCENARIOS[scenario](run)
    finally:
        run.stack.close()
    assert seen == _expected(scenario, state, DECISION_49)


def test_no_other_row_differs():
    differing = {(scenario, state) for scenario in SCENARIOS for state in STATES
                 if _expected(scenario, state, True) != _expected(scenario, state, False)}
    assert differing == set(ACCEPTED)
    for scenario in SCENARIOS:
        for state in STATES:
            if (scenario, state) not in ACCEPTED:
                assert _expected(scenario, state, True) == _expected(scenario, state, False) == _expected(
                    scenario, 'no PASS, nothing asked', False)


def test_the_states_are_the_ones_the_change_is_about(directory, monkeypatch):
    """A control on the harness: in each state the runtime is where this file
    says it is - the same deployment, disarmed; or, in the two states the
    decision is about, another one, armed - so that a row that passes is a row
    about that state."""
    found = {}
    for state in STATES:
        run = Run(directory / state.replace(' ', '-').replace(',', '').replace("'", ''), state, monkeypatch)
        try:
            _holding(run.stack)
            disarmed = run.disarmed()
            run.the_operator_acts()
            current = run.stack.runtime.get_strategy('alpha')
            found[state] = (current is disarmed, current.state.name, current.ctx.auto_execute)
        finally:
            run.stack.close()
    replaced = (False, 'RUNNING', True)
    as_it_was = (True, 'RUNNING', False)
    assert found == {state: replaced if DECISION_49 and state in REPLACED else as_it_was for state in STATES}


@pytest.mark.skipif(not DECISION_49, reason='before the decision neither act replaces the deployment')
@pytest.mark.parametrize('state', REPLACED)
def test_a_replacement_is_subscribed_when_the_act_returns(directory, monkeypatch, state):
    """Retirement takes the disarmed deployment out of every subscriber list;
    only a reconcile pass subscribes what replaced it. Both acts run that pass
    themselves, so no bar of its instruments goes by without its code - the
    service's own pass comes up to 30 seconds later."""
    run = Run(directory, state, monkeypatch)
    try:
        _holding(run.stack)
        disarmed = run.disarmed()
        runtime = run.stack.runtime
        assert any(disarmed in subscribers for subscribers in runtime.strategies.values())

        run.the_operator_acts()

        current = runtime.get_strategy('alpha')
        assert current is not disarmed and current.ctx.auto_execute is True
        assert not any(disarmed in subscribers for subscribers in runtime.strategies.values())
        subscribed = [subscribers for subscribers in runtime.strategies.values() if current in subscribers]
        assert len(subscribed) == len(LISTINGS), 'every instrument of its entry'
    finally:
        run.stack.close()
