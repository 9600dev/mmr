"""What an exit does after a disable that could not be saved (decision 31): what it did before.

The retry of an unsaved disable (tests/test_runtime_disable_retry.py) runs
inside the reconcile pass - the pass that re-subscribes feeds after a trader
restart and restores the exit feeds of managed holdings - and it changes what
a reload restores. Neither may cost an exit anything. A disabled strategy's
holding has three exits that do not need the strategy's code: its time exit,
its broker stop and the operator's close. This file drives each of them
through the real runtime and a real ``AutoExecutor``, with reconcile passes
between the bars, after

* a disable that was saved - the REFERENCE: what the tree does with a disable
  nothing went wrong with;
* a disable whose write failed, for every way it can fail, with the store back
  at once (the first pass saves it);
* the same with the store staying away (every pass tries, none lands);

and through what the retry adds: an edit of the entry while the disable waits,
a restart, and an enable that takes the disable's place. What reaches the
broker - orders, quantities, stops placed and cancelled, in order - is the
same as the reference in every case.

One difference from the tree before the retry is on purpose, and it is not an
exit. After an unsaved disable and an edit of the entry, the strategy used to
come back RUNNING: its code was handed bars again, so it could open - and its
own SELL signals were computed again, too. It now stays DISABLED, as it always
did when the disable was saved: no bar is handed to its code, so it emits no
signal of either kind, and its holding keeps the three exits above. That is
the disable the operator asked for.
"""
import pandas as pd
import pytest

from test_intent_support import inline_worker
from test_runtime_authority_machine import BASE, Stack, _EXECUTOR_NOW, _environment  # noqa: F401  (autouse)
from test_runtime_disable_not_saved import (
    HELD, WAYS, _a_signal_comes_back, _decisions, _disable_that_is_not_saved, _holding, _orders)
from test_runtime_disable_retry import TheStore, _unsaved
from trader.objects import Action
from trader.trading.strategy import StrategyState

RUNNING, DISABLED = StrategyState.RUNNING, StrategyState.DISABLED

SAVED = (None, 'saved')
# Every way the first write can fail, with the store back at once; and one of
# them with the store away for the rest of the scenario. (Which way it failed
# decides nothing after the disable itself: what stays away is the store.)
NOT_SAVED = ([(way, 'the store is back at once') for way in sorted(WAYS)]
             + [('execute_atomic raises', 'the store stays away')])
IDS = [f'{way}; {afterwards}' for way, afterwards in NOT_SAVED]


@pytest.fixture
def store(monkeypatch):
    return TheStore(monkeypatch)


@pytest.fixture
def directory(tmp_path_factory):
    """Where the stacks of one test live. Not ``tmp_path``: see the ``stack``
    fixture of tests/test_runtime_disable_retry.py."""
    return tmp_path_factory.mktemp('exits')


class Run:
    """One stack driven through one scenario, after one kind of disable."""

    def __init__(self, directory, store, monkeypatch, variant):
        self.way, self.afterwards = variant
        self.store, self.monkeypatch = store, monkeypatch
        self.directory = directory / ('saved' if self.way is None else 'not-saved')
        self.directory.mkdir()
        self.stack = Stack(self.directory)

    def close(self):
        self.store.down = None
        self.stack.close()

    def disable(self):
        if self.way is None:
            assert self.stack.runtime.disable_strategy('alpha') == DISABLED
            return
        _disable_that_is_not_saved(self.stack, self.way, self.monkeypatch, self.directory)
        assert _unsaved(self.stack.runtime) == ['alpha']
        if self.afterwards == 'the store stays away':
            self.store.down = 'refused'

    def a_pass(self):
        self.stack.runtime._reconcile_sync()

    def a_bar(self, conid=HELD):
        """One more minute: a reconcile pass, the bar, and the executor's turn."""
        self.a_pass()
        self.stack.bar(conid)
        _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=self.stack.minute, seconds=70)
        self.stack.run_executor()

    def seen(self, **more):
        """Everything that reached the broker and the executor's own record of
        what it decided. Proposal numbers are per stack; decisions are compared."""
        sdk = self.stack.sdk
        return dict(
            orders=_orders(self.stack), approvals=len(sdk.approve_calls), broker=dict(sdk.broker),
            stops_placed=[(call['action'], call['quantity'], call['con_id']) for call in sdk.protective_calls],
            stops_cancelled=list(sdk.cancel_calls), stops_working=sorted(sdk.active_stops),
            decisions=[(action, decision) for action, decision, _reason in _decisions(self.stack)],
            flat=self.stack.flat('alpha', HELD), **more)


_REFERENCE = {}


def _after(directory, store, monkeypatch, variant, scenario):
    run = Run(directory, store, monkeypatch, variant)
    try:
        return scenario(run)
    finally:
        run.close()


def _both(directory, store, monkeypatch, variant, scenario):
    """``scenario`` after a saved disable and after ``variant``: (reference,
    seen). The reference is the same for every variant of a scenario, so it is
    driven once (a scenario is a second of a real runtime and executor)."""
    if scenario not in _REFERENCE:
        _REFERENCE[scenario] = _after(directory, store, monkeypatch, SAVED, scenario)
    return _REFERENCE[scenario], _after(directory, store, monkeypatch, variant, scenario)


# ---------------------------------------------------------------------------
# The three exits of a disabled strategy's holding.
# ---------------------------------------------------------------------------

def _the_time_exit(run):
    _holding(run.stack, max_hold_bars=2)
    run.disable()
    sold_after = []
    for _ in range(4):
        run.a_bar()
        sold_after.append(_orders(run.stack)[1:])
    return run.seen(sold_after=sold_after)


def _an_operator_close(run):
    _holding(run.stack)
    run.disable()
    run.a_pass()
    run.a_pass()
    _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=run.stack.minute, seconds=70)
    report = inline_worker(run.stack.executor).operator_close('alpha', HELD, 'the operator closes it')
    return run.seen(status=report['status'])


def _the_broker_stop(run):
    """The disaster stop is placed when the holding opens. Nothing a disable,
    a pass or the retry does may cancel it, replace it or place another; the
    time exit that closes the holding cancels it first, as always."""
    run.monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
    _holding(run.stack, max_hold_bars=3)
    run.stack.executor.manage_positions()
    placed = run.seen()
    run.disable()
    for _ in range(2):
        run.a_pass()
        _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=run.stack.minute, seconds=70)
        run.stack.executor.manage_positions()
    protected = run.seen()
    for _ in range(4):
        run.a_bar()
    return run.seen(placed=placed, protected=protected)


def _a_sell_the_strategy_had_already_computed(run):
    """What the executor does with it is the executor's decision
    (signal_decision.decide) and is not written down here: the saved disable
    is the reference, whatever that decision is."""
    _holding(run.stack)
    run.stack.bar(HELD)                                  # the next bar is with the strategy's code
    waiting, = run.stack.in_flight()
    run.disable()
    run.a_pass()
    _a_signal_comes_back(run.stack, waiting, Action.SELL)
    run.a_pass()
    return run.seen()


@pytest.mark.parametrize('variant', NOT_SAVED, ids=IDS)
class TestTheExitsOfADisabledStrategysHolding:
    def test_its_time_exit_fires_on_the_bar_it_is_due(self, directory, store, monkeypatch, variant):
        reference, seen = _both(directory, store, monkeypatch, variant, _the_time_exit)

        assert seen == reference
        assert reference['sold_after'] == [[], [('SELL', 'BHP', 7.0)], [('SELL', 'BHP', 7.0)], [('SELL', 'BHP', 7.0)]]
        assert reference['broker'] == {HELD: 0.0} and reference['flat']

    def test_an_operator_close_goes_out_through_its_executor(self, directory, store, monkeypatch, variant):
        reference, seen = _both(directory, store, monkeypatch, variant, _an_operator_close)

        assert seen == reference
        assert reference['status'] in ('SUBMITTED', 'CLOSED')
        assert reference['orders'] == [('BUY', 'BHP', 7.0), ('SELL', 'BHP', 7.0)] and reference['broker'] == {HELD: 0.0}

    def test_its_broker_stop_stays_where_it_is_until_the_exit_that_closes_the_holding(
            self, directory, store, monkeypatch, variant):
        reference, seen = _both(directory, store, monkeypatch, variant, _the_broker_stop)

        assert seen == reference
        placed, protected = reference['placed'], reference['protected']
        assert placed['stops_placed'] == [('SELL', 7.0, HELD)] and len(placed['stops_working']) == 1
        assert protected['stops_placed'] == placed['stops_placed'], 'no second stop'
        assert protected['stops_cancelled'] == [] and protected['stops_working'] == placed['stops_working']
        assert reference['orders'] == [('BUY', 'BHP', 7.0), ('SELL', 'BHP', 7.0)]
        assert reference['stops_cancelled'] == placed['stops_working'] and reference['stops_working'] == []

    def test_a_sell_it_had_already_computed_is_decided_as_after_a_saved_disable(
            self, directory, store, monkeypatch, variant):
        reference, seen = _both(directory, store, monkeypatch, variant, _a_sell_the_strategy_had_already_computed)

        assert seen == reference
        assert reference['orders'][0] == ('BUY', 'BHP', 7.0), 'the holding both sides started from'


# ---------------------------------------------------------------------------
# What the retry adds: an edit while the disable waits, a restart, an enable.
# ---------------------------------------------------------------------------

def _an_edit_then_the_time_exit(run):
    """The entry is edited while the disable is waiting to be saved. The
    replacement is DISABLED on both sides - by the stored disable in the
    reference, by the unsaved one otherwise - and the holding it inherits
    exits on the bar its rule is due."""
    _holding(run.stack, max_hold_bars=2)
    run.disable()
    run.stack.entries['alpha'] = run.stack.entry('alpha', threshold=6)
    run.stack.apply()
    replaced = run.stack.runtime.get_strategy('alpha')
    sold_after, computing = [], []
    for _ in range(4):
        run.a_bar()
        sold_after.append(_orders(run.stack)[1:])
        computing.append(len(run.stack.in_flight()))
    return run.seen(sold_after=sold_after, computing=computing, state=replaced.state.name)


def _a_restart_then_the_time_exit(run):
    """Bars count from the holding's entry in the executor's own store, so the
    rule comes due across the restart. Which state the strategy is loaded in
    differs when the store is still away (nothing can be read: INSTALLED); what
    its holding does is the same."""
    _holding(run.stack, max_hold_bars=3)
    run.disable()
    run.a_bar()
    run.stack.start()
    sold_after = []
    for _ in range(5):
        run.a_bar()
        sold_after.append(_orders(run.stack)[1:])
    return run.seen(sold_after=sold_after)


def _an_operator_close_after_an_edit(run):
    _holding(run.stack)
    run.disable()
    run.stack.modules['alpha'].write_text(run.stack.modules['alpha'].read_text() + '\n# edited\n')
    run.a_pass()
    _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=run.stack.minute, seconds=70)
    report = inline_worker(run.stack.executor).operator_close('alpha', HELD, 'the operator closes it')
    return run.seen(status=report['status'], state=run.stack.runtime.get_strategy('alpha').state.name)


@pytest.mark.parametrize('variant', NOT_SAVED, ids=IDS)
class TestTheExitsThroughWhatTheRetryAdds:
    def test_after_an_edit_of_the_entry_the_time_exit_fires_and_no_bar_reaches_the_strategys_code(
            self, directory, store, monkeypatch, variant):
        reference, seen = _both(directory, store, monkeypatch, variant, _an_edit_then_the_time_exit)

        assert seen == reference
        assert reference['state'] == 'DISABLED' and reference['computing'] == [0, 0, 0, 0]
        assert reference['sold_after'] == [[], [('SELL', 'BHP', 7.0)], [('SELL', 'BHP', 7.0)], [('SELL', 'BHP', 7.0)]]
        assert reference['broker'] == {HELD: 0.0} and reference['flat']

    def test_after_an_edit_of_the_source_an_operator_close_goes_out(self, directory, store, monkeypatch, variant):
        reference, seen = _both(directory, store, monkeypatch, variant, _an_operator_close_after_an_edit)

        assert seen == reference
        assert reference['state'] == 'DISABLED' and reference['status'] in ('SUBMITTED', 'CLOSED')
        assert reference['orders'] == [('BUY', 'BHP', 7.0), ('SELL', 'BHP', 7.0)]

    def test_across_a_restart_the_time_exit_fires(self, directory, store, monkeypatch, variant):
        reference, seen = _both(directory, store, monkeypatch, variant, _a_restart_then_the_time_exit)

        assert seen == reference
        assert reference['orders'] == [('BUY', 'BHP', 7.0), ('SELL', 'BHP', 7.0)]
        assert reference['broker'] == {HELD: 0.0} and reference['flat']


def _an_enable_then_its_own_sell(run):
    _holding(run.stack)
    run.disable()
    run.a_pass()
    assert run.stack.runtime.enable_strategy('alpha') == RUNNING
    run.a_pass()
    run.stack.bar(HELD)
    run.stack.bar(HELD)
    waiting = run.stack.in_flight()[-1]
    assert waiting.generation == run.stack.current_generation('alpha')
    _a_signal_comes_back(run.stack, waiting, Action.SELL)
    return run.seen()


@pytest.mark.parametrize('way', sorted(WAYS))
class TestAfterAnEnableTakesTheDisablesPlace:
    """The last instruction wins, and what it wins is everything: the strategy
    computes bars again under a new generation, and its own SELL closes its
    holding - as after a disable that was saved and then enabled again."""

    def test_its_own_sell_closes_its_holding(self, directory, store, monkeypatch, way):
        reference, seen = _both(directory, store, monkeypatch, (way, 'the store is back at once'),
                                _an_enable_then_its_own_sell)

        assert seen == reference
        assert reference['orders'] == [('BUY', 'BHP', 7.0), ('SELL', 'BHP', 7.0)]
        assert reference['broker'] == {HELD: 0.0} and reference['flat']
