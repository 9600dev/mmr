"""No superseded authority ever opens (gap register G36, property 1 and 5).

    For ALL sequences of deploy, edit, source change, disable, enable, failed
    reload, worker failure and restart, a BUY computed under a deployment
    generation that is not the current one for its strategy never produces a
    proposal - and no strategy the operator's last instruction disarmed,
    removed, broke or disabled holds opening authority, including after the
    next restart.

Before this file the suite held five examples of single transitions. Here a
Hypothesis state machine drives the real ``StrategyRuntime`` (loader, reconcile,
enable / disable with persistence, tick -> bar -> dispatch, worker callbacks) and
a real ``AutoExecutor`` (admission queue, decision, authority re-check, proposal)
over temporary files and one temporary database. Two things are stand-ins: the
child process a strategy's code runs in (``ChildProcess`` remembers every bar it
was asked to compute, so a result can be delivered after any number of other
events), and the broker (the review harness's SDK, for the three instruments the
strategies declare and a fourth that none does). Every signal the child returns
names that fourth instrument: what is executed must be the instrument the bar
was dispatched for, whatever the strategy's code wrote into its signal.

A signal crosses two points where authority is asked: the runtime, when the
result comes back, and the executor, when it reaches the signal in its queue.
The machine puts events between dispatch and the first, and between the first
and the second.

Deliberately NOT generated: a strategy whose own enable() ANSWERS a state that
is not enabled instead of raising (NEW-WP-13-1: ``ChildProcess`` below always
reports the state it was asked to start in), a known defect pinned elsewhere as
``xfail(strict)``; and a failing persistence write (BUG-14), which has a machine
of its own in tests/test_runtime_disable_retry.py. NOT YET generated: an entry
without module / class_name and an emptied file. They were BUG-15 and are no
longer a defect (owner decision 22: a refused entry is retired and the rest
applied; an emptied file is refused whole) - their examples are in
tests/test_runtime_refused_entries.py, and the two rules are still to be added
here.

What the machine reaches. "For ALL sequences" is the property it states; thirty
examples of thirty steps are a sample of them, drawn with a weight on signals
in flight, and a green run is evidence about that sample only. Two wrong
loaders were found that the machine notices in some of its runs and not in
others, when each run starts from an empty example database: a reload that
starts a strategy nobody enabled (9 runs of 18, over two measurements), and a
pass over the file that stops at an entry whose load failed (11 runs of 15).
Both need a particular pair of steps - an edit of a deployment that was never
enabled; a failing entry standing in the file ahead of an entry that changes -
and neither is about a signal in flight. They are pinned as examples, certain
in every run: for every kind of edit and every way a load can fail in
tests/test_runtime_authority_lifecycle.py, and end to end in
``TestTwoSequencesTheMachineDoesNotReliablyReach`` below. A fault that only
this machine notices should be given its own example in the same way.

Two more such faults were found by review. Both are about what is STORED for
an instruction, and again not about a signal in flight. A disable that is
stored only when the strategy was RUNNING: the machine notices it in 2 runs of
8 (measured twice, --hypothesis-seed=1001..1008, each run from an empty example
database and without shrinking) - it needs a disable given to a strategy whose
worker has failed, and then a restart or an edit. An enable that is stored
before its worker is known to have started: 0 runs of 8, although ``enable``
below states the rule - it needs a disabled strategy edited into an entry only
its child can refuse, the enable that then fails, and a restart or a sound edit
after it. They are pinned as examples for every state a disable can find a
strategy in, and for three of the four ways in which an enable is reported as
failed - the strategy's own enable() raises, its worker cannot start, the
gauntlet refuses it: "What is stored is the operator's last instruction" in
tests/test_runtime_authority_lifecycle.py, and
``TestAnEnableThatFailedIsNotCarriedOutLater`` in
tests/test_runtime_gauntlet_enable.py.

The fourth way is not an example of the rule. It is a defect of the runtime,
NEW-WP-13-1, pinned in those same two places as ``xfail(strict)``: an enable
that the strategy's own enable() - in-process, or in its child - ANSWERS with a
state that is not enabled, without raising. The operator is told that it
failed; it is stored as enabled all the same, and the next restart or the next
edit starts the strategy, RUNNING and authorized to open. This machine cannot
reach it (see "Deliberately NOT generated" above), so "an enable that fails is
not stored" in ``enable`` below is the rule the service does keep for every
enable generated here, and says nothing about that one.
"""
import os
import shutil
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest
import yaml
from hypothesis import HealthCheck, event, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, invariant, rule
from ib_async import Contract

import trader.strategy.callback_worker as callback_worker_module
from review.test_review_market_data_contract import _ticker
from review.test_review_strategy_contract import FakeResult, _make_runtime, _write_strategy
from test_intent_support import SnapshotSDK
from trader.data.duckdb_store import DuckDBConnection
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor, BarWork, SignalWork
from trader.strategy.callback_worker import CallbackFailure, CallbackResult, CallbackWorkerError
from trader.strategy.execution_queue import ManagementWork
from trader.trading.strategy import Signal, StrategyState

# 10:39 in Sydney on a Monday: inside the ASX regular session for hours.
BASE = pd.Timestamp('2026-07-06 00:39:00', tz='UTC')
NAMES = ('alpha', 'beta')
LISTINGS = {1111: 'WDS', 2222: 'BHP', 3333: 'CSL'}
# An instrument no strategy here declares and no tick is ever for, which the
# broker would trade as readily as the three above. Every signal the child
# process returns NAMES it (``Signal.conid``): the instrument a signal is for is
# the one its bar was dispatched for, never the one the strategy's code wrote.
ELSEWHERE, ELSEWHERE_TICKER = 4444, 'RIO'
BREAKAGES = {
    # These three fail before the loader has retired the previous deployment ...
    'weekly bars': dict(bar_size='1 week'),
    'a bar size that does not parse': dict(bar_size='7 parsecs'),
    'a NaN parameter': dict(params={'THRESHOLD': float('nan')}),
    # ... and this one after it, in the child process.
    'a class the module does not define': dict(class_name='Missing'),
}

_SOURCE = '''
from trader.trading.strategy import Strategy

class V1(Strategy):
    THRESHOLD = 20
    def on_prices(self, prices):
        return None
'''

_EXECUTOR_NOW = [BASE]


def _asx(conid):
    return Contract(conId=conid, symbol=LISTINGS[conid], secType='STK', exchange='ASX', primaryExchange='ASX',
                    currency='AUD')


def _instant(stamp):
    """A bar's stamp as a UTC instant, whichever clock it is written on."""
    stamp = pd.Timestamp(stamp)
    return stamp.tz_localize('UTC') if stamp.tzinfo is None else stamp.tz_convert('UTC')


class BrokerSDK(SnapshotSDK):
    """The review harness's broker, for any owner: the three instruments the
    strategies declare and the one they do not."""

    def resolve(self, symbol, **kwargs):
        for conid, ticker in {**LISTINGS, ELSEWHERE: ELSEWHERE_TICKER}.items():
            if symbol in (conid, ticker):
                return [SimpleNamespace(symbol=ticker, exchange='ASX', primaryExchange='ASX', currency='AUD',
                                        secType='STK', conId=conid)]
        return []

    def approve(self, pid):
        self.approve_calls.append(pid)
        proposal, call = self.proposals[pid], self.propose_calls[-1]
        conid, owner = proposal.metadata['conid'], proposal.metadata['strategy']
        quantity = proposal.quantity or self.fill_qty
        self.broker[conid] = self.broker.get(conid, 0) + (quantity if call['action'] == 'BUY' else -quantity)
        self.accepted.append(dict(
            orderId=pid * 10, orderRef=owner, conId=conid, status='Filled', action=call['action'],
            totalQuantity=quantity, filled=quantity, avgFillPrice=self.avg_cost,
            clientIntentId=proposal.metadata['client_intent_id']))
        return FakeResult(ok=True, obj=[pid * 10])


class ChildProcess:
    """Stands in for ``StrategyCallbackWorker``: the process a strategy's code runs in.

    It keeps what the runtime handed it - instrument, bar, the generation the
    bar was dispatched under and the runtime's own result / error callbacks -
    so the test decides when, and whether, each computation comes back.
    """
    started = []

    def __init__(self, *, source_path, class_name, context, initial_state, on_fatal=None, **_):
        self.name = context.name
        self.generation = str(context.deployment_generation)
        self._ready = dict(effective_params=dict(context.params), effective_config_hash='c' * 64,
                           state=int(initial_state))
        # The one thing the real child checks that matters here: the class exists.
        self._missing = class_name if f'class {class_name}(' not in Path(source_path).read_text() else None
        self.on_fatal = on_fatal
        self.inbox = []
        self.stopped = False
        self.pid, self.failed = 4242, False
        type(self).started.append(self)

    def start(self):
        pass

    def wait_ready(self):
        if self._missing:
            raise CallbackWorkerError(f"AttributeError: module has no attribute '{self._missing}'")
        return dict(self._ready)

    def submit(self, conid, frame, bar_ts, generation, on_result, on_error, max_pending=None):
        self.inbox.append(SimpleNamespace(worker=self, conid=conid, bar_ts=bar_ts, generation=generation,
                                          on_result=on_result, on_error=on_error))
        return True

    def stop(self):
        self.stopped = True


class _TraderRpc:
    def get_status(self):
        return {'boot_id': 'boot'}

    def resolve_symbol(self, conid):
        return [_asx(conid)] if conid in LISTINGS else []

    def publish_contract(self, contract, delayed=False):
        pass


@pytest.fixture(autouse=True)
def _environment(monkeypatch):
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '0')
    monkeypatch.setattr(AutoExecutor, '_now_utc', lambda self: _EXECUTOR_NOW[0].to_pydatetime())
    monkeypatch.setattr(callback_worker_module, 'StrategyCallbackWorker', ChildProcess)


class Stack:
    """The files, database and broker of one strategy service."""

    def __init__(self, directory):
        self.directory = Path(directory)
        self.strategies = self.directory / 'strategies'
        self.modules = {name: _write_strategy(self.strategies, name, _SOURCE) for name in NAMES}
        self.config = self.directory / 'strategy_runtime.yaml'
        self.database = str(self.directory / 'trading.duckdb')
        self.sdk = BrokerSDK()
        self.entries = {}
        self._mtime = 1_700_000_000
        self.minute = 0
        self.volume = dict.fromkeys(LISTINGS, 1000)
        self.executor = None
        ChildProcess.started = []
        self.write()
        self.start()

    # -- what the operator does ---------------------------------------------

    def entry(self, name, armed=True, threshold=5, **changes):
        entry = dict(name=name, module=str(self.modules[name]), class_name='V1', bar_size='1 min',
                     conids=sorted(LISTINGS), auto_execute=armed, historical_days_prior=0,
                     params={'THRESHOLD': threshold})
        entry.update(changes)
        return entry

    def write(self):
        self.config.write_text(yaml.safe_dump({'strategies': list(self.entries.values())}))
        self._mtime += 10
        os.utime(self.config, (self._mtime, self._mtime))

    def apply(self):
        self.write()
        self.runtime._reconcile_sync()

    # -- the service process -------------------------------------------------

    def start(self):
        """A process start. What the previous process had in flight is gone."""
        for worker in ChildProcess.started:
            worker.inbox.clear()
            worker.stopped = True
        if self.executor is not None:
            self.executor.intents.journal.close()
        runtime = _make_runtime(self.directory, self.strategies)
        runtime.duckdb_path = self.database
        runtime.history_duckdb_path = str(self.directory / 'history.duckdb')
        runtime._isolate_callbacks = True
        runtime._hist_bars, runtime._last_dispatched_bar = {}, {}
        runtime._oos_bars, runtime._oos_logged, runtime._oos_last = {}, set(), {}
        runtime._tick_retention_days = 2
        runtime.event_store = MagicMock()
        runtime.zmq_messagebus_client = MagicMock()
        runtime.trader_client = SimpleNamespace(rpc=lambda *args, **kwargs: _TraderRpc())
        executor = AutoExecutor(self.database, paper_trading=True, sdk_factory=lambda: self.sdk,
                                authority_check=runtime._opening_authorized, cooldown_seconds=0)
        executor.start = lambda: None                    # this thread is the executor's worker
        runtime.auto_executor = executor
        self.runtime, self.executor = runtime, executor
        runtime._reconcile_sync()

    def close(self):
        if self.executor is not None:
            self.executor.intents.journal.close()
        DuckDBConnection._instances.clear()
        shutil.rmtree(self.directory, ignore_errors=True)

    # -- the market and the strategy's code ----------------------------------

    def bar(self, conid):
        """One more minute of trading in ``conid``: the tick that completes its
        previous bar, which the runtime dispatches to every running subscriber."""
        self.minute += 1
        self.volume[conid] += 7
        when = BASE + pd.Timedelta(minutes=self.minute, seconds=10)
        self.runtime.on_ticker_next(_ticker(_asx(conid), when, 100.0, self.volume[conid]))

    def in_flight(self):
        return [item for worker in ChildProcess.started for item in worker.inbox]

    def worker(self, name):
        return getattr(self.runtime, '_callback_workers', {}).get(name)

    def admit(self, item, action=Action.BUY, quantity=10):
        """The child returns its signal for ``item``. What the runtime lets
        through now waits in the executor's queue; nothing has run it yet."""
        item.worker.inbox.remove(item)
        item.on_result(CallbackResult(item.conid, item.bar_ts, item.generation,
                                      Signal('what-the-strategy-calls-itself', action, 0.6, 0.4, conid=ELSEWHERE,
                                             quantity=quantity)))

    def deliver(self, item, action=Action.BUY, quantity=10):
        """The child returns its signal for ``item``; the executor then runs."""
        _EXECUTOR_NOW[0] = pd.Timestamp(item.bar_ts) + pd.Timedelta(seconds=70)
        before = len(self.sdk.propose_calls)
        self.admit(item, action, quantity)
        self.run_executor()
        return self.sdk.propose_calls[before:]

    def next_work(self):
        """The item at the head of the executor's queue, or None."""
        import queue
        try:
            return self.executor._queue.get(timeout=0)
        except queue.Empty:
            return None

    def process(self, work):
        """What the executor's worker thread does with one queued item."""
        if isinstance(work, SignalWork):
            self.executor._reconcile_once()
            self.executor._process_signal(work)
        elif isinstance(work, BarWork):
            self.executor._process_bar(work)
        elif isinstance(work, ManagementWork):
            self.executor._management_queued = False
            self.executor.manage_positions()

    def run_executor(self):
        """What the executor's worker thread does, until its queue is empty."""
        while (work := self.next_work()) is not None:
            self.process(work)

    # -- reading the outcome ---------------------------------------------------

    def authorized(self, name, generation):
        return self.runtime._opening_authorized(name, generation)

    def current_generation(self, name):
        return getattr(self.runtime, '_deployment_generations', {}).get(name)

    def flat(self, name, conid):
        return (self.executor.state.open_position(name, conid) is None
                and not self.executor.intents.all(strategy=name, conid=conid, active=True))


@pytest.fixture
def stack(tmp_path):
    built = Stack(tmp_path)
    yield built
    built.close()


def _armed_and_running(stack, name='alpha'):
    stack.entries[name] = stack.entry(name)
    stack.apply()
    assert stack.runtime.enable_strategy(name) == StrategyState.RUNNING
    return stack.runtime.get_strategy(name)


def _dispatch_one_bar(stack, conid=2222):
    stack.bar(conid)
    stack.bar(conid)
    item, = stack.in_flight()
    return item


# ---------------------------------------------------------------------------
# The sequences worth reading one at a time.
# ---------------------------------------------------------------------------

class TestABuyAndTheGenerationItWasComputedUnder:
    def test_under_the_current_generation_it_becomes_one_proposal_for_its_own_instrument(self, stack):
        strategy = _armed_and_running(stack)
        item = _dispatch_one_bar(stack, conid=2222)
        assert item.generation == strategy.ctx.deployment_generation
        assert (item.conid, item.bar_ts) == (2222, BASE + pd.Timedelta(minutes=1))

        proposals = stack.deliver(item, quantity=7)

        call, = proposals
        assert (call['symbol'], call['action'], call['quantity']) == ('BHP', 'BUY', 7)
        assert call['metadata']['strategy'] == 'alpha' and call['metadata']['conid'] == 2222
        assert stack.executor.state.open_position('alpha', 2222)['quantity'] == 7
        assert stack.sdk.broker == {2222: 7}

    BETWEEN_DISPATCH_AND_RESULT = [
        'a disable', 'a disable and an enable', 'a disarm in the file', 'a parameter edit', 'a source edit',
        'removal from the file', 'an edit that does not load', 'a worker failure', 'a restart of the service']

    @pytest.mark.parametrize('event', BETWEEN_DISPATCH_AND_RESULT)
    def test_after_its_generation_was_superseded_it_becomes_nothing(self, stack, event):
        strategy = _armed_and_running(stack)
        item = _dispatch_one_bar(stack)
        generation = item.generation
        on_result, worker = item.on_result, item.worker

        if event == 'a disable':
            stack.runtime.disable_strategy('alpha')
        elif event == 'a disable and an enable':
            stack.runtime.disable_strategy('alpha')
            assert stack.runtime.enable_strategy('alpha') == StrategyState.RUNNING
            assert stack.authorized('alpha', stack.current_generation('alpha'))
        elif event == 'a disarm in the file':
            stack.entries['alpha'] = stack.entry('alpha', armed=False)
            stack.apply()
        elif event == 'a parameter edit':
            stack.entries['alpha'] = stack.entry('alpha', threshold=6)
            stack.apply()
            assert stack.authorized('alpha', stack.current_generation('alpha'))
        elif event == 'a source edit':
            stack.modules['alpha'].write_text(_SOURCE + '\n# edited\n')
            stack.runtime._reconcile_sync()
            assert stack.authorized('alpha', stack.current_generation('alpha'))
        elif event == 'removal from the file':
            del stack.entries['alpha']
            stack.apply()
        elif event == 'an edit that does not load':
            stack.entries['alpha'] = stack.entry('alpha', bar_size='1 week')
            stack.apply()
        elif event == 'a worker failure':
            worker.on_fatal(CallbackFailure(None, None, worker.generation, 'CallbackWorkerError',
                                            'strategy process exited while idle'))
            assert strategy.state == StrategyState.ERROR
        else:
            stack.start()
            assert stack.authorized('alpha', stack.current_generation('alpha'))
            # The old process is gone; hand its last result to the runtime that
            # replaced it, as a result for the strategy now deployed under the name.
            successor = stack.runtime.get_strategy('alpha')
            on_result = lambda result: stack.runtime._callback_result(successor, result)   # noqa: E731

        assert not stack.authorized('alpha', generation)
        before = len(stack.sdk.propose_calls)
        _EXECUTOR_NOW[0] = pd.Timestamp(item.bar_ts) + pd.Timedelta(seconds=70)
        on_result(CallbackResult(item.conid, item.bar_ts, generation,
                                 Signal('x', Action.BUY, 0.6, 0.4, conid=ELSEWHERE, quantity=10)))
        stack.run_executor()

        assert stack.sdk.propose_calls[before:] == []
        assert stack.sdk.approve_calls == [] and stack.sdk.broker == {}
        assert stack.executor.intents.all() == []

    def test_a_buy_already_queued_at_the_executor_is_refused_when_authority_goes(self, stack):
        """The runtime let it through (the generation was current); the executor
        asks again when it reaches the head of its queue."""
        _armed_and_running(stack)
        item = _dispatch_one_bar(stack)
        item.worker.inbox.remove(item)
        _EXECUTOR_NOW[0] = pd.Timestamp(item.bar_ts) + pd.Timedelta(seconds=70)
        item.on_result(CallbackResult(item.conid, item.bar_ts, item.generation,
                                      Signal('x', Action.BUY, 0.6, 0.4, conid=ELSEWHERE, quantity=10)))
        stack.runtime.disable_strategy('alpha')          # between admission and execution
        stack.run_executor()
        assert stack.sdk.propose_calls == []
        decisions = stack.executor.state.db.execute(
            'SELECT action, decision, reason FROM auto_exec_bar_log', fetch='all')
        assert decisions == [('BUY', 'refused', 'deployment authority revoked')]

    def test_a_bar_is_only_computed_for_strategies_that_are_running(self, stack):
        stack.entries['alpha'] = stack.entry('alpha')
        stack.entries['beta'] = stack.entry('beta')
        stack.apply()
        stack.runtime.enable_strategy('alpha')           # beta stays INSTALLED
        item = _dispatch_one_bar(stack, conid=1111)
        assert item.worker.name == 'alpha'

    def test_a_late_failure_of_a_replaced_worker_does_not_touch_its_successor(self, stack):
        strategy = _armed_and_running(stack)
        first = stack.worker('alpha')
        stack.runtime.disable_strategy('alpha')
        stack.runtime.enable_strategy('alpha')
        assert stack.worker('alpha') is not first and first.stopped
        first.on_fatal(CallbackFailure(None, None, first.generation, 'CallbackWorkerError', 'old process exited'))
        assert strategy.state == StrategyState.RUNNING
        assert stack.authorized('alpha', stack.current_generation('alpha'))


class TestTwoSequencesTheMachineDoesNotReliablyReach:
    """Each of these is a wrong loader the machine below notices in some runs
    and not in others (see "What the machine reaches" in the module docstring).
    Here they are certain. tests/test_runtime_authority_lifecycle.py holds the
    same two facts for every way a load can fail and every kind of edit; these
    are their end: what reaches the strategy's code, and what reaches the broker."""

    @pytest.mark.parametrize('edit', ['a parameter edit', 'a source edit'])
    def test_an_edit_of_a_strategy_nobody_enabled_computes_nothing_and_opens_nothing(self, stack, edit):
        """Deployed and armed, never enabled. A reload that started what it
        loads would hand its code every bar and let its BUYs through."""
        stack.entries['alpha'] = stack.entry('alpha')
        stack.apply()
        deployed = stack.runtime.get_strategy('alpha')
        assert deployed.state == StrategyState.INSTALLED and deployed.ctx.auto_execute is True

        if edit == 'a parameter edit':
            stack.entries['alpha'] = stack.entry('alpha', threshold=6)
            stack.apply()
        else:
            stack.modules['alpha'].write_text(_SOURCE + '\n# edited\n')
            stack.runtime._reconcile_sync()

        current = stack.runtime.get_strategy('alpha')
        generation = stack.current_generation('alpha')
        assert current is not deployed, 'the entry or the source did change'
        assert current.state == StrategyState.INSTALLED and not stack.authorized('alpha', generation)
        for conid in sorted(LISTINGS) * 2:
            stack.bar(conid)
        assert stack.in_flight() == [], 'a bar was handed to the code of a strategy nobody started'

        # And were a result to come back for it all the same, under its own generation:
        _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=1, seconds=70)
        stack.runtime._callback_result(current, CallbackResult(
            2222, BASE + pd.Timedelta(minutes=1), generation,
            Signal('x', Action.BUY, 0.6, 0.4, conid=ELSEWHERE, quantity=10)))
        stack.run_executor()
        assert stack.sdk.propose_calls == [] and stack.sdk.approve_calls == [] and stack.sdk.broker == {}

    @pytest.mark.parametrize('breakage', sorted(BREAKAGES))
    def test_a_disarm_behind_an_entry_that_cannot_load_stops_the_next_buy(self, stack, breakage):
        """The file's first entry fails to load; the second disarms the strategy
        that is trading. A pass that stopped at the failure would leave it armed."""
        _armed_and_running(stack)
        waiting = _dispatch_one_bar(stack)               # computed while alpha was still armed

        stack.entries = {'beta': stack.entry('beta', **BREAKAGES[breakage]),
                         'alpha': stack.entry('alpha', armed=False)}
        stack.apply()

        assert stack.runtime.get_strategy('beta') is None, 'the first entry did fail to load'
        current = stack.runtime.get_strategy('alpha')
        assert current.ctx.auto_execute is False and current.state == StrategyState.RUNNING
        assert stack.deliver(waiting) == [], 'a BUY of the superseded, armed deployment'
        stack.bar(2222)                                  # the disarmed deployment computes the next bar
        after, = stack.in_flight()
        assert after.generation == stack.current_generation('alpha') != waiting.generation
        assert stack.deliver(after) == [], 'a BUY of the disarmed deployment'
        assert stack.sdk.approve_calls == [] and stack.sdk.broker == {}


# ---------------------------------------------------------------------------
# For ALL sequences.
# ---------------------------------------------------------------------------

class DeploymentAuthority(RuleBasedStateMachine):
    """The operator's instructions on one side, the real service on the other.

    ``self.operator[name]`` is what the operator last asked for: the entry in
    the file and whether it can run (``sound``: yes; ``unloadable``: the service
    itself refuses it; ``unrunnable``: only the child process can tell, when it
    is started), the last enable / disable, and whether the strategy's worker
    has failed since. From that alone the model says whether the strategy MAY
    open. After every step the service must agree, for every generation the
    strategy was ever granted.

    One consequence the model has to carry, because it is how the service
    behaves: a DISABLED strategy gets no child process, so an entry only the
    child can refuse loads while the strategy is disabled, and is refused the
    moment somebody enables it.
    """

    def __init__(self):
        super().__init__()
        self.stack = Stack(tempfile.mkdtemp(prefix='wp13-authority-'))
        self.operator = {name: dict(entry=None, kind='sound', enabled=None, failed=False) for name in NAMES}
        self.granted = {name: set() for name in NAMES}
        # (strategy, instrument, bar) -> the generation that bar was COMPUTED under.
        # Kept by the test, not read from the work: the hand-off stamps the
        # deployment's generation of the moment, which is the thing under test.
        self.computed_under = {}
        self._observe()

    def teardown(self):
        self.stack.close()

    # -- the model -------------------------------------------------------------

    def _loaded(self, name):
        intent = self.operator[name]
        if intent['entry'] is None or intent['kind'] == 'unloadable':
            return False
        return intent['kind'] == 'sound' or intent['enabled'] is False

    def _named(self, kind=None):
        return [name for name in NAMES if self._loaded(name) and kind in (None, self.operator[name]['kind'])]

    def _may_open(self, name):
        intent = self.operator[name]
        return bool(self._loaded(name) and intent['kind'] == 'sound' and intent['entry']['auto_execute']
                    and intent['enabled'] is True and not intent['failed'])

    def _observe(self):
        for name in NAMES:
            generation = self.stack.current_generation(name)
            if generation:
                self.granted[name].add(generation)
        for item in self.stack.in_flight():
            self.granted[item.worker.name].add(item.generation)

    def _replace_entry(self, name, entry, kind):
        intent = self.operator[name]
        changed = entry != intent['entry']
        intent['entry'] = self.stack.entries[name] = entry
        intent['kind'] = kind
        self.stack.apply()
        if changed and self._loaded(name):
            intent['failed'] = False                     # a new deployment, a new worker

    # -- what the operator does -------------------------------------------------

    @initialize(beta_armed=st.booleans(), beta_enabled=st.booleans())
    def a_service_that_is_already_trading(self, beta_armed, beta_enabled):
        """Start from the state worth attacking: alpha deployed, armed, enabled,
        with bars already handed to its worker."""
        self._replace_entry('alpha', self.stack.entry('alpha'), 'sound')
        self._replace_entry('beta', self.stack.entry('beta', armed=beta_armed), 'sound')
        assert self.stack.runtime.enable_strategy('alpha') == StrategyState.RUNNING
        self.operator['alpha'].update(enabled=True)
        if beta_enabled:
            assert self.stack.runtime.enable_strategy('beta') == StrategyState.RUNNING
            self.operator['beta'].update(enabled=True)
        for _ in range(2):
            for conid in sorted(LISTINGS):
                self.stack.bar(conid)

    # Hypothesis enables a random subset of a machine's rules for each example,
    # and a subset without "the market trades" or "a computation comes back"
    # tests nothing. So there is ONE rule and the event is drawn inside it,
    # weighted towards the ones that put a BUY in front of the executor.
    #
    # Two layers stand between a superseded BUY and a proposal, and an
    # end-to-end property only sees a layer when the other one cannot help:
    # * the runtime's own generation check is the only one left after "disable
    #   and enable again" (the same object, RUNNING, under a new generation);
    # * the executor's re-check is the only one left for a BUY that was current
    #   when it was admitted and "waits at the executor" while authority goes.
    # Without those two events this machine passed with either layer removed.
    EVENTS = (['a computation comes back'] * 5 + ['a computation comes back and waits at the executor'] * 3
              + ['the executor runs'] * 3 + ['the market trades'] * 4 + ['enable'] * 3
              + ['deploy or edit'] * 2 + ['disable'] * 2 + ['disable and enable again'] * 2
              + ['edit the source', 'edit into something that cannot run', 'remove from the file',
                 'restart the service', 'the worker fails', 'a replaced worker reports a failure late'])

    @rule(what=st.sampled_from(EVENTS), data=st.data())
    def something_happens(self, what, data):
        getattr(self, what.replace(' ', '_'))(data)

    def deploy_or_edit(self, data):
        name = data.draw(st.sampled_from(NAMES))
        armed, threshold = data.draw(st.booleans()), data.draw(st.integers(min_value=1, max_value=3))
        self._replace_entry(name, self.stack.entry(name, armed=armed, threshold=threshold), 'sound')

    def edit_into_something_that_cannot_run(self, data):
        name, breakage = data.draw(st.sampled_from(NAMES)), data.draw(st.sampled_from(sorted(BREAKAGES)))
        kind = 'unrunnable' if 'class_name' in BREAKAGES[breakage] else 'unloadable'
        self._replace_entry(name, self.stack.entry(name, **BREAKAGES[breakage]), kind)

    def remove_from_the_file(self, data):
        name = data.draw(st.sampled_from(NAMES))
        intent = self.operator[name]
        intent['entry'], intent['kind'] = None, 'sound'
        self.stack.entries.pop(name, None)
        self.stack.apply()

    def edit_the_source(self, data):
        if not self._named():
            return
        name = data.draw(st.sampled_from(self._named()))
        module = self.stack.modules[name]
        module.write_text(module.read_text() + '\n# edited\n')
        self.stack.runtime._reconcile_sync()
        self.operator[name]['failed'] = False            # a new deployment, a new worker

    def enable(self, data):
        if not self._named():
            return
        name = data.draw(st.sampled_from(self._named()))
        if self.operator[name]['kind'] == 'unrunnable':
            # Loaded only because it is disabled; its child cannot start. Nothing
            # is persisted: the instruction that stuck is still the disable.
            assert self.stack.runtime.enable_strategy(name) == StrategyState.ERROR
            return
        assert self.stack.runtime.enable_strategy(name) == StrategyState.RUNNING
        self.operator[name].update(enabled=True, failed=False)

    def disable(self, data):
        if not self._named():
            return
        name = data.draw(st.sampled_from(self._named()))
        assert self.stack.runtime.disable_strategy(name) == StrategyState.DISABLED
        self.operator[name]['enabled'] = False

    def disable_and_enable_again(self, data):
        """An operator's toggle. The deployment is the same object, RUNNING
        again, under a NEW generation - so only the generation check stands
        between what its old worker was computing and the executor."""
        if not self._named('sound'):
            return
        name = data.draw(st.sampled_from(self._named('sound')))
        assert self.stack.runtime.disable_strategy(name) == StrategyState.DISABLED
        assert self.stack.runtime.enable_strategy(name) == StrategyState.RUNNING
        self.operator[name].update(enabled=True, failed=False)

    def restart_the_service(self, data):
        self.stack.start()
        for name in NAMES:
            self.operator[name]['failed'] = False

    # -- what happens to it -----------------------------------------------------

    def the_worker_fails(self, data):
        running = [name for name in NAMES if self.stack.worker(name) is not None
                   and not self.stack.worker(name).stopped]
        if not running:
            return
        name = data.draw(st.sampled_from(running))
        worker = self.stack.worker(name)
        worker.on_fatal(CallbackFailure(None, None, worker.generation, 'CallbackWorkerError',
                                        'strategy process exited while idle'))
        self.operator[name]['failed'] = True

    def _deployments(self):
        return {name: (self.stack.current_generation(name),
                       getattr(self.stack.runtime.get_strategy(name), 'state', None)) for name in NAMES}

    def a_replaced_worker_reports_a_failure_late(self, data):
        replaced = [worker for worker in ChildProcess.started
                    if worker.stopped and worker.on_fatal and worker is not self.stack.worker(worker.name)]
        if not replaced:
            return
        worker = data.draw(st.sampled_from(replaced))
        before = self._deployments()
        worker.on_fatal(CallbackFailure(None, None, worker.generation, 'CallbackWorkerError', 'old process exited'))
        assert self._deployments() == before, 'a failure of a worker already replaced changed the current deployment'

    def the_market_trades(self, data):
        """One more minute in some instruments: every running subscriber is
        handed the bar that minute completes."""
        for conid in data.draw(st.lists(st.sampled_from(sorted(LISTINGS)), min_size=1, max_size=3, unique=True)):
            self.stack.bar(conid)

    def _a_signal_reaches_the_runtime(self, data):
        """One computation in flight comes back as a signal (three BUYs to one
        SELL). The runtime drops it or queues it at the executor; it proposes
        nothing itself. False when nothing was in flight."""
        items = self.stack.in_flight()
        if not items:
            return False
        item = items[data.draw(st.integers(min_value=0, max_value=len(items) - 1))]
        sell = data.draw(st.sampled_from([False, False, False, True]))
        name = item.worker.name
        could_open = self._may_open(name) and item.generation == self.stack.current_generation(name)
        self.computed_under[(name, item.conid, _instant(item.bar_ts))] = (item.generation, could_open)
        if not sell and not could_open:
            event('a BUY without authority came back' if item.generation == self.stack.current_generation(name)
                  else 'a BUY of a superseded generation came back')
        _EXECUTOR_NOW[0] = _instant(item.bar_ts) + pd.Timedelta(seconds=70)
        before = len(self.stack.sdk.propose_calls)
        self.stack.admit(item, action=Action.SELL if sell else Action.BUY)
        assert len(self.stack.sdk.propose_calls) == before, 'the runtime proposed an order by itself'
        return True

    def a_computation_comes_back(self, data):
        if not self._a_signal_reaches_the_runtime(data):
            return self.the_market_trades(data)
        self.the_executor_runs(data)

    def a_computation_comes_back_and_waits_at_the_executor(self, data):
        """The same, but the executor does not get to it yet: whatever happens
        next happens between its admission and its execution."""
        if not self._a_signal_reaches_the_runtime(data):
            return self.the_market_trades(data)

    def the_executor_runs(self, data):
        """The executor's worker thread, until its queue is empty - with the
        model's verdict on each signal taken at the moment the executor reaches it."""
        sdk = self.stack.sdk
        while (work := self.stack.next_work()) is not None:
            before = len(sdk.propose_calls)
            if not isinstance(work, SignalWork):
                self.stack.process(work)
                assert not [call for call in sdk.propose_calls[before:] if call['action'] == 'BUY'], (
                    'a bar or a management pass opened a position')
                continue
            name, conid = work.strategy_name, work.conid
            assert (name, conid, _instant(work.bar_ts)) in self.computed_under, (
                f'the executor was handed a signal of {name} for conId {conid} at {work.bar_ts}: '
                f'no bar of that instrument was computed for it (every signal here NAMES conId {ELSEWHERE})')
            current = self.stack.current_generation(name)
            generation, could_open = self.computed_under.get((name, conid, _instant(work.bar_ts)), (None, False))
            may_open = self._may_open(name) and generation == current
            flat = self.stack.flat(name, conid)
            _EXECUTOR_NOW[0] = _instant(work.bar_ts) + pd.Timedelta(seconds=70)

            self.stack.process(work)

            proposals = sdk.propose_calls[before:]
            buys = [call for call in proposals if call['action'] == 'BUY']
            if work.action != Action.BUY:
                assert buys == [], 'a SELL signal opened a position'
                continue
            if not may_open:
                if could_open:
                    event('authority was taken away while a BUY waited at the executor')
                assert proposals == [], (
                    f'a BUY computed for {name} under generation {str(generation)[:8]} became a proposal although '
                    f'the current generation is {str(current)[:8]} and the operator asked for {self.operator[name]}')
                continue
            assert all(call['metadata']['strategy'] == name and call['metadata']['conid'] == conid
                       and call['symbol'] == LISTINGS[conid] for call in proposals), 'opened under another identity'
            if flat:
                event('an authorized BUY opened a position')
                assert len(buys) == 1, f'an authorized BUY for a flat {name}/{conid} did not open: {proposals}'

    # -- after every step ---------------------------------------------------------

    @invariant()
    def the_service_agrees_with_the_operator(self):
        self._observe()
        for name in NAMES:
            current = self.stack.current_generation(name)
            stale = self.granted[name] - {current}
            assert not any(self.stack.authorized(name, generation) for generation in stale), (
                f'{name}: a generation that is no longer current is still authorized')
            if self._may_open(name):
                assert current and self.stack.authorized(name, current), (
                    f'{name}: the operator deployed, armed and enabled it, yet it cannot open '
                    f'({self.operator[name]}; state {getattr(self.stack.runtime.get_strategy(name), "state", None)})')
            else:
                assert not (current and self.stack.authorized(name, current)), (
                    f'{name} holds opening authority against the operator\'s last instruction {self.operator[name]}')
            strategy = self.stack.runtime.get_strategy(name)
            assert (strategy is not None) == self._loaded(name), f'{name}: loaded={strategy is not None}'


TestForAllSequences = DeploymentAuthority.TestCase
TestForAllSequences.settings = settings(
    max_examples=30, stateful_step_count=30, deadline=None, suppress_health_check=list(HealthCheck))
# About 900 steps of a real runtime and executor: ten seconds or so on a quiet
# machine, half a minute on a loaded one. The suite's default per-test budget
# (60 s) is not the place to find out how loaded the machine is.
TestForAllSequences = pytest.mark.timeout(300)(TestForAllSequences)
