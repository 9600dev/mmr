"""What an old runtime generation can still do after its replacement was built (wave 2: G107).

When the strategy runtime task crashes, ``strategy_service`` builds a NEW ``StrategyRuntime`` in
the same process - a new generation, with a new ``AutoExecutor`` on the same attribution database
and intent journal. The old generation's ``run()`` ends in a ``finally`` that only TELLS its
executor to stop:

    * ``AutoExecutor.stop()`` puts an exit sentinel on the queue and returns. The worker thread is
      not joined: it finishes what it is doing and everything that was queued, then leaves;
    * the dead runtime keeps answering ``_opening_authorized`` for the generations it granted;
    * the new executor's never-submitted proof ("nothing older than this process can still be
      mid-submission") is about a process, and the older worker is a thread in the same one.

Everything here is real except the broker and the market: the real ``strategy_service.main``,
the real Container, real ``StrategyRuntime`` objects (constructor, ``connect()``, ``run()`` and
its ``finally``, the strategy loader, the signal hand-off, the management loop) and their real
``AutoExecutor``s. What is scripted is the part of a generation's life that needs a trader
service: ``_run_services``. The broker is the suite's executor SDK double with a second
instrument and a gate that holds a worker INSIDE ``propose`` - before a proposal exists, where
the real SDK sizes the order and may wait seconds for a quote.

Today's behaviour is pinned BY NAME (``test_today_...``); the property - after a generation has
been replaced, the old executor places nothing and answers no authority question with True - is
stated ``xfail(strict)`` 'decision needed: 21'. Neither the assessment nor this file knows a
production input that crashes a generation in the middle of an open: the crash is injected.
"""
import asyncio
import threading
from types import SimpleNamespace

import pandas as pd
import pytest

import trader.strategy_service as strategy_service
from review.test_review_strategy_contract import FakeResult
from test_intent_support import SnapshotSDK
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor, SignalWork
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.strategy import Signal, StrategyState
from trader_connect_harness import Stage
from trading_identity_support import paper_identity

NAME = 'orb_us'
AMD, AAPL = 4391, 265598
QUANTITY = {AMD: 35.0, AAPL: 12.0}
BAR = pd.Timestamp('2026-12-08 15:39:00', tz='UTC')          # a Tuesday, 10:39 in New York
NEXT_BAR = BAR + pd.Timedelta(minutes=1)
BOUND_S = 20.0                                               # only ever limits a wrong outcome

STRATEGY_SOURCE = '''
from trader.trading.strategy import Strategy


class Breakout(Strategy):
    def on_prices(self, prices):
        return None
'''

STRATEGY_CONFIG = f'''
strategies:
  - name: {NAME}
    module: breakout.py
    class_name: Breakout
    bar_size: 1 min
    conids: []
    historical_days_prior: 0
    auto_execute: true
'''


class Broker(SnapshotSDK):
    """The suite's executor SDK double with two instruments, and a gate on ``propose``."""

    PRICE = {AMD: 162.37, AAPL: 344.17}
    TICKER = {AMD: 'AMD', AAPL: 'AAPL'}

    def __init__(self):
        super().__init__()
        self.hold_the_next_proposal = False
        self.inside_propose = threading.Event()      # a worker is being held inside propose
        self.release = threading.Event()
        self.opened = []                             # (thread that approved, conId, quantity), in order

    def resolve(self, symbol, **_kwargs):
        for conid, ticker in self.TICKER.items():
            if symbol in (conid, ticker):
                return [SimpleNamespace(symbol=ticker, exchange='NASDAQ', primaryExchange='NASDAQ',
                                        currency='USD', secType='STK', conId=conid)]
        return []

    trading_identity = staticmethod(paper_identity)     # the trader this stands in for states paper (decision 14a)

    def propose(self, **kwargs):
        if self.hold_the_next_proposal:
            self.hold_the_next_proposal = False
            self.inside_propose.set()
            assert self.release.wait(BOUND_S), 'the test never released the held proposal'
        return super().propose(**kwargs)

    def approve(self, pid):
        proposal = self.proposals[pid]
        conid, quantity = int(proposal.metadata['conid']), float(proposal.quantity)
        self.approve_calls.append(pid)
        self.opened.append((threading.current_thread(), conid, quantity))
        self.broker[conid] = self.broker.get(conid, 0.0) + quantity
        self.accepted.append(dict(
            orderId=pid * 10, orderRef=proposal.metadata['strategy'], conId=conid, status='Filled', action='BUY',
            totalQuantity=quantity, filled=quantity, avgFillPrice=self.PRICE[conid],
            clientIntentId=proposal.metadata['client_intent_id']))
        return FakeResult(ok=True, obj=[pid * 10])

    def opened_by(self, executor) -> list:
        return [(conid, quantity) for thread, conid, quantity in self.opened if thread is executor._worker]


@pytest.fixture
def broker(monkeypatch):
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
    # The signal bar is fresh: the executor's clock reads ten seconds after the bar completed.
    monkeypatch.setattr(AutoExecutor, '_now_utc', lambda self: (NEXT_BAR + pd.Timedelta(seconds=70)).to_pydatetime())
    return Broker()


def _buy(conid, bar=BAR, generation=''):
    return SignalWork(strategy_name=NAME, conid=conid, action=Action.BUY, bar_ts=bar.tz_convert('America/New_York'),
                      bar_size_seconds=60.0, probability=0.8, risk=0.3, quantity=QUANTITY[conid], auto_execute=True,
                      state_running=True, deployment_generation=generation)


# --------------------------------------------------------------------------------------------
# One executor: what stop() does and does not do
# --------------------------------------------------------------------------------------------

class TestStoppingAnExecutor:
    def _executor(self, tmp_path, broker, authority=None):
        return AutoExecutor(str(tmp_path / 'attribution.duckdb'), paper_trading=True, sdk_factory=lambda: broker,
                            authority_check=authority)

    def test_today_stop_returns_while_the_worker_is_still_inside_a_submission(self, tmp_path, broker):
        """Pinned by name: stop() does not join. The open in flight, and the one queued behind
        it for the other instrument, are both placed AFTER stop() has returned."""
        executor = self._executor(tmp_path, broker)
        broker.hold_the_next_proposal = True
        assert executor.submit_signal(_buy(AMD)) is True
        assert broker.inside_propose.wait(BOUND_S)
        assert executor.submit_signal(_buy(AAPL)) is True          # queued behind the one in flight
        executor.stop()
        assert executor._worker.is_alive() and broker.opened == []
        broker.release.set()
        executor._worker.join(BOUND_S)
        assert not executor._worker.is_alive(), 'the worker never left'
        assert broker.opened_by(executor) == [(AMD, 35.0), (AAPL, 12.0)]
        assert broker.broker == {AMD: 35.0, AAPL: 12.0}

    def test_a_stopped_worker_leaves_once_its_queue_is_empty(self, tmp_path, broker):
        executor = self._executor(tmp_path, broker)
        assert executor.submit_signal(_buy(AMD)) is True
        executor.stop()
        executor._worker.join(BOUND_S)
        assert not executor._worker.is_alive()
        assert broker.opened_by(executor) == [(AMD, 35.0)]

    def test_today_work_admitted_after_the_worker_left_is_accepted_and_never_served(self, tmp_path, broker):
        """Pinned by name: stop() does not close admission, and nothing restarts the worker."""
        executor = self._executor(tmp_path, broker)
        executor.start()
        executor.stop()
        executor._worker.join(BOUND_S)
        assert not executor._worker.is_alive()
        assert executor.submit_signal(_buy(AMD)) is True           # "admitted"
        assert executor._queue.qsize() == 1 and broker.opened == []
        assert not executor._worker.is_alive()                      # and nobody will ever take it


# --------------------------------------------------------------------------------------------
# Two generations under the real supervision
# --------------------------------------------------------------------------------------------

class Service:
    """``strategy_service.main`` over real StrategyRuntime generations.

    ``lives[n]`` is what generation ``n`` does once it is up (a coroutine function taking the
    runtime); the last one repeats. Before it, every generation does what the real
    ``_run_services`` does that needs no trader service: it starts its management loop and
    loads its strategies with the real loader. Restart delays are recorded and fire at once.
    """

    def __init__(self, stage, broker, *lives):
        self.stage, self.broker, self.lives = stage, broker, lives
        self.runtimes: list[StrategyRuntime] = []
        self.delays: list = []
        service = self
        strategies = stage.tmp_path / 'strategies'
        strategies.mkdir()
        (strategies / 'breakout.py').write_text(STRATEGY_SOURCE)
        self.strategy_config = stage.tmp_path / 'strategy_runtime.yaml'
        self.strategy_config.write_text(STRATEGY_CONFIG)
        self.config = stage.write_config(extra=(
            'strategy_runtime_ib_client_id: 907\n'
            f'strategies_directory: {strategies}\n'
            f'strategy_config_file: {self.strategy_config}\n'
            'strategy_isolate_callbacks: false\n'))

        async def run_services(runtime):
            service.runtimes.append(runtime)
            number = len(service.runtimes)
            runtime._loop = asyncio.get_running_loop()
            runtime._management_task = asyncio.create_task(runtime._management_loop())
            await asyncio.to_thread(runtime.config_loader, runtime.strategy_config_file)
            await service.lives[min(number, len(service.lives)) - 1](runtime)

        def timer(delay, callback):
            if getattr(callback, '__name__', '') == '_start_runtime':
                service.delays.append(delay)
                return 0.0
            return delay

        stage.monkeypatch.setattr(StrategyRuntime, '_run_services', run_services)
        stage.monkeypatch.setattr(AutoExecutor, '_default_sdk_factory', staticmethod(lambda: broker))
        stage.on_timer = timer

    def run(self, script):
        ended = self.stage.serve(strategy_service, script, simulation=False, debug=False, config=self.config)
        assert self.stage.killed == [], 'the service did not stop by itself when it was signalled'
        return ended

    @staticmethod
    def strategy(runtime):
        strategy = runtime.get_strategy(NAME)
        assert strategy is not None and strategy.ctx.auto_execute, 'the strategy did not load armed'
        return strategy

    @staticmethod
    def signal(runtime, conid, bar=BAR):
        """A BUY, handed to the executor the way the runtime hands over a strategy's signal."""
        strategy = Service.strategy(runtime)
        runtime._submit_auto_execution(
            strategy, conid, Signal(source_name=NAME, action=Action.BUY, probability=0.8, risk=0.3,
                                    quantity=QUANTITY[conid]), bar)


async def _until(condition, what):
    deadline = asyncio.get_running_loop().time() + BOUND_S
    while not condition():
        assert asyncio.get_running_loop().time() < deadline, f'never happened: {what}'
        await asyncio.sleep(0.01)


@pytest.fixture
def stage(tmp_path, monkeypatch):
    stage = Stage(tmp_path, monkeypatch)
    yield stage
    stage.close()


async def _park(_runtime):
    """Wait until cancelled, on something the LOOP holds (a timer), as the real runtime's
    30 s reconcile sleep is. strategy_service keeps no reference to its runtime task and the loop
    only a weak one: a task parked on a bare Event is an unreferenced cycle the collector may
    destroy while it is still pending."""
    while True:
        await asyncio.sleep(3600)


def _crash_mid_open(broker, *conids):
    """Generation 1: the operator enables the strategy, it signals a BUY per instrument, and
    the runtime dies while the first of them is inside propose."""
    async def life(runtime):
        assert await asyncio.to_thread(runtime.enable_strategy, NAME) == StrategyState.RUNNING
        broker.hold_the_next_proposal = True
        for conid in conids:
            Service.signal(runtime, conid)
        await _until(broker.inside_propose.is_set, 'the first open reaches propose')
        raise RuntimeError('generation 1 crashed')
    return life


class TestTheOldGenerationAfterItsReplacementWasBuilt:
    def _replace_a_generation_mid_open(self, stage, broker):
        """Generation 1 crashes with an AMD open inside propose and an AAPL open queued; the
        service builds generation 2. Returns what was true once generation 2 was up, and what
        happened after the held proposal was released."""
        second_is_up = asyncio.Event()

        async def second_life(runtime):
            Service.strategy(runtime)
            second_is_up.set()
            await _park(runtime)

        service = Service(stage, broker, _crash_mid_open(broker, AMD, AAPL), second_life)
        seen = {}

        async def script():
            await asyncio.wait_for(second_is_up.wait(), BOUND_S)
            first, second = service.runtimes
            old, new = first.auto_executor, second.auto_executor
            generation = Service.strategy(first).ctx.deployment_generation
            seen.update(
                first=first, second=second, old=old, new=new,
                same_database=(old._duckdb_path == new._duckdb_path),
                old_worker_alive=old._worker.is_alive(),
                opened_before_release=list(broker.opened),
                old_authority=first._opening_authorized(NAME, generation),
                new_authority=second._opening_authorized(NAME, Service.strategy(second).ctx.deployment_generation))
            broker.release.set()
            await asyncio.to_thread(old._worker.join, BOUND_S)
            seen.update(old_worker_left=not old._worker.is_alive(), opened_by_old=broker.opened_by(old),
                        opened_by_new=broker.opened_by(new), held=dict(broker.broker))

        ended = service.run(script)
        assert ended.code == 0 and len(service.runtimes) == 2 and service.delays == [5]
        return seen

    def test_the_replacement_is_a_new_runtime_with_a_new_executor_on_the_same_database(self, stage, broker):
        seen = self._replace_a_generation_mid_open(stage, broker)
        assert seen['first'] is not seen['second'] and seen['old'] is not seen['new']
        assert seen['same_database'] is True
        assert seen['new_authority'] is True                      # the new generation is armed, as it should be
        # run()'s finally told the old executor to stop: it does not go on managing positions
        # beside the new one for ever. Once its queue is empty the worker leaves.
        assert seen['old_worker_left'] is True

    def test_today_the_old_executor_goes_on_working_beside_its_replacement(self, stage, broker):
        """Pinned by name, three facts of one run. When generation 2 is up the old worker is
        still inside its open: two executors on one attribution database. Nothing revoked the
        generation the dead runtime granted, and that answer is what lets its executor approve.
        Both of its orders - the one in flight and the one queued for the other instrument -
        reach the broker AFTER the replacement was built."""
        seen = self._replace_a_generation_mid_open(stage, broker)
        assert seen['old_worker_alive'] is True and seen['opened_before_release'] == []
        assert seen['old_authority'] is True
        assert seen['opened_by_old'] == [(AMD, 35.0), (AAPL, 12.0)]
        assert seen['opened_by_new'] == [] and seen['held'] == {AMD: 35.0, AAPL: 12.0}

    @pytest.mark.xfail(strict=True, reason=(
        'decision needed: 21 (an in-process restart builds a new executor beside one that was only '
        'told to stop: the old worker is not joined and goes on placing what it had queued)'))
    def test_after_a_generation_was_replaced_its_executor_places_nothing(self, stage, broker):
        seen = self._replace_a_generation_mid_open(stage, broker)
        assert seen['opened_by_old'] == []

    @pytest.mark.xfail(strict=True, reason=(
        'decision needed: 21 (a runtime whose run() ended still answers _opening_authorized True for '
        'the generations it granted)'))
    def test_after_a_generation_was_replaced_it_answers_no_authority_question_with_true(self, stage, broker):
        seen = self._replace_a_generation_mid_open(stage, broker)
        assert seen['old_authority'] is False


class TestOneSignalPerGenerationForOneInstrument:
    def _both_generations_open_the_same_instrument(self, stage, broker):
        """Generation 1 dies with its AMD open inside propose. Generation 2's executor - built
        after that intent was created - resolves it as 'never reached the broker', and its
        strategy signals AMD on the next bar. Then the held proposal is released."""
        second_opened = asyncio.Event()

        async def second_life(runtime):
            executor = runtime.auto_executor
            await _until(lambda: [intent['status'] for intent in executor.intents.all(
                strategy=NAME, conid=AMD, kind='OPEN')] == ['RESOLVED'], 'the stale open intent is resolved')
            Service.signal(runtime, AMD, NEXT_BAR)
            await _until(lambda: broker.opened_by(executor) == [(AMD, 35.0)], 'the new generation opens AMD')
            second_opened.set()
            await _park(runtime)

        service = Service(stage, broker, _crash_mid_open(broker, AMD), second_life)
        seen = {}

        async def script():
            await asyncio.wait_for(second_opened.wait(), BOUND_S)
            first, second = service.runtimes
            old, new = first.auto_executor, second.auto_executor
            (stale,) = new.intents.all(strategy=NAME, conid=AMD, kind='OPEN', active=False)[:1] or [None]
            seen.update(proof=(stale or {}).get('payload', {}).get('never_submitted_proof'))
            broker.release.set()
            await asyncio.to_thread(old._worker.join, BOUND_S)
            seen.update(opened_by_old=broker.opened_by(old), opened_by_new=broker.opened_by(new),
                        held=broker.broker.get(AMD))

        ended = service.run(script)
        assert ended.code == 0 and len(service.runtimes) == 2
        return seen

    def test_today_the_instrument_is_opened_twice(self, stage, broker):
        """Pinned by name: a single-lot strategy ends up with two lots of one instrument. The
        new executor's proof that the old intent was never submitted is about an earlier
        PROCESS; the earlier generation's worker is a thread of this one, and it was."""
        seen = self._both_generations_open_the_same_instrument(stage, broker)
        assert seen['proof'] == 'no proposal was ever created for it'
        assert seen['opened_by_new'] == [(AMD, 35.0)] and seen['opened_by_old'] == [(AMD, 35.0)]
        assert seen['held'] == 70.0

    @pytest.mark.xfail(strict=True, reason=(
        'decision needed: 21 (at most one executor may act on an attribution database; the in-process '
        'restart supplies a second one, so one BUY per generation can leave two opening orders)'))
    def test_one_buy_signal_per_generation_never_leaves_two_opening_orders_for_one_instrument(self, stage, broker):
        seen = self._both_generations_open_the_same_instrument(stage, broker)
        assert len(seen['opened_by_old']) + len(seen['opened_by_new']) <= 1
