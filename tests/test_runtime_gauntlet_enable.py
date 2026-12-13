"""'No hash, no live' at every entry point of the strategy runtime (gap register G37).

Under ``MMR_GAUNTLET_ENFORCE=1`` an ``auto_execute`` strategy may hold opening
authority only if the exact (source SHA-256, class) has a PASS in the gauntlet
store. The LOAD-time check was tested. These were not:

* ``enable_strategy`` re-checks the gauntlet for the source that is on disk NOW.
  Removing that branch, making the refusal a no-op, or letting a strategy with
  no source path through passed 1,000-1,355 tests;
* the fail-closed branches: a store that raises, a source that cannot be hashed
  and a missing store path all refuse to arm;
* ``StrategyServiceApi.enable_strategy`` reports a refused enable as a failure.

The matrix below is exhaustive over the three entry points (load, reload,
enable) and seven states of the gauntlet evidence. Real ``StrategyRuntime``, real
``GauntletStore`` over a temporary DuckDB, real hashing of a real source file.

Two ``xfail(strict)`` regressions are what is left of BUG-48: a PASS recorded
after a disarmed load never re-arms without a restart (decision N13), and every
spelling of the switch other than the exact string ``1`` leaves enforcement off
(decision 13c). Both are policy and are the owner's to decide; their markers
say so. The third part of BUG-48 - that the log then called a switch that was
set 'unset' - is fixed: the line names the value the switch holds
(tests/test_runtime_gauntlet_switch_text.py).

An enable that FAILED - refused by the gauntlet, or its worker could not start -
is answered ERROR, and it must also leave nothing behind for a restart or a
reload to carry out later (``TestAnEnableThatFailedIsNotCarriedOutLater``). The
in-process half of the same rule, and what is stored for a disable, are in
tests/test_runtime_authority_lifecycle.py.
"""
import asyncio
import logging

import pytest

import trader.data.backtest_store as backtest_store
import trader.strategy.callback_worker as callback_worker_module
from review.test_review_strategy_contract import _make_runtime, _write_strategy
from trader.data.backtest_store import compute_strategy_hash
from trader.data.gauntlet_store import GauntletRecord, GauntletStore
from trader.messaging.strategy_service_api import StrategyServiceApi
from trader.strategy.callback_worker import CallbackWorkerError
from trader.trading.strategy import StrategyState

_SOURCE = '''
from trader.trading.strategy import Strategy

class V1(Strategy):
    THRESHOLD = 20
    def on_prices(self, prices):
        return None

class Sibling(Strategy):
    def on_prices(self, prices):
        return None
'''


class Deployment:
    """One auto_execute strategy, its source file and the gauntlet store beside it."""
    NAME = 'armed'

    def __init__(self, tmp_path, monkeypatch):
        self.monkeypatch = monkeypatch
        self.strategies = tmp_path / 'strategies'
        self.module = _write_strategy(self.strategies, 'armed', _SOURCE)
        self.runtime = _make_runtime(tmp_path, self.strategies)
        self.runtime.duckdb_path = str(tmp_path / 'runtime.duckdb')
        self.arguments = dict(name=self.NAME, bar_size_str='1 min', conids=[], universe=None,
                              historical_days_prior=0, module=str(self.module), class_name='V1',
                              description='', auto_execute=True, params={'THRESHOLD': 5})

    def enforce(self, value='1'):
        self.monkeypatch.setenv('MMR_GAUNTLET_ENFORCE', value)

    def record(self, verdict='PASS', class_name='V1'):
        GauntletStore(self.runtime.duckdb_path).record(GauntletRecord(
            strategy_name=self.NAME, module_path=str(self.module), class_name=class_name,
            code_hash=compute_strategy_hash(str(self.module)), verdict=verdict))

    def edit_source(self):
        self.module.write_text(self.module.read_text() + '\n# edited after the gauntlet ran\n')

    def load(self, **changes):
        self.runtime.load_strategy(**{**self.arguments, **changes})
        return self.strategy

    @property
    def strategy(self):
        return self.runtime.get_strategy(self.NAME)

    def enable(self):
        return self.runtime.enable_strategy(self.NAME)

    def may_open(self):
        strategy = self.strategy
        return bool(strategy is not None and self.runtime._opening_authorized(
            self.NAME, strategy.ctx.deployment_generation))

    # -- the gauntlet evidence a check can meet -----------------------------

    def establish(self, evidence):
        if evidence == 'a PASS for this exact source and class':
            self.record()
        elif evidence == 'no record at all':
            pass
        elif evidence == 'a FAIL for this exact source and class':
            self.record(verdict='FAIL')
        elif evidence == 'a PASS for a sibling class in the same file':
            self.record(class_name='Sibling')
        elif evidence == 'a PASS for the source as it was before an edit':
            self.record()
            self.edit_source()
        elif evidence == 'a store that cannot be read':
            def unreadable(store, code_hash, class_name=None):
                raise OSError('gauntlet store is locked')
            self.monkeypatch.setattr(GauntletStore, 'has_pass', unreadable)
        elif evidence == 'a source that cannot be hashed':
            self.monkeypatch.setattr(backtest_store, 'compute_strategy_hash', lambda path: '')
        else:                                                       # pragma: no cover
            raise AssertionError(evidence)


EVIDENCE = {
    'a PASS for this exact source and class': True,
    'no record at all': False,
    'a FAIL for this exact source and class': False,
    'a PASS for a sibling class in the same file': False,
    'a PASS for the source as it was before an edit': False,
    'a store that cannot be read': False,
    'a source that cannot be hashed': False,
}
ENTRY_POINTS = ['load', 'reload', 'enable']


@pytest.fixture
def deployment(tmp_path, monkeypatch):
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    return Deployment(tmp_path, monkeypatch)


def _through(deployment, entry_point, evidence):
    """Bring the strategy to ``entry_point`` with ``evidence`` in force under
    enforcement, then ask for it to be enabled."""
    if entry_point == 'load':
        deployment.enforce()
        deployment.establish(evidence)
        deployment.load()
    elif entry_point == 'reload':
        deployment.load()                                # loaded and armed before enforcement was on
        assert deployment.enable() == StrategyState.RUNNING and deployment.may_open()
        deployment.enforce()
        deployment.establish(evidence)
        deployment.load(params={'THRESHOLD': 6})         # an edited entry: a new deployment
    else:
        deployment.load()
        assert deployment.strategy.ctx.auto_execute is True
        deployment.enforce()
        deployment.establish(evidence)
    return deployment.enable()


class TestNoPassNoArmingAtEveryEntryPoint:
    @pytest.mark.parametrize('entry_point', ENTRY_POINTS)
    @pytest.mark.parametrize('evidence', sorted(EVIDENCE))
    def test_opening_authority_needs_a_pass_for_the_exact_source_and_class(self, deployment, entry_point, evidence):
        state = _through(deployment, entry_point, evidence)
        assert deployment.may_open() is EVIDENCE[evidence], (entry_point, evidence, state)
        if EVIDENCE[evidence]:
            assert state == StrategyState.RUNNING and deployment.strategy.ctx.auto_execute is True

    @pytest.mark.parametrize('evidence', sorted(name for name, armed in EVIDENCE.items() if not armed))
    def test_a_refused_enable_answers_error(self, deployment, evidence):
        assert _through(deployment, 'enable', evidence) == StrategyState.ERROR

    @pytest.mark.parametrize('entry_point', ['load', 'reload'])
    @pytest.mark.parametrize('evidence', sorted(name for name, armed in EVIDENCE.items() if not armed))
    def test_a_refused_load_keeps_the_strategy_but_disarmed(self, deployment, entry_point, evidence):
        """Loaded, so the executor can still close what it holds; never armed."""
        state = _through(deployment, entry_point, evidence)
        assert deployment.strategy is not None and deployment.strategy.ctx.auto_execute is False
        assert state == StrategyState.RUNNING

    def test_no_store_path_refuses_to_arm(self, deployment):
        deployment.enforce()
        deployment.record()
        assert deployment.runtime._gauntlet_allows_arming(deployment.NAME, str(deployment.module), 'V1') is True
        stored = deployment.runtime.duckdb_path
        deployment.runtime.duckdb_path = ''
        try:
            allowed = deployment.runtime._gauntlet_allows_arming(deployment.NAME, str(deployment.module), 'V1')
        finally:
            deployment.runtime.duckdb_path = stored
        assert allowed is False

    def test_a_source_file_that_is_gone_refuses_to_arm(self, deployment, tmp_path):
        deployment.enforce()
        deployment.record()
        assert deployment.runtime._gauntlet_allows_arming(
            deployment.NAME, str(tmp_path / 'strategies' / 'deleted.py'), 'V1') is False


class TestEnableRechecksTheSourceThatIsOnDiskNow:
    def test_an_edit_after_the_pass_takes_the_authority_the_strategy_had(self, deployment):
        deployment.enforce()
        deployment.record()
        deployment.load()
        assert deployment.enable() == StrategyState.RUNNING
        generation = deployment.strategy.ctx.deployment_generation
        assert deployment.runtime._opening_authorized(deployment.NAME, generation)

        deployment.edit_source()                         # reconcile has not run yet
        assert deployment.enable() == StrategyState.ERROR

        assert not deployment.runtime._opening_authorized(deployment.NAME, generation)
        assert not deployment.may_open()
        assert deployment.NAME not in deployment.runtime._deployment_generations

    def test_a_strategy_with_no_source_path_cannot_be_enabled_armed(self, deployment):
        deployment.enforce()
        deployment.record()
        deployment.load()
        deployment.strategy._source_path = ''
        assert deployment.enable() == StrategyState.ERROR
        assert not deployment.may_open()

    def test_the_gate_is_about_arming_only(self, deployment):
        """A strategy that is not auto_execute needs no PASS to run - and cannot open."""
        deployment.enforce()
        deployment.load(auto_execute=False)
        assert deployment.enable() == StrategyState.RUNNING
        assert not deployment.may_open()

    def test_without_enforcement_the_strategy_arms_and_the_log_says_why(self, deployment, caplog):
        with caplog.at_level(logging.WARNING):
            deployment.load()
            assert deployment.enable() == StrategyState.RUNNING
        assert deployment.may_open()
        assert 'has no gauntlet PASS' in caplog.text and 'arming anyway' in caplog.text

    def test_an_unknown_strategy_is_an_error(self, deployment):
        assert deployment.runtime.enable_strategy('nobody') == StrategyState.ERROR


class TestTheRpcReportsARefusedEnable:
    def test_a_refused_enable_is_a_failure(self, deployment):
        deployment.load()
        deployment.enforce()                             # no PASS was ever recorded
        answer = asyncio.run(StrategyServiceApi(deployment.runtime).enable_strategy(deployment.NAME))
        assert not answer.is_success()
        assert 'could not be enabled' in str(answer.error)
        assert not deployment.may_open()

    def test_an_allowed_enable_is_a_success_carrying_the_state(self, deployment):
        deployment.enforce()
        deployment.record()
        deployment.load()
        answer = asyncio.run(StrategyServiceApi(deployment.runtime).enable_strategy(deployment.NAME))
        assert answer.is_success() and answer.obj == StrategyState.RUNNING
        assert deployment.may_open()

    def test_an_unknown_strategy_is_a_failure(self, deployment):
        answer = asyncio.run(StrategyServiceApi(deployment.runtime).enable_strategy('nobody'))
        assert not answer.is_success()


class TestTheRpcAsksTheRuntimeWhateverStateTheStrategyIsIn:
    """``mmr strategies enable`` on a strategy that is already RUNNING is not a
    no-op the RPC may answer by itself: between two reconcile passes it is how
    an operator finds out that the source was edited after its PASS, and it is
    what takes the strategy's authority away when it was. The answer is the
    runtime's, for the gauntlet evidence in force NOW."""

    ALREADY = ['installed', 'running', 'disabled']

    @pytest.mark.parametrize('already', ALREADY)
    @pytest.mark.parametrize('evidence', sorted(EVIDENCE))
    def test_the_answer_is_the_gauntlets_for_the_evidence_in_force_now(self, deployment, already, evidence):
        deployment.load()                                # armed, before enforcement was switched on
        if already != 'installed':
            assert deployment.enable() == StrategyState.RUNNING and deployment.may_open()
        if already == 'disabled':
            assert deployment.runtime.disable_strategy(deployment.NAME) == StrategyState.DISABLED
        deployment.enforce()
        deployment.establish(evidence)

        answer = asyncio.run(StrategyServiceApi(deployment.runtime).enable_strategy(deployment.NAME))

        assert answer.is_success() is EVIDENCE[evidence], f'{already}, {evidence}: {answer}'
        assert deployment.may_open() is EVIDENCE[evidence]
        if EVIDENCE[evidence]:
            assert answer.obj == StrategyState.RUNNING

    def test_a_running_strategy_edited_after_its_pass_is_refused_and_loses_the_authority_it_had(self, deployment):
        """The same fact as one sequence: PASS, load, enable, edit, enable again."""
        deployment.enforce()
        deployment.record()
        deployment.load()
        api = StrategyServiceApi(deployment.runtime)
        assert asyncio.run(api.enable_strategy(deployment.NAME)).is_success() and deployment.may_open()
        generation = deployment.strategy.ctx.deployment_generation

        deployment.edit_source()                         # reconcile has not run yet

        answer = asyncio.run(api.enable_strategy(deployment.NAME))
        assert not answer.is_success()
        assert not deployment.runtime._opening_authorized(deployment.NAME, generation)
        assert not deployment.may_open()


class _Worker:
    """Stands in for the child process. ``refuse`` makes its start fail."""
    refuse = False

    def __init__(self, *, context, initial_state, **_):
        self._context, self._state = context, int(initial_state)
        self.pid, self.failed, self.stopped = 4242, False, False

    def start(self):
        pass

    def wait_ready(self):
        if type(self).refuse:
            raise CallbackWorkerError('ImportError: strategy source no longer imports')
        return dict(effective_params=dict(self._context.params), effective_config_hash='c' * 64,
                    state=self._state)

    def stop(self):
        self.stopped = True


class TestAWorkerThatCannotStartAtEnable:
    def test_the_strategy_is_left_in_error_with_no_authority(self, deployment, monkeypatch):
        monkeypatch.setattr(_Worker, 'refuse', False)
        monkeypatch.setattr(callback_worker_module, 'StrategyCallbackWorker', _Worker)
        deployment.runtime._isolate_callbacks = True
        deployment.load()
        assert deployment.enable() == StrategyState.RUNNING and deployment.may_open()
        deployment.runtime.disable_strategy(deployment.NAME)

        monkeypatch.setattr(_Worker, 'refuse', True)
        assert deployment.enable() == StrategyState.ERROR

        assert deployment.strategy.state == StrategyState.ERROR
        assert not deployment.may_open()
        assert deployment.NAME not in deployment.runtime._callback_workers


# ---------------------------------------------------------------------------
# An enable that failed is not stored.
# ---------------------------------------------------------------------------
#
# The class above says what a failed enable leaves behind in THIS process. What
# it leaves in the store was pinned by nothing: a runtime that stores the enable
# before the worker is known to have started, or before the gauntlet has
# answered, passed every test - and then the next restart of the service, or
# the next edit of the entry, carries out the enable the operator was told had
# failed. The strategy runs, armed, and may open.
#
# "Nothing stored" is checked by what reads the store, not by reading the table:
# a restart (a new runtime over the same files and the same trading database)
# and a reload of an edited entry in the same process, each after whatever had
# stopped the enable is out of the way.

def _a_restart_of(deployment):
    """A new strategy service over the same strategies directory and the same
    trading database, loading the same entry: what follows a crash or a deploy."""
    runtime = _make_runtime(deployment.strategies.parent, deployment.strategies)
    runtime.duckdb_path = deployment.runtime.duckdb_path
    if getattr(deployment.runtime, '_isolate_callbacks', False):
        runtime._isolate_callbacks = True
    runtime.load_strategy(**deployment.arguments)
    return runtime


def _what_reads_the_store(deployment, afterwards):
    """(the deployment now loaded, whether it may open) after a restart or after
    a reload of the edited entry."""
    if afterwards == 'a restart':
        runtime = _a_restart_of(deployment)
    else:
        deployment.load(params={'THRESHOLD': 6})
        runtime = deployment.runtime
    strategy = runtime.get_strategy(deployment.NAME)
    assert strategy is not None, 'the deployment did not load'
    return strategy, runtime._opening_authorized(deployment.NAME, strategy.ctx.deployment_generation)


PREVIOUSLY = {'nobody had enabled or disabled it': StrategyState.INSTALLED,
              'the operator had disabled it': StrategyState.DISABLED}
AFTERWARDS = ['a restart', 'an edit of its entry']


class TestAnEnableThatFailedIsNotCarriedOutLater:
    @pytest.fixture
    def child_processes(self, deployment, monkeypatch):
        """The process-isolated runtime, with a child that starts when asked to."""
        monkeypatch.setattr(_Worker, 'refuse', False)
        monkeypatch.setattr(callback_worker_module, 'StrategyCallbackWorker', _Worker)
        deployment.runtime._isolate_callbacks = True
        return deployment

    def _as_it_was(self, deployment, previously):
        deployment.load()
        if previously == 'the operator had disabled it':
            assert deployment.enable() == StrategyState.RUNNING and deployment.may_open()
            assert deployment.runtime.disable_strategy(deployment.NAME) == StrategyState.DISABLED
        assert deployment.strategy.state == PREVIOUSLY[previously]

    @pytest.mark.parametrize('afterwards', AFTERWARDS)
    @pytest.mark.parametrize('previously', sorted(PREVIOUSLY))
    def test_an_enable_whose_worker_could_not_start(self, child_processes, monkeypatch, previously, afterwards):
        deployment = child_processes
        self._as_it_was(deployment, previously)

        monkeypatch.setattr(_Worker, 'refuse', True)
        answer = asyncio.run(StrategyServiceApi(deployment.runtime).enable_strategy(deployment.NAME))
        assert not answer.is_success(), 'the operator was told it failed'
        assert deployment.strategy.state == StrategyState.ERROR and not deployment.may_open()
        monkeypatch.setattr(_Worker, 'refuse', False)    # the child can start again; nobody asks it to

        strategy, reopened = _what_reads_the_store(deployment, afterwards)

        assert strategy.ctx.auto_execute is True, 'armed: only its state keeps it from opening'
        assert strategy.state == PREVIOUSLY[previously] and not reopened, (
            f'{previously}, then an enable failed because its worker could not start; after {afterwards} '
            f'the strategy is {strategy.state.name}, authorized to open: {reopened}')

    @pytest.mark.parametrize('afterwards', AFTERWARDS)
    @pytest.mark.parametrize('previously', sorted(PREVIOUSLY))
    def test_an_enable_the_gauntlet_refused(self, deployment, previously, afterwards):
        """Refused for want of a PASS. The gauntlet is then run and passes - which
        arms the strategy, and is not the operator enabling it."""
        self._as_it_was(deployment, previously)          # armed, before enforcement was switched on

        deployment.enforce()
        answer = asyncio.run(StrategyServiceApi(deployment.runtime).enable_strategy(deployment.NAME))
        assert not answer.is_success(), 'the operator was told it failed'
        assert deployment.strategy.state == PREVIOUSLY[previously] and not deployment.may_open()
        deployment.record()                              # a PASS for this exact source and class

        strategy, reopened = _what_reads_the_store(deployment, afterwards)

        assert strategy.ctx.auto_execute is True, 'armed: the PASS is there now'
        assert strategy.state == PREVIOUSLY[previously] and not reopened, (
            f'{previously}, then an enable was refused by the gauntlet; after {afterwards} the strategy is '
            f'{strategy.state.name}, authorized to open: {reopened}')

    @pytest.mark.parametrize('afterwards', AFTERWARDS)
    def test_control_the_same_enable_when_it_succeeds_is_carried_out(self, child_processes, afterwards):
        deployment = child_processes
        deployment.load()
        answer = asyncio.run(StrategyServiceApi(deployment.runtime).enable_strategy(deployment.NAME))
        assert answer.is_success() and answer.obj == StrategyState.RUNNING

        strategy, reopened = _what_reads_the_store(deployment, afterwards)

        assert strategy.state == StrategyState.RUNNING and reopened

    @pytest.mark.parametrize('afterwards', AFTERWARDS)
    def test_a_disable_given_after_an_enable_that_failed_is_stored(self, child_processes, monkeypatch, afterwards):
        """The strategy was running; its child died and could not be started
        again (the second enable answers ERROR). The store still says ENABLED,
        from the first. The operator's disable has to replace that - a disable
        stored only for a RUNNING strategy would leave it, and the strategy
        would be started by whatever reads the store next."""
        deployment = child_processes
        deployment.load()
        assert deployment.enable() == StrategyState.RUNNING and deployment.may_open()
        monkeypatch.setattr(_Worker, 'refuse', True)
        assert deployment.enable() == StrategyState.ERROR and deployment.strategy.state == StrategyState.ERROR

        assert deployment.runtime.disable_strategy(deployment.NAME) == StrategyState.DISABLED
        monkeypatch.setattr(_Worker, 'refuse', False)    # by now its child could start again

        strategy, reopened = _what_reads_the_store(deployment, afterwards)

        assert strategy.state == StrategyState.DISABLED and not reopened, (
            f'disabled after an enable that failed; after {afterwards} the strategy is {strategy.state.name}, '
            f'authorized to open: {reopened}')


# ---------------------------------------------------------------------------
# BUG-48
# ---------------------------------------------------------------------------

class TestBug48:
    @pytest.mark.xfail(strict=True, reason=(
        'decision needed: N13 (re-arming after a late gauntlet PASS; the rest of BUG-48) - under enforcement '
        'a PASS recorded after a disarmed load never re-arms: the unchanged-fingerprint early return precedes '
        'the gauntlet check and enable consults it only when auto_execute is already True'))
    def test_a_pass_recorded_after_a_disarmed_load_arms_the_strategy(self, deployment):
        deployment.enforce()
        deployment.load()
        assert deployment.strategy.ctx.auto_execute is False, 'correctly disarmed: no PASS yet'
        deployment.record()
        assert deployment.runtime._gauntlet_allows_arming(deployment.NAME, str(deployment.module), 'V1')

        deployment.load()                                # what `mmr strategies reload` does
        assert deployment.enable() == StrategyState.RUNNING

        assert deployment.may_open()

    OTHER_SPELLINGS = ['true', 'TRUE', 'yes', 'on', '1 ', ' 1', 'enforce']

    @pytest.mark.xfail(strict=True, reason=(
        'decision needed: 13c (the spellings of MMR_GAUNTLET_ENFORCE; the rest of BUG-48) - the switch '
        "enforces only for the exact string '1'; any other spelling arms a strategy that has no PASS"))
    @pytest.mark.parametrize('value', OTHER_SPELLINGS)
    def test_a_switch_that_is_set_is_never_read_as_off(self, deployment, value):
        """Enforce, or refuse to load: a set switch must not arm a strategy with no PASS."""
        deployment.enforce(value)
        deployment.load()
        assert deployment.strategy is None or deployment.strategy.ctx.auto_execute is False

    @pytest.mark.parametrize('value', OTHER_SPELLINGS)
    def test_the_log_does_not_call_a_set_switch_unset(self, deployment, value, caplog):
        deployment.enforce(value)
        with caplog.at_level(logging.WARNING):
            deployment.load()
        assert 'MMR_GAUNTLET_ENFORCE unset' not in caplog.text

    @pytest.mark.parametrize('value', ['', '0'])
    def test_control_an_unset_or_zero_switch_is_off(self, deployment, value):
        deployment.enforce(value)
        deployment.load()
        assert deployment.strategy.ctx.auto_execute is True

    def test_control_the_exact_string_one_enforces(self, deployment, caplog):
        deployment.enforce('1')
        with caplog.at_level(logging.ERROR):
            deployment.load()
        assert deployment.strategy.ctx.auto_execute is False
        assert 'refusing to arm' in caplog.text
