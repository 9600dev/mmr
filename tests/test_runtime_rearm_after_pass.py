"""A PASS recorded after a disarmed load (owner decision 49, N13; the re-arming half of BUG-48).

    "Only enable or reload; the reconcile never arms by itself."

Under gauntlet enforcement an ``auto_execute`` strategy whose source has no
PASS is loaded DISARMED: it opens nothing and still closes what it holds.
Before the decision was built it stayed disarmed after its PASS was recorded,
until its entry or source changed or the service restarted: the loader returns
for an unchanged entry before it asks the gate, and ``enable`` asked the gate
only for a strategy that was armed already.

The rules, one section each:

1. ``enable_strategy`` and a reload that carries ``recheck_arming=True`` (the
   operator's reload: `mmr strategies reload` sends it, and with it the helper
   that runs that command) ask the gate FIRST. On a yes the deployment
   is replaced - retired, loaded again, armed, under a new generation. On a no
   nothing is retired: the same disarmed deployment goes on.
1a. A reload that does not carry the argument - the one a `strategies deploy`
   / `undeploy` of ANOTHER strategy confirms itself with - arms nothing.
2. The reconcile pass never arms it, however often it runs and whether or not
   it reads the file again.
3. A deployment disarmed for its MANIFEST is not re-examined by either act.

and the wire: ``recheck_arming`` is an optional argument of the reload RPC, at
trader_service and at strategy_service, sent only when it is True.

What an exit does through these acts is tests/test_runtime_rearm_exits.py.
"""
import argparse
import asyncio
from types import SimpleNamespace

import pytest

import trader.mmr_cli as mmr_cli
from test_runtime_authority_lifecycle import Service, _a_buy_computed_under
from test_runtime_gauntlet_enable import EVIDENCE, Deployment
from test_strategy_control_rpc import _port, _Runtime, _server
from trader.data.backtest_store import compute_strategy_hash
from trader.data.gauntlet_store import GauntletRecord, GauntletStore
from trader.messaging.clientserver import RPCClient, rpcmethod
from trader.messaging.strategy_service_api import StrategyServiceApi
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.trading.strategy import Strategy, StrategyState
from trader.trading.trading_runtime import Trader

NAME = 'review'


@pytest.fixture
def service(tmp_path, monkeypatch):
    monkeypatch.setenv('MMR_GAUNTLET_ENFORCE', '1')
    return Service(tmp_path)


@pytest.fixture
def deployment(tmp_path, monkeypatch):
    monkeypatch.setenv('MMR_GAUNTLET_ENFORCE', '1')
    return Deployment(tmp_path, monkeypatch)


def _record_the_pass(service):
    GauntletStore(service.database).record(GauntletRecord(
        strategy_name=NAME, module_path=str(service.module), class_name='V1',
        code_hash=compute_strategy_hash(str(service.module)), verdict='PASS'))


def _disarmed(service, **entry):
    """'review' asked to be armed, was loaded with no PASS and is RUNNING: it
    emits signals and may open nothing. Returns it with its generation."""
    service.write([service.entry(**entry)])
    runtime = service.start()
    assert runtime.enable_strategy(NAME) == StrategyState.RUNNING
    strategy = runtime.get_strategy(NAME)
    generation = strategy.ctx.deployment_generation
    assert strategy.ctx.auto_execute is False and not runtime._opening_authorized(NAME, generation)
    return runtime, strategy, generation


def _the_operators_reload(runtime):
    answer = asyncio.run(StrategyServiceApi(runtime).reload_strategies(recheck_arming=True))
    assert answer.is_success(), answer.error
    return answer


def _a_reload_without_the_argument(runtime):
    answer = asyncio.run(StrategyServiceApi(runtime).reload_strategies())
    assert answer.is_success(), answer.error
    return answer


def _enable(runtime):
    return runtime.enable_strategy(NAME)


ACTS = {'enable': _enable, 'the operator\'s reload': _the_operators_reload}


def _still_the_disarmed_deployment(runtime, strategy):
    assert runtime.get_strategy(NAME) is strategy, 'the same deployment object'
    assert strategy not in runtime._retired_strategies, 'nothing was retired'
    assert strategy.state == StrategyState.RUNNING and strategy.ctx.auto_execute is False
    assert not runtime._opening_authorized(NAME, strategy.ctx.deployment_generation)


def _armed_under_a_new_deployment(runtime, strategy, generation):
    current = runtime.get_strategy(NAME)
    assert current is not strategy and strategy in runtime._retired_strategies, 'replaced, not armed in place'
    assert current.ctx.auto_execute is True and current.state == StrategyState.RUNNING
    renewed = current.ctx.deployment_generation
    assert renewed and renewed != generation
    assert runtime._opening_authorized(NAME, renewed) and not runtime._opening_authorized(NAME, generation)
    return current, renewed


# ---------------------------------------------------------------------------
# 1. enable, and the operator's reload: the gate first, then a replacement.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('act', sorted(ACTS))
class TestEnableAndTheOperatorsReload:
    def test_with_the_pass_recorded_the_strategy_is_armed_under_a_new_deployment(self, service, act):
        runtime, strategy, generation = _disarmed(service)
        _record_the_pass(service)

        ACTS[act](runtime)

        current, renewed = _armed_under_a_new_deployment(runtime, strategy, generation)
        assert _a_buy_computed_under(runtime, current, renewed) != [], 'it opens'

    def test_a_buy_computed_under_the_disarmed_generation_does_not_ride_on_the_new_one(self, service, act):
        """Armed in place, a BUY the disarmed deployment had in flight would be
        admitted the moment the PASS was honoured."""
        runtime, strategy, generation = _disarmed(service)
        _record_the_pass(service)

        ACTS[act](runtime)

        assert _a_buy_computed_under(runtime, strategy, generation) == []
        current = runtime.get_strategy(NAME)
        assert _a_buy_computed_under(runtime, current, generation) == [], 'nor handed to the new deployment'

    def test_with_no_pass_the_same_deployment_goes_on_and_nothing_is_retired(self, service, act):
        runtime, strategy, generation = _disarmed(service)

        ACTS[act](runtime)

        _still_the_disarmed_deployment(runtime, strategy)
        if act != 'enable':                              # an enable grants a generation, as it always did
            assert strategy.ctx.deployment_generation == generation

    def test_with_no_pass_a_replacement_that_could_not_load_is_never_started(self, service, act, monkeypatch):
        """The gate is asked BEFORE anything is retired: with no PASS the load
        that would have failed is not begun, however often the act is repeated."""
        runtime, strategy, _ = _disarmed(service)

        def broken(name):
            raise RuntimeError('the replacement load fails')
        monkeypatch.setattr(runtime, '_load_enabled', broken)

        for _ in range(3):
            ACTS[act](runtime)

        _still_the_disarmed_deployment(runtime, strategy)
        assert runtime._load_retry_pending() == []

    def test_a_replacement_that_fails_after_a_yes_is_the_one_path_that_retires_it(self, service, act, monkeypatch):
        """As for every edit whose load fails: retired, and retried by the
        reconcile pass - which then loads it armed, the gate having its PASS."""
        runtime, strategy, generation = _disarmed(service)
        _record_the_pass(service)
        healthy = runtime._load_enabled

        def broken(name):
            raise RuntimeError('the replacement load fails')
        monkeypatch.setattr(runtime, '_load_enabled', broken)

        if act == 'enable':
            assert _enable(runtime) == StrategyState.ERROR
        else:
            _the_operators_reload(runtime)

        assert runtime.get_strategy(NAME) is None and strategy in runtime._retired_strategies
        assert not runtime._opening_authorized(NAME, generation)
        assert runtime._load_retry_pending() == [NAME]

        monkeypatch.setattr(runtime, '_load_enabled', healthy)
        runtime._reconcile_sync()
        current = runtime.get_strategy(NAME)
        assert current is not None and current.ctx.auto_execute is True


@pytest.mark.parametrize('act', ['enable', 'reload'])
@pytest.mark.parametrize('evidence', sorted(EVIDENCE))
def test_either_act_arms_exactly_when_the_evidence_is_a_pass_for_this_source_and_class(deployment, act, evidence):
    """The seven states of the gauntlet evidence, established AFTER the
    disarmed load. ``reload`` is what the operator's reload does with the
    entry: the loader, with ``recheck_arming``."""
    deployment.load()
    loaded = deployment.strategy
    assert loaded.ctx.auto_execute is False
    deployment.establish(evidence)

    if act == 'reload':
        deployment.load(recheck_arming=True)
        assert deployment.strategy.ctx.auto_execute is EVIDENCE[evidence]
    state = deployment.enable()

    assert state == StrategyState.RUNNING
    assert deployment.strategy.ctx.auto_execute is EVIDENCE[evidence]
    assert deployment.may_open() is EVIDENCE[evidence]
    if EVIDENCE[evidence]:
        assert deployment.strategy is not loaded and loaded in deployment.runtime._retired_strategies
    elif evidence != 'a PASS for the source as it was before an edit':     # an edit is a new deployment anyway
        assert deployment.strategy is loaded and loaded not in deployment.runtime._retired_strategies


def test_why_a_deployment_is_disarmed_is_recorded_with_it(deployment):
    deployment.load()
    assert deployment.strategy._disarmed_for == 'gauntlet'
    deployment.record()
    deployment.load(recheck_arming=True)
    assert deployment.strategy.ctx.auto_execute is True and deployment.strategy._disarmed_for is None


def test_the_loader_does_not_re_examine_unless_it_is_told_to(deployment):
    """``load_strategy`` as the reconcile pass and the service's start call it."""
    deployment.load()
    loaded = deployment.strategy
    deployment.record()
    deployment.load()
    deployment.load(recheck_arming=False)
    assert deployment.strategy is loaded and loaded.ctx.auto_execute is False


# ---------------------------------------------------------------------------
# 1 (the feed). An enable that replaced the deployment subscribes the
# replacement in the same act, as the reload does.
# ---------------------------------------------------------------------------

def _passes_run_on(runtime):
    """Every reconcile pass from here on, with the deployment it found."""
    passes = []
    the_pass = runtime._reconcile_sync

    def recorded():
        passes.append(runtime.get_strategy(NAME))
        return the_pass()
    runtime._reconcile_sync = recorded
    return passes


def _the_enable_endpoint(runtime):
    return asyncio.run(StrategyServiceApi(runtime).enable_strategy(NAME))


class TestTheEnableEndpointSubscribesWhatItReplaced:
    """Retiring a deployment takes it out of every subscriber list and only a
    reconcile pass subscribes what replaced it. The reload endpoint has always
    run that pass; the enable endpoint runs it when - and only when - its
    enable replaced the deployment, so that the strategy's own code is handed
    the next bar and not the first one after the service's 30-second pass.
    (With real instruments and a holding: tests/test_runtime_rearm_exits.py.)"""

    def test_an_enable_that_replaced_the_deployment_runs_one_pass_after_the_replacement_is_loaded(self, service):
        runtime, strategy, generation = _disarmed(service)
        _record_the_pass(service)
        passes = _passes_run_on(runtime)

        answer = _the_enable_endpoint(runtime)

        assert answer.is_success() and answer.obj == StrategyState.RUNNING, answer.error
        current, _ = _armed_under_a_new_deployment(runtime, strategy, generation)
        assert passes == [current], 'one pass, and it found the replacement'

    @pytest.mark.parametrize('why', ['no PASS', 'disarmed for its manifest', 'never asked to be armed',
                                     'armed already'])
    def test_an_enable_that_replaced_nothing_runs_no_pass(self, service, why):
        if why == 'no PASS':
            runtime, strategy, _ = _disarmed(service)
        elif why == 'disarmed for its manifest':
            _record_the_pass(service)
            runtime, strategy, _ = _disarmed(service, manifest={'direction': 'short'})
        elif why == 'never asked to be armed':
            _record_the_pass(service)
            runtime, strategy, _ = _disarmed(service, auto_execute=False)
        else:
            _record_the_pass(service)
            service.write([service.entry()])
            runtime = service.start()
            strategy = runtime.get_strategy(NAME)
            assert strategy.ctx.auto_execute is True
        passes = _passes_run_on(runtime)

        answer = _the_enable_endpoint(runtime)

        assert answer.is_success() and answer.obj == StrategyState.RUNNING, answer.error
        assert runtime.get_strategy(NAME) is strategy and passes == []

    def test_a_replacement_that_failed_to_load_is_answered_at_once_and_retried_by_the_services_own_pass(
            self, service, monkeypatch):
        """Nothing is there to subscribe. A pass run here would also be the
        retry of the load - a second worker start inside the same call."""
        runtime, strategy, _ = _disarmed(service)
        _record_the_pass(service)

        def broken(name):
            raise RuntimeError('the replacement load fails')
        monkeypatch.setattr(runtime, '_load_enabled', broken)
        passes = _passes_run_on(runtime)

        answer = _the_enable_endpoint(runtime)

        assert not answer.is_success() and 'could not be enabled' in str(answer.error)
        assert runtime.get_strategy(NAME) is None and strategy in runtime._retired_strategies
        assert passes == [] and runtime._load_retry_pending() == [NAME]
        assert runtime._load_failures[NAME]['attempts'] == 1

    def test_the_runtimes_own_enable_runs_no_pass(self, service):
        """``StrategyRuntime.enable_strategy`` holds the deployment lock, and a
        disable waits on that lock: the pass (trader RPCs) is the endpoint's,
        after the lock is released."""
        runtime, strategy, generation = _disarmed(service)
        _record_the_pass(service)
        passes = _passes_run_on(runtime)

        assert runtime.enable_strategy(NAME) == StrategyState.RUNNING

        _armed_under_a_new_deployment(runtime, strategy, generation)
        assert passes == []

    def test_another_deployment_is_another_object(self):
        """The endpoint compares the deployment it found with the one under the
        name afterwards by ``!=``. That is "another object" for as long as a
        Strategy defines no equality of its own."""
        assert Strategy.__eq__ is object.__eq__ and Strategy.__ne__ is object.__ne__

    def test_a_pass_that_raises_is_the_calls_failure_and_the_replacement_stays_armed(self, service):
        """As for the reload endpoint. The service's own pass is the retry."""
        runtime, strategy, generation = _disarmed(service)
        _record_the_pass(service)

        def a_pass_that_raises():
            raise RuntimeError('the pass could not finish')
        runtime._reconcile_sync = a_pass_that_raises

        answer = _the_enable_endpoint(runtime)

        assert not answer.is_success() and 'the pass could not finish' in str(answer.error)
        _armed_under_a_new_deployment(runtime, strategy, generation)


# ---------------------------------------------------------------------------
# 1a. The reload a deploy / undeploy confirms itself with arms nothing.
# ---------------------------------------------------------------------------

class TestAReloadThatDoesNotCarryTheArgument:
    def test_deploying_another_strategy_does_not_arm_this_one(self, service):
        runtime, strategy, generation = _disarmed(service)
        _record_the_pass(service)
        service.write([service.entry(), service.entry(name='another', auto_execute=False)])

        _a_reload_without_the_argument(runtime)

        assert runtime.get_strategy('another') is not None, 'the deploy itself was applied'
        _still_the_disarmed_deployment(runtime, strategy)
        assert strategy.ctx.deployment_generation == generation

    @pytest.mark.parametrize('sent', [None, False, 0, 1, 'true', 'True', [True]], ids=repr)
    def test_only_the_value_true_is_the_operators_reload(self, service, sent):
        runtime, strategy, generation = _disarmed(service)
        _record_the_pass(service)

        answer = asyncio.run(StrategyServiceApi(runtime).reload_strategies(recheck_arming=sent))

        assert answer.is_success()
        _still_the_disarmed_deployment(runtime, strategy)
        assert strategy.ctx.deployment_generation == generation

    @pytest.mark.parametrize('present', [True, False])
    def test_the_acknowledgment_of_a_deploy_or_an_undeploy_sends_no_argument(self, present, capsys):
        sent = []

        def reload_strategies(*args, **kwargs):
            sent.append((args, kwargs))
            listed = [SimpleNamespace(name='another', deployment_generation='g')] if present else []
            return SimpleNamespace(is_success=lambda: True, warnings=[], obj=listed)

        assert mmr_cli._ack_strategy_config(SimpleNamespace(reload_strategies=reload_strategies), 'another', present)
        assert sent == [((), {})]


# ---------------------------------------------------------------------------
# The CLI: `strategies reload` is the operator's reload; the acknowledgment of
# a deploy / undeploy is not.
# ---------------------------------------------------------------------------

class _SdkOver:
    """The SDK's ``reload_strategies`` as the CLI calls it, answered by the
    real endpoint of a real runtime; what it was called with is kept."""

    def __init__(self, runtime):
        self.runtime, self.sent = runtime, []

    def reload_strategies(self, *args, **keywords):
        self.sent.append((args, keywords))
        return asyncio.run(StrategyServiceApi(self.runtime).reload_strategies(*args, **keywords))


def _strategies_reload(sdk):
    mmr_cli._handle_strategies(sdk, argparse.Namespace(strat_action='reload'))


class TestTheCli:
    def test_strategies_reload_says_that_it_is_the_operators(self, capsys, monkeypatch):
        monkeypatch.setattr(mmr_cli, '_json_mode', False)
        sent = []

        def reload_strategies(*args, **keywords):
            sent.append((args, keywords))
            return SimpleNamespace(is_success=lambda: True, warnings=[], obj=[])

        _strategies_reload(SimpleNamespace(reload_strategies=reload_strategies))

        assert sent == [((), {'recheck_arming': True})]
        assert 'Strategies reloaded' in capsys.readouterr().out

    def test_strategies_reload_arms_a_strategy_whose_pass_was_recorded_after_its_disarmed_load(
            self, service, capsys, monkeypatch):
        monkeypatch.setattr(mmr_cli, '_json_mode', False)
        runtime, strategy, generation = _disarmed(service)
        _record_the_pass(service)

        _strategies_reload(_SdkOver(runtime))

        _armed_under_a_new_deployment(runtime, strategy, generation)
        assert 'Strategies reloaded' in capsys.readouterr().out

    def test_strategies_reload_with_no_pass_leaves_the_disarmed_deployment_as_it_is(
            self, service, capsys, monkeypatch):
        monkeypatch.setattr(mmr_cli, '_json_mode', False)
        runtime, strategy, generation = _disarmed(service)

        _strategies_reload(_SdkOver(runtime))

        _still_the_disarmed_deployment(runtime, strategy)
        assert strategy.ctx.deployment_generation == generation

    def test_the_acknowledgment_of_a_deploy_of_another_strategy_arms_nothing(self, service, capsys, monkeypatch):
        """`strategies deploy another`, after the PASS of 'review' arrived."""
        monkeypatch.setattr(mmr_cli, '_json_mode', False)
        runtime, strategy, generation = _disarmed(service)
        _record_the_pass(service)
        service.write([service.entry(), service.entry(name='another', auto_execute=False)])
        sdk = _SdkOver(runtime)

        assert mmr_cli._ack_strategy_config(sdk, 'another', present=True)

        assert sdk.sent == [((), {})]
        _still_the_disarmed_deployment(runtime, strategy)
        assert strategy.ctx.deployment_generation == generation

    def test_a_service_that_does_not_know_the_argument_is_printed_as_the_failed_reload_it_is(
            self, capsys, monkeypatch):
        monkeypatch.setattr(mmr_cli, '_json_mode', False)
        monkeypatch.setattr(mmr_cli, '_exit_code', mmr_cli._exit_code, raising=False)
        refusal = "reload_strategies() got an unexpected keyword argument 'recheck_arming'"

        _strategies_reload(SimpleNamespace(
            reload_strategies=lambda **keywords: SimpleNamespace(is_success=lambda: False, error=refusal)))

        printed = ' '.join(capsys.readouterr().out.split())
        assert 'Reload failed' in printed and 'recheck_arming' in printed and 'Strategies reloaded' not in printed


# ---------------------------------------------------------------------------
# 2. The reconcile pass never arms it.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('passes', [1, 2, 3, 4, 5])
@pytest.mark.parametrize('the_file', ['is not touched', 'is written again before every pass'])
def test_no_number_of_reconcile_passes_arms_it_and_the_operators_reload_then_does(service, passes, the_file):
    runtime, strategy, generation = _disarmed(service)
    _record_the_pass(service)

    for _ in range(passes):
        if the_file != 'is not touched':
            service.write([service.entry()])             # a new timestamp: the pass runs the loader again
        runtime._reconcile_sync()
        _still_the_disarmed_deployment(runtime, strategy)
        assert strategy.ctx.deployment_generation == generation

    _the_operators_reload(runtime)
    _armed_under_a_new_deployment(runtime, strategy, generation)


def test_a_restart_of_the_service_arms_it_as_it_always_did(service):
    """Control: a start is a first load, and a first load asks the gate."""
    _disarmed(service)
    _record_the_pass(service)
    restarted = service.start()
    assert restarted.get_strategy(NAME).ctx.auto_execute is True


# ---------------------------------------------------------------------------
# 3. Disarmed for its manifest: not re-examined.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('act', sorted(ACTS))
def test_a_deployment_disarmed_for_its_manifest_is_left_as_it_is(service, act):
    _record_the_pass(service)                            # the PASS is there; the manifest is what disarms
    runtime, strategy, generation = _disarmed(service, manifest={'direction': 'short'})
    assert strategy._disarmed_for == 'manifest'

    ACTS[act](runtime)

    _still_the_disarmed_deployment(runtime, strategy)
    if act != 'enable':
        assert strategy.ctx.deployment_generation == generation


@pytest.mark.parametrize('act', sorted(ACTS))
def test_an_entry_that_never_asked_to_be_armed_is_left_as_it_is(service, act):
    _record_the_pass(service)
    runtime, strategy, _ = _disarmed(service, auto_execute=False)
    ACTS[act](runtime)
    _still_the_disarmed_deployment(runtime, strategy)


# ---------------------------------------------------------------------------
# The wire: an optional argument, sent only when it is True.
# ---------------------------------------------------------------------------

class _RecordingRuntime(_Runtime):
    """strategy_service's runtime as the reload endpoint uses it."""

    def __init__(self):
        super().__init__(callback=None)
        self.loads = []

    def config_loader(self, filename, **keywords):
        assert filename == self.strategy_config_file
        self.loads.append(keywords)

    def _read_positions(self):
        self.callbacks += 1


def _through_both_services(runtime, strategy_api=StrategyServiceApi):
    """A caller of trader_service, trader_service's forwarder and
    strategy_service, each behind a real RPC socket."""
    trader_port, strategy_port = _port(), _port()
    bridge = RPCClient(zmq_server_port=strategy_port, timeout=2)
    caller = RPCClient(zmq_server_port=trader_port, timeout=3)
    trader = Trader.__new__(Trader)
    trader.zmq_strategy_client = bridge
    return trader_port, strategy_port, bridge, caller, trader, strategy_api(runtime)


def _call(runtime, call, strategy_api=StrategyServiceApi):
    trader_port, strategy_port, bridge, caller, trader, api = _through_both_services(runtime, strategy_api)
    with _server(TraderServiceApi(trader), trader_port), _server(api, strategy_port):
        for client in (bridge, caller):
            asyncio.run(client.connect())
        try:
            return call(caller)
        finally:
            for client in (bridge, caller):
                client.close()


def _sdk_over(client):
    sdk = MMR.__new__(MMR)
    sdk._client = client
    return sdk


class TestTheReloadRpc:
    def test_the_operators_reload_reaches_the_loader_with_the_argument(self):
        runtime = _RecordingRuntime()
        answer = _call(runtime, lambda caller: _sdk_over(caller).reload_strategies(recheck_arming=True))
        assert answer.is_success(), answer.error
        assert runtime.loads == [{'recheck_arming': True}]

    @pytest.mark.parametrize('keywords', [{}, {'recheck_arming': False}], ids=['nothing said', 'False'])
    def test_every_other_reload_reaches_the_loader_as_the_call_it_always_was(self, keywords):
        runtime = _RecordingRuntime()
        answer = _call(runtime, lambda caller: _sdk_over(caller).reload_strategies(**keywords))
        assert answer.is_success(), answer.error
        assert runtime.loads == [{}]

    def test_the_sdk_sends_the_keyword_only_when_it_is_true(self):
        sent = []

        class Client:
            is_setup = True

            def rpc(self, **options):
                return SimpleNamespace(reload_strategies=lambda *args, **kwargs: sent.append((args, kwargs)))

        sdk = _sdk_over(Client())
        sdk.reload_strategies()
        sdk.reload_strategies(recheck_arming=False)
        sdk.reload_strategies(recheck_arming=True)
        assert sent == [((), {}), ((), {}), ((), {'recheck_arming': True})]

    def test_a_loader_that_takes_the_file_alone_still_serves_every_reload_but_the_operators(self):
        """The three stubs of the suite that take ``config_loader(path)``."""
        runtime = _Runtime(callback=None)
        runtime._read_positions = lambda: None
        assert asyncio.run(StrategyServiceApi(runtime).reload_strategies()).is_success()
        assert asyncio.run(StrategyServiceApi(runtime).reload_strategies(recheck_arming=False)).is_success()

    def test_a_strategy_service_that_does_not_know_the_argument_answers_a_failure_and_reloads_nothing(self):
        """Service first: a newer caller against an older strategy_service is
        told that the reload failed - never that it happened."""
        class AsItWas(StrategyServiceApi):
            @rpcmethod
            async def reload_strategies(self):               # the endpoint before the argument existed
                return await StrategyServiceApi.reload_strategies(self)

        runtime = _RecordingRuntime()
        answer = _call(runtime, lambda caller: _sdk_over(caller).reload_strategies(recheck_arming=True), AsItWas)

        assert not answer.is_success() and 'recheck_arming' in str(answer.error)
        assert runtime.loads == [] and runtime.callbacks == 0

        answer = _call(runtime, lambda caller: _sdk_over(caller).reload_strategies(), AsItWas)
        assert answer.is_success() and runtime.loads == [{}]
