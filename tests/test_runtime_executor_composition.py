"""The executor the strategy service builds, and what it is handed with every signal.

Two seams sit between a strategy's ``Signal`` and the order path, and until this
file neither was executed by a test (gap register G34, G35):

* ``StrategyRuntime.connect()`` is the composition root. It decides whether the
  ``AutoExecutor`` believes it is trading paper or live - a live executor refuses
  every open until ``MMR_AUTO_EXECUTE_LIVE=1`` - and which authority check stands
  between a queued BUY and a proposal. Hard-coding ``paper_trading=True`` there,
  inverting the mode, or handing the executor ``lambda *a: True`` passed the
  whole suite.
* ``StrategyRuntime._submit_auto_execution`` flattens the signal and the
  deployment into the ``SignalWork`` the executor decides on. The loader tests
  stopped at the context and the executor tests started from a hand-built
  ``SignalWork``; eight fields could be replaced by constants in between.

Everything here runs the real constructor, the real ``connect()``, the real
loader, the real hand-off and a real ``AutoExecutor`` over temporary databases.
Only the three network-facing constructors (RPC client, RPC server, message bus)
and the broker SDK are stand-ins. No socket is opened and nothing is placed.
"""
import ast
import asyncio
import datetime as dt
import logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest
import yaml
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import Contract

import trader.strategy.signal_handoff as handoff_module
import trader.strategy.strategy_runtime as runtime_module
import trader.trading.signal_codec as codec_module
from review.test_review_strategy_contract import FakeResult, LifecycleSDK, _write_strategy
from trader.objects import Action, BarSize
from trader.strategy.auto_executor import AutoExecutor, SignalWork
from trader.strategy.signal_handoff import build_signal_work
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.strategy import Signal, Strategy, StrategyContext, StrategyState

# 10:39 in Sydney on a Monday: inside the ASX regular session, so the executor's
# session rule has nothing to say about the opens below.
BAR = pd.Timestamp('2026-07-06 00:39:00', tz='UTC')

_STRATEGY_SOURCE = '''
from trader.trading.strategy import Strategy

class Watcher(Strategy):
    THRESHOLD = 20
    def on_prices(self, prices):
        return None
'''


class TwoListingSDK(LifecycleSDK):
    """The review harness's broker fake, for more than one instrument and owner.

    ``LifecycleSDK`` resolves one listing and books every fill to conId 1111 under
    one owner name. A hand-off test that cannot tell two instruments or two
    strategies apart cannot see a signal executed on the wrong one.
    """
    LISTINGS = {1111: ('WDS', 'ASX', 'AUD'), 2222: ('BHP', 'ASX', 'AUD'), 3333: ('CSL', 'ASX', 'AUD')}

    def resolve(self, symbol, **kwargs):
        for conid, (ticker, venue, currency) in self.LISTINGS.items():
            if symbol in (conid, ticker):
                return [SimpleNamespace(symbol=ticker, exchange=venue, primaryExchange=venue,
                                        currency=currency, secType='STK', conId=conid)]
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


def _runtime_arguments(tmp_path, **overrides):
    """Every constructor argument of the service, pointed at temporary files."""
    values = dict(
        ib_server_address='127.0.0.1', ib_server_port=7497, strategy_runtime_ib_client_id=7,
        duckdb_path=str(tmp_path / 'trading.duckdb'), universe_library='Universes',
        zmq_pubsub_server_address='tcp://127.0.0.1', zmq_pubsub_server_port=1,
        zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=1,
        zmq_strategy_rpc_server_address='tcp://127.0.0.1', zmq_strategy_rpc_server_port=1,
        zmq_messagebus_server_address='tcp://127.0.0.1', zmq_messagebus_server_port=1,
        strategies_directory=str(tmp_path / 'strategies'),
        strategy_config_file=str(tmp_path / 'strategy_runtime.yaml'),
        history_duckdb_path=str(tmp_path / 'history.duckdb'),
        # Strategy code in-process: these tests are about the parent side of the
        # hand-off, and no child process is needed to reach it.
        strategy_isolate_callbacks=False)
    values.update(overrides)
    return values


@pytest.fixture
def service(tmp_path, monkeypatch):
    """Build a StrategyRuntime with its real constructor and run its real connect()."""
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.delenv('MMR_AUTO_EXECUTE_LIVE', raising=False)
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '0')
    monkeypatch.setattr(AutoExecutor, '_now_utc', lambda self: (BAR + pd.Timedelta(seconds=70)).to_pydatetime())
    for name in ('RPCClient', 'RPCServer', 'MessageBusClient'):
        monkeypatch.setattr(runtime_module, name, MagicMock())
    built = []

    def build(**overrides):
        runtime = StrategyRuntime(**_runtime_arguments(tmp_path, **overrides))
        built.append(runtime)
        runtime.connect()
        return runtime

    yield build
    for runtime in built:
        runtime._history_pool.shutdown(wait=False)
        # connect() opened the executor's intent journal (a SQLite file under
        # tmp_path); a runtime whose connect() failed has no executor.
        journal = getattr(getattr(getattr(runtime, 'auto_executor', None), 'intents', None), 'journal', None)
        if journal is not None:
            journal.close()


def _wire_broker(runtime, monkeypatch):
    """Give the connected executor a broker to talk to and keep it on this thread."""
    sdk = TwoListingSDK()
    executor = runtime.auto_executor
    executor._sdk_factory = lambda: sdk
    executor.cooldown_seconds = 0
    monkeypatch.setattr(executor, 'start', lambda: None)
    return executor, sdk


def _deploy(runtime, tmp_path, name='watcher', **overrides):
    module = _write_strategy(tmp_path / 'strategies', 'watcher', _STRATEGY_SOURCE)
    arguments = dict(name=name, bar_size_str='1 min', conids=[1111, 2222, 3333], universe=None,
                     historical_days_prior=0, module=str(module), class_name='Watcher', description='',
                     auto_execute=True, params={'THRESHOLD': 5})
    arguments.update(overrides)
    runtime.load_strategy(**arguments)
    strategy = runtime.get_strategy(name)
    assert strategy is not None, runtime._load_failures
    return strategy


def _run_queued(executor):
    """What the executor's worker thread does with the next queued item."""
    work = executor._queue.get(timeout=1)
    assert isinstance(work, SignalWork)
    executor._process_signal(work)
    return work


def _decisions(executor):
    return executor.state.db.execute(
        'SELECT conid, action, decision, reason FROM auto_exec_bar_log ORDER BY bar_ts, conid', fetch='all')


def _buy(**fields):
    values = dict(source_name='strategy-family-name', action=Action.BUY, probability=0.6, risk=0.4, quantity=10)
    values.update(fields)
    return Signal(**values)


# ---------------------------------------------------------------------------
# G34: connect() tells the executor whether it is trading live, and gives it the
# runtime's own authority check.
# ---------------------------------------------------------------------------

MODES_THAT_ARE_NOT_PAPER = ['live', 'Live', 'LIVE', 'Paper', 'PAPER', ' paper', 'paper ', 'papertrading',
                            'sim', 'p', '', None]


class TestConnectBuildsTheExecutor:
    def test_a_paper_service_builds_a_paper_executor(self, service):
        runtime = service(trading_mode='paper')
        assert isinstance(runtime.auto_executor, AutoExecutor)
        assert runtime.auto_executor.paper_trading is True

    @pytest.mark.parametrize('mode', MODES_THAT_ARE_NOT_PAPER)
    def test_any_other_mode_builds_an_executor_that_needs_the_live_arm(self, service, mode):
        """A live executor refuses every open until MMR_AUTO_EXECUTE_LIVE=1. The
        permissive answer is given for exactly one spelling; a misspelt or missing
        mode lands on the side that needs the second arm."""
        runtime = service(trading_mode=mode)
        assert runtime.auto_executor.paper_trading is False

    @pytest.mark.parametrize('mode', ['paper', 'live'])
    def test_the_executor_is_given_the_runtimes_own_authority_check(self, service, mode):
        runtime = service(trading_mode=mode)
        assert runtime.auto_executor.authority_check == runtime._opening_authorized

    def test_the_executor_shares_the_services_trading_database_and_event_store(self, service):
        runtime = service(trading_mode='paper')
        assert runtime.auto_executor._duckdb_path == runtime.duckdb_path
        assert runtime.auto_executor.event_store is runtime.event_store

    def test_the_default_mode_of_a_directly_constructed_runtime_is_paper(self, service):
        """Recorded, not endorsed: the constructor's own default is the permissive
        value (the Container always supplies the mode from trader.yaml)."""
        runtime = service()
        assert runtime.trading_mode == 'paper'
        assert runtime.auto_executor.paper_trading is True


class TestALiveServiceNeedsTheSecondArm:
    """The same fact, stated as what reaches the broker rather than as an attribute."""

    def _offer_a_buy(self, service, tmp_path, monkeypatch, mode):
        runtime = service(trading_mode=mode)
        executor, sdk = _wire_broker(runtime, monkeypatch)
        strategy = _deploy(runtime, tmp_path)
        assert runtime.enable_strategy('watcher') == StrategyState.RUNNING
        runtime._submit_auto_execution(strategy, 1111, _buy(), BAR)
        _run_queued(executor)
        return executor, sdk

    @pytest.mark.parametrize('mode', ['live', 'Paper', ''])
    def test_an_unarmed_live_service_proposes_nothing(self, service, tmp_path, monkeypatch, mode):
        executor, sdk = self._offer_a_buy(service, tmp_path, monkeypatch, mode)
        assert sdk.propose_calls == [] and sdk.approve_calls == []
        (conid, action, decision, reason), = _decisions(executor)
        assert (conid, action, decision) == (1111, 'BUY', 'skip')
        assert 'live auto-execute not armed' in reason

    def test_an_armed_live_service_opens(self, service, tmp_path, monkeypatch):
        monkeypatch.setenv('MMR_AUTO_EXECUTE_LIVE', '1')
        executor, sdk = self._offer_a_buy(service, tmp_path, monkeypatch, 'live')
        assert [call['action'] for call in sdk.propose_calls] == ['BUY']
        assert len(sdk.approve_calls) == 1

    def test_a_paper_service_opens_without_the_arm(self, service, tmp_path, monkeypatch):
        executor, sdk = self._offer_a_buy(service, tmp_path, monkeypatch, 'paper')
        assert [call['action'] for call in sdk.propose_calls] == ['BUY']
        assert sdk.propose_calls[0]['symbol'] == 'WDS'
        assert len(sdk.approve_calls) == 1


class TestTheBuiltExecutorAsksTheRuntimeForAuthority:
    """A queued BUY is executed only under the deployment generation that is current
    when the executor reaches it - decided by the runtime, not by the executor."""

    def _armed(self, service, tmp_path, monkeypatch):
        runtime = service(trading_mode='paper')
        executor, sdk = _wire_broker(runtime, monkeypatch)
        strategy = _deploy(runtime, tmp_path)
        assert runtime.enable_strategy('watcher') == StrategyState.RUNNING
        return runtime, executor, sdk, strategy

    def test_a_buy_under_the_current_generation_opens(self, service, tmp_path, monkeypatch):
        runtime, executor, sdk, strategy = self._armed(service, tmp_path, monkeypatch)
        runtime._submit_auto_execution(strategy, 2222, _buy(), BAR)
        work = _run_queued(executor)
        assert work.deployment_generation == strategy.ctx.deployment_generation != ''
        assert [(call['symbol'], call['action']) for call in sdk.propose_calls] == [('BHP', 'BUY')]

    def test_a_buy_queued_before_a_disable_is_refused(self, service, tmp_path, monkeypatch):
        runtime, executor, sdk, strategy = self._armed(service, tmp_path, monkeypatch)
        runtime._submit_auto_execution(strategy, 2222, _buy(), BAR)        # queued, not yet executed
        assert runtime.disable_strategy('watcher') == StrategyState.DISABLED
        _run_queued(executor)
        assert sdk.propose_calls == []
        (conid, action, decision, reason), = _decisions(executor)
        assert (conid, action, decision, reason) == (2222, 'BUY', 'refused', 'deployment authority revoked')

    def test_a_buy_queued_before_a_reenable_is_refused(self, service, tmp_path, monkeypatch):
        """Disable then enable grants a NEW generation; work queued under the old
        one must not ride on the new one."""
        runtime, executor, sdk, strategy = self._armed(service, tmp_path, monkeypatch)
        runtime._submit_auto_execution(strategy, 2222, _buy(), BAR)
        runtime.disable_strategy('watcher')
        assert runtime.enable_strategy('watcher') == StrategyState.RUNNING
        _run_queued(executor)
        assert sdk.propose_calls == []
        assert _decisions(executor)[0][2:] == ('refused', 'deployment authority revoked')

    def test_a_buy_queued_before_a_disarm_is_refused(self, service, tmp_path, monkeypatch):
        runtime, executor, sdk, strategy = self._armed(service, tmp_path, monkeypatch)
        runtime._submit_auto_execution(strategy, 2222, _buy(), BAR)
        strategy.ctx.auto_execute = False            # the generation is unchanged; the arm is gone
        _run_queued(executor)
        assert sdk.propose_calls == []
        assert _decisions(executor)[0][2:] == ('refused', 'deployment authority revoked')

    def test_a_buy_queued_before_the_strategy_failed_is_refused(self, service, tmp_path, monkeypatch):
        runtime, executor, sdk, strategy = self._armed(service, tmp_path, monkeypatch)
        runtime._submit_auto_execution(strategy, 2222, _buy(), BAR)
        strategy.state = StrategyState.ERROR         # generation and arm unchanged; not RUNNING
        _run_queued(executor)
        assert sdk.propose_calls == []
        assert _decisions(executor)[0][2:] == ('refused', 'deployment authority revoked')


class TestOpeningAuthorityIsAFourPartConjunction:
    """generation is current AND the strategy is loaded AND RUNNING AND armed."""

    @pytest.fixture
    def armed(self, service, tmp_path):
        runtime = service(trading_mode='paper')
        strategy = _deploy(runtime, tmp_path)
        assert runtime.enable_strategy('watcher') == StrategyState.RUNNING
        return runtime, strategy

    def test_all_four_hold(self, armed):
        runtime, strategy = armed
        assert runtime._opening_authorized('watcher', strategy.ctx.deployment_generation) is True

    @pytest.mark.parametrize('state', [state for state in StrategyState if state != StrategyState.RUNNING])
    def test_no_authority_in_any_state_but_running(self, armed, state):
        runtime, strategy = armed
        strategy.state = state
        assert runtime._opening_authorized('watcher', strategy.ctx.deployment_generation) is False

    def test_no_authority_when_disarmed(self, armed):
        runtime, strategy = armed
        strategy.ctx.auto_execute = False
        assert runtime._opening_authorized('watcher', strategy.ctx.deployment_generation) is False

    @pytest.mark.parametrize('generation', ['', '0' * 32, None])
    def test_no_authority_for_another_generation(self, armed, generation):
        runtime, strategy = armed
        assert runtime._opening_authorized('watcher', generation) is False

    def test_no_authority_for_another_strategys_generation(self, armed, tmp_path):
        runtime, strategy = armed
        other = _deploy(runtime, tmp_path, name='second')
        assert runtime.enable_strategy('second') == StrategyState.RUNNING
        assert runtime._opening_authorized('second', other.ctx.deployment_generation) is True
        assert runtime._opening_authorized('second', strategy.ctx.deployment_generation) is False
        assert runtime._opening_authorized('watcher', other.ctx.deployment_generation) is False

    def test_no_authority_once_the_strategy_is_gone(self, armed):
        runtime, strategy = armed
        generation = strategy.ctx.deployment_generation
        runtime.strategy_implementations.remove(strategy)
        assert runtime._opening_authorized('watcher', generation) is False


# ---------------------------------------------------------------------------
# G35: what the executor is handed with a signal.
# ---------------------------------------------------------------------------

def _captured_work(context_fields, state, signal, conid=2222, bar=BAR):
    """One signal through the real ``_submit_auto_execution`` of a bare runtime."""
    captured = []
    runtime = StrategyRuntime.__new__(StrategyRuntime)
    runtime.auto_executor = SimpleNamespace(submit_signal=captured.append)
    values = dict(name='mapped', bar_size=BarSize.Mins5, conids=[1111, 2222], universe=None,
                  historical_days_prior=0, paper_only=False, storage=None, universe_accessor=None,
                  logger=logging, auto_execute=True, deployment_generation='g' * 32)
    values.update(context_fields)
    strategy = Strategy()
    strategy.install(StrategyContext(**values))
    strategy.state = state
    runtime._submit_auto_execution(strategy, conid, signal, bar)
    work, = captured
    return work


class TestWhatTheExecutorIsHanded:
    def test_every_field_of_a_fully_specified_deployment(self):
        work = _captured_work(
            dict(paper_only=True, pyramid_max_adds=2, trade_amount=2000.0,
                 manifest_allowed_conids=[1111], manifest_direction='long',
                 manifest_max_opens_per_day=3, manifest_max_opens_per_hour=1,
                 params={'SESSION_TZ': 'Australia/Sydney'}),
            StrategyState.RUNNING,
            _buy(probability=0.37, risk=0.81, quantity=7, close_by_time=dt.time(15, 45), max_hold_bars=12))
        assert work == SignalWork(
            strategy_name='mapped', conid=2222, action=Action.BUY,
            bar_ts=BAR.tz_convert('Australia/Sydney'), bar_size_seconds=300.0,
            probability=0.37, risk=0.81, quantity=7.0, trade_amount=2000.0,
            auto_execute=True, paper_only=True, state_running=True,
            close_by_time=dt.time(15, 45), max_hold_bars=12, pyramid_max_adds=2,
            deployment_generation='g' * 32,
            manifest_allowed_conids=[1111], manifest_direction='long',
            manifest_max_opens_per_day=3, manifest_max_opens_per_hour=1)
        assert str(work.bar_ts.tz) == 'Australia/Sydney'

    def test_every_field_of_a_bare_deployment(self):
        """No manifest, no fixed notional, no pyramiding, no exit rule: the executor
        must read 'not declared', never a value."""
        work = _captured_work(dict(auto_execute=False, deployment_generation=''), StrategyState.RUNNING,
                              Signal('x', Action.SELL, 0.5, 0.25))
        assert work == SignalWork(
            strategy_name='mapped', conid=2222, action=Action.SELL,
            bar_ts=BAR.tz_convert('America/New_York'), bar_size_seconds=300.0,
            probability=0.5, risk=0.25, quantity=0.0, trade_amount=0.0,
            auto_execute=False, paper_only=False, state_running=True,
            close_by_time=None, max_hold_bars=None, pyramid_max_adds=0, deployment_generation='',
            manifest_allowed_conids=None, manifest_direction=None,
            manifest_max_opens_per_day=None, manifest_max_opens_per_hour=None)

    @pytest.mark.parametrize('state', list(StrategyState))
    def test_running_is_reported_for_the_running_state_only(self, state):
        work = _captured_work({}, state, _buy())
        assert work.state_running is (state == StrategyState.RUNNING)

    @pytest.mark.parametrize('paper_only', [True, False])
    def test_paper_only_is_the_deployments(self, paper_only):
        assert _captured_work(dict(paper_only=paper_only), StrategyState.RUNNING, _buy()).paper_only is paper_only

    @pytest.mark.parametrize('auto_execute', [True, False])
    def test_the_arm_is_the_deployments(self, auto_execute):
        work = _captured_work(dict(auto_execute=auto_execute), StrategyState.RUNNING, _buy())
        assert work.auto_execute is auto_execute

    @pytest.mark.parametrize('trade_amount', [0.0, 2000.0, 1888.5])
    def test_the_fixed_notional_is_the_deployments(self, trade_amount):
        work = _captured_work(dict(trade_amount=trade_amount, pyramid_max_adds=7), StrategyState.RUNNING, _buy())
        assert work.trade_amount == trade_amount and work.pyramid_max_adds == 7

    def test_probability_and_risk_are_not_interchanged(self):
        work = _captured_work({}, StrategyState.RUNNING, _buy(probability=0.9, risk=0.1))
        assert (work.probability, work.risk) == (0.9, 0.1)

    @pytest.mark.parametrize('max_hold_bars, close_by_time', [(None, None), (1, None), (20, dt.time(15, 45)),
                                                             (None, dt.time(0, 0))])
    def test_the_exit_rule_is_the_signals(self, max_hold_bars, close_by_time):
        work = _captured_work({}, StrategyState.RUNNING,
                              _buy(max_hold_bars=max_hold_bars, close_by_time=close_by_time))
        assert work.max_hold_bars == max_hold_bars and work.close_by_time == close_by_time

    def test_the_manifest_envelope_is_the_deployments_and_not_the_dispatch_conid(self):
        """The bar came from 2222; the declared tradeable set is {1111, 3333}."""
        work = _captured_work(dict(conids=[1111, 2222, 3333], manifest_allowed_conids=[1111, 3333],
                                   manifest_max_opens_per_day=4, manifest_max_opens_per_hour=2),
                              StrategyState.RUNNING, _buy(), conid=2222)
        assert work.conid == 2222
        assert work.manifest_allowed_conids == [1111, 3333]
        assert (work.manifest_max_opens_per_day, work.manifest_max_opens_per_hour) == (4, 2)

    def test_an_empty_allowed_list_is_not_read_as_no_manifest(self):
        """[] means 'nothing is tradeable'; None means 'no envelope declared'."""
        work = _captured_work(dict(manifest_allowed_conids=[]), StrategyState.RUNNING, _buy())
        assert work.manifest_allowed_conids == []

    def test_the_executor_gets_its_own_copy_of_the_allowed_list(self):
        allowed = [1111]
        work = _captured_work(dict(manifest_allowed_conids=allowed), StrategyState.RUNNING, _buy())
        assert work.manifest_allowed_conids == allowed and work.manifest_allowed_conids is not allowed

    def test_the_signal_is_addressed_to_the_dispatch_conid_whatever_the_signal_says(self):
        work = _captured_work({}, StrategyState.RUNNING, _buy(conid=999999), conid=1111)
        assert work.conid == 1111

    def test_the_order_is_attributed_to_the_deployment_not_to_the_signals_source_name(self):
        work = _captured_work(dict(name='deployed_name'), StrategyState.RUNNING, _buy(source_name='other'))
        assert work.strategy_name == 'deployed_name'

    # Seconds per bar, written out by hand. This is the denominator of the
    # executor's stale-bar gate and the interval its session rule adds to the bar.
    INTERVALS = {
        BarSize.Secs1: 1.0, BarSize.Secs5: 5.0, BarSize.Secs10: 10.0, BarSize.Secs15: 15.0,
        BarSize.Secs30: 30.0, BarSize.Mins1: 60.0, BarSize.Mins2: 120.0, BarSize.Mins3: 180.0,
        BarSize.Mins5: 300.0, BarSize.Mins10: 600.0, BarSize.Mins15: 900.0, BarSize.Mins20: 1200.0,
        BarSize.Mins30: 1800.0, BarSize.Hours1: 3600.0, BarSize.Hours2: 7200.0, BarSize.Hours3: 10800.0,
        BarSize.Hours4: 14400.0, BarSize.Hours8: 28800.0, BarSize.Days1: 86400.0, BarSize.Weeks1: 604800.0,
    }

    @pytest.mark.parametrize('bar_size', list(INTERVALS))
    def test_the_bar_interval_of_every_supported_bar_size(self, bar_size):
        work = _captured_work(dict(bar_size=bar_size), StrategyState.RUNNING, _buy())
        assert work.bar_size_seconds == self.INTERVALS[bar_size]

    def test_every_bar_size_is_in_the_interval_table_or_is_the_month(self):
        assert set(BarSize) - set(self.INTERVALS) == {BarSize.Months1}

    @pytest.mark.filterwarnings('ignore::Warning')
    def test_a_month_is_never_given_a_plausible_interval(self):
        """A month has no fixed length. Its pandas alias is '1MS', which
        ``pd.Timedelta`` reads as one MILLISECOND today (and warns that it will stop
        doing so). Monthly bars are refused at load; what matters here is that the
        hand-off cannot make one look like a real intraday interval."""
        work = _captured_work(dict(bar_size=BarSize.Months1), StrategyState.RUNNING, _buy())
        assert 0.0 <= work.bar_size_seconds < 1.0

    def test_an_interval_that_cannot_be_converted_is_unknown_not_guessed(self, monkeypatch):
        def unavailable(bar_size):
            raise ValueError('no frequency for this bar size')
        monkeypatch.setattr(BarSize, 'to_pandas_freq', unavailable)
        work = _captured_work({}, StrategyState.RUNNING, _buy())
        assert work.bar_size_seconds == 0.0

    @pytest.mark.parametrize('session_tz, expected', [
        (None, 'America/New_York'), ('Australia/Sydney', 'Australia/Sydney'), ('Asia/Hong_Kong', 'Asia/Hong_Kong')])
    def test_the_bar_is_stamped_on_the_deployments_session_clock(self, session_tz, expected):
        params = {} if session_tz is None else {'SESSION_TZ': session_tz}
        work = _captured_work(dict(params=params), StrategyState.RUNNING, _buy())
        assert work.bar_ts == BAR and str(work.bar_ts.tz) == expected

    def test_a_naive_live_bar_is_a_utc_instant(self):
        work = _captured_work({}, StrategyState.RUNNING, _buy(), bar=BAR.tz_localize(None))
        assert work.bar_ts == BAR

    def test_a_strategy_with_no_context_can_arm_nothing(self):
        captured = []
        runtime = StrategyRuntime.__new__(StrategyRuntime)
        runtime.auto_executor = SimpleNamespace(submit_signal=captured.append)
        runtime._submit_auto_execution(Strategy(), 1111, _buy(), BAR)
        work, = captured
        assert work == SignalWork(
            strategy_name='unknown', conid=1111, action=Action.BUY,
            bar_ts=BAR.tz_convert('America/New_York'), bar_size_seconds=60.0,
            probability=0.6, risk=0.4, quantity=10.0, state_running=False)
        assert work.auto_execute is False and work.deployment_generation == ''


# ---------------------------------------------------------------------------
# G35, end to end: the loader, the hand-off and the executor's gates, connected.
# ---------------------------------------------------------------------------

class TestTheHandOffFeedsTheExecutorsGates:
    @pytest.fixture
    def stack(self, service, tmp_path, monkeypatch):
        def build(trading_mode='paper', paper_trading=False, **deployment):
            runtime = service(trading_mode=trading_mode, paper_trading=paper_trading)
            executor, sdk = _wire_broker(runtime, monkeypatch)
            strategy = _deploy(runtime, tmp_path, **deployment)
            assert runtime.enable_strategy('watcher') == StrategyState.RUNNING
            return runtime, executor, sdk, strategy
        return build

    def test_a_declared_manifest_refuses_an_open_on_a_watched_instrument_it_does_not_list(self, stack):
        runtime, executor, sdk, strategy = stack(manifest={'allowed_conids': [2222], 'direction': 'long'})
        assert strategy.ctx.auto_execute is True and strategy.ctx.manifest_allowed_conids == [2222]
        runtime._submit_auto_execution(strategy, 1111, _buy(), BAR)
        _run_queued(executor)
        assert sdk.propose_calls == []
        (conid, action, decision, reason), = _decisions(executor)
        assert (conid, action, decision) == (1111, 'BUY', 'refused')
        assert reason == 'manifest: conId 1111 not in allowed_conids [2222]'

    def test_the_same_manifest_lets_the_listed_instrument_open(self, stack):
        runtime, executor, sdk, strategy = stack(manifest={'allowed_conids': [2222], 'direction': 'long'})
        runtime._submit_auto_execution(strategy, 2222, _buy(), BAR)
        _run_queued(executor)
        assert [(call['symbol'], call['action']) for call in sdk.propose_calls] == [('BHP', 'BUY')]

    def test_a_declared_daily_cap_refuses_the_open_after_the_last_one_it_allows(self, stack):
        runtime, executor, sdk, strategy = stack(manifest={'max_opening_orders_per_day': 1})
        runtime._submit_auto_execution(strategy, 1111, _buy(), BAR)
        _run_queued(executor)
        runtime._submit_auto_execution(strategy, 2222, _buy(), BAR + pd.Timedelta(minutes=1))
        _run_queued(executor)
        assert [call['symbol'] for call in sdk.propose_calls] == ['WDS']
        refusal = [row for row in _decisions(executor) if row[0] == 2222]
        assert refusal and refusal[0][2] == 'refused'
        assert refusal[0][3].startswith('manifest: max_opening_orders_per_day 1 reached')

    def test_the_deployments_fixed_notional_sizes_the_open(self, stack):
        runtime, executor, sdk, strategy = stack(trade_amount=2000.0)
        runtime._submit_auto_execution(strategy, 3333, _buy(quantity=0), BAR)
        _run_queued(executor)
        call, = sdk.propose_calls
        assert (call['symbol'], call['quantity'], call['amount']) == ('CSL', None, 2000.0)

    def test_without_a_fixed_notional_the_sizer_is_asked(self, stack):
        runtime, executor, sdk, strategy = stack()
        runtime._submit_auto_execution(strategy, 3333, _buy(quantity=0, probability=0.37), BAR)
        _run_queued(executor)
        call, = sdk.propose_calls
        assert (call['quantity'], call['amount'], call['confidence']) == (None, None, 0.37)

    def test_a_paper_only_strategy_cannot_open_through_a_live_executor(self, stack, monkeypatch):
        """The load-time gate reads ``paper_trading``, the executor reads
        ``trading_mode``; nothing makes the two agree. With the load gate open the
        executor's own paper_only gate is all that stands behind it."""
        monkeypatch.setenv('MMR_AUTO_EXECUTE_LIVE', '1')
        runtime, executor, sdk, strategy = stack(trading_mode='live', paper_trading=True, paper_only=True)
        assert strategy.ctx.paper_only is True and executor.paper_trading is False
        runtime._submit_auto_execution(strategy, 1111, _buy(), BAR)
        _run_queued(executor)
        assert sdk.propose_calls == []
        assert _decisions(executor)[0][2:] == ('skip', 'paper_only strategy in live trading mode')

    def test_a_strategy_that_is_not_paper_only_opens_through_the_same_live_executor(self, stack, monkeypatch):
        monkeypatch.setenv('MMR_AUTO_EXECUTE_LIVE', '1')
        runtime, executor, sdk, strategy = stack(trading_mode='live', paper_trading=True)
        runtime._submit_auto_execution(strategy, 1111, _buy(), BAR)
        _run_queued(executor)
        assert [call['action'] for call in sdk.propose_calls] == ['BUY']

    @pytest.mark.parametrize('state', [StrategyState.WAITING_HISTORICAL_DATA, StrategyState.DISABLED,
                                       StrategyState.ERROR, StrategyState.INSTALLED])
    def test_a_buy_from_a_strategy_that_is_not_running_is_skipped_by_the_executor(self, stack, state):
        runtime, executor, sdk, strategy = stack()
        strategy.state = state
        runtime._submit_auto_execution(strategy, 1111, _buy(), BAR)
        _run_queued(executor)
        assert sdk.propose_calls == []
        assert _decisions(executor)[0][2:] == ('skip', 'strategy is not RUNNING')

    def test_the_time_exit_rule_of_the_signal_is_recorded_with_the_holding(self, stack):
        runtime, executor, sdk, strategy = stack(params={'THRESHOLD': 5, 'SESSION_TZ': 'Australia/Sydney'})
        runtime._submit_auto_execution(
            strategy, 1111, _buy(close_by_time=dt.time(15, 45), max_hold_bars=12), BAR)
        _run_queued(executor)
        holding = executor.state.open_position('watcher', 1111)
        assert holding is not None and holding['quantity'] == 10
        assert holding['max_hold_bars'] == 12
        assert holding['close_by_time'] in (dt.time(15, 45), '15:45:00')
        executor._load_open_view()
        managed, = executor.managed_positions()
        assert (managed['bar_size_seconds'], managed['session_tz']) == (60.0, 'Australia/Sydney')


# ---------------------------------------------------------------------------
# The two extractions, held to what they were extracted from.
# ---------------------------------------------------------------------------

class TestTheExecutorBuilder:
    """``connect()`` builds the executor with ``_build_auto_executor`` and nothing else."""

    def test_connect_installs_exactly_what_the_builder_returns(self, service, monkeypatch):
        built = object()
        monkeypatch.setattr(StrategyRuntime, '_build_auto_executor', lambda self: built)
        assert service(trading_mode='live').auto_executor is built

    @settings(max_examples=60, deadline=None, suppress_health_check=list(HealthCheck))
    @given(mode=st.none() | st.text(max_size=8) | st.sampled_from(['paper', 'live', 'Paper', 'paper ', ' paper']))
    def test_for_every_mode_the_executor_is_paper_only_for_the_exact_word(self, tmp_path, mode):
        runtime = StrategyRuntime.__new__(StrategyRuntime)
        runtime.duckdb_path = str(tmp_path / 'trading.duckdb')
        runtime.event_store = None
        runtime.trading_mode = mode
        executor = runtime._build_auto_executor()
        try:
            assert executor.paper_trading is (mode == 'paper')
            assert executor.authority_check == runtime._opening_authorized
        finally:
            executor.intents.journal.close()

    def test_a_failure_to_build_it_is_a_connection_failure_of_the_service(self, service, monkeypatch):
        """The builder runs inside connect()'s own error handling, as the inline
        construction did."""
        from trader.common.exceptions import TraderConnectionException

        def cannot(self):
            raise OSError('trading database is locked')
        monkeypatch.setattr(StrategyRuntime, '_build_auto_executor', cannot)
        with pytest.raises(TraderConnectionException):
            service(trading_mode='paper')


def _calls(name):
    """Every call of ``name`` (as a function or a method) inside a function under
    trader/, as (file, enclosing function, call node)."""
    found = []
    root = Path(runtime_module.__file__).resolve().parents[1]
    for path in sorted(root.rglob('*.py')):
        tree = ast.parse(path.read_text())
        for function in ast.walk(tree):
            if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for node in ast.walk(function):
                if isinstance(node, ast.Call):
                    called = node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, 'id', None)
                    if called == name:
                        found.append((str(path.relative_to(root)), function.name, node))
    return found


def _functions_of(module):
    return {node.name: node for node in ast.parse(Path(module.__file__).read_text()).body
            if isinstance(node, ast.FunctionDef)}


def _carries_a_contract(function):
    for decorator in function.decorator_list:
        root = decorator.func if isinstance(decorator, ast.Call) else decorator
        while isinstance(root, ast.Attribute):
            root = root.value
        if isinstance(root, ast.Name) and root.id == 'deal':
            return True
    return False


def _runs(module, name):
    """``name`` and every function of its own module its BODY calls, directly or
    not. (A contract's own expressions, in the decorators, are not the body.)"""
    functions, reached, waiting = _functions_of(module), set(), [name]
    while waiting:
        current = waiting.pop()
        if current in reached:
            continue
        reached.add(current)
        waiting += [node.func.id for statement in functions[current].body for node in ast.walk(statement)
                    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in functions]
    return reached


class TestTheLivePathRunsNoContract:
    """Each scalar decision of the hand-off and of the pipe exists as a plain
    function and as a ``deal``-contracted one that calls it. A live signal goes
    through the plain ones only: a contract written for a number turns every
    other failure of a conversion into an error of its own (pinned against the
    original code in tests/test_handoff_conversion_failures.py), and a contract
    that fired inside the hand-off would drop the signal - a SELL included."""

    @pytest.mark.parametrize('module, live, runs_at_least', [
        (handoff_module, 'build_signal_work',
         {'_stated_number', '_stated_count', '_declared_conids', '_bar_interval_seconds'}),
        (codec_module, 'signal_from_wire', {'_first_non_finite', '_is_finite_number'}),
        (codec_module, 'signal_to_wire', set())])
    def test_nothing_it_runs_carries_a_contract(self, module, live, runs_at_least):
        functions = _functions_of(module)
        contracted = {name for name, function in functions.items() if _carries_a_contract(function)}
        runs = _runs(module, live)
        assert runs_at_least <= runs, 'the walk above did follow the calls'
        assert runs & contracted == set()

    @pytest.mark.parametrize('module, expected', [
        (handoff_module, {'bar_interval_seconds', 'stated_number', 'stated_count', 'declared_conids'}),
        (codec_module, {'is_finite_number', 'first_non_finite'})])
    def test_every_contract_is_on_a_function_that_only_calls_its_plain_twin(self, module, expected):
        functions = _functions_of(module)
        contracted = {name for name, function in functions.items() if _carries_a_contract(function)}
        assert contracted == expected
        for name in contracted:
            assert _runs(module, name) - {name} == _runs(module, '_' + name), (
                f'{name} computes something of its own beside calling _{name}')


class TestThereIsOneHandOff:
    """The executor skips its authority check for work that carries an empty
    generation. That is safe only while every ``SignalWork`` is built in one
    place, by one mapping, with the deployment's generation on it."""

    def test_signal_work_is_constructed_in_one_place_with_every_field_stated(self):
        sites = _calls('SignalWork')
        assert [(file, function) for file, function, _ in sites] == [('strategy/signal_handoff.py', 'build_signal_work')]
        stated = {keyword.arg for keyword in sites[0][2].keywords}
        assert stated == set(SignalWork.__dataclass_fields__), 'a field left to its default is a gate left unfed'
        assert 'deployment_generation' in stated

    def test_the_mapping_is_called_from_one_place(self):
        assert [(file, function) for file, function, _ in _calls('build_signal_work')] == [
            ('strategy/strategy_runtime.py', '_submit_auto_execution')]

    def test_the_executor_is_handed_signals_from_one_place(self):
        assert [(file, function) for file, function, _ in _calls('submit_signal')] == [
            ('strategy/strategy_runtime.py', '_submit_auto_execution')]

    @pytest.mark.parametrize('state', list(StrategyState))
    def test_what_the_runtime_hands_over_is_what_the_mapping_built(self, state):
        context = dict(paper_only=True, pyramid_max_adds=2, trade_amount=2000.0, manifest_allowed_conids=[1111],
                       manifest_max_opens_per_day=3, params={'SESSION_TZ': 'Asia/Hong_Kong'})
        signal = _buy(probability=0.37, risk=0.81, close_by_time=dt.time(15, 45), max_hold_bars=12)
        handed = _captured_work(context, state, signal)
        values = dict(name='mapped', bar_size=BarSize.Mins5, conids=[1111, 2222], universe=None,
                      historical_days_prior=0, paper_only=False, storage=None, universe_accessor=None,
                      logger=logging, auto_execute=True, deployment_generation='g' * 32)
        values.update(context)
        assert handed == build_signal_work(signal, StrategyContext(**values), state, 2222, BAR,
                                           name='mapped', bar_size=BarSize.Mins5)

    def test_the_state_the_runtime_reads_for_the_mapping_is_a_plain_attribute(self):
        """The mapping takes the strategy's state as a value, so the runtime reads
        ``strategy.state`` BEFORE the mapping reads the signal; the inline code
        read it after the signal's numbers. That is the same hand-off for as long
        as the read itself cannot fail - which is what this pins: the state is an
        instance attribute, set when a strategy is constructed, with no property
        or descriptor of that name on the class to raise in its place."""
        assert vars(Strategy())['state'] is StrategyState.NOT_INSTALLED
        assert not any('state' in vars(klass) for klass in Strategy.__mro__)

    def test_a_bar_size_that_cannot_be_read_is_an_unknown_interval(self):
        """The runtime reads the strategy's bar size under a guard, as the inline
        code did: unreadable is unknown, and unknown refuses the open."""
        class Unreadable(Strategy):
            @property
            def bar_size(self):
                raise RuntimeError('no bar size')

        handed = []
        runtime = StrategyRuntime.__new__(StrategyRuntime)
        runtime.auto_executor = SimpleNamespace(submit_signal=handed.append)
        runtime._submit_auto_execution(Unreadable(), 1111, _buy(), BAR)
        assert handed[0].bar_size_seconds == 0.0

    @pytest.mark.parametrize('params', [None, {}, {'SESSION_TZ': 'Australia/Sydney'}, {'SESSION_TZ': 'Asia/Hong_Kong'}],
                             ids=['no params', 'no SESSION_TZ', 'Sydney', 'Hong Kong'])
    def test_an_open_and_its_time_exit_are_stamped_on_one_session_clock(self, params):
        """The bar an open is recorded under comes from the hand-off. The bar its
        ``close_by_time`` is compared on comes from the runtime's time-exit
        dispatch. Each has a default clock of its own for a deployment that
        declares none (``signal_handoff.DEFAULT_SESSION_TZ``, the default of
        ``_session_bar_ts``), and both sit on a third (``parameters``). For one
        bar they must name one wall time, or a flatten-by-time fires hours from
        where it was written - on 2026-07-20 a 15:45 New York exit fired at
        15:45 UTC."""
        offered = []
        runtime = StrategyRuntime.__new__(StrategyRuntime)
        runtime.auto_executor = SimpleNamespace(
            submit_signal=offered.append,
            open_entry_bar=lambda name, conid: BAR - pd.Timedelta(minutes=5),
            submit_bar=lambda name, conid, bar_ts, bars_held, **details: offered.append(bar_ts))
        strategy = Strategy()
        strategy.install(StrategyContext(
            name='mapped', bar_size=BarSize.Mins1, conids=[2222], universe=None, historical_days_prior=0,
            paper_only=False, storage=None, universe_accessor=None, logger=logging, params=params))
        frame = pd.DataFrame({'close': [100.0, 100.5]}, index=pd.DatetimeIndex([BAR - pd.Timedelta(minutes=1), BAR]))

        runtime._submit_auto_execution(strategy, 2222, _buy(close_by_time=dt.time(15, 45)), BAR)
        assert runtime._check_time_exit(strategy, 2222, frame, BAR) is True

        work, exit_bar = offered
        assert exit_bar == work.bar_ts == BAR, 'one instant'
        assert str(exit_bar.tz) == str(work.bar_ts.tz) == (params or {}).get('SESSION_TZ', 'America/New_York')
        assert exit_bar.time() == work.bar_ts.time(), 'and one wall time for a close_by_time to be compared with'


# ---------------------------------------------------------------------------
# The first subscription of a strategy is made by the service's own startup.
# ---------------------------------------------------------------------------

class _NoTicks:
    """Stands in for the ticker subscription: nothing ever arrives."""

    def __class_getitem__(cls, item):
        return cls

    def __init__(self, *args, **kwargs):
        pass

    async def subscriber(self, topic):
        return SimpleNamespace(subscribe=lambda observer: SimpleNamespace(dispose=lambda: None))

    def subscriber_close(self):
        pass


class _NoHistory:
    """Stands in for the IB history link: connected, and never asked for a bar."""
    connected = True

    def __init__(self, *args, **kwargs):
        pass

    async def connect_async(self):
        pass

    def shutdown(self):
        pass


def _row(conid, symbol):
    return Contract(conId=conid, symbol=symbol, secType='STK', exchange='SMART', primaryExchange='ASX')


def _started(runtime, tmp_path, monkeypatch, rows, conids, universe=None):
    """Run the real startup of a connected service as far as its history backfill
    and stop it there, before any reconcile pass. Returns the strategy, the
    conIds it is routed and the conIds the trader service was asked to publish."""
    _wire_broker(runtime, monkeypatch)                    # no worker thread, and no SDK that could dial anything
    module = _write_strategy(tmp_path / 'strategies', 'watcher', _STRATEGY_SOURCE)
    entry = dict(name='watcher', module=str(module), class_name='Watcher', bar_size='1 min', conids=list(conids),
                 historical_days_prior=0)
    if universe:
        entry['universe'] = universe
    Path(runtime.strategy_config_file).write_text(yaml.safe_dump({'strategies': [entry]}))
    published = []
    trader = SimpleNamespace(
        get_status=lambda: {'boot_id': 'boot'},
        resolve_symbol=lambda conid: list(rows.get(conid, [])),
        publish_contract=lambda contract, delayed=False: published.append(contract.conId))
    runtime.trader_client = SimpleNamespace(rpc=lambda *args, **kwargs: trader, connect=AsyncMock(),
                                            close=lambda: None)
    runtime.zmq_messagebus_client = SimpleNamespace(connect=AsyncMock(), disconnect=AsyncMock(), write=MagicMock())
    runtime.zmq_strategy_rpc_server = SimpleNamespace(serve=AsyncMock(), aclose=AsyncMock())
    monkeypatch.setattr(runtime_module, 'TopicPubSub', _NoTicks)
    monkeypatch.setattr(runtime_module, 'IBHistoryWorker', _NoHistory)

    async def startup():
        subscribed = asyncio.Event()

        async def backfill(retry_failed=False):
            subscribed.set()                              # every startup subscription is behind us
            await asyncio.Event().wait()                  # and the reconcile loop is never reached
        runtime.get_historical_data = backfill
        service_task = asyncio.ensure_future(runtime.run())
        reached = asyncio.ensure_future(subscribed.wait())
        await asyncio.wait({service_task, reached}, return_when=asyncio.FIRST_COMPLETED)
        strategy = runtime.get_strategy('watcher')
        seen = (strategy,
                sorted(conid for conid, subscribers in runtime.strategies.items() if strategy in subscribers),
                list(published))
        for task in (service_task, reached):
            task.cancel()
        outcome, _ = await asyncio.gather(service_task, reached, return_exceptions=True)
        assert isinstance(outcome, asyncio.CancelledError), f'the service never reached its backfill: {outcome!r}'
        return seen

    return asyncio.run(startup())


class TestWhatTheServiceSubscribesAtStartup:
    """The reconcile loop repeats every subscription thirty seconds later, with
    its own copy of the lookup. The first one is made by the startup itself and
    decides which instrument a strategy's first bars are for."""

    def test_every_declared_instrument_is_routed_and_published_once(self, service, tmp_path, monkeypatch):
        rows = {1111: [_row(1111, 'WDS')], 2222: [_row(2222, 'BHP')], 3333: [_row(3333, 'CSL')]}
        strategy, routed, published = _started(service(trading_mode='paper'), tmp_path, monkeypatch, rows,
                                               [1111, 2222, 3333])
        assert routed == [1111, 2222, 3333] and published == [1111, 2222, 3333]
        assert strategy.state != StrategyState.ERROR

    def test_the_row_subscribed_is_the_one_for_the_conid_that_was_asked(self, service, tmp_path, monkeypatch):
        """The trader answers an integer conId with at most one row. If it ever
        answers with more, the strategy is routed the instrument it asked for."""
        rows = {2222: [_row(2222, 'BHP'), _row(999, 'OTHER')]}
        _, routed, published = _started(service(trading_mode='paper'), tmp_path, monkeypatch, rows, [2222])
        assert routed == [2222] and published == [2222]

    def test_the_members_of_a_declared_universe_are_routed_and_published_too(self, service, tmp_path, monkeypatch):
        """A strategy that names a universe gets its members' bars from the first
        tick on, not from the first reconcile pass thirty seconds later. Each
        member is published once, and an instrument that is both listed and a
        member is not published twice."""
        runtime = service(trading_mode='paper')
        members = {'miners': [_row(2222, 'BHP'), _row(3333, 'CSL'), _row(1111, 'WDS')]}
        runtime.universe_accessor = SimpleNamespace(
            get=lambda name: SimpleNamespace(security_definitions=list(members[name])))
        rows = {1111: [_row(1111, 'WDS')]}
        strategy, routed, published = _started(runtime, tmp_path, monkeypatch, rows, [1111], universe='miners')
        assert routed == [1111, 2222, 3333] and published == [1111, 2222, 3333]
        assert strategy.state != StrategyState.ERROR

    def test_a_strategy_that_declares_only_a_universe_is_routed_its_members(self, service, tmp_path, monkeypatch):
        runtime = service(trading_mode='paper')
        runtime.universe_accessor = SimpleNamespace(
            get=lambda name: SimpleNamespace(security_definitions={'miners': [_row(2222, 'BHP')]}[name]))
        _, routed, published = _started(runtime, tmp_path, monkeypatch, {}, [], universe='miners')
        assert routed == [2222] and published == [2222]

    def test_an_instrument_nobody_can_resolve_is_not_routed_and_puts_the_strategy_in_error(
            self, service, tmp_path, monkeypatch):
        """At startup, unlike in the reconcile loop, an unresolvable conId is
        the strategy's failure and not only a skipped subscription."""
        rows = {1111: [_row(1111, 'WDS')]}
        strategy, routed, published = _started(service(trading_mode='paper'), tmp_path, monkeypatch, rows,
                                               [1111, 404])
        assert routed == [1111] and published == [1111]
        assert strategy.state == StrategyState.ERROR

    def test_a_definition_for_another_conid_is_never_subscribed_in_its_place(self, service, tmp_path, monkeypatch):
        rows = {2222: [_row(999, 'OTHER')]}
        _, routed, published = _started(service(trading_mode='paper'), tmp_path, monkeypatch, rows, [2222])
        assert 999 not in routed and 999 not in published


def test_operator_close_during_a_buy_with_redelivered_signals(service, tmp_path, monkeypatch):
    """A real worker, a delayed broker reply and an operator racing the strategy."""
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from trader.strategy.execution_queue import OperatorWork

    runtime = service(trading_mode='paper')
    executor = runtime.auto_executor
    sdk = TwoListingSDK()
    executor._sdk_factory = lambda: sdk
    executor.cooldown_seconds = 0
    strategy = _deploy(runtime, tmp_path)
    assert runtime.enable_strategy('watcher') == StrategyState.RUNNING
    buying, release, closing = threading.Event(), threading.Event(), threading.Event()
    approve, admit = sdk.approve, executor._queue.admit

    def delayed_approval(pid):
        if not buying.is_set():
            buying.set()
            assert release.wait(10)
        return approve(pid)

    def track_operator(item):
        result = admit(item)
        if isinstance(item, OperatorWork) and result is None:
            closing.set()
        return result

    monkeypatch.setattr(sdk, 'approve', delayed_approval)
    monkeypatch.setattr(executor._queue, 'admit', track_operator)
    try:
        runtime._submit_auto_execution(strategy, 2222, _buy(), BAR)
        assert buying.wait(10)
        with ThreadPoolExecutor(max_workers=1) as pool:
            try:
                for _ in range(12):
                    runtime._submit_auto_execution(strategy, 2222, _buy(), BAR)
                close = pool.submit(executor.operator_close, 'watcher', 2222, 'manual exit')
                assert closing.wait(5)
            finally:
                release.set()
            assert close.result(timeout=10)['status'] == 'SUBMITTED'
    finally:
        release.set()
        executor.stop()
        executor._worker.join(timeout=10)
    assert not executor._worker.is_alive()
    assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL']
    assert sdk.broker[2222] == 0
    assert executor.state.open_position('watcher', 2222) is None
