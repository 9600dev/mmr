"""Opening authority must not outlive the operator's instruction (gap register G36).

A strategy may open positions only while its deployment generation is the current
one, it is RUNNING and it is armed. Three ways for that authority to survive an
instruction that took it away were executed by no test:

* a reload that fails BEFORE the loader's own pre-validation retire (a weekly bar
  size, an unparseable one, a missing module, a NaN parameter) - the only thing
  that retires the previous deployment there is the loader's ``except`` path;
* a disable that is not persisted - the next start of the service loads the
  strategy RUNNING again (``supervise()`` restarts a crashed service by itself);
* a configuration file of which only a prefix is applied.

And one way for authority to appear that nobody gave: a reload that STARTS the
deployment it loads. Whether a replacement runs is the operator's last enable or
disable; an edit of the file or of the source is neither.

Real ``StrategyRuntime`` loader, reconcile, enable / disable and persistence over
temporary files and a temporary DuckDB. No broker, no socket, no child process.

BUG-15 (one malformed entry stops every later entry, including a disarm; an
emptied file is a silent no-op) was pinned here as ``xfail(strict)``. It was
about an entry that RAISES out of the loader. Since the owner's decision 22 such
an entry is a REFUSED ENTRY - named, its deployment retired, every other entry
applied - and a file with no ``strategies`` list is refused like an unparseable
one (tests/test_runtime_refused_entries.py has the rest). An entry that fails
inside the loader is recorded and the pass goes on; that the entries behind
such an entry are applied is pinned here as working behaviour, for every way
the loader can fail.

BUG-14 was pinned the same way (a disable whose persistence write fails was
reported as done, and undone by a restart - or, with no restart at all, by the
next edit of the entry or of the source). Its tests state "either the operator
is told the disable did not stick, or it sticks", and pass since the failed
write became the answer: the operator is told. Since decision 31 it also
sticks: every reconcile pass writes it again until it lands, and until then it
is what a reload restores. tests/test_runtime_disable_not_saved.py and
tests/test_runtime_disable_retry.py say what is and is not true after such a
disable.

The last section is about what is STORED for an enable or a disable. It is the
operator's last instruction, whatever state the instruction found the strategy
in: a disable given to a strategy that is not RUNNING - waiting for its history,
failed, never enabled, or disabled by a disable that was lost - is stored like
any other, and an enable the strategy refused by RAISING is not stored at all.

That last clause is about ONE way of refusing - the only way of the strategy's
own that this file pins as working. A strategy's ``enable()`` can also ANSWER,
without raising, a state that is not enabled: ERROR, INSTALLED, DISABLED. The
operator is then told that the enable failed, and it is stored as enabled all
the same: the next restart, or the next edit of the entry or of the source,
starts the strategy, RUNNING and authorized to open. That is a third regression
pinned as ``xfail(strict)``, NEW-WP-13-1, at the end of the section (its
child-process half is in tests/test_runtime_gauntlet_enable.py).
"""
import asyncio
import logging
import os
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest
import yaml

from review.test_review_strategy_contract import _make_runtime, _write_strategy
from trader.data.duckdb_store import DuckDBConnection
from trader.messaging.strategy_service_api import StrategyServiceApi
from trader.objects import Action
from trader.strategy.callback_worker import CallbackFailure, CallbackResult
from trader.trading.strategy import Signal, StrategyState

BAR = pd.Timestamp('2026-07-06 00:39:00', tz='UTC')

_SOURCE = '''
from trader.trading.strategy import Strategy

class V1(Strategy):
    THRESHOLD = 20
    def on_prices(self, prices):
        return None

class BarOnly(Strategy):
    def on_bar(self, prices, state, index):
        return None
'''


class Service:
    """One strategy service's files and database; ``start()`` is a process start."""

    def __init__(self, tmp_path):
        self.tmp_path = tmp_path
        self.strategies = tmp_path / 'strategies'
        self.module = _write_strategy(self.strategies, 'review', _SOURCE)
        self.config = tmp_path / 'strategy_runtime.yaml'
        self.database = str(tmp_path / 'runtime.duckdb')
        self._mtime = 1_700_000_000

    def entry(self, name='review', **changes):
        entry = dict(name=name, module=str(self.module), class_name='V1', bar_size='1 min',
                     conids=[], auto_execute=True, params={'THRESHOLD': 5})
        entry.update(changes)
        return {key: value for key, value in entry.items() if value is not ...}

    def write(self, entries):
        self.write_text(yaml.safe_dump({'strategies': entries}))

    def write_text(self, text):
        self.config.write_text(text)
        # A modification time that only ever increases, whatever the clock's
        # resolution: reconcile reloads on a CHANGED mtime.
        self._mtime += 10
        os.utime(self.config, (self._mtime, self._mtime))

    def start(self):
        runtime = _make_runtime(self.tmp_path, self.strategies)
        runtime.duckdb_path = self.database
        runtime.trader_client = MagicMock()
        runtime.trader_client.rpc().get_status.return_value = {'boot_id': 'boot'}
        runtime.submitted = []
        runtime.auto_executor = SimpleNamespace(submit_signal=runtime.submitted.append)
        runtime.event_store = MagicMock()
        runtime.zmq_messagebus_client = MagicMock()
        runtime._reconcile_sync()
        return runtime


@pytest.fixture
def service(tmp_path, monkeypatch):
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    return Service(tmp_path)


def _armed(service, **entry):
    """A running, armed deployment of 'review' and the generation it trades under."""
    service.write([service.entry(**entry)])
    runtime = service.start()
    assert runtime.enable_strategy('review') == StrategyState.RUNNING
    strategy = runtime.get_strategy('review')
    generation = strategy.ctx.deployment_generation
    assert strategy.ctx.auto_execute is True and runtime._opening_authorized('review', generation)
    return runtime, strategy, generation


# What the strategy's own code writes into ``Signal.conid``: an instrument the
# deployment never declared. Every worker result below NAMES it; the instrument
# a result is for is the one its bar was dispatched for, and nothing else.
ELSEWHERE = 999999


def _a_buy_computed_under(runtime, strategy, generation, conid=1111):
    """A worker result for a bar of ``conid`` that was dispatched under
    ``generation``. Whatever is handed over is for that instrument."""
    before = len(runtime.submitted)
    runtime._callback_result(strategy, CallbackResult(conid, BAR, generation,
                                                      Signal('x', Action.BUY, 0.6, 0.4, conid=ELSEWHERE)))
    handed = runtime.submitted[before:]
    assert [work.conid for work in handed] == [conid] * len(handed), 'handed over for the instrument the signal named'
    return handed


def _holds_no_authority(runtime, strategy, generation):
    assert not runtime._opening_authorized('review', generation)
    assert _a_buy_computed_under(runtime, strategy, generation) == []


# ---------------------------------------------------------------------------
# A reload that fails retires the deployment it was meant to replace.
# ---------------------------------------------------------------------------

# Each of these raises before the loader has retired the previous deployment:
# only the loader's except path stands between them and a stale armed strategy.
BEFORE_THE_PRE_VALIDATION_RETIRE = {
    'weekly bars': dict(bar_size='1 week'),
    'monthly bars': dict(bar_size='1 month'),
    'a bar size that does not parse': dict(bar_size='7 parsecs'),
    'a module that is gone': dict(module='deleted.py'),
    'a module outside the strategies directory': dict(module='../elsewhere.py'),
    'a NaN parameter': dict(params={'THRESHOLD': float('nan')}),
    'an infinite fixed notional': dict(trade_amount=float('inf')),
}

# These raise after it: either retire is enough, and the outcome must be the same.
AFTER_THE_PRE_VALIDATION_RETIRE = {
    'a class the module does not define': dict(class_name='Missing'),
    'a class with no live callback': dict(class_name='BarOnly'),
    'an unknown upper-case parameter': dict(params={'THRESHOLDD': 4}),
    'a parameter of the wrong type': dict(params={'THRESHOLD': 'many'}),
}


class TestAFailedReloadRetiresThePreviousDeployment:
    @pytest.mark.parametrize('breakage', sorted(BEFORE_THE_PRE_VALIDATION_RETIRE) + sorted(AFTER_THE_PRE_VALIDATION_RETIRE))
    def test_the_old_deployment_cannot_open_after_an_edit_that_does_not_load(self, service, breakage):
        runtime, strategy, generation = _armed(service)
        changes = {**BEFORE_THE_PRE_VALIDATION_RETIRE, **AFTER_THE_PRE_VALIDATION_RETIRE}[breakage]
        service.write([service.entry(**changes)])

        runtime._reconcile_sync()

        assert runtime.get_strategy('review') is None, 'nothing was loaded in its place'
        assert strategy in runtime._retired_strategies, 'kept for its exits'
        assert strategy.state == StrategyState.DISABLED and strategy.ctx.auto_execute is False
        assert 'review' not in runtime._deployment_generations
        _holds_no_authority(runtime, strategy, generation)

    def test_a_source_file_that_no_longer_compiles_retires_the_deployment(self, service):
        runtime, strategy, generation = _armed(service)
        service.module.write_text('this is not python')
        runtime._reconcile_sync()                       # the YAML did not change; the source did
        assert runtime.get_strategy('review') is None
        _holds_no_authority(runtime, strategy, generation)

    def test_the_failure_is_retried_and_a_repaired_entry_trades_under_a_new_generation(self, service):
        runtime, strategy, generation = _armed(service)
        service.write([service.entry(bar_size='1 week')])
        runtime._reconcile_sync()
        service.write([service.entry()])
        runtime._reconcile_sync()
        current = runtime.get_strategy('review')
        assert current is not None and current is not strategy
        assert current.state == StrategyState.RUNNING, 'the operator last ENABLED it'
        assert current.ctx.deployment_generation != generation
        assert runtime._opening_authorized('review', current.ctx.deployment_generation)
        _holds_no_authority(runtime, strategy, generation)

    def test_a_successful_replacement_revokes_the_generation_it_replaces(self, service):
        runtime, strategy, generation = _armed(service)
        service.write([service.entry(params={'THRESHOLD': 6})])
        runtime._reconcile_sync()
        current = runtime.get_strategy('review')
        assert current is not strategy and current.THRESHOLD == 6
        assert [s.name for s in runtime.strategy_implementations] == ['review'], 'one deployment per name'
        _holds_no_authority(runtime, strategy, generation)
        assert _a_buy_computed_under(runtime, current, current.ctx.deployment_generation) != []

    def test_an_unchanged_entry_keeps_its_generation(self, service):
        runtime, strategy, generation = _armed(service)
        service.write([service.entry()])                # rewritten, byte for byte the same entry
        runtime._reconcile_sync()
        assert runtime.get_strategy('review') is strategy
        assert strategy.ctx.deployment_generation == generation
        assert _a_buy_computed_under(runtime, strategy, generation) != []


class TestAnInstructionThatTakesAuthorityAway:
    def test_removal_from_the_file(self, service):
        runtime, strategy, generation = _armed(service)
        service.write([])
        runtime._reconcile_sync()
        assert runtime.get_strategy('review') is None and strategy in runtime._retired_strategies
        _holds_no_authority(runtime, strategy, generation)

    def test_a_disarm_in_the_file(self, service):
        runtime, strategy, generation = _armed(service)
        service.write([service.entry(auto_execute=False)])
        runtime._reconcile_sync()
        current = runtime.get_strategy('review')
        assert current.ctx.auto_execute is False and current.state == StrategyState.RUNNING
        assert not runtime._opening_authorized('review', current.ctx.deployment_generation)
        _holds_no_authority(runtime, strategy, generation)

    def test_a_disable(self, service):
        runtime, strategy, generation = _armed(service)
        assert runtime.disable_strategy('review') == StrategyState.DISABLED
        _holds_no_authority(runtime, strategy, generation)

    def test_a_reenable_grants_a_new_generation_and_the_old_one_stays_dead(self, service):
        runtime, strategy, generation = _armed(service)
        runtime.disable_strategy('review')
        assert runtime.enable_strategy('review') == StrategyState.RUNNING
        renewed = strategy.ctx.deployment_generation
        assert renewed != generation and runtime._opening_authorized('review', renewed)
        assert _a_buy_computed_under(runtime, strategy, generation) == [], 'computed before the disable'
        assert _a_buy_computed_under(runtime, strategy, renewed) != []

    def test_a_worker_failure_of_the_current_deployment(self, service):
        runtime, strategy, generation = _armed(service)
        runtime._callback_error(strategy, CallbackFailure(1111, BAR, generation, 'TimeoutError', 'callback hung'))
        assert strategy.state == StrategyState.ERROR
        _holds_no_authority(runtime, strategy, generation)

    def test_a_late_failure_of_a_worker_that_was_replaced_by_a_reenable_changes_nothing(self, service):
        """Disable stops the worker; its last error can still land afterwards. It
        belongs to the generation that was revoked, not to the one now trading."""
        runtime, strategy, generation = _armed(service)
        runtime.disable_strategy('review')
        runtime.enable_strategy('review')
        runtime._callback_error(strategy, CallbackFailure(1111, BAR, generation, 'TimeoutError', 'old process'))
        assert strategy.state == StrategyState.RUNNING
        assert runtime._opening_authorized('review', strategy.ctx.deployment_generation)

    def test_a_paper_only_flag_on_a_live_service(self, service):
        runtime, strategy, generation = _armed(service)
        runtime.paper_trading = False                   # the load-time gate's view: a live account
        service.write([service.entry(paper_only=True)])
        runtime._reconcile_sync()
        assert runtime.get_strategy('review') is None and strategy in runtime._retired_strategies
        _holds_no_authority(runtime, strategy, generation)

    def test_a_sell_is_still_handed_to_the_executor_after_authority_is_gone(self, service):
        """Revoking authority is about opens. An exit is never dropped here."""
        runtime, strategy, generation = _armed(service)
        runtime.disable_strategy('review')
        runtime._callback_result(strategy, CallbackResult(1111, BAR, generation,
                                                          Signal('x', Action.SELL, 0.6, 0.4, conid=ELSEWHERE)))
        work, = runtime.submitted
        assert work.action == Action.SELL and work.conid == 1111 and work.state_running is False


class TestAWorkerResultUnderTheCurrentGeneration:
    """What the runtime does with a result it has no generation reason to drop."""

    @pytest.mark.parametrize('action', [Action.BUY, Action.SELL])
    def test_it_is_handed_over_for_the_instrument_its_bar_was_dispatched_for(self, service, action):
        """The signal names an instrument of its own. A strategy that could choose
        the instrument by writing it into its signal would trade one it never
        declared - and nothing downstream checks, unless a manifest says so."""
        runtime, strategy, generation = _armed(service)
        runtime._callback_result(strategy, CallbackResult(2222, BAR, generation,
                                                          Signal('x', action, 0.6, 0.4, conid=ELSEWHERE)))
        work, = runtime.submitted
        assert (work.conid, work.action, work.strategy_name) == (2222, action, 'review')
        published = runtime.zmq_messagebus_client.write.call_args.args[1]
        assert (published.conid, published.source_name) == (2222, 'review'), 'what the signal topic is told'

    @pytest.mark.parametrize('state', [StrategyState.WAITING_HISTORICAL_DATA, StrategyState.INSTALLED,
                                       StrategyState.ERROR])
    def test_a_buy_is_dropped_while_its_strategy_is_not_running(self, service, state):
        """The generation is still the current one - nothing revoked it - so the
        strategy's state is the only reason the runtime has. A strategy waiting
        for its history still receives bars and may answer BUY."""
        runtime, strategy, generation = _armed(service)
        strategy.state = state
        assert runtime._deployment_generations['review'] == generation
        assert _a_buy_computed_under(runtime, strategy, generation) == []
        strategy.state = StrategyState.RUNNING
        assert _a_buy_computed_under(runtime, strategy, generation) != []

    @pytest.mark.parametrize('state', [StrategyState.WAITING_HISTORICAL_DATA, StrategyState.INSTALLED,
                                       StrategyState.ERROR])
    def test_a_sell_is_handed_over_whatever_its_strategys_state(self, service, state):
        runtime, strategy, generation = _armed(service)
        strategy.state = state
        runtime._callback_result(strategy, CallbackResult(1111, BAR, generation,
                                                          Signal('x', Action.SELL, 0.6, 0.4, conid=ELSEWHERE)))
        work, = runtime.submitted
        assert (work.action, work.conid, work.state_running) == (Action.SELL, 1111, False)

    NOT_RECORDED = {
        'the audit store': dict(store=OSError('database is locked')),
        'the signal topic': dict(topic=ConnectionError('message bus is down')),
        'the audit store and the signal topic': dict(store=OSError('database is locked'),
                                                     topic=ConnectionError('message bus is down')),
    }

    @pytest.mark.parametrize('action', [Action.SELL, Action.BUY])
    @pytest.mark.parametrize('broken', sorted(NOT_RECORDED))
    def test_it_is_handed_over_when_its_audit_record_or_its_publication_fails(self, service, action, broken, caplog):
        """The audit row and the signal topic are records OF the signal. Losing
        one must not lose the signal: for a SELL that is the strategy's exit,
        left to nothing but its disaster stop."""
        runtime, strategy, generation = _armed(service)
        failure = self.NOT_RECORDED[broken]
        runtime.event_store.append.side_effect = failure.get('store')
        runtime.zmq_messagebus_client.write.side_effect = failure.get('topic')

        with caplog.at_level(logging.ERROR):
            runtime._callback_result(strategy, CallbackResult(1111, BAR, generation,
                                                              Signal('x', action, 0.6, 0.4, conid=ELSEWHERE)))

        work, = runtime.submitted
        assert (work.action, work.conid, work.strategy_name) == (action, 1111, 'review')
        assert work.deployment_generation == generation and work.state_running is True
        assert [record for record in caplog.records if record.levelno >= logging.ERROR], 'and the loss is said aloud'

    def test_control_with_both_working_the_signal_is_recorded_published_and_handed_over(self, service):
        runtime, strategy, generation = _armed(service)
        runtime._callback_result(strategy, CallbackResult(1111, BAR, generation,
                                                          Signal('x', Action.SELL, 0.6, 0.4, conid=ELSEWHERE)))
        work, = runtime.submitted
        assert (work.action, work.conid) == (Action.SELL, 1111)
        recorded = runtime.event_store.append.call_args.args[0]
        assert (recorded.strategy_name, recorded.conid) == ('review', 1111)
        assert runtime.zmq_messagebus_client.write.call_count == 1


# ---------------------------------------------------------------------------
# A disable survives a restart of the service.
# ---------------------------------------------------------------------------

class TestEnableAndDisableSurviveARestart:
    def test_a_disabled_strategy_is_loaded_disabled(self, service):
        runtime, strategy, generation = _armed(service)
        assert runtime.disable_strategy('review') == StrategyState.DISABLED

        restarted = service.start()

        again = restarted.get_strategy('review')
        assert again.state == StrategyState.DISABLED and again.ctx.auto_execute is True
        assert not restarted._opening_authorized('review', again.ctx.deployment_generation)
        assert not restarted._opening_authorized('review', generation)

    def test_an_enabled_strategy_is_loaded_running_under_a_new_generation(self, service):
        runtime, strategy, generation = _armed(service)

        restarted = service.start()

        again = restarted.get_strategy('review')
        assert again.state == StrategyState.RUNNING
        assert again.ctx.deployment_generation != generation, 'a generation never outlives its process'
        assert restarted._opening_authorized('review', again.ctx.deployment_generation)
        assert not restarted._opening_authorized('review', generation)

    def test_the_last_instruction_wins(self, service):
        runtime, _, _ = _armed(service)
        runtime.disable_strategy('review')
        runtime.enable_strategy('review')
        assert service.start().get_strategy('review').state == StrategyState.RUNNING
        runtime.disable_strategy('review')
        assert service.start().get_strategy('review').state == StrategyState.DISABLED

    def test_a_strategy_nobody_enabled_is_loaded_installed_and_cannot_open(self, service):
        service.write([service.entry()])
        runtime = service.start()
        strategy = runtime.get_strategy('review')
        assert strategy.state == StrategyState.INSTALLED
        assert not runtime._opening_authorized('review', strategy.ctx.deployment_generation)

    def test_the_instruction_is_remembered_per_strategy(self, service):
        service.write([service.entry(), service.entry(name='second')])
        runtime = service.start()
        runtime.enable_strategy('review')
        runtime.enable_strategy('second')
        runtime.disable_strategy('second')

        restarted = service.start()

        assert restarted.get_strategy('review').state == StrategyState.RUNNING
        assert restarted.get_strategy('second').state == StrategyState.DISABLED

    @pytest.mark.parametrize('edit', ['a parameter edit', 'a source edit', 'a disarm and rearm'])
    def test_a_disable_is_not_undone_by_a_reload(self, service, edit):
        runtime, strategy, generation = _armed(service)
        runtime.disable_strategy('review')
        if edit == 'a parameter edit':
            service.write([service.entry(params={'THRESHOLD': 9})])
        elif edit == 'a source edit':
            service.module.write_text(_SOURCE + '\n# edited\n')
        else:
            service.write([service.entry(auto_execute=False)])
            runtime._reconcile_sync()
            service.write([service.entry()])
        runtime._reconcile_sync()
        current = runtime.get_strategy('review')
        assert current is not strategy, 'the entry or the source did change'
        assert current.state == StrategyState.DISABLED
        assert not runtime._opening_authorized('review', current.ctx.deployment_generation)

    def test_another_database_knows_nothing_of_the_instruction(self, service, tmp_path):
        runtime, _, _ = _armed(service)
        runtime.disable_strategy('review')
        service.database = str(tmp_path / 'another.duckdb')
        assert service.start().get_strategy('review').state == StrategyState.INSTALLED

    def test_a_disable_that_could_not_be_stored_is_not_reported_as_done(self, service, monkeypatch):
        """Either the operator is told the disable did not stick, or it sticks."""
        runtime, strategy, generation = _armed(service)
        stored = DuckDBConnection.execute_atomic

        def locked(self, fn, *args, **kwargs):
            raise OSError('database is locked')
        monkeypatch.setattr(DuckDBConnection, 'execute_atomic', locked)
        answer = asyncio.run(StrategyServiceApi(runtime).disable_strategy('review'))
        monkeypatch.setattr(DuckDBConnection, 'execute_atomic', stored)

        restarted = service.start()
        again = restarted.get_strategy('review')
        reopened = restarted._opening_authorized('review', again.ctx.deployment_generation)
        assert not answer.is_success() or not reopened, (
            f'the RPC answered {answer} and after a restart the strategy is {again.state.name}, '
            f'authorized to open: {reopened}')

    @pytest.mark.parametrize('edit', ['a parameter edit', 'a source edit'])
    def test_a_disable_that_could_not_be_stored_is_not_undone_by_the_next_edit(self, service, monkeypatch, edit):
        """Either the operator is told the disable did not stick, or it sticks -
        through a reload in the same process as well as through a restart. (With
        a working store it does: test_a_disable_is_not_undone_by_a_reload.)"""
        runtime, strategy, generation = _armed(service)
        stored = DuckDBConnection.execute_atomic

        def locked(self, fn, *args, **kwargs):
            raise OSError('database is locked')
        monkeypatch.setattr(DuckDBConnection, 'execute_atomic', locked)
        answer = asyncio.run(StrategyServiceApi(runtime).disable_strategy('review'))
        monkeypatch.setattr(DuckDBConnection, 'execute_atomic', stored)

        if edit == 'a parameter edit':
            service.write([service.entry(params={'THRESHOLD': 9})])
        else:
            service.module.write_text(_SOURCE + '\n# edited\n')
        runtime._reconcile_sync()

        current = runtime.get_strategy('review')
        reopened = runtime._opening_authorized('review', current.ctx.deployment_generation)
        assert not answer.is_success() or not reopened, (
            f'the RPC answered {answer} and after {edit} the strategy is {current.state.name}, '
            f'authorized to open: {reopened}')

    def test_control_the_same_disable_with_a_working_store_is_reported_and_sticks(self, service):
        runtime, strategy, generation = _armed(service)
        answer = asyncio.run(StrategyServiceApi(runtime).disable_strategy('review'))
        assert answer.is_success() and answer.obj == StrategyState.DISABLED
        restarted = service.start()
        again = restarted.get_strategy('review')
        assert not restarted._opening_authorized('review', again.ctx.deployment_generation)


# ---------------------------------------------------------------------------
# A reload replaces a deployment. It does not start it.
# ---------------------------------------------------------------------------

@contextmanager
def _the_store_cannot_be_read(monkeypatch):
    """Every transaction on the trading database fails for the duration, as it
    does while another process holds its lock."""
    def locked(self, fn, *args, **kwargs):
        raise OSError('database is locked')
    with monkeypatch.context() as patched:
        patched.setattr(DuckDBConnection, 'execute_atomic', locked)
        yield


class TestAReloadDoesNotStartAStrategyNobodyEnabled:
    """Whether a replacement deployment RUNS is the operator's last enable or
    disable, as stored. Where nothing is stored - nobody ever enabled it - or
    the store cannot be read just now, the replacement runs only if the
    deployment it replaces was RUNNING. Anything wider makes every edit of the
    file or of the source an enable that nobody gave: the strategy starts, is
    granted a generation, and may open."""

    EDITS = ['a parameter edit', 'a source edit', 'a disarm and a rearm']

    def _deployed_and_never_enabled(self, service, **entry):
        service.write([service.entry(**entry)])
        runtime = service.start()
        strategy = runtime.get_strategy('review')
        assert strategy.state == StrategyState.INSTALLED
        return runtime, strategy

    def _edit(self, service, runtime, edit):
        if edit == 'a parameter edit':
            service.write([service.entry(params={'THRESHOLD': 9})])
        elif edit == 'a source edit':
            service.module.write_text(_SOURCE + '\n# edited\n')
        else:
            service.write([service.entry(auto_execute=False)])
            runtime._reconcile_sync()
            service.write([service.entry()])
        runtime._reconcile_sync()

    def _cannot_open(self, runtime, strategy):
        generation = strategy.ctx.deployment_generation
        assert generation, 'a deployment always has a generation; what it lacks is the right to use it'
        assert not runtime._opening_authorized('review', generation)
        assert _a_buy_computed_under(runtime, strategy, generation) == []

    @pytest.mark.parametrize('edit', EDITS)
    def test_an_armed_deployment_nobody_enabled_is_still_installed_after_an_edit(self, service, edit):
        runtime, strategy = self._deployed_and_never_enabled(service)
        assert strategy.ctx.auto_execute is True

        self._edit(service, runtime, edit)

        current = runtime.get_strategy('review')
        assert current is not strategy, 'the entry or the source did change'
        assert current.ctx.auto_execute is True
        assert current.state == StrategyState.INSTALLED, 'nobody enabled it'
        self._cannot_open(runtime, current)

    def test_arming_a_deployment_in_the_file_is_not_enabling_it(self, service):
        runtime, strategy = self._deployed_and_never_enabled(service, auto_execute=False)
        service.write([service.entry()])
        runtime._reconcile_sync()
        current = runtime.get_strategy('review')
        assert current is not strategy and current.ctx.auto_execute is True
        assert current.state == StrategyState.INSTALLED
        self._cannot_open(runtime, current)

    def test_it_is_still_installed_after_an_edit_that_did_not_load_and_its_repair(self, service):
        runtime, strategy = self._deployed_and_never_enabled(service)
        service.write([service.entry(bar_size='1 week')])
        runtime._reconcile_sync()
        assert runtime.get_strategy('review') is None
        service.write([service.entry()])
        runtime._reconcile_sync()
        current = runtime.get_strategy('review')
        assert current is not None and current.state == StrategyState.INSTALLED
        self._cannot_open(runtime, current)

    @pytest.mark.parametrize('state', [state for state in StrategyState
                                       if state not in (StrategyState.RUNNING, StrategyState.INSTALLED)],
                             ids=lambda state: state.name)
    def test_no_state_but_running_is_handed_on_to_the_replacement(self, service, state):
        """ERROR is where a strategy nobody enabled is left when the service cannot
        resolve one of its instruments at startup. The others are every remaining
        state that is not RUNNING. Nothing is stored for the strategy in any of
        them, so its state is all the loader has to go by."""
        runtime, strategy = self._deployed_and_never_enabled(service)
        strategy.state = state
        service.write([service.entry(params={'THRESHOLD': 9})])
        runtime._reconcile_sync()
        current = runtime.get_strategy('review')
        assert current is not strategy and current.THRESHOLD == 9
        assert current.state == StrategyState.INSTALLED
        self._cannot_open(runtime, current)

    def test_a_reload_while_the_store_cannot_be_read_does_not_undo_a_disable(self, service, monkeypatch):
        """The stored disable cannot be read during this reload. What the loader
        falls back on - the state of the deployment it replaces - says DISABLED."""
        runtime, strategy, generation = _armed(service)
        assert runtime.disable_strategy('review') == StrategyState.DISABLED

        with _the_store_cannot_be_read(monkeypatch):
            service.write([service.entry(params={'THRESHOLD': 9})])
            runtime._reconcile_sync()

        current = runtime.get_strategy('review')
        assert current is not strategy and current.THRESHOLD == 9, 'the edit was applied'
        assert current.state != StrategyState.RUNNING
        self._cannot_open(runtime, current)
        _holds_no_authority(runtime, strategy, generation)
        assert service.start().get_strategy('review').state == StrategyState.DISABLED, 'the stored disable is intact'

    def test_control_the_same_reload_keeps_a_running_deployment_running(self, service, monkeypatch):
        """The one state a replacement inherits. Recorded as what the loader does
        today: a store that cannot be read for a moment does not stop a strategy
        the operator has running - under a new generation, like every reload."""
        runtime, strategy, generation = _armed(service)

        with _the_store_cannot_be_read(monkeypatch):
            service.write([service.entry(params={'THRESHOLD': 9})])
            runtime._reconcile_sync()

        current = runtime.get_strategy('review')
        assert current is not strategy and current.THRESHOLD == 9
        assert current.state == StrategyState.RUNNING
        assert runtime._opening_authorized('review', current.ctx.deployment_generation)
        _holds_no_authority(runtime, strategy, generation)


# ---------------------------------------------------------------------------
# The whole file is applied, or none of it.
# ---------------------------------------------------------------------------

class TestAConfigurationFileIsAppliedWhole:
    def test_every_entry_of_a_valid_file_is_loaded(self, service):
        service.write([service.entry(name='first'), service.entry(name='second', auto_execute=False),
                       service.entry(name='third', params={'THRESHOLD': 7})])
        runtime = service.start()
        loaded = {s.name: s for s in runtime.strategy_implementations}
        assert sorted(loaded) == ['first', 'second', 'third']
        assert [loaded[name].ctx.auto_execute for name in ('first', 'second', 'third')] == [True, False, True]
        assert loaded['third'].THRESHOLD == 7

    def test_an_instruction_in_the_last_entry_lands(self, service):
        service.write([service.entry(name='first'), service.entry(name='second'), service.entry()])
        runtime = service.start()
        runtime.enable_strategy('review')
        strategy = runtime.get_strategy('review')
        generation = strategy.ctx.deployment_generation
        service.write([service.entry(name='first'), service.entry(name='second'), service.entry(auto_execute=False)])
        runtime._reconcile_sync()
        assert runtime.get_strategy('review').ctx.auto_execute is False
        _holds_no_authority(runtime, strategy, generation)

    # A file that cannot be attributed entry by entry. ('no bar_size' stood in
    # this list until the owner's decision 22: such an entry is now a REFUSED
    # ENTRY and the rest of the file is applied - the test after these two.)
    STRUCTURALLY_BAD = ['not a list', 'an entry that is not a mapping', 'duplicate names', 'an empty name',
                        'a name that is not a string', 'strategies key with no value']

    def _document(self, service, label):
        good = service.entry(name='second')
        return {
            'not a list': {'strategies': {'review': service.entry()}},
            'an entry that is not a mapping': {'strategies': [good, 'review']},
            'duplicate names': {'strategies': [good, dict(good)]},
            'an empty name': {'strategies': [good, service.entry(name='')]},
            'a name that is not a string': {'strategies': [good, service.entry(name=7)]},
            'no bar_size': {'strategies': [good, service.entry(name='third', bar_size=...)]},
            'strategies key with no value': {'strategies': None},
        }[label]

    @pytest.mark.parametrize('label', STRUCTURALLY_BAD)
    def test_a_structurally_bad_file_is_refused_whole(self, service, label):
        runtime, strategy, generation = _armed(service)
        service.write_text(yaml.safe_dump(self._document(service, label)))
        with pytest.raises(ValueError):
            runtime.config_loader(str(service.config))
        assert runtime.get_strategy('review') is strategy, 'nothing was retired'
        assert runtime.get_strategy('second') is None, 'nothing was applied'
        assert runtime._opening_authorized('review', generation)

    @pytest.mark.parametrize('label', STRUCTURALLY_BAD)
    def test_reconcile_says_so_and_tries_the_same_file_again(self, service, label, caplog):
        runtime, strategy, generation = _armed(service)
        applied = runtime._config_mtime
        service.write_text(yaml.safe_dump(self._document(service, label)))
        with caplog.at_level(logging.ERROR):
            runtime._reconcile_sync()
        assert runtime._config_mtime == applied, 'the file was not accepted as applied'
        assert any('failed to reload strategy config' in record.getMessage() for record in caplog.records)
        assert runtime.get_strategy('review') is strategy and runtime.get_strategy('second') is None

        service.write([service.entry(auto_execute=False)])       # the operator repairs it
        runtime._reconcile_sync()
        assert runtime._config_mtime != applied
        assert runtime.get_strategy('review').ctx.auto_execute is False

    def test_an_entry_without_bar_size_is_refused_and_the_rest_of_the_file_is_applied(self, service, caplog):
        """Decision 22. The document lists 'second' (sound) and 'third' (no
        bar_size), and not 'review': 'second' is applied, 'third' is named, and
        'review' is retired as for any applied file that no longer lists it."""
        runtime, strategy, generation = _armed(service)
        applied = runtime._config_mtime
        service.write_text(yaml.safe_dump(self._document(service, 'no bar_size')))
        with pytest.raises(ValueError) as refused:
            runtime.config_loader(str(service.config))
        assert refused.value.refused == {'third': 'strategy third requires bar_size'} and refused.value.applied == 1
        assert runtime.get_strategy('second') is not None, 'the sound entry was applied'
        assert runtime.get_strategy('third') is None
        assert runtime.get_strategy('review') is None and strategy in runtime._retired_strategies
        _holds_no_authority(runtime, strategy, generation)

        with caplog.at_level(logging.ERROR):
            runtime._reconcile_sync()
        assert runtime._config_mtime != applied, 'the file counts as applied'
        said = [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR]
        assert any('entry third is REFUSED' in line and 'requires bar_size' in line for line in said)
        assert not any('failed to reload strategy config' in line for line in said)

    def test_control_a_file_that_lists_no_strategies_retires_them_all(self, service):
        runtime, strategy, generation = _armed(service)
        service.write_text('strategies: []\n')
        runtime._reconcile_sync()
        assert runtime.strategy_implementations == []
        _holds_no_authority(runtime, strategy, generation)

    @pytest.mark.parametrize('missing', ['class_name', 'module'])
    def test_control_a_disarm_lands_when_the_entry_that_cannot_load_comes_after_it(self, service, missing):
        runtime, strategy, generation = _armed(service)
        service.write([service.entry(auto_execute=False), service.entry(name='broken', **{missing: ...})])
        runtime._reconcile_sync()
        assert runtime.get_strategy('review').ctx.auto_execute is False
        _holds_no_authority(runtime, strategy, generation)

    # An entry can fail in two places. One without module / class_name RAISES out
    # of the loader: it used to stop the pass (BUG-15, below) and is now a
    # refused entry. Every other failure happens INSIDE the loader, which
    # records it for a bounded retry and returns - and then the only thing
    # between that entry and BUG-15's outcome is that the pass goes on to the
    # entries behind it.
    FAILS_INSIDE_THE_LOADER = {**BEFORE_THE_PRE_VALIDATION_RETIRE, **AFTER_THE_PRE_VALIDATION_RETIRE}

    @pytest.mark.parametrize('breakage', sorted(FAILS_INSIDE_THE_LOADER))
    def test_a_disarm_lands_when_an_earlier_entry_fails_inside_the_loader(self, service, breakage):
        runtime, strategy, generation = _armed(service)
        service.write([service.entry(name='broken', **self.FAILS_INSIDE_THE_LOADER[breakage]),
                       service.entry(auto_execute=False)])

        runtime._reconcile_sync()

        assert runtime.get_strategy('broken') is None and 'broken' in runtime._load_failures, 'it did fail to load'
        current = runtime.get_strategy('review')
        assert current is not strategy and current.ctx.auto_execute is False, 'the disarm behind it was applied'
        assert not runtime._opening_authorized('review', current.ctx.deployment_generation)
        _holds_no_authority(runtime, strategy, generation)

    AHEAD = ['one entry that cannot load', 'a sound entry and one that cannot load', 'two entries that cannot load']
    TAKES_AUTHORITY_AWAY = {
        'a disarm': dict(auto_execute=False),
        'an edit': dict(params={'THRESHOLD': 6}),
        'an edit that does not load': dict(bar_size='7 parsecs'),
        'a paper_only flag on a live service': dict(paper_only=True),
    }

    @pytest.mark.parametrize('ahead', AHEAD)
    @pytest.mark.parametrize('instruction', sorted(TAKES_AUTHORITY_AWAY))
    @pytest.mark.parametrize('breakage', ['weekly bars', 'a class the module does not define'])
    def test_whatever_takes_authority_away_lands_wherever_the_failing_entries_stand(
            self, service, ahead, instruction, breakage):
        """One breakage from each side of the loader's own retire; the entry that
        takes authority away is always the LAST of the file."""
        runtime, strategy, generation = _armed(service)
        runtime.paper_trading = instruction != 'a paper_only flag on a live service'
        broken = service.entry(name='broken', **self.FAILS_INSIDE_THE_LOADER[breakage])
        entries = {
            'one entry that cannot load': [broken],
            'a sound entry and one that cannot load': [service.entry(name='sound'), broken],
            'two entries that cannot load': [broken, service.entry(name='gone', module='deleted.py')],
        }[ahead]
        service.write(entries + [service.entry(**self.TAKES_AUTHORITY_AWAY[instruction])])

        runtime._reconcile_sync()

        _holds_no_authority(runtime, strategy, generation)
        current = runtime.get_strategy('review')
        if instruction == 'a disarm':
            assert current is not strategy and current.ctx.auto_execute is False
            assert not runtime._opening_authorized('review', current.ctx.deployment_generation)
        elif instruction == 'an edit':
            assert current is not strategy and current.THRESHOLD == 6
            assert runtime._opening_authorized('review', current.ctx.deployment_generation), (
                'the operator enabled it: it trades on, under the new generation only')
        else:
            assert current is None and strategy in runtime._retired_strategies
        assert runtime.get_strategy('broken') is None and runtime.get_strategy('gone') is None
        assert (runtime.get_strategy('sound') is not None) == ('sound' in ahead)

    def test_the_retries_of_the_failing_entry_never_undo_what_was_applied_behind_it(self, service):
        """The failing entry is offered to the loader again on the following
        passes, a bounded number of times. Each of those passes reads the whole
        file again."""
        runtime, strategy, generation = _armed(service)
        service.write([service.entry(name='broken', bar_size='1 week'), service.entry(auto_execute=False)])
        for _ in range(6):                               # the first pass, every retry, and two passes beyond
            runtime._reconcile_sync()
            current = runtime.get_strategy('review')
            assert current is not None and current.ctx.auto_execute is False
            assert not runtime._opening_authorized('review', current.ctx.deployment_generation)
            _holds_no_authority(runtime, strategy, generation)
            assert runtime.get_strategy('broken') is None

    @pytest.mark.parametrize('breakage', ['weekly bars', 'a class the module does not define'])
    def test_an_instruction_given_later_lands_behind_an_entry_the_loader_gave_up_on(self, service, breakage):
        """The failing entry has stood in the file through all of its retries.
        The loader has given up on it; it has not given up on the file."""
        runtime, strategy, generation = _armed(service)
        broken = service.entry(name='broken', **self.FAILS_INSIDE_THE_LOADER[breakage])
        service.write([broken, service.entry()])
        for _ in range(6):
            runtime._reconcile_sync()
        assert runtime.get_strategy('review') is strategy, 'an unchanged entry is not reloaded by its neighbour\'s retries'
        assert runtime._opening_authorized('review', generation)

        service.write([broken, service.entry(auto_execute=False)])     # days later, the operator disarms 'review'
        runtime._reconcile_sync()

        current = runtime.get_strategy('review')
        assert current is not strategy and current.ctx.auto_execute is False
        assert not runtime._opening_authorized('review', current.ctx.deployment_generation)
        _holds_no_authority(runtime, strategy, generation)

    def test_a_deployment_behind_an_entry_that_cannot_load_is_loaded(self, service):
        service.write([service.entry(name='broken', class_name='Missing'), service.entry(name='second'),
                       service.entry(name='third', auto_execute=False)])
        runtime = service.start()
        loaded = {s.name: s for s in runtime.strategy_implementations}
        assert sorted(loaded) == ['second', 'third']
        assert [loaded[name].ctx.auto_execute for name in ('second', 'third')] == [True, False]

    # BUG-15, first half: load_strategy raises for an entry without module /
    # class_name before its try; config_loader stopped mid-file, and every
    # later entry - here a disarm - was never applied.
    @pytest.mark.parametrize('missing', ['class_name', 'module'])
    def test_a_disarm_lands_when_an_earlier_entry_cannot_load(self, service, missing):
        runtime, strategy, generation = _armed(service)
        service.write([service.entry(name='broken', **{missing: ...}), service.entry(auto_execute=False)])
        for _ in range(3):
            runtime._reconcile_sync()
        current = runtime.get_strategy('review')
        assert current is None or current.ctx.auto_execute is False
        assert not runtime._opening_authorized('review', generation)

    # BUG-15, second half: a file that is emptied, comment-only or has lost its
    # strategies key was a WARNING and a no-op with the mtime advanced; armed
    # strategies stayed RUNNING and authorized.
    @pytest.mark.parametrize('text', ['', '# every strategy removed\n', 'other: 1\n'])
    def test_an_emptied_file_is_not_silently_accepted_while_strategies_keep_trading(self, service, text, caplog):
        """Either nothing it no longer lists can open, or the file is refused out
        loud and offered again - never accepted as applied with everything armed."""
        runtime, strategy, generation = _armed(service)
        applied = runtime._config_mtime
        service.write_text(text)
        with caplog.at_level(logging.ERROR):
            runtime._reconcile_sync()
        still_authorized = runtime._opening_authorized('review', generation)
        refused_loudly = (runtime._config_mtime == applied
                          and any(record.levelno >= logging.ERROR for record in caplog.records))
        assert not still_authorized or refused_loudly


# ---------------------------------------------------------------------------
# What is stored is the operator's last instruction, whatever state it met.
# ---------------------------------------------------------------------------
#
# Every disable above was given to a RUNNING strategy, and every enable that was
# stored had succeeded. So two wrong runtimes passed every example in this file,
# and only the state machine in tests/test_runtime_authority_machine.py could
# notice either - in some of its runs:
#
# * one that stores a disable only when the strategy was RUNNING. The store then
#   still says "enabled" for a strategy the operator disabled after its worker
#   had died, or while it waited for its history - and the next restart of the
#   service, or the next edit of its entry, starts it: RUNNING, and authorized
#   to open;
# * one that stores an enable before the strategy has accepted it. An enable the
#   operator was told had FAILED is then carried out by the next restart.
#
# The store holds an instruction, not a state. The examples below give the
# instruction in every state a deployed strategy can be in, each reached the
# way the service reaches it, and then do the two things that read the store: a
# restart, and a reload of an edited entry or source. (An enable whose WORKER
# could not start, and one the gauntlet refused, need a child process and a
# gauntlet store: tests/test_runtime_gauntlet_enable.py.)
#
# The enable of a deployed strategy is reported to the operator as failed in
# four cases, and "an enable that failed is not carried out later" is pinned as
# working for three of them: the strategy's own enable() RAISES (here), its
# worker cannot start, the gauntlet refuses it (both in
# tests/test_runtime_gauntlet_enable.py). The fourth is the one in which the
# runtime does not do it. A strategy's enable() may also ANSWER, without
# raising, a state that is not enabled; the RPC reports that as a failure like
# the others ("Strategy could not be enabled"), and the runtime has by then
# stored the enable. NEW-WP-13-1: the last tests of
# ``TestAnEnableIsStoredOnceTheStrategyHasAcceptedIt`` state the rule for that
# case and are ``xfail(strict)``.

_GATED = '''
import os

from trader.trading.strategy import Strategy, StrategyState

_BESIDE = os.path.dirname(os.path.abspath(__file__))


class Gated(Strategy):
    """A strategy whose own enable() has a say, as strategies/smi_crossover.py's
    has: it raises while it cannot start at all, answers "waiting for my
    history" while that is missing, and runs otherwise. Each obstacle is a file
    beside this one, so that a test can put it there and take it away again.
    A file named answers-ERROR (-INSTALLED, -DISABLED) makes it ANSWER that
    state, without raising: an enable() that could not start and says so in
    what it returns."""
    THRESHOLD = 20

    def enable(self):
        if os.path.exists(os.path.join(_BESIDE, 'cannot-start')):
            raise ValueError('conids not set')
        if os.path.exists(os.path.join(_BESIDE, 'history-is-missing')):
            self.state = StrategyState.WAITING_HISTORICAL_DATA
            return self.state
        for refusal in ('ERROR', 'INSTALLED', 'DISABLED'):
            if os.path.exists(os.path.join(_BESIDE, 'answers-' + refusal)):
                self.state = StrategyState[refusal]
                return self.state
        return super().enable()

    def on_prices(self, prices):
        return None
'''

AFTERWARDS = ['a restart', 'a parameter edit', 'a source edit']


def _gated(service):
    """'review' deployed and armed as a ``Gated`` strategy, in a service that has
    just started. Nobody has enabled or disabled it."""
    module = _write_strategy(service.strategies, 'gated', _GATED)
    deployed_as = dict(module=str(module), class_name='Gated')
    service.write([service.entry(**deployed_as)])
    runtime = service.start()
    strategy = runtime.get_strategy('review')
    assert strategy.state == StrategyState.INSTALLED and strategy.ctx.auto_execute is True
    return runtime, strategy, deployed_as, module


def _what_reads_the_store(service, runtime, deployed_as, module, afterwards):
    """The service after a restart, or after a reload of the edited entry or
    source in the same process: (the runtime now serving, the deployment of
    'review' it holds, whether that deployment may open)."""
    if afterwards == 'a restart':
        runtime = service.start()
    elif afterwards == 'a parameter edit':
        service.write([service.entry(params={'THRESHOLD': 9}, **deployed_as)])
        runtime._reconcile_sync()
    else:
        module.write_text(_GATED + '\n# edited\n')
        runtime._reconcile_sync()
    current = runtime.get_strategy('review')
    assert current is not None, 'the deployment did not load'
    return runtime, current, runtime._opening_authorized('review', current.ctx.deployment_generation)


def _the_scenario_must_hold(step, *args):
    """A step that sets a scenario up, in a test whose last assertion is a
    strict xfail. An xfail that its own scenario can satisfy by breaking pins
    nothing, so a step that does not hold FAILS the test: the xfails that use
    this expect an AssertionError from their last line, and nothing else."""
    try:
        return step(*args)
    except AssertionError as broken:
        pytest.fail(f'the scenario is broken, which is not the defect this test pins: {broken}')


def _enabled_and_then_disabled(runtime):
    assert runtime.enable_strategy('review') == StrategyState.RUNNING
    assert runtime.disable_strategy('review') == StrategyState.DISABLED


class TestADisableIsStoredWhateverStateItFindsTheStrategyIn:
    # The state the disable finds the strategy in, and how it got there. None:
    # the state is beside the point - what matters is that the store says ENABLED.
    FOUND = {
        'INSTALLED - nobody had enabled it': StrategyState.INSTALLED,
        'WAITING_HISTORICAL_DATA - enabled, and waiting for its history': StrategyState.WAITING_HISTORICAL_DATA,
        'ERROR - enabled, and its worker had died': StrategyState.ERROR,
        'ERROR - enabled, and one of its instruments could not be resolved at startup': StrategyState.ERROR,
        'DISABLED - by an earlier disable that could not be stored': None,
    }

    def _found(self, service, monkeypatch, found):
        missing = service.strategies / 'history-is-missing'
        runtime, strategy, deployed_as, module = _gated(service)
        if found.startswith('WAITING'):
            missing.touch()
            assert runtime.enable_strategy('review') == StrategyState.WAITING_HISTORICAL_DATA
        elif not found.startswith('INSTALLED'):
            assert runtime.enable_strategy('review') == StrategyState.RUNNING
            generation = strategy.ctx.deployment_generation
            assert runtime._opening_authorized('review', generation)
            if 'worker' in found:
                runtime._callback_error(strategy, CallbackFailure(
                    None, None, generation, 'CallbackWorkerError', 'strategy process exited while idle'))
            elif 'instruments' in found:
                # What the service's startup does with a conId the trader cannot resolve.
                strategy.on_error(Exception('could not find security definition for conId 4391'))
            else:
                with _the_store_cannot_be_read(monkeypatch):
                    try:
                        runtime.disable_strategy('review')       # BUG-14: answered DISABLED, and lost
                    except Exception:                            # noqa: BLE001
                        pass                                     # a repaired runtime may say so instead
                assert runtime._load_enabled('review') is True, 'the store still says ENABLED'
        if self.FOUND[found] is not None:
            assert strategy.state == self.FOUND[found]
        return runtime, strategy, deployed_as, module, missing

    @pytest.mark.parametrize('afterwards', AFTERWARDS)
    @pytest.mark.parametrize('found', sorted(FOUND))
    def test_a_disable_is_the_instruction_that_stands(self, service, monkeypatch, found, afterwards):
        runtime, strategy, deployed_as, module, missing = self._found(service, monkeypatch, found)

        assert runtime.disable_strategy('review') == StrategyState.DISABLED
        # By now its history is there: nothing but the stored disable holds it back.
        missing.unlink(missing_ok=True)

        _, current, reopened = _what_reads_the_store(service, runtime, deployed_as, module, afterwards)

        assert current is not strategy, 'a new process, or a new deployment of the edited entry'
        assert current.state == StrategyState.DISABLED and not reopened, (
            f'the operator disabled it while it was {found}; after {afterwards} the strategy is '
            f'{current.state.name}, authorized to open: {reopened}')
        assert current.ctx.auto_execute is True, 'still armed: the disable is all that keeps it from opening'

    @pytest.mark.parametrize('found', sorted(FOUND))
    def test_the_rpc_reports_the_disable_as_done_and_it_is_what_was_stored(self, service, monkeypatch, found):
        runtime, strategy, _, _, _ = self._found(service, monkeypatch, found)
        answer = asyncio.run(StrategyServiceApi(runtime).disable_strategy('review'))
        assert answer.is_success() and answer.obj == StrategyState.DISABLED
        assert runtime._load_enabled('review') is False, 'what it reported is what it stored'

    @pytest.mark.parametrize('found', sorted(label for label, state in FOUND.items()
                                             if state in (StrategyState.WAITING_HISTORICAL_DATA, StrategyState.ERROR)))
    def test_control_without_the_disable_the_same_restart_starts_the_strategy(self, service, monkeypatch, found):
        """Why the disable has to be stored in these states: the store says
        ENABLED from the enable that preceded them, and a restart acts on it."""
        runtime, strategy, deployed_as, module, missing = self._found(service, monkeypatch, found)
        missing.unlink(missing_ok=True)

        _, current, reopened = _what_reads_the_store(service, runtime, deployed_as, module, 'a restart')

        assert current.state == StrategyState.RUNNING and reopened


class TestAnEnableIsStoredOnceTheStrategyHasAcceptedIt:
    """The rule the class is named for, and how far the runtime keeps it. An
    enable() that RAISES has not accepted, and nothing is stored; one that
    answers WAITING_HISTORICAL_DATA has, and the enable stands. One that ANSWERS
    a state that is not enabled has not accepted either - the operator is told
    so - and the runtime stores the enable all the same: NEW-WP-13-1, the
    strict xfails at the end of the class."""

    PREVIOUSLY = {'nobody had enabled or disabled it': StrategyState.INSTALLED,
                  'the operator had disabled it': StrategyState.DISABLED}

    @pytest.mark.parametrize('afterwards', AFTERWARDS)
    @pytest.mark.parametrize('previously', sorted(PREVIOUSLY))
    def test_an_enable_the_strategy_refused_is_not_carried_out_later(self, service, previously, afterwards):
        """The strategy's own enable() raised and the operator was told so. What
        stopped it is then put right - and nobody asks for it to be enabled again."""
        obstacle = service.strategies / 'cannot-start'
        runtime, strategy, deployed_as, module = _gated(service)
        if previously == 'the operator had disabled it':
            assert runtime.enable_strategy('review') == StrategyState.RUNNING
            assert runtime.disable_strategy('review') == StrategyState.DISABLED

        obstacle.touch()
        answer = asyncio.run(StrategyServiceApi(runtime).enable_strategy('review'))
        assert not answer.is_success() and 'conids not set' in str(answer.error), 'the operator was told it failed'
        assert strategy.state == self.PREVIOUSLY[previously], 'and the strategy is where it was'
        assert not runtime._opening_authorized('review', strategy.ctx.deployment_generation)
        obstacle.unlink()

        _, current, reopened = _what_reads_the_store(service, runtime, deployed_as, module, afterwards)

        assert current.state == self.PREVIOUSLY[previously] and not reopened, (
            f'{previously}, then an enable failed; after {afterwards} the strategy is {current.state.name}, '
            f'authorized to open: {reopened}')

    @pytest.mark.parametrize('afterwards', AFTERWARDS)
    def test_an_enable_answered_waiting_for_history_is_the_instruction_that_stands(self, service, afterwards):
        """Not a failure: the RPC answers success with WAITING_HISTORICAL_DATA.
        The operator did enable it, and once its history is there the restart
        (or the reload) that reads the store is what starts it."""
        missing = service.strategies / 'history-is-missing'
        runtime, strategy, deployed_as, module = _gated(service)
        missing.touch()

        answer = asyncio.run(StrategyServiceApi(runtime).enable_strategy('review'))
        assert answer.is_success() and answer.obj == StrategyState.WAITING_HISTORICAL_DATA
        assert not runtime._opening_authorized('review', strategy.ctx.deployment_generation), 'waiting is not running'
        missing.unlink()                                 # its history arrives

        runtime, current, reopened = _what_reads_the_store(service, runtime, deployed_as, module, afterwards)

        assert current.state == StrategyState.RUNNING and reopened, (
            f'enabled, and answered WAITING_HISTORICAL_DATA; after {afterwards} with its history there the '
            f'strategy is {current.state.name}, authorized to open: {reopened}')
        assert not runtime._opening_authorized('review', strategy.ctx.deployment_generation), (
            'under a generation of its own, never the one it waited under')

    def test_control_while_its_history_is_still_missing_a_restart_leaves_it_waiting(self, service):
        missing = service.strategies / 'history-is-missing'
        runtime, strategy, deployed_as, module = _gated(service)
        missing.touch()
        assert runtime.enable_strategy('review') == StrategyState.WAITING_HISTORICAL_DATA

        _, current, reopened = _what_reads_the_store(service, runtime, deployed_as, module, 'a restart')

        assert current.state == StrategyState.WAITING_HISTORICAL_DATA and not reopened

    # ---- NEW-WP-13-1 ---------------------------------------------------------
    #
    # ``Strategy.enable()`` returns a state, and nothing obliges a strategy to
    # raise when it cannot start: it may set itself to ERROR and return that
    # (``on_error`` is the base class's own way of setting it), or leave itself
    # INSTALLED or DISABLED. ``StrategyRuntime.enable_strategy`` takes whatever
    # comes back, grants the deployment a generation, STORES THE ENABLE and
    # returns the state; ``StrategyServiceApi.enable_strategy`` then tells the
    # operator "Strategy could not be enabled". In this process nothing runs and
    # nothing can open - the first test below, which holds - and the store says
    # "enabled". The next restart of the service (``supervise()`` restarts a
    # crashed service by itself), or the next edit of the entry or of the
    # source, starts the strategy: RUNNING, and authorized to open. Where the
    # operator had DISABLED the strategy, the enable they were told had failed
    # has also replaced the disable that was stored.

    ANSWERS = ['ERROR', 'INSTALLED', 'DISABLED']

    def _asked_to_enable_while_it_answers(self, service, answers, previously):
        """'review' as ``_gated`` deploys it and ``previously`` as above; then
        the operator's enable, given through the RPC while the strategy's own
        enable() answers ``answers``. Whatever made it answer so is out of the
        way again when this returns (runtime, strategy, deployed_as, module, the
        RPC's answer, the state the strategy was left in, whether it could open)."""
        obstacle = service.strategies / f'answers-{answers}'
        runtime, strategy, deployed_as, module = _the_scenario_must_hold(_gated, service)
        if previously == 'the operator had disabled it':
            _the_scenario_must_hold(_enabled_and_then_disabled, runtime)
        obstacle.touch()
        try:
            answer = asyncio.run(StrategyServiceApi(runtime).enable_strategy('review'))
        finally:
            obstacle.unlink()
        left_in = strategy.state
        could_open = runtime._opening_authorized('review', strategy.ctx.deployment_generation)
        return runtime, strategy, deployed_as, module, answer, left_in, could_open

    @pytest.mark.parametrize('previously', sorted(PREVIOUSLY))
    @pytest.mark.parametrize('answers', ANSWERS)
    def test_an_enable_the_strategy_answered_as_not_enabled_starts_nothing_in_this_process(
            self, service, answers, previously):
        """What is right today, and stays right however NEW-WP-13-1 is put
        right: the strategy is left in the state its own enable() answered, and
        it cannot open."""
        _, strategy, _, _, _, left_in, could_open = self._asked_to_enable_while_it_answers(
            service, answers, previously)
        assert left_in == StrategyState[answers], 'the strategy did answer it'
        assert not could_open
        assert strategy.ctx.auto_execute is True, 'armed: its state is all that keeps it from opening'

    @pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
        "NEW-WP-13-1: an enable that the strategy's own enable() ANSWERS with a state that is not enabled "
        '(ERROR, INSTALLED or DISABLED; no exception) is reported to the operator as failed and is stored '
        'as enabled all the same - the next restart, or the next edit of the entry or of the source, '
        'starts the strategy RUNNING and authorized to open'))
    @pytest.mark.parametrize('afterwards', AFTERWARDS)
    @pytest.mark.parametrize('previously', sorted(PREVIOUSLY))
    @pytest.mark.parametrize('answers', ANSWERS)
    def test_an_enable_the_operator_was_told_had_failed_is_not_carried_out_later(
            self, service, answers, previously, afterwards):
        """Either the operator is not told that the enable failed, or nothing
        carries it out later - not a restart, and not an edit. Written for
        either repair: an enable answered so is not stored, or it is stored and
        the operator is told what was done with it."""
        runtime, strategy, deployed_as, module, answer, left_in, _ = self._asked_to_enable_while_it_answers(
            service, answers, previously)

        _, current, reopened = _the_scenario_must_hold(
            _what_reads_the_store, service, runtime, deployed_as, module, afterwards)

        started = current.state in (StrategyState.RUNNING, StrategyState.WAITING_HISTORICAL_DATA)
        assert answer.is_success() or not (started or reopened), (
            f'{previously}; then its own enable() answered {left_in.name} and the operator was told '
            f'{answer.error!r}. After {afterwards} the strategy is {current.state.name}, authorized to open: '
            f'{reopened}')
