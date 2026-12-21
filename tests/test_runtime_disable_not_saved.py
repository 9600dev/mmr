"""A disable that could not be saved is not answered as done (BUG-14, the half that is fixed).

``StrategyRuntime.disable_strategy`` does two things. In the running process it
revokes the strategy's opening authority, stops its worker and marks it
DISABLED. Then it stores the instruction, so that the next start of the service
loads the strategy DISABLED. Until 2026-12-11 a failure of that write was a
WARNING and the answer was still DISABLED: the operator read ``Disabled: <name>``
and the next restart - or the next edit of the entry or of its source - brought
the strategy back RUNNING and authorized to open.

What is stated here, for every way the write can fail:

* the in-process disable happens whatever the store does: state, worker,
  authority, and a BUY that was computed before it;
* the failure is the ANSWER. ``disable_strategy`` raises a ``RuntimeError`` whose
  text leads with the state (the CLI prints it after ``Disable failed:``), the
  RPC answers a failure, and that failure crosses the RPC's restricted
  unpickler as itself - whatever class the store's own error was;
* an exit is untouched: after such a disable the time exit of the strategy's
  holding and an operator's close reach the broker, and a SELL the strategy had
  already computed gets the same decision from the executor - each exactly as
  after a disable that was saved, which is the reference in every case;
* an ENABLE whose write fails is still a warning and still RUNNING. An enable
  that is lost is undone by a restart, which is the closed direction.

What was NOT fixed then: the disable did not survive a restart. Whether the
runtime should keep trying to save it was decision N11, and the last test
pinned the gap as ``xfail(strict)``. The owner's answer (decision 31,
2026-12-13) is that it does: every reconcile pass writes the disable again
until it lands, and until then it is also what a reload restores. That test
passes since, and the failure's text says so. Everything the retry itself has
to do - and the one thing it does not, a restart while the store is still
down - is stated in tests/test_runtime_disable_retry.py.

Real ``StrategyRuntime`` and a real ``AutoExecutor`` over temporary files and one
temporary database (the stack of tests/test_runtime_authority_machine.py). The
child process and the broker are that file's stand-ins.
"""
import argparse
import asyncio
import json
import logging
import pickle
from contextlib import contextmanager

import pandas as pd
import pytest

import trader.mmr_cli as cli
from test_runtime_authority_machine import (  # noqa: F401  (_environment: the stack's autouse fixture)
    BASE, ELSEWHERE, Stack, _EXECUTOR_NOW, _armed_and_running, _dispatch_one_bar, _environment)
from trader.data.duckdb_store import SHADOWED_DB_MARKER, DuckDBConnection
from trader.messaging.clientserver import pack, unpack
from trader.messaging.strategy_service_api import StrategyServiceApi
from trader.objects import Action
from trader.strategy.callback_worker import CallbackResult
from trader.trading.strategy import Signal, StrategyState

HELD = 2222                                              # BHP, one of the three instruments 'alpha' declares


# ---------------------------------------------------------------------------
# The ways the state write can fail.
# ---------------------------------------------------------------------------
#
# Two are the seams the write goes through, made to raise (the second is what
# WP-13's pins use). Two are failures nothing here invents: the store's own
# refusal of a database a container volume shadows - raised while the
# connection manager is being built - and DuckDB's refusal of a file that is
# not a database, raised inside the transaction helper.

def _get_instance_raises(stack, patched, tmp_path):
    def refused(cls, db_path):
        raise PermissionError(13, 'Permission denied', db_path)
    patched.setattr(DuckDBConnection, 'get_instance', classmethod(refused))
    return PermissionError


def _execute_atomic_raises(stack, patched, tmp_path):
    def locked(self, fn, *args, **kwargs):
        raise OSError('database is locked')
    patched.setattr(DuckDBConnection, 'execute_atomic', locked)
    return OSError


def _a_shadowed_database(stack, patched, tmp_path):
    from trader.data.duckdb_store import ShadowedDatabaseError
    shadowed = tmp_path / 'shadowed'
    shadowed.mkdir()
    (shadowed / SHADOWED_DB_MARKER).write_text('')
    patched.delenv('MMR_ALLOW_HOST_DB', raising=False)
    patched.setattr(stack.runtime, 'duckdb_path', str(shadowed / 'mmr.duckdb'))
    return ShadowedDatabaseError


def _a_file_that_is_not_a_database(stack, patched, tmp_path):
    import duckdb
    garbage = tmp_path / 'not_a_database.duckdb'
    garbage.write_bytes(b'this is not a database' * 64)
    patched.setattr(stack.runtime, 'duckdb_path', str(garbage))
    return duckdb.IOException


WAYS = {
    'get_instance raises': _get_instance_raises,
    'execute_atomic raises': _execute_atomic_raises,
    'the database is shadowed by a container volume': _a_shadowed_database,
    'the file is not a database': _a_file_that_is_not_a_database,
}


@contextmanager
def _the_state_cannot_be_saved(stack, way, monkeypatch, tmp_path):
    """The store fails for the duration - and only for it: the executor keeps
    its own state in the same database, and has to read it again afterwards."""
    with monkeypatch.context() as patched:
        yield WAYS[way](stack, patched, tmp_path)


@pytest.fixture
def stack(tmp_path):
    built = Stack(tmp_path)
    yield built
    built.close()


def _disable_that_is_not_saved(stack, way, monkeypatch, tmp_path, name='alpha'):
    """The disable, with the store failing. Returns the error it raised."""
    with _the_state_cannot_be_saved(stack, way, monkeypatch, tmp_path):
        with pytest.raises(RuntimeError) as raised:
            stack.runtime.disable_strategy(name)
    return raised.value


def _a_signal_comes_back(stack, item, action, **exit_rule):
    """The computation ``item`` returns ``action``; the executor then runs."""
    _EXECUTOR_NOW[0] = pd.Timestamp(item.bar_ts) + pd.Timedelta(seconds=70)
    item.worker.inbox.remove(item)
    item.on_result(CallbackResult(item.conid, item.bar_ts, item.generation,
                                  Signal('x', action, 0.6, 0.4, conid=ELSEWHERE, quantity=7, **exit_rule)))
    stack.run_executor()


def _orders(stack):
    """What reached the broker, in order: (side, symbol, quantity) of every proposal that was approved."""
    return [(call['action'], call['symbol'], call['quantity']) for call in stack.sdk.propose_calls]


# ---------------------------------------------------------------------------
# The disable happens in this process whatever the store does.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('way', sorted(WAYS))
class TestTheDisableHappensInThisProcess:
    def test_the_strategy_is_disabled_its_worker_stopped_and_its_authority_gone(
            self, stack, way, monkeypatch, tmp_path):
        strategy = _armed_and_running(stack)
        generation = strategy.ctx.deployment_generation
        worker = stack.worker('alpha')
        assert worker is not None and not worker.stopped and stack.authorized('alpha', generation)

        _disable_that_is_not_saved(stack, way, monkeypatch, tmp_path)

        assert strategy.state == StrategyState.DISABLED
        assert worker.stopped and stack.worker('alpha') is None, 'the child process is gone'
        assert not stack.authorized('alpha', generation)
        assert stack.current_generation('alpha') is None, 'no generation is current for it'
        assert stack.runtime.get_strategy('alpha') is strategy, 'still loaded: its holdings stay managed'

    def test_a_buy_computed_before_it_opens_nothing(self, stack, way, monkeypatch, tmp_path):
        _armed_and_running(stack)
        waiting = _dispatch_one_bar(stack, HELD)         # computed while the strategy was armed

        _disable_that_is_not_saved(stack, way, monkeypatch, tmp_path)
        _a_signal_comes_back(stack, waiting, Action.BUY)

        assert _orders(stack) == [] and stack.sdk.approve_calls == [] and stack.sdk.broker == {}

    def test_no_bar_is_handed_to_its_code_afterwards(self, stack, way, monkeypatch, tmp_path):
        _armed_and_running(stack)
        _disable_that_is_not_saved(stack, way, monkeypatch, tmp_path)
        for _ in range(3):
            stack.bar(HELD)
        assert stack.in_flight() == []


# ---------------------------------------------------------------------------
# The failure is the answer.
# ---------------------------------------------------------------------------

# Words a caller classifies a reply by (the remediation plan's rule R9). The
# sentence this fix adds must not introduce one: 'unknown' or 'timed out' in a
# reply reads, to the code that reads replies, as an order that may be live.
CLASSIFYING_WORDS = ('unknown:', 'deferred:', 'partial:', 'unknown', 'timeout', 'timed out', 'connection',
                     'reject', 'refus', 'risk gate', 'margin', 'leverage')


@pytest.mark.parametrize('way', sorted(WAYS))
class TestTheFailureIsTheAnswer:
    def test_disable_raises_a_builtin_error_whose_text_leads_with_the_state(self, stack, way, monkeypatch, tmp_path):
        _armed_and_running(stack)
        with _the_state_cannot_be_saved(stack, way, monkeypatch, tmp_path) as store_error:
            with pytest.raises(RuntimeError) as raised:
                stack.runtime.disable_strategy('alpha')

        error = raised.value
        assert type(error) is RuntimeError, 'a builtin type crosses the restricted unpickler as itself'
        assert isinstance(error.__cause__, store_error), 'and the store\'s own error is its cause'
        text = str(error)
        assert text.startswith('alpha IS disabled in this process'), 'the CLI prints it after "Disable failed:"'
        assert 'the disable was NOT saved' in text
        assert f'{type(error.__cause__).__name__}: {error.__cause__}' in text, 'the cause is named, type and text'
        assert 'restart' in text and 'strategy_runtime.yaml' in text, 'what undoes it, and the route that works'

    def test_it_is_said_once_at_error(self, stack, way, monkeypatch, tmp_path, caplog):
        _armed_and_running(stack)
        with caplog.at_level(logging.WARNING):
            error = _disable_that_is_not_saved(stack, way, monkeypatch, tmp_path)
        said = [record for record in caplog.records if 'NOT saved' in record.getMessage()]
        assert [(record.levelno, record.getMessage()) for record in said] == [(logging.ERROR, str(error))]
        assert not [record for record in caplog.records if 'could not persist enabled-state' in record.getMessage()], (
            'the old WARNING, which is all a failed disable used to be')

    def test_the_rpc_answers_a_failure(self, stack, way, monkeypatch, tmp_path):
        strategy = _armed_and_running(stack)
        with _the_state_cannot_be_saved(stack, way, monkeypatch, tmp_path):
            answer = asyncio.run(StrategyServiceApi(stack.runtime).disable_strategy('alpha'))

        assert not answer.is_success() and answer.obj is None
        assert str(answer.error).startswith('alpha IS disabled in this process')
        assert 'the disable was NOT saved' in str(answer.error)
        assert type(answer.exception) is RuntimeError and str(answer.exception) == answer.error
        assert strategy.state == StrategyState.DISABLED, 'and it is true: the strategy is disabled here'

    def test_the_answer_crosses_the_rpc_wire_as_itself(self, stack, way, monkeypatch, tmp_path):
        """The reply is decoded by a restricted unpickler that refuses exception
        classes outside its table. A reply it cannot decode reaches the caller
        as a timeout: 'the disable timed out' for a disable that was refused in
        plain words."""
        _armed_and_running(stack)
        with _the_state_cannot_be_saved(stack, way, monkeypatch, tmp_path):
            answer = asyncio.run(StrategyServiceApi(stack.runtime).disable_strategy('alpha'))

        for received in (unpack(pack(answer)), pickle.loads(pickle.dumps(answer))):
            assert not received.is_success() and received.obj is None
            assert received.error == answer.error
            assert type(received.exception) is RuntimeError
            assert str(received.exception) == answer.error

    def test_the_command_line_prints_the_state_after_disable_failed(self, stack, way, monkeypatch, tmp_path, capsys):
        _armed_and_running(stack)
        with _the_state_cannot_be_saved(stack, way, monkeypatch, tmp_path):
            answer = asyncio.run(StrategyServiceApi(stack.runtime).disable_strategy('alpha'))
        monkeypatch.setattr(cli, '_json_mode', True)
        monkeypatch.setattr(cli, '_exit_code', 0)

        cli._handle_strategies(argparse.Namespace(disable_strategy=lambda name: answer),
                               argparse.Namespace(strat_action='disable', name='alpha'))

        printed = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
        assert printed['success'] is False and cli._exit_code == 1
        assert printed['message'].startswith('Disable failed: alpha IS disabled in this process (no new entries); '
                                             'the disable was NOT saved (')


class TestTheSentenceItself:
    def test_it_introduces_no_word_a_caller_classifies_replies_by(self, stack, monkeypatch, tmp_path):
        """Checked on the sentence, with a cause that brings no word of its own."""
        _armed_and_running(stack)
        text = str(_disable_that_is_not_saved(stack, 'execute_atomic raises', monkeypatch, tmp_path)).lower()
        assert 'oserror: database is locked' in text
        assert [word for word in CLASSIFYING_WORDS if word in text] == []

    def test_it_says_what_is_true_what_is_not_and_what_to_do(self, stack, monkeypatch, tmp_path):
        _armed_and_running(stack)
        text = str(_disable_that_is_not_saved(stack, 'execute_atomic raises', monkeypatch, tmp_path))
        assert text == (
            'alpha IS disabled in this process (no new entries); the disable was NOT saved '
            '(OSError: database is locked): the save is retried on every reconcile pass until it succeeds, '
            'and until then a reload of its entry or source keeps it disabled, but a service restart '
            'restores its previous state - to be certain before a restart, retry the disable, or set '
            'auto_execute: false / remove the entry in strategy_runtime.yaml')


class TestWhatDidNotChange:
    def test_a_disable_that_is_saved_answers_disabled_and_says_nothing_at_error(self, stack, caplog):
        strategy = _armed_and_running(stack)
        with caplog.at_level(logging.WARNING):
            assert stack.runtime.disable_strategy('alpha') == StrategyState.DISABLED
        assert strategy.state == StrategyState.DISABLED
        assert not [record for record in caplog.records if record.levelno >= logging.ERROR]
        stack.start()
        assert stack.runtime.get_strategy('alpha').state == StrategyState.DISABLED, 'and it was saved'

    @pytest.mark.parametrize('way', sorted(WAYS))
    def test_a_strategy_nobody_deployed_is_an_error_state_and_the_store_is_not_asked(
            self, stack, way, monkeypatch, tmp_path):
        _armed_and_running(stack)
        with _the_state_cannot_be_saved(stack, way, monkeypatch, tmp_path):
            assert stack.runtime.disable_strategy('nobody') == StrategyState.ERROR
            answer = asyncio.run(StrategyServiceApi(stack.runtime).disable_strategy('nobody'))
        # (The words were 'Strategy not found or error' until 2026-12-22: the refusal now names the
        # strategy asked for and what is loaded. It is still a refusal, and the store is still not asked.)
        assert not answer.is_success()
        assert answer.error == ("no strategy named 'nobody' is loaded in strategy_service (loaded: alpha); "
                                '`mmr strategies` lists them')

    @pytest.mark.parametrize('way', sorted(WAYS))
    def test_the_retry_the_text_asks_for_is_saved_once_the_store_is_back(self, stack, way, monkeypatch, tmp_path):
        _armed_and_running(stack)
        _disable_that_is_not_saved(stack, way, monkeypatch, tmp_path)

        assert stack.runtime.disable_strategy('alpha') == StrategyState.DISABLED     # the store works again

        stack.start()
        again = stack.runtime.get_strategy('alpha')
        assert again.state == StrategyState.DISABLED
        assert not stack.authorized('alpha', again.ctx.deployment_generation)


# ---------------------------------------------------------------------------
# An enable whose write fails is still a warning.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('way', sorted(WAYS))
class TestAnEnableThatCouldNotBeSaved:
    def test_it_still_runs_and_says_so_at_warning(self, stack, way, monkeypatch, tmp_path, caplog):
        stack.entries['alpha'] = stack.entry('alpha')
        stack.apply()
        with caplog.at_level(logging.WARNING), _the_state_cannot_be_saved(stack, way, monkeypatch, tmp_path):
            state = stack.runtime.enable_strategy('alpha')

        strategy = stack.runtime.get_strategy('alpha')
        assert state == StrategyState.RUNNING and strategy.state == StrategyState.RUNNING
        assert stack.authorized('alpha', strategy.ctx.deployment_generation)
        said = [record for record in caplog.records if 'could not persist enabled-state for alpha' in record.getMessage()]
        assert [record.levelno for record in said] == [logging.WARNING]
        assert not [record for record in caplog.records if 'NOT saved' in record.getMessage()]

    def test_the_rpc_answers_success(self, stack, way, monkeypatch, tmp_path):
        stack.entries['alpha'] = stack.entry('alpha')
        stack.apply()
        with _the_state_cannot_be_saved(stack, way, monkeypatch, tmp_path):
            answer = asyncio.run(StrategyServiceApi(stack.runtime).enable_strategy('alpha'))
        assert answer.is_success() and answer.obj == StrategyState.RUNNING

    @pytest.mark.parametrize('stored', ['nothing', 'a disable'])
    def test_what_a_restart_brings_back_cannot_open(self, stack, way, monkeypatch, tmp_path, stored):
        """Why a lost enable is a warning and a lost disable is not: the state a
        restart falls back on is the one stored BEFORE the lost instruction."""
        stack.entries['alpha'] = stack.entry('alpha')
        stack.apply()
        if stored == 'a disable':
            assert stack.runtime.enable_strategy('alpha') == StrategyState.RUNNING
            assert stack.runtime.disable_strategy('alpha') == StrategyState.DISABLED
        with _the_state_cannot_be_saved(stack, way, monkeypatch, tmp_path):
            assert stack.runtime.enable_strategy('alpha') == StrategyState.RUNNING

        stack.start()

        again = stack.runtime.get_strategy('alpha')
        assert again.state != StrategyState.RUNNING
        assert not stack.authorized('alpha', again.ctx.deployment_generation)


# ---------------------------------------------------------------------------
# An exit is untouched.
# ---------------------------------------------------------------------------

def _holding(stack, **exit_rule):
    """'alpha' armed and running, holding 7 BHP it opened itself."""
    strategy = _armed_and_running(stack)
    _a_signal_comes_back(stack, _dispatch_one_bar(stack, HELD), Action.BUY, **exit_rule)
    assert _orders(stack) == [('BUY', 'BHP', 7.0)] and stack.sdk.broker == {HELD: 7.0}
    assert stack.executor.state.open_position('alpha', HELD)['quantity'] == 7.0
    return strategy


def _disabled(stack, saved, way, monkeypatch, tmp_path):
    if saved:
        assert stack.runtime.disable_strategy('alpha') == StrategyState.DISABLED
    else:
        _disable_that_is_not_saved(stack, way, monkeypatch, tmp_path)


SAVED_OR_NOT = [(True, 'execute_atomic raises')] + [(False, way) for way in sorted(WAYS)]
SAVED_OR_NOT_IDS = ['saved'] + [f'not saved: {way}' for way in sorted(WAYS)]


def _decisions(stack):
    """The executor's own record of what it did with each signal."""
    return stack.executor.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log ORDER BY rowid', fetch='all')


def _a_sell_computed_before_the_disable(directory, saved, way, monkeypatch):
    """A holding, a SELL already with the strategy's code, the disable, and
    then that SELL coming back. Returns what the executor and the broker saw."""
    directory.mkdir()
    stack = Stack(directory)
    try:
        _holding(stack)
        stack.bar(HELD)                                  # the next bar is with the strategy's code
        waiting, = stack.in_flight()
        _disabled(stack, saved, way, monkeypatch, directory)
        _a_signal_comes_back(stack, waiting, Action.SELL)
        # Proposal numbers are per stack; the decision is what is compared.
        decisions = [(action, decision) for action, decision, _reason in _decisions(stack)]
        return dict(orders=_orders(stack), approved=len(stack.sdk.approve_calls), broker=dict(stack.sdk.broker),
                    decisions=decisions, flat=stack.flat('alpha', HELD))
    finally:
        stack.close()


@pytest.mark.parametrize('way', sorted(WAYS))
def test_a_sell_computed_before_the_disable_is_decided_the_same_saved_or_not(way, monkeypatch, tmp_path):
    """What the executor does with a SELL its strategy computed before a
    disable is the executor's decision, and this change is not in it. The
    statement here is only that the decision does not depend on whether the
    disable's write succeeded: one stack disables with a working store, the
    other with a failing one, and everything that reached the executor and the
    broker is equal.

    (What that decision IS today: a SELL signal of a strategy that is not
    RUNNING is skipped - signal_decision.decide - on both sides. The holding is
    exited by its time exit, its broker stop or the operator, below. Whether
    such a SELL should close instead is not this file's to say, so no outcome
    is written down here: the saved disable is the reference.)"""
    reference = _a_sell_computed_before_the_disable(tmp_path / 'saved', True, way, monkeypatch)
    not_saved = _a_sell_computed_before_the_disable(tmp_path / 'not-saved', False, way, monkeypatch)

    assert not_saved == reference
    assert reference['orders'][0] == ('BUY', 'BHP', 7.0), 'the holding both sides started from'


@pytest.mark.parametrize('saved, way', SAVED_OR_NOT, ids=SAVED_OR_NOT_IDS)
class TestAnExitAfterTheDisable:
    """The exits a disabled strategy's holding has, after a disable that was
    saved (the control) and after one that was not, for every way the write can
    fail. What reaches the broker is the same."""

    def test_the_time_exit_of_its_holding_fires_on_the_bar_it_is_due(self, stack, saved, way, monkeypatch, tmp_path):
        _holding(stack, max_hold_bars=2)

        _disabled(stack, saved, way, monkeypatch, tmp_path)
        sold_after = []
        for _ in range(4):
            stack.bar(HELD)
            _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
            stack.run_executor()
            sold_after.append(_orders(stack)[1:])

        assert sold_after == [[], [('SELL', 'BHP', 7.0)], [('SELL', 'BHP', 7.0)], [('SELL', 'BHP', 7.0)]]
        assert stack.sdk.broker == {HELD: 0.0} and stack.flat('alpha', HELD)

    def test_an_operator_close_of_its_holding_goes_through_its_executor(self, stack, saved, way, monkeypatch, tmp_path):
        from test_intent_support import inline_worker
        _holding(stack)

        _disabled(stack, saved, way, monkeypatch, tmp_path)
        _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
        report = inline_worker(stack.executor).operator_close('alpha', HELD, 'the operator closes it')

        assert report['status'] in ('SUBMITTED', 'CLOSED'), report
        assert _orders(stack) == [('BUY', 'BHP', 7.0), ('SELL', 'BHP', 7.0)]
        assert stack.sdk.broker == {HELD: 0.0}


# ---------------------------------------------------------------------------
# What was still open (decision N11), and is closed by the retry (decision 31).
# ---------------------------------------------------------------------------

class TestWhatIsStillOpen:
    def test_a_disable_that_was_not_saved_holds_after_a_restart_once_the_store_is_back(
            self, stack, monkeypatch, tmp_path):
        """The weakest form of 'it sticks': the store fails for the disable
        only, works again afterwards, and the service gets reconcile passes
        before it restarts. An answer to N11 that retries the write passes
        this; 'the reported failure is enough' deletes it."""
        _armed_and_running(stack)
        _disable_that_is_not_saved(stack, 'execute_atomic raises', monkeypatch, tmp_path)
        for _ in range(3):
            stack.runtime._reconcile_sync()

        stack.start()

        again = stack.runtime.get_strategy('alpha')
        assert not stack.authorized('alpha', again.ctx.deployment_generation), (
            f'after a restart the strategy the operator disabled is {again.state.name} and may open')
