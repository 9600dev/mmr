"""`mmr strategies disable` on a busy database says what happened (BUG-310).

A disable does two things. In the running strategy service it revokes the
strategy's opening authority, stops its worker and marks it DISABLED, at once.
Then it saves the instruction - and when another process holds the trading
database (the nightly backup, a compaction, a sweep) the store waits for the
file for 55 to 110 seconds before it gives up. trader_service forwards the
request with a 20-second limit. So the operator read

    Disable failed: RPC disable_strategy timed out after 20s; outcome UNKNOWN

for a strategy that had been stopped twenty seconds earlier, and whether the
disable was saved was said only in the strategy service's log a minute later.
An operator who restarts the service "to be sure" before the save has landed
brings the strategy back as it was stored: able to open.

What is stated here:

1. the save of a DISABLE waits ``StrategyRuntime.DISABLE_SAVE_BUDGET_S`` for a
   database somebody else holds, and no longer; that bound and the three
   seconds a worker may take to stop are inside trader_service's limit;
2. past the bound the call answers the failure sentence it has always had for
   a disable that was not saved - the strategy IS disabled in this process, the
   disable was NOT saved, every reconcile pass retries it, a restart before
   then restores the previous state - naming the busy database, with none of
   the words a caller files a reply by;
3. the disable itself is untouched: no opening authority, no worker, DISABLED
   when the answer arrives; the unsaved disable is listed by the service's
   status and saved by the first reconcile pass after the file is let go;
4. a save that lands inside the bound answers DISABLED, as before. One that
   would have landed between the bound and the 20-second limit used to answer
   DISABLED and now answers the sentence, and is saved by the next pass;
5. nothing else waits less: an ENABLE (which nothing writes again) and every
   other write through the store keep the store's whole wait;
6. the store's per-file lock is waited for as before (another thread of this
   service may be inside a store call of its own); the time spent behind it
   counts, so a disable that got the lock late makes one open and answers;
7. the exits of the strategy's holding are what they are after any disable.

NOT built, and pinned at the end as a strict expected failure: a disable asked
while another thread of the service holds the store's per-file lock, or the
deployment lock, for longer than trader_service's limit is still answered by
that limit. Both waits are stated as "for as long as it takes" by
tests/test_runtime_disable_retry.py
(``test_the_operators_own_instruction_still_waits_for_both_locks``), which
this unit's brief does not name for revision.

The first test has no seam: a second process holds the database file, and the
request crosses two real RPC servers - trader_service's forward with its own
20-second limit, then the strategy service. The others put the file's holder
and the clock in the test's hands (``Held``), so that fifteen seconds cost
nothing and are exactly fifteen.

Real ``StrategyRuntime`` and ``AutoExecutor`` over temporary files and one
temporary database (the stack of tests/test_runtime_authority_machine.py).
"""
import argparse
import asyncio
import json
import subprocess
import sys
import threading
import time
from unittest.mock import MagicMock

import duckdb
import pandas as pd
import pytest

import trader.mmr_cli as cli
from test_runtime_authority_machine import (  # noqa: F401  (_environment: the stack's autouse fixture)
    BASE, Stack, _EXECUTOR_NOW, _armed_and_running, _environment)
from test_runtime_disable_not_saved import CLASSIFYING_WORDS, HELD as BHP, _holding, _orders
from test_runtime_disable_retry import HELD_BY_ANOTHER_PROCESS, HOLDS, _stored, _unsaved
from test_strategy_control_rpc import _port, _server
from trader.data import duckdb_store
from trader.data.duckdb_store import DuckDBConnection
from trader.messaging.clientserver import RPCClient
from trader.messaging.strategy_service_api import StrategyServiceApi
from trader.messaging.trader_service_api import TraderServiceApi
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.strategy import StrategyState
from trader.trading.trading_runtime import Trader

RUNNING, DISABLED = StrategyState.RUNNING, StrategyState.DISABLED

# The sentence a disable that was not saved has always answered, around its cause.
BEFORE_THE_CAUSE = 'alpha IS disabled in this process (no new entries); the disable was NOT saved ('
AFTER_THE_CAUSE = ('): the save is retried on every reconcile pass until it succeeds, and until then a reload of its '
                   'entry or source keeps it disabled, but a service restart restores its previous state - to be '
                   'certain before a restart, retry the disable, or set auto_execute: false / remove the entry in '
                   'strategy_runtime.yaml')

# A worker that does not stop is given up on after this long (StrategyCallbackWorker.stop).
WORKER_STOP_S = 3.0


@pytest.fixture
def stack(tmp_path_factory):
    # NOT tmp_path: its name carries the test's name, and the store's own error
    # text carries the file's path (see tests/test_runtime_disable_retry.py).
    built = Stack(tmp_path_factory.mktemp('service'))
    yield built
    built.close()


def _busy(error):
    """Is ``error`` the store's error for a bound that ran out?"""
    busy = getattr(duckdb_store, 'DatabaseBusyError', None)
    return busy is not None and isinstance(error, busy)


# ---------------------------------------------------------------------------
# No seam: another process has the file, and the request crosses the real RPCs.
# ---------------------------------------------------------------------------

class AnotherProcess:
    """A second process that has the trading database until ``release()``."""

    def __init__(self, database, hold='a writer in another process'):
        self.process = subprocess.Popen([sys.executable, '-c', HOLDS[hold], database],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        assert self.process.stdout.readline().strip() == 'HELD', 'the other process never got the file'
        self.released = False

    def release(self):
        if not self.released:
            self.released = True
            self.process.stdin.close()
            self.process.wait(60)
            self.process.stdout.close()


@pytest.mark.parametrize('hold', sorted(HOLDS))
def test_with_the_database_held_by_another_process_the_operator_is_told_what_happened(
        stack, monkeypatch, capsys, hold):
    """caller -> trader_service (its real forward, 20 s) -> strategy service ->
    the real runtime, with the file really held. The bound is shortened so that
    the test does not take fifteen seconds; the 20-second limit is production's."""
    monkeypatch.setattr(StrategyRuntime, 'DISABLE_SAVE_BUDGET_S', 1.0, raising=False)
    strategy = _armed_and_running(stack)
    generation = strategy.ctx.deployment_generation
    worker = stack.worker('alpha')
    assert _stored(stack.database) is True and stack.authorized('alpha', generation) and not worker.stopped

    trader_port, strategy_port = _port(), _port()
    bridge = RPCClient(zmq_server_port=strategy_port, timeout=30)
    caller = RPCClient(zmq_server_port=trader_port, timeout=30)      # the SDK's default budget
    trader = Trader.__new__(Trader)
    trader.zmq_strategy_client = bridge
    holder = AnotherProcess(stack.database, hold)
    try:
        with _server(TraderServiceApi(trader), trader_port), _server(StrategyServiceApi(stack.runtime), strategy_port):
            for client in (bridge, caller):
                asyncio.run(client.connect())
            try:
                started = time.monotonic()
                answer = caller.rpc().disable_strategy('alpha')
                elapsed = time.monotonic() - started
                when_answered = dict(state=strategy.state, authorized=stack.authorized('alpha', generation),
                                     generation=stack.current_generation('alpha'), worker_stopped=worker.stopped,
                                     worker=stack.worker('alpha'), unsaved=_unsaved(stack.runtime))
            finally:
                holder.release()                         # whatever was still waiting for the file gets it
                for client in (bridge, caller):
                    client.close()
    finally:
        holder.release()

    # The answer: a failure, inside trader_service's limit, that says what happened.
    assert not answer.is_success()
    text = str(answer.error)
    assert 'UNKNOWN' not in text and 'timed out' not in text.lower(), text
    assert elapsed < 20, f'answered after {elapsed:.1f} s'
    assert text.startswith(BEFORE_THE_CAUSE) and text.endswith(AFTER_THE_CAUSE), text
    assert 'DatabaseBusyError: the database stayed busy for the 1s this write was given' in text
    assert 'Conflicting lock is held in' in text, 'DuckDB\'s own words, which name the process that has the file'
    assert type(answer.exception) is RuntimeError

    # It is true: the disable happened before any write, and it is not saved.
    assert when_answered == dict(state=DISABLED, authorized=False, generation=None, worker_stopped=True,
                                 worker=None, unsaved=['alpha'])
    assert _stored(stack.database) is True, 'the store still says what it said before the disable'
    assert stack.runtime.runtime_status()['unsaved_disables'] == ['alpha'], 'the status lists the pending save'

    # What the operator reads, and the exit status.
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_exit_code', 0)
    cli._handle_strategies(argparse.Namespace(disable_strategy=lambda name: answer),
                           argparse.Namespace(strat_action='disable', name='alpha'))
    printed = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert printed['success'] is False and cli._exit_code == 1
    assert printed['message'] == 'Disable failed: ' + text

    # One reconcile pass after the file is let go saves it.
    stack.runtime._reconcile_sync()
    assert _stored(stack.database) is False and _unsaved(stack.runtime) == []
    assert stack.runtime.runtime_status()['unsaved_disables'] == []
    assert strategy.state == DISABLED and not stack.authorized('alpha', generation)


# ---------------------------------------------------------------------------
# The file's holder and the clock, in the test's hands.
# ---------------------------------------------------------------------------

class Held:
    """The trading database held by another process, for THIS thread, until the
    clock reaches ``until`` (never, by default). What the store's retry would
    sleep moves the clock instead; nothing else of the store is replaced."""

    def __init__(self, patch, until=None, real_clock=False):
        self.thread = threading.current_thread()
        self.until = until
        self.clock = 5000.0
        self.started = self.clock
        self.opens, self.slept = 0, []
        held = self
        opened, slept, monotonic = duckdb.connect, time.sleep, time.monotonic

        def connect(*args, **kwargs):
            if threading.current_thread() is not held.thread:
                return opened(*args, **kwargs)
            held.opens += 1
            if held.until is None or held.elapsed() < held.until:
                raise duckdb.IOException(HELD_BY_ANOTHER_PROCESS)
            return opened(*args, **kwargs)

        def sleep(seconds):
            if threading.current_thread() is not held.thread:
                return slept(seconds)
            held.slept.append(seconds)
            held.clock += seconds

        def now():
            return held.clock if threading.current_thread() is held.thread else monotonic()

        patch.setattr(duckdb, 'connect', connect)
        if not real_clock:
            patch.setattr(time, 'sleep', sleep)
            patch.setattr(time, 'monotonic', now)

    def elapsed(self):
        return self.clock - self.started


def _disable_fails(stack, name='alpha'):
    with pytest.raises(RuntimeError) as raised:
        stack.runtime.disable_strategy(name)
    assert type(raised.value) is RuntimeError
    return raised.value


class TestTheSaveOfADisableWaitsFifteenSecondsAndNoLonger:
    def test_the_bound_and_a_worker_that_is_slow_to_stop_fit_inside_the_traders_limit(self):
        trader = Trader.__new__(Trader)
        trader.zmq_strategy_client = MagicMock()
        asyncio.run(trader.disable_strategy('alpha'))
        forwarded_with, = trader.zmq_strategy_client.rpc.call_args_list
        limit = forwarded_with.kwargs['timeout']

        assert limit == 20
        assert StrategyRuntime.DISABLE_SAVE_BUDGET_S == 15.0
        assert StrategyRuntime.DISABLE_SAVE_BUDGET_S + WORKER_STOP_S < limit

    def test_it_gives_up_at_the_bound_and_answers_the_sentence(self, stack):
        strategy = _armed_and_running(stack)
        generation = strategy.ctx.deployment_generation
        with pytest.MonkeyPatch.context() as patch:
            held = Held(patch)
            error = _disable_fails(stack)

        assert held.elapsed() == pytest.approx(15.0), 'the last wait ends at the bound'
        assert 2 <= held.opens < 32, 'the store\'s own retries inside it, and one open at the bound'
        assert len(held.slept) == held.opens - 1
        cause = error.__cause__
        assert _busy(cause) and isinstance(cause.__cause__, duckdb.IOException)
        assert str(error) == (
            BEFORE_THE_CAUSE + 'DatabaseBusyError: the database stayed busy for the 15s this write was given: '
            + HELD_BY_ANOTHER_PROCESS + AFTER_THE_CAUSE)
        assert strategy.state == DISABLED and not stack.authorized('alpha', generation)
        assert stack.worker('alpha') is None and _unsaved(stack.runtime) == ['alpha']

    def test_the_sentence_brings_no_word_a_caller_files_a_reply_by(self, stack):
        _armed_and_running(stack)
        with pytest.MonkeyPatch.context() as patch:
            Held(patch)
            text = str(_disable_fails(stack)).lower()
        assert 'databasebusyerror: the database stayed busy for the 15s this write was given' in text
        assert [word for word in CLASSIFYING_WORDS if word in text] == []

    @pytest.mark.parametrize('lands_after, answered', [(5.0, 'DISABLED'), (14.0, 'DISABLED'),
                                                       (17.0, 'the sentence'), (60.0, 'the sentence')])
    def test_a_save_that_lands_inside_the_bound_answers_disabled_and_a_later_one_is_left_to_the_next_pass(
            self, stack, lands_after, answered):
        """17 s is the one answer that changed for a save that did land in the
        20 seconds: it was DISABLED, and is the sentence and the next pass."""
        _armed_and_running(stack)
        with pytest.MonkeyPatch.context() as patch:
            held = Held(patch, until=lands_after)
            if answered == 'DISABLED':
                assert stack.runtime.disable_strategy('alpha') == DISABLED
                assert lands_after <= held.elapsed() <= 15.0 + 1e-6
            else:
                _disable_fails(stack)
                assert held.elapsed() == pytest.approx(15.0)

        if answered == 'DISABLED':
            assert _stored(stack.database) is False and _unsaved(stack.runtime) == []
        else:
            assert _stored(stack.database) is True and _unsaved(stack.runtime) == ['alpha']
            stack.runtime._reconcile_sync()
            assert _stored(stack.database) is False and _unsaved(stack.runtime) == []


class TestNothingElseWaitsLess:
    def test_an_enable_keeps_the_stores_whole_wait(self, stack):
        """Nothing writes a lost enable again: the store's wait is all that can land it."""
        stack.entries['alpha'] = stack.entry('alpha')
        stack.apply()
        write, cost = stack.runtime._persist_enabled, {}
        with pytest.MonkeyPatch.context() as patch:
            held = Held(patch)

            def measured(name, enabled, *args, **kwargs):  # the enable reads the gauntlet's records first
                opens, clock = held.opens, held.elapsed()
                try:
                    return write(name, enabled, *args, **kwargs)
                finally:
                    cost.update(saved=(name, enabled), opens=held.opens - opens, waited=held.elapsed() - clock)
            patch.setattr(stack.runtime, '_persist_enabled', measured)
            assert stack.runtime.enable_strategy('alpha') == RUNNING
        assert cost['saved'] == ('alpha', True) and cost['opens'] == 32 and 55.0 <= cost['waited'] <= 110.4

    def test_a_write_that_states_no_bound_keeps_the_stores_whole_wait(self, stack):
        store = DuckDBConnection.get_instance(stack.database)
        with pytest.MonkeyPatch.context() as patch:
            held = Held(patch)
            with pytest.raises(duckdb.IOException, match='Could not set lock on file') as raised:
                store.execute_atomic(lambda conn: conn.execute('SELECT 1').fetchone())
        assert held.opens == 32 and 55.0 <= held.elapsed() <= 110.4
        assert not _busy(raised.value) and not store._lock.locked()

    def test_a_file_that_is_not_a_database_is_raised_at_the_first_open_with_a_bound_too(self, stack, tmp_path_factory):
        garbage = tmp_path_factory.mktemp('garbage') / 'not_a_database.duckdb'
        garbage.write_bytes(b'this is not a database' * 64)
        store = DuckDBConnection.get_instance(str(garbage))
        started = time.monotonic()
        with pytest.raises(duckdb.IOException) as raised:
            store.execute_atomic(lambda conn: None, max_wait_s=15.0)
        assert not _busy(raised.value) and time.monotonic() - started < 5 and not store._lock.locked()


class _AnotherThreadInTheStore:
    """Another thread of the service inside a store call of its own: it has the
    per-file lock of the trading database for ``seconds``."""

    def __init__(self, store, seconds):
        self._has_it, self._done = threading.Event(), threading.Event()

        def store_call():
            with store._lock:
                self._has_it.set()
                self._done.wait(seconds)
        self._thread = threading.Thread(target=store_call, daemon=True)

    def __enter__(self):
        self._thread.start()
        assert self._has_it.wait(10)
        return self

    def __exit__(self, *exc):
        self._done.set()
        self._thread.join(10)


class TestTheBoundAndTheStoresOwnLock:
    def test_time_spent_behind_another_threads_store_call_counts_and_then_it_is_one_open(self, stack, monkeypatch):
        """The per-file lock is waited for as it always was. When the disable
        gets it the bound has already run out, and the file is still held by
        another process: one open, and the sentence."""
        monkeypatch.setattr(StrategyRuntime, 'DISABLE_SAVE_BUDGET_S', 0.2, raising=False)
        strategy = _armed_and_running(stack)
        store = DuckDBConnection.get_instance(stack.database)
        with pytest.MonkeyPatch.context() as patch:
            held = Held(patch, real_clock=True)
            started = time.monotonic()
            with _AnotherThreadInTheStore(store, seconds=0.6):
                error = _disable_fails(stack)
            elapsed = time.monotonic() - started

        assert held.opens == 1 and 0.6 <= elapsed < 10
        assert _busy(error.__cause__) and not store._lock.locked()
        assert str(error) == (BEFORE_THE_CAUSE + 'DatabaseBusyError: the database stayed busy for the 0.2s this write '
                              'was given: ' + HELD_BY_ANOTHER_PROCESS + AFTER_THE_CAUSE)
        assert strategy.state == DISABLED and _unsaved(stack.runtime) == ['alpha']
        stack.runtime._reconcile_sync()
        assert _stored(stack.database) is False and _unsaved(stack.runtime) == []

    @pytest.mark.parametrize('bound', [float('nan'), float('inf'), -1.0, True, '15'], ids=repr)
    def test_a_bound_that_is_not_a_time_is_an_error_before_anything_is_opened(self, stack, bound):
        store = DuckDBConnection.get_instance(stack.database)
        with pytest.MonkeyPatch.context() as patch:
            held = Held(patch)
            with pytest.raises(ValueError, match='max_wait_s'):
                store.execute_atomic(lambda conn: None, max_wait_s=bound)
        assert held.opens == 0 and not store._lock.locked()

    def test_a_bound_of_nothing_is_one_open(self, stack):
        store = DuckDBConnection.get_instance(stack.database)
        with pytest.MonkeyPatch.context() as patch:
            held = Held(patch)
            with pytest.raises(RuntimeError) as raised:
                store.execute_atomic(lambda conn: None, max_wait_s=0)
        assert _busy(raised.value) and held.opens == 1 and held.slept == [] and not store._lock.locked()
        assert store.execute_atomic(lambda conn: conn.execute('SELECT 41 + 1').fetchone()[0], max_wait_s=0) == 42


# ---------------------------------------------------------------------------
# An exit is what it is after any disable.
# ---------------------------------------------------------------------------

def _disabled(stack, how):
    if how == 'saved':
        assert stack.runtime.disable_strategy('alpha') == DISABLED
        return
    with pytest.MonkeyPatch.context() as patch:           # the file is held for the disable, and only for it:
        Held(patch)                                       # the executor keeps its state in the same database
        _disable_fails(stack)
    assert _unsaved(stack.runtime) == ['alpha']


@pytest.mark.parametrize('how', ['saved', 'the database was busy'])
class TestAnExitAfterADisableTheBusyDatabaseDidNotTake:
    """After a disable that was saved (the reference) and after one that was
    answered with the busy database: what reaches the broker is the same."""

    def test_the_time_exit_of_its_holding_fires_on_the_bar_it_is_due(self, stack, how):
        _holding(stack, max_hold_bars=2)
        _disabled(stack, how)
        sold_after = []
        for _ in range(4):
            stack.bar(BHP)
            _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
            stack.run_executor()
            sold_after.append(_orders(stack)[1:])

        assert sold_after == [[], [('SELL', 'BHP', 7.0)], [('SELL', 'BHP', 7.0)], [('SELL', 'BHP', 7.0)]]
        assert stack.sdk.broker == {BHP: 0.0} and stack.flat('alpha', BHP)

    def test_an_operator_close_of_its_holding_goes_through_its_executor(self, stack, how):
        from test_intent_support import inline_worker
        _holding(stack)
        _disabled(stack, how)
        _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
        report = inline_worker(stack.executor).operator_close('alpha', BHP, 'the operator closes it')

        assert report['status'] in ('SUBMITTED', 'CLOSED'), report
        assert _orders(stack) == [('BUY', 'BHP', 7.0), ('SELL', 'BHP', 7.0)]
        assert stack.sdk.broker == {BHP: 0.0}


# ---------------------------------------------------------------------------
# What is not built.
# ---------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason=(
    'BUG-310, the part handed back: a disable still waits without a bound for the store\'s per-file lock (and for '
    'the deployment lock) when another thread of the service holds it, so it can still be answered by '
    'trader_service\'s 20-second limit. tests/test_runtime_disable_retry.py::'
    'TestTheWriteIsTheLastThingAPassDoesAndWaitsForNothing::'
    'test_the_operators_own_instruction_still_waits_for_both_locks requires both waits to be "for as long as it '
    'takes"; decision needed: may that test be revised'))
def test_a_disable_asked_behind_another_threads_store_call_is_answered_inside_its_bound(stack, monkeypatch):
    """Another thread of the service has the store's per-file lock for five
    bounds. The disable should answer the sentence at its bound; it waits for
    the lock, saves, and answers DISABLED - late, which with the real numbers
    (a thread inside the store's 55-110 s wait, a 20-second limit) is the
    'timed out; outcome UNKNOWN' this unit removes for a disable that is alone."""
    monkeypatch.setattr(StrategyRuntime, 'DISABLE_SAVE_BUDGET_S', 0.3, raising=False)
    _armed_and_running(stack)
    store = DuckDBConnection.get_instance(stack.database)
    started = time.monotonic()
    with _AnotherThreadInTheStore(store, seconds=1.5):
        _disable_fails(stack)
        elapsed = time.monotonic() - started
    assert elapsed < 1.0
    assert _unsaved(stack.runtime) == ['alpha']
