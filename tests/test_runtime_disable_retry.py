"""A disable that could not be saved is written again until it lands (BUG-14, the rest; decision 31).

``StrategyRuntime.disable_strategy`` disables the strategy in the running
process and then stores the instruction. Since 2026-12-11 a failed store write
is the ANSWER (tests/test_runtime_disable_not_saved.py). It was still undone by
the next restart of the service and, with no restart at all, by the next edit
of the strategy's entry or of its source: the store went on saying what it had
said before, and both the loader and a new process believe the store.

The owner's answer (2026-12-13, decision 31): "Retry every reconcile tick until
it lands; last instruction per strategy wins". What that is, as rules a test
can check - each has its class below:

1. The disable is remembered in the process. EVERY reconcile pass - the 30 s
   tick, the pass a reload runs, a pass that ends early because the
   configuration file could not be read, a pass whose feed maintenance raised -
   writes it again until it lands; one WARNING says when it has.
2. The write is the LAST thing a pass does, and it is one attempt that waits for
   nothing. The pass is what re-subscribes feeds after a trader restart and
   restores the exit feeds of managed holdings; the usual reason a write fails
   is another process holding the database, and the store's ordinary write
   waits 55-110 s for that. The operator's own instruction still waits that
   long. The pass never does.
3. The last instruction wins: a later enable takes the disable's place, a later
   disable that is saved settles it, an enable that was REFUSED changes
   nothing. Per strategy: what waits for one strategy is settled, forgotten
   and restored by nothing that happens to another. On two threads, which is
   how the service runs them, the pass decides what to write, writes it and
   takes the name off its list under the lock that enable, disable and load
   hold, so an instruction comes either before the pass or after it. An ENABLE
   that could not be saved is NOT written again - it would come back RUNNING
   after a restart, which is more than a restart gives it today, and the
   answer is about a disable.
4. Until it lands, the unsaved disable is also what a reload of the strategy's
   entry or source restores: DISABLED, whatever the store says or cannot say.
5. It lives in memory. A restart of the service before it could be saved
   forgets it: the strategy comes back as the store has it. Not covered by the
   answer, which rules out a second store; pinned here as what happens.

``TestForAllSequences`` is a state machine over enable, disable, the store
going away and coming back, reconcile passes, edits of the entry and of the
source, an unreadable file and restarts, against a model of the five rules;
``TestEveryShortSequence`` runs EVERY sequence of up to three of those events
(six of the eight kinds) from the state the rules are about: a disable the
store did not take. Both use the real loader, reconcile, enable / disable and
persistence over temporary files and a real DuckDB
(tests/test_runtime_authority_lifecycle.py's ``Service``). The examples before
them use the whole stack of tests/test_runtime_authority_machine.py - a real
``AutoExecutor`` behind the runtime - because what a disable is FOR is what
reaches the broker.

What the model says about an ENABLE that could not be saved is rule 3, not the
plan's first wording of the property ("the stored state equals the last
instruction"): after such an enable the store holds what it held before, and
no pass changes that. Whether it should is put to the owner (the plan's
"Not covered B.8"); until then it is what the tree did before this change.

What an exit does after such a disable is tests/test_runtime_disable_retry_exits.py.
"""
import asyncio
import itertools
import logging
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import duckdb
import pandas as pd
import pytest
import yaml
from hypothesis import HealthCheck, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, rule

from review.test_review_strategy_contract import _write_strategy
from test_runtime_authority_lifecycle import Service, _a_buy_computed_under
from test_runtime_authority_machine import (  # noqa: F401  (_environment: the stack's autouse fixture)
    BASE, ELSEWHERE, LISTINGS, Stack, _EXECUTOR_NOW, _SOURCE, _armed_and_running, _asx, _dispatch_one_bar,
    _environment)
from test_runtime_disable_not_saved import (
    CLASSIFYING_WORDS, WAYS, _a_signal_comes_back, _disable_that_is_not_saved, _the_state_cannot_be_saved)
from test_runtime_executor_composition import _runtime_arguments
from trader.data.duckdb_store import DuckDBConnection
from trader.messaging.clientserver import pack, unpack
from trader.messaging.strategy_service_api import StrategyServiceApi
from trader.objects import Action
from trader.strategy.callback_worker import CallbackResult
from trader.trading.strategy import Signal, StrategyState

RUNNING, DISABLED, INSTALLED = StrategyState.RUNNING, StrategyState.DISABLED, StrategyState.INSTALLED

_REAL_CONNECT = duckdb.connect

# What duckdb 2.0.1 says when another process holds the file (measured against a
# real second process by tests/invariants/test_lock_retry.py).
HELD_BY_ANOTHER_PROCESS = (
    'IO Error: Could not set lock on file "/data/mmr.duckdb": Conflicting lock is held in '
    '/usr/bin/python3.12 (PID 4242) by user trader. See also '
    'https://duckdb.org/docs/current/connect/concurrency')

LANDED = 'the disable of {}, which could not be saved when it was asked for, is saved now: it holds across a ' \
         'restart of the service'


# ---------------------------------------------------------------------------
# The store, and the ways this file takes it away.
# ---------------------------------------------------------------------------

class TheStore:
    """The runtime's state store as the world can make it, for THIS thread only.

    ``down = 'refused'``: the connection manager cannot be had
    (``DuckDBConnection.get_instance`` raises). The executor keeps a connection
    manager of its own and goes on working, so this is the way that can stay
    switched on while orders are driven.

    ``down = 'held'``: another process holds the database file. Every open
    fails as DuckDB fails it, and what the store's retry would SLEEP is written
    down instead of slept. Nothing else is replaced: the store's loop, its
    reading of the error and its budget are the real ones, so ``opens`` and
    ``slept`` say exactly what a caller cost.

    Installed through the ``MonkeyPatch`` it is given, and through nothing
    else: a test that replaces ``duckdb.connect`` again on top of this does it
    with the same object, so everything comes off in the reverse order it went
    on. (Two mechanisms undo in two orders, and the one undone last puts back a
    function of this class - with ``down`` still set - for every later test.)
    """

    def __init__(self, patch):
        self.down = None
        self.thread = threading.current_thread()
        self.opens = 0                # attempts of this thread to open a database file
        self.slept = []               # what the store's retry would have waited, while 'held'
        self.log = []                 # ('store', 'open') for each attempt; a test may share the list
        store = self
        manager = DuckDBConnection.__dict__['get_instance'].__func__
        opened, slept = duckdb.connect, time.sleep

        def get_instance(cls, db_path):
            if store.down == 'refused' and threading.current_thread() is store.thread:
                raise PermissionError(13, 'Permission denied', db_path)
            return manager(cls, db_path)

        def connect(*args, **kwargs):
            if threading.current_thread() is not store.thread:
                return opened(*args, **kwargs)
            store.opens += 1
            store.log.append(('store', 'open'))
            if store.down == 'held':
                raise duckdb.IOException(HELD_BY_ANOTHER_PROCESS)
            return opened(*args, **kwargs)

        def sleep(seconds):
            if store.down == 'held' and threading.current_thread() is store.thread:
                store.slept.append(seconds)
                return
            slept(seconds)

        patch.setattr(DuckDBConnection, 'get_instance', classmethod(get_instance))
        patch.setattr(duckdb, 'connect', connect)
        patch.setattr(time, 'sleep', sleep)


@pytest.fixture
def store(monkeypatch):
    return TheStore(monkeypatch)


@pytest.fixture
def stack(tmp_path_factory):
    # NOT tmp_path: its name carries the test's name, and the store tells another
    # process's hold from a permanent error by the TEXT of the open failure,
    # which carries the file's path (tests/test_duckdb_retry_deterministic.py).
    # A test called "..._while_the_file_is_locked" would wait 55-110 real seconds.
    built = Stack(tmp_path_factory.mktemp('service'))
    yield built
    built.close()


@pytest.fixture
def elsewhere(tmp_path_factory):
    """A directory for the databases two of U11's ways put in the store's place."""
    return tmp_path_factory.mktemp('elsewhere')


def _stored(database, name='alpha'):
    """What the store HOLDS for ``name``: True, False, or None when nothing was
    ever saved. Read with a connection of the test's own, past every seam here."""
    conn = _REAL_CONNECT(database)
    try:
        if not conn.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_name = 'strategy_state'").fetchone():
            return None
        row = conn.execute('SELECT enabled FROM strategy_state WHERE name = ?', [name]).fetchone()
        return None if row is None else row[0]
    finally:
        conn.close()


def _unsaved(runtime):
    """The names whose disable is still waiting to be saved."""
    return sorted(getattr(runtime, '_pending_disables', ()))


def _record_saves(runtime, log=None):
    """Every state write the runtime makes from here on: (name, enabled, 'one
    attempt' or 'the store's budget'), in order - and then the real write."""
    saves = []
    write = runtime._persist_enabled

    def recorded(name, enabled, *args, **kwargs):
        single = kwargs.get('single_attempt', args[0] if args else False)
        saves.append((name, enabled, 'one attempt' if single else "the store's budget"))
        if log is not None:
            log.append(('store', 'save', name, enabled))
        return write(name, enabled, *args, **kwargs)

    runtime._persist_enabled = recorded
    return saves


def _unsaved_disable(stack, monkeypatch, elsewhere, way='get_instance raises', name='alpha'):
    """``name`` armed, running and stored as enabled; then a disable whose write
    fails in ``way``. The store works again when this returns."""
    strategy = _armed_and_running(stack, name)
    assert _stored(stack.database, name) is True
    _disable_that_is_not_saved(stack, way, monkeypatch, elsewhere, name)
    assert strategy.state == DISABLED and _unsaved(stack.runtime) == [name]
    assert _stored(stack.database, name) is True, 'the store still says what it said before the disable'
    return strategy


def _landed(caplog):
    return [(record.levelno, record.getMessage()) for record in caplog.records
            if 'is saved now' in record.getMessage()]


def _cannot_open(stack, name='alpha'):
    """The deployment now under ``name`` holds no authority, is handed no bar,
    and a BUY that came back for it all the same would open nothing."""
    current = stack.runtime.get_strategy(name)
    generation = stack.current_generation(name)
    assert current.state != RUNNING and not stack.authorized(name, generation)
    assert stack.worker(name) is None, 'a child process was started for a strategy that is disabled'
    before = len(stack.sdk.propose_calls)
    for conid in sorted(LISTINGS) * 2:
        stack.bar(conid)
    assert [item for item in stack.in_flight() if item.worker.name == name] == []
    _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
    stack.runtime._callback_result(current, CallbackResult(
        2222, BASE + pd.Timedelta(minutes=stack.minute), generation,
        Signal('x', Action.BUY, 0.6, 0.4, conid=ELSEWHERE, quantity=10)))
    stack.run_executor()
    assert stack.sdk.propose_calls[before:] == [] and stack.sdk.broker == {}
    return current


# ---------------------------------------------------------------------------
# 1. Every reconcile pass writes it again until it lands.
# ---------------------------------------------------------------------------

class TestEveryPassWritesItAgainUntilItLands:
    def test_the_first_pass_with_a_working_store_saves_it_and_says_so_once(self, stack, monkeypatch, elsewhere, caplog):
        _unsaved_disable(stack, monkeypatch, elsewhere)
        caplog.clear()

        with caplog.at_level(logging.WARNING):
            stack.runtime._reconcile_sync()
            assert _stored(stack.database) is False and _unsaved(stack.runtime) == []
            for _ in range(3):
                stack.runtime._reconcile_sync()

        assert _landed(caplog) == [(logging.WARNING, LANDED.format('alpha'))]
        assert not [record for record in caplog.records if record.levelno >= logging.ERROR]

    @pytest.mark.parametrize('failing_passes', [1, 2, 5])
    def test_it_is_tried_on_every_pass_while_the_store_is_away_and_lands_on_the_first_pass_after(
            self, stack, store, monkeypatch, elsewhere, caplog, failing_passes):
        _unsaved_disable(stack, monkeypatch, elsewhere)
        saves = _record_saves(stack.runtime)
        caplog.clear()

        with caplog.at_level(logging.WARNING):
            store.down = 'refused'
            for attempt in range(1, failing_passes + 1):
                stack.runtime._reconcile_sync()
                assert saves == [('alpha', False, 'one attempt')] * attempt, 'one write a pass, no more and no fewer'
                assert _unsaved(stack.runtime) == ['alpha'] and _stored(stack.database) is True
            assert _landed(caplog) == [], 'nothing landed, and nothing says it did'
            assert not [record for record in caplog.records if record.levelno >= logging.WARNING], (
                'a pass that could not save it yet is not a new alarm: the disable itself said so at ERROR')

            store.down = None
            stack.runtime._reconcile_sync()

            assert saves == [('alpha', False, 'one attempt')] * (failing_passes + 1)
            assert _stored(stack.database) is False and _unsaved(stack.runtime) == []
            for _ in range(3):
                stack.runtime._reconcile_sync()
        assert len(saves) == failing_passes + 1, 'once it has landed nothing is written again'
        assert _landed(caplog) == [(logging.WARNING, LANDED.format('alpha'))]

    def test_the_pass_a_reload_runs_writes_it_too(self, stack, monkeypatch, elsewhere):
        _unsaved_disable(stack, monkeypatch, elsewhere)

        answer = asyncio.run(StrategyServiceApi(stack.runtime).reload_strategies())

        assert answer.is_success()
        assert _stored(stack.database) is False and _unsaved(stack.runtime) == []
        assert stack.runtime.get_strategy('alpha').state == DISABLED

    @pytest.mark.parametrize('way', sorted(WAYS))
    def test_whichever_way_the_write_failed_the_next_pass_saves_it_and_a_restart_keeps_it(
            self, stack, monkeypatch, elsewhere, way):
        """The four ways tests/test_runtime_disable_not_saved.py makes the write
        fail, each followed by the store coming back."""
        _unsaved_disable(stack, monkeypatch, elsewhere, way)

        stack.runtime._reconcile_sync()
        assert _stored(stack.database) is False and _unsaved(stack.runtime) == []
        stack.start()

        again = stack.runtime.get_strategy('alpha')
        assert again.state == DISABLED
        assert not stack.authorized('alpha', again.ctx.deployment_generation)
        _cannot_open(stack)

    STAYS_AWAY = ['get_instance raises', 'the database is shadowed by a container volume',
                  'the file is not a database']

    @pytest.mark.parametrize('way', STAYS_AWAY)
    def test_a_store_that_stays_away_in_the_same_way_fails_the_pass_attempt_too_and_then_recovers(
            self, stack, monkeypatch, elsewhere, way):
        """The three of the four ways that the pass's one attempt goes through
        as well (the fourth is the store's retry loop itself: next test)."""
        strategy = _armed_and_running(stack)
        with _the_state_cannot_be_saved(stack, way, monkeypatch, elsewhere):
            with pytest.raises(RuntimeError):
                stack.runtime.disable_strategy('alpha')
            for _ in range(3):
                stack.runtime._reconcile_sync()
                assert _unsaved(stack.runtime) == ['alpha'] and strategy.state == DISABLED
        assert _stored(stack.database) is True

        stack.runtime._reconcile_sync()

        assert _stored(stack.database) is False and _unsaved(stack.runtime) == []

    def test_the_pass_attempt_does_not_go_through_the_stores_retry_loop(self, stack, monkeypatch, elsewhere):
        """``execute_atomic`` is where the 55-110 s are. With it made to raise,
        the operator's disable fails (it goes through it) and the pass's write
        does not (it must not)."""
        _armed_and_running(stack)
        with _the_state_cannot_be_saved(stack, 'execute_atomic raises', monkeypatch, elsewhere):
            with pytest.raises(RuntimeError):
                stack.runtime.disable_strategy('alpha')
            assert _unsaved(stack.runtime) == ['alpha']

            stack.runtime._reconcile_sync()

            assert _unsaved(stack.runtime) == []
        assert _stored(stack.database) is False

    @pytest.mark.parametrize('document', ['strategies: [unclosed', 'strategies: {alpha: 1}\n'],
                             ids=['a file that is not YAML', 'a file whose strategies are not a list'])
    def test_a_pass_that_ends_early_at_a_file_it_cannot_reload_still_writes_it(
            self, stack, monkeypatch, elsewhere, caplog, document):
        """The pass returns at the failed reload, before its feed maintenance.
        A write that sat behind that return would never be made while the file
        stays broken - and a broken file is when an operator restarts things."""
        strategy = _unsaved_disable(stack, monkeypatch, elsewhere)
        applied = stack.runtime._config_mtime
        stack.config.write_text(document)
        stack._mtime += 10
        os.utime(stack.config, (stack._mtime, stack._mtime))

        with caplog.at_level(logging.WARNING):
            stack.runtime._reconcile_sync()

        assert stack.runtime.get_strategy('alpha') is strategy and stack.runtime._config_mtime == applied, (
            'the file was refused: this pass ended at its reload')
        assert _stored(stack.database) is False and _unsaved(stack.runtime) == []
        assert _landed(caplog) == [(logging.WARNING, LANDED.format('alpha'))]

    def test_a_pass_whose_feed_maintenance_raises_still_writes_it_and_still_raises(
            self, stack, monkeypatch, elsewhere):
        _unsaved_disable(stack, monkeypatch, elsewhere)

        class Broken:
            def get_status(self):
                return {'boot_id': 'boot'}

            def resolve_symbol(self, conid):
                raise KeyError('a bug in the resolver')

        stack.runtime.trader_client = SimpleNamespace(rpc=lambda *args, **kwargs: Broken())

        with pytest.raises(KeyError, match='a bug in the resolver'):
            stack.runtime._reconcile_sync()

        assert _stored(stack.database) is False and _unsaved(stack.runtime) == []

    @pytest.mark.parametrize('error', [OSError('disk'), ValueError('value'), RuntimeError('runtime'),
                                       duckdb.Error('duckdb'), KeyError('key'), TypeError('type')],
                             ids=lambda error: type(error).__name__)
    def test_the_write_never_makes_a_pass_fail(self, stack, monkeypatch, elsewhere, error):
        _unsaved_disable(stack, monkeypatch, elsewhere)

        def failing(name, enabled, single_attempt=False):
            raise error
        monkeypatch.setattr(stack.runtime, '_persist_enabled', failing)

        assert stack.runtime._reconcile_sync() is None
        assert _unsaved(stack.runtime) == ['alpha']

    def test_each_strategy_is_remembered_and_saved_by_itself(self, stack, monkeypatch, elsewhere, caplog):
        _armed_and_running(stack, 'alpha')
        _armed_and_running(stack, 'beta')
        for name in ('beta', 'alpha'):
            _disable_that_is_not_saved(stack, 'get_instance raises', monkeypatch, elsewhere, name)
        assert _unsaved(stack.runtime) == ['alpha', 'beta']
        assert stack.runtime.enable_strategy('beta') == RUNNING           # the last instruction for beta

        with caplog.at_level(logging.WARNING):
            stack.runtime._reconcile_sync()

        assert _landed(caplog) == [(logging.WARNING, LANDED.format('alpha'))]
        assert (_stored(stack.database, 'alpha'), _stored(stack.database, 'beta')) == (False, True)
        stack.start()
        assert stack.runtime.get_strategy('alpha').state == DISABLED
        assert stack.runtime.get_strategy('beta').state == RUNNING

    def test_a_strategy_that_left_the_file_meanwhile_is_still_saved_as_disabled(self, stack, monkeypatch, elsewhere):
        """Removing the entry is not an enable. Had the disable been saved, a
        strategy deployed again under the name would load DISABLED; so it does."""
        _unsaved_disable(stack, monkeypatch, elsewhere)
        entry = stack.entries.pop('alpha')
        stack.apply()
        assert stack.runtime.get_strategy('alpha') is None
        assert _stored(stack.database) is False and _unsaved(stack.runtime) == []

        stack.entries['alpha'] = entry
        stack.apply()
        assert stack.runtime.get_strategy('alpha').state == DISABLED


# ---------------------------------------------------------------------------
# 2. Last in the pass, one attempt, nothing waited for.
# ---------------------------------------------------------------------------

class _Trader:
    """trader_service as a reconcile pass uses it, writing every call down."""

    def __init__(self, log, boot):
        self.log, self.boot = log, boot

    def get_status(self):
        self.log.append(('trader', 'get_status'))
        return {'boot_id': self.boot}

    def resolve_symbol(self, conid):
        self.log.append(('trader', 'resolve_symbol', conid))
        return [_asx(conid)] if conid in LISTINGS else []

    def publish_contract(self, contract, delayed=False):
        self.log.append(('trader', 'publish_contract', contract.conId))


def _a_holding_whose_feed_is_only_an_exit_feed(stack):
    """'alpha' holds 7 CSL it opened itself, and its entry has since been
    narrowed to the other two instruments. CSL's ticks are no strategy's
    subscription any more: they are the exit feed of a managed holding, which a
    pass restores by itself."""
    _armed_and_running(stack)
    _a_signal_comes_back(stack, _dispatch_one_bar(stack, 3333), Action.BUY)
    assert stack.sdk.broker == {3333: 7.0}
    stack.entries['alpha'] = stack.entry('alpha', conids=[1111, 2222])
    stack.apply()
    stack.executor.manage_positions()
    assert [(row['strategy_name'], row['conid']) for row in stack.executor.managed_positions()] == [('alpha', 3333)]
    stack.runtime._refresh_management_contexts()         # what the management loop does every second


_BOOTS = itertools.count(1)


def _a_trader_that_restarted(stack, log):
    """trader_service comes back under another boot id: the pass that notices
    has every feed to ask for again."""
    trader = _Trader(log, boot=f'boot-after-restart-{next(_BOOTS)}')
    stack.runtime.trader_client = SimpleNamespace(rpc=lambda *args, **kwargs: trader)


EVERY_FEED = {('trader', 'publish_contract', conid) for conid in (1111, 2222, 3333)}

# Two ways another process has the database file (the programs of
# tests/invariants/test_lock_retry.py, which measures what DuckDB then says).
HOLDS = {
    'a writer in another process': (
        'import duckdb, sys\n'
        'con = duckdb.connect(sys.argv[1])\n'
        'print("HELD", flush=True)\n'
        'sys.stdin.read()\n'
        'con.close()\n'),
    # What the nightly backup and `data compact` do to the file for a whole copy.
    'the backup or compaction attach in another process': (
        'import duckdb, sys\n'
        'con = duckdb.connect()\n'
        'con.execute("ATTACH \'" + sys.argv[1].replace("\'", "\'\'") + "\' AS held (READ_ONLY)")\n'
        'print("HELD", flush=True)\n'
        'sys.stdin.read()\n'
        'con.close()\n'),
}


def _the_feed_calls_and_then_the_store(log):
    """One pass's calls, split where the store is first touched - with nothing
    asked of trader_service from there on. (Which feed is asked for first is
    the pass's own business; that all of them come before the store is not.)"""
    touched = next((index for index, entry in enumerate(log) if entry[0] == 'store'), len(log))
    feeds, store_events = log[:touched], log[touched:]
    assert all(entry[0] == 'trader' for entry in feeds) and all(entry[0] == 'store' for entry in store_events), log
    assert ('trader', 'get_status') in feeds and EVERY_FEED <= set(feeds), 'the pass did have every feed to restore'
    return store_events


class TestTheWriteIsTheLastThingAPassDoesAndWaitsForNothing:
    def test_every_feed_is_asked_for_before_the_store_is_touched(self, stack, store, monkeypatch, elsewhere):
        """After a trader restart the pass re-subscribes the strategies' feeds
        and restores the exit feed of a managed holding. All of it comes first."""
        _a_holding_whose_feed_is_only_an_exit_feed(stack)
        _disable_that_is_not_saved(stack, 'get_instance raises', monkeypatch, elsewhere)
        log = store.log = []
        _record_saves(stack.runtime, log)
        _a_trader_that_restarted(stack, log)

        stack.runtime._reconcile_sync()

        assert _the_feed_calls_and_then_the_store(log) == [('store', 'save', 'alpha', False), ('store', 'open')]
        assert _stored(stack.database) is False

    def test_a_database_another_process_holds_costs_a_pass_one_open_and_no_wait(
            self, stack, store, monkeypatch, elsewhere):
        """The usual reason the first write failed, standing for as long as it
        likes. The operator's instruction waits the store's whole budget for it
        (unchanged: 32 opens, 55-110 s). A pass makes ONE open and sleeps not at
        all - with every feed asked for before it."""
        _a_holding_whose_feed_is_only_an_exit_feed(stack)
        store.opens, store.down = 0, 'held'
        with pytest.raises(RuntimeError, match='Could not set lock on file'):
            stack.runtime.disable_strategy('alpha')
        assert store.opens == 32 and len(store.slept) == 32, 'the instruction itself still waits it out'
        assert 55.0 <= sum(store.slept) <= 110.4

        for _ in range(4):
            store.opens, store.slept, log = 0, [], []
            store.log = log
            _a_trader_that_restarted(stack, log)

            stack.runtime._reconcile_sync()

            assert _the_feed_calls_and_then_the_store(log) == [('store', 'open')]
            assert store.opens == 1 and store.slept == [], 'one open; not one second waited'
            assert _unsaved(stack.runtime) == ['alpha']

        store.down = None
        stack.runtime._reconcile_sync()
        assert _stored(stack.database) is False and _unsaved(stack.runtime) == []

    @pytest.mark.parametrize('hold', sorted(HOLDS))
    def test_with_the_file_really_held_by_another_process_a_pass_comes_back_at_once(
            self, stack, monkeypatch, elsewhere, hold):
        """No seam: a second process has the database, as the nightly backup has
        it for a whole copy. The store's own write would wait 55 s for it at the
        least, and three passes three times that."""
        _unsaved_disable(stack, monkeypatch, elsewhere)
        holder = subprocess.Popen([sys.executable, '-c', HOLDS[hold], stack.database],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        try:
            assert holder.stdout.readline().strip() == 'HELD', 'the other process never got the file'
            started = time.monotonic()
            for _ in range(3):
                stack.runtime._reconcile_sync()
            elapsed = time.monotonic() - started
            assert _unsaved(stack.runtime) == ['alpha'], 'saved through a file another process holds?'
        finally:
            holder.stdin.close()
            holder.wait(60)
            holder.stdout.close()
        assert elapsed < 20, f'three passes took {elapsed:.1f} s with the file held'

        stack.runtime._reconcile_sync()                  # the other process has let go
        assert _stored(stack.database) is False and _unsaved(stack.runtime) == []

    def test_two_unsaved_disables_cost_a_pass_two_opens(self, stack, store, monkeypatch, elsewhere):
        for name in ('alpha', 'beta'):
            _armed_and_running(stack, name)
        store.down = 'held'
        for name in ('alpha', 'beta'):
            with pytest.raises(RuntimeError):
                stack.runtime.disable_strategy(name)
        store.opens, store.slept = 0, []

        stack.runtime._reconcile_sync()

        assert store.opens == 2 and store.slept == []
        assert _unsaved(stack.runtime) == ['alpha', 'beta']

    def _in_another_thread(self, held):
        """Hold ``held`` (a lock) in another thread until told to let go."""
        taken, release = threading.Event(), threading.Event()

        def holder():
            with held:
                taken.set()
                release.wait(30)
        thread = threading.Thread(target=holder, daemon=True)
        thread.start()
        assert taken.wait(10)
        return thread, release

    def _a_pass_that_must_not_wait(self, stack):
        """The pass, on a thread of its own: one that waited for the lock would
        never come back while the other thread holds it."""
        ended = []
        passing = threading.Thread(target=lambda: ended.append(stack.runtime._reconcile_sync()), daemon=True)
        passing.start()
        passing.join(20)
        assert ended == [None], 'the pass waited for a lock another thread holds'

    def test_it_does_not_wait_for_an_instruction_another_thread_is_in_the_middle_of(
            self, stack, monkeypatch, elsewhere):
        """Enable, disable and load hold the deployment lock - and an operator's
        disable can hold it for the store's whole budget. The pass does not
        queue behind it: that instruction is the later one, and the next pass
        looks again."""
        _unsaved_disable(stack, monkeypatch, elsewhere)
        saves = _record_saves(stack.runtime)
        thread, release = self._in_another_thread(stack.runtime._config_lock)
        try:
            self._a_pass_that_must_not_wait(stack)
            assert saves == [] and _unsaved(stack.runtime) == ['alpha'] and _stored(stack.database) is True
        finally:
            release.set()
            thread.join(10)

        stack.runtime._reconcile_sync()
        assert saves == [('alpha', False, 'one attempt')] and _stored(stack.database) is False

    def test_it_does_not_wait_for_another_thread_that_is_inside_the_store(self, stack, monkeypatch, elsewhere):
        """The store's per-file lock is held through every wait of its retry
        (tests/test_duckdb_retry_deterministic.py): a thread waiting out another
        process's hold keeps it for up to 110 s. The pass takes that lock only
        if it is free, and opens nothing if it is not."""
        _unsaved_disable(stack, monkeypatch, elsewhere)
        saves = _record_saves(stack.runtime)
        manager = DuckDBConnection.get_instance(stack.database)
        thread, release = self._in_another_thread(manager._lock)
        opens = []
        monkeypatch.setattr(duckdb, 'connect', lambda *args, **kwargs: opens.append(args) or _REAL_CONNECT(*args, **kwargs))
        try:
            self._a_pass_that_must_not_wait(stack)
            assert saves == [('alpha', False, 'one attempt')] and opens == [], 'tried, without opening the file'
            assert _unsaved(stack.runtime) == ['alpha']
        finally:
            release.set()
            thread.join(10)

        stack.runtime._reconcile_sync()
        assert _stored(stack.database) is False and _unsaved(stack.runtime) == []

    @pytest.mark.parametrize('outcome', ['it lands', 'the write fails'])
    def test_both_locks_are_asked_for_without_waiting_and_given_back(self, stack, monkeypatch, elsewhere, outcome):
        """Not "briefly": not at all. The two tests above hold a lock for as
        long as the pass could possibly wait; this one says how each lock was
        ASKED for, so that a wait of a second or two is not let through either.
        And both are free again when the pass has ended, whatever became of the
        write: an enable or a disable on another thread needs the first, every
        other user of the store the second."""
        _unsaved_disable(stack, monkeypatch, elsewhere)
        if outcome == 'the write fails':
            _a_table_the_write_does_not_fit(stack.database)
        manager = DuckDBConnection.get_instance(stack.database)
        store_lock = manager._lock = _AskedFor(manager._lock)
        deployment_lock = stack.runtime._config_lock = _AskedFor(stack.runtime._config_lock)

        stack.runtime._reconcile_sync()

        assert deployment_lock.asked == ['without waiting'] and store_lock.asked == ['without waiting']
        assert (deployment_lock.held, store_lock.held) == (0, 0), 'a lock was kept'
        assert _unsaved(stack.runtime) == ([] if outcome == 'it lands' else ['alpha'])

    def test_the_operators_own_instruction_still_waits_for_both_locks(self, stack, monkeypatch, elsewhere):
        _armed_and_running(stack)
        manager = DuckDBConnection.get_instance(stack.database)
        store_lock = manager._lock = _AskedFor(manager._lock)
        deployment_lock = stack.runtime._config_lock = _AskedFor(stack.runtime._config_lock)

        assert stack.runtime.disable_strategy('alpha') == DISABLED

        assert deployment_lock.asked == ['for as long as it takes']
        assert store_lock.asked == ['for as long as it takes']
        assert (deployment_lock.held, store_lock.held) == (0, 0)

    @pytest.mark.parametrize('outcome', ['it lands', 'the open fails', 'the write fails'])
    def test_the_one_attempt_is_made_under_the_stores_lock_and_gives_it_back(
            self, stack, store, monkeypatch, elsewhere, outcome):
        _unsaved_disable(stack, monkeypatch, elsewhere)
        manager = DuckDBConnection.get_instance(stack.database)
        held_at_open = []
        opened = duckdb.connect
        monkeypatch.setattr(duckdb, 'connect',
                            lambda *args, **kwargs: held_at_open.append(manager._lock.locked()) or opened(*args, **kwargs))
        if outcome == 'the open fails':
            store.down = 'held'
        elif outcome == 'the write fails':
            _a_table_the_write_does_not_fit(stack.database)

        stack.runtime._reconcile_sync()

        assert held_at_open == [True], 'one open, inside the per-file lock'
        assert not manager._lock.locked(), 'the lock outlived the attempt'
        assert _unsaved(stack.runtime) == ([] if outcome == 'it lands' else ['alpha'])

    @pytest.mark.parametrize('path', ['the pass', 'the instruction'])
    def test_a_write_that_fails_half_way_leaves_the_stored_row_as_it_was(self, stack, monkeypatch, elsewhere, path):
        """One transaction, as the store's own: the row of the instruction
        before is deleted and the new one inserted together or not at all."""
        _unsaved_disable(stack, monkeypatch, elsewhere)
        _a_table_the_write_does_not_fit(stack.database)

        if path == 'the pass':
            stack.runtime._reconcile_sync()
        else:
            with pytest.raises(RuntimeError, match='the disable was NOT saved'):
                stack.runtime.disable_strategy('alpha')

        assert _stored(stack.database) is True, 'the old row was deleted and nothing put in its place'
        assert _unsaved(stack.runtime) == ['alpha']


class _AskedFor:
    """A lock that writes down how it was asked for, and is otherwise the lock
    it stands in front of."""

    def __init__(self, lock):
        self.lock, self.asked, self.held = lock, [], 0

    def acquire(self, blocking=True, timeout=-1):
        self.asked.append('without waiting' if not blocking else
                          'for as long as it takes' if timeout == -1 else f'for up to {timeout} s')
        got = self.lock.acquire(blocking, timeout)
        self.held += bool(got)
        return got

    def release(self):
        self.lock.release()
        self.held -= 1

    def locked(self):
        return self.lock.locked()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *raised):
        self.release()


def _a_table_the_write_does_not_fit(database):
    """The state table with a column missing: the write's DELETE succeeds and
    its INSERT does not. The row stored before - 'enabled' - stays visible."""
    conn = _REAL_CONNECT(database)
    try:
        conn.execute('DROP TABLE strategy_state')
        conn.execute('CREATE TABLE strategy_state (name VARCHAR PRIMARY KEY, enabled BOOLEAN)')
        conn.execute("INSERT INTO strategy_state VALUES ('alpha', true)")
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# 3. The last instruction wins - and an enable is never written again.
# ---------------------------------------------------------------------------

class TestTheLastInstructionWins:
    def test_a_later_enable_takes_its_place(self, stack, monkeypatch, elsewhere, caplog):
        strategy = _unsaved_disable(stack, monkeypatch, elsewhere)
        saves = _record_saves(stack.runtime)

        assert stack.runtime.enable_strategy('alpha') == RUNNING
        with caplog.at_level(logging.WARNING):
            for _ in range(3):
                stack.runtime._reconcile_sync()

        assert saves == [('alpha', True, "the store's budget")], 'the enable, and no disable after it'
        assert _unsaved(stack.runtime) == [] and _landed(caplog) == []
        assert strategy.state == RUNNING and stack.authorized('alpha', strategy.ctx.deployment_generation)
        assert _stored(stack.database) is True
        stack.start()
        assert stack.runtime.get_strategy('alpha').state == RUNNING

    @pytest.mark.parametrize('way', sorted(WAYS))
    def test_a_later_enable_that_could_not_be_saved_either_still_takes_its_place(
            self, stack, monkeypatch, elsewhere, way):
        """The disable is no longer the instruction, so it is not written - and
        the enable is not either: it runs in this process, as today."""
        strategy = _armed_and_running(stack)
        saves = _record_saves(stack.runtime)
        with _the_state_cannot_be_saved(stack, way, monkeypatch, elsewhere):
            with pytest.raises(RuntimeError):
                stack.runtime.disable_strategy('alpha')
            assert stack.runtime.enable_strategy('alpha') == RUNNING
        del saves[:]

        for _ in range(3):
            stack.runtime._reconcile_sync()

        assert saves == [] and _unsaved(stack.runtime) == []
        assert strategy.state == RUNNING and stack.authorized('alpha', strategy.ctx.deployment_generation)
        assert _stored(stack.database) is True, 'what was stored before either of them'

    def test_a_later_disable_that_is_saved_settles_it(self, stack, monkeypatch, elsewhere, caplog):
        _unsaved_disable(stack, monkeypatch, elsewhere)

        assert stack.runtime.disable_strategy('alpha') == DISABLED       # the store works again
        assert _stored(stack.database) is False and _unsaved(stack.runtime) == []
        saves = _record_saves(stack.runtime)
        with caplog.at_level(logging.WARNING):
            for _ in range(3):
                stack.runtime._reconcile_sync()

        assert saves == [] and _landed(caplog) == [], 'the instruction saved it; the pass has nothing to say'

    def test_a_later_disable_that_fails_as_well_is_still_one_disable_to_save(self, stack, store, monkeypatch, elsewhere):
        _unsaved_disable(stack, monkeypatch, elsewhere)
        store.down = 'refused'
        with pytest.raises(RuntimeError, match='the disable was NOT saved'):
            stack.runtime.disable_strategy('alpha')
        assert _unsaved(stack.runtime) == ['alpha']
        store.down = None
        saves = _record_saves(stack.runtime)

        stack.runtime._reconcile_sync()

        assert saves == [('alpha', False, 'one attempt')] and _stored(stack.database) is False

    def test_an_enable_the_gauntlet_refuses_is_not_an_instruction(self, stack, monkeypatch, elsewhere):
        """Refused before anything was enabled: the strategy is still DISABLED,
        and the disable is still what has to be saved - as the stored row would
        still say 'disabled' had it been saved."""
        strategy = _unsaved_disable(stack, monkeypatch, elsewhere)
        monkeypatch.setenv('MMR_GAUNTLET_ENFORCE', '1')

        assert stack.runtime.enable_strategy('alpha') == StrategyState.ERROR
        assert strategy.state == DISABLED and _unsaved(stack.runtime) == ['alpha']

        stack.runtime._reconcile_sync()
        assert _stored(stack.database) is False and _unsaved(stack.runtime) == []

    def test_an_enable_whose_worker_does_not_start_is_not_an_instruction(self, stack, monkeypatch, elsewhere):
        strategy = _unsaved_disable(stack, monkeypatch, elsewhere)

        def no_child(*args, **kwargs):
            raise RuntimeError('the child process did not start')
        with monkeypatch.context() as patched:
            patched.setattr(stack.runtime, '_start_callback_worker', no_child)
            assert stack.runtime.enable_strategy('alpha') == StrategyState.ERROR
        assert strategy.state == StrategyState.ERROR and _unsaved(stack.runtime) == ['alpha']
        assert not stack.authorized('alpha', stack.current_generation('alpha'))

        stack.runtime._reconcile_sync()
        assert _stored(stack.database) is False
        stack.start()
        assert stack.runtime.get_strategy('alpha').state == DISABLED


class TestWhatWaitsForOneStrategyIsNothingToAnother:
    """"Last instruction PER STRATEGY wins". A name is put on the list of
    disables that wait in one place - a disable whose write fails - and it is
    taken off that list, or the list is asked about it, in four: an enable, a
    disable that is saved, the pass's own write that lands, and the load. Each
    has its case with a second strategy beside it: here, and for an enable
    ``test_each_strategy_is_remembered_and_saved_by_itself`` above. What happens
    to one strategy settles, forgets and restores nothing of another."""

    def test_a_disable_of_another_strategy_that_is_saved_leaves_this_one_waiting(
            self, stack, monkeypatch, elsewhere, caplog):
        """What an operator does who disables two strategies around a store
        outage: the first write fails, the second - a moment later - succeeds.
        The second settles its own strategy. Had it settled the first as well,
        no pass would write it, and a restart would load alpha RUNNING."""
        _armed_and_running(stack, 'alpha')
        _armed_and_running(stack, 'beta')
        _disable_that_is_not_saved(stack, 'get_instance raises', monkeypatch, elsewhere, 'alpha')

        assert stack.runtime.disable_strategy('beta') == DISABLED        # the store works again: saved
        assert _unsaved(stack.runtime) == ['alpha'], "beta's saved disable settled alpha's unsaved one"
        assert (_stored(stack.database, 'alpha'), _stored(stack.database, 'beta')) == (True, False)

        with caplog.at_level(logging.WARNING):
            stack.runtime._reconcile_sync()

        assert _landed(caplog) == [(logging.WARNING, LANDED.format('alpha'))]
        assert _stored(stack.database, 'alpha') is False and _unsaved(stack.runtime) == []
        stack.start()
        assert stack.runtime.get_strategy('beta').state == DISABLED
        _cannot_open(stack, 'alpha')

    @pytest.mark.parametrize('lands, does_not', [('alpha', 'beta'), ('beta', 'alpha')])
    def test_a_pass_that_saves_one_and_cannot_save_the_other_leaves_the_other_waiting(
            self, stack, monkeypatch, elsewhere, caplog, lands, does_not):
        """Two disables wait; between the pass's two writes another process
        takes the database (a backup starting), or lets go of it. The one that
        landed is settled and said; the other is tried, still waits, and lands
        in the next pass - whichever of the two the pass wrote first."""
        for name in ('alpha', 'beta'):
            _armed_and_running(stack, name)
        for name in ('alpha', 'beta'):
            _disable_that_is_not_saved(stack, 'get_instance raises', monkeypatch, elsewhere, name)
        write, tried = stack.runtime._persist_enabled, []

        def held_for_one_of_them(name, enabled, *args, **kwargs):
            tried.append(name)
            if name == does_not:
                raise duckdb.IOException(HELD_BY_ANOTHER_PROCESS)
            return write(name, enabled, *args, **kwargs)

        with caplog.at_level(logging.WARNING):
            with monkeypatch.context() as patched:
                patched.setattr(stack.runtime, '_persist_enabled', held_for_one_of_them)
                stack.runtime._reconcile_sync()

            assert sorted(tried) == ['alpha', 'beta'], 'one attempt for each of them, whatever became of the other'
            assert _unsaved(stack.runtime) == [does_not], 'the disable that did not land is no longer waiting'
            assert (_stored(stack.database, lands), _stored(stack.database, does_not)) == (False, True)
            assert _landed(caplog) == [(logging.WARNING, LANDED.format(lands))]

            stack.runtime._reconcile_sync()

        assert _stored(stack.database, does_not) is False and _unsaved(stack.runtime) == []
        assert _landed(caplog) == [(logging.WARNING, LANDED.format(lands)), (logging.WARNING, LANDED.format(does_not))]
        stack.start()
        assert [stack.runtime.get_strategy(name).state for name in ('alpha', 'beta')] == [DISABLED, DISABLED]

    @pytest.mark.parametrize('the_store', ['is back', 'stays away'])
    def test_another_strategy_that_is_edited_while_this_one_waits_comes_back_running(
            self, stack, store, monkeypatch, elsewhere, the_store):
        """The unsaved disable decides the load of ITS strategy. beta runs and
        is stored as enabled; its entry is edited while alpha's disable waits.
        beta's replacement runs, may open and is handed bars - by the store's
        word when the store can be read, by the state of the deployment it
        replaces when it cannot. Its own SELL signals come from those bars."""
        _armed_and_running(stack, 'alpha')
        beta = _armed_and_running(stack, 'beta')
        _disable_that_is_not_saved(stack, 'get_instance raises', monkeypatch, elsewhere, 'alpha')
        if the_store == 'stays away':
            store.down = 'refused'

        stack.entries['beta'] = stack.entry('beta', threshold=6)
        stack.apply()

        current = stack.runtime.get_strategy('beta')
        assert current is not beta, "beta's entry did change"
        assert current.state == RUNNING and stack.authorized('beta', current.ctx.deployment_generation), (
            "alpha's unsaved disable was restored for beta")
        assert stack.worker('beta') is not None and not stack.worker('beta').stopped
        stack.bar(2222)
        stack.bar(2222)
        assert [item.worker.name for item in stack.in_flight()] == ['beta'], 'a bar is with the code of beta alone'
        assert stack.runtime.get_strategy('alpha').state == DISABLED
        assert _unsaved(stack.runtime) == ([] if the_store == 'is back' else ['alpha'])


class _Watched:
    """The deployment lock with a test's eyes on it; otherwise the lock it
    stands in front of. Only a pass asks for it without waiting, which is how
    a pass is told from an instruction here.

    ``waited_for`` is set when a caller found the lock taken and had to WAIT
    (and with it ``stirred``, an event of the test's own, if one was given).
    ``just_before`` is called once, when the pass has asked for the lock and
    has not been given it yet; ``just_after`` once, when the pass has given it
    back. Each is the moment in which another thread's instruction can begin
    and end."""

    def __init__(self, lock, just_before=None, just_after=None, stirred=None):
        self.lock, self.waited_for, self._stirred = lock, threading.Event(), stirred
        self._just_before, self._just_after, self._the_pass_has_it = just_before, just_after, False

    def acquire(self, blocking=True, timeout=-1):
        if not blocking and self._just_before is not None:
            just_before, self._just_before = self._just_before, None
            just_before()
        if self.lock.acquire(False):
            if not blocking:
                self._the_pass_has_it = True
            return True
        if not blocking:
            return False
        self.waited_for.set()
        if self._stirred is not None:
            self._stirred.set()
        return self.lock.acquire(True, timeout)

    def release(self):
        by_the_pass, self._the_pass_has_it = self._the_pass_has_it, False
        self.lock.release()
        if by_the_pass and self._just_after is not None:
            just_after, self._just_after = self._just_after, None
            just_after()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *raised):
        self.release()


class _APassHeldAtItsWrite:
    """A reconcile pass on a thread of its own, stopped where it is about to
    write the disable that waits - until ``goes_on()``, or the end of the
    ``with`` whatever happened inside it."""

    def __init__(self, runtime):
        write = runtime._persist_enabled
        self._at_its_write, self._go = threading.Event(), threading.Event()

        def held(name, enabled, *args, **kwargs):
            if kwargs.get('single_attempt', args[0] if args else False):
                self._at_its_write.set()
                self._go.wait(120)
            return write(name, enabled, *args, **kwargs)

        runtime._persist_enabled = held
        self._thread = threading.Thread(target=runtime._reconcile_sync, daemon=True)

    def __enter__(self):
        self._thread.start()
        assert self._at_its_write.wait(60), 'the pass never came to its write'
        return self

    def goes_on(self):
        self._go.set()
        self._thread.join(60)
        assert not self._thread.is_alive(), 'the pass did not end'

    def __exit__(self, *raised):
        self._go.set()
        self._thread.join(60)


def _on_another_thread(*instructions):
    """Give ``instructions`` one after the other on a thread of their own, as
    the service's RPC does, and wait for the last to be answered. Returns the
    answers: what each returned, or the error it raised."""
    answers = []

    def give():
        for instruction in instructions:
            try:
                answers.append(instruction())
            except Exception as error:
                answers.append(error)
    thread = threading.Thread(target=give, daemon=True)
    thread.start()
    thread.join(60)
    assert not thread.is_alive(), 'an instruction on another thread was never answered'
    return answers


class TestAnInstructionOnOneThreadAndAPassOnAnother:
    """In the service an operator's enable or disable and a reconcile pass run
    on two threads: ``StrategyServiceApi`` and ``_reconcile`` both hand their
    work to ``asyncio.to_thread``. The last instruction wins there as well, and
    what makes it so is one lock. Enable, disable and load hold the deployment
    lock from their first line to their last; the pass decides what to write,
    writes it and takes the name off its list while it holds that same lock.

    The tests of rule 2 say how the pass ASKS for the lock (without waiting)
    and that it gives it back. These say what it does while it has it: an
    instruction that ends the moment before, one that arrives in the middle,
    and two that are given the moment after."""

    def test_an_enable_that_ends_just_before_the_pass_takes_the_lock_leaves_it_only_the_other_disable_to_write(
            self, stack, monkeypatch, elsewhere):
        """Two disables wait. An enable of alpha on another thread begins and
        ends between the pass asking for the lock and being given it. What the
        pass then writes is what waits NOW: beta's disable. A pass that had
        made up its list before it had the lock would store 'disabled' for
        alpha after the enable was stored - for a strategy that is running."""
        alpha = _armed_and_running(stack, 'alpha')
        _armed_and_running(stack, 'beta')
        for name in ('alpha', 'beta'):
            _disable_that_is_not_saved(stack, 'get_instance raises', monkeypatch, elsewhere, name)
        runtime = stack.runtime
        saves, answered = _record_saves(runtime), []
        runtime._config_lock = _Watched(runtime._config_lock, just_before=lambda: answered.extend(
            _on_another_thread(lambda: runtime.enable_strategy('alpha'))))

        runtime._reconcile_sync()

        assert answered == [RUNNING], 'the enable did come in before the pass had the lock'
        assert saves == [('alpha', True, "the store's budget"), ('beta', False, 'one attempt')], (
            'the pass wrote a disable the enable had taken the place of')
        assert alpha.state == RUNNING and stack.authorized('alpha', alpha.ctx.deployment_generation)
        assert (_stored(stack.database, 'alpha'), _stored(stack.database, 'beta')) == (True, False)
        assert _unsaved(runtime) == []
        stack.start()
        assert [stack.runtime.get_strategy(name).state for name in ('alpha', 'beta')] == [RUNNING, DISABLED]

    @pytest.mark.parametrize('instruction, answer, enabled', [('enable_strategy', RUNNING, True),
                                                             ('disable_strategy', DISABLED, False)],
                             ids=['enable_strategy', 'disable_strategy'])
    def test_an_instruction_given_while_the_pass_is_writing_waits_for_it(
            self, stack, monkeypatch, elsewhere, instruction, answer, enabled):
        """The pass has the lock and is at its write when the instruction
        arrives. The instruction is the LATER one: it waits for the pass, its
        write follows the pass's, and it is what the store holds and what the
        next process loads. A pass that had given the lock back before it wrote
        would let an enable through, write 'disabled' over it and say that the
        disable is saved: the strategy runs, the store says it is disabled."""
        _unsaved_disable(stack, monkeypatch, elsewhere)
        runtime = stack.runtime
        saves = _record_saves(runtime)
        stirred = threading.Event()
        lock = runtime._config_lock = _Watched(runtime._config_lock, stirred=stirred)
        answered = []

        def instruct():
            try:
                answered.append(getattr(runtime, instruction)('alpha'))
            finally:
                stirred.set()
        instructing = threading.Thread(target=instruct, daemon=True)

        with _APassHeldAtItsWrite(runtime) as the_pass:
            instructing.start()
            # Either the instruction has to wait for the lock - or, if the pass
            # holds none while it writes, nothing stops it and it is answered.
            assert stirred.wait(60), 'the instruction neither had to wait for the lock nor was answered'
            waits, answered_meanwhile = lock.waited_for.is_set(), list(answered)
            the_pass.goes_on()
            instructing.join(60)

        assert answered == [answer]
        assert waits and answered_meanwhile == [], (
            'the instruction did not wait for the pass that was in the middle of writing the disable')
        assert saves == [('alpha', False, 'one attempt'), ('alpha', enabled, "the store's budget")], (
            "the pass's write first, the instruction's - the later one - last")
        assert _stored(stack.database) is enabled, 'the store does not hold the last instruction'
        assert _unsaved(runtime) == []
        stack.start()
        assert stack.runtime.get_strategy('alpha').state == answer

    def test_instructions_given_just_after_the_pass_gave_the_lock_back_find_it_done_with_its_list(
            self, stack, monkeypatch, elsewhere, caplog):
        """The pass lands the disable. The moment it has given the lock back,
        another thread enables the strategy and then disables it again, and the
        store does not take that second disable. It is a NEW instruction and it
        waits; the next pass saves it. A pass that took the name off its list
        only after giving the lock back would take the new one off: nothing
        would be written again, with the store saying 'enabled'."""
        strategy = _unsaved_disable(stack, monkeypatch, elsewhere)
        runtime = stack.runtime
        answered = []

        def a_disable_the_store_does_not_take():
            with _the_state_cannot_be_saved(stack, 'get_instance raises', monkeypatch, elsewhere):
                return runtime.disable_strategy('alpha')

        runtime._config_lock = _Watched(runtime._config_lock, just_after=lambda: answered.extend(
            _on_another_thread(lambda: runtime.enable_strategy('alpha'), a_disable_the_store_does_not_take)))

        with caplog.at_level(logging.WARNING):
            runtime._reconcile_sync()

            assert len(answered) == 2, 'the pass never gave the lock back: nothing was instructed'
            assert answered[0] == RUNNING and type(answered[1]) is RuntimeError, answered
            assert 'the disable was NOT saved' in str(answered[1])
            assert _landed(caplog) == [(logging.WARNING, LANDED.format('alpha'))], 'the pass did land the first one'
            assert strategy.state == DISABLED and _stored(stack.database) is True, 'the enable was stored after it'
            assert _unsaved(runtime) == ['alpha'], 'the pass took the NEW disable off its list'

            runtime._reconcile_sync()

        assert _stored(stack.database) is False and _unsaved(runtime) == []
        assert [message for _level, message in _landed(caplog)] == [LANDED.format('alpha')] * 2
        stack.start()
        assert stack.runtime.get_strategy('alpha').state == DISABLED


class TestAnEnableThatCouldNotBeSavedIsNotWrittenAgain:
    """Not covered by the owner's answer, which is about a disable. Written
    again until stored, an unsaved enable would bring the strategy back RUNNING
    after a restart; today a restart brings back what was stored BEFORE it,
    'which never opens more than this enable allowed'. That stays."""

    @pytest.mark.parametrize('way', sorted(WAYS))
    def test_after_passes_with_a_working_store_a_restart_still_brings_back_what_the_store_said(
            self, stack, monkeypatch, elsewhere, way):
        _armed_and_running(stack)
        assert stack.runtime.disable_strategy('alpha') == DISABLED       # stored: disabled
        with _the_state_cannot_be_saved(stack, way, monkeypatch, elsewhere):
            assert stack.runtime.enable_strategy('alpha') == RUNNING     # in this process only
        saves = _record_saves(stack.runtime)

        for _ in range(3):
            stack.runtime._reconcile_sync()

        assert saves == [] and _unsaved(stack.runtime) == []
        assert stack.runtime.get_strategy('alpha').state == RUNNING, 'it runs in this process, as today'
        assert _stored(stack.database) is False
        stack.start()
        again = stack.runtime.get_strategy('alpha')
        assert again.state == DISABLED and not stack.authorized('alpha', again.ctx.deployment_generation)

    def test_it_is_never_listed_as_waiting(self, stack, monkeypatch, elsewhere):
        stack.entries['alpha'] = stack.entry('alpha')
        stack.apply()
        with _the_state_cannot_be_saved(stack, 'get_instance raises', monkeypatch, elsewhere):
            assert stack.runtime.enable_strategy('alpha') == RUNNING
        assert stack.runtime.runtime_status()['unsaved_disables'] == []


# ---------------------------------------------------------------------------
# 4. Until it lands, it is what a reload restores.
# ---------------------------------------------------------------------------

EDITS = ['a parameter edit', 'a source edit', 'a disarm and a rearm']


def _edit(stack, edit):
    if edit == 'a parameter edit':
        stack.entries['alpha'] = stack.entry('alpha', threshold=6)
        stack.apply()
    elif edit == 'a source edit':
        stack.modules['alpha'].write_text(stack.modules['alpha'].read_text() + '\n# edited\n')
        stack.runtime._reconcile_sync()
    else:
        stack.entries['alpha'] = stack.entry('alpha', armed=False)
        stack.apply()
        stack.entries['alpha'] = stack.entry('alpha')
        stack.apply()


class TestAReloadRestoresTheUnsavedDisable:
    @pytest.mark.parametrize('edit', EDITS)
    def test_with_the_store_still_away_the_replacement_is_disabled_and_the_disable_still_waits(
            self, stack, store, monkeypatch, elsewhere, edit):
        """Today's loader, with a store it cannot read, falls back on the state
        of the deployment it replaces. With a store it CAN read it believes the
        store - which says 'enabled'. Neither is asked: the disable is."""
        strategy = _unsaved_disable(stack, monkeypatch, elsewhere)
        store.down = 'refused'

        _edit(stack, edit)

        current = stack.runtime.get_strategy('alpha')
        assert current is not strategy, 'the entry or the source did change'
        assert current.state == DISABLED and _unsaved(stack.runtime) == ['alpha']
        _cannot_open(stack)

    @pytest.mark.parametrize('edit', EDITS)
    def test_with_the_store_back_the_replacement_is_disabled_although_the_store_says_enabled(
            self, stack, monkeypatch, elsewhere, edit):
        """The store can be read again, and what it says is 'enabled': the row
        the disable could not replace. A loader that believed it - as the loader
        did - would start the replacement. (The pass that reloads saves the
        disable too, but last: after the load. That order has its own test.)"""
        strategy = _unsaved_disable(stack, monkeypatch, elsewhere)

        _edit(stack, edit)

        current = stack.runtime.get_strategy('alpha')
        assert current is not strategy and current.state == DISABLED
        _cannot_open(stack)
        assert _stored(stack.database) is False and _unsaved(stack.runtime) == [], 'and that pass then saved it'

    @pytest.mark.parametrize('edit', EDITS)
    def test_an_edit_does_not_forget_it(self, stack, store, monkeypatch, elsewhere, edit):
        """Edited while the store is away, then again; then the store comes
        back. The disable is saved, and the next process loads it DISABLED."""
        _unsaved_disable(stack, monkeypatch, elsewhere)
        store.down = 'refused'
        _edit(stack, edit)
        stack.modules['alpha'].write_text(stack.modules['alpha'].read_text() + '\n# and once more\n')
        stack.runtime._reconcile_sync()
        assert stack.runtime.get_strategy('alpha').state == DISABLED and _unsaved(stack.runtime) == ['alpha']

        store.down = None
        stack.runtime._reconcile_sync()

        assert _stored(stack.database) is False and _unsaved(stack.runtime) == []
        stack.start()
        assert stack.runtime.get_strategy('alpha').state == DISABLED
        _cannot_open(stack)

    def test_an_edit_that_does_not_load_and_its_repair_do_not_forget_it_either(
            self, stack, store, monkeypatch, elsewhere):
        _unsaved_disable(stack, monkeypatch, elsewhere)
        store.down = 'refused'
        stack.entries['alpha'] = stack.entry('alpha', bar_size='1 week')
        stack.apply()
        assert stack.runtime.get_strategy('alpha') is None and _unsaved(stack.runtime) == ['alpha']

        stack.entries['alpha'] = stack.entry('alpha')
        stack.apply()

        assert stack.runtime.get_strategy('alpha').state == DISABLED
        _cannot_open(stack)

    def test_a_buy_computed_before_the_disable_opens_nothing_after_the_edit(self, stack, monkeypatch, elsewhere):
        """End to end, the sequence BUG-14 is about: armed and trading, a BUY
        with the strategy's code, a disable the store did not take, an edit."""
        _armed_and_running(stack)
        waiting = _dispatch_one_bar(stack, 2222)
        _disable_that_is_not_saved(stack, 'execute_atomic raises', monkeypatch, elsewhere)

        _edit(stack, 'a parameter edit')
        _a_signal_comes_back(stack, waiting, Action.BUY)

        assert stack.sdk.propose_calls == [] and stack.sdk.approve_calls == [] and stack.sdk.broker == {}
        _cannot_open(stack)

    def test_after_an_enable_a_reload_restores_what_it_did_before_this_change(self, stack, monkeypatch, elsewhere):
        """The disable was unsaved, the enable that followed it was saved: the
        replacement runs. Nothing of the forgotten disable is left in the load."""
        strategy = _unsaved_disable(stack, monkeypatch, elsewhere)
        assert stack.runtime.enable_strategy('alpha') == RUNNING

        _edit(stack, 'a parameter edit')

        current = stack.runtime.get_strategy('alpha')
        assert current is not strategy and current.state == RUNNING
        assert stack.authorized('alpha', current.ctx.deployment_generation)


# ---------------------------------------------------------------------------
# 5. It lives in memory.
# ---------------------------------------------------------------------------

class TestARestartBeforeItCouldBeSavedForgetsIt:
    """Rule 5, and not covered by the owner's answer ("until it lands"; a second
    store was ruled out). This is what happens, written down so that it is not
    mistaken for something the retry closed: the failure's text says it, and
    setting auto_execute: false or removing the entry is the route that does
    not need the database."""

    def test_the_next_process_loads_what_the_store_said_before_the_disable(self, stack, monkeypatch, elsewhere):
        _unsaved_disable(stack, monkeypatch, elsewhere)

        stack.start()                                    # no pass ran in between

        again = stack.runtime.get_strategy('alpha')
        assert again.state == RUNNING and stack.authorized('alpha', again.ctx.deployment_generation)
        assert _unsaved(stack.runtime) == [] and _stored(stack.database) is True

    def test_and_so_does_one_started_while_the_store_was_still_away_once_it_is_back(
            self, stack, store, monkeypatch, elsewhere):
        _unsaved_disable(stack, monkeypatch, elsewhere)
        store.down = 'refused'
        for _ in range(3):
            stack.runtime._reconcile_sync()

        stack.start()                                    # the store cannot be read: nothing is restored
        assert stack.runtime.get_strategy('alpha').state == INSTALLED
        store.down = None
        stack.start()

        assert stack.runtime.get_strategy('alpha').state == RUNNING


# ---------------------------------------------------------------------------
# What the operator is told.
# ---------------------------------------------------------------------------

class TestWhatIsSaid:
    def test_the_failure_says_the_save_is_retried_what_holds_meanwhile_and_what_does_not(
            self, stack, monkeypatch, elsewhere):
        _armed_and_running(stack)
        text = str(_disable_that_is_not_saved(stack, 'execute_atomic raises', monkeypatch, elsewhere))

        assert text.startswith('alpha IS disabled in this process (no new entries); the disable was NOT saved (')
        assert 'the save is retried on every reconcile pass until it succeeds' in text          # rule 1
        assert 'until then a reload of its entry or source keeps it disabled' in text           # rule 4
        assert 'a service restart restores its previous state' in text                          # rule 5
        assert 'set auto_execute: false / remove the entry in strategy_runtime.yaml' in text    # the sure route
        assert 'or a reload after an edit of its entry or source, restores' not in text, (
            'what the text said before the retry existed, and is no longer true')
        assert [word for word in CLASSIFYING_WORDS if word in text.lower()] == []

    def test_the_status_lists_the_names_that_are_disabled_here_and_not_yet_in_the_store(
            self, stack, monkeypatch, elsewhere):
        _armed_and_running(stack, 'alpha')
        _armed_and_running(stack, 'beta')
        assert stack.runtime.runtime_status()['unsaved_disables'] == []
        for name in ('beta', 'alpha'):
            _disable_that_is_not_saved(stack, 'get_instance raises', monkeypatch, elsewhere, name)

        status = StrategyServiceApi(stack.runtime).runtime_status()

        assert status['unsaved_disables'] == ['alpha', 'beta']
        assert unpack(pack(status))['unsaved_disables'] == ['alpha', 'beta'], 'plain values: it crosses the RPC'
        assert status['strategies']['alpha']['state_name'] == 'DISABLED', 'they ARE disabled; the save is what waits'
        stack.runtime._reconcile_sync()
        assert stack.runtime.runtime_status()['unsaved_disables'] == []

    def test_the_status_lists_them_in_order_whichever_way_the_set_hands_them_out(self, stack, monkeypatch, elsewhere):
        """Which of two names a set hands out first is drawn with the process
        (string hashes are): in the test above the listing is alphabetical by
        chance in a share of all runs - 3 of 10 hash seeds, measured - even if
        nothing puts it in order. Here the set hands its names out last name
        first, as a set is free to in any run."""
        for name in ('alpha', 'beta'):
            _armed_and_running(stack, name)
        for name in ('alpha', 'beta'):
            _disable_that_is_not_saved(stack, 'get_instance raises', monkeypatch, elsewhere, name)

        class LastNameFirst(set):
            def __iter__(self):
                return iter(sorted(set.__iter__(self), reverse=True))

        stack.runtime._pending_disables = LastNameFirst(stack.runtime._pending_disables)
        assert list(stack.runtime._pending_disables) == ['beta', 'alpha']

        assert stack.runtime.runtime_status()['unsaved_disables'] == ['alpha', 'beta']
        stack.runtime._reconcile_sync()                  # and it is still the set the pass writes from
        assert stack.runtime.runtime_status()['unsaved_disables'] == []
        assert (_stored(stack.database, 'alpha'), _stored(stack.database, 'beta')) == (False, False)

    def test_a_runtime_that_was_never_given_the_instruction_has_nothing_to_write(self, stack):
        """Runtimes built without ``__init__`` (every harness here) have no such
        set until a disable fails: a pass, a load and the status do not need it."""
        _armed_and_running(stack)
        assert not hasattr(stack.runtime, '_pending_disables')
        saves = _record_saves(stack.runtime)

        stack.runtime._reconcile_sync()
        stack.runtime._retry_pending_disables()

        assert saves == [] and stack.runtime.runtime_status()['unsaved_disables'] == []

    def test_a_runtime_built_without_its_constructor_can_still_be_asked_to_write_one(self, tmp_path_factory):
        """The lock the write is made under is created where it is first
        needed, as the deployment decorator creates it."""
        from trader.strategy.strategy_runtime import StrategyRuntime
        runtime = StrategyRuntime.__new__(StrategyRuntime)
        runtime.duckdb_path = str(tmp_path_factory.mktemp('bare') / 'trading.duckdb')
        runtime._pending_disables = {'alpha'}
        assert not hasattr(runtime, '_config_lock')
        try:
            runtime._retry_pending_disables()

            assert runtime._pending_disables == set() and _stored(runtime.duckdb_path) is False
        finally:
            DuckDBConnection._instances.clear()

    def test_a_service_built_by_its_constructor_starts_with_nothing_waiting_and_does_the_same(
            self, tmp_path_factory, monkeypatch):
        """Every other runtime in this file is built without ``__init__``."""
        from trader.strategy.strategy_runtime import StrategyRuntime
        directory = tmp_path_factory.mktemp('constructed')
        module = _write_strategy(directory / 'strategies', 'alpha', _SOURCE)
        (directory / 'strategy_runtime.yaml').write_text(yaml.safe_dump({'strategies': [dict(
            name='alpha', module=str(module), class_name='V1', bar_size='1 min', conids=[], auto_execute=False)]}))
        runtime = StrategyRuntime(**_runtime_arguments(directory))
        try:
            assert runtime._pending_disables == set() and runtime.runtime_status()['unsaved_disables'] == []
            runtime.storage = runtime.universe_accessor = None
            runtime.trader_client = MagicMock()
            runtime.trader_client.rpc().get_status.return_value = {'boot_id': 'boot'}
            runtime._reconcile_sync()
            assert runtime.enable_strategy('alpha') == RUNNING

            def refused(self, fn):
                raise OSError('database is locked')
            with monkeypatch.context() as patched:
                patched.setattr(DuckDBConnection, 'execute_atomic', refused)
                with pytest.raises(RuntimeError, match='the disable was NOT saved'):
                    runtime.disable_strategy('alpha')
            assert runtime._pending_disables == {'alpha'}
            assert runtime.runtime_status()['unsaved_disables'] == ['alpha']

            runtime._reconcile_sync()

            assert runtime._pending_disables == set() and _stored(runtime.duckdb_path) is False
        finally:
            runtime._history_pool.shutdown(wait=False)
            DuckDBConnection._instances.clear()


# ---------------------------------------------------------------------------
# For ALL sequences.
# ---------------------------------------------------------------------------

class Sequence:
    """One strategy service, the operator's instructions to one armed strategy,
    and the five rules as a model of where both must be afterwards.

    The model's fields are what the rules speak of: what the store HOLDS for
    the strategy, whether a disable is still waiting to be saved, the state the
    deployment under the name is in, and whether the last instruction THIS
    process was given is a disable.
    """

    EVENTS = ('enable', 'disable', 'the store goes away or comes back', 'a pass', 'an edit of the entry',
              'an edit of the source', 'a pass over a file that does not parse', 'a restart')

    def __init__(self, away='refused'):
        self.directory = Path(tempfile.mkdtemp(prefix='d31-unsaved-'))
        self._patch = pytest.MonkeyPatch()
        self._reader = None
        # Several hundred services are driven through here and none of what
        # they log is read: unformatted, a sequence costs a quarter less.
        self._logging_was = logging.root.manager.disable
        logging.disable(logging.CRITICAL)
        try:
            self.store = TheStore(self._patch)
            self.away = away
            self.service = Service(self.directory)
            self.threshold = 5
            self.service.write([self._entry()])
            self.runtime = self.service.start()
            # The test's own connection, opened once and kept: what the store
            # holds is read after every event, and opening the file anew each
            # time was a third of a sequence. It is no part of the seam above
            # (it is not opened through it), and the service's own short-lived
            # connections come and go beside it as they do beside the executor's.
            self._reader = _REAL_CONNECT(os.path.realpath(self.service.database))
            self.generations = set()
            # the model
            self.stored = None
            self.waiting = False
            self.state = INSTALLED
            self.disabled_here = False
            # Decision 31 in its own words (see ``check``).
            self.last = None
            self.store_worked_for_a_pass_since = False
            self.check()
        except BaseException:
            self.close()
            raise

    def close(self):
        logging.disable(self._logging_was)
        if self._reader is not None:
            self._reader.close()
        self._patch.undo()
        DuckDBConnection._instances.clear()
        shutil.rmtree(self.directory, ignore_errors=True)

    def _entry(self):
        return self.service.entry(params={'THRESHOLD': self.threshold})

    @property
    def store_works(self):
        return self.store.down is None

    # -- the events ------------------------------------------------------------

    def run(self, event):
        getattr(self, event.replace(' ', '_'))()
        self.check()

    def enable(self):
        assert self.runtime.enable_strategy('review') == RUNNING
        self.state, self.waiting, self.disabled_here = RUNNING, False, False
        if self.store_works:
            self.stored = True
        self.last, self.store_worked_for_a_pass_since = ('enable', self.store_works), False

    def disable(self):
        if self.store_works:
            assert self.runtime.disable_strategy('review') == DISABLED
            self.stored, self.waiting = False, False
        else:
            with pytest.raises(RuntimeError, match='the disable was NOT saved'):
                self.runtime.disable_strategy('review')
            self.waiting = True
        self.state, self.disabled_here = DISABLED, True
        self.last, self.store_worked_for_a_pass_since = ('disable', self.store_works), False

    def the_store_goes_away_or_comes_back(self):
        self.store.down = self.away if self.store_works else None

    def a_pass(self):
        self.runtime._reconcile_sync()
        self._the_pass_has_ended()

    def an_edit_of_the_entry(self):
        self.threshold += 1
        self.service.write([self._entry()])
        self.runtime._reconcile_sync()
        self._the_deployment_was_replaced()
        self._the_pass_has_ended()

    def an_edit_of_the_source(self):
        self.service.module.write_text(self.service.module.read_text() + '\n# edited\n')
        self.runtime._reconcile_sync()
        self._the_deployment_was_replaced()
        self._the_pass_has_ended()

    def a_pass_over_a_file_that_does_not_parse(self):
        before = self.runtime.get_strategy('review')
        self.service.write_text('strategies: [unclosed')
        self.runtime._reconcile_sync()
        assert self.runtime.get_strategy('review') is before, 'nothing of an unreadable file is applied'
        self._the_pass_has_ended()
        self.service.write([self._entry()])              # repaired: the same entry, read again by the next pass

    def a_restart(self):
        self.runtime = self.service.start()
        if self.waiting:
            self.last = None                             # rule 5: the process that knew is gone
        self.waiting, self.disabled_here = False, False
        if self.store_works and self.stored is not None:
            self.state = RUNNING if self.stored else DISABLED
        else:
            self.state = INSTALLED

    # -- the model ---------------------------------------------------------------

    def _the_deployment_was_replaced(self):
        """What a reload restores: the disable that still waits (rule 4); else
        what the store says; else - nothing stored, or a store that cannot be
        read - RUNNING only if the deployment it replaces was."""
        if self.waiting:
            self.state = DISABLED
        elif self.store_works and self.stored is not None:
            self.state = RUNNING if self.stored else DISABLED
        else:
            self.state = RUNNING if self.state == RUNNING else INSTALLED

    def _the_pass_has_ended(self):
        if self.store_works:
            self.store_worked_for_a_pass_since = True
            if self.waiting:
                self.stored, self.waiting = False, False

    # -- after every event ---------------------------------------------------------

    def check(self):
        strategy = self.runtime.get_strategy('review')
        assert strategy is not None
        generation = strategy.ctx.deployment_generation
        self.generations.add(generation)
        authorized = self.runtime._opening_authorized('review', generation)
        row = self._reader.execute("SELECT enabled FROM strategy_state WHERE name = 'review'").fetchone()
        stored = None if row is None else row[0]

        assert strategy.state == self.state, f'the deployment is {strategy.state.name}; the rules say {self.state.name}'
        assert stored == self.stored, f'the store holds {stored}; the rules say {self.stored}'
        assert _unsaved(self.runtime) == (['review'] if self.waiting else [])
        assert authorized == (self.state == RUNNING)
        assert not [old for old in self.generations - {generation} if self.runtime._opening_authorized('review', old)]

        # "At no point after a disable does the strategy hold opening authority
        # in that process" - whatever the store did, whatever was edited.
        if self.disabled_here:
            assert not authorized and strategy.state != RUNNING
            assert _a_buy_computed_under(self.runtime, strategy, generation) == []
        elif self.state == RUNNING:
            assert _a_buy_computed_under(self.runtime, strategy, generation) != [], (
                'the retry took authority from a strategy the operator has running')

        # "After any sequence in which the store works for at least one
        # reconcile pass after the last instruction, the stored state equals
        # the last instruction" - for a disable, and for an enable that was
        # saved when it was given. (An enable that was not is rule 3: not
        # written again. A restart before the disable landed is rule 5.)
        if self.last is not None:
            instruction, saved_at_once = self.last
            if instruction == 'disable' and (saved_at_once or self.store_worked_for_a_pass_since):
                assert stored is False
            if instruction == 'enable' and saved_at_once:
                assert stored is True


class UnsavedDisables(RuleBasedStateMachine):
    """Hypothesis enables a random subset of a machine's rules for each example,
    and a subset without "the store goes away" tests nothing here. So there is
    one rule and the event is drawn inside it (the device of
    tests/test_runtime_authority_machine.py), weighted towards the events the
    rules are about."""

    EVENTS = (['disable'] * 5 + ['enable'] * 3 + ['the store goes away or comes back'] * 5 + ['a pass'] * 5
              + ['an edit of the entry'] * 3 + ['an edit of the source'] * 2
              + ['a pass over a file that does not parse'] * 2 + ['a restart'] * 3)

    def __init__(self):
        super().__init__()
        self.sequence = None

    @initialize(away=st.sampled_from(['refused', 'held']), enabled=st.booleans())
    def a_strategy_that_is_deployed_and_armed(self, away, enabled):
        self.sequence = Sequence(away)
        if enabled:
            self.sequence.run('enable')

    @rule(event=st.sampled_from(EVENTS))
    def something_happens(self, event):
        self.sequence.run(event)

    def teardown(self):
        if self.sequence is not None:
            self.sequence.close()


TestForAllSequences = UnsavedDisables.TestCase
TestForAllSequences.settings = settings(
    max_examples=60, stateful_step_count=30, deadline=None, suppress_health_check=list(HealthCheck))
TestForAllSequences = pytest.mark.timeout(300)(TestForAllSequences)


SHORT = ('enable', 'disable', 'the store goes away or comes back', 'a pass', 'an edit of the entry', 'a restart')


@pytest.mark.timeout(300)
@pytest.mark.parametrize('first', SHORT)
class TestEveryShortSequence:
    """Certain in every run, where the machine above samples: from the state the
    rules are about - a disable the store did not take, the store still away -
    EVERY sequence of up to three further events ends where the rules say."""

    def test_every_sequence_of_up_to_three_events_after_an_unsaved_disable(self, first):
        ran = 0
        for length in (1, 2, 3):
            for rest in itertools.product(SHORT, repeat=length - 1):
                sequence = Sequence('refused')
                try:
                    sequence.run('enable')
                    sequence.run('the store goes away or comes back')
                    sequence.run('disable')
                    assert sequence.waiting and sequence.stored is True
                    for event in (first,) + rest:
                        try:
                            sequence.run(event)
                        except AssertionError as failure:
                            raise AssertionError(
                                f'after an unsaved disable, then {(first,) + rest} (at {event!r}): {failure}') from failure
                    ran += 1
                finally:
                    sequence.close()
        assert ran == 1 + len(SHORT) + len(SHORT) ** 2
