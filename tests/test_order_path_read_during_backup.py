"""The trading database held by another process while the order path reads it.

mmr.duckdb is one file with one cross-process lock. The trader's risk gate
reads the order history from it for every opening order (on the event loop,
inside the account order lock); the executor reads its attribution from it
before every exit. The same file is held, for as long as they need it, by
things that are not the trading services: the nightly backup (a read-only
attach for the whole copy - 22:17 New York, mid-session in Sydney), every
sweep / backtest child persisting its result, `data compact`, any `mmr`
command.

Nothing tested a service read beside any of them (gap G109 / X05-D30, D32):
the backup holding its attach three seconds longer, a persisted backtest row
holding the file a second longer and an executor exit that takes 0.75 s longer
before its first read all passed every test that reaches that code.

Here the other process is REAL - the real `backup_database`, the real
`BacktestStore.add`, paused where each holds the file - and the wait is
measured without a clock: `time.sleep` on the reading thread is replaced, the
holder lets go at a chosen wait, and what is asserted is the exact sequence of
waits the reader asked for.

What "waits for nothing" means here, so that it is not read as more: no
`time.sleep` and no wait with a time on it on a `threading.Condition` - which
covers a timed wait on an Event, a Queue, a Semaphore or a Future - by the
thread under test. A delay written as a timed `Lock.acquire`, a `select`, a
socket timeout or a loop that spins is seen by none of these tests.

Two kinds of statement:
  * what must stay true: a read behind a held file succeeds as soon as the
    file is free; a holder holds the file for its copy / its insert and
    nothing else;
  * `test_today_...`: PINS of today's figures, by name. An order-path read
    has no deadline of its own: it waits out the budget sized for a backtest
    child's final write (55-110 s per read), and an exit pays it twice before
    its emergency path. Whether that stands is owner decision 20.
"""
import datetime as dt
import random
import subprocess
import sys
import threading
import time
from pathlib import Path

import duckdb
import pandas as pd
import pytest

import trader
from review.test_review_strategy_contract import FakeResult
from test_intent_support import CONID, OWNER, SnapshotSDK, TS, build_executor, make_work, open_owned
from trader.data import db_backup
from trader.data.backtest_store import BacktestRecord, BacktestStore, SweepRecord
from trader.data.db_backup import backup_database
from trader.data.duckdb_store import DuckDBConnection
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.data.gauntlet_store import GauntletRecord, GauntletStore
from trader.objects import Action
from trader.trading.risk_gate import RiskGate, RiskLimits
from trader.trading.strategy import Signal

ROOT = str(Path(trader.__file__).resolve().parents[1])
STORE_SCHEDULE = [0.05, 0.1, 0.2, 0.4, 0.8, 1.6] + [2.0] * 26          # 32 attempts, 55.15 s before jitter

# Runs one real operation in another process and stops it, holding the
# database, at the n-th statement that starts with `trigger`.
_HOLDER = r'''
import sys
sys.path.insert(0, sys.argv[1])
import duckdb
trigger, nth, seen = sys.argv[2], int(sys.argv[3]), [0]
real_connect = duckdb.connect

class Paused:
    def __init__(self, connection):
        self._connection = connection
    def execute(self, sql, *args, **kwargs):
        if str(sql).lstrip().upper().startswith(trigger):
            seen[0] += 1
            if seen[0] == nth:
                print('HELD', flush=True)
                sys.stdin.read()                    # until the test lets go
        return self._connection.execute(sql, *args, **kwargs)
    def __getattr__(self, name):
        return getattr(self._connection, name)

duckdb.connect = lambda *args, **kwargs: Paused(real_connect(*args, **kwargs))
exec(sys.argv[4])
print('DONE', flush=True)
'''

_BACKUP = ('from trader.data.db_backup import backup_database\n'
           'backup_database(sys.argv[5], sys.argv[5] + ".snapshot")\n')
_PERSIST_A_BACKTEST = (
    'import datetime as dt\n'
    'from trader.data.backtest_store import BacktestRecord, BacktestStore\n'
    'BacktestStore(sys.argv[5]).add(BacktestRecord(\n'
    '    strategy_path="strategies/orb.py", class_name="OpeningRangeBreakout", conids=[4391], universe="",\n'
    '    start_date=dt.datetime(2026, 1, 5), end_date=dt.datetime(2026, 6, 1), bar_size="1 min",\n'
    '    initial_capital=100000.0, fill_policy="next_open", slippage_bps=1.0, commission_per_share=0.005,\n'
    '    total_trades=44, sharpe_ratio=1.03, trades_json="x" * 200000))\n')
_PLAIN_CONNECTION = 'duckdb.connect(sys.argv[5]).execute("SELECT 1")\n'

HOLDERS = {
    # (program, the statement it stops at, which occurrence)
    'the nightly backup, mid-copy': (_BACKUP, 'COPY FROM DATABASE', 1),
    'a sweep child persisting its result': (_PERSIST_A_BACKTEST, 'COMMIT', 2),      # 1 = the store's own DDL
    'any process with the file open': (_PLAIN_CONNECTION, 'SELECT 1', 1),
}


class Holder:
    def __init__(self, name: str, database: str):
        program, trigger, nth = HOLDERS[name]
        self.process = subprocess.Popen(
            [sys.executable, '-c', _HOLDER, ROOT, trigger, str(nth), program, database],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        assert self.process.stdout.readline().strip() == 'HELD', f'{name} never reached its hold'

    def release(self):
        """Let go, and wait until the file really is free again."""
        if self.process.stdin.closed:
            return
        self.process.stdin.close()
        assert self.process.stdout.readline().strip() == 'DONE', 'the holder did not finish its operation'
        self.process.wait()
        self.process.stdout.close()


class Waits:
    """Replaces the wait on the reading thread: records what was asked for,
    waits for nothing, and lets the holder go at the chosen wait.

    `asked` are the sleeps; `timed_waits` every other wait with a time on it
    that this thread made on a `threading.Condition` - which is what a timed
    wait on an Event, a Queue, a Semaphore or a Future is underneath."""

    def __init__(self, monkeypatch, holder=None, release_at=None):
        self.thread = threading.current_thread()
        self.asked, self.opens, self.timed_waits = [], [], []
        self._releasing = False
        real_sleep, real_uniform, real_connect, real_condition_wait = (
            time.sleep, random.uniform, duckdb.connect, threading.Condition.wait)

        def mine():
            return threading.current_thread() is self.thread and not self._releasing

        def sleep(seconds):
            if not mine():
                return real_sleep(seconds)
            self.asked.append(seconds)
            if holder is not None and len(self.asked) == release_at:
                self._releasing = True
                try:
                    holder.release()
                finally:
                    self._releasing = False

        def connect(*args, **kwargs):
            if mine():
                self.opens.append(args[0] if args else None)
            return real_connect(*args, **kwargs)

        def condition_wait(condition, timeout=None):
            if mine() and timeout:
                self.timed_waits.append(timeout)
            return real_condition_wait(condition, timeout)

        monkeypatch.setattr(time, 'sleep', sleep)
        monkeypatch.setattr(random, 'uniform', lambda low, high: low if mine() else real_uniform(low, high))
        monkeypatch.setattr(duckdb, 'connect', connect)
        monkeypatch.setattr(threading.Condition, 'wait', condition_wait)


@pytest.fixture
def trading_database(tmp_path_factory):
    """mmr.duckdb with some order history, in a directory whose name says
    nothing about locks (the classification under test reads error text)."""
    path = str(tmp_path_factory.mktemp('data') / 'mmr.duckdb')
    store = EventStore(path)
    for index in range(3):
        store.append(TradingEvent(event_type=EventType.ORDER_SUBMITTED, timestamp=dt.datetime.now(),
                                  strategy_name='orb_amd', conid=4391, symbol='AMD', action='BUY',
                                  quantity=10.0 + index, price=160.0))
    return path


def _evaluate(gate):
    return gate.evaluate(Signal(source_name='orb_amd', action=Action.BUY, probability=0.8, risk=0.0),
                         open_order_count=2, daily_pnl=-120.0, portfolio_value=250_000.0, position_value=8_000.0)


# ── the risk gate's read, behind each real holder ────────────────────────────

@pytest.mark.parametrize('holder_name', sorted(HOLDERS))
@pytest.mark.parametrize('held_for', [1, 4, 9])
def test_the_gates_read_succeeds_as_soon_as_the_other_process_lets_go(trading_database, monkeypatch, holder_name,
                                                                    held_for):
    gate = RiskGate(RiskLimits(max_signals_per_hour=20), EventStore(trading_database))
    holder = Holder(holder_name, trading_database)
    try:
        waits = Waits(monkeypatch, holder, release_at=held_for)
        result = _evaluate(gate)
    finally:
        holder.release()

    assert result.approved and result.checks['order_rate'] == 'pass', result
    assert waits.asked == STORE_SCHEDULE[:held_for], 'the read did not wait exactly as long as the file was held'
    assert len(waits.opens) == held_for + 1


@pytest.mark.parametrize('holder_name', sorted(HOLDERS))
def test_today_an_order_path_read_behind_a_held_file_waits_out_the_backtest_sized_budget(
        trading_database, monkeypatch, holder_name):
    """PIN of today's figure (owner decision 20), not a requirement: one gate
    read has no deadline of its own. While the file stays held it tries 32
    times over 55.15 s (110.3 s with every jitter draw at its maximum) - on
    the trader's event loop - and then fails with the lock error, which no
    caller turns into a refusal the gate vocabulary knows (X05-D10, WP-24)."""
    gate = RiskGate(RiskLimits(), EventStore(trading_database))
    holder = Holder(holder_name, trading_database)
    try:
        waits = Waits(monkeypatch)
        with pytest.raises(duckdb.IOException, match='Could not set lock'):
            _evaluate(gate)
    finally:
        holder.release()

    assert len(waits.opens) == 32
    assert waits.asked == STORE_SCHEDULE and sum(waits.asked) == pytest.approx(55.15)


def test_today_with_a_turnover_cap_one_evaluation_reads_three_times(trading_database, monkeypatch):
    """PIN (X05-D09): the cap adds two reads per opening order - three waits of
    this kind, back to back, when the file is busy."""
    gate = RiskGate(RiskLimits(max_daily_open_notional=1_000_000.0), EventStore(trading_database))
    waits = Waits(monkeypatch)

    result = _evaluate(gate)

    assert result.approved and waits.asked == []
    assert len(waits.opens) == 3


# ── how long a holder holds ──────────────────────────────────────────────────

class Statements:
    """`duckdb.connect` for the code under test, recording every statement and
    whether any connection of this thread has the trading file at each wait.
    A wait is a sleep or a timed wait on a Condition (so on an Event, a Queue,
    a Semaphore, a Future): a hold written any of those ways is the same hold."""

    def __init__(self, monkeypatch):
        self.thread = threading.current_thread()
        self.log, self.holding = [], 0
        real_connect, real_sleep, real_condition_wait = duckdb.connect, time.sleep, threading.Condition.wait
        outer = self

        class Recorded:
            def __init__(self, connection, counts):
                self._connection, self._counts = connection, counts
                outer.holding += counts

            def execute(self, sql, *args, **kwargs):
                text = ' '.join(str(sql).split())
                result = self._connection.execute(sql, *args, **kwargs)
                outer.log.append(text)
                if text.startswith('ATTACH') and 'AS _src' in text:
                    outer.holding += 1
                if text == 'DETACH _src':
                    outer.holding -= 1
                return result

            def close(self):
                outer.holding -= self._counts
                outer.log.append('close')
                return self._connection.close()

            def __getattr__(self, name):
                return getattr(self._connection, name)

        def connect(*args, **kwargs):
            if threading.current_thread() is not self.thread:
                return real_connect(*args, **kwargs)
            in_memory = not args and not kwargs.get('database')
            return Recorded(real_connect(*args, **kwargs), 0 if in_memory else 1)

        def sleep(seconds):
            if threading.current_thread() is not self.thread:
                return real_sleep(seconds)
            self.log.append(('wait', seconds, 'HOLDING' if self.holding else 'not holding'))

        def condition_wait(condition, timeout=None):
            if threading.current_thread() is self.thread and timeout:
                self.log.append(('wait', timeout, 'HOLDING' if self.holding else 'not holding'))
            return real_condition_wait(condition, timeout)

        monkeypatch.setattr(duckdb, 'connect', connect)
        monkeypatch.setattr(time, 'sleep', sleep)
        monkeypatch.setattr(threading.Condition, 'wait', condition_wait)

    def waits(self):
        return [entry for entry in self.log if isinstance(entry, tuple)]

    def statements(self):
        return [entry for entry in self.log if isinstance(entry, str)]


def test_the_backup_holds_the_trading_database_for_its_copy_and_nothing_else(trading_database, monkeypatch,
                                                                         tmp_path):
    statements = Statements(monkeypatch)

    assert backup_database(trading_database, str(tmp_path / 'snapshot.duckdb')) > 0

    assert statements.waits() == [], 'a backup of a free database waited for something'
    made = statements.statements()
    attach = next(text for text in made if 'AS _src' in text)
    held = made[made.index(attach) + 1:made.index('DETACH _src')]
    assert [text.split(' ')[0] for text in held] == ['ATTACH', 'COPY', 'DETACH'], held
    assert held[1] == 'COPY FROM DATABASE _src TO _bak' and held[2] == 'DETACH _bak'
    assert 'READ_ONLY' in attach, 'the backup must not be able to write'
    assert statements.holding == 0


def test_a_backup_that_has_to_wait_for_a_writer_waits_without_holding_the_file(trading_database, monkeypatch,
                                                                            tmp_path):
    """Its own retry: every wait happens between attempts, with nothing attached."""
    statements = Statements(monkeypatch)
    collisions = iter(range(3))
    recorded_connect = duckdb.connect

    def connect(*args, **kwargs):
        connection = recorded_connect(*args, **kwargs)
        attach = connection.execute

        def execute(sql, *a, **k):
            if 'AS _src' in str(sql) and next(collisions, None) is not None:
                raise duckdb.IOException('IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held')
            return attach(sql, *a, **k)

        connection.execute = execute
        return connection

    monkeypatch.setattr(duckdb, 'connect', connect)
    monkeypatch.setattr(db_backup.random, 'random', lambda: 0.0)

    assert backup_database(trading_database, str(tmp_path / 'snapshot.duckdb')) > 0

    assert statements.waits() == [('wait', 0.1, 'not holding'), ('wait', 0.2, 'not holding'),
                                  ('wait', 0.4, 'not holding')]


def _backtest():
    return BacktestRecord(
        strategy_path='strategies/orb.py', class_name='OpeningRangeBreakout', conids=[4391], universe='',
        start_date=dt.datetime(2026, 1, 5), end_date=dt.datetime(2026, 6, 1), bar_size='1 min',
        initial_capital=100_000.0, fill_policy='next_open', slippage_bps=1.0, commission_per_share=0.005,
        total_trades=44, sharpe_ratio=1.03, trades_json='x' * 200_000, equity_curve_json='y' * 17_000)


def _research_writes(path):
    """What a sweep and a gauntlet run write, through the real stores."""
    store = BacktestStore(path)
    sweep_id = store.create_sweep(SweepRecord(name='nightly', manifest_yaml='sweeps: []', config_hash='abc',
                                              n_runs_planned=2))
    record = _backtest()
    record.sweep_id = sweep_id
    run_id = store.add(record)
    store.finalize_sweep(sweep_id, status='completed', n_runs_successful=1, n_runs_failed=0)
    assert store.get(run_id).total_trades == 44 and store.list(limit=5)
    gauntlet = GauntletStore(path)
    gauntlet.record(GauntletRecord(strategy_name='orb_amd', module_path='strategies/orb.py',
                                   class_name='OpeningRangeBreakout', code_hash='f' * 64, verdict='PASS'))
    assert gauntlet.has_pass('f' * 64, 'OpeningRangeBreakout')


def test_research_writes_hold_the_trading_database_only_while_they_work(trading_database, monkeypatch):
    """A sweep child persisting its row is in the file the gate reads. It may
    be there for its insert; it may not sit there."""
    statements = Statements(monkeypatch)

    _research_writes(trading_database)

    assert statements.waits() == [], 'a research store waited while it had the trading database open'
    opened = statements.log.count('BEGIN TRANSACTION')
    assert opened >= 6 and statements.log.count('COMMIT') == opened == statements.log.count('close')
    assert statements.holding == 0


def test_store_calls_of_the_trading_services_hold_the_file_only_while_they_work(trading_database, monkeypatch):
    statements = Statements(monkeypatch)
    store = EventStore(trading_database)
    gate = RiskGate(RiskLimits(max_daily_open_notional=1_000_000.0), store)

    assert _evaluate(gate).approved
    store.append(TradingEvent(event_type=EventType.ORDER_SUBMITTED, timestamp=dt.datetime.now(),
                              strategy_name='orb_amd', conid=4391, symbol='AMD', action='BUY', quantity=5.0,
                              price=161.0))

    assert statements.waits() == [] and statements.holding == 0


# ── an executor exit ─────────────────────────────────────────────────────────

@pytest.fixture
def holding(tmp_path_factory, monkeypatch):
    """A real AutoExecutor that owns 140 shares, on its own DuckDB file."""
    sdk = SnapshotSDK()
    executor, path = build_executor(tmp_path_factory.mktemp('data'), sdk, monkeypatch, protective_pct='0')
    open_owned(executor)
    emergency = []

    def emergency_close_position(**kwargs):
        emergency.append(kwargs)
        sdk.broker[CONID] -= kwargs['quantity']
        return FakeResult(obj=[1999])

    monkeypatch.setattr(sdk, 'emergency_close_position', emergency_close_position, raising=False)
    return executor, sdk, path, emergency


def _sell():
    return make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(seconds=30))


def test_an_exit_with_the_file_free_waits_for_nothing(holding, monkeypatch):
    executor, sdk, path, emergency = holding
    waits = Waits(monkeypatch)

    executor._process_signal(_sell())

    assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL']
    assert executor.state.open_position(OWNER, CONID) is None
    assert waits.asked == [] and waits.timed_waits == [] and emergency == []


@pytest.mark.parametrize('held_for', [1, 3, 8])
def test_an_exit_behind_a_held_file_goes_out_when_the_file_is_free_having_waited_only_for_it(
        holding, monkeypatch, held_for):
    """Between the SELL signal and the order nothing is waited for except the
    file: the waits are exactly the store's own, for as long as it was held."""
    executor, sdk, path, emergency = holding
    holder = Holder('any process with the file open', path)
    waited_before_the_order = []
    real_approve = sdk.approve
    try:
        waits = Waits(monkeypatch, holder, release_at=held_for)

        def approve(proposal_id, **kwargs):
            waited_before_the_order.append((list(waits.asked), list(waits.timed_waits)))
            return real_approve(proposal_id, **kwargs)

        monkeypatch.setattr(sdk, 'approve', approve)
        executor._process_signal(_sell())
    finally:
        holder.release()

    assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL'], 'the exit never reached the broker'
    assert waited_before_the_order == [(STORE_SCHEDULE[:held_for], [])]
    assert waits.asked == STORE_SCHEDULE[:held_for] and waits.timed_waits == []
    assert executor.state.open_position(OWNER, CONID) is None and emergency == []


def test_today_an_exit_behind_a_file_that_stays_held_waits_two_whole_budgets_before_its_emergency_path(
        holding, monkeypatch):
    """PIN of today's figure (X05-D32, owner decision 20), not a requirement:
    nothing cuts the wait short. Two reads each spend the whole 32-attempt
    budget - 110.3 s before jitter, up to 220.6 s - and only then is the
    journal-independent reduction sent."""
    executor, sdk, path, emergency = holding
    holder = Holder('any process with the file open', path)
    try:
        waits = Waits(monkeypatch)
        executor._process_signal(_sell())
    finally:
        holder.release()

    assert waits.asked == STORE_SCHEDULE * 2 and sum(waits.asked) == pytest.approx(110.3)
    assert len(waits.opens) == 64 and waits.timed_waits == []
    assert [(call['con_id'], call['quantity'], call['strategy_name']) for call in emergency] == [(CONID, 140, OWNER)]
    assert [call['action'] for call in sdk.propose_calls] == ['BUY'], 'no durable SELL can have been journaled'


def test_the_store_of_the_executor_is_the_same_retrying_connection(holding):
    """What the three tests above rest on: the executor's attribution goes
    through `DuckDBConnection`, so it shares the gate's schedule."""
    executor, _, path, _ = holding
    assert isinstance(executor.state.db, DuckDBConnection)
    assert executor.state.db.db_path == str(Path(path).resolve())
