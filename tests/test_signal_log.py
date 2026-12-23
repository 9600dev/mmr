"""The file that `mmr triggers` reads signals from (trader/data/signal_log.py), and that the strategy service writes."""

import datetime as dt
import json
import sqlite3
import threading
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

from trader.data.event_store import EventType, TradingEvent
from trader.data.signal_log import KEPT_DAYS, SignalLog, path_of
from trader.strategy.strategy_runtime import StrategyRuntime


def _signal(symbol='GLD', at=None):
    return TradingEvent(EventType.SIGNAL, at or dt.datetime.now(), 'orb_gld', conid=77, symbol=symbol, action='BUY', price=12.5, signal_probability=0.8)


def _symbols(path):
    with sqlite3.connect(path_of(path)) as db:
        return [json.loads(row[0])['symbol'] for row in db.execute('SELECT payload FROM signals ORDER BY id')]


def test_a_signal_is_what_the_order_journal_makes_of_an_event(tmp_path):
    path = str(tmp_path / 'mmr.duckdb')
    log = SignalLog(path)
    log.append(_signal(at=dt.datetime(2026, 12, 23, 11, 0)))
    with sqlite3.connect(path_of(path)) as db:
        assert db.execute('PRAGMA journal_mode').fetchone()[0] == 'wal'                      # a reader holds up no writer
        said = json.loads(db.execute('SELECT payload FROM signals').fetchone()[0])
    assert (said['event_type'], said['timestamp'], said['strategy_name'], said['conid'], said['signal_probability']) == ('SIGNAL', '2026-12-23T11:00:00', 'orb_gld', 77, 0.8)
    log.close()


def test_what_is_older_than_a_month_goes_and_no_number_comes_again(tmp_path):
    path = str(tmp_path / 'mmr.duckdb')
    log = SignalLog(path)
    log.append(_signal('OLD', dt.datetime.now() - dt.timedelta(days=KEPT_DAYS + 1)))
    log.close()
    log = SignalLog(path)
    log.append(_signal('NEW'))
    assert _symbols(path) == ['NEW'] and log.db.execute('SELECT id FROM signals').fetchone()[0] == 2
    log.close()


def _runtime(path):
    runtime = StrategyRuntime.__new__(StrategyRuntime)
    runtime.duckdb_path = path
    return runtime


def test_the_strategy_service_writes_it_on_a_thread_of_its_own(tmp_path):
    """`trading_events` may be busy for a minute: the signal is in this file at once all the same, and the loop waits for neither."""
    path, busy = str(tmp_path / 'mmr.duckdb'), threading.Event()
    runtime = _runtime(path)
    tasks = []
    runtime._loop = SimpleNamespace(create_task=lambda job: tasks.append(job) or MagicMock())
    runtime.event_store = SimpleNamespace(append=lambda _: busy.wait(10))
    began = time.perf_counter()
    runtime._queue_signal_audit(_signal())
    assert time.perf_counter() - began < 0.5
    runtime._signal_log_worker.shutdown(wait=True)
    assert _symbols(path) == ['GLD']
    for job in tasks:
        job.close()


def test_a_signal_that_cannot_be_written_harms_nothing(tmp_path, caplog):
    runtime = _runtime(str(tmp_path / 'no' / 'such' / 'place' / 'mmr.duckdb'))
    runtime._log_signal(_signal())
    runtime._signal_log_worker.shutdown(wait=True)
    assert 'no trigger on it fires' in caplog.text
