"""The file that `mmr triggers` reads signals from (trader/data/signal_log.py), and that the strategy service writes."""

import datetime as dt
import json
import sqlite3
import threading
import time
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from trader.data import signal_log
from trader.data.event_store import EventType, TradingEvent
from trader.data.signal_log import KEPT_DAYS, SignalLog, path_of
from trader.strategy.strategy_runtime import StrategyRuntime


def _signal(symbol='GLD', at=None):
    return TradingEvent(EventType.SIGNAL, at or dt.datetime.now(), 'orb_gld', conid=77, symbol=symbol, action='BUY', price=12.5, signal_probability=0.8)


def _rows(path, what='payload'):
    with sqlite3.connect(path_of(path)) as db:
        return [row[0] for row in db.execute(f'SELECT {what} FROM signals ORDER BY id')]


def _symbols(path):
    return [json.loads(row).get('symbol') for row in _rows(path)]


def _soon(what):
    until = time.time() + 10
    while time.time() < until:
        try:
            if what():
                return True
        except sqlite3.Error:
            pass
        time.sleep(0.02)
    return False


@pytest.fixture
def path(tmp_path):
    return str(tmp_path / 'mmr.duckdb')


def test_a_signal_is_what_the_order_journal_makes_of_an_event(path):
    log = SignalLog(path).start()
    log.put(_signal(at=dt.datetime(2026, 12, 23, 11, 0)))
    log.close()
    said = json.loads(_rows(path)[0])
    with sqlite3.connect(path_of(path)) as db:
        assert db.execute('PRAGMA journal_mode').fetchone()[0] == 'wal'                      # a reader holds up no writer
    assert (said['event_type'], said['timestamp'], said['strategy_name'], said['conid'], said['signal_probability']) == ('SIGNAL', '2026-12-23T11:00:00', 'orb_gld', 77, 0.8)


def test_the_file_says_up_to_when_it_is_complete(path, monkeypatch):
    """Without a signal too, for "none came" is a statement about time; and not while it cannot be written."""
    monkeypatch.setattr(signal_log, 'BEAT_S', 0.05)

    def up_to():
        with sqlite3.connect(path_of(path)) as db:
            return db.execute('SELECT up_to FROM complete').fetchone()[0]
    log = SignalLog(path).start()
    assert _soon(up_to)
    first = up_to()
    assert _soon(lambda: up_to() > first)
    held = sqlite3.connect(path_of(path), isolation_level=None)
    held.execute('BEGIN IMMEDIATE')
    log.put(_signal('LATE'))
    time.sleep(0.3)
    stands = up_to()
    time.sleep(0.5)
    assert up_to() == stands and _symbols(path) == []
    held.execute('ROLLBACK')
    assert _soon(lambda: _symbols(path) == ['LATE'] and up_to() > stands)                    # it was kept, and is written when it can be
    log.close()


def test_what_is_older_than_a_trigger_can_be_goes_while_it_runs_and_no_number_comes_again(path):
    log = SignalLog(path).start()
    log.put(_signal('OLD', dt.datetime.now() - dt.timedelta(days=KEPT_DAYS + 1)))
    assert _soon(lambda: log.pruned) and KEPT_DAYS > 90
    log.pruned -= 90_000                                                                       # a day later
    log.put(_signal('NEW'))
    assert _soon(lambda: _symbols(path) == ['NEW']) and _rows(path, 'id') == [2]
    log.close()


def test_a_file_that_cannot_be_written_holds_up_nothing_and_grows_nothing(tmp_path, monkeypatch, caplog):
    """A thousand signals waited in memory, without a bound, inside the strategy service; what was lost was lost in silence."""
    monkeypatch.setattr(signal_log, 'MOST_WAITING', 10)
    place = tmp_path / 'not-yet'
    log = SignalLog(str(place / 'mmr.duckdb')).start()
    began = time.perf_counter()
    for number in range(1000):
        log.put(_signal(f'S{number}'))
    assert time.perf_counter() - began < 1.0 and len(log.waiting) == 10 and _soon(lambda: 'no trigger on them fires' in caplog.text)
    place.mkdir()
    assert _soon(lambda: len(_rows(str(place / 'mmr.duckdb'))) == 11)
    assert json.loads(_rows(str(place / 'mmr.duckdb'))[-1]) == {'event_type': 'LOST', 'count': 990}
    log.close()


def test_the_strategy_service_writes_it_beside_its_other_record(path):
    """`trading_events` may be busy for a minute: the signal is in this file at once all the same, and the loop waits for neither."""
    busy, tasks = threading.Event(), []
    runtime = StrategyRuntime.__new__(StrategyRuntime)
    runtime._signal_log = SignalLog(path).start()
    runtime._loop = SimpleNamespace(create_task=lambda job: tasks.append(job) or MagicMock())
    runtime.event_store = SimpleNamespace(append=lambda _: busy.wait(10))
    began = time.perf_counter()
    runtime._queue_signal_audit(_signal())
    assert time.perf_counter() - began < 0.5 and _soon(lambda: _symbols(path) == ['GLD'])
    runtime._signal_log.close()
    for job in tasks:
        job.close()


def test_a_service_without_the_file_records_as_before():
    runtime = StrategyRuntime.__new__(StrategyRuntime)
    tasks = []
    runtime._loop = SimpleNamespace(create_task=lambda job: tasks.append(job) or MagicMock())
    runtime._queue_signal_audit(_signal())
    assert len(tasks) == 1
    tasks[0].close()
