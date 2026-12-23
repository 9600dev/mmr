"""Every signal of a strategy as it was emitted, in a small file of its own beside the trading database.

``trading_events`` has them too, for reports. That is a DuckDB file, which one process at a time can
open: whoever reads it once a second makes an exit wait that has to write its audit row first. This
one is SQLite in WAL mode, where a reader never holds up a writer. The trigger service reads it; the
events of orders it reads from the order journal, which is of the same kind.

The file says up to when it is COMPLETE. "No signal came" is a statement about time, and a reader can
make it only up to there: not while the strategy service is down, or its disk is full.
"""

from __future__ import annotations

import collections
import datetime as dt
import json
import logging
import os
import sqlite3
import threading
import time
from dataclasses import asdict
from typing import Any, Deque, List, Optional

KEPT_DAYS = 100                      # longer than a trigger lives (90 days)
MOST_WAITING = 1000
BEAT_S = 5.0                         # how often it says that it is complete when there is nothing to write
LOST = 'LOST'                        # a row that says how many signals before it are not in the file


def path_of(duckdb_path: str) -> str:
    return os.path.realpath(os.path.expanduser(duckdb_path)) + '.signals.sqlite3'


class SignalLog:
    """``put`` neither waits nor raises: the strategy service has better things to do. What cannot be written now is
    kept and tried again, up to ``MOST_WAITING``; what is lost beyond that is counted, and the file says so.
    Nothing is written before ``start``: who only makes one (a connection that failed and is tried again) leaves no thread."""

    def __init__(self, duckdb_path: str):
        self.path = path_of(duckdb_path)
        self.waiting: Deque[tuple] = collections.deque()
        self.lost, self.ended = 0, False
        self.changed = threading.Condition()
        self.db: Optional[sqlite3.Connection] = None
        self.pruned = self.said = 0.0
        self.thread = threading.Thread(target=self._keep_writing, name='signal-log', daemon=True)

    def start(self) -> 'SignalLog':
        self.thread.start()
        return self

    def put(self, event: Any) -> None:
        """``event``: a ``TradingEvent``, written as the order journal writes one."""
        with self.changed:
            if len(self.waiting) >= MOST_WAITING:
                self.lost += 1
            else:
                try:
                    at = event.timestamp.isoformat()
                    self.waiting.append((at, json.dumps({**asdict(event), 'event_type': event.event_type.value, 'timestamp': at})))
                except (TypeError, ValueError, AttributeError) as ex:
                    self.lost += 1
                    logging.error('a signal cannot be written down (%s: %s): %s', type(ex).__name__, ex, event)
            self.changed.notify()

    def close(self) -> None:
        with self.changed:
            self.ended = True
            self.changed.notify()
        if self.thread.ident is not None:
            self.thread.join(timeout=3.0)

    def _keep_writing(self) -> None:
        while True:
            with self.changed:
                if not self.waiting and not self.lost and not self.ended:
                    self.changed.wait(BEAT_S)
                now, rows, lost, ended = time.time(), list(self.waiting), self.lost, self.ended
            try:
                self._write(now, rows, lost)
                with self.changed:
                    for _ in rows:
                        self.waiting.popleft()
                    self.lost -= lost
            except Exception as ex:
                if time.monotonic() - self.said > 60 or not self.said:
                    self.said = time.monotonic()
                    logging.error('the signal log cannot be written (%s: %s): %s signal(s) wait, and no trigger on them fires; said once a minute',
                                  type(ex).__name__, ex, len(rows))
                if self.db is not None:
                    self.db.close()                          # what was begun is undone with it
                    self.db = None
                if not ended:
                    time.sleep(1.0)
            if ended:
                break
        if self.db is not None:
            self.db.close()

    def _write(self, now: float, rows: List[tuple], lost: int) -> None:
        if self.db is None:
            self.db = sqlite3.connect(self.path, isolation_level=None, check_same_thread=False, timeout=2.0)
            self.db.execute('PRAGMA journal_mode=WAL')
            self.db.execute('PRAGMA synchronous=NORMAL')
            self.db.execute('CREATE TABLE IF NOT EXISTS signals (id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, payload TEXT NOT NULL)')
            self.db.execute('CREATE TABLE IF NOT EXISTS complete (one INTEGER PRIMARY KEY CHECK (one = 1), up_to REAL NOT NULL)')
        self.db.execute('BEGIN IMMEDIATE')
        if lost:
            rows = [*rows, (dt.datetime.now().isoformat(), json.dumps({'event_type': LOST, 'count': lost}))]
        self.db.executemany('INSERT INTO signals (at, payload) VALUES (?, ?)', rows)
        self.db.execute('INSERT OR REPLACE INTO complete VALUES (1, ?)', [now])
        if now - self.pruned > 86400:
            self.db.execute('DELETE FROM signals WHERE at < ?', [(dt.datetime.now() - dt.timedelta(days=KEPT_DAYS)).isoformat()])
            self.pruned = now
        self.db.execute('COMMIT')
