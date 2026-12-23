"""Every signal of a strategy as it was emitted, in a small file of its own beside the trading database.

``trading_events`` has them too, for reports. That is a DuckDB file, which one process at a time can
open: whoever reads it once a second makes an exit wait that has to write its audit row first. This
one is SQLite in WAL mode, where a reader never holds up a writer. The trigger service reads it; the
events of orders it reads from the order journal, which is of the same kind.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import sqlite3
from dataclasses import asdict
from typing import Any

KEPT_DAYS = 30


def path_of(duckdb_path: str) -> str:
    return os.path.realpath(os.path.expanduser(duckdb_path)) + '.signals.sqlite3'


class SignalLog:
    """One writer, on one thread at a time."""

    def __init__(self, duckdb_path: str):
        self.db = sqlite3.connect(path_of(duckdb_path), isolation_level=None, check_same_thread=False, timeout=2.0)
        self.db.execute('PRAGMA journal_mode=WAL')
        self.db.execute('PRAGMA synchronous=NORMAL')
        self.db.execute('CREATE TABLE IF NOT EXISTS signals (id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, payload TEXT NOT NULL)')
        self.db.execute('DELETE FROM signals WHERE at < ?', [(dt.datetime.now() - dt.timedelta(days=KEPT_DAYS)).isoformat()])

    def append(self, event: Any) -> None:
        """``event``: a ``TradingEvent``, written as the order journal writes one."""
        at = event.timestamp.isoformat()
        self.db.execute('INSERT INTO signals (at, payload) VALUES (?, ?)', [
            at, json.dumps({**asdict(event), 'event_type': event.event_type.value, 'timestamp': at})])

    def close(self) -> None:
        self.db.close()
