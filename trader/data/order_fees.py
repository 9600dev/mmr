"""What IBKR charged for each execution, in a small file of its own beside the trading database.

IBKR reports it a moment after the fill, and once more for every execution of the day when a client connects. ib_async
puts it on the ``Fill`` that the trader holds anyway: nothing has to be asked for, and no handler stands in the way of an
order. ``sweep`` looks through those fills on every pulse and before every answer, and writes down what is new.

Nothing of an order rests on it. It is a file apart because ``trading_events`` is a DuckDB file, which an exit has to
write before it is sent; this one is SQLite in WAL mode, and it is written on a worker thread, one write at a time.

A fee is in the currency that IBKR charges it in, which is not always that of the instrument: on an account in CAD a
sale of AUDUSD was charged 2.8684 CAD (2026-12-27).
"""

from __future__ import annotations

import asyncio
import logging
import os
import sqlite3
import threading
import time
from contextlib import closing
from typing import Any, Dict, Iterable, List, NamedTuple, Optional, Tuple

from trader.common.ib_compat import num_or_none

KEPT_DAYS = 800                      # longer than two tax years
_TABLE = ('CREATE TABLE IF NOT EXISTS fees (execution TEXT PRIMARY KEY, revision INTEGER NOT NULL, account TEXT NOT NULL, client_id INTEGER NOT NULL, order_id INTEGER NOT NULL, '
          'perm_id INTEGER NOT NULL, con_id INTEGER NOT NULL, quantity REAL NOT NULL, fee REAL NOT NULL, currency TEXT NOT NULL, epoch REAL NOT NULL)')


class Fee(NamedTuple):
    execution: str                   # without its last part, which counts the corrections of one execution
    revision: int
    account: str
    client_id: int
    order_id: int
    perm_id: int
    con_id: int
    quantity: float
    fee: float
    currency: str
    epoch: float


def path_of(duckdb_path: str) -> str:
    return os.path.realpath(os.path.expanduser(duckdb_path)) + '.fees.sqlite3'


def fee_of(fill: Any) -> Optional[Fee]:
    """None: IBKR has not said yet what it charges for this one, or it is no execution of an order."""
    execution, report = getattr(fill, 'execution', None), getattr(fill, 'commissionReport', None)
    number, currency = str(getattr(report, 'execId', '') or ''), str(getattr(report, 'currency', '') or '')
    fee, quantity = num_or_none(getattr(report, 'commissionAndFees', None)), num_or_none(getattr(execution, 'shares', None))
    if not number or not currency or fee is None or not quantity or number != str(getattr(execution, 'execId', '')):
        return None                  # a report is there from the start, and empty
    of_one, _, revision = number.rpartition('.')
    at = getattr(fill, 'time', None) or getattr(execution, 'time', None)
    epoch = at.timestamp() if hasattr(at, 'timestamp') else time.time()
    return Fee(of_one or number, int(revision) if of_one and revision.isdigit() else 0, str(getattr(execution, 'acctNumber', '') or ''), int(getattr(execution, 'clientId', 0) or 0),
               int(getattr(execution, 'orderId', 0) or 0), int(getattr(execution, 'permId', 0) or 0), int(getattr(getattr(fill, 'contract', None), 'conId', 0) or 0), quantity, fee, currency, epoch)


def _newest(rows: Iterable[Fee]) -> Dict[str, Fee]:
    said: Dict[str, Fee] = {}
    for row in rows:
        if row.execution not in said or row.revision >= said[row.execution].revision:
            said[row.execution] = row
    return said


class OrderFees:
    """``sweep`` neither waits nor raises, and what could not be written is found again by the next one."""

    def __init__(self, duckdb_path: str):
        self.path = path_of(duckdb_path)
        self.written: Dict[str, Tuple[int, float]] = {}
        self.lock = threading.Lock()                         # one at a time, a reader or a writer: nobody but this process has the file
        self.said = 0.0
        self.writing = False                                 # from the moment a write is handed over until it has ended

    def sweep(self, fills: Iterable[Any]) -> List[Fee]:
        """Those that IBKR has reported, and the new ones on their way to the file."""
        rows = list(_newest(filter(None, map(self._read, fills))).values())
        new = [row for row in rows if self.written.get(row.execution) != (row.revision, row.fee)]
        if new and not self.writing:
            self._hand_over(new)
        return rows

    def _hand_over(self, rows: List[Fee]) -> None:
        """To a worker thread of the event loop, which knows of its work and ends after it (the trader sweeps on its loop)."""
        self.writing = True
        try:
            asyncio.get_running_loop().run_in_executor(None, self._write, rows)
        except Exception:                                    # noqa: BLE001 - no loop, or one that is ending: the next sweep finds them again
            self.writing = False

    @staticmethod
    def _read(fill: Any) -> Optional[Fee]:
        try:
            return fee_of(fill)
        except Exception as ex:                              # noqa: BLE001 - one that cannot be read keeps no other from being kept
            logging.debug('the fee of a fill cannot be read (%s: %s)', type(ex).__name__, ex)
            return None

    def _write(self, rows: List[Fee]) -> None:
        try:
            self._put(rows)
        finally:
            self.writing = False

    def _put(self, rows: List[Fee]) -> None:
        with self.lock:
            try:
                with closing(self._open()) as db:
                    db.execute('BEGIN IMMEDIATE')
                    # A correction takes the place of what it corrects, and never the other way round.
                    db.executemany(f'INSERT INTO fees VALUES ({", ".join("?" * len(Fee._fields))}) ON CONFLICT (execution) DO UPDATE SET revision = excluded.revision, quantity = excluded.quantity, '
                                   'fee = excluded.fee, currency = excluded.currency, epoch = excluded.epoch WHERE excluded.revision >= fees.revision', rows)
                    db.execute('DELETE FROM fees WHERE epoch < ?', [time.time() - KEPT_DAYS * 86400])
                    db.execute('COMMIT')
                self.written.update({row.execution: (row.revision, row.fee) for row in rows})
            except Exception as ex:                          # noqa: BLE001
                if not self.said or time.monotonic() - self.said > 600:
                    self.said = time.monotonic()
                    logging.warning('what IBKR charged cannot be written down (%s: %s); it is tried again, and nothing of an order waits for it', type(ex).__name__, ex)

    def _open(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, isolation_level=None, timeout=5.0)
        db.execute('PRAGMA journal_mode=WAL')
        db.execute(_TABLE)
        return db

    def of(self, order_ids: Iterable[int], account: str, client_id: int, now: Iterable[Fee] = ()) -> Dict[int, Dict[str, Any]]:
        """By order: what was charged for how much of it. ``now``: what ``sweep`` has just found, which may not be in the file yet.

        An order number is one of a client: another program on the account may have used the same."""
        wanted = {int(each) for each in order_ids}
        rows: List[Fee] = []
        if wanted:
            # After a writer that has begun, and not beside it: a file that is just being made is locked for everybody.
            with self.lock, closing(self._open()) as db:
                rows = [Fee(*row) for row in db.execute(f'SELECT * FROM fees WHERE order_id IN ({", ".join("?" * len(wanted))})', sorted(wanted))]
        said: Dict[int, Dict[str, Any]] = {}
        for row in _newest([*rows, *now]).values():
            if row.order_id in wanted and (row.account, row.client_id) == (account, client_id):
                one = said.setdefault(row.order_id, {'quantity': 0.0, 'fees': {}, 'con_id': row.con_id})
                one['quantity'] += row.quantity
                one['fees'][row.currency] = round(one['fees'].get(row.currency, 0.0) + row.fee, 6)
        return said
