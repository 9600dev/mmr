"""What the service knows of the day's currency trades, in a small file beside the trading database, for its next start.

IBKR keeps the amount of a currency trade in its daily figure for an hour and longer (``trader/trading/currency_day.py``).
A service that was started again in that time had seen no trade and judged IBKR's figure as it stood: after a purchase no
opening was allowed, after a sale the account could have lost that much more than the limit.

Nothing rests on the file. What it says is held against what IBKR tells, as after a lost connection, and a file that is not
there, not to be read, of another account or of the day before is no file: IBKR's figure is judged. It is written on a
worker thread of the event loop, the newest state and one write at a time; no order waits for it. It is no part of a backup:
a day that comes back with a restored database is not today's.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import time
from typing import Any, Optional

from trader.trading import currency_day
from trader.trading.currency_day import Day, Entry, Since, Trade


def path_of(duckdb_path: str) -> str:
    return os.path.realpath(os.path.expanduser(duckdb_path)) + '.currency_day.json'


def _number(value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not currency_day.readable(float(value)):
        raise ValueError(f'{value!r} is no number')
    return float(value)


def _maybe(value: Any) -> Optional[float]:
    return None if value is None else _number(value)


def as_text(account: str, day: Day, now: float, written: float) -> str:
    """``now`` on the clock of ``day``, ``written`` on the wall's: the clock of the next process is another one."""
    return json.dumps({'account': account, 'written': written, 'clock': now, 'realized': day.realized, 'base': day.base, 'awaited': day.awaited,
                       'standing': day.standing, 'since': day.since}, allow_nan=False)


def from_text(text: str, account: str, now: float, read: float) -> Day:
    """The day, on the clock of this process. ``NONE``: of another account, or too old. Raises on what is no such text."""
    said = json.loads(text)
    age = read - _number(said['written'])
    if said['account'] != account or not 0.0 <= age < currency_day.A_DAY_S:
        return currency_day.NONE
    ahead, since = now - _number(said['clock']) - age, said['since']
    return currency_day.recalled(
        _maybe(said['realized']), _maybe(said['base']),
        tuple(Trade(_number(amount), _number(at) + ahead) for amount, at in said['awaited']),
        tuple(Entry(_number(amount), _number(at) + ahead, _number(of)) for amount, at, of in said['standing']),
        None if since is None else Since(figure=_number(since[0]), worth=_number(since[1]), at=_number(since[2]) + ahead))


class CurrencyDayFile:
    """``keep`` neither waits nor raises; what could not be written is written with the next change of the day."""

    def __init__(self, duckdb_path: str):
        self.path = path_of(duckdb_path)
        self.lock = threading.Lock()
        self.kept = currency_day.NONE                        # what was handed over last
        self.waiting: Optional[str] = None
        self.writing = False
        self.said = 0.0

    def keep(self, account: str, day: Day, now: float) -> None:
        if not currency_day.told_anew(self.kept, day):
            return
        self.kept = day
        with self.lock:
            self.waiting = as_text(account, day, now, time.time())
            if self.writing:
                return                                       # the one that writes takes it along
            self.writing = True
        try:
            asyncio.get_running_loop().run_in_executor(None, self._write)
        except RuntimeError:                                 # no loop
            self._write()

    def _write(self) -> None:
        while True:
            with self.lock:
                text, self.waiting = self.waiting, None
                if text is None:
                    self.writing = False
                    return
            try:
                with open(self.path + '.new', 'w', encoding='utf-8') as file:
                    file.write(text)
                os.replace(self.path + '.new', self.path)
            except OSError as ex:
                self.kept = currency_day.NONE
                if not self.said or time.monotonic() - self.said > 600:
                    self.said = time.monotonic()
                    logging.warning("the day's currency trades cannot be written down (%s: %s): after a restart of this service today IBKR's daily figure is judged as it "
                                    'stands, with their amounts in it', type(ex).__name__, ex)

    def read(self, account: str, now: float) -> Day:
        """What the last process knew. Never raises."""
        try:
            with open(self.path, encoding='utf-8') as file:
                return from_text(file.read(), account, now, time.time())
        except FileNotFoundError:
            return currency_day.NONE
        except Exception as ex:                              # noqa: BLE001 - whatever is wrong with it, it is no file then
            logging.warning("what was known of the day's currency trades before this start cannot be read (%s: %s): IBKR's daily figure is judged as it stands", type(ex).__name__, ex)
            return currency_day.NONE
