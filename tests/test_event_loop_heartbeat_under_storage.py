"""The trader's event loop while ANOTHER PROCESS holds the trading database (G94, BUG-68).

``tests/test_no_storage_on_event_loop.py`` says which DuckDB calls run on the
event-loop thread. This file is what that costs, with nothing simulated: a real
second process takes the file the way the nightly backup and ``data compact`` do
(a read-only ATTACH) or the way an open shell or a hung command does (an
ordinary connection), and the real Trader evaluates an opening order through
the real risk gate on the real ``EventStore`` while a heartbeat task ticks on
the same loop.

Measured at a46ee8a (duckdb 2.0.1): a file held 2.5 s by a read-only attach ->
``RiskGate.evaluate`` took 2.6-2.7 s and the loop was stalled for as long; the
real backup of a 544 MB file -> 1.84 s; an exit queued behind the open was
answered only when the read returned.

This is the one file of the package that runs in real time: a second process
cannot be put on a virtual clock. The hold is 1.5 s and the bound half of it,
so the loop-gap xfails fail by a wide margin today (the loop stands still for
the hold and then for the store's backoff: 1.9 to 2.2 s here) and a fix has a
wide margin to pass in; the control - the same order with nobody holding the
file - is held to the same bound.

Two statements, and they do not flip together. That the LOOP keeps beating is
BUG-68: a read in a worker thread is enough. That an EXIT queued behind the
open is placed while the file is still held needs more - the open has to give
up on its history, or let go of the order lock, before the holder does - and is
the owner's decision 20. That test times nothing: the file is held until the
exit has been answered (or, today, until a timer lets go of it).
"""
import asyncio
import subprocess
import sys
import threading

import duckdb
import pytest

from order_lock_harness import LONG, SHORT, UNHELD, close_trader, heartbeat, storage_trader

BOOK = {LONG: 100, SHORT: -40, UNHELD: 0}

HOLD_S = 1.5
LONGEST_GAP_S = 0.75

# Runs in the second process. It imports duckdb and nothing of ours.
_HOLDER = r'''
import sys, time
import duckdb
path, how, hold = sys.argv[1], sys.argv[2], float(sys.argv[3])
deadline = time.monotonic() + 20
while True:
    try:
        if how == 'read-only attach':
            connection = duckdb.connect()
            connection.execute("ATTACH '" + path + "' AS held (READ_ONLY)")
        else:
            connection = duckdb.connect(path)
        break
    except duckdb.IOException:
        if time.monotonic() > deadline:
            raise
        time.sleep(0.02)
print('HELD', flush=True)
if hold:
    time.sleep(hold)
else:
    sys.stdin.readline()
connection.close()
print('RELEASED', flush=True)
'''

HOLDERS = [
    pytest.param('read-only attach', id='a read-only attach, as the backup and compaction take it'),
    pytest.param('connection', id='an ordinary connection, as a shell or a hung command holds it'),
]


class _Holder:
    """Another process holding ``path``: for ``hold`` seconds, or until it is told to let go."""

    def __init__(self, path, how, hold=0.0):
        self.process = subprocess.Popen(
            [sys.executable, '-c', _HOLDER, path, how, str(hold)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self._telling = threading.Lock()
        self._told = False

    def wait_until_held(self):
        assert self.process.stdout.readline().strip() == 'HELD'

    def let_go(self):
        """Tell the holder to release the file. From any thread, any number of times."""
        with self._telling:
            if self._told:
                return
            self._told = True
            if self.process.poll() is None:
                try:
                    self.process.stdin.write('\n')
                    self.process.stdin.flush()
                except (BrokenPipeError, ValueError):
                    pass

    def release(self):
        self.let_go()
        self.process.wait(timeout=20)
        self.process.stdin.close()
        self.process.stdout.close()


def _held_by_someone_else(path) -> bool:
    try:
        duckdb.connect(path).close()
    except duckdb.IOException as ex:
        assert 'lock' in str(ex).lower(), ex
        return True
    return False


async def _open(trader):
    """BUY 40 of the unheld instrument on the approve path: the gate reads the order history."""
    return await trader.place_expressive_order(UNHELD, 'BUY', 40, {'order_type': 'MARKET'})


async def _longest_gap_during(operation) -> float:
    gaps: list = []
    beat = asyncio.ensure_future(heartbeat(gaps))
    try:
        await asyncio.sleep(0.05)
        gaps.clear()
        await operation()
        await asyncio.sleep(0.05)          # let the heartbeat record the gap it has just lived through
    finally:
        beat.cancel()
    return max(gaps)


# --------------------------------------------------------------------------- controls

@pytest.mark.parametrize('how', HOLDERS)
def test_a_file_held_by_another_process_cannot_be_opened_until_it_lets_go(tmp_path, how):
    """What "holds the file" means, and that the holder used below really does it."""
    path = str(tmp_path / 'held.duckdb')
    duckdb.connect(path).close()
    assert not _held_by_someone_else(path)
    holder = _Holder(path, how)
    try:
        holder.wait_until_held()
        assert _held_by_someone_else(path)
    finally:
        holder.release()
    assert not _held_by_someone_else(path)


@pytest.mark.asyncio
async def test_with_nobody_holding_the_file_an_open_leaves_the_loop_beating(tmp_path):
    trader = storage_trader(tmp_path, BOOK)
    try:
        async def operation():
            result = await _open(trader)
            assert result.is_success(), result.error

        assert await _longest_gap_during(operation) < LONGEST_GAP_S
    finally:
        close_trader(trader)


# --------------------------------------------------------------------------- BUG-68

_BUG_68 = ('BUG-68: the risk gate reads the order history from DuckDB on trader_service\'s event loop, '
           'inside the account order lock. While another process holds the file the loop is stalled for the '
           'hold plus the retry backoff. Measured: a 2.5 s read-only attach -> evaluate 2.6-2.7 s and an '
           'event-loop gap as long; the real backup of a 544 MB file -> 1.84 s')


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=_BUG_68)
@pytest.mark.asyncio
@pytest.mark.parametrize('how', HOLDERS)
async def test_the_loop_keeps_beating_while_another_process_holds_the_file(tmp_path, how):
    trader = storage_trader(tmp_path, BOOK)
    holder = _Holder(trader.duckdb_path, how, hold=HOLD_S)
    try:
        await asyncio.to_thread(holder.wait_until_held)

        async def operation():
            await _open(trader)

        gap = await _longest_gap_during(operation)
        assert gap < LONGEST_GAP_S, f'the event loop stood still for {gap:.2f} s'
    finally:
        holder.release()
        close_trader(trader)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'decision needed: 20 - an exit queued behind an opening order waits for that order\'s history read. Today '
    'the read is the loop stall of BUG-68 (measured: a 1.0 s read -> the exit queued behind the open answered '
    'at 1.03 s). Taking the read off the loop does not by itself change this while the order lock is held '
    'across the read: measured with the gate evaluated in a worker thread, the loop keeps beating and these '
    'two cases still fail. They pass once the open gives up on its history, or lets go of the order lock, '
    f'while the file is still held - here inside {HOLD_S:g} s'))
@pytest.mark.asyncio
@pytest.mark.parametrize('how', HOLDERS)
async def test_an_exit_is_placed_while_another_process_still_holds_the_file(tmp_path, how):
    """The file is held until this test lets it go: as soon as the exit has
    been answered, or - because today nothing on this loop runs until the read
    returns - after ``HOLD_S`` at the latest, from a timer thread. So whether
    the file was still held when the exit reached the broker does not depend
    on how fast this machine is; only how long today's failure takes does.

    The exit has a wait of its own on the same file: its submission audit is
    delivered to the event store before it is sent, and gives up after
    ``AUDIT_TIMEOUT_S`` (5 s, a bound of the census in
    ``tests/test_placement_await_budget.py``) when the store cannot be
    written. That wait is shortened here, so that what stands between the exit
    and the broker is the open ahead of it and nothing else."""
    trader = storage_trader(tmp_path, BOOK)
    trader.executioner._audit_timeout = 0.25
    holder = _Holder(trader.duckdb_path, how)
    at_the_latest = threading.Timer(HOLD_S, holder.let_go)
    still_held_when_the_exit_reached_the_broker = []
    place = trader.client.subscribe_place_order.side_effect

    async def watching(contract, order):
        if contract.conId == SHORT.conId:
            still_held_when_the_exit_reached_the_broker.append(_held_by_someone_else(trader.duckdb_path))
        return await place(contract, order)

    trader.client.subscribe_place_order.side_effect = watching
    try:
        await asyncio.to_thread(holder.wait_until_held)
        at_the_latest.start()
        opening = asyncio.ensure_future(_open(trader))
        await asyncio.sleep(0)             # the open is first in the queue for the order lock
        cover = await trader.place_expressive_order(SHORT, 'BUY', 40, {'order_type': 'MARKET'})
        holder.let_go()
        await opening
        assert cover.is_success(), cover.error
        assert still_held_when_the_exit_reached_the_broker == [True], (
            'the exit reached the broker only after the other process had let go of the database')
    finally:
        at_the_latest.cancel()
        holder.release()
        close_trader(trader)
