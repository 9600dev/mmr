"""The trader's event loop while ANOTHER PROCESS holds the trading database (G94, BUG-68).

``tests/test_no_storage_on_event_loop.py`` says which DuckDB calls run on the
event-loop thread. This file is what that costs, with nothing simulated: a real
second process takes the file the way the nightly backup and ``data compact`` do
(a read-only ATTACH) or the way an open shell or a hung command does (an
ordinary connection), and the real Trader evaluates an opening order through
the real risk gate on the real ``EventStore`` while a heartbeat task ticks on
the same loop.

Measured at bb94882 (duckdb 2.0.1): a file held 2.5 s by a read-only attach ->
``RiskGate.evaluate`` took 2.6-2.7 s and the loop was stalled for as long; the
real backup of a 544 MB file -> 1.84 s; an exit queued behind the open was
answered only when the read returned.

This is the one file of the package that runs in real time: a second process
cannot be put on a virtual clock. The hold is 1.5 s - counted from the moment
the gate BEGINS to read, so that it is the same on a slow machine - and the
bound half of it, so the loop-gap xfails fail by a wide margin today (the loop
stands still for the hold and then for the store's backoff: 1.9 to 2.2 s here)
and a fix has a wide margin to pass in; the control - the same order with
nobody holding the file - is held to the same bound.

Two statements, and both hold since owner decision 16a was built (fix unit
D43; they were strict xfails until then). That the LOOP keeps beating is
BUG-68: a read in a worker thread is enough. That an EXIT queued behind the
open is placed while the file is still held needs more - the open has to give
up on its history, or let go of the order lock, before the holder does: the
gate's deadline for a history read, after which the open is refused. That
test times nothing: the file is held until the exit has been answered (or
until a timer lets go of it). Its control:
with nothing ahead of it, an exit is at the broker while the file is still
held - an exit does not wait for the database, only for its own submission
audit to give up on it (five seconds by default).

The last test is the same statement behind an open on the DIRECT path
(``mmr buy``), which has one more thing to let go of: that path writes a
RISK_GATE_REJECTED row for a refusal, into this file, with no deadline, inside
the order lock - and the read the gate gave up on is still in the store's
retry, holding the connection's in-process lock. A refusal for an order
history that could not be read writes no row, so the exit is not kept behind
one.
"""
import asyncio
import subprocess
import sys
import threading

import duckdb
import pytest

from order_lock_harness import LONG, SHORT, UNHELD, close_trader, heartbeat, storage_trader
from trader.messaging.trader_service_api import TraderServiceApi

BOOK = {LONG: 100, SHORT: -40, UNHELD: 0}

HOLD_S = 1.5
LONGEST_GAP_S = 0.75

# Runs in the second process. It imports duckdb and nothing of ours.
_HOLDER = r'''
import sys, time
import duckdb
path, how = sys.argv[1], sys.argv[2]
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
sys.stdin.readline()
connection.close()
print('RELEASED', flush=True)
'''

HOLDERS = [
    pytest.param('read-only attach', id='a read-only attach, as the backup and compaction take it'),
    pytest.param('connection', id='an ordinary connection, as a shell or a hung command holds it'),
]


class _Holder:
    """Another process holding ``path`` until it is told to let go: a hold that
    is timed by the test, never by the other process's own clock."""

    def __init__(self, path, how):
        self.process = subprocess.Popen(
            [sys.executable, '-c', _HOLDER, path, how],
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


def _watch_the_exit(trader) -> list:
    """Each time the cover of the short reaches the broker: is the file still held by the other process?"""
    still_held = []
    place = trader.client.subscribe_place_order.side_effect

    async def watching(contract, order):
        if contract.conId == SHORT.conId:
            still_held.append(_held_by_someone_else(trader.duckdb_path))
        return await place(contract, order)

    trader.client.subscribe_place_order.side_effect = watching
    return still_held


def _cover_on_the_approve_path(trader):
    return trader.place_expressive_order(SHORT, 'BUY', 40, {'order_type': 'MARKET'})


def _cover_on_the_direct_path(trader):
    return TraderServiceApi(trader).place_order_simple(SHORT, 'BUY', None, 40, None, market_order=True)


@pytest.mark.asyncio
@pytest.mark.parametrize('how', HOLDERS)
@pytest.mark.parametrize('cover', [_cover_on_the_approve_path, _cover_on_the_direct_path],
                         ids=['approve path', 'direct path'])
async def test_with_nothing_ahead_of_it_an_exit_is_placed_while_another_process_still_holds_the_file(
        tmp_path, cover, how):
    """The control for the last statement of this file: on its own an exit does
    not wait for the FILE. What it waits for is its submission audit, which is
    delivered to the event store before the order is sent and gives up when the
    store cannot be written. Measured with the default ``AUDIT_TIMEOUT_S``: the
    exit at the broker after 5.01 s, the file still held, on either order path.
    The wait is shortened here; its bound is in the census of
    ``tests/test_placement_await_budget.py``."""
    trader = storage_trader(tmp_path, BOOK)
    trader.executioner._audit_timeout = 0.25
    holder = _Holder(trader.duckdb_path, how)
    at_the_latest = threading.Timer(10.0, holder.let_go)        # a regression fails; it does not hang
    still_held = _watch_the_exit(trader)
    try:
        await asyncio.to_thread(holder.wait_until_held)
        at_the_latest.start()
        placed = await cover(trader)
        assert placed.is_success(), placed.error
        assert still_held == [True], 'the exit waited for the other process to let go of the database'
    finally:
        at_the_latest.cancel()
        holder.release()
        close_trader(trader)


# --------------------------------------------------------------------------- BUG-68

# Until D43 the risk gate read the order history from DuckDB on trader_service's event loop, inside the
# account order lock: while another process held the file the loop was stalled for the hold plus the
# retry backoff. Measured: a 2.5 s read-only attach -> evaluate 2.6-2.7 s and an event-loop gap as
# long; the real backup of a 544 MB file -> 1.84 s.


def _let_go_after_the_history_read_has_begun(trader, holder, after=HOLD_S):
    """The other process lets go of the file ``after`` seconds after the risk
    gate's first history read has BEGUN - not that long after it took the
    file. Returns (the list that is non-empty once the read has begun, the
    timer). The hold the read sees is then the same however long this machine
    took to get to the read."""
    store = trader.risk_gate.event_store
    read = store.query_since
    began: list = []
    timer = threading.Timer(after, holder.let_go)

    def reading(*args, **kwargs):
        if not began:
            began.append(True)
            timer.start()
        return read(*args, **kwargs)

    store.query_since = reading
    return began, timer


@pytest.mark.asyncio
@pytest.mark.parametrize('how', HOLDERS)
async def test_the_loop_keeps_beating_while_another_process_holds_the_file(tmp_path, how):
    """The file is held from before the open until ``HOLD_S`` after the gate
    has begun to read its history. A hold that ran from the moment the other
    process took the file could be over before a slow machine reached the
    read: the read would then find the file free, the loop would not stand
    still, and this strict xfail would pass without anything having been fixed."""
    trader = storage_trader(tmp_path, BOOK)
    holder = _Holder(trader.duckdb_path, how)
    read_began, at_the_latest = _let_go_after_the_history_read_has_begun(trader, holder)
    try:
        await asyncio.to_thread(holder.wait_until_held)

        async def operation():
            await _open(trader)

        gap = await _longest_gap_during(operation)
        if not read_began:
            # Not an AssertionError: the xfail expects its own assertion to fail.
            raise LookupError('the open made no history read: nothing was measured')
        assert gap < LONGEST_GAP_S, f'the event loop stood still for {gap:.2f} s'
    finally:
        at_the_latest.cancel()
        holder.release()
        close_trader(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('how', HOLDERS)
async def test_an_exit_is_placed_while_another_process_still_holds_the_file(tmp_path, how):
    """The file is held until this test lets it go: as soon as the exit has
    been answered, or after ``HOLD_S`` at the latest, from a timer thread. So
    whether the file was still held when the exit reached the broker does not
    depend on how fast this machine is.

    Owner decision 16a (fix unit D43): the open ahead of the exit gives up on
    its order history at the gate's deadline and is refused, which lets go of
    the order lock while the file is still held. The deadline is 2 s
    (``RiskGate.HISTORY_READ_DEADLINE_S``) and the hold here 1.5 s, so it is
    shortened as the audit's is - with the real one the open would simply be
    served when the holder lets go, and the exit after it.

    The exit has a wait of its own on the same file - its submission audit,
    five seconds by default (the control above). It is shortened here too, so
    that what stands between the exit and the broker is the open ahead of it
    and nothing else."""
    trader = storage_trader(tmp_path, BOOK)
    trader.executioner._audit_timeout = 0.25
    trader.risk_gate.HISTORY_READ_DEADLINE_S = 0.25
    holder = _Holder(trader.duckdb_path, how)
    at_the_latest = threading.Timer(HOLD_S, holder.let_go)
    still_held = _watch_the_exit(trader)
    try:
        await asyncio.to_thread(holder.wait_until_held)
        at_the_latest.start()
        opening = asyncio.ensure_future(_open(trader))
        await asyncio.sleep(0)             # the open is first in the queue for the order lock
        cover = await _cover_on_the_approve_path(trader)
        holder.let_go()
        await opening
        assert cover.is_success(), cover.error
        assert still_held == [True], (
            'the exit reached the broker only after the other process had let go of the database')
    finally:
        at_the_latest.cancel()
        holder.release()
        close_trader(trader)


def _open_on_the_direct_path(trader):
    """`mmr buy OPEN --quantity 40 --market`: the gate reads the order history,
    and a refusal on this path is followed by its audit row."""
    return TraderServiceApi(trader).place_order_simple(UNHELD, 'BUY', None, 40, None, market_order=True)


@pytest.mark.asyncio
@pytest.mark.parametrize('how', HOLDERS)
@pytest.mark.parametrize('cover', [_cover_on_the_approve_path, _cover_on_the_direct_path],
                         ids=['exit on the approve path', 'exit on the direct path'])
async def test_an_exit_behind_a_direct_open_is_placed_while_another_process_still_holds_the_file(
        tmp_path, cover, how):
    """As the test above, with the open ahead of the exit on the direct path -
    on the real store, whose every call takes the connection's one in-process
    lock for its whole retry (``DuckDBConnection.execute_atomic``).

    The open gives up on its history at the gate's deadline. Its read is
    still in the store, retrying, with that lock. Were the refusal then to
    write its RISK_GATE_REJECTED row - as every other refusal of this path
    does, with no deadline, inside the order lock - the row would wait for
    that read, and the exit behind the open for the row: until the other
    process lets go, or for two retry budgets (up to 220 s) when it does not,
    where the exit waited one before the history reads had a deadline. A
    refusal for an order history that could not be read writes no row."""
    trader = storage_trader(tmp_path, BOOK)
    trader.executioner._audit_timeout = 0.25
    trader.risk_gate.HISTORY_READ_DEADLINE_S = 0.25
    holder = _Holder(trader.duckdb_path, how)
    at_the_latest = threading.Timer(HOLD_S, holder.let_go)
    still_held = _watch_the_exit(trader)
    try:
        await asyncio.to_thread(holder.wait_until_held)
        at_the_latest.start()
        opening = asyncio.ensure_future(_open_on_the_direct_path(trader))
        await asyncio.sleep(0)             # the open is first in the queue for the order lock
        covered = await cover(trader)
        holder.let_go()
        refused = await opening
        assert covered.is_success(), covered.error
        assert still_held == [True], (
            'the exit reached the broker only after the other process had let go of the database')
        assert not refused.is_success()
        assert 'could not be read' in refused.error, refused.error
    finally:
        at_the_latest.cancel()
        holder.release()
        close_trader(trader)
