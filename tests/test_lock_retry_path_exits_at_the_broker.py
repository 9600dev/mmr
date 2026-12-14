"""Exits at the broker while the trading database cannot be opened: BUG-127's differential check, kept.

BUG-127's repair is one line in `DuckDBConnection.execute_atomic` - the one
loop every store read and write of the trading services goes through, the
trader's gate read inside the account order lock and the audit row of every
order included. It changes WHEN an open failure is raised for a database whose
own path carries "lock" or "conflict" (`.../blocker/orders.duckdb`): a
permanent failure at the first open instead of after 32. It must change
nothing about what an exit does.

So six exits (and the opening half one of them carries) are sent through the
real stack (`tests/staged_broker.py`: the RPC handler, the Trader, the gates,
the chokepoint, reduction coordination and the intent journal are the real
ones; the far side of the IB adapter is the fake) in the two states the repair
is about, with the trading database in a directory called `blocker`:

  * `damaged`  - the file stops being a database just before the exit is
                 requested: the state the repair newly reports at once;
  * `held`     - another process really holds the file and lets go at the
                 store's second wait: the state that must still be waited for.

and what the recording broker was sent - orders, cancels, and each request's
answer - is written down per scenario.

THE RESULT OF THE COMPARISON. On the tree before the repair (191fe1bc) and on
the tree with it, every scenario put exactly these orders and cancels at the
broker and answered with the same success flags. What differs is only how
often the store opened the damaged file and waited: 32 times per store call
before - 768 waits behind one plain close, each 50 ms to 4 s when they are
slept - and once, with no wait, with the repair. That is the repair. To repeat
it: run this file on both trees with `MMR_LOCK_RETRY_BASE_TREE=1` on the older
one, which skips the one assertion about the number of waits.

The second statement needs no other tree: in a directory called `plain` every
scenario puts the same orders at the broker as in `blocker`.
"""
import asyncio
import datetime as dt
import os
import subprocess
import sys
import time

import duckdb
import pytest

from gate_harness import GateClock
from staged_broker import ACCOUNT, audit
from test_exits_at_the_broker import Run, direct, expressive

BASE_TREE = os.environ.get('MMR_LOCK_RETRY_BASE_TREE') == '1'

MKT_100 = ('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')
STOP_100 = ('AUDIT', 'SELL', 100.0, 'STP', None, 8.25, None, 0, True, 'GTC', '')


async def plain_close(run, trouble):
    trouble()
    await run.do(direct(run, audit(), 'SELL', 100))


async def partial_close(run, trouble):
    trouble()
    await run.do(direct(run, audit(), 'SELL', 40, limit=9.5))


async def close_beside_its_working_stop(run, trouble):
    await run.do(run.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25))
    trouble()
    await run.do(direct(run, audit(), 'SELL', 100))


async def position_crossing_sell(run, trouble):
    trouble()
    await run.do(direct(run, audit(), 'SELL', 150))


async def strategy_close(run, trouble):
    trouble()
    await run.do(expressive(run, audit(), 'SELL', 100, owner='orb_audit',
                            client_intent_id='close:orb_audit:100:1'))


async def emergency_close(run, trouble):
    trouble()
    await run.do(run.api.emergency_close_position(100, 100.0, 'orb_audit', 'emergency:probe'))


# name: (the requests, {state: (success of each request, orders at the broker, cancels)})
EXITS = {
    'a plain close': (plain_close, {
        'damaged': ([True], [MKT_100], []),
        'held': ([True], [MKT_100], []),
    }),
    'a partial close': (partial_close, {
        'damaged': ([True], [('AUDIT', 'SELL', 40.0, 'LMT', 9.5, None, None, 0, True, 'DAY', 'global')], []),
        'held': ([True], [('AUDIT', 'SELL', 40.0, 'LMT', 9.5, None, None, 0, True, 'DAY', 'global')], []),
    }),
    'a close beside its own working stop': (close_beside_its_working_stop, {
        'damaged': ([True, True], [STOP_100, MKT_100], [1]),
        'held': ([True, True], [STOP_100, MKT_100], [1]),
    }),
    # Its opening half faces the gates. With the database unreadable it is refused ("execution
    # journal degraded; new exposure is disabled") and the reduction stands; behind a held file
    # it is placed once the file is free. Both as in a directory called `plain`.
    'the reduction half of a position-crossing sell': (position_crossing_sell, {
        'damaged': ([True], [MKT_100], []),
        'held': ([True], [MKT_100, ('AUDIT', 'SELL', 50.0, 'MKT', None, None, None, 0, True, 'DAY', 'global')], []),
    }),
    "a strategy's close": (strategy_close, {
        'damaged': ([True], [('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'orb_audit')], []),
        'held': ([True], [('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'orb_audit')], []),
    }),
    'an emergency close': (emergency_close, {
        'damaged': ([True], [('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'orb_audit')], []),
        'held': ([True], [('AUDIT', 'SELL', 100.0, 'MKT', None, None, None, 0, True, 'DAY', 'orb_audit')], []),
    }),
}

_HOLD = ('import duckdb, sys\n'
         'con = duckdb.connect(sys.argv[1])\n'
         'print("HELD", flush=True)\n'
         'sys.stdin.read()\n'
         'con.close()\n')


class Holder:
    """Another process that has the database file until told to let go."""

    def __init__(self, database):
        self.process = subprocess.Popen([sys.executable, '-c', _HOLD, str(database)],
                                        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        assert self.process.stdout.readline().strip() == 'HELD', 'the holder never got the file'

    def release(self):
        if self.process.poll() is None:
            self.process.stdin.close()
            self.process.wait(60)
        self.process.stdout.close()


class Store:
    """The store's opens and waits during one scenario. The waits are counted
    and not slept; everything else that sleeps, sleeps."""

    def __init__(self, monkeypatch):
        self.failed_opens, self.waits, self.at_wait = 0, 0, {}
        real_connect, real_sleep = duckdb.connect, time.sleep

        def connect(*args, **kwargs):
            try:
                return real_connect(*args, **kwargs)
            except duckdb.Error:
                self.failed_opens += 1
                raise

        def sleep(seconds):
            if sys._getframe(1).f_code.co_name != 'execute_atomic':
                return real_sleep(seconds)
            self.waits += 1
            self.at_wait.pop(self.waits, lambda: None)()

        monkeypatch.setattr(duckdb, 'connect', connect)
        monkeypatch.setattr(time, 'sleep', sleep)


def observe(name, state, folder, directory, monkeypatch):
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)     # one trading day, whatever the wall clock
    requests, _expected = EXITS[name]
    home = directory / folder
    home.mkdir()
    store = Store(monkeypatch)
    holders = []

    async def go():
        run = Run(home, held=100)
        database = run.trader.duckdb_path
        assert f'/{folder}/' in database

        def trouble():
            if state == 'damaged':
                with open(database, 'wb') as handle:
                    handle.write(b'this was never a DuckDB file ' * 200)
            else:
                holders.append(Holder(database))
                store.at_wait[store.waits + 2] = holders[-1].release

        try:
            await requests(run, trouble)
            return ([reply.is_success() for reply in run.replies], run.sent(), list(run.broker.cancels),
                    {s.account for s in run.broker.sent}, [reply.error for reply in run.replies])
        finally:
            for holder in holders:
                holder.release()
            run.stack.close()

    succeeded, sent, cancels, accounts, errors = asyncio.run(go())
    assert accounts <= {ACCOUNT}
    return (succeeded, sent, cancels), store, errors


@pytest.fixture
def directory(tmp_path_factory):
    """A directory whose own path says nothing about locks (pytest's tmp_path
    is named after the test)."""
    path = tmp_path_factory.mktemp('stack')
    lowered = os.path.realpath(path).lower()
    if 'lock' in lowered or 'conflict' in lowered:      # pragma: no cover - depends on the machine
        pytest.skip(f'the temporary directory {path} itself contains "lock" / "conflict"')
    return path


@pytest.mark.parametrize('state', ['damaged', 'held'])
@pytest.mark.parametrize('name', list(EXITS))
def test_what_reaches_the_broker_from_a_directory_called_blocker(name, state, directory, monkeypatch):
    at_the_broker, store, errors = observe(name, state, 'blocker', directory, monkeypatch)

    assert at_the_broker == EXITS[name][1][state], errors
    if state == 'held':
        assert store.waits >= 2, 'the file another process held was not waited for'
    elif not BASE_TREE:
        assert store.waits == 0, 'a file that is not a database was waited for'


@pytest.mark.parametrize('state', ['damaged', 'held'])
@pytest.mark.parametrize('name', list(EXITS))
def test_the_name_of_the_directory_changes_nothing_at_the_broker(name, state, directory, monkeypatch):
    at_the_broker, _store, errors = observe(name, state, 'plain', directory, monkeypatch)

    assert at_the_broker == EXITS[name][1][state], errors
