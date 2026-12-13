"""The restore that refuses a target (BUG-84) leaves every exit where it was.

`restore_snapshot` refuses a target that still holds a log companion of a
database it would publish. That is the only new refusal of the fix, and it is
not on any order path: no service calls the function, it runs before the
stack is started (`docker.sh up()`, or the offline tool). What it changes for
a person is that `./docker.sh -u` stops where it used to start a stack on a
journal that was neither the snapshot nor the lost one.

This file holds the fix to the system's first rule - an exit is never
refusable - by driving exits through the real stack in the states around the
refusal and comparing what reaches the broker:

  * a stack started on a restore into a CLEAN target sends these orders (the
    literal list, for a long book and for a short one);
  * a stack started after the refusal was followed - the named files moved
    aside, the restore run again - sends exactly those;
  * so does a stack started on a restore beside leftovers the rule accepts;
  * a stack that is STILL RUNNING on the directory (its databases deleted
    under it, its journal's log still there and in use) is not touched by a
    restore that refuses: its exits go out as they do with no restore at all.

In each restored stack the marker is unacknowledged: every way to OPEN is
refused there, which is the state an exit has to get through.

Both real services on one trading database (`stale_state_support.native_stack`):
the real `TraderServiceApi`, coordinated `Trader`, journals, order tracker,
reduction coordination, proposal store, `MMR.propose` / `approve`, and a real
`AutoExecutor` - with the real `run_backup` and `restore_snapshot`. Only the IB
transport is the review fake. The exits: a partial close and a flip's
reduction on the direct path, a strategy's close through its executor, a
protective stop, a limit exit beside that stop, a partial cover of a short
and the cover half of a flip.
"""
from __future__ import annotations

import asyncio
import re
import shutil
from pathlib import Path

import pytest

from stale_state_support import Clock, executor_environment, native_stack
from trader.data.db_backup import RESTORE_MARKER, restore_snapshot, run_backup
from trader.objects import Action
from trader.trading.proposal import ExecutionSpec

JOURNAL = 'mmr.duckdb.execution.sqlite3'


def _number(value):
    return None if value is None else float(value)


def _at_the_broker(stack) -> list:
    """Every order this stack handed to the broker, in order, with what the
    broker last said of it. The unique part of the order reference is cut."""
    return [(trade.order.action, float(trade.order.totalQuantity), trade.order.orderType,
             _number(trade.order.lmtPrice), _number(trade.order.auxPrice), trade.order.tif,
             re.sub(r'[:-][0-9a-f]{32}$', '', trade.order.orderRef), trade.orderStatus.status)
            for trade in stack.server.placed]


class Book:
    """A stack that traded, was snapshotted, traded on - and whose volume was
    then lost. `left` holds its journal's log and index as an unclean stop
    leaves them: the commits made after the snapshot are in that log."""

    def __init__(self, root: Path, monkeypatch, held: int):
        self.root, self.monkeypatch, self.clock = root, monkeypatch, Clock()
        executor_environment(monkeypatch, self.clock, protective_pct='0')
        live = root / 'live'
        live.mkdir()
        before = native_stack(live, monkeypatch, held=held)
        if held > 0:                                          # a strategy's lot, attributed in the snapshot
            before.executor._process_signal(before.work(quantity=4))
            before.fill(before.server.placed[-1])
            before.executor.manage_positions()
        before.server.server_order_journal()
        assert before.server.order_tracker.flush(timeout=2)
        summary = run_backup(live, root / 'backups', name='nightly')
        assert summary['complete'], summary
        self.snapshot = Path(summary['dir'])
        # Life after the snapshot: one more share closed, journaled, filled.
        closed = asyncio.run(before.api.place_order_simple(
            before.contract, 'SELL' if held > 0 else 'BUY', None, 1, None, market_order=True))
        assert closed.is_success(), closed.error
        before.fill(before.server.placed[-1])
        self.inventory = before.server.inventory
        self.left = root / 'left-behind'
        self.left.mkdir()
        for suffix in ('-wal', '-shm'):
            shutil.copyfile(live / (JOURNAL + suffix), self.left / (JOURNAL + suffix))
        assert (self.left / (JOURNAL + '-wal')).stat().st_size > 0
        before.stop()

    def started_on(self, target: Path):
        """Both services start on `target`, against the broker as it is now."""
        return native_stack(target, self.monkeypatch, held=self.inventory, first_order_id=101)


@pytest.fixture
def book(tmp_path, monkeypatch):
    return lambda held: Book(tmp_path, monkeypatch, held)


def _asked(said, label, coroutine):
    result = asyncio.run(coroutine)
    said.append((label, result.is_success(), None if result.error is None else str(result.error)))
    return result


def _an_approved_open(stack):
    """The one way an OPEN gets past `require_proposal_approval`: a proposal,
    approved. Behind an unacknowledged restore marker it still is not sent."""
    number, _leverage, _snapshot = stack.sdk.propose(
        symbol=stack.contract.symbol, action='BUY', quantity=5,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
        sec_type=stack.contract.secType, exchange=stack.contract.exchange,
        currency=stack.contract.currency, source='manual', metadata={'con_id': stack.contract.conId})
    result = stack.sdk.approve(number)
    return result.is_success(), None if result.error is None else str(result.error)


def _a_long_books_session(stack, clock) -> tuple:
    """Opens three ways, then every kind of exit a long book has."""
    api, contract, said = stack.api, stack.contract, []
    _asked(said, 'an open, direct', api.place_order_simple(contract, 'BUY', None, 1, None, market_order=True))
    _asked(said, 'an open, expressive', api.place_expressive_order(contract, 'BUY', 1, {'order_type': 'MARKET'}))
    said.append(('an open, proposed and approved', *_an_approved_open(stack)))
    _asked(said, 'a partial close', api.place_order_simple(contract, 'SELL', None, 10, None, market_order=True))
    stack.fill(stack.server.placed[-1])
    stack.executor.manage_positions()
    stack.executor._process_signal(stack.work(action=Action.SELL, bar_ts=clock.next_bar()))
    stack.fill(stack.server.placed[-1])                       # the strategy's close of its own lot
    stack.executor.manage_positions()
    _asked(said, 'a protective stop', api.place_standalone_order(contract, 'SELL', 30, 'STP', aux_price=8))
    _asked(said, 'a limit exit beside the stop',
           api.place_expressive_order(contract, 'SELL', 20, {'order_type': 'LIMIT', 'limit_price': 12}))
    _asked(said, 'a sell of more than is held', api.place_order_simple(contract, 'SELL', None, 500, None,
                                                                    market_order=True))
    return said, _at_the_broker(stack)


def _a_short_books_session(stack, clock) -> tuple:
    api, contract, said = stack.api, stack.contract, []
    _asked(said, 'an open, direct', api.place_order_simple(contract, 'SELL', None, 1, None, market_order=True))
    _asked(said, 'a partial cover', api.place_order_simple(contract, 'BUY', None, 20, None, market_order=True))
    stack.fill(stack.server.placed[-1])
    _asked(said, 'a buy of more than is short', api.place_order_simple(contract, 'BUY', None, 80, None,
                                                                    market_order=True))
    return said, _at_the_broker(stack)


BOOKS = {'long': (100, _a_long_books_session), 'short': (-50, _a_short_books_session)}


def _outline(said: list) -> list:
    """Each request with whether it was accepted and the one word of its
    answer that is a contract: PARTIAL for a flip whose opening half was
    refused, `reconciliation` for an open stopped by the restore marker. The
    sentences around those words are other tests' to pin."""
    def word(error):
        if error and error.startswith('PARTIAL:'):
            return 'PARTIAL'
        return 'reconciliation' if error and 'reconciliation' in error else None
    return [(label, accepted, word(error)) for label, accepted, error in said]


# What reaches the broker from a stack started on a restore into a clean
# target, and what each request was told. 103 shares at the broker when the
# long book restarts (100 + the strategy's 4 - the 1 closed after the
# snapshot); 49 short when the short one does. The stop and the limit exit
# end Cancelled: the sell of more than is held displaced them, and its
# reduction is for all 89 shares that are left.
EXPECTED = {
    'long': ([('an open, direct', False, None),
              ('an open, expressive', False, None),
              ('an open, proposed and approved', False, 'reconciliation'),
              ('a partial close', True, None),
              ('a protective stop', True, None),
              ('a limit exit beside the stop', True, None),
              ('a sell of more than is held', True, 'PARTIAL')],
             [('SELL', 10.0, 'MKT', None, None, 'DAY', 'global|mmr:simple', 'Filled'),
              ('SELL', 4.0, 'MKT', None, None, 'DAY', 'native_owner|mmr:auto', 'Filled'),
              ('SELL', 30.0, 'STP', None, 8.0, 'GTC', '|mmr:protective', 'Cancelled'),
              ('SELL', 20.0, 'LMT', 12.0, None, 'DAY', 'proposal|mmr:expressive', 'Cancelled'),
              ('SELL', 89.0, 'MKT', None, None, 'DAY', 'global|mmr:simple', 'Submitted')]),
    'short': ([('an open, direct', False, None),
               ('a partial cover', True, None),
               ('a buy of more than is short', True, 'PARTIAL')],
              [('BUY', 20.0, 'MKT', None, None, 'DAY', 'global|mmr:simple', 'Filled'),
               ('BUY', 29.0, 'MKT', None, None, 'DAY', 'global|mmr:simple', 'Submitted')]),
}


def _session_on(book_, target: Path, session, *, in_full: bool = False) -> tuple:
    """`in_full` keeps every answer's whole text (for a comparison of two
    trees); the tests here compare the outline."""
    stack = book_.started_on(target)
    try:
        assert (target / RESTORE_MARKER).exists() and stack.server.opening_restore_error(), (
            'the stack is not behind an unacknowledged restore marker')
        said, orders = session(stack, book_.clock)
        return (said if in_full else _outline(said)), orders
    finally:
        stack.stop()


# ── what the lost volume still holds ─────────────────────────────────────────

def _nothing(book_, target):
    pass


def _what_the_rule_accepts(book_, target):
    target.mkdir()
    shutil.copyfile(book_.left / (JOURNAL + '-shm'), target / (JOURNAL + '-shm'))
    shutil.copyfile(book_.left / (JOURNAL + '-wal'), target / 'other.sqlite3-wal')
    (target / 'mmr.duckdb.wal.checkpoint').write_bytes(b'left by an unclean stop')
    (target / 'targets').mkdir()
    (target / 'targets' / 'sleeve.json').write_text('{}')


def _the_lost_databases_logs(book_, target):
    target.mkdir()
    for suffix in ('-wal', '-shm'):
        shutil.copyfile(book_.left / (JOURNAL + suffix), target / (JOURNAL + suffix))
    (target / 'mmr.duckdb.wal').write_bytes(b'left by an unclean stop')


# ── the tests ────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('which', sorted(BOOKS))
def test_a_stack_started_on_a_restore_refuses_every_open_and_sends_every_exit(book, tmp_path, which):
    """The control, and the list everything below is compared with."""
    held, session = BOOKS[which]
    lost = book(held)
    target = tmp_path / 'volume'

    restore_snapshot(lost.snapshot, target)

    assert _session_on(lost, target, session) == EXPECTED[which]


@pytest.mark.parametrize('which', sorted(BOOKS))
def test_after_the_refusal_is_followed_the_stack_sends_the_exits_of_a_clean_restore(book, tmp_path, which):
    """R7 for this fix. The volume still holds the lost journal's log - the
    commits made after the snapshot - and a log of the lost trading database:
    the restore refuses and nothing is started. The operator does what the
    refusal says; the stack that then starts is the one a clean target gives,
    order for order."""
    held, session = BOOKS[which]
    lost = book(held)
    target = tmp_path / 'volume'
    _the_lost_databases_logs(lost, target)

    with pytest.raises(FileExistsError) as refused:
        restore_snapshot(lost.snapshot, target)
    assert sorted(path.name for path in target.iterdir()) == sorted(
        [JOURNAL + '-shm', JOURNAL + '-wal', 'mmr.duckdb.wal']), 'the refused restore left something behind'
    aside = tmp_path / 'kept-aside'
    aside.mkdir()
    for name in ('mmr.duckdb.wal', JOURNAL + '-wal'):
        assert str(target / name) in str(refused.value)
        (target / name).rename(aside / name)
    restore_snapshot(lost.snapshot, target)

    assert _session_on(lost, target, session) == EXPECTED[which]


@pytest.mark.parametrize('which', sorted(BOOKS))
def test_leftovers_the_rule_accepts_change_nothing_for_the_stack_that_starts(book, tmp_path, which):
    """A -shm, the lost journal's log under another database's name, one of
    DuckDB's other log names, the sleeves' targets: restored beside them, the
    stack sends what it sends from a clean target."""
    held, session = BOOKS[which]
    lost = book(held)
    target = tmp_path / 'volume'
    _what_the_rule_accepts(lost, target)

    restore_snapshot(lost.snapshot, target)

    assert _session_on(lost, target, session) == EXPECTED[which]
    assert (target / 'targets' / 'sleeve.json').read_text() == '{}'


def _exits_of_a_running_stack(root: Path, monkeypatch, *, restore_attempted: bool) -> tuple:
    """A stack that is running when its databases are deleted under it (the
    journal's log stays in the directory, in use), with or without somebody
    then running a restore into that directory."""
    executor_environment(monkeypatch, Clock(), protective_pct='0')
    live = root / 'live'
    live.mkdir(parents=True)
    stack = native_stack(live, monkeypatch, held=100)
    api, contract, said = stack.api, stack.contract, []
    try:
        stack.server.server_order_journal()
        assert stack.server.order_tracker.flush(timeout=2)
        summary = run_backup(live, root / 'backups', name='nightly')
        assert summary['complete'], summary
        _asked(said, 'a partial close', api.place_order_simple(contract, 'SELL', None, 5, None, market_order=True))
        stack.fill(stack.server.placed[-1])
        for path in list(live.iterdir()):
            if path.suffix in ('.duckdb', '.sqlite3'):
                path.unlink()
        left = sorted(path.name for path in live.iterdir())
        assert JOURNAL + '-wal' in left, 'the running journal keeps its log in the directory'
        refusal = None
        if restore_attempted:
            with pytest.raises(FileExistsError) as refused:
                restore_snapshot(summary['dir'], live)
            refusal = str(refused.value)
            assert sorted(path.name for path in live.iterdir()) == left, 'the refused restore changed the directory'
        _asked(said, 'a close, direct', api.place_order_simple(contract, 'SELL', None, 7, None, market_order=True))
        _asked(said, 'a close, expressive', api.place_expressive_order(contract, 'SELL', 3, {'order_type': 'MARKET'}))
        return said, _at_the_broker(stack), refusal
    finally:
        stack.stop()


def test_a_stack_still_running_on_the_directory_is_not_touched_by_a_restore_that_refuses(tmp_path, monkeypatch):
    """Where services are still running on files that were deleted under them,
    the refused restore writes nothing beside their journal's log - and what
    they send for an exit is what they send when nobody tried to restore."""
    said, orders, refusal = _exits_of_a_running_stack(tmp_path / 'restore-attempted', monkeypatch,
                                                      restore_attempted=True)
    control = _exits_of_a_running_stack(tmp_path / 'left-alone', monkeypatch, restore_attempted=False)

    assert f'{JOURNAL}-wal' in refusal
    assert (said, orders) == control[:2]
    assert _outline(said) == [('a partial close', True, None), ('a close, direct', True, None),
                              ('a close, expressive', True, None)]
    assert [order[:3] for order in orders] == [('SELL', 5.0, 'MKT'), ('SELL', 7.0, 'MKT'), ('SELL', 3.0, 'MKT')]
