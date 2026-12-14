"""The order one snapshot copies its databases in (BUG-81), and every exit.

``run_backup`` copies the execution journal before the trading database, and
``restore_snapshot`` writes into the marker when each was copied. Neither is
on an order path: no service calls them while it trades. What changes is the
state a stack STARTS in after a restore of a SKEWED snapshot - one whose two
copies had an executor write between them: the fill of a strategy's entry, or
the placement of a holding's stop. This file drives exits through the real
stack in the states around the change and holds what reaches the broker to
literal lists, so that a difference between two trees is a diff of this
file's expectations:

  * a stack that is RUNNING while its snapshot is taken sends its exits as it
    does with no backup at all (control: the same session, no snapshot);
  * a stack started on a restore of a QUIET snapshot (nothing between the
    copies) refuses every open and sends every exit - the lists of
    tests/test_restore_refusal_leaves_exits_alone.py, which runs unedited on
    the journal-first snapshot; here the same book with the strategy's
    protective stop working, and an operator's close routed through the
    executor added;
  * a stack started on a restore of a snapshot that STRADDLED THE FILL - a
    state that differs, and the owner's decision 10 (17iv: "snapshots copy
    the order journal first") is the sentence that accepts it. Before, the
    restored journal called the entry FILLED and the restored inventory did
    not have it: the strategy's shares had no owner, its SELL signal and an
    operator's routed close found nothing to close, and its stop was a
    stranger's. Now the holding is the strategy's and keeps the stop it had.
    Every exit on the direct path is sent exactly as before; AT THE BROKER
    nothing differs;
  * a stack started on a restore of a snapshot that STRADDLED THE PLACEMENT
    OF THE STOP of a holding both copies hold - the second state that
    differs, and the ONE IN WHICH AN EXIT THE INVENTORY-FIRST TREE SENT IS NO
    LONGER SENT. Inventory first, the restored journal (the later copy) knew
    the stop as the strategy's own: the strategy's close cancelled it and
    sold the lot, and an operator's close routed through the executor was
    that close. Journal first, the restored journal predates the stop: the
    stop's attribution is unresolved, it stays working, and both closes WAIT
    for `mmr strategies adopt`. The direct path - `mmr close`, a partial
    close, a stop, a limit exit, a flip's reduction - is sent exactly as
    before. Accepted by the recommendation the owner took for decision 10
    (17iv): "copy the order journal first, so a skewed snapshot leaves the
    exit waiting for `strategies adopt`". It is inherent in the order: the
    journal copy cannot know what was placed after it.

Both real services on one trading database (``stale_state_support.native_stack``):
the real ``TraderServiceApi``, coordinated ``Trader``, journals, order tracker,
reduction coordination, proposal store, ``MMR.propose`` / ``approve`` and a
real ``AutoExecutor`` - with the real ``run_backup`` and ``restore_snapshot``.
Only the IB transport is the review fake.
"""
from __future__ import annotations

import asyncio
import re
from pathlib import Path

import pytest

from stale_state_support import Clock, executor_environment, native_stack
from trader.data import db_backup
from trader.data.db_backup import RESTORE_MARKER, restore_snapshot, run_backup
from trader.objects import Action
from trader.common.reactivex import SuccessFail

INVENTORY, JOURNAL = 'mmr.duckdb', 'mmr.duckdb.execution.sqlite3'
HELD, LOT = 100, 4


def _number(value):
    return None if value is None else float(value)


def _at_the_broker(stack, since: int = 0) -> list:
    """Every order this stack handed to the broker, in order, with what the
    broker last said of it. The unique part of the order reference is cut."""
    return [(trade.order.action, float(trade.order.totalQuantity), trade.order.orderType,
             _number(trade.order.lmtPrice), _number(trade.order.auxPrice), trade.order.tif,
             re.sub(r'[:-][0-9a-f]{32}$', '', trade.order.orderRef), trade.orderStatus.status)
            for trade in stack.server.placed[since:]]


def _asked(said, label, coroutine):
    result = asyncio.run(coroutine)
    error = None if result.error is None else str(result.error)
    word = 'PARTIAL' if error and error.startswith('PARTIAL:') else (
        'DEFERRED' if error and 'DEFERRED' in error else None)
    said.append((label, result.is_success(), word))
    return result


def _fill_the_last(stack):
    trade = stack.server.placed[-1]
    if trade.orderStatus.status not in ('Filled', 'Cancelled'):
        stack.fill(trade)


def _exits(stack, clock) -> list:
    """Every kind of exit a long book with one strategy lot has: a partial
    close and a flip's reduction on the direct path, the strategy's own close,
    an operator's close routed through the strategy's executor, a protective
    stop, and a limit exit beside that stop."""
    api, contract, said = stack.api, stack.contract, []
    _asked(said, 'a partial close', api.place_order_simple(contract, 'SELL', None, 10, None, market_order=True))
    _fill_the_last(stack)
    stack.executor.manage_positions()
    before = len(stack.server.placed)
    stack.executor._process_signal(stack.work(action=Action.SELL, bar_ts=clock.next_bar()))
    stack.executor.manage_positions()
    said.append(("the strategy's close", len(stack.server.placed) > before, None))
    try:
        report = stack.executor._operator_close_on_worker(stack.owner, stack.contract.conId, 'flatten')
        said.append(("an operator's close of the strategy's lot", bool(report['order_ids']), report['status']))
    except Exception as refused:        # nothing attributed: the executor has nothing to close
        said.append(("an operator's close of the strategy's lot", False, type(refused).__name__))
    stack.executor.manage_positions()
    for trade in stack.server.placed[before:]:
        if trade.order.orderType == 'MKT' and trade.orderStatus.status not in ('Filled', 'Cancelled'):
            stack.fill(trade)
    stack.executor.manage_positions()
    _asked(said, 'a protective stop', api.place_standalone_order(contract, 'SELL', 30, 'STP', aux_price=8))
    _asked(said, 'a limit exit beside the stop',
           api.place_expressive_order(contract, 'SELL', 20, {'order_type': 'LIMIT', 'limit_price': 12}))
    _asked(said, 'a sell of more than is held', api.place_order_simple(contract, 'SELL', None, 500, None,
                                                                    market_order=True))
    return said


def _owned(stack) -> float:
    holding = stack.executor.state.open_position(stack.owner, stack.contract.conId)
    return float(holding['quantity']) if holding else 0.0


def _backup(directory: Path, backups: Path, monkeypatch, between=None) -> tuple:
    """ONE real run_backup; ``between`` runs when the first of the two
    databases has been copied and the second has not."""
    hashed, real_sha256 = [], db_backup._sha256

    def sha256_then_the_world_moves(path):
        digest = real_sha256(path)
        hashed.append(Path(path).name)
        if len(hashed) == 1 and between is not None:
            between()
        return digest

    monkeypatch.setattr(db_backup, '_sha256', sha256_then_the_world_moves)
    try:
        summary = run_backup(directory, backups, name='nightly')
    finally:
        monkeypatch.setattr(db_backup, '_sha256', real_sha256)
    assert summary['complete'] is True and sorted(hashed) == [INVENTORY, JOURNAL], summary
    return summary, hashed


class Lost:
    """A stack with 100 shares held by hand and a strategy that buys a lot of
    4 and protects it - snapshotted, and then lost with its volume.

    ``fill``: when the entry's fill reaches the executor (which then books the
    lot and places its stop) - ``'before'`` the snapshot (a quiet one) or
    ``'between'`` its two copies.

    ``stop``: when the lot's stop is placed - ``'with the fill'``, or
    ``'between'`` the two copies of a snapshot the fill came before: the
    placement is refused when the lot is booked (nothing sent), and the next
    management pass, between the copies, places it."""

    def __init__(self, root: Path, monkeypatch, fill: str, stop: str = 'with the fill'):
        assert stop == 'with the fill' or fill == 'before'
        self.root, self.monkeypatch, self.clock = root, monkeypatch, Clock()
        executor_environment(monkeypatch, self.clock, protective_pct='8')
        live = root / 'live'
        live.mkdir()
        before = native_stack(live, monkeypatch, held=HELD)
        before.executor._process_signal(before.work(quantity=LOT))
        entry = before.server.placed[-1]
        assert (entry.order.action, float(entry.order.totalQuantity)) == ('BUY', float(LOT))

        def the_entry_fills():
            before.fill(entry)
            before.executor.manage_positions()
            assert _owned(before) == LOT
            before.server.server_order_journal()
            assert before.server.order_tracker.flush(timeout=2)

        place = before.sdk.place_protective_order

        def the_stop_is_placed():
            before.sdk.place_protective_order = place
            for _ in range(3):
                self.clock.next_bar()
                before.executor.manage_positions()
            before.server.server_order_journal()
            assert before.server.order_tracker.flush(timeout=2)

        if stop == 'between':
            before.sdk.place_protective_order = lambda **kwargs: SuccessFail.never_sent(
                error='refused: not submitted')
        if fill == 'before':
            the_entry_fills()
        if stop == 'between':
            assert not [trade for trade in before.server.placed if trade.order.orderType == 'STP']
        before.server.server_order_journal()
        assert before.server.order_tracker.flush(timeout=2)
        between = the_entry_fills if fill == 'between' else (the_stop_is_placed if stop == 'between' else None)
        summary, self.copied = _backup(live, root / 'backups', monkeypatch, between=between)
        self.snapshot = Path(summary['dir'])
        self.stop, = [trade for trade in before.server.placed if trade.order.orderType == 'STP']
        assert (self.stop.order.action, float(self.stop.order.totalQuantity)) == ('SELL', float(LOT))
        self.inventory = before.server.inventory
        assert self.inventory == HELD + LOT
        before.stop()

    def started_on(self, target: Path):
        """Both services start on ``target``, against the broker as it is now:
        104 shares, and the strategy's stop still working."""
        stack = native_stack(target, self.monkeypatch, held=self.inventory, first_order_id=101)
        stack.still_working(self.stop)
        stack.executor.manage_positions()
        return stack


def _restored_session(root: Path, monkeypatch, fill: str, stop: str = 'with the fill') -> dict:
    lost = Lost(root, monkeypatch, fill, stop)
    target = root / 'volume'
    restore_snapshot(lost.snapshot, target)
    stack = lost.started_on(target)
    try:
        assert (target / RESTORE_MARKER).exists() and stack.server.opening_restore_error(), (
            'the stack is not behind an unacknowledged restore marker')
        owned = _owned(stack)
        said = _exits(stack, lost.clock)
        return dict(copied=lost.copied, owned_at_start=owned, said=said, orders=_at_the_broker(stack),
                    owned_at_end=_owned(stack), inventory=stack.server.inventory)
    finally:
        stack.stop()


def _running_session(root: Path, monkeypatch, *, snapshot: bool) -> dict:
    """The same book, never lost: its exits while - or without - a snapshot
    being taken beside it."""
    clock = Clock()
    executor_environment(monkeypatch, clock, protective_pct='8')
    live = root / 'live'
    live.mkdir(parents=True)
    stack = native_stack(live, monkeypatch, held=HELD)
    try:
        stack.executor._process_signal(stack.work(quantity=LOT))
        stack.fill(stack.server.placed[-1])
        stack.executor.manage_positions()
        stack.server.server_order_journal()
        assert stack.server.order_tracker.flush(timeout=2)
        said = []
        if snapshot:
            # The exits are sent between the two copies of the snapshot.
            _backup(live, root / 'backups', monkeypatch, between=lambda: said.extend(_exits(stack, clock)))
        else:
            said.extend(_exits(stack, clock))
        return dict(said=said, orders=_at_the_broker(stack), owned_at_end=_owned(stack),
                    inventory=stack.server.inventory)
    finally:
        stack.stop()


# ── what was asked and what reached the broker ───────────────────────────────

SAID = [('a partial close', True, None),
        ("the strategy's close", True, None),
        ("an operator's close of the strategy's lot", True, 'SUBMITTED'),      # the strategy's close, in flight
        ('a protective stop', True, None),
        ('a limit exit beside the stop', True, None),
        ('a sell of more than is held', True, 'PARTIAL')]

# From the first exit on. The strategy's stop is cancelled by its own close;
# the operator's stop and limit exit end Cancelled because the sell of more
# than is held displaced them, and its reduction is for all 90 shares left.
EXITS = [('SELL', 10.0, 'MKT', None, None, 'DAY', 'global|mmr:simple', 'Filled'),
         ('SELL', 4.0, 'MKT', None, None, 'DAY', 'native_owner|mmr:auto', 'Filled'),
         ('SELL', 30.0, 'STP', None, 8.0, 'GTC', '|mmr:protective', 'Cancelled'),
         ('SELL', 20.0, 'LMT', 12.0, None, 'DAY', 'proposal|mmr:expressive', 'Cancelled'),
         ('SELL', 90.0, 'MKT', None, None, 'DAY', 'global|mmr:simple', 'Submitted')]
THE_STRATEGYS_STOP = ('SELL', 4.0, 'STP', None, 9.2, 'GTC', 'native_owner|mmr:auto')
THE_ENTRY = ('BUY', 4.0, 'MKT', None, None, 'DAY', 'native_owner|mmr:auto', 'Filled')


def test_exits_sent_while_a_snapshot_is_being_taken_are_the_exits_sent_with_no_snapshot(tmp_path, monkeypatch):
    """The copy order is not on an order path: a stack that trades between the
    two copies of its own snapshot sends what it sends with no backup at all."""
    beside = _running_session(tmp_path / 'snapshot', monkeypatch, snapshot=True)
    control = _running_session(tmp_path / 'control', monkeypatch, snapshot=False)

    assert beside == control
    assert beside['said'] == SAID
    assert beside['orders'] == [THE_ENTRY, THE_STRATEGYS_STOP + ('Cancelled',), *EXITS]
    assert (beside['owned_at_end'], beside['inventory']) == (0.0, 90.0)


def test_a_stack_restored_from_a_quiet_snapshot_refuses_no_exit(tmp_path, monkeypatch):
    """Nothing happened between the two copies: journal first or inventory
    first, the restored pair is the same, and so is every exit - the
    strategy's own close of the lot it is still attributed included."""
    seen = _restored_session(tmp_path, monkeypatch, 'before')

    assert seen['copied'] == [JOURNAL, INVENTORY]
    assert seen['owned_at_start'] == LOT
    assert seen['said'] == SAID
    assert seen['orders'] == [THE_STRATEGYS_STOP + ('Cancelled',), *EXITS]
    assert (seen['owned_at_end'], seen['inventory']) == (0.0, 90.0)


def test_a_stack_restored_from_a_snapshot_that_straddled_the_entrys_fill_sends_the_exits_it_sent_before(
        tmp_path, monkeypatch):
    """The one state the copy order changes. The entry's fill reached the
    executor between the two copies of the snapshot that is restored.

    AT THE BROKER nothing differs from the inventory-first tree (measured on
    it with this file, at 9e1b0fd1: the same five rows, the strategy's stop
    still working): every exit on the direct path is sent as it was, and the
    reduction of the flip leaves exactly the 4 shares behind the strategy's
    stop, as it did.

    What differs is whose those 4 shares are. Inventory first, the restored
    journal called the entry FILLED and the restored inventory did not have
    it: nobody owned them (``owned_at_start`` 0), the strategy's SELL signal
    closed nothing without a word, and an operator's close routed to the
    executor was refused - "no attributed OPEN holding". Journal first, the
    lot is the strategy's and keeps its stop; the restored journal predates
    that stop, so the stop's attribution is unresolved and the strategy's
    close and the operator's routed close WAIT for an attested adoption, as
    durable requests that say what they wait for. Accepted by the owner's
    decision 10 (17iv): "snapshots copy the order journal first"."""
    seen = _restored_session(tmp_path, monkeypatch, 'between')

    assert seen['copied'] == [JOURNAL, INVENTORY]
    assert seen['owned_at_start'] == LOT, 'the lot the strategy bought is not attributed to it'
    assert seen['said'] == [('a partial close', True, None),
                            ("the strategy's close", False, None),
                            ("an operator's close of the strategy's lot", False, 'PENDING'),
                            ('a protective stop', True, None),
                            ('a limit exit beside the stop', True, None),
                            ('a sell of more than is held', True, 'PARTIAL')]
    assert seen['orders'] == [THE_STRATEGYS_STOP + ('Submitted',), EXITS[0], *EXITS[2:]], (
        'not the rows the inventory-first tree sent in this state')
    assert (seen['owned_at_end'], seen['inventory']) == (LOT, 94.0), 'the lot and its stop are still there'


def test_a_stack_restored_from_a_snapshot_that_straddled_the_stops_placement_holds_the_strategys_close_for_adopt(
        tmp_path, monkeypatch):
    """The second state the copy order changes, and the one in which it holds
    back an exit. The entry filled before the snapshot (the lot is in both
    copies); its stop was placed between the two copies.

    ON THE INVENTORY-FIRST TREE (measured with this file's scenario at
    9e1b0fd1) this state sent what a quiet snapshot sends - ``SAID`` and
    ``[THE_STRATEGYS_STOP + ('Cancelled',), *EXITS]``, the lot sold, 90 left:
    the journal copy was the later one and held the stop's intent.

    JOURNAL FIRST, two rows differ, both on the executor's path:

    * the strategy's close is not sent (``EXITS[1]``, SELL 4 MKT, is absent)
      and its stop is not cancelled: it is a durable request that waits;
    * an operator's close routed through the executor answers PENDING with no
      order, where it answered SUBMITTED.

    Every exit on the direct path - the partial close, the stop, the limit
    exit, the reduction of the flip - is sent as it was; that reduction is
    for all 90 shares outside the strategy's lot, and the lot stays behind
    its stop (94 held, 4 of them the strategy's, the stop Submitted).

    The sentence that accepts it: the recommendation the owner took for
    decision 10 (17iv), "copy the order journal first, so a skewed snapshot
    leaves the exit waiting for `strategies adopt`". The release is D118's
    (`mmr strategies adopt`); `mmr close` on the direct path is not held."""
    seen = _restored_session(tmp_path, monkeypatch, 'before', stop='between')

    assert seen['copied'] == [JOURNAL, INVENTORY]
    assert seen['owned_at_start'] == LOT, 'the lot is in both copies'
    assert seen['said'] == [('a partial close', True, None),
                            ("the strategy's close", False, None),
                            ("an operator's close of the strategy's lot", False, 'PENDING'),
                            ('a protective stop', True, None),
                            ('a limit exit beside the stop', True, None),
                            ('a sell of more than is held', True, 'PARTIAL')]
    assert seen['orders'] == [THE_STRATEGYS_STOP + ('Submitted',), EXITS[0], *EXITS[2:]], (
        "the strategy's stop was cancelled, or an exit of the direct path is missing")
    assert (seen['owned_at_end'], seen['inventory']) == (LOT, 94.0), 'the lot and its stop are still there'
