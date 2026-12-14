"""'Execution history replayed' is a fact of the connection that replayed.

Owner decision 17b (BUG-53): every reconnect installs a fresh ``IB()``, and a
replay completed on an earlier one says nothing about what this one would
report. ``Trader._history_replayed`` is the one predicate; five places read
it where they read the bare flag before:

* the reservation view (``broker_view_complete``: the phantom rule, the legacy
  rule and the operator's settlement all hang on it);
* ``execution_snapshot`` - whether it replays first, and ``executions_complete``
  / ``complete``;
* the early return of ``_replay_broker_executions``;
* the 30 s retry.

The differential of exits for this change is
tests/test_exits_on_a_connection_that_has_not_replayed.py; the production
stack's pin is
tests/test_setup_subscriptions_wiring.py::test_a_snapshot_never_vouches_for_history_this_connection_has_not_replayed.
"""
import asyncio
import itertools
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from reconnect_harness import LinkWorld, stock
from review.test_review_order_contract import _coordinated_trader

AAPL = stock(265598, 'AAPL')
CURRENT, OLDER, NEVER_ASSIGNED, UNBOUND = 'current', 'older', 'never assigned', 'None (as __init__ leaves it)'
TABLE = list(itertools.product([True, False], [CURRENT, OLDER, NEVER_ASSIGNED, UNBOUND], [False, True]))


def _trader(tmp_path, flag, bound, replay_owed):
    """The review harness's trader in one cell of the table. Its replay
    requests fail, so that a reader which goes on to replay cannot make the
    history read behind the table's back; every request is counted."""
    trader = _coordinated_trader(tmp_path)              # sets the bare flag True and never assigns the binding
    assert '_execution_history_ib' not in vars(trader), 'control: the harness never assigned the binding'
    broker = trader.client.ib
    broker.reqCompletedOrdersAsync = AsyncMock(side_effect=ConnectionError('history unavailable'))
    broker.reqExecutionsAsync = AsyncMock(return_value=[])
    broker.trades = lambda: []
    trader._execution_history_ready = flag
    if bound == CURRENT:
        trader._execution_history_ib = broker
    elif bound == OLDER:
        trader._execution_history_ib = SimpleNamespace(isConnected=lambda: True)   # the IB() before this one
    elif bound == UNBOUND:
        trader._execution_history_ib = None
    if replay_owed:
        trader.order_tracker.begin_replay()
    return trader


def _replayed(flag, bound) -> bool:
    """The rule, written out: set, and bound to the current IB (an object on
    which the binding was never assigned reads as bound to its current IB)."""
    return flag and bound in (CURRENT, NEVER_ASSIGNED)


@pytest.mark.parametrize('flag,bound,replay_owed', TABLE, ids=[
    f'{"set" if flag else "clear"}|{bound}|{"replay owed" if owed else "nothing owed"}' for flag, bound, owed in TABLE])
@pytest.mark.parametrize('reader', ['predicate', 'reservation view', 'replay early return', 'retry tick',
                                    'snapshot replays first', 'snapshot executions_complete'])
@pytest.mark.asyncio
async def test_every_reader_answers_replayed_only_for_the_connection_that_replayed(
        tmp_path, reader, flag, bound, replay_owed):
    trader = _trader(tmp_path, flag, bound, replay_owed)
    asked = trader.client.ib.reqCompletedOrdersAsync
    replayed = _replayed(flag, bound)
    settled = replayed and not replay_owed              # what every reader but the predicate goes by
    try:
        if reader == 'predicate':
            assert trader._history_replayed() is replayed
        elif reader == 'reservation view':
            assert trader._reservation_view(trader.ib_account, [])['broker_view_complete'] is settled
        elif reader == 'replay early return':
            assert await trader._replay_broker_executions() is settled
            assert asked.await_count == (0 if settled else 1), 'returned early exactly when nothing was owed'
        elif reader == 'retry tick':
            task = trader._retry_execution_replay_if_required()
            assert (task is None) is settled
            if task is not None:
                await task
        elif reader == 'snapshot replays first':
            await trader.execution_snapshot()
            assert asked.await_count == (0 if settled else 1)
        else:
            snapshot = await trader.execution_snapshot()
            assert snapshot['executions_complete'] is settled
            assert snapshot['complete'] is settled
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
async def test_a_replay_on_the_current_connection_binds_it_and_a_failed_one_clears_both(tmp_path):
    trader = _trader(tmp_path, False, UNBOUND, False)
    broker = trader.client.ib
    try:
        broker.reqCompletedOrdersAsync = AsyncMock(return_value=[])
        assert await trader._replay_broker_executions() is True
        assert trader._execution_history_ready is True and trader._execution_history_ib is broker
        assert trader._history_replayed() is True

        trader.order_tracker.begin_replay()             # the tracker comes to owe one, and it cannot be read
        broker.reqCompletedOrdersAsync = AsyncMock(side_effect=ConnectionError('history unavailable'))
        assert await trader._replay_broker_executions() is False
        assert trader._execution_history_ready is False and trader._execution_history_ib is None
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
async def test_a_replay_that_ends_after_its_connection_was_replaced_marks_nothing_ready(tmp_path):
    """Rule 3. The answers arrive; while they were awaited the reconnect
    installed a new IB(). What was read is the old connection's: no flag, no
    binding, no completion instant, and the tracker still owes a replay (so
    opens stay refused and the new connection replays for itself)."""
    trader = _trader(tmp_path, False, UNBOUND, False)
    old = trader.client.ib
    new = SimpleNamespace(**vars(old))
    trader._execution_replay_completed_epoch = None

    async def answered_after_the_connection_was_replaced(*_args):
        trader.client.ib = new
        return []

    old.reqCompletedOrdersAsync = AsyncMock(side_effect=answered_after_the_connection_was_replaced)
    try:
        assert await trader._replay_broker_executions() is False
        assert trader._history_replayed() is False
        assert trader._execution_history_ready is False and trader._execution_history_ib is None
        assert trader.order_tracker.health['replay_required'] is True
        assert trader._execution_replay_completed_at is None and trader._execution_replay_completed_epoch is None
        assert trader._reservation_view(trader.ib_account, [])['broker_view_complete'] is False

        # the new connection then replays for itself, and that one counts
        new.reqCompletedOrdersAsync = AsyncMock(return_value=[])
        assert await trader._replay_broker_executions() is True
        assert trader._execution_history_ib is new and trader._history_replayed() is True
        assert trader.order_tracker.health['replay_required'] is False
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.asyncio
async def test_a_snapshot_whose_connection_is_replaced_while_it_reads_does_not_vouch_for_the_new_one(tmp_path):
    """The history was replayed on the connection the snapshot started on;
    the reconnect installs a new IB() while its positions read is awaited.
    What the snapshot says of the history is said of the connection it ends
    on, and that one has replayed nothing."""
    trader = _trader(tmp_path, True, CURRENT, False)
    old = trader.client.ib
    new = SimpleNamespace(**vars(old))
    positions = old.reqPositionsAsync

    async def answered_after_the_connection_was_replaced(*args):
        answer = await positions(*args)
        trader.client.ib = new
        return answer

    old.reqPositionsAsync = answered_after_the_connection_was_replaced
    try:
        snapshot = await trader.execution_snapshot()
        assert (snapshot['executions_complete'], snapshot['complete']) == (False, False)
        assert old.reqCompletedOrdersAsync.await_count == 0, 'control: it had no replay to make when it started'
    finally:
        trader.order_tracker.close(timeout=1)


# --------------------------------------------------------------------------------------------
# The production stack (tests/reconnect_harness.py)
# --------------------------------------------------------------------------------------------
@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch, order_path=True)
    world.hold(AAPL, 100.0, 150.25)
    world.start()
    yield world
    world.close()


def test_a_real_trader_starts_unbound_and_its_first_setup_binds_the_connection_it_ran_on(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch)
    try:
        trader = world.trader
        assert vars(trader)['_execution_history_ib'] is None, 'Trader.__init__ assigns it: no real Trader is "never assigned"'
        assert trader._history_replayed() is False
        world.start()
        assert trader._execution_history_ready is True and trader._execution_history_ib is world.ib
        assert trader._history_replayed() is True
    finally:
        world.close()


def test_the_reset_in_setup_clears_the_binding_with_the_flag(world):
    """While the new connection's setup is waiting for its replay's answer,
    neither the flag nor the binding says anything; when the answer has come
    the binding is the NEW connection."""
    trader, before = world.trader, world.ib
    world.settle()
    assert trader._execution_history_ib is before, 'control: bound to the connection that replayed'
    world.gateway.fail('completedOrders', 'silent', 2)      # setup's own replay: no answer for its 5 s
    world.drop()
    world.until(lambda: len(world.gateway.sessions) == 2 and len(world.gateway.session.asked('completedOrders')) == 2)
    assert 'allOpenOrders' not in world.gateway.session.names(), 'control: setup is inside its replay'
    assert trader._execution_history_ready is False and trader._execution_history_ib is None
    assert trader._history_replayed() is False

    world.reconnected()
    world.advance(31)                                       # the 30 s retry reads it
    assert trader._execution_history_ready is True and trader._execution_history_ib is world.ib
    assert world.ib is not before and trader._history_replayed() is True


def test_from_the_drop_to_the_end_of_the_new_setup_nothing_goes_by_the_old_replay(world):
    """At each step - socket down, a new IB() installed and refused, the new
    connection's API up with setup not yet run - the reservation view (what
    the phantom rule, the legacy rule and the operator's settlement go by) is
    not complete; after the new connection's own replay it is, as before the
    drop. (A settlement and an exit in that window, over a real claim:
    tests/test_exits_on_a_connection_that_has_not_replayed.py, scenario 6.)"""
    trader, before = world.trader, world.ib

    def view_complete() -> bool:
        return trader._reservation_view(trader.ib_account, [])['broker_view_complete']

    world.settle()
    assert view_complete() is True, 'control: before the drop'

    world.gateway.connects.extend(['refuse'] * 2)
    world.gateway.fail('executions', 'silent', 1)
    world.drop()
    world.settle()
    steps = [('socket down', view_complete())]
    world.until(lambda: len(world.gateway.attempts) == 3)   # two refused attempts: each installed a new IB()
    assert world.ib is not before and not world.ib.isConnected()
    steps.append(('new IB installed, refused', view_complete()))
    world.until(lambda: len(world.gateway.sessions) == 2 and bool(world.gateway.session.asked('executions')))
    assert world.ib.isConnected() and 'pnl' not in world.gateway.session.names()
    steps.append(('API up, setup not run', view_complete()))
    assert steps == [('socket down', False), ('new IB installed, refused', False), ('API up, setup not run', False)]

    world.reconnected()
    assert world.set_up() and view_complete() is True


@pytest.mark.xfail(strict=True, reason=(
    'decision needed: 17b (D01, the outage guard) - the brief has execution_snapshot start its own replay only '
    'while the socket is connected. Not built: 108 rows of the landed table '
    'tests/test_execution_snapshot_scope.py::test_a_snapshot_is_complete_only_when_nothing_at_all_went_wrong '
    '(socket gone x history replayed now) require a snapshot on a gone socket to replay, and the brief names no '
    'test for revision. Without the guard every snapshot of an outage asks a dead socket and logs one WARNING.'))
def test_snapshots_during_an_outage_start_no_replay_and_log_no_replay_warning(world, caplog):
    before = world.ib
    world.settle()
    world.gateway.down = True
    world.drop()
    world.advance(40)                                       # several attempts: the IB object was replaced
    assert not world.ib.isConnected() and world.ib is not before
    with caplog.at_level(logging.WARNING):
        snapshots = [world.run(world.trader.execution_snapshot()) for _ in range(5)]
    assert [(s['complete'], s['executions_complete']) for s in snapshots] == [(False, False)] * 5
    assert [r.getMessage() for r in caplog.records if 'replay incomplete' in r.getMessage()] == []
