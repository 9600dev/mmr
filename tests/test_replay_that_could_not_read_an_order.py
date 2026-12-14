"""A replay that could not read one of the broker's orders is not complete.

Owner decision 17b (2026-12-13): "a replay that skipped an order is
incomplete". Until then ``OrderLifecycleTracker._ingest_error`` was ONE slot:
an observation the tracker refused wrote it, and the journal worker cleared it
after any later write that landed. So whether a replay that contained an
unreadable order was acknowledged depended on what else the broker listed and
on thread timing (BUG-52; the pin is
tests/test_execution_replay_session.py::test_a_replay_with_an_order_the_tracker_could_not_read_is_never_acknowledged).

The rules, each held by a test below:

1. If the tracker refused an observation since the last ``begin_replay()``,
   ``mark_replay_complete()`` answers False and ``replay_required`` stays True -
   wherever the refused order stood in the broker's list and whatever was
   journaled after it.
2. Only the next ``begin_replay()`` forgets the refusal; a replay that then
   reads every order completes.
3. A journal write that failed in the worker and later lands clears as it
   always did.
4. While this connection's last TWO replays both read IB's whole answer and
   both ended incomplete for that reason alone, ``execution_snapshot`` leaves
   the replay to the 30 s retry. After ONE such replay the next snapshot
   replays at once, as it always did.
5. One ERROR per connection names what could not be read; its repeats are DEBUG.
"""
import asyncio
import itertools
import logging

import pytest
from ib_async.order import OrderStatus, Trade

from broker_truth_harness import broker_stack, control, until
from test_execution_replay_session import (AAA, ACCOUNT, BBB, MASTER, RETRY_EVERY, D, hand_built, journal,  # noqa: F401
                                           order, receipt, replay, script_session, unreadable_order)
from trader.trading.execution_replay import replay_execution_history
from trader.trading.trading_runtime import Trader

HISTORY = ('completedOrders', 'executions')


def readable(order_id):
    return Trade(BBB, order(order_id, order_id * 101), OrderStatus(
        orderId=order_id, clientId=7, permId=order_id * 101, status='Submitted'))


def unreadable(order_id):
    """Two different permanent ids: the tracker refuses to guess which order it is."""
    return Trade(AAA, order(order_id, order_id * 101), OrderStatus(
        orderId=order_id, clientId=7, permId=order_id * 101 + 5, status='Submitted'))


def listings():
    """Every order of a broker's answer holding k readable and m unreadable
    orders, for k in 0..3 and m in 0..2."""
    for k, m in itertools.product(range(4), range(3)):
        orders = [('readable', 20 + i) for i in range(k)] + [('unreadable', 40 + i) for i in range(m)]
        for listing in sorted(set(itertools.permutations(orders))):
            yield k, m, listing


# =============================================================================================
# Rule 1
# =============================================================================================
@pytest.mark.parametrize('journal_writes', ['after the whole answer was handed over', 'as each order is handed over'])
def test_no_listing_of_an_answer_with_an_unreadable_order_is_acknowledged(tmp_path, journal_writes):
    """Every permutation of k readable and m unreadable orders, with the
    journal's writes either held until the replay has handed over the whole
    answer or let run beside it: acknowledged exactly when m is 0."""
    from trader.data.event_store import EventStore
    from trader.trading.order_lifecycle import OrderLifecycleTracker
    checked = 0
    for number, (k, m, listing) in enumerate(listings()):
        tracker = OrderLifecycleTracker(EventStore(str(tmp_path / f'{journal_writes[:2]}{number}.duckdb')))
        try:
            session = [readable(oid) if kind == 'readable' else unreadable(oid) for kind, oid in listing]
            if journal_writes.startswith('after'):
                with tracker._journal.transaction():
                    asyncio.run(replay_execution_history(hand_built(session=session), tracker))
            else:
                asyncio.run(replay_execution_history(hand_built(session=session), tracker))
            control(tracker.flush(10.0), 'the journal drained')
            control({row['orderId'] for row in tracker.snapshot()} == {oid for kind, oid in listing
                                                                       if kind == 'readable'},
                    'the readable orders were ingested and no other')
            acknowledged = tracker.mark_replay_complete()
            assert acknowledged is (m == 0), (k, m, listing)
            assert tracker.health['replay_required'] is (m > 0), (k, m, listing)
            assert tracker.health['healthy'] is (m == 0), (k, m, listing)
            what, alone = tracker.replay_refusal()
            assert (bool(what), alone) == (m > 0, m > 0), (k, m, listing)
            checked += 1
        finally:
            tracker.close(timeout=2)
    assert checked == sum(1 for _ in listings()) and checked > 30


def test_a_refused_receipt_keeps_the_replay_incomplete_too(journal):
    """Not only a status: the execution of an order whose permanent ids
    contradict each other is refused the same way, and is named with its
    execution id."""
    bad = unreadable(17)
    fill = receipt(AAA, 'e-17', 17, 17 * 101)
    with journal.tracker._journal.transaction():
        asyncio.run(replay_execution_history(hand_built(session=[bad, readable(18)], fills=[fill]), journal.tracker))
    control(journal.tracker.flush(10.0), 'the journal drained')
    assert journal.tracker.mark_replay_complete() is False
    what, alone = journal.tracker.replay_refusal()
    assert alone is True
    assert 'order 17 ' in what and '1717 / 1722' in what and 'execution e-17' in what and 'AAA' in what
    assert 'contradictory broker permanent identities' in what


def test_a_full_queue_is_a_refusal_like_any_other(journal, monkeypatch):
    """An observation that did not fit the queue was not journaled. The
    replay that lost it is not complete, although later ones were written."""
    import queue as queue_module
    tracker = journal.tracker
    real_put = tracker._queue.put_nowait
    refused = []

    def full_once(item):
        if not refused:
            refused.append(item)
            raise queue_module.Full()
        return real_put(item)

    monkeypatch.setattr(tracker._queue, 'put_nowait', full_once)
    replay(journal, session=[readable(21), readable(22)])
    assert len(refused) == 1
    assert tracker.mark_replay_complete() is False
    assert 'broker event queue full' in tracker.health['error'] and tracker.health['replay_required'] is True
    assert 'order 21 ' in tracker.replay_refusal()[0]

    replay(journal, session=[readable(21), readable(22)])           # rule 2: the next replay reads them all
    assert tracker.mark_replay_complete() is True and tracker.health['healthy'] is True


# =============================================================================================
# Rule 2
# =============================================================================================
def test_the_next_replay_that_reads_every_order_completes(journal):
    """The order was unreadable in the first answer only."""
    tracker = journal.tracker
    replay(journal, session=[unreadable(17), readable(18)])
    assert tracker.mark_replay_complete() is False

    assert tracker.mark_replay_complete() is False, 'asking again forgets nothing'
    tracker.flush(10.0)
    assert tracker.mark_replay_complete() is False, 'nor does a drained journal'

    healed = Trade(AAA, order(17, 1717), OrderStatus(orderId=17, clientId=7, permId=1717, status='Submitted'))
    replay(journal, session=[healed, readable(18)])
    assert tracker.replay_refusal() == ('', False)
    assert tracker.mark_replay_complete() is True
    assert tracker.health['replay_required'] is False and tracker.health['healthy'] is True
    assert {row['orderId'] for row in tracker.snapshot()} == {17, 18}


def test_a_refusal_heard_between_replays_is_forgotten_by_the_replay_that_follows_it(journal):
    """A live status the tracker could not read makes it owe a replay; the
    replay that then reads every order pays the debt (the retry of
    tests/test_execution_replay_session.py rests on this)."""
    tracker = journal.tracker
    tracker.on_trade(unreadable_order())
    assert tracker.health['replay_required'] is True and tracker.replay_refusal()[0]
    replay(journal, session=[readable(18)])
    assert tracker.mark_replay_complete() is True and tracker.health['healthy'] is True


def test_a_refusal_is_forgotten_by_a_replay_whose_answer_holds_nothing_to_journal(journal):
    """The other half of BUG-52: the order has left the broker's list and
    nothing else is in it. Before, only a later journal write cleared the
    refusal, so with nothing to write the tracker owed a replay for ever and
    the 30 s retry repeated."""
    tracker = journal.tracker
    replay(journal, session=[unreadable(17)])
    assert tracker.mark_replay_complete() is False
    replay(journal)
    assert tracker.snapshot() == []
    assert tracker.mark_replay_complete() is True and tracker.health['healthy'] is True


# =============================================================================================
# Rule 3
# =============================================================================================
def test_a_journal_write_that_failed_and_then_landed_clears_as_it_always_did(journal, monkeypatch):
    """No observation was refused. The worker's write fails three times and
    then lands: while it fails the tracker says so and acknowledges nothing;
    afterwards the replay is acknowledged and the tracker is healthy."""
    tracker = journal.tracker
    real, failures = tracker._persist_observation, []

    def failing(row):
        if len(failures) < 3:
            failures.append(row)
            raise OSError('journal volume is full')
        return real(row)

    monkeypatch.setattr(tracker, '_persist_observation', failing)
    asyncio.run(replay_execution_history(hand_built(session=[readable(18)]), tracker))
    assert tracker.mark_replay_complete() is False, 'the observation is not in the journal yet'
    assert tracker.flush(10.0), tracker.health
    assert len(failures) == 3
    assert tracker.replay_refusal() == ('', False)
    assert tracker.health['error'] == ''
    assert tracker.mark_replay_complete() is True and tracker.health['healthy'] is True


def test_a_journal_write_that_is_failing_is_reported_and_is_not_a_refused_observation(journal, monkeypatch):
    tracker = journal.tracker
    monkeypatch.setattr(tracker, '_persist_observation',
                        lambda row: (_ for _ in ()).throw(OSError('journal volume is full')))
    asyncio.run(replay_execution_history(hand_built(session=[readable(18)]), tracker))
    for _ in range(200):
        if tracker.health['error']:
            break
        tracker._wake.set()
        asyncio.run(asyncio.sleep(0.01))
    assert 'journal volume is full' in tracker.health['error'] and tracker.health['healthy'] is False
    assert tracker.mark_replay_complete() is False
    assert tracker.replay_refusal() == ('', False), 'nothing was refused: the write is being retried'
    assert not tracker._ingest_error
    monkeypatch.undo()                                      # so that the fixture's close can drain the queue


def test_a_write_that_fails_beside_a_refused_observation_is_not_the_refusal_alone(journal, monkeypatch):
    """Rule 4 counts a replay that ended incomplete ONLY because an
    observation was refused. With a journal write failing as well the tracker
    says the refusal is not alone, and when the write lands it says it is -
    the landed write having cleared nothing of the refusal."""
    tracker = journal.tracker
    real, failing = tracker._persist_observation, [True]
    monkeypatch.setattr(tracker, '_persist_observation',
                        lambda row: (_ for _ in ()).throw(OSError('locked')) if failing[0] else real(row))
    asyncio.run(replay_execution_history(hand_built(session=[unreadable(17), readable(18)]), tracker))
    for _ in range(200):
        if 'locked' in tracker.health['error']:
            break
        tracker._wake.set()
        asyncio.run(asyncio.sleep(0.01))
    what, alone = tracker.replay_refusal()
    assert what and alone is False
    assert 'locked' in tracker.health['error'] and 'contradictory' in tracker.health['error']

    failing[0] = False
    assert tracker.flush(10.0), tracker.health
    what, alone = tracker.replay_refusal()
    assert what and alone is True
    assert tracker.health['error'] == 'contradictory broker permanent identities; execution replay required'
    assert tracker.mark_replay_complete() is False


# =============================================================================================
# Rules 4 and 5, on the production stack
# =============================================================================================
CONTRADICTED: set = set()


@pytest.fixture(autouse=True)
def a_broker_that_can_contradict_itself(monkeypatch):
    """The scripted gateway reports an order as TWS does: openOrder, then
    orderStatus. For an order in ``CONTRADICTED`` the status it sends names
    ANOTHER permanent id than the order - every time it lists the order, so
    the session's Trade carries two permanent ids for as long as the order is
    in that set, whatever is asked of the broker in between."""
    from broker_truth_harness import ScriptedGateway
    CONTRADICTED.clear()
    real = ScriptedGateway._send_order

    def send(wrapper, broker_order_):
        real(wrapper, broker_order_)
        if broker_order_.order.orderId in CONTRADICTED:
            contradict(wrapper, broker_order_)

    monkeypatch.setattr(ScriptedGateway, '_send_order', staticmethod(send))
    yield
    CONTRADICTED.clear()


def contradict(wrapper, broker_order_, by=100000):
    o = broker_order_.order
    wrapper.orderStatus(o.orderId, broker_order_.status, broker_order_.filled, broker_order_.remaining,
                        broker_order_.avg_price, o.permId + by, 0, D(0), o.clientId, '', D(0))


def make_unreadable(stack, broker_order_):
    """From now on the broker's status for this order contradicts its
    permanent id, and every replay hands that Trade to the tracker."""
    CONTRADICTED.add(broker_order_.order.orderId)
    contradict(stack.ib.wrapper, broker_order_)


def make_readable_again(stack, broker_order_):
    CONTRADICTED.discard(broker_order_.order.orderId)
    contradict(stack.ib.wrapper, broker_order_, by=0)


def history_requests(stack) -> int:
    return sum(stack.gateway.count(name, stack.ib) for name in HISTORY)


async def a_stack_with_an_order_it_cannot_read(stack, monkeypatch):
    monkeypatch.setattr(Trader, '_EXECUTION_REPLAY_RETRY_S', RETRY_EVERY)
    clock = stack.own_the_clock()
    _entry, stop, _cover, _foreign = script_session(stack.gateway)
    await stack.connect()
    await stack.settled()
    control(stack.trader._history_replayed() and stack.tracker.health['healthy'], 'a clean connection')
    make_unreadable(stack, stop)
    await stack.settled()
    control(stack.tracker.health['replay_required'] is True, 'the tracker owes a replay')
    return clock, stop


def errors_naming_the_order(caplog) -> list:
    return [record for record in caplog.records
            if record.levelno == logging.ERROR and 'broker execution replay is NOT complete' in record.getMessage()]


@pytest.mark.asyncio
async def test_after_two_refused_replays_the_snapshot_leaves_the_replay_to_the_retry(tmp_path, monkeypatch, caplog):
    """The broker lists an order the tracker cannot read, and goes on listing it.

    The first snapshot replays (today's recovery of a refusal that happened
    once). It is refused again, and so is the second snapshot's. From then on
    ten snapshots ask IB for no history at all - before, each asked twice -
    and one period of the retry asks once. No answer of a snapshot differs.
    When the order can be read again the retry's replay is acknowledged, and
    the count starts again: a refusal after that is recovered by the very next
    snapshot."""
    caplog.set_level(logging.DEBUG)
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        clock, stop = await a_stack_with_an_order_it_cannot_read(stack, monkeypatch)
        tracker, trader = stack.tracker, stack.trader
        asked = history_requests(stack)

        first = await trader.execution_snapshot()
        assert history_requests(stack) == asked + 2, 'after NO refused replay the snapshot replays'
        assert tracker.health['replay_required'] is True
        second = await trader.execution_snapshot()
        assert history_requests(stack) == asked + 4, 'after ONE refused replay the snapshot still replays at once'
        assert trader._execution_replay_refused == (stack.ib, 2)

        answers = []
        for _ in range(10):
            answers.append(await trader.execution_snapshot())
        assert history_requests(stack) == asked + 4, 'after TWO in a row the snapshot asks for no history'
        for snapshot in [second] + answers:
            assert {key: snapshot[key] for key in (
                'complete', 'executions_complete', 'orders_complete', 'positions_complete', 'journal_healthy')} == {
                key: first[key] for key in (
                    'complete', 'executions_complete', 'orders_complete', 'positions_complete', 'journal_healthy')}
            assert [(row['permId'], row['status']) for row in snapshot['orders']] == [
                (row['permId'], row['status']) for row in first['orders']]
        assert first['journal_healthy'] is False and first['executions_complete'] is True

        # rule 5: one ERROR for the connection, naming the order; the repeat was not an ERROR
        named, = errors_naming_the_order(caplog)
        assert 'order 18 ' in named.getMessage() and '1818 / 101818' in named.getMessage()
        assert 'contradictory broker permanent identities' in named.getMessage()
        assert any(record.levelno == logging.DEBUG and 'still not complete' in record.getMessage()
                   for record in caplog.records)

        # the 30 s retry is the one that asks now
        assert clock.advance(RETRY_EVERY) == 1
        await stack.gateway.received('executions', ib=stack.ib, count=(asked + 6) // 2)
        # ... and let that replay END before the broker says anything new: a status heard while it still
        # waits for the journal is one more thing in its way, and it is then not "the refusal alone"
        await until(lambda: not trader._execution_replay_lock.locked(), 'the retry\'s replay to end')
        await stack.settled()
        assert trader._execution_replay_refused == (stack.ib, 3)
        assert history_requests(stack) == asked + 6 and tracker.health['replay_required'] is True
        assert len(errors_naming_the_order(caplog)) == 1

        # the order can be read again: nothing replays until the retry does, and that replay is acknowledged
        make_readable_again(stack, stop)
        await stack.settled()
        await trader.execution_snapshot()
        assert history_requests(stack) == asked + 6 and tracker.health['replay_required'] is True
        assert clock.advance(RETRY_EVERY) == 1
        await until(lambda: not tracker.health['replay_required'], 'the retry\'s replay to be acknowledged')
        await until(lambda: not trader._execution_replay_lock.locked(), 'the retry\'s replay to end')
        assert history_requests(stack) == asked + 8 and tracker.health['healthy'] is True
        assert trader._execution_replay_refused == (stack.ib, 0), 'a replay that completes resets the count'

        # ... so a refusal after it is recovered by the next snapshot, as it always was
        make_unreadable(stack, stop)
        make_readable_again(stack, stop)
        await stack.settled()
        assert tracker.health['replay_required'] is True
        healed = await trader.execution_snapshot()
        assert history_requests(stack) == asked + 10
        assert tracker.health['healthy'] is True and healed['journal_healthy'] is True


@pytest.mark.asyncio
async def test_a_new_connection_starts_its_own_count_and_names_the_order_again(tmp_path, monkeypatch, caplog):
    caplog.set_level(logging.DEBUG)
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        _clock, stop = await a_stack_with_an_order_it_cannot_read(stack, monkeypatch)
        trader = stack.trader
        await trader.execution_snapshot()
        await trader.execution_snapshot()
        old = stack.ib
        assert trader._replay_left_to_the_retry() is True and len(errors_naming_the_order(caplog)) == 1

        stack.gateway.drop()
        await stack.connect()                                   # the broker still lists the order as it did
        await stack.settled()
        assert stack.ib is not old and stack.tracker.health['replay_required'] is True
        assert trader._execution_replay_refused == (stack.ib, 1), 'the new connection\'s setup replayed once'
        assert trader._replay_left_to_the_retry() is False
        assert len(errors_naming_the_order(caplog)) == 2, 'one ERROR per connection'
        asked = history_requests(stack)
        await trader.execution_snapshot()
        assert history_requests(stack) == asked + 2, 'the count of the connection before does not hold this one back'
        assert trader._execution_replay_refused == (stack.ib, 2)
        assert len(errors_naming_the_order(caplog)) == 2, 'its repeat is not an ERROR'
        assert stop.order.orderId in CONTRADICTED


@pytest.mark.asyncio
async def test_a_replay_that_failed_between_two_refused_ones_breaks_the_run(tmp_path, monkeypatch):
    """"The last TWO replays both finished their IB requests": a replay whose
    history request got no answer in between is not one of them, and the
    snapshot goes on replaying."""
    from test_execution_replay_session import give_up_on_a_history_request_after
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        await a_stack_with_an_order_it_cannot_read(stack, monkeypatch)
        trader = stack.trader
        await trader.execution_snapshot()
        assert trader._execution_replay_refused == (stack.ib, 1)
        give_up_on_a_history_request_after(monkeypatch, 0.05)
        stack.gateway.lose('completedOrders', 1)
        await trader.execution_snapshot()
        assert trader._execution_replay_refused == (stack.ib, 0) and trader._history_replayed() is False
        asked = history_requests(stack)
        await trader.execution_snapshot()
        assert history_requests(stack) == asked + 2 and trader._execution_replay_refused == (stack.ib, 1)
        assert trader._replay_left_to_the_retry() is False


@pytest.mark.asyncio
async def test_without_this_connections_retry_the_snapshot_stays_the_one_that_asks(tmp_path, monkeypatch):
    """The snapshot may leave the replay to the retry only where a retry is
    armed for THIS connection. Where setup_subscriptions did not get as far
    as arming it, nothing else would ever replay."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        await a_stack_with_an_order_it_cannot_read(stack, monkeypatch)
        trader = stack.trader
        await trader.execution_snapshot()
        await trader.execution_snapshot()
        assert trader._replay_left_to_the_retry() is True
        trader._execution_replay_retry_ib = None             # as on a connection whose setup stopped short
        asked = history_requests(stack)
        await trader.execution_snapshot()
        assert history_requests(stack) == asked + 2


def test_a_tracker_that_cannot_say_what_it_refused_is_never_counted():
    """Harness trackers (a stub, a mock) answer mark_replay_complete with
    whatever they answer: only a real False from a tracker that names a
    refusal is counted."""
    from types import SimpleNamespace
    from unittest.mock import MagicMock
    trader = Trader.__new__(Trader)
    ib = object()
    for tracker, acknowledged in ((MagicMock(), MagicMock()), (SimpleNamespace(), False), (SimpleNamespace(), None),
                                  (SimpleNamespace(replay_refusal=lambda: None), False),
                                  (SimpleNamespace(replay_refusal=lambda: ('', False)), False),
                                  (SimpleNamespace(replay_refusal=lambda: ('order 1', True)), True)):
        trader._note_replay_acknowledgement(ib, tracker, acknowledged)
        assert trader._execution_replay_refused == (ib, 0)
    trader._note_replay_acknowledgement(ib, SimpleNamespace(replay_refusal=lambda: ('order 1', True)), False)
    assert trader._execution_replay_refused == (ib, 1)
    trader._note_replay_acknowledgement(ib, SimpleNamespace(replay_refusal=lambda: ('order 1', False)), False)
    assert trader._execution_replay_refused == (ib, 0), 'something else was in the way as well'
