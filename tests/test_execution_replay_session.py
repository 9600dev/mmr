"""After a disconnect, everything the broker still reports is re-observed.

``replay_execution_history`` is what turns "the socket is back" into "MMR knows
what happened": it suspends opens, asks the broker for completed orders and
executions, and feeds the tracker every order of the session and every fill.
Until 2026-12-10 every test handed it ``trades=lambda: []`` - so dropping the
session's orders from the replay, not replaying their own fills, inverting the
side of a fill that matches no order, and ignoring a replay the tracker itself
had asked for all passed the suite.

Two layers, deliberately:

* the REAL library - a bare ib_async ``IB`` (or the whole Trader stack)
  connected to the scripted gateway of ``tests/broker_truth_harness.py``, so the
  trades, fills and statuses are the objects ib_async builds from TWS's
  answers (a completed order arrives with order id 0 and client id 0; the
  startup sync has already attached each execution to its Trade; quantities
  are Decimals);
* a hand-built ``ib`` for the shapes the library cannot be made to produce on
  demand (a terminal order missing from the completed list, a status word per
  row of a table). The Trade / Order / Fill objects are still ib_async's.

Not a unit book: two instruments, a buy and a sell side, two clients that
both own an order numbered 17, a second account, fractional and odd
quantities.

Where the question is what the replay HANDS the tracker (each order and each
receipt once, in the broker's order) a recorder stands in for it; everywhere
else the tracker, its journal and the event store are real.
"""
import asyncio
import datetime as dt
import os
from decimal import Decimal as D
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from ib_async.objects import CommissionReport, Execution, Fill
from ib_async.order import Order, OrderStatus, Trade

from broker_truth_harness import (SESSION, ScriptedGateway, broker_order, broker_stack, connected_ib, control,
                                  fill_events, stock, until)
from trader.data.event_store import EventStore, EventType
from trader.trading import execution_replay
from trader.trading.execution_replay import replay_execution_history
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trader.trading.trading_runtime import Trader

ACCOUNT, MASTER = 'DU_REPLAY', 'U_MASTER'
AAA, BBB = stock('AAA', 111), stock('BBB', 222)
TERMINAL = ['Filled', 'Cancelled', 'ApiCancelled', 'Inactive']
WORKING = ['PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel', 'ValidationError']
# The replay retry's period where a test owns the clock: sooner than anything
# else setup_subscriptions arms (the PnL push at 10 s, the pulse at 30 s), so
# that one period passing runs the retry and nothing beside it.
RETRY_EVERY = 1.0


@pytest.fixture
def journal(tmp_path):
    """A tracker on an empty journal: a process that has just started."""
    store = EventStore(str(tmp_path / 'events.duckdb'))
    tracker = OrderLifecycleTracker(store)
    yield SimpleNamespace(tracker=tracker, store=store,
                          rows=lambda: {row['permId'] or row['orderId']: row for row in tracker.snapshot()},
                          fills=lambda: fill_events(store))
    tracker.close(timeout=2)


async def replayed(ib, tracker, **kwargs) -> int:
    count = await replay_execution_history(ib, tracker, **kwargs)
    assert await asyncio.to_thread(tracker.flush, 10.0), tracker.health
    return count


async def gives_up_by_itself(replay) -> None:
    """The replay ends with TimeoutError through its OWN bound. A replay with
    no bound is stopped here after five seconds and reported as a failure -
    not as a timeout that could be mistaken for the expected one."""
    task = asyncio.ensure_future(replay)
    done, _pending = await asyncio.wait({task}, timeout=5.0)
    if not done:
        task.cancel()
        pytest.fail('the replay was still waiting for the broker five seconds after its bound')
    with pytest.raises(asyncio.TimeoutError):
        task.result()


# =============================================================================================
# The real library
# =============================================================================================
def script_session(gateway):
    """A buy of 100 AAA that has traded 40.5 so far, the stop behind those
    shares, a buy-to-cover on BBB that has not traded - and the master
    account's own order 17, which is not ours."""
    entry = broker_order(AAA, order_id=17, perm_id=1717, account=ACCOUNT, action='BUY', quantity=100,
                         owner='orb', intent='i-entry', lmtPrice=10)
    stop = broker_order(AAA, order_id=18, perm_id=1818, account=ACCOUNT, action='SELL', quantity='40.5',
                        order_type='STP', owner='orb', intent='i-stop', status='PreSubmitted', auxPrice=9)
    cover = broker_order(BBB, order_id=19, perm_id=1919, account=ACCOUNT, action='BUY', quantity=7,
                         owner='vwap', intent='i-cover', lmtPrice=19)
    foreign = broker_order(BBB, order_id=17, perm_id=9917, account=MASTER, action='SELL', quantity=5000,
                           owner='desk', client_id=9, lmtPrice=21)
    gateway.orders += [entry, stop, cover, foreign]
    gateway.execute(entry, '40.5', '10.02', exec_id='entry-1', at=SESSION.at, heard=False)
    return entry, stop, cover, foreign


@pytest.mark.asyncio
async def test_working_orders_of_the_session_are_re_observed_with_the_broker_s_status_and_fill(journal):
    """A restart (or a reconnect) must not lose a working order: after the
    replay the tracker holds the part-filled entry and both working exits with
    the broker's own status and executed quantity, and the ledger has the 40.5
    shares that traded - once, at their price, with their execution id."""
    gateway = ScriptedGateway([ACCOUNT, MASTER])
    script_session(gateway)
    async with connected_ib(gateway) as ib:
        assert {trade.order.permId for trade in ib.trades()} == {1717, 1818, 1919}, 'the session knows three orders'
        assert await replayed(ib, journal.tracker) == 1, 'the number of executions in the broker\'s answer'

    rows = journal.rows()
    assert set(rows) == {1717, 1818, 1919}
    entry, stop, cover = rows[1717], rows[1818], rows[1919]
    assert (entry['status'], entry['filled'], entry['remaining'], entry['fillQuantityKnown']) == (
        'Submitted', 40.5, 59.5, True)
    assert (entry['action'], entry['orderType'], entry['orderId'], entry['clientId']) == ('BUY', 'LMT', 17, 7)
    assert (stop['status'], stop['action'], stop['orderType'], stop['filled'], stop['remaining']) == (
        'PreSubmitted', 'SELL', 'STP', 0, 40.5)
    assert (cover['status'], cover['action'], cover['conId'], cover['remaining']) == ('Submitted', 'BUY', 222, 7)
    assert [(e.action, e.quantity, e.price, e.strategy_name, e.conid, e.order_id, e.metadata['execId'])
            for e in journal.fills()] == [('BUY', 40.5, 10.02, 'orb', 111, 17, 'entry-1')]
    assert journal.tracker.mark_replay_complete() is True


@pytest.mark.asyncio
async def test_a_fill_the_session_heard_is_replayed_even_when_the_history_answer_omits_it(journal):
    """IB's execution history is bounded; the session's own Trade still carries
    the fill it heard live. A replay owed because the tracker lost that
    callback must find it there."""
    gateway = ScriptedGateway([ACCOUNT, MASTER])
    entry = broker_order(AAA, order_id=17, perm_id=1717, account=ACCOUNT, action='BUY', quantity=100,
                         owner='orb', intent='i-entry', lmtPrice=10)
    gateway.orders.append(entry)
    async with connected_ib(gateway) as ib:
        gateway.execute(entry, 40, '10.02', exec_id='heard-live', at=SESSION.at, report_status=False)
        trade, = ib.trades()
        assert [fill.execution.execId for fill in trade.fills] == ['heard-live']
        gateway.executions.clear()                          # ... and the history answer no longer has it
        assert await replayed(ib, journal.tracker) == 0

    row = journal.rows()[1717]
    assert (row['filled'], row['remaining'], row['status']) == (40, 60, 'Submitted')
    assert [(e.quantity, e.price, e.metadata['execId']) for e in journal.fills()] == [(40, 10.02, 'heard-live')]


@pytest.mark.asyncio
@pytest.mark.parametrize('action,side', [('BUY', 'BOT'), ('SELL', 'SLD')])
async def test_a_fill_whose_order_the_broker_no_longer_lists_keeps_its_side_owner_and_account(journal, action, side):
    """An execution can outlive every listing of its order. The ledger row is
    then built from the execution alone: its side must be the execution's (a
    sold share booked as bought doubles a position on paper), with its owner,
    instrument, order id and account - and its quantity only a lower bound."""
    gateway = ScriptedGateway([ACCOUNT, MASTER])
    gone = broker_order(BBB, order_id=41, perm_id=4141, account=ACCOUNT, action=action, quantity=25,
                        owner='vwap', intent='i-gone', lmtPrice=20)
    execution = gateway.execute(gone, 10, '20.5', exec_id='orphan', at=SESSION.at, heard=False)
    assert execution.side == side
    async with connected_ib(gateway) as ib:                 # gateway.orders is empty: no listing anywhere
        assert ib.trades() == []
        assert await replayed(ib, journal.tracker) == 1

    row = journal.rows()[4141]
    assert (row['action'], row['orderRef'], row['clientIntentId'], row['conId'], row['symbol']) == (
        action, 'vwap', 'i-gone', 222, 'BBB')
    assert (row['orderId'], row['clientId'], row['account']) == (41, 7, ACCOUNT)
    assert (row['status'], row['filled'], row['fillQuantityKnown'], row['remaining']) == ('Unknown', 10, False, None)
    event, = journal.fills()
    assert (event.action, event.quantity, event.price, event.strategy_name, event.conid, event.order_id) == (
        action, 10, 20.5, 'vwap', 222, 41)


@pytest.mark.asyncio
async def test_a_completed_order_s_receipt_proves_only_what_it_shows(journal):
    """TWS lists a cancelled order as completed without its executed quantity,
    and the history answer holds one receipt for 40 of 100. Forty is what is
    proven; calling it final would retire 60 shares the order may have traded
    before the history window."""
    gateway = ScriptedGateway([ACCOUNT, MASTER])
    cancelled = broker_order(AAA, order_id=17, perm_id=1717, account=ACCOUNT, action='BUY', quantity=100,
                             owner='orb', intent='i-entry', lmtPrice=10)
    cancelled.reports_completed_quantity = False
    gateway.orders.append(cancelled)
    gateway.execute(cancelled, 40, '10.02', exec_id='entry-1', at=SESSION.at, heard=False)
    cancelled.status = 'Cancelled'
    async with connected_ib(gateway) as ib:
        done, = ib.trades()
        assert (done.order.orderId, done.order.clientId, done.orderStatus.status) == (0, 0, 'Cancelled'), (
            'a completed order as TWS reports it: by permanent id only')
        assert await replayed(ib, journal.tracker) == 1

    row = journal.rows()[1717]
    assert (row['filled'], row['status'], row['brokerStatus'], row['fillQuantityKnown'], row['remaining']) == (
        40, 'Unknown', 'Cancelled', False, None)
    assert (row['orderId'], row['clientId']) == (17, 7), 'the receipt supplies the ids the completed order lacks'
    assert [(e.quantity, e.price) for e in journal.fills()] == [(40, 10.02)]


@pytest.mark.asyncio
async def test_a_cancellation_the_session_never_heard_is_learned_from_the_replay(journal):
    """The entry trades 40 (heard live); then the broker cancels the remainder
    and that status never reaches the client. The tracker - like every reader
    of the session - still believes the order is working: a cancelled exit
    would count as standing. The replay is what repairs it: the broker lists
    the order as completed, and afterwards the tracker says cancelled, with
    one cancellation row and the 40 shares in the ledger once.

    This leans on ib_async, and says so: a completed-order report for an order
    the session already holds comes back as the session's OWN Trade with the
    terminal status mirrored onto it - not as a second object carrying the
    same permanent id beside a stale working one, which the replay would then
    be handed twice."""
    gateway = ScriptedGateway([ACCOUNT, MASTER])
    entry = broker_order(AAA, order_id=17, perm_id=1717, account=ACCOUNT, action='BUY', quantity=100,
                         owner='orb', intent='i-entry', lmtPrice=10)
    gateway.orders.append(entry)
    async with connected_ib(gateway) as ib:
        ib.orderStatusEvent.connect(journal.tracker.on_trade, keep_ref=True)        # the two feeds, as wired live
        ib.execDetailsEvent.connect(journal.tracker.on_execution, keep_ref=True)
        gateway.execute(entry, 40, '10.02', exec_id='heard-live', at=SESSION.at)
        assert await asyncio.to_thread(journal.tracker.flush, 10.0)
        held, = ib.trades()
        before = journal.rows()[1717]
        assert (held.orderStatus.status, before['status'], before['filled'], before['remaining']) == (
            'Submitted', 'Submitted', 40, 60)

        entry.status = 'Cancelled'                          # at the broker; no status is pushed
        assert await replayed(ib, journal.tracker) == 1
        session = ib.trades()
        assert len(session) == 1 and session[0] is held and held.orderStatus.status == 'Cancelled', (
            'ib_async: one Trade for one order, the terminal status mirrored onto it')

    row = journal.rows()[1717]
    assert (row['status'], row['brokerStatus'], row['filled'], row['orderId'], row['clientId']) == (
        'Cancelled', 'Cancelled', 40, 17, 7)
    assert [(e.quantity, e.price, e.metadata['execId']) for e in journal.fills()] == [(40, 10.02, 'heard-live')]
    cancelled, = journal.store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_CANCELLED)
    assert (cancelled.order_id, cancelled.strategy_name, cancelled.conid, cancelled.action) == (17, 'orb', 111, 'BUY')
    assert journal.tracker.mark_replay_complete() is True


@pytest.mark.asyncio
async def test_a_history_request_the_gateway_never_answered_does_not_poison_the_next_replay(journal):
    """The gateway drops the completed-orders request. The replay gives up
    (opens stay suspended) - and the NEXT replay must get its own answer:
    ib_async keeps expecting an abandoned request's answer for a minute and
    would discard the next one as late, so one lost reply would refuse opens
    until the connection is rebuilt."""
    gateway = ScriptedGateway([ACCOUNT, MASTER])
    script_session(gateway)
    async with connected_ib(gateway) as ib:
        gateway.lose('completedOrders', times=1)
        await gives_up_by_itself(replay_execution_history(ib, journal.tracker, timeout=0.05))
        assert journal.tracker.health['replay_required'] is True
        assert journal.rows() == {}, 'nothing was observed: the replay stopped at the first request'

        assert await replayed(ib, journal.tracker, timeout=2.0) == 1
        assert set(journal.rows()) == {1717, 1818, 1919}
        assert journal.tracker.mark_replay_complete() is True


@pytest.mark.asyncio
async def test_a_replay_that_is_cancelled_does_not_poison_the_next_one_either(journal):
    """The other way a replay gives up: whoever awaited it stopped waiting (a
    snapshot RPC with its own bound, a shutdown) while the completed-orders
    request was still unanswered. The request must be withdrawn all the same,
    or the answer to the NEXT replay is thrown away as this one's."""
    gateway = ScriptedGateway([ACCOUNT, MASTER])
    script_session(gateway)
    async with connected_ib(gateway) as ib:
        asked = gateway.count('completedOrders')
        gateway.lose('completedOrders', times=1)
        abandoned = asyncio.ensure_future(replay_execution_history(ib, journal.tracker, timeout=30.0))
        await gateway.received('completedOrders', count=asked + 1)
        abandoned.cancel()
        with pytest.raises(asyncio.CancelledError):
            await abandoned
        assert journal.tracker.health['replay_required'] is True, 'opens stay suspended: nothing was read'

        assert await replayed(ib, journal.tracker, timeout=2.0) == 1
        assert set(journal.rows()) == {1717, 1818, 1919}
        assert journal.tracker.mark_replay_complete() is True


@pytest.mark.asyncio
async def test_each_history_request_is_bounded_by_the_replay_s_timeout(journal):
    """Whichever of the two requests hangs, the replay ends within its bound
    (it runs inside snapshot RPCs and the reconnect path)."""
    gateway = ScriptedGateway([ACCOUNT, MASTER])
    script_session(gateway)
    async with connected_ib(gateway) as ib:
        gateway.lose('executions', times=1)
        await gives_up_by_itself(replay_execution_history(ib, journal.tracker, timeout=0.05))
        assert journal.tracker.health['replay_required'] is True


def test_the_default_bound_of_a_history_request_is_five_seconds(journal, monkeypatch):
    bounds, wait_for = [], asyncio.wait_for

    async def recording(awaitable, timeout):
        bounds.append(timeout)
        return await wait_for(awaitable, timeout)

    monkeypatch.setattr(execution_replay.asyncio, 'wait_for', recording)
    ib = hand_built(completed=[], fills=[])
    asyncio.run(replay_execution_history(ib, journal.tracker))
    assert bounds == [5.0, 5.0]
    ib.reqCompletedOrdersAsync.assert_awaited_once_with(False)       # every completed order, manual ones included
    ib.reqExecutionsAsync.assert_awaited_once_with()


# =============================================================================================
# The whole stack: a replay the tracker itself asks for
# =============================================================================================
def refuse_one_observation(stack, order):
    """The broker pushes a status the tracker cannot read (its permanent id
    contradicts the order's) and then the correct one. The first observation is
    lost: the tracker says a replay is owed, although history was read."""
    wrapper, o = stack.ib.wrapper, order.order
    wrapper.orderStatus(o.orderId, order.status, order.filled, order.remaining, order.avg_price,
                        o.permId + 100000, 0, D(0), o.clientId, '', D(0))
    wrapper.orderStatus(o.orderId, order.status, order.filled, order.remaining, order.avg_price,
                        o.permId, 0, D(0), o.clientId, '', D(0))


async def owing_stack(stack):
    _entry, stop, _cover, _foreign = script_session(stack.gateway)
    await stack.connect()
    await stack.settled()
    assert stack.trader._execution_history_ready is True and stack.tracker.health['healthy'] is True
    refuse_one_observation(stack, stop)
    await stack.settled()
    assert stack.tracker.health['replay_required'] is True
    assert stack.trader._execution_history_ready is True, 'history was read; the debt is the tracker\'s own'
    return stack.gateway.count('completedOrders')


@pytest.mark.asyncio
async def test_the_retry_tick_replays_when_the_tracker_lost_an_observation(tmp_path):
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        asked = await owing_stack(stack)
        task = stack.trader._retry_execution_replay_if_required()
        assert task is not None, 'a replay is owed: the tick must start one'
        assert await task is True
        assert stack.gateway.count('completedOrders') == asked + 1
        assert stack.tracker.health['replay_required'] is False and stack.tracker.health['healthy'] is True
        assert stack.trader._retry_execution_replay_if_required() is None, 'nothing owed, nothing asked'
        assert stack.gateway.count('completedOrders') == asked + 1


@pytest.mark.asyncio
@pytest.mark.parametrize('connection', ['the first connection', 'a reconnect'])
async def test_the_retry_armed_at_connect_replays_once_the_tracker_has_lost_an_observation(
        tmp_path, monkeypatch, connection):
    """Nobody calls the retry here. The connection came up cleanly - history
    read, replay acknowledged, nothing owed - and LATER the tracker loses an
    observation. No snapshot is asked for and the socket stays up: the only
    thing that will ever read the broker again is the periodic retry that
    setup_subscriptions armed on that GOOD connect (armed only after a failed
    one, there is none, and opens stay refused for as long as nobody happens
    to ask for a snapshot).

    The clock is the test's (``Stack.own_the_clock``); the job that runs when
    its period has passed is the one the production code armed - on this
    connection: a reconnect disposes of the previous connection's. And it is
    periodic: once it has repaired one loss it is still there for the next."""
    monkeypatch.setattr(Trader, '_EXECUTION_REPLAY_RETRY_S', RETRY_EVERY)
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, tracker, clock = stack.gateway, stack.tracker, stack.own_the_clock()
        _entry, stop, _cover, _foreign = script_session(gateway)
        await stack.connect()
        if connection == 'a reconnect':
            gateway.drop()
            await stack.connect()
        await stack.settled()
        assert stack.trader._execution_history_ready is True and tracker.health['healthy'] is True

        asked = gateway.count('completedOrders', stack.ib)        # on the connection that is up
        assert clock.advance(RETRY_EVERY) == 1, 'one job was due: this connection\'s retry'
        await stack.settled()
        assert gateway.count('completedOrders', stack.ib) == asked, 'nothing owed, nothing asked'

        for loss in (1, 2):
            refuse_one_observation(stack, stop)
            await stack.settled()
            assert tracker.health['replay_required'] is True and tracker.health['healthy'] is False
            assert stack.trader._execution_history_ready is True, 'history was read; the debt is the tracker\'s own'

            assert clock.advance(RETRY_EVERY) == 1
            await gateway.received('completedOrders', ib=stack.ib, count=asked + loss)
            await until(lambda: not tracker.health['replay_required'], 'the armed retry\'s replay to be acknowledged')
            assert tracker.health['healthy'] is True
            assert gateway.count('completedOrders', stack.ib) == asked + loss, 'one replay, asked of this connection'


@pytest.mark.asyncio
async def test_on_the_wall_clock_too_the_scheduler_runs_the_armed_retry_for_a_lost_observation(tmp_path, monkeypatch):
    """The test above owns the clock; this one does not. The same clean
    connection and the same lost observation, with the Trader's own scheduler
    (reactivex's, on the wall clock) and the retry period cut to 50 ms: the
    retry it runs asks the broker and is acknowledged, and nothing else here
    asks for a replay. The deadlines only stop a wrong implementation from
    hanging the suite; nothing is asserted about how long it took."""
    monkeypatch.setattr(Trader, '_EXECUTION_REPLAY_RETRY_S', 0.05)
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, tracker = stack.gateway, stack.tracker
        _entry, stop, _cover, _foreign = script_session(gateway)
        await stack.connect()
        await stack.settled()
        assert stack.trader._execution_history_ready is True and tracker.health['healthy'] is True

        asked = gateway.count('completedOrders')
        refuse_one_observation(stack, stop)
        assert tracker.health['replay_required'] is True, 'owed from this instant; no retry has run in between'
        await gateway.received('completedOrders', count=asked + 1)
        await until(lambda: not tracker.health['replay_required'], 'the armed retry\'s replay to be acknowledged')
        assert tracker.health['healthy'] is True


@pytest.mark.asyncio
async def test_a_snapshot_replays_when_the_tracker_lost_an_observation(tmp_path):
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        asked = await owing_stack(stack)
        snapshot = await stack.trader.execution_snapshot()
        assert stack.gateway.count('completedOrders') == asked + 1
        assert stack.tracker.health['replay_required'] is False
        assert snapshot['executions_complete'] is True and snapshot['journal_healthy'] is True

        again = await stack.trader.execution_snapshot()
        assert stack.gateway.count('completedOrders') == asked + 1, 'nothing owed, nothing asked'
        assert again['executions_complete'] is True


def the_stop_trades_and_nobody_is_told(stack):
    """The stop behind the entry's 40.5 shares sells them at the broker; no
    message of it reaches the client. The account is flat afterwards."""
    stop, = [order for order in stack.gateway.orders if order.order.permId == 1818]
    stack.gateway.execute(stop, '40.5', '8.97', exec_id='stop-fill', at=SESSION.at, heard=False)
    control(not [key for key in stack.gateway.positions if key[0] == ACCOUNT], 'the account is flat at the broker')


def the_stop(snapshot) -> tuple:
    row, = [row for row in snapshot['orders'] if row['permId'] == 1818]
    return row['status'], row['filled'], row['remaining']


def give_up_on_a_history_request_after(monkeypatch, seconds: float) -> None:
    """The replay gives each of its two requests five seconds
    (``replay_execution_history``). A test about one of them going unanswered
    uses a shorter bound: the request is still really sent, really unanswered
    and - the completed-orders one - really withdrawn."""
    patient = execution_replay.replay_execution_history

    async def impatient(ib, tracker, timeout=5.0):
        return await patient(ib, tracker, timeout=seconds)

    monkeypatch.setattr(execution_replay, 'replay_execution_history', impatient)


@pytest.mark.asyncio
async def test_a_snapshot_that_had_to_replay_shows_what_its_replay_learned(tmp_path):
    """The tracker owes a replay, and while it does the stop trades without a
    word reaching MMR. The snapshot replays before it answers, so that what
    the replay learned is IN the answer: the stop filled, its shares gone, and
    the fill in the ledger once. Replayed after the rows were read, the same
    snapshot would be "complete" beside a stop it still shows working."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        await owing_stack(stack)
        the_stop_trades_and_nobody_is_told(stack)
        control(stack.rows()[(ACCOUNT, 1818)]['status'] == 'PreSubmitted', 'the tracker still has the stop working')

        snapshot = await stack.trader.execution_snapshot()
        assert the_stop(snapshot) == ('Filled', 40.5, 0)
        assert snapshot['positions'] == []
        assert (snapshot['executions_complete'], snapshot['complete']) == (True, True)
        await stack.settled()
        assert [(e.action, e.quantity, e.price) for e in stack.fills() if e.order_id == 18] == [('SELL', 40.5, 8.97)]


UNREADABLE = ['the completed-orders request is not answered', 'the executions request is not answered',
              'the request ends in an error']


@pytest.mark.asyncio
@pytest.mark.parametrize('unreadable', UNREADABLE)
async def test_a_snapshot_whose_own_replay_failed_is_not_complete_whatever_was_read_before(
        tmp_path, monkeypatch, unreadable):
    """A failed replay has to take BACK that the history is read. Everywhere
    else a replay fails, the history was unread anyway (a fresh connection,
    or a test that cleared the flag first); here it was read on this
    connection, the tracker came to owe a replay later, and it is the attempt
    to read again that fails - the gateway does not answer one of the two
    requests, or the request ends in an error.

    Meanwhile the stop has traded. What the snapshot can read itself it
    reads: the open orders (the stop is no longer among them) and the
    positions (its shares are gone). What it shows of the stop is the
    tracker's row, and that row is from before - working, nothing filled.
    The one thing that keeps the executor from acting on it (retiring the
    holding, placing the stop again) is that the snapshot does not call
    itself complete. With "the history is read" left standing it would: a
    complete snapshot of a stop still working and its shares gone.

    Nor is it revoked for good: when the broker answers again, the next
    snapshot replays and is complete."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, trader = stack.gateway, stack.trader
        asked = await owing_stack(stack)
        the_stop_trades_and_nobody_is_told(stack)
        if unreadable == 'the completed-orders request is not answered':
            gateway.hold('completedOrders')
        elif unreadable == 'the executions request is not answered':
            gateway.hold('executions')
        else:
            stack.ib.reqCompletedOrdersAsync = AsyncMock(side_effect=ConnectionError('history unavailable'))

        with monkeypatch.context() as impatient:            # the short bound ends with the failed attempt
            give_up_on_a_history_request_after(impatient, 0.05)
            snapshot = await trader.execution_snapshot()
        sent = gateway.count('completedOrders') - asked
        control(sent == (0 if unreadable == 'the request ends in an error' else 1),
                'the snapshot made one replay attempt of its own, and it reached the gateway unless it failed first')
        control(the_stop(snapshot) == ('PreSubmitted', 0, 40.5) and snapshot['positions'] == [],
                'the snapshot shows the stop as the tracker last knew it, and the shares it stood behind are gone')

        assert snapshot['executions_complete'] is False
        assert snapshot['complete'] is False
        assert (snapshot['orders_complete'], snapshot['positions_complete'], snapshot['account_confirmed']) == (
            True, True, True), 'what the snapshot read itself is still good for an exit'
        assert stack.tracker.health['replay_required'] is True, 'the replay is still owed: the retry keeps asking'

        if unreadable == 'the request ends in an error':
            del stack.ib.reqCompletedOrdersAsync
        else:
            gateway.release('completedOrders' if 'completed' in unreadable else 'executions')
        again = await trader.execution_snapshot()
        assert (again['executions_complete'], again['complete']) == (True, True)
        assert the_stop(again) == ('Filled', 40.5, 0)
        assert stack.tracker.health['healthy'] is True


@pytest.mark.asyncio
async def test_a_replay_whose_executions_request_ended_in_an_error_has_not_read_the_history(tmp_path):
    """The fourth way the same replay can fail, and the one that is easiest to
    take for an answer: the completed orders are read, and the EXECUTIONS
    request ends in an error. An error is not "no executions". Taken for
    that, the replay goes on with the orders alone and calls the history
    read: the snapshot is complete, the stop's fill is in neither its row nor
    the ledger, and - nothing being owed any more - no later replay fetches
    it (the shape of BUG-47: a broker read that failed, taken for an empty
    list).

    The replay fails as a whole instead. The snapshot is not complete, the
    replay is still owed, and nothing of the stop's fill is in the ledger
    yet; when the broker answers, the next snapshot replays and the fill is
    there once, with its price and its execution id."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, trader = stack.gateway, stack.trader
        asked = await owing_stack(stack)
        the_stop_trades_and_nobody_is_told(stack)
        stack.ib.reqExecutionsAsync = AsyncMock(side_effect=ConnectionError('executions unavailable'))

        snapshot = await trader.execution_snapshot()
        control(gateway.count('completedOrders') - asked == 1,
                'the snapshot made one replay attempt of its own, and its completed-orders request was answered')

        assert snapshot['executions_complete'] is False
        assert snapshot['complete'] is False
        assert stack.tracker.health['replay_required'] is True, 'the replay is still owed: the retry keeps asking'
        await stack.settled()
        assert [e for e in stack.fills() if e.order_id == 18] == [], 'no fill is journaled from half a replay'

        del stack.ib.reqExecutionsAsync
        again = await trader.execution_snapshot()
        assert (again['executions_complete'], again['complete']) == (True, True)
        assert the_stop(again) == ('Filled', 40.5, 0)
        await stack.settled()
        assert [(e.action, e.quantity, e.price, e.metadata.get('execId'))
                for e in stack.fills() if e.order_id == 18] == [('SELL', 40.5, 8.97, 'stop-fill')]
        assert stack.tracker.health['healthy'] is True


@pytest.mark.asyncio
async def test_opens_are_suspended_for_as_long_as_the_broker_s_history_is_being_read(tmp_path):
    """The socket drops and comes back with the tracker owing NOTHING: every
    observation so far was read and journaled. From the moment the new
    connection's replay has asked the broker for its history until the answer
    is in, the tracker must say a replay is owed (which is what refuses an
    open - see the doubt table below): what happened during the outage is not
    known yet. The suspension seen here is the replay's own; a tracker that
    was already owing would show it whether or not the replay suspended
    anything."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, tracker = stack.gateway, stack.tracker
        script_session(gateway)
        await stack.connect()
        await stack.settled()
        gateway.drop()
        await stack.settled()
        assert tracker.health['replay_required'] is False and tracker.health['healthy'] is True, (
            'nothing is owed when the read starts')

        # ib_async's own startup sync asks for completed orders first and is
        # answered; the request after it is the replay's, and is withheld.
        asked = gateway.count('completedOrders')
        gateway.then('completedOrders', lambda: gateway.hold('completedOrders'))
        reconnecting = asyncio.create_task(stack.connect())
        await gateway.received('completedOrders', count=asked + 2)
        assert tracker.health['replay_required'] is True and tracker.health['healthy'] is False, (
            'the broker\'s history is being read: opens are suspended')

        gateway.release('completedOrders')
        await reconnecting
        await stack.settled()
        assert tracker.health['replay_required'] is False and tracker.health['healthy'] is True
        assert stack.trader._execution_history_ready is True


# =============================================================================================
# Hand-built answers: the rows of the tables
# =============================================================================================
def hand_built(*, session=(), completed=(), fills=()):
    return SimpleNamespace(reqCompletedOrdersAsync=AsyncMock(return_value=list(completed)),
                           reqExecutionsAsync=AsyncMock(return_value=list(fills)),
                           trades=lambda: list(session))


def replay(journal, **answers) -> int:
    count = asyncio.run(replay_execution_history(hand_built(**answers), journal.tracker))
    control(journal.tracker.flush(10.0), f'the journal to drain: {journal.tracker.health}')
    return count


def order(order_id, perm_id, *, action='BUY', total=100, owner='orb', intent='i', order_type='LMT',
          client_id=7, account=ACCOUNT, **fields):
    return Order(orderId=order_id, permId=perm_id, clientId=client_id, account=account, totalQuantity=D(total),
                 action=action, orderType=order_type, orderRef=f'{owner}|mmr:{intent}', **fields)


def receipt(contract, exec_id, order_id, perm_id, *, side='BOT', shares=40, cum=40, price='10.02', avg=None,
            owner='orb', intent='i', client_id=7, account=ACCOUNT):
    execution = Execution(execId=exec_id, time=SESSION.at, orderId=order_id, clientId=client_id, permId=perm_id,
                          acctNumber=account, side=side, shares=D(shares), cumQty=D(cum), price=D(price),
                          avgPrice=D(price if avg is None else avg), orderRef=f'{owner}|mmr:{intent}')
    return Fill(contract, execution, CommissionReport(), SESSION.at)


@pytest.mark.parametrize('listed', ['session', 'completed'])
@pytest.mark.parametrize('status', TERMINAL + WORKING + ['Unknown'])
def test_how_far_a_receipt_is_believed_for_every_status_and_either_listing(journal, status, listed):
    """One receipt for 40 of 100, and the order listed once - among the
    session's orders or among the completed ones - with each status word.
    A working order of the session has traded exactly what its receipts show.
    Anything the broker has finished with (terminal by its status, or simply
    listed as completed) has traded AT LEAST that: the row says so and keeps
    no remaining quantity an exit could be sized from."""
    trade = Trade(AAA, order(17, 1717), OrderStatus(orderId=17, clientId=7, permId=1717, status=status))
    replay(journal, fills=[receipt(AAA, 'r-40', 17, 1717)], **{listed: [trade]})
    row = journal.rows()[1717]
    assert row['filled'] == 40
    if listed == 'session' and status in WORKING:
        assert (row['status'], row['fillQuantityKnown'], row['remaining']) == (status, True, 60)
    else:
        assert (row['fillQuantityKnown'], row['remaining']) == (False, None)
        assert row['status'] == ('Unknown' if status in TERMINAL + ['Unknown'] else status)
    assert [(e.quantity, e.price, e.action) for e in journal.fills()] == [(40, 10.02, 'BUY')]


@pytest.mark.parametrize('listed', ['session', 'completed'])
@pytest.mark.parametrize('status', TERMINAL + WORKING + ['Unknown'])
def test_what_an_order_without_a_receipt_proves_for_every_status_and_either_listing(journal, status, listed):
    """No execution in the answer. A working order of the session has traded
    nothing so far (known). An order the broker has finished with proves
    nothing about its executed quantity - zero is not evidence - so it must
    not read as "cancelled, nothing filled" or "filled, 0 shares"."""
    trade = Trade(AAA, order(17, 1717), OrderStatus(orderId=17, clientId=7, permId=1717, status=status))
    replay(journal, **{listed: [trade]})
    row = journal.rows()[1717]
    assert row['filled'] == 0 and journal.fills() == []
    if listed == 'session' and status in WORKING:
        assert (row['status'], row['fillQuantityKnown'], row['remaining']) == (status, True, 100)
    else:
        assert (row['fillQuantityKnown'], row['remaining']) == (False, None)
        assert row['status'] == ('Unknown' if status in TERMINAL + ['Unknown'] else status)


@pytest.mark.parametrize('receipt_is', ['in the executions answer', 'on the order\'s own trade', 'nowhere'])
@pytest.mark.parametrize('listed', ['session', 'completed'])
def test_a_finished_order_s_own_executed_quantity_is_evidence_in_either_listing(journal, listed, receipt_is):
    """TWS's executed quantity on a finished order outranks a partial receipt
    (and the absence of one): Filled 100 with at most one receipt for 40 in the
    window is 100 shares, final - wherever the order is listed and wherever
    the receipt is found."""
    done = Trade(AAA, order(17, 1717, filledQuantity=D(100)), OrderStatus(orderId=17, clientId=7, status='Filled'))
    partial = receipt(AAA, 'r-40', 17, 1717)
    if receipt_is == 'on the order\'s own trade':
        done.fills.append(partial)
    replay(journal, fills=[partial] if receipt_is == 'in the executions answer' else [], **{listed: [done]})
    row = journal.rows()[1717]
    assert (row['status'], row['filled'], row['fillQuantityKnown'], row['remaining']) == ('Filled', 100, True, 0)
    assert sum(e.quantity for e in journal.fills()) == 100


def test_a_transport_status_is_not_replayed_as_a_broker_status(journal):
    """``Disconnected`` is ib_async's word for "the socket dropped", not the
    broker's for the order: a session order still carrying it has no row."""
    stale = Trade(AAA, order(17, 1717), OrderStatus(orderId=17, clientId=7, permId=1717, status='Disconnected'))
    live = Trade(BBB, order(18, 1818, action='SELL'), OrderStatus(orderId=18, clientId=7, permId=1818,
                                                                  status='Submitted'))
    replay(journal, session=[stale, live])
    assert set(journal.rows()) == {1818}


@pytest.mark.parametrize('side,action', [('BOT', 'BUY'), ('SLD', 'SELL'), ('BUY', 'BUY'), ('SELL', 'SELL')])
def test_the_side_of_a_fill_that_matches_no_order(journal, side, action):
    """IB writes BOT / SLD; a side already spelt BUY / SELL passes through."""
    replay(journal, fills=[receipt(BBB, 'orphan', 41, 4141, side=side, shares=10, cum=10, owner='vwap',
                                   intent='i-gone')])
    row = journal.rows()[4141]
    assert (row['action'], row['status'], row['fillQuantityKnown'], row['remaining']) == (action, 'Unknown', False, None)
    assert (row['orderRef'], row['clientIntentId'], row['conId'], row['account'], row['orderId'], row['clientId']) == (
        'vwap', 'i-gone', 222, ACCOUNT, 41, 7)
    event, = journal.fills()
    assert (event.action, event.quantity, event.strategy_name, event.conid, event.order_id) == (
        action, 10, 'vwap', 222, 41)


PATHS = ['a live execution report', 'an order status alone', 'a replay that lists the order',
         'a replay that does not list the order']


@pytest.mark.parametrize('account', [ACCOUNT, MASTER])
@pytest.mark.parametrize('action,side', [('BUY', 'BOT'), ('SELL', 'SLD')])
@pytest.mark.parametrize('path', PATHS)
def test_a_ledger_row_names_the_execution_s_side_owner_instrument_and_account_however_it_was_learned(
        journal, path, action, side, account):
    """Four ways a fill reaches the ledger, two sides, two accounts of the one
    login: in all sixteen the row is the execution's - a share sold is never
    booked as bought, nor to another strategy, instrument, order or account."""
    held = order(41, 4141, action=action, total=25, owner='vwap', intent='i-41', account=account)
    report = receipt(BBB, 'x-41', 41, 4141, side=side, shares='12.5', cum='12.5', price='20.5', owner='vwap',
                     intent='i-41', account=account)
    if path == 'a live execution report':
        journal.tracker.on_execution(Trade(BBB, held, OrderStatus(orderId=41, clientId=7, status='Submitted')), report)
    elif path == 'an order status alone':
        journal.tracker.on_trade(Trade(BBB, held, OrderStatus(
            orderId=41, clientId=7, permId=4141, status='Submitted', filled=D('12.5'), remaining=D('12.5'),
            avgFillPrice=D('20.5'))))
    elif path == 'a replay that lists the order':
        replay(journal, session=[Trade(BBB, held, OrderStatus(orderId=41, clientId=7, status='Submitted'))],
               fills=[report])
    else:
        replay(journal, fills=[report])
    assert journal.tracker.flush(10.0)

    event, = journal.fills()
    assert (event.action, event.quantity, event.price, event.strategy_name, event.conid, event.symbol,
            event.order_id) == (action, 12.5, 20.5, 'vwap', 222, 'BBB', 41)
    assert event.metadata['broker_identity'] == f'{account}:perm:4141'
    row = journal.rows()[4141]
    assert (row['action'], row['account'], row['orderRef'], row['clientIntentId'], row['conId'], row['clientId']) == (
        action, account, 'vwap', 'i-41', 222, 7)


def test_one_bought_and_one_sold_orphan_in_the_same_answer_stay_apart(journal):
    replay(journal, fills=[
        receipt(AAA, 'b', 41, 4141, side='BOT', shares=10, cum=10, intent='b'),
        receipt(BBB, 's', 42, 4242, side='SLD', shares='7.5', cum='7.5', price='20.5', owner='vwap', intent='s')])
    rows = journal.rows()
    assert (rows[4141]['action'], rows[4242]['action']) == ('BUY', 'SELL')
    assert {(e.order_id, e.action, e.quantity, e.conid) for e in journal.fills()} == {
        (41, 'BUY', 10, 111), (42, 'SELL', 7.5, 222)}


def test_a_fill_finds_its_order_by_permanent_id_when_the_listing_has_no_order_id(journal):
    """A completed order is listed with order id 0 and client id 0; only the
    permanent id ties the receipt to it. The row keeps the order's own status
    and type (not the 'Unknown' of a fill with no order)."""
    done = Trade(AAA, order(0, 1717, client_id=0, order_type='STP', action='SELL', filledQuantity=D(40), total=40),
                 OrderStatus(status='Filled'))
    replay(journal, completed=[done], fills=[receipt(AAA, 'r', 17, 1717, side='SLD')])
    row = journal.rows()[1717]
    assert (row['status'], row['orderType'], row['action'], row['filled'], row['fillQuantityKnown']) == (
        'Filled', 'STP', 'SELL', 40, True)
    assert (row['orderId'], row['clientId']) == (17, 7)
    assert len(journal.rows()) == 1
    event, = journal.fills()
    assert (event.metadata['status'], event.metadata['fill_quantity_known'], event.action, event.quantity) == (
        'Filled', True, 'SELL', 40), 'journaled as the fill of a finished order, not as an orphan'


@pytest.mark.parametrize('listing', ['ours listed first', 'ours listed last'])
def test_a_fill_finds_an_order_that_has_no_permanent_id_yet_by_client_and_order_id(journal, listing):
    """This session's order 17 has not been given its permanent id yet (its
    execution carries it). Another client owns an order numbered 17 too. The
    receipt belongs to the order of ITS client - whichever of the two the
    broker lists first - and the other is still re-observed untouched. Handed
    the other client's order, the tracker would book 40 AAA bought for 'orb'
    as 40 BBB sold for another desk.

    Both listings, because a match that forgot the client keeps whichever
    order 17 it saw LAST: with one listing it can be right by accident."""
    ours = Trade(AAA, order(17, 0, client_id=7, order_type='MKT'), OrderStatus(orderId=17, clientId=7,
                                                                                status='Submitted'))
    theirs = Trade(BBB, order(17, 9917, client_id=9, action='SELL', owner='desk', account=MASTER),
                   OrderStatus(orderId=17, clientId=9, permId=9917, status='Submitted'))
    session = [ours, theirs] if listing == 'ours listed first' else [theirs, ours]
    replay(journal, session=session, fills=[receipt(AAA, 'r', 17, 1717, client_id=7)])
    rows = {(row['clientId'], row['orderId']): row for row in journal.tracker.snapshot()}
    assert set(rows) == {(7, 17), (9, 17)}
    assert (rows[7, 17]['status'], rows[7, 17]['orderType'], rows[7, 17]['filled'], rows[7, 17]['permId']) == (
        'Submitted', 'MKT', 40, 1717)
    assert (rows[7, 17]['action'], rows[7, 17]['conId'], rows[7, 17]['account']) == ('BUY', 111, ACCOUNT)
    assert (rows[9, 17]['status'], rows[9, 17]['action'], rows[9, 17]['filled'], rows[9, 17]['account']) == (
        'Submitted', 'SELL', 0, MASTER)
    assert (rows[9, 17]['conId'], rows[9, 17]['orderRef'], rows[9, 17]['permId']) == (222, 'desk', 9917)
    event, = journal.fills()
    assert (event.action, event.quantity, event.price, event.conid, event.symbol, event.strategy_name) == (
        'BUY', 40, 10.02, 111, 'AAA', 'orb')
    assert event.metadata['broker_identity'] == f'{ACCOUNT}:perm:1717'
    assert (event.metadata['status'], event.metadata['fill_quantity_known'], event.metadata['remaining']) == (
        'Submitted', True, 60), 'journaled as the fill of a working order (exact), not as an orphan (a lower bound)'


def test_an_order_without_a_permanent_id_is_not_skipped_because_another_one_had_a_receipt(journal):
    """Two orders of this session, neither listed with its permanent id yet.
    The answer holds a receipt for the first (found by client and number); no
    receipt mentions the second, so it is re-observed by its status - the
    only way the tracker hears of it at all. Which orders had a receipt is
    remembered per ORDER: remembered by a permanent id neither of them has,
    "done with the first" would mean done with both.

    A rule, not an observed sequence: TWS lists an order with its permanent
    id before it reports an execution of it, so ib_async 3.1 practically
    never holds two such orders at once."""
    first = Trade(AAA, order(17, 0, order_type='MKT'), OrderStatus(orderId=17, clientId=7, status='Submitted'))
    second = Trade(BBB, order(18, 0, action='SELL', owner='vwap', intent='i-18'),
                   OrderStatus(orderId=18, clientId=7, status='PendingSubmit'))
    assert replay(journal, session=[first, second], fills=[receipt(AAA, 'r', 17, 1717)]) == 1
    rows = {(row['clientId'], row['orderId']): row for row in journal.tracker.snapshot()}
    assert set(rows) == {(7, 17), (7, 18)}
    assert (rows[7, 17]['filled'], rows[7, 17]['permId'], rows[7, 17]['action']) == (40, 1717, 'BUY')
    assert (rows[7, 18]['status'], rows[7, 18]['action'], rows[7, 18]['conId'], rows[7, 18]['filled'],
            rows[7, 18]['orderRef'], rows[7, 18]['clientIntentId']) == ('PendingSubmit', 'SELL', 222, 0, 'vwap', 'i-18')
    assert [(e.action, e.quantity, e.conid) for e in journal.fills()] == [('BUY', 40, 111)]


def test_another_client_s_fill_is_not_booked_to_this_client_s_order_of_the_same_number(journal):
    """Order numbers are per client. This session's order 17 has just been
    placed (no permanent id yet, nothing traded); the answer holds a receipt
    of ANOTHER client's order 17 - a sale of BBB in the master account, whose
    order the broker no longer lists. That fill is journaled from the
    execution alone, as that client's. Found "by number" without the client,
    it would make our buy of AAA read 7.5 filled, and the ledger say 'orb'
    sold what another desk sold."""
    ours = Trade(AAA, order(17, 0, client_id=7, order_type='MKT'), OrderStatus(orderId=17, clientId=7,
                                                                                status='Submitted'))
    theirs = receipt(BBB, 'theirs', 17, 9917, side='SLD', shares='7.5', cum='7.5', price='21.25', owner='desk',
                     intent='i-desk', client_id=9, account=MASTER)
    assert replay(journal, session=[ours], fills=[theirs]) == 1
    rows = {(row['clientId'], row['orderId']): row for row in journal.tracker.snapshot()}
    assert set(rows) == {(7, 17), (9, 17)}
    assert (rows[7, 17]['status'], rows[7, 17]['action'], rows[7, 17]['conId'], rows[7, 17]['filled'],
            rows[7, 17]['permId'], rows[7, 17]['account']) == ('Submitted', 'BUY', 111, 0, 0, ACCOUNT)
    assert (rows[9, 17]['status'], rows[9, 17]['action'], rows[9, 17]['conId'], rows[9, 17]['filled'],
            rows[9, 17]['fillQuantityKnown'], rows[9, 17]['permId'], rows[9, 17]['account']) == (
        'Unknown', 'SELL', 222, 7.5, False, 9917, MASTER)
    event, = journal.fills()
    assert (event.action, event.quantity, event.price, event.conid, event.strategy_name) == (
        'SELL', 7.5, 21.25, 222, 'desk')
    assert event.metadata['broker_identity'] == f'{MASTER}:perm:9917'


def test_a_receipt_belongs_to_the_order_with_its_permanent_id_not_to_a_newer_order_with_its_number(journal):
    """An order number is not an identity: a recreated gateway re-issued 1946
    and 1950-1952 within one day (before MMR floored its order ids), and IB's
    history reaches back across such a restart. The session holds a NEW order
    17 that has traded nothing; the answer holds the receipt of the OLD order
    17, which TWS lists as completed by its permanent id only. The permanent
    id decides. Matched by number first, the new working order would read 40
    filled - and an exit would be sized behind shares that order never
    bought."""
    new = Trade(AAA, order(17, 2727, intent='i-new'),
                OrderStatus(orderId=17, clientId=7, permId=2727, status='Submitted', filled=D(0), remaining=D(100)))
    old = Trade(AAA, order(0, 1717, client_id=0, total=40, intent='i-old', filledQuantity=D(40)),
                OrderStatus(status='Filled'))
    replay(journal, session=[new], completed=[old], fills=[receipt(AAA, 'old-fill', 17, 1717, intent='i-old')])
    rows = journal.rows()
    assert set(rows) == {1717, 2727}
    assert (rows[2727]['status'], rows[2727]['filled'], rows[2727]['remaining'], rows[2727]['clientIntentId']) == (
        'Submitted', 0, 100, 'i-new'), 'the new order has traded nothing'
    assert (rows[1717]['status'], rows[1717]['filled'], rows[1717]['fillQuantityKnown'],
            rows[1717]['clientIntentId']) == ('Filled', 40, True, 'i-old')
    event, = journal.fills()
    assert (event.quantity, event.metadata['broker_identity'], event.metadata['execId']) == (
        40, f'{ACCOUNT}:perm:1717', 'old-fill')


def test_a_fill_with_no_order_number_is_not_booked_to_a_listed_order_that_has_none_either(journal):
    """An order placed by hand in TWS has no API order number (order id 0,
    client 0) - and TWS lists EVERY completed order that way. A manual buy of
    BBB that is listed nowhere any more is journaled as its own order, from
    its own receipt; "order 0 of client 0" must not find the finished AAA
    stop, which carries those two zeros as well."""
    stop = Trade(AAA, order(0, 2020, client_id=0, action='SELL', order_type='STP', total=40, filledQuantity=D(40)),
                 OrderStatus(status='Filled'))
    manual = Fill(BBB, Execution(execId='by-hand', time=SESSION.at, orderId=0, clientId=0, permId=5005,
                                 acctNumber=ACCOUNT, side='BOT', shares=D(10), cumQty=D(10), price=D('20.5'),
                                 avgPrice=D('20.5'), orderRef=''), CommissionReport(), SESSION.at)
    assert replay(journal, completed=[stop], fills=[manual]) == 1
    rows = journal.rows()
    assert set(rows) == {2020, 5005}
    assert (rows[5005]['action'], rows[5005]['conId'], rows[5005]['filled'], rows[5005]['status'],
            rows[5005]['fillQuantityKnown']) == ('BUY', 222, 10, 'Unknown', False)
    assert (rows[2020]['action'], rows[2020]['conId'], rows[2020]['filled'], rows[2020]['status'],
            rows[2020]['orderType']) == ('SELL', 111, 40, 'Filled', 'STP')
    assert {(e.action, e.quantity, e.conid, e.metadata['broker_identity']) for e in journal.fills()} == {
        ('BUY', 10, 222, f'{ACCOUNT}:perm:5005'), ('SELL', 40, 111, f'{ACCOUNT}:perm:2020')}


def test_orders_listed_after_one_that_had_a_receipt_are_still_re_observed(journal):
    """The order with the receipt comes FIRST in the session; the stop and the
    cover after it must not be skipped."""
    entry = Trade(AAA, order(17, 1717), OrderStatus(orderId=17, clientId=7, permId=1717, status='Submitted',
                                                    filled=D(40), remaining=D(60), avgFillPrice=D('10.02')))
    stop = Trade(AAA, order(18, 1818, action='SELL', total=40, order_type='STP'),
                 OrderStatus(orderId=18, clientId=7, permId=1818, status='PreSubmitted', filled=D(0), remaining=D(40)))
    cover = Trade(BBB, order(19, 1919, owner='vwap'), OrderStatus(orderId=19, clientId=7, permId=1919,
                                                                  status='Submitted', filled=D(0), remaining=D(100)))
    assert replay(journal, session=[entry, stop, cover], fills=[receipt(AAA, 'r', 17, 1717)]) == 1
    assert {perm: row['status'] for perm, row in journal.rows().items()} == {
        1717: 'Submitted', 1818: 'PreSubmitted', 1919: 'Submitted'}
    assert [e.quantity for e in journal.fills()] == [40]


class _Recorder:
    """Stands in for the tracker where the question is what the replay HANDS it
    (every other test here uses the real tracker and asks what came of it)."""

    def __init__(self):
        self.calls = []

    def begin_replay(self):
        self.calls.append(('begin',))

    def on_trade(self, trade, *, completed=False):
        self.calls.append(('status', trade, None, completed))

    def on_execution(self, trade, fill, *, completed=False):
        self.calls.append(('execution', trade, fill, completed))


def test_each_order_and_each_receipt_is_handed_to_the_tracker_once_in_the_broker_s_order():
    """One answer with everything in it: an order with two receipts, two orders
    without, a finished order with a receipt, and a receipt with no order. The
    tracker is told to suspend opens first; then every receipt once, in the
    order the broker lists them, each with its own order; then every order
    that had no receipt, once. Nothing is handed over twice."""
    entry = Trade(AAA, order(17, 1717), OrderStatus(orderId=17, clientId=7, permId=1717, status='Submitted'))
    stop = Trade(AAA, order(18, 1818, action='SELL', order_type='STP'),
                 OrderStatus(orderId=18, clientId=7, permId=1818, status='PreSubmitted'))
    cover = Trade(BBB, order(19, 1919, owner='vwap'), OrderStatus(orderId=19, clientId=7, permId=1919,
                                                                  status='Submitted'))
    done = Trade(BBB, order(0, 2020, client_id=0, action='SELL', filledQuantity=D(5)), OrderStatus(status='Filled'))
    first, second = receipt(AAA, 'e-1', 17, 1717, shares=40, cum=40), receipt(AAA, 'e-2', 17, 1717, shares=10, cum=50)
    finished = receipt(BBB, 'e-3', 20, 2020, side='SLD', shares=5, cum=5)
    orphan = receipt(BBB, 'e-4', 41, 4141, side='SLD', shares=3, cum=3, owner='vwap', intent='i-gone', account=MASTER)
    recorder = _Recorder()
    ib = hand_built(session=[entry, stop, cover], completed=[done], fills=[first, finished, second, orphan])

    assert asyncio.run(replay_execution_history(ib, recorder)) == 4

    begin, *handed = recorder.calls
    assert begin == ('begin',)
    synthetic = handed[3][1]
    assert handed == [
        ('execution', entry, first, False),
        ('execution', done, finished, True),
        ('execution', entry, second, False),
        ('execution', synthetic, orphan, True),
        ('status', stop, None, False),
        ('status', cover, None, False),
    ]
    # The order built for the receipt nobody lists is the execution's, field by field.
    built, execution = synthetic.order, orphan.execution
    assert synthetic.contract is orphan.contract and synthetic.orderStatus.status == 'Unknown'
    assert (built.orderId, built.clientId, built.permId, built.account, built.orderRef, built.action) == (
        41, 7, 4141, MASTER, 'vwap|mmr:i-gone', 'SELL')
    assert (built.orderId, built.clientId, built.permId, built.account, built.orderRef) == (
        execution.orderId, execution.clientId, execution.permId, execution.acctNumber, execution.orderRef)


@pytest.mark.parametrize('status,known', [('Cancelled', False), ('Inactive', False), ('Submitted', True)])
def test_receipts_found_only_on_the_session_s_own_trade_follow_the_same_rule(journal, status, known):
    """The executions answer is empty; the receipt is on the session's Trade.
    For a working order it is exact; for one the broker has finished with it is
    a lower bound - the same rule as for a receipt in the answer."""
    trade = Trade(AAA, order(17, 1717), OrderStatus(orderId=17, clientId=7, permId=1717, status=status))
    trade.fills.append(receipt(AAA, 'heard-live', 17, 1717))
    assert replay(journal, session=[trade]) == 0
    row = journal.rows()[1717]
    assert (row['filled'], row['fillQuantityKnown'], row['remaining']) == (40, known, 60 if known else None)
    assert row['status'] == (status if known else 'Unknown')
    assert [(e.quantity, e.metadata['execId']) for e in journal.fills()] == [(40, 'heard-live')]


def test_opens_are_suspended_before_the_first_request_is_sent(journal):
    """If the very first request fails, the tracker already says a replay is owed."""
    ib = hand_built()
    ib.reqCompletedOrdersAsync = AsyncMock(side_effect=ConnectionError('socket down'))
    assert journal.tracker.health['replay_required'] is False
    with pytest.raises(ConnectionError):
        asyncio.run(replay_execution_history(ib, journal.tracker))
    assert journal.tracker.health['replay_required'] is True
    ib.reqExecutionsAsync.assert_not_awaited()


# =============================================================================================
# Doubt about the broker's history refuses an open and never an exit
# =============================================================================================
def _replay_owed(trader):
    trader.order_tracker.begin_replay()


def _observation_unreadable(trader):
    trader.order_tracker.on_trade(unreadable_order())


def _history_unreadable(trader):
    trader._execution_history_ready = False
    trader.client.ib.reqCompletedOrdersAsync = AsyncMock(side_effect=ConnectionError('history unavailable'))
    assert asyncio.run(trader._replay_broker_executions()) is False


def a_stop(order_id, perm_id, *, account, owner, **fields):
    return order(order_id, perm_id, action='SELL', order_type='STP', total=40, owner=owner, intent='i-stop',
                 account=account, **fields)


def stop_listed_as_completed(*, with_its_receipt, contract=AAA, account=ACCOUNT, owner='orb'):
    """A broker answer about ONE order: the stop numbered 17, which sold 40 at
    9.40, listed as completed - by permanent id only, as TWS lists every
    completed order - with or without the receipt of that sale."""
    done = Trade(contract, a_stop(0, 1717, client_id=0, account=account, owner=owner, filledQuantity=D(40)),
                 OrderStatus(status='Filled'))
    sale = receipt(contract, 'stop-fill', 17, 1717, side='SLD', price='9.40', owner=owner, intent='i-stop',
                   account=account)
    return hand_built(completed=[done], fills=[sale] if with_its_receipt else [])


def leave_one_order_as_two_journal_rows(tracker, contract=AAA, account=ACCOUNT, owner='orb') -> None:
    """Evidence about one order, in an order that leaves its journal in two
    rows. The tracker first hears of order 17 without its permanent id
    (ib_async's warning marker, set before TWS has reported the order); a
    replay lists it as completed with no receipt in the answer; a later replay
    has the receipt, which is what ties number 17 to permanent id 1717."""
    tracker.on_trade(Trade(contract, a_stop(17, 0, account=account, owner=owner),
                           OrderStatus(orderId=17, status='ValidationError')))
    for with_its_receipt in (False, True):
        answer = stop_listed_as_completed(with_its_receipt=with_its_receipt, contract=contract, account=account,
                                          owner=owner)
        asyncio.run(replay_execution_history(answer, tracker))
        control(tracker.flush(10.0), f'the journal to drain: {tracker.health}')
        control(tracker.mark_replay_complete() and tracker.health['healthy'],
                'every replay so far was acknowledged and the tracker is healthy')


def _identities_ambiguous(trader):
    """The state the last test of this file pins, reached the way it arises:
    one order left as two journal rows, then a restart on that journal. The
    order is the hardest one for the exit below: a finished stop on the SAME
    instrument, in the same account, of the same owner."""
    from review.test_review_order_contract import _stock
    store = EventStore(os.path.join(os.path.dirname(trader.duckdb_path), 'restarted.duckdb'))
    before_the_restart = OrderLifecycleTracker(store)
    leave_one_order_as_two_journal_rows(before_the_restart, _stock(), trader.ib_account, 'owner')
    before_the_restart.close(timeout=2)
    trader.order_tracker.close(timeout=1)
    trader.order_tracker = OrderLifecycleTracker(store)
    control('ambiguous persisted broker identities' in trader.order_tracker.health['error'],
            'the restarted tracker reports ambiguous identities')


DOUBT = {
    'a replay is in flight or owed': _replay_owed,
    'the tracker could not read an observation': _observation_unreadable,
    'the replay itself failed': _history_unreadable,
    'the journal holds one order as two rows': _identities_ambiguous,
}


@pytest.mark.parametrize('doubt', [None] + list(DOUBT), ids=lambda doubt: doubt or 'no doubt (control)')
def test_doubt_about_the_broker_s_history_refuses_an_open_and_never_an_exit(tmp_path, doubt):
    """The review harness's trader with the real gate, tracker, journal and
    placement chokepoint, holding 100 shares. With the broker's history in
    doubt a BUY that adds to the position is refused before anything is sent;
    a SELL of held shares goes out exactly as it does with no doubt at all.
    (The other two health states - an audit row that cannot be written, a
    degraded order journal - have their own tests in
    tests/review/test_review_order_contract.py.)"""
    from review.test_review_order_contract import _coordinated_trader, _stock
    from trader.trading.risk_gate import RiskGate, RiskLimits
    trader = _coordinated_trader(tmp_path, held=100)
    trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
    try:
        if doubt:
            DOUBT[doubt](trader)
            assert trader.order_tracker.health['healthy'] is False

        async def trade():
            opening = await trader.place_expressive_order(
                _stock(), 'BUY', 10, {'order_type': 'LIMIT', 'limit_price': 10.0}, algo_name='owner',
                client_intent_id='add-to-the-long')
            sent_after_the_open = [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed]
            closing = await trader.place_expressive_order(
                _stock(), 'SELL', 10, {'order_type': 'MARKET'}, algo_name='owner', client_intent_id='reduce-the-long')
            return opening, sent_after_the_open, closing

        opening, sent_after_the_open, closing = asyncio.run(trade())
        if doubt:
            assert not opening.is_success() and opening.not_submitted is True
            assert 'new exposure is disabled' in opening.error
            assert sent_after_the_open == []
        else:
            assert opening.is_success(), opening.error
            assert sent_after_the_open == [('BUY', 10.0)]
        assert closing.is_success(), closing.error
        assert [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed][-1] == ('SELL', 10.0)
    finally:
        trader.order_tracker.close(timeout=1)


# =============================================================================================
# Pinned defects
# =============================================================================================
def unreadable_order():
    """Order 17 with two different permanent ids: the tracker refuses to guess which order it is."""
    return Trade(AAA, order(17, 1717), OrderStatus(orderId=17, clientId=7, permId=2727, status='Submitted'))


def test_a_replay_whose_only_order_could_not_be_read_is_not_acknowledged(journal):
    """The half that holds today: with nothing else in the answer the refusal
    stands, opens stay suspended and the retry keeps asking."""
    replay(journal, session=[unreadable_order()])
    assert journal.rows() == {}
    assert journal.tracker.mark_replay_complete() is False
    assert journal.tracker.health['replay_required'] is True and journal.tracker.health['healthy'] is False


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-52: _ingest_error is one slot that the worker clears after ANY later successful persist, so a replay '
    'that contained an unreadable order is acknowledged as soon as a readable one of the same answer is journaled'))
@pytest.mark.parametrize('listing', ['unreadable order listed first', 'unreadable order listed last'])
def test_a_replay_with_an_order_the_tracker_could_not_read_is_never_acknowledged(journal, listing):
    """Order 17 cannot be read, order 18 is fine. Wherever 17 stands in the
    broker's list it was not ingested, so the replay is not complete.

    The replay reads the whole list in one turn of the event loop and the
    journal writes follow; the journal is held for that turn here so that the
    order of those two things does not depend on thread scheduling."""
    readable = Trade(BBB, order(18, 1818), OrderStatus(orderId=18, clientId=7, permId=1818, status='Submitted'))
    session = [unreadable_order(), readable] if listing.endswith('first') else [readable, unreadable_order()]
    with journal.tracker._journal.transaction():
        asyncio.run(replay_execution_history(hand_built(session=session), journal.tracker))
    control(journal.tracker.flush(10.0), 'the journal drained')
    control(set(journal.rows()) == {1818}, 'order 17 is in no row, whichever way it was listed')
    assert journal.tracker.mark_replay_complete() is False
    assert journal.tracker.health['replay_required'] is True and journal.tracker.health['healthy'] is False


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'NEW-WP07-A: the completed order\'s filledQuantity is applied on the FIRST receipt of the '
    'history answer, so an order that completed in several executions is journaled as one row at price 0 / '
    'price_evaluable False although the answer carries every execution price'))
def test_a_fill_in_two_executions_keeps_its_prices_when_it_is_learned_in_a_replay(journal):
    """The stop sold 50 at 9.40 and 50 at 9.30 while MMR was not listening.
    The broker's answer has the completed order (100 executed) and both
    receipts, oldest first - the order IB lists them in. The ledger must be
    able to price that exit: 100 shares for 935.00."""
    done = Trade(AAA, order(0, 1818, client_id=0, action='SELL', order_type='STP', filledQuantity=D(100)),
                 OrderStatus(status='Filled'))
    first = receipt(AAA, 'e1', 18, 1818, side='SLD', shares=50, cum=50, price='9.40')
    second = receipt(AAA, 'e2', 18, 1818, side='SLD', shares=50, cum=100, price='9.30', avg='9.35')
    replay(journal, completed=[done], fills=[first, second])
    events = journal.fills()
    control(sum(e.quantity for e in events) == 100, 'the quantity is right: 100 shares')
    assert all(e.metadata['price_evaluable'] for e in events)
    assert sum(e.quantity * e.price for e in events) == pytest.approx(935.0)


def test_the_same_two_executions_are_priced_when_the_broker_lists_the_newest_first(journal):
    """Control for the finding above: nothing about the evidence differs, only
    the order of the two receipts in the answer."""
    done = Trade(AAA, order(0, 1818, client_id=0, action='SELL', order_type='STP', filledQuantity=D(100)),
                 OrderStatus(status='Filled'))
    first = receipt(AAA, 'e1', 18, 1818, side='SLD', shares=50, cum=50, price='9.40')
    second = receipt(AAA, 'e2', 18, 1818, side='SLD', shares=50, cum=100, price='9.30', avg='9.35')
    replay(journal, completed=[done], fills=[second, first])
    events = journal.fills()
    assert sum(e.quantity for e in events) == 100
    assert all(e.metadata['price_evaluable'] for e in events)
    assert sum(e.quantity * e.price for e in events) == pytest.approx(935.0)


# =============================================================================================
# Pinned as found: the owner's decision (NEW-WP07-D)
# =============================================================================================
def test_one_order_left_as_two_journal_rows_refuses_opens_from_the_next_restart_on(journal):
    """Pinned AS FOUND, not as wanted - whether this should be so is the
    owner's decision (NEW-WP07-D in the package report).

    One order, and nothing inconsistent in what the broker says about it
    (``leave_one_order_as_two_journal_rows``: heard first without its
    permanent id, then listed as completed with no receipt, then with the
    receipt that ties the two together). Until the restart everything is
    right: the 40 shares are in the ledger once, every replay is acknowledged
    and the tracker is healthy.

    The journal, though, now holds TWO rows for (client 7, order 17), one of
    them without a permanent id - the shape a double-counted fill of the past
    left behind. A restarted tracker cannot tell the two apart: it flags both
    rows, reports 'reconciliation required' and acknowledges no replay again.
    Opens stay refused from then on (an exit is still placed: the last row of
    the doubt table above), and nothing in band clears it."""
    leave_one_order_as_two_journal_rows(journal.tracker)
    assert [(e.action, e.quantity) for e in journal.fills()] == [('SELL', 40)]

    journal.tracker.close(timeout=2)
    restarted = OrderLifecycleTracker(journal.store)            # the restart: same journal, same store
    try:
        asyncio.run(replay_execution_history(stop_listed_as_completed(with_its_receipt=True), restarted))
        control(restarted.flush(10.0), f'the journal to drain: {restarted.health}')

        assert restarted.mark_replay_complete() is False
        health = restarted.health
        assert (health['healthy'], health['replay_required']) == (False, True)
        assert 'ambiguous persisted broker identities' in health['error']
        assert sorted((row['orderId'], row['permId'], row['filled'], row['identityAmbiguous'])
                      for row in restarted.snapshot()) == [(17, 0, 0, True), (17, 1717, 40, True)]
        assert [(e.action, e.quantity) for e in journal.fills()] == [('SELL', 40)], 'the shares are still there once'
    finally:
        restarted.close(timeout=2)
