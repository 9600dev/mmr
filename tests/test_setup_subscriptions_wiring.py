"""What the broker says reaches MMR - and only after MMR has asked.

``Trader.setup_subscriptions`` is where broker truth is wired in: it feeds IB's
order statuses and executions to the order tracker (every ORDER_FILLED row in
the ledger starts there), replays the broker's history on every connection,
arms the retry for a replay that failed - or that the tracker comes to owe
later -, and records that THIS connection has read positions - the one fact
that lets an empty position list mean "flat".
No test ran it to the end: until 2026-12-10 the only caller in the suite
parked at the book subscription, and each of those lines could be deleted
with every test green.

Everything here runs the production objects (``Trader`` by its constructor,
``IBAIORx``, ib_async's ``IB`` and its startup sync, the tracker, its journal,
the DuckDB event store) against a scripted gateway on an in-memory socket -
``tests/broker_truth_harness.py`` says exactly what is replaced.

The book is not a unit one: two accounts under one login (the pinned paper
account and a master holding the SAME instrument), a long and a short
position, two working exits of this client, and another client's order that
carries the same numeric order id as one of ours.
"""
import ast
import asyncio
import contextlib
import datetime as dt
import pathlib
import threading
from typing import Optional
from unittest.mock import AsyncMock

import pytest
from ib_async import Contract, Order

from broker_truth_harness import (SESSION, broker_order, broker_stack, control, shorten_startup_sync,
                                  skip_reconnect_backoff, stock, until)
from trader.data.event_store import EventType
from trader.listeners import ibreactive
from trader.trading import execution_replay, trading_runtime
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trader.trading.trading_runtime import Trader

ACCOUNT, MASTER = 'DU_WIRING', 'U_MASTER'
AAA, BBB = stock('AAA', 111), stock('BBB', 222)
STOP, COVER, ENTRY, FOREIGN = 3131, 3232, 3030, 9131          # permanent ids
# The replay retry's period where a test owns the clock: sooner than anything
# else setup_subscriptions arms (the PnL push at 10 s, the pulse at 30 s), so
# that one period passing runs the retry and nothing beside it.
RETRY_EVERY = 1.0


def script_book(gateway):
    """Long 100 AAA and short 40 BBB in the pinned account, each behind a
    working exit; the entry that opened the long filled earlier today; the
    master account holds AAA too and has an order numbered like our stop."""
    gateway.hold_position(ACCOUNT, AAA, 100, '10.5')
    gateway.hold_position(ACCOUNT, BBB, -40, '20.25')
    gateway.hold_position(MASTER, AAA, 5000, 10)
    entry = broker_order(AAA, order_id=30, perm_id=ENTRY, account=ACCOUNT, action='BUY', quantity=100,
                         owner='orb', intent='i-entry', lmtPrice=10.5)
    stop = broker_order(AAA, order_id=31, perm_id=STOP, account=ACCOUNT, action='SELL', quantity=100,
                        order_type='STP', owner='orb', intent='i-stop', status='PreSubmitted', auxPrice=9.5)
    cover = broker_order(BBB, order_id=32, perm_id=COVER, account=ACCOUNT, action='BUY', quantity=40,
                         owner='vwap', intent='i-cover', lmtPrice=19)
    foreign = broker_order(AAA, order_id=31, perm_id=FOREIGN, account=MASTER, action='SELL', quantity=5000,
                           owner='desk', client_id=9, lmtPrice=12)
    gateway.orders += [entry, stop, cover, foreign]
    # The entry's fill is history by the time MMR connects: nobody heard it live,
    # and it moved the position script_book already states.
    held = dict(gateway.positions)
    gateway.execute(entry, 100, '10.5', exec_id='entry-fill', at=SESSION.at, heard=False)
    gateway.positions = held
    return entry, stop, cover, foreign


def observations(tracker) -> list:
    """Every observation handed to the tracker from here on, as (permId, is an execution)."""
    seen, observe = [], tracker._observe

    def spy(trade, fill=None, *, completed=False):
        seen.append((trade.order.permId, fill is not None))
        return observe(trade, fill, completed=completed)

    tracker._observe = spy
    return seen


def holdings(trader) -> dict:
    return {(p.account, p.contract.symbol): float(p.position) for p in trader.get_positions()}


def table(ib) -> list:
    """ib_async's own position table on one connection, every account of the login."""
    return [(p.account, p.contract.symbol) for p in ib.positions()]


def ledger(stack, perm_id) -> list:
    return [(event.action, event.quantity, event.price, event.strategy_name, event.conid, event.order_id)
            for event in stack.fills() if event.metadata['broker_identity'].endswith(f':perm:{perm_id}')]


def cancellations(stack, perm_id) -> list:
    """The ledger's cancellation rows of one order."""
    return [(event.action, event.strategy_name, event.conid, event.order_id)
            for event in stack.trader.event_store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_CANCELLED)
            if event.metadata['broker_identity'].endswith(f':perm:{perm_id}')]


# ---------------------------------------------------------------------------------------------
# The first connection: everything the broker already knows.
# ---------------------------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_what_the_broker_did_before_the_connection_is_known_once_it_is_up(tmp_path):
    """A restart must not forget a working stop or today's fills: after the
    connection is up the tracker holds every order the broker reports for this
    client, with the broker's status and executed quantity, and the ledger has
    the entry's fill - once."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        script_book(stack.gateway)
        await stack.connect()
        await stack.settled()

        rows = stack.rows()
        stop, cover, entry = rows[(ACCOUNT, STOP)], rows[(ACCOUNT, COVER)], rows[(ACCOUNT, ENTRY)]
        assert (stop['status'], stop['action'], stop['orderType'], stop['filled'], stop['remaining']) == (
            'PreSubmitted', 'SELL', 'STP', 0, 100)
        assert (cover['status'], cover['action'], cover['filled'], cover['remaining']) == ('Submitted', 'BUY', 0, 40)
        assert (entry['status'], entry['filled'], entry['fillQuantityKnown'], entry['remaining']) == (
            'Filled', 100, True, 0)
        assert (stop['orderRef'], stop['clientIntentId'], cover['orderRef']) == ('orb', 'i-stop', 'vwap')
        assert (stop['orderId'], stop['clientId'], stop['conId']) == (31, 7, AAA.conId)
        assert ledger(stack, ENTRY) == [('BUY', 100, 10.5, 'orb', AAA.conId, 30)]
        assert len(stack.fills()) == 1

        trader = stack.trader
        assert trader._execution_history_ready is True
        assert stack.tracker.health['replay_required'] is False and stack.tracker.health['healthy'] is True


@pytest.mark.asyncio
async def test_what_the_broker_says_the_moment_the_first_replay_is_done_is_heard(tmp_path):
    """The replay reads the broker at one instant; whatever happens after that
    instant can only arrive through the two live feeds. On a first connection
    nothing has connected them before (on a reconnect IBAIORx carries the old
    registrations over to the fresh IB), so they have to be connected BEFORE
    the replay runs. Connected after it, a fill that lands while the replay is
    finishing is heard by ib_async and by nobody else - and the broker does
    not say it twice.

    Here the cover fills 15 at the instant the connect-time replay is
    acknowledged, before setup_subscriptions has gone one statement further."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        _entry, _stop, cover, _foreign = script_book(stack.gateway)
        acknowledge, spoken = stack.tracker.mark_replay_complete, []

        def acknowledged_and_then_the_broker_speaks():
            acknowledged = acknowledge()
            if acknowledged and not spoken:
                spoken.append(stack.gateway.execute(cover, 15, '19.02', exec_id='right-after', at=SESSION.at))
            return acknowledged

        stack.tracker.mark_replay_complete = acknowledged_and_then_the_broker_speaks
        await stack.connect()
        control(spoken, 'the connect-time replay was acknowledged, and the cover filled 15 at that instant')
        await stack.settled()

        row = stack.rows()[(ACCOUNT, COVER)]
        assert (row['filled'], row['remaining']) == (15, 25)
        assert ledger(stack, COVER) == [('BUY', 15, 19.02, 'vwap', BBB.conId, 32)]
        assert [event.metadata.get('execId') for event in stack.fills()][-1] == 'right-after'
        assert holdings(stack.trader) == {(ACCOUNT, 'AAA'): 100.0, (ACCOUNT, 'BBB'): -25.0}


# What the broker can say about the cover, and which of TWS's messages carry
# it. A fill is announced by two messages and either can be the only one a
# client gets; a cancellation is a status and nothing else.
SAID = {
    'a fill, by its execution and its status': {},
    'a fill, by its status alone': {'report_execution': False},
    'a fill, by its execution alone': {'report_status': False},
    'the cancellation of the order': None,
}
# The two instants of a replay from which nothing but a live feed can hear the
# broker. A replay reads the broker's history and the session's orders in one
# turn of the event loop; it then waits for what it read to be journaled - on
# a thread, so the loop runs - and only then is it acknowledged.
INSTANTS = ['while what the replay read is being journaled', 'at the instant the replay is acknowledged']


def the_broker_says(stack, cover, said):
    if SAID[said] is None:
        cover.status = 'Cancelled'
        stack.gateway.report(cover)             # as TWS confirms a cancellation: the order, then its status
        return said
    return stack.gateway.execute(cover, 15, '19.02', exec_id='right-after', at=SESSION.at, **SAID[said])


def the_broker_speaks(stack, instant, speak) -> list:
    """Have ``speak()`` run once, on the event loop, at ``instant`` of the
    next replay. Returns the list in which what was said is recorded."""
    trader, tracker, spoken = stack.trader, stack.tracker, []
    if instant == 'while what the replay read is being journaled':
        loop, journaled = asyncio.get_running_loop(), tracker.flush

        def journaled_while_the_broker_speaks(timeout=5.0):
            # Runs on the thread the replay hands its wait to. "History read,
            # replay not yet acknowledged" is the state only that wait is made
            # in; the settling of a test (the same method) never meets it.
            if not spoken and trader._execution_history_ready and tracker.health['replay_required']:
                delivered = threading.Event()

                def on_the_loop():
                    try:
                        spoken.append(speak())
                    finally:
                        delivered.set()

                loop.call_soon_threadsafe(on_the_loop)
                control(delivered.wait(10.0), 'the event loop to deliver what the broker said')
            return journaled(timeout)

        tracker.flush = journaled_while_the_broker_speaks
    else:
        acknowledge = tracker.mark_replay_complete

        def the_replay_is_acknowledged_and_the_broker_speaks():
            # Whether or not the tracker grants it (a journal slower than the
            # replay's patience is refused): the instant is the same.
            acknowledged = acknowledge()
            if not spoken:
                spoken.append(speak())
            return acknowledged

        tracker.mark_replay_complete = the_replay_is_acknowledged_and_the_broker_speaks
    return spoken


@pytest.mark.asyncio
@pytest.mark.parametrize('said', list(SAID))
@pytest.mark.parametrize('instant', INSTANTS)
@pytest.mark.parametrize('connection', ['the first connection', 'a reconnect'])
async def test_whatever_the_broker_says_once_the_replay_has_read_it_is_heard_on_the_feed_that_carries_it(
        tmp_path, connection, instant, said):
    """The test above lets the broker say ONE thing - a fill, announced by its
    execution and its status together - at ONE instant, and the execution
    alone satisfies every line of it: it passes with the STATUS feed connected
    after the replay. Each feed has to be shown carrying something alone, and
    at both instants from which only a feed can hear the broker:

    * while what the replay read is being journaled. The replay has read the
      broker's history and the session's orders; the event loop runs while
      that is written down. A feed connected "once the journal is ready" is
      too late for what is said now;
    * at the instant the replay is acknowledged.

    On a first connection nothing has connected the feeds before. On a
    reconnect IBAIORx has carried the old registrations over, and
    setup_subscriptions takes them off before it puts its own on: a gap
    between the two loses the same message.

    Afterwards the tracker's row, the ledger and the position MMR reports are
    the broker's - a status-only fill is in the ledger with its price, an
    execution-only fill with its execution id, and a cancelled order is not
    still working."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        _entry, _stop, cover, _foreign = script_book(stack.gateway)
        if connection == 'a reconnect':
            await stack.connect()
            await stack.settled()
            stack.gateway.drop()
        spoken = the_broker_speaks(stack, instant, lambda: the_broker_says(stack, cover, said))
        await stack.connect()
        control(spoken, f'the broker said something {instant}')
        await stack.settled()

        row = stack.rows()[(ACCOUNT, COVER)]
        if said == 'the cancellation of the order':
            assert (row['status'], row['filled']) == ('Cancelled', 0)
            assert cancellations(stack, COVER) == [('BUY', 'vwap', BBB.conId, 32)]
            assert ledger(stack, COVER) == []
            assert holdings(stack.trader) == {(ACCOUNT, 'AAA'): 100.0, (ACCOUNT, 'BBB'): -40.0}
        else:
            assert (row['status'], row['filled'], row['remaining']) == ('Submitted', 15, 25)
            assert ledger(stack, COVER) == [('BUY', 15, 19.02, 'vwap', BBB.conId, 32)]
            if SAID[said].get('report_execution', True):
                assert [event.metadata.get('execId') for event in stack.fills()][-1] == 'right-after'
            assert cancellations(stack, COVER) == []
            assert holdings(stack.trader) == {(ACCOUNT, 'AAA'): 100.0, (ACCOUNT, 'BBB'): -25.0}
        assert ledger(stack, ENTRY) == [('BUY', 100, 10.5, 'orb', AAA.conId, 30)], 'and what was known is known once'


# ---------------------------------------------------------------------------------------------
# Live: one broker message, one observation, one ledger row.
# ---------------------------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_a_fill_reported_by_order_status_alone_reaches_the_ledger_once(tmp_path):
    """orderStatus can be the only message that carries a fill (the execDetails
    is lost, or late). It must become a ledger row, and one broker message must
    be one observation - a second registration would double the tracker's work
    on every status of every order."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        _entry, _stop, cover, _foreign = script_book(stack.gateway)
        await stack.connect()
        await stack.settled()
        seen = observations(stack.tracker)

        stack.gateway.execute(cover, 15, '19.02', exec_id='cover-1', at=SESSION.at, report_execution=False)
        await stack.settled()

        row = stack.rows()[(ACCOUNT, COVER)]
        assert (row['status'], row['filled'], row['remaining'], row['avgFillPrice']) == ('Submitted', 15, 25, 19.02)
        assert ledger(stack, COVER) == [('BUY', 15, 19.02, 'vwap', BBB.conId, 32)]
        assert seen == [(COVER, False)]


@pytest.mark.asyncio
async def test_a_fill_reported_by_exec_details_alone_reaches_the_ledger_once(tmp_path):
    """execDetails can arrive with no orderStatus beside it. It must become a
    ledger row carrying the execution id; the status that follows later reports
    the same shares and must not add them again."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        _entry, stop, _cover, _foreign = script_book(stack.gateway)
        await stack.connect()
        await stack.settled()
        seen = observations(stack.tracker)

        stack.gateway.execute(stop, 60, '9.41', exec_id='stop-1', at=SESSION.at, report_status=False)
        await stack.settled()

        row = stack.rows()[(ACCOUNT, STOP)]
        assert (row['filled'], row['remaining'], row['action']) == (60, 40, 'SELL')
        assert ledger(stack, STOP) == [('SELL', 60, 9.41, 'orb', AAA.conId, 31)]
        assert [event.metadata.get('execId') for event in stack.fills()][-1] == 'stop-1'
        assert seen == [(STOP, True)]

        stack.gateway.report(stop)                    # the order status for the same 60 shares
        await stack.settled()
        assert stack.rows()[(ACCOUNT, STOP)]['status'] == 'PreSubmitted'
        assert ledger(stack, STOP) == [('SELL', 60, 9.41, 'orb', AAA.conId, 31)]
        assert seen == [(STOP, True), (STOP, False)]


# ---------------------------------------------------------------------------------------------
# Reconnects: nothing that happened across the gap is lost, and the feeds do not multiply.
# ---------------------------------------------------------------------------------------------
@pytest.mark.asyncio
@pytest.mark.parametrize('reconnects', [1, 2])
async def test_what_happened_while_the_socket_was_down_is_replayed_on_every_reconnect(
        tmp_path, monkeypatch, reconnects):
    """The socket drops, the real reconnect loop runs (ib_async wipes its state;
    IBAIORx builds a fresh IB and carries the handlers over). Whatever the
    broker did meanwhile - here the stop filling in two pieces across two
    outages - is in the tracker and the ledger afterwards, once; and each
    broker message is still one observation."""
    skip_reconnect_backoff(monkeypatch)
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway = stack.gateway
        _entry, stop, cover, _foreign = script_book(gateway)
        await stack.connect()
        stack.follow_the_socket()
        await stack.settled()

        filled = 0
        for outage in range(1, reconnects + 1):
            old = stack.ib
            gateway.drop()
            assert not old.isConnected() and old.trades() == []       # ib_async's own teardown
            piece = 100 // reconnects
            gateway.execute(stop, piece, '9.4', exec_id=f'outage-{outage}', at=SESSION.at, heard=False)
            filled += piece
            fresh = await stack.reconnected(old)
            assert fresh is not old
            await stack.settled()

            row = stack.rows()[(ACCOUNT, STOP)]
            assert row['filled'] == filled
            assert row['status'] == ('Filled' if filled == 100 else 'PreSubmitted')
            # Quantity, side, owner and instrument. The PRICE of a row learned
            # in a replay has its own tests (test_execution_replay_session.py).
            assert [(action, quantity, owner, conid, order_id)
                    for action, quantity, _price, owner, conid, order_id in ledger(stack, STOP)] == [
                ('SELL', piece, 'orb', AAA.conId, 31)] * outage
            assert stack.trader._execution_history_ready is True
            assert stack.tracker.health['replay_required'] is False

            seen = observations(stack.tracker)
            gateway.execute(cover, 5, '19.0', exec_id=f'status-{outage}', at=SESSION.at, report_execution=False)
            gateway.execute(cover, 3, '19.0', exec_id=f'receipt-{outage}', at=SESSION.at, report_status=False)
            await stack.settled()
            assert seen == [(COVER, False), (COVER, True)], 'one message from the broker is one observation'
            del stack.tracker._observe

        assert sum(quantity for _action, quantity, *_rest in ledger(stack, STOP)) == filled
        assert [quantity for _action, quantity, *_rest in ledger(stack, COVER)] == [5, 3] * reconnects
        assert ledger(stack, ENTRY) == [('BUY', 100, 10.5, 'orb', AAA.conId, 30)]


@pytest.mark.asyncio
async def test_a_replay_that_failed_at_connect_is_retried_without_anyone_asking(tmp_path, monkeypatch):
    """The gateway does not answer the history request at connect. Opens stay
    refused while the history is unread - and nothing but the retry that
    setup_subscriptions arms will ever read it."""
    monkeypatch.setattr(Trader, '_EXECUTION_REPLAY_RETRY_S', 0.05)
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        script_book(stack.gateway)
        trader = stack.trader
        await trader.client.connect_async()
        completed_orders, unanswered = stack.ib.reqCompletedOrdersAsync, [asyncio.TimeoutError()]

        def gateway_is_slow_once(api_only):
            if unanswered:
                raise unanswered.pop()
            return completed_orders(api_only)

        stack.ib.reqCompletedOrdersAsync = gateway_is_slow_once
        await trader.connected_event()
        assert trader._execution_history_ready is False
        assert stack.tracker.health['replay_required'] is True and stack.tracker.health['healthy'] is False

        await until(lambda: not stack.tracker.health['replay_required'], 'the armed retry to replay', timeout=5.0)
        assert trader._execution_history_ready is True
        await stack.settled()
        assert stack.rows()[(ACCOUNT, ENTRY)]['filled'] == 100
        assert ledger(stack, ENTRY) == [('BUY', 100, 10.5, 'orb', AAA.conId, 30)]


@pytest.mark.asyncio
async def test_what_the_first_connection_learns_before_the_journal_is_attached_is_journaled_when_it_is(
        tmp_path, monkeypatch):
    """Trader.connect() opens the socket first and attaches the tracker's
    journal further down, and it runs the event loop in between (to start the
    message bus): the connected event - feeds, replay and all - can run with
    no journal behind the tracker. What the replay learned by then is only
    held in memory. Once the journal is attached it must be in the ledger,
    once - the broker will not say it again unasked. And until a replay has
    been acknowledged WITH the journal attached, opens stay suspended; the
    retry armed by setup_subscriptions is what ends that.

    Nobody calls that retry here. The connect-time replay did not fail - the
    broker's history was read - so a retry armed only after a FAILED replay
    would never run, and opens would stay refused until a snapshot or a
    reconnect happened to replay. The clock is the test's; the job that runs
    when its period has passed is the one setup_subscriptions armed."""
    monkeypatch.setattr(Trader, '_EXECUTION_REPLAY_RETRY_S', RETRY_EVERY)
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        script_book(stack.gateway)
        trader, clock = stack.trader, stack.own_the_clock()
        trader.order_tracker.close(timeout=2)
        trader.order_tracker = OrderLifecycleTracker(None)        # as Trader.__init__ leaves it: no journal yet
        await stack.connect()
        tracker = trader.order_tracker
        assert stack.fills() == [] and tracker.health['pending'] > 0, 'heard and held; nothing is journaled yet'
        assert tracker.health['replay_required'] is True and tracker.health['healthy'] is False
        assert trader._execution_history_ready is True, 'the history WAS read: the connect-time replay did not fail'

        tracker.set_event_store(trader.event_store)               # Trader.connect(), further down
        await stack.settled()
        rows = stack.rows()
        assert (rows[(ACCOUNT, ENTRY)]['status'], rows[(ACCOUNT, ENTRY)]['filled']) == ('Filled', 100)
        assert (rows[(ACCOUNT, STOP)]['status'], rows[(ACCOUNT, COVER)]['status']) == ('PreSubmitted', 'Submitted')
        assert ledger(stack, ENTRY) == [('BUY', 100, 10.5, 'orb', AAA.conId, 30)] and len(stack.fills()) == 1
        assert tracker.health['replay_required'] is True and tracker.health['healthy'] is False, (
            'no replay has been acknowledged with the journal attached')

        asked = stack.gateway.count('completedOrders')
        assert clock.advance(RETRY_EVERY) == 1, 'the retry armed at connect is due, and nothing else is'
        await stack.gateway.received('completedOrders', count=asked + 1)
        await until(lambda: not tracker.health['replay_required'], 'the armed retry\'s replay to be acknowledged')
        await stack.settled()
        assert tracker.health['healthy'] is True
        assert ledger(stack, ENTRY) == [('BUY', 100, 10.5, 'orb', AAA.conId, 30)] and len(stack.fills()) == 1


# ---------------------------------------------------------------------------------------------
# "Empty" means flat only after THIS connection has read positions.
# ---------------------------------------------------------------------------------------------
@pytest.mark.asyncio
@pytest.mark.parametrize('after_the_outage', ['flat', 'short_remains'])
async def test_an_empty_position_list_is_flat_only_once_this_connection_has_read_positions(
        tmp_path, monkeypatch, after_the_outage):
    """While MMR was disconnected the broker closed positions. The dropped
    socket leaves ib_async with an empty list (it wipes its state); on the new
    connection ib_async's own startup fetch of positions times out, so its
    list is empty because it was never loaded. Neither "empty" may be believed
    (a SELL would then be an opening short): until MMR's own read completes on
    the new connection the last known holdings answer.

    Nor is "nothing listed for THIS account" an answer while that read is
    still arriving. The login manages two accounts and TWS answers for both,
    one row at a time; when the master account's rows come first, ib_async's
    list is no longer empty and still holds no word about ours.

    Once the read completes, the broker's answer stands - an account that is
    now flat reads flat, however stale the cache."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, trader = stack.gateway, stack.trader
        script_book(gateway)
        first = await stack.connect()
        before = {(ACCOUNT, 'AAA'): 100.0, (ACCOUNT, 'BBB'): -40.0}
        assert holdings(trader) == before, 'the live list: this account only, sign kept'

        gateway.drop()
        assert stack.ib is first and not first.isConnected() and first.positions() == [], (
            'ib_async\'s own teardown: the connection that HAD read positions now lists none')
        assert holdings(trader) == before, 'the wiped list of a dead socket is not flat'
        shorten_startup_sync(monkeypatch, 1.0)        # the reconnect's startup fetch gives up after a second
        del gateway.positions[(ACCOUNT, AAA.conId)]
        if after_the_outage == 'flat':
            del gateway.positions[(ACCOUNT, BBB.conId)]
        asked = gateway.count('positions')
        gateway.hold('positions')                     # neither ib_async's startup fetch nor MMR's read is answered
        reconnecting = asyncio.create_task(stack.connect())
        await gateway.received('positions', count=asked + 2)

        fresh = stack.ib
        assert fresh is not first and fresh.isConnected()
        assert fresh.positions() == [], 'ib_async has not been told anything on this connection'
        assert holdings(trader) == before, 'not loaded yet is not flat'

        gateway.position_rows(MASTER)                 # the answer begins: the master account's rows, no end yet
        assert [(p.account, p.contract.symbol) for p in fresh.positions()] == [(MASTER, 'AAA')]
        assert holdings(trader) == before, 'another account\'s rows are not evidence that this one is flat'

        gateway.release('positions')
        await reconnecting
        expected = {} if after_the_outage == 'flat' else {(ACCOUNT, 'BBB'): -40.0}
        assert holdings(trader) == expected, 'the broker has answered on this connection'
        assert {p.account for p in fresh.positions()} >= {MASTER}, 'the master account is still reported by IB'


@pytest.mark.asyncio
@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'NEW-WP07-F: the positions-synced marker guards the EMPTY list only - while this connection\'s positions read '
    'is still arriving, the rows of the pinned account delivered so far are returned as its whole holdings'))
async def test_the_rows_delivered_so_far_are_not_this_account_s_holdings(tmp_path, monkeypatch):
    """The same reconnect with nothing closed at the broker: the account is
    still long 100 AAA and short 40 BBB. The answer to the new connection's
    read has begun - the AAA row is in; the BBB row and the end of the answer
    are not. The short is still there. Taken for the whole account, the one
    row says it is gone: the BUY that covers it is then an opening order, and
    is gated - or refused - as one. Until the read has completed the last
    known holdings answer, as they do for a list that is still empty."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, trader = stack.gateway, stack.trader
        script_book(gateway)
        first = await stack.connect()
        before = {(ACCOUNT, 'AAA'): 100.0, (ACCOUNT, 'BBB'): -40.0}
        control(holdings(trader) == before, 'both positions are known before the outage')

        gateway.drop()
        shorten_startup_sync(monkeypatch, 1.0)
        asked = gateway.count('positions')
        gateway.hold('positions')
        reconnecting = asyncio.create_task(stack.connect())
        try:
            await gateway.received('positions', count=asked + 2)
            control(stack.ib is not first and stack.ib.positions() == [], 'a new connection that has been told nothing')
            control(holdings(trader) == before, 'while the list is empty the last known holdings answer')

            gateway.position_rows(ACCOUNT, first=1)
            control([(p.account, p.contract.symbol) for p in stack.ib.positions()] == [(ACCOUNT, 'AAA')],
                    'one row of this account has arrived; the answer has not ended')
            assert holdings(trader) == before
        finally:
            gateway.release('positions')
            await reconnecting
        control(holdings(trader) == before, 'the completed read says the same')


def give_up_on_the_positions_read_after(monkeypatch, seconds: float) -> None:
    """MMR gives its own positions read 30 s (``IBAIORx.subscribe_positions``).
    A test about that read TIMING OUT uses a shorter bound: the request is
    still really sent, really unanswered and really withdrawn."""
    waits = ibreactive.single_flight

    async def impatient(ib, key, call, timeout=10.0):
        return await waits(ib, key, call, seconds if key == 'positions' else timeout)

    monkeypatch.setattr(ibreactive, 'single_flight', impatient)


async def how_it_ended(awaitable) -> Optional[Exception]:
    try:
        await awaitable
    except Exception as failure:
        return failure
    return None


# What a connection had been told about positions when MMR's own read on it
# failed: what ib_async's table lists. TWS answers a positions request for
# every account of the login, one row at a time, and what has arrived is in the
# table whether or not the answer ever ends.
TOLD = {
    'nothing': [],
    'the master account\'s rows and no row of ours': [(MASTER, 'AAA')],
}


@pytest.mark.asyncio
@pytest.mark.parametrize('told', list(TOLD))
@pytest.mark.parametrize('the_read', ['is never answered', 'fails with an error'])
async def test_a_positions_read_that_failed_is_not_a_positions_read(tmp_path, monkeypatch, the_read, told):
    """"This connection has read positions" is not "this connection has tried
    to". In the two tests above MMR's own read is only ever late: withheld,
    then answered. Here it FAILS - the gateway never answers it and MMR's
    bound runs out, or the request itself ends in an error - on a connection
    whose startup fetch went unanswered too. The socket stays up.

    ib_async's list for the account is empty, for one of two reasons, and
    neither is an answer. Nothing was loaded on this connection. Or an answer
    had BEGUN - the master account's rows are in the table - and reached
    neither a row of ours nor its end: a table that lists something is not a
    table that was read, and a read does not become one because another
    account's rows had arrived when it failed.

    The stop filled during the outage; the account is still short 40 BBB. An
    empty list believed now says the account is flat: the BUY that covers the
    short is then an opening order, and is gated - or refused - as one. Until
    a read has COMPLETED the last known holdings answer, as they do while the
    read is still on its way.

    And the failure is not swallowed: the connection attempt ends in it, which
    is what makes the reconnect loop try again. Once a read does complete -
    here on the next connection - the broker's answer stands."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, trader = stack.gateway, stack.trader
        script_book(gateway)
        first = await stack.connect()
        before = {(ACCOUNT, 'AAA'): 100.0, (ACCOUNT, 'BBB'): -40.0}
        control(holdings(trader) == before, 'both positions are known before the outage')

        gateway.drop()
        del gateway.positions[(ACCOUNT, AAA.conId)]         # the stop filled while MMR was disconnected
        asked = gateway.count('positions')
        gateway.hold('positions')                           # no positions request is answered on this connection
        with monkeypatch.context() as impatient:            # the shortened bounds end with the failed attempt
            shorten_startup_sync(impatient, 1.0)            # ib_async's startup fetch gives up after a second
            await trader.client.connect_async()
            fresh = stack.ib
            control(fresh is not first and fresh.isConnected() and fresh.positions() == [],
                    'a new connection that has been told nothing about positions')
            if TOLD[told]:
                gateway.position_rows(MASTER)               # an answer begins: the master's rows, and no end
            control(table(fresh) == TOLD[told], f'ib_async\'s table on the new connection lists {told}')
            if the_read == 'is never answered':
                give_up_on_the_positions_read_after(impatient, 0.05)
            else:
                fresh.reqPositionsAsync = AsyncMock(side_effect=ConnectionError('positions unavailable'))
            ended = await how_it_ended(trader.connected_event())
        sent = gateway.count('positions') - asked
        control(sent == (2 if the_read == 'is never answered' else 1),
                f'ib_async\'s startup fetch and MMR\'s own read are the positions requests that were sent, not {sent}')
        control(stack.ib is fresh and fresh.isConnected() and table(fresh) == TOLD[told],
                'the socket is still up, and nothing more has been said about positions on it')

        assert holdings(trader) == before, 'a read that failed has not said that the account is flat'
        assert isinstance(ended, Exception), 'the attempt is reported as failed: the reconnect loop tries again'

        gateway.drop()
        gateway.release('positions')                        # from here on the gateway answers
        await stack.connect()
        assert holdings(trader) == {(ACCOUNT, 'BBB'): -40.0}, 'a read has completed: the broker\'s answer stands'


BROKER_SETUP_PENDING = {'broker_setup': 'unevaluable:setup-incomplete'}


async def an_opening(trader):
    """What the shared opening policy answers a forex BUY: an opening it passes
    without a margin preview once nothing else refuses."""
    euro = Contract(secType='CASH', symbol='EUR', currency='USD', exchange='IDEALPRO', conId=12087792)
    return await trader.margin_checks(euro, Order(action='BUY', totalQuantity=20000))


@pytest.mark.asyncio
async def test_a_trader_wired_by_hand_owes_the_setup_of_the_connection_it_ran_connected_event_on(tmp_path):
    """Owner decision 17a, "no opening until a setup has completed", for a
    Trader that ``Trader.connect()`` never started - this file's: the socket is
    opened and ``connected_event`` awaited by hand. ``connect()`` is one of the
    two places that record that a setup is owed; ``connected_event`` itself is
    the other, and the only one such a Trader passes through. The exemption is
    for a Trader on which NEITHER ran, and for no other.

    Before any connection it owes nothing and is not refused. A
    ``connected_event`` whose setup fails (MMR's own positions read ends in an
    error; the socket stays up) tells its caller, as it always did for a
    hand-wired Trader - and from then on an opening is refused with
    ``broker_setup`` and the status says the setup is not complete. Once a
    ``connected_event`` has run to its end, the opening is admitted."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, trader = stack.gateway, stack.trader
        script_book(gateway)
        trader.data = object()                              # status() only asks whether storage exists
        control(not hasattr(trader, '_setup_owed') and not hasattr(trader, '_setup_retry_owned'),
                'a Trader that Trader.connect() did not start, before any connected_event')
        control((await an_opening(trader)).approved is True and trader.status()['ib_setup_complete'] is True,
                'no connection setup was ever owed: the opening is admitted')

        await trader.client.connect_async()
        first = stack.ib
        first.reqPositionsAsync = AsyncMock(side_effect=ConnectionError('positions unavailable'))
        ended = await how_it_ended(trader.connected_event())
        control(isinstance(ended, ConnectionError) and stack.ib is first and first.isConnected()
                and not getattr(trader, '_reconnecting', False),
                'the setup failed, its caller was told, the socket is up and nothing is reconnecting')

        refused = await an_opening(trader)
        assert (refused.approved, refused.checks) == (False, BROKER_SETUP_PENDING)
        assert trader.status()['ib_setup_complete'] is False

        gateway.drop()
        await stack.connect()                               # a connected_event that runs to its end
        admitted = await an_opening(trader)
        assert admitted.approved is True and 'broker_setup' not in admitted.checks
        assert trader.status()['ib_setup_complete'] is True


@pytest.mark.asyncio
@pytest.mark.parametrize('told', list(TOLD))
@pytest.mark.parametrize('the_read', ['is never answered', 'fails with an error'])
async def test_the_reconnect_loop_asks_again_until_a_positions_read_completes_and_no_empty_list_is_believed_before(
        tmp_path, monkeypatch, the_read, told):
    """The same failed read with nobody calling connected_event by hand: the
    socket drops and the REAL reconnect loop (Trader.disconnected_event) takes
    it from there. Its connect succeeds, its setup fails at MMR's positions
    read, it catches that and tries again - on the socket that is up - for as
    long as the read fails.

    While it is at it, two reads have failed on this connection and a third is
    on its way. None of that is a reason to believe the empty list: not that
    the loop is at work ("it will sort it out"), not that a second read has
    failed where the first did ("it will not get better"), not that the table
    lists another account's rows by now. In the test above the read fails
    once and no loop runs, so each of those passes it.

    When the gateway answers, the loop's read completes on that same
    connection, the loop ends, and the broker's answer stands."""
    skip_reconnect_backoff(monkeypatch)
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, trader = stack.gateway, stack.trader
        script_book(gateway)
        first = await stack.connect()
        stack.follow_the_socket()
        await stack.settled()
        before = {(ACCOUNT, 'AAA'): 100.0, (ACCOUNT, 'BBB'): -40.0}
        control(holdings(trader) == before, 'both positions are known before the outage')

        asked = gateway.count('positions')
        gateway.hold('positions')                           # no positions request is answered until further notice
        shorten_startup_sync(monkeypatch, 1.0)
        if the_read == 'is never answered':
            give_up_on_the_positions_read_after(monkeypatch, 0.05)
        gateway.drop()                                      # the real loop takes it from here
        del gateway.positions[(ACCOUNT, AAA.conId)]         # the stop filled while MMR was disconnected
        await gateway.received('positions', count=asked + 1)            # the new connection's startup fetch
        fresh = stack.ib
        control(fresh is not first and fresh.positions() == [], 'a new connection, told nothing about positions')
        if TOLD[told]:
            gateway.position_rows(MASTER)                   # an answer begins: the master's rows, and no end
        if the_read == 'is never answered':
            # ib_async's startup fetch, then MMR's own read on three attempts of the loop
            await gateway.received('positions', count=asked + 4)
        else:
            # MMR's own read ends in an error on two attempts of the loop; the third is sent, and waits
            ask, errors = fresh.reqPositionsAsync, [ConnectionError('positions unavailable')] * 2

            async def unavailable_twice():
                if errors:
                    raise errors.pop()
                return await ask()

            fresh.reqPositionsAsync = unavailable_twice
            await gateway.received('positions', count=asked + 2)
            control(not errors, 'two of MMR\'s reads ended in an error before the one that is waiting')
        control(stack.ib is fresh and fresh.isConnected() and table(fresh) == TOLD[told],
                f'one new connection, still up, whose table lists {told}')
        control(getattr(trader, '_reconnecting', False) is True, 'the reconnect loop is still at it')

        assert holdings(trader) == before, 'reads that failed have not said that the account is flat'

        gateway.release('positions')                        # from here on the gateway answers
        await stack.reconnected(first)
        assert stack.ib is fresh, 'the loop tried again on the socket that was up'
        assert holdings(trader) == {(ACCOUNT, 'BBB'): -40.0}, 'a read has completed: the broker\'s answer stands'


@pytest.mark.asyncio
@pytest.mark.parametrize('the_read', ['is never answered', 'fails with an error'])
async def test_an_answer_that_reached_a_row_of_ours_before_the_read_failed_has_not_said_what_else_we_hold(
        tmp_path, monkeypatch, the_read):
    """The answer that never ended can have reached OUR account too. Nothing
    closed during this outage: the account is long 100 AAA and short 40 BBB.
    On the new connection the master's rows arrive, then the first of ours -
    the long - and then nothing: no row for the short, no end, and MMR's own
    read fails. ib_async's table lists this account now, and every account of
    the login. It is still not a read: it has said nothing about the short.

    Then the long's stop fills, and TWS says so. The one row of ours this
    connection was ever given is gone and its list for the account is empty,
    while the account is short 40 BBB. A failed read counted as a read
    "because the table listed us" reads that empty list as flat: the BUY that
    covers the short is then an opening order, and is gated - or refused - as
    one.

    Only the short is this test's statement. The long that has just been sold
    is still in today's answer: the cache that stands in for a connection
    which has not read is not fed by that connection's position messages (MMR
    subscribes to them after its read), so it has not heard of the sale. What
    that cache may hold is the owner's (decision 6) - see the pin of
    NEW-WP-07-1 further down."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, trader = stack.gateway, stack.trader
        _entry, stop, _cover, _foreign = script_book(gateway)
        first = await stack.connect()
        before = {(ACCOUNT, 'AAA'): 100.0, (ACCOUNT, 'BBB'): -40.0}
        control(holdings(trader) == before, 'both positions are known before the outage')

        gateway.drop()                                      # nothing happens at the broker meanwhile
        gateway.hold('positions')
        with monkeypatch.context() as impatient:
            shorten_startup_sync(impatient, 1.0)
            await trader.client.connect_async()
            fresh = stack.ib
            control(fresh is not first and fresh.isConnected() and fresh.positions() == [],
                    'a new connection that has been told nothing about positions')
            gateway.position_rows(MASTER)                   # an answer begins: the master's rows ...
            gateway.position_rows(ACCOUNT, first=1)         # ... and the first of ours. No second row, no end.
            control(table(fresh) == [(MASTER, 'AAA'), (ACCOUNT, 'AAA')],
                    'ib_async\'s table lists the master\'s row and our long, and not our short')
            if the_read == 'is never answered':
                give_up_on_the_positions_read_after(impatient, 0.05)
            else:
                fresh.reqPositionsAsync = AsyncMock(side_effect=ConnectionError('positions unavailable'))
            ended = await how_it_ended(trader.connected_event())
        control(isinstance(ended, Exception) and stack.ib is fresh and fresh.isConnected(),
                'MMR\'s own read failed, and the socket is still up')

        gateway.execute(stop, 100, '9.41', exec_id='stopped-out', at=SESSION.at)       # the stop sells the long
        await stack.settled()
        control(table(fresh) == [(MASTER, 'AAA')], 'the one row of ours this connection was given is gone')

        assert holdings(trader).get((ACCOUNT, 'BBB')) == -40.0, (
            'this connection has said nothing about the short: a read that failed has not said it is gone')

        gateway.drop()
        gateway.release('positions')                        # from here on the gateway answers
        await stack.connect()
        assert holdings(trader) == {(ACCOUNT, 'BBB'): -40.0}, 'a read has completed: the broker\'s answer stands'


@pytest.mark.asyncio
async def test_a_position_list_that_cannot_be_read_is_not_flat(tmp_path):
    """The read of ib_async's position table itself raises. That is not an
    answer either: the last known holdings stand in for it. Read as flat, a
    held position's exit would be classified - and gated - as an opening
    order for as long as the table cannot be read."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        script_book(stack.gateway)
        await stack.connect()
        before = {(ACCOUNT, 'AAA'): 100.0, (ACCOUNT, 'BBB'): -40.0}
        control(holdings(stack.trader) == before, 'both positions are known')

        def unreadable(account=''):
            raise RuntimeError('the position table cannot be read')

        stack.ib.positions = unreadable
        try:
            assert holdings(stack.trader) == before
        finally:
            del stack.ib.positions
        assert holdings(stack.trader) == before, 'and readable again, it says the same'


# ---------------------------------------------------------------------------------------------
# What "the last known holdings" are: one sequence, read two ways. Owner decision 6.
# ---------------------------------------------------------------------------------------------
async def a_long_closed_in_one_outage_and_then_a_second_outage(stack) -> None:
    """Long 100 AAA and short 40 BBB. The socket drops; the long's stop fills
    while MMR is disconnected; the reconnect reads the account - short 40 BBB
    and no AAA. Then the socket drops a second time, and nothing happens at
    the broker. No position MESSAGE ever said that AAA was closed: MMR was not
    connected when it happened, and the read that followed lists what is
    held, not what is not."""
    gateway, trader = stack.gateway, stack.trader
    script_book(gateway)
    await stack.connect()
    control(holdings(trader) == {(ACCOUNT, 'AAA'): 100.0, (ACCOUNT, 'BBB'): -40.0},
            'both positions are known before the first outage')

    gateway.drop()
    del gateway.positions[(ACCOUNT, AAA.conId)]             # the stop filled while MMR was disconnected
    await stack.connect()
    control(holdings(trader) == {(ACCOUNT, 'BBB'): -40.0}, 'the reconnect read the account: the long is gone')

    gateway.drop()                                          # a second outage; nothing happens at the broker


@pytest.mark.asyncio
async def test_today_a_holding_no_position_message_closed_is_held_again_from_the_second_drop_until_the_next_read(
        tmp_path, monkeypatch):
    """Pinned by name, not endorsed - and what the human-owned spec asserts
    for this sequence. tests/invariants/test_position_readers.py, property 2
    (TestAcrossDisconnectsAndReconnects), keeps a holding "remembered" from
    the message that reported it until a position message says closed; a
    completed sync that no longer lists it does not take it out of the model.
    For a connection that has said nothing about the account it then demands
    that every remembered holding is believed: 'a remembered holding read as
    flat' is the failure. Its harness sets the positions-synced marker
    itself, so it never runs setup_subscriptions; this is the same sequence
    on the production stack.

    From the second drop on MMR answers long 100 AAA again - the shares the
    stop sold two connections ago - and goes on answering it on the next
    connection for as long as that connection has been told nothing about
    the account (its startup fetch goes unanswered here) and MMR's own read
    has not completed. On that connection an order can go out: of a SELL of
    250 AAA, 100 shares are a reduction of a holding that does not exist,
    excused from every gate, and open a short.

    Whoever changes what is answered here changes this test AND the one
    below, and needs the owner's four-point revision of property 2
    (tests/invariants/README.md) before either."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, trader = stack.gateway, stack.trader
        await a_long_closed_in_one_outage_and_then_a_second_outage(stack)
        remembered = {(ACCOUNT, 'AAA'): 100.0, (ACCOUNT, 'BBB'): -40.0}
        assert holdings(trader) == remembered, 'what the spec\'s model remembers: every holding no message closed'

        down = stack.ib
        shorten_startup_sync(monkeypatch, 1.0)
        asked = gateway.count('positions')
        gateway.hold('positions')                 # neither ib_async's startup fetch nor MMR's read is answered
        reconnecting = asyncio.create_task(stack.connect())
        await gateway.received('positions', count=asked + 2)
        control(stack.ib is not down and stack.ib.isConnected() and stack.ib.positions() == [],
                'a third connection is up, and has been told nothing about positions')
        assert holdings(trader) == remembered
        excused = trader.split_for_order(AAA, 'SELL', 250.0)
        assert (excused.reduce_qty, excused.open_qty) == (100.0, 150.0)

        gateway.release('positions')
        await reconnecting
        assert holdings(trader) == {(ACCOUNT, 'BBB'): -40.0}, 'the read has completed: the broker\'s answer stands'
        still_open = trader.split_for_order(AAA, 'SELL', 250.0)
        assert (still_open.reduce_qty, still_open.open_qty) == (0.0, 250.0)


@pytest.mark.asyncio
@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'decision needed: 6 (position reads: "unknown" instead of the never-cleared cache; G16) - NEW-WP-07-1: the '
    'cache that answers for a dead socket still holds a position the last COMPLETED read no longer listed, so it '
    'is held again as soon as the socket drops. NOT a defect to repair on sight: it contradicts property 2 of '
    'tests/invariants/test_position_readers.py as modelled (TestAcrossDisconnectsAndReconnects: a holding stays '
    'remembered until a position message says closed, and a completed sync that does not list it is no such '
    'message), which asserts for this very sequence what the code does. Turning this green needs the owner\'s '
    'four-point revision of that property; if the owner keeps the property, delete this test'))
async def test_a_position_the_last_read_no_longer_listed_is_not_held_again_when_the_socket_drops(tmp_path):
    """The other reading of the sequence above: "the last known holdings" are
    what the last COMPLETED read said. The reconnect read the account - short
    40 BBB, no AAA - and nothing has happened at the broker since, so what
    MMR last knew is still: no AAA.

    The cache that answers for a dead socket - and for a new connection until
    its own read has completed - is only ever added to. It still holds the
    100 AAA of two connections ago, so the long that was read as closed is
    held again: a SELL of AAA is then an exit (ungated) of shares that do not
    exist, and opens a short. (Nor is it fed by a connection that has not
    read yet: see the test of an answer that had reached a row of ours when
    the read failed.)

    DECISION NEEDED, and not a repair. The human-owned spec asserts the
    opposite for this sequence (the test above says where), and the code
    agrees with the spec. A change that turns this test green either turns
    that invariant red - forgetting in get_positions what a completed read
    no longer lists does: [position, drop and reconnect, sync completes,
    drop and reconnect], assert 0.0 == 1.0 - or sits in setup_subscriptions,
    where the spec's harness does not look, and makes the spec's sentence
    untrue while its test stays green; the test above is there to notice
    that one. Which reading holds is the owner's (decision 6 recommends
    "unknown" before the first sync, which revises both); until property 2
    has had its four-point revision this stays an xfail, and if the owner
    keeps the property as it is, this test goes."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        await a_long_closed_in_one_outage_and_then_a_second_outage(stack)
        assert holdings(stack.trader) == {(ACCOUNT, 'BBB'): -40.0}


# A fetch of ib_async's startup sync, and the request of setup_subscriptions
# that shares its key in ib_async's registry (the name the gateway knows it by).
OWN_REQUEST_AFTER = {'positions': 'positions', 'openOrders': 'allOpenOrders', 'completedOrders': 'completedOrders'}


def give_up_on_mmr_s_own_request_after(monkeypatch, own: str, seconds: float) -> None:
    """MMR bounds every request setup_subscriptions makes: 30 s for its own
    positions read and for the open orders the book is primed with
    (``single_flight``), 5 s for each request of the replay. A test in which
    one of them goes unheard shortens THAT bound, so that waiting it out takes
    ``seconds``; the request is still really sent and really withdrawn."""
    if own == 'positions':
        give_up_on_the_positions_read_after(monkeypatch, seconds)
    elif own == 'allOpenOrders':
        waits = trading_runtime.single_flight

        async def impatient(ib, key, call, timeout=10.0):
            return await waits(ib, key, call, seconds if key == 'openOrders' else timeout)

        monkeypatch.setattr(trading_runtime, 'single_flight', impatient)
    else:
        control(own == 'completedOrders', f'no bound is known for a {own} request')
        patient = execution_replay.replay_execution_history

        async def impatient(ib, tracker, timeout=5.0):
            return await patient(ib, tracker, timeout=seconds)

        monkeypatch.setattr(execution_replay, 'replay_execution_history', impatient)


@pytest.mark.asyncio
@pytest.mark.parametrize('startup_fetch', list(OWN_REQUEST_AFTER))
@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'decision needed: with BUG-69 (owner decision 21, the reconnect contract) - WP-22\'s open question whether MMR '
    'should withdraw the start-up request ib_async\'s own connect abandons, as it withdraws its own, so that '
    'setup\'s request is heard. A REGISTERED defect, not a new one: nothing withdraws a startup fetch ib_async gave '
    'up on, so ib_async takes the answer to MMR\'s own next request of that key for the abandoned fetch\'s and '
    'discards it. Pinned by name for the positions key in tests/test_connect_async_replacement.py and '
    'tests/test_reconnect_loop_retry.py. What this file adds (NEW-WP-07-2): the open-orders and the '
    'completed-orders keys lose their answer the same way - the open orders the book is primed with wait out 30 s '
    'and fail setup_subscriptions as the positions read does, the replay waits out 5 s and fails'))
async def test_mmr_s_own_request_is_answered_although_the_startup_fetch_of_its_kind_never_was(
        tmp_path, monkeypatch, startup_fetch):
    """The gateway drops ONE request of ib_async's startup sync (it never
    answers it; ib_async gives up after its timeout and connects anyway).
    setup_subscriptions then asks for the same thing itself - the replay's
    completed orders, MMR's own positions read, the open orders the book is
    primed with - and the gateway answers at once.

    ib_async keeps expecting the answer it gave up on for a minute, and takes
    the next answer of that key for it. MMR withdraws every request it
    abandons ITSELF for exactly this reason (ib_compat.forget_unanswered);
    nobody withdraws the ones the startup sync abandoned. So the answer MMR
    asked for is thrown away, and its request waits out its own bound.

    This is not a new defect. For the positions key it is registered, pinned
    by name where the reconnect path is tested
    (tests/test_connect_async_replacement.py::test_today_the_answer_to_the_
    next_request_is_taken_for_the_abandoned_start_up_one,
    tests/test_reconnect_loop_retry.py::test_today_a_start_up_request_the_
    gateway_never_answers_costs_the_first_setup_as_well), and waits for the
    owner: withdraw the abandoned request or not, to be decided with BUG-69.
    What this file adds is the reach of it: the open orders and the completed
    orders share a key with a startup fetch too, and lose their answer the
    same way. The statement is the one the decision is about - the request
    MMR makes is heard - for each of the three.

    The test waits for the connect attempt to END, not for a number of turns
    of the event loop: once the replay's requests are answered it hands a
    wait for the journal to a thread, and how many turns the loop makes
    meanwhile is anybody's guess (from a few dozen to well over a thousand
    were measured). So that today's outcome does not take thirty seconds,
    MMR's patience with the one request at stake is a second, and that
    second is what is waited out today. An answer that is taken is taken
    within a turn or two of the loop, whatever the bound.

    And ONE request has to be enough. A second request of the same kind
    would be heard - the first answer used up what ib_async was owed - while
    the answer MMR asked for had still been thrown away, and its bound waited
    out."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, trader = stack.gateway, stack.trader
        script_book(gateway)
        with monkeypatch.context() as impatient:
            shorten_startup_sync(impatient, 1.0)
            gateway.lose(startup_fetch, times=1)            # one startup fetch: never answered
            await trader.client.connect_async()
        own, answered = OWN_REQUEST_AFTER[startup_fetch], []
        control(gateway.count(startup_fetch) == 1 and (own == startup_fetch or gateway.count(own) == 0),
                'the startup sync asked once, and MMR has not asked yet')
        asked = gateway.count(own)
        gateway.then(own, lambda: answered.append(own))
        with monkeypatch.context() as impatient:
            give_up_on_mmr_s_own_request_after(impatient, own, 1.0)
            connecting = asyncio.create_task(how_it_ended(trader.connected_event()))
            try:
                await until(lambda: answered, f'the gateway to answer MMR\'s own {own} request')
                await until(connecting.done, 'the connect attempt to end')
            finally:
                connecting.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await connecting
        ended, requests = connecting.result(), gateway.count(own) - asked
        heard = ended is None and trader._execution_history_ready and requests == 1
        assert heard, (f'the gateway answered MMR\'s {own} request, and MMR did not take the answer: the connect '
                       f'attempt ended in {ended!r} after {requests} such request(s), history read: '
                       f'{trader._execution_history_ready}')


def still_running() -> list:
    """Every task but the caller's that has not ended: what the event loop still has to do."""
    return [task for task in asyncio.all_tasks() if task is not asyncio.current_task() and not task.done()]


@pytest.mark.asyncio
@pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'BUG-69 (G95; retry or exit: owner decision 21): a subscription setup that fails at the FIRST connect is never '
    'run again - connected_event runs there as a task of ib_async\'s connectedEvent that nobody awaits, and the '
    'service stays connected without what setup had not reached. Not a new finding: pinned through the real '
    'Trader.connect() in tests/test_first_connect_setup.py. Stated here for the RETRY half of the decision and '
    'for a positions read of MMR\'s own that outlasts its bound: something asks the broker for positions again'))
async def test_a_setup_that_failed_on_the_first_connection_is_run_again(tmp_path, monkeypatch):
    """After a RECONNECT a failed setup is the reconnect loop's business: it
    catches the failure and tries again, which is what the tests of a failed
    positions read count on. On the FIRST connection there is no loop.
    Trader.connect() registers connected_event on ib_async's connectedEvent,
    and the event runs it as a task nobody awaits.

    That is BUG-69 (G95), and it is pinned where the whole start is run:
    tests/test_first_connect_setup.py, seven tests of what it leaves behind
    and one strict xfail for "retries until it is set up, or exits non-zero" -
    which of the two is owner decision 21. This test is the same defect seen
    from the wiring: MMR's own positions read is not answered within its
    bound on the first connection (a gateway that is busy right after its
    login; with the abandoned startup fetch of the test above, one unanswered
    startup fetch is enough). The task ends in a TimeoutError, and that is
    the end of it: the socket is up, nothing after the positions read was set
    up, and nothing is armed that would notice.

    The gateway answers again at once. The statement is the RETRY half of the
    decision, in the one form every retry shares: whatever runs setup again -
    the reconnect loop, a task, a periodic job - has to ask the broker for
    positions again. (If the owner decides for an exit instead, this test
    cannot see it and goes; the xfail in tests/test_first_connect_setup.py
    accepts either.)

    Time is the test's: waits of a second or more return at once, and the
    Trader's scheduler is a clock the test moves ten minutes on. After each
    minute it waits for an EVENT - the broker is asked, or everything that
    minute started has ended - and not for a number of turns of the loop: a
    setup that is run again replays first, and the replay waits for the
    journal on a thread."""
    skip_reconnect_backoff(monkeypatch)
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, trader, clock = stack.gateway, stack.trader, stack.own_the_clock()
        script_book(gateway)
        stack.follow_the_socket()                           # as Trader.connect() does: before the socket is opened
        gateway.then('positions', lambda: gateway.hold('positions'))    # the startup fetch is answered, no later one
        with monkeypatch.context() as impatient:
            give_up_on_the_positions_read_after(impatient, 0.05)
            await trader.client.connect_async()
            await gateway.received('positions', count=2)
            asked = gateway.count('positions')
            control(asked == 2, 'ib_async\'s startup fetch and the first setup\'s own read, and no other so far')
            setting_up, = [task for task in asyncio.all_tasks()         # the task connectedEvent started
                           if getattr(task.get_coro(), '__qualname__', '') == 'Trader.connected_event']
            await until(lambda: setting_up.done() or gateway.count('positions') > asked,
                        'the first setup to end (or, were it to try again by itself, to ask again)')
        if setting_up.done():
            control(isinstance(setting_up.exception(), TimeoutError)
                    and stack.ib.isConnected() and not hasattr(trader, '_positions_synced_ib'),
                    'the first setup ended in a timeout at its positions read, on a socket that is still up')

        gateway.release('positions')                        # from here on the gateway answers at once
        for _minute in range(10):
            clock.advance(60.0)
            await until(lambda: gateway.count('positions') > asked or not still_running(),
                        'the broker to be asked for positions again, or what that minute started to end')
        assert gateway.count('positions') > asked, 'ten minutes on, nothing has asked the broker for positions again'


# ---------------------------------------------------------------------------------------------
# Every sequence of three: a fill heard by status, a fill heard by execution, a fill nobody heard.
# ---------------------------------------------------------------------------------------------
EVENTS = {
    'status': 'the broker fills 20 and the client hears the order status only',
    'receipt': 'the broker fills 20 and the client hears the execution only',
    'outage': 'the socket drops, the broker fills 20 unheard, the client reconnects',
}


@pytest.mark.asyncio
@pytest.mark.parametrize('sequence', [(a, b, c) for a in EVENTS for b in EVENTS for c in EVENTS],
                         ids=lambda sequence: '-'.join(sequence))
async def test_after_every_sequence_of_three_events_mmr_holds_what_the_broker_holds(tmp_path, sequence):
    """A stop for the whole 60-share position fills in three pieces of 20, each
    delivered one of three ways - all 27 orderings. After EVERY event the
    tracker's executed quantity and status, the ledger's shares and the
    position MMR reports equal the broker's; the last piece leaves the account
    flat, which must read as flat however the cache was filled before."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, trader = stack.gateway, stack.trader
        gateway.hold_position(ACCOUNT, AAA, 60, '10.5')
        gateway.hold_position(MASTER, AAA, 5000, 10)
        stop = broker_order(AAA, order_id=31, perm_id=STOP, account=ACCOUNT, action='SELL', quantity=60,
                            order_type='STP', owner='orb', intent='i-stop', status='PreSubmitted', auxPrice=9.5)
        gateway.orders.append(stop)
        await stack.connect()
        await stack.settled()
        assert holdings(trader) == {(ACCOUNT, 'AAA'): 60.0}

        for step, event in enumerate(sequence, start=1):
            if event == 'outage':
                gateway.drop()
                gateway.execute(stop, 20, '9.4', exec_id=f'fill-{step}', at=SESSION.at, heard=False)
                await stack.connect()
            else:
                gateway.execute(stop, 20, '9.4', exec_id=f'fill-{step}', at=SESSION.at,
                                report_status=event == 'status', report_execution=event == 'receipt')
            await stack.settled()

            sold, where = 20 * step, f'after {sequence[:step]}'
            row = stack.rows()[(ACCOUNT, STOP)]
            assert row['filled'] == sold, where
            if event != 'receipt':          # an execution alone does not carry the order's new status
                assert row['status'] == ('Filled' if sold == 60 else 'PreSubmitted'), where
            quantities = [quantity for _action, quantity, *_rest in ledger(stack, STOP)]
            assert sum(quantities) == sold and min(quantities) > 0, where
            assert {action for action, *_rest in ledger(stack, STOP)} == {'SELL'}, where
            assert holdings(trader) == ({(ACCOUNT, 'AAA'): 60.0 - sold} if sold < 60 else {}), where
            assert trader._execution_history_ready and not stack.tracker.health['replay_required'], where


@pytest.mark.asyncio
async def test_setup_refuses_to_run_on_a_socket_that_is_not_connected(tmp_path):
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        with pytest.raises(ConnectionError, match='not connected'):
            await stack.trader.setup_subscriptions()
        assert not hasattr(stack.trader, '_positions_synced_ib')
        assert stack.trader._execution_history_ready is False


@pytest.mark.asyncio
async def test_a_disconnect_that_raises_does_not_leave_the_tracker_unfed(tmp_path, monkeypatch):
    """The disconnect-before-connect is best effort: an event layout whose
    disconnect raises (eventkit 1.x did, for a listener it did not hold) must
    not cost the connect that follows it."""
    from eventkit import Event
    disconnect = Event.disconnect

    def raises_for_the_tracker(event, listener, *args, **kwargs):
        if isinstance(getattr(listener, '__self__', None), OrderLifecycleTracker):
            raise ValueError('listener is not connected')
        return disconnect(event, listener, *args, **kwargs)

    monkeypatch.setattr(Event, 'disconnect', raises_for_the_tracker)
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        _entry, stop, cover, _foreign = script_book(stack.gateway)
        await stack.connect()
        stack.gateway.execute(cover, 15, '19.02', exec_id='cover-1', at=SESSION.at, report_execution=False)
        stack.gateway.execute(stop, 60, '9.41', exec_id='stop-1', at=SESSION.at, report_status=False)
        await stack.settled()
        assert [quantity for _action, quantity, *_rest in ledger(stack, COVER)] == [15]
        assert [quantity for _action, quantity, *_rest in ledger(stack, STOP)] == [60]


# ---------------------------------------------------------------------------------------------
# The two connect calls themselves.
# ---------------------------------------------------------------------------------------------
def test_the_tracker_is_connected_to_both_feeds_once_each_after_a_disconnect():
    """Structural pin of the wiring itself: in setup_subscriptions the tracker
    is connected exactly once to ``orderStatusEvent`` (on_trade) and once to
    ``execDetailsEvent`` (on_execution) of the CURRENT ib, with a strong
    reference, each after a disconnect of the same handler on the same event
    (IBAIORx copies the handlers onto every fresh IB)."""
    tree = ast.parse(pathlib.Path(trading_runtime.__file__).read_text())
    setup, = [node for node in ast.walk(tree)
              if isinstance(node, ast.AsyncFunctionDef) and node.name == 'setup_subscriptions']
    names = {target.id: ast.unparse(node.value) for node in ast.walk(setup) if isinstance(node, ast.Assign)
             for target in node.targets if isinstance(target, ast.Name)}

    def calls(method):
        found = []
        for node in ast.walk(setup):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == method
                    and node.args and ast.unparse(node.args[0]).startswith('self.order_tracker.')):
                receiver = ast.unparse(node.func.value)
                found.append((ast.unparse(node.args[0]), names.get(receiver, receiver),
                              {keyword.arg: ast.unparse(keyword.value) for keyword in node.keywords}, node.lineno))
        return sorted(found)

    connects, disconnects = calls('connect'), calls('disconnect')
    assert [(handler, event, keywords) for handler, event, keywords, _line in connects] == [
        ('self.order_tracker.on_execution', 'self.client.ib.execDetailsEvent', {'keep_ref': 'True'}),
        ('self.order_tracker.on_trade', 'self.client.ib.orderStatusEvent', {'keep_ref': 'True'}),
    ]
    assert [(handler, event) for handler, event, _keywords, _line in disconnects] == [
        ('self.order_tracker.on_execution', 'self.client.ib.execDetailsEvent'),
        ('self.order_tracker.on_trade', 'self.client.ib.orderStatusEvent'),
    ]
    for (_handler, _event, _keywords, connected_at), (*_same, disconnected_at) in zip(connects, disconnects):
        assert disconnected_at < connected_at


# ---------------------------------------------------------------------------------------------
# The order book beside the tracker
# ---------------------------------------------------------------------------------------------
def announce(stack, order_id, perm_id):
    """TWS announces a new order (openOrder, then orderStatus). Returns how
    many entries the book made of it and how many updates were published."""
    order = broker_order(BBB, order_id=order_id, perm_id=perm_id, account=ACCOUNT, action='BUY', quantity=5,
                         owner='vwap', intent=f'i-{order_id}', lmtPrice=18)
    stack.gateway.orders.append(order)
    published = stack.trader.zmq_pubsub_server.messages
    before = len(published)
    stack.gateway.report(order)
    return len(stack.trader.book.trades[order_id]), len(published) - before


@pytest.mark.asyncio
async def test_on_the_first_connection_one_broker_message_is_one_book_update(tmp_path):
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        script_book(stack.gateway)
        await stack.connect()
        assert announce(stack, 50, 5050) == (2, 2), 'openOrder and orderStatus: one entry and one update each'


@pytest.mark.asyncio
async def test_after_a_reconnect_one_broker_message_is_still_one_book_update(tmp_path):
    """The tracker's two feeds are disconnected before they are connected; the
    book's five are not."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        script_book(stack.gateway)
        await stack.connect()
        control(announce(stack, 50, 5050) == (2, 2), 'one entry and one update per message before the reconnect')
        stack.gateway.drop()
        await stack.connect()
        assert announce(stack, 51, 5151) == (2, 2)


# ---------------------------------------------------------------------------------------------
# BUG-53
# ---------------------------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_a_snapshot_never_vouches_for_history_this_connection_has_not_replayed(tmp_path):
    """The stop fills while the socket is down. The reconnect has reached the
    point where the API is up and ib_async's startup sync is waiting for its
    last answer; setup_subscriptions has not run on this connection. A
    snapshot taken now may be incomplete, or it may replay - what it may not do
    is call itself complete while still showing the stop as working."""
    async with broker_stack(tmp_path, [ACCOUNT, MASTER]) as stack:
        gateway, trader = stack.gateway, stack.trader
        _entry, stop, _cover, _foreign = script_book(gateway)
        first = await stack.connect()
        await stack.settled()
        control(stack.rows()[(ACCOUNT, STOP)]['status'] == 'PreSubmitted', 'the stop is working before the outage')

        gateway.drop()
        gateway.execute(stop, 100, '9.4', exec_id='filled-in-the-outage', at=SESSION.at, heard=False)
        asked = gateway.count('executions')
        gateway.hold('executions', times=1)           # the last request of ib_async's startup sync
        reconnecting = asyncio.create_task(stack.connect())
        try:
            await gateway.received('executions', count=asked + 1)
            control(stack.ib is not first and stack.ib.isConnected(), 'a new connection whose API is up')

            snapshot = await trader.execution_snapshot()
            rows = [row for row in snapshot['orders'] if row['permId'] == STOP]
            control(len(rows) == 1, 'the snapshot shows the stop')
            control([p['conId'] for p in snapshot['positions']] == [BBB.conId],
                    'the snapshot read the NEW connection: the stop\'s shares are gone')
            stop_is_known_filled = (rows[0]['status'], rows[0]['filled']) == ('Filled', 100)
            assert not snapshot['complete'] or stop_is_known_filled
            assert not snapshot['executions_complete'] or stop_is_known_filled
        finally:
            gateway.release('executions')
            await reconnecting
