"""An order id is used once.

IB hands out order ids from the gateway's own counter, and a recreated
gateway restarts that counter: ids 1946 and 1950-1952 were issued twice on
2026-11-14, before and after a redeploy. The journals, the lifecycle tracker
and the fill ledger all key a physical order by (client id, order id), so a
repeated id attributes one order's fills to another.

``Trader._floor_order_ids`` raises ib_async's id sequence above every id the
durable journal has ever reserved for this client, once per connection, and
``reserve_broker_order`` allocates from it. Five examples pinned that; this
file states it for ALL sequences of orders, reconnects and restarts in which
the gateway's counter says anything at all, and then the one case the rule
deliberately does not cover (the journal cannot be read when the connection's
first order is placed: an exit does not wait for it).

The last section is about an id the durable journal never heard of: one the
Trader could reserve only in memory, because the reservation write failed.
What becomes of it is pinned three ways: a defect (the same trader process
hands it out again after a gateway restart, ``xfail(strict)``), a protection
that is ib_async's and not the floor's (after a trader restart, the broker's
report of an order still working), and a limit that is the design's (after a
trader restart, an order that has finished).

Nothing here fakes ib_async: a real ``IB`` is driven to its API-ready state
(tests/ib3_harness.py), ids come from ib_async's own allocator, orders go out
through ``IB.placeOrder`` and the ids are read back from the protobuf frames
it writes. Only the socket is replaced. Nothing fakes the Trader's journals
either: an id "reserved only in memory" is one the Trader's own fallback put
there (``reserve_broker_order``), after the durable write was made to fail.
"""
import asyncio
import os
import shutil
import tempfile
from unittest.mock import MagicMock

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import IB, Stock
from ib_async._pb import OpenOrder_pb2, OrderState_pb2, PlaceOrderRequest_pb2

from ib3_harness import PLACE_ORDER, make_ready, order_ids_sent, proto_frame, sent_messages
from trader.common.ib_compat import new_limit_order, new_stop_order
from trader.common.reactivex import EventSubject
from trader.data.server_order_journal import ServerOrderJournal
from trader.listeners.ibreactive import IBAIORx
from trader.trading.trading_runtime import Trader, _CURRENT_INTENT, _CURRENT_JOURNAL

ACCOUNT = 'DU_FAKE'
CLIENT_ID = 7
HELD = Stock('OWN', 'SMART', 'USD', conId=123)
OPEN_ORDER = 5              # IBKR's id of the message that reports an open order to a client


class _Desk:
    """One journal file; trader processes and gateway sessions come and go."""

    def __init__(self, directory):
        self.path = os.path.join(directory, 'orders.duckdb')
        self.frames = []            # one list of wire frames per gateway session
        self.sessions = []
        self.adapter = None
        self.server = None
        self.journal = None
        self.intents = 0

    def start_process(self):
        """A new trader_service on the same journal file. It knows nothing
        but what the journal tells it."""
        if self.journal is not None:
            self.journal.journal.close()
        self.journal = ServerOrderJournal(self.path)
        self.server = Trader.__new__(Trader)
        self.server.ib_account = ACCOUNT
        self.server.trading_runtime_ib_client_id = CLIENT_ID
        self.server.duckdb_path = self.path
        self.server._server_order_journal = self.journal
        self.adapter = IBAIORx.__new__(IBAIORx)
        self.server.client = self.adapter

    def connect(self, next_valid_id, still_working=()):
        """A (re)connect: a fresh IB session whose gateway announces
        ``next_valid_id``, whatever ids this client used before, and then
        reports the orders of this client that are ``still_working`` at the
        broker, as a connect does."""
        native = IB()
        self.frames.append(make_ready(native, client_id=CLIENT_ID, next_valid_id=next_valid_id, account=ACCOUNT))
        for order_id in still_working:
            native.client._onSocketHasData(proto_frame(OPEN_ORDER, self._as_the_broker_holds_it(order_id)))
        self.sessions.append(native)
        self.adapter.ib = native
        self.adapter.trades_subject = EventSubject(native.orderStatusEvent)

    def _as_the_broker_holds_it(self, order_id):
        """The open-order report for an order sent in an earlier session: the
        contract and order exactly as they went over the wire then, under the
        client id the broker received them from."""
        request, = [request for frames in self.frames for payload in sent_messages(frames, PLACE_ORDER)
                    if (request := PlaceOrderRequest_pb2.PlaceOrderRequest.FromString(payload)).orderId == order_id]
        request.order.clientId = CLIENT_ID
        return OpenOrder_pb2.OpenOrder(orderId=order_id, contract=request.contract, order=request.order,
                                       orderState=OrderState_pb2.OrderState(status='PreSubmitted'))

    async def place(self, is_exit=True, storage_fails=None):
        """Claim, reserve and send one order through the Trader's own
        reservation, the real allocator and the real ``IB.placeOrder``; return
        the id written to the wire. With ``storage_fails`` the durable
        reservation write raises that error for this one order (the claim has
        been written), and what the Trader does about it is the Trader's."""
        self.intents += 1
        intent = f'intent-{self.intents}'
        assert self.journal.claim(intent, 'payload', ACCOUNT)
        intent_token, journal_token = _CURRENT_INTENT.set(intent), _CURRENT_JOURNAL.set(self.journal)
        if storage_fails is not None:
            self.journal.reserve_order = MagicMock(side_effect=storage_fails)
        try:
            order = (new_stop_order('SELL', 1, 8, account=ACCOUNT, orderRef='owner', tif='GTC') if is_exit
                     else new_limit_order('BUY', 1, 9.5, account=ACCOUNT, orderRef='owner', tif='DAY'))
            await self.server.reserve_broker_order(order, is_exit=is_exit, contract=HELD)
            before = len(order_ids_sent(self.frames[-1]))
            await asyncio.wait_for(await self.adapter.subscribe_place_order(HELD, order), timeout=1.0)
            wire_ids = order_ids_sent(self.frames[-1])
            assert len(wire_ids) == before + 1 and wire_ids[-1] == order.orderId
            return order.orderId
        finally:
            if storage_fails is not None:
                del self.journal.reserve_order
            _CURRENT_JOURNAL.reset(journal_token)
            _CURRENT_INTENT.reset(intent_token)

    def wire_ids(self):
        return [order_id for frames in self.frames for order_id in order_ids_sent(frames)]

    def reserved_ids(self):
        return sorted(row['order_id'] for row in self.journal.list_reservations(None, include_settled=True)
                      if row['client_id'] == CLIENT_ID)

    def close(self):
        for native in self.sessions:
            native.disconnect()
        if self.journal is not None:
            self.journal.journal.close()


@pytest.fixture
def desk(tmp_path):
    desk = _Desk(str(tmp_path))
    yield desk
    desk.close()


# ---------------------------------------------------------------------------
# For all histories
# ---------------------------------------------------------------------------

# The gateway's announcement is drawn from a range that overlaps the ids
# already used (a history here uses at most 40), including zero, which
# ib_async reads as "no id".
_GATEWAY_COUNTER = st.integers(min_value=0, max_value=45)
_STEPS = st.lists(st.one_of(
    st.tuples(st.just('orders'), st.lists(st.booleans(), min_size=1, max_size=4)),      # exits and opens
    st.tuples(st.just('gateway restarts'), _GATEWAY_COUNTER),
    st.tuples(st.just('trader restarts'), _GATEWAY_COUNTER),
), min_size=1, max_size=10)


async def _history(directory, first_counter, steps):
    desk = _Desk(directory)
    try:
        desk.start_process()
        desk.connect(first_counter)
        for step, argument in steps:
            if step == 'orders':
                for is_exit in argument:
                    await desk.place(is_exit)
            elif step == 'gateway restarts':
                desk.connect(argument)
            else:
                desk.start_process()
                desk.connect(argument)
        return desk.wire_ids(), desk.reserved_ids(), desk.journal.max_order_id(CLIENT_ID)
    finally:
        desk.close()


@settings(max_examples=120, deadline=None, derandomize=True, database=None,
          suppress_health_check=list(HealthCheck))
@given(first_counter=_GATEWAY_COUNTER, steps=_STEPS)
def test_no_order_id_reaches_the_broker_twice_whatever_the_gateway_counter_says(first_counter, steps):
    directory = tempfile.mkdtemp(prefix='mmr_order_ids_')
    try:
        wire_ids, reserved_ids, highest = asyncio.run(_history(directory, first_counter, steps))
    finally:
        shutil.rmtree(directory, ignore_errors=True)

    assert len(set(wire_ids)) == len(wire_ids), f'an order id went to the broker twice: {wire_ids}'
    assert all(type(order_id) is int and order_id > 0 for order_id in wire_ids), wire_ids
    # Every id on the wire was reserved first, under exactly one intent, and
    # the journal's own answer to "highest id ever used" covers them all.
    assert reserved_ids == sorted(wire_ids)
    assert highest == max(wire_ids, default=0)


# ---------------------------------------------------------------------------
# The cases behind the property, by name
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_recreated_gateway_that_starts_again_at_one_gets_ids_above_every_id_used(desk):
    desk.start_process()
    desk.connect(1946)
    assert [await desk.place() for _ in range(3)] == [1946, 1947, 1948]

    desk.connect(1)                                         # the gateway was recreated

    assert [await desk.place(), await desk.place()] == [1949, 1950]


@pytest.mark.asyncio
async def test_a_gateway_counter_already_above_every_id_used_is_left_alone(desk):
    desk.start_process()
    desk.connect(10)
    assert await desk.place() == 10

    desk.connect(5000)

    assert await desk.place() == 5000


@pytest.mark.asyncio
async def test_a_restarted_trader_takes_its_floor_from_the_journal_not_from_memory(desk):
    desk.start_process()
    desk.connect(30)
    assert [await desk.place(), await desk.place()] == [30, 31]

    desk.start_process()
    desk.connect(31)                                        # the gateway replays its last announcement

    assert await desk.place() == 32


@pytest.mark.asyncio
async def test_the_floor_counts_ids_whose_orders_have_long_finished(desk):
    desk.start_process()
    desk.connect(7)
    first = await desk.place()
    desk.journal.settle_reservations([('intent-1', CLIENT_ID, first)])
    assert desk.journal.reservations(ACCOUNT) == []

    desk.connect(1)

    assert await desk.place() == first + 1


@pytest.mark.asyncio
async def test_zero_is_never_used_as_an_order_id(desk):
    """ib_async reads order id 0 as "allocate one for me": a reservation of 0
    would name no order at all."""
    desk.start_process()
    desk.connect(0)

    assert await desk.place() == 1
    assert desk.reserved_ids() == [1]


# ---------------------------------------------------------------------------
# The journal cannot be read at connect
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_an_exit_does_not_wait_for_a_journal_that_cannot_be_read_and_the_floor_is_taken_next_time(desk):
    """The documented exception. While the journal cannot be read the
    gateway's own counter stands, because an exit must not wait on this; the
    connection is NOT considered floored, so the very next order is."""
    desk.start_process()
    desk.connect(50)
    assert [await desk.place() for _ in range(3)] == [50, 51, 52]
    desk.connect(10)                                        # recreated gateway, counter back at 10
    readable = desk.server.server_order_journal

    def unreadable():
        raise OSError('database is locked')

    desk.server.server_order_journal = unreadable
    in_the_dark = await desk.place()
    desk.server.server_order_journal = readable

    assert in_the_dark == 10, 'the order went out on the gateway counter as it stood'
    assert await desk.place() == 53, 'the floor must be taken as soon as the journal can be read'
    assert await desk.place() == 54
    assert len(set(desk.wire_ids())) == len(desk.wire_ids())


# ---------------------------------------------------------------------------
# An id the durable journal never heard of
# ---------------------------------------------------------------------------

async def _an_exit_reserved_only_in_memory(desk):
    """Three orders reserved durably; then an exit whose durable reservation
    cannot be written. The Trader does what it does in production: it keeps
    the reservation in its own in-memory journal and lets the exit out. It
    went to the broker under id 53, and the durable journal's highest is 52."""
    desk.start_process()
    desk.connect(50)
    assert [await desk.place() for _ in range(3)] == [50, 51, 52]
    in_memory_only = await desk.place(storage_fails=OSError('database or disk is full'))
    held_in_memory = desk.server._emergency_order_journal.list_reservations(ACCOUNT)
    assert [(row['client_id'], row['order_id']) for row in held_in_memory] == [(CLIENT_ID, in_memory_only)]
    assert in_memory_only == 53 and desk.journal.max_order_id(CLIENT_ID) == 52
    return in_memory_only


@pytest.mark.xfail(strict=True, reason=(
    'WP-14 finding (no register id yet): an order id the Trader reserved only in its in-memory journal (an '
    'exit sent while the durable reservation could not be written) is not in the durable floor, so when '
    'the gateway restarts its counter the same trader process hands the id out a second time'))
@pytest.mark.asyncio
async def test_an_id_used_by_an_exit_recorded_only_in_memory_is_not_handed_out_again(desk):
    """The trader process lives on and still holds the reservation; the floor
    is read from the durable journal alone."""
    in_memory_only = await _an_exit_reserved_only_in_memory(desk)

    desk.connect(10)                                        # the gateway was recreated

    assert await desk.place() != in_memory_only
    assert len(set(desk.wire_ids())) == len(desk.wire_ids()), f'an order id went out twice: {desk.wire_ids()}'


# When the trader restarts as well, nothing of its own remembers the id: the
# in-memory journal went with the process and the durable one was never told.
# What the new process can still learn is what the broker tells it.

@pytest.mark.asyncio
async def test_after_a_trader_restart_an_order_still_working_at_the_broker_keeps_its_id_out_of_use(desk):
    """The broker reports its working orders when a session connects, and
    ib_async - the real one, here - raises its id sequence above every order
    it is shown. So the id of an exit that is still working is safe even
    though no journal holds it."""
    in_memory_only = await _an_exit_reserved_only_in_memory(desk)

    desk.start_process()
    desk.connect(10, still_working=[in_memory_only])        # recreated gateway; the stop is still working

    assert desk.journal.max_order_id(CLIENT_ID) == 52, 'the durable journal never heard of it'
    assert [(trade.order.clientId, trade.order.orderId) for trade in desk.sessions[-1].trades()] == [
        (CLIENT_ID, in_memory_only)]
    assert await desk.place() == in_memory_only + 1
    assert len(set(desk.wire_ids())) == len(desk.wire_ids())


@pytest.mark.asyncio
async def test_after_a_trader_restart_an_id_used_only_in_memory_by_an_order_that_has_finished_is_known_to_nobody(desk):
    """The limit, pinned as it stands; whether to close it is the owner's
    decision (WP-14 report). The exit under id 53 has finished, so the broker
    reports no open order for it; the durable journal's highest id is 52; the
    process that knew is gone. The recreated gateway's counter stands, and the
    id is handed out again. Closing this needs either a source the floor does
    not read today (what the broker reports of FINISHED orders: an execution
    report names the order id of an order that filled) or a record that
    outlives the process while the journal cannot be written."""
    in_memory_only = await _an_exit_reserved_only_in_memory(desk)

    desk.start_process()
    desk.connect(10)                                        # recreated gateway; nothing of ours is working

    assert desk.journal.max_order_id(CLIENT_ID) == 52 and desk.sessions[-1].trades() == []
    assert await desk.place() == in_memory_only, (
        'a restarted trader now avoids an id that neither its journal nor the broker reported: '
        'the limit recorded here has moved, restate it')
