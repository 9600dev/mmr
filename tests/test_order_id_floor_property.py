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

Nothing here fakes ib_async: a real ``IB`` is driven to its API-ready state
(tests/ib3_harness.py), ids come from ib_async's own allocator, orders go out
through ``IB.placeOrder`` and the ids are read back from the protobuf frames
it writes. Only the socket is replaced.
"""
import asyncio
import os
import shutil
import tempfile

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import IB, Stock

from ib3_harness import make_ready, order_ids_sent
from trader.common.ib_compat import new_limit_order, new_stop_order
from trader.common.reactivex import EventSubject
from trader.data.server_order_journal import EmergencyOrderJournal, ServerOrderJournal
from trader.listeners.ibreactive import IBAIORx
from trader.trading.trading_runtime import Trader, _CURRENT_INTENT, _CURRENT_JOURNAL

ACCOUNT = 'DU_FAKE'
CLIENT_ID = 7
HELD = Stock('OWN', 'SMART', 'USD', conId=123)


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

    def connect(self, next_valid_id):
        """A (re)connect: a fresh IB session whose gateway announces
        ``next_valid_id``, whatever ids this client used before."""
        native = IB()
        self.frames.append(make_ready(native, client_id=CLIENT_ID, next_valid_id=next_valid_id, account=ACCOUNT))
        self.sessions.append(native)
        self.adapter.ib = native
        self.adapter.trades_subject = EventSubject(native.orderStatusEvent)

    async def place(self, is_exit=True, journal=None):
        """Claim, reserve and send one order through the real allocator and
        the real ``IB.placeOrder``; return the id written to the wire. The
        record is made in ``journal`` (the durable one unless told otherwise)."""
        journal = journal or self.journal
        self.intents += 1
        intent = f'intent-{self.intents}'
        assert journal.claim(intent, 'payload', ACCOUNT)
        intent_token, journal_token = _CURRENT_INTENT.set(intent), _CURRENT_JOURNAL.set(journal)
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

@pytest.mark.xfail(strict=True, reason=(
    'WP-14 finding (no register id yet): an order id reserved only in the in-memory journal (an exit sent '
    'while the durable journal could not be written) is not in the durable floor, so a gateway that '
    'restarts its counter hands the same id out a second time'))
@pytest.mark.asyncio
@pytest.mark.parametrize('trader_restarts', [False, True], ids=['gateway-restarts', 'gateway-and-trader-restart'])
async def test_an_id_used_by_an_exit_recorded_only_in_memory_is_not_handed_out_again(desk, trader_restarts):
    """The exit below went to the broker under id 53 while storage was down;
    only the process's memory knows. The floor is read from the durable
    journal alone, whose highest id is 52."""
    desk.start_process()
    desk.connect(50)
    assert [await desk.place() for _ in range(3)] == [50, 51, 52]
    in_memory_only = await desk.place(journal=EmergencyOrderJournal())
    assert in_memory_only == 53 and desk.journal.max_order_id(CLIENT_ID) == 52

    if trader_restarts:
        desk.start_process()
    desk.connect(10)                                        # the gateway was recreated

    assert await desk.place() != in_memory_only
    assert len(set(desk.wire_ids())) == len(desk.wire_ids()), f'an order id went out twice: {desk.wire_ids()}'
