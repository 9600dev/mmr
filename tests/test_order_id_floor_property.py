"""An order id is used once.

IB hands out order ids from the gateway's own counter, and a recreated
gateway restarts that counter: ids 1946 and 1950-1952 were issued twice on
2026-11-14, before and after a redeploy. The journals, the lifecycle tracker
and the fill ledger all key a physical order by (client id, order id), so a
repeated id attributes one order's fills to another.

``Trader._floor_order_ids`` raises ib_async's id sequence above every id the
durable journal has ever reserved for this client, once per connection, and
``reserve_broker_order`` allocates from it. Five examples pinned that; this
file states it three ways:

  * for generated histories of sessions, orders, gateway restarts and trader
    restarts in which the gateway's counter says anything at all. The
    property counts the situations its histories went through and fails when
    one was barely reached, so "passed" cannot mean "never needed the floor";
  * by construction, not a sample: each number of ids used from 1 to 10
    against EVERY counter the next gateway can announce at or below it, and
    EVERY highest id from 1 to 59 in histories where it grows by one a
    session. A new account's first ids are 1, 2 and 3, and the first cut of
    the property never went there;
  * by name, the cases behind both.

Then the one case the rule deliberately does not cover (the journal cannot be
read when the connection's first order is placed: an exit does not wait for
it).

The last section is about an id the durable journal never heard of: one the
Trader could reserve only in memory, because the reservation write failed or
because the claim itself had to be made in memory. What becomes of it is
pinned three ways: the floor counts it for as long as the trader process
lives (owner decision 73, 2026-12-13: "id floor includes in-memory
reservations" - it was handed out again after a gateway restart, BUG-150), a
protection that is ib_async's and not the floor's (after a trader restart, the
broker's report of an order still working), and a limit that is the design's
(after a trader restart, an order that has finished).

Nothing here fakes ib_async: a real ``IB`` is driven to its API-ready state
(tests/ib3_harness.py), ids come from ib_async's own allocator, orders go out
through ``IB.placeOrder`` and the ids are read back from the protobuf frames
it writes. Only the socket is replaced. Nothing fakes the Trader's journals
either: an id "reserved only in memory" is one the Trader's own fallback put
there (``reserve_broker_order``, or ``_run_order_intent`` for a claim), after
the durable write was made to fail.
"""
import asyncio
import collections
import os
import shutil
import tempfile
from unittest.mock import MagicMock

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import IB, Position, Stock
from ib_async._pb import OpenOrder_pb2, OrderState_pb2, PlaceOrderRequest_pb2

from ib3_harness import PLACE_ORDER, make_ready, order_ids_sent, proto_frame, sent_messages
from trader.common.ib_compat import new_limit_order, new_stop_order
from trader.common.reactivex import EventSubject, SuccessFail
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
        self.intent_of = {}         # order id -> the intent it was reserved under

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
            # A deadline for a send that never comes back, not a measure of speed: the send is in-process and
            # takes microseconds, but one second was not enough on a machine at a load of fifty (2026-12-13:
            # the property failed once in a full run as 'flaky' - TimeoutError here, passing on the replay).
            await asyncio.wait_for(await self.adapter.subscribe_place_order(HELD, order), timeout=30.0)
            wire_ids = order_ids_sent(self.frames[-1])
            assert len(wire_ids) == before + 1 and wire_ids[-1] == order.orderId
            self.intent_of[order.orderId] = intent
            return order.orderId
        finally:
            if storage_fails is not None:
                del self.journal.reserve_order
            _CURRENT_JOURNAL.reset(journal_token)
            _CURRENT_INTENT.reset(intent_token)

    async def place_exit_whose_claim_cannot_be_written(self, error):
        """One exit through the Trader's own ``_run_order_intent`` while the
        durable CLAIM raises ``error``: the Trader claims the reduction in its
        in-memory journal, and the reservation is made there. Returns the id
        written to the wire."""
        self.intents += 1
        intent = f'intent-{self.intents}'
        self.server.get_positions = lambda: [Position(ACCOUNT, HELD, 100, 10.0)]    # the stop reduces a long

        async def protect(contract, action, quantity):
            order = new_stop_order(action, quantity, 8, account=ACCOUNT, orderRef='owner', tif='GTC')
            await self.server.reserve_broker_order(order, is_exit=True, contract=contract)
            await asyncio.wait_for(await self.adapter.subscribe_place_order(contract, order), timeout=30.0)
            return SuccessFail.success(obj=order.orderId)

        before = len(order_ids_sent(self.frames[-1]))
        self.journal.claim = MagicMock(side_effect=error)
        try:
            result = await self.server._run_order_intent('protective', intent, protect, (HELD, 'SELL', 1), {})
        finally:
            del self.journal.claim
        assert result.is_success(), result.error
        wire_ids = order_ids_sent(self.frames[-1])
        assert len(wire_ids) == before + 1 and wire_ids[-1] == result.obj
        self.intent_of[result.obj] = intent
        return result.obj

    def finish(self, order_id):
        """The broker proved the order finished: its reservation is retired,
        the way the Trader retires one (``settle_reservations``)."""
        self.journal.settle_reservations([(self.intent_of[order_id], CLIENT_ID, order_id)])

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
#
# A history is a list of sessions. A session begins with the gateway
# announcing its counter and then places some orders, possibly none. Between
# two sessions either the gateway restarted (the trader process lives on) or
# the trader did (a new process: it knows what the journal file tells it).
# An order is an exit or an open, and it stays working or finishes at once
# (its reservation is retired): the floor is over the ids EVER used. Every
# history has a restart and at least two orders: with fewer there is nothing
# to repeat, and a history without a restart is the first session of one
# that has.
#
# The announcement is the whole subject, so it is drawn on purpose, in two
# kinds of history:
#   recreated gateways  every session begins at 0 or 1 - what a gateway says
#                       after it was recreated, zero being what ib_async reads
#                       as "no id" - and places at most two orders, so the ids
#                       stay at the bottom of the range;
#   any gateway         ('exactly', n): the counter says n, whatever was used
#                       before; ('beside', k), k from -2 to 1: it says (the
#                       highest id used so far) + k - the last id again, the
#                       two before it, the one after.
# The first cut of this property drew every counter from 0..45. In its 120
# histories no restart needed the floor while the highest id used was below 10
# and none placed a second order on a session that began at zero: a floor
# skipped for a client's first six ids failed nothing, and neither did a zero
# id turned into 1 by hand.

# An order is a pair: (is it an exit, does it finish at once).
AN_EXIT, AN_OPEN, AN_OPEN_THAT_FILLS = (True, False), (False, False), (False, True)
_ORDER = st.tuples(st.booleans(), st.booleans())


def _histories(announcement, most_orders, most_restarts):
    orders = st.integers(0, most_orders).flatmap(lambda count: st.tuples(*[_ORDER] * count)).map(list)
    later = st.tuples(st.sampled_from(['the gateway restarts', 'the trader restarts']), announcement, orders)
    return st.tuples(announcement, orders, st.lists(later, min_size=1, max_size=most_restarts)).map(
        lambda drawn: [('the trader starts', drawn[0], drawn[1]), *drawn[2]]).filter(
        lambda sessions: sum(len(orders) for _, _, orders in sessions) >= 2)


_SAYS_ZERO_OR_ONE = st.tuples(st.just('exactly'), st.sampled_from([0, 1]))
_SAYS_ANYTHING = st.one_of(st.tuples(st.just('exactly'), st.integers(0, 9)),
                           st.tuples(st.just('exactly'), st.integers(0, 45)),
                           st.tuples(st.just('beside'), st.integers(-2, 1)))
_RECREATED_GATEWAYS = _histories(_SAYS_ZERO_OR_ONE, most_orders=2, most_restarts=3)
_ANY_GATEWAY = _histories(_SAYS_ANYTHING, most_orders=4, most_restarts=4)


async def _history(directory, sessions):
    """Run one history on its own journal file. Returns the ids on the wire,
    the ids the journal holds for this client, the journal's own "highest id
    ever used", and per session: the trader process it belonged to, what its
    gateway announced, the ids of the orders placed on it, and which of those
    finished."""
    desk = _Desk(directory)
    record, process = [], 0
    try:
        desk.start_process()
        for how, (reference, number), orders in sessions:
            if how == 'the trader restarts':
                desk.start_process()
                process += 1
            announced = number if reference == 'exactly' else max(0, max(desk.wire_ids(), default=0) + number)
            desk.connect(announced)
            ids, finished = [], []
            for is_exit, finishes in orders:
                ids.append(await desk.place(is_exit))
                if finishes:
                    desk.finish(ids[-1])
                    finished.append(ids[-1])
            record.append((process, announced, ids, finished))
        return desk.wire_ids(), desk.reserved_ids(), desk.journal.max_order_id(CLIENT_ID), record
    finally:
        desk.close()


_EVERY_SITUATION = (
    # the gateway's own counter, left alone, would have repeated an id ...
    'an id would have been repeated while the only id used was 1',
    'an id would have been repeated while the highest id used was 2 or 3',
    'an id would have been repeated while the highest id used was 4 to 9',
    'an id would have been repeated while the highest id used was 10 or more',
    # ... one sent by a process that is gone (only the journal file knows it), or by this one
    'the id that would have been repeated was sent by an earlier trader process',
    'the id that would have been repeated was sent by this trader process',
    # ... the id of an order that had finished, or of one still working
    'the id that would have been repeated was that of an order that had finished',
    'the id that would have been repeated was that of an order still working',
    # ... the last id itself: the gateway announces the id it gave out last
    'the gateway announced exactly the highest id used',
    # nothing to repeat
    'the gateway announced a counter above every id used',
    'a session began at zero with nothing used and placed two or more orders',
    'a session placed no order',
)
_SEEN: collections.Counter = collections.Counter()          # situation -> distinct histories that went through it
_RUN: set = set()                                           # the distinct histories generated


def _met(record):
    """The situations one history went through, read from what each gateway
    announced and what went to the wire. "Would have repeated" is arithmetic
    on those two and nothing of the Trader's: left alone, a gateway's counter
    gives a session's orders the next integers from its announcement (from 1
    when it announced 0), and some of those had been used."""
    met, used, over = set(), {}, set()      # used: order id -> the trader process that sent it; over: finished ids
    for process, announced, ids, finished in record:
        highest = max(used, default=0)
        if not ids:
            met.add('a session placed no order')
            continue
        first = max(announced, 1)
        repeated = [order_id for order_id in range(first, first + len(ids)) if order_id in used]
        if repeated:
            met.add('an id would have been repeated while ' + (
                'the only id used was 1' if highest == 1 else
                'the highest id used was 2 or 3' if highest <= 3 else
                'the highest id used was 4 to 9' if highest <= 9 else
                'the highest id used was 10 or more'))
            if any(used[order_id] != process for order_id in repeated):
                met.add('the id that would have been repeated was sent by an earlier trader process')
            if any(used[order_id] == process for order_id in repeated):
                met.add('the id that would have been repeated was sent by this trader process')
            if any(order_id in over for order_id in repeated):
                met.add('the id that would have been repeated was that of an order that had finished')
            if any(order_id not in over for order_id in repeated):
                met.add('the id that would have been repeated was that of an order still working')
        if used and announced == highest:
            met.add('the gateway announced exactly the highest id used')
        if used and announced > highest:
            met.add('the gateway announced a counter above every id used')
        if not used and announced == 0 and len(ids) >= 2:
            met.add('a session began at zero with nothing used and placed two or more orders')
        used.update((order_id, process) for order_id in ids)
        over.update(finished)
    return met


def test_the_situations_are_read_from_what_was_announced_and_what_went_to_the_wire():
    """The reach asserted below is only as good as the reading of it. Six
    histories read by hand; a session is (trader process, what its gateway
    announced, the ids placed on it, the ids of those that finished)."""
    read = [
        # One order, id 1, which finishes. The trader restarts, its gateway says 1 again, one order.
        ([(0, 1, [1], [1]), (1, 1, [2], [])], {
            'an id would have been repeated while the only id used was 1',
            'the id that would have been repeated was sent by an earlier trader process',
            'the id that would have been repeated was that of an order that had finished',
            'the gateway announced exactly the highest id used'}),
        # Ids 1 and 2, working. The gateway restarts and says 1.
        ([(0, 1, [1, 2], []), (0, 1, [3], [])], {
            'an id would have been repeated while the highest id used was 2 or 3',
            'the id that would have been repeated was sent by this trader process',
            'the id that would have been repeated was that of an order still working'}),
        # A gateway that says 0 and places ONE order (zero is passed over: id 1), then one that says 0 again:
        # left alone it would give 1 a second time.
        ([(0, 0, [1], []), (0, 0, [2], [])], {
            'an id would have been repeated while the only id used was 1',
            'the id that would have been repeated was sent by this trader process',
            'the id that would have been repeated was that of an order still working'}),
        # Ids 5 and 6. The next gateway says 4: its first order repeats nothing, the second and third
        # would be 5 and 6 again. The one after says 3, for one order: 3 was never used.
        ([(0, 5, [5, 6], []), (0, 4, [7, 8, 9], []), (0, 3, [10], [])], {
            'an id would have been repeated while the highest id used was 4 to 9',
            'the id that would have been repeated was sent by this trader process',
            'the id that would have been repeated was that of an order still working'}),
        # Twelve ids, of which the third finished. A new process places nothing; the next one's gateway says 0.
        ([(0, 1, list(range(1, 13)), [3]), (1, 40, [], []), (2, 0, [13], [])], {
            'a session placed no order',
            'an id would have been repeated while the highest id used was 10 or more',
            'the id that would have been repeated was sent by an earlier trader process',
            'the id that would have been repeated was that of an order still working'}),
        # A gateway that says 0 with nothing used, two orders; a session with none; a gateway that says 9.
        ([(0, 0, [1, 2], []), (0, 7, [], []), (0, 9, [9], [])], {
            'a session began at zero with nothing used and placed two or more orders',
            'a session placed no order',
            'the gateway announced a counter above every id used'}),
    ]
    for record, situations in read:
        assert _met(record) == situations, record
    assert set().union(*(situations for _, situations in read)) == set(_EVERY_SITUATION)
    # Where one band of the range ends and the next begins.
    bands = [situation for situation in _EVERY_SITUATION if situation.startswith('an id would have been repeated')]
    for highest, band in ((1, 0), (2, 1), (3, 1), (4, 2), (9, 2), (10, 3), (48, 3)):
        met = _met([(0, 1, list(range(1, highest + 1)), []), (0, 1, [highest + 1], [])])
        assert [situation for situation in bands if situation in met] == [bands[band]], highest


def _no_order_id_reaches_the_broker_twice(sessions):
    directory = tempfile.mkdtemp(prefix='mmr_order_ids_')
    try:
        wire_ids, reserved_ids, highest, record = asyncio.run(_history(directory, sessions))
    finally:
        shutil.rmtree(directory, ignore_errors=True)

    assert len(set(wire_ids)) == len(wire_ids), f'an order id went to the broker twice: {wire_ids}'
    assert all(type(order_id) is int and order_id > 0 for order_id in wire_ids), wire_ids
    # Every id on the wire was reserved first, under exactly one intent, and
    # the journal's own answer to "highest id ever used" covers them all.
    assert reserved_ids == sorted(wire_ids)
    assert highest == max(wire_ids, default=0)
    if repr(sessions) not in _RUN:
        _RUN.add(repr(sessions))
        _SEEN.update(_met(record))


_GENERATED = dict(deadline=None, derandomize=True, database=None, suppress_health_check=list(HealthCheck))


@settings(max_examples=80, **_GENERATED)
@given(sessions=_RECREATED_GATEWAYS)
def _histories_of_recreated_gateways(sessions):
    _no_order_id_reaches_the_broker_twice(sessions)


@settings(max_examples=100, **_GENERATED)
@given(sessions=_ANY_GATEWAY)
def _histories_of_any_gateway(sessions):
    _no_order_id_reaches_the_broker_twice(sessions)


def test_no_order_id_reaches_the_broker_twice_whatever_the_gateway_counter_says():
    _SEEN.clear()
    _RUN.clear()
    _histories_of_recreated_gateways()
    _histories_of_any_gateway()
    # The histories come from a fixed seed, so this is a fact about the test,
    # not a hope. Each count is of DISTINCT histories that went through the
    # situation.
    thin = {situation: _SEEN[situation] for situation in _EVERY_SITUATION if _SEEN[situation] < 5}
    assert not thin, f'situations the {len(_RUN)} generated histories barely reached: {thin}'


# ---------------------------------------------------------------------------
# Every value, by construction
# ---------------------------------------------------------------------------
#
# The generated histories reach what their seed reaches: every band of the
# range above, not every id in it. These two do not depend on a seed. They are
# every case of their kind, and each checks that it was the case it says.

_RESTARTS = pytest.mark.parametrize('restart', ['the gateway restarts', 'the trader restarts'],
                                    ids=['gateway-restarts', 'trader-restarts'])
_LOW_END = 10
_FURTHEST = 60


@pytest.mark.asyncio
@_RESTARTS
async def test_at_the_low_end_no_id_is_handed_out_again_whatever_the_next_gateway_announces(restart):
    """A client's first ids are 1, 2, 3, ... For EVERY number of ids used from
    1 to 10, and EVERY counter from 0 up to that number that the next
    session's gateway can announce - each is at or below an id in use, so each
    would repeat one with the very next order - the order that follows gets
    an id no order has had. 65 histories for each kind of restart."""
    histories = 0
    for used in range(1, _LOW_END + 1):
        for announced in range(used + 1):
            directory = tempfile.mkdtemp(prefix='mmr_order_ids_')
            try:
                wire_ids, reserved_ids, highest, record = await _history(directory, [
                    ('the trader starts', ('exactly', 1), [AN_EXIT] * used),
                    (restart, ('exactly', announced), [AN_OPEN])])
            finally:
                shutil.rmtree(directory, ignore_errors=True)
            where = f'{used} id(s) used, then {restart} and the gateway announces {announced}'
            assert record[0][2] == list(range(1, used + 1)), f'{where}: not the history described: {wire_ids}'
            assert len(wire_ids) == used + 1 and len(set(wire_ids)) == len(wire_ids), (
                f'{where}: an order id went to the broker twice: {wire_ids}')
            assert all(type(order_id) is int and order_id > 0 for order_id in wire_ids), f'{where}: {wire_ids}'
            assert reserved_ids == sorted(wire_ids) and highest == max(wire_ids), where
            histories += 1
    assert histories == sum(used + 1 for used in range(1, _LOW_END + 1)) == 65


@pytest.mark.asyncio
@_RESTARTS
@pytest.mark.parametrize('announcement', [('exactly', 1), ('beside', 0)], ids=['says-1', 'says-the-last-id-again'])
async def test_at_every_highest_id_from_1_to_59_the_next_session_gets_an_id_of_its_own(
        restart, announcement, tmp_path):
    """Further up than the first ten ids, where the generated histories are a
    sample. One order to a session for sixty sessions: when a session begins
    the highest id used is 1, then 2, ... then 59, and its gateway announces
    an id in use (the same thing every time: 1, as a recreated gateway does,
    or the last id again). So every session needs the floor, each at a
    highest id no other session of the history had, and half of the ids
    passed over belong to orders that have finished."""
    wire_ids, reserved_ids, highest, record = await _history(str(tmp_path), [
        ('the trader starts', ('exactly', 1), [AN_EXIT]),
        *[(restart, announcement, [AN_OPEN_THAT_FILLS if session % 2 else AN_EXIT])
          for session in range(1, _FURTHEST)]])

    assert len(set(wire_ids)) == len(wire_ids) == _FURTHEST, f'an order id went to the broker twice: {wire_ids}'
    assert all(type(order_id) is int and order_id > 0 for order_id in wire_ids), wire_ids
    assert reserved_ids == sorted(wire_ids) and highest == max(wire_ids)
    assert [max(wire_ids[:session]) for session in range(1, _FURTHEST)] == list(range(1, _FURTHEST)), (
        f'not the history described: {wire_ids}')
    assert all(1 <= announced <= session for session, (_, announced, _, _) in enumerate(record) if session), (
        'a gateway announced an id that was not in use')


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


# The same at the bottom of the range, where a new account is. Until these
# were written, 7 was the lowest "highest id reserved" at which any test in
# the suite needed the floor, and a floor that was skipped while it was 6 or
# less passed all of them: ids 1, 2, 3, a recreated gateway, and 1 and 2 on
# the wire again.

@pytest.mark.asyncio
@pytest.mark.parametrize('announced', [0, 1], ids=['announces-0', 'announces-1'])
async def test_a_recreated_gateway_does_not_hand_out_a_new_accounts_first_three_ids_again(desk, announced):
    desk.start_process()
    desk.connect(1)
    assert [await desk.place() for _ in range(3)] == [1, 2, 3]

    desk.connect(announced)                                 # the gateway was recreated

    assert [await desk.place(), await desk.place(is_exit=False)] == [4, 5]


@pytest.mark.asyncio
@pytest.mark.parametrize('announced', [0, 1], ids=['announces-0', 'announces-1'])
@pytest.mark.parametrize('trader_restarts', [False, True], ids=['gateway-restarts', 'trader-restarts'])
async def test_the_only_id_a_client_has_ever_used_is_not_handed_out_again(desk, announced, trader_restarts):
    """The smallest history that needs the floor: one order, id 1."""
    desk.start_process()
    desk.connect(1)
    assert await desk.place() == 1

    if trader_restarts:
        desk.start_process()
    desk.connect(announced)

    assert await desk.place() == 2
    assert desk.wire_ids() == [1, 2]


@pytest.mark.asyncio
async def test_every_order_after_a_gateway_that_announces_zero_gets_an_id_of_its_own(desk):
    """Zero is passed over by asking the allocator again, so the allocator
    still knows what it has given out. Turning the zero into 1 by hand gives
    the second order the first one's id: 1, 1, 2 on the wire."""
    desk.start_process()
    desk.connect(0)

    assert [await desk.place(), await desk.place(), await desk.place(is_exit=False)] == [1, 2, 3]
    assert desk.reserved_ids() == [1, 2, 3]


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


@pytest.mark.asyncio
async def test_an_id_used_by_an_exit_recorded_only_in_memory_is_not_handed_out_again(desk):
    """The trader process lives on and still holds the reservation. The floor
    was read from the durable journal alone and the id went out a second time
    (BUG-150: 53, 53 on the wire); it now counts what the in-memory journal
    holds as well (decision 73)."""
    in_memory_only = await _an_exit_reserved_only_in_memory(desk)

    desk.connect(10)                                        # the gateway was recreated

    assert await desk.place() != in_memory_only
    assert len(set(desk.wire_ids())) == len(desk.wire_ids()), f'an order id went out twice: {desk.wire_ids()}'


@pytest.mark.asyncio
async def test_the_next_ids_after_one_held_only_in_memory_are_the_ones_above_it(desk):
    """The number, not only "another one": 54 and 55 follow the 53 that only
    the in-memory journal holds, whatever the recreated gateway announces
    below it; the durable journal learns of them and never of 53."""
    in_memory_only = await _an_exit_reserved_only_in_memory(desk)

    desk.connect(10)

    assert [await desk.place(), await desk.place(is_exit=False)] == [in_memory_only + 1, in_memory_only + 2]
    assert desk.reserved_ids() == [50, 51, 52, 54, 55]
    assert desk.wire_ids() == [50, 51, 52, 53, 54, 55]


@pytest.mark.asyncio
async def test_an_id_held_only_in_memory_stays_out_of_use_after_its_exit_has_finished(desk):
    """The floor is over the ids EVER used. A finished exit is not reported
    by the broker as working, so the in-memory journal's settled row is the
    only thing in the process that still names its id: a floor over the
    unsettled rows alone hands out 53 again."""
    in_memory_only = await _an_exit_reserved_only_in_memory(desk)
    in_memory = desk.server._emergency_order_journal
    in_memory.settle_reservations([(desk.intent_of[in_memory_only], CLIENT_ID, in_memory_only)])
    assert in_memory.list_reservations(ACCOUNT) == [], 'the exit has finished: nothing unsettled is left'

    desk.connect(10)

    assert await desk.place() == in_memory_only + 1
    assert len(set(desk.wire_ids())) == len(desk.wire_ids()), f'an order id went out twice: {desk.wire_ids()}'


@pytest.mark.asyncio
async def test_an_id_reserved_under_a_claim_made_in_memory_is_not_handed_out_again(desk):
    """The second way an id is known to the in-memory journal alone (triage
    note T08): the durable CLAIM cannot be written, the Trader claims the
    exit in memory and the reservation is made there - no durable write was
    even tried for it. Measured before the change: durable ids [50, 51, 52],
    53 under the in-memory claim, and after the gateway's counter restarted
    at 10 the wire read [50, 51, 52, 53, 53]."""
    desk.start_process()
    desk.connect(50)
    assert [await desk.place() for _ in range(3)] == [50, 51, 52]
    claimed_in_memory = await desk.place_exit_whose_claim_cannot_be_written(OSError('database is locked'))
    in_memory = desk.server._emergency_order_journal
    assert [(row['client_id'], row['order_id']) for row in in_memory.list_reservations(ACCOUNT)] == [
        (CLIENT_ID, claimed_in_memory)]
    assert claimed_in_memory == 53 and desk.journal.max_order_id(CLIENT_ID) == 52

    desk.connect(10)                                        # the gateway was recreated

    assert await desk.place() == 54
    assert desk.wire_ids() == [50, 51, 52, 53, 54]


@pytest.mark.asyncio
async def test_with_the_durable_journal_unreadable_at_the_reconnect_the_in_memory_ids_still_count(desk):
    """The hours in which an id is reserved in memory are the hours in which
    the durable journal cannot be read either. The in-memory ids are counted
    whether or not the durable read answers - the recreated gateway announces
    53, the very id the in-memory exit used - and the connection is still not
    considered floored: the durable read is made again at the next order."""
    in_memory_only = await _an_exit_reserved_only_in_memory(desk)
    desk.connect(in_memory_only)                            # the gateway says 53 is next
    readable = desk.server.server_order_journal

    def unreadable():
        raise OSError('database is locked')

    desk.server.server_order_journal = unreadable
    in_the_dark = await desk.place()
    assert getattr(desk.server, '_order_id_floor_ib', None) is not desk.sessions[-1], (
        'the durable journal was not read: this connection is not floored yet')
    desk.server.server_order_journal = readable

    assert in_the_dark == in_memory_only + 1, f'an order id went out twice: {desk.wire_ids()}'
    assert await desk.place() == in_memory_only + 2
    assert desk.server._order_id_floor_ib is desk.sessions[-1], 'the floor is taken once the journal can be read'
    assert desk.wire_ids() == [50, 51, 52, 53, 54, 55]


def _the_in_memory_journal_cannot_be_asked(desk):
    desk.server._emergency_order_journal.max_order_id = MagicMock(side_effect=RuntimeError('dictionary changed size'))
    return 53       # the durable floor still stands: above 52, the highest id the durable journal holds


def _the_allocator_refuses_a_floor(desk):
    desk.sessions[-1].client.updateReqId = MagicMock(side_effect=RuntimeError('no allocator'))
    return 10       # nothing could be raised: the gateway's counter as it stood


@pytest.mark.asyncio
@pytest.mark.parametrize('failure', [_the_in_memory_journal_cannot_be_asked, _the_allocator_refuses_a_floor],
                         ids=['the-in-memory-journal-raises', 'updateReqId-raises'])
async def test_an_exit_is_placed_whatever_fails_while_the_in_memory_ids_are_counted(desk, failure):
    """Every order awaits the floor, so nothing in it may stop one. When the
    in-memory journal cannot be asked, or ib_async refuses the floor, the
    exit goes out on the counter as it stands - the limit that remains, by
    name: with the in-memory ids unread the next id can be 53 again - and
    the failure of the in-memory part does not take the durable part with it."""
    await _an_exit_reserved_only_in_memory(desk)
    desk.connect(10)
    expected = failure(desk)

    assert await desk.place() == expected, 'the exit was not placed on the counter that was left in force'
    assert desk.wire_ids()[-1] == expected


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
