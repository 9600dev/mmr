"""`mmr reservations` lists its rows oldest first (BUG-193).

The listing is what an operator reads before releasing a stuck exit with
`mmr reservations settle`. It used to come in whatever order the rows were
read: the durable journal's query states none (its rows came back by request
id, a random string), and the rows held only in memory - an exit whose
reservation could not be written during a journal outage - were appended
after them whatever their age. Three reservations made in the order 1, 2, 3
were listed 3, 1, 2.

The rule, applied where the listing is built (`Trader.list_order_reservations`),
after the durable and the in-memory rows have been merged:

  1. by the time the order number was reserved (`reserved_at`), oldest first;
  2. then by request id, client id and order number;
  3. a row that carries no such time (it is older than the column) comes
     before every row that does, by request id, client id and order number.

The journal's own query is left alone, and so is everything read through it:
the capacity read every exit is judged on returns what it returned.

The first test drives the real Trader, chokepoint, coordinator and journals of
tests/review/test_review_order_contract.py through three protective orders; the
other two put rows into the two real journals directly, because nothing makes
a tie or a row older than the column on demand.
"""
import copy
import time

import pytest

import trader.data.server_order_journal as journal_module
from review.test_review_order_contract import _coordinated_trader, _stock
from trader.data.server_order_journal import EmergencyOrderJournal
from trader.trading import trading_runtime

T0 = 1_800_000_000.0
CLIENT_ID = 7           # the review harness's trading_runtime_ib_client_id
OWNER = 'orb_wds'


class _Clock:
    def __init__(self, now):
        self.now = now

    def time(self):
        return self.now

    def __getattr__(self, name):
        return getattr(time, name)


@pytest.fixture
def clock(monkeypatch):
    clock = _Clock(T0)
    monkeypatch.setattr(trading_runtime, 'time', clock)
    monkeypatch.setattr(journal_module, 'time', clock)
    return clock


@pytest.fixture
def server(tmp_path, clock):
    server = _coordinated_trader(tmp_path, held=100)
    server.client.ib.trades = lambda: []            # ib_async holds no Trade of its own
    server._ib_upstream_connected = True
    server._ib_upstream_error = ''
    server.data = None
    # The session's replay completed before anything here was sent.
    server._execution_replay_completed_epoch = clock.now - 10
    yield server
    server.order_tracker.close(timeout=1)
    journal = getattr(server, '_server_order_journal', None)
    if journal is not None:
        journal.journal.close()


def _stop(server, intent, quantity=20):
    return server.place_standalone_order(_stock(), 'SELL', quantity, 'STP', aux_price=8,
                                         order_ref=OWNER, client_intent_id=intent)


async def _stop_whose_send_reported_nothing(server, intent):
    """Reserved, handed to the transport, and no receipt: the stuck row an
    operator comes to this listing for."""
    acknowledged = server.client.subscribe_place_order.side_effect
    sent = []

    async def missing_receipt(contract, order):
        sent.append(copy.deepcopy(order))
        raise ConnectionError('simulated send outcome unavailable')

    server.client.subscribe_place_order.side_effect = missing_receipt
    try:
        result = await _stop(server, intent)
    finally:
        server.client.subscribe_place_order.side_effect = acknowledged
    assert not result.is_success() and len(sent) == 1
    return sent[0].orderId


async def _stop_held_in_memory_only(server, intent):
    """The durable reservation write fails after the claim: the exit goes out
    and its reservation lives in the process's memory alone."""
    journal = server.server_order_journal()
    with pytest.MonkeyPatch.context() as patch:
        def disk_full(*args, **kwargs):
            raise OSError('database or disk is full')
        patch.setattr(journal, 'reserve_order', disk_full)
        result = await _stop(server, intent)
    assert result.is_success(), result.error
    assert intent not in {row['intent_id'] for row in journal.list_reservations(None, True)}
    assert intent in {row['intent_id'] for row in server._emergency_order_journal.reservations(server.ib_account)}


def _key(row):
    return (row['intent_id'], row['client_id'], row['order_id'])


async def _listed(server, include_settled=False):
    return [row['intent_id'] for row in await server.list_order_reservations(None, include_settled)]


async def _capacity_read(server):
    """What every reduction is judged on: the unsettled rows, as loaded."""
    rows, _journal, _emergency = await server._load_reservations(server.ib_account)
    return copy.deepcopy(rows)


@pytest.mark.asyncio
async def test_three_reservations_one_held_only_in_memory_are_listed_oldest_first(server, clock):
    # The request ids run AGAINST the order the reservations were made in, and
    # the one held in memory is neither the first nor the last.
    stuck_order_id = await _stop_whose_send_reported_nothing(server, 'c-first')
    clock.now += 5
    await _stop_held_in_memory_only(server, 'b-second')
    clock.now += 5
    assert (await _stop(server, 'a-third')).is_success()
    clock.now += 1

    capacity_before = await _capacity_read(server)
    reserved_before = await server.unobserved_reduction_quantity(_stock(), 'SELL')

    made = ['c-first', 'b-second', 'a-third']
    assert await _listed(server) == made
    assert await _listed(server) == made, 'the same state listed differently the second time'
    first, second, third = await server.list_order_reservations()
    assert [row['reserved_at'] for row in (first, second, third)] == sorted(
        row['reserved_at'] for row in (first, second, third))
    assert first['blocking'] is True and first['observation'] is None, 'the stuck row leads the list'

    # The capacity read is what it was: the same rows, in the order the two
    # journals give them (the durable ones, then the one held in memory) -
    # nothing was sorted there, and no sum moved.
    capacity_after = await _capacity_read(server)
    assert capacity_after == capacity_before
    durable = server.server_order_journal().reservations(server.ib_account)
    in_memory = server._emergency_order_journal.reservations(server.ib_account)
    assert [_key(row) for row in capacity_after] == [_key(row) for row in durable + in_memory]
    assert [row['intent_id'] for row in in_memory] == ['b-second']
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == reserved_before

    # The operator releases the stuck one; what is left is still oldest first.
    settled = await server.settle_order_reservation('c-first', CLIENT_ID, stuck_order_id, 'IB has no such order')
    assert settled['settled'] is True, settled

    assert await _listed(server) == ['b-second', 'a-third']
    assert await _listed(server, include_settled=True) == made
    assert [row['settled'] for row in await server.list_order_reservations(None, True)] == [True, False, False]
    remaining = await _capacity_read(server)
    assert [_key(row) for row in remaining] == [_key(row) for row in capacity_before if row['intent_id'] != 'c-first']


def _reserve(journal, account, intent, order_id, client_id=CLIENT_ID, quantity=5):
    if journal.get(intent) is None:
        assert journal.claim(intent, f'fingerprint-{intent}', account)
    journal.reserve_order(intent, order_id, client_id, conid=_stock().conId, action='SELL',
                          quantity=quantity, is_exit=True, broker_reference=intent)


@pytest.mark.asyncio
async def test_reservations_made_at_one_instant_are_listed_by_request_client_and_order_number(server, clock):
    account = server.ib_account
    durable = server.server_order_journal()
    in_memory = server._emergency_order_journal = EmergencyOrderJournal()
    # One instant, written in an order that is none of the orders asked for.
    _reserve(durable, account, 'm-one', 12)
    _reserve(durable, account, 'm-one', 5, client_id=9)
    _reserve(durable, account, 'k-two', 13)
    _reserve(durable, account, 'm-one', 11)
    _reserve(in_memory, account, 'a-zero', 14)
    # A later instant comes after all of them whatever its ids; and it is the
    # time the ORDER NUMBER was reserved that counts, not when the request was
    # claimed: this request was claimed before every row above was written.
    assert durable.claim('b-claimed-first', 'fingerprint-b-claimed-first', account)
    clock.now += 2
    _reserve(in_memory, account, '0-later', 16)
    clock.now += 2
    _reserve(durable, account, 'b-claimed-first', 15)

    listed = [_key(row) for row in await server.list_order_reservations()]

    assert listed == [('a-zero', CLIENT_ID, 14), ('k-two', CLIENT_ID, 13),
                      ('m-one', CLIENT_ID, 11), ('m-one', CLIENT_ID, 12), ('m-one', 9, 5),
                      ('0-later', CLIENT_ID, 16), ('b-claimed-first', CLIENT_ID, 15)]
    assert listed == [_key(row) for row in await server.list_order_reservations()]


@pytest.mark.asyncio
async def test_a_reservation_older_than_the_time_column_comes_first(server, clock):
    account = server.ib_account
    durable = server.server_order_journal()
    in_memory = server._emergency_order_journal = EmergencyOrderJournal()
    _reserve(durable, account, 'y-undated', 21)
    _reserve(durable, account, 'd-dated-first', 22)
    _reserve(durable, account, 'x-undated', 24)
    _reserve(durable, account, 'x-undated', 23)
    clock.now += 3
    _reserve(in_memory, account, 'c-dated-second', 25)
    clock.now += 3
    _reserve(durable, account, 'b-dated-third', 26)
    # Rows written before the journal recorded when an order number was
    # reserved carry no time at all.
    with durable.journal.transaction() as conn:
        conn.execute("UPDATE server_order_reservations SET reserved_at=NULL WHERE intent_id LIKE '%undated'")

    rows = await server.list_order_reservations()

    assert [_key(row) for row in rows] == [
        ('x-undated', CLIENT_ID, 23), ('x-undated', CLIENT_ID, 24), ('y-undated', CLIENT_ID, 21),
        ('d-dated-first', CLIENT_ID, 22), ('c-dated-second', CLIENT_ID, 25), ('b-dated-third', CLIENT_ID, 26)]
    assert [row['reserved_at'] is None for row in rows] == [True, True, True, False, False, False]
    assert [_key(row) for row in await server.list_order_reservations()] == [_key(row) for row in rows]
