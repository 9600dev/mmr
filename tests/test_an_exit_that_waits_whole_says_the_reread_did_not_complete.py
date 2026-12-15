"""An exit that waits whole behind shares held for want of their release
record says so when the all-clients re-read made before it did not complete.

Two rules meet in ``TradeExecutioner._coordinate_reduction``:

  * the owner's answer of 2026-12-15 (Q06, unit D03b): an exit that meets
    shares reserved by a send the broker never reported, whose automatic
    release cannot be recorded, and does not fit beside them "waits whole":
    DEFERRED at full size, nothing cancelled;
  * owner decision 12 (unit D37b): where an exit does not fit and an order
    this client did not place competes, every client's open orders are read
    again first, and "If the re-read fails, today's view is used and the
    reply says so".

In ONE order - such shares AND a competing order of another client or of TWS,
the re-read not answered - the reply was the first rule's alone: it counted
the other order among "reserved by other orders" and did not say that the
read which could have shown it ended did not complete (review of the hand
merge of the two units, 2026-12-16). The words only: what is sent, cancelled
and how the reply is filed do not change, and this file states them too.

The stack is the desk of ``tests/test_coordination_wire_identity.py`` (real
Trader placement paths, chokepoint, coordinator, reservation journal, a real
ib_async session).
"""
import asyncio
import contextlib
import time

import pytest

import trader.data.server_order_journal as journal_module
from test_coordination_wire_identity import AAA, TWS, desk  # noqa: F401 - ``desk`` is a fixture
from test_exits_reread_at_the_point_of_deferral import (
    NOTE, READ, _ib_does_not_answer_an_open_order_read, _listed_at_connect, _mark, _outcome)
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import trading_runtime

T0 = 1_800_000_000.0
OUTAGES = ['write-fails', 'unreachable']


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


def _raising(error):
    def fail(*args, **kwargs):
        raise error
    return fail


@contextlib.contextmanager
def _journal(d, state):
    with pytest.MonkeyPatch.context() as patch:
        if state == 'write-fails':
            patch.setattr(d.trader.server_order_journal(), 'record_settlement', _raising(OSError('database is locked')))
        else:
            patch.setattr(d.trader, 'server_order_journal', _raising(OSError('sidecar unavailable')))
        yield


async def _a_send_that_never_arrived(d, clock, quantity=40):
    """A protective SELL the broker never reported: reserved in this IB
    session after its replay, never handed to ib_async, one second old."""
    d.trader._execution_replay_completed_epoch = clock.now - 10
    client = d.trader.client

    async def missing_receipt(contract, order):
        raise ConnectionError('simulated send outcome unavailable')

    client.subscribe_place_order = missing_receipt
    try:
        result = await d.trader.place_standalone_order(
            AAA, 'SELL', quantity, 'STP', aux_price=8, order_ref='server_capacity',
            client_intent_id='uncertain-stop')
    finally:
        del client.subscribe_place_order
    assert not result.is_success()
    clock.now += 1
    assert await d.trader.unobserved_reduction_quantity(AAA, 'SELL') == quantity


async def _held_for_want_of_its_record(d, clock, state):
    """Thirty seconds on, with the journal unable to take the record: the
    premise, asked as the coordinator asks it."""
    clock.now += 30
    with _journal(d, state):
        assert await d.trader.unobserved_reduction_quantity(AAA, 'SELL') == 40
        flagged, = d.trader._unobserved_reservation_detail
    assert flagged['release_unrecorded']


async def a_close_beside_our_stop_and_another_clients_order(d):
    stop = await d.protect(AAA, 60, owner='')
    await _listed_at_connect(d, quantity=40)
    return stop, lambda: d.exit(AAA, 100, 'global')


async def the_reduction_half_of_a_crossing_order_beside_another_clients_order(d):
    await _listed_at_connect(d, quantity=30)

    async def crossing():
        result = await TraderServiceApi(d.trader).place_order_simple(
            AAA, 'SELL', None, 150, None, market_order=True, client_intent_id='crossing')
        await asyncio.sleep(0)
        return result
    return None, crossing


async def a_strategys_close_beside_its_stop_and_an_order_typed_into_tws(d):
    stop = await d.protect(AAA, 60, owner='orb_aaa')
    await _listed_at_connect(d, quantity=20, owner='', client_id=TWS, order_id=0)
    return stop, lambda: d.exit(AAA, 100, 'orb_aaa', intent='orb_aaa:close:1')


EXITS = [a_close_beside_our_stop_and_another_clients_order,
         the_reduction_half_of_a_crossing_order_beside_another_clients_order,
         a_strategys_close_beside_its_stop_and_an_order_typed_into_tws]


async def _waits(d, clock, state, exit_, answered):
    await _a_send_that_never_arrived(d, clock)
    stop, place = await exit_(d)
    await _held_for_want_of_its_record(d, clock, state)
    if not answered:
        _ib_does_not_answer_an_open_order_read(d)
    mark = _mark(d)
    with _journal(d, state):
        result = await place()
    reply, written, wire, noted = _outcome(d, result, mark)
    # What reaches the broker is the first rule's, whatever the read did:
    # the one read, no cancel, no order, and the owner's stop still working.
    assert (reply, written, wire, d.gateway.cancels) == ('DEFERRED', [], [READ], [])
    assert stop is None or (stop.orderStatus.status, stop.orderStatus.remaining) == ('PreSubmitted', 60)
    error = str(result.error)
    assert 'it was not cut down and no working order was cancelled for it' in error
    assert '`mmr reservations settle <intent_id> <client_id> <order_id> --reason "..." --attest`' in error
    return error, noted


@pytest.mark.asyncio
@pytest.mark.parametrize('state', OUTAGES)
@pytest.mark.parametrize('exit_', EXITS, ids=lambda exit_: exit_.__name__)
async def test_the_wait_says_that_the_reread_did_not_complete(desk, clock, state, exit_):  # noqa: F811
    error, noted = await _waits(desk(), clock, state, exit_, answered=False)

    assert noted, error
    assert error.endswith(f'; {NOTE}')


@pytest.mark.asyncio
@pytest.mark.parametrize('state', OUTAGES)
@pytest.mark.parametrize('exit_', EXITS, ids=lambda exit_: exit_.__name__)
async def test_the_wait_after_a_complete_reread_does_not_say_so(desk, clock, state, exit_):  # noqa: F811
    error, noted = await _waits(desk(), clock, state, exit_, answered=True)

    assert not noted, error
    assert error.endswith('--attest`')
