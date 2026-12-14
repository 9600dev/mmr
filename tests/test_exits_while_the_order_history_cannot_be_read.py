"""What reaches the broker for an EXIT while the gate's order history cannot be read.

Owner decision 16a (fix unit D43, BUG-68) takes the risk gate's two reads of
the order history - the hour's submissions, the day's turnover - off
trader_service's event loop and gives each a deadline: an OPENING whose
history is not back in time is refused. "History reads under a 2 s deadline
(an open refused if missed)" is the owner's sentence, and it is about
openings: an exit is never refusable, and the history is not an input of one.

This file is that half, measured. Seven exits - a plain close, a partial
close, the cover of a short, the reduction half of an order through zero, a
strategy's close, a close beside the caller's own working stop, a protective
stop - are sent on BOTH order paths in the three states the change is about:

``readable``  the control: the history answers at once;
``fails``     every read of it fails, as a file held by another process fails
              it (``duckdb.IOException``);
``held``      every read of it takes an hour and then answers - on whichever
              thread it is made (a virtual clock).

Each exit is sent AFTER an opening order was asked for in that state, which is
when the change has something to do: the opening has asked for its history,
and - with the unit - has given up on it, with the read it gave up on still in
the gate's worker thread.

Every expectation about an exit is written out, so the file passes unchanged
on the tree before the unit and on the tree with it: it was run on both, and
that run is the differential. What the two trees do NOT share is said in two
places and nowhere else: the fate of the OPENING order (and of the opening
half of the order through zero) is allowed to be either - before the unit an
opening is placed an hour late in ``held``, with it the opening is refused -
and none of those tests says WHEN an exit reaches the broker (before the unit
it waits out the opening's hour on a stalled loop; the unit's own tests,
``tests/test_gate_history_off_loop.py``, hold it to the deadline).

The last section is a fourth state, and the one place this file reads the
clock: ``held past the retry budget`` - another process holds the database
for longer than the store retries (55-110 s), and every call into the store
shares the connection's one in-process lock, as ``DuckDBConnection``'s do: the
gate's history reads AND the append of an audit row. The exits above are sent
after the opening was answered and on a store with no lock, so they cannot see
what an exit QUEUED BEHIND the opening waits for. There the opening is asked
for on the direct path (``mmr buy``), the path that writes a
``RISK_GATE_REJECTED`` row for a refusal under the order lock, and the exit in
the same instant. Before the unit the opening's read used up one retry budget
on the event loop and failed, no row was written, and the exit was at the
broker one budget after it was asked for. That is the bound: with the unit an
exit is there NO LATER. (As first built it was later by a whole budget: the
gate gave up at its deadline, and the refusal's row then waited behind the
read that was still in its retry and retried for a budget of its own, with
the order lock held. A refusal for an order history that could not be read
writes no row, as the storage error it replaces never did.)
"""

from __future__ import annotations

import asyncio
import threading

import duckdb
import pytest

from gate_harness import PATHS, audit, gate_trader, kite, place, placed, shut_down
from order_lock_harness import run_on_virtual_clock
from trader.data.event_store import EventType

STATES = ('readable', 'fails', 'held')
READ_TAKES_S = 3600.0

_every_state = pytest.mark.parametrize('state', STATES)
_both_paths = pytest.mark.parametrize('path', PATHS)

AUDIT = 100          # conId of the instrument that is held
OPENED = 101         # conId of the instrument nobody holds: any order in it opens exposure


class _History:
    """The gate's order history in one of the three states."""

    def __init__(self, inner, loop, state):
        self.inner, self.loop, self.state = inner, loop, state
        self.reads = 0

    def append(self, event):
        self.inner.append(event)

    def query_since(self, since, event_type=None):
        self.reads += 1
        if self.state == 'fails':
            raise duckdb.IOException(
                'IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held in python (PID 1)')
        if self.state == 'held':
            self.loop.takes(READ_TAKES_S)
        return self.inner.query_since(since, event_type)


async def _answer(placement):
    """The reply to an order - or the exception it ended in. Before the unit
    an opening on a history that cannot be read is refused by the storage
    error itself, which nothing between the gate and the caller catches where
    no journal is configured; with it, by a reply. Either is the opening's
    business; an exit has to be answered with a reply that says placed."""
    try:
        return await placement
    except Exception as ex:      # noqa: BLE001 - the exception IS the answer
        return ex


def _placed_whole(reply):
    assert not isinstance(reply, Exception), f'the exit ended in {reply!r}'
    assert reply.is_success(), reply.error


def _exits(path, state, held, orders, *, owner=None, durable=None, before=None):
    """Hold ``held`` AUDIT; ask for an opening order in ``state``; then send
    ``orders`` - (action, quantity, limit) - one after the other. Returns the
    trader, the answers to ``orders`` and how many history reads were made
    for them."""
    async def main(loop):
        trader, books = gate_trader(durable_dir=durable)
        books.hold(audit(), held)
        history = _History(trader.risk_gate.event_store, loop, state)
        trader.risk_gate.event_store = history
        try:
            if before is not None:
                await before(trader)
            # A limit order to buy what nobody holds: valued at its limit, so nothing stands
            # between it and the gate's order history.
            await _answer(place(trader, path, kite(), 'BUY', 5, limit=300.0))
            asked = history.reads
            replies = [await _answer(place(trader, path, audit(), action, quantity, limit=limit, algo_name=owner))
                       for action, quantity, limit in orders]
            return trader, replies, asked, history.reads
        finally:
            shut_down(trader)

    trader, replies, asked, reads = run_on_virtual_clock(main)
    # The state was in force: the opening order did ask for its order history ...
    assert asked >= 1, 'the opening order never asked for its order history: nothing is shown'
    return trader, replies, reads - asked


def _of_audit(trader):
    return [row for row in placed(trader) if row[0] == AUDIT]


def _the_opening_alone(trader):
    """What reached the broker in the instrument nobody holds: nothing, or the
    opening order as it was asked for. (Which, is the opening's business.)"""
    opened = [row for row in placed(trader) if row[0] == OPENED]
    assert opened in ([], [(OPENED, 'BUY', 5.0, 'LMT', 300.0)]), opened


@_both_paths
@_every_state
def test_a_plain_close_is_placed_whole(path, state):
    trader, (reply,), read_for_the_exit = _exits(path, state, 100, [('SELL', 100, None)])
    _placed_whole(reply)
    assert _of_audit(trader) == [(AUDIT, 'SELL', 100.0, 'MKT', None)]
    assert read_for_the_exit == 0, 'an exit asked for the order history'
    _the_opening_alone(trader)


@_both_paths
@_every_state
def test_a_partial_close_is_placed_as_asked(path, state):
    trader, (reply,), read_for_the_exit = _exits(path, state, 100, [('SELL', 40, 10.02)])
    _placed_whole(reply)
    assert _of_audit(trader) == [(AUDIT, 'SELL', 40.0, 'LMT', 10.02)]
    assert read_for_the_exit == 0, 'an exit asked for the order history'
    _the_opening_alone(trader)


@_both_paths
@_every_state
def test_the_cover_of_a_short_is_placed_whole(path, state):
    trader, (reply,), read_for_the_exit = _exits(path, state, -25, [('BUY', 25, 9.98)])
    _placed_whole(reply)
    assert _of_audit(trader) == [(AUDIT, 'BUY', 25.0, 'LMT', 9.98)]
    assert read_for_the_exit == 0, 'an exit asked for the order history'
    _the_opening_alone(trader)


@_both_paths
@_every_state
def test_the_reduction_half_of_an_order_through_zero_is_placed(path, state):
    """Held 10, SELL 15: a close of 10 and a new short of 5. The close is the
    first order out and is the whole holding in every state. What becomes of
    the 5 is the OPENING's business - the gate's, and with the unit the
    deadline's: if it is placed it is those 5 and nothing else."""
    trader, _answers, _reads = _exits(path, state, 10, [('SELL', 15, 10.02)])
    orders = _of_audit(trader)
    assert orders[:1] == [(AUDIT, 'SELL', 10.0, 'LMT', 10.02)]
    assert orders[1:] in ([], [(AUDIT, 'SELL', 5.0, 'LMT', 10.02)])
    _the_opening_alone(trader)


@_both_paths
@_every_state
def test_a_strategys_close_is_placed_whole_under_its_name(path, state):
    trader, (reply,), read_for_the_exit = _exits(path, state, 100, [('SELL', 100, None)], owner='orb_audit')
    _placed_whole(reply)
    assert _of_audit(trader) == [(AUDIT, 'SELL', 100.0, 'MKT', None)]
    close, = [trade for trade in trader.placed if trade.contract.conId == AUDIT]
    assert str(close.order.orderRef).split('|mmr:', 1)[0] == 'orb_audit'
    assert read_for_the_exit == 0, 'an exit asked for the order history'
    _the_opening_alone(trader)


@_both_paths
@_every_state
def test_a_close_beside_the_callers_own_stop_replaces_the_stop_and_is_placed_whole(tmp_path, path, state):
    """Under a durable intent (the branch production takes): a protective
    stop for the whole holding is working, an opening order is asked for in
    the state, then the close. The stop is cancelled to make room and the
    close goes out for all 100 - and the stop was not touched before the
    close asked for it."""
    seen = {}

    async def a_working_stop(trader):
        stop = await trader.place_standalone_order(
            audit(), 'SELL', 100, 'STP', aux_price=9.0, client_intent_id='the-stop')
        assert stop.is_success(), stop.error
        seen['stop'] = trader.placed[-1]

    trader, (reply,), read_for_the_exit = _exits(
        path, state, 100, [('SELL', 100, None)], durable=tmp_path, before=a_working_stop)
    _placed_whole(reply)
    assert [(row[1], row[2], row[3]) for row in _of_audit(trader)] == [
        ('SELL', 100.0, 'STP'), ('SELL', 100.0, 'MKT')]
    stop, close = [trade for trade in trader.placed if trade.contract.conId == AUDIT]
    assert stop is seen['stop']
    assert stop.orderStatus.status in ('Cancelled', 'ApiCancelled', 'PendingCancel'), stop.orderStatus.status
    assert close.orderStatus.status not in ('Cancelled', 'ApiCancelled', 'Inactive')
    assert read_for_the_exit == 0, 'an exit asked for the order history'
    _the_opening_alone(trader)


@_every_state
def test_a_protective_stop_is_placed_and_stays_working(tmp_path, state):
    """A standalone stop for the whole holding, placed after the opening order
    was asked for: it is at the broker, working, in every state."""
    async def main(loop):
        trader, books = gate_trader(durable_dir=tmp_path)
        books.hold(audit(), 100)
        history = _History(trader.risk_gate.event_store, loop, state)
        trader.risk_gate.event_store = history
        try:
            await _answer(place(trader, 'expressive', kite(), 'BUY', 5, limit=300.0))
            asked = history.reads
            stop = await trader.place_standalone_order(
                audit(), 'SELL', 100, 'STP', aux_price=9.0, client_intent_id='the-stop')
            return trader, stop, asked, history.reads
        finally:
            shut_down(trader)

    trader, stop, asked, reads = run_on_virtual_clock(main)
    assert asked >= 1, 'the opening order never asked for its order history: nothing is shown'
    assert stop.is_success(), stop.error
    assert [(row[1], row[2], row[3]) for row in _of_audit(trader)] == [('SELL', 100.0, 'STP')]
    working, = [trade for trade in trader.placed if trade.contract.conId == AUDIT]
    assert working.orderStatus.status not in ('Cancelled', 'ApiCancelled', 'PendingCancel', 'Inactive')
    assert reads == asked, 'a protective order asked for the order history'
    _the_opening_alone(trader)


# =========================================================================== queued behind a direct opening,
#                                                                             the database held past the retry budget

RETRY_BUDGET_S = 80.0          # the store retries for 55 to 110 s, then fails


class _HeldPastTheRetryBudget:
    """The trading database while another process holds it for longer than the
    store retries, as ``DuckDBConnection.execute_atomic`` serves it: EVERY call
    - a history read of the gate's and the append of an audit row alike - takes
    the connection's one in-process lock, retries inside it for the whole
    budget and fails. One call at a time: a call made while another is in its
    retry waits for that one to be out of it first, on whichever thread each
    is made (a virtual clock; on the loop thread the loop stands still)."""

    def __init__(self, inner, loop):
        self.inner, self.loop = inner, loop
        self.reads = 0
        self.refusal_rows = 0
        self._free_at = 0.0             # when the call that has the lock is out of it
        self._book = threading.Lock()

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def _retries_and_fails(self):
        with self._book:
            now = self.loop.time()
            out_at = max(now, self._free_at) + RETRY_BUDGET_S
            self._free_at = out_at
        self.loop.takes(out_at - now)
        raise duckdb.IOException(
            'IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held in python (PID 1)')

    def append(self, event):
        if event.event_type == EventType.RISK_GATE_REJECTED:
            self.refusal_rows += 1
        self._retries_and_fails()

    def query_since(self, since, event_type=None):
        self.reads += 1
        self._retries_and_fails()


def _behind_a_direct_opening(held, send, *, durable=None, before=None):
    """Hold ``held`` AUDIT. With the database held past the store's retry
    budget, ask for an opening order on the DIRECT path and, in the same
    instant, for ``send(trader)`` - the exit. Returns the trader, the answer
    to the exit, and how long after it was asked for each order for AUDIT
    reached the broker."""
    async def main(loop):
        trader, books = gate_trader(durable_dir=durable)
        books.hold(audit(), held)
        if before is not None:
            await before(trader)
        store = _HeldPastTheRetryBudget(trader.event_store, loop)
        trader.event_store = store                  # where a refusal's row is written ...
        trader.risk_gate.event_store = store        # ... and where the gate reads its history: one lock
        arrivals = []                               # (conId, seconds since asked, history reads made by then)
        received = trader.client.subscribe_place_order.side_effect
        asked = loop.time()

        async def at_the_broker(contract, order):
            observable = await received(contract, order)
            arrivals.append((int(contract.conId), loop.time() - asked, store.reads))
            return observable

        trader.client.subscribe_place_order.side_effect = at_the_broker
        try:
            opening = asyncio.ensure_future(_answer(place(trader, 'direct', kite(), 'BUY', 5, limit=300.0)))
            await asyncio.sleep(0)                  # the opening is first in the queue for the order lock
            reply = await _answer(send(trader))
            await opening
            return trader, reply, store, arrivals
        finally:
            shut_down(trader)

    trader, reply, store, arrivals = run_on_virtual_clock(main)
    of_audit = [(after, reads) for con_id, after, reads in arrivals if con_id == AUDIT]
    assert of_audit, 'no order for the held instrument reached the broker'
    # The state was in force: the opening had asked for its order history before the exit was sent ...
    assert all(reads >= 1 for _after, reads in of_audit), (
        'the exit was not queued behind the opening: nothing is shown')
    # ... and it wrote no RISK_GATE_REJECTED row, on either tree: before the unit the storage error
    # left before the row; with it, a refusal for an order history that could not be read writes none.
    assert store.refusal_rows == 0, (
        'the refusal of the opening went on to write its audit row into the held database, under the order lock')
    # In this state no opening is placed, on either tree.
    assert [row for row in placed(trader) if row[0] == OPENED] == []
    return trader, reply, [after for after, _reads in of_audit]


def _no_later_than_before_the_unit(arrived):
    """One retry budget is when the tree before the unit sent the exit (the
    opening's read stalled the loop for it and failed): exactly 80.0 there."""
    assert arrived <= RETRY_BUDGET_S, (
        f'the exit reached the broker {arrived:g} s after it was asked for: later than the '
        f'{RETRY_BUDGET_S:g} s it waited before the gate\'s history reads had a deadline')


@_both_paths
def test_behind_a_direct_opening_a_plain_close_is_placed_whole_and_no_later_than_before(path):
    trader, reply, (arrived,) = _behind_a_direct_opening(
        100, lambda trader: place(trader, path, audit(), 'SELL', 100))
    _placed_whole(reply)
    assert _of_audit(trader) == [(AUDIT, 'SELL', 100.0, 'MKT', None)]
    _no_later_than_before_the_unit(arrived)


@_both_paths
def test_behind_a_direct_opening_a_partial_close_is_placed_as_asked_and_no_later_than_before(path):
    trader, reply, (arrived,) = _behind_a_direct_opening(
        100, lambda trader: place(trader, path, audit(), 'SELL', 40, limit=10.02))
    _placed_whole(reply)
    assert _of_audit(trader) == [(AUDIT, 'SELL', 40.0, 'LMT', 10.02)]
    _no_later_than_before_the_unit(arrived)


@_both_paths
def test_behind_a_direct_opening_the_cover_of_a_short_is_placed_whole_and_no_later_than_before(path):
    trader, reply, (arrived,) = _behind_a_direct_opening(
        -25, lambda trader: place(trader, path, audit(), 'BUY', 25, limit=9.98))
    _placed_whole(reply)
    assert _of_audit(trader) == [(AUDIT, 'BUY', 25.0, 'LMT', 9.98)]
    _no_later_than_before_the_unit(arrived)


@_both_paths
def test_behind_a_direct_opening_the_reduction_half_of_an_order_through_zero_is_no_later_than_before(path):
    """Held 10, SELL 15. The close of 10 is the first order out and the only
    one: the 5 are an opening, and in this state no opening is placed on
    either tree."""
    trader, _reply, (arrived,) = _behind_a_direct_opening(
        10, lambda trader: place(trader, path, audit(), 'SELL', 15, limit=10.02))
    assert _of_audit(trader) == [(AUDIT, 'SELL', 10.0, 'LMT', 10.02)]
    _no_later_than_before_the_unit(arrived)


@_both_paths
def test_behind_a_direct_opening_a_strategys_close_is_placed_whole_and_no_later_than_before(path):
    trader, reply, (arrived,) = _behind_a_direct_opening(
        100, lambda trader: place(trader, path, audit(), 'SELL', 100, algo_name='orb_audit'))
    _placed_whole(reply)
    assert _of_audit(trader) == [(AUDIT, 'SELL', 100.0, 'MKT', None)]
    close, = [trade for trade in trader.placed if trade.contract.conId == AUDIT]
    assert str(close.order.orderRef).split('|mmr:', 1)[0] == 'orb_audit'
    _no_later_than_before_the_unit(arrived)


@_both_paths
def test_behind_a_direct_opening_a_close_beside_the_callers_own_stop_is_no_later_than_before(tmp_path, path):
    """Under a durable intent: a stop for the whole holding is working (placed
    before the database was taken), then the opening and the close together.
    The stop is cancelled to make room and the close goes out for all 100."""
    async def a_working_stop(trader):
        stop = await trader.place_standalone_order(
            audit(), 'SELL', 100, 'STP', aux_price=9.0, client_intent_id='the-stop')
        assert stop.is_success(), stop.error

    trader, reply, arrived = _behind_a_direct_opening(
        100, lambda trader: place(trader, path, audit(), 'SELL', 100), durable=tmp_path, before=a_working_stop)
    _placed_whole(reply)
    assert [(row[1], row[2], row[3]) for row in _of_audit(trader)] == [
        ('SELL', 100.0, 'STP'), ('SELL', 100.0, 'MKT')]
    stop, close = [trade for trade in trader.placed if trade.contract.conId == AUDIT]
    assert stop.orderStatus.status in ('Cancelled', 'ApiCancelled', 'PendingCancel'), stop.orderStatus.status
    assert close.orderStatus.status not in ('Cancelled', 'ApiCancelled', 'Inactive')
    _no_later_than_before_the_unit(arrived[-1])


def test_behind_a_direct_opening_a_protective_stop_is_placed_and_no_later_than_before(tmp_path):
    trader, stop, (arrived,) = _behind_a_direct_opening(
        100, lambda trader: trader.place_standalone_order(
            audit(), 'SELL', 100, 'STP', aux_price=9.0, client_intent_id='the-stop'), durable=tmp_path)
    assert stop.is_success(), stop.error
    assert [(row[1], row[2], row[3]) for row in _of_audit(trader)] == [('SELL', 100.0, 'STP')]
    working, = [trade for trade in trader.placed if trade.contract.conId == AUDIT]
    assert working.orderStatus.status not in ('Cancelled', 'ApiCancelled', 'PendingCancel', 'Inactive')
    _no_later_than_before_the_unit(arrived)
