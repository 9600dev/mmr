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
and no test here says WHEN an exit reaches the broker (before the unit it
waits out the opening's hour on a stalled loop; the unit's own tests,
``tests/test_gate_history_off_loop.py``, hold it to the deadline).
"""

from __future__ import annotations

import duckdb
import pytest

from gate_harness import PATHS, audit, gate_trader, kite, place, placed, shut_down
from order_lock_harness import run_on_virtual_clock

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
