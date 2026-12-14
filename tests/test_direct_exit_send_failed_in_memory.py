"""A direct exit whose send failed with its reservation in memory keeps its durable claim.

Owner decision 71 (BUG-145, BUG-160): "Yes, like the other paths: UNKNOWN
reply, claim kept".

The state. An exit is claimed durably; the durable RESERVATION of its order
cannot be written (disk full, database locked, a write that times out), so
``Trader.reserve_broker_order`` reserves the order in the in-memory journal
and makes that the journal in force; the order is handed to the broker and the
send does not report back.

A direct order (``mmr buy / sell / close``: ``place_order_simple``) hands every
failure back as a throwing observable, so it leaves ``Trader._run_order_intent``
through its exception arm. That arm read and finished the journal the intent
STARTED with - the durable one, which holds a claim and no order - where the
result arm, which the approve and standalone paths leave through, reads the
journal in force. So the direct path alone answered ``RETRYABLE: intent ...:
UNKNOWN: ...``, filed the durable claim RETRYABLE with no order, left the
in-memory row unfinished, and after a restart granted the id again: the exit
went to the broker a second time (10 sold for a request of 5).

The rules, as the brief numbers them:

  1. the exception arm reads and finishes the journal IN FORCE;
  2. the reply is ``UNKNOWN: intent <id>: ...``, the in-memory row is filed
     UNKNOWN with its order, the durable claim is left CLAIMED;
  3. the same id asked again is refused, by the same process and by every
     later one, as on the other two paths;
  4. "nothing was sent" (``not_submitted``) is never said by that arm when the
     journal in force is not the one the intent started with.

The real ``TraderServiceApi``, ``Trader``, chokepoint, coordinator, lifecycle
tracker and both journals (``in_memory_journal_world``); only the broker
transport is a fake. A restart is a second trader process on the same journal
file, which knows nothing the first one kept in memory.
"""
import contextlib
import sqlite3
import tempfile

import pytest

from in_memory_journal_world import CLIENT_ID, HEALTHY, NO_EXIT_RESERVATION, Desk
from trader.common.ib_compat import OrderNotSent

INTENT = 'the-exit'
PATHS = ['expressive', 'simple', 'standalone']
# (position held, the side that exits it, how much of it is asked)
SIDES = [pytest.param(100, 'SELL', 40, id='long'), pytest.param(-60, 'BUY', 25, id='short')]
STORAGE_FAILURES = [
    pytest.param(lambda: OSError('database or disk is full'), id='disk-full'),
    pytest.param(lambda: sqlite3.OperationalError('database is locked'), id='locked'),
    pytest.param(lambda: TimeoutError('journal write timed out'), id='timeout'),
]


@contextlib.contextmanager
def processes(held):
    """One trader process after another on the same journal file. ``restart()``
    ends the running one and starts the next."""
    with tempfile.TemporaryDirectory(prefix='mmr-direct-exit-in-memory-') as directory:
        desks = [Desk(directory, {100: held})]

        def restart():
            desks[-1].close()
            desks.append(Desk(directory, {100: held}))
            return desks[-1]

        try:
            yield desks[0], restart
        finally:
            desks[-1].close()


def _ask(d, path, action, quantity, intent=INTENT):
    if path == 'standalone':
        return d.standalone(action, quantity, 'STP', intent, owner='global',
                            aux_price=8.0 if action == 'SELL' else 12.0)
    return d.ask(path, action, quantity, intent, owner='global')


def _the_send(d, how):
    """What the broker does with the sends from here on. Returns the list every
    send that was ATTEMPTED is appended to, whether or not it came back (one
    list per trader process)."""
    watch = getattr(d, 'watch', None)
    if watch is None:
        watch = d.watch = dict(how=how, attempts=[])
        place = d.server.client.subscribe_place_order.side_effect

        async def watched(contract, order):
            watch['attempts'].append((order.action, float(order.totalQuantity)))
            if watch['how'] == 'no receipt':
                raise ConnectionError('socket dropped during the send')
            if watch['how'] == 'a closed socket refuses it':
                raise OrderNotSent('Not connected')
            return await place(contract, order)

        d.server.client.subscribe_place_order.side_effect = watched
    watch['how'] = how
    return watch['attempts']


def _rows(d):
    """(status, orders) of the intent in the durable journal and in the in-memory one."""
    durable, memory = d.server.server_order_journal().get(INTENT), d.memory.get(INTENT)
    return (durable['status'], durable['orders']), (memory['status'], memory['orders'])


# ---------------------------------------------------------------------------
# Rules 1 and 2: the six cells read alike
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('failure', STORAGE_FAILURES)
@pytest.mark.parametrize('held,action,quantity', SIDES)
@pytest.mark.parametrize('path', PATHS)
async def test_an_exit_reserved_in_memory_whose_send_did_not_report_back_is_unknown_and_keeps_its_claim(
        path, held, action, quantity, failure):
    """Three paths x both sides x three storage failures, the send without a
    receipt: one reply and one pair of journal rows, whichever path asked."""
    with processes(held) as (d, _restart):
        await d.books_are_read()
        attempts = _the_send(d, 'no receipt')
        with d.storage(NO_EXIT_RESERVATION, failure()):
            result = await _ask(d, path, action, quantity)

        assert attempts == [(action, float(quantity))], 'the exit goes to the wire once, at the size asked'
        assert not result.is_success() and result.not_submitted is False
        assert result.client_intent_id == INTENT
        # "UNKNOWN: intent <id>: ..." - never "RETRYABLE: intent ...: UNKNOWN: ...", whose
        # first word tells the caller to send an order again that may be working.
        assert result.error.startswith(f'UNKNOWN: intent {INTENT}: '), result.error
        durable, memory = _rows(d)
        assert memory == ('UNKNOWN', [{'orderId': 1, 'clientId': CLIENT_ID}]), 'the journal in force is finished'
        assert durable == ('CLAIMED', []), 'the durable claim is neither finished nor given an order'
        assert d.in_memory() == [(1, action, float(quantity), True)], 'the shares stay reserved'


@pytest.mark.asyncio
@pytest.mark.parametrize('held,action,quantity', SIDES)
@pytest.mark.parametrize('path', PATHS)
async def test_the_same_exit_whose_send_reported_back_reads_alike_on_the_three_paths(path, held, action, quantity):
    """The other three cells (a receipt): unchanged by decision 71, and the
    same on every path - the order is out, the in-memory row says SUBMITTED,
    the durable claim stays CLAIMED."""
    with processes(held) as (d, _restart):
        await d.books_are_read()
        attempts = _the_send(d, 'acknowledged')
        with d.storage(NO_EXIT_RESERVATION):
            result = await _ask(d, path, action, quantity)

        assert result.is_success(), result.error
        assert attempts == [(action, float(quantity))]
        durable, memory = _rows(d)
        assert memory == ('SUBMITTED', [{'orderId': 1, 'clientId': CLIENT_ID}])
        assert durable == ('CLAIMED', [])


# ---------------------------------------------------------------------------
# Rule 3: the same id is refused, by this process and by every later one
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('storage_at_the_repeat', [HEALTHY, NO_EXIT_RESERVATION])
@pytest.mark.parametrize('held,action,quantity', SIDES)
@pytest.mark.parametrize('path', PATHS)
async def test_the_same_id_is_refused_by_the_process_that_holds_the_reservation_in_memory(
        path, held, action, quantity, storage_at_the_repeat):
    """In the process that made it the in-memory row answers for the id, as
    it does on the other two paths, and now it is a FINISHED row with its
    order (it was left SUBMITTING). The words of that refusal are the
    in-memory journal's own on all three paths and are not pinned here."""
    with processes(held) as (d, _restart):
        await d.books_are_read()
        attempts = _the_send(d, 'no receipt')
        with d.storage(NO_EXIT_RESERVATION):
            await _ask(d, path, action, quantity)
        _the_send(d, 'acknowledged')
        rows = _rows(d)

        with d.storage(storage_at_the_repeat):
            again = await _ask(d, path, action, quantity)

        assert attempts == [(action, float(quantity))], 'the exit was sent a second time'
        assert not again.is_success() and not getattr(again, 'not_submitted', False)
        assert _rows(d) == rows, 'a refused repeat changes neither journal'


@pytest.mark.asyncio
@pytest.mark.parametrize('restarts', [1, 2])
@pytest.mark.parametrize('held,action,quantity', SIDES)
@pytest.mark.parametrize('path', PATHS)
async def test_the_same_id_is_refused_by_every_later_process_in_the_words_of_the_other_paths(
        path, held, action, quantity, restarts):
    """The in-memory row dies with the process. The durable claim does not,
    and it answers as it does for an exit of the approve or the standalone
    path in this state: "already claimed; reconcile reserved broker orders"."""
    with processes(held) as (d, restart):
        await d.books_are_read()
        attempts = _the_send(d, 'no receipt')
        with d.storage(NO_EXIT_RESERVATION):
            await _ask(d, path, action, quantity)
        assert len(attempts) == 1

        for _ in range(restarts):
            d = restart()
            await d.books_are_read()
            again = await _ask(d, path, action, quantity)

            assert d.sent() == [], 'the same intent went to the broker a second time'
            assert not again.is_success() and not getattr(again, 'not_submitted', False)
            assert again.error.startswith(f'UNKNOWN: intent {INTENT} already claimed; '
                                          'reconcile reserved broker orders'), again.error
            assert d.memory is None, 'nothing is claimed in memory for a refused repeat'
            durable = d.server.server_order_journal().get(INTENT)
            assert (durable['status'], durable['orders']) == ('CLAIMED', [])


@pytest.mark.asyncio
@pytest.mark.parametrize('held,action,quantity', SIDES)
@pytest.mark.parametrize('path', PATHS)
async def test_after_a_restart_the_server_does_not_call_that_intent_safe_to_retry(path, held, action, quantity):
    """``execution_snapshot`` is the server's own statement about an intent.
    With the durable claim filed RETRYABLE and no order it answered
    ``retry_safe: True`` for an exit that may be working at the broker."""
    with processes(held) as (d, restart):
        await d.books_are_read()
        _the_send(d, 'no receipt')
        with d.storage(NO_EXIT_RESERVATION):
            await _ask(d, path, action, quantity)

        d = restart()
        snapshot = await d.server.execution_snapshot(INTENT)

        assert snapshot['retry_safe'] is False


@pytest.mark.asyncio
@pytest.mark.parametrize('held,action,quantity', SIDES)
async def test_the_same_exit_under_a_new_id_goes_out_whole_after_the_restart(held, action, quantity):
    """What is refused is the ID. The exit itself, asked again under a new id
    (every ``mmr close`` / ``mmr sell`` makes one), goes out at the size asked:
    the reservation that held its shares was in memory and is gone."""
    with processes(held) as (d, restart):
        await d.books_are_read()
        _the_send(d, 'no receipt')
        with d.storage(NO_EXIT_RESERVATION):
            await _ask(d, 'simple', action, abs(held))

        d = restart()
        await d.books_are_read()
        anew = await _ask(d, 'simple', action, abs(held), intent='the-exit-asked-anew')

        assert anew.is_success(), anew.error
        assert d.sent() == [(action, float(abs(held)))]


# ---------------------------------------------------------------------------
# Rule 4: "nothing was sent" is not said after a fallback
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('held,action,quantity', SIDES)
async def test_a_direct_exit_refused_by_a_closed_socket_after_the_fallback_is_not_flagged(held, action, quantity):
    """The reservation went to memory, ib_async then refused the hand-over on
    a closed socket and the reservation was given back: the in-memory row
    holds no order again and is filed REJECTED. The exception arm does not
    turn "no order in the journal I read" into "nothing was sent" when that
    journal is not the one the intent started with - it withholds the flag, and
    the durable claim, which it no longer touches, stays CLAIMED."""
    with processes(held) as (d, restart):
        await d.books_are_read()
        attempts = _the_send(d, 'a closed socket refuses it')
        with d.storage(NO_EXIT_RESERVATION):
            result = await _ask(d, 'simple', action, quantity)

        assert attempts == [(action, float(quantity))]
        assert not result.is_success() and not getattr(result, 'not_submitted', False)
        assert result.error.startswith(f'REJECTED: intent {INTENT}: '), result.error
        durable, memory = _rows(d)
        assert memory == ('REJECTED', []) and d.in_memory() == [], 'the reservation was given back'
        assert durable == ('CLAIMED', [])

        d = restart()
        await d.books_are_read()
        again = await _ask(d, 'simple', action, quantity)
        assert d.sent() == [] and not again.is_success() and not getattr(again, 'not_submitted', False)


@pytest.mark.asyncio
@pytest.mark.parametrize('broker', ['no receipt', 'a closed socket refuses it'])
async def test_a_refusal_on_a_healthy_journal_still_says_what_it_said(broker):
    """The arm on a healthy journal, where the journal in force IS the one the
    intent started with: a send that may be out is UNKNOWN with its order in
    the DURABLE row; a send a closed socket refused reserved nothing in the
    end and is stated as never sent."""
    with processes(100) as (d, _restart):
        await d.books_are_read()
        _the_send(d, broker)
        result = await _ask(d, 'simple', 'SELL', 40)

        durable = d.server.server_order_journal().get(INTENT)
        assert d.memory is None
        if broker == 'no receipt':
            assert result.error.startswith(f'UNKNOWN: intent {INTENT}: ') and result.not_submitted is False
            assert (durable['status'], durable['orders']) == ('UNKNOWN', [{'orderId': 1, 'clientId': CLIENT_ID}])
        else:
            assert result.error.startswith(f'REJECTED: intent {INTENT}: ') and result.not_submitted is True
            assert (durable['status'], durable['orders']) == ('REJECTED', [])
