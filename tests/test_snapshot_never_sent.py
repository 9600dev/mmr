"""The trader states "this claim ended with no reserved order" in a field of its own.

Owner decision 18 (13a): "the snapshot states the proof in its own field".
BUG-85, the trader's half. An order whose reply was lost and which the trader
then refused cleanly leaves the journal's own proof that nothing was sent - a
claim that ended ``REJECTED`` with no reserved order - and nothing a caller can
read says so: ``execution_snapshot.retry_safe`` is true for a ``RETRYABLE``
claim only.

The rules, as the brief numbers them:

  1. ``execution_snapshot(intent_id=...)`` carries ``never_sent`` (bool) and
     ``intent_claim`` (``{'status', 'reserved_orders'}`` or None). ``never_sent``
     is True exactly when the durable journal answered for the intent id, no
     claim row this process can read for it (durable or in-memory) lists a
     reserved order, and the row that answers for the intent (the in-memory
     one if there is one, else the durable one) reads REJECTED or RETRYABLE.
  2. No claim at all, a claim still CLAIMED or SUBMITTING, a claim with any
     reserved order, and a journal that could not be read all give False.
  3. ``retry_safe`` keeps its meaning (RETRYABLE and no order).
  4. The claim is read under the order lock: a placement in flight for the
     intent has ended before the answer is formed.

This file states nothing about what a caller DOES with the field: nothing reads
it yet. The real ``TraderServiceApi``, ``Trader``, chokepoint, coordinator,
lifecycle tracker and both journals; only the broker transport is a fake.
"""
import asyncio

import pytest

from in_memory_journal_world import NO_CLAIM, NO_EXIT_RESERVATION, UNREACHABLE, desk
from test_direct_exit_send_failed_in_memory import processes
from test_intent_replay_rules import (  # noqa: F401 - `servers` is the fixture
    _claim, _deferred_behind_another_owner, _flip_whose_opening_half_is_refused, _no_order_id_to_be_had,
    _open_whose_audit_record_cannot_be_written, _refused_by_the_gate, _send, _send_without_a_receipt, servers)
from trader.common.ib_compat import OrderNotSent
from trader.data.server_order_journal import EmergencyOrderJournal

INTENT = 'the-intent'
PATHS = ['expressive', 'simple', 'standalone']


def _statement(snapshot):
    """(never_sent, intent_claim) - and, wherever it is read, that the two say
    one thing: ``never_sent`` is exactly "a claim is stated, it ended REJECTED
    or RETRYABLE, and it lists no order"."""
    never_sent, claim = snapshot['never_sent'], snapshot['intent_claim']
    assert never_sent is (claim is not None and claim['status'] in ('REJECTED', 'RETRYABLE')
                          and claim['reserved_orders'] == 0)
    return never_sent, claim


def _frames(server):
    """Orders handed to the fake gateway, acknowledged or not. A hand-over that
    ib_async itself refused on a closed socket (``OrderNotSent``) is not one."""
    return server.client.subscribe_place_order.await_count - getattr(server, 'refused_on_a_closed_socket', 0)


# ---------------------------------------------------------------------------
# Rules 1 and 2: every way an intent ends, on the three order paths
# ---------------------------------------------------------------------------

async def _placed(servers, path):
    server = servers(held=100)
    result = await _send(server, path, 'SELL', 40, INTENT)
    assert result.is_success(), result.error
    return server, result


async def _no_receipt(servers, path):
    server = servers(held=100)

    async def no_receipt(contract, order):
        raise ConnectionError('the send did not report back')

    server.client.subscribe_place_order.side_effect = no_receipt
    return server, await _send(server, path, 'SELL', 40, INTENT)


async def _the_end_cannot_be_recorded(servers, path):
    """The order is at the broker; the journal then cannot say how the attempt ended."""
    server = servers(held=100)
    journal = server.server_order_journal()
    read, finish = journal.get, journal.finish

    def unavailable(*args, **kwargs):
        raise OSError('database is locked')

    journal.get = journal.finish = unavailable
    try:
        result = await _send(server, path, 'SELL', 40, INTENT)
    finally:
        journal.get, journal.finish = read, finish
    return server, result


async def _refused_by_a_closed_socket(servers, path):
    """ib_async refuses the hand-over on a socket that is not connected: the
    reservation is given back and nothing left the process."""
    server = servers(held=100)
    server.refused_on_a_closed_socket = 0

    async def closed(contract, order):
        server.refused_on_a_closed_socket += 1
        raise OrderNotSent('Not connected')

    server.client.subscribe_place_order.side_effect = closed
    return server, await _send(server, path, 'SELL', 40, INTENT)


async def _an_opening_refused_on_the_direct_path(servers, path):
    server = servers(held=0, gate=False)                # no risk gate: an open is refused cleanly
    return server, await _send(server, path, 'BUY', 3, INTENT)


async def _a_stop_that_would_not_reduce(servers, path):
    server = servers(held=0)
    return server, await _send(server, path, 'SELL', 10, INTENT)


async def _deferred_on_the_direct_path(servers, path):
    server = servers(held=100)
    assert (await _send(server, 'standalone', 'SELL', 100, 'their-stop', owner='orb_other')).is_success()
    result = await _send(server, path, 'SELL', 100, INTENT, owner='global')
    assert 'DEFERRED' in result.error
    server.client.subscribe_place_order.reset_mock()    # only what THIS intent hands over is counted
    return server, result


def _fixed(scenario):
    """A scenario of tests/test_intent_replay_rules.py, which names its own path."""
    async def run(servers, path):
        server, result = await scenario(servers)
        if scenario is _deferred_behind_another_owner:
            server.client.subscribe_place_order.reset_mock()        # the other owner's stop
        return server, result
    return run


# (how it ends, the path, the claim it leaves, never_sent)
ENDINGS = [
    # -- ended with nothing reserved: the statement
    pytest.param(_fixed(_refused_by_the_gate), 'expressive', ('REJECTED', 0), True, id='gate-refusal'),
    pytest.param(_fixed(_deferred_behind_another_owner), 'expressive', ('RETRYABLE', 0), True, id='deferred'),
    pytest.param(_fixed(_no_order_id_to_be_had), 'expressive', ('REJECTED', 0), True, id='no-order-id'),
    pytest.param(_fixed(_open_whose_audit_record_cannot_be_written), 'expressive', ('REJECTED', 0), True,
                 id='audit-unavailable-reservation-released'),
    pytest.param(_an_opening_refused_on_the_direct_path, 'simple', ('REJECTED', 0), True, id='direct-open-refused'),
    pytest.param(_deferred_on_the_direct_path, 'simple', ('RETRYABLE', 0), True, id='direct-exit-deferred'),
    pytest.param(_a_stop_that_would_not_reduce, 'standalone', ('REJECTED', 0), True, id='standalone-refused'),
    *[pytest.param(_refused_by_a_closed_socket, path, ('REJECTED', 0), True, id=f'closed-socket-{path}')
      for path in PATHS],
    # -- an order was reserved: never the statement
    *[pytest.param(_placed, path, ('SUBMITTED', 1), False, id=f'placed-{path}') for path in PATHS],
    *[pytest.param(_no_receipt, path, ('UNKNOWN', 1), False, id=f'no-receipt-{path}') for path in PATHS],
    *[pytest.param(_the_end_cannot_be_recorded, path, ('SUBMITTING', 1), False, id=f'end-unrecorded-{path}')
      for path in PATHS],
    pytest.param(_fixed(_send_without_a_receipt), 'expressive', ('UNKNOWN', 1), False, id='replay-rules-no-receipt'),
    pytest.param(_fixed(_flip_whose_opening_half_is_refused), 'expressive', ('PARTIAL', 1), False,
                 id='reduction-sent-opening-refused'),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('ending,path,claim,never_sent', ENDINGS)
async def test_never_sent_is_stated_for_a_claim_that_ended_with_nothing_reserved_and_for_no_other(
        servers, ending, path, claim, never_sent):
    server, _result = await ending(servers, path)
    assert _claim(server, INTENT) == claim, 'the scenario did not end as its row says'

    snapshot = await server.execution_snapshot(intent_id=INTENT)

    assert _statement(snapshot) == (never_sent, {'status': claim[0], 'reserved_orders': claim[1]})
    # The table again, from the journal row alone ...
    assert snapshot['never_sent'] is (claim[0] in ('REJECTED', 'RETRYABLE') and claim[1] == 0)
    # ... and from the wire: never said of an intent whose order was handed over.
    assert _frames(server) == (0 if never_sent else 1)
    if _frames(server):
        assert snapshot['never_sent'] is False


@pytest.mark.asyncio
async def test_a_clean_refusal_is_stated_although_it_is_not_retry_safe(servers):
    """BUG-85, the trader's half: REJECTED with nothing reserved. ``retry_safe``
    is - and stays - False for it; the proof now has a field of its own."""
    server, result = await _refused_by_the_gate(servers)
    assert result.not_submitted is True and server.placed == []

    snapshot = await server.execution_snapshot(intent_id=INTENT)

    assert snapshot['retry_safe'] is False
    assert snapshot['never_sent'] is True
    assert snapshot['intent_claim'] == {'status': 'REJECTED', 'reserved_orders': 0}
    assert snapshot['orders'] == []


@pytest.mark.asyncio
async def test_a_claim_with_no_order_that_no_placement_finished_is_not_stated(servers):
    """CLAIMED with nothing reserved: a placement that never ended (its task
    was cancelled, its process died). Unproven - and it stays unproven."""
    server = servers(held=100)
    assert server.server_order_journal().claim(INTENT, 'payload', server.ib_account) is True

    snapshot = await server.execution_snapshot(intent_id=INTENT)

    assert _statement(snapshot) == (False, {'status': 'CLAIMED', 'reserved_orders': 0})
    assert snapshot['retry_safe'] is False


# ---------------------------------------------------------------------------
# Rule 2: "the trader shows nothing for it" is never the statement
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_no_claim_at_all_is_not_stated_as_never_sent(servers):
    """The request never arrived - or has not arrived yet."""
    server = servers(held=100)

    snapshot = await server.execution_snapshot(intent_id='nobody-asked')

    assert _statement(snapshot) == (False, None)
    assert snapshot['retry_safe'] is False and snapshot['orders'] == []


@pytest.mark.asyncio
async def test_a_snapshot_that_names_no_intent_states_nothing(servers):
    server, _result = await _refused_by_the_gate(servers)

    snapshot = await server.execution_snapshot()

    assert _statement(snapshot) == (False, None)


@pytest.mark.asyncio
@pytest.mark.parametrize('claimed_as', ['REJECTED', 'RETRYABLE'])
async def test_a_journal_that_cannot_be_read_is_not_stated_as_never_sent(claimed_as):
    """The claim ended with nothing reserved, and the journal that says so
    cannot be asked: the answer is "not proven", and it is the proof again
    once the journal answers."""
    with desk({100: 100} if claimed_as == 'RETRYABLE' else {100: 0}) as d:
        await d.books_are_read()
        if claimed_as == 'RETRYABLE':
            d.foreign_working_stop(100)
            result = await d.expressive('SELL', 100, INTENT)
        else:
            result = await d.standalone('SELL', 10, 'STP', INTENT, aux_price=8.0)
        assert not result.is_success() and d.sent() == []
        assert _claim(d.server, INTENT) == (claimed_as, 0)

        with d.storage(UNREACHABLE):
            unreadable = await d.server.execution_snapshot(intent_id=INTENT)
        readable = await d.server.execution_snapshot(intent_id=INTENT)

        assert _statement(unreadable) == (False, None)
        assert unreadable['retry_safe'] is False and unreadable['journal_healthy'] is False
        assert _statement(readable) == (True, {'status': claimed_as, 'reserved_orders': 0})


# ---------------------------------------------------------------------------
# Rule 1: both rows are read
# ---------------------------------------------------------------------------

def _the_send(d, how):
    place = d.server.client.subscribe_place_order.side_effect

    async def send(contract, order):
        if how == 'no receipt':
            raise ConnectionError('socket dropped during the send')
        if how == 'a closed socket refuses it':
            raise OrderNotSent('Not connected')
        return await place(contract, order)

    d.server.client.subscribe_place_order.side_effect = send


def _rows(d, intent=INTENT):
    durable = d.server.server_order_journal().get(intent)
    memory = d.memory.get(intent) if d.memory is not None else None
    return (None if durable is None else (durable['status'], len(durable['orders'])),
            None if memory is None else (memory['status'], len(memory['orders'])))


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_exit_reserved_only_in_memory_whose_send_did_not_report_back_is_not_stated(path):
    """Decision 71's state: the durable claim reads CLAIMED with no order, the
    order is on the in-memory row. Not the statement in the process that sent
    it - and not after a restart, where only the durable claim is left."""
    with processes(100) as (d, restart):
        await d.books_are_read()
        _the_send(d, 'no receipt')
        with d.storage(NO_EXIT_RESERVATION):
            if path == 'standalone':
                await d.standalone('SELL', 40, 'STP', INTENT, owner='global', aux_price=8.0)
            else:
                await d.ask(path, 'SELL', 40, INTENT, owner='global')
        assert _rows(d) == (('CLAIMED', 0), ('UNKNOWN', 1))

        snapshot = await d.server.execution_snapshot(intent_id=INTENT)
        assert _statement(snapshot) == (False, {'status': 'UNKNOWN', 'reserved_orders': 1})
        assert snapshot['retry_safe'] is False

        d = restart()
        later = await d.server.execution_snapshot(intent_id=INTENT)
        assert _statement(later) == (False, {'status': 'CLAIMED', 'reserved_orders': 0})
        assert later['retry_safe'] is False


@pytest.mark.asyncio
async def test_an_exit_given_back_from_memory_is_stated_by_the_process_that_holds_the_row_and_by_no_other():
    """The reservation went to memory, a closed socket refused the hand-over
    and the reservation was given back: the in-memory row answers, REJECTED
    with nothing reserved, beside a durable claim with nothing reserved. The
    process that holds that row can say so. The next one reads a durable
    claim nobody finished, and cannot."""
    with processes(100) as (d, restart):
        await d.books_are_read()
        _the_send(d, 'a closed socket refuses it')
        with d.storage(NO_EXIT_RESERVATION):
            await d.simple('SELL', 40, INTENT, owner='global')
        assert _rows(d) == (('CLAIMED', 0), ('REJECTED', 0)) and d.sent() == []

        snapshot = await d.server.execution_snapshot(intent_id=INTENT)
        assert _statement(snapshot) == (True, {'status': 'REJECTED', 'reserved_orders': 0})

        with d.storage(UNREACHABLE):
            unreadable = await d.server.execution_snapshot(intent_id=INTENT)
        assert _statement(unreadable) == (False, None), (
            'the durable row was not read: what it holds for the intent is not known, and half a claim is not stated')

        d = restart()
        later = await d.server.execution_snapshot(intent_id=INTENT)
        assert _statement(later) == (False, {'status': 'CLAIMED', 'reserved_orders': 0})


@pytest.mark.asyncio
async def test_a_durable_row_that_cannot_be_counted_leaves_the_statement_unmade_and_the_snapshot_answered():
    """The durable row is now read beside an in-memory one. If what it holds
    cannot be counted, the snapshot - which a close's resume reads - still
    answers, with ``retry_safe`` as it was, and the statement is not made."""
    with desk({100: 100}) as d:
        await d.books_are_read()
        d.foreign_working_stop(100)
        with d.storage(NO_CLAIM):
            await d.expressive('SELL', 100, INTENT)
        assert _rows(d) == (None, ('RETRYABLE', 0))
        journal = d.server.server_order_journal()
        journal.get = lambda intent: {'status': 'CLAIMED', 'orders': None, 'account': d.server.ib_account}
        try:
            snapshot = await d.server.execution_snapshot(intent_id=INTENT)
        finally:
            del journal.get

        assert snapshot['retry_safe'] is True
        assert _statement(snapshot) == (False, None)


@pytest.mark.asyncio
async def test_an_in_memory_row_with_no_order_does_not_speak_for_a_durable_row_that_holds_one(servers):
    """The in-memory row answers for the intent (its status is the one
    reported, and ``retry_safe`` reads it alone, as it always did) - but a
    reserved order on the durable row is an order of this intent. The rows are
    put there directly: the state is a later leg's reservation falling back to
    memory after an earlier leg was reserved durably."""
    server = servers(held=100)
    assert (await _send(server, 'expressive', 'SELL', 40, INTENT)).is_success()
    assert _claim(server, INTENT) == ('SUBMITTED', 1)
    memory = server._emergency_order_journal = EmergencyOrderJournal()
    memory.claim(INTENT, 'durable-reservation-failed', server.ib_account)
    memory.finish(INTENT, 'RETRYABLE', 'DEFERRED: the later leg was not placed')

    snapshot = await server.execution_snapshot(intent_id=INTENT)

    assert _statement(snapshot) == (False, {'status': 'RETRYABLE', 'reserved_orders': 1})
    assert snapshot['retry_safe'] is True, 'retry_safe is what it was: the answering row alone'


@pytest.mark.asyncio
async def test_the_orders_of_both_rows_are_counted_once_each(servers):
    server = servers(held=100)
    assert (await _send(server, 'expressive', 'SELL', 40, INTENT)).is_success()
    durable_leg = server.server_order_journal().get(INTENT)['orders'][0]
    memory = server._emergency_order_journal = EmergencyOrderJournal()
    memory.claim(INTENT, 'durable-reservation-failed', server.ib_account)
    memory.reserve_order(INTENT, durable_leg['orderId'], durable_leg['clientId'])       # the same order
    memory.reserve_order(INTENT, durable_leg['orderId'] + 1, durable_leg['clientId'])   # and another

    snapshot = await server.execution_snapshot(intent_id=INTENT)

    assert _statement(snapshot) == (False, {'status': 'SUBMITTING', 'reserved_orders': 2})


# ---------------------------------------------------------------------------
# Rule 3: retry_safe is what it was
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('storage', [NO_CLAIM, UNREACHABLE])
async def test_retry_safe_is_unchanged_for_a_deferred_exit_claimed_in_memory(storage):
    """A close deferred while the journal could not take its claim is claimed
    in memory and ends RETRYABLE there. ``retry_safe`` is True for it, as it
    was, journal readable or not - the resume of a close reads it. ``never_sent``
    is the stricter statement: it is not made while the durable journal, which
    may hold an older claim under the same id, cannot be asked."""
    with desk({100: 100}) as d:
        await d.books_are_read()
        d.foreign_working_stop(100)
        with d.storage(storage):
            result = await d.expressive('SELL', 100, INTENT)
            assert 'DEFERRED' in result.error and d.sent() == []
            assert d.memory.get(INTENT)['status'] == 'RETRYABLE'
            during = await d.server.execution_snapshot(intent_id=INTENT)
        after = await d.server.execution_snapshot(intent_id=INTENT)

        assert during['retry_safe'] is True and after['retry_safe'] is True
        claim = {'status': 'RETRYABLE', 'reserved_orders': 0}
        # NO_CLAIM fails the claim alone: the journal still answers a read.
        assert _statement(during) == ((True, claim) if storage == NO_CLAIM else (False, None))
        assert _statement(after) == (True, claim)


@pytest.mark.asyncio
@pytest.mark.parametrize('ending,path,claim,never_sent', ENDINGS)
async def test_retry_safe_reads_as_it_did_and_implies_the_statement_on_a_readable_journal(
        servers, ending, path, claim, never_sent):
    server, _result = await ending(servers, path)

    snapshot = await server.execution_snapshot(intent_id=INTENT)

    assert snapshot['retry_safe'] is (claim == ('RETRYABLE', 0))
    assert snapshot['never_sent'] or not snapshot['retry_safe']


# ---------------------------------------------------------------------------
# Rule 4: the answer is formed after a placement in flight has ended
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('the_send_ends,claim,never_sent', [
    ('a closed socket refuses it', ('REJECTED', 0), True),
    ('no receipt', ('UNKNOWN', 1), False),
    ('acknowledged', ('SUBMITTED', 1), False),
])
async def test_a_snapshot_asked_while_the_placement_is_in_flight_answers_with_its_final_state(
        the_send_ends, claim, never_sent):
    """The request is at the wire, inside the order lock, when the snapshot is
    asked: the claim reads SUBMITTING with its order. The snapshot waits for
    the placement and states how it ENDED - read mid-flight, a hand-over a
    closed socket then refuses would read "an order is reserved", and one that
    is about to be acknowledged could be read before its order is."""
    with desk({100: 100}) as d:
        await d.books_are_read()
        at_the_wire, release = asyncio.Event(), asyncio.Event()
        place = d.server.client.subscribe_place_order.side_effect

        async def held_at_the_wire(contract, order):
            at_the_wire.set()
            await release.wait()
            if the_send_ends == 'a closed socket refuses it':
                raise OrderNotSent('Not connected')
            if the_send_ends == 'no receipt':
                raise ConnectionError('socket dropped during the send')
            return await place(contract, order)

        d.server.client.subscribe_place_order.side_effect = held_at_the_wire
        placement = asyncio.ensure_future(d.simple('SELL', 40, INTENT, owner='global'))
        await asyncio.wait_for(at_the_wire.wait(), 10)
        assert _rows(d) == (('SUBMITTING', 1), None)

        asked = asyncio.ensure_future(d.server.execution_snapshot(intent_id=INTENT))
        await asyncio.sleep(0.3)
        assert not asked.done(), 'the snapshot answered while the placement held the order lock'

        release.set()
        await placement
        snapshot = await asyncio.wait_for(asked, 10)

        assert _rows(d) == (claim, None)
        assert _statement(snapshot) == (never_sent, {'status': claim[0], 'reserved_orders': claim[1]})


@pytest.mark.asyncio
async def test_a_request_the_trader_has_not_reached_is_not_stated_and_is_stated_truthfully_once_served():
    """The reply was given up on while the request was still queued: no claim.
    Then the trader gets to it and places the order."""
    with desk({100: 100}) as d:
        await d.books_are_read()

        before = await d.server.execution_snapshot(intent_id=INTENT)
        assert _statement(before) == (False, None)

        assert (await d.expressive('SELL', 40, INTENT)).is_success()
        after = await d.server.execution_snapshot(intent_id=INTENT)
        assert _statement(after) == (False, {'status': 'SUBMITTED', 'reserved_orders': 1})
        assert d.sent() == [('SELL', 40.0)]
