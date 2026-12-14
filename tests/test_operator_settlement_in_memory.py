"""The operator's settlement is taken in memory while the journal is down.

Owner decision 17b (2026-12-13): "`reservations settle --attest` accepted in
memory while the journal is down". The server never releases reserved shares
on a claim's absence without writing why (tests/test_phantom_settlement_audit.py,
tests/test_absence_release_needs_its_record.py); the OPERATOR's attested
settlement is a different act and stands although the journal cannot record
it: taken in memory, reported as not durable, left out of every capacity
evaluation of this process, written - once, with its own reason, actor and
instant - by the first reservation read that succeeds, and gone with the
process if that read never comes. Every other refusal of that settlement is
what it was.

Everything here runs the real Trader, coordinator, tracker and SQLite journal
of tests/review/test_review_order_contract.py with the clock injected.
"""
import asyncio
import contextlib
import copy
import logging
import time

import pytest
from ib_async import Order, OrderStatus, Trade

import trader.data.server_order_journal as journal_module
from review.test_review_order_contract import _coordinated_trader, _stock
from test_server_reduction_reservations import uncertain_stop
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading import trading_runtime

T0 = 1_800_000_000.0
GRACE = 30.0
CLIENT_ID = 7
OUTAGES = ['the-audit-write-fails', 'the-journal-cannot-be-reached']
PENDING_NOTE = 'settled by the operator in memory; not yet in the journal'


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
def make_server(tmp_path, clock):
    """Each call is a new trader_service process over the same journal file."""
    servers = []

    def make(held=40):
        server = _coordinated_trader(tmp_path, held=held)
        sequence = iter(range(1 + 100 * len(servers), 100 + 100 * len(servers)))
        server.client.ib.client.getReqId = lambda: next(sequence)
        server.client.ib.trades = lambda: []            # ib_async holds no Trade of its own
        server._ib_upstream_connected = True            # status() reads these
        server._ib_upstream_error = ''
        server.data = None
        servers.append(server)
        return server

    yield make
    for server in servers:
        server.order_tracker.close(timeout=1)
        journal = getattr(server, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()


@pytest.fixture
def server(make_server):
    return make_server()


def _raising(error):
    def fail(*args, **kwargs):
        raise error
    return fail


@contextlib.contextmanager
def _outage(server, kind):
    """The two ways the journal fails to take a record: its audit write
    raises (reads still answer), or it cannot be reached at all (the
    process's own census answers the capacity question)."""
    journal = server.server_order_journal()
    with pytest.MonkeyPatch.context() as patch:
        if kind == 'the-audit-write-fails':
            patch.setattr(journal, 'record_settlement', _raising(OSError('database is locked')))
        else:
            patch.setattr(server, 'server_order_journal', _raising(OSError('sidecar unavailable')))
        yield journal


async def _send_that_never_arrived(server, clock, age=1.0):
    """A protective SELL 40 reserved at T0 whose send reported nothing, in a
    session whose replay had completed before it. At ``age`` < 30 s the
    server's own rule does not apply yet: only the operator can release it.
    One healthy evaluation fills the process's census."""
    server._execution_replay_completed_epoch = clock.now - 10
    sent = await uncertain_stop(server)
    clock.now += age
    if age < GRACE:
        assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40
    return sent


def _close(server, intent='independent-close', quantity=40):
    return server.place_expressive_order(
        _stock(), 'SELL', quantity, {'order_type': 'LIMIT', 'limit_price': 9.5}, client_intent_id=intent)


def _pending(server):
    return dict(server.__dict__.get('_pending_operator_settlements', {}))


# ---------------------------------------------------------------------------
# Rule 2: the operator's settlement is taken in memory
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_settlement_the_journal_records_says_it_is_durable(server, clock):
    sent = await _send_that_never_arrived(server, clock)

    settled = await server.settle_order_reservation('uncertain-stop', CLIENT_ID, sent.orderId, 'IB has no such order')

    assert settled['settled'] is True and settled['durable'] is True
    assert 'journal_error' not in settled['evidence'] and _pending(server) == {}
    assert len(server.server_order_journal().settlements(server.ib_account)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', OUTAGES)
async def test_the_operators_settlement_stands_while_the_journal_cannot_record_it(server, clock, caplog, outage):
    """Accepted; reported as not durable with the journal's own reason; a
    WARNING; the audit event still mirrored; the claim stops reserving in this
    process on every evaluation while the outage lasts, with nothing written;
    and the close it was deferring goes out during the outage."""
    sent = await _send_that_never_arrived(server, clock)
    assert not (await _close(server, 'before-the-act')).is_success(), 'control: the claim defers the close'
    said = 'database is locked' if outage == 'the-audit-write-fails' else 'sidecar unavailable'

    with _outage(server, outage) as journal, caplog.at_level(logging.WARNING):
        taken = await TraderServiceApi(server).settle_order_reservation(
            'uncertain-stop', CLIENT_ID, sent.orderId, '  IB has no such order ')

        assert taken['settled'] is True and taken['durable'] is False, taken
        assert (taken['intent_id'], taken['client_id'], taken['order_id']) == ('uncertain-stop', CLIENT_ID, sent.orderId)
        assert (taken['actor'], taken['reason'], taken['account']) == ('operator', 'IB has no such order', server.ib_account)
        assert said in taken['evidence']['journal_error'] and taken['evidence']['rule'] == 'operator'
        assert taken['observation'] is None and 'error' not in taken
        warning, = [r.getMessage() for r in caplog.records if 'IN MEMORY ONLY' in r.getMessage()]
        assert 'uncertain-stop' in warning and said in warning
        event, = [e for e in server.event_store.events if e.event_type == EventType.RESERVATION_SETTLED]
        assert event.metadata['reason'] == 'IB has no such order' and event.strategy_name == 'operator'
        if outage == 'the-audit-write-fails':
            assert 'database is locked' in server._journal_degraded

        for _ in range(3):
            assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
        assert journal.settlements(server.ib_account) == [], 'nothing can have been written'
        assert server.status()['unsettled_reservations'] == 0
        assert await server.list_order_reservations() == []
        result = await _close(server, 'during-the-outage')
        assert result.is_success(), result.error

    trade, = server.placed
    assert (trade.order.action, trade.order.totalQuantity) == ('SELL', 40)


# ---------------------------------------------------------------------------
# Rule 3: written once, by the first read that succeeds; else gone with the process
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('outage', OUTAGES)
@pytest.mark.parametrize('first_read', ['a capacity evaluation', 'the listing'])
async def test_an_in_memory_settlement_is_written_once_with_its_own_reason_actor_and_instant(
        server, clock, outage, first_read):
    sent = await _send_that_never_arrived(server, clock)
    with _outage(server, outage) as journal:
        taken = await server.settle_order_reservation('uncertain-stop', CLIENT_ID, sent.orderId, 'IB has no such order')
        assert taken['durable'] is False
    acted_at = clock.now
    clock.now += 300

    if first_read == 'the listing':
        listed, = await server.list_order_reservations(include_settled=True)
        assert (listed['settled'], listed['note'], listed['blocking']) == (True, 'settled', False)
    else:
        assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0

    audit, = journal.settlements(server.ib_account)
    assert (audit['intent_id'], audit['client_id'], audit['order_id']) == ('uncertain-stop', CLIENT_ID, sent.orderId)
    assert (audit['actor'], audit['reason'], audit['account']) == ('operator', 'IB has no such order', server.ib_account)
    assert audit['evidence']['recorded_in_memory_at'] == acted_at, 'the instant of the act is kept'
    assert audit['evidence']['rule'] == 'operator' and audit['settled_at'] == acted_at + 300
    assert _pending(server) == {}
    assert journal.reservations(server.ib_account) == []
    for _ in range(2):
        assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
        await server.list_order_reservations(include_settled=True)
    assert len(journal.settlements(server.ib_account)) == 1, 'written twice'


@pytest.mark.asyncio
async def test_a_read_that_succeeds_while_the_record_still_cannot_be_written_keeps_the_claim_out(server, clock):
    """The journal answers reads and refuses the write: the durable row still
    says "unsettled", and the operator's act still holds in this process."""
    sent = await _send_that_never_arrived(server, clock)
    with _outage(server, 'the-audit-write-fails') as journal:
        await server.settle_order_reservation('uncertain-stop', CLIENT_ID, sent.orderId, 'IB has no such order')
        for _ in range(3):
            assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
            assert [row['settled'] for row in journal.reservations(server.ib_account)] == [0]
            assert server.status()['unsettled_reservations'] == 0, 'the census took the claim back'
        assert await server.list_order_reservations() == []
        listed, = await server.list_order_reservations(include_settled=True)
        assert (listed['settled'], listed['note'], listed['blocking']) == (True, PENDING_NOTE, False)
        assert journal.settlements(server.ib_account) == [] and list(_pending(server)) == [
            ('uncertain-stop', CLIENT_ID, sent.orderId)]
        assert (await _close(server)).is_success()


@pytest.mark.asyncio
async def test_the_listing_shows_a_pending_settlement_while_the_journal_cannot_be_reached(server, clock):
    sent = await _send_that_never_arrived(server, clock)
    with _outage(server, 'the-journal-cannot-be-reached'):
        await server.settle_order_reservation('uncertain-stop', CLIENT_ID, sent.orderId, 'IB has no such order')

        listed, = await server.list_order_reservations(include_settled=True)

        assert (listed['intent_id'], listed['order_id'], listed['quantity']) == ('uncertain-stop', sent.orderId, 40)
        assert (listed['settled'], listed['note'], listed['blocking']) == (True, PENDING_NOTE, False)
        assert await server.list_order_reservations() == []


@pytest.mark.asyncio
async def test_two_reads_at_once_write_the_record_once(server, clock):
    sent = await _send_that_never_arrived(server, clock)
    with _outage(server, 'the-audit-write-fails') as journal:
        await server.settle_order_reservation('uncertain-stop', CLIENT_ID, sent.orderId, 'IB has no such order')

    reads = await asyncio.gather(server.unobserved_reduction_quantity(_stock(), 'SELL'),
                                 server.list_order_reservations(include_settled=True),
                                 server.unobserved_reduction_quantity(_stock(), 'SELL'))

    assert reads[0] == reads[2] == 0 and [row['settled'] for row in reads[1]] == [True]
    assert len(journal.settlements(server.ib_account)) == 1


@pytest.mark.asyncio
async def test_a_read_that_began_before_the_settlement_cannot_bring_the_claim_back_through_the_census(server, clock):
    """`list_order_reservations` does not take the order lock. A read that
    began before the operator's in-memory settlement can finish after it and
    put what it read - the claim, still unsettled - back into the process's
    census: its own list of what to hold out was taken before the act. When
    the journal then cannot be reached, the census answers, and the claim the
    operator released must stay out of it."""
    sent = await _send_that_never_arrived(server, clock)
    read_before_the_act = copy.deepcopy(server._server_reservation_cache)
    assert [row['intent_id'] for row in read_before_the_act[1]] == ['uncertain-stop']
    with _outage(server, 'the-audit-write-fails'):
        taken = await server.settle_order_reservation('uncertain-stop', CLIENT_ID, sent.orderId, 'IB has no such order')
    assert taken['settled'] is True and taken['durable'] is False

    server._server_reservation_cache = read_before_the_act          # the late read re-caches what it read

    with _outage(server, 'the-journal-cannot-be-reached'):
        assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
        assert await server.list_order_reservations() == []
        result = await _close(server, 'during-the-outage')
        assert result.is_success(), result.error
    trade, = server.placed
    assert (trade.order.action, trade.order.totalQuantity) == ('SELL', 40)


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', OUTAGES)
async def test_a_restart_before_the_record_is_written_restores_the_reservation(make_server, clock, outage):
    """It never outlives the process without its row."""
    server = make_server()
    sent = await _send_that_never_arrived(server, clock)
    with _outage(server, outage):
        taken = await server.settle_order_reservation('uncertain-stop', CLIENT_ID, sent.orderId, 'IB has no such order')
        assert taken['durable'] is False
        assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0

        restarted = make_server()
        restarted._execution_replay_completed_epoch = clock.now      # a new session: the claim predates its replay

    assert await restarted.unobserved_reduction_quantity(_stock(), 'SELL') == 40
    listed, = await restarted.list_order_reservations()
    assert (listed['intent_id'], listed['settled'], listed['blocking']) == ('uncertain-stop', False, True)
    assert restarted.server_order_journal().settlements(restarted.ib_account) == []
    assert not (await _close(restarted)).is_success() and not restarted.placed


# ---------------------------------------------------------------------------
# Rule 4: every other refusal of the operator's settlement is unchanged
# ---------------------------------------------------------------------------

def _tracker_saw_it(server, sent):
    order = Order(orderId=sent.orderId, clientId=CLIENT_ID, permId=1717, action='SELL', totalQuantity=40,
                  orderType='STP', auxPrice=8, account=server.ib_account,
                  orderRef='server_capacity|mmr:uncertain-stop')
    server.order_tracker.on_trade(Trade(_stock(), order, OrderStatus(
        orderId=order.orderId, permId=order.permId, status='Submitted', filled=0, remaining=40)))


def _ib_async_saw_it(server, sent):
    server.client.ib.trades = lambda: [Trade(_stock(), Order(orderId=sent.orderId, clientId=CLIENT_ID),
                                             OrderStatus(orderId=sent.orderId, status='PendingSubmit'))]


def _a_working_order_carries_the_identity(server, sent):
    order = Order(orderId=sent.orderId, clientId=CLIENT_ID, action='SELL', totalQuantity=40, orderType='STP',
                  auxPrice=8, account=server.ib_account, orderRef='someone_else')
    server.placed.append(Trade(_stock(), order, OrderStatus(orderId=order.orderId, status='Submitted',
                                                            filled=0, remaining=40)))


REFUSALS = {
    'the-broker-view-is-incomplete': (lambda server, sent: server.order_tracker.begin_replay(),
                                      {}, 'broker view incomplete'),
    'a-broker-observation-matches': (_tracker_saw_it, {}, 'broker evidence matches this identity'),
    'ib-async-handed-it-to-placeOrder': (_ib_async_saw_it, {}, 'handed this identity to placeOrder'),
    'a-working-order-matches': (_a_working_order_carries_the_identity, {}, 'a working broker order matches'),
    'no-such-row': (lambda server, sent: None, {'intent_id': 'another-intent'}, 'no unsettled reservation'),
    'no-reason': (lambda server, sent: None, {'reason': '   '}, 'a non-empty reason is required'),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', OUTAGES)
@pytest.mark.parametrize('why', sorted(REFUSALS))
async def test_a_settlement_that_is_refused_for_another_reason_is_not_taken_in_memory(server, clock, why, outage):
    """The journal being down opens no door: the refusal that applies with a
    healthy journal applies, in the same words, without one."""
    arrange, changed, words = REFUSALS[why]
    sent = await _send_that_never_arrived(server, clock)
    arrange(server, sent)
    request = dict(intent_id='uncertain-stop', client_id=CLIENT_ID, order_id=sent.orderId, reason='operator says so')
    request.update(changed)
    healthy = await server.settle_order_reservation(**request)
    assert healthy['settled'] is False and words in healthy['error'], healthy

    with _outage(server, outage) as journal:
        refused = await server.settle_order_reservation(**request)

        assert refused['settled'] is False and 'durable' not in refused
        assert refused['error'] == healthy['error']
        assert _pending(server) == {} and journal.settlements(server.ib_account) == []
        assert [row['settled'] for row in journal.reservations(server.ib_account)] == [0]
        census = await server.list_order_reservations()
        assert [(row['intent_id'], row['settled']) for row in census] == [('uncertain-stop', False)]


# ---------------------------------------------------------------------------
# Never stranded: what the server may not release without its record
# ---------------------------------------------------------------------------

def _legacy_claim(server):
    """A claim migrated from before scopes existed: a physical identity under
    this client id and nothing else."""
    journal = server.server_order_journal()
    journal.claim('legacy', 'old-payload', server.ib_account)
    journal.reserve_order('legacy', 17, CLIENT_ID)
    journal.finish('legacy', 'SUBMITTED')
    return journal


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', OUTAGES)
async def test_the_operator_can_release_a_legacy_claim_during_the_outage(server, clock, outage):
    """Never stranded: what the server may not release without its record, the
    operator's attested act releases for this process."""
    journal = _legacy_claim(server)
    server._execution_history_ready = False
    with pytest.raises(RuntimeError):
        await server.unobserved_reduction_quantity(_stock(), 'SELL')
    server._execution_history_ready = True

    with _outage(server, outage):
        assert not (await _close(server, 'before-the-act')).is_success()
        taken = await server.settle_order_reservation('legacy', CLIENT_ID, 17, 'an order of 2024; IB has nothing')
        assert taken['settled'] is True and taken['durable'] is False
        result = await _close(server, 'during-the-outage')
        assert result.is_success(), result.error

    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
    audit, = journal.settlements(server.ib_account)
    assert (audit['intent_id'], audit['actor']) == ('legacy', 'operator')
