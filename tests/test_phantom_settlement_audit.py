"""Absence as evidence: the one automatic release of reserved shares.

A reservation is retired by exact broker evidence. There is one exception: a
claim under THIS client id, reserved in the CURRENT IB session after this
process's broker replay completed, that neither the lifecycle tracker nor
ib_async has ever seen and that is at least 30 seconds old. Had the send
reached IB, this session would have heard of it; so the send did not happen
and its shares are released, with an audit row saying so
(``Trader._is_unobserved_own_session_send``).

Releasing shares on a wrong "it never happened" lets a second close go out
beside an order that is working, so each condition of the rule carries weight
on its own. The existing tests give most conditions one example each and read
the wall clock. Here the clock is injected (the runtime's and the journal's
``time.time()``), every condition is broken alone against the same baseline,
both boundaries are pinned to the instant, and the two failure branches of the
audit write are executed for the first time.

The last part pins the journals' half of the bargain: a retirement without
broker evidence needs a reason, and in the durable journal the settled bit and
its audit row are one write (a real SQLite failure is injected between them).
"""
import datetime as dt
import sqlite3
import time
from decimal import Decimal

import pytest
from ib_async import Order, OrderStatus, Trade

import trader.data.server_order_journal as journal_module
from review.test_review_order_contract import _coordinated_trader, _stock
from test_server_reduction_reservations import terminal, uncertain_stop
from trader.data.server_order_journal import EmergencyOrderJournal, ServerOrderJournal
from trader.trading import trading_runtime

T0 = 1_800_000_000.0        # an arbitrary instant: nothing below reads the wall clock
GRACE = 30.0                # the documented age; deliberately not read from the code
CLIENT_ID = 7


class _Clock:
    """Stands in for the ``time`` module where the runtime and the journal
    ask what time it is. Everything else (monotonic, sleep) is the real one."""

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
    server = _coordinated_trader(tmp_path, held=40)
    # status() reads these; the review fixture does not set them.
    server._ib_upstream_connected = True
    server._ib_upstream_error = ''
    server.data = None
    yield server
    server.order_tracker.close(timeout=1)
    journal = getattr(server, '_server_order_journal', None)
    if journal is not None:
        journal.journal.close()


async def _send_that_never_arrived(server, clock, age=GRACE):
    """The baseline every test starts from: a protective SELL 40 reserved at
    T0, ten seconds after the replay completed, whose send reported nothing;
    then ``age`` seconds pass. With age >= 30 it meets every condition."""
    server._execution_replay_completed_epoch = clock.now - 10
    server.client.ib.trades = lambda: []            # ib_async has no Trade for it
    sent = await uncertain_stop(server)
    row, = server.server_order_journal().reservations(server.ib_account)
    assert row['reserved_at'] == T0
    clock.now += age
    return sent


def _close(server, intent='independent-close'):
    return server.place_expressive_order(
        _stock(), 'SELL', 40, {'order_type': 'LIMIT', 'limit_price': 9.5}, client_intent_id=intent)


def _stamp(server, **columns):
    assignments = ','.join(f'{name}=?' for name in columns)
    with server.server_order_journal().journal.transaction() as conn:
        conn.execute(f'UPDATE server_order_reservations SET {assignments} WHERE intent_id=?',
                     (*columns.values(), 'uncertain-stop'))


def _raising(error):
    def fail(*args, **kwargs):
        raise error
    return fail


# ---------------------------------------------------------------------------
# The rule holds: released, with its reason
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_send_that_never_arrived_is_released_with_a_record_of_why(server, clock):
    sent = await _send_that_never_arrived(server, clock)
    journal = server.server_order_journal()

    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0

    audit, = journal.settlements(server.ib_account)
    assert (audit['intent_id'], audit['client_id'], audit['order_id']) == ('uncertain-stop', CLIENT_ID, sent.orderId)
    assert audit['account'] == server.ib_account and audit['actor'] == 'trader_service:automatic'
    assert audit['reason'].strip() and audit['settled_at'] == T0 + GRACE
    assert audit['evidence'] == dict(rule='phantom-own-session', reserved_at=T0, replay_completed_epoch=T0 - 10,
                                     client_id=CLIENT_ID, boot_id=trading_runtime._BOOT_ID)
    assert journal.reservations(server.ib_account) == []
    settled, = journal.list_reservations(server.ib_account, include_settled=True)
    assert settled['settled'] == 1 and settled['quantity'] == 40, 'the claim itself is kept, marked settled'
    # Released once: a second evaluation finds nothing to retire and writes nothing.
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
    assert len(journal.settlements(server.ib_account)) == 1
    result = await _close(server)
    assert result.is_success(), result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('age,released', [(GRACE - 0.001, False), (GRACE, True), (GRACE + 0.001, True)])
async def test_the_grace_period_is_thirty_seconds_to_the_instant(server, clock, age, released):
    """Younger than that and the order-status callback may still be in flight."""
    await _send_that_never_arrived(server, clock, age=age)

    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == (0 if released else 40)
    assert len(server.server_order_journal().settlements(server.ib_account)) == (1 if released else 0)


@pytest.mark.asyncio
@pytest.mark.parametrize('replay_completed,released', [(T0 - 0.001, True), (T0, True), (T0 + 0.001, False)])
async def test_only_a_claim_made_after_the_replay_completed_can_be_released(server, clock, replay_completed, released):
    """A claim that predates the replay belongs to IB's bounded history, where
    silence proves nothing."""
    await _send_that_never_arrived(server, clock)
    server._execution_replay_completed_epoch = replay_completed

    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == (0 if released else 40)
    assert len(server.server_order_journal().settlements(server.ib_account)) == (1 if released else 0)


# ---------------------------------------------------------------------------
# Each condition, broken alone
# ---------------------------------------------------------------------------

def _seen_by_ib_async(server, sent):
    server.client.ib.trades = lambda: [Trade(_stock(), Order(orderId=sent.orderId, clientId=CLIENT_ID),
                                             OrderStatus(orderId=sent.orderId, status='PendingSubmit'))]


def _tracker_row(server, sent, **order_fields):
    """What the broker reported for some order, as the tracker receives it."""
    fields = dict(orderId=sent.orderId, clientId=CLIENT_ID, permId=1717, action='SELL', totalQuantity=40,
                  orderType='STP', auxPrice=8, account=server.ib_account,
                  orderRef='server_capacity|mmr:uncertain-stop')
    fields.update(order_fields)
    order = Order(**fields)
    server.order_tracker.on_trade(Trade(_stock(), order, OrderStatus(
        orderId=order.orderId, permId=order.permId, status='Submitted', filled=0, remaining=40)))


BROKEN = {
    'ib-async-handed-the-order-to-placeOrder': _seen_by_ib_async,
    'the-session-trades-cannot-be-read': lambda server, sent: setattr(
        server.client.ib, 'trades', _raising(ConnectionError('not connected'))),
    'the-session-has-no-trade-list': lambda server, sent: delattr(server.client.ib, 'trades'),
    'reserved-under-another-client-id': lambda server, sent: _stamp(server, client_id=CLIENT_ID + 1),
    'the-broker-replay-is-pending': lambda server, sent: server.order_tracker.begin_replay(),
    'the-execution-history-was-not-replayed': lambda server, sent: setattr(server, '_execution_history_ready', False),
    'the-socket-is-down': lambda server, sent: setattr(server.client.ib, 'isConnected', lambda: False),
    'no-replay-has-completed': lambda server, sent: setattr(server, '_execution_replay_completed_epoch', None),
    'the-replay-instant-is-not-a-number': lambda server, sent: setattr(
        server, '_execution_replay_completed_epoch', float('nan')),
    'the-replay-instant-is-a-flag': lambda server, sent: setattr(server, '_execution_replay_completed_epoch', True),
    'the-claim-has-no-timestamp': lambda server, sent: _stamp(server, reserved_at=None),
    'the-claim-timestamp-is-zero': lambda server, sent: _stamp(server, reserved_at=0),
    'the-claim-timestamp-is-negative': lambda server, sent: _stamp(server, reserved_at=-T0),
    'the-claim-timestamp-is-infinite': lambda server, sent: _stamp(server, reserved_at=float('inf')),
    # A zero timestamp is "none", whatever it is compared with.
    'the-claim-timestamp-is-zero-and-not-before-the-replay-instant': lambda server, sent: (
        _stamp(server, reserved_at=0), setattr(server, '_execution_replay_completed_epoch', -1.0)),
    # The broker HAS reported an order that may be this one. Whether it is
    # cannot be decided, and that is exactly when absence is not evidence.
    'the-tracker-saw-this-order-id-under-another-reference': lambda server, sent: _tracker_row(
        server, sent, orderRef='someone_else|mmr:another-request'),
    'the-tracker-saw-this-order-id-with-no-reference': lambda server, sent: _tracker_row(
        server, sent, orderRef='server_capacity'),
    'the-tracker-saw-this-reference-under-another-client': lambda server, sent: _tracker_row(
        server, sent, clientId=99),
    'the-tracker-saw-this-reference-with-no-order-id-from-another-client': lambda server, sent: _tracker_row(
        server, sent, orderId=0, clientId=99),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('why', sorted(BROKEN))
async def test_one_unmet_condition_keeps_the_shares_reserved(server, clock, why):
    sent = await _send_that_never_arrived(server, clock, age=GRACE + 60)
    BROKEN[why](server, sent)
    journal = server.server_order_journal()

    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40
    assert journal.settlements(server.ib_account) == []
    assert [row['settled'] for row in journal.list_reservations(None, include_settled=True)] == [0]
    result = await _close(server)
    assert not result.is_success() and not server.placed, 'a second SELL 40 went out against 40 held'


@pytest.mark.asyncio
async def test_a_claim_the_tracker_has_matched_is_decided_by_that_evidence_not_by_silence(server, clock):
    """Control for the tracker-row cases above: the SAME row under the right
    reference and client is broker evidence, and it says the order is working."""
    sent = await _send_that_never_arrived(server, clock, age=GRACE + 60)
    _tracker_row(server, sent)

    listed, = await server.list_order_reservations()
    assert listed['observation']['status'] == 'Submitted'
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40
    assert server.server_order_journal().settlements(server.ib_account) == []


@pytest.mark.asyncio
async def test_a_claim_with_no_scope_of_its_own_reserves_what_its_one_broker_row_says(server, clock):
    """A claim migrated from before scopes existed knows only its physical
    identity. While exactly one broker row carries that identity, the row
    supplies the instrument, side and size it reserves - and nothing releases
    it short of that row's final evidence."""
    sent = await _send_that_never_arrived(server, clock, age=GRACE + 60)
    _stamp(server, conid=None, action=None, quantity=None, is_exit=None, broker_reference=None, reserved_at=None)
    _tracker_row(server, sent, orderRef='server_capacity')        # an old orderRef carries no intent id
    journal = server.server_order_journal()

    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40
    assert await server.unobserved_reduction_quantity(_stock(), 'BUY') == 0
    listed, = await server.list_order_reservations()
    assert (listed['conid'], listed['action'], listed['quantity'], listed['blocking']) == (
        _stock().conId, 'SELL', 40, True)
    assert journal.settlements(server.ib_account) == [] and len(journal.reservations(server.ib_account)) == 1
    result = await _close(server)
    assert not result.is_success() and not server.placed


@pytest.mark.asyncio
async def test_terminal_broker_evidence_retires_the_claim_without_an_audit_row(server, clock):
    """The other way out, for contrast: exact broker evidence needs no reason."""
    sent = await _send_that_never_arrived(server, clock, age=1)
    terminal(server, sent)

    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
    journal = server.server_order_journal()
    assert journal.reservations(server.ib_account) == []
    assert journal.settlements(server.ib_account) == []


@pytest.mark.asyncio
async def test_broker_evidence_releases_the_shares_even_while_the_settled_bit_cannot_be_written(
        server, clock, monkeypatch):
    """The asymmetry with a phantom is deliberate: here the release rests on
    the broker's own statement, which can be read again; the journal's bit is
    only bookkeeping and is written by the next evaluation that can."""
    sent = await _send_that_never_arrived(server, clock, age=1)
    terminal(server, sent)
    journal = server.server_order_journal()

    with monkeypatch.context() as patch:
        patch.setattr(journal, 'settle_reservations', _raising(OSError('database is locked')))
        assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0

    assert [row['settled'] for row in journal.reservations(server.ib_account)] == [0]
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
    assert journal.reservations(server.ib_account) == []
    assert journal.settlements(server.ib_account) == [], 'evidence-based retirements need no audit row'


# ---------------------------------------------------------------------------
# The record cannot be written
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('failure', [OSError('database or disk is full'),
                                     sqlite3.OperationalError('database is locked')],
                         ids=['disk-full', 'locked'])
async def test_a_release_that_cannot_be_recorded_is_not_made(server, clock, monkeypatch, failure):
    """No audit row, no retirement: the claim stays on the books - in the
    journal and in the process's own census, which is what answers while the
    journal cannot be read - and is retired by the next evaluation that can
    write, once."""
    await _send_that_never_arrived(server, clock)
    journal = server.server_order_journal()

    with monkeypatch.context() as patch:
        patch.setattr(journal, 'record_settlement', _raising(failure))
        await server.unobserved_reduction_quantity(_stock(), 'SELL')

    assert journal.settlements(server.ib_account) == []
    assert [(row['intent_id'], row['settled']) for row in journal.reservations(server.ib_account)] == [
        ('uncertain-stop', 0)]
    assert server.status()['unsettled_reservations'] == 1
    with monkeypatch.context() as patch:
        patch.setattr(journal, 'reservations', _raising(OSError('read unavailable')))
        census = await server.list_order_reservations()
    assert [(row['intent_id'], row['settled']) for row in census] == [('uncertain-stop', False)], (
        'the census dropped a claim whose retirement was never recorded')

    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
    audit, = journal.settlements(server.ib_account)
    assert audit['evidence']['rule'] == 'phantom-own-session'
    assert journal.reservations(server.ib_account) == []


@pytest.mark.asyncio
async def test_nothing_is_released_while_the_journal_cannot_be_reached(server, clock, monkeypatch):
    """The census answers the capacity question during a journal outage. It
    cannot write an audit row, so it must not retire the claim either."""
    await _send_that_never_arrived(server, clock, age=1)
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40        # the census is complete
    clock.now += GRACE
    journal = server.server_order_journal()

    with monkeypatch.context() as patch:
        patch.setattr(server, 'server_order_journal', _raising(OSError('sidecar unavailable')))
        await server.unobserved_reduction_quantity(_stock(), 'SELL')
        census = await server.list_order_reservations()

    assert [(row['intent_id'], row['settled']) for row in census] == [('uncertain-stop', False)]
    assert journal.settlements(server.ib_account) == []
    assert [row['settled'] for row in journal.reservations(server.ib_account)] == [0]
    # With the journal back the retirement is made and recorded.
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 0
    assert len(journal.settlements(server.ib_account)) == 1


@pytest.mark.xfail(strict=True, reason=(
    'BUG-38: a claim classified as a phantom is left out of the capacity sum before its audit row is '
    'attempted, so a failed (or impossible) audit write still releases its shares for that evaluation'))
@pytest.mark.asyncio
@pytest.mark.parametrize('outage', ['the-audit-write-fails', 'the-journal-cannot-be-reached'])
async def test_shares_are_never_released_without_the_record(server, clock, monkeypatch, outage):
    """"Retired DURABLY with its reason, or not at all": while the reason
    cannot be written the 40 shares are still spoken for, on that same
    evaluation, and a close of the same shares waits. The operator's own
    attested settlement is a different act and is taken in memory in this
    situation (test_settlement_is_taken_in_memory_when_it_cannot_be_made_durable)."""
    await _send_that_never_arrived(server, clock, age=1)
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40
    clock.now += GRACE
    journal = server.server_order_journal()
    if outage == 'the-audit-write-fails':
        monkeypatch.setattr(journal, 'record_settlement', _raising(OSError('database is locked')))
    else:
        monkeypatch.setattr(server, 'server_order_journal', _raising(OSError('sidecar unavailable')))

    reserved = await server.unobserved_reduction_quantity(_stock(), 'SELL')
    close = await _close(server)

    assert journal.settlements(server.ib_account) == []
    assert reserved == 40, f'{40 - reserved:g} shares were released with no record of why'
    assert not close.is_success() and not server.placed, 'a second SELL 40 went out against 40 held'


# ---------------------------------------------------------------------------
# The journals' half: how a reservation is retired
# ---------------------------------------------------------------------------

SCOPE = dict(conid=100, action='SELL', quantity=40, is_exit=True)


@pytest.fixture(params=['durable', 'in-memory'])
def journal(request, tmp_path, clock):
    if request.param == 'in-memory':
        made = EmergencyOrderJournal()
    else:
        made = ServerOrderJournal(str(tmp_path / 'retirements.duckdb'))
    made.claim('the-intent', 'payload', 'DU_FAKE')
    made.reserve_order('the-intent', 17, CLIENT_ID, **SCOPE)
    made.reserve_order('the-intent', 18, CLIENT_ID, **dict(SCOPE, quantity=15))
    yield made
    if request.param == 'durable':
        made.journal.close()


def _books(journal):
    return {row['order_id']: row['settled'] for row in journal.list_reservations('DU_FAKE', include_settled=True)}


def test_broker_evidence_settles_exactly_the_orders_it_names(journal):
    journal.settle_reservations([('the-intent', CLIENT_ID, 17), ('the-intent', CLIENT_ID, 99),
                                 ('another-intent', CLIENT_ID, 18), ('the-intent', CLIENT_ID + 1, 18)])

    assert [row['order_id'] for row in journal.reservations('DU_FAKE')] == [18], 'only unsettled orders reserve'
    assert _books(journal) == {17: 1, 18: 0}, 'a settled claim is kept, not deleted'
    assert [(leg['clientId'], leg['orderId']) for leg in journal.get('the-intent')['orders']] == [
        (CLIENT_ID, 17), (CLIENT_ID, 18)]
    journal.settle_reservations([])
    assert _books(journal) == {17: 1, 18: 0}


@pytest.mark.parametrize('reason', ['', '   ', '\n\t', None, 7])
def test_no_reservation_is_retired_without_broker_evidence_and_without_a_reason(journal, reason):
    with pytest.raises(ValueError, match='^reservation settlement requires a non-empty reason$'):
        journal.record_settlement('the-intent', CLIENT_ID, 17, account='DU_FAKE', reason=reason, actor='operator')

    assert _books(journal) == {17: 0, 18: 0}
    if isinstance(journal, ServerOrderJournal):
        assert journal.settlements() == []


def test_a_retirement_with_a_reason_carries_it(journal, clock):
    clock.now = T0 + 5

    record = journal.record_settlement('the-intent', CLIENT_ID, 17, account='DU_FAKE', actor='operator',
                                       reason='  the broker confirms it never received this order \n',
                                       evidence={'rule': 'operator', 'reserved_at': T0})

    assert record == dict(intent_id='the-intent', client_id=CLIENT_ID, order_id=17, account='DU_FAKE',
                          reason='the broker confirms it never received this order', actor='operator',
                          evidence={'rule': 'operator', 'reserved_at': T0}, settled_at=T0 + 5)
    assert _books(journal) == {17: 1, 18: 0}
    if isinstance(journal, ServerOrderJournal):
        assert journal.settlements() == [record] == journal.settlements('DU_FAKE')
        assert journal.settlements('DU_OTHER') == []
        # A second retirement is a second record, oldest first.
        clock.now = T0 + 9
        later = journal.record_settlement('the-intent', CLIENT_ID, 18, account='DU_FAKE', actor='operator',
                                          reason='likewise')
        assert later['evidence'] == {} and journal.settlements() == [record, later]


def test_a_plain_listing_leaves_out_what_has_been_retired(journal):
    """``list_reservations(account)`` with nothing else said is the capacity
    view; a retired reservation is listed only when it is asked for."""
    journal.settle_reservations([('the-intent', CLIENT_ID, 17)])

    assert [row['order_id'] for row in journal.list_reservations('DU_FAKE')] == [18]
    assert sorted(row['order_id'] for row in journal.list_reservations('DU_FAKE', True)) == [17, 18]


def test_evidence_json_has_no_form_for_is_recorded_as_text_and_the_retirement_stands(tmp_path, clock):
    """A retirement is not lost over the shape of its evidence: a value JSON
    cannot represent (an instant; a Decimal, which is how ib_async 3 reports a
    quantity) is stored as its text. The stored form is canonical, keys in
    order, so the same evidence reads the same however it was assembled."""
    journal = ServerOrderJournal(str(tmp_path / 'evidence.duckdb'))
    try:
        journal.claim('the-intent', 'payload', 'DU_FAKE')
        journal.reserve_order('the-intent', 17, CLIENT_ID, **SCOPE)
        seen = dt.datetime(2026, 12, 9, 15, 0, tzinfo=dt.timezone.utc)

        journal.record_settlement('the-intent', CLIENT_ID, 17, account='DU_FAKE', actor='operator',
                                  reason='never reached the broker',
                                  evidence={'seen': seen, 'rule': 'operator', 'quantity': Decimal('40')})

        assert _books(journal) == {17: 1}
        [stored] = journal.settlements()
        assert stored['evidence'] == {'quantity': '40', 'rule': 'operator', 'seen': '2026-12-09 15:00:00+00:00'}
        assert list(stored['evidence']) == ['quantity', 'rule', 'seen']
    finally:
        journal.journal.close()


def test_the_settled_bit_and_its_audit_row_are_one_write(tmp_path, clock):
    """"A settled reservation can never lack the reason that settled it." The
    audit INSERT is made to fail inside SQLite itself; the settled bit set a
    statement earlier must go with it."""
    journal = ServerOrderJournal(str(tmp_path / 'atomic.duckdb'))
    try:
        journal.claim('the-intent', 'payload', 'DU_FAKE')
        journal.reserve_order('the-intent', 17, CLIENT_ID, **SCOPE)
        with journal.journal.transaction() as conn:
            conn.execute("CREATE TRIGGER audit_storage_fails BEFORE INSERT ON server_reservation_settlements "
                         "BEGIN SELECT RAISE(ABORT, 'disk I/O error'); END")

        with pytest.raises(sqlite3.Error):
            journal.record_settlement('the-intent', CLIENT_ID, 17, account='DU_FAKE', actor='operator',
                                      reason='never reached the broker')

        assert _books(journal) == {17: 0}, 'settled with no record of why'
        assert journal.settlements() == []
        # With storage well again the same retirement goes through, once.
        with journal.journal.transaction() as conn:
            conn.execute('DROP TRIGGER audit_storage_fails')
        journal.record_settlement('the-intent', CLIENT_ID, 17, account='DU_FAKE', actor='operator',
                                  reason='never reached the broker')
        assert _books(journal) == {17: 1} and len(journal.settlements()) == 1
    finally:
        journal.journal.close()
