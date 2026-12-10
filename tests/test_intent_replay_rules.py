"""What an intent id is worth: one request, sent at most once.

A caller that is not sure whether its order went out asks again under the same
``client_intent_id``. The server must then never send a second order, and must
tell the caller truthfully which of three things happened the first time:

  * nothing was sent and nothing will be (REJECTED: the stored refusal is
    replayed, word for word);
  * nothing was sent but the reason may pass (RETRYABLE: the same id is
    granted again and the request is evaluated afresh);
  * an order was reserved (anything else): the id is spent for good.

``not_submitted`` on a failed result is the server's statement that the first
case or the second applies. A caller files such a failure as REJECTED; any
other failure is UNKNOWN, which keeps the key reserved and stops a retry. The
flag is therefore safety-critical in one direction (it must never be set once
an order was reserved) and liveness-critical in the other.

Until this file the rules below rested on four examples; relaxing "RETRYABLE
only without a reserved order", allowing REJECTED to be claimed again, deleting
the REJECTED replay, switching intent-id validation off and never setting the
flag all passed every test that reached them.

Part 1 is a table over the journals themselves (the durable one and its
in-memory stand-in); part 2 drives the real ``Trader._run_order_intent``
through the order paths of the review harness.
"""
import asyncio
import datetime as dt
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from ib_async import Stock

from review.test_review_order_contract import _coordinated_trader, _stock
from trader.data.server_order_journal import EmergencyOrderJournal, ServerOrderJournal
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action
from trader.trading.risk_gate import RiskGate, RiskLimits

MARKET = {'order_type': 'MARKET'}
SCOPE = dict(conid=100, action='SELL', quantity=40, is_exit=True)

# Every status an intent can be left in. CLAIMED and SUBMITTING are written by
# the journal itself (claim, reserve); the rest by the placement that finishes.
STATUSES = ('CLAIMED', 'SUBMITTING', 'SUBMITTED', 'UNKNOWN', 'PARTIAL', 'RETRYABLE', 'REJECTED')


# ---------------------------------------------------------------------------
# Part 1: the journals
# ---------------------------------------------------------------------------

@pytest.fixture(params=['durable', 'in-memory'])
def journal(request, tmp_path):
    if request.param == 'in-memory':
        yield EmergencyOrderJournal()
        return
    durable = ServerOrderJournal(str(tmp_path / 'orders.duckdb'))
    yield durable
    durable.journal.close()


def _record(journal, intent):
    row = journal.get(intent)
    return row['status'], [(leg['clientId'], leg['orderId']) for leg in row['orders']], row['error']


@pytest.mark.parametrize('reserved', [False, True], ids=['nothing-reserved', 'order-reserved'])
@pytest.mark.parametrize('status', STATUSES)
def test_an_intent_is_granted_again_only_after_a_retryable_refusal_that_reserved_nothing(journal, status, reserved):
    """The whole table: 7 statuses x {an order was reserved, none was} x both
    journals. Exactly one cell grants the id a second time."""
    assert journal.claim('one-request', 'payload', 'DU_FAKE') is True
    if reserved:
        journal.reserve_order('one-request', 17, 7, **SCOPE)
    journal.finish('one-request', status, 'why it ended')
    before = _record(journal, 'one-request')

    granted = journal.claim('one-request', 'payload', 'DU_FAKE')

    assert granted is (status == 'RETRYABLE' and not reserved)
    if granted:
        assert _record(journal, 'one-request') == ('CLAIMED', [], 'why it ended')
        assert journal.claim('one-request', 'payload', 'DU_FAKE') is False, 'granted once more, not for ever'
    else:
        assert _record(journal, 'one-request') == before, 'a refused claim changes nothing'
        assert journal.claim('one-request', 'payload', 'DU_FAKE') is False


@pytest.mark.parametrize('status,granted', [('RETRYABLE', True), ('REJECTED', False), ('UNKNOWN', False)])
def test_an_order_released_before_the_wire_no_longer_spends_the_intent(journal, status, granted):
    """The one order of this intent was discarded: provably never sent (an
    open whose submission audit could not be written). Only then does a
    retryable refusal leave the id free again."""
    journal.claim('one-request', 'payload', 'DU_FAKE')
    journal.reserve_order('one-request', 17, 7, **SCOPE)
    journal.discard_order('one-request', 17, 7)
    journal.finish('one-request', status, 'not sent')

    assert journal.claim('one-request', 'payload', 'DU_FAKE') is granted
    assert journal.reservations('DU_FAKE') == []


@pytest.mark.parametrize('status', STATUSES)
@pytest.mark.parametrize('other', [dict(fingerprint='another-payload'), dict(account='DU_OTHER')],
                         ids=['another-request', 'another-account'])
def test_an_intent_id_is_never_given_to_another_request_or_account(journal, status, other):
    """Not even while the id is free to be asked again."""
    journal.claim('one-request', 'payload', 'DU_FAKE')
    journal.finish('one-request', status, 'why it ended')
    before = _record(journal, 'one-request')

    with pytest.raises(ValueError, match='^intent ID reused with a different account or payload$'):
        journal.claim('one-request', **dict(dict(fingerprint='payload', account='DU_FAKE'), **other))

    assert _record(journal, 'one-request') == before
    assert journal.get('one-request')['fingerprint'] == 'payload'
    assert journal.get('one-request')['account'] == 'DU_FAKE'


def test_reserving_an_order_spends_a_retryable_intent_at_once(journal):
    """RETRYABLE -> claimed again -> an order reserved: from that moment the
    id is spent, whatever status the second attempt ends in."""
    journal.claim('one-request', 'payload', 'DU_FAKE')
    journal.finish('one-request', 'RETRYABLE', 'DEFERRED: the shares are spoken for')
    assert journal.claim('one-request', 'payload', 'DU_FAKE') is True
    journal.reserve_order('one-request', 17, 7, **SCOPE)
    assert journal.get('one-request')['status'] == 'SUBMITTING'
    for status in STATUSES:
        journal.finish('one-request', status)
        assert journal.claim('one-request', 'payload', 'DU_FAKE') is False, status


def test_an_attempt_that_ended_without_an_error_has_none_recorded(journal):
    """The stored error is what a replay of a refused request hands back. An
    attempt recorded as ended with no error stated must not acquire one."""
    journal.claim('one-request', 'payload', 'DU_FAKE')
    journal.finish('one-request', 'SUBMITTED')

    assert _record(journal, 'one-request') == ('SUBMITTED', [], '')
    assert journal.get('one-request')['outcome'] is None


class _CountingReads:
    """A SQLite connection that notes how many parameters each SELECT it is
    asked to run carries."""

    def __init__(self, connection):
        self._connection, self.reads = connection, []

    def execute(self, sql, parameters=()):
        if sql.lstrip().upper().startswith('SELECT'):
            self.reads.append(len(parameters))
        return self._connection.execute(sql, parameters)

    def __getattr__(self, name):
        return getattr(self._connection, name)


def test_claims_are_read_back_in_bulk_exactly_as_they_were_made(tmp_path):
    """``get_many`` answers "which of these broker order references are
    intents of mine, whose, and since when" for a whole open-order listing at
    once. 1,201 references here, so the read is made in several statements;
    a claim is found wherever it sits in the listing - the first reference,
    the last, and either side of every place the listing is cut."""
    journal = ServerOrderJournal(str(tmp_path / 'orders.duckdb'))
    try:
        # Where the claimed intents sit among 1,201 references. The read is
        # cut after every 500th: 499 | 500 and 999 | 1000 straddle the cuts.
        claimed = {0: 'first', 499: 'before-the-first-cut', 500: 'middle', 999: 'before-the-second-cut',
                   1000: 'after-the-second-cut', 1200: 'last'}
        strangers = iter([f'not-an-intent-{index}' for index in range(1201 - len(claimed))])
        asked = [claimed.get(index) or next(strangers) for index in range(1201)] + ['first']
        assert len(asked) == 1202 and len(set(asked)) == 1201
        for intent in claimed.values():
            journal.claim(intent, 'payload', 'DU_OTHER' if intent == 'middle' else 'DU_FAKE')
        journal.reserve_order('middle', 17, 7, **SCOPE)
        journal.reserve_order('middle', 18, 8, **dict(SCOPE, quantity=15))

        connection = journal.journal._connection
        counting = journal.journal._connection = _CountingReads(connection)
        try:
            found = journal.get_many(asked)
        finally:
            journal.journal._connection = connection

        # A listing is read in a few statements, each small enough for any
        # SQLite build (999 parameters was the limit for years): not one
        # statement per reference, and not one statement for all of them.
        assert len(counting.reads) == 3 and max(counting.reads) <= 999
        assert sorted(found) == sorted(claimed.values()), 'a claim in the listing was not found'
        assert found['middle'] == dict(intent_id='middle', account='DU_OTHER',
                                       created_at=journal.get('middle')['created_at'],
                                       orders=[{'orderId': 17, 'clientId': 7}, {'orderId': 18, 'clientId': 8}])
        for intent in claimed.values():
            if intent != 'middle':
                assert found[intent] == dict(intent_id=intent, account='DU_FAKE', orders=[],
                                             created_at=journal.get(intent)['created_at'])
        assert journal.get_many([]) == {}
        assert journal.get_many([reference for reference in asked if reference not in found]) == {}
    finally:
        journal.journal.close()


@pytest.mark.parametrize('bad', [[''], ['fine', ''], [None], ['fine', 7], [b'bytes']])
def test_a_bulk_read_refuses_a_reference_that_cannot_be_an_intent_id(tmp_path, bad):
    journal = ServerOrderJournal(str(tmp_path / 'orders.duckdb'))
    try:
        journal.claim('fine', 'payload', 'DU_FAKE')
        with pytest.raises(ValueError, match='^broker intent IDs must be nonempty strings$'):
            journal.get_many(bad)
    finally:
        journal.journal.close()


# ---------------------------------------------------------------------------
# Part 2: through the Trader
# ---------------------------------------------------------------------------

@pytest.fixture
def servers(tmp_path):
    made = []

    def make(held, gate=True):
        server = _coordinated_trader(tmp_path, held=held)
        server.risk_gate = RiskGate(RiskLimits(), server.event_store) if gate else None
        server.startup_time = dt.datetime(2026, 12, 8, 15, 0)      # read only when a refusal is formatted
        # The fixture's in-memory event store compares naive with aware
        # timestamps once the lifecycle tracker has written to it. The gates
        # here only need WHICH submissions exist.
        events = server.event_store
        events.query_since = lambda since, event_type=None: [
            event for event in events.events if event_type is None or event.event_type == event_type]
        quote = SimpleNamespace(contract=_stock(), last=10.0, close=9.9, ask=10.02, bid=9.98)
        server.client.ib.tickers = lambda: [quote]
        server.client.get_snapshot.return_value = quote
        made.append(server)
        return server

    yield make
    for server in made:
        server.order_tracker.close(timeout=1)
        durable = getattr(server, '_server_order_journal', None)
        if durable is not None:
            durable.journal.close()


def _send(server, path, action, quantity, intent, owner='orb_wds', contract=None, spec=MARKET):
    contract = contract or _stock()
    if path == 'expressive':
        return server.place_expressive_order(contract, action, quantity, spec, algo_name=owner,
                                             client_intent_id=intent)
    if path == 'simple':
        return TraderServiceApi(server).place_order_simple(
            contract, action, equity_amount=None, quantity=quantity, limit_price=None, market_order=True,
            algo_name=owner, client_intent_id=intent)
    trigger = 8.0 if action == 'SELL' else 12.0
    return server.place_standalone_order(contract, action, quantity, 'STP', aux_price=trigger,
                                         order_ref=owner, client_intent_id=intent)


def _sent(server):
    return [(trade.order.orderType, trade.order.action, float(trade.order.totalQuantity)) for trade in server.placed]


def _claim(server, intent):
    row = server.server_order_journal().get(intent)
    return None if row is None else (row['status'], len(row['orders']))


# -- a clean refusal is replayed, not re-evaluated and not called unknown ----

@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple'])
async def test_a_rejected_intent_replays_its_own_refusal_and_sends_nothing(servers, path):
    server = servers(held=0, gate=False)                 # no risk gate: an open is refused cleanly
    first = await _send(server, path, 'BUY', 3, 'refused-once')
    assert not first.is_success() and _claim(server, 'refused-once') == ('REJECTED', 0)
    stored = server.server_order_journal().get('refused-once')['error']
    assert stored and stored in first.error

    # The reason has gone away. A REJECTED intent is not evaluated again: the
    # caller was told "no", and the answer to the same question stays "no".
    server.risk_gate = RiskGate(RiskLimits(), server.event_store)
    again = await _send(server, path, 'BUY', 3, 'refused-once')

    assert not again.is_success() and server.placed == []
    assert stored in again.error
    assert 'UNKNOWN' not in again.error, 'a clean refusal must not come back as an unknown outcome'
    assert _claim(server, 'refused-once') == ('REJECTED', 0)


# -- the id the request is claimed under is the id the broker order carries --

@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple', 'standalone'])
@pytest.mark.parametrize('intent', [
    pytest.param('close|mmr:other-intent', id='carries-the-reserved-delimiter'),
    pytest.param('i' * 161, id='161-bytes'),
    pytest.param('é' * 81, id='81-characters-162-bytes'),
    pytest.param(7, id='not-a-string'),
])
async def test_a_malformed_intent_id_claims_nothing_and_sends_nothing(servers, path, intent):
    """The id is written into the broker's orderRef after a ``|mmr:`` marker
    and read back from the LAST marker: an id that contains the marker, or
    does not fit, could not be recovered from the broker's own record."""
    server = servers(held=100)

    result = await _send(server, path, 'SELL', 40, intent)

    assert not result.is_success() and 'client_intent_id' in str(result.error)
    assert server.placed == []
    server.client.subscribe_place_order.assert_not_awaited()
    journal = server.server_order_journal()
    assert journal.get(str(intent)) is None, 'a refused id must not be claimed'
    assert journal.list_reservations(None, include_settled=True) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('intent', ['i' * 160, 'é' * 80], ids=['160-bytes', '80-characters-160-bytes'])
async def test_the_longest_admissible_intent_id_reaches_the_broker_whole(servers, intent):
    server = servers(held=100)

    result = await _send(server, 'expressive', 'SELL', 40, intent)

    assert result.is_success(), result.error
    order = server.placed[0].order
    assert order.orderRef == f'orb_wds|mmr:{intent}'
    assert _claim(server, intent) == ('SUBMITTED', 1)


# -- not_submitted: the server's statement that nothing was sent --------------

async def _refused_by_the_gate(servers):
    server = servers(held=0, gate=False)
    return server, await _send(server, 'expressive', 'BUY', 3, 'the-intent')


async def _deferred_behind_another_owner(servers):
    server = servers(held=100)
    assert (await _send(server, 'standalone', 'SELL', 100, 'their-stop', owner='orb_other')).is_success()
    server.placed.clear()                               # only what THIS intent sends is counted below
    result = await _send(server, 'expressive', 'SELL', 100, 'the-intent')
    assert 'DEFERRED' in result.error
    return server, result


async def _no_order_id_to_be_had(servers):
    server = servers(held=100)
    server.client.ib.client.getReqId = lambda: -1
    return server, await _send(server, 'expressive', 'SELL', 40, 'the-intent')


async def _open_whose_audit_record_cannot_be_written(servers):
    """The order is reserved, the submission audit write fails, the
    reservation is released again: provably never sent."""
    server = servers(held=0)
    server.executioner._audit_timeout = 0.03
    append = server.event_store.append
    server.event_store.append = MagicMock(side_effect=OSError('audit store unavailable'))
    try:
        result = await _send(server, 'expressive', 'BUY', 3, 'the-intent')
    finally:
        server.event_store.append = append
        await asyncio.to_thread(server.order_tracker.close)
    assert 'order was not sent' in result.error
    return server, result


async def _send_without_a_receipt(servers):
    server = servers(held=100)

    async def no_receipt(contract, order):
        raise ConnectionError('the send did not report back')

    server.client.subscribe_place_order.side_effect = no_receipt
    return server, await _send(server, 'expressive', 'SELL', 40, 'the-intent')


async def _flip_whose_opening_half_is_refused(servers):
    server = servers(held=100, gate=False)              # the reduction goes out; the open has no gate
    result = await _send(server, 'expressive', 'SELL', 130, 'the-intent')
    assert _sent(server) == [('MKT', 'SELL', 100.0)]
    return server, result


@pytest.mark.asyncio
@pytest.mark.parametrize('scenario,status', [
    (_refused_by_the_gate, 'REJECTED'),
    (_deferred_behind_another_owner, 'RETRYABLE'),
    (_no_order_id_to_be_had, 'REJECTED'),
    (_open_whose_audit_record_cannot_be_written, 'REJECTED'),
], ids=['gate-refusal', 'deferred', 'no-order-id', 'audit-unavailable'])
async def test_a_refusal_that_reserved_no_order_says_nothing_was_sent(servers, scenario, status):
    server, result = await scenario(servers)

    assert not result.is_success()
    assert _claim(server, 'the-intent') == (status, 0)
    assert server.placed == []
    assert result.not_submitted is True, 'a refusal that reserved no order must say so'
    assert result.client_intent_id == 'the-intent'


@pytest.mark.asyncio
@pytest.mark.parametrize('scenario,status', [
    (_send_without_a_receipt, 'UNKNOWN'),
    (_flip_whose_opening_half_is_refused, 'PARTIAL'),
], ids=['no-receipt', 'reduction-sent-opening-refused'])
async def test_a_failure_after_an_order_was_reserved_never_says_nothing_was_sent(servers, scenario, status):
    """The dangerous direction: told "nothing was sent", the caller is free to
    send the order again beside the one that may already be working."""
    server, result = await scenario(servers)

    assert not result.is_success()
    assert _claim(server, 'the-intent') == (status, 1)
    assert result.not_submitted is False
    # ...and the id is spent: asking again sends nothing more.
    sent = list(server.placed)
    again = await _send(server, 'expressive', server.placed[0].order.action if server.placed else 'SELL',
                        130 if status == 'PARTIAL' else 40, 'the-intent')
    assert not again.is_success() and again.not_submitted is False
    assert server.placed == sent


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple', 'standalone'])
async def test_a_send_that_did_not_report_back_is_an_unknown_outcome_on_every_order_path(servers, path):
    """The order paths end a failed attempt in two different places. approve,
    the auto-executor and a protective order hand the failed send back as a
    result; the direct path (mmr buy / sell / close) raises it, and the
    attempt is filed by another branch. Wherever it lands, an order was
    reserved and may be at the broker: the claim is UNKNOWN (not a refusal
    that frees the id), the caller is not told that nothing was sent, the
    shares stay spoken for, and the id is spent - in this process and in the
    one that comes after it."""
    server = servers(held=100)
    acknowledged = server.client.subscribe_place_order.side_effect
    attempts = []

    async def no_receipt(contract, order):
        attempts.append((order.action, float(order.totalQuantity)))
        raise ConnectionError('the send did not report back')

    server.client.subscribe_place_order.side_effect = no_receipt
    result = await _send(server, path, 'SELL', 40, 'the-intent')
    server.client.subscribe_place_order.side_effect = acknowledged

    assert attempts == [('SELL', 40.0)] and server.placed == []
    assert not result.is_success() and result.not_submitted is False
    assert _claim(server, 'the-intent') == ('UNKNOWN', 1)
    assert str(result.error).startswith('UNKNOWN: intent the-intent')
    assert await server.unobserved_reduction_quantity(_stock(), 'SELL') == 40
    again = await _send(server, path, 'SELL', 40, 'the-intent')
    assert not again.is_success() and again.not_submitted is False
    assert server.placed == [] and _claim(server, 'the-intent') == ('UNKNOWN', 1)

    server.order_tracker.close(timeout=1)
    server._server_order_journal.journal.close()
    restarted = servers(held=100)                       # same journal file, nothing else
    later = await _send(restarted, path, 'SELL', 40, 'the-intent')

    assert not later.is_success() and later.not_submitted is False
    assert restarted.placed == [], 'an intent whose order may be at the broker was sent again'
    assert _claim(restarted, 'the-intent') == ('UNKNOWN', 1)


@pytest.mark.asyncio
async def test_a_placed_order_is_not_a_refusal(servers):
    server = servers(held=100)
    result = await _send(server, 'expressive', 'SELL', 40, 'the-intent')
    assert result.is_success() and result.not_submitted is False
    assert _claim(server, 'the-intent') == ('SUBMITTED', 1)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple', 'standalone'])
async def test_an_attempt_whose_end_cannot_be_recorded_is_reported_as_unknown_never_as_not_sent(servers, path):
    """The order is at the broker; then the journal cannot be read or written
    to say how the attempt ended. The caller must not be told a clean "no",
    and the claim (left as it was) refuses the same intent afterwards."""
    server = servers(held=100)
    journal = server.server_order_journal()
    read, finish = journal.get, journal.finish

    def unavailable(*args, **kwargs):
        raise OSError('database is locked')

    journal.get = journal.finish = unavailable
    result = await _send(server, path, 'SELL', 40, 'the-intent')
    journal.get, journal.finish = read, finish

    assert _sent(server) == [('STP' if path == 'standalone' else 'MKT', 'SELL', 40.0)]
    assert not result.is_success() and result.not_submitted is False
    assert 'UNKNOWN' in result.error
    assert _claim(server, 'the-intent') == ('SUBMITTING', 1), 'the reservation made before the send stands'
    again = await _send(server, path, 'SELL', 40, 'the-intent')
    assert not again.is_success() and len(server.placed) == 1


@pytest.mark.xfail(strict=True, reason=(
    'BUG-30: a failed direct order leaves _run_order_intent through its except branch, which files the '
    'intent REJECTED with no reserved order but never sets not_submitted'))
@pytest.mark.asyncio
async def test_a_refused_direct_order_that_reserved_nothing_says_nothing_was_sent(servers):
    """The direct path (mmr buy / sell / close) hands a refusal back as a
    throwing observable. The journal agrees that nothing was reserved; the
    result must say so as it does on the other path."""
    server = servers(held=0, gate=False)

    result = await server._run_order_intent(
        'simple', 'refused-direct', server._place_order_simple,
        (_stock(), Action.BUY, None, 3, None, True, 0.0),
        dict(algo_name='global', debug=False, skip_risk_gate=False, approver_key='',
             allow_open=True, allow_overnight=False))

    assert not result.is_success() and server.placed == []
    assert _claim(server, 'refused-direct') == ('REJECTED', 0)
    assert result.not_submitted is True


# -- a refusal that may pass is asked again under the same id, and sent once --

@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple'])
async def test_a_deferred_exit_is_evaluated_again_under_the_same_intent_and_sent_once(servers, path):
    server = servers(held=100)
    assert (await _send(server, 'standalone', 'SELL', 100, 'their-stop', owner='orb_other')).is_success()
    their_stop = server.placed[0]

    first = await _send(server, path, 'SELL', 100, 'the-close')
    assert not first.is_success() and 'DEFERRED' in first.error
    assert _claim(server, 'the-close') == ('RETRYABLE', 0)
    assert _sent(server) == [('STP', 'SELL', 100.0)]

    server.client.ib.cancelOrder(their_stop.order)       # the other owner retires its stop
    assert their_stop.orderStatus.status == 'Cancelled'
    second = await _send(server, path, 'SELL', 100, 'the-close')

    assert second.is_success(), second.error
    assert _sent(server) == [('STP', 'SELL', 100.0), ('MKT', 'SELL', 100.0)]
    assert _claim(server, 'the-close') == ('SUBMITTED', 1)

    third = await _send(server, path, 'SELL', 100, 'the-close')
    assert not third.is_success()
    assert len(server.placed) == 2, 'the same intent was sent twice'


# -- one id, one request ------------------------------------------------------

ANOTHER_REQUEST = [
    pytest.param(dict(contract=Stock('OTHER', 'SMART', 'USD', conId=200)), id='another-instrument'),
    pytest.param(dict(action='BUY'), id='the-other-side'),
    pytest.param(dict(quantity=21), id='another-size'),
    pytest.param(dict(spec={'order_type': 'LIMIT', 'limit_price': 9.5}), id='another-order-type'),
    pytest.param(dict(owner='orb_other'), id='another-owner'),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('change', ANOTHER_REQUEST)
async def test_a_different_request_cannot_ride_on_an_id_that_already_sent_an_order(servers, change):
    server = servers(held=100)
    request = dict(action='SELL', quantity=20, intent='one-request')
    assert (await _send(server, 'expressive', **request)).is_success()
    before = server.server_order_journal().get('one-request')

    result = await _send(server, 'expressive', **dict(request, **change))

    assert not result.is_success() and result.not_submitted is False
    assert _sent(server) == [('MKT', 'SELL', 20.0)]
    assert server.server_order_journal().get('one-request') == before


@pytest.mark.asyncio
@pytest.mark.parametrize('change', ANOTHER_REQUEST)
async def test_a_different_request_cannot_ride_on_an_id_that_is_free_to_be_asked_again(servers, change):
    """Above, the id was spent, and a spent id refuses everything. Here it is
    not: the first request was DEFERRED, reserved nothing and may be asked
    again, and what was in its way has gone. The only thing that stops
    ANOTHER request going out under that id is that it is another request:
    the instrument, the side, the size, the order type and the owner are each
    part of what was asked."""
    server = servers(held=100)
    assert (await _send(server, 'standalone', 'SELL', 100, 'their-stop', owner='orb_other')).is_success()
    their_stop = server.placed[0]
    request = dict(action='SELL', quantity=100, intent='one-request')
    first = await _send(server, 'expressive', **request)
    assert 'DEFERRED' in first.error and _claim(server, 'one-request') == ('RETRYABLE', 0)
    server.client.ib.cancelOrder(their_stop.order)       # the other owner retires its stop
    before = server.server_order_journal().get('one-request')

    result = await _send(server, 'expressive', **dict(request, **change))

    assert not result.is_success()
    assert 'intent ID reused with a different account or payload' in result.error
    assert _sent(server) == [('STP', 'SELL', 100.0)], 'another request went out under the id of the first'
    assert server.server_order_journal().get('one-request') == before
    # ...while the request the id was given to is evaluated again, and sent.
    again = await _send(server, 'expressive', **request)
    assert again.is_success(), again.error
    assert _sent(server) == [('STP', 'SELL', 100.0), ('MKT', 'SELL', 100.0)]


@pytest.mark.asyncio
async def test_the_same_request_from_another_account_is_a_different_request(servers):
    server = servers(held=100)
    assert (await _send(server, 'expressive', 'SELL', 20, 'one-request')).is_success()
    server.ib_account = 'DU_ANOTHER_FAKE'

    result = await _send(server, 'expressive', 'SELL', 20, 'one-request')

    assert not result.is_success()
    assert _sent(server) == [('MKT', 'SELL', 20.0)]
    assert server.server_order_journal().get('one-request')['account'] == 'DU_REVIEW_FAKE'
