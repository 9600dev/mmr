"""What the intent wrapper ANSWERS, read off what its journal holds.

Every order request (approve, ``buy`` / ``sell`` / ``close``, ``protect``,
resize) passes through ``Trader._run_order_intent``: it claims the request's
id in the order journal, runs the placement and files the outcome. This file is
about the answers that wrapper gives - not about which order goes out, which
is ``tests/test_intent_replay_rules.py`` and the fault table. Nothing here may
change what reaches the broker; ``tests/test_intent_wrapper_exits.py`` holds
that.

  * BUG-188: a request whose payload cannot be given a checksum is a worded
    refusal that says nothing was sent, not a raw TypeError.
  * BUG-181: the answers given before any placement runs name the request,
    and the replay of a refused record from the stored journal repeats
    "nothing was sent" when it holds no order under the id.
  * BUG-185: an UNKNOWN reply after a storage failure that follows the send
    names the order that went out.
  * BUG-179: a request under an id that another checksum already holds is a
    plain refusal only when that claim ended with no order; otherwise the
    caller is told to reconcile the orders reserved under the id.
"""
import inspect

import pytest

from review.test_review_order_contract import _stock
from test_intent_replay_rules import SCOPE, _claim, _send, _sent, servers  # noqa: F401  (servers is a fixture)
from trader.common.reactivex import SuccessFail
from trader.data.server_order_journal import EmergencyOrderJournal
from trader.messaging.trader_service_api import TraderServiceApi

# A mapping json cannot put in order: its keys are a number and a text. The
# request's checksum is taken over its arguments with their keys sorted.
UNSORTABLE = {1: 'a number for a key', 'order_type': 'MARKET'}


def _no_claim_and_nothing_at_the_broker(server, intent):
    journal = server.server_order_journal()
    assert journal.get(intent) is None, 'a request that could not be read was claimed'
    assert journal.list_reservations(None, include_settled=True) == []
    assert server.placed == []
    server.client.subscribe_place_order.assert_not_awaited()


# ---------------------------------------------------------------------------
# BUG-188: a payload that cannot be given a checksum
# ---------------------------------------------------------------------------

def _approve_path(server, intent):
    return server.place_expressive_order(_stock(), 'SELL', 40, UNSORTABLE, algo_name='orb_wds',
                                         client_intent_id=intent)


def _direct_path(server, intent):
    # The trader's own entry point of `mmr buy / sell / close`; the argument
    # that cannot be put in order is the limit price.
    return server._run_order_intent(
        'simple', intent, server._place_order_simple,
        (_stock(), 'SELL', None, 40, UNSORTABLE, True, 0.0),
        dict(algo_name='global', debug=False, skip_risk_gate=False, approver_key='',
             allow_open=True, allow_overnight=False))


def _protective_path(server, intent):
    return server.place_standalone_order(_stock(), 'SELL', 40, 'STP', aux_price=UNSORTABLE,
                                         order_ref='orb_wds', client_intent_id=intent)


def _resize_path(server, intent):
    return TraderServiceApi(server).trader.resize_position(_stock(), UNSORTABLE, client_intent_id=intent)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', [_approve_path, _direct_path, _protective_path, _resize_path],
                         ids=['approve', 'direct', 'protective', 'resize'])
async def test_a_request_that_cannot_be_given_a_checksum_is_refused_in_words(servers, path):
    """Until the repair each of these left the call as a TypeError ("'<' not
    supported between instances of 'str' and 'int'"), which `approve` reads as
    an outcome it does not know."""
    server = servers(held=100)

    result = await path(server, 'cannot-be-read')

    assert not result.is_success()
    assert str(result.error).startswith('malformed request: ')
    assert str(result.error).endswith('; nothing was sent')
    assert result.not_submitted is True
    assert result.client_intent_id == 'cannot-be-read'
    _no_claim_and_nothing_at_the_broker(server, 'cannot-be-read')


@pytest.mark.asyncio
async def test_the_refusal_of_an_unreadable_request_carries_none_of_the_words_a_reply_is_filed_by(servers):
    """Rule R9: `approve` and the executor file a reply by these words."""
    server = servers(held=100)

    result = await _approve_path(server, 'cannot-be-read')

    text = str(result.error).lower()
    for word in ('unknown', 'deferred:', 'partial:', 'timeout', 'timed out', 'connection', 'reject', 'refus',
                 'risk gate', 'margin', 'leverage'):
        assert word not in text, word


@pytest.mark.asyncio
async def test_the_same_id_is_free_for_the_request_once_it_can_be_read(servers):
    """Control: nothing was claimed, so the id is not spent, and a readable
    request under it is placed exactly as it always was."""
    server = servers(held=100)
    assert not (await _approve_path(server, 'one-request')).is_success()

    result = await _send(server, 'expressive', 'SELL', 40, 'one-request')

    assert result.is_success(), result.error
    assert _sent(server) == [('MKT', 'SELL', 40.0)] and _claim(server, 'one-request') == ('SUBMITTED', 1)


# ---------------------------------------------------------------------------
# BUG-181: the answers given before any placement runs
# ---------------------------------------------------------------------------

def _placement_that(server, name, behaviour):
    """Replace one placement of ``server`` by a coroutine with the same
    signature (the request's checksum is taken over its bound arguments)."""
    real = getattr(server, name)

    async def fake(*args, **kwargs):
        return behaviour()

    fake.__signature__ = inspect.signature(real)
    setattr(server, name, fake)


def _raises_in_plain_words():
    raise RuntimeError('the placement raised in plain words')


def _returns_a_plain_failure():
    return SuccessFail.fail(error='the placement answered in plain words')


REFUSALS = [
    pytest.param('expressive', None, id='approve, returned by the real placement'),
    pytest.param('expressive', ('_place_expressive_order', _raises_in_plain_words), id='approve, raised'),
    pytest.param('simple', None, id='direct, raised by the real placement'),
    pytest.param('simple', ('_place_order_simple', _returns_a_plain_failure), id='direct, returned'),
]


async def _refused_once(servers, path, fake, intent='refused-once'):
    server = servers(held=0, gate=False)
    if fake is not None:
        _placement_that(server, *fake)
    first = await _send(server, path, 'BUY', 3, intent)
    assert not first.is_success() and _claim(server, intent) == ('REJECTED', 0)
    return server, first


@pytest.mark.asyncio
@pytest.mark.parametrize('path,fake', REFUSALS)
async def test_the_replay_of_a_refusal_says_what_the_first_answer_said(servers, path, fake):
    """As found: the replay carried the stored sentence and nothing else - no
    "nothing was sent" mark in any of the four cells, and on the approve path
    no request id either."""
    server, first = await _refused_once(servers, path, fake)
    assert first.not_submitted is True and first.client_intent_id == 'refused-once'

    again = await _send(server, path, 'BUY', 3, 'refused-once')

    assert not again.is_success() and server.placed == []
    assert server.server_order_journal().get('refused-once')['error'] in str(again.error)
    assert again.client_intent_id == first.client_intent_id
    assert again.not_submitted is True, 'the record holds a refusal and no order: nothing was sent'
    assert _claim(server, 'refused-once') == ('REJECTED', 0)


def _in_memory_copy(server, intent, *, order):
    """The in-memory journal holding ``intent`` as a refusal, under the very
    checksum the stored record carries."""
    stored = server.server_order_journal().get(intent)
    memory = EmergencyOrderJournal()
    memory.claim(intent, stored['fingerprint'], stored['account'])
    if order:
        memory.reserve_order(intent, 17, 7, **SCOPE)
    memory.finish(intent, 'REJECTED', stored['error'])
    server._emergency_order_journal = memory


def _an_order_in_the_stored_record(server, intent):
    journal = server.server_order_journal()
    journal.reserve_order(intent, 17, 7, **SCOPE)
    journal.finish(intent, 'REJECTED', 'refused, and an order is on record')


@pytest.mark.asyncio
@pytest.mark.parametrize('stored_order,in_memory,marked', [
    (False, None, True),
    (True, None, False),
    (False, 'no order', False),
    (False, 'an order', False),
    (True, 'no order', False),
    (True, 'an order', False),
], ids=['stored: none', 'stored: an order', 'stored: none, in memory: none', 'stored: none, in memory: an order',
        'stored: an order, in memory: none', 'stored: an order, in memory: an order'])
async def test_a_replay_says_nothing_was_sent_only_from_a_stored_record_that_holds_no_order(
        servers, stored_order, in_memory, marked):
    """The dangerous direction. A refused record that holds a reserved order
    in the stored journal or in the in-memory one is never replayed as
    "nothing was sent" - and a replay from the in-memory journal never is: the
    stored journal may hold an order under the id that it never saw (the last
    two rows), and it is not read a second time under the account order lock."""
    server, _first = await _refused_once(servers, 'expressive', None)
    if in_memory is not None:
        _in_memory_copy(server, 'refused-once', order=in_memory == 'an order')
    if stored_order:
        _an_order_in_the_stored_record(server, 'refused-once')

    again = await _send(server, 'expressive', 'BUY', 3, 'refused-once')

    assert not again.is_success() and server.placed == []
    assert again.client_intent_id == 'refused-once'
    assert again.not_submitted is marked


@pytest.mark.asyncio
async def test_already_claimed_carries_the_request_id_and_never_the_mark(servers):
    server = servers(held=100)
    assert (await _send(server, 'expressive', 'SELL', 40, 'sent-once')).is_success()

    again = await _send(server, 'expressive', 'SELL', 40, 'sent-once')

    assert str(again.error).startswith('UNKNOWN: intent sent-once already claimed')
    assert again.client_intent_id == 'sent-once' and again.not_submitted is False
    assert _sent(server) == [('MKT', 'SELL', 40.0)]


@pytest.mark.asyncio
async def test_a_reused_id_carries_the_request_id(servers):
    """The earlier claim ended refused with no order: the plain refusal, as it
    was, and now with the id."""
    server, _first = await _refused_once(servers, 'expressive', None)

    other = await _send(server, 'expressive', 'BUY', 4, 'refused-once')

    assert str(other.error) == 'intent ID reused with a different account or payload'
    assert other.client_intent_id == 'refused-once' and other.not_submitted is False
    assert server.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('action,quantity,held', [('BUY', 3, 0), ('SELL', 40, 100)], ids=['an opening', 'an exit'])
async def test_a_request_made_while_the_journal_cannot_be_claimed_carries_its_id(servers, action, quantity, held):
    """An opening is answered "Cannot durably claim intent ..."; an exit is
    claimed in memory and goes out, as it always did. Both name the request."""
    server = servers(held=held)
    journal = server.server_order_journal()
    claim = journal.claim

    def unavailable(*args, **kwargs):
        raise OSError('database is locked')

    journal.claim = unavailable
    try:
        first = await _send(server, 'expressive', action, quantity, 'journal-down')
        again = await _send(server, 'expressive', action, quantity, 'journal-down')
    finally:
        journal.claim = claim

    assert first.client_intent_id == again.client_intent_id == 'journal-down'
    if action == 'BUY':
        assert str(first.error).startswith('Cannot durably claim intent journal-down')
        assert server.placed == []
    else:
        assert first.is_success(), first.error
        assert not again.is_success() and again.not_submitted is False
        assert _sent(server) == [('MKT', 'SELL', 40.0)], 'the exit goes out once, journal or no journal'


# ---------------------------------------------------------------------------
# BUG-185: storage fails right after the order has gone to the broker
# ---------------------------------------------------------------------------

def _journal_that_cannot_say_how_it_ended(server, lasting):
    """The journal read that follows the send fails - once (a lock that was
    held and then freed) or from then on (and the write of the outcome too)."""
    journal = server.server_order_journal()
    read, finish = journal.get, journal.finish
    failed = []

    def unavailable(*args, **kwargs):
        if lasting == 'once' and failed:
            return read(*args, **kwargs)
        failed.append(1)
        raise OSError('database is locked')

    journal.get = unavailable
    if lasting == 'from then on':
        journal.finish = unavailable

    def heal():
        journal.get, journal.finish = read, finish

    return heal


@pytest.mark.asyncio
@pytest.mark.parametrize('lasting', ['once', 'from then on'])
@pytest.mark.parametrize('path', ['expressive', 'simple', 'standalone'])
async def test_an_unknown_reply_after_a_storage_failure_names_the_order_that_went_out(servers, path, lasting):
    """As found: 'UNKNOWN: intent the-intent: database is locked' and not
    which order. The verdict and the mark are as they were."""
    server = servers(held=100)
    heal = _journal_that_cannot_say_how_it_ended(server, lasting)
    try:
        result = await _send(server, path, 'SELL', 40, 'the-intent')
    finally:
        heal()

    assert _sent(server) == [('STP' if path == 'standalone' else 'MKT', 'SELL', 40.0)]
    order_id = server.placed[0].order.orderId
    assert not result.is_success() and result.not_submitted is False
    assert str(result.error).startswith('UNKNOWN: intent the-intent: database is locked')
    assert f'; broker order id(s) [{order_id}]' in str(result.error)
    assert result.client_intent_id == 'the-intent'
    if path != 'simple':            # the direct path's reply is rebuilt from the words alone
        assert result.broker_order_ids == [order_id]
    assert _claim(server, 'the-intent') == ('UNKNOWN' if lasting == 'once' else 'SUBMITTING', 1)


@pytest.mark.asyncio
async def test_an_order_through_zero_keeps_its_partly_placed_outcome_through_a_storage_failure(servers):
    server = servers(held=100, gate=False)          # the reduction goes out; the opening part has no gate
    heal = _journal_that_cannot_say_how_it_ended(server, 'from then on')
    try:
        result = await _send(server, 'expressive', 'SELL', 130, 'the-intent')
    finally:
        heal()

    assert _sent(server) == [('MKT', 'SELL', 100.0)]
    order_id = server.placed[0].order.orderId
    assert not result.is_success() and result.not_submitted is False
    assert str(result.error).startswith('UNKNOWN: intent the-intent: database is locked')
    assert f'; broker order id(s) [{order_id}]' in str(result.error)
    assert 'its opening part is not among them' in str(result.error)
    assert result.broker_order_ids == [order_id]
    assert result.execution_outcome['reduction'] == {'status': 'SUBMITTED', 'quantity': 100.0,
                                                     'order_ids': [order_id]}
    assert result.execution_outcome['opening']['status'] == 'REJECTED'


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple', 'standalone'])
async def test_a_placement_that_raised_returned_no_order_and_is_answered_as_it_was(servers, path):
    """Control: the send itself did not report back. Nothing was returned, so
    nothing is named; the words are the ones this reply always had."""
    server = servers(held=100)

    async def no_receipt(contract, order):
        raise ConnectionError('the send did not report back')

    server.client.subscribe_place_order.side_effect = no_receipt
    result = await _send(server, path, 'SELL', 40, 'the-intent')

    assert not result.is_success() and result.not_submitted is False
    assert 'broker order id(s)' not in str(result.error)
    assert not hasattr(result, 'broker_order_ids')
    assert _claim(server, 'the-intent') == ('UNKNOWN', 1)


@pytest.mark.asyncio
async def test_a_refusal_whose_record_could_not_be_read_once_names_no_order(servers):
    """Control: nothing was placed, so there is nothing to name, and the
    reply keeps the verdict and the mark it had."""
    server = servers(held=0, gate=False)
    heal = _journal_that_cannot_say_how_it_ended(server, 'once')
    try:
        result = await _send(server, 'expressive', 'BUY', 3, 'the-intent')
    finally:
        heal()

    assert not result.is_success() and server.placed == []
    assert 'broker order id(s)' not in str(result.error) and not hasattr(result, 'broker_order_ids')
    assert str(result.error) == 'REJECTED: intent the-intent: database is locked'
    assert result.not_submitted is True


# ---------------------------------------------------------------------------
# BUG-179: a request under an id that is already taken by another checksum
# ---------------------------------------------------------------------------

REUSED = 'intent ID reused with a different account or payload'      # the journal's own sentence


def _told_to_reconcile(intent, order_ids):
    return f'UNKNOWN: intent {intent} is already claimed; reconcile reserved broker orders {order_ids} ({REUSED})'


def _reservations_cannot_be_written(server):
    """The claim has succeeded; from here the journal's reservation write
    fails, so an exit is reserved in memory (reserve_broker_order)."""
    journal = server.server_order_journal()
    real = journal.reserve_order

    def unavailable(*args, **kwargs):
        raise OSError('database or disk is full')

    journal.reserve_order = unavailable

    def heal():
        journal.reserve_order = real

    return heal


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'simple', 'standalone'])
async def test_another_request_under_an_id_that_holds_a_working_order_is_told_to_reconcile(servers, path):
    """Way 1, as measured: another client's SELL 5 goes out under a proposal's
    id; the reviewed SELL 10 under that id was answered 'intent ID reused with
    a different account or payload' - a plain refusal, which `approve` files
    FAILED / never sent beside the working SELL 5."""
    server = servers(held=100)
    assert (await _send(server, path, 'SELL', 5, 'proposal:1')).is_success()
    order_id = server.placed[0].order.orderId
    before = server.server_order_journal().get('proposal:1')

    result = await _send(server, path, 'SELL', 10, 'proposal:1')

    assert not result.is_success() and result.not_submitted is False
    assert str(result.error) == _told_to_reconcile('proposal:1', [order_id])
    assert result.client_intent_id == 'proposal:1'
    assert len(server.placed) == 1 and float(server.placed[0].order.totalQuantity) == 5.0
    assert server.server_order_journal().get('proposal:1') == before


@pytest.mark.asyncio
@pytest.mark.parametrize('storage', ['healed', 'still failing'])
@pytest.mark.parametrize('path', ['expressive', 'simple', 'standalone'])
async def test_the_same_exit_repeated_after_its_reservation_fell_back_to_memory_is_told_to_reconcile(
        servers, path, storage):
    """Way 3: the in-memory record is stored under a fixed label instead of
    the request's checksum, so every honest repeat "differs" - and was answered
    as the caller's mistake, with one order of that very id at the broker."""
    server = servers(held=100)
    heal = _reservations_cannot_be_written(server)
    try:
        assert (await _send(server, path, 'SELL', 40, 'exit-1')).is_success()
        order_id = server.placed[0].order.orderId
        if storage == 'healed':
            heal()
        again = await _send(server, path, 'SELL', 40, 'exit-1')
    finally:
        heal()

    assert not again.is_success() and again.not_submitted is False
    assert str(again.error) == _told_to_reconcile('exit-1', [order_id])
    assert again.client_intent_id == 'exit-1'
    assert len(server.placed) == 1, 'a repeat under the same id sends nothing, however the first attempt ended'


@pytest.mark.asyncio
@pytest.mark.parametrize('status', ['CLAIMED', 'SUBMITTING', 'SUBMITTED', 'UNKNOWN', 'PARTIAL'])
@pytest.mark.parametrize('reserved', [True, False], ids=['an order', 'no order'])
async def test_a_taken_id_whose_claim_has_not_ended_with_a_refusal_is_told_to_reconcile_the_order_it_holds(
        servers, status, reserved):
    """An order reserved under the id may be working: the answer names it and
    is never the plain refusal `approve` files as "never sent".

    With NO order on record there is nothing to reconcile against, and the
    answer stays the plain refusal it was. The brief's rule 4 asked for
    'UNKNOWN: ... reconcile reserved broker orders []' here (a claim that was
    never finished - the trader's work on it was cancelled part-way, or it is
    the stored record of an exit that a process now gone reserved in memory -
    may have sent an order). That answer was built and taken out again:
    through the real strategy executor it holds a close for good, its stop
    already cancelled, where the plain refusal is retried on the next pass
    (tests/test_intent_wrapper_exits.py). Which of the two an unfinished
    claim with no order should get is the owner's question; the 'no order'
    cells pin today's answer until it is decided."""
    server = servers(held=100)
    journal = server.server_order_journal()
    journal.claim('taken', 'the-checksum-of-another-request', server.ib_account)
    if reserved:
        journal.reserve_order('taken', 17, 7, **SCOPE)
    if status != 'CLAIMED':
        journal.finish('taken', status, '')
    before = journal.get('taken')

    result = await _send(server, 'expressive', 'SELL', 40, 'taken')

    assert str(result.error) == (_told_to_reconcile('taken', [17]) if reserved else REUSED)
    assert result.not_submitted is False and result.client_intent_id == 'taken'
    assert server.placed == [] and journal.get('taken') == before


@pytest.mark.asyncio
@pytest.mark.parametrize('status', ['REJECTED', 'RETRYABLE'])
@pytest.mark.parametrize('reserved', [False, True], ids=['no order', 'an order'])
async def test_a_taken_id_keeps_the_plain_refusal_only_when_its_claim_ended_with_no_order(servers, status, reserved):
    """The earlier claim ended refused, or free to be asked again, and holds
    no order: nothing can be working under the id, and the answer stays the
    plain refusal it was (the cases of BUG-157 / BUG-158 rest on it)."""
    server = servers(held=100)
    journal = server.server_order_journal()
    journal.claim('taken', 'the-checksum-of-another-request', server.ib_account)
    if reserved:
        journal.reserve_order('taken', 17, 7, **SCOPE)
    journal.finish('taken', status, 'why it ended')

    result = await _send(server, 'expressive', 'SELL', 40, 'taken')

    assert not result.is_success() and server.placed == []
    assert result.not_submitted is False and result.client_intent_id == 'taken'
    assert str(result.error) == (_told_to_reconcile('taken', [17]) if reserved else REUSED)


@pytest.mark.asyncio
@pytest.mark.parametrize('reserved', [False, True], ids=['no order', 'an order'])
async def test_a_taken_id_whose_record_cannot_be_read_keeps_the_plain_refusal(servers, reserved):
    """The read that names the order under a taken id is new, and it can fail.
    Then no order can be named and the answer is the journal's own sentence,
    as it was before the read existed. Answered UNKNOWN with an empty list -
    nothing to reconcile against - a strategy's close was held for good after
    one 'database is locked', its stop already cancelled
    (tests/test_intent_wrapper_exits.py). The next request under the id, with
    the journal readable again, is answered from the record."""
    server = servers(held=100)
    journal = server.server_order_journal()
    journal.claim('taken', 'the-checksum-of-another-request', server.ib_account)
    if reserved:
        journal.reserve_order('taken', 17, 7, **SCOPE)
    journal.finish('taken', 'REJECTED', 'why it ended')
    before = journal.get('taken')
    read = journal.get

    def unavailable(*args, **kwargs):
        raise OSError('database is locked')

    journal.get = unavailable
    try:
        result = await _send(server, 'expressive', 'SELL', 40, 'taken')
    finally:
        journal.get = read

    assert str(result.error) == REUSED
    assert result.not_submitted is False and result.client_intent_id == 'taken'
    assert server.placed == [] and journal.get('taken') == before

    again = await _send(server, 'expressive', 'SELL', 40, 'taken')
    assert str(again.error) == (_told_to_reconcile('taken', [17]) if reserved else REUSED)
    assert again.not_submitted is False and server.placed == []
