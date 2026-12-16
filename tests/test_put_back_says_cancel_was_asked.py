"""A put-back that restores an exit whose cancellation had been asked for says so (unit W2).

THE STATE. 100 held and a protective stop working. The operator asks to cancel the stop; a
cancel is a request until the broker answers (about 0.3 s), and until then the stop is
``PendingCancel`` and still holds its shares. In that moment a close of the position is
sent - `mmr close` / `mmr sell` (the direct door), an approved proposal (the operator's
`approve`), or another `protect` - and it displaces the stop to make room for itself.
THE BROKER REJECTS IT. The put-back of the owner's decision 4 then places the stop again,
no larger than the position, and the reply read

    ... Previous protective order(s) re-placed as [3].

with no word that the cancellation of that stop had been asked for.

THE OWNER'S ANSWER (B, 2026-12-16): "Restore it and say so". The stop comes back - the
position is still open - and the reply names it as an order whose cancellation had been
asked for, so that it can be cancelled again. WORDS ONLY. The reply now goes on

    ... Order 3 replaces order 1, whose cancellation had been asked for and not yet
    confirmed when this placement displaced it: cancel order 3 if that exit is still not
    wanted (`mmr cancel 3`).

and the trader's log has one WARNING per such order.

HOW THE TRADER KNOWS. The session's own record of the order (ib_async's ``Trade``) reads
``PendingCancel`` in the instant before reduction coordination writes ITS cancel request
for it (``executioner.cancel_outstanding``). ib_async writes that status when this client
asks for a cancel and IB reports it for a cancel asked for elsewhere. It is read, never
inferred: when the record says anything else - a cancel that was asked for before a
reconnect built a new record of the order, a status that cannot be read - NOTHING is said
of that order, rather than something that may be false.

WHAT IS HELD HERE
  1. every door that puts exits back (direct, the operator's approve, `protect`), in the
     states of the stop when the order displaces it: cancel asked / not asked (the record
     reading Submitted, and PreSubmitted) / asked, and the record no longer says so. The
     sentence is in the reply and in the log in the first and in none of the others;
  2. in every one of those states the SAME orders reach the broker, in the same order, at
     the same size, and the same cancels: nothing about what is restored depends on the word;
  3. the sentence holds none of the words a reply is filed by - the trader's own list, the
     executor's vocabularies, the SDK's markers - and the executor files each reply exactly
     as it files the same reply without the sentence;
  4. a put-back that is cancelled again by a later re-placement is LOST, and is not named
     as an order to cancel; an exit that is not put back (nothing held) is not named;
  5. the evidence function: only the status ``PendingCancel``, read off the record, says
     yes; everything else, and a record that cannot be read, says no and never raises. On
     the REAL order library (ib_async's ``IB`` on the gateway's own frames) that status is
     what this client's cancel request leaves on the order and what the broker reports for
     a cancel asked for elsewhere, until the broker's next word about the order.

The differential of exits - what reaches the broker on this tree and on the unit's base -
is tests/test_put_back_words_exits_unchanged.py.
"""
import itertools
import logging
import re
from types import SimpleNamespace

import pytest
from ib_async import Stock

from ib_boundary_harness import real_ib
from staged_broker import TERMINAL, audit, staged_stack
from trader.common.ib_compat import new_stop_order
from trader.trading import submission_outcome
from trader.trading.executioner import (CancelAskedBeforeDisplaced, CancelNotConfirmed,
                                        CancelRequestForAnotherClientsOrder, cancel_outstanding,
                                        noting_a_cancel_asked_before, restored_after_cancel_asked_sentence,
                                        split_displaced)
from trader.trading.trading_runtime import Trader, _PutBack

MARKET = {'order_type': 'MARKET'}
OPERATOR = 'proposal'          # the owner name `approve` stamps: the operator class

# door -> (the request that displaces the stop, what tells the request's own order apart)
DOORS = {
    'direct': (lambda stack: stack.api.place_order_simple(
        audit(), 'SELL', equity_amount=None, quantity=100, limit_price=None, market_order=True), 'MKT'),
    'approve': (lambda stack: stack.api.place_expressive_order(
        audit(), 'SELL', 100, MARKET, algo_name=OPERATOR, client_intent_id='the-exit'), 'MKT'),
    'protect': (lambda stack: stack.api.place_standalone_order(
        audit(), 'SELL', 100, 'TRAIL', trailing_percent=4.5, order_ref=OPERATOR), 'TRAIL'),
}
# The stop when the request displaces it.
STATES = ('cancel-asked', 'not-asked', 'not-asked-and-held-at-the-broker',
          'asked-and-the-record-no-longer-says-so')
# the states in which the operator wrote no cancel request
NOT_ASKED = ('not-asked', 'not-asked-and-held-at-the-broker')

SAYS = re.compile(r' Order (\d+) replaces order (\d+), whose cancellation had been asked for and not yet '
                  r'confirmed when this placement displaced it: cancel order (\d+) if that exit is still not '
                  r'wanted \(`mmr cancel (\d+)`\)\.')
LOGGED = re.compile(r'displaced protective order (\d+) is re-placed as (\d+), and its cancellation had been '
                    r'asked for and not yet confirmed when the placement displaced it')


def _ask_to_cancel(stack, order_id):
    """The operator's `mmr cancel <id>`, which the broker does not confirm: the order is
    ``PendingCancel``. Every LATER cancel request - the ones coordination writes - is
    confirmed at once."""
    broker = stack.broker
    requests = []
    broker.pending_cancels(lambda trade: bool(requests.append(trade.order.orderId) or len(requests) > 1))
    before = list(broker.cancels)
    # what the handler of `mmr cancel` does with the order
    stack.trader.client.ib.cancelOrder(broker.trades[order_id].order)
    assert broker.status(order_id) == 'PendingCancel' and broker.cancels == before + [order_id]


async def _a_stop_the_operator_asks_to_cancel(stack, state, quantity=100):
    """100 held under a stop; then, by ``state``, the operator's cancel of it, which the broker
    does not confirm. Answers the stop's order id."""
    broker = stack.broker
    placed = await stack.api.place_standalone_order(
        audit(), 'SELL', quantity, 'STP', aux_price=7.75, order_ref=OPERATOR)
    assert placed.is_success(), placed.error
    stop_id = placed.obj.order.orderId
    if state == 'not-asked':
        return stop_id
    if state == 'not-asked-and-held-at-the-broker':
        # What IB reports for a stop it holds until its trigger: working, and no cancel asked.
        broker.trades[stop_id].orderStatus.status = 'PreSubmitted'
        return stop_id
    _ask_to_cancel(stack, stop_id)
    if state == 'asked-and-the-record-no-longer-says-so':
        # A reconnect has built a new record of the order since: the broker lists it as
        # working, and nothing in this session says that a cancel was asked for.
        broker.trades[stop_id].orderStatus.status = 'Submitted'
    return stop_id


async def play(tmp_path, door, state, caplog):
    """(the reply, the stop's id, the broker) after: the stop, the operator's cancel by
    ``state``, and a request at ``door`` that the broker rejects."""
    request, own_type = DOORS[door]
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        stop_id = await _a_stop_the_operator_asks_to_cancel(stack, state)
        broker.on_exchange(lambda sent: sent.order_type == own_type, broker.reject())
        with caplog.at_level(logging.WARNING):
            result = await request(stack)
        return result, stop_id, broker
    finally:
        stack.close()


def _words(result):
    """The reply's words, the request's own id (a random number on two of the doors) taken out."""
    return re.sub(r'intent (simple|protective):[0-9a-f]{32}', r'intent \1:<id>', str(result.error))


def _frames(broker):
    return [(s.order_type, s.action, s.quantity, s.aux_price, s.owner) for s in broker.sent]


# ---------------------------------------------------------------------------
# 1. every door, three states
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(DOORS))
async def test_a_put_back_of_a_stop_whose_cancel_had_been_asked_for_says_so_and_how_to_cancel_it(
        tmp_path, door, caplog):
    result, stop_id, broker = await play(tmp_path, door, 'cancel-asked', caplog)

    # the stop is back: the one working order, for the whole position
    (back,) = broker.working(audit())
    assert (back.order_type, back.action, back.quantity, back.aux_price) == ('STP', 'SELL', 100.0, 7.75)
    assert broker.status(stop_id) in TERMINAL and back.order_id != stop_id

    said = str(result.error)
    assert not result.is_success() and f'Previous protective order(s) re-placed as [{back.order_id}].' in said
    # ... and the reply says whose cancellation had been asked for, and the command
    (sentence,) = SAYS.finditer(said)
    assert [int(number) for number in sentence.groups()] == [back.order_id, stop_id, back.order_id, back.order_id]
    # right after the sentence that names the put-back
    assert said.index(sentence.group(0)) == (
        said.index(f're-placed as [{back.order_id}].') + len(f're-placed as [{back.order_id}].'))

    # the trader's log: one WARNING for that order
    (line,) = [record for record in caplog.records if LOGGED.search(record.getMessage())]
    assert line.levelno == logging.WARNING
    assert [int(number) for number in LOGGED.search(line.getMessage()).groups()] == [stop_id, back.order_id]
    assert f'`mmr cancel {back.order_id}`' in line.getMessage()


@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(DOORS))
@pytest.mark.parametrize('state', [state for state in STATES if state != 'cancel-asked'])
async def test_a_put_back_of_a_stop_whose_cancel_is_not_on_record_says_nothing_of_it(
        tmp_path, door, state, caplog):
    """No cancel was asked for - the record reads Submitted, or PreSubmitted as it does for a
    stop the broker holds until its trigger; or one was, and the session's record of the order
    no longer says so (the status is the broker's "working" again). Nothing can be said that is
    known to be true, so nothing is: the reply is the one there was."""
    result, stop_id, broker = await play(tmp_path, door, state, caplog)

    (back,) = broker.working(audit())
    assert (back.order_type, back.action, back.quantity, back.aux_price) == ('STP', 'SELL', 100.0, 7.75)
    said = str(result.error)
    assert not result.is_success() and f'Previous protective order(s) re-placed as [{back.order_id}].' in said
    assert 'cancellation had been asked for' not in said and 'mmr cancel' not in said
    assert not [record for record in caplog.records if 'cancellation had been asked for' in record.getMessage()]


# ---------------------------------------------------------------------------
# 2. the same orders reach the broker whatever the word
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(DOORS))
async def test_what_reaches_the_broker_does_not_depend_on_whether_a_cancel_had_been_asked_for(
        tmp_path, door, caplog):
    """The orders sent (type, side, size, price, owner), in order, and what is working at the
    end are the same in every state. The cancels differ by the operator's own request
    and by nothing else: coordination asks for the stop's cancel once in every state."""
    seen = {}
    for state in STATES:
        result, stop_id, broker = await play(tmp_path / state, door, state, caplog)
        seen[state] = (_frames(broker), [(s.order_type, s.quantity) for s in broker.working(audit())],
                       broker.cancels[(0 if state in NOT_ASKED else 1):],
                       SAYS.sub('', _words(result)))
    assert all(seen[state] == seen['cancel-asked'] for state in STATES), seen
    frames, working, cancels, _said = seen['cancel-asked']
    own_type = DOORS[door][1]
    assert [frame[0] for frame in frames] == ['STP', own_type, 'STP'] and working == [('STP', 100.0)]
    assert cancels.count(stop_id) == 1


# ---------------------------------------------------------------------------
# 3. the sentence is filed by nobody
# ---------------------------------------------------------------------------

# Every word a reply is filed by, anywhere: the trader's own list, the executor's refusal and
# ambiguity vocabularies, the verdict markers the executor and the SDK look for, and the
# sentence of an exit that was NOT put back.
FILING_WORDS = sorted({word.lower() for word in (
    *Trader._REPLY_FILING_WORDS,
    *(word for words in submission_outcome._REFUSAL_WORDS.values() for word in words),
    *(word for words in submission_outcome._AMBIGUITY_WORDS.values() for word in words),
    'unknown', 'deferred', 'retryable', 'partial', 'rejected', 'not re-placed', 'not_submitted', 'not submitted',
    'nothing was sent', 'could not be restored', 'unprotected', 'not confirmed')})


def test_the_sentence_holds_no_word_a_reply_is_filed_by():
    sentence = restored_after_cancel_asked_sentence({8: 5, 9: 6})
    assert len(SAYS.findall(sentence)) == 2
    assert [word for word in FILING_WORDS if word in sentence.lower()] == []
    # ... nor a sentence the execution model reads an answer's cancelled orders from
    for pattern in (r'Working exit order\(s\) \[', r'PREVIOUS PROTECTION \[', r'A cancel WAS requested',
                    r'cancelled working', r'a cancel was requested'):
        assert not re.search(pattern, sentence)


@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(DOORS))
async def test_the_reply_is_filed_as_the_same_reply_without_the_sentence(tmp_path, door, caplog):
    """The reply with the sentence and the same reply with it taken out are filed alike by every
    reader: the executor's reading of the text for each kind of submission, the deferral it
    quotes, and each of the trader's filing words is in both or in neither."""
    result, _stop_id, _broker = await play(tmp_path, door, 'cancel-asked', caplog)
    said = _words(result)
    assert SAYS.search(said)
    without = SAYS.sub('', said)
    assert without != said
    for kind in submission_outcome.KINDS:
        for approve_started, not_submitted, recovered in itertools.product((False, True), repeat=3):
            facts = dict(kind=kind, approve_started=approve_started, raised=False, not_submitted=not_submitted,
                         order_ids_recovered=recovered)
            assert (submission_outcome.classify_submission(error_text=said, **facts)
                    == submission_outcome.classify_submission(error_text=without, **facts))
    assert submission_outcome.deferral_text(said) == submission_outcome.deferral_text(without) is None
    assert ([word for word in FILING_WORDS if word in said.lower()]
            == [word for word in FILING_WORDS if word in without.lower()])
    for marker in ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'REJECTED:', 'RETRYABLE'):
        assert said.count(marker) == without.count(marker)
    # the structured half of the reply: what it was in the state where nothing is said
    quiet, _stop, _broker = await play(tmp_path / 'quiet', door, 'not-asked', caplog)
    assert (result.is_success(), bool(result.not_submitted), getattr(result, 'warnings', None)) == (
        quiet.is_success(), bool(quiet.not_submitted), getattr(quiet, 'warnings', None))
    assert without == _words(quiet)


# ---------------------------------------------------------------------------
# 4. only an exit that IS back is named
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(DOORS))
async def test_an_exit_that_is_not_put_back_is_not_named_as_an_order_to_cancel(tmp_path, door, caplog):
    """The position is gone when the rejection comes (sold elsewhere): the stop is not put back,
    and there is no order to cancel again."""
    request, own_type = DOORS[door]
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        stop_id = await _a_stop_the_operator_asks_to_cancel(stack, 'cancel-asked')

        def verdict(trade):
            broker.hold(audit(), 0)
            broker.reject()(trade)
        broker.on_exchange(lambda sent: sent.order_type == own_type, verdict)
        with caplog.at_level(logging.WARNING):
            result = await request(stack)
        said = str(result.error)
        assert broker.working(audit()) == [] and f'[{stop_id}] not re-placed' in said
        assert 'cancellation had been asked for' not in said and 'mmr cancel' not in said
        assert not [record for record in caplog.records if LOGGED.search(record.getMessage())]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_log_line_claims_nothing_about_a_position_the_put_back_could_not_read(tmp_path, caplog):
    """`protect`, and the position cannot be read when the rejection comes: the stop goes back for
    what was left of it, and the trader says in so many words that the position was not read.
    The line about the cancel that had been asked for is said all the same - it is a fact about
    the ORDER - and says nothing about the position: on that pass no line may say it is held."""
    request, own_type = DOORS['protect']
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        stop_id = await _a_stop_the_operator_asks_to_cancel(stack, 'cancel-asked')

        def verdict(trade):
            broker._dark_reads = 1            # the put-back's read of the position fails
            broker.reject()(trade)
        broker.on_exchange(lambda sent: sent.order_type == own_type, verdict)
        with caplog.at_level(logging.WARNING):
            result = await request(stack)

        (back,) = broker.working(audit())
        assert (back.order_type, back.action, back.quantity, back.aux_price) == ('STP', 'SELL', 100.0, 7.75)
        said = [record.getMessage() for record in caplog.records]
        # the pass says that it did not read the position ...
        (unread,) = [line for line in said if 'is re-placed for what was left of it' in line]
        assert f'displaced protective order {stop_id} ' in unread and 'could not be read' in unread
        # ... and names the order whose cancellation had been asked for, in the log and in the reply
        (line,) = [line for line in said if LOGGED.search(line)]
        assert [int(number) for number in LOGGED.search(line).groups()] == [stop_id, back.order_id]
        assert line.endswith(f'- cancel order {back.order_id} if it is still not wanted '
                             f'(`mmr cancel {back.order_id}`)')
        (sentence,) = SAYS.finditer(str(result.error))
        assert [int(number) for number in sentence.groups()] == [back.order_id, stop_id, back.order_id, back.order_id]
        # ... and nothing on that pass asserts what was not read
        assert not [line for line in said if 'is still held' in line or 'exit is back' in line]
        assert 'is still held' not in sentence.group(0)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_put_back_that_a_later_re_placement_cancelled_again_is_lost_and_not_named(tmp_path, caplog):
    """A stop for 60 and a take-profit for 40 on 100 shares; the operator asks to cancel the stop;
    a close displaces both and the broker rejects it, 30 of the shares having been sold
    elsewhere meanwhile. The stop goes back for 60, the take-profit for 40 does not fit beside
    it on the 70 that are left, and its re-placement cancels the stop again. The stop is
    reported LOST under its old id: it is not working, so there is no order to cancel again.
    The take-profit, whose cancel nobody had asked for, is back and is not named either."""
    stack = staged_stack(tmp_path, held=100, gate=True)
    broker = stack.broker
    try:
        stop_id = await _a_stop_the_operator_asks_to_cancel(stack, 'not-asked', quantity=60)
        limit = await stack.api.place_standalone_order(
            audit(), 'SELL', 40, 'LMT', limit_price=14.5, order_ref=OPERATOR)
        assert limit.is_success() and broker.status(stop_id) == 'Submitted'
        limit_id = limit.obj.order.orderId
        _ask_to_cancel(stack, stop_id)

        def verdict(trade):
            broker.hold(audit(), 70)
            broker.reject()(trade)
        broker.on_exchange(lambda sent: sent.order_type == 'MKT', verdict)
        with caplog.at_level(logging.WARNING):
            result = await DOORS['direct'][0](stack)

        said = str(result.error)
        (back,) = broker.working(audit())
        assert (back.order_type, back.quantity) == ('LMT', 40.0) and back.order_id not in (stop_id, limit_id)
        # the stop was put back and cancelled again
        again = [s for s in broker.sent if s.order_type == 'STP'][-1]
        assert again.order_id != stop_id and again.quantity == 60.0 and broker.status(again.order_id) in TERMINAL
        assert f'Previous protective order(s) re-placed as [{back.order_id}].' in said
        assert f'PREVIOUS PROTECTION [{stop_id}] WAS CANCELLED AND COULD NOT BE RESTORED' in said
        assert not SAYS.search(said) and 'mmr cancel' not in said
        assert not [line for line in caplog.records if LOGGED.search(line.getMessage())]
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 5. the evidence, the record's entry and the words
# ---------------------------------------------------------------------------

class _Unreadable:
    @property
    def orderStatus(self):
        raise RuntimeError('the record of the order cannot be read')


class _StatusRaises:
    @property
    def status(self):
        raise ConnectionError('no status')


@pytest.mark.parametrize('trade, asked', [
    (SimpleNamespace(orderStatus=SimpleNamespace(status='PendingCancel')), True),
    *[(SimpleNamespace(orderStatus=SimpleNamespace(status=status)), False) for status in (
        'PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'ValidationError', 'ApiUpdate',
        'Disconnected', 'Filled', 'Cancelled', 'ApiCancelled', 'Inactive', '', 'pendingcancel', None, 7,
        b'PendingCancel', ['PendingCancel'])],
    (SimpleNamespace(orderStatus=None), False),
    (SimpleNamespace(), False),
    (None, False),
    (_Unreadable(), False),
    (SimpleNamespace(orderStatus=_StatusRaises()), False),
])
def test_a_cancel_is_outstanding_only_when_the_record_of_the_order_says_pending_cancel(trade, asked):
    assert cancel_outstanding(trade) is asked


def test_the_installed_order_library_writes_the_status_the_evidence_reads():
    """The REAL ``IB`` (ib_async, driven to API-ready with the gateway's own frames): this
    client's ``cancelOrder`` leaves the order's record ``PendingCancel`` until the broker
    answers; the broker's ``PendingCancel`` for a cancel asked for elsewhere does the same;
    the broker's next status of the order replaces it either way; and the broker's refusal of
    the cancel, which is an error and not a status, leaves it until that next status."""
    ib, gateway = real_ib()
    contract = Stock('AAA', 'SMART', 'USD', conId=1)

    def a_working_stop():
        trade = ib.placeOrder(contract, new_stop_order('SELL', 10, 9.0, account='DU_REVIEW_FAKE', tif='GTC'))
        assert not cancel_outstanding(trade)                    # sent, no word from the broker yet
        gateway.accept(trade.order.orderId, 'Submitted')
        assert not cancel_outstanding(trade)                    # working
        return trade

    asked_here = a_working_stop()
    ib.cancelOrder(asked_here.order)                            # what `mmr cancel` does
    assert cancel_outstanding(asked_here)
    gateway.status(asked_here.order.orderId, 'Cancelled')       # the broker confirms
    assert not cancel_outstanding(asked_here)

    asked_elsewhere = a_working_stop()
    gateway.status(asked_elsewhere.order.orderId, 'PendingCancel')
    assert cancel_outstanding(asked_elsewhere)
    gateway.status(asked_elsewhere.order.orderId, 'Submitted')  # the broker says it is working after all
    assert not cancel_outstanding(asked_elsewhere)

    # A cancel the broker REFUSES (10148: "cannot be cancelled") is not a status: the record
    # goes on reading PendingCancel until the broker's next status of the order. An exit put
    # back in that moment is named as one whose cancel was "asked for and not yet confirmed" -
    # true to the letter, of a cancel that was refused.
    refused = a_working_stop()
    ib.cancelOrder(refused.order)
    gateway.error(refused.order.orderId, 10148, 'OrderId that needs to be cancelled can not be cancelled')
    assert [entry.errorCode for entry in refused.log if entry.errorCode] == [10148]   # it reached the order
    assert cancel_outstanding(refused)
    gateway.status(refused.order.orderId, 'Submitted')
    assert not cancel_outstanding(refused)


def test_the_entry_is_a_plain_entry_to_every_reader_of_the_record():
    """It unpacks, compares and is filed like the tuple it is made from: with the cancelled
    exits, whatever the client id (another client's order is told apart by its id, as ever)."""
    contract, order = audit(), SimpleNamespace(orderId=5, clientId=7)
    entry = CancelAskedBeforeDisplaced((contract, order, 100.0))
    assert entry == (contract, order, 100.0) and tuple(entry) == (contract, order, 100.0)
    a, b, c = entry
    assert (a, b, c) == (contract, order, 100.0)
    assert split_displaced([entry], 7) == ([entry], [], [])
    assert split_displaced([entry], 9) == ([], [entry], [])


def test_only_the_plain_entry_of_an_exit_whose_cancel_was_outstanding_is_noted():
    """The record's entry is re-typed only for the bool True and only when it is the plain
    entry: an entry that already says what it is (another client's order, a cancel that was
    not confirmed) stays that, and is handled as it was."""
    contract, order = audit(), SimpleNamespace(orderId=5, clientId=7)
    plain = (contract, order, 100.0)
    noted = noting_a_cancel_asked_before(plain, True)
    assert type(noted) is CancelAskedBeforeDisplaced and noted == plain
    for asked in (False, None, 1, 'PendingCancel', [True]):
        assert noting_a_cancel_asked_before(plain, asked) is plain
    for kind in (CancelRequestForAnotherClientsOrder, CancelNotConfirmed, CancelAskedBeforeDisplaced):
        entry = kind(plain)
        assert noting_a_cancel_asked_before(entry, True) is entry
        assert noting_a_cancel_asked_before(entry, False) is entry
    # ... and the three kinds are still told apart by the reader of the record
    assert split_displaced([noted, CancelRequestForAnotherClientsOrder(plain), CancelNotConfirmed(plain)], 7) == (
        [noted], [CancelRequestForAnotherClientsOrder(plain)], [CancelNotConfirmed(plain)])


@pytest.mark.parametrize('cancel_asked', [None, {}, [], 'x', 7, [(8, 5)]])
def test_the_sentence_is_empty_when_there_is_nothing_to_say_or_nothing_that_can_be_read(cancel_asked):
    assert restored_after_cancel_asked_sentence(cancel_asked) == ''


def test_the_sentence_names_each_order_once_in_the_order_they_were_put_back():
    sentence = restored_after_cancel_asked_sentence({8: 5, 12: 6})
    assert [tuple(int(number) for number in found) for found in SAYS.findall(sentence)] == [
        (8, 5, 8, 8), (12, 6, 12, 12)]
    assert SAYS.sub('', sentence) == ''


def test_the_put_back_is_the_pair_it_was_to_a_caller_that_unpacks_two_lists():
    """``_PutBack`` stays (restored, lost); a caller that built one with four lists still can,
    and then nothing is said."""
    old = _PutBack([8], [], [], [])
    restored, lost = old
    assert (restored, lost, old.cancel_asked) == ([8], [], {})
    new = _PutBack([8], [], [], [], {8: 5})
    assert tuple(new) == ([8], []) and new.cancel_asked == {8: 5}
