"""After the broker rejects a replacement, the exits it cancelled go back - no larger than the position.

Owner decision 4 of 2026-12-13 (N1; BUG-05, BUG-30), the part this file holds:

    "after an IB rejection on an operator command the cancelled exits are put back no larger
    than the live position; `protect` restore gets the same clamp; executor and emergency
    closes only report"

Placing a new exit cancels the caller's own working exits that do not fit beside it. When
the broker then REJECTS the new exit:

  * `protect` put the cancelled exits back at the size they had, with no look at the
    position - a SELL STP 100 over the 40 shares that were left, or over a flat position,
    where it opens a short when it triggers (the chokepoint reads the position only when
    something else is working beside the order);
  * the operator's `approve` named them and put nothing back.

Now both put them back, each sized by ``reduction_capacity.restorable_quantity`` from what
was left of it and the position read at that moment: all that was left when that much is
held, the position when less is, and nothing - said as "no longer held", not as UNPROTECTED -
when the position is flat or on the side the order would add to. The executor's approve (a
strategy's owner name) and the emergency close report, as before, and an answer that has
not come is not a rejection.

A position that cannot be read at that moment is outside the answer and each door does what
it did: `protect` re-places what was left, the operator's approve re-places nothing.

Real stack throughout (tests/staged_broker.py): RPC entry, Trader, chokepoint, reduction
coordination, intent journal. The quantities and prices are invented.
"""
import asyncio
import itertools
import re
from types import SimpleNamespace

import pytest

from staged_broker import TERMINAL, audit, names_order, other, staged_stack
from test_displaced_record_one_placement import CLASSIFIER_WORDS, _filed
from trader.trading.trading_runtime import Trader, _PutBack

MARKET = {'order_type': 'MARKET'}
OPERATOR = 'proposal'          # the owner name `approve` stamps: the operator class
STRATEGY = 'orb_audit'         # a strategy is its own owner class

# The caller's working exits on 100 shares before the replacement.
BOOKS = {
    'one-exit': [('STP', 100, {'aux_price': 7.75})],
    'two-exits': [('STP', 60, {'aux_price': 7.75}), ('LMT', 40, {'limit_price': 13.5})],
}
# The position the restore reads: what the 100 shares have become while the replacement was
# on its way (sold elsewhere - the read is the only evidence, no fill of ours is involved).
POSITIONS = {'unchanged': 100, 'halved': 50, 'flat': 0, 'flipped': -30}

DOORS = {
    'protect': lambda stack, owner: stack.api.place_standalone_order(
        audit(), 'SELL', 100, 'TRAIL', trailing_percent=4.5, order_ref=owner),
    'approve': lambda stack, owner: stack.api.place_expressive_order(
        audit(), 'SELL', 100, MARKET, algo_name=owner, client_intent_id='the-close'),
    'emergency': lambda stack, owner: stack.api.emergency_close_position(audit().conId, 100.0, owner, 'the-close'),
}
IS_THE_REPLACEMENT = (lambda sent: sent.order_type in ('TRAIL', 'MKT'))


async def _place_book(stack, book, owner):
    """Place the book; {broker order id: (type, quantity, stop price, limit price)}."""
    placed = {}
    for order_type, quantity, price in BOOKS[book]:
        result = await stack.api.place_standalone_order(audit(), 'SELL', quantity, order_type,
                                                        order_ref=owner, **price)
        assert result.is_success(), result.error
        placed[result.obj.order.orderId] = (order_type, float(quantity), price.get('aux_price'),
                                            price.get('limit_price'))
    assert stack.broker.cancels == []
    return placed


def _working(stack):
    """(type, side, quantity, stop price, limit price) of every order at the exchange for AUDIT."""
    return sorted(((s.order_type, s.action, s.quantity, s.aux_price, s.limit_price)
                   for s in stack.broker.working(audit())), key=str)


def _rejected_with(broker, held=None, unreadable=0):
    """The broker rejects the replacement; by then the position is ``held`` (None: as it was),
    and the next ``unreadable`` position requests fail."""
    def verdict(trade):
        if held is not None:
            broker.hold(audit(), held)
        broker.reject()(trade)
        broker._dark_reads = unreadable
    broker.on_exchange(IS_THE_REPLACEMENT, verdict)


def _re_placed_ids(error):
    found = re.search(r're-placed as \[([\d, ]+)\]', str(error))
    return [int(n) for n in found.group(1).split(', ')] if found else []


# ---------------------------------------------------------------------------
# 1. The size: both doors, every position, both books
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('book', list(BOOKS))
@pytest.mark.parametrize('position', list(POSITIONS))
@pytest.mark.parametrize('door', ['protect', 'approve'])
async def test_what_is_put_back_never_exceeds_the_position_as_read(tmp_path, door, position, book):
    """The operator's exits work on 100 shares; a new exit for all 100 cancels them and the
    broker rejects it, by which time the position is what the parameter says.

      * whatever is working afterwards can never sell more than is held, and nothing is
        working on a position that is flat or short;
      * an exit the reply calls re-placed IS working;
      * every cancelled exit is accounted for in the reply: re-placed, not restored, or
        "not re-placed: AUDIT is no longer held" - which is never called UNPROTECTED."""
    held = POSITIONS[position]
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book, OPERATOR)
        _rejected_with(broker, held=held)

        result = await DOORS[door](stack, OPERATOR)

        assert not result.is_success()
        assert sorted(broker.cancels[:len(before)]) == sorted(before)          # they were cancelled for it
        working = broker.working(audit())
        assert all(s.action == 'SELL' for s in working)
        if held <= 0:
            assert working == [], f'{_working(stack)} is working over a position of {held}'
            assert 'not re-placed: AUDIT is no longer held' in result.error
            assert all(names_order(result, order_id) for order_id in before)
            assert 'UNPROTECTED' not in result.error and 're-placed as' not in result.error
        else:
            assert broker.working_reduction(audit()) <= held, f'{_working(stack)} over {held} held'
            assert working, 'something is held and none of its exits went back'
            re_placed = _re_placed_ids(result.error)
            assert re_placed and sorted(re_placed) == sorted(s.order_id for s in working)
            assert 'no longer held' not in result.error
        if held >= 100:
            # nothing changed: every exit is back on its own terms, as `protect` always left them
            assert _working(stack) == sorted((
                (kind, 'SELL', quantity, stop, limit) for kind, quantity, stop, limit in before.values()), key=str)
            assert 'UNPROTECTED' not in result.error
        assert broker.working(other()) == [] and stack.trader.executioner.pop_displaced() == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('door', ['protect', 'approve'])
@pytest.mark.parametrize('held, back', [(100, 100.0), (99.5, 99.5), (40, 40.0), (0.5, 0.5), (250, 100.0)])
async def test_one_stop_goes_back_for_the_position_or_for_what_was_left_whichever_is_less(tmp_path, door, held, back):
    """The case the decision names - "SELL STP 100 over 40 shares" - and its neighbours. The
    stop keeps its terms; only its size follows the position, and never above its own."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        (stop_id,) = await _place_book(stack, 'one-exit', OPERATOR)
        _rejected_with(broker, held=held)

        result = await DOORS[door](stack, OPERATOR)

        assert not result.is_success()
        (restored,) = broker.working(audit())
        assert (restored.order_type, restored.action, restored.quantity, restored.aux_price) == (
            'STP', 'SELL', back, 7.75)
        assert restored.order_id != stop_id and restored.owner == OPERATOR
        assert f're-placed as [{restored.order_id}]' in result.error and 'UNPROTECTED' not in result.error
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('door', ['protect', 'approve'])
async def test_a_part_filled_stop_goes_back_for_what_was_left_of_it_when_that_much_is_held(tmp_path, door):
    """A stop for 100 has filled 40: 60 are held and 60 remain on it. What was left - not what
    it was placed for - is the upper bound, and the position does not raise it."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        (stop_id,) = await _place_book(stack, 'one-exit', OPERATOR)
        broker.fill(stop_id, 40)
        assert broker.held(audit()) == 60
        broker.on_exchange(IS_THE_REPLACEMENT, broker.reject())

        if door == 'protect':
            result = await stack.api.place_standalone_order(audit(), 'SELL', 60, 'TRAIL', trailing_percent=4.5)
        else:
            result = await stack.api.place_expressive_order(
                audit(), 'SELL', 60, MARKET, algo_name=OPERATOR, client_intent_id='the-close')

        assert not result.is_success() and 're-placed as' in result.error
        assert [(s.order_type, s.quantity, s.aux_price) for s in broker.working(audit())] == [('STP', 60.0, 7.75)]
    finally:
        stack.close()


def _never_reports_what_is_left(stack, order_id):
    """The broker never states a remaining quantity for this order - not while it works, not
    when it ends (ib_async 3 leaves ``orderStatus.remaining`` None until TWS reports one). The
    record of a cancelled exit then carries none, and "what was left" is the order's own
    quantity. Answers the remaining quantities the record was read with."""
    broker = stack.broker
    trade = broker.trades[order_id]
    end = broker._end

    def ended(ending, status, **said):
        end(ending, status, **said)
        if ending is trade:
            ending.orderStatus.remaining = None
    broker._end = ended
    trade.orderStatus.remaining = None

    executioner = stack.trader.executioner
    read, seen = executioner.pop_displaced, []

    def reading():
        record = read()
        seen.extend(remaining for _contract, order, remaining in record if order.orderId == order_id)
        return record
    executioner.pop_displaced = reading
    return seen


@pytest.mark.asyncio
@pytest.mark.parametrize('door', ['protect', 'approve'])
@pytest.mark.parametrize('held, back', [(40, 40.0), (0.5, 0.5)])
async def test_a_stop_with_no_remaining_quantity_on_record_goes_back_for_the_position(tmp_path, door, held, back):
    """Rule 1 of the decision's size, its second half: "what was left" is the recorded remaining
    quantity, "or the order's own quantity when none was recorded". The broker never reported
    one for this stop, so the record carries none - and the clamp holds all the same: SELL STP
    100 goes back for the 40 shares that are held, not for its own 100 (the defect in the
    owner's words: "SELL STP 100 over 40 shares")."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        (stop_id,) = await _place_book(stack, 'one-exit', OPERATOR)
        recorded = _never_reports_what_is_left(stack, stop_id)
        _rejected_with(broker, held=held)

        result = await DOORS[door](stack, OPERATOR)

        assert not result.is_success()
        assert recorded == [0.0], 'the record was to carry no remaining quantity for the stop'
        (restored,) = broker.working(audit())
        assert (restored.order_type, restored.action, restored.quantity, restored.aux_price) == (
            'STP', 'SELL', back, 7.75)
        assert broker.working_reduction(audit()) <= held
        assert f're-placed as [{restored.order_id}]' in result.error and 'UNPROTECTED' not in result.error
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('door', ['protect', 'approve'])
async def test_a_stop_with_no_remaining_quantity_on_record_goes_back_whole_when_that_much_is_held(tmp_path, door):
    """... and with the 100 still held it goes back for its own quantity, as it always did."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        (stop_id,) = await _place_book(stack, 'one-exit', OPERATOR)
        recorded = _never_reports_what_is_left(stack, stop_id)
        _rejected_with(broker)

        result = await DOORS[door](stack, OPERATOR)

        assert not result.is_success() and recorded == [0.0]
        assert [(s.order_type, s.quantity, s.aux_price) for s in broker.working(audit())] == [('STP', 100.0, 7.75)]
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 2. The operator's approve: what the reply and the journal say
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('book', list(BOOKS))
async def test_a_rejected_operator_close_keeps_its_reply_and_gains_the_restore_sentence(tmp_path, book):
    """The reply is the failure it always was - the trader's UNKNOWN for an intent whose order
    reached the broker, the rejection, the entry's status - followed by ONE sentence that
    lists the re-placed orders. The re-placed orders are reserved under the intent that
    cancelled them, and nothing is left on record for a later request."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book, OPERATOR)
        _rejected_with(broker)

        result = await DOORS['approve'](stack, OPERATOR)

        back = [s for s in broker.sent[len(before) + 1:]]
        assert [(s.order_type, s.quantity) for s in back] == [(kind, quantity) for kind, quantity, *_ in before.values()]
        assert result.error == (f'UNKNOWN: intent the-close: Order rejected by IB (entry status=Inactive). '
                                f'Previous protective order(s) re-placed as {[s.order_id for s in back]}.')
        assert 'Working exit order(s)' not in result.error and not result.warnings
        assert result.client_intent_id == 'the-close' and result.not_submitted is not True
        row = stack.journal('the-close')
        assert row['status'] == 'UNKNOWN'
        assert all(s.intent == 'the-close' for s in back)
        assert {s.order_id for s in back} <= {int(order['orderId']) for order in row['orders']}
        assert stack.trader.executioner.pop_displaced() == []
        assert stack.trader._order_lock_owner is None
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_reduction_of_an_operators_crossing_order_puts_its_stop_back_when_it_is_rejected(tmp_path):
    """SELL 130 against 100 held, the operator's stop working: the reduction of 100 cancels
    the stop and the broker rejects it. The halves of a position-crossing order inherit the
    door: the stop goes back, and the opening 30 is not attempted, as before."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        (stop_id,) = await _place_book(stack, 'one-exit', OPERATOR)
        _rejected_with(broker)

        result = await stack.api.place_expressive_order(
            audit(), 'SELL', 130, MARKET, algo_name=OPERATOR, client_intent_id='crossing')

        assert not result.is_success() and 'was NOT attempted' in result.error
        assert [(s.order_type, s.quantity) for s in broker.sent[1:]] == [('MKT', 100.0), ('STP', 100.0)]
        (restored,) = broker.working(audit())
        assert (restored.order_type, restored.quantity, restored.aux_price) == ('STP', 100.0, 7.75)
        assert f're-placed as [{restored.order_id}]' in result.error
        assert stack.trader.executioner.pop_displaced() == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_rejected_opening_half_never_puts_back_what_its_closing_half_replaced(tmp_path):
    """SELL 130 against 100 held: the reduction of 100 goes out (the stop is cancelled for it)
    and the broker rejects the OPENING 30. The record that half finds is its closing half's,
    which is at the broker: a stop put back beside it would displace the working close. The
    stop is named as replaced, as before, and nothing is sent after the rejection."""
    stack = staged_stack(tmp_path, held=100, other_held=50, gate=True)
    broker = stack.broker
    try:
        (stop_id,) = await _place_book(stack, 'one-exit', OPERATOR)
        broker.on_exchange(lambda sent: sent.order_type == 'MKT' and sent.quantity == 30.0, broker.reject())

        result = await stack.api.place_expressive_order(
            audit(), 'SELL', 130, MARKET, algo_name=OPERATOR, client_intent_id='crossing')

        assert [(s.order_type, s.quantity) for s in broker.sent[1:]] == [('MKT', 100.0), ('MKT', 30.0)]
        assert [(s.order_type, s.quantity) for s in broker.working(audit())] == [('MKT', 100.0)]
        assert broker.cancels[0] == stop_id and broker.status(stop_id) in TERMINAL
        assert names_order(result, stop_id) and 're-placed as' not in str(result.error)
        assert stack.trader.executioner.pop_displaced() == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 3. The doors that only report, and the answer that has not come
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('book', list(BOOKS))
@pytest.mark.parametrize('door, owner', [('approve', STRATEGY), ('emergency', STRATEGY), ('emergency', OPERATOR)],
                         ids=['executors-approve', 'emergency-of-a-strategy', 'emergency-of-the-operator'])
async def test_the_executors_approve_and_the_emergency_close_only_report(tmp_path, door, owner, book):
    """"executor and emergency closes only report": the broker rejects the close, nothing is
    sent after the rejection, and the reply names every exit it cancelled. (The executor
    re-places its own stop on its next pass.)"""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book, owner)
        _rejected_with(broker)

        result = await DOORS[door](stack, owner)

        assert not result.is_success()
        assert [(s.order_type, s.quantity) for s in broker.sent[len(before):]] == [('MKT', 100.0)]
        assert broker.working(audit()) == []
        assert all(names_order(result, order_id) for order_id in before)
        assert 're-placed as' not in result.error and ' were NOT re-placed' in result.error
        assert stack.trader.executioner.pop_displaced() == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('book', list(BOOKS))
async def test_an_answer_that_has_not_come_is_not_a_rejection_and_nothing_is_put_back(tmp_path, book):
    """The broker says nothing about the operator's close inside the wait. The close is placed
    and may be working: an exit put back beside it would cancel it. Nothing is sent after
    it, and the cancelled exits are named as replaced, as before."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book, OPERATOR)
        broker.on_exchange(IS_THE_REPLACEMENT, broker.silent)

        result = await DOORS['approve'](stack, OPERATOR)

        assert result.is_success(), result.error
        assert [(s.order_type, s.quantity) for s in broker.sent[len(before):]] == [('MKT', 100.0)]
        assert [(s.order_type, s.quantity) for s in broker.working(audit())] == [('MKT', 100.0)]
        assert len(result.warnings) == len(before) and all(names_order(result, order_id) for order_id in before)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_an_operator_close_that_cancelled_nothing_says_nothing_about_exits_when_it_is_rejected(tmp_path):
    """No exit of the operator's was working: the reply is the rejection and nothing else."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        _rejected_with(stack.broker)
        result = await DOORS['approve'](stack, OPERATOR)
        assert result.error == 'UNKNOWN: intent the-close: Order rejected by IB (entry status=Inactive)'
        assert [(s.order_type, s.quantity) for s in stack.broker.sent] == [('MKT', 100.0)]
    finally:
        stack.close()


_REPLIES = (
    'UNKNOWN: intent the-close: Order rejected by IB (entry status=Inactive)',
    'Order rejected by IB (entry status=Cancelled)',
    'IB REJECTED protective TRAIL SELL 100 AUDIT (order 5): Order rejected - reason: test.',
)


@pytest.mark.parametrize('lists', list(itertools.product([[], [41, 42]], repeat=4))[1:],
                         ids=lambda lists: '-'.join(name for name, ids in zip(
                             ('re-placed', 'lost', 'not-held', 'unread'), lists) if ids))
def test_the_put_back_sentences_change_no_reading_of_a_reply(lists):
    """Whatever the put-back found - exits re-placed, exits that could not be restored, exits
    with no position left, exits whose position could not be read, in any combination - the
    sentences it appends bring in none of the words a reader files a reply by: the trader's
    journal status, ``MMR.approve``'s UNKNOWN test and the executor's filing of the reply are
    what they were without them."""
    restored, lost, not_held, unread = lists

    class Runtime:
        _account_for_displaced = Trader._account_for_displaced
        trading_runtime_ib_client_id = 7

        async def _restore_displaced(self, displaced):
            return _PutBack(list(restored), list(lost), list(not_held), list(unread))

    record = [(SimpleNamespace(symbol='AUDIT'), SimpleNamespace(orderId=41, clientId=7), 100.0)]
    note = asyncio.run(Runtime()._account_for_displaced(record, 'AUDIT', restore=True))

    assert ('re-placed as [41, 42].' in note) is bool(restored)
    assert ('COULD NOT BE RESTORED' in note and 'UNPROTECTED' in note) is bool(lost)
    assert (' Previous protective order(s) [41, 42] not re-placed: AUDIT is no longer held.' in note) is bool(not_held)
    assert (' Working exit order(s) [41, 42] were CANCELLED to make room for this placement and were NOT '
            're-placed: check `mmr orders` and re-protect AUDIT if it is still held.' in note) is bool(unread)
    assert [word for word in CLASSIFIER_WORDS if word.lower() in note.lower()] == []
    for reply in _REPLIES:
        for not_submitted in (False, True):
            assert _filed(f'{reply.rstrip(".")}.{note}', not_submitted) == _filed(reply, not_submitted)


# ---------------------------------------------------------------------------
# 4. The door is not part of what an intent is
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_the_door_is_not_hashed_into_the_intent(tmp_path):
    """The same close claimed through the RPC boundary (which states the door) and through the
    trader with no statement at all is ONE intent: the journal keeps the same fingerprint for
    both, so an intent claimed before this change is the same intent after it."""
    fingerprints = []
    for name, states_the_door in (('with', True), ('without', False)):
        (tmp_path / name).mkdir()
        stack = staged_stack(tmp_path / name, held=100, other_held=50)
        try:
            if states_the_door:
                result = await DOORS['approve'](stack, OPERATOR)
            else:
                result = await stack.trader.place_expressive_order(
                    audit(), 'SELL', 100, MARKET, algo_name=OPERATOR, client_intent_id='the-close')
            assert result.is_success(), result.error
            fingerprints.append(stack.journal('the-close')['fingerprint'])
        finally:
            stack.close()
    assert fingerprints[0] and fingerprints[0] == fingerprints[1]


# ---------------------------------------------------------------------------
# 5. A position that cannot be read: each door does what it did
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('book', list(BOOKS))
async def test_protect_re_places_what_was_left_when_the_position_cannot_be_read(tmp_path, book):
    """Outside the owner's answer ("no larger than the live position" cannot be established),
    so `protect` does what it did before the clamp: every exit back on its own terms."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book, OPERATOR)
        _rejected_with(broker, unreadable=1)

        result = await DOORS['protect'](stack, OPERATOR)

        assert not result.is_success() and 're-placed as' in result.error
        assert _working(stack) == sorted((
            (kind, 'SELL', quantity, stop, limit) for kind, quantity, stop, limit in before.values()), key=str)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_protect_re_places_what_was_LEFT_of_a_part_filled_stop_when_the_position_cannot_be_read(tmp_path):
    """"What was left", not what the stop was placed for: 40 of the stop's 100 have filled, 60
    are held and 60 remain on it. The broker rejects the replacement and the position cannot
    be read: `protect` does what it did before the clamp and the stop goes back for the 60
    that were left of it - its own 100 would be a SELL STP 100 over 60 shares."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        (stop_id,) = await _place_book(stack, 'one-exit', OPERATOR)
        broker.fill(stop_id, 40)
        assert broker.held(audit()) == 60
        _rejected_with(broker, unreadable=1)

        result = await stack.api.place_standalone_order(audit(), 'SELL', 60, 'TRAIL', trailing_percent=4.5)

        assert not result.is_success() and 're-placed as' in result.error
        assert [(s.order_type, s.action, s.quantity, s.aux_price) for s in broker.working(audit())] == [
            ('STP', 'SELL', 60.0, 7.75)]
        assert broker._dark_reads == 0, 'the restore was to find the position unreadable'
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('book', list(BOOKS))
async def test_the_operators_approve_re_places_nothing_when_the_position_cannot_be_read(tmp_path, book):
    """... and the operator's approve does what IT did: nothing is sent after the rejection and
    the reply names every cancelled exit, in the sentence it always used."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book, OPERATOR)
        _rejected_with(broker, unreadable=len(before))

        result = await DOORS['approve'](stack, OPERATOR)

        assert not result.is_success()
        assert [(s.order_type, s.quantity) for s in broker.sent[len(before):]] == [('MKT', 100.0)]
        assert broker.working(audit()) == []
        assert all(names_order(result, order_id) for order_id in before)
        assert ' were NOT re-placed: check `mmr orders` and re-protect AUDIT if it is still held.' in result.error
        assert 're-placed as' not in result.error and 'no longer held' not in result.error
        assert stack.trader.executioner.pop_displaced() == []
    finally:
        stack.close()
