"""Nothing is cancelled before every refusal that can be known in advance (fix unit D35).

Owner decision 4 (2026-12-13), first sentence: "Check first, restore on reject: no exit
cancelled before every refusal knowable in advance has passed". Reduction coordination
cancels the caller's own working exits to make room for a new one. The refusals that
depend only on what can be read beforehand - no order id to be had, an owner label that
names another request, an owner label that is not text, an order on the side its position
does not reduce - used to be met AFTER that cancel: the stop was gone and the order that
replaced it was never sent (BUG-05, BUG-30). They are asked first now: immediately
before coordination's first cancel, and only in a pass that has a cancel to make
(``Trader.prepare_broker_order``, and the side of the position as coordination has just
read it). A pass that cancels nothing - the order fits, or it is deferred - is what it
was, step for step.

Four parts.

1. THE RULE, as a table: refusal x door x book. No cancel request is written, every exit
   keeps its id and its terms, nothing is sent, the reply names no order and nothing is
   left reserved.

2. THE DIFFERENTIAL OF EXITS. Exits of every kind - a plain close, a partial close, an
   exit beside a working stop, the reduction half of a position-crossing order, a
   strategy's close, an emergency close, a `protect` - sent through the real stack in the
   states the unit touches, with everything the broker saw written down for the tree
   BEFORE the unit and for the tree with it. The file runs on both (``BEFORE`` tells them
   apart by whether the trader has ``prepare_broker_order``): it passed on e30fa015, a
   scratch worktree, against the first column and passes here against the second. Where
   the two columns differ the row says which sentence accepts it:

     X1  "no exit cancelled before every refusal knowable in advance has passed": the
         caller's working exits stay working, under their own ids, where the tree before
         cancelled them (and, on `protect`, re-placed them as new orders).
     X2  the same sentence, for an order on the side the position does not reduce.
     ID  an order id is asked for before the first cancel, so one is used up by a
         placement that then FAILS AFTER its cancel (the brief: an id taken for a
         placement that is not reserved "is simply not used (nothing was written for
         it)"): the next order's NUMBER is one higher. The orders, their sizes and their
         sequence are the same. After a deferral, and after anything that cancels
         nothing, the numbers are what they were (but for the deferral of part 4, made
         on the reading that follows the question: its number is not used either).

   Every other row is the same on both trees, the order numbers included. No row has an
   exit that the tree before sent and this one does not, and none has a working order
   cancelled here that stays working there.

3. WHAT STILL FOLLOWS A CANCEL, and the lines a wrong version of the unit would cross: a
   wrong-side order that FITS beside what is reserved is still sent (the side is asked
   where there is a cancel to make, not earlier); asking first writes nothing (no
   reservation is left by a deferred exit, or by one that failed after its cancel); an
   order reaches coordination with the id it ARRIVED with, so a new order still competes
   with a working order whose number the gateway hands out again.

4. THE WAIT THAT ASKING FIRST CAN MAKE. The order id is asked for before the first cancel,
   and the first order numbered on a connection waits for a journal read there. The
   cancel is decided on a reading of the book made after that wait, never on the one from
   before it: a stop that trades meanwhile is not cancelled for an exit that then has no
   room, and is still displaced by one that has.

Real stack throughout (tests/staged_broker.py): RPC entry, Trader, chokepoint, reduction
coordination, intent journal.
"""
import ast
import asyncio
import inspect
import textwrap
import threading

import pytest

from staged_broker import audit, names_order, staged_stack
from test_manual_orders_at_the_broker import Run
from trader.trading.executioner import TradeExecutioner
from trader.trading.trading_runtime import Trader

BEFORE = not hasattr(Trader, 'prepare_broker_order')        # the tree before fix unit D35

OPERATOR = 'proposal'              # the operator class: '', 'global', 'proposal', 'manual'
STRATEGY = 'orb_audit'             # a strategy is its own owner class
MARKET = {'order_type': 'MARKET'}

BOOKS = {
    'one-exit': [('STP', 100, {'aux_price': 8.25})],
    'two-exits': [('STP', 60, {'aux_price': 8.25}), ('LMT', 40, {'limit_price': 12.5})],
}


async def _place_book(stack, book, owner):
    """{broker order id: (type, side, quantity, stop price, limit price)} of the caller's exits."""
    placed = {}
    for order_type, quantity, price in BOOKS[book]:
        result = await stack.api.place_standalone_order(audit(), 'SELL', quantity, order_type,
                                                        order_ref=owner, **price)
        assert result.is_success(), result.error
        placed[result.obj.order.orderId] = (order_type, 'SELL', float(quantity),
                                            price.get('aux_price'), price.get('limit_price'))
    assert stack.broker.cancels == []
    return placed


def _working(stack):
    return {s.order_id: (s.order_type, s.action, s.quantity, s.aux_price, s.limit_price)
            for s in stack.broker.working(audit())}


def _reserved(stack):
    """(order id, side, quantity) of every reservation the journal holds for the account."""
    journal = stack.trader.server_order_journal()
    return sorted((row['order_id'], row['action'], row['quantity'])
                  for row in journal.reservations(stack.trader.ib_account))


DOORS = {
    'protect': lambda stack, label: stack.api.place_standalone_order(
        audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5, order_ref=label, client_intent_id='the-exit'),
    'close': lambda stack, label: stack.api.place_order_simple(
        audit(), 'SELL', equity_amount=None, quantity=100, limit_price=None, market_order=True,
        algo_name=label, client_intent_id='the-exit'),
    'approve': lambda stack, label: stack.api.place_expressive_order(
        audit(), 'SELL', 100, MARKET, algo_name=label, client_intent_id='the-exit'),
}


def _reads_short_from_now_on(stack, quantity=-40):
    """The position is long when the request is classified and reads SHORT when reduction
    coordination looks: it changed in between (the question coordination asks first - the
    unconfirmed sends - is where it changes here)."""
    count = stack.trader.unobserved_reduction_quantity

    async def then_the_position_has_reversed(contract, action):
        value = await count(contract, action)
        stack.broker.hold(audit(), quantity)
        return value

    stack.trader.unobserved_reduction_quantity = then_the_position_has_reversed


# refusal -> (the label the exit is sent under, the owner of the book it would displace,
#             what is arranged, what the reply says)
REFUSALS = {
    'no-order-id': (OPERATOR, OPERATOR, lambda stack: stack.broker.no_order_id(),
                    'broker order ID allocation requires a positive integer'),
    'label-names-another-request': ('proposal|mmr:someone-else', OPERATOR, lambda stack: None,
                                    'foreign broker reference is not a verified same-quantity modification'),
    'label-is-not-text': (7, '7', lambda stack: None, "argument of type 'int' is not"),
    'wrong-side-of-the-position': (OPERATOR, OPERATOR, _reads_short_from_now_on,
                                   'UNKNOWN: reduction already filled or reserved; reconcile intent'),
}


# ---------------------------------------------------------------------------
# 1. The rule: refusal x door x book
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('book', list(BOOKS))
@pytest.mark.parametrize('door', list(DOORS))
@pytest.mark.parametrize('refusal', list(REFUSALS))
async def test_a_refusal_that_can_be_known_in_advance_cancels_nothing(tmp_path, refusal, door, book):
    """The caller's own exits are working on all 100 shares and a new exit for all 100 would
    displace them - and meets a refusal that could be known before it did. No cancel
    request is written; every exit is the order it was, id and terms; nothing is sent;
    the reply names no order and speaks of no cancelled exit; nothing stays reserved for
    the refused order and no record of displaced exits is left."""
    label, book_owner, arrange, words = REFUSALS[refusal]
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, book, book_owner)
        reserved_before = _reserved(stack)
        arrange(stack)

        result = await DOORS[door](stack, label)

        assert not result.is_success() and words in str(result.error), result.error
        assert broker.cancels == [], f'{broker.cancels} cancelled for an exit that could not be placed'
        assert _working(stack) == before
        assert all(broker.status(order_id) == 'Submitted' for order_id in before)
        assert len(broker.sent) == len(before)
        assert not any(names_order(result, order_id) for order_id in before), result.error
        assert 'CANCELLED' not in str(result.error) and 're-placed' not in str(result.error)
        assert not result.warnings
        assert _reserved(stack) == reserved_before
        assert stack.trader.executioner.pop_displaced() == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 2. The differential of exits
# ---------------------------------------------------------------------------

def _no_order_id(stack):
    stack.broker.no_order_id()


async def _protect(stack, quantity, owner, order_type='STP', **price):
    result = await stack.api.place_standalone_order(
        audit(), 'SELL', quantity, order_type, order_ref=owner, **(price or {'aux_price': 8.25}))
    assert result.is_success(), result.error
    stack.broker.__dict__.setdefault('book_ids', set()).add(result.obj.order.orderId)
    return result.obj.order.orderId


def _direct(stack, quantity, intent='the-exit'):
    return stack.api.place_order_simple(audit(), 'SELL', equity_amount=None, quantity=quantity,
                                        limit_price=None, market_order=True, client_intent_id=intent)


def _approve(stack, quantity, owner=OPERATOR, intent='the-exit'):
    return stack.api.place_expressive_order(audit(), 'SELL', quantity, MARKET, algo_name=owner,
                                            client_intent_id=intent)


# Each scenario: the book (placed first, ids 1..n), what is arranged, the exit - and what
# the broker saw of it on each tree: (the replies' success, the cancels, the orders sent
# after the book as (id, type, side, quantity), the working orders that are left as
# (id, type, quantity)). One value: the same on both trees. A pair: (before, with).

async def _plain_close(stack):
    _no_order_id(stack)
    return [await _direct(stack, 100)]


async def _partial_close_that_fits(stack):
    await _protect(stack, 60, OPERATOR)
    _no_order_id(stack)
    return [await _direct(stack, 40)]


async def _close_beside_its_stop(stack):
    await _protect(stack, 100, OPERATOR)
    _no_order_id(stack)
    return [await _direct(stack, 100)]


async def _approve_beside_two_exits(stack):
    await _protect(stack, 60, OPERATOR)
    await _protect(stack, 40, OPERATOR, 'LMT', limit_price=12.5)
    _no_order_id(stack)
    return [await _approve(stack, 100)]


async def _reduction_of_a_crossing_order(stack):
    await _protect(stack, 100, OPERATOR)
    _no_order_id(stack)                                     # the reduction half gets no id
    return [await _approve(stack, 150)]


async def _strategy_close(stack):
    await _protect(stack, 100, STRATEGY, 'LMT', limit_price=12.5)
    _no_order_id(stack)
    return [await _approve(stack, 100, owner=STRATEGY, intent='close:orb_audit:100:1')]


async def _emergency_close(stack):
    await _protect(stack, 100, STRATEGY)
    _no_order_id(stack)
    return [await stack.api.emergency_close_position(audit().conId, 100.0, STRATEGY, 'emergency:probe')]


async def _protect_replacement(stack):
    await _protect(stack, 100, OPERATOR)
    _no_order_id(stack)
    return [await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', trailing_percent=5.5,
                                                   order_ref=OPERATOR)]


async def _close_behind_another_owners_stop(stack):
    await _protect(stack, 100, STRATEGY)
    _no_order_id(stack)
    return [await _direct(stack, 100)]


async def _close_on_the_wrong_side_beside_its_stop(stack):
    await _protect(stack, 100, OPERATOR)
    _reads_short_from_now_on(stack)
    return [await _direct(stack, 100)]


async def _close_on_the_wrong_side_that_fits(stack):
    await _protect(stack, 60, OPERATOR)
    _reads_short_from_now_on(stack, -100)
    return [await _direct(stack, 30)]


async def _close_on_the_wrong_side_with_nothing_working(stack):
    _reads_short_from_now_on(stack)
    return [await _direct(stack, 100)]


async def _close_that_displaces_its_stop(stack):
    await _protect(stack, 100, OPERATOR)
    return [await _direct(stack, 100)]


async def _deferred_close_and_the_close_after_it(stack):
    theirs = await _protect(stack, 100, STRATEGY)
    deferred = await _direct(stack, 100, intent='deferred')
    stack.broker.trader.client.ib.cancelOrder(stack.broker.trades[theirs].order)      # its owner retires it
    return [deferred, await _direct(stack, 100, intent='again')]


async def _failed_after_the_cancel_and_the_close_after_it(stack):
    await _protect(stack, 100, OPERATOR)
    stack.broker.position_unreadable_after_cancel()
    failed = await _direct(stack, 100, intent='failed')
    return [failed, await _direct(stack, 100, intent='again')]


DIFFERENTIAL = {
    # --- no order id to be had -------------------------------------------------------------
    'plain close': (_plain_close, {}, ([False], [], [], [])),
    'partial close that fits beside the stop': (
        _partial_close_that_fits, {}, ([False], [], [], [(1, 'STP', 60.0)])),
    'close beside its own stop [X1]': (
        _close_beside_its_stop, {},
        (([False], [1], [], []),
         ([False], [], [], [(1, 'STP', 100.0)]))),
    'approve close beside two exits [X1]': (
        _approve_beside_two_exits, {},
        (([False], [1, 2], [], []),
         ([False], [], [], [(1, 'STP', 60.0), (2, 'LMT', 40.0)]))),
    'reduction half of a position-crossing order [X1]': (
        _reduction_of_a_crossing_order, dict(gate=True),
        (([False], [1], [], []),
         ([False], [], [], [(1, 'STP', 100.0)]))),
    "a strategy's close beside its own exit [X1]": (
        _strategy_close, {},
        (([False], [1], [], []),
         ([False], [], [], [(1, 'LMT', 100.0)]))),
    "emergency close beside the strategy's stop [X1]": (
        _emergency_close, {},
        (([False], [1], [], []),
         ([False], [], [], [(1, 'STP', 100.0)]))),
    'protect replacement [X1]': (
        _protect_replacement, {},
        (([False], [1], [(2, 'STP', 'SELL', 100.0)], [(2, 'STP', 100.0)]),        # cancelled, put back as order 2
         ([False], [], [], [(1, 'STP', 100.0)]))),                               # never touched
    "close behind another owner's stop": (
        _close_behind_another_owners_stop, {}, ([False], [], [], [(1, 'STP', 100.0)])),
    # --- the position reads on the other side when coordination looks ---------------------
    'close on the wrong side beside its own stop [X2]': (
        _close_on_the_wrong_side_beside_its_stop, {},
        (([False], [1], [], []),
         ([False], [], [], [(1, 'STP', 100.0)]))),
    'close on the wrong side that fits beside the stop': (
        _close_on_the_wrong_side_that_fits, {},
        ([True], [], [(2, 'MKT', 'SELL', 30.0)], [(1, 'STP', 60.0), (2, 'MKT', 30.0)])),
    'close on the wrong side with nothing working': (
        _close_on_the_wrong_side_with_nothing_working, {},
        ([True], [], [(1, 'MKT', 'SELL', 100.0)], [(1, 'MKT', 100.0)])),
    # --- nothing in the way: the same orders, the same ids --------------------------------
    'close that displaces its own stop': (
        _close_that_displaces_its_stop, {},
        ([True], [1], [(2, 'MKT', 'SELL', 100.0)], [(2, 'MKT', 100.0)])),
    # --- a deferral, then the same close once the way is clear: the same order number -----
    'deferred close, then the close again': (
        _deferred_close_and_the_close_after_it, {},
        ([False, True], [1], [(2, 'MKT', 'SELL', 100.0)], [(2, 'MKT', 100.0)])),
    # --- a failure after the cancel, then the close again: one number was not used [ID] ---
    'close that fails after its cancel, then the close again [ID]': (
        _failed_after_the_cancel_and_the_close_after_it, {},
        (([False, True], [1], [(2, 'MKT', 'SELL', 100.0)], [(2, 'MKT', 100.0)]),
         ([False, True], [1], [(3, 'MKT', 'SELL', 100.0)], [(3, 'MKT', 100.0)]))),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('name', list(DIFFERENTIAL))
async def test_what_reaches_the_broker_for_an_exit_before_the_unit_and_with_it(tmp_path, name):
    scenario, stack_kwargs, expected = DIFFERENTIAL[name]
    if len(expected) == 2:
        expected = expected[0] if BEFORE else expected[1]
    stack = staged_stack(tmp_path, held=100, other_held=50, **stack_kwargs)
    broker = stack.broker
    try:
        replies = await scenario(stack)
        book = len(broker.__dict__.get('book_ids', ()))          # placed first, by _protect
        observed = (
            [reply.is_success() for reply in replies],
            list(broker.cancels),
            [(s.order_id, s.order_type, s.action, s.quantity) for s in broker.sent[book:]],
            sorted((s.order_id, s.order_type, s.quantity) for s in broker.working(audit())),
        )
        assert observed == expected, [str(reply.error) for reply in replies]
    finally:
        stack.close()


def test_the_differences_of_the_differential_are_the_ones_stated():
    """Every row with two columns is marked with the sentence that accepts it, and in each
    of them the tree with the unit cancels NO order the tree before left working and sends
    every order the tree before sent for the request (a `protect` that never cancelled its
    stop has no stop to put back: that re-placement is the one order no longer sent)."""
    differing = {name: row[2] for name, row in DIFFERENTIAL.items() if len(row[2]) == 2}
    assert sorted(name.rsplit('[', 1)[1].rstrip(']') for name in differing) == ['ID'] + ['X1'] * 6 + ['X2']
    assert all('[' not in name for name in DIFFERENTIAL if name not in differing)
    for name, (before, after) in differing.items():
        assert before[0] == after[0], f'{name}: a reply changed its success'
        assert set(after[1]) <= set(before[1]), f'{name}: a cancel the tree before did not make'
        restored = name.startswith('protect replacement')
        assert [row[1:] for row in after[2]] == ([] if restored else [row[1:] for row in before[2]]), name


# ---------------------------------------------------------------------------
# 3. What still follows a cancel, and the lines a wrong version would cross
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('door', list(DOORS))
async def test_a_failure_that_cannot_be_known_before_the_cancel_still_follows_it_and_names_what_is_gone(
        tmp_path, door):
    """Unchanged (rule 3): the position cannot be read once the caller's exits have been
    cancelled. Both cancels were made, nothing was sent, and the reply names both orders."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        before = await _place_book(stack, 'two-exits', OPERATOR)
        reserved_before = _reserved(stack)
        broker.position_unreadable_after_cancel()

        result = await DOORS[door](stack, OPERATOR)

        assert not result.is_success()
        assert 'UNKNOWN: broker inventory unreadable after cancellation' in str(result.error)
        assert sorted(broker.cancels) == sorted(before) and len(broker.sent) == len(before)
        assert all(names_order(result, order_id) for order_id in before), result.error
        # (the cancelled exits' own reservations may have been retired; nothing was ADDED)
        assert set(_reserved(stack)) <= set(reserved_before), 'the failed order left a reservation behind'
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_an_exit_that_is_deferred_leaves_no_reservation_and_no_order_behind(tmp_path):
    """A close deferred behind another owner's stop is what it was: nothing is cancelled
    for it, so nothing is asked ahead of a cancel, and it has reserved nothing - the journal
    holds the stop's reservation and no other, the intent holds no order, and the trader
    states that nothing was sent."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    try:
        theirs = await _protect(stack, 100, STRATEGY)
        reserved_before = _reserved(stack)

        deferred = await _direct(stack, 100)

        assert not deferred.is_success() and 'DEFERRED:' in str(deferred.error)
        assert deferred.not_submitted is True
        assert _reserved(stack) == reserved_before and [row[0] for row in reserved_before] == [theirs]
        row = stack.journal('the-exit')
        assert (row['status'], row['orders']) == ('RETRYABLE', [])
        assert stack.broker.cancels == [] and len(stack.broker.sent) == 1
        assert not getattr(stack.trader, '_intents_with_reserved_orders', {}).get('the-exit')
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_an_order_whose_new_id_is_the_number_of_a_working_order_still_competes_with_it(tmp_path):
    """Coordination leaves "the order itself" out of what competes by the id the order
    ARRIVED with - none, for a new order. An id asked for ahead of a cancel is not put on
    the order before its reservation, so it can never be mistaken for that. Here the
    gateway's counter hands out 1 again while order 1, a strategy's stop for all 100
    shares, is working. The operator's close is a new order: the stop holds its shares and
    the close is deferred behind it. Left out as "the order itself", the stop would not
    have competed and the close would have gone out in full beside it - 200 shares of
    exits on 100 held."""
    stack = staged_stack(tmp_path, held=100, other_held=50)
    broker = stack.broker
    try:
        theirs = await _protect(stack, 100, STRATEGY)
        assert theirs == 1
        broker._ids = iter(range(1, 100_000))               # the counter starts again: 1 is handed out twice

        result = await _direct(stack, 100)

        assert not result.is_success() and 'DEFERRED:' in str(result.error), result.error
        assert f'[{theirs} (owner {STRATEGY})]' in str(result.error)
        assert len(broker.sent) == 1 and broker.cancels == [] and broker.status(theirs) == 'Submitted'
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 4. The cancel is decided on a reading made AFTER the last wait
# ---------------------------------------------------------------------------
#
# Asking first has one real wait: the first order numbered on an IB connection - after
# every reconnect and every nightly gateway restart - reads the journal's highest order
# id in a thread (Trader._floor_order_ids), and so does every order while that read
# fails. The tree before the unit read the book and requested its cancel in one turn of
# the event loop; asked between the two, that wait let the book move under a decision
# already made (review of 2026-12-15, with nothing patched on the order path: the stop
# traded 20 while the read was out, its remaining 40 was then cancelled, the exit had
# nothing left to send beside a manual order of 90 - 80 held and no order of MMR's
# left). Reduction coordination reads the competing orders and the position again when
# that question has been answered and decides on THAT reading; nothing it awaits lies
# between that reading and the first cancel.
#
# Stated for both trees, like part 2. On the tree before the unit the journal is read
# after the cancel, so the stop cannot trade then: the scenario's event finds it
# cancelled. The difference in the first row is the one the unit's wait makes possible,
# and the answer on the fresh reading is the pass's own: deferred behind an order MMR
# did not place (owner decision 12), nothing cancelled for an exit that cannot be
# placed (owner decision 4).

def _the_stop_trades_while_the_order_id_floor_is_read(run, stop, journal_read):
    """The connection has not numbered an order yet. While the journal read that numbers
    the first one is out, the stop trades 20 - if it is still working then. The event is
    handed to the event loop from inside the read, so it happens only if the placement
    really gives the loop up there. ``journal_read``: 'answers', or 'fails' (the floor is
    then never marked, and every order reads again). Returns the list the event writes
    what it found to."""
    trader, broker = run.trader, run.broker
    loop = asyncio.get_running_loop()
    trader._order_id_floor_ib = None
    journal = trader.server_order_journal()
    read, found, happened = journal.max_order_id, [], threading.Event()

    def the_stop_trades():
        found.append(broker.status(stop))
        if found[-1] == 'Submitted':
            broker.fill(stop, 20)
        happened.set()

    def the_read(client_id):
        if not found:
            loop.call_soon_threadsafe(the_stop_trades)
            assert happened.wait(5), 'the event loop did not run while the journal was read'
        if journal_read == 'fails':
            raise OSError('the order journal cannot be read')
        return read(client_id)

    journal.max_order_id = the_read
    return found


@pytest.mark.asyncio
@pytest.mark.parametrize('journal_read', ['answers', 'fails'])
async def test_a_stop_that_trades_while_the_order_id_is_asked_for_is_not_cancelled_for_an_exit_that_then_has_no_room(
        tmp_path, journal_read):
    """100 held; the operator's stop SELL 60 (order 1); a manual TWS order SELL 90, which
    holds its shares and is never cancelled by MMR. `close` 100: on the reading it makes
    first, 10 shares are free once its own stop is displaced. While its order id is asked
    for the stop trades 20: 80 held, 90 of them the manual order's. Nothing is left for
    the close - so the stop's remaining 40 is NOT cancelled for it, and the close is
    deferred behind the manual order, having sent and reserved nothing."""
    run = Run(tmp_path, held=100, other_held=50)
    broker = run.broker
    try:
        stop = (await run.protect(audit(), 'SELL', 60, owner=OPERATOR)).obj.order.orderId
        run.manual(audit(), 'SELL', 90, 9001)
        reserved_before = _reserved(run.stack)
        found = _the_stop_trades_while_the_order_id_floor_is_read(run, stop, journal_read)

        reply = await run.direct(audit(), 'SELL', 100, client_intent_id='the-exit')

        sent = [(s.order_id, s.order_type, s.action, s.quantity) for s in broker.sent[1:]]
        if BEFORE:      # the journal was read after the cancel: the stop could not trade any more
            assert found == ['Cancelled'] and broker.cancels == [stop]
            assert reply.is_success() and sent == [(2, 'MKT', 'SELL', 10.0)]
            return
        assert found == ['Submitted'], 'the scenario did not happen: the stop was not working when it was to trade'
        assert broker.cancels == [], f'{broker.cancels} cancelled on a reading from before the wait'
        assert broker.status(stop) == 'Submitted'
        assert (float(broker.trades[stop].orderStatus.filled), float(broker.trades[stop].orderStatus.remaining)) \
            == (20.0, 40.0)
        assert broker.held(audit()) == 80.0 and sent == []
        assert not reply.is_success() and 'DEFERRED:' in str(reply.error), reply.error
        assert 'manual order (permId 9001' in str(reply.error), reply.error
        assert reply.not_submitted is True
        assert 'CANCELLED' not in str(reply.error) and not names_order(reply, stop), reply.error
        assert _reserved(run.stack) == reserved_before
        assert run.trader.executioner.pop_displaced() == []
        # the number asked for ahead of the cancel that was then not made is simply not used
        assert broker._allocated == 2 and [s.order_id for s in broker.sent] == [stop]
    finally:
        run.stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('journal_read', ['answers', 'fails'])
async def test_a_stop_that_trades_while_the_order_id_is_asked_for_is_still_displaced_by_an_exit_that_has_room(
        tmp_path, journal_read):
    """The twin, with nothing else working: the stop trades 20 while the close's order id
    is asked for, 80 are held and the stop's remaining 40 are the only thing in the way.
    The close is not withheld for it: the stop is cancelled and the close goes out for the
    80 that are held - the answer of a pass that met this book in the first place."""
    run = Run(tmp_path, held=100, other_held=50)
    broker = run.broker
    try:
        stop = (await run.protect(audit(), 'SELL', 60, owner=OPERATOR)).obj.order.orderId
        found = _the_stop_trades_while_the_order_id_floor_is_read(run, stop, journal_read)

        reply = await run.direct(audit(), 'SELL', 100, client_intent_id='the-exit')

        sent = [(s.order_id, s.order_type, s.action, s.quantity) for s in broker.sent[1:]]
        assert reply.is_success(), reply.error
        assert broker.cancels == [stop] and broker.status(stop) == 'Cancelled'
        if BEFORE:      # the journal was read after the cancel: the stop could not trade any more
            assert found == ['Cancelled'] and sent == [(2, 'MKT', 'SELL', 100.0)]
            return
        assert found == ['Submitted']
        assert float(broker.trades[stop].orderStatus.filled) == 20.0 and broker.held(audit()) == 80.0
        assert sent == [(2, 'MKT', 'SELL', 80.0)]
    finally:
        run.stack.close()


def test_the_book_is_read_after_the_last_wait_that_precedes_the_first_cancel():
    """Read off the source, so that a wait put back between the two is seen without a
    scenario that happens to move the book during it: in reduction coordination, after
    the last ``await`` that precedes the loop of cancels, the competing orders are read,
    then the position (whether the order fits), then the orders to cancel are picked -
    and that loop follows. True of the tree before the unit as well (its last wait was
    the question about unconfirmed sends, made again after the all-clients re-read)."""
    function = ast.parse(textwrap.dedent(inspect.getsource(TradeExecutioner._coordinate_reduction))).body[0]
    cancels = next(node for node in function.body if isinstance(node, ast.For)
                   and ast.unparse(node.iter) == 'own' and 'cancelOrder' in ast.unparse(node))
    before = [node for statement in function.body[:function.body.index(cancels)]
              for node in ast.walk(statement) if isinstance(node, (ast.expr, ast.stmt))]
    last_wait = max(node.lineno for node in before if isinstance(node, ast.Await))

    def first_after(line, what):
        found = sorted(node.lineno for node in before if node.lineno > line and what(node))
        assert found, f'not found after line {line} of the function'
        return found[0]

    def calls(name):
        return lambda node: isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == name

    orders_read = first_after(last_wait, calls('competing'))
    position_read = first_after(orders_read, calls('position_it_does_not_fit'))
    picked = first_after(position_read, lambda node: isinstance(node, ast.Assign) and any(
        isinstance(target, ast.Name) and target.id == 'own' for target in node.targets))
    assert last_wait < orders_read < position_read < picked < cancels.lineno
