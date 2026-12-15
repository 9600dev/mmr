"""No opening order goes out on the strength of the in-memory journal (BUG-12).

Every order is reserved before it can reach the broker. When the durable
journal cannot be written the Trader keeps an EXIT's reservation in memory
(``EmergencyOrderJournal``: "deliberately cannot authorize opens") and refuses
an open. From then on the in-memory journal is the journal of that intent, and
a reservation in memory cannot fail - so nothing refused the intent's NEXT
order, whatever it was. Two ways an opening order got there:

  * the flip: SELL 150 against 100 held is a reduction of 100 and an opening
    of 50 under one intent. The reduction's durable reservation fails, it goes
    out remembered in memory, and the opening half was reserved in memory
    behind it and sent - a short of 50 that no durable record knew about;
  * the retry: a close claimed in memory during an outage is deferred (another
    owner's stop holds the shares, nothing is sent). The stop fills, the
    account is flat, the caller asks again under the same id: the claim is
    still the one in memory, and the same SELL - now an opening - went out
    with no durable intent row at all.

Now an order the chokepoint's token calls opening is refused before it is
reserved anywhere, as soon as its intent is on the in-memory journal
(``Trader.reserve_broker_order``). The reduction that was placed stands.

First the rule itself, asked of ``reserve_broker_order`` directly: an exit and
an opening under every journal an order can meet. Part 1 then pins the flip,
Part 2 the retry and the direct order whose position went while it was being
placed. Part 3 is the whole table - three ways in (the expressive path, the
same through its RPC handler, the direct path), three kinds of order, seven
states of storage - with one statement over it: a share that opens exposure is
at the broker only if the durable journal holds its reservation. Part 4 says
the same over generated histories. Part 5 pins what the caller is told.

What still goes out in the same states - every exit - is in
``test_exits_under_the_in_memory_journal.py``.

The real Trader, chokepoint, coordinator and journals run throughout
(``in_memory_journal_world``); only the broker is a fake.
"""
import collections
import logging
import sqlite3

import pytest
from hypothesis import HealthCheck, Phase, given, settings, strategies as st
from ib_async import Order

from in_memory_journal_world import (
    CLIENT_ID,
    HEALTHY,
    NO_CLAIM,
    NO_EXIT_RESERVATION,
    NO_OPENING_RESERVATION,
    NO_RESERVATION,
    UNREACHABLE,
    desk,
    option,
    outcome_of,
    reducible,
    run,
    stock,
)
from trader.data.server_order_journal import EmergencyOrderJournal
from trader.trading.trading_runtime import _CURRENT_INTENT, _CURRENT_JOURNAL

# What the caller is told, word for word: this text travels to the operator unchanged.
REFUSAL = ('order journal degraded: the in-memory emergency journal is in force for this intent; '
           'an opening order requires a durable reservation and was not sent')

# What storage does when it fails. None of them is a ValueError: that type is
# how a journal says "this reservation contradicts one I hold".
STORAGE_FAILURES = [
    pytest.param(lambda: OSError('database or disk is full'), id='disk-full'),
    pytest.param(lambda: sqlite3.OperationalError('database is locked'), id='locked'),
    pytest.param(lambda: TimeoutError('journal write timed out'), id='timeout'),
]
PATHS = ['expressive', 'rpc_expressive', 'simple']
# (instrument, position held, side that crosses it, size asked for)
FLIPS = [pytest.param(stock, 100, 'SELL', 150, id='long-100-sell-150'),
         pytest.param(stock, -60, 'BUY', 85, id='short-60-buy-85'),
         pytest.param(option, -3, 'BUY', 5, id='short-3-options-buy-5')]


# ===========================================================================
# The rule itself
# ===========================================================================
# ``Trader.reserve_broker_order`` asked directly: an exit and an opening, for
# every journal an order can meet. Five of the eight cells reserve as they
# always did; one is the refusal; the other two are an order with no intent,
# which is reserved nowhere. An in-memory journal exists on the trader in
# every cell: what decides is the journal of the INTENT, not that one exists.

NO_INTENT = 'the order has no intent'
NOT_CHOSEN = 'an intent whose journal has not been chosen'
DURABLE = 'the durable journal'
IN_MEMORY = 'the in-memory journal'


@pytest.mark.asyncio
@pytest.mark.parametrize('is_exit', [True, False], ids=['an-exit', 'an-opening'])
@pytest.mark.parametrize('in_force', [NO_INTENT, NOT_CHOSEN, DURABLE, IN_MEMORY])
async def test_what_the_reservation_does_for_an_exit_and_for_an_opening_under_every_journal(in_force, is_exit):
    with desk({100: 100}) as d:
        server = d.server
        durable, memory = server.server_order_journal(), EmergencyOrderJournal()
        server._emergency_order_journal = memory
        journal = {NO_INTENT: None, NOT_CHOSEN: None, DURABLE: durable, IN_MEMORY: memory}[in_force]
        (journal or durable).claim('the-intent', 'payload', server.ib_account)
        order = Order(action='SELL', totalQuantity=10, orderType='MKT', account=server.ib_account,
                      orderRef='orb_wds')
        intent_token = _CURRENT_INTENT.set(None if in_force == NO_INTENT else 'the-intent')
        journal_token = _CURRENT_JOURNAL.set(journal)
        try:
            if (in_force, is_exit) == (IN_MEMORY, False):
                with pytest.raises(RuntimeError) as refusal:
                    await server.reserve_broker_order(order, is_exit=is_exit, contract=stock())
                assert type(refusal.value) is RuntimeError and str(refusal.value) == REFUSAL
            else:
                await server.reserve_broker_order(order, is_exit=is_exit, contract=stock())
        finally:
            _CURRENT_JOURNAL.reset(journal_token)
            _CURRENT_INTENT.reset(intent_token)

        reserved = [(1, 'SELL', 10.0, int(is_exit))]
        if in_force == NO_INTENT or (in_force, is_exit) == (IN_MEMORY, False):
            # Nothing is written, no order id is taken, the order is untouched.
            assert d.durable() == [] and d.in_memory() == []
            assert (order.orderId, order.orderRef) == (0, 'orb_wds') and d.next_order_id() == 1
        else:
            assert d.in_memory() == (reserved if in_force == IN_MEMORY else [])
            assert d.durable() == ([] if in_force == IN_MEMORY else reserved)
            assert (order.orderId, order.orderRef) == (1, 'orb_wds|mmr:the-intent')


# ===========================================================================
# Part 1: the flip
# ===========================================================================

@pytest.mark.asyncio
@pytest.mark.parametrize('failure', STORAGE_FAILURES)
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('instrument,held,action,quantity', FLIPS)
async def test_a_flip_whose_reduction_is_kept_in_memory_closes_the_position_and_opens_nothing(
        instrument, held, action, quantity, path, failure):
    closing, opening = float(abs(held)), float(quantity - abs(held))
    with desk({instrument().conId: held}) as d:
        with d.storage(NO_RESERVATION, failure()):
            result = await d.ask(path, action, quantity, 'flip-1', contract=instrument())

        assert d.sent() == [(action, closing)], 'the reduction, and not one share beyond the position'
        # The caller is told both halves: the close went out, the opening did not.
        outcome = outcome_of(result)
        assert outcome['reduction'] == dict(status='SUBMITTED', quantity=closing, order_ids=[1])
        assert (outcome['opening']['status'], outcome['opening']['quantity']) == ('REJECTED', opening)
        assert outcome['opening']['error'].endswith(REFUSAL)
        assert str(result.error).startswith('PARTIAL:')
        assert not getattr(result, 'not_submitted', False), 'an order of this intent IS at the broker'
        # Nothing of the opening half is on any book ...
        assert d.in_memory() == [(1, action, closing, 1)] and d.durable() == []
        claim = d.memory.get('flip-1')
        assert (claim['status'], claim['orders']) == ('PARTIAL', [dict(orderId=1, clientId=CLIENT_ID)])
        # ... and it took no order id: it was refused before one was allocated.
        assert d.next_order_id() == 2


@pytest.mark.asyncio
async def test_no_leg_of_a_bracket_for_the_new_position_goes_out_either():
    """The opening half carries the exit legs of the position it would open.
    They are placed after their entry, so none of the three exists."""
    spec = dict(order_type='LIMIT', limit_price=9.9, exit_type='BRACKET', take_profit_price=8.0,
                stop_loss_price=11.0)
    with desk({100: 100}) as d:
        with d.storage(NO_RESERVATION):
            result = await d.expressive('SELL', 150, 'flip-1', spec=spec)

        assert d.sent() == [('SELL', 100.0)]
        assert d.orders[0]['orderType'] == 'LMT' and 'parentId' not in d.orders[0]
        assert outcome_of(result)['opening']['status'] == 'REJECTED'
        assert d.in_memory() == [(1, 'SELL', 100.0, 1)] and d.durable() == []


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('instrument,held,action,quantity', FLIPS)
async def test_with_healthy_storage_a_flip_is_what_it_was(instrument, held, action, quantity, path):
    """Both halves go out, both reserved durably, and nothing is kept in memory."""
    closing, opening = float(abs(held)), float(quantity - abs(held))
    with desk({instrument().conId: held}) as d:
        result = await d.ask(path, action, quantity, 'flip-1', contract=instrument())

        assert result.is_success(), result.error
        assert d.sent() == [(action, closing), (action, opening)]
        assert d.durable() == [(1, action, closing, 1), (2, action, opening, 0)]
        assert d.memory is None
        outcome = outcome_of(result)
        assert outcome['reduction'] == dict(status='SUBMITTED', quantity=closing, order_ids=[1])
        assert outcome['opening'] == dict(status='SUBMITTED', quantity=opening, order_ids=[2])


# ===========================================================================
# Part 2: the retry, and the position that went
# ===========================================================================

async def _a_close_deferred_under_a_claim_in_memory(d, path, outage):
    """A close asked for while the journal cannot take its claim: claimed in
    memory, and deferred because another owner's stop holds every share."""
    await d.books_are_read()
    stop = d.foreign_working_stop(100)
    with d.storage(outage):
        first = await d.ask(path, 'SELL', 100, 'the-close')
    assert not first.is_success() and 'DEFERRED:' in str(first.error) and d.sent() == []
    assert d.memory.get('the-close')['status'] == 'RETRYABLE'
    return stop


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', [UNREACHABLE, NO_CLAIM])
@pytest.mark.parametrize('path', PATHS)
async def test_a_close_claimed_in_memory_and_retried_after_the_position_has_gone_opens_nothing(path, outage):
    with desk({100: 100}) as d:
        stop = await _a_close_deferred_under_a_claim_in_memory(d, path, outage)
        stop.orderStatus.status = 'Filled'              # the stop fills: the account is flat
        d.held[100] = 0

        again = await d.ask(path, 'SELL', 100, 'the-close')         # storage is healthy again

        assert d.sent() == [], 'a short was opened under a claim that exists only in memory'
        assert not again.is_success() and str(again.error).endswith(REFUSAL)
        assert d.in_memory() == [] and d.durable() == []
        assert d.memory.get('the-close')['status'] == 'REJECTED'
        assert d.next_order_id() == 1, 'no order id was taken'
        # ...and asking once more changes nothing.
        once_more = await d.ask(path, 'SELL', 100, 'the-close')
        assert not once_more.is_success() and d.sent() == [] and d.in_memory() == []


@pytest.mark.asyncio
async def test_the_refused_retry_says_that_nothing_was_sent():
    """What the executor files it by: REJECTED (the request is free to be made
    again under a new id), not UNKNOWN and not a deferral of the same id."""
    with desk({100: 100}) as d:
        stop = await _a_close_deferred_under_a_claim_in_memory(d, 'rpc_expressive', UNREACHABLE)
        stop.orderStatus.status = 'Filled'
        d.held[100] = 0

        again = await d.rpc_expressive('SELL', 100, 'the-close')

        assert again.not_submitted is True and again.client_intent_id == 'the-close'
        assert 'UNKNOWN' not in str(again.error) and 'DEFERRED' not in str(again.error)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_close_claimed_in_memory_and_retried_after_the_position_has_shrunk_closes_what_is_left(path):
    """60 of the stop's 100 filled before it was cancelled: 40 are held. The
    retry is now a reduction of 40 and an opening of 60."""
    with desk({100: 100}) as d:
        stop = await _a_close_deferred_under_a_claim_in_memory(d, path, UNREACHABLE)
        stop.orderStatus.status = 'Cancelled'
        d.held[100] = 40

        again = await d.ask(path, 'SELL', 100, 'the-close')

        assert d.sent() == [('SELL', 40.0)]
        outcome = outcome_of(again)
        assert outcome['reduction'] == dict(status='SUBMITTED', quantity=40.0, order_ids=[1])
        assert (outcome['opening']['status'], outcome['opening']['quantity']) == ('REJECTED', 60.0)
        assert outcome['opening']['error'].endswith(REFUSAL)
        assert d.in_memory() == [(1, 'SELL', 40.0, 1)] and d.durable() == []


@pytest.mark.asyncio
async def test_a_direct_reduction_whose_position_goes_before_it_is_placed_is_not_sent_as_an_opening():
    """mmr sell while the claim cannot be written: a reduction when it is
    claimed (in memory) and when it is planned. The position goes while the
    quote is awaited, so the executioner, which classifies again, calls the
    order an opening - and it was sent, reserved in memory.

    Integration, batch 15, for fix unit D41 (BUG-66; the owner's decision 16a
    of 2026-12-13, rule 1: "A direct order that states its quantity and only
    reduces ... requests no quote, before the lock or under it"). There is no
    quote wait any more for the position to go in; staged as it was - at the
    hand-over to the executioner - the order that the executioner now calls an
    opening arrives there with no price to value it, and the risk gate, which
    is asked before any reservation is made, refuses it for that (fail-closed)
    where the in-memory journal's rule refused it next. The refusal asserted
    below is therefore the gate's; it was ``str(result.error).endswith(
    REFUSAL)``. What the test is for is unchanged and asserted as before:
    nothing is sent, and nothing is reserved in either journal."""
    with desk({100: 100}) as d:
        await d.books_are_read()
        place_order = d.server.executioner.place_order

        async def the_position_has_gone(*args, **kwargs):
            d.held[100] = 0
            return await place_order(*args, **kwargs)

        d.server.executioner.place_order = the_position_has_gone
        with d.storage(NO_CLAIM, sqlite3.OperationalError('database is locked')):
            result = await d.simple('SELL', 100, 'the-close')

        assert d.sent() == [], 'a short was opened under a claim that exists only in memory'
        assert not result.is_success() and str(result.error).startswith(
            'REJECTED: intent the-close: risk gate rejected: no price available to value the position — refusing '
            'to open new exposure without the concentration check (fail-closed)\n')
        assert d.in_memory() == [] and d.durable() == []


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_open_under_a_new_intent_is_not_refused_because_an_earlier_one_is_in_memory(path):
    """The refusal belongs to the intent, not to the process: once storage
    answers again a new request is claimed and reserved durably like any
    other, while the in-memory journal still holds the earlier exit."""
    with desk({100: 100}) as d:
        with d.storage(NO_RESERVATION):
            assert (await d.ask(path, 'SELL', 100, 'the-close')).is_success()
        assert d.in_memory() == [(1, 'SELL', 100.0, 1)]

        opened = await d.ask(path, 'BUY', 2, 'a-new-open', contract=option())      # another instrument

        assert opened.is_success(), opened.error
        assert d.sent() == [('SELL', 100.0), ('BUY', 2.0)]
        assert d.durable() == [(2, 'BUY', 2.0, 0)]
        assert d.in_memory() == [(1, 'SELL', 100.0, 1)]


# ===========================================================================
# Part 3: every order, on every path, in every state of storage
# ===========================================================================

RETRIED = 'an id claimed in memory is asked again'
STATES = [HEALTHY, UNREACHABLE, NO_CLAIM, NO_RESERVATION, NO_EXIT_RESERVATION, NO_OPENING_RESERVATION, RETRIED]
# kind -> (position held, side, size)
ORDERS = {'reduction': (100, 'SELL', 40), 'flip': (100, 'SELL', 150), 'open': (0, 'BUY', 3)}
_EXIT, _OPENING = 1, 0
# (kind, state) -> (what is sent, what the in-memory journal holds, what the durable journal holds),
# each reservation as (size, is_exit). The same on every path.
TABLE = {
    ('reduction', HEALTHY): ([40], [], [(40, _EXIT)]),
    ('reduction', UNREACHABLE): ([40], [(40, _EXIT)], []),
    ('reduction', NO_CLAIM): ([40], [(40, _EXIT)], []),
    ('reduction', NO_RESERVATION): ([40], [(40, _EXIT)], []),
    ('reduction', NO_EXIT_RESERVATION): ([40], [(40, _EXIT)], []),
    ('reduction', NO_OPENING_RESERVATION): ([40], [], [(40, _EXIT)]),          # no opening to reserve
    ('reduction', RETRIED): ([40], [(40, _EXIT)], []),

    ('flip', HEALTHY): ([100, 50], [], [(100, _EXIT), (50, _OPENING)]),
    ('flip', UNREACHABLE): ([100], [(100, _EXIT)], []),
    ('flip', NO_CLAIM): ([100], [(100, _EXIT)], []),
    ('flip', NO_RESERVATION): ([100], [(100, _EXIT)], []),
    # The opening half's own durable write would succeed here. It is not
    # attempted: the intent is on the in-memory journal.
    ('flip', NO_EXIT_RESERVATION): ([100], [(100, _EXIT)], []),
    ('flip', NO_OPENING_RESERVATION): ([100], [], [(100, _EXIT)]),
    ('flip', RETRIED): ([100], [(100, _EXIT)], []),

    ('open', HEALTHY): ([3], [], [(3, _OPENING)]),
    ('open', UNREACHABLE): ([], [], []),
    ('open', NO_CLAIM): ([], [], []),
    ('open', NO_RESERVATION): ([], [], []),
    ('open', NO_EXIT_RESERVATION): ([3], [], [(3, _OPENING)]),                  # no exit to reserve
    ('open', NO_OPENING_RESERVATION): ([], [], []),
    # An open is never claimed in memory, so its retry is claimed durably
    # like any first request.
    ('open', RETRIED): ([3], [], [(3, _OPENING)]),
}


def test_the_table_covers_every_order_in_every_state():
    assert set(TABLE) == {(kind, state) for kind in ORDERS for state in STATES} and len(TABLE) == 21


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('kind,state', sorted(TABLE), ids=[f'{kind}/{state}' for kind, state in sorted(TABLE)])
async def test_what_reaches_the_broker_for_every_order_in_every_state_of_storage(kind, state, path):
    held, action, quantity = ORDERS[kind]
    sent, in_memory, durable = TABLE[kind, state]
    with desk({100: held}) as d:
        await d.books_are_read()
        if state == RETRIED:
            # Asked first while the claim cannot be written and another
            # owner's stop holds every share; then that stop is cancelled and
            # the same request is made again, with storage healthy.
            stop = d.foreign_working_stop(100) if held else None
            with d.storage(NO_CLAIM):
                first = await d.ask(path, action, quantity, 'the-request')
            assert not first.is_success() and d.sent() == []
            if stop is not None:
                stop.orderStatus.status = 'Cancelled'
            await d.ask(path, action, quantity, 'the-request')
        else:
            with d.storage(state):
                await d.ask(path, action, quantity, 'the-request')

        assert [size for _, size in d.sent()] == sent and {side for side, _ in d.sent()} <= {action}
        assert [(size, is_exit) for _, _, size, is_exit in d.in_memory()] == in_memory
        assert [(size, is_exit) for _, _, size, is_exit in d.durable()] == durable
        # The statement the table is an instance of, from an oracle of its
        # own: what goes out beyond the shares this order can reduce opens
        # exposure, and every such share is reserved in the durable journal.
        beyond_the_position = sum(size for _, size in d.sent()) - min(quantity, reducible(action, held))
        assert beyond_the_position == sum(size for _, _, size, is_exit in d.durable() if not is_exit)
        assert all(is_exit for _, _, _, is_exit in d.in_memory())


# ===========================================================================
# Part 4: over generated histories
# ===========================================================================
# One trader, one instrument. A history is a list of steps: a request (any
# path, either side, a size that closes part of a position, all of it or
# crosses it, under any state of storage), the same request asked again, the
# position changing while every working order finishes, another owner's stop
# appearing over the whole position or going away. After every step:
#
#   * the in-memory journal holds no reservation that is not an exit;
#   * of the orders the step put on the wire, those with no durable
#     reservation are together no larger than the shares the request could
#     reduce: no share opens exposure without a durable record.
#
# The histories are generated from a fixed seed, and the test counts what
# they went through, so "passed" cannot mean "never met the case".

_SITUATIONS = (
    'an exit went out kept in memory',
    'an opening went out reserved durably',
    'an opening order was refused for an intent on the in-memory journal',
    'a request claimed in memory was asked again',
    'a position-crossing request was made while storage was failing',
)
_GENERATED_STATES = [HEALTHY, HEALTHY, UNREACHABLE, NO_CLAIM, NO_RESERVATION, NO_EXIT_RESERVATION,
                     NO_OPENING_RESERVATION]
_requests = st.tuples(st.sampled_from(['expressive', 'rpc_expressive', 'simple', 'standalone']),
                      st.sampled_from(['SELL', 'BUY']), st.sampled_from([1, 40, 60, 100, 150]),
                      st.sampled_from(_GENERATED_STATES))
_steps = st.lists(st.one_of(
    st.tuples(st.just('ask'), _requests),
    st.tuples(st.just('ask'), _requests),
    st.tuples(st.just('again'), st.integers(0, 3), st.sampled_from(_GENERATED_STATES)),
    st.tuples(st.just('position'), st.sampled_from([100, 40, 0, -60])),
    st.tuples(st.just('foreign stop'), st.booleans()),
), min_size=1, max_size=9)


async def _play(steps, seen):
    with desk({100: 100}) as d:
        await d.books_are_read()
        asked, stop = [], None
        for step in steps:
            if step[0] == 'position':
                d.broker_finishes_every_order()
                d.held[100], stop = step[1], None
                continue
            if step[0] == 'foreign stop':
                held = d.held[100]
                if stop is not None:
                    stop.orderStatus.status, stop = 'Cancelled', None
                elif step[1] and held:
                    stop = d.foreign_working_stop(abs(held), order_id=900 + len(d.server.placed),
                                                  action='SELL' if held > 0 else 'BUY')
                continue
            if step[0] == 'again':
                if not asked:
                    continue
                intent, (path, action, quantity, _) = asked[step[1] % len(asked)]
                state = step[2]
                if d.memory is not None and d.memory.get(intent) is not None:
                    seen['a request claimed in memory was asked again'] += 1
            else:
                path, action, quantity, state = step[1]
                intent = f'request-{len(asked) + 1}'
                asked.append((intent, step[1]))
            before, can_reduce = len(d.orders), reducible(action, d.held[100])
            with d.storage(state):
                if path == 'standalone':
                    result = await d.standalone(action, quantity, 'STP', intent,
                                                aux_price=8.0 if action == 'SELL' else 12.0)
                else:
                    result = await d.ask(path, action, quantity, intent)
            new = d.orders[before:]

            assert all(is_exit == 1 for _, _, _, is_exit in d.in_memory()), (
                f'{intent}: the in-memory journal holds a reservation that is not an exit: {d.in_memory()}')
            durably = {order_id for order_id, _, _, _ in d.durable()}
            without_a_durable_record = sum(float(order['totalQuantity']) for order in new
                                           if order['orderId'] not in durably)
            assert without_a_durable_record <= can_reduce, (
                f'{intent}: {action} {without_a_durable_record:g} went out with no durable reservation '
                f'against {can_reduce:g} it could reduce')
            assert all(order['action'] == action for order in new)

            if any(order['orderId'] not in durably for order in new):
                seen['an exit went out kept in memory'] += 1
            if any(order_id == order['orderId'] and not is_exit
                   for order in new for order_id, _, _, is_exit in d.durable()):
                seen['an opening went out reserved durably'] += 1
            if REFUSAL in str(result.error) or REFUSAL in str((outcome_of(result) or {}).get('opening', {})):
                seen['an opening order was refused for an intent on the in-memory journal'] += 1
            if state != HEALTHY and 0 < can_reduce < quantity and path != 'standalone':
                seen['a position-crossing request was made while storage was failing'] += 1


def test_no_generated_history_leaves_an_opening_order_on_the_in_memory_journal():
    seen = collections.Counter()

    @settings(max_examples=150, deadline=None, derandomize=True, database=None,
              suppress_health_check=list(HealthCheck), phases=(Phase.generate,))
    @given(steps=_steps)
    def histories(steps):
        run(lambda: _play(steps, seen))

    histories()
    thin = {situation: seen[situation] for situation in _SITUATIONS if seen[situation] < 5}
    assert not thin, f'situations the generated histories barely reached: {thin}'


# ===========================================================================
# Part 5: what the caller is told
# ===========================================================================

def test_the_refusal_cannot_be_taken_for_any_other_verdict():
    """Replies are classified by their words in several places. This one is a
    clean refusal - nothing was sent - and carries none of the words that
    would file it as lost, as deferred, as partial or as a gate's verdict."""
    lowered = REFUSAL.lower()
    for word in ('unknown', 'deferred', 'partial', 'timeout', 'timed out', 'connection', 'reject', 'refus',
                 'risk gate', 'margin', 'leverage'):
        assert word not in lowered, word
    assert '{' not in REFUSAL and '%' not in REFUSAL, 'the text is fixed: nothing is interpolated into it'


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_refusal_reaches_the_error_log(path, caplog):
    with caplog.at_level(logging.ERROR), desk({100: 100}) as d:
        with d.storage(NO_RESERVATION):
            await d.ask(path, 'SELL', 150, 'flip-1')

    assert [record.levelname for record in caplog.records if REFUSAL in record.getMessage()][:1] == ['ERROR']


# The caller's text is fixed and interpolates nothing, so the log said WHICH
# refusal and never which request or instrument (BUG-175): on the retry route
# no ERROR record carried the request id or the symbol at all, and on the
# route of a position-crossing order the one line that named the request
# ('reserved emergency exit <id>/<order> in memory') was about the reduction
# that went out. One ERROR line now says it, just before the refusal is raised.

def _names_the_refused_opening(records, intent, action, quantity, symbol='AUDIT', conid=100):
    """The ERROR records that name the refused opening order: its request,
    side, size and instrument, in one line."""
    return [record.getMessage() for record in records
            if record.levelno == logging.ERROR and 'opening order NOT sent' in record.getMessage()
            and f'intent {intent}:' in record.getMessage()
            and f'{action} {quantity:g}' in record.getMessage().replace(f'{quantity:.1f}', f'{quantity:g}')
            and f'{symbol} (conId {conid})' in record.getMessage()]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('instrument,held,action,quantity', FLIPS)
async def test_the_log_names_the_request_and_the_instrument_of_a_refused_position_crossing_order(
        instrument, held, action, quantity, path, caplog):
    with caplog.at_level(logging.ERROR), desk({instrument().conId: held}) as d:
        with d.storage(NO_RESERVATION):
            result = await d.ask(path, action, quantity, 'flip-1', contract=instrument())

    named = _names_the_refused_opening(caplog.records, 'flip-1', action, quantity - abs(held),
                                       conid=instrument().conId)
    assert len(named) == 1, [record.getMessage() for record in caplog.records]
    assert 'in-memory journal' in named[0]
    # What the caller is told is what it was, word for word.
    assert outcome_of(result)['opening']['error'].endswith(REFUSAL)


@pytest.mark.asyncio
@pytest.mark.parametrize('outage', [UNREACHABLE, NO_CLAIM])
@pytest.mark.parametrize('path', PATHS)
async def test_the_log_names_the_request_and_the_instrument_of_a_refused_retry(path, outage, caplog):
    with desk({100: 100}) as d:
        stop = await _a_close_deferred_under_a_claim_in_memory(d, path, outage)
        stop.orderStatus.status = 'Filled'              # the stop fills: the account is flat
        d.held[100] = 0
        caplog.clear()
        with caplog.at_level(logging.ERROR):
            again = await d.ask(path, 'SELL', 100, 'the-close')         # storage is healthy again

        assert d.sent() == []
        named = _names_the_refused_opening(caplog.records, 'the-close', 'SELL', 100)
        assert len(named) == 1, [record.getMessage() for record in caplog.records]
        assert str(again.error).endswith(REFUSAL)


@pytest.mark.asyncio
async def test_the_line_is_written_by_the_refusal_itself_and_only_by_it(caplog):
    """Asked of the reservation directly: the opening under the in-memory
    journal writes the line once and raises the fixed refusal; the same order
    as an exit, and an opening under the durable journal, write nothing."""
    with desk({100: 100}) as d:
        server = d.server
        durable, memory = server.server_order_journal(), EmergencyOrderJournal()
        server._emergency_order_journal = memory
        seen = {}
        for name, journal, is_exit in [('refused', memory, False), ('an exit', memory, True),
                                       ('durable', durable, False)]:
            journal.claim(f'intent-{name}', 'payload', server.ib_account)
            order = Order(action='BUY', totalQuantity=7, orderType='MKT', account=server.ib_account,
                          orderRef='orb_wds')
            intent_token, journal_token = _CURRENT_INTENT.set(f'intent-{name}'), _CURRENT_JOURNAL.set(journal)
            caplog.clear()
            try:
                with caplog.at_level(logging.ERROR):
                    if name == 'refused':
                        with pytest.raises(RuntimeError) as refusal:
                            await server.reserve_broker_order(order, is_exit=is_exit, contract=stock())
                        assert str(refusal.value) == REFUSAL
                    else:
                        await server.reserve_broker_order(order, is_exit=is_exit, contract=stock())
            finally:
                _CURRENT_JOURNAL.reset(journal_token)
                _CURRENT_INTENT.reset(intent_token)
            seen[name] = [record.getMessage() for record in caplog.records
                          if 'opening order NOT sent' in record.getMessage()]

        assert seen['an exit'] == [] and seen['durable'] == []
        assert len(seen['refused']) == 1
        assert 'intent intent-refused: BUY 7 AUDIT (conId 100)' in seen['refused'][0]


@pytest.mark.asyncio
@pytest.mark.parametrize('contract', [None, object()], ids=['no-contract', 'not-a-contract'])
async def test_an_instrument_the_line_cannot_name_does_not_change_the_refusal(contract, caplog):
    """The line reports; it decides nothing. An opening whose instrument it
    cannot read is refused with the same text, and is still named by request."""
    with desk({100: 100}) as d:
        server = d.server
        memory = server._emergency_order_journal = EmergencyOrderJournal()
        memory.claim('the-intent', 'payload', server.ib_account)
        order = Order(action='SELL', totalQuantity=10, orderType='MKT', account=server.ib_account, orderRef='x')
        intent_token, journal_token = _CURRENT_INTENT.set('the-intent'), _CURRENT_JOURNAL.set(memory)
        try:
            with caplog.at_level(logging.ERROR), pytest.raises(RuntimeError) as refusal:
                await server.reserve_broker_order(order, is_exit=False, contract=contract)
        finally:
            _CURRENT_JOURNAL.reset(journal_token)
            _CURRENT_INTENT.reset(intent_token)

        assert type(refusal.value) is RuntimeError and str(refusal.value) == REFUSAL
        assert _names_the_refused_opening(caplog.records, 'the-intent', 'SELL', 10, symbol='?', conid='?')
        assert d.in_memory() == [] and (order.orderId, order.orderRef) == (0, 'x')


@pytest.mark.asyncio
@pytest.mark.parametrize('state', [UNREACHABLE, NO_CLAIM, NO_RESERVATION, NO_EXIT_RESERVATION])
@pytest.mark.parametrize('path', PATHS + ['standalone'])
async def test_no_exit_under_the_in_memory_journal_writes_the_line(path, state, caplog):
    """An exit kept in memory goes out as it did, and is not reported as an
    opening that was not sent."""
    with caplog.at_level(logging.ERROR), desk({100: 100}) as d:
        await d.books_are_read()
        with d.storage(state):
            if path == 'standalone':
                result = await d.standalone('SELL', 100, 'STP', 'the-exit', aux_price=8.0)
            else:
                result = await d.ask(path, 'SELL', 100, 'the-exit')

        assert result.is_success(), result.error
        assert d.sent() == [('SELL', 100.0)] and d.in_memory() == [(1, 'SELL', 100.0, 1)]
    assert not [record for record in caplog.records if 'opening order NOT sent' in record.getMessage()]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_whatever_the_storage_error_says_the_opening_half_is_filed_as_refused(path):
    """The two flip branches read the opening's error for the word UNKNOWN. The
    storage error's own text is not in the refusal, so it cannot decide."""
    with desk({100: 100}) as d:
        with d.storage(NO_RESERVATION, OSError('UNKNOWN: DEFERRED: the disk said something odd')):
            result = await d.ask(path, 'SELL', 150, 'flip-1')

        assert d.sent() == [('SELL', 100.0)]
        opening = outcome_of(result)['opening']
        assert opening['status'] == 'REJECTED' and 'the disk said' not in opening['error']
        assert d.memory.get('flip-1')['status'] == 'PARTIAL'
