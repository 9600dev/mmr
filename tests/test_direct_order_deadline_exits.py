"""The exits of "a direct order is answered UNKNOWN at its deadline": what reaches the broker, before and after.

The owner's decision 16a of 2026-12-13 ("... a direct order answers UNKNOWN at
its deadline"; D42, BUG-67) changes WHEN the caller of a direct order is
answered and WHAT it is told. It must change nothing about what an exit sends.
So one set of exits was sent through the real stack on the tree before the
change (66f1452d) and on the tree with it, in the states the change touches,
and what the recording broker received was compared. This file is that set,
with the orders written down, so that the comparison can be repeated and goes
on running: it runs on both trees (``BEFORE`` says which one it is on).

The stack is ``tests/order_lock_harness.py``: the RPC handler, the Trader, the
executioner, the gate, reduction coordination, the durable intent journal and
the account order lock are the real ones; the broker and market data are
fakes, on a virtual clock. Every scenario is run in three states:

  at once                           nothing stalls: the placement ends inside
                                    the deadline;
  queued for the order lock 60 s    another order of the account holds the
                                    lock until 60 s; the order was asked for
                                    at 0.1 s;
  the broker hand-off takes 60 s    every hand-off to the broker returns after
                                    a minute.

The last two are the states the change reports in: the placement of a direct
order outlives the 23 s deadline. What reached the broker is read once every
placement is over, not once the replies are in.

Every row is one order as it crossed the IB adapter:

    (symbol, side, quantity, type, limit, stop price, time in force, owner)

``cancels`` are the order ids the placements cancelled on the way, and
``when`` is the moment, on the virtual clock, each of those orders reached
the broker.

THE RESULT OF THE COMPARISON (2026-12-15), 10 scenarios x 3 states.

  * Every order - a plain close, a partial close at a limit, a cover, a close
    beside the operator's own working stop (and the cancel of that stop), both
    parts of an order through zero on either path, a strategy's close on the
    approve path, a close that may only reduce, a protective stop, an
    amount-sized reduction with proposals required - is the same order, with
    the same cancels, at the same moment on both trees, in all three states.
    No exit that was sent before is refused, delayed, shrunk or resized, and
    no protective order that stays working before is cancelled.
  * THE ONE DIFFERENCE is the reply of a DIRECT order whose placement outlives
    the deadline, and it is the one the answer states ("a direct order answers
    UNKNOWN at its deadline"): before, the caller was answered with the
    placement's own reply when the placement ended (60 s; 120 s for an order
    through zero stalled at the broker) - after its own 30 s RPC timeout; now
    it is answered ``UNKNOWN: ... the order MAY have been placed. Do not
    resend`` 23 s after it asked. The approve path and the protective path
    have no server deadline (the owner's decision 75) and are answered as they
    were.
"""
import asyncio

import pytest

from order_lock_harness import (LONG, SHORT, UNHELD, book_trader, close_trader, named, placements_over,
                                run_on_virtual_clock)
from trader.messaging import clientserver
from trader.messaging.trader_service_api import TraderServiceApi

#: Which tree this file is running on: the one before the unit awaits the placement in the
#: handler, and has nothing that holds a placement the handler has stopped waiting for.
BEFORE = not hasattr(clientserver, 'hold_until_done')

BOOK = {LONG: 100, SHORT: -40, UNHELD: 0}
DEADLINE = TraderServiceApi._placement_deadline_s()
STATES = ['at once', 'queued for the order lock 60 s', 'the broker hand-off takes 60 s']
SCENARIOS = {}


def scenario(name, *, first=None, proposals_required=False, direct=True):
    """``first(trader)`` is what stands before the order is asked for (a working stop).
    ``direct`` says whether the order goes through the handler this unit changes."""
    def register(function):
        assert name not in SCENARIOS, name
        SCENARIOS[name] = (function, first, proposals_required, direct)
        return function
    return register


async def _a_working_stop(trader):
    stop = await trader.place_standalone_order(LONG, 'SELL', 100, 'STP', aux_price=8.0)
    assert stop.is_success(), stop.error


def _direct(trader, contract, action, quantity=None, *, amount=None, limit=None, **more):
    return TraderServiceApi(trader).place_order_simple(
        contract, action, amount, quantity, limit, market_order=limit is None, **more)


def _approve(trader, contract, action, quantity, **more):
    return TraderServiceApi(trader).place_expressive_order(
        contract, action, quantity, {'order_type': 'MARKET'}, **more)


# --------------------------------------------------------------------------- the exits

@scenario('a plain close')
async def _(trader):
    return await _direct(trader, LONG, 'SELL', 100)


@scenario('a partial close at a limit')
async def _(trader):
    return await _direct(trader, LONG, 'SELL', 60, limit=9.5)


@scenario('a cover of the short')
async def _(trader):
    return await _direct(trader, SHORT, 'BUY', 40)


@scenario('a close beside the operator\'s own working stop', first=_a_working_stop)
async def _(trader):
    return await _direct(trader, LONG, 'SELL', 100)


@scenario('an order through zero, direct path')
async def _(trader):
    return await _direct(trader, LONG, 'SELL', 130)


@scenario('an order through zero, approve path', direct=False)
async def _(trader):
    return await _approve(trader, LONG, 'SELL', 130)


@scenario('a strategy\'s close', direct=False)
async def _(trader):
    return await _approve(trader, LONG, 'SELL', 100, algo_name='orb_audit')


@scenario('a close that may only reduce, larger than the position')
async def _(trader):
    return await _direct(trader, LONG, 'SELL', 130, reduce_only=True)


@scenario('a protective stop for the short', direct=False)
async def _(trader):
    return await TraderServiceApi(trader).place_standalone_order(SHORT, 'BUY', 40, 'STP', aux_price=14.0)


@scenario('an amount-sized reduction, proposals required', proposals_required=True)
async def _(trader):
    return await _direct(trader, LONG, 'SELL', amount=500.0)


# --------------------------------------------------------------------------- what the broker received

def _price(value):
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if 0 < number < 1e300 else None


def _run(tmp_path, name, state):
    function, first, proposals_required, _direct_path = SCENARIOS[name]
    seen = {}

    async def main(loop):
        trader = book_trader(BOOK, journal_dir=tmp_path)
        trader.require_proposal_approval = proposals_required
        try:
            if first is not None:
                await first(trader)
            ahead = None
            if state == 'queued for the order lock 60 s':
                async def another_order():
                    async with trader.serialized_orders():
                        await asyncio.sleep(60.0)

                ahead = named('ahead', another_order())
                await asyncio.sleep(0.1)
            elif state == 'the broker hand-off takes 60 s':
                place = trader.client.subscribe_place_order.side_effect

                async def slow(contract, order):
                    await asyncio.sleep(60.0)
                    return await place(contract, order)

                trader.client.subscribe_place_order.side_effect = slow
            asked = loop.time()
            reply = await named('scenario', function(trader))
            seen['answered_after'] = loop.time() - asked
            seen['reply'] = reply
            await placements_over()
            if ahead is not None:
                await ahead
            seen['sent'] = [
                (trade.contract.symbol, str(trade.order.action), float(trade.order.totalQuantity),
                 str(trade.order.orderType), _price(trade.order.lmtPrice), _price(trade.order.auxPrice),
                 str(trade.order.tif), str(trade.order.orderRef or '').split('|')[0])
                for trade in trader.placed]
            seen['cancels'] = [call.args[0].orderId for call in trader.client.ib.cancelOrder.call_args_list]
            seen['when'] = [when for *_order, when in trader.sent]
        finally:
            close_trader(trader)

    run_on_virtual_clock(main)
    return seen


CLOSE = ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 'DAY', 'global')
STOP = ('AUDIT', 'SELL', 100.0, 'STP', None, 8.0, 'GTC', '')
OPENING_30 = ('AUDIT', 'SELL', 30.0, 'MKT', None, None, 'DAY')

#: scenario -> (orders at the broker, cancels) in EVERY state, ON BOTH TREES.
AT_THE_BROKER = {
    'a plain close': ([CLOSE], []),
    'a partial close at a limit': ([('AUDIT', 'SELL', 60.0, 'LMT', 9.5, None, 'DAY', 'global')], []),
    'a cover of the short': ([('SHRT', 'BUY', 40.0, 'MKT', None, None, 'DAY', 'global')], []),
    'a close beside the operator\'s own working stop': ([STOP, CLOSE], [1]),
    'an order through zero, direct path': ([CLOSE, OPENING_30 + ('global',)], []),
    'an order through zero, approve path': ([CLOSE[:7] + ('proposal',), OPENING_30 + ('proposal',)], []),
    'a strategy\'s close': ([CLOSE[:7] + ('orb_audit',)], []),
    'a close that may only reduce, larger than the position': ([CLOSE], []),
    'a protective stop for the short': ([('SHRT', 'BUY', 40.0, 'STP', None, 14.0, 'GTC', '')], []),
    'an amount-sized reduction, proposals required': (
        [('AUDIT', 'SELL', 50.0, 'MKT', None, None, 'DAY', 'global')], []),
}

#: scenario -> rows that stood before the order was asked for (the stop of `first`, at 0 s).
STANDING = {'a close beside the operator\'s own working stop': 1}


def _when(name, state):
    """The moment each order of the scenario reaches the broker, ON BOTH TREES: at once; when
    the order ahead lets go of the lock; a minute after each hand-off began (one after the
    other for the two parts of an order through zero)."""
    rows = len(AT_THE_BROKER[name][0])
    standing = STANDING.get(name, 0)
    placed = rows - standing
    if state == 'at once':
        times = [0.0] * placed
    elif state == 'queued for the order lock 60 s':
        times = [60.0] * placed
    else:
        times = [60.0 * (index + 1) for index in range(placed)]
    return [0.0] * standing + times


@pytest.mark.parametrize('state', STATES)
@pytest.mark.parametrize('name', sorted(SCENARIOS))
def test_what_reaches_the_broker_is_what_reached_it_before(tmp_path, name, state):
    seen = _run(tmp_path, name, state)
    sent, cancels = AT_THE_BROKER[name]
    assert seen['sent'] == sent
    assert seen['cancels'] == cancels
    assert seen['when'] == pytest.approx(_when(name, state)), f'when the orders reached the broker: {seen["when"]}'


@pytest.mark.parametrize('state', STATES)
@pytest.mark.parametrize('name', sorted(SCENARIOS))
def test_the_one_difference_is_the_reply_of_a_direct_order_that_outlives_the_deadline(tmp_path, name, state):
    """The reply, by tree. Before: the placement's own, when the placement ended. Now: the same
    - unless the order is a direct one whose placement is still running at the deadline, which
    is answered UNKNOWN then (and is at the broker all the same: the test above)."""
    seen = _run(tmp_path, name, state)
    reply, answered_after = seen['reply'], seen['answered_after']
    ended_after = max(_when(name, state)) - (0.1 if state.startswith('queued') else 0.0)
    _function, _first, _proposals_required, direct = SCENARIOS[name]
    if direct and not BEFORE and ended_after > DEADLINE:
        assert answered_after == pytest.approx(DEADLINE)
        assert not reply.is_success() and str(reply.error).startswith('UNKNOWN:'), reply.error
        assert 'MAY have been placed. Do not resend' in str(reply.error)
        assert reply.not_submitted is False
    else:
        assert answered_after == pytest.approx(ended_after)
        assert reply.is_success(), reply.error


def test_the_table_has_fourteen_states_in_which_a_direct_order_outlives_the_deadline():
    """The second test is not vacuous: seven direct orders, each in the two stalled states."""
    outlive = [(name, state) for name, (_function, _first, _required, direct) in SCENARIOS.items() for state in STATES
               if direct and max(_when(name, state)) - (0.1 if state.startswith('queued') else 0.0) > DEADLINE]
    assert len(outlive) == 14 and {state for _name, state in outlive} == set(STATES[1:])
    assert sum(1 for _function, _first, _required, direct in SCENARIOS.values() if not direct) == 3
