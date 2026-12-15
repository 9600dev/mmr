"""Five exits that carry legs no opening may carry: what reaches the broker, on the tree
before "an order's quote is read before the lock" and on the tree with it (D41; the look
before the lock asks for no quote, and does not read the position, for an order whose
specification the server refuses an opening for).

The state the change is about is a specification that is sound for a close - whose legs
are dropped - and refused for an opening: a stop or a target on the wrong side of the
entry, IBKR's "no value" number as a stop, a trail that can never trigger. The look before
the lock answers "no quote" for such an order without reading the position. It adds no
refusal, no wait and no cancel; this file states what five exits in that state put at the
broker so that the comparison can be repeated. It names nothing the unit added and runs
unchanged on the tree before it.

Five exits of a holding of 900 AUDIT, on the approve path - the only one whose look reads
a specification - through the real stack (the RPC handler, the Trader, the executioner,
reduction coordination, the durable intent journal; the broker is a recording fake):

  a plain close; a partial close at a limit; a close beside the same owner's working stop;
  an order through zero (its reducing part is the exit); a strategy's close.

Every row is what the placement answered and what the broker saw of it:

    (placed, orders sent, order ids cancelled, working afterwards, market-data requests)

THE RESULT (2026-12-15): identical on both trees. Every exit goes out as one order with no
leg; the order through zero puts its reducing 900 at the broker and nothing of the 60 that
would open a short behind a stop that fires on arrival; nothing asks market data.
"""

from __future__ import annotations

import pytest

import staged_broker
from staged_broker import staged_stack

HELD = 900

# what no opening SELL may carry
INVERTED_BRACKET = {'order_type': 'MARKET', 'exit_type': 'BRACKET', 'take_profit_price': 12.4, 'stop_loss_price': 8.1}
STOP_BELOW_A_SELL_LIMIT = {'order_type': 'LIMIT', 'limit_price': 9.6, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 6.2}
NO_VALUE_STOP = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 1.797e308}
TRAIL_THAT_NEVER_TRIGGERS = {'order_type': 'LIMIT', 'limit_price': 9.6, 'exit_type': 'TRAILING_STOP',
                             'trailing_stop_percent': 250.0}


def _approve(stack, quantity, spec, *, owner='manual'):
    return stack.api.place_expressive_order(
        staged_broker.audit(), 'SELL', quantity, dict(spec), algo_name=owner, client_intent_id='the-exit')


async def _own_stop(stack):
    stop = await stack.api.place_standalone_order(
        staged_broker.audit(), 'SELL', HELD, 'STP', aux_price=7.75, order_ref='manual')
    assert stop.is_success(), stop.error


# name -> (what stands before the exit, the exit)
EXITS = {
    'a plain close': (None, lambda stack: _approve(stack, HELD, INVERTED_BRACKET)),
    'a partial close at a limit': (None, lambda stack: _approve(stack, 350, STOP_BELOW_A_SELL_LIMIT)),
    'a close beside its own working stop': (_own_stop, lambda stack: _approve(stack, HELD, NO_VALUE_STOP)),
    'an order through zero': (None, lambda stack: _approve(stack, HELD + 60, STOP_BELOW_A_SELL_LIMIT)),
    "a strategy's close": (None, lambda stack: _approve(stack, HELD, TRAIL_THAT_NEVER_TRIGGERS, owner='orb_audit')),
}

# name -> the row, on the tree before the unit and on the tree with it
EXPECTED = {
    'a plain close': (True, [('SELL', 900.0, 'MKT', 0)], [], [('SELL', 900.0, 'MKT', 0)], 0),
    'a partial close at a limit': (True, [('SELL', 350.0, 'LMT', 0)], [], [('SELL', 350.0, 'LMT', 0)], 0),
    'a close beside its own working stop': (True, [('SELL', 900.0, 'MKT', 0)], [1], [('SELL', 900.0, 'MKT', 0)], 0),
    # the reducing 900 and nothing else: the 60 are an opening entry whose stop fires on arrival
    'an order through zero': (False, [('SELL', 900.0, 'LMT', 0)], [], [('SELL', 900.0, 'LMT', 0)], 0),
    "a strategy's close": (True, [('SELL', 900.0, 'LMT', 0)], [], [('SELL', 900.0, 'LMT', 0)], 0),
}


def _rows(records) -> list:
    return [(record.action, record.quantity, record.order_type, record.parent_id) for record in records]


@pytest.mark.asyncio
@pytest.mark.parametrize('name', list(EXITS))
async def test_an_exit_that_carries_legs_no_opening_may_carry_goes_out_as_it_did_before(tmp_path, name):
    first, exit_ = EXITS[name]
    stack = staged_stack(tmp_path, held=HELD, other_held=30, gate=True)
    try:
        if first is not None:
            await first(stack)
        before = len(stack.broker.sent)
        asked_before = stack.trader.client.get_snapshot.await_count

        reply = await exit_(stack)

        row = (bool(reply.is_success()), _rows(stack.broker.sent[before:]), list(stack.broker.cancels),
               _rows(stack.broker.working(staged_broker.audit())),
               stack.trader.client.get_snapshot.await_count - asked_before)
        assert row == EXPECTED[name], (row, reply.error)
    finally:
        stack.close()
