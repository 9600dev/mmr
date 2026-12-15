"""Five exits where the split's own check fails, and where it holds: what reaches the
broker, on the tree before "an order's quote is read before the lock" and on the tree with
it (D41 brought back; the look before the lock does not report a failed split).

The state the change is about is a split contract that FAILS while an order is placed.
What happens to the order in that state is not this unit's and is not changed by it: a
failed self-check refuses the placement, an exit included (C98; whether an exit should go
out all the same is the owner's decision 94). This file states it so that the comparison
can be repeated: it names nothing the unit added and runs unchanged on the tree before it.

Five exits of a holding of 900 AUDIT, through the real stack (the RPC handler, the Trader,
the executioner, reduction coordination, the durable intent journal; the broker is a
recording fake), each with the split's contract failing and with it holding:

  a plain close; a partial close at a limit; a close beside the same owner's working stop;
  an order through zero (its reducing part is the exit); a strategy's close.

Every row is what the placement answered and what the broker saw of it:

    (placed, "nothing was sent" stated, orders sent, order ids cancelled, working afterwards)

THE RESULT (2026-12-15): identical on both trees, in both states. With the check failing
nothing is sent and nothing is cancelled - the working stop stays; with it holding every
exit goes out as it did.
"""

from __future__ import annotations

import pytest

import staged_broker
from staged_broker import staged_stack
from trader.trading import order_split

HELD = 900


def _break_the_split(monkeypatch) -> None:
    """The split's body answers with one share too many; its contract stays as it is."""
    monkeypatch.setattr(getattr(order_split.split_order, '__deal_contract'), 'func',
                        lambda action, held, quantity: order_split.SplitPlan(quantity + 1.0, 0.0))


def _direct(stack, quantity, *, limit=None, owner='manual'):
    return stack.api.place_order_simple(
        staged_broker.audit(), 'SELL', equity_amount=None, quantity=quantity, limit_price=limit,
        market_order=limit is None, algo_name=owner, client_intent_id='the-exit')


def _approve(stack, quantity, *, owner='manual'):
    return stack.api.place_expressive_order(
        staged_broker.audit(), 'SELL', quantity, {'order_type': 'MARKET'}, algo_name=owner,
        client_intent_id='the-exit')


async def _own_stop(stack):
    stop = await stack.api.place_standalone_order(
        staged_broker.audit(), 'SELL', HELD, 'STP', aux_price=7.75, order_ref='manual')
    assert stop.is_success(), stop.error


# name -> (what stands before the exit, the exit)
EXITS = {
    'a plain close': (None, lambda stack: _direct(stack, HELD)),
    'a partial close at a limit': (None, lambda stack: _direct(stack, 350, limit=9.6)),
    'a close beside its own working stop': (_own_stop, lambda stack: _direct(stack, HELD)),
    'an order through zero': (None, lambda stack: _approve(stack, HELD + 60)),
    "a strategy's close": (None, lambda stack: _approve(stack, HELD, owner='orb_audit')),
}

STOP = ('SELL', 900.0, 'STP')
REFUSED = (False, True, [], [], [])

# (name, the split's check fails) -> the row, on the tree before the unit and on the tree with it
EXPECTED = {
    ('a plain close', True): REFUSED,
    ('a partial close at a limit', True): REFUSED,
    ('a close beside its own working stop', True): (False, True, [], [], [STOP]),
    ('an order through zero', True): REFUSED,
    ("a strategy's close", True): REFUSED,
    ('a plain close', False): (True, False, [('SELL', 900.0, 'MKT')], [], [('SELL', 900.0, 'MKT')]),
    ('a partial close at a limit', False): (True, False, [('SELL', 350.0, 'LMT')], [], [('SELL', 350.0, 'LMT')]),
    ('a close beside its own working stop', False): (
        True, False, [('SELL', 900.0, 'MKT')], [1], [('SELL', 900.0, 'MKT')]),
    # the reducing 900 first, then the opening 60 (valued off the live quote and gated)
    ('an order through zero', False): (
        True, False, [('SELL', 900.0, 'MKT'), ('SELL', 60.0, 'MKT')], [],
        [('SELL', 900.0, 'MKT'), ('SELL', 60.0, 'MKT')]),
    ("a strategy's close", False): (True, False, [('SELL', 900.0, 'MKT')], [], [('SELL', 900.0, 'MKT')]),
}


def _rows(records) -> list:
    return [(record.action, record.quantity, record.order_type) for record in records]


@pytest.mark.asyncio
@pytest.mark.parametrize('fails', [True, False], ids=['the split fails its check', 'the split holds'])
@pytest.mark.parametrize('name', list(EXITS))
async def test_what_an_exit_puts_at_the_broker_is_what_it_put_there_before(tmp_path, monkeypatch, name, fails):
    first, exit_ = EXITS[name]
    stack = staged_stack(tmp_path, held=HELD, other_held=30, gate=True)
    try:
        if first is not None:
            await first(stack)
        before = len(stack.broker.sent)
        if fails:
            _break_the_split(monkeypatch)

        reply = await exit_(stack)

        row = (bool(reply.is_success()), reply.not_submitted is True, _rows(stack.broker.sent[before:]),
               list(stack.broker.cancels), _rows(stack.broker.working(staged_broker.audit())))
        assert row == EXPECTED[(name, fails)], (row, reply.error)
        if fails:
            # refused in the words of the clause of the split's contract that failed
            assert reply.error.startswith(('REJECTED: intent the-exit: the split lost or invented shares',
                                           'REJECTED: intent the-exit: the reduction half exceeds the position'))
    finally:
        stack.close()
