"""What reaches the broker for an EXIT after a resize whose reply fix unit C38
changed is what reached it before - the differential of exits the unit owes.

Fix unit C38 (BUG-186, BUG-276) changes what a resize ANSWERS and what it
leaves behind, never what it sends:

  * BUG-276: a trim whose placement cancelled a working exit reads the record
    of that cancel itself, under its own hold of the order lock. On the base
    tree the record stayed on the executioner until the NEXT request took the
    lock and threw it away (an ERROR line, nothing else).
  * BUG-186: a trim whose target was a numpy integer is journaled SUBMITTED
    with its outcome, where the base tree filed the intent UNKNOWN (the
    journal could not write the outcome).

So the states this unit newly creates are "the next request finds NO record
to throw away" and "an earlier resize intent is SUBMITTED, not UNKNOWN". Both
sit in front of every later order of the account, exits included. This file
makes each state on a real server and then sends an exit:

    THE STATES (``STATES``)
      nothing before          the control
      a trim that cancelled   a stop for 100 working, IB's open-orders answer
        a stop                without it, resize to 70: stop cancelled, SELL 30
      a failed trim that      the same, and the trim's send fails: stop
        cancelled a stop      cancelled, nothing placed
      a numpy trim            resize to np.int16(70): SELL 30

    THE EXITS (``EXITS``)
      a plain close; a partial close; a close beside a working stop (of the
      other instrument, and of the same one); the reduction half of a
      position-crossing order; a strategy's close; an operator's close by
      approval.

Everything is the real stack of ``tests/staged_broker.py`` (RPC entry, Trader,
the real risk gate, chokepoint, reduction coordination, the durable intent
journal) over the recording broker.

WHAT IS COMPARED WITH THE BASE TREE. ``AS_THE_BASE_TREE_SENT`` was recorded on
the tree before the unit (f3ae013e, this file copied into a scratch worktree
of it; ``record_everything()``): for every state and every exit, the orders
the exit put at the broker in every field the recorder keeps, the order ids
it cancelled, what is left working, and whether it succeeded and with what
words. The test holds this tree to it, record for record: 28 runs, no
difference. What the STATE itself answered is not in the table - that reply
is what the unit changes, and tests/test_resize_names_the_exits_its_trim_
cancelled.py and tests/test_resize_server.py hold it.
"""
import asyncio
import pathlib
import tempfile

import numpy as np
import pytest

from staged_broker import audit, other, staged_stack

MARKET = {'order_type': 'MARKET'}


# ---------------------------------------------------------------------------
# The states
# ---------------------------------------------------------------------------

async def _nothing(stack):
    return None


async def _stop_the_first_read_misses(stack):
    stop = await stack.api.place_standalone_order(
        audit(), 'SELL', 100, 'STP', aux_price=8.25, client_intent_id='the-first-stop')
    assert stop.is_success(), stop.error
    answer = stack.trader.client.ib.reqOpenOrdersAsync.side_effect
    stack.trader.client.ib.reqOpenOrdersAsync.side_effect = lambda: []
    return answer


async def _a_trim_that_cancelled_a_stop(stack):
    answer = await _stop_the_first_read_misses(stack)
    trim = await stack.api.resize_position(audit(), 70, client_intent_id='the-state')
    stack.trader.client.ib.reqOpenOrdersAsync.side_effect = answer
    assert trim.is_success(), trim.error
    assert [(s.order_type, s.quantity) for s in stack.broker.sent] == [('STP', 100.0), ('MKT', 30.0)]
    assert len(stack.broker.cancels) == 1


async def _a_failed_trim_that_cancelled_a_stop(stack):
    answer = await _stop_the_first_read_misses(stack)
    stack.broker.lose_receipt(lambda sent: sent.order_type == 'MKT')
    trim = await stack.api.resize_position(audit(), 70, client_intent_id='the-state')
    stack.trader.client.ib.reqOpenOrdersAsync.side_effect = answer
    assert not trim.is_success()
    assert [(s.order_type, s.quantity) for s in stack.broker.sent] == [('STP', 100.0)]
    assert len(stack.broker.cancels) == 1


async def _a_numpy_trim(stack):
    trim = await stack.api.resize_position(audit(), np.int16(70), client_intent_id='the-state')
    assert [(s.order_type, s.action, s.quantity) for s in stack.broker.sent] == [('MKT', 'SELL', 30.0)]
    return trim


STATES = {
    'nothing before': _nothing,
    'a trim that cancelled a stop': _a_trim_that_cancelled_a_stop,
    'a failed trim that cancelled a stop': _a_failed_trim_that_cancelled_a_stop,
    'a numpy trim': _a_numpy_trim,
}


# ---------------------------------------------------------------------------
# The exits
# ---------------------------------------------------------------------------

def _direct(contract, quantity):
    async def run(stack):
        return await stack.api.place_order_simple(
            contract(), 'SELL', equity_amount=None, quantity=quantity, limit_price=None, market_order=True,
            client_intent_id='the-exit')
    return run


async def _a_close_beside_a_stop_of_the_other_instrument(stack):
    stop = await stack.api.place_standalone_order(
        other(), 'SELL', 50, 'STP', aux_price=15.0, client_intent_id='a-stop-of-the-other')
    assert stop.is_success(), stop.error
    return await _direct(other, 50)(stack)


async def _a_close_beside_a_new_stop_of_the_same_instrument(stack):
    await stack.api.place_standalone_order(
        audit(), 'SELL', 100, 'STP', aux_price=8.0, client_intent_id='a-new-stop')
    return await _direct(audit, 100)(stack)


async def _a_strategys_close(stack):
    return await stack.api.place_expressive_order(
        audit(), 'SELL', 100, MARKET, algo_name='momentum_strategy', client_intent_id='the-exit')


async def _an_operators_close_by_approval(stack):
    return await stack.api.place_expressive_order(
        audit(), 'SELL', 100, MARKET, algo_name='proposal', client_intent_id='the-exit')


EXITS = {
    'a plain close': _direct(audit, 100),
    'a partial close': _direct(audit, 20),
    'a close beside a working stop of the other instrument': _a_close_beside_a_stop_of_the_other_instrument,
    'a close beside a new stop of the same instrument': _a_close_beside_a_new_stop_of_the_same_instrument,
    'the reduction half of a position-crossing order': _direct(audit, 150),
    "a strategy's close": _a_strategys_close,
    "an operator's close by approval": _an_operators_close_by_approval,
}


def _order(sent):
    return (sent.symbol, sent.action, sent.quantity, sent.order_type, sent.limit_price, sent.aux_price,
            sent.parent_id, sent.transmit, sent.tif, sent.order_ref, sent.account == 'DU_REVIEW_FAKE')


def _make(state, exit_):
    async def run(stack):
        await STATES[state](stack)
        broker = stack.broker
        sent, cancels = len(broker.sent), len(broker.cancels)
        answer = await EXITS[exit_](stack)
        return {
            'ok': answer.is_success(),
            'said': None if answer.is_success() else str(answer.error),
            'orders': [_order(s) for s in broker.sent[sent:]],
            'cancels': list(broker.cancels[cancels:]),
            'working': sorted((s.symbol, s.order_type, s.action, s.quantity, s.order_id) for s in broker.working()),
        }

    with tempfile.TemporaryDirectory(prefix='mmr-resize-report-exits-') as directory:
        stack = staged_stack(pathlib.Path(directory), held=100, other_held=50, gate=True)
        try:
            return asyncio.run(run(stack))
        finally:
            stack.close()


def record_everything():
    """The whole record; printed on the base tree to write the table below."""
    return {(state, exit_): _make(state, exit_) for state in STATES for exit_ in EXITS}


# Recorded on the tree before the unit (f3ae013e): `record_everything()`.
# An order is (symbol, side, size, type, limit, stop, parent, transmit, time in force, owner, in the pinned account).
AS_THE_BASE_TREE_SENT = {
    ('nothing before', 'a plain close'): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 100.0, 1)],
    },
    ('nothing before', 'a partial close'): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 20.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 20.0, 1)],
    },
    ('nothing before', 'a close beside a working stop of the other instrument'): {
        'ok': True, 'cancels': [1],
        'said': None,
        'orders': [
            ('OTHER', 'SELL', 50.0, 'STP', None, 15.0, 0, True, 'GTC', '|mmr:a-stop-of-the-other', True),
            ('OTHER', 'SELL', 50.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('OTHER', 'MKT', 'SELL', 50.0, 2)],
    },
    ('nothing before', 'a close beside a new stop of the same instrument'): {
        'ok': True, 'cancels': [1],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 100.0, 'STP', None, 8.0, 0, True, 'GTC', '|mmr:a-new-stop', True),
            ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 100.0, 2)],
    },
    ('nothing before', 'the reduction half of a position-crossing order'): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
            ('AUDIT', 'SELL', 50.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 50.0, 2), ('AUDIT', 'MKT', 'SELL', 100.0, 1)],
    },
    ('nothing before', "a strategy's close"): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 0, True, 'DAY', 'momentum_strategy|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 100.0, 1)],
    },
    ('nothing before', "an operator's close by approval"): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 0, True, 'DAY', 'proposal|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 100.0, 1)],
    },
    ('a trim that cancelled a stop', 'a plain close'): {
        'ok': True, 'cancels': [2],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 100.0, 3)],
    },
    ('a trim that cancelled a stop', 'a partial close'): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 20.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 20.0, 3), ('AUDIT', 'MKT', 'SELL', 30.0, 2)],
    },
    ('a trim that cancelled a stop', 'a close beside a working stop of the other instrument'): {
        'ok': True, 'cancels': [3],
        'said': None,
        'orders': [
            ('OTHER', 'SELL', 50.0, 'STP', None, 15.0, 0, True, 'GTC', '|mmr:a-stop-of-the-other', True),
            ('OTHER', 'SELL', 50.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 30.0, 2), ('OTHER', 'MKT', 'SELL', 50.0, 4)],
    },
    ('a trim that cancelled a stop', 'a close beside a new stop of the same instrument'): {
        'ok': True, 'cancels': [2, 3],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 100.0, 'STP', None, 8.0, 0, True, 'GTC', '|mmr:a-new-stop', True),
            ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 100.0, 4)],
    },
    ('a trim that cancelled a stop', 'the reduction half of a position-crossing order'): {
        'ok': True, 'cancels': [2],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
            ('AUDIT', 'SELL', 50.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 50.0, 4), ('AUDIT', 'MKT', 'SELL', 100.0, 3)],
    },
    ('a trim that cancelled a stop', "a strategy's close"): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 70.0, 'MKT', None, None, 0, True, 'DAY', 'momentum_strategy|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 30.0, 2), ('AUDIT', 'MKT', 'SELL', 70.0, 3)],
    },
    ('a trim that cancelled a stop', "an operator's close by approval"): {
        'ok': True, 'cancels': [2],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 0, True, 'DAY', 'proposal|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 100.0, 3)],
    },
    ('a failed trim that cancelled a stop', 'a plain close'): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 70.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 70.0, 3)],
    },
    ('a failed trim that cancelled a stop', 'a partial close'): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 20.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 20.0, 3)],
    },
    ('a failed trim that cancelled a stop', 'a close beside a working stop of the other instrument'): {
        'ok': True, 'cancels': [3],
        'said': None,
        'orders': [
            ('OTHER', 'SELL', 50.0, 'STP', None, 15.0, 0, True, 'GTC', '|mmr:a-stop-of-the-other', True),
            ('OTHER', 'SELL', 50.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('OTHER', 'MKT', 'SELL', 50.0, 4)],
    },
    ('a failed trim that cancelled a stop', 'a close beside a new stop of the same instrument'): {
        'ok': True, 'cancels': [3],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 70.0, 'STP', None, 8.0, 0, True, 'GTC', '|mmr:a-new-stop', True),
            ('AUDIT', 'SELL', 70.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 70.0, 4)],
    },
    ('a failed trim that cancelled a stop', 'the reduction half of a position-crossing order'): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 70.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
            ('AUDIT', 'SELL', 50.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 50.0, 4), ('AUDIT', 'MKT', 'SELL', 70.0, 3)],
    },
    ('a failed trim that cancelled a stop', "a strategy's close"): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 70.0, 'MKT', None, None, 0, True, 'DAY', 'momentum_strategy|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 70.0, 3)],
    },
    ('a failed trim that cancelled a stop', "an operator's close by approval"): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 70.0, 'MKT', None, None, 0, True, 'DAY', 'proposal|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 70.0, 3)],
    },
    ('a numpy trim', 'a plain close'): {
        'ok': True, 'cancels': [1],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 100.0, 2)],
    },
    ('a numpy trim', 'a partial close'): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 20.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 20.0, 2), ('AUDIT', 'MKT', 'SELL', 30.0, 1)],
    },
    ('a numpy trim', 'a close beside a working stop of the other instrument'): {
        'ok': True, 'cancels': [2],
        'said': None,
        'orders': [
            ('OTHER', 'SELL', 50.0, 'STP', None, 15.0, 0, True, 'GTC', '|mmr:a-stop-of-the-other', True),
            ('OTHER', 'SELL', 50.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 30.0, 1), ('OTHER', 'MKT', 'SELL', 50.0, 3)],
    },
    ('a numpy trim', 'a close beside a new stop of the same instrument'): {
        'ok': True, 'cancels': [1, 2],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 100.0, 'STP', None, 8.0, 0, True, 'GTC', '|mmr:a-new-stop', True),
            ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 100.0, 3)],
    },
    ('a numpy trim', 'the reduction half of a position-crossing order'): {
        'ok': True, 'cancels': [1],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
            ('AUDIT', 'SELL', 50.0, 'MKT', None, None, 0, True, 'DAY', 'global|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 50.0, 3), ('AUDIT', 'MKT', 'SELL', 100.0, 2)],
    },
    ('a numpy trim', "a strategy's close"): {
        'ok': True, 'cancels': [],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 70.0, 'MKT', None, None, 0, True, 'DAY', 'momentum_strategy|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 30.0, 1), ('AUDIT', 'MKT', 'SELL', 70.0, 2)],
    },
    ('a numpy trim', "an operator's close by approval"): {
        'ok': True, 'cancels': [1],
        'said': None,
        'orders': [
            ('AUDIT', 'SELL', 100.0, 'MKT', None, None, 0, True, 'DAY', 'proposal|mmr:the-exit', True),
        ],
        'working': [('AUDIT', 'MKT', 'SELL', 100.0, 2)],
    },
}


@pytest.mark.parametrize('exit_', list(EXITS))
@pytest.mark.parametrize('state', list(STATES))
def test_every_exit_reaches_the_broker_as_it_did_on_the_base_tree(state, exit_):
    assert _make(state, exit_) == AS_THE_BASE_TREE_SENT[(state, exit_)]


def test_the_table_of_the_base_tree_is_not_a_table_of_refusals():
    """The comparison would hold for a harness that refuses everything. It does
    not: after every state at least five different exits put an order at the
    broker, and the plain exits with nothing before them all went out whole."""
    table = AS_THE_BASE_TREE_SENT
    assert set(table) == {(state, exit_) for state in STATES for exit_ in EXITS}
    for state in STATES:
        went_out = [exit_ for exit_ in EXITS if table[(state, exit_)]['orders']]
        assert len(went_out) >= 5, (state, went_out)
    alone = {exit_: table[('nothing before', exit_)] for exit_ in EXITS}
    assert all(record['ok'] for record in alone.values())
    assert [order[1:4] for order in alone['a plain close']['orders']] == [('SELL', 100.0, 'MKT')]
    assert [order[1:4] for order in alone['a partial close']['orders']] == [('SELL', 20.0, 'MKT')]
    assert [order[1:4] for order in alone["a strategy's close"]['orders']] == [('SELL', 100.0, 'MKT')]
    assert alone['the reduction half of a position-crossing order']['orders'][0][1:4] == ('SELL', 100.0, 'MKT')
