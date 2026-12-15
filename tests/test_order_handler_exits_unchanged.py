"""An exit reaches the broker as it always did, in the states fix unit C14 refuses or reports in.

Unit C14 (BUG-182, BUG-183, BUG-417, BUG-349, BUG-350, BUG-224) changed what the two order
request handlers SAY: refusals made before the Trader is asked carry the "nothing was sent"
mark and one is logged, an order that names no size is refused at once where proposals are
required, a trader with no age limit authorises no opening, and the bookkeeping that runs
after a direct order was placed can fail without costing the reply. None of it is meant to
touch an order that reduces a position.

This file sends exits through the real stack - the RPC handlers, the Trader on the journal
branch production takes, the splitter, the executioner, the risk gate, the lifecycle
tracker; a broker that acknowledges every order and fills none - in those states:

* proposals are required: every front-door refusal of the unit is live (the first group);
* the trader has no age limit at all, and the request names an approved proposal (BUG-350);
* the bookkeeping after the placement fails: the Trader cannot read its record of cancelled
  exits, or the handler cannot describe it (BUG-224; the second group).

It states what the broker must have been handed - which orders, field for field, each
stamped an exit - and which working orders were cancelled for them. It names nothing the
unit added, so the same file runs on the tree before the unit, where it states the same: in
the second group that tree answers the caller with an exception, so only the broker's side
is compared there (the reply is what the unit repairs; tests/test_direct_close_accounting.py
holds it).

With ``MMR_C14_EXIT_DUMP`` set to a path, every state appends what reached the broker to
that file: the two trees' files are compared byte for byte.
"""
import json
import os

import pytest

from review.test_review_order_contract import _stock
from test_direct_exits_in_the_refusing_states import _a_working_stop, _cancelled
from test_direct_gate_opening_authority import _at_the_broker, _direct, servers  # noqa: F401  (a fixture)
from test_proposal_match_wiring import NOW, _clock, _proposal, _store, _wire
from trader.messaging.trader_service_api import TraderServiceApi


async def _direct_exit(server, action, quantity):
    return await _direct(server, action, quantity)


async def _direct_exit_at_a_limit(server, action, quantity):
    return await _direct(server, action, quantity, None, 12.0)


async def _direct_exit_by_amount(server, action, amount):
    return await _direct(server, action, None, amount)


async def _strategy_close(server, action, quantity):
    """A strategy's close as its executor sends it: the expressive RPC under the strategy's
    name. Where proposals are required and it names none, it is an exit all the same."""
    return await TraderServiceApi(server).place_expressive_order(
        _stock(), action, quantity, {'order_type': 'MARKET'}, algo_name='orb_audit',
        client_intent_id='orb_audit:close:1')


async def _approved_close_on_a_trader_with_no_age_limit(server, action, quantity):
    """The approved 7-share limit order of a strategy, closing; the trader object has no
    ``proposal_ttl`` attribute (no constructor leaves one out; the unit's state for BUG-350)."""
    proposal = _proposal(action)
    pid = _store(server, proposal)
    server.__dict__.pop('proposal_ttl', None)
    assert not hasattr(server, 'proposal_ttl')
    with _clock(NOW):
        return await TraderServiceApi(server).place_expressive_order(**_wire(pid, proposal))


async def _emergency_close(server, action, quantity):
    return await TraderServiceApi(server).emergency_close_position(100, quantity, 'orb_audit', 'orb_audit:emergency:1')


# name -> (position, the operator's own working stop over that many shares or None, how it is sent,
#          action, quantity or amount, the order(s) the broker must be handed, is the reply a success)
EXITS = {
    'a plain close': (100.0, None, _direct_exit, 'SELL', 100.0, [('SELL', 100.0, 'MKT')], True),
    'a partial close': (100.0, None, _direct_exit, 'SELL', 40.0, [('SELL', 40.0, 'MKT')], True),
    'a cover': (-50.0, None, _direct_exit, 'BUY', 50.0, [('BUY', 50.0, 'MKT')], True),
    'a limit exit': (100.0, None, _direct_exit_at_a_limit, 'SELL', 100.0, [('SELL', 100.0, 'LMT')], True),
    'an exit sized by an amount': (500.0, None, _direct_exit_by_amount, 'SELL', 1000.0, [('SELL', 100.0, 'MKT')], True),
    'a close beside a working stop': (
        100.0, 100.0, _direct_exit, 'SELL', 100.0, [('SELL', 100.0, 'STP'), ('SELL', 100.0, 'MKT')], True),
    'a partial close beside a working stop': (
        100.0, 100.0, _direct_exit, 'SELL', 40.0, [('SELL', 100.0, 'STP'), ('SELL', 40.0, 'MKT')], True),
    'the reduction half of a position-crossing order': (
        100.0, None, _direct_exit, 'SELL', 150.0, [('SELL', 100.0, 'MKT')], False),
    'a strategy\'s close': (100.0, None, _strategy_close, 'SELL', 100.0, [('SELL', 100.0, 'MKT')], True),
    'a strategy\'s approved close on a trader with no age limit': (
        100.0, None, _approved_close_on_a_trader_with_no_age_limit, 'SELL', 7.0, [('SELL', 7.0, 'LMT')], True),
    'an emergency close': (100.0, None, _emergency_close, 'SELL', 100.0, [('SELL', 100.0, 'MKT')], True),
}


def _record(state, server):
    """What the broker saw, for the comparison of the two trees."""
    path = os.environ.get('MMR_C14_EXIT_DUMP')
    if path:
        with open(path, 'a') as dump:
            dump.write(json.dumps({'state': state, 'at_the_broker': _at_the_broker(server),
                                   'cancelled': _cancelled(server),
                                   'cancel_requests': server.client.ib.cancelOrder.call_count},
                                  sort_keys=True, default=str) + '\n')


def _the_broker_holds(server, stop, expected):
    at_the_broker = _at_the_broker(server)
    exits = [order for order in at_the_broker if order['orderType'] != 'STP']
    assert exits and all(order['exit'] is True for order in exits), at_the_broker
    assert [(order['action'], order['quantity'], order['orderType']) for order in at_the_broker] == expected
    # A stop that would over-reduce beside the new exit is cancelled to make room for it.
    assert _cancelled(server) == ([('STP', stop)] if stop else [])
    assert server.client.ib.cancelOrder.call_count == (1 if stop else 0)


@pytest.mark.asyncio
@pytest.mark.parametrize('state', sorted(EXITS))
async def test_an_exit_goes_out_where_proposals_are_required(servers, state):
    held, stop, send, action, size, expected, placed = EXITS[state]
    server = servers(held, required=True)
    if stop:
        await _a_working_stop(server, stop, 'global')
    reply = await send(server, action, size)
    _record(state, server)

    _the_broker_holds(server, stop, expected)
    if placed:
        assert reply.is_success() and not reply.error, reply.error
    else:
        # The crossing order: its reduction stands, its opening half is nobody's to place.
        assert reply.execution_outcome['reduction']['status'] == 'SUBMITTED'
        assert reply.execution_outcome['opening']['status'] == 'REJECTED'


def _the_trader_cannot_read_its_record(server, monkeypatch):
    def unreadable():
        raise RuntimeError('the record cannot be read')

    server.executioner.pop_displaced = unreadable


def _the_handler_cannot_describe_the_record(server, monkeypatch):
    import trader.trading.executioner as executioner

    def undescribable(displaced):
        raise RuntimeError('the record cannot be described')

    monkeypatch.setattr(executioner, 'describe_displaced', undescribable)


_BOOKKEEPING = {
    'the trader cannot read its record': _the_trader_cannot_read_its_record,
    'the handler cannot describe the record': _the_handler_cannot_describe_the_record,
}


@pytest.mark.asyncio
@pytest.mark.parametrize('broken', sorted(_BOOKKEEPING))
@pytest.mark.parametrize('state', ['a plain close', 'a close beside a working stop',
                                   'a partial close beside a working stop',
                                   'the reduction half of a position-crossing order'])
@pytest.mark.parametrize('required', [True, False], ids=['proposals required', 'proposals not required'])
async def test_an_exit_is_at_the_broker_whatever_becomes_of_the_bookkeeping_after_it(
        servers, monkeypatch, state, broken, required):
    """The bookkeeping runs after the placement has returned. Whatever it does to the reply,
    the order is the order, and nothing further is sent or cancelled for it."""
    held, stop, send, action, size, expected, _placed = EXITS[state]
    server = servers(held, required=required)
    if stop:
        await _a_working_stop(server, stop, 'global')
    _BOOKKEEPING[broken](server, monkeypatch)
    try:
        await send(server, action, size)
    except Exception:
        pass            # the tree before the unit: the bookkeeping's failure in place of the reply
    _record(f'{state} / {broken} / required={required}', server)

    if state.startswith('the reduction half') and not required:
        # May open: the opening half is placed after the reduction, as the opening it is.
        expected = expected + [('SELL', 50.0, 'MKT')]
        at_the_broker = _at_the_broker(server)
        assert [(order['action'], order['quantity'], order['orderType'], order['exit'])
                for order in at_the_broker] == [('SELL', 100.0, 'MKT', True), ('SELL', 50.0, 'MKT', False)]
        return
    _the_broker_holds(server, stop, expected)
