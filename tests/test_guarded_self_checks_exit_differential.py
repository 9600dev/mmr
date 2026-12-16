"""Guarded and counted self-checks (the owner's answer C of 2026-12-16): the differential of exits.

The owner's answer: a runtime self-check may sit on the path of an exit only where a
failing check cannot stop the exit - "caught, logged at ERROR, counted in the self-check
report and shown by `mmr status`, and the exit proceeds". The unit that builds it

  * counts a failure of the three contracts a direct order is judged by
    (``direct_order_request``: ``contradictions``, ``refusal_text``, ``reading_notes``);
  * brings back two contracts on the owner an OPENING is counted under
    (``order_reference``: ``checked_broker_reference``, ``checked_stamped_owner``), asked
    where the two gate sites name the risk gate's bucket.

The system's first rule is that an exit is never refusable, so this file sends EXITS
through the real stack - the RPC handlers, ``Trader``, the executioner, the real risk
gate and event store, reduction coordination and the durable intent journal; only the
broker is a recording fake (tests/staged_broker.py) - and states what reached the
broker: every order as it crossed the IB adapter (side, size, type, prices, time in
force, the whole reference, and what the SERVER called it: ``[exit]`` when its
``ORDER_SUBMITTED`` row carries the ``exit_class`` stamp, ``[open]`` when it does not)
and every cancel.

``BEFORE`` is that record on the tree before the unit (3b1d1b36, the published base),
with every check answering. It was recorded there with this file's own ``frame`` and
this file passes there against it, cell for cell (the cells that break a function the
base does not have are skipped there). On a tree with the unit:

  * with every check answering, every cell is ``BEFORE``, whole;
  * with EACH of the five contracted functions made to fail (its body answers something
    its contract refuses), every exit and every cancel of every cell is ``BEFORE``: the
    same orders, the same references byte for byte, the same cancels;
  * with one of the two owner contracts failing, the OPENING part of an order through
    zero is ``BEFORE`` as well - it is counted and sent as without the contract.

The one cell in which an order differs when a check fails is an opening, and it is as it
was before the unit: with ``contradictions`` or ``refusal_text`` failing, the opening
part of an order through zero that CONTRADICTS ITSELF is not judged and goes on as it
did before decision 6 (``OPENING_UNJUDGED``; tests/test_direct_order_contradictions.py
holds the same on the base).

Every number here is invented for the test.
"""

from __future__ import annotations

import datetime as dt
import re

import pytest

import staged_broker
from gate_harness import submissions
from staged_broker import staged_stack
from trader.trading import direct_order_request, order_reference

LIMIT = 7.25            # a limit below the market (9.98 / 10.02), riding on a MARKET order

# name -> the holding, an order placed first (the working stop), and the request.
SCENARIOS = {
    'a plain close':
        dict(held=1500, action='SELL', quantity=1500, limit=None, label='manual'),
    'a partial close at a limit':
        dict(held=1500, action='SELL', quantity=400, limit=9.97, label='manual'),
    "a close beside the owner's own working stop":
        dict(held=1500, stop='manual', action='SELL', quantity=1500, limit=None, label='manual'),
    'the reducing part of an order through zero':
        dict(held=5, action='SELL', quantity=8, limit=None, label='manual'),
    "a strategy's close beside its own stop":
        dict(held=1500, stop='orb_audit', action='SELL', quantity=1500, limit=None, label='orb_audit'),
    'a cover of a short':
        dict(held=-80, action='BUY', quantity=80, limit=None, label='manual'),
    # The same exits saying MARKET and stating a limit price: the request a direct order
    # is judged for (the expressive path has no such request).
    'a close that says market and states a limit':
        dict(held=1500, action='SELL', quantity=1500, limit=LIMIT, market=True, label='manual', paths=('direct',)),
    'a close beside the own stop that says market and states a limit':
        dict(held=1500, stop='manual', action='SELL', quantity=1500, limit=LIMIT, market=True, label='manual',
             paths=('direct',)),
    'an order through zero that says market and states a limit':
        dict(held=5, action='SELL', quantity=8, limit=LIMIT, market=True, label='manual', paths=('direct',)),
    # The third order path: a protective stop on the holding.
    'a protective stop':
        dict(held=1500, action='SELL', quantity=1500, stop_only=8.25, label='manual', paths=('standalone',)),
}

CELLS = [(name, path) for name, scenario in SCENARIOS.items()
         for path in scenario.get('paths', ('expressive', 'direct'))]

# name -> (module, the contracted function's name, a body its contract refuses)
BROKEN = {
    'contradictions': (direct_order_request, 'contradictions',
                       lambda market_order, limit_price, quantity, equity_amount: ('neither',)),
    'refusal_text': (direct_order_request, 'refusal_text', lambda found, limit_price, equity_amount: ''),
    'reading_notes': (direct_order_request, 'reading_notes',
                      lambda found, limit_price, equity_amount, currency, sized_quantity: ()),
    'checked_broker_reference': (order_reference, 'checked_broker_reference',
                                 lambda order_ref, intent_id: order_ref + 'x' * 300),
    'checked_stamped_owner': (order_reference, 'checked_stamped_owner', lambda order_ref, intent_id: ''),
}
OWNER_CONTRACTS = ('checked_broker_reference', 'checked_stamped_owner')

# (cell, broken) -> why the OPENING part of that cell differs from BEFORE when the check
# fails. The exits and the cancels of the cell do not.
OPENING_UNJUDGED = {
    (('an order through zero that says market and states a limit', 'direct'), 'contradictions'):
        'nothing is judged: the opening part goes on as it did before decision 6 (it is gated like any opening)',
    (('an order through zero that says market and states a limit', 'direct'), 'refusal_text'):
        'the opening part is not refused for the contradiction: it goes on as it did before decision 6',
}


# A standalone order is sent under a request id the server makes for it.
_REQUEST_OF_ITS_OWN = re.compile(r'protective:[0-9a-f]{32}$')


def _break(patch, name) -> bool:
    """Make the contracted function ``name`` fail its contract. False on a tree that does
    not have the function (the base, for the two owner contracts)."""
    module, function, wrong = BROKEN[name]
    contracted = getattr(module, function, None)
    if contracted is None:
        return False
    patch.setattr(getattr(contracted, '__deal_contract'), 'func', wrong)
    return True


async def frame(tmp_path, name, path) -> dict:
    """What reached the broker for one cell: every order sent, in order, as
    ``'<type> <side> <size> @<limit>/<stop> <tif> ref=<the whole reference> [exit|open]'``,
    and every cancel as the position of the cancelled order in that list."""
    scenario = SCENARIOS[name]
    stack = staged_stack(tmp_path, held=scenario['held'], other_held=50, gate=True)
    try:
        contract = staged_broker.audit()
        # This connection has completed its positions sync: the state in which a direct
        # order that contradicts itself is judged whole (before it, nothing is refused).
        stack.trader._positions_synced_ib = stack.trader.client.ib
        if scenario.get('stop'):
            placed = await stack.api.place_standalone_order(
                contract, scenario['action'], abs(scenario['held']), 'STP', aux_price=8.25,
                order_ref=scenario['stop'])
            assert placed.is_success(), placed.error
        if path == 'standalone':
            reply = await stack.api.place_standalone_order(
                contract, scenario['action'], scenario['quantity'], 'STP', aux_price=scenario['stop_only'],
                order_ref=scenario['label'])
        elif path == 'expressive':
            spec = ({'order_type': 'MARKET'} if scenario['limit'] is None
                    else {'order_type': 'LIMIT', 'limit_price': scenario['limit']})
            reply = await stack.api.place_expressive_order(
                contract, scenario['action'], scenario['quantity'], spec, algo_name=scenario['label'],
                client_intent_id='the-exit')
        else:
            reply = await stack.api.place_order_simple(
                contract, scenario['action'], equity_amount=None, quantity=scenario['quantity'],
                limit_price=scenario['limit'],
                market_order=scenario.get('market', scenario['limit'] is None),
                algo_name=scenario['label'], client_intent_id='the-exit')
        stamps = {row.order_id: row.metadata.get('exit_class')
                  for row in submissions(stack.trader.event_store.query_since(dt.datetime(2000, 1, 1)))}
        position = {sent.order_id: index for index, sent in enumerate(stack.broker.sent)}
        return {
            'sent': [
                f'{sent.order_type} {sent.action} {sent.quantity:g} @{sent.limit_price}/{sent.aux_price} '
                f'{sent.tif} ref={_REQUEST_OF_ITS_OWN.sub("protective:<its own>", sent.order_ref)} '
                f'[{"exit" if stamps.get(sent.order_id) is True else "open"}]'
                for sent in stack.broker.sent],
            'cancels': [position[order_id] for order_id in stack.broker.cancels],
            'answered': 'success' if reply.is_success() else str(reply.error).split(':', 1)[0],
        }
    finally:
        stack.close()


def exits(recorded: dict) -> dict:
    """The exits of a frame - every order the server stamped an exit, and every cancel."""
    return {'sent': [line for line in recorded['sent'] if line.endswith('[exit]')],
            'cancels': recorded['cancels']}


# Recorded on 3b1d1b36 (the base of the unit) with this file's `frame`.
BEFORE = {
    ('a plain close', 'expressive'): {
        'sent': [
            'MKT SELL 1500 @None/None DAY ref=manual|mmr:the-exit [exit]',
        ], 'cancels': [], 'answered': 'success'},
    ('a plain close', 'direct'): {
        'sent': [
            'MKT SELL 1500 @None/None DAY ref=manual|mmr:the-exit [exit]',
        ], 'cancels': [], 'answered': 'success'},
    ('a partial close at a limit', 'expressive'): {
        'sent': [
            'LMT SELL 400 @9.97/None DAY ref=manual|mmr:the-exit [exit]',
        ], 'cancels': [], 'answered': 'success'},
    ('a partial close at a limit', 'direct'): {
        'sent': [
            'LMT SELL 400 @9.97/None DAY ref=manual|mmr:the-exit [exit]',
        ], 'cancels': [], 'answered': 'success'},
    ("a close beside the owner's own working stop", 'expressive'): {
        'sent': [
            'STP SELL 1500 @None/8.25 GTC ref=manual|mmr:protective:<its own> [exit]',
            'MKT SELL 1500 @None/None DAY ref=manual|mmr:the-exit [exit]',
        ], 'cancels': [0], 'answered': 'success'},
    ("a close beside the owner's own working stop", 'direct'): {
        'sent': [
            'STP SELL 1500 @None/8.25 GTC ref=manual|mmr:protective:<its own> [exit]',
            'MKT SELL 1500 @None/None DAY ref=manual|mmr:the-exit [exit]',
        ], 'cancels': [0], 'answered': 'success'},
    ('the reducing part of an order through zero', 'expressive'): {
        'sent': [
            'MKT SELL 5 @None/None DAY ref=manual|mmr:the-exit [exit]',
            'MKT SELL 3 @None/None DAY ref=manual|mmr:the-exit [open]',
        ], 'cancels': [], 'answered': 'success'},
    ('the reducing part of an order through zero', 'direct'): {
        'sent': [
            'MKT SELL 5 @None/None DAY ref=manual|mmr:the-exit [exit]',
            'MKT SELL 3 @None/None DAY ref=manual|mmr:the-exit [open]',
        ], 'cancels': [], 'answered': 'success'},
    ("a strategy's close beside its own stop", 'expressive'): {
        'sent': [
            'STP SELL 1500 @None/8.25 GTC ref=orb_audit|mmr:protective:<its own> [exit]',
            'MKT SELL 1500 @None/None DAY ref=orb_audit|mmr:the-exit [exit]',
        ], 'cancels': [0], 'answered': 'success'},
    ("a strategy's close beside its own stop", 'direct'): {
        'sent': [
            'STP SELL 1500 @None/8.25 GTC ref=orb_audit|mmr:protective:<its own> [exit]',
            'MKT SELL 1500 @None/None DAY ref=orb_audit|mmr:the-exit [exit]',
        ], 'cancels': [0], 'answered': 'success'},
    ('a cover of a short', 'expressive'): {
        'sent': [
            'MKT BUY 80 @None/None DAY ref=manual|mmr:the-exit [exit]',
        ], 'cancels': [], 'answered': 'success'},
    ('a cover of a short', 'direct'): {
        'sent': [
            'MKT BUY 80 @None/None DAY ref=manual|mmr:the-exit [exit]',
        ], 'cancels': [], 'answered': 'success'},
    ('a close that says market and states a limit', 'direct'): {
        'sent': [
            'MKT SELL 1500 @None/None DAY ref=manual|mmr:the-exit [exit]',
        ], 'cancels': [], 'answered': 'success'},
    ('a close beside the own stop that says market and states a limit', 'direct'): {
        'sent': [
            'STP SELL 1500 @None/8.25 GTC ref=manual|mmr:protective:<its own> [exit]',
            'MKT SELL 1500 @None/None DAY ref=manual|mmr:the-exit [exit]',
        ], 'cancels': [0], 'answered': 'success'},
    ('an order through zero that says market and states a limit', 'direct'): {
        'sent': [
            'MKT SELL 5 @None/None DAY ref=manual|mmr:the-exit [exit]',
        ], 'cancels': [], 'answered': 'success'},
    ('a protective stop', 'standalone'): {
        'sent': [
            'STP SELL 1500 @None/8.25 GTC ref=manual|mmr:protective:<its own> [exit]',
        ], 'cancels': [], 'answered': 'success'},
}


@pytest.mark.asyncio
@pytest.mark.parametrize('cell', CELLS, ids=[f'{name} / {path}' for name, path in CELLS])
async def test_with_every_check_answering_what_reaches_the_broker_is_what_it_was(tmp_path, cell):
    assert await frame(tmp_path, *cell) == BEFORE[cell]


@pytest.mark.asyncio
@pytest.mark.parametrize('broken', sorted(BROKEN))
@pytest.mark.parametrize('cell', CELLS, ids=[f'{name} / {path}' for name, path in CELLS])
async def test_with_a_check_failing_every_exit_and_every_cancel_is_what_it_was(tmp_path, monkeypatch, cell, broken):
    if not _break(monkeypatch, broken):
        pytest.skip(f'{broken} is not on this tree (the base of the unit)')
    recorded = await frame(tmp_path, *cell)
    assert exits(recorded) == exits(BEFORE[cell])
    if (cell, broken) in OPENING_UNJUDGED:
        assert recorded != BEFORE[cell], OPENING_UNJUDGED[(cell, broken)]
        return
    # Nothing else differs either: the opening part of an order through zero is counted
    # and sent as without the contract, and the answer is the same.
    assert recorded == BEFORE[cell]


def test_no_cell_is_without_an_exit_and_the_table_is_whole():
    """The differential is of exits: every cell sends at least one order the server
    stamps an exit, both paths of an order through zero also send the opening part the
    owner contracts are asked for, and nothing is listed that is not a cell."""
    assert set(BEFORE) == set(CELLS)
    assert all(exits(recorded)['sent'] for recorded in BEFORE.values())
    crossing = 'the reducing part of an order through zero'
    for path in ('expressive', 'direct'):
        assert [line.rsplit(' ', 1)[1] for line in BEFORE[(crossing, path)]['sent']] == ['[exit]', '[open]']
    assert all(cell in CELLS and broken in BROKEN for cell, broken in OPENING_UNJUDGED)
    assert set(OWNER_CONTRACTS) <= set(BROKEN)
