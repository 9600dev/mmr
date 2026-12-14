"""Exits under, and after, a label that ends in the bare marker: what reaches the broker, before and after BUG-191.

``Trader.reserve_broker_order`` now appends the request id to a label whose
last ``|mmr:`` has nothing after it (it used to send ``'strat|mmr:'`` as
written, naming no request). Every order passes through that function, so
this is the change's differential of exits: the scenarios below were run on
the tree before the change and on the tree with it, and what each sends is
written down here. The statement on the tree with the change is one line -
**an exit under such a label, or after an order under such a label, is the
exit the plain label gives** - and the plain label's exits are the same on
both trees (compared record for record, see ``MMR_C16_EXITS_OUT``).

Two states:

* THE EXIT ITSELF is sent under the label (seven exits: a plain close, a
  partial close, a close beside the owner's working stop, the reduction half
  of an order through zero, a strategy's close, a cover of a short, a
  protective stop). On both trees the same orders reach the broker - type,
  side, size, prices, time in force, what is cancelled, what the caller is
  told. THE ONE DIFFERENCE is the reference: ``'strat|mmr:'`` before,
  ``'strat|mmr:<its request id>'`` now.

* The exit comes AFTER an order under the label (SELL 500 LIMIT of 1,500
  held), while that order works and after it has filled. This is the
  difference the repair is for, and it goes one way only: the tree before
  the change cut the later exit down by, or deferred it behind, a
  reservation nothing could match to its order (``BEFORE_THE_CHANGE``, as
  measured); the tree with it sends the exit the plain label sends.

Nothing is refused, delayed, shrunk, resized or cancelled on the new tree
that was not on the old one.

The real Trader, executioner, reduction coordinator, gate, journals and RPC
layer; only the broker is a fake (``staged_broker``). Set
``MMR_C16_EXITS_OUT`` to a path to have every scenario's record written
there as JSON (that is how the two trees were compared).
"""
from __future__ import annotations

import json
import os

import pytest

import staged_broker
from staged_broker import staged_stack

HELD = 1500
_RECORDS: dict = {}


def _record(name: str, record: dict) -> dict:
    _RECORDS[name] = record
    path = os.environ.get('MMR_C16_EXITS_OUT')
    if path:
        with open(path, 'w') as out:
            json.dump(_RECORDS, out, indent=1, sort_keys=True, default=str)
    return record


async def _place(stack, path, action, quantity, *, label, intent, contract=None, limit=None):
    contract = contract or staged_broker.audit()
    if path == 'approve path':
        spec = {'order_type': 'MARKET'} if limit is None else {'order_type': 'LIMIT', 'limit_price': limit}
        return await stack.api.place_expressive_order(
            contract, action, quantity, spec, algo_name=label, client_intent_id=intent)
    if path == 'direct path':
        return await stack.api.place_order_simple(
            contract, action, equity_amount=None, quantity=quantity, limit_price=limit,
            market_order=limit is None, algo_name=label, client_intent_id=intent)
    return await stack.api.place_standalone_order(
        contract, action, quantity, 'STP', aux_price=8.25 if action == 'SELL' else 25.0, order_ref=label,
        client_intent_id=intent)


def _answer(result) -> list:
    return [result.is_success(), str(result.error or '').split(':')[0].split(' ')[0], bool(result.not_submitted)]


def _state(stack, *answers) -> dict:
    """Everything that crossed the adapter, in order, and what is left of it."""
    broker = stack.broker
    ids = [sent.order_id for sent in broker.sent]
    return dict(
        orders=[[sent.order_type, sent.action, sent.quantity, sent.con_id, sent.limit_price, sent.aux_price,
                 sent.tif, sent.transmit, sent.parent_id, broker.status(sent.order_id)] for sent in broker.sent],
        references=[sent.order_ref for sent in broker.sent],
        cancels=[ids.index(order_id) for order_id in broker.cancels],
        answers=[_answer(answer) for answer in answers])


# =========================================================================== the exit itself under the label

#: name -> how it is asked. ``owner`` is the plain name; the label under test is ``owner + '|mmr:'``.
UNDER_THE_LABEL = {
    'a plain close': dict(path='direct path', action='SELL', quantity=1500),
    'a partial close': dict(path='direct path', action='SELL', quantity=400),
    "a close beside the owner's working stop": dict(path='direct path', action='SELL', quantity=1500,
                                                    beside_a_stop=True),
    'the reduction half of an order through zero': dict(path='approve path', action='SELL', quantity=1800),
    "a strategy's close": dict(path='approve path', action='SELL', quantity=1500, owner='orb_one'),
    'a cover of the short': dict(path='approve path', action='BUY', quantity=50, contract=staged_broker.other),
    'a protective stop': dict(path='protective', action='SELL', quantity=1500),
}

#: What each of them puts at the broker - on both trees, under either label:
#: [type, side, size, conId, limit, stop price, tif, transmit, parent, status now].
def _market(action, quantity, conid=100):
    return ['MKT', action, quantity, conid, None, None, 'DAY', True, 0, 'Submitted']


THE_EXIT = {
    'a plain close': [_market('SELL', 1500.0)],
    'a partial close': [_market('SELL', 400.0)],
    "a close beside the owner's working stop": [_market('SELL', 1500.0)],
    'the reduction half of an order through zero': [_market('SELL', 1500.0), _market('SELL', 300.0)],
    "a strategy's close": [_market('SELL', 1500.0)],
    'a cover of the short': [_market('BUY', 50.0, conid=200)],
    'a protective stop': [['STP', 'SELL', 1500.0, 100, None, 8.25, 'GTC', True, 0, 'Submitted']],
}


async def _under(tmp_path, name, bare: bool) -> dict:
    exit_ = UNDER_THE_LABEL[name]
    owner = exit_.get('owner', 'strat')
    stack = staged_stack(tmp_path, held=HELD, other_held=-50, gate=True)
    try:
        if exit_.get('beside_a_stop'):
            stop = await _place(stack, 'protective', 'SELL', HELD, label=owner, intent='the-stop')
            assert stop.is_success(), stop.error
        contract = exit_['contract']() if 'contract' in exit_ else None
        result = await _place(stack, exit_['path'], exit_['action'], exit_['quantity'],
                              label=owner + '|mmr:' if bare else owner, intent='the-exit', contract=contract)
        return _state(stack, result)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('name', list(UNDER_THE_LABEL))
async def test_an_exit_under_a_label_ending_in_the_bare_marker_is_the_exit_the_plain_label_sends(tmp_path, name):
    (tmp_path / 'bare').mkdir()
    (tmp_path / 'plain').mkdir()
    bare = _record(f'under the bare label | {name}', await _under(tmp_path / 'bare', name, bare=True))
    plain = _record(f'under the plain label | {name}', await _under(tmp_path / 'plain', name, bare=False))

    stop = ([['STP', 'SELL', 1500.0, 100, None, 8.25, 'GTC', True, 0, 'Cancelled']]
            if UNDER_THE_LABEL[name].get('beside_a_stop') else [])
    assert plain['orders'] == stop + THE_EXIT[name]
    assert plain['cancels'] == ([0] if stop else [])
    assert plain['answers'] == [[True, '', False]]
    # The order, what it cancelled and what the caller was told: the plain label's.
    assert {key: bare[key] for key in ('orders', 'cancels', 'answers')} == {
        key: plain[key] for key in ('orders', 'cancels', 'answers')}
    # ... and so is the reference now: it names the request (it was 'strat|mmr:').
    assert bare['references'] == plain['references']
    assert all(reference.endswith('|mmr:the-exit') for reference in bare['references'][len(stop):])


# =========================================================================== an exit after an order under the label

#: The later exit, asked by somebody else (the operator, or another strategy)
#: after SELL 500 LIMIT 10.50 was sent under the label. ``beyond`` is added to
#: what is held when the exit is asked (1,500 while the first order works,
#: 1,000 once it has filled).
AFTERWARDS = {
    'a close of the rest': dict(path='direct path', action='SELL', quantity=1000, label=''),
    'a partial close': dict(path='direct path', action='SELL', quantity=400, label=''),
    'a close of the rest beside a working stop': dict(path='direct path', action='SELL', quantity=1000, label='',
                                                      beside_a_stop=True),
    'the reduction half of an order through zero': dict(path='approve path', action='SELL', beyond=300, label=''),
    "a strategy's close": dict(path='approve path', action='SELL', quantity=1000, label='orb_one'),
    'a protective stop': dict(path='protective', action='SELL', quantity=1000, label=''),
}
STATES = ['while it works', 'after it has filled']


async def _after(tmp_path, name, state, bare: bool) -> dict:
    exit_ = AFTERWARDS[name]
    stack = staged_stack(tmp_path, held=HELD, other_held=50, gate=True)
    try:
        first = await _place(stack, 'direct path', 'SELL', 500, label='strat|mmr:' if bare else 'strat',
                             intent='the-earlier-order', limit=10.5)
        assert first.is_success(), first.error
        if state == 'after it has filled':
            stack.broker.fill(stack.broker.sent[0].order_id)
        answers = []
        if exit_.get('beside_a_stop'):
            answers.append(await _place(stack, 'protective', 'SELL', 1000, label=exit_['label'], intent='the-stop'))
        quantity = exit_.get('quantity') or stack.broker.held(staged_broker.audit()) + exit_['beyond']
        answers.append(await _place(stack, exit_['path'], exit_['action'], quantity, label=exit_['label'],
                                    intent='the-exit'))
        return _state(stack, *answers)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('state', STATES)
@pytest.mark.parametrize('name', list(AFTERWARDS))
async def test_an_exit_after_an_order_under_such_a_label_is_the_exit_sent_after_one_under_the_plain_label(
        tmp_path, name, state):
    (tmp_path / 'bare').mkdir()
    (tmp_path / 'plain').mkdir()
    bare = _record(f'after an order under the bare label, {state} | {name}',
                   await _after(tmp_path / 'bare', name, state, bare=True))
    plain = _record(f'after an order under the plain label, {state} | {name}',
                    await _after(tmp_path / 'plain', name, state, bare=False))

    assert bare == plain
    # ... and what that is: every exit is answered as placed, for its whole size.
    assert all(answer == [True, '', False] for answer in plain['answers']), plain['answers']
    assert plain['orders'][0][:5] == ['LMT', 'SELL', 500.0, 100, 10.5]
    sent = [order[2] for order in bare['orders'][1:]]
    assert sent == SENT_AFTERWARDS[name]
    # The tree before the change sent the same orders, smaller or equal: never one more, never a larger one.
    before = BEFORE_THE_CHANGE[name]
    assert len(before) == len(sent) and all(was <= now for was, now in zip(before, sent))


#: The size of every order that follows the first one, in both states, on the
#: tree with the change (after the bare label and after the plain one) ...
SENT_AFTERWARDS = {
    'a close of the rest': [1000.0],
    'a partial close': [400.0],
    'a close of the rest beside a working stop': [1000.0, 1000.0],          # the stop, then the close that replaces it
    'the reduction half of an order through zero': [1000.0, 300.0],
    "a strategy's close": [1000.0],
    'a protective stop': [1000.0],
}
#: ... and MEASURED ON THE TREE BEFORE THE CHANGE (b8c26947), for the record,
#: after the order under ``'strat|mmr:'``, in both states: the working order
#: was counted once as an order and once more as a reservation naming a
#: request no broker order carried, so 500 of the 1,000 free shares were out
#: of every later exit's reach - also once the order had filled. Each was
#: answered as placed. (After the order under the plain label the tree before
#: the change sent what the tree with it sends: ``SENT_AFTERWARDS``.)
BEFORE_THE_CHANGE = {
    'a close of the rest': [500.0],
    'a partial close': [400.0],
    'a close of the rest beside a working stop': [500.0, 500.0],
    'the reduction half of an order through zero': [500.0, 300.0],
    "a strategy's close": [500.0],
    'a protective stop': [500.0],
}


def test_the_table_of_exits_names_the_five_kinds_and_more():
    assert len(UNDER_THE_LABEL) == 7 and len(AFTERWARDS) * len(STATES) == 12
    assert set(THE_EXIT) == set(UNDER_THE_LABEL)
    assert set(SENT_AFTERWARDS) == set(BEFORE_THE_CHANGE) == set(AFTERWARDS)
