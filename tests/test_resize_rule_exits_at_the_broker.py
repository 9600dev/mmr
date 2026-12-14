"""What reaches the broker for an EXIT is what reached it before the trim rule
was stated as two comparisons - except the resize requests the owner chose to
defer.

Fix unit D113 (the owner's decision 63, 2026-12-13: "Defer them
(recommended): the trim rule stated as comparisons") changed one line of
``trader.trading.resize_plan.resize_plan``: a resize is a trim exactly when the
target lies between zero and the position, decided without a product and
without an ``abs()``. ``Trader._resize_position`` mints the trim EXIT-CLASS,
so that line is on a path an exit takes, and this file is the differential the
unit owes: the same exits, in the same states, on the tree before the unit
and on the tree with it.

Everything runs the real ``TraderServiceApi`` -> ``Trader`` (durable intent
journal) -> executioner -> chokepoint -> fake broker of
``tests/gate_money_fixtures.py`` (a CAD account, a four-price quote, another
account's 5,000,000 shares in the same instrument).

THE EXITS (``EXITS``), each in the worlds where it is one:
    a plain close and a partial close; a cover and a partial cover of a short;
    a close beside our own working stop; the reduction half of a
    position-crossing order, both directions; a strategy's close (the
    expressive path under a strategy's name); and the resize trims
    themselves - to a target inside the position, to flat with a zero of
    either sign, of a short, of a fractional holding, with a numpy float64
    and a numpy int8 as the target, and beside a working stop (deferred,
    nothing cancelled).

THE STATES (``PRIORS``): the requests the unit newly DEFERS, made on the same
server just before the exit - the state the unit newly creates is "a resize
intent that was answered DEFERRED and sent nothing" where the old tree had put
an order at the broker:
    a. a short asked to GROW by a target that is a numpy integer at its
       type's minimum (BUG-116, BUG-125);
    b. a FLAT instrument asked for such a target (BUG-113);
    c. a target through zero so small that its product with the position
       underflows (BUG-162).

WHAT IS COMPARED WITH THE BASE TREE
    ``AS_THE_BASE_TREE_SENT`` is the record of every exit made alone, taken on
    the tree before the unit (191fe1bc, this file copied into a scratch
    worktree of it) - orders with side, size, type and account, cancels, the
    exit-class stamp of each submission, and the reply. The first test holds
    this tree to it, record for record: 38 exits, no difference.

    The second test makes each exit after each state that applies to its
    world and demands the SAME record as the exit alone: a deferred resize
    leaves nothing behind - no order, no cancel, no reservation that an exit
    then waits for. (On the base tree this is where the two trees differ, and
    only because the prior request itself put an order at the broker there.)

THE DIFFERENCES, EVERY ONE (``WHAT_THE_BASE_TREE_SENT_FOR``, the third test)
    Twelve requests the base tree answered with an order - recorded there,
    side and size - and this tree defers with the text of any other grow.
    Each is accepted by decision 63: "Defer them ... the trim rule stated as
    comparisons". None of them is what was asked for: the caller asked to
    GROW a short, or to open from flat, or named a target on the other side
    of zero. Eight opened exposure or went through zero (a BUY of 128 from
    flat; a BUY of 32,668 against a short of 100). Four reduced the position
    all the same, and these are the exit-class orders that went out and no
    longer do:
        short 100,    asked to grow to np.int8(-128)     BUY 28
        short 20,000, asked to grow to np.int16(-32768)  BUY 12,768
        long 0.25,    target -5e-324                     SELL 0.25 (to flat)
        short 0.25,   target 5e-324                      BUY 0.25 (to flat)
    The first two were answers to a request to grow. The last two are
    deferred because a target on the other side of zero is not between zero
    and the position; ``mmr close`` flattens a position.

    On the base tree the second test fails in all of its 119 cases, because
    the prior request is not deferred there. In 84 of them the exit that
    follows is still the exit alone; in 35 it is not, and the reason is the
    first difference again: the order the prior request put at the broker is
    a working order on the reducing side, so the exit that follows cancelled
    it to make room, or was deferred behind it. On this tree no exit is
    deferred or changed by a deferred resize.

WHAT THE FAKE BROKER DOES NOT MODEL: fills. A position-crossing order shows
its reduction and its gated remainder as two orders (the harness's risk gate
admits the opening); a resize whose target is a numpy INTEGER inside the
position sent its trim and then answered UNKNOWN, because the reply echoed
the target and the intent journal could not write a numpy integer as JSON - on
both trees, and not that unit's to change. Fix unit C38 (BUG-186) changed it:
the same trim goes out and the reply is SUBMITTED. The three records of the
table that held that answer (``REPLY_CORRECTED_BY_BUG_186``) keep their
orders, cancels and exit-class stamps as the base tree made them; only what
was SAID is the corrected reply.
"""

import asyncio
import pathlib
import tempfile
from decimal import Decimal

import numpy as np
import pytest
from ib_async import Order, OrderStatus, Position, Trade

from gate_money_fixtures import (
    close_trader, direct_order, money_trader, proposal_path_order, second_stock, stock, submissions,
)
from trader.messaging.trader_service_api import TraderServiceApi

GROW = 'DEFERRED: coordinated resize supports reductions; use a reviewed proposal to grow'


def _stop(trader, action, quantity):
    """Our own protective stop, working at the broker when the exit arrives."""
    order = Order(orderId=900, clientId=7, action=action, totalQuantity=quantity,
                  orderType='STP', auxPrice=8.0, account=trader.ib_account, tif='GTC')
    trader.placed.append(Trade(stock(), order, OrderStatus(
        orderId=900, status='PreSubmitted', filled=Decimal(0), remaining=Decimal(quantity))))


def _resize(target, contract=stock, intent='the-exit'):
    async def run(trader):
        return await TraderServiceApi(trader).resize_position(contract(), target, client_intent_id=intent)
    return run


def _resize_flat(target, contract=stock, intent='the-exit'):
    """A resize of an instrument the pinned account is FLAT in, as IB reports
    one that was closed during the session: its row is still in the answer,
    with a size of zero (ib_async 3 delivers the Decimal)."""
    async def run(trader):
        trader.rows.insert(0, Position(trader.ib_account, contract(), Decimal('0'), Decimal('10')))
        return await TraderServiceApi(trader).resize_position(contract(), target, client_intent_id=intent)
    return run


def _direct(action, quantity):
    async def run(trader):
        return await direct_order(trader, stock(), action, quantity)
    return run


def _strategy(action, quantity):
    async def run(trader):
        return await proposal_path_order(trader, stock(), action, quantity, algo_name='orb_wds')
    return run


# name -> (the pinned account's position, a working stop of ours or None, the exit)
EXITS = {
    'a plain close': (100, None, _direct('SELL', 100)),
    'a partial close': (100, None, _direct('SELL', 40)),
    'a cover of a short': (-100, None, _direct('BUY', 100)),
    'a partial cover of a short': (-100, None, _direct('BUY', 40)),
    'a close beside our working stop': (100, ('SELL', 100), _direct('SELL', 100)),
    'a cover beside our working stop': (-100, ('BUY', 100), _direct('BUY', 100)),
    'the reduction half of a sell through zero': (100, None, _direct('SELL', 150)),
    'the reduction half of a buy through zero': (-100, None, _direct('BUY', 150)),
    "a strategy's close": (100, None, _strategy('SELL', 100)),
    "a strategy's partial close": (100, None, _strategy('SELL', 40)),
    "a strategy's cover": (-100, None, _strategy('BUY', 100)),
    'a close of a quarter share': (0.25, None, _direct('SELL', 0.25)),
    'a partial close of a quarter share': (0.25, None, _direct('SELL', 0.125)),
    'a close of a quarter share beside our working stop': (0.25, ('SELL', 0.25), _direct('SELL', 0.25)),
    'the reduction half of a sell through zero from a quarter share': (0.25, None, _direct('SELL', 1)),
    "a strategy's close of a quarter share": (0.25, None, _strategy('SELL', 0.25)),
    'a cover of a quarter share': (-0.25, None, _direct('BUY', 0.25)),
    'a partial cover of a quarter share': (-0.25, None, _direct('BUY', 0.125)),
    'the reduction half of a buy through zero from a quarter share': (-0.25, None, _direct('BUY', 1)),
    "a strategy's cover of a quarter share": (-0.25, None, _strategy('BUY', 0.25)),
    # --- the resize trims: the exits the changed line itself decides ---------
    'a resize trim': (100, None, _resize(60)),
    'a resize trim by one share': (100, None, _resize(99)),
    'a resize to flat': (100, None, _resize(0)),
    'a resize to minus zero': (100, None, _resize(-0.0)),
    'a resize trim of a short': (-100, None, _resize(-60)),
    'a resize of a short to flat': (-100, None, _resize(0)),
    'a resize of a short to minus zero': (-100, None, _resize(-0.0)),
    'a resize trim to a fraction': (100, None, _resize(2.5)),
    'a resize trim stated as a numpy float64': (100, None, _resize(np.float64(60.0))),
    'a resize trim stated as a numpy int8': (100, None, _resize(np.int8(60))),
    'a resize of a short stated as a numpy int16': (-100, None, _resize(np.int16(-60))),
    'a resize to flat stated as a numpy int64': (100, None, _resize(np.int64(0))),
    'a resize of a quarter share to flat': (0.25, None, _resize(0.0)),
    'a resize of a short quarter share to flat': (-0.25, None, _resize(-0.0)),
    'a resize trim of a quarter share': (0.25, None, _resize(0.125)),
    'a resize trim of a short quarter share': (-0.25, None, _resize(-0.125)),
    'a resize trim beside our working stop': (100, ('SELL', 100), _resize(60)),
    'a resize of a short beside our working stop': (-100, ('BUY', 100), _resize(-60)),
}

# name -> (the positions it applies to, the request the unit newly defers)
PRIORS = {
    'a. the short asked to grow to int16 minimum': ((-100,), _resize(np.int16(-32768), intent='prior')),
    'a. the short asked to grow to int8 minimum': ((-100,), _resize(np.int8(-128), intent='prior')),
    'a. the short asked to grow to int64 minimum': ((-100,), _resize(np.int64(-2 ** 63), intent='prior')),
    'b. another, flat instrument asked for int8 minimum': (
        (100, -100, 0.25, -0.25), _resize_flat(np.int8(-128), second_stock, intent='prior')),
    'b. another, flat instrument asked for int16 minimum': (
        (100, -100, 0.25, -0.25), _resize_flat(np.int16(-32768), second_stock, intent='prior')),
    'c. the quarter share asked through zero by the smallest number': (
        (0.25,), _resize(-5e-324, intent='prior')),
    'c. the short quarter share asked through zero by the smallest number': (
        (-0.25,), _resize(5e-324, intent='prior')),
}


def _said(result):
    if not result.is_success():
        return result.error
    return result.obj.get('status') if isinstance(result.obj, dict) else type(result.obj).__name__


def _orders(trader, since):
    return [(t.order.action, float(t.order.totalQuantity), t.order.orderType,
             t.order.account == trader.ib_account, t.contract.conId) for t in trader.placed[since:]]


def _make(held, stop, exit_, prior=None):
    """One server, one position, the prior request if any, then the exit.
    Returns (the prior's record or None, the exit's record)."""
    async def run(trader):
        if stop is not None:
            _stop(trader, *stop)
        before = None
        if prior is not None:
            placed, cancels = len(trader.placed), trader.client.ib.cancelOrder.call_count
            answer = await prior(trader)
            before = {'ok': answer.is_success(), 'said': _said(answer),
                      'orders': _orders(trader, placed),
                      'cancels': trader.client.ib.cancelOrder.call_count - cancels}
        placed, cancels = len(trader.placed), trader.client.ib.cancelOrder.call_count
        stamped = len(submissions(trader))
        answer = await exit_(trader)
        return before, {
            'ok': answer.is_success(), 'said': _said(answer),
            'orders': _orders(trader, placed),
            'cancels': trader.client.ib.cancelOrder.call_count - cancels,
            'exit_class': [event.metadata.get('exit_class') for event in submissions(trader)[stamped:]],
        }

    with tempfile.TemporaryDirectory(prefix='mmr-resize-exits-') as directory:
        trader = money_trader(pathlib.Path(directory), positions=[(stock(), held)])
        try:
            return asyncio.run(run(trader))
        finally:
            close_trader(trader)


def record_every_exit_alone():
    """The whole control record; printed on the base tree to write the table below."""
    return {name: _make(held, stop, exit_)[1] for name, (held, stop, exit_) in EXITS.items()}


# Recorded on the tree before the unit (191fe1bc): `record_every_exit_alone()`.
# An order is (side, size, type, in the pinned account, conId).
#
# Three records were changed afterwards, in 'ok' and 'said' ONLY, by fix unit
# C38 (BUG-186): on 191fe1bc each of these trims went out and was then
# answered "UNKNOWN: intent the-exit: Object of type int16 / int64 / int8 is
# not JSON serializable". The order, its size, the cancels and the exit-class
# stamp are the base tree's, untouched.
REPLY_CORRECTED_BY_BUG_186 = (
    'a resize of a short stated as a numpy int16',
    'a resize to flat stated as a numpy int64',
    'a resize trim stated as a numpy int8',
)
AS_THE_BASE_TREE_SENT = {
    'a close beside our working stop': {
        'ok': True, 'orders': [('SELL', 100.0, 'MKT', True, 100)],
        'cancels': 1, 'exit_class': [True],
        'said': 'Trade'},
    'a close of a quarter share': {
        'ok': True, 'orders': [('SELL', 0.25, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'Trade'},
    'a close of a quarter share beside our working stop': {
        'ok': True, 'orders': [('SELL', 0.25, 'MKT', True, 100)],
        'cancels': 1, 'exit_class': [True],
        'said': 'Trade'},
    'a cover beside our working stop': {
        'ok': True, 'orders': [('BUY', 100.0, 'MKT', True, 100)],
        'cancels': 1, 'exit_class': [True],
        'said': 'Trade'},
    'a cover of a quarter share': {
        'ok': True, 'orders': [('BUY', 0.25, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'Trade'},
    'a cover of a short': {
        'ok': True, 'orders': [('BUY', 100.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'Trade'},
    'a partial close': {
        'ok': True, 'orders': [('SELL', 40.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'Trade'},
    'a partial close of a quarter share': {
        'ok': True, 'orders': [('SELL', 0.125, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'Trade'},
    'a partial cover of a quarter share': {
        'ok': True, 'orders': [('BUY', 0.125, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'Trade'},
    'a partial cover of a short': {
        'ok': True, 'orders': [('BUY', 40.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'Trade'},
    'a plain close': {
        'ok': True, 'orders': [('SELL', 100.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'Trade'},
    'a resize of a quarter share to flat': {
        'ok': True, 'orders': [('SELL', 0.25, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize of a short beside our working stop': {
        'ok': False, 'orders': [],
        'cancels': 0, 'exit_class': [],
        'said': (
            'DEFERRED: 1 working BUY order(s) protect this position and there is no handoff to a '
            'trim: IB refuses to add a working order to an OCA group (error 10327). No orders '
            'changed. Cancel or replace the protection explicitly (cancel / protect), or use '
            'close')},
    'a resize of a short quarter share to flat': {
        'ok': True, 'orders': [('BUY', 0.25, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize of a short stated as a numpy int16': {
        'ok': True, 'orders': [('BUY', 40.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize of a short to flat': {
        'ok': True, 'orders': [('BUY', 100.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize of a short to minus zero': {
        'ok': True, 'orders': [('BUY', 100.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize to flat': {
        'ok': True, 'orders': [('SELL', 100.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize to flat stated as a numpy int64': {
        'ok': True, 'orders': [('SELL', 100.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize to minus zero': {
        'ok': True, 'orders': [('SELL', 100.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize trim': {
        'ok': True, 'orders': [('SELL', 40.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize trim beside our working stop': {
        'ok': False, 'orders': [],
        'cancels': 0, 'exit_class': [],
        'said': (
            'DEFERRED: 1 working SELL order(s) protect this position and there is no handoff to a '
            'trim: IB refuses to add a working order to an OCA group (error 10327). No orders '
            'changed. Cancel or replace the protection explicitly (cancel / protect), or use '
            'close')},
    'a resize trim by one share': {
        'ok': True, 'orders': [('SELL', 1.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize trim of a quarter share': {
        'ok': True, 'orders': [('SELL', 0.125, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize trim of a short': {
        'ok': True, 'orders': [('BUY', 40.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize trim of a short quarter share': {
        'ok': True, 'orders': [('BUY', 0.125, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize trim stated as a numpy float64': {
        'ok': True, 'orders': [('SELL', 40.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize trim stated as a numpy int8': {
        'ok': True, 'orders': [('SELL', 40.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    'a resize trim to a fraction': {
        'ok': True, 'orders': [('SELL', 97.5, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'SUBMITTED'},
    "a strategy's close": {
        'ok': True, 'orders': [('SELL', 100.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'list'},
    "a strategy's close of a quarter share": {
        'ok': True, 'orders': [('SELL', 0.25, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'list'},
    "a strategy's cover": {
        'ok': True, 'orders': [('BUY', 100.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'list'},
    "a strategy's cover of a quarter share": {
        'ok': True, 'orders': [('BUY', 0.25, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'list'},
    "a strategy's partial close": {
        'ok': True, 'orders': [('SELL', 40.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True],
        'said': 'list'},
    'the reduction half of a buy through zero': {
        'ok': True, 'orders': [('BUY', 100.0, 'MKT', True, 100), ('BUY', 50.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True, None],
        'said': 'Trade'},
    'the reduction half of a buy through zero from a quarter share': {
        'ok': True, 'orders': [('BUY', 0.25, 'MKT', True, 100), ('BUY', 0.75, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True, None],
        'said': 'Trade'},
    'the reduction half of a sell through zero': {
        'ok': True, 'orders': [('SELL', 100.0, 'MKT', True, 100), ('SELL', 50.0, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True, None],
        'said': 'Trade'},
    'the reduction half of a sell through zero from a quarter share': {
        'ok': True, 'orders': [('SELL', 0.25, 'MKT', True, 100), ('SELL', 0.75, 'MKT', True, 100)],
        'cancels': 0, 'exit_class': [True, None],
        'said': 'Trade'},
}


@pytest.mark.filterwarnings('ignore::RuntimeWarning')
@pytest.mark.parametrize('name', sorted(EXITS))
def test_every_exit_reaches_the_broker_as_it_did_on_the_base_tree(name):
    held, stop, exit_ = EXITS[name]
    _, record = _make(held, stop, exit_)
    assert record == AS_THE_BASE_TREE_SENT[name]


def test_the_three_replies_bug_186_corrected_are_trims_that_went_out():
    """The records whose reply fix unit C38 changed: each sent one order,
    exit-class, cancelled nothing - as on the base tree - and is now answered
    SUBMITTED where the base tree said UNKNOWN for an order that was working."""
    for name in REPLY_CORRECTED_BY_BUG_186:
        record = AS_THE_BASE_TREE_SENT[name]
        assert len(record['orders']) == 1 and record['exit_class'] == [True] and record['cancels'] == 0, name
        assert record['ok'] and record['said'] == 'SUBMITTED', name


def test_the_table_of_the_base_tree_is_not_a_table_of_refusals():
    """The comparison above would hold for a harness that refuses everything.
    It does not: every plain exit went out, exit-class, for the size asked."""
    table = AS_THE_BASE_TREE_SENT
    assert set(table) == set(EXITS)
    sent = {name for name, record in table.items() if record['orders']}
    assert len(sent) >= 25
    for name in ('a plain close', 'a partial close', 'a cover of a short', "a strategy's close",
                 'a resize trim', 'a resize to flat', 'a resize to minus zero',
                 'a resize of a short to flat', 'a resize of a quarter share to flat'):
        assert table[name]['ok'] and table[name]['exit_class'] == [True], name
    assert table['a plain close']['orders'] == [('SELL', 100.0, 'MKT', True, 100)]
    assert table['a resize to minus zero']['orders'] == [('SELL', 100.0, 'MKT', True, 100)]
    assert table['the reduction half of a sell through zero']['orders'][0] == ('SELL', 100.0, 'MKT', True, 100)
    # a protected position is deferred, and its stop is left alone
    for name in ('a resize trim beside our working stop', 'a resize of a short beside our working stop'):
        assert not table[name]['ok'] and table[name]['said'].startswith('DEFERRED: 1 working')
        assert table[name]['orders'] == [] and table[name]['cancels'] == 0


_AFTER = [(prior, name) for prior, (positions, _) in sorted(PRIORS.items())
          for name, (held, _, _) in sorted(EXITS.items()) if held in positions]


@pytest.mark.filterwarnings('ignore::RuntimeWarning')
@pytest.mark.parametrize(('prior', 'name'), _AFTER)
def test_an_exit_after_a_newly_deferred_resize_is_the_exit_alone(prior, name):
    """The state the unit creates: a resize answered DEFERRED where an order
    used to go out. Nothing of it is in an exit's way."""
    held, stop, exit_ = EXITS[name]
    before, record = _make(held, stop, exit_, PRIORS[prior][1])
    assert before == {'ok': False, 'said': GROW, 'orders': [], 'cancels': 0}
    assert record == AS_THE_BASE_TREE_SENT[name]


def test_every_state_is_tried_with_exits_that_go_out():
    assert len(_AFTER) >= 60
    for prior in PRIORS:
        after = [name for p, name in _AFTER if p == prior]
        assert sum(bool(AS_THE_BASE_TREE_SENT[name]['orders']) for name in after) >= 5, prior


# The differences, every one: (position, target) -> what the BASE tree put at
# the broker for that resize (recorded there), which this tree defers. All
# accepted by decision 63: "Defer them ... the trim rule stated as comparisons".
WHAT_THE_BASE_TREE_SENT_FOR = [
    (-100, np.int16(-32768), [('BUY', 32668.0, 'MKT', True, 100)]),
    (-100, np.int8(-128), [('BUY', 28.0, 'MKT', True, 100)]),
    (-63, np.int8(-128), [('BUY', 65.0, 'MKT', True, 100)]),
    (-20000, np.int16(-32768), [('BUY', 12768.0, 'MKT', True, 100)]),
    (-100, np.int64(-9223372036854775808), [('BUY', 9.223372036854776e+18, 'MKT', True, 100)]),
    (0, np.int8(-128), [('BUY', 128.0, 'MKT', True, 100)]),
    (0, np.int16(-32768), [('BUY', 32768.0, 'MKT', True, 100)]),
    (0, np.int32(-2147483648), [('BUY', 2147483648.0, 'MKT', True, 100)]),
    (0, np.int64(-9223372036854775808), [('BUY', 9.223372036854776e+18, 'MKT', True, 100)]),
    (1e-170, -1e-170, [('SELL', 2e-170, 'MKT', True, 100)]),
    (0.25, -5e-324, [('SELL', 0.25, 'MKT', True, 100)]),
    (-0.25, 5e-324, [('BUY', 0.25, 'MKT', True, 100)]),
]


@pytest.mark.filterwarnings('ignore::RuntimeWarning')
@pytest.mark.parametrize(('held', 'target', 'base_tree_sent'), WHAT_THE_BASE_TREE_SENT_FOR,
                         ids=[f'{held!r} to {target!r}' for held, target, _ in WHAT_THE_BASE_TREE_SENT_FOR])
def test_the_requests_the_base_tree_answered_with_an_order_are_deferred(held, target, base_tree_sent):
    assert len(base_tree_sent) == 1, 'every row is an order the base tree sent'
    _, record = _make(held, None, _resize(target) if held else _resize_flat(target))
    assert record == {'ok': False, 'said': GROW, 'orders': [], 'cancels': 0, 'exit_class': []}


def record_the_differences():
    """On the base tree: what each newly deferred request put at the broker."""
    requests = [
        (-100, np.int16(-32768)), (-100, np.int8(-128)), (-63, np.int8(-128)), (-20_000, np.int16(-32768)),
        (-100, np.int64(-2 ** 63)),
        (0, np.int8(-128)), (0, np.int16(-32768)), (0, np.int32(-2 ** 31)), (0, np.int64(-2 ** 63)),
        (1e-170, -1e-170), (0.25, -5e-324), (-0.25, 5e-324),
    ]
    return [(held, target,
             _make(held, None, _resize(target) if held else _resize_flat(target))[1]['orders'])
            for held, target in requests]
