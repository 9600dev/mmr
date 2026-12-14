"""What reaches the broker for an EXIT while the gate's record holds a text no check writes.

Fix unit C23 (BUG-407) gives "this recorded check refuses" one reading: the
risk gate's own (``gate_decision.check_refuses``) is now the reading of the
last check before the send (``gate_evidence.disqualifies``). The two differed
on ``fail:<detail>`` and on a bare ``unevaluable``, which no check writes
today. The rule is about OPENING orders: an exit is not put to the gate, it
carries an empty record, and the last check does not read it.

This file is that sentence, measured. Seven exits - a plain close, a partial
close, the cover of a short, the reduction half of an order through zero, a
strategy's close, a close beside the caller's own working stop, a protective
stop - are sent on both order paths in four states:

``today``             the control: every check writes what it writes today;
``fail with detail``  the open-order check writes ``fail:cap exceeded`` (with
                      its reason) for every order it is asked about;
``bare unevaluable``  the daily-loss check writes ``unevaluable`` (with its
                      reason) for every order it is asked about;
``cannot be asked``   the rule itself raises whenever it is asked, in the gate
                      and at the last check.

Each exit is sent AFTER an opening order was asked for in that state, so the
state is shown to be in force (the rule was asked about the opening), and for
every exit the number of times the rule was asked is counted: none.

Every expectation about an exit is written out, and the file passes unchanged
on the tree before the unit and on the tree with it; with
``MMR_C23_EXITS_OUT=<file>`` every test appends what reached the broker, and
the two files were compared (identical). What the two trees do NOT share is
the ANSWER to the opening order in the two middle states - before the unit the
gate's own contract raised (``a verdict and its record must agree``), with it
the gate refuses with the check's reason - and this file does not look at that
answer. On both trees nothing of that opening reaches the broker.
"""

from __future__ import annotations

import asyncio
import json
import os

import pytest

from gate_harness import PATHS, audit, gate_trader, kite, place, placed, shut_down
from trader.trading import gate_decision as gate_decision_module
from trader.trading import gate_evidence as gate_evidence_module

STATES = ('today', 'fail with detail', 'bare unevaluable', 'cannot be asked')

_every_state = pytest.mark.parametrize('state', STATES)
_both_paths = pytest.mark.parametrize('path', PATHS)

AUDIT = 100          # conId of the instrument that is held
OPENED = 101         # conId of the instrument nobody holds: any order in it opens exposure


class _Rule:
    """Counts how often "does this recorded check refuse?" is asked, at both
    places it can be asked, and puts the stack into ``state``."""

    def __init__(self, monkeypatch, state):
        self.asked = 0
        module = gate_decision_module
        for owner, name in ((gate_decision_module, 'check_refuses'), (gate_evidence_module, 'disqualifies')):
            monkeypatch.setattr(owner, name, self._counting(getattr(owner, name), state))
        if state == 'fail with detail':
            monkeypatch.setattr(module, '_CHECKS', (
                ('max_open_orders', lambda limits, inputs: (
                    'fail:cap exceeded', 'max open orders exceeded: 99 >= 15')),) + module._CHECKS[1:])
        elif state == 'bare unevaluable':
            monkeypatch.setattr(module, '_CHECKS', module._CHECKS[:1] + (
                ('daily_loss', lambda limits, inputs: (
                    'unevaluable', 'daily PnL could not be read')),) + module._CHECKS[2:])

    def _counting(self, rule, state):
        def asked(record):
            self.asked += 1
            if state == 'cannot be asked':
                raise RuntimeError('the rule for a recorded check was asked')
            return rule(record)
        return asked


async def _answer(placement):
    """The reply to an order - or the exception it ended in. The opening's
    answer is the opening's business; an exit has to be answered with a reply
    that says placed."""
    try:
        return await placement
    except Exception as ex:      # noqa: BLE001 - the exception IS the answer
        return ex


def _placed_whole(reply):
    assert not isinstance(reply, Exception), f'the exit ended in {reply!r}'
    assert reply.is_success(), reply.error


def _record(request, trader):
    """With MMR_C23_EXITS_OUT set: what reached the broker, one line per test."""
    out = os.environ.get('MMR_C23_EXITS_OUT')
    if out:
        rows = [list(row) + [str(trade.order.orderRef or '').split('|mmr:', 1)[0], trade.orderStatus.status]
                for row, trade in zip(placed(trader), trader.placed)]
        with open(out, 'a') as handle:
            handle.write(json.dumps({'test': request.node.name, 'placed': rows}) + '\n')


def _exits(request, monkeypatch, path, state, held, orders, *, owner=None, durable=None, before=None):
    """Hold ``held`` AUDIT; ask for an opening order in ``state``; then send
    ``orders`` - (action, quantity, limit) - one after the other. Returns the
    trader, the answers to ``orders`` and how often the rule was asked for
    them."""
    rule = _Rule(monkeypatch, state)

    async def main():
        trader, books = gate_trader(durable_dir=durable)
        books.hold(audit(), held)
        try:
            if before is not None:
                await before(trader)
            unasked = rule.asked
            # A limit order to buy what nobody holds: an opening, valued at its limit.
            await _answer(place(trader, path, kite(), 'BUY', 5, limit=300.0))
            asked = rule.asked
            replies = [await _answer(place(trader, path, audit(), action, quantity, limit=limit, algo_name=owner))
                       for action, quantity, limit in orders]
            return trader, replies, unasked, asked, rule.asked
        finally:
            shut_down(trader)

    trader, replies, unasked, asked, after = asyncio.run(main())
    # The state was in force: the opening order was put to the rule ...
    assert asked > unasked, 'the opening order was never put to the rule: nothing is shown'
    _record(request, trader)
    return trader, replies, after - asked


def _of_audit(trader):
    return [row for row in placed(trader) if row[0] == AUDIT]


def _the_opening_alone(trader, state):
    """What reached the broker in the instrument nobody holds: the opening
    order as it was asked for where every check writes what it writes today,
    and nothing in the three states in which the gate cannot approve."""
    opened = [row for row in placed(trader) if row[0] == OPENED]
    assert opened == ([(OPENED, 'BUY', 5.0, 'LMT', 300.0)] if state == 'today' else []), opened


@_both_paths
@_every_state
def test_a_plain_close_is_placed_whole(request, monkeypatch, path, state):
    trader, (reply,), asked_for_the_exit = _exits(request, monkeypatch, path, state, 100, [('SELL', 100, None)])
    _placed_whole(reply)
    assert _of_audit(trader) == [(AUDIT, 'SELL', 100.0, 'MKT', None)]
    assert asked_for_the_exit == 0, 'an exit was put to the rule for a recorded check'
    _the_opening_alone(trader, state)


@_both_paths
@_every_state
def test_a_partial_close_is_placed_as_asked(request, monkeypatch, path, state):
    trader, (reply,), asked_for_the_exit = _exits(request, monkeypatch, path, state, 100, [('SELL', 40, 10.02)])
    _placed_whole(reply)
    assert _of_audit(trader) == [(AUDIT, 'SELL', 40.0, 'LMT', 10.02)]
    assert asked_for_the_exit == 0, 'an exit was put to the rule for a recorded check'
    _the_opening_alone(trader, state)


@_both_paths
@_every_state
def test_the_cover_of_a_short_is_placed_whole(request, monkeypatch, path, state):
    trader, (reply,), asked_for_the_exit = _exits(request, monkeypatch, path, state, -25, [('BUY', 25, 9.98)])
    _placed_whole(reply)
    assert _of_audit(trader) == [(AUDIT, 'BUY', 25.0, 'LMT', 9.98)]
    assert asked_for_the_exit == 0, 'an exit was put to the rule for a recorded check'
    _the_opening_alone(trader, state)


@_both_paths
@_every_state
def test_the_reduction_half_of_an_order_through_zero_is_placed(request, monkeypatch, path, state):
    """Held 10, SELL 15: a close of 10 and a new short of 5. The close is the
    first order out and is the whole holding in every state. The 5 are an
    OPENING: placed where every check writes what it writes today, and not
    where the gate cannot approve - on the tree before the unit as on this
    one."""
    trader, _answers, _asked = _exits(request, monkeypatch, path, state, 10, [('SELL', 15, 10.02)])
    orders = _of_audit(trader)
    assert orders[:1] == [(AUDIT, 'SELL', 10.0, 'LMT', 10.02)]
    assert orders[1:] == ([(AUDIT, 'SELL', 5.0, 'LMT', 10.02)] if state == 'today' else [])
    _the_opening_alone(trader, state)


@_both_paths
@_every_state
def test_a_strategys_close_is_placed_whole_under_its_name(request, monkeypatch, path, state):
    trader, (reply,), asked_for_the_exit = _exits(
        request, monkeypatch, path, state, 100, [('SELL', 100, None)], owner='orb_audit')
    _placed_whole(reply)
    assert _of_audit(trader) == [(AUDIT, 'SELL', 100.0, 'MKT', None)]
    close, = [trade for trade in trader.placed if trade.contract.conId == AUDIT]
    assert str(close.order.orderRef).split('|mmr:', 1)[0] == 'orb_audit'
    assert asked_for_the_exit == 0, 'an exit was put to the rule for a recorded check'
    _the_opening_alone(trader, state)


@_both_paths
@_every_state
def test_a_close_beside_the_callers_own_stop_replaces_the_stop_and_is_placed_whole(
        request, monkeypatch, tmp_path, path, state):
    """Under a durable intent (the branch production takes): a protective
    stop for the whole holding is working, an opening order is asked for in
    the state, then the close. The stop is cancelled to make room and the
    close goes out for all 100 - and the stop was not touched before the
    close asked for it."""
    seen = {}

    async def a_working_stop(trader):
        stop = await trader.place_standalone_order(
            audit(), 'SELL', 100, 'STP', aux_price=9.0, client_intent_id='the-stop')
        assert stop.is_success(), stop.error
        seen['stop'] = trader.placed[-1]

    trader, (reply,), asked_for_the_exit = _exits(
        request, monkeypatch, path, state, 100, [('SELL', 100, None)], durable=tmp_path, before=a_working_stop)
    _placed_whole(reply)
    assert [(row[1], row[2], row[3]) for row in _of_audit(trader)] == [
        ('SELL', 100.0, 'STP'), ('SELL', 100.0, 'MKT')]
    stop, close = [trade for trade in trader.placed if trade.contract.conId == AUDIT]
    assert stop is seen['stop']
    assert stop.orderStatus.status in ('Cancelled', 'ApiCancelled', 'PendingCancel'), stop.orderStatus.status
    assert close.orderStatus.status not in ('Cancelled', 'ApiCancelled', 'Inactive')
    assert asked_for_the_exit == 0, 'an exit was put to the rule for a recorded check'
    _the_opening_alone(trader, state)


@_every_state
def test_a_protective_stop_is_placed_and_stays_working(request, monkeypatch, tmp_path, state):
    """A standalone stop for the whole holding, placed after the opening order
    was asked for: it is at the broker, working, in every state, and the rule
    was not asked about it."""
    rule = _Rule(monkeypatch, state)

    async def main():
        trader, books = gate_trader(durable_dir=tmp_path)
        books.hold(audit(), 100)
        try:
            await _answer(place(trader, 'expressive', kite(), 'BUY', 5, limit=300.0))
            asked = rule.asked
            stop = await trader.place_standalone_order(
                audit(), 'SELL', 100, 'STP', aux_price=9.0, client_intent_id='the-stop')
            return trader, stop, asked, rule.asked
        finally:
            shut_down(trader)

    trader, stop, asked, after = asyncio.run(main())
    assert asked >= 1, 'the opening order was never put to the rule: nothing is shown'
    _record(request, trader)
    assert stop.is_success(), stop.error
    assert [(row[1], row[2], row[3]) for row in _of_audit(trader)] == [('SELL', 100.0, 'STP')]
    working, = [trade for trade in trader.placed if trade.contract.conId == AUDIT]
    assert working.orderStatus.status not in ('Cancelled', 'ApiCancelled', 'Inactive')
    assert after == asked, 'a protective stop was put to the rule for a recorded check'
    _the_opening_alone(trader, state)
