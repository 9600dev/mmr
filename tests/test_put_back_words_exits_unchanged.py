"""The differential of exits for unit W2: what reaches the broker is what it was.

The unit (the owner's answer B of 2026-12-16: "Restore it and say so ... Words only") adds
one sentence to the reply of a put-back, and one line to the trader's log, when the exit
that is put back is one whose cancellation had been asked for and not yet confirmed when
the placement displaced it. NOTHING about what is restored may change: the same orders,
the same sizes, the same order of sending, the same cancels.

So every exit an operator or a strategy can send is sent here through the real stack
(tests/staged_broker.py: RPC entry, Trader, chokepoint, reduction coordination, intent
journal), in the states the unit touches:

    the exits      a plain close with nothing working beside it; a plain close, a partial
                   close at a limit, an approved close, the reducing part of an order
                   through zero (both doors) - each beside the operator's own working stop;
                   a strategy's close and the emergency close of its holding beside the
                   strategy's own stop; and a protective stop (`protect`) that replaces the
                   operator's stop
    the stop       working / a cancel asked for it and not confirmed (``PendingCancel``)
    the broker     takes the exit / rejects it / rejects it, 50 of the 100 shares having
                   been sold elsewhere meanwhile / says nothing inside the wait

WHAT IS COMPARED, for every cell: every order that reached the broker after the stop was
placed (type, side, quantity, limit, stop, trail, owner), in order; every cancel request,
in order; the order in which sends and cancels happened and what was at the exchange after
each; what is working when the call returns; and the reply - whether it is a success,
whether it says nothing was sent, its warnings, and its words.

THE RESULT. ``AT_BASE`` is what the unit's base tree (3b1d1b36) does, recorded there by
this file. This tree does the same in EVERY one of the 68 cells, to the frame and to the
word, once the unit's one sentence is taken out of the reply; and that sentence is in the
reply exactly in the twelve cells where a stop whose cancellation had been asked for was
put back (the six exits of the operator's, rejected and rejected-halved).

To repeat the recording: copy this file into a worktree of the base and run it there with
MMR_W2_DIFFERENTIAL=record and MMR_W2_RECORD_TO=<a file>; each cell appends its record to
that file, in the form ``AT_BASE`` holds.
"""
import os
import pprint
import re

import pytest

from staged_broker import audit, other, staged_stack

MARKET = {'order_type': 'MARKET'}
OPERATOR = 'proposal'
STRATEGY = 'orb_audit'


def _direct(quantity, limit=None):
    return lambda stack: stack.api.place_order_simple(
        audit(), 'SELL', equity_amount=None, quantity=quantity, limit_price=limit, market_order=limit is None)


def _approve(quantity, owner=OPERATOR):
    return lambda stack: stack.api.place_expressive_order(
        audit(), 'SELL', quantity, MARKET, algo_name=owner, client_intent_id='the-exit')


# exit -> (the owner of the stop it is sent beside, or None for no stop; the request)
EXITS = {
    'plain-close-nothing-beside-it': (None, _direct(100)),
    'plain-close': (OPERATOR, _direct(100)),
    'partial-close-at-a-limit': (OPERATOR, _direct(40, limit=9.9)),
    'approved-close-beside-the-operators-stop': (OPERATOR, _approve(100)),
    'direct-through-zero': (OPERATOR, _direct(130)),
    'approved-through-zero': (OPERATOR, _approve(130)),
    'strategy-close-beside-its-own-stop': (STRATEGY, _approve(100, STRATEGY)),
    'emergency-close': (STRATEGY, lambda stack: stack.api.emergency_close_position(
        audit().conId, 100.0, STRATEGY, 'the-exit')),
    'protective-stop': (OPERATOR, lambda stack: stack.api.place_standalone_order(
        audit(), 'SELL', 100, 'TRAIL', trailing_percent=4.5, order_ref=OPERATOR)),
}
STOPS = ('working', 'cancel-asked')
OUTCOMES = ('accepted', 'rejected', 'rejected-halved', 'silent')

# The unit's sentence, as the reply carries it.
SAYS = re.compile(r' Order \d+ replaces order \d+, whose cancellation had been asked for and not yet '
                  r'confirmed when this placement displaced it: cancel order \d+ if that exit is still not '
                  r'wanted \(`mmr cancel \d+`\)\.')


def _script(broker, outcome):
    # the exit's own first order; for an order through zero, its reducing part
    is_the_exit = (lambda sent: sent.order_type in ('MKT', 'LMT', 'TRAIL'))
    if outcome == 'accepted':
        return
    if outcome == 'silent':
        broker.on_exchange(is_the_exit, broker.silent)
        return
    held = {'rejected': None, 'rejected-halved': 50}[outcome]

    def verdict(trade):
        if held is not None:
            broker.hold(audit(), held)
        broker.reject()(trade)
    broker.on_exchange(is_the_exit, verdict)


def _words(text):
    """A reply's words with the request's own id (a random number on two doors) taken out."""
    return re.sub(r'\b(simple|protective):[0-9a-f]{32}', r'\1:<id>', str(text))


async def observe(tmp_path, name, stop, outcome):
    owner, request = EXITS[name]
    stack = staged_stack(tmp_path, held=100, other_held=50, gate=True)
    broker = stack.broker
    try:
        first = 0
        if owner is not None:
            placed = await stack.api.place_standalone_order(
                audit(), 'SELL', 100, 'STP', aux_price=7.75, order_ref=owner)
            assert placed.is_success(), placed.error
            stop_id = placed.obj.order.orderId
            first = 1
            if stop == 'cancel-asked':
                # `mmr cancel <id>`, which the broker does not confirm; every later cancel
                # request - coordination's - is confirmed at once
                requests = []
                broker.pending_cancels(lambda trade: bool(requests.append(1) or len(requests) > 1))
                stack.trader.client.ib.cancelOrder(broker.trades[stop_id].order)
                assert broker.status(stop_id) == 'PendingCancel'
        _script(broker, outcome)
        marks = len(broker.timeline)

        result = await request(stack)

        assert broker.working(other()) == []
        return {
            'sent': [(s.order_type, s.action, s.quantity, s.limit_price, s.aux_price, s.trailing_percent, s.owner)
                     for s in broker.sent[first:]],
            'cancels': list(broker.cancels),
            'in-order': [(event, order_id, sorted(working), sorted(staged))
                         for event, order_id, working, staged in broker.timeline[marks:]],
            'working': sorted((s.order_id, s.order_type, s.action, s.quantity) for s in broker.working(audit())),
            'reply': (result.is_success(), bool(getattr(result, 'not_submitted', False)),
                      [_words(line) for line in (getattr(result, 'warnings', None) or [])],
                      _words(result.error) if not result.is_success() else ''),
        }
    finally:
        stack.close()


def _cells():
    return [(name, stop, outcome) for name, (owner, _request) in EXITS.items()
            for stop in (STOPS if owner is not None else STOPS[:1]) for outcome in OUTCOMES]


RECORDING = os.environ.get('MMR_W2_DIFFERENTIAL') == 'record'


@pytest.mark.asyncio
@pytest.mark.parametrize('name, stop, outcome', _cells(), ids=['/'.join(cell) for cell in _cells()])
async def test_an_exit_reaches_the_broker_as_it_did_and_is_answered_as_it_was(tmp_path, name, stop, outcome):
    seen = await observe(tmp_path, name, stop, outcome)
    if RECORDING:
        with open(os.environ['MMR_W2_RECORD_TO'], 'a') as record:
            record.write(f'    {(name, stop, outcome)!r}: {pprint.pformat(seen, width=110, compact=True)},\n')
        return
    succeeded, not_submitted, warnings, words = seen['reply']
    said = SAYS.findall(words)
    # the sentence: exactly where a stop whose cancellation had been asked for is back
    put_back = 're-placed as [' in words
    assert len(said) == (1 if stop == 'cancel-asked' and put_back else 0)
    seen['reply'] = (succeeded, not_submitted, warnings, SAYS.sub('', words))
    assert seen == AT_BASE[(name, stop, outcome)]


def test_the_cells_are_the_states_the_unit_touches():
    """Every exit in every state has its record, and the unit's sentence is in play: at least
    one cell on every door that puts exits back has a stop whose cancel had been asked for
    put back - and no cell of a strategy's close or of the emergency close, which only
    report (owner decision 4), and none the broker took or did not answer."""
    assert set(AT_BASE) == set(_cells()) and len(AT_BASE) == 68
    put_back = {cell for cell, seen in AT_BASE.items() if 're-placed as [' in seen['reply'][3]}
    assert put_back == {(name, stop, outcome) for name, stop, outcome in _cells()
                        if EXITS[name][0] == OPERATOR and outcome in ('rejected', 'rejected-halved')}
    assert len([cell for cell in put_back if cell[1] == 'cancel-asked']) == 12
    for cell, seen in AT_BASE.items():
        # the base says nothing of a cancel that had been asked for, anywhere
        assert 'cancellation had been asked for' not in seen['reply'][3]
        # ... and the stop state changes nothing that reaches the broker but the operator's own
        # cancel request, which is the first of the cancels
        name, stop, outcome = cell
        if stop == 'cancel-asked':
            beside = AT_BASE[(name, 'working', outcome)]
            assert seen['sent'] == beside['sent'] and seen['working'] == beside['working']
            assert seen['cancels'][1:] == beside['cancels'] and seen['cancels'][0] == beside['cancels'][0]
            assert seen['in-order'] == beside['in-order'] and seen['reply'] == beside['reply']


# What the unit's base tree (3b1d1b36) does, recorded there by this file.
AT_BASE = {
    ('plain-close-nothing-beside-it', 'working', 'accepted'): {'cancels': [],
 'in-order': [('sent', 1, [1], [])],
 'reply': (True, False, [], ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global')],
 'working': [(1, 'MKT', 'SELL', 100.0)]},
    ('plain-close-nothing-beside-it', 'working', 'rejected'): {'cancels': [],
 'in-order': [('sent', 1, [], [])],
 'reply': (True, False, [], ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global')],
 'working': []},
    ('plain-close-nothing-beside-it', 'working', 'rejected-halved'): {'cancels': [],
 'in-order': [('sent', 1, [], [])],
 'reply': (True, False, [], ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global')],
 'working': []},
    ('plain-close-nothing-beside-it', 'working', 'silent'): {'cancels': [],
 'in-order': [('sent', 1, [1], [])],
 'reply': (True, False, [], ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global')],
 'working': [(1, 'MKT', 'SELL', 100.0)]},
    ('plain-close', 'working', 'accepted'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('plain-close', 'working', 'rejected'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent simple:<id>: IB REJECTED SELL 100 AUDIT (order 2): Inactive: Order rejected - '
           'reason: test. Previous protective order(s) re-placed as [3].'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global'),
          ('STP', 'SELL', 100.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 100.0)]},
    ('plain-close', 'working', 'rejected-halved'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent simple:<id>: IB REJECTED SELL 100 AUDIT (order 2): Inactive: Order rejected - '
           'reason: test. Previous protective order(s) re-placed as [3].'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global'),
          ('STP', 'SELL', 50.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 50.0)]},
    ('plain-close', 'working', 'silent'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('plain-close', 'cancel-asked', 'accepted'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('plain-close', 'cancel-asked', 'rejected'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent simple:<id>: IB REJECTED SELL 100 AUDIT (order 2): Inactive: Order rejected - '
           'reason: test. Previous protective order(s) re-placed as [3].'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global'),
          ('STP', 'SELL', 100.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 100.0)]},
    ('plain-close', 'cancel-asked', 'rejected-halved'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent simple:<id>: IB REJECTED SELL 100 AUDIT (order 2): Inactive: Order rejected - '
           'reason: test. Previous protective order(s) re-placed as [3].'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global'),
          ('STP', 'SELL', 50.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 50.0)]},
    ('plain-close', 'cancel-asked', 'silent'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('partial-close-at-a-limit', 'working', 'accepted'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('LMT', 'SELL', 40.0, 9.9, None, None, 'global')],
 'working': [(2, 'LMT', 'SELL', 40.0)]},
    ('partial-close-at-a-limit', 'working', 'rejected'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent simple:<id>: IB REJECTED SELL 40 AUDIT (order 2): Inactive: Order rejected - '
           'reason: test. Previous protective order(s) re-placed as [3].'),
 'sent': [('LMT', 'SELL', 40.0, 9.9, None, None, 'global'),
          ('STP', 'SELL', 100.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 100.0)]},
    ('partial-close-at-a-limit', 'working', 'rejected-halved'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent simple:<id>: IB REJECTED SELL 40 AUDIT (order 2): Inactive: Order rejected - '
           'reason: test. Previous protective order(s) re-placed as [3].'),
 'sent': [('LMT', 'SELL', 40.0, 9.9, None, None, 'global'),
          ('STP', 'SELL', 50.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 50.0)]},
    ('partial-close-at-a-limit', 'working', 'silent'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('LMT', 'SELL', 40.0, 9.9, None, None, 'global')],
 'working': [(2, 'LMT', 'SELL', 40.0)]},
    ('partial-close-at-a-limit', 'cancel-asked', 'accepted'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('LMT', 'SELL', 40.0, 9.9, None, None, 'global')],
 'working': [(2, 'LMT', 'SELL', 40.0)]},
    ('partial-close-at-a-limit', 'cancel-asked', 'rejected'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent simple:<id>: IB REJECTED SELL 40 AUDIT (order 2): Inactive: Order rejected - '
           'reason: test. Previous protective order(s) re-placed as [3].'),
 'sent': [('LMT', 'SELL', 40.0, 9.9, None, None, 'global'),
          ('STP', 'SELL', 100.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 100.0)]},
    ('partial-close-at-a-limit', 'cancel-asked', 'rejected-halved'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent simple:<id>: IB REJECTED SELL 40 AUDIT (order 2): Inactive: Order rejected - '
           'reason: test. Previous protective order(s) re-placed as [3].'),
 'sent': [('LMT', 'SELL', 40.0, 9.9, None, None, 'global'),
          ('STP', 'SELL', 50.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 50.0)]},
    ('partial-close-at-a-limit', 'cancel-asked', 'silent'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('LMT', 'SELL', 40.0, 9.9, None, None, 'global')],
 'working': [(2, 'LMT', 'SELL', 40.0)]},
    ('approved-close-beside-the-operators-stop', 'working', 'accepted'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('approved-close-beside-the-operators-stop', 'working', 'rejected'): {'cancels': [1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: Order rejected by IB (entry status=Inactive). Previous protective '
           'order(s) re-placed as [3].'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal'),
          ('STP', 'SELL', 100.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 100.0)]},
    ('approved-close-beside-the-operators-stop', 'working', 'rejected-halved'): {'cancels': [1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: Order rejected by IB (entry status=Inactive). Previous protective '
           'order(s) re-placed as [3].'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal'),
          ('STP', 'SELL', 50.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 50.0)]},
    ('approved-close-beside-the-operators-stop', 'working', 'silent'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('approved-close-beside-the-operators-stop', 'cancel-asked', 'accepted'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('approved-close-beside-the-operators-stop', 'cancel-asked', 'rejected'): {'cancels': [1, 1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: Order rejected by IB (entry status=Inactive). Previous protective '
           'order(s) re-placed as [3].'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal'),
          ('STP', 'SELL', 100.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 100.0)]},
    ('approved-close-beside-the-operators-stop', 'cancel-asked', 'rejected-halved'): {'cancels': [1, 1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: Order rejected by IB (entry status=Inactive). Previous protective '
           'order(s) re-placed as [3].'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal'),
          ('STP', 'SELL', 50.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 50.0)]},
    ('approved-close-beside-the-operators-stop', 'cancel-asked', 'silent'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('direct-through-zero', 'working', 'accepted'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], []), ('sent', 3, [2, 3], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global'),
          ('MKT', 'SELL', 30.0, None, None, None, 'global')],
 'working': [(2, 'MKT', 'SELL', 100.0), (3, 'MKT', 'SELL', 30.0)]},
    ('direct-through-zero', 'working', 'rejected'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent simple:<id>: IB REJECTED SELL 100 AUDIT (order 2), the closing part of an order '
           'through zero: Inactive: Order rejected - reason: test. Previous protective order(s) re-placed as '
           '[3]. Its opening part (30) was not sent.'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global'),
          ('STP', 'SELL', 100.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 100.0)]},
    ('direct-through-zero', 'working', 'rejected-halved'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent simple:<id>: IB REJECTED SELL 100 AUDIT (order 2), the closing part of an order '
           'through zero: Inactive: Order rejected - reason: test. Previous protective order(s) re-placed as '
           '[3]. Its opening part (30) was not sent.'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global'),
          ('STP', 'SELL', 50.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 50.0)]},
    ('direct-through-zero', 'working', 'silent'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], []), ('sent', 3, [2, 3], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global'),
          ('MKT', 'SELL', 30.0, None, None, None, 'global')],
 'working': [(2, 'MKT', 'SELL', 100.0), (3, 'MKT', 'SELL', 30.0)]},
    ('direct-through-zero', 'cancel-asked', 'accepted'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], []), ('sent', 3, [2, 3], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global'),
          ('MKT', 'SELL', 30.0, None, None, None, 'global')],
 'working': [(2, 'MKT', 'SELL', 100.0), (3, 'MKT', 'SELL', 30.0)]},
    ('direct-through-zero', 'cancel-asked', 'rejected'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent simple:<id>: IB REJECTED SELL 100 AUDIT (order 2), the closing part of an order '
           'through zero: Inactive: Order rejected - reason: test. Previous protective order(s) re-placed as '
           '[3]. Its opening part (30) was not sent.'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global'),
          ('STP', 'SELL', 100.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 100.0)]},
    ('direct-through-zero', 'cancel-asked', 'rejected-halved'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent simple:<id>: IB REJECTED SELL 100 AUDIT (order 2), the closing part of an order '
           'through zero: Inactive: Order rejected - reason: test. Previous protective order(s) re-placed as '
           '[3]. Its opening part (30) was not sent.'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global'),
          ('STP', 'SELL', 50.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 50.0)]},
    ('direct-through-zero', 'cancel-asked', 'silent'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], []), ('sent', 3, [2, 3], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'global'),
          ('MKT', 'SELL', 30.0, None, None, None, 'global')],
 'working': [(2, 'MKT', 'SELL', 100.0), (3, 'MKT', 'SELL', 30.0)]},
    ('approved-through-zero', 'working', 'accepted'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], []), ('sent', 3, [2, 3], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal'),
          ('MKT', 'SELL', 30.0, None, None, None, 'proposal')],
 'working': [(2, 'MKT', 'SELL', 100.0), (3, 'MKT', 'SELL', 30.0)]},
    ('approved-through-zero', 'working', 'rejected'): {'cancels': [1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: flip split: the reduction of 100 failed (Order rejected by IB (entry '
           'status=Inactive). Previous protective order(s) re-placed as [3].); the opening remainder of 30 '
           'was NOT attempted'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal'),
          ('STP', 'SELL', 100.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 100.0)]},
    ('approved-through-zero', 'working', 'rejected-halved'): {'cancels': [1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: flip split: the reduction of 100 failed (Order rejected by IB (entry '
           'status=Inactive). Previous protective order(s) re-placed as [3].); the opening remainder of 30 '
           'was NOT attempted'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal'),
          ('STP', 'SELL', 50.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 50.0)]},
    ('approved-through-zero', 'working', 'silent'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], []), ('sent', 3, [2, 3], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal'),
          ('MKT', 'SELL', 30.0, None, None, None, 'proposal')],
 'working': [(2, 'MKT', 'SELL', 100.0), (3, 'MKT', 'SELL', 30.0)]},
    ('approved-through-zero', 'cancel-asked', 'accepted'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], []), ('sent', 3, [2, 3], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal'),
          ('MKT', 'SELL', 30.0, None, None, None, 'proposal')],
 'working': [(2, 'MKT', 'SELL', 100.0), (3, 'MKT', 'SELL', 30.0)]},
    ('approved-through-zero', 'cancel-asked', 'rejected'): {'cancels': [1, 1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: flip split: the reduction of 100 failed (Order rejected by IB (entry '
           'status=Inactive). Previous protective order(s) re-placed as [3].); the opening remainder of 30 '
           'was NOT attempted'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal'),
          ('STP', 'SELL', 100.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 100.0)]},
    ('approved-through-zero', 'cancel-asked', 'rejected-halved'): {'cancels': [1, 1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: flip split: the reduction of 100 failed (Order rejected by IB (entry '
           'status=Inactive). Previous protective order(s) re-placed as [3].); the opening remainder of 30 '
           'was NOT attempted'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal'),
          ('STP', 'SELL', 50.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 50.0)]},
    ('approved-through-zero', 'cancel-asked', 'silent'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], []), ('sent', 3, [2, 3], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'proposal'),
          ('MKT', 'SELL', 30.0, None, None, None, 'proposal')],
 'working': [(2, 'MKT', 'SELL', 100.0), (3, 'MKT', 'SELL', 30.0)]},
    ('strategy-close-beside-its-own-stop', 'working', 'accepted'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('strategy-close-beside-its-own-stop', 'working', 'rejected'): {'cancels': [1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: Order rejected by IB (entry status=Inactive). Working exit order(s) '
           '[1] were CANCELLED to make room for this placement and were NOT re-placed: check `mmr orders` '
           'and re-protect AUDIT if it is still held.'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': []},
    ('strategy-close-beside-its-own-stop', 'working', 'rejected-halved'): {'cancels': [1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: Order rejected by IB (entry status=Inactive). Working exit order(s) '
           '[1] were CANCELLED to make room for this placement and were NOT re-placed: check `mmr orders` '
           'and re-protect AUDIT if it is still held.'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': []},
    ('strategy-close-beside-its-own-stop', 'working', 'silent'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('strategy-close-beside-its-own-stop', 'cancel-asked', 'accepted'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('strategy-close-beside-its-own-stop', 'cancel-asked', 'rejected'): {'cancels': [1, 1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: Order rejected by IB (entry status=Inactive). Working exit order(s) '
           '[1] were CANCELLED to make room for this placement and were NOT re-placed: check `mmr orders` '
           'and re-protect AUDIT if it is still held.'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': []},
    ('strategy-close-beside-its-own-stop', 'cancel-asked', 'rejected-halved'): {'cancels': [1, 1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: Order rejected by IB (entry status=Inactive). Working exit order(s) '
           '[1] were CANCELLED to make room for this placement and were NOT re-placed: check `mmr orders` '
           'and re-protect AUDIT if it is still held.'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': []},
    ('strategy-close-beside-its-own-stop', 'cancel-asked', 'silent'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('emergency-close', 'working', 'accepted'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('emergency-close', 'working', 'rejected'): {'cancels': [1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: Order rejected by IB (entry status=Inactive). Working exit order(s) '
           '[1] were CANCELLED to make room for this placement and were NOT re-placed: check `mmr orders` '
           'and re-protect AUDIT if it is still held.'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': []},
    ('emergency-close', 'working', 'rejected-halved'): {'cancels': [1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: Order rejected by IB (entry status=Inactive). Working exit order(s) '
           '[1] were CANCELLED to make room for this placement and were NOT re-placed: check `mmr orders` '
           'and re-protect AUDIT if it is still held.'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': []},
    ('emergency-close', 'working', 'silent'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('emergency-close', 'cancel-asked', 'accepted'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('emergency-close', 'cancel-asked', 'rejected'): {'cancels': [1, 1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: Order rejected by IB (entry status=Inactive). Working exit order(s) '
           '[1] were CANCELLED to make room for this placement and were NOT re-placed: check `mmr orders` '
           'and re-protect AUDIT if it is still held.'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': []},
    ('emergency-close', 'cancel-asked', 'rejected-halved'): {'cancels': [1, 1, 2],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent the-exit: Order rejected by IB (entry status=Inactive). Working exit order(s) '
           '[1] were CANCELLED to make room for this placement and were NOT re-placed: check `mmr orders` '
           'and re-protect AUDIT if it is still held.'),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': []},
    ('emergency-close', 'cancel-asked', 'silent'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('MKT', 'SELL', 100.0, None, None, None, 'orb_audit')],
 'working': [(2, 'MKT', 'SELL', 100.0)]},
    ('protective-stop', 'working', 'accepted'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('TRAIL', 'SELL', 100.0, None, None, 4.5, 'proposal')],
 'working': [(2, 'TRAIL', 'SELL', 100.0)]},
    ('protective-stop', 'working', 'rejected'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent protective:<id>: IB REJECTED protective TRAIL SELL 100 AUDIT (order 2): '
           'Inactive: Order rejected - reason: test. Previous protective order(s) re-placed as [3].'),
 'sent': [('TRAIL', 'SELL', 100.0, None, None, 4.5, 'proposal'),
          ('STP', 'SELL', 100.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 100.0)]},
    ('protective-stop', 'working', 'rejected-halved'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent protective:<id>: IB REJECTED protective TRAIL SELL 100 AUDIT (order 2): '
           'Inactive: Order rejected - reason: test. Previous protective order(s) re-placed as [3].'),
 'sent': [('TRAIL', 'SELL', 100.0, None, None, 4.5, 'proposal'),
          ('STP', 'SELL', 50.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 50.0)]},
    ('protective-stop', 'working', 'silent'): {'cancels': [1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('TRAIL', 'SELL', 100.0, None, None, 4.5, 'proposal')],
 'working': [(2, 'TRAIL', 'SELL', 100.0)]},
    ('protective-stop', 'cancel-asked', 'accepted'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('TRAIL', 'SELL', 100.0, None, None, 4.5, 'proposal')],
 'working': [(2, 'TRAIL', 'SELL', 100.0)]},
    ('protective-stop', 'cancel-asked', 'rejected'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent protective:<id>: IB REJECTED protective TRAIL SELL 100 AUDIT (order 2): '
           'Inactive: Order rejected - reason: test. Previous protective order(s) re-placed as [3].'),
 'sent': [('TRAIL', 'SELL', 100.0, None, None, 4.5, 'proposal'),
          ('STP', 'SELL', 100.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 100.0)]},
    ('protective-stop', 'cancel-asked', 'rejected-halved'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [], []), ('sent', 3, [3], [])],
 'reply': (False, False, [],
           'UNKNOWN: intent protective:<id>: IB REJECTED protective TRAIL SELL 100 AUDIT (order 2): '
           'Inactive: Order rejected - reason: test. Previous protective order(s) re-placed as [3].'),
 'sent': [('TRAIL', 'SELL', 100.0, None, None, 4.5, 'proposal'),
          ('STP', 'SELL', 50.0, None, 7.75, None, 'proposal')],
 'working': [(3, 'STP', 'SELL', 50.0)]},
    ('protective-stop', 'cancel-asked', 'silent'): {'cancels': [1, 1],
 'in-order': [('cancel', 1, [], []), ('sent', 2, [2], [])],
 'reply': (True, False,
           ['cancelled working STP SELL 100 AUDIT stop 7.75 (order 1) — reducing orders may not exceed the '
            'position'],
           ''),
 'sent': [('TRAIL', 'SELL', 100.0, None, None, 4.5, 'proposal')],
 'working': [(2, 'TRAIL', 'SELL', 100.0)]},
}
