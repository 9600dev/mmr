"""The differential of exits for unit D36: eight exits, in the states the unit changed.

The unit (owner decision 4 of 2026-12-13: "after an IB rejection on an operator command the
cancelled exits are put back no larger than the live position; `protect` restore gets the
same clamp; executor and emergency closes only report") changes what happens AFTER the
broker has rejected an exit that had cancelled the caller's working stop. So every exit an
operator or a strategy can send is sent here beside a working stop of its owner, through
the real stack (tests/staged_broker.py: RPC entry, Trader, chokepoint, reduction
coordination, intent journal), and the broker then

    accepted          takes it
    rejected          rejects it, the position as it was (100)
    rejected-halved   rejects it, 50 of the 100 having been sold elsewhere meanwhile
    rejected-flat     rejects it, all 100 having been sold elsewhere meanwhile
    silent            says nothing inside the wait

The exits: a plain close and a partial close (the direct door), a partial close and a full
close by the operator's `approve`, an operator's order through zero (its reduction half),
the operator's `protect`, a strategy's close (the executor's approve) and the emergency
close of a strategy's holding.

WHAT IS COMPARED, for every cell: every order that reached the broker after the stop was
placed (type, side, quantity, owner), whether the stop was cancelled, what is working when
the call returns, and how the reply reads.

THE RESULT. ``SEEN`` is what this tree does. It was recorded on the unit's base tree as
well (the same file, run in a scratch worktree of the base with MMR_D36_DIFFERENTIAL=base)
and the two agree in every cell but the eleven of ``AT_BASE`` - each of them one of the
three differences the brief states, with the sentence of the owner's answer that accepts it:

    P4  the operator's `approve`, rejected (nine cells): the cancelled stop is put back,
        no larger than the position, where the reply only named it; with nothing held
        nothing is sent on either tree and the reply names the stop with that reason
                                        - "after an IB rejection on an operator command the
                                          cancelled exits are put back no larger than the
                                          live position"
    P2  `protect`, rejected, the position smaller: the old stop goes back smaller
    P3  `protect`, rejected, the position gone: the old stop is not put back
                                        - "`protect` restore gets the same clamp"

In NO cell does the exit itself differ: the order that was asked for reaches the broker in
the same form, at the same size, on both trees, and no exit that is working on the base is
cancelled here. The direct door, the executor's approve and the emergency close are the
same to the letter ("executor and emergency closes only report").

THE DIRECT DOOR SINCE (unit D57: the same sentence of the owner's answer, and the answer of
2026-12-15 about `mmr close` / `mmr sell`: "Wait for IB's verdict ... on a rejection the
stop is back"). Unit D36 left the direct door as it was: it answered at the receipt, so its
six rejected cells read "ok" with the stop gone. A direct order that cancelled one of the
caller's exits now waits for IB's verdict on it, and after a rejection the stop goes back,
no larger than the position. ``SEEN`` states that; ``BEFORE_D57`` is what those six cells
were on unit D36's tree and on its base alike (the differential of unit D57 itself, with
its own exits and states, is tests/test_direct_close_waits_for_the_verdict.py).

To repeat the comparison: copy this file into a worktree of the base and run it there with
MMR_D36_DIFFERENTIAL=base (it then expects ``AT_BASE`` in those eleven cells, and
``BEFORE_D57`` in the six of the direct door).
"""
import os

import pytest

from staged_broker import TERMINAL, audit, other, staged_stack

MARKET = {'order_type': 'MARKET'}
OPERATOR = 'proposal'
STRATEGY = 'orb_audit'


def _direct(quantity):
    return lambda stack: stack.api.place_order_simple(
        audit(), 'SELL', equity_amount=None, quantity=quantity, limit_price=None, market_order=True)


def _approve(quantity, owner=OPERATOR):
    return lambda stack: stack.api.place_expressive_order(
        audit(), 'SELL', quantity, MARKET, algo_name=owner, client_intent_id='the-exit')


# exit -> (the owner of the working stop, the request)
EXITS = {
    'plain-close': (OPERATOR, _direct(100)),
    'partial-close': (OPERATOR, _direct(40)),
    'approve-partial-close': (OPERATOR, _approve(40)),
    'approve-close': (OPERATOR, _approve(100)),
    'approve-through-zero': (OPERATOR, _approve(130)),
    'protect': (OPERATOR, lambda stack: stack.api.place_standalone_order(
        audit(), 'SELL', 100, 'TRAIL', trailing_percent=4.5, order_ref=OPERATOR)),
    'strategy-close': (STRATEGY, _approve(100, STRATEGY)),
    'emergency-close': (STRATEGY, lambda stack: stack.api.emergency_close_position(
        audit().conId, 100.0, STRATEGY, 'the-exit')),
}
OUTCOMES = ('accepted', 'rejected', 'rejected-halved', 'rejected-flat', 'silent')


def _script(broker, outcome):
    # the exit's own first order; for the order through zero, its reduction half
    is_the_exit = (lambda sent: sent.order_type in ('MKT', 'TRAIL'))
    if outcome == 'accepted':
        return
    if outcome == 'silent':
        broker.on_exchange(is_the_exit, broker.silent)
        return
    held = {'rejected': None, 'rejected-halved': 50, 'rejected-flat': 0}[outcome]

    def verdict(trade):
        if held is not None:
            broker.hold(audit(), held)
        broker.reject()(trade)
    broker.on_exchange(is_the_exit, verdict)


def _reads(result):
    """How the reply reads: the words a reader files it by and the sentences about exits."""
    text = ' '.join([str(result.error or '')] + [str(line) for line in (getattr(result, 'warnings', None) or [])])
    return tuple(word for word, phrase in (
        ('ok', None), ('unknown', 'UNKNOWN:'), ('partial', 'PARTIAL:'), ('rejected-by-ib', 'rejected by IB'),
        ('ib-rejected', 'IB REJECTED'), ('named-not-re-placed', 'were NOT re-placed'),
        ('re-placed', 're-placed as ['), ('not-restored', 'COULD NOT BE RESTORED'),
        ('no-longer-held', 'is no longer held'), ('replaced', 'cancelled working'),
    ) if (result.is_success() if phrase is None else phrase in text))


async def observe(tmp_path, name, outcome):
    owner, request = EXITS[name]
    stack = staged_stack(tmp_path, held=100, other_held=50, gate=True)
    broker = stack.broker
    try:
        placed = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=7.75, order_ref=owner)
        assert placed.is_success(), placed.error
        stop_id = placed.obj.order.orderId
        _script(broker, outcome)

        result = await request(stack)

        assert broker.working(other()) == []
        return (
            tuple((s.order_type, s.action, s.quantity, s.owner) for s in broker.sent[1:]),
            'stop-cancelled' if broker.status(stop_id) in TERMINAL else 'stop-working',
            tuple(sorted((s.order_type, s.action, s.quantity) for s in broker.working(audit()))),
            _reads(result),
        )
    finally:
        stack.close()


def _cells():
    return [(name, outcome) for name in EXITS for outcome in OUTCOMES]


# What this tree does: (orders sent after the stop, the stop, what is working, the reply).
SEEN = {
    ('plain-close', 'accepted'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('plain-close', 'rejected'): (
        (('MKT', 'SELL', 100.0, 'global'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('plain-close', 'rejected-halved'): (
        (('MKT', 'SELL', 100.0, 'global'), ('STP', 'SELL', 50.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 50.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('plain-close', 'rejected-flat'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (),
        ('unknown', 'ib-rejected', 'no-longer-held')),
    ('plain-close', 'silent'): (
        (('MKT', 'SELL', 100.0, 'global'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('partial-close', 'accepted'): (
        (('MKT', 'SELL', 40.0, 'global'),),
        'stop-cancelled', (('MKT', 'SELL', 40.0),),
        ('ok', 'replaced')),
    ('partial-close', 'rejected'): (
        (('MKT', 'SELL', 40.0, 'global'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('partial-close', 'rejected-halved'): (
        (('MKT', 'SELL', 40.0, 'global'), ('STP', 'SELL', 50.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 50.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('partial-close', 'rejected-flat'): (
        (('MKT', 'SELL', 40.0, 'global'),),
        'stop-cancelled', (),
        ('unknown', 'ib-rejected', 'no-longer-held')),
    ('partial-close', 'silent'): (
        (('MKT', 'SELL', 40.0, 'global'),),
        'stop-cancelled', (('MKT', 'SELL', 40.0),),
        ('ok', 'replaced')),
    ('approve-partial-close', 'accepted'): (
        (('MKT', 'SELL', 40.0, 'proposal'),),
        'stop-cancelled', (('MKT', 'SELL', 40.0),),
        ('ok', 'replaced')),
    ('approve-partial-close', 'rejected'): (
        (('MKT', 'SELL', 40.0, 'proposal'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'rejected-by-ib', 're-placed')),
    ('approve-partial-close', 'rejected-halved'): (
        (('MKT', 'SELL', 40.0, 'proposal'), ('STP', 'SELL', 50.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 50.0),),
        ('unknown', 'rejected-by-ib', 're-placed')),
    ('approve-partial-close', 'rejected-flat'): (
        (('MKT', 'SELL', 40.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'no-longer-held')),
    ('approve-partial-close', 'silent'): (
        (('MKT', 'SELL', 40.0, 'proposal'),),
        'stop-cancelled', (('MKT', 'SELL', 40.0),),
        ('ok', 'replaced')),
    ('approve-close', 'accepted'): (
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('approve-close', 'rejected'): (
        (('MKT', 'SELL', 100.0, 'proposal'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'rejected-by-ib', 're-placed')),
    ('approve-close', 'rejected-halved'): (
        (('MKT', 'SELL', 100.0, 'proposal'), ('STP', 'SELL', 50.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 50.0),),
        ('unknown', 'rejected-by-ib', 're-placed')),
    ('approve-close', 'rejected-flat'): (
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'no-longer-held')),
    ('approve-close', 'silent'): (
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('approve-through-zero', 'accepted'): (
        (('MKT', 'SELL', 100.0, 'proposal'), ('MKT', 'SELL', 30.0, 'proposal')),
        'stop-cancelled', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok', 'replaced')),
    ('approve-through-zero', 'rejected'): (
        (('MKT', 'SELL', 100.0, 'proposal'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'rejected-by-ib', 're-placed')),
    ('approve-through-zero', 'rejected-halved'): (
        (('MKT', 'SELL', 100.0, 'proposal'), ('STP', 'SELL', 50.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 50.0),),
        ('unknown', 'rejected-by-ib', 're-placed')),
    ('approve-through-zero', 'rejected-flat'): (
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'no-longer-held')),
    ('approve-through-zero', 'silent'): (
        (('MKT', 'SELL', 100.0, 'proposal'), ('MKT', 'SELL', 30.0, 'proposal')),
        'stop-cancelled', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok', 'replaced')),
    ('protect', 'accepted'): (
        (('TRAIL', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (('TRAIL', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('protect', 'rejected'): (
        (('TRAIL', 'SELL', 100.0, 'proposal'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('protect', 'rejected-halved'): (
        (('TRAIL', 'SELL', 100.0, 'proposal'), ('STP', 'SELL', 50.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 50.0),),
        ('unknown', 'ib-rejected', 're-placed')),
    ('protect', 'rejected-flat'): (
        (('TRAIL', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'ib-rejected', 'no-longer-held')),
    ('protect', 'silent'): (
        (('TRAIL', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (('TRAIL', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('strategy-close', 'accepted'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('strategy-close', 'rejected'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('strategy-close', 'rejected-halved'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('strategy-close', 'rejected-flat'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('strategy-close', 'silent'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('emergency-close', 'accepted'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
    ('emergency-close', 'rejected'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('emergency-close', 'rejected-halved'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('emergency-close', 'rejected-flat'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')),
    ('emergency-close', 'silent'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced')),
}

# The cells in which the unit's base tree differs, as recorded there: the base's observation
# and which of the brief's stated differences it is.
AT_BASE = {
    ('approve-partial-close', 'rejected'): ((
        (('MKT', 'SELL', 40.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')), 'P4'),
    ('approve-partial-close', 'rejected-halved'): ((
        (('MKT', 'SELL', 40.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')), 'P4'),
    ('approve-partial-close', 'rejected-flat'): ((
        (('MKT', 'SELL', 40.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')), 'P4'),
    ('approve-close', 'rejected'): ((
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')), 'P4'),
    ('approve-close', 'rejected-halved'): ((
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')), 'P4'),
    ('approve-close', 'rejected-flat'): ((
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')), 'P4'),
    ('approve-through-zero', 'rejected'): ((
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')), 'P4'),
    ('approve-through-zero', 'rejected-halved'): ((
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')), 'P4'),
    ('approve-through-zero', 'rejected-flat'): ((
        (('MKT', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (),
        ('unknown', 'rejected-by-ib', 'named-not-re-placed')), 'P4'),
    ('protect', 'rejected-halved'): ((
        (('TRAIL', 'SELL', 100.0, 'proposal'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'ib-rejected', 're-placed')), 'P2'),
    ('protect', 'rejected-flat'): ((
        (('TRAIL', 'SELL', 100.0, 'proposal'), ('STP', 'SELL', 100.0, 'proposal')),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('unknown', 'ib-rejected', 're-placed')), 'P3'),
}

# The direct door's rejected cells as they were before unit D57 - on unit D36's tree and on its
# base: the reply at the receipt, the stop gone and nothing put back.
BEFORE_D57 = {
    (name, outcome): (
        (('MKT', 'SELL', quantity, 'global'),),
        'stop-cancelled', (),
        ('ok', 'replaced'))
    for name, quantity in (('plain-close', 100.0), ('partial-close', 40.0))
    for outcome in ('rejected', 'rejected-halved', 'rejected-flat')
}


@pytest.mark.asyncio
@pytest.mark.parametrize('name, outcome', _cells(), ids=['-'.join(cell) for cell in _cells()])
async def test_what_reaches_the_broker_for_an_exit_beside_its_owners_stop(tmp_path, name, outcome):
    seen = await observe(tmp_path, name, outcome)
    if os.environ.get('MMR_D36_DIFFERENTIAL') == 'record':
        print(f'\nRECORD ({name!r}, {outcome!r}): {seen!r},')
        return
    cell = (name, outcome)
    on_base = os.environ.get('MMR_D36_DIFFERENTIAL') == 'base'
    expected = (AT_BASE[cell][0] if on_base and cell in AT_BASE
                else BEFORE_D57[cell] if on_base and cell in BEFORE_D57 else SEEN[cell])
    assert seen == expected


def test_the_two_trees_differ_only_where_the_owners_answer_says_so():
    """The differences, stated: eleven cells, all of them after a broker rejection on `protect`
    or the operator's approve. In each the EXIT that was asked for is the same order on both
    trees (the first order sent) and the stop was cancelled for it on both; the base never has
    something working that this tree does not, except the oversized stop `protect` put back.
    What differs is only what is sent AFTER the rejection, and how the reply names it."""
    operators_approve = ('approve-partial-close', 'approve-close', 'approve-through-zero')
    rejections = ('rejected', 'rejected-halved', 'rejected-flat')
    assert set(AT_BASE) == ({(name, outcome) for name in operators_approve for outcome in rejections}
                            | {('protect', 'rejected-halved'), ('protect', 'rejected-flat')})
    for cell, (base, difference) in AT_BASE.items():
        here = SEEN[cell]
        assert here != base
        assert here[0][:1] == base[0][:1] and here[1] == base[1] == 'stop-cancelled'     # the exit itself; the cancel
        put_back_here = here[0][1:]
        if cell[0] == 'protect':
            # `protect` put the stop back whole on the base, over 50 shares and over none: here
            # it goes back for the 50 (P2) or not at all (P3)
            assert difference == {'rejected-halved': 'P2', 'rejected-flat': 'P3'}[cell[1]]
            assert base[0][1:] == (('STP', 'SELL', 100.0, OPERATOR),) and base[2] == (('STP', 'SELL', 100.0),)
            assert put_back_here == ((('STP', 'SELL', 50.0, OPERATOR),) if difference == 'P2' else ())
            assert ('no-longer-held' in here[3]) is (difference == 'P3')
        else:
            # the operator's approve sent nothing after the rejection on the base and named the
            # stop; here the stop goes back, no larger than the position - or, with nothing
            # held, is named with that reason and nothing is sent (the reply alone differs)
            assert difference == 'P4'
            assert base[0][1:] == () and base[2] == () and 'named-not-re-placed' in base[3]
            held = {'rejected': 100.0, 'rejected-halved': 50.0, 'rejected-flat': 0.0}[cell[1]]
            assert put_back_here == ((('STP', 'SELL', held, OPERATOR),) if held else ())
            assert here[2] == ((('STP', 'SELL', held),) if held else ())
            assert ('re-placed' in here[3]) is bool(held) and ('no-longer-held' in here[3]) is (not held)
    # everything else - the direct door, the executor's approve, the emergency close, `protect`
    # on an unchanged position, and every exit the broker accepted or has not answered - is the
    # same on both trees
    assert all(cell not in AT_BASE for cell in _cells()
               if cell[0] in ('plain-close', 'partial-close', 'strategy-close', 'emergency-close')
               or cell[1] in ('accepted', 'silent'))
    # ... and the direct door's six rejected cells, which unit D36 left alone, are the ones unit
    # D57 changed since: the exit itself is the same order, the stop was cancelled for it as
    # before, and what follows the rejection is the stop put back no larger than the position
    # (nothing sent, and the stop named with that reason, when nothing is held)
    assert set(BEFORE_D57) == {(name, outcome) for name in ('plain-close', 'partial-close')
                               for outcome in rejections} and not set(BEFORE_D57) & set(AT_BASE)
    for cell, before in BEFORE_D57.items():
        here = SEEN[cell]
        assert here != before and here[0][:1] == before[0][:1] and here[1] == before[1] == 'stop-cancelled'
        held = {'rejected': 100.0, 'rejected-halved': 50.0, 'rejected-flat': 0.0}[cell[1]]
        assert here[0][1:] == ((('STP', 'SELL', held, OPERATOR),) if held else ())
        assert here[2] == ((('STP', 'SELL', held),) if held else ())
        assert ('re-placed' in here[3]) is bool(held) and ('no-longer-held' in here[3]) is (not held)
