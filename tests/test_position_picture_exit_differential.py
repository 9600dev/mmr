"""The exit differential of the position-picture wait: what reaches the broker, base against tip.

The unit (the owner's answer A of 2026-12-16, ``tests/test_order_waits_for_the_position_picture.py``)
makes an order wait - before the account order lock, at most 2 s - where the trader knows the
position picture is incomplete or behind. The first rule of this system is that an exit is
never refused, delayed, shrunk or resized unless the owner said so; this file is the evidence
for what the unit does to exits, cell by cell.

THE EXITS (eight): a plain close; the reduce-only `close`; a partial close at a limit; a close
beside the operator's own working stop; the order through zero (its reducing part); a
strategy's close beside its own stop; a protective stop; the emergency close.

THE PICTURES (ten), the state in which each exit is asked:

    current           nothing has filled: the trader's picture is the broker's
    bought-reported   a BUY 100 of this service has filled and its position report has arrived
    bought-behind     ... and its report is 0.4 s behind (100 told, 200 held)
    bought-never      ... and its report never comes
    sold-behind       the position was sold (a close filled, or the stop itself) and the report
                      is 0.4 s behind (100 told, nothing held)
    sold-never        ... and the report never comes
    no-size-behind    the row of the instrument states no size, and states it 0.4 s later
    no-size-never     ... and never states it
    unread-behind     a set-up is owed on the connection and its positions have not been read
                      (the account looks flat); they are read 0.4 s later, the set-up still owed
    unread-never      ... and are never read

WHAT IS COMPARED, for every cell: every order that reached the broker for the exit (type, side,
quantity, owner), the stop (cancelled / working / filled / none), what is working when the call
returns, how the reply reads, the seconds of the loop's clock the call took, and the position
reads and quote reads the Trader made for it.

THE RESULT. ``SEEN`` is what this tree does. The same cells were recorded on the unit's base
(3b1d1b36: this file and ``tests/position_picture_support.py`` in a scratch worktree of the
base, ``MMR_W1_DIFFERENTIAL=record``); ``AT_BASE`` holds every cell in which the base differs,
with the class of the difference, and the last test states the classes:

    SAME    (not in AT_BASE) the two trees agree in everything, the reads and the clock
            included: every ``current`` and ``bought-reported`` cell - an order in none of the
            states awaits nothing and reads nothing it did not read before.
    WAIT    the same orders reach the broker, the same exits stay working and the reply reads
            the same; the call took longer by the wait (0.4 s, or the whole 2.0 s where the
            picture never comes) and made the reads of the second look. The owner's accepted
            cost: "an order on an instrument that just filled can be delayed by up to 2 s".
    TRUE    the wait was 0.4 s and the order was judged on the true picture, where the base
            judged it on the old one: an exit goes out WHOLE instead of cut down or split
            into an exit and an opening; a stop that fits beside the exit is not cancelled;
            an exit the base refused (the row stated no size; the positions were unread) is
            sent; and an "exit" of a position that is gone is not sent (the base sent it,
            ungated, and it opened a short).

In NO cell is an order that reduces the position the broker really holds refused, shrunk or
resized where the base sent it. A working stop that the base kept is cancelled in one kind of
cell only: where the base REFUSED the close beside it and this tree sends that close. The
close then displaces the caller's own stop to make room for itself and names it in its reply,
exactly as the same close does in the ``current`` picture.
"""
from __future__ import annotations

import os

import pytest

from order_lock_harness import run_on_virtual_clock
from position_picture_support import Picture
from staged_broker import TERMINAL, audit, other, staged_stack

MARKET = {'order_type': 'MARKET'}
OPERATOR = 'proposal'
STRATEGY = 'orb_audit'
LAG = 0.4


def _direct(stack, quantity, limit=None, **more):
    return stack.api.place_order_simple(
        audit(), 'SELL', None, quantity, limit, market_order=limit is None, algo_name='manual', **more)


def _approve(stack, action, quantity, owner=OPERATOR, **more):
    return stack.api.place_expressive_order(audit(), action, quantity, dict(MARKET), algo_name=owner, **more)


# exit -> (the owner of the working stop - None: no stop is working -, the request)
EXITS = {
    'plain-close': (None, lambda stack: _direct(stack, 100)),
    'reduce-only-close': (None, lambda stack: _direct(stack, 100, reduce_only=True)),
    'partial-close-at-a-limit': (None, lambda stack: _direct(stack, 40, limit=9.5)),
    'close-beside-own-stop': (OPERATOR, lambda stack: _direct(stack, 100)),
    'through-zero': (None, lambda stack: _direct(stack, 130)),
    'strategy-close-beside-its-stop': (STRATEGY, lambda stack: _approve(
        stack, 'SELL', 100, STRATEGY, client_intent_id='the-exit')),
    'protective-stop': (None, lambda stack: stack.api.place_standalone_order(
        audit(), 'SELL', 100, 'STP', aux_price=7.25, order_ref=OPERATOR)),
    'emergency-close': (None, lambda stack: stack.api.emergency_close_position(
        audit().conId, 100.0, STRATEGY, 'the-exit')),
}
# picture -> (what filled before the exit was asked, the lag of its report; None: never)
PICTURES = {
    'current': (None, 0),
    'bought-reported': ('BUY', 0),
    'bought-behind': ('BUY', LAG),
    'bought-never': ('BUY', None),
    'sold-behind': ('SELL', LAG),
    'sold-never': ('SELL', None),
    'no-size-behind': ('no size', LAG),
    'no-size-never': ('no size', None),
    'unread-behind': ('unread', LAG),
    'unread-never': ('unread', None),
}


def _reads(result):
    """How the reply reads: the words a reader files it by and the sentences about exits."""
    text = ' '.join([str(result.error or '')] + [str(line) for line in (getattr(result, 'warnings', None) or [])])
    return tuple(word for word, phrase in (
        ('ok', None), ('never-sent', '\x00'), ('unknown', 'UNKNOWN:'), ('deferred', 'DEFERRED:'),
        ('partial', 'PARTIAL:'), ('approval-required', 'require_proposal_approval'),
        ('does-not-reduce', 'does not reduce'), ('no-inventory', 'no confirmed broker inventory'),
        ('setup-owed', 'subscriptions are not set up'),
        ('opening-not-sent', 'Its opening part'), ('replaced', 'cancelled working'),
    ) if (result.is_success() if phrase is None
          else getattr(result, 'not_submitted', False) is True if phrase == '\x00' else phrase in text))


def observe(tmp_path, name, picture_name):
    owner, request = EXITS[name]
    filled, lag = PICTURES[picture_name]

    async def main(loop):
        stack = staged_stack(tmp_path, held=100, other_held=50, gate=True)
        broker = stack.broker
        picture = Picture(stack, lag=lag)
        try:
            stop_id = None
            if owner is not None:
                placed = await stack.api.place_standalone_order(
                    audit(), 'SELL', 100, 'STP', aux_price=7.25, order_ref=owner)
                assert placed.is_success(), placed.error
                stop_id = placed.obj.order.orderId
            if filled == 'BUY':
                broker.on_exchange(lambda sent: sent.action == 'BUY', broker.filled)
                bought = await _approve(stack, 'BUY', 100)
                assert bought.is_success(), bought.error
            elif filled == 'SELL' and stop_id is not None:
                broker.fill(stop_id)                       # the stop itself fills
            elif filled == 'SELL':
                broker.on_exchange(lambda sent: sent.order_type == 'MKT', broker.filled)
                sold = await _direct(stack, 100)
                assert sold.is_success(), sold.error
            elif filled == 'no size':
                picture.no_size(audit().conId)
                if lag is not None:
                    picture.sizes_after(lag, audit().conId)
            elif filled == 'unread':
                picture.unread()
                if lag is not None:
                    picture.read_after(lag)
            first, asked = len(broker.sent), loop.time()
            picture.reads = picture.quote_reads = 0

            result = await request(stack)

            assert broker.working(other()) == []
            return (
                tuple((s.order_type, s.action, s.quantity, s.owner) for s in broker.sent[first:]),
                'no-stop' if stop_id is None else
                'stop-filled' if broker.status(stop_id) == 'Filled' else
                'stop-cancelled' if broker.status(stop_id) in TERMINAL else 'stop-working',
                tuple(sorted((s.order_type, s.action, s.quantity) for s in broker.working(audit()))),
                _reads(result),
                round(loop.time() - asked, 6), picture.reads, picture.quote_reads,
            )
        finally:
            stack.close()

    return run_on_virtual_clock(main)


def _cells():
    return [(name, picture) for name in EXITS for picture in PICTURES]


SEEN = {
    ('plain-close', 'current'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('plain-close', 'bought-reported'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('plain-close', 'bought-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 5, 0),
    ('plain-close', 'bought-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 2.0, 5, 0),
    ('plain-close', 'sold-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 5, 1),
    ('plain-close', 'sold-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 2.0, 5, 0),
    ('plain-close', 'no-size-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 10, 0),
    ('plain-close', 'no-size-never'): (
        (),
        'no-stop', (),
        ('never-sent',), 2.0, 27, 1),
    ('plain-close', 'unread-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 6, 0),
    ('plain-close', 'unread-never'): (
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 2.0, 4, 1),
    ('reduce-only-close', 'current'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0),
    ('reduce-only-close', 'bought-reported'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0),
    ('reduce-only-close', 'bought-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 3, 0),
    ('reduce-only-close', 'bought-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 2.0, 3, 0),
    ('reduce-only-close', 'sold-behind'): (
        (),
        'no-stop', (),
        ('never-sent',), 0.4, 2, 0),
    ('reduce-only-close', 'sold-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 2.0, 3, 0),
    ('reduce-only-close', 'no-size-behind'): (
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 2, 0),
    ('reduce-only-close', 'no-size-never'): (
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 2, 0),
    ('reduce-only-close', 'unread-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 4, 0),
    ('reduce-only-close', 'unread-never'): (
        (),
        'no-stop', (),
        ('never-sent',), 2.0, 2, 0),
    ('partial-close-at-a-limit', 'current'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0),
    ('partial-close-at-a-limit', 'bought-reported'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0),
    ('partial-close-at-a-limit', 'bought-behind'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.4, 5, 0),
    ('partial-close-at-a-limit', 'bought-never'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 2.0, 5, 0),
    ('partial-close-at-a-limit', 'sold-behind'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.4, 5, 1),
    ('partial-close-at-a-limit', 'sold-never'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 2.0, 5, 0),
    ('partial-close-at-a-limit', 'no-size-behind'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.4, 10, 0),
    ('partial-close-at-a-limit', 'no-size-never'): (
        (),
        'no-stop', (),
        ('never-sent',), 2.0, 27, 1),
    ('partial-close-at-a-limit', 'unread-behind'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.4, 6, 0),
    ('partial-close-at-a-limit', 'unread-never'): (
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 2.0, 4, 1),
    ('close-beside-own-stop', 'current'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0),
    ('close-beside-own-stop', 'bought-reported'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 0),
    ('close-beside-own-stop', 'bought-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.4, 6, 0),
    ('close-beside-own-stop', 'bought-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 2.0, 8, 0),
    ('close-beside-own-stop', 'sold-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 5, 1),
    ('close-beside-own-stop', 'sold-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 2.0, 5, 0),
    ('close-beside-own-stop', 'no-size-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.4, 13, 0),
    ('close-beside-own-stop', 'no-size-never'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent',), 2.0, 27, 1),
    ('close-beside-own-stop', 'unread-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.4, 9, 0),
    ('close-beside-own-stop', 'unread-never'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'setup-owed'), 2.0, 4, 1),
    ('through-zero', 'current'): (
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 1),
    ('through-zero', 'bought-reported'): (
        (('MKT', 'SELL', 130.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 130.0),),
        ('ok',), 0.0, 4, 0),
    ('through-zero', 'bought-behind'): (
        (('MKT', 'SELL', 130.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 130.0),),
        ('ok',), 0.4, 5, 0),
    ('through-zero', 'bought-never'): (
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 2.0, 6, 1),
    ('through-zero', 'sold-behind'): (
        (('MKT', 'SELL', 130.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 130.0),),
        ('ok',), 0.4, 5, 1),
    ('through-zero', 'sold-never'): (
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 2.0, 6, 1),
    ('through-zero', 'no-size-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.4, 11, 1),
    ('through-zero', 'no-size-never'): (
        (),
        'no-stop', (),
        ('never-sent',), 2.0, 27, 1),
    ('through-zero', 'unread-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok', 'partial', 'setup-owed'), 0.4, 6, 1),
    ('through-zero', 'unread-never'): (
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 2.0, 4, 1),
    ('strategy-close-beside-its-stop', 'current'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0),
    ('strategy-close-beside-its-stop', 'bought-reported'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 0),
    ('strategy-close-beside-its-stop', 'bought-behind'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.4, 6, 0),
    ('strategy-close-beside-its-stop', 'bought-never'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 2.0, 8, 0),
    ('strategy-close-beside-its-stop', 'sold-behind'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 5, 1),
    ('strategy-close-beside-its-stop', 'sold-never'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 2.0, 5, 0),
    ('strategy-close-beside-its-stop', 'no-size-behind'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.4, 13, 0),
    ('strategy-close-beside-its-stop', 'no-size-never'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent',), 2.0, 27, 1),
    ('strategy-close-beside-its-stop', 'unread-behind'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.4, 9, 0),
    ('strategy-close-beside-its-stop', 'unread-never'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'setup-owed'), 2.0, 4, 1),
    ('protective-stop', 'current'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0),
    ('protective-stop', 'bought-reported'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0),
    ('protective-stop', 'bought-behind'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.4, 2, 0),
    ('protective-stop', 'bought-never'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 2.0, 2, 0),
    ('protective-stop', 'sold-behind'): (
        (),
        'no-stop', (),
        ('never-sent', 'does-not-reduce'), 0.4, 2, 0),
    ('protective-stop', 'sold-never'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 2.0, 2, 0),
    ('protective-stop', 'no-size-behind'): (
        (),
        'no-stop', (),
        ('never-sent', 'does-not-reduce'), 0.0, 2, 0),
    ('protective-stop', 'no-size-never'): (
        (),
        'no-stop', (),
        ('never-sent', 'does-not-reduce'), 0.0, 2, 0),
    ('protective-stop', 'unread-behind'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.4, 3, 0),
    ('protective-stop', 'unread-never'): (
        (),
        'no-stop', (),
        ('never-sent', 'does-not-reduce'), 2.0, 2, 0),
    ('emergency-close', 'current'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('emergency-close', 'bought-reported'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('emergency-close', 'bought-behind'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 4, 0),
    ('emergency-close', 'bought-never'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 2.0, 4, 0),
    ('emergency-close', 'sold-behind'): (
        (),
        'no-stop', (),
        ('never-sent', 'no-inventory'), 0.4, 1, 0),
    ('emergency-close', 'sold-never'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 2.0, 4, 0),
    ('emergency-close', 'no-size-behind'): (
        (),
        'no-stop', (),
        ('never-sent', 'no-inventory'), 0.0, 1, 0),
    ('emergency-close', 'no-size-never'): (
        (),
        'no-stop', (),
        ('never-sent', 'no-inventory'), 0.0, 1, 0),
    ('emergency-close', 'unread-behind'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 5, 0),
    ('emergency-close', 'unread-never'): (
        (),
        'no-stop', (),
        ('never-sent', 'no-inventory'), 2.0, 1, 0),
}

# The cells in which the base differs: (what the base does, the class of the difference).
AT_BASE = {
    ('plain-close', 'bought-behind'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('plain-close', 'bought-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('plain-close', 'sold-behind'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('plain-close', 'sold-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('plain-close', 'no-size-behind'): ((
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 5, 1), 'TRUE'),
    ('plain-close', 'no-size-never'): ((
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 5, 1), 'WAIT'),
    ('plain-close', 'unread-behind'): ((
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 0.0, 3, 1), 'TRUE'),
    ('plain-close', 'unread-never'): ((
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 0.0, 3, 1), 'WAIT'),
    ('reduce-only-close', 'bought-behind'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0), 'WAIT'),
    ('reduce-only-close', 'bought-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0), 'WAIT'),
    ('reduce-only-close', 'sold-behind'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0), 'TRUE'),
    ('reduce-only-close', 'sold-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0), 'WAIT'),
    ('reduce-only-close', 'unread-behind'): ((
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 2, 0), 'TRUE'),
    ('reduce-only-close', 'unread-never'): ((
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 2, 0), 'WAIT'),
    ('partial-close-at-a-limit', 'bought-behind'): ((
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('partial-close-at-a-limit', 'bought-never'): ((
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('partial-close-at-a-limit', 'sold-behind'): ((
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('partial-close-at-a-limit', 'sold-never'): ((
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('partial-close-at-a-limit', 'no-size-behind'): ((
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 5, 1), 'TRUE'),
    ('partial-close-at-a-limit', 'no-size-never'): ((
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 5, 1), 'WAIT'),
    ('partial-close-at-a-limit', 'unread-behind'): ((
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 0.0, 3, 1), 'TRUE'),
    ('partial-close-at-a-limit', 'unread-never'): ((
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 0.0, 3, 1), 'WAIT'),
    ('close-beside-own-stop', 'bought-behind'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'TRUE'),
    ('close-beside-own-stop', 'bought-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'WAIT'),
    ('close-beside-own-stop', 'sold-behind'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('close-beside-own-stop', 'sold-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('close-beside-own-stop', 'no-size-behind'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent',), 0.0, 5, 1), 'TRUE'),
    ('close-beside-own-stop', 'no-size-never'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent',), 0.0, 5, 1), 'WAIT'),
    ('close-beside-own-stop', 'unread-behind'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'setup-owed'), 0.0, 3, 1), 'TRUE'),
    ('close-beside-own-stop', 'unread-never'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'setup-owed'), 0.0, 3, 1), 'WAIT'),
    ('through-zero', 'bought-behind'): ((
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 1), 'TRUE'),
    ('through-zero', 'bought-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 1), 'WAIT'),
    ('through-zero', 'sold-behind'): ((
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 1), 'TRUE'),
    ('through-zero', 'sold-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 1), 'WAIT'),
    ('through-zero', 'no-size-behind'): ((
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 5, 1), 'TRUE'),
    ('through-zero', 'no-size-never'): ((
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 5, 1), 'WAIT'),
    ('through-zero', 'unread-behind'): ((
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 0.0, 3, 1), 'TRUE'),
    ('through-zero', 'unread-never'): ((
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 0.0, 3, 1), 'WAIT'),
    ('strategy-close-beside-its-stop', 'bought-behind'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'TRUE'),
    ('strategy-close-beside-its-stop', 'bought-never'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'WAIT'),
    ('strategy-close-beside-its-stop', 'sold-behind'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('strategy-close-beside-its-stop', 'sold-never'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('strategy-close-beside-its-stop', 'no-size-behind'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent',), 0.0, 5, 1), 'TRUE'),
    ('strategy-close-beside-its-stop', 'no-size-never'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent',), 0.0, 5, 1), 'WAIT'),
    ('strategy-close-beside-its-stop', 'unread-behind'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'setup-owed'), 0.0, 3, 1), 'TRUE'),
    ('strategy-close-beside-its-stop', 'unread-never'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'setup-owed'), 0.0, 3, 1), 'WAIT'),
    ('protective-stop', 'bought-behind'): ((
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0), 'WAIT'),
    ('protective-stop', 'bought-never'): ((
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0), 'WAIT'),
    ('protective-stop', 'sold-behind'): ((
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0), 'TRUE'),
    ('protective-stop', 'sold-never'): ((
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0), 'WAIT'),
    ('protective-stop', 'unread-behind'): ((
        (),
        'no-stop', (),
        ('never-sent', 'does-not-reduce'), 0.0, 2, 0), 'TRUE'),
    ('protective-stop', 'unread-never'): ((
        (),
        'no-stop', (),
        ('never-sent', 'does-not-reduce'), 0.0, 2, 0), 'WAIT'),
    ('emergency-close', 'bought-behind'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('emergency-close', 'bought-never'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('emergency-close', 'sold-behind'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'TRUE'),
    ('emergency-close', 'sold-never'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('emergency-close', 'unread-behind'): ((
        (),
        'no-stop', (),
        ('never-sent', 'no-inventory'), 0.0, 1, 0), 'TRUE'),
    ('emergency-close', 'unread-never'): ((
        (),
        'no-stop', (),
        ('never-sent', 'no-inventory'), 0.0, 1, 0), 'WAIT'),
}


@pytest.mark.parametrize('name, picture', _cells(), ids=['-'.join(cell) for cell in _cells()])
def test_what_reaches_the_broker_for_an_exit_in_each_position_picture(tmp_path, name, picture):
    seen = observe(tmp_path, name, picture)
    if os.environ.get('MMR_W1_DIFFERENTIAL') == 'record':
        print(f'\nRECORD ({name!r}, {picture!r}): {seen!r},')
        return
    cell = (name, picture)
    on_base = os.environ.get('MMR_W1_DIFFERENTIAL') == 'base'
    expected = AT_BASE[cell][0] if on_base and cell in AT_BASE else SEEN[cell]
    assert seen == expected


def test_the_two_trees_differ_only_as_the_owner_decided():
    """The differences, stated - every cell of ``AT_BASE``, by its class.

    WAIT: what reaches the broker, what stays working and how the reply reads are the base's;
    the call took the report's 0.4 s, or the whole 2.0 s where the picture never comes. TRUE:
    the order was judged on the true picture after 0.4 s, and each cell is one of:

      * an exit the base REFUSED - the row stated no size, or the positions were unread - is
        sent, and is the same order as in the ``current`` picture (with it, what a close does
        to the caller's own stop there: it is displaced to make room, and named);
      * 200 held and 100 told: the exit beside a stop that fits leaves the stop working, and
        the order "through zero" is one whole exit, not an exit of 100 and an opening of 30;
      * nothing held and 100 told: the reduce-only close, the protective stop and the emergency
        close send nothing (the base sent each against a position that was gone), and the order
        "through zero" is one gated opening.
    """
    def exit_of(cell):
        return cell[0]

    for cell, (base, difference) in AT_BASE.items():
        here, (name, picture) = SEEN[cell], cell
        assert here != base and base[4] == 0.0                  # the base never waits
        assert here[4] == (2.0 if picture.endswith('never') else LAG)
        if difference == 'WAIT':
            assert here[:4] == base[:4]
            continue
        assert difference == 'TRUE' and picture.endswith('behind')
        current = SEEN[(name, 'current')]
        if picture in ('no-size-behind', 'unread-behind'):
            assert base[0] == () and 'never-sent' in base[3]    # the base sent nothing
            if (name, picture) == ('through-zero', 'unread-behind'):
                # its reducing part is placed; its opening part is refused by the set-up that is
                # still owed, as every opening is
                assert here[0] == current[0][:1] and here[3] == ('ok', 'partial', 'setup-owed')
            else:
                assert here[:4] == current[:4]
        elif picture == 'bought-behind':
            if name == 'through-zero':
                assert [row[2] for row in base[0]] == [100.0, 30.0] and [row[2] for row in here[0]] == [130.0]
            else:
                assert here[0] == base[0]                        # the same exit ...
                assert base[1] == 'stop-cancelled' and here[1] == 'stop-working'    # ... and the stop is kept
        else:
            assert picture == 'sold-behind'
            if name == 'through-zero':
                assert [row[2] for row in base[0]] == [100.0, 30.0] and [row[2] for row in here[0]] == [130.0]
                assert here[6] >= 1                              # valued on a quote: an opening, gated
            else:
                assert base[0] != () and here[0] == () and 'never-sent' in here[3]
    # every cell of an order in none of the states is the same on both trees, to the read
    in_no_state = [cell for cell in _cells() if cell[1] in ('current', 'bought-reported')]
    assert in_no_state and all(cell not in AT_BASE for cell in in_no_state)
    # the other cells that are the same: the doors that read no position before the order lock
    # (the reduce-only close, the protective stop, the emergency close) do not look for a row
    # without a size, and are answered at once, as on the base
    same = {cell for cell in _cells() if cell not in AT_BASE} - set(in_no_state)
    assert same <= {(name, picture) for name in ('reduce-only-close', 'protective-stop', 'emergency-close')
                    for picture in ('no-size-behind', 'no-size-never')}
    # no exit of a position the broker really holds is refused or made smaller where the base
    # sent it: wherever the base sent something and this tree sends less, nothing was held
    for cell, (base, _difference) in AT_BASE.items():
        sent_here = sum(row[2] for row in SEEN[cell][0])
        if sent_here < sum(row[2] for row in base[0]):
            assert cell[1] == 'sold-behind', cell
    # a working stop that the base kept is cancelled only where the base refused the close beside
    # it and this tree sends that close - which then does what it does in the ``current`` picture
    for cell, (base, _difference) in AT_BASE.items():
        if base[1] == 'stop-working' and SEEN[cell][1] != 'stop-working':
            assert base[0] == () and SEEN[cell][:4] == SEEN[(cell[0], 'current')][:4], cell
