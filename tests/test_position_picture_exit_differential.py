"""The exit differential of the position-picture wait: what reaches the broker, base against tip.

The unit (the owner's answer A of 2026-12-16, ``tests/test_order_waits_for_the_position_picture.py``)
makes an order wait - before the account order lock, at most 2 s - where the trader knows the
position picture is incomplete or behind. The first rule of this system is that an exit is
never refused, delayed, shrunk or resized unless the owner said so; this file is the evidence
for what the unit does to exits, cell by cell.

THE EXITS (nine): a plain close; the reduce-only `close`; a partial close at a limit; a close
beside the operator's own working stop; the order through zero (its reducing part); a
strategy's close beside its own stop; a protective stop; the emergency close; the cover of a
short (100 short where the others are 100 long: "bought" and "sold" below are then the order
that GROWS the position and the one that reduces it).

THE PICTURES (sixteen), the state in which each exit is asked:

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
    sold-reported     the position was sold and the report has arrived
    part-sold-reported   HALF of it was sold (an own SELL 50 filled, or the stop itself
                      part-filled) and the report has arrived: 50 held, 50 told
    part-sold-behind  ... and the report is 0.4 s behind (100 told, 50 held)
    part-sold-never   ... and the report never comes
    listed-unread-behind   a set-up is owed and its own positions read has not completed, but
                      the CONNECTION has listed the holding (ib_async's connect loads the
                      positions before the set-up begins): the state of every connect and
                      reconnect. The read completes 0.4 s later
    listed-unread-never    ... and never completes

WHAT IS COMPARED, for every cell: every order that reached the broker for the exit (type, side,
quantity, owner), the stop (cancelled / working / filled / none), what is working when the call
returns, how the reply reads, the seconds of the loop's clock the call took, and the position
reads and quote reads the Trader made for it.

THE RESULT. ``SEEN`` is what this tree does. The same cells were recorded on the unit's base
(3b1d1b36: this file and ``tests/position_picture_support.py`` in a scratch worktree of the
base, ``MMR_W1_DIFFERENTIAL=record``); ``AT_BASE`` holds every cell in which the base differs,
and the last test states the three rules every cell obeys:

    IN NO STATE   (``current``, a fill that was reported, the holding listed by the connection
            while its set-up is owed): the two trees agree in everything, the reads and the
            clock included. An order in none of the states awaits nothing and reads nothing
            it did not read before - and an exit asked inside a set-up, of a holding the
            connection has listed, is placed at once on both trees.
    NEVER   the picture never comes: the same orders reach the broker, the same exits stay
            working and the reply reads the same; the call took exactly 2.0 s longer.
    BEHIND  the picture arrives 0.4 s later: the cell IS the base's cell in the picture that is
            current (``CURRENT_OF``: the same fill reported at once; the row with its size; the
            holding listed while the set-up is owed) - the same orders, stop, working orders
            and reply - 0.4 s later. This is the whole of what the unit does to an exit: it is
            judged as the base judges it once the broker's report is in.

(Six cells are outside those rules and the same on both trees: the doors that read no position
before the order lock - the reduce-only close, the protective stop, the emergency close - do
not look for a row without a size.)

``AT_BASE`` labels a cell WAIT where only the clock and the reads of the second look differ
from the base's own cell, and TRUE where the order itself differs - because it was judged on
the true picture. What TRUE means, by picture:

  * the position GREW (200 held, 100 told): an exit goes out WHOLE instead of cut down or
    split into an exit and an opening; a stop that fits beside the exit is not cancelled;
  * the position is GONE (nothing held, 100 told): an order that may only reduce - the
    reduce-only close, a protective stop, the emergency close - is not sent, where the base
    sent it against a position that was gone and opened the other side. An order that may
    open is the same order on both trees (these cells are WAIT): the base sent it ungated,
    as an "exit"; here it is an opening and faces the gates, which pass it in this file
    (with proposals required it is refused: the rule's own tests). The order through zero
    is one gated opening of 130, not an "exit" of 100 and an opening of 30;
  * the position was HALVED (50 held, 100 told): an exit is sized to the 50 that are held,
    where the base sent 100 against them as one ungated exit. THAT INCLUDES ORDERS OF A
    POSITION THAT IS HELD WHICH THE BASE SENT AND THIS TREE SENDS SMALLER OR NOT AT ALL: the
    reduce-only close and the emergency close sell 50, not 100; a close asked for 100 is an
    exit of 50 and, where the request may open, a gated opening of 50; a protective stop
    asked for 100 is REFUSED whole (it exceeds the live position of 50) where the base
    placed it. Each is exactly what the base does when the report has arrived (the BEHIND
    rule holds in every such cell); none is a new rule. They are stated here because the
    first rule of this system is about exits, and "smaller than the base sent" is true of
    them;
  * the row stated no size / the positions were unread: an exit the base REFUSED is sent,
    and is the order of the current picture. With it comes what a close does to the caller's
    own stop there: the stop is displaced to make room and named in the reply. That is the
    one kind of cell in which a working stop that the base kept is cancelled - the base kept
    it because it refused the close.

ONE LIMIT, stated and pinned by ``test_an_order_asked_during_the_wait_is_served_first``: an
order that waits is served, afterwards, like an order asked when its wait ended. An order of
ANOTHER instrument asked during the wait takes the account order lock first, and the exit
that waited queues behind that order's whole time under the lock (here: an exit the base
sent at 0.0 s is sent at 6.3 s - 0.5 s of wait and 5.8 s behind an opening whose broker
verdict stays silent). It follows from waiting BEFORE the lock, which is what keeps one
instrument's wait from holding every other order; whether that cost is accepted is the
owner's to say (his accepted cost reads "delayed by up to 2 s").
"""
from __future__ import annotations

import asyncio
import os

import pytest

from order_lock_harness import run_on_virtual_clock
from position_picture_support import Picture, send_times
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
    'cover-of-a-short': (None, lambda stack: stack.api.place_order_simple(
        audit(), 'BUY', None, 100, None, market_order=True, algo_name='manual')),
}
# what is held when the exit is asked for (100 long, but for these)
HELD = {'cover-of-a-short': -100}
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
    'sold-reported': ('SELL', 0),
    'part-sold-reported': ('SELL 50', 0),
    'part-sold-behind': ('SELL 50', LAG),
    'part-sold-never': ('SELL 50', None),
    'listed-unread-behind': ('listed', LAG),
    'listed-unread-never': ('listed', None),
}
# The picture that is CURRENT where the one named is behind: the same fill, reported at once;
# the row with its size; the holding listed by the connection while the set-up is owed.
CURRENT_OF = {
    'bought-behind': 'bought-reported', 'sold-behind': 'sold-reported',
    'part-sold-behind': 'part-sold-reported', 'no-size-behind': 'current',
    'unread-behind': 'listed-unread-never',
}
IN_NO_STATE = ('current', 'bought-reported', 'sold-reported', 'part-sold-reported',
               'listed-unread-behind', 'listed-unread-never')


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

    held = HELD.get(name, 100)
    # the side that GROWS the position, and the side that reduces it (a short: the other way)
    grows, reduces = ('BUY', 'SELL') if held > 0 else ('SELL', 'BUY')

    async def main(loop):
        stack = staged_stack(tmp_path, held=held, other_held=50, gate=True)
        broker = stack.broker
        picture = Picture(stack, lag=lag)

        def own(side, quantity):
            """An order of this service's own, before the exit: one that grows the position
            (approved) or one that reduces it (a direct order)."""
            if side == grows:
                return stack.api.place_expressive_order(
                    audit(), side, quantity, dict(MARKET), algo_name=OPERATOR)
            return stack.api.place_order_simple(
                audit(), side, None, quantity, None, market_order=True, algo_name='manual')

        try:
            stop_id = None
            if owner is not None:
                placed = await stack.api.place_standalone_order(
                    audit(), 'SELL', 100, 'STP', aux_price=7.25, order_ref=owner)
                assert placed.is_success(), placed.error
                stop_id = placed.obj.order.orderId
            if filled == 'BUY':                            # an own order that GROWS the position
                broker.on_exchange(lambda sent: sent.action == grows, broker.filled)
                bought = await own(grows, 100)
                assert bought.is_success(), bought.error
            elif filled in ('SELL', 'SELL 50') and stop_id is not None:
                broker.fill(stop_id, None if filled == 'SELL' else 50)      # the stop itself fills
            elif filled in ('SELL', 'SELL 50'):            # an own order that reduces it
                broker.on_exchange(lambda sent: sent.order_type == 'MKT', broker.filled)
                sold = await own(reduces, 100 if filled == 'SELL' else 50)
                assert sold.is_success(), sold.error
            elif filled == 'listed':
                picture.unread_but_listed()
                if lag is not None:
                    picture.flag_after(lag)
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
    ('plain-close', 'sold-reported'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 1),
    ('plain-close', 'part-sold-reported'): (
        (('MKT', 'SELL', 50.0, 'manual'), ('MKT', 'SELL', 50.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 50.0)),
        ('ok',), 0.0, 5, 1),
    ('plain-close', 'part-sold-behind'): (
        (('MKT', 'SELL', 50.0, 'manual'), ('MKT', 'SELL', 50.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 50.0)),
        ('ok',), 0.4, 6, 1),
    ('plain-close', 'part-sold-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 2.0, 5, 0),
    ('plain-close', 'listed-unread-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('plain-close', 'listed-unread-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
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
    ('reduce-only-close', 'sold-reported'): (
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 2, 0),
    ('reduce-only-close', 'part-sold-reported'): (
        (('MKT', 'SELL', 50.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 50.0),),
        ('ok', 'partial'), 0.0, 3, 0),
    ('reduce-only-close', 'part-sold-behind'): (
        (('MKT', 'SELL', 50.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 50.0),),
        ('ok', 'partial'), 0.4, 3, 0),
    ('reduce-only-close', 'part-sold-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 2.0, 3, 0),
    ('reduce-only-close', 'listed-unread-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0),
    ('reduce-only-close', 'listed-unread-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0),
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
    ('partial-close-at-a-limit', 'sold-reported'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 1),
    ('partial-close-at-a-limit', 'part-sold-reported'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0),
    ('partial-close-at-a-limit', 'part-sold-behind'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.4, 5, 0),
    ('partial-close-at-a-limit', 'part-sold-never'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 2.0, 5, 0),
    ('partial-close-at-a-limit', 'listed-unread-behind'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0),
    ('partial-close-at-a-limit', 'listed-unread-never'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0),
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
    ('close-beside-own-stop', 'sold-reported'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 1),
    ('close-beside-own-stop', 'part-sold-reported'): (
        (('MKT', 'SELL', 50.0, 'manual'), ('MKT', 'SELL', 50.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 50.0)),
        ('ok', 'replaced'), 0.0, 8, 1),
    ('close-beside-own-stop', 'part-sold-behind'): (
        (('MKT', 'SELL', 50.0, 'manual'), ('MKT', 'SELL', 50.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 50.0)),
        ('ok', 'replaced'), 0.4, 9, 1),
    ('close-beside-own-stop', 'part-sold-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 2.0, 8, 0),
    ('close-beside-own-stop', 'listed-unread-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0),
    ('close-beside-own-stop', 'listed-unread-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0),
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
    ('through-zero', 'sold-reported'): (
        (('MKT', 'SELL', 130.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 130.0),),
        ('ok',), 0.0, 4, 1),
    ('through-zero', 'part-sold-reported'): (
        (('MKT', 'SELL', 50.0, 'manual'), ('MKT', 'SELL', 80.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 80.0)),
        ('ok',), 0.0, 5, 1),
    ('through-zero', 'part-sold-behind'): (
        (('MKT', 'SELL', 50.0, 'manual'), ('MKT', 'SELL', 80.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 80.0)),
        ('ok',), 0.4, 6, 1),
    ('through-zero', 'part-sold-never'): (
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 2.0, 6, 1),
    ('through-zero', 'listed-unread-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok', 'partial', 'setup-owed'), 0.0, 4, 1),
    ('through-zero', 'listed-unread-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok', 'partial', 'setup-owed'), 0.0, 4, 1),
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
    ('strategy-close-beside-its-stop', 'sold-reported'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 1),
    ('strategy-close-beside-its-stop', 'part-sold-reported'): (
        (('MKT', 'SELL', 50.0, 'orb_audit'), ('MKT', 'SELL', 50.0, 'orb_audit')),
        'stop-cancelled', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 50.0)),
        ('ok', 'replaced'), 0.0, 9, 1),
    ('strategy-close-beside-its-stop', 'part-sold-behind'): (
        (('MKT', 'SELL', 50.0, 'orb_audit'), ('MKT', 'SELL', 50.0, 'orb_audit')),
        'stop-cancelled', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 50.0)),
        ('ok', 'replaced'), 0.4, 10, 1),
    ('strategy-close-beside-its-stop', 'part-sold-never'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 2.0, 8, 0),
    ('strategy-close-beside-its-stop', 'listed-unread-behind'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0),
    ('strategy-close-beside-its-stop', 'listed-unread-never'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0),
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
    ('protective-stop', 'sold-reported'): (
        (),
        'no-stop', (),
        ('never-sent', 'does-not-reduce'), 0.0, 2, 0),
    ('protective-stop', 'part-sold-reported'): (
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 2, 0),
    ('protective-stop', 'part-sold-behind'): (
        (),
        'no-stop', (),
        ('never-sent',), 0.4, 2, 0),
    ('protective-stop', 'part-sold-never'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 2.0, 2, 0),
    ('protective-stop', 'listed-unread-behind'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0),
    ('protective-stop', 'listed-unread-never'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0),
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
    ('emergency-close', 'sold-reported'): (
        (),
        'no-stop', (),
        ('never-sent', 'no-inventory'), 0.0, 1, 0),
    ('emergency-close', 'part-sold-reported'): (
        (('MKT', 'SELL', 50.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 50.0),),
        ('ok',), 0.0, 4, 0),
    ('emergency-close', 'part-sold-behind'): (
        (('MKT', 'SELL', 50.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 50.0),),
        ('ok',), 0.4, 4, 0),
    ('emergency-close', 'part-sold-never'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 2.0, 4, 0),
    ('emergency-close', 'listed-unread-behind'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('emergency-close', 'listed-unread-never'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('cover-of-a-short', 'current'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('cover-of-a-short', 'bought-reported'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('cover-of-a-short', 'bought-behind'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.4, 5, 0),
    ('cover-of-a-short', 'bought-never'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 2.0, 5, 0),
    ('cover-of-a-short', 'sold-behind'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.4, 5, 1),
    ('cover-of-a-short', 'sold-never'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 2.0, 5, 0),
    ('cover-of-a-short', 'no-size-behind'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.4, 10, 0),
    ('cover-of-a-short', 'no-size-never'): (
        (),
        'no-stop', (),
        ('never-sent',), 2.0, 27, 1),
    ('cover-of-a-short', 'unread-behind'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.4, 6, 0),
    ('cover-of-a-short', 'unread-never'): (
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 2.0, 4, 1),
    ('cover-of-a-short', 'sold-reported'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 1),
    ('cover-of-a-short', 'part-sold-reported'): (
        (('MKT', 'BUY', 50.0, 'manual'), ('MKT', 'BUY', 50.0, 'manual')),
        'no-stop', (('MKT', 'BUY', 50.0), ('MKT', 'BUY', 50.0)),
        ('ok',), 0.0, 5, 1),
    ('cover-of-a-short', 'part-sold-behind'): (
        (('MKT', 'BUY', 50.0, 'manual'), ('MKT', 'BUY', 50.0, 'manual')),
        'no-stop', (('MKT', 'BUY', 50.0), ('MKT', 'BUY', 50.0)),
        ('ok',), 0.4, 6, 1),
    ('cover-of-a-short', 'part-sold-never'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 2.0, 5, 0),
    ('cover-of-a-short', 'listed-unread-behind'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('cover-of-a-short', 'listed-unread-never'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0),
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
    ('plain-close', 'part-sold-behind'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'TRUE'),
    ('plain-close', 'part-sold-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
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
    ('reduce-only-close', 'part-sold-behind'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0), 'TRUE'),
    ('reduce-only-close', 'part-sold-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0), 'WAIT'),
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
    ('partial-close-at-a-limit', 'part-sold-behind'): ((
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('partial-close-at-a-limit', 'part-sold-never'): ((
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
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
    ('close-beside-own-stop', 'part-sold-behind'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'TRUE'),
    ('close-beside-own-stop', 'part-sold-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'WAIT'),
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
    ('through-zero', 'part-sold-behind'): ((
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 1), 'TRUE'),
    ('through-zero', 'part-sold-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 1), 'WAIT'),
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
    ('strategy-close-beside-its-stop', 'part-sold-behind'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'TRUE'),
    ('strategy-close-beside-its-stop', 'part-sold-never'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'WAIT'),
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
    ('protective-stop', 'part-sold-behind'): ((
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0), 'TRUE'),
    ('protective-stop', 'part-sold-never'): ((
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0), 'WAIT'),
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
    ('emergency-close', 'part-sold-behind'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'TRUE'),
    ('emergency-close', 'part-sold-never'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('cover-of-a-short', 'bought-behind'): ((
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('cover-of-a-short', 'bought-never'): ((
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('cover-of-a-short', 'sold-behind'): ((
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('cover-of-a-short', 'sold-never'): ((
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('cover-of-a-short', 'no-size-behind'): ((
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 5, 1), 'TRUE'),
    ('cover-of-a-short', 'no-size-never'): ((
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 5, 1), 'WAIT'),
    ('cover-of-a-short', 'unread-behind'): ((
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 0.0, 3, 1), 'TRUE'),
    ('cover-of-a-short', 'unread-never'): ((
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 0.0, 3, 1), 'WAIT'),
    ('cover-of-a-short', 'part-sold-behind'): ((
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0), 'TRUE'),
    ('cover-of-a-short', 'part-sold-never'): ((
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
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


def _at_base(cell):
    return AT_BASE[cell][0] if cell in AT_BASE else SEEN[cell]


# the doors that read no position before the order lock: they do not look for a row without a size
NO_LOOK_FOR_A_ROW = ('reduce-only-close', 'protective-stop', 'emergency-close')


def test_the_two_trees_differ_only_as_the_owner_decided():
    """Every cell obeys one of three rules (the file's head): IN NO STATE the trees are the
    same; where the picture NEVER comes the cell is the base's, 2.0 s later; where it arrives
    BEHIND by 0.4 s the cell is the base's cell IN THE PICTURE THAT IS CURRENT, 0.4 s later."""
    assert set(SEEN) == set(_cells()) and set(AT_BASE) <= set(SEEN)
    for cell in _cells():
        (name, picture), here, base = cell, SEEN[cell], _at_base(cell)
        if picture in IN_NO_STATE or (picture.startswith('no-size') and name in NO_LOOK_FOR_A_ROW):
            assert cell not in AT_BASE, cell                    # the same, to the read and the clock
        elif picture.endswith('never'):
            assert here[:4] == base[:4] and (here[4], base[4]) == (2.0, 0.0), cell
            assert AT_BASE[cell][1] == 'WAIT', cell
        else:
            current = _at_base((name, CURRENT_OF[picture]))
            assert here[:4] == current[:4], cell                # the base's cell, the picture current ...
            assert here[4] == pytest.approx(LAG + current[4]) and base[4] == 0.0, cell     # ... 0.4 s later
            assert AT_BASE[cell][1] == ('WAIT' if here[:4] == base[:4] else 'TRUE'), cell
    # an exit asked inside a set-up, of a holding the connection has listed, is not delayed
    for name in EXITS:
        for picture in ('listed-unread-behind', 'listed-unread-never'):
            assert SEEN[(name, picture)][4] == 0.0 and SEEN[(name, picture)][0] != ()


def _quantity(cell_value):
    return sum(row[2] for row in cell_value[0])


def test_where_this_tree_sends_less_than_the_base_or_cancels_a_stop_the_base_kept():
    """The cells an owner of exits will ask about, by name - none is hidden in a class.

    LESS THAN THE BASE SENT. Where the position is GONE (nothing held, 100 told): the base's
    order would have opened the other side. Where it was HALVED (50 held, 100 told): the order
    is sized to what is held - and a protective stop for 100 is refused whole, as it is on the
    base when the report has arrived. These are orders of a position that IS held.

    A STOP THE BASE KEPT IS CANCELLED only where the base refused the close beside it (the row
    stated no size; the positions were unread) and this tree sends that close, which displaces
    the caller's own stop and names it, as the same close does in the current picture."""
    less = {cell for cell in SEEN if _quantity(SEEN[cell]) < _quantity(_at_base(cell))}
    gone = {cell for cell in less if cell[1] == 'sold-behind'}
    halved = less - gone
    assert gone == {(name, 'sold-behind') for name in NO_LOOK_FOR_A_ROW}
    assert {picture for _name, picture in halved} == {'part-sold-behind'}
    assert halved == {('reduce-only-close', 'part-sold-behind'), ('protective-stop', 'part-sold-behind'),
                      ('emergency-close', 'part-sold-behind')}
    assert _quantity(SEEN[('reduce-only-close', 'part-sold-behind')]) == 50.0
    assert _quantity(SEEN[('emergency-close', 'part-sold-behind')]) == 50.0
    refused = SEEN[('protective-stop', 'part-sold-behind')]
    assert refused[0] == () and 'never-sent' in refused[3]
    assert _at_base(('protective-stop', 'part-sold-behind'))[0] == (('STP', 'SELL', 100.0, OPERATOR),)
    assert refused[:4] == _at_base(('protective-stop', 'part-sold-reported'))[:4]      # the base, picture current
    for cell in gone:
        assert SEEN[cell][0] == () and 'never-sent' in SEEN[cell][3], cell

    stop_lost = {cell for cell in SEEN
                 if _at_base(cell)[1] == 'stop-working' and SEEN[cell][1] != 'stop-working'}
    assert stop_lost == {(name, picture) for name in ('close-beside-own-stop', 'strategy-close-beside-its-stop')
                         for picture in ('no-size-behind', 'unread-behind')}
    for cell in stop_lost:
        base = _at_base(cell)
        assert base[0] == () and 'never-sent' in base[3]        # the base refused the close ...
        assert SEEN[cell][:4] == SEEN[(cell[0], 'current')][:4], cell    # ... which is the current picture's


# The stated limit: [(instrument, side, quantity, seconds after the exit was asked)] as sent.
ASKED_DURING_THE_WAIT = [('OTHER', 'BUY', 10.0, 0.3), ('AUDIT', 'SELL', 100.0, 6.3)]
ASKED_DURING_THE_WAIT_AT_BASE = [('AUDIT', 'SELL', 100.0, 0.0), ('OTHER', 'BUY', 10.0, 0.3)]


def test_an_order_asked_during_the_wait_is_served_first(tmp_path):
    """A LIMIT of waiting before the order lock, pinned as found (the owner's to accept).

    AUDIT's position report is 0.5 s behind an own fill; a close SELL 100 AUDIT is asked at 0.
    An opening BUY 10 OTHER is asked at 0.3 s - no state holds for OTHER, so it takes the
    order lock at once - and the broker stays silent about it, so its placement keeps the lock
    for the verdict wait (6 s on this stack; 8 s in production, and a placement's waits under
    the lock can add up to 25 s). The
    close's wait ends at 0.5 s and it queues for the lock like an order asked then: it is sent
    at 6.3 s. The base sent it at 0.0 s. More than the wait's own 2 s, and only with a second
    order asked inside the wait whose time under the lock is long."""
    async def main(loop):
        stack = staged_stack(tmp_path, held=100, other_held=50, gate=True, verdict_wait=6.0)
        broker = stack.broker
        Picture(stack, lag=0.5)
        try:
            broker.on_exchange(lambda sent: sent.action == 'BUY' and sent.con_id == audit().conId, broker.filled)
            assert (await _approve(stack, 'BUY', 100)).is_success()
            broker.on_exchange(lambda sent: sent.con_id == other().conId, broker.silent)
            first, times, asked = len(broker.sent), send_times(broker), loop.time()

            async def opening():
                await asyncio.sleep(0.3)
                return await stack.api.place_expressive_order(other(), 'BUY', 10, dict(MARKET), algo_name=OPERATOR)

            await asyncio.gather(_direct(stack, 100), opening())
            return [('AUDIT' if sent.con_id == audit().conId else 'OTHER', sent.action, sent.quantity,
                     round(at - asked, 6)) for sent, at in zip(broker.sent[first:], times)]
        finally:
            stack.close()

    seen = run_on_virtual_clock(main)
    on_base = os.environ.get('MMR_W1_DIFFERENTIAL') == 'base'
    assert seen == (ASKED_DURING_THE_WAIT_AT_BASE if on_base else ASKED_DURING_THE_WAIT)
