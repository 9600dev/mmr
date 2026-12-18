"""The exit differential of the position-picture wait: what reaches the broker, base against tip.

The unit (the owner's answer A of 2026-12-16, ``tests/test_order_waits_for_the_position_picture.py``)
makes an order wait - before the account order lock, at most 3 s (2 s as the unit was first
published; raised by the owner's decision of 2026-12-19, after the paper measurement of that
day) - where the trader knows the position picture is incomplete or behind. The first rule of this system is that an exit is
never refused, delayed, shrunk or resized unless the owner said so; this file is the evidence
for what the unit does to exits, cell by cell.

THE EXITS (nine): a plain close; the reduce-only `close`; a partial close at a limit; a close
beside the operator's own working stop; the order through zero (its reducing part); a
strategy's close beside its own stop; a protective stop; the emergency close; the cover of a
short (100 short where the others are 100 long: "bought" and "sold" below are then the order
that GROWS the position and the one that reduces it).

THE PICTURES (twenty-eight), the state in which each exit is asked:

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

  and, since the revision that ends the wait after a fill on the size the fills explain (the
  owner's answer 2 of 2026-12-18), the message orders measured on the paper gateway and what
  the own fills cannot explain:

    bought- / sold- / part-sold-old-size-first   the report is 0.4 s behind, and 16 ms after
                      the fill a position message REPEATS the size told before it (measured
                      after a fill that opens a position from flat). As first built that
                      message ended the wait and the exit was judged on the stale picture
    bought- / sold- / part-sold-ahead   the report arrived BEFORE the fill's own status
                      (measured after a fill to flat, an add and a partial sale)
    sold-never-later  the report never comes, and the exit is asked 3.5 s after the fill
                      (half a second after the bound)
    part-sold-elsewhere-reported   half was sold by an own order and, in the same moment, 10
                      were bought elsewhere (TWS, another API client); the fill is reported,
                      and a message of its own tells the 10 right after it
    part-sold-elsewhere   ... and ONE report carries both - 60 held, where the own fill
                      explains 50 - 0.4 s behind

  and, since the review of that revision, own fills that went OPPOSITE ways:

    entry-and-its-leg-reported   the account was FLAT; an entry of 100 with an attached stop
                      filled, and half a second later the stop leg traded 40 of it (60 held,
                      the leg's rest working); both fills are reported. The exit is asked
                      0.7 s after the entry's fill
    entry-and-its-leg   ... and the reports come one by one, as the gateway sent them after an
                      opening fill: the old size (0) 16 ms after the entry's fill, the size
                      after the entry ALONE (100) at 1.45 s - while 60 are held - and the size
                      after both (60) at 1.95 s. As the revision was first built the message
                      "100" ended the wait, and the exit was judged on a position that was
                      never held

  and, since the confirmation of that revision, the wait that ends by its bound on a picture
  that CHANGED while it lasted:

    entry-and-its-leg-both-never   the same entry and leg, and the report that carries BOTH
                      never comes: the old size (0) 16 ms after the entry's fill, the size
                      after the entry ALONE (100) at 1.45 s, and nothing after it. The wait
                      ends by the bound after the latest own fill - 3.0 s after the LEG's,
                      2.8 s after the exit was asked - with 100 told and 60 held

WHAT IS COMPARED, for every cell: every order that reached the broker for the exit (type, side,
quantity, owner), the stop (cancelled / working / filled / none), what is working when the call
returns, how the reply reads, the seconds of the loop's clock the call took, and the position
reads and quote reads the Trader made for it.

THE RESULT. ``SEEN`` is what this tree does. The same cells were recorded on the unit's base
(3b1d1b36: this file and ``tests/position_picture_support.py`` in a scratch worktree of the
base, ``MMR_W1_DIFFERENTIAL=record``; the eleven pictures of the revision, and the one added
after its confirmation, on the published tree, 1a9a55c5, where every cell of the file was run
again with ``MMR_W1_DIFFERENTIAL=base``); ``AT_BASE`` holds every cell in which the base
differs, and ``test_the_two_trees_differ_only_as_the_owner_decided`` states the six rules
every cell obeys:

    IN NO STATE   (``current``, a fill that was reported, the holding listed by the connection
            while its set-up is owed; a fill whose report arrived before its own status; a
            fill older than the bound; an entry and its leg, both reported): the two trees
            agree in everything, the reads and the clock included. An order in none of the
            states awaits nothing and reads nothing it did not read before - and an exit
            asked inside a set-up, of a holding the connection has listed, is placed at once
            on both trees.
    NEVER   the picture never comes: the same orders reach the broker, the same exits stay
            working and the reply reads the same; the call took exactly 3.0 s longer. (In
            these pictures NOTHING is told while the wait lasts: the picture at its end is
            the picture at the asking. Where something is told meanwhile, and it is not the
            whole of it: ONE FILL BEHIND, below.)
    BEHIND  the picture arrives 0.4 s later: the cell IS the base's cell in the picture that is
            current (``CURRENT_OF``: the same fill reported at once; the row with its size; the
            holding listed while the set-up is owed) - the same orders, stop, working orders
            and reply - 0.4 s later. This is the whole of what the unit does to an exit: it is
            judged as the base judges it once the broker's report is in. A message that
            repeats the old size before the report changes nothing: those cells ARE the
            cells of the same fill with its report 0.4 s behind.
    UNEXPLAINED   the size told is not the size the own fill explains, and never will be (10
            were bought elsewhere in the same moment): the cell is the base's cell in the
            picture that is current - the size told is the true one - 3.0 s later: the wait
            ends when the bound after the fill is up, once (the cost the owner accepted with
            his answer of 2026-12-18: a trade made elsewhere on the instrument in the same
            moment costs one full wait). In BOTH message orders: where one report carries the
            fill and the trade made elsewhere, and where the fill's report is followed by a
            message that tells the other trade (those cells are the base's own, 3.0 s later:
            the picture was already true and the wait is the whole of the difference). And
            whichever way the other trade went: beside the cover of the short it went the
            fill's way, and that cell waits out the bound like the others (as the revision
            was first built a report that carried the fill AND MORE ended the wait - the rule
            that also let the report of an entry alone end the wait for the entry and its
            leg).
    ONE BY ONE   own fills that went opposite ways, their reports one by one (the entry and
            its leg): the cell is the base's cell in the picture that is current - both
            reported - 1.25 s later: the wait ends at the report that carries BOTH fills
            (1.95 s after the entry's fill; the exit was asked at 0.7 s), not at the report
            of the entry alone.
    ONE FILL BEHIND   the same two fills, the report of the entry ALONE told while the wait
            lasts and the report that carries both never (``entry-and-its-leg-both-never``):
            the wait ends by the bound after the latest own fill, and the cell is the base's
            cell FOR THE SAME REQUEST ASKED AT THE MOMENT THE WAIT ENDS - the same orders,
            stop, working orders and reply - 2.8 s after it was asked. That second recording
            is ``ASKED_WHEN_THE_WAIT_ENDS``; its own test plays it on the tree it runs on, and
            the two trees agree in it to the read and the clock (no state holds by then).
            THIS IS WHAT "WAIT 2 S, THEN AS TODAY" IS, IN FULL (the owner's words of
            2026-12-16; the figure is 3 s since 2026-12-19): an order whose picture has not
            come when its wait ends is judged as the base judges an order asked at that
            moment, on the size told THEN. In the NEVER pictures that is the size told at the
            asking. After two own fills inside the bound whose reports come one by one, the
            later report outside the bound, it is the report of the FIRST fill alone: a size
            that is not the size at the asking and not the size held (100 told, where the
            base asked at 0.7 s was told nothing, and 60 are held). So in eight of the nine
            the cell is NOT the base's cell at the same instant (the ninth, the partial close
            at a limit, is the same order on both: 40 fits beside the leg's rest on the 100
            told, and the base sent it on the flat picture as an opening), and in none of
            the nine is it the base's cell in the picture that is current.

(Six cells are outside those rules and the same on both trees: the doors that read no position
before the order lock - the reduce-only close, the protective stop, the emergency close - do
not look for a row without a size.)

``AT_BASE`` labels a cell WAIT where only the clock and the reads of the second look differ
from the base's own cell, TRUE where the order itself differs because it was judged on the
true picture, and LATER where it differs because it was judged on the picture told when the
wait ended, which is NOT the true one (the rule ONE FILL BEHIND; what LATER means is said
after the list). What TRUE means, by picture:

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
    own stop there: the stop is displaced to make room and named in the reply. That is one
    of the three kinds of cell in which a working stop that the base kept is cancelled - the
    base kept it because it refused the close;
  * an entry from flat and its leg, the reports one by one (60 held, NOTHING told when the
    base judged): the base took a close for an OPENING of a short - or, where the request
    may only reduce, sent nothing - and left the leg's working rest beside it: up to 130 of
    "opening" sell and 60 of stop against 60 held. Here the exit is judged on the 60: the
    reduce-only close sells them; a close of 100 is an exit of 60 and a gated opening of 40;
    and, as on the base once both reports are in, the close displaces the caller's own stop
    and names it. This is the second kind of cell in which a working stop that the base kept
    is cancelled (seven cells, named by the test below) - the base kept it because it did
    not know the position the stop protects was being closed. The record of the unit has had
    this consequence since the execution model found it ("the working rest of a partly
    filled protective stop is cancelled and named by a direct exit ... It is what the
    request does against a prompt broker").

What LATER means - the picture ``entry-and-its-leg-both-never``, all nine cells of it (60
held, 100 told when the wait ends, the leg's rest of 60 working). The base, asked at the same
instant, judged on the FLAT picture: it sent nothing where the request may only reduce, or
one order as an opening, and left the leg's rest working. This tree, 2.8 s later, judges on
the 100 told:

  * in SEVEN cells it sends MORE THAN IS HELD and cancels the stop the base kept (the third
    kind of cell in which a working stop that the base kept is cancelled, and the only one in
    which the order is not judged on the true picture). The plain
    close, the reduce-only close, the close beside the operator's own stop, the strategy's
    close and the cover send 100 against the 60 held; the order through zero sends 100 as its
    exit and 30 as a gated opening; a protective stop for 100 is placed over the 60 held. In
    each the caller's own stop - the leg's working rest - is displaced and named in the reply
    (the protective stop takes its place);
  * in the other TWO it sends no more than is held and the leg's rest stays working beside
    it: the partial close at a limit (40 - the one cell of the nine labelled WAIT: the base
    sent the same order), and the emergency close (40: what the leg's rest, another owner's,
    leaves of the 100 told; the base refused it for want of inventory). What the order and
    the leg's rest can sell together is then 100, against the 60 held.

Each of the nine IS the base's own cell for the same request asked when the wait ends
(asserted cell by cell, and that recording is played on both trees); none is a new rule, and
none is the true picture's cell. They are named here, and by the test below, because the
first rule of this system is about exits and "more than is held" and "a stop the base kept
is cancelled" are true of them. It takes two own fills inside the bound and a report later
than the bound after the second; the message order of the gateway after two own fills inside
the bound has not been measured.

WHAT THE BOUND OF 3 S CHANGED IN THIS FILE (2026-12-19), AND WHAT IT DID NOT. The cells whose
clock IS the bound were recorded again on this tree - sixty-nine of the 252: the NEVER
pictures (the wait runs out: 2.0 -> 3.0 s; where a row never states its size the Trader also
looks ten times more inside the longer wait, 27 -> 37 position reads), the UNEXPLAINED
pictures (a trade made elsewhere: 2.0 -> 3.0 s) and the wait that runs out ONE FILL BEHIND
(1.8 -> 2.8 s). In every one of them the orders that reach the broker, the stop, what is
working and how the reply reads are what they were at 2 s, field for field; no other cell
moved. The exit of ``sold-never-later`` is asked 3.5 s after the fill (it was 2.5 s: half a
second after the bound, then and now), and the second recording is asked 2.8 s later than its
picture (it was 1.8 s). The base column is untouched: this file as it stands was played again
on the published tree before the unit (1a9a55c5, ``MMR_W1_DIFFERENTIAL=base``), where nothing
waits and nothing depends on those two instants, and every cell holds.

ONE LIMIT, stated and pinned by ``test_an_order_asked_during_the_wait_is_served_first``: an
order that waits is served, afterwards, like an order asked when its wait ended. An order of
ANOTHER instrument asked during the wait takes the account order lock first, and the exit
that waited queues behind that order's whole time under the lock (here: an exit the base
sent at 0.0 s is sent at 6.3 s - 0.5 s of wait and 5.8 s behind an opening whose broker
verdict stays silent). It follows from waiting BEFORE the lock, which is what keeps one
instrument's wait from holding every other order. The owner accepted that cost on 2026-12-18
("Accept it"): it is beyond the "delayed by up to 2 s" of his answer of 2026-12-16 (3 s since
2026-12-19), and it is his by that sentence.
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
# The unit's bound on this tree (``Trader.POSITION_PICTURE_WAIT_S``; 2.0 until the owner's
# decision of 2026-12-19). A figure of this file's own, because the file also runs on the base,
# which has no such constant and no wait: there it only says when the exit of ``sold-never-
# later`` and of the second recording is asked. Held to the tree by
# ``test_the_bound_of_this_file_is_the_trees``.
BOUND = 3.0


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
    # The message orders of the paper gateway (six one-share fills, 2026-12-14 to 16), and what
    # the own fills cannot explain (revision R2: state (a) by the size the fills explain).
    'bought-old-size-first': ('BUY', LAG),
    'sold-old-size-first': ('SELL', LAG),
    'part-sold-old-size-first': ('SELL 50', LAG),
    'bought-ahead': ('BUY', 'ahead'),
    'sold-ahead': ('SELL', 'ahead'),
    'part-sold-ahead': ('SELL 50', 'ahead'),
    'sold-never-later': ('SELL', None),
    'part-sold-elsewhere-reported': ('SELL 50', 0),
    'part-sold-elsewhere': ('SELL 50', LAG),
    # Own fills that went OPPOSITE ways (the revision's review): an entry from flat with an
    # attached stop fills, and half a second later the stop leg trades 40 of it.
    'entry-and-its-leg-reported': ('entry and leg', 0),
    'entry-and-its-leg': ('entry and leg', None),
    'entry-and-its-leg-both-never': ('entry and leg', None),
}
# The entry and its leg: when the leg trades, and when the exit is asked, after the entry's fill.
LEG_FILLS_AT, ASKED_AT = 0.5, 0.7
# What else happens in a picture, beside the fill and its report:
#   'old size'   a position message that REPEATS the size told before the fill arrives 16 ms
#                after it (measured after a fill that opens a position from flat);
#   'pause'      the exit is asked this long after the fill (the others: at once; after an
#                entry and its leg: this long after ``ASKED_AT``);
#   'elsewhere'  this many are bought elsewhere - TWS, another API client - in the moment of
#                the fill: the broker's report carries them, the own fill does not explain them;
#   'one by one' the reports of an entry from flat and of its leg come one by one, in the order
#                and at the lags the gateway sent them after an opening fill: the OLD size, then
#                the size after the entry alone, then the size after both - seconds after the
#                entry's fill (None for the last: the report that carries both never comes).
ALSO = {
    'bought-old-size-first': {'old size': 0.016}, 'sold-old-size-first': {'old size': 0.016},
    'part-sold-old-size-first': {'old size': 0.016},
    'sold-never-later': {'pause': BOUND + 0.5},
    'part-sold-elsewhere-reported': {'elsewhere': 10}, 'part-sold-elsewhere': {'elsewhere': 10},
    'entry-and-its-leg': {'one by one': (0.016, 1.45, 1.95)},
    'entry-and-its-leg-both-never': {'one by one': (0.016, 1.45, None)},
}
# The picture that is CURRENT where the one named is behind: the same fill, reported at once;
# the row with its size; the holding listed by the connection while the set-up is owed.
CURRENT_OF = {
    'bought-behind': 'bought-reported', 'sold-behind': 'sold-reported',
    'part-sold-behind': 'part-sold-reported', 'no-size-behind': 'current',
    'unread-behind': 'listed-unread-never',
    'bought-old-size-first': 'bought-reported', 'sold-old-size-first': 'sold-reported',
    'part-sold-old-size-first': 'part-sold-reported',
    'part-sold-elsewhere': 'part-sold-elsewhere-reported',
    'part-sold-elsewhere-reported': 'part-sold-elsewhere-reported',
    'entry-and-its-leg': 'entry-and-its-leg-reported',
}
IN_NO_STATE = ('current', 'bought-reported', 'sold-reported', 'part-sold-reported',
               'listed-unread-behind', 'listed-unread-never',
               'bought-ahead', 'sold-ahead', 'part-sold-ahead', 'sold-never-later',
               'entry-and-its-leg-reported')
# The pictures in which the size told is NOT the size the own fills explain, and never will be:
# 10 were bought elsewhere in the moment of the own fill - told by the one report that carries
# the fill as well (0.4 s behind), or by a message of its own right after the fill's report.
# The wait ends when the bound after the fill is up.
UNEXPLAINED = ('part-sold-elsewhere', 'part-sold-elsewhere-reported')
# The pictures in which own fills went opposite ways and their reports come one by one: the
# wait ends at the report that carries BOTH - this long after the exit was asked.
ONE_BY_ONE = {'entry-and-its-leg': 1.95 - ASKED_AT}
# The pictures in which own fills went opposite ways, the report of the first alone is told and
# the report that carries BOTH never comes: the wait ends by the bound after the LATEST own
# fill (the leg's) - this long after the exit was asked - on a picture one fill behind.
ONE_FILL_BEHIND = {'entry-and-its-leg-both-never': LEG_FILLS_AT + BOUND - ASKED_AT}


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
    from_flat = filled == 'entry and leg'

    async def main(loop):
        stack = staged_stack(tmp_path, held=0 if from_flat else held, other_held=50, gate=True)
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
            if from_flat:
                # An entry from flat with an attached stop, under the name the exit's own stop
                # has (the operator's where it has none). The entry fills; LEG_FILLS_AT later
                # the stop leg trades 40 of it: 60 are held, and what is left of the leg works.
                conid, sign = audit().conId, 1 if grows == 'BUY' else -1
                broker.on_exchange(lambda sent: sent.order_type == 'MKT', broker.filled)
                entry = await stack.api.place_expressive_order(
                    audit(), grows, 100, {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS',
                                          'stop_loss_price': 8.25 if grows == 'BUY' else 12.5},
                    algo_name=owner or OPERATOR)
                assert entry.is_success(), entry.error
                stop_id = next(s.order_id for s in broker.sent if s.order_type == 'STP')
                one_by_one = ALSO.get(picture_name, {}).get('one by one')
                if one_by_one:
                    old, entry_alone, both = one_by_one
                    loop.call_later(old, picture.tell, conid, 0)
                    loop.call_later(entry_alone, picture.tell, conid, sign * 100)
                    if both is not None:
                        loop.call_later(both, picture.report, conid)
                await asyncio.sleep(LEG_FILLS_AT)
                broker.fill(stop_id, 40)
                assert broker.held(audit()) == sign * 60
                await asyncio.sleep(ASKED_AT - LEG_FILLS_AT)
            elif owner is not None:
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
            also, conid = ALSO.get(picture_name, {}), audit().conId
            if 'old size' in also:                         # the size told before the fill, said again
                loop.call_later(also['old size'], picture.tell, conid, picture.told[conid])
            if 'elsewhere' in also:                        # bought elsewhere in the moment of the fill
                broker.positions[conid][1] += also['elsewhere']
                if lag == 0:
                    picture.report(conid)                  # ... and reported, like the fill
            if 'pause' in also:
                await asyncio.sleep(also['pause'])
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
        ('ok',), 3.0, 5, 0),
    ('plain-close', 'sold-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 5, 1),
    ('plain-close', 'sold-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 3.0, 5, 0),
    ('plain-close', 'no-size-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 10, 0),
    ('plain-close', 'no-size-never'): (
        (),
        'no-stop', (),
        ('never-sent',), 3.0, 37, 1),
    ('plain-close', 'unread-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 6, 0),
    ('plain-close', 'unread-never'): (
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 3.0, 4, 1),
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
        ('ok',), 3.0, 5, 0),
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
        ('ok',), 3.0, 3, 0),
    ('reduce-only-close', 'sold-behind'): (
        (),
        'no-stop', (),
        ('never-sent',), 0.4, 2, 0),
    ('reduce-only-close', 'sold-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 3.0, 3, 0),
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
        ('never-sent',), 3.0, 2, 0),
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
        ('ok',), 3.0, 3, 0),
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
        ('ok',), 3.0, 5, 0),
    ('partial-close-at-a-limit', 'sold-behind'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.4, 5, 1),
    ('partial-close-at-a-limit', 'sold-never'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 3.0, 5, 0),
    ('partial-close-at-a-limit', 'no-size-behind'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.4, 10, 0),
    ('partial-close-at-a-limit', 'no-size-never'): (
        (),
        'no-stop', (),
        ('never-sent',), 3.0, 37, 1),
    ('partial-close-at-a-limit', 'unread-behind'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.4, 6, 0),
    ('partial-close-at-a-limit', 'unread-never'): (
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 3.0, 4, 1),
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
        ('ok',), 3.0, 5, 0),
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
        ('ok', 'replaced'), 3.0, 8, 0),
    ('close-beside-own-stop', 'sold-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 5, 1),
    ('close-beside-own-stop', 'sold-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 3.0, 5, 0),
    ('close-beside-own-stop', 'no-size-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.4, 13, 0),
    ('close-beside-own-stop', 'no-size-never'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent',), 3.0, 37, 1),
    ('close-beside-own-stop', 'unread-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.4, 9, 0),
    ('close-beside-own-stop', 'unread-never'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'setup-owed'), 3.0, 4, 1),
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
        ('ok', 'replaced'), 3.0, 8, 0),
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
        ('ok',), 3.0, 6, 1),
    ('through-zero', 'sold-behind'): (
        (('MKT', 'SELL', 130.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 130.0),),
        ('ok',), 0.4, 5, 1),
    ('through-zero', 'sold-never'): (
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 3.0, 6, 1),
    ('through-zero', 'no-size-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.4, 11, 1),
    ('through-zero', 'no-size-never'): (
        (),
        'no-stop', (),
        ('never-sent',), 3.0, 37, 1),
    ('through-zero', 'unread-behind'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok', 'partial', 'setup-owed'), 0.4, 6, 1),
    ('through-zero', 'unread-never'): (
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 3.0, 4, 1),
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
        ('ok',), 3.0, 6, 1),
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
        ('ok', 'replaced'), 3.0, 8, 0),
    ('strategy-close-beside-its-stop', 'sold-behind'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 5, 1),
    ('strategy-close-beside-its-stop', 'sold-never'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 3.0, 5, 0),
    ('strategy-close-beside-its-stop', 'no-size-behind'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.4, 13, 0),
    ('strategy-close-beside-its-stop', 'no-size-never'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent',), 3.0, 37, 1),
    ('strategy-close-beside-its-stop', 'unread-behind'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.4, 9, 0),
    ('strategy-close-beside-its-stop', 'unread-never'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'setup-owed'), 3.0, 4, 1),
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
        ('ok', 'replaced'), 3.0, 8, 0),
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
        ('ok',), 3.0, 2, 0),
    ('protective-stop', 'sold-behind'): (
        (),
        'no-stop', (),
        ('never-sent', 'does-not-reduce'), 0.4, 2, 0),
    ('protective-stop', 'sold-never'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 3.0, 2, 0),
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
        ('never-sent', 'does-not-reduce'), 3.0, 2, 0),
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
        ('ok',), 3.0, 2, 0),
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
        ('ok',), 3.0, 4, 0),
    ('emergency-close', 'sold-behind'): (
        (),
        'no-stop', (),
        ('never-sent', 'no-inventory'), 0.4, 1, 0),
    ('emergency-close', 'sold-never'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 3.0, 4, 0),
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
        ('never-sent', 'no-inventory'), 3.0, 1, 0),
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
        ('ok',), 3.0, 4, 0),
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
        ('ok',), 3.0, 5, 0),
    ('cover-of-a-short', 'sold-behind'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.4, 5, 1),
    ('cover-of-a-short', 'sold-never'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 3.0, 5, 0),
    ('cover-of-a-short', 'no-size-behind'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.4, 10, 0),
    ('cover-of-a-short', 'no-size-never'): (
        (),
        'no-stop', (),
        ('never-sent',), 3.0, 37, 1),
    ('cover-of-a-short', 'unread-behind'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.4, 6, 0),
    ('cover-of-a-short', 'unread-never'): (
        (),
        'no-stop', (),
        ('never-sent', 'setup-owed'), 3.0, 4, 1),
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
        ('ok',), 3.0, 5, 0),
    ('cover-of-a-short', 'listed-unread-behind'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('cover-of-a-short', 'listed-unread-never'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0),
    # --- revision R2: the gateway's message orders, and what the own fills cannot explain
    ('plain-close', 'bought-old-size-first'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 5, 0),
    ('plain-close', 'sold-old-size-first'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 5, 1),
    ('plain-close', 'part-sold-old-size-first'): (
        (('MKT', 'SELL', 50.0, 'manual'), ('MKT', 'SELL', 50.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 50.0)),
        ('ok',), 0.4, 6, 1),
    ('plain-close', 'bought-ahead'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('plain-close', 'sold-ahead'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 1),
    ('plain-close', 'part-sold-ahead'): (
        (('MKT', 'SELL', 50.0, 'manual'), ('MKT', 'SELL', 50.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 50.0)),
        ('ok',), 0.0, 5, 1),
    ('plain-close', 'sold-never-later'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('plain-close', 'part-sold-elsewhere-reported'): (
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 40.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok',), 3.0, 6, 1),
    ('plain-close', 'part-sold-elsewhere'): (
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 40.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok',), 3.0, 6, 1),
    ('reduce-only-close', 'bought-old-size-first'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 3, 0),
    ('reduce-only-close', 'sold-old-size-first'): (
        (),
        'no-stop', (),
        ('never-sent',), 0.4, 2, 0),
    ('reduce-only-close', 'part-sold-old-size-first'): (
        (('MKT', 'SELL', 50.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 50.0),),
        ('ok', 'partial'), 0.4, 3, 0),
    ('reduce-only-close', 'bought-ahead'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0),
    ('reduce-only-close', 'sold-ahead'): (
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 2, 0),
    ('reduce-only-close', 'part-sold-ahead'): (
        (('MKT', 'SELL', 50.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 50.0),),
        ('ok', 'partial'), 0.0, 3, 0),
    ('reduce-only-close', 'sold-never-later'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0),
    ('reduce-only-close', 'part-sold-elsewhere-reported'): (
        (('MKT', 'SELL', 60.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 60.0),),
        ('ok', 'partial'), 3.0, 3, 0),
    ('reduce-only-close', 'part-sold-elsewhere'): (
        (('MKT', 'SELL', 60.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 60.0),),
        ('ok', 'partial'), 3.0, 3, 0),
    ('partial-close-at-a-limit', 'bought-old-size-first'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.4, 5, 0),
    ('partial-close-at-a-limit', 'sold-old-size-first'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.4, 5, 1),
    ('partial-close-at-a-limit', 'part-sold-old-size-first'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.4, 5, 0),
    ('partial-close-at-a-limit', 'bought-ahead'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0),
    ('partial-close-at-a-limit', 'sold-ahead'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 1),
    ('partial-close-at-a-limit', 'part-sold-ahead'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0),
    ('partial-close-at-a-limit', 'sold-never-later'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0),
    ('partial-close-at-a-limit', 'part-sold-elsewhere-reported'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 3.0, 5, 0),
    ('partial-close-at-a-limit', 'part-sold-elsewhere'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 3.0, 5, 0),
    ('close-beside-own-stop', 'bought-old-size-first'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.4, 6, 0),
    ('close-beside-own-stop', 'sold-old-size-first'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 5, 1),
    ('close-beside-own-stop', 'part-sold-old-size-first'): (
        (('MKT', 'SELL', 50.0, 'manual'), ('MKT', 'SELL', 50.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 50.0)),
        ('ok', 'replaced'), 0.4, 9, 1),
    ('close-beside-own-stop', 'bought-ahead'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 0),
    ('close-beside-own-stop', 'sold-ahead'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 1),
    ('close-beside-own-stop', 'part-sold-ahead'): (
        (('MKT', 'SELL', 50.0, 'manual'), ('MKT', 'SELL', 50.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 50.0)),
        ('ok', 'replaced'), 0.0, 8, 1),
    ('close-beside-own-stop', 'sold-never-later'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('close-beside-own-stop', 'part-sold-elsewhere-reported'): (
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 40.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok', 'replaced'), 3.0, 9, 1),
    ('close-beside-own-stop', 'part-sold-elsewhere'): (
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 40.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok', 'replaced'), 3.0, 9, 1),
    ('through-zero', 'bought-old-size-first'): (
        (('MKT', 'SELL', 130.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 130.0),),
        ('ok',), 0.4, 5, 0),
    ('through-zero', 'sold-old-size-first'): (
        (('MKT', 'SELL', 130.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 130.0),),
        ('ok',), 0.4, 5, 1),
    ('through-zero', 'part-sold-old-size-first'): (
        (('MKT', 'SELL', 50.0, 'manual'), ('MKT', 'SELL', 80.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 80.0)),
        ('ok',), 0.4, 6, 1),
    ('through-zero', 'bought-ahead'): (
        (('MKT', 'SELL', 130.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 130.0),),
        ('ok',), 0.0, 4, 0),
    ('through-zero', 'sold-ahead'): (
        (('MKT', 'SELL', 130.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 130.0),),
        ('ok',), 0.0, 4, 1),
    ('through-zero', 'part-sold-ahead'): (
        (('MKT', 'SELL', 50.0, 'manual'), ('MKT', 'SELL', 80.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 80.0)),
        ('ok',), 0.0, 5, 1),
    ('through-zero', 'sold-never-later'): (
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 1),
    ('through-zero', 'part-sold-elsewhere-reported'): (
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 70.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 60.0), ('MKT', 'SELL', 70.0)),
        ('ok',), 3.0, 6, 1),
    ('through-zero', 'part-sold-elsewhere'): (
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 70.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 60.0), ('MKT', 'SELL', 70.0)),
        ('ok',), 3.0, 6, 1),
    ('strategy-close-beside-its-stop', 'bought-old-size-first'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.4, 6, 0),
    ('strategy-close-beside-its-stop', 'sold-old-size-first'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 5, 1),
    ('strategy-close-beside-its-stop', 'part-sold-old-size-first'): (
        (('MKT', 'SELL', 50.0, 'orb_audit'), ('MKT', 'SELL', 50.0, 'orb_audit')),
        'stop-cancelled', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 50.0)),
        ('ok', 'replaced'), 0.4, 10, 1),
    ('strategy-close-beside-its-stop', 'bought-ahead'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 0),
    ('strategy-close-beside-its-stop', 'sold-ahead'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 1),
    ('strategy-close-beside-its-stop', 'part-sold-ahead'): (
        (('MKT', 'SELL', 50.0, 'orb_audit'), ('MKT', 'SELL', 50.0, 'orb_audit')),
        'stop-cancelled', (('MKT', 'SELL', 50.0), ('MKT', 'SELL', 50.0)),
        ('ok', 'replaced'), 0.0, 9, 1),
    ('strategy-close-beside-its-stop', 'sold-never-later'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('strategy-close-beside-its-stop', 'part-sold-elsewhere-reported'): (
        (('MKT', 'SELL', 60.0, 'orb_audit'), ('MKT', 'SELL', 40.0, 'orb_audit')),
        'stop-cancelled', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok', 'replaced'), 3.0, 10, 1),
    ('strategy-close-beside-its-stop', 'part-sold-elsewhere'): (
        (('MKT', 'SELL', 60.0, 'orb_audit'), ('MKT', 'SELL', 40.0, 'orb_audit')),
        'stop-cancelled', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok', 'replaced'), 3.0, 10, 1),
    ('protective-stop', 'bought-old-size-first'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.4, 2, 0),
    ('protective-stop', 'sold-old-size-first'): (
        (),
        'no-stop', (),
        ('never-sent', 'does-not-reduce'), 0.4, 2, 0),
    ('protective-stop', 'part-sold-old-size-first'): (
        (),
        'no-stop', (),
        ('never-sent',), 0.4, 2, 0),
    ('protective-stop', 'bought-ahead'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0),
    ('protective-stop', 'sold-ahead'): (
        (),
        'no-stop', (),
        ('never-sent', 'does-not-reduce'), 0.0, 2, 0),
    ('protective-stop', 'part-sold-ahead'): (
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 2, 0),
    ('protective-stop', 'sold-never-later'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0),
    ('protective-stop', 'part-sold-elsewhere-reported'): (
        (),
        'no-stop', (),
        ('never-sent',), 3.0, 2, 0),
    ('protective-stop', 'part-sold-elsewhere'): (
        (),
        'no-stop', (),
        ('never-sent',), 3.0, 2, 0),
    ('emergency-close', 'bought-old-size-first'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.4, 4, 0),
    ('emergency-close', 'sold-old-size-first'): (
        (),
        'no-stop', (),
        ('never-sent', 'no-inventory'), 0.4, 1, 0),
    ('emergency-close', 'part-sold-old-size-first'): (
        (('MKT', 'SELL', 50.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 50.0),),
        ('ok',), 0.4, 4, 0),
    ('emergency-close', 'bought-ahead'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('emergency-close', 'sold-ahead'): (
        (),
        'no-stop', (),
        ('never-sent', 'no-inventory'), 0.0, 1, 0),
    ('emergency-close', 'part-sold-ahead'): (
        (('MKT', 'SELL', 50.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 50.0),),
        ('ok',), 0.0, 4, 0),
    ('emergency-close', 'sold-never-later'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('emergency-close', 'part-sold-elsewhere-reported'): (
        (('MKT', 'SELL', 60.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 60.0),),
        ('ok',), 3.0, 4, 0),
    ('emergency-close', 'part-sold-elsewhere'): (
        (('MKT', 'SELL', 60.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 60.0),),
        ('ok',), 3.0, 4, 0),
    ('cover-of-a-short', 'bought-old-size-first'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.4, 5, 0),
    ('cover-of-a-short', 'sold-old-size-first'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.4, 5, 1),
    ('cover-of-a-short', 'part-sold-old-size-first'): (
        (('MKT', 'BUY', 50.0, 'manual'), ('MKT', 'BUY', 50.0, 'manual')),
        'no-stop', (('MKT', 'BUY', 50.0), ('MKT', 'BUY', 50.0)),
        ('ok',), 0.4, 6, 1),
    ('cover-of-a-short', 'bought-ahead'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('cover-of-a-short', 'sold-ahead'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 1),
    ('cover-of-a-short', 'part-sold-ahead'): (
        (('MKT', 'BUY', 50.0, 'manual'), ('MKT', 'BUY', 50.0, 'manual')),
        'no-stop', (('MKT', 'BUY', 50.0), ('MKT', 'BUY', 50.0)),
        ('ok',), 0.0, 5, 1),
    ('cover-of-a-short', 'sold-never-later'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0),
    ('cover-of-a-short', 'part-sold-elsewhere-reported'): (
        (('MKT', 'BUY', 40.0, 'manual'), ('MKT', 'BUY', 60.0, 'manual')),
        'no-stop', (('MKT', 'BUY', 40.0), ('MKT', 'BUY', 60.0)),
        ('ok',), 3.0, 6, 1),
    ('cover-of-a-short', 'part-sold-elsewhere'): (
        (('MKT', 'BUY', 40.0, 'manual'), ('MKT', 'BUY', 60.0, 'manual')),
        'no-stop', (('MKT', 'BUY', 40.0), ('MKT', 'BUY', 60.0)),
        ('ok',), 3.0, 6, 1),
    ('plain-close', 'entry-and-its-leg-reported'): (
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 40.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok', 'replaced'), 0.0, 8, 1),
    ('plain-close', 'entry-and-its-leg'): (
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 40.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok', 'replaced'), 1.25, 9, 1),
    ('reduce-only-close', 'entry-and-its-leg-reported'): (
        (('MKT', 'SELL', 60.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 60.0),),
        ('ok', 'partial', 'replaced'), 0.0, 6, 0),
    ('reduce-only-close', 'entry-and-its-leg'): (
        (('MKT', 'SELL', 60.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 60.0),),
        ('ok', 'partial', 'replaced'), 1.25, 6, 0),
    ('partial-close-at-a-limit', 'entry-and-its-leg-reported'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'stop-cancelled', (('LMT', 'SELL', 40.0),),
        ('ok', 'replaced'), 0.0, 7, 0),
    ('partial-close-at-a-limit', 'entry-and-its-leg'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'stop-cancelled', (('LMT', 'SELL', 40.0),),
        ('ok', 'replaced'), 1.25, 8, 0),
    ('close-beside-own-stop', 'entry-and-its-leg-reported'): (
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 40.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok', 'replaced'), 0.0, 8, 1),
    ('close-beside-own-stop', 'entry-and-its-leg'): (
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 40.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok', 'replaced'), 1.25, 9, 1),
    ('through-zero', 'entry-and-its-leg-reported'): (
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 70.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 60.0), ('MKT', 'SELL', 70.0)),
        ('ok', 'replaced'), 0.0, 8, 1),
    ('through-zero', 'entry-and-its-leg'): (
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 70.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 60.0), ('MKT', 'SELL', 70.0)),
        ('ok', 'replaced'), 1.25, 9, 1),
    ('strategy-close-beside-its-stop', 'entry-and-its-leg-reported'): (
        (('MKT', 'SELL', 60.0, 'orb_audit'), ('MKT', 'SELL', 40.0, 'orb_audit')),
        'stop-cancelled', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok', 'replaced'), 0.0, 9, 1),
    ('strategy-close-beside-its-stop', 'entry-and-its-leg'): (
        (('MKT', 'SELL', 60.0, 'orb_audit'), ('MKT', 'SELL', 40.0, 'orb_audit')),
        'stop-cancelled', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok', 'replaced'), 1.25, 10, 1),
    ('protective-stop', 'entry-and-its-leg-reported'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent',), 0.0, 2, 0),
    ('protective-stop', 'entry-and-its-leg'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent',), 1.25, 2, 0),
    ('emergency-close', 'entry-and-its-leg-reported'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'deferred'), 0.0, 5, 0),
    ('emergency-close', 'entry-and-its-leg'): (
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'deferred'), 1.25, 5, 0),
    ('cover-of-a-short', 'entry-and-its-leg-reported'): (
        (('MKT', 'BUY', 60.0, 'manual'), ('MKT', 'BUY', 40.0, 'manual')),
        'stop-cancelled', (('MKT', 'BUY', 40.0), ('MKT', 'BUY', 60.0)),
        ('ok', 'replaced'), 0.0, 8, 1),
    ('cover-of-a-short', 'entry-and-its-leg'): (
        (('MKT', 'BUY', 60.0, 'manual'), ('MKT', 'BUY', 40.0, 'manual')),
        'stop-cancelled', (('MKT', 'BUY', 40.0), ('MKT', 'BUY', 60.0)),
        ('ok', 'replaced'), 1.25, 9, 1),
    ('plain-close', 'entry-and-its-leg-both-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 2.8, 8, 0),
    ('reduce-only-close', 'entry-and-its-leg-both-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 2.8, 6, 0),
    ('partial-close-at-a-limit', 'entry-and-its-leg-both-never'): (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'stop-working', (('LMT', 'SELL', 40.0), ('STP', 'SELL', 100.0)),
        ('ok',), 2.8, 6, 0),
    ('close-beside-own-stop', 'entry-and-its-leg-both-never'): (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 2.8, 8, 0),
    ('through-zero', 'entry-and-its-leg-both-never'): (
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok', 'replaced'), 2.8, 9, 1),
    ('strategy-close-beside-its-stop', 'entry-and-its-leg-both-never'): (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 2.8, 8, 0),
    ('protective-stop', 'entry-and-its-leg-both-never'): (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('ok', 'replaced'), 2.8, 5, 0),
    ('emergency-close', 'entry-and-its-leg-both-never'): (
        (('MKT', 'SELL', 40.0, 'orb_audit'),),
        'stop-working', (('MKT', 'SELL', 40.0), ('STP', 'SELL', 100.0)),
        ('ok',), 2.8, 6, 0),
    ('cover-of-a-short', 'entry-and-its-leg-both-never'): (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'BUY', 100.0),),
        ('ok', 'replaced'), 2.8, 8, 0),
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
    # --- revision R2: the gateway's message orders, and what the own fills cannot explain
    ('plain-close', 'bought-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('plain-close', 'sold-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('plain-close', 'part-sold-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'TRUE'),
    ('plain-close', 'part-sold-elsewhere'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'TRUE'),
    ('reduce-only-close', 'bought-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0), 'WAIT'),
    ('reduce-only-close', 'sold-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0), 'TRUE'),
    ('reduce-only-close', 'part-sold-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0), 'TRUE'),
    ('reduce-only-close', 'part-sold-elsewhere'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 3, 0), 'TRUE'),
    ('partial-close-at-a-limit', 'bought-old-size-first'): ((
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('partial-close-at-a-limit', 'sold-old-size-first'): ((
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('partial-close-at-a-limit', 'part-sold-old-size-first'): ((
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('partial-close-at-a-limit', 'part-sold-elsewhere'): ((
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('close-beside-own-stop', 'bought-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'TRUE'),
    ('close-beside-own-stop', 'sold-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('close-beside-own-stop', 'part-sold-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'TRUE'),
    ('close-beside-own-stop', 'part-sold-elsewhere'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'TRUE'),
    ('through-zero', 'bought-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 1), 'TRUE'),
    ('through-zero', 'sold-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 1), 'TRUE'),
    ('through-zero', 'part-sold-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 1), 'TRUE'),
    ('through-zero', 'part-sold-elsewhere'): ((
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 1), 'TRUE'),
    ('strategy-close-beside-its-stop', 'bought-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'TRUE'),
    ('strategy-close-beside-its-stop', 'sold-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-filled', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('strategy-close-beside-its-stop', 'part-sold-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'TRUE'),
    ('strategy-close-beside-its-stop', 'part-sold-elsewhere'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0), 'TRUE'),
    ('protective-stop', 'bought-old-size-first'): ((
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0), 'WAIT'),
    ('protective-stop', 'sold-old-size-first'): ((
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0), 'TRUE'),
    ('protective-stop', 'part-sold-old-size-first'): ((
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0), 'TRUE'),
    ('protective-stop', 'part-sold-elsewhere'): ((
        (('STP', 'SELL', 100.0, 'proposal'),),
        'no-stop', (('STP', 'SELL', 100.0),),
        ('ok',), 0.0, 2, 0), 'TRUE'),
    ('emergency-close', 'bought-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('emergency-close', 'sold-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'TRUE'),
    ('emergency-close', 'part-sold-old-size-first'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'TRUE'),
    ('emergency-close', 'part-sold-elsewhere'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 100.0),),
        ('ok',), 0.0, 4, 0), 'TRUE'),
    ('cover-of-a-short', 'bought-old-size-first'): ((
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('cover-of-a-short', 'sold-old-size-first'): ((
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('cover-of-a-short', 'part-sold-old-size-first'): ((
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0), 'TRUE'),
    ('cover-of-a-short', 'part-sold-elsewhere'): ((
        (('MKT', 'BUY', 100.0, 'manual'),),
        'no-stop', (('MKT', 'BUY', 100.0),),
        ('ok',), 0.0, 4, 0), 'TRUE'),
    ('plain-close', 'part-sold-elsewhere-reported'): ((
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 40.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok',), 0.0, 5, 1), 'WAIT'),
    ('plain-close', 'entry-and-its-leg'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 4, 1), 'TRUE'),
    ('reduce-only-close', 'part-sold-elsewhere-reported'): ((
        (('MKT', 'SELL', 60.0, 'manual'),),
        'no-stop', (('MKT', 'SELL', 60.0),),
        ('ok', 'partial'), 0.0, 3, 0), 'WAIT'),
    ('reduce-only-close', 'entry-and-its-leg'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent',), 0.0, 2, 0), 'TRUE'),
    ('partial-close-at-a-limit', 'part-sold-elsewhere-reported'): ((
        (('LMT', 'SELL', 40.0, 'manual'),),
        'no-stop', (('LMT', 'SELL', 40.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('partial-close-at-a-limit', 'entry-and-its-leg'): ((
        (('LMT', 'SELL', 40.0, 'manual'),),
        'stop-working', (('LMT', 'SELL', 40.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 4, 1), 'TRUE'),
    ('close-beside-own-stop', 'part-sold-elsewhere-reported'): ((
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 40.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok', 'replaced'), 0.0, 8, 1), 'WAIT'),
    ('close-beside-own-stop', 'entry-and-its-leg'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 4, 1), 'TRUE'),
    ('through-zero', 'part-sold-elsewhere-reported'): ((
        (('MKT', 'SELL', 60.0, 'manual'), ('MKT', 'SELL', 70.0, 'manual')),
        'no-stop', (('MKT', 'SELL', 60.0), ('MKT', 'SELL', 70.0)),
        ('ok',), 0.0, 5, 1), 'WAIT'),
    ('through-zero', 'entry-and-its-leg'): ((
        (('MKT', 'SELL', 130.0, 'manual'),),
        'stop-working', (('MKT', 'SELL', 130.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 4, 1), 'TRUE'),
    ('strategy-close-beside-its-stop', 'part-sold-elsewhere-reported'): ((
        (('MKT', 'SELL', 60.0, 'orb_audit'), ('MKT', 'SELL', 40.0, 'orb_audit')),
        'stop-cancelled', (('MKT', 'SELL', 40.0), ('MKT', 'SELL', 60.0)),
        ('ok', 'replaced'), 0.0, 9, 1), 'WAIT'),
    ('strategy-close-beside-its-stop', 'entry-and-its-leg'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 4, 1), 'TRUE'),
    ('protective-stop', 'part-sold-elsewhere-reported'): ((
        (),
        'no-stop', (),
        ('never-sent',), 0.0, 2, 0), 'WAIT'),
    ('protective-stop', 'entry-and-its-leg'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'does-not-reduce'), 0.0, 2, 0), 'TRUE'),
    ('emergency-close', 'part-sold-elsewhere-reported'): ((
        (('MKT', 'SELL', 60.0, 'orb_audit'),),
        'no-stop', (('MKT', 'SELL', 60.0),),
        ('ok',), 0.0, 4, 0), 'WAIT'),
    ('emergency-close', 'entry-and-its-leg'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'no-inventory'), 0.0, 1, 0), 'TRUE'),
    ('cover-of-a-short', 'part-sold-elsewhere-reported'): ((
        (('MKT', 'BUY', 40.0, 'manual'), ('MKT', 'BUY', 60.0, 'manual')),
        'no-stop', (('MKT', 'BUY', 40.0), ('MKT', 'BUY', 60.0)),
        ('ok',), 0.0, 5, 1), 'WAIT'),
    ('cover-of-a-short', 'entry-and-its-leg'): ((
        (('MKT', 'BUY', 100.0, 'manual'),),
        'stop-working', (('MKT', 'BUY', 100.0), ('STP', 'BUY', 100.0)),
        ('ok',), 0.0, 4, 1), 'TRUE'),
    ('plain-close', 'entry-and-its-leg-both-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 4, 1), 'LATER'),
    ('reduce-only-close', 'entry-and-its-leg-both-never'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent',), 0.0, 2, 0), 'LATER'),
    ('partial-close-at-a-limit', 'entry-and-its-leg-both-never'): ((
        (('LMT', 'SELL', 40.0, 'manual'),),
        'stop-working', (('LMT', 'SELL', 40.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 4, 1), 'WAIT'),
    ('close-beside-own-stop', 'entry-and-its-leg-both-never'): ((
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 4, 1), 'LATER'),
    ('through-zero', 'entry-and-its-leg-both-never'): ((
        (('MKT', 'SELL', 130.0, 'manual'),),
        'stop-working', (('MKT', 'SELL', 130.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 4, 1), 'LATER'),
    ('strategy-close-beside-its-stop', 'entry-and-its-leg-both-never'): ((
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-working', (('MKT', 'SELL', 100.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 4, 1), 'LATER'),
    ('protective-stop', 'entry-and-its-leg-both-never'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'does-not-reduce'), 0.0, 2, 0), 'LATER'),
    ('emergency-close', 'entry-and-its-leg-both-never'): ((
        (),
        'stop-working', (('STP', 'SELL', 100.0),),
        ('never-sent', 'no-inventory'), 0.0, 1, 0), 'LATER'),
    ('cover-of-a-short', 'entry-and-its-leg-both-never'): ((
        (('MKT', 'BUY', 100.0, 'manual'),),
        'stop-working', (('MKT', 'BUY', 100.0), ('STP', 'BUY', 100.0)),
        ('ok',), 0.0, 4, 1), 'LATER'),
}

# The second recording behind the rule ONE FILL BEHIND: what the base does for the SAME REQUEST
# asked at the moment the wait of ``entry-and-its-leg-both-never`` ends - 2.8 s later than in
# the picture, 3.0 s after the leg's fill: 100 told, 60 held, the leg's rest working. Recorded
# on the published tree, 1a9a55c5 (``MMR_W1_DIFFERENTIAL=record``), with the request asked a
# second earlier (the bound was 2 s), and played again there at this instant on 2026-12-19: the
# base waits for nothing and the same cells hold. Played on the tree it runs on by
# ``test_the_same_request_asked_when_that_wait_ends``: this tree does exactly the same, to the
# read and the clock - the bound after the latest own fill is up, no state holds.
ASKED_WHEN_THE_WAIT_ENDS = {
    'plain-close': (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0),
    'reduce-only-close': (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 6, 0),
    'partial-close-at-a-limit': (
        (('LMT', 'SELL', 40.0, 'manual'),),
        'stop-working', (('LMT', 'SELL', 40.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 5, 0),
    'close-beside-own-stop': (
        (('MKT', 'SELL', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0),
    'through-zero': (
        (('MKT', 'SELL', 100.0, 'manual'), ('MKT', 'SELL', 30.0, 'manual')),
        'stop-cancelled', (('MKT', 'SELL', 30.0), ('MKT', 'SELL', 100.0)),
        ('ok', 'replaced'), 0.0, 8, 1),
    'strategy-close-beside-its-stop': (
        (('MKT', 'SELL', 100.0, 'orb_audit'),),
        'stop-cancelled', (('MKT', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0),
    'protective-stop': (
        (('STP', 'SELL', 100.0, 'proposal'),),
        'stop-cancelled', (('STP', 'SELL', 100.0),),
        ('ok', 'replaced'), 0.0, 5, 0),
    'emergency-close': (
        (('MKT', 'SELL', 40.0, 'orb_audit'),),
        'stop-working', (('MKT', 'SELL', 40.0), ('STP', 'SELL', 100.0)),
        ('ok',), 0.0, 6, 0),
    'cover-of-a-short': (
        (('MKT', 'BUY', 100.0, 'manual'),),
        'stop-cancelled', (('MKT', 'BUY', 100.0),),
        ('ok', 'replaced'), 0.0, 7, 0),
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


@pytest.mark.parametrize('name', list(EXITS))
def test_the_same_request_asked_when_that_wait_ends(tmp_path, monkeypatch, name):
    """The second recording behind the rule ONE FILL BEHIND, played on the tree this runs on.

    The picture ``entry-and-its-leg-both-never``, and the exit asked 2.8 s LATER than in it:
    3.5 s after the entry's fill, the moment at which the wait of the exit asked at 0.7 s
    ends. On the base (``MMR_W1_DIFFERENTIAL=base``, a worktree of the published tree) this
    is "what the base does for the request asked at the end of the wait", which the rule
    compares this tree's cell with. On this tree it is the same in every field, the reads and
    the clock included: the bound after the latest own fill is up, so no state holds and
    nothing is waited for."""
    picture = 'entry-and-its-leg-both-never'
    monkeypatch.setitem(ALSO, picture, dict(ALSO[picture], pause=ONE_FILL_BEHIND[picture]))
    seen = observe(tmp_path, name, picture)
    if os.environ.get('MMR_W1_DIFFERENTIAL') == 'record':
        print(f'\nRECORD {name!r}: {seen!r},')
        return
    assert seen == ASKED_WHEN_THE_WAIT_ENDS[name]


def _at_base(cell):
    return AT_BASE[cell][0] if cell in AT_BASE else SEEN[cell]


def test_the_bound_of_this_file_is_the_trees():
    """``BOUND`` is the Trader's own constant on the tree that has one; the base has none (it
    waits for nothing). And every clock of ``SEEN`` that is a wait run out is that bound: no
    cell took longer than it."""
    from trader.trading.trading_runtime import Trader

    trees = getattr(Trader, 'POSITION_PICTURE_WAIT_S', None)
    if os.environ.get('MMR_W1_DIFFERENTIAL') in ('base', 'record') and trees is None:
        return
    assert trees == BOUND == 3.0
    assert max(cell[4] for cell in SEEN.values()) == BOUND
    assert ALSO['sold-never-later']['pause'] > BOUND and ONE_FILL_BEHIND['entry-and-its-leg-both-never'] == 2.8


# the doors that read no position before the order lock: they do not look for a row without a size
NO_LOOK_FOR_A_ROW = ('reduce-only-close', 'protective-stop', 'emergency-close')


def test_the_two_trees_differ_only_as_the_owner_decided():
    """Every cell obeys one of six rules (the file's head): IN NO STATE the trees are the
    same; where the picture NEVER comes the cell is the base's, 3.0 s later; where it arrives
    BEHIND by 0.4 s the cell is the base's cell IN THE PICTURE THAT IS CURRENT, 0.4 s later;
    where the size told is not the size the own fill explains (UNEXPLAINED) the cell is the
    base's cell in the picture that is current, 3.0 s later - the bound after the fill; where
    own fills went opposite ways and are reported ONE BY ONE it is the base's cell in the
    picture that is current, at the report that carries both; and where the report of the
    first is told and the report that carries both never comes (ONE FILL BEHIND) it is the
    base's cell for the same request ASKED AT THE MOMENT THE WAIT ENDS - the bound after the
    latest own fill - which in eight of the nine is not the base's cell at the same instant,
    and in none of them the cell of the picture that is current."""
    assert set(SEEN) == set(_cells()) and set(AT_BASE) <= set(SEEN)
    assert set(ASKED_WHEN_THE_WAIT_ENDS) == set(EXITS)
    for cell in _cells():
        (name, picture), here, base = cell, SEEN[cell], _at_base(cell)
        if picture in IN_NO_STATE or (picture.startswith('no-size') and name in NO_LOOK_FOR_A_ROW):
            assert cell not in AT_BASE, cell                    # the same, to the read and the clock
        elif picture in ONE_FILL_BEHIND:
            then = ASKED_WHEN_THE_WAIT_ENDS[name]
            assert here[:4] == then[:4], cell                   # the base's cell, asked when the wait ends ...
            # ... which is the bound after the LATEST own fill: 2.8 s after the exit was asked
            assert here[4] == pytest.approx(ONE_FILL_BEHIND[picture] + then[4]) and base[4] == 0.0, cell
            # not the true picture's cell, in any of the nine: the wait ended one fill behind
            assert here[:4] != _at_base((name, 'entry-and-its-leg-reported'))[:4], cell
            # and the base asked at the SAME instant is the base of the reports one by one: it
            # judged on the flat picture from before the entry, whatever was told afterwards
            assert base == _at_base((name, 'entry-and-its-leg')), cell
            assert AT_BASE[cell][1] == ('WAIT' if here[:4] == base[:4] else 'LATER'), cell
            # eight of the nine differ from it; the partial close at a limit is the same order
            assert (AT_BASE[cell][1] == 'WAIT') == (name == 'partial-close-at-a-limit'), cell
        elif picture.endswith('never'):
            assert here[:4] == base[:4] and (here[4], base[4]) == (BOUND, 0.0), cell
            assert AT_BASE[cell][1] == 'WAIT', cell
        elif picture in UNEXPLAINED:
            current = _at_base((name, CURRENT_OF[picture]))
            assert here[:4] == current[:4], cell                # the base's cell, the picture current ...
            # ... when the bound after the fill is up - whichever way the trade made elsewhere
            # went, and whether one report carried it with the fill or a message of its own
            assert here[4] == pytest.approx(BOUND + current[4]) and base[4] == 0.0, cell
            assert AT_BASE[cell][1] == ('WAIT' if here[:4] == base[:4] else 'TRUE'), cell
        elif picture in ONE_BY_ONE:
            current = _at_base((name, CURRENT_OF[picture]))
            assert here[:4] == current[:4], cell                # the base's cell, the picture current ...
            # ... at the report that carries BOTH fills, not at the report of the entry alone
            assert here[4] == pytest.approx(ONE_BY_ONE[picture] + current[4]) and base[4] == 0.0, cell
            assert AT_BASE[cell][1] == ('WAIT' if here[:4] == base[:4] else 'TRUE'), cell
        else:
            current = _at_base((name, CURRENT_OF[picture]))
            assert here[:4] == current[:4], cell                # the base's cell, the picture current ...
            assert here[4] == pytest.approx(LAG + current[4]) and base[4] == 0.0, cell     # ... 0.4 s later
            assert AT_BASE[cell][1] == ('WAIT' if here[:4] == base[:4] else 'TRUE'), cell
    # an exit asked inside a set-up, of a holding the connection has listed, is not delayed
    for name in EXITS:
        for picture in ('listed-unread-behind', 'listed-unread-never'):
            assert SEEN[(name, picture)][4] == 0.0 and SEEN[(name, picture)][0] != ()
    for name in EXITS:
        # a message that repeats the old size, 16 ms after the fill, changes nothing: the cell is
        # the cell of the same fill with its report 0.4 s behind
        for fill in ('bought', 'sold', 'part-sold'):
            assert SEEN[(name, f'{fill}-old-size-first')] == SEEN[(name, f'{fill}-behind')], (name, fill)
            # a report that arrived BEFORE the fill's own status: the cell of the fill reported at once
            assert SEEN[(name, f'{fill}-ahead')] == SEEN[(name, f'{fill}-reported')], (name, fill)
        # a fill older than the bound: nothing is waited for, and the cell is the base's
        assert SEEN[(name, 'sold-never-later')][4] == 0.0
        assert SEEN[(name, 'sold-never-later')][:4] == SEEN[(name, 'sold-never')][:4]


def _quantity(cell_value):
    return sum(row[2] for row in cell_value[0])


def test_where_this_tree_sends_less_than_the_base_or_cancels_a_stop_the_base_kept():
    """The cells an owner of exits will ask about, by name - none is hidden in a class.

    LESS THAN THE BASE SENT. Where the position is GONE (nothing held, 100 told): the base's
    order would have opened the other side. Where it was HALVED (50 held, 100 told): the order
    is sized to what is held - and a protective stop for 100 is refused whole, as it is on the
    base when the report has arrived. These are orders of a position that IS held.

    A STOP THE BASE KEPT IS CANCELLED in three kinds of cell. Where the base refused the close
    beside it (the row stated no size; the positions were unread) and this tree sends that
    close, which displaces the caller's own stop and names it, as the same close does in the
    current picture. And where the base judged the exit on the FLAT picture from before an
    entry whose leg had since traded part of it (the entry and its leg, the reports one by
    one): the base took the close for an opening, or sent nothing, and left the leg's working
    rest beside it; this tree judges it on the 60 that are held, and the close displaces the
    caller's own stop and names it - exactly the base's cell once both reports are in.

    And, the third kind, where MORE THAN IS HELD is sent as well, in one picture: the same entry
    and leg where the report that carries both never comes (``entry-and-its-leg-both-never``).
    The wait ends by the bound with 100 told and 60 held, and the order is judged on the 100:
    seven of the nine send more than the 60 held and displace the leg's working rest (a
    protective stop for 100 takes its place); the other two send 40 and leave it working.
    Each is the base's own cell for the same request asked when the wait ends - what the base
    does today for an order asked at that moment."""
    less = {cell for cell in SEEN if _quantity(SEEN[cell]) < _quantity(_at_base(cell))}
    # the position is GONE, by a report 0.4 s behind - with or without a message that repeats
    # the old size before it
    gone_pictures = ('sold-behind', 'sold-old-size-first')
    gone = {cell for cell in less if cell[1] in gone_pictures}
    halved = less - gone
    assert gone == {(name, picture) for name in NO_LOOK_FOR_A_ROW for picture in gone_pictures}
    # the position was HALVED (50 held, 100 told) - or halved while 10 were bought elsewhere
    # (60 held, 100 told; the wait then ends with the bound after the fill)
    held_now = {'part-sold-behind': 50.0, 'part-sold-old-size-first': 50.0, 'part-sold-elsewhere': 60.0}
    assert {picture for _name, picture in halved} == set(held_now)
    assert halved == {(name, picture) for name in NO_LOOK_FOR_A_ROW for picture in held_now}
    for picture, held in held_now.items():
        assert _quantity(SEEN[('reduce-only-close', picture)]) == held
        assert _quantity(SEEN[('emergency-close', picture)]) == held
        refused = SEEN[('protective-stop', picture)]
        assert refused[0] == () and 'never-sent' in refused[3]
        assert _at_base(('protective-stop', picture))[0] == (('STP', 'SELL', 100.0, OPERATOR),)
        assert refused[:4] == _at_base(('protective-stop', CURRENT_OF[picture]))[:4]   # the base, picture current
    for cell in gone:
        assert SEEN[cell][0] == () and 'never-sent' in SEEN[cell][3], cell

    stop_lost = {cell for cell in SEEN
                 if _at_base(cell)[1] == 'stop-working' and SEEN[cell][1] != 'stop-working'}
    refused_at_base = {(name, picture) for name in ('close-beside-own-stop', 'strategy-close-beside-its-stop')
                       for picture in ('no-size-behind', 'unread-behind')}
    judged_flat_at_base = {(name, 'entry-and-its-leg') for name in EXITS
                           if name not in ('protective-stop', 'emergency-close')}
    one_fill_behind, held_then = 'entry-and-its-leg-both-never', 60.0
    judged_one_fill_behind = {(name, one_fill_behind) for name in (
        'plain-close', 'reduce-only-close', 'close-beside-own-stop', 'through-zero',
        'strategy-close-beside-its-stop', 'protective-stop', 'cover-of-a-short')}
    assert stop_lost == refused_at_base | judged_flat_at_base | judged_one_fill_behind
    for cell in refused_at_base:
        base = _at_base(cell)
        assert base[0] == () and 'never-sent' in base[3]        # the base refused the close ...
        assert SEEN[cell][:4] == SEEN[(cell[0], 'current')][:4], cell    # ... which is the current picture's
    for cell in judged_flat_at_base:
        base, here = _at_base(cell), SEEN[cell]
        # the base: nothing sent (it may only reduce, and nothing was told), or ONE order sized
        # on a flat account - with the leg's rest left working beside it
        assert len(base[0]) <= 1 and ('STP', 'SELL' if cell[0] != 'cover-of-a-short' else 'BUY', 100.0) in base[2], cell
        # this tree: the base's own cell once both reports are in - the stop displaced by the
        # caller's exit and named in the reply
        assert here[:4] == _at_base((cell[0], 'entry-and-its-leg-reported'))[:4] and 'replaced' in here[3], cell
        assert (cell[0], 'entry-and-its-leg-reported') not in AT_BASE, cell
    # the two doors of another owner or of no exit leave that stop alone on both trees
    for name in ('protective-stop', 'emergency-close'):
        assert SEEN[(name, 'entry-and-its-leg')][1] == _at_base((name, 'entry-and-its-leg'))[1] == 'stop-working'
        assert SEEN[(name, 'entry-and-its-leg')][0] == ()

    # The wait that ended by its bound ONE FILL BEHIND (100 told, 60 held): the cells that send
    # more than is held are the cells that cancel the stop the base kept, seven of the nine.
    assert {cell for cell in SEEN
            if cell[1] == one_fill_behind and _quantity(SEEN[cell]) > held_then} == judged_one_fill_behind
    for cell in judged_one_fill_behind:
        base, here = _at_base(cell), SEEN[cell]
        # the base, asked at the same instant, on the flat picture: nothing sent, or ONE order
        # taken for an opening - and the leg's rest left working
        assert len(base[0]) <= 1 and base[1] == 'stop-working', cell
        # this tree: the caller's own stop displaced and named, by an order for more than is
        # held - the base's own cell for the same request asked when the wait ends
        assert here[1] == 'stop-cancelled' and 'replaced' in here[3], cell
        assert here[:4] == ASKED_WHEN_THE_WAIT_ENDS[cell[0]][:4], cell
    # 100 against the 60 held: the five closes; the exit part of the order through zero (and 30
    # more as a gated opening); a protective stop for 100 in place of the leg's rest of 60
    for name in ('plain-close', 'reduce-only-close', 'close-beside-own-stop',
                 'strategy-close-beside-its-stop', 'cover-of-a-short'):
        assert [row[2] for row in SEEN[(name, one_fill_behind)][0]] == [100.0], name
    assert [row[2] for row in SEEN[('through-zero', one_fill_behind)][0]] == [100.0, 30.0]
    assert SEEN[('protective-stop', one_fill_behind)][0] == (('STP', 'SELL', 100.0, OPERATOR),)
    assert _at_base(('protective-stop', one_fill_behind))[0] == ()      # the base refused it
    assert _at_base(('reduce-only-close', one_fill_behind))[0] == ()    # ... and this close
    # the other two: no more than is held, and the leg's rest left working beside the order
    # (the base, asked at the same instant, left it working too)
    for name in ('partial-close-at-a-limit', 'emergency-close'):
        here = SEEN[(name, one_fill_behind)]
        assert _quantity(here) == 40.0 <= held_then and here[1] == 'stop-working', name
        assert _at_base((name, one_fill_behind))[1] == 'stop-working', name
        assert here[:4] == ASKED_WHEN_THE_WAIT_ENDS[name][:4], name


# The stated limit: [(instrument, side, quantity, seconds after the exit was asked)] as sent.
ASKED_DURING_THE_WAIT = [('OTHER', 'BUY', 10.0, 0.3), ('AUDIT', 'SELL', 100.0, 6.3)]
ASKED_DURING_THE_WAIT_AT_BASE = [('AUDIT', 'SELL', 100.0, 0.0), ('OTHER', 'BUY', 10.0, 0.3)]


def test_an_order_asked_during_the_wait_is_served_first(tmp_path):
    """A LIMIT of waiting before the order lock, pinned as found, and accepted by the owner on
    2026-12-18 ("Accept it").

    AUDIT's position report is 0.5 s behind an own fill; a close SELL 100 AUDIT is asked at 0.
    An opening BUY 10 OTHER is asked at 0.3 s - no state holds for OTHER, so it takes the
    order lock at once - and the broker stays silent about it, so its placement keeps the lock
    for the verdict wait (6 s on this stack; 8 s in production, and a placement's waits under
    the lock can add up to 25 s). The
    close's wait ends at 0.5 s and it queues for the lock like an order asked then: it is sent
    at 6.3 s. The base sent it at 0.0 s. More than the wait's own 3 s, and only with a second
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
