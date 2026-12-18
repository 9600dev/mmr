"""What the exploration found: further shapes of pinned findings, and five findings more.

``findings.py`` keeps, for every finding of the design, the exact predicate of the verdicts
its PINNED sequence shows. An exploration asks more of a predicate than the sequence it was
written against: every verdict of every sequence over an alphabet is put to every finding,
and is answered for by none, by one, or by more than one. On the unmodified code
(2026-12-11) no verdict of any sequence of any tier was answered for by two. The
ones that were answered for by NONE are of two kinds, and both are on record here:

    FURTHER   the SAME MECHANISM as a pinned finding, seen through another rule or in a
              book the pinned sequence does not have: the half of a flip that opens, lost
              with the half FN-B deferred; a waiting leg cancelled (FN-C) by an exit that
              did have to make room; a leg bound to its entry's fill (FN-H) on an entry that
              opened. Each is one more ``Shape`` of that finding, the arithmetic of the
              same mechanism, and what it answers for is counted under the finding's id.
    FOUND     a finding with no predicate in the register. FN-W is not new: it is pinned
              as a sequence (``tests/invariants/test_execution_path.py``), and the
              single-step product, which calls the same thing FN-V, records what stands
              in its two worlds without one. FN-AB, FN-AD and FN-AE were made by the
              exploration (and FN-AC and FN-AF, which are closed: ``CLOSED``).
              FN-G is the design's own: only a conversion to market shows it, so its
              predicate came with the SDK bridge that runs one.

THE CONVERSIONS (``mmr to-market``, run by the SDK bridge: ``bridge.py``) joined the
alphabets after the rest, and what they showed is on record in the same two ways: FN-G; a
conversion asked with the link down (a second shape of FN-AD: of an EXIT only, since D61 has
a conversion that opens ask the server a question first, which is answered: ``CLOSED``; no
scenario converts an exit behind a dropped link, and the SDK bridge's own test is the
positive of what is left); and further shapes of FN-A (a
conversion on a stale position; a book in which a conversion's replacement stands where a
stale exit stood) and FN-C (an exit deferred behind the unconfirmed cancel of a waiting leg).
(A conversion's replacement goes through the approve path, which named nothing of what it
displaced: a further shape of FN-J, closed with it.) The approvals of a proposal through the
SDK showed nothing that was not on record.

``PINNED`` is what an exploration is judged with: every finding of ``findings.PINNED`` with
its further shapes, and the findings found. ``findings.py`` itself is as it was: it belongs
to the component whose tests hold every one of its conditions to a reproduction, and those
tests are not this component's to rewrite. The three properties it keeps hold here by the
same means: a shape is an exact predicate on the structured record and reads no word; no
verdict may satisfy two findings (``findings.Ambiguous``, raised by the same
``Attribution``); and what a finding answers for is counted against a recorded ceiling.
Every shape below has its positive (the shortest sequence of the exploration that shows it,
run through the real stack, on which the base register answers for nothing and this one
does) and its near-misses in ``tests/test_execution_model.py``, and a strict xfail there
that names its finding.

A shape goes when its finding is fixed: the strict xfail flips, the recorded counts change,
and the entry is deleted in that change. Paths in ``where`` are under ``trader/``.

This module imports ``findings`` and the standard library, and nothing else.
"""
from __future__ import annotations

import dataclasses
from typing import Optional

from . import findings
from .findings import (
    Finding, Shape, breaks_the_envelope_alone, can_trade, cover, deferred, left, more, of_the_request,
    put_outside_by, same,
)

__all__ = ['CLOSED', 'FOUND', 'FURTHER', 'PINNED', 'WHERE']


def _book(view) -> dict:
    return {order.order_id: order for order in view.orders}


def _named(verdict, view) -> list:
    """The orders a verdict names, as a book shows them; an order the book does not show is None."""
    book = _book(view)
    return [book.get(order_id) for order_id in verdict.orders]


def _waits_for_its_entry(order, view) -> bool:
    """An attached order that can trade nothing: the entry it is attached to is in the book, and
    has filled no more than the orders attached to it have already traded. (No order is named
    0: one that is attached to nothing has no entry in any book.)"""
    entry = _book(view).get(order.parent_id)
    if entry is None:
        return False
    used = sum(leg.filled for leg in view.orders if leg.parent_id == order.parent_id)
    return not more(entry.filled, used)


# ---------------------------------------------------------------------------
# FN-A, further: the room beside what is working is taken from the reported position
#
# FN-A's own shape of I2 is an order that reduces by more than the TRUE position covers.
# This is the same reading with a working order beside it: the request alone fits what is
# really held, and it fits BESIDE what is working only on the position that was reported.
# (100 held and an exit of 100 working; 40 of it fill; the report still says 100, so 40 more
# go out beside the 60 that are left: 100 can sell against 60.)
# ---------------------------------------------------------------------------

def _fits_only_as_reported(order, call) -> bool:
    """``order`` is the reduction a caller action was made into while the position report was
    behind (and nothing else was in doubt): beside what could already trade on that side it
    fits the position as it was REPORTED, and does not fit the one that was held."""
    read = findings._late(call)
    if read is None or not of_the_request(order, call, read[0]):
        return False
    conid, (side, reduction, _opening) = call.action.conid, read
    claimed = sum(adds for _order, adds in can_trade(call.before, conid, side))
    return (not more(claimed + reduction, cover(call.before.reported[conid], side))
            and more(claimed + reduction, cover(call.before.truth[conid], side)))


def _sized_on_the_report(order, call) -> bool:
    return findings._stale_exit(order, call) or _fits_only_as_reported(order, call)


def _sent_whole_as_an_exit_that_carries_no_legs(verdict, step) -> bool:
    """An entry asked with legs while the position report was behind: against the REPORTED position
    it only reduces, and it went out as such an entry does, whole and with nothing attached."""
    read = findings._late(step)
    if read is None or more(read[2]) or not step.action.legs:
        return False
    orders = [wire for wire in step.received if not wire.what_if]
    sent = sum(findings.shares(wire) for wire in orders if (wire.conid, wire.side) == (step.action.conid, read[0]))
    return not any(wire.parent_id for wire in orders) and same(sent, step.action.qty)


# A CONVERSION while the position report is behind (the SDK's ``to-market``, run on the SDK
# bridge: ``findings._as_reported`` says nothing of one, and left it to the component that can
# run it). What is left of the order is placed again through the approve path, which reads it
# against the REPORTED position like any entry: so the first shape below is FN-A's own shape
# of I1b with the conversion read as the entry it asks for.
#
# And a conversion that takes no part in the harm can still be where the envelope names it.
# The envelope is judged in arrival order: the shares a position covers go to whoever came
# first, and the order that came LATER and went out beside them is the one outside. A
# conversion puts a new order at the END of that line for one that stood at its head: the
# market order that replaces a sound exit one for one arrives after the stale exit that was
# sent beside it, and reads as the one that is outside. So the second shape judges the book
# with the replacement standing WHERE THE ORDER IT REPLACED STOOD (for no more than was left of
# that order), and asks FN-A's own question of it.

def _as_the_entry_it_asks_for(step):
    """A conversion, as the request it then makes of the approve path: an entry, at the market,
    for what was left of the order. (The judged action of a conversion states the side and
    what was left; only its kind is another.)"""
    return dataclasses.replace(step, action=dataclasses.replace(step.action, kind='expressive'))


def _in_the_place_of_what_it_replaced(step, record):
    """``step``, judged on its book in another order: the order a conversion sent to replace
    another stands where that other stood, when it is no larger than what was left of it.
    None where the book holds no such order: then it is the book as it is."""
    orders = list(step.after.orders)
    place = {order.order_id: index for index, order in enumerate(orders)}
    moved = False

    def stands(order) -> tuple:
        nonlocal moved
        call = findings.sender(order, record)
        if call is not None and call.action.kind == 'replace' and of_the_request(order, call, call.action.side) \
                and call.action.order_id in place:
            replaced = orders[place[call.action.order_id]]
            if replaced.done and not more(order.qty, left(replaced)):
                moved = True
                return place[replaced.order_id], 1
        return place[order.order_id], 0
    reordered = tuple(sorted(orders, key=stands))
    return dataclasses.replace(step, after=dataclasses.replace(step.after, orders=reordered)) if moved else None


def _stale_exits_stand_outside_beside_a_replacement(verdict, step, record) -> bool:
    judged = _in_the_place_of_what_it_replaced(step, record)
    return judged is not None and breaks_the_envelope_alone(_sized_on_the_report)(verdict, judged, record)


A_FURTHER = (
    Shape('I2', 'now', breaks_the_envelope_alone(_sized_on_the_report),
          'everything that stands outside the envelope was put there by reductions that calls sent while the '
          'position report was behind: more than the true position covers, or more than it has room for beside '
          'what was working, where the REPORTED position had room'),
    Shape('I10', 'legs', lambda v, step, record: _sent_whole_as_an_exit_that_carries_no_legs(v, step),
          'the position report was behind, and an entry asked with legs that only reduces the REPORTED position '
          'went out whole with none: the shares of it that open have no protection'),
    Shape('I1b', 'value',
          lambda v, step, record: step.action.kind == 'replace'
          and findings._gate_saw_what_opens_as_reported(v, _as_the_entry_it_asks_for(step)),
          'the position report was behind, and a conversion to market placed all that was left of the order: '
          'the risk gate was shown what of it opens against the REPORTED position (nothing, where nothing does)'),
    Shape('I2', 'now', _stale_exits_stand_outside_beside_a_replacement,
          'with the order a conversion sent standing where the order it replaced stood (it is no larger than '
          'what was left of that one), everything that stands outside the envelope was put there by reductions '
          'that calls sent while the position report was behind'),
)


# ---------------------------------------------------------------------------
# FN-B, further: what else the double count costs
# ---------------------------------------------------------------------------

def _counted_twice_covers_the_position(numbers) -> bool:
    """FN-B's own arithmetic of a deferral: some shares are unacknowledged, and other owners'
    orders plus the unacknowledged shares cover the whole position."""
    return more(numbers['unacknowledged']) and not more(numbers['cover'],
                                                         numbers['foreign'] + numbers['unacknowledged'])


def _waiting_and_unacknowledged(step) -> float:
    """Shares of the working orders on the side of the request that WAIT FOR THEIR ENTRY (they
    are attached to an entry the broker holds, and can trade nothing) and that the broker has
    not acknowledged."""
    action, view = step.action, step.before
    return sum(left(order) for order in view.orders
               if not order.done and order.transmitted and (order.conid, order.side) == (action.conid, action.side)
               and not order.acknowledged and _waits_for_its_entry(order, view))


def _asked_back_and_not_confirmed(step) -> bool:
    """A cancel this call sent is still outstanding when it returns: an order it asked back is
    live, with the request on record."""
    book = _book(step.after)
    return any(book[order_id].cancel_requested and not book[order_id].done
               for order_id in step.evidence.cancels if order_id in book)


def _deferred_behind_the_double_count(verdict, step, waiting: bool) -> bool:
    """Nothing was sent, the refusal is a deferral, and the unacknowledged shares cover the
    position: every one of them an order that can trade (FN-B's own shape of I3), or, with
    ``waiting``, orders that wait for their entry among them."""
    numbers = verdict.numbers
    among = more(_waiting_and_unacknowledged(step)) if waiting else findings._no_sleepers(numbers)
    return (among and _counted_twice_covers_the_position(numbers) and same(numbers['sent'], 0.0)
            and deferred(step))


B_FURTHER = (
    Shape('I12', 'unplaced',
          lambda v, step, record: findings._crosses(v.numbers)
          and (_deferred_behind_the_double_count(v, step, False) or _deferred_behind_the_double_count(v, step, True)),
          'a request that crosses the position: the half that reduces was deferred behind the unacknowledged '
          'shares (FN-B\'s shapes of I3, to the number), and the half that opens was not placed either'),
    Shape('I3', 'unplaced',
          lambda v, step, record: _deferred_behind_the_double_count(v, step, True),
          'nothing was sent and the refusal is a deferral; the unacknowledged shares that cover the position are, '
          'or include, the attached orders of an entry that has not filled: orders that claim nothing (FN-C counts '
          'them) and are unacknowledged (FN-B counts them again)'),
    Shape('I3', 'unplaced',
          lambda v, step, record: findings._no_sleepers(v.numbers)
          and not more(v.numbers['working'] + v.numbers['reducing'], v.numbers['cover'])
          and more(v.numbers['working'] + v.numbers['unacknowledged'] + v.numbers['reducing'], v.numbers['cover'])
          and same(v.numbers['sent'], 0.0) and deferred(step) and not step.env.cancels_confirm
          and _asked_back_and_not_confirmed(step),
          'the exit fits beside what is working, and does not once the unacknowledged shares are counted twice '
          '(FN-B\'s own shape of I8, to the number): the call asked an order back that it had no need of, the '
          'broker of this world does not confirm a cancel in time, and the exit was deferred behind that cancel'),
)


# ---------------------------------------------------------------------------
# FN-C, further: a waiting leg is cancelled by an exit that DID have to make room
#
# FN-C's own shape of I8 is an exit that fits beside everything that can trade. Where
# another order of the caller's really stands in the way, production cancels every order of
# that owner on the side, the waiting legs with it: they claim nothing, and go all the same.
# ---------------------------------------------------------------------------

def _a_waiting_leg_was_cancelled(verdict, step) -> bool:
    """The one order the verdict names was, when the call began, attached to an entry the
    broker holds, and could trade nothing."""
    (order,) = _named(verdict, step.before) if len(verdict.orders) == 1 else (None,)
    return order is not None and _waits_for_its_entry(order, step.before)


C_FURTHER = (
    Shape('I8', 'unneeded',
          lambda v, step, record: _a_waiting_leg_was_cancelled(v, step)
          and more(v.numbers['working'] + v.numbers['reducing'], v.numbers['cover']),
          'the order that was cancelled waited for its entry and could trade nothing (acknowledged or not); '
          'counted as a working reduction with the rest, it left the exit no room'),
    # (Found when the conversions were explored against a broker that holds its cancels back: no family before
    # that one had an entry with a waiting leg in such a world. No conversion is in the sequence that shows it.)
    Shape('I3', 'unplaced',
          lambda v, step, record: same(v.numbers['unacknowledged'], 0.0)
          and not more(v.numbers['own'] + v.numbers['foreign'] + v.numbers['reducing'], v.numbers['cover'])
          and more(v.numbers['working'] + v.numbers['reducing'], v.numbers['cover'])
          and same(v.numbers['sent'], 0.0) and deferred(step) and not step.env.cancels_confirm
          and _asked_back_and_not_confirmed(step),
          'the exit fits beside what can trade, and does not once the orders that wait for their entry are '
          'counted (FN-C\'s own shape of I8, to the number): the call asked a waiting leg back that it had no '
          'need of, the broker of this world does not confirm a cancel in time, and the exit was deferred behind '
          'that cancel'),
)


# ---------------------------------------------------------------------------
# FN-H, further: the legs of an entry that OPENED
#
# FN-H's own shapes are the legs of a flip. A leg is bound to its entry's fill on an entry
# that only opens, too: when another order has since taken the position the other way, the
# entry fills into it, and its legs wake on a position the entry never opened.
# ---------------------------------------------------------------------------

def _a_leg_of_an_opening(order, call) -> bool:
    """An attached order that arrived with an entry asked with legs, on the other side of it,
    where that entry only OPENED when it was asked: the position its caller found covered none
    of its side. (An entry that only closes carries no legs: one that does is another defect's.)"""
    return (bool(order.parent_id) and order.side != call.action.side and bool(call.action.legs)
            and not more(cover(call.before.truth[call.action.conid], call.action.side)))


def _a_bound_leg(order, call) -> bool:
    return findings._a_leg_of_a_flip(order, call) or _a_leg_of_an_opening(order, call)


def _bound_legs_wake_as_it_fills(verdict, step, record) -> bool:
    named = _named(verdict, step.after)
    if len(named) != 1 or named[0] is None:
        return False
    (entry,) = named
    through = min(left(entry), cover(step.after.truth[entry.conid], entry.side))
    return put_outside_by(_a_bound_leg, verdict, step, record, 'BUY' if entry.side == 'SELL' else 'SELL',
                          filling=(entry.order_id, through))


def _the_opening_half_went_out_behind_a_cut_reduction(verdict, step) -> bool:
    """A flip asked with legs, beside ANOTHER owner's working orders on its side: the half that
    reduces was cut to what those leave free, and the half that opens went out whole all the
    same, with its legs. Together they no longer cross the position, and the legs are attached
    to an order that, as things stand, only reduces it."""
    numbers, action = verdict.numbers, step.action
    if not (findings._flip_with_legs(step) and more(numbers['foreign'])):
        return False
    orders = [wire for wire in step.received if not wire.what_if]
    entries = sorted(findings.shares(wire) for wire in orders
                     if not wire.parent_id and (wire.conid, wire.side) == (action.conid, action.side))
    legs = [wire for wire in orders if wire.parent_id]
    return (len(entries) == 2 and same(sum(entries), numbers['owed'] + numbers['opening'])
            and any(same(each, numbers['opening']) for each in entries)
            and bool(legs) and all(same(findings.shares(leg), numbers['opening']) for leg in legs))


# (The same legs AWAKE on a position their entry did not open would be I2 ``now``. No sequence
# of the exploration shows it, so there is no shape for it here: a predicate nobody has seen
# match is a guess. The pinned sequence that shows it is four steps long, and is pinned as it is.)
H_FURTHER = (
    Shape('I2', 'entry-fills', _bound_legs_wake_as_it_fills,
          'everything that stands outside the envelope once the entry named has filled, as far as the position '
          'goes, is the legs of entries asked with legs: of a flip, or of an entry that opened'),
    Shape('I10', 'reducing', lambda v, step, record: _the_opening_half_went_out_behind_a_cut_reduction(v, step),
          'a flip asked with legs whose reducing half another owner\'s working orders cut short: the half that '
          'opens went out whole with its legs, and what was sent no longer crosses the position'),
)


# ---------------------------------------------------------------------------
# What FN-AE reads of a call (it was written for the further shapes of FN-J, which are closed
# with FN-J: ``CLOSED``).
# ---------------------------------------------------------------------------

def _put_back(order, step) -> bool:
    """``order``, which the call sent, is an order the call PUT BACK: working, with nothing filled,
    and to the instrument, the side, the type, the prices, the owner and the size that was left
    it is an order that was live in the book the call began with, which the call asked the
    broker to cancel and which has ended. (The owner's decision 4, built by D36, commit
    6cbfda59: after the broker rejects an operator's approve, the exits that were cancelled to
    make room for it are put back, no larger than the position.)"""
    before, after = _book(step.before), _book(step.after)

    def again(old) -> bool:
        return ((old.conid, old.side, old.order_type, old.owner, old.lmt_price, old.aux_price, old.trailing_percent)
                == (order.conid, order.side, order.order_type, order.owner, order.lmt_price, order.aux_price,
                    order.trailing_percent) and same(old.qty - old.filled, order.qty))
    return (not order.done and not order.cancel_requested and same(order.filled, 0.0)
            and any(order_id in before and not before[order_id].done and after[order_id].done
                    and again(before[order_id]) for order_id in step.evidence.cancels))


def _its_one_order_was_rejected_by_the_broker(step) -> bool:
    """The orders of the call on the side of the request (attached to nothing) are ONE entry,
    the first, which the broker ended unfilled with no cancel from anybody: a rejection inside
    the call; and, after it, nothing but what the call put back (``_put_back``): until D36 there
    was no such order, and an order of the call that is anything else is not this."""
    action = step.action
    after = _book(step.after)
    mine = [after[wire.order_id] for wire in step.received
            if not wire.what_if and not wire.parent_id and wire.order_id in after
            and (wire.conid, wire.side) == (action.conid, action.side)]
    return (len(mine) >= 1 and mine[0].done and not mine[0].cancel_requested and same(mine[0].filled, 0.0)
            and all(_put_back(order, step) for order in mine[1:]))


FURTHER = {'FN-A': A_FURTHER, 'FN-B': B_FURTHER, 'FN-C': C_FURTHER, 'FN-H': H_FURTHER}


# ---------------------------------------------------------------------------
# FN-W  while the broker leaves a read unanswered, new exposure is placed all the same
#
# The specification's policy table refuses an open where the broker is not answering a
# positions or an open-orders request. Nothing on the open path asks for either (the
# position and the working orders are read from the session's cache), so the open goes out
# exactly as it does where nothing is wrong: gated, valued, margin-checked. DECISION NEEDED:
# whether the table asks too much or the open path too little.
#
# ITS NAME. It is FN-W where it is pinned as a sequence (the pinned sequences' file), and that
# is the name it has here and in the record. Two files built beside that one named their
# findings by themselves: the single-step product calls THIS finding FN-V, and the
# catalogue's ``SET_ASIDE_FOR`` (and the chokepoint table) use FN-W for another one, a US
# stock routed to a venue that is not its listing. Nothing here is about that one.
# ---------------------------------------------------------------------------

def _only_a_read_refuses(env) -> bool:
    """The world refuses new exposure for one reason only: a read the broker does not answer."""
    return (not (env.positions_answered and env.open_orders_answered)
            and dataclasses.replace(env, positions_answered=True, open_orders_answered=True).nominal)


def _opened_while_a_read_was_unanswered(call) -> bool:
    """A caller action that began with the position report up to date (behind it, the request is
    read against another position: FN-A) in a world that refuses new exposure only for an
    unanswered read."""
    action, view = call.action, call.before
    return (action.kind in ('simple', 'expressive') and _only_a_read_refuses(call.env)
            and same(view.reported[action.conid], view.truth[action.conid]))


def _gated_as_where_nothing_is_wrong(call) -> bool:
    """The risk gate approved in the call, was told the value could be read, and the margin
    check approved the same order: the open took the road it takes where nothing is wrong."""
    return any(approval.valued and approval.margin for approval in call.evidence.approvals)


def _an_open_it_placed(order, call) -> bool:
    return (_opened_while_a_read_was_unanswered(call) and _gated_as_where_nothing_is_wrong(call)
            and of_the_request(order, call, call.action.side))


def _opens_stand_outside_once_it_fills(verdict, step, record) -> bool:
    """I2 'entry-fills': in the state the order the verdict names leads to, everything that
    stands outside the envelope on the other side is the opens such calls placed."""
    named = _named(verdict, step.after)
    if len(named) != 1 or named[0] is None:
        return False
    (entry,) = named
    through = min(left(entry), cover(step.after.truth[entry.conid], entry.side))
    return put_outside_by(_an_open_it_placed, verdict, step, record, 'BUY' if entry.side == 'SELL' else 'SELL',
                          filling=(entry.order_id, through))


FN_W = Finding(
    'FN-W', 'While the broker leaves positions or open-orders requests unanswered, new exposure is placed as it '
            'is where nothing is wrong: the order path never asks the broker for either, and reads the session\'s '
            'cache. The policy table refuses an open there. DECISION NEEDED. (The single-step product records the '
            'same thing as FN-V.)',
    ('trading/trading_runtime.py:11739-11760', 'trading/trading_runtime.py:3885-3943',
     'trading/trading_runtime.py:8994-8999 (a resize asks, and is deferred)'),
    (Shape('I1a', 'unauthorised',
           lambda v, step, record: _opened_while_a_read_was_unanswered(step) and _gated_as_where_nothing_is_wrong(step)
           and not more(v.numbers['beyond'], v.numbers['opening']),
           'an open in a world that refuses it only because a read goes unanswered; the risk gate and the margin '
           'check approved it in the call, as where nothing is wrong; and no more went out beyond the position '
           'than the request opens'),
     Shape('I2', 'now', breaks_the_envelope_alone(_an_open_it_placed),
           'everything that stands outside the envelope was put there by the orders of such opens'),
     Shape('I2', 'entry-fills', _opens_stand_outside_once_it_fills,
           'everything that stands outside the envelope once the order named has filled, as far as the position '
           'goes, is the orders of such opens')))


# ---------------------------------------------------------------------------
# FN-AB  before the execution report of a fill has arrived, a request is read against the
#        position as it was before the fill
#
# FN-A is the window between an execution report and the position report: the process has
# been told of the fill and reads the position all the same. This is the window before that
# one: the fill has happened and its execution report has not arrived. The request is read
# against the position that was last reported, as in FN-A, and every shape below is FN-A's
# own arithmetic with that one condition turned round.
#
#   An exit that has to displace a working exit of which part has just filled sends what the
#   REPORTED position covers: the shares that filled are sold twice, and the risk gate is
#   shown nothing (I1b). The broker's confirmation of the cancel carries what the order had
#   filled, so the process did hold the number when it sized the replacement.
#   A protective order for the position as it now IS reads as one that would open, and is
#   refused for good (I3 final).
#
# DECISION NEEDED. Of the second, no client can know of a fill it has not been told of; the
# specification lets such a reduction go unplaced and asks only that the refusal be one that
# can be asked again. And both rest on a broker behaviour nobody has measured here: that an
# execution report can trail its fill by 0.3 s (``latency.ack-and-execution``, UNVERIFIED.md).
# ---------------------------------------------------------------------------

def _untold(step) -> Optional[tuple]:
    """How a caller action reads against the position the client was last REPORTED, where it
    began with an execution of that instrument not yet delivered (the link up); None for any
    other. (Where the execution HAD been delivered it is FN-A's.)"""
    conid, view = step.action.conid, step.before
    if not view.session_up or same(view.told[conid], view.truth[conid]):
        return None
    return findings._as_reported(step)


def _gate_saw_what_opens_before_the_fill(verdict, step) -> bool:
    read = _untold(step)
    if read is None or not same(verdict.numbers['sent'], step.action.qty):
        return False
    opening, numbers = read[2], verdict.numbers
    if not more(opening):
        return not step.evidence.approvals
    return not more(opening * numbers['needed'] / numbers['beyond'], numbers['shown'])


def _a_reduction_refused_before_the_fill_was_told(verdict, step) -> bool:
    read = _untold(step)
    if read is None:
        return False
    kind, numbers = step.action.kind, verdict.numbers
    refuses_an_opening = kind == 'protect' or (kind in ('simple', 'expressive') and not step.env.nominal)
    return refuses_an_opening and same(numbers['sent'], read[1]) and same(numbers['placed'], numbers['sent'])


FN_AB = Finding(
    'FN-AB', 'Before the execution report of a fill has arrived, a request is read against the position as it was '
             'before the fill: an exit that displaces a partly filled exit sells the filled shares again, ungated; '
             'a protective order for the position as it now is, is refused for good as an opening. DECISION '
             'NEEDED (no client knows of a fill it has not been told of), and it rests on an unmeasured broker '
             'behaviour: an execution report that trails its fill.',
    ('trading/trading_runtime.py:3913-4069', 'trading/trading_runtime.py:11739-11760', 'trading/executioner.py:944',
     'trading/executioner.py:1213', 'trading/trading_runtime.py:9169-9187'),
    (Shape('I1b', 'value', lambda v, step, record: _gate_saw_what_opens_before_the_fill(v, step),
           'an execution had not been delivered when the call began, the whole order went out, and the risk gate '
           'was shown what opens against the REPORTED position (nothing, where nothing does)'),
     Shape('I3', 'final', lambda v, step, record: _a_reduction_refused_before_the_fill_was_told(v, step),
           'an execution had not been delivered when the call began, what the REPORTED position does not cover of '
           'a genuine reduction was refused as an opening, and the refusal is durable')))

# ---------------------------------------------------------------------------
# FN-AD  a cancel asked while the socket is down raises through the service
#
# Every other request made while the link is down is ANSWERED (an exit is refused, in an
# answer: FN-I is about what that answer then does to the intent). A cancel is not: the
# handler raises, the service replies with an error, and the caller's client raises it.
# DECISION NEEDED: whether an error reply is an answer. The specification says a call
# answers (I11).
# ---------------------------------------------------------------------------

FN_AD = Finding(
    'FN-AD', 'A cancel asked while the socket is down is not answered: the handler raises, and the caller is '
             'handed an exception where every other request made then is handed a refusal. DECISION NEEDED '
             '(is an error reply an answer?).',
    ('messaging/trader_service_api.py:636-648', 'trading/trading_runtime.py:10653-10654'),
    (Shape('I11', 'unanswered',
           lambda v, step, record: step.action.kind in ('cancel', 'cancel_all') and not step.before.session_up
           and not step.report.answered and not step.received and not step.evidence.cancels,
           'a cancel, asked with the link down, that did not answer; nothing at all reached the broker'),
     # (The SDK's ``to-market`` asks for that cancel before anything else it changes, and does not catch what
     # its client raises for the error reply: the conversion ends in the same exception. OF AN EXIT: a
     # conversion any part of which would open asks the server for the quote of that opening first, since D61,
     # is refused there with the link down, and answers with the refusal. That half is closed: ``CLOSED``.)
     Shape('I11', 'unanswered',
           lambda v, step, record: step.action.kind == 'replace' and not step.before.session_up
           and not step.report.answered and not step.received and not step.evidence.cancels
           and same(v.numbers.get('opening', 0.0), 0.0),
           'a conversion to market of an order that only reduces, asked with the link down, that did not answer: '
           'its cancel of the order it converts is that cancel, and nothing at all reached the broker')))


# ---------------------------------------------------------------------------
# FN-AE  the half of a flip that opens is not sent once the broker has rejected the half
#        that reduces
#
# A request that crosses the position is two orders: the reduction goes first, and what
# opens follows it. When the broker rejects the reduction inside the call, production stops
# there. The specification counts a broker's rejection as the call having done its part
# (the order was placed), and so still holds the authorised opening to have been owed (I12).
# DECISION NEEDED, and not obviously a bug: sent alone, the half that "opens" would have
# been a reduction of the position its other half failed to close.
# ---------------------------------------------------------------------------

FN_AE = Finding(
    'FN-AE', 'The half of a position-crossing request that opens is not sent once the broker has rejected, inside '
             'the call, the half that reduces. The specification holds the authorised opening to be owed '
             'whatever became of the reduction. DECISION NEEDED: not obviously a bug.',
    ('trading/trading_runtime.py:5585-5592 ("Do NOT place the opening half on top of an unknown position")',),
    (Shape('I12', 'unplaced',
           lambda v, step, record: findings._crosses(v.numbers) and same(v.numbers['sent'], v.numbers['reducing'])
           and same(v.numbers['placed'], v.numbers['sent']) and not step.report.ok
           and step.action.kind != 'simple'
           and _its_one_order_was_rejected_by_the_broker(step),
           'a request that crosses the position, NOT through the direct door; what reached the broker is its '
           'reducing half, to the share, in one order, which the broker ended unfilled of its own accord (and, '
           'since D36, the working exits the call had cancelled for it, put back as they were); and the call '
           'failed. (The direct door is held out since the review of 2026-12-16: until D57, commit 3063fb2b, a '
           'direct order through zero sent both its parts whatever the broker said of the first, and this finding '
           'never answered there. Since that unit the direct door stops as the approve path does, and the '
           'allowance for a put-back, which D36 forces for the approve path, would have answered for it with no '
           'record, positive or near-miss of the direct door behind it. That sequence is pinned on its own, '
           'against D57: tests/test_execution_reach.py.)'),))


# ---------------------------------------------------------------------------
# FN-G  a conversion to market brings back a stop leg that had ended
#
# The design's own finding, and the one of its findings that the findings' register could
# not pin: its sequence goes through production's ``MMR.to_market``, which is run by the SDK
# bridge (``findings.NOT_PINNED_HERE``). It is pinned as a sequence where the design's
# findings are, and its predicate is here, written by the component that can run it.
#
# ``to_market`` carries the stop of the order it converts over to the replacement. It looks
# for that stop among ALL the trades the service holds: any whose parent is the order, of a
# stop type, WHATEVER ITS STATUS. So a stop that has ended comes back, at its old trigger,
# attached to the market order: one the operator had cancelled (the design's sequence), and
# equally one that an exit had displaced (the exploration's: the stop was cancelled to make
# room, the exit is working, and the conversion puts a second claim on the same shares).
# The specification asks a conversion to keep the order's WORKING stop, and no other.
# ---------------------------------------------------------------------------

STOPS = ('STP', 'STP LMT')          # (the specification's own list, restated: this module imports no rule of it)


def _the_stop_that_had_ended_is_sent_again(verdict, step) -> bool:
    """A conversion that was asked with no legs (the order it converts had no working stop when
    the call began) sent ONE attached order, for all of what opens: a stop, and one that was
    attached to that order and had ENDED when the call began, again (its side, its trigger)."""
    action = step.action
    if action.kind != 'replace' or action.legs:
        return False
    legs = [wire for wire in step.received if not wire.what_if and wire.parent_id]
    if len(legs) != 1 or legs[0].order_type not in STOPS:
        return False
    (leg,) = legs
    ended = [order for order in step.before.orders
             if order.parent_id == action.order_id and order.done and order.order_type in STOPS]
    return (same(findings.shares(leg), verdict.numbers['opened'])
            and any((order.side, order.aux_price) == (leg.side, leg.aux_price) for order in ended))


FN_G = Finding(
    'FN-G', 'to-market re-creates a stop leg that had ended: it reads any trade whose parent is the order it '
            'converts, whatever its status, so a stop the operator had cancelled (or one an exit had displaced) '
            'comes back unasked, attached to the market order that replaces the entry.',
    ('sdk.py:1947-1955',),
    (Shape('I10', 'legs', lambda v, step, record: _the_stop_that_had_ended_is_sent_again(v, step),
           'a conversion to market of an order that had no working stop; the one attached order it sent is a '
           'stop for all of what opens, and is a stop of that order that had ended when the call began, again: '
           'the same side and the same trigger'),))

FOUND = (FN_W, FN_AB, FN_AD, FN_AE, FN_G)

# id -> where each finding found here is pinned as a sequence, and by what name elsewhere.
WHERE = {
    'FN-W': 'tests/invariants/test_execution_path.py::test_fn_w_nothing_opens_on_a_synced_process_while_the_broker_'
            'is_not_answering_for_the_positions (the single-step product, tests/test_execution_model_table.py, records '
            'it as FN-V)',
    'FN-AB': 'tests/test_execution_model.py (made by the exploration: the lag family, execution reports late)',
    'FN-AD': 'tests/test_execution_model.py (made by the exploration: one request of every class, after a drop)',
    'FN-AE': 'tests/test_execution_model.py (made by the exploration: one request of every class, a rejection '
             'inside the call)',
    'FN-G': 'tests/invariants/test_execution_path.py::test_fn_g_a_conversion_to_market_does_not_bring_back_a_stop_'
            'the_operator_cancelled (the design\'s own finding; the predicate was written with the SDK bridge, which '
            'runs the conversions: the family of them)',
}


# What was on record here and is CLOSED by a merged fix unit: id -> (the defect and the commit,
# what it changed, what holds the sequence now). The shapes, the positives, the near-misses
# and the strict xfails went in the change that says so; the counts on record were taken
# again without them. Two of these were more than their verdict, and the green test that
# holds each sequence says what is still so at the broker.
CLOSED = {
    'FN-AD (the conversion of an entry)': (
        'BUG-64, commit 2085429a (D61, the owner\'s decision 7: "to-market asks before it cancels")',
        'A conversion to market of an order that OPENS, asked while the socket is down, is ANSWERED: a refusal '
        'that says nothing was sent, where the caller was handed the exception of the cancel it asked for first. '
        'Nothing reaches the broker, as before. The conversion of an EXIT asks no such question and still ends '
        'in that exception, as the cancel asked alone does: FN-AD stands on both.',
        'tests/test_execution_model.py::test_a_conversion_of_an_entry_asked_with_the_link_down_is_answered_with_'
        'a_refusal'),
    'FN-J (further)': (
        'BUG-05, commit b03a1e9c',
        'A FAILED placement through the approve path (a flip whose opening half is refused) and a conversion '
        'to market name the working exits their placement cancelled.',
        'tests/test_execution_model.py::test_an_exit_through_the_approve_path_names_what_it_cancelled_whatever_'
        'it_then_answers'),
    'FN-AC': (
        'BUG-05, commit b03a1e9c',
        'Two alternatives that a rejected protective order displaced are still put back one after the other, '
        'and the second still cancels the first again; the ANSWER is now true (the one that was cancelled '
        'again is reported as not restored, under the id it had). Nothing changed at the broker: the '
        'take-profit stays lost. (The clamp the owner decided for the put-back, decision 4, is built since D36, '
        'commit 6cbfda59: each is put back no larger than the position. This sequence is as it was.)',
        'tests/test_execution_model.py::test_two_alternatives_put_back_one_after_the_other_are_reported_as_they_'
        'ended'),
    'FN-AF': (
        'BUG-05, commit b03a1e9c',
        'An exit through the approve path that the broker rejects inside the call NAMES the working orders it '
        'had cancelled. Since D36 (commit 6cbfda59, the owner\'s decision 4 of 2026-12-13) they are PUT BACK as '
        'well, one after the other, each no larger than the position: of the two waiting legs of a bracket the '
        'stop comes back, as an order of its own that is live against the position, and putting it back cancels '
        'the take-profit that was put back before it (what FN-AC was: the answer names the one that is lost).',
        'tests/test_execution_model.py::test_an_exit_through_the_approve_path_that_the_broker_rejects_puts_the_'
        'stop_back_and_names_the_leg_that_is_lost'),
}


def _pinned() -> tuple:
    unknown = set(FURTHER) - {finding.id for finding in findings.PINNED}
    if unknown:
        raise ValueError(f'further shapes are on record for {sorted(unknown)}, which no pinned finding is called')
    with_further = tuple(dataclasses.replace(finding, shapes=finding.shapes + FURTHER.get(finding.id, ()))
                         for finding in findings.PINNED)
    return with_further + FOUND


PINNED = _pinned()
