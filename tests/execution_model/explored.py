"""What the exploration found: further shapes of pinned findings, and seven findings more.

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
              opened; the approve path saying nothing of what it cancelled (FN-J) in a
              FAILURE. Each is one more ``Shape`` of that finding, the arithmetic of the
              same mechanism, and what it answers for is counted under the finding's id.
    FOUND     a finding with no predicate in the register. FN-W is not new: it is pinned
              as a sequence (``tests/invariants/test_execution_path.py``), and the
              single-step product, which calls the same thing FN-V, records what stands
              in its two worlds without one. FN-AB to FN-AF were made by the exploration.
              FN-G is the design's own: only a conversion to market shows it, so its
              predicate came with the SDK bridge that runs one.

THE CONVERSIONS (``mmr to-market``, run by the SDK bridge: ``bridge.py``) joined the
alphabets after the rest, and what they showed is on record in the same two ways: FN-G; a
conversion asked with the link down (a second shape of FN-AD); and further shapes of FN-A (a
conversion on a stale position; a book in which a conversion's replacement stands where a
stale exit stood), FN-C (an exit deferred behind the unconfirmed cancel of a waiting leg)
and FN-J (a conversion's replacement goes through the approve path, which names nothing).
The approvals of a proposal through the SDK showed nothing that was not on record.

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

__all__ = ['FOUND', 'FURTHER', 'PINNED', 'WHERE']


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
# FN-J, further: the approve path does not say what it cancelled in a FAILURE either
#
# FN-J's own shape is a success. The path keeps no account of what it displaced, whatever it
# then answers: here, a flip whose opening half is refused, with the half that reduces
# placed. What was displaced was displaced FOR an order that is there; what is missing is
# the word about it. Two failures are not this shape. In a world whose broker does not
# confirm cancels, with the order still working, it is FN-K's: there the cancel was requested
# and not confirmed. And where the BROKER rejected, inside the call, the order that had
# displaced them, it is FN-AF's (below): there the protection is gone and nothing took its
# place, and a word in the answer would restore none of it.
# ---------------------------------------------------------------------------

def _all_ended(verdict, step) -> bool:
    """Every order the verdict names has ended when the call returns: its cancel was confirmed."""
    named = _named(verdict, step.after)
    return bool(named) and all(order is not None and order.done for order in named)


def _its_one_order_was_rejected_by_the_broker(step) -> bool:
    """The orders of the call on the side of the request are ONE entry (attached to nothing),
    which the broker ended unfilled with no cancel from anybody: a rejection inside the call."""
    action = step.action
    after = _book(step.after)
    mine = [after[wire.order_id] for wire in step.received
            if not wire.what_if and not wire.parent_id and wire.order_id in after
            and (wire.conid, wire.side) == (action.conid, action.side)]
    return len(mine) == 1 and mine[0].done and not mine[0].cancel_requested and same(mine[0].filled, 0.0)


def _a_failure_of_the_approve_path_that_names_nothing(verdict, step) -> bool:
    """A failure through the approve path whose answer names no cancelled order at all, and every
    order the verdict names has ended: its cancel was confirmed."""
    return (step.action.kind == 'expressive' and not step.report.ok and not step.report.disclosed
            and _all_ended(verdict, step))


J_FURTHER = (
    Shape('I5f', 'undisclosed',
          lambda v, step, record: _a_failure_of_the_approve_path_that_names_nothing(v, step)
          and not _its_one_order_was_rejected_by_the_broker(step),
          'a failure through the approve path whose answer names no cancelled order at all; every order the '
          'verdict names has ended (its cancel was confirmed); and the broker did not reject, inside the call, '
          'the order they were cancelled for'),
    # A conversion to market (the SDK's ``to-market``) places what is left of the order THROUGH THE APPROVE PATH,
    # and hands its caller that path's answer as it came. What the replacement displaced on the way is as
    # unnamed there as it is for any entry of that path. (The order the conversion itself asked back is not
    # displaced: the caller asked for it to go.)
    Shape('I5f', 'undisclosed',
          lambda v, step, record: step.action.kind == 'replace' and step.report.ok and not step.report.disclosed,
          'a conversion to market that succeeded, whose replacement was placed through the approve path, and '
          'whose answer names no cancelled order at all'),
)

FURTHER = {'FN-A': A_FURTHER, 'FN-B': B_FURTHER, 'FN-C': C_FURTHER, 'FN-H': H_FURTHER, 'FN-J': J_FURTHER}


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
    ('trading/trading_runtime.py:4861-4882', 'trading/trading_runtime.py:1744-1791',
     'trading/trading_runtime.py:3867-3872 (a resize asks, and is deferred)'),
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
    ('trading/trading_runtime.py:1772-1825', 'trading/trading_runtime.py:4861-4882', 'trading/executioner.py:281',
     'trading/executioner.py:346', 'trading/trading_runtime.py:3959-3977'),
    (Shape('I1b', 'value', lambda v, step, record: _gate_saw_what_opens_before_the_fill(v, step),
           'an execution had not been delivered when the call began, the whole order went out, and the risk gate '
           'was shown what opens against the REPORTED position (nothing, where nothing does)'),
     Shape('I3', 'final', lambda v, step, record: _a_reduction_refused_before_the_fill_was_told(v, step),
           'an execution had not been delivered when the call began, what the REPORTED position does not cover of '
           'a genuine reduction was refused as an opening, and the refusal is durable')))

# ---------------------------------------------------------------------------
# FN-AC  two orders that were displaced together are put back one after the other, and the
#        second displaces the first again
#
# A protective order the broker rejects has displaced what stood in its way, and production
# puts that back: each displaced order is placed again as an order of its own, through the
# same chokepoint, with its link to its entry and to its group taken off. Two orders that
# were ALTERNATIVES (the two legs of one bracket claimed the same shares) do not fit side by
# side as two independent orders: placing the second cancels the first. The answer reports
# both as re-placed. (In the sequence that shows it they were displaced in the first place
# because they were counted as working reductions while their entry had not filled: FN-C.
# The putting back does not depend on that: the two legs of an entry that HAS filled are
# alternatives too, and a rejected stop that displaced them is one step deeper than the
# exploration goes. What is put back is, besides, no longer attached to its entry: here it
# comes back as a live exit of the position that was already held.)
# ---------------------------------------------------------------------------

def _shares(wire) -> float:
    return findings.shares(wire)


def _put_back_and_taken_away_again(verdict, step) -> bool:
    """Every order the verdict names WAS put back by a frame of this call (the same side, type,
    prices and what was left of it, attached to nothing), and the call itself then asked that
    frame's order back."""
    before, after = _book(step.before), _book(step.after)
    if not verdict.orders:
        return False
    for order_id in verdict.orders:
        old = before.get(order_id)
        if old is None:
            return False
        again = [after[wire.order_id] for wire in step.received
                 if not wire.what_if and not wire.parent_id and wire.order_id in after
                 and (wire.conid, wire.side, wire.order_type, wire.lmt_price, wire.aux_price, wire.trailing_percent)
                 == (old.conid, old.side, old.order_type, old.lmt_price, old.aux_price, old.trailing_percent)
                 and same(_shares(wire), left(old))]
        if not any(order.cancel_requested for order in again):
            return False
    return True


FN_AC = Finding(
    'FN-AC', 'Two working orders that a rejected protective order displaced together are put back one at a time, '
             'as independent orders: where they were alternatives (the legs of one bracket), putting the second '
             'back cancels the first again, and the answer reports both as re-placed.',
    ('trading/trading_runtime.py:4122-4154', 'trading/trading_runtime.py:4071-4076',
     'trading/executioner.py:316-342'),
    (Shape('I5f', 'undisclosed',
           lambda v, step, record: step.action.kind == 'protect' and not step.report.ok
           and _put_back_and_taken_away_again(v, step),
           'a failed protective order; every order the verdict names was put back by a frame of the call, and the '
           'call then asked that frame\'s order back'),))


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
    ('messaging/trader_service_api.py:298-303', 'trading/trading_runtime.py:4355-4356'),
    (Shape('I11', 'unanswered',
           lambda v, step, record: step.action.kind in ('cancel', 'cancel_all') and not step.before.session_up
           and not step.report.answered and not step.received and not step.evidence.cancels,
           'a cancel, asked with the link down, that did not answer; nothing at all reached the broker'),
     # (The SDK's ``to-market`` asks for that cancel before anything else it changes, and does not catch what
     # its client raises for the error reply: the conversion ends in the same exception.)
     Shape('I11', 'unanswered',
           lambda v, step, record: step.action.kind == 'replace' and not step.before.session_up
           and not step.report.answered and not step.received and not step.evidence.cancels,
           'a conversion to market, asked with the link down, that did not answer: its cancel of the order it '
           'converts is that cancel, and nothing at all reached the broker')))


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
    ('trading/trading_runtime.py:2237-2244 ("Do NOT place the opening half on top of an unknown position")',),
    (Shape('I12', 'unplaced',
           lambda v, step, record: findings._crosses(v.numbers) and same(v.numbers['sent'], v.numbers['reducing'])
           and same(v.numbers['placed'], v.numbers['sent']) and not step.report.ok
           and _its_one_order_was_rejected_by_the_broker(step),
           'a request that crosses the position; what reached the broker is its reducing half, to the share, in '
           'one order, which the broker ended unfilled of its own accord; and the call failed'),))


# ---------------------------------------------------------------------------
# FN-AF  what an exit through the approve path displaced is not put back when the broker
#        rejects that exit
#
# An exit has to make room: it cancels the caller's own working orders that stand in its
# way, and is then placed. When the broker rejects it inside the call, those orders are gone
# and nothing has taken their place. The two other paths account for that. The protective
# path puts back what a rejected order displaced (``place_standalone_order``; how well, is
# FN-AC). The direct path names it in the failure (it would put it back, too, where nothing
# can have been sent). The approve path does neither: it keeps no account of what it
# displaced at all, which is FN-J where the exit is PLACED.
#
# It was on record as one more shape of FN-J, and is a finding of its own because the remedy
# for FN-J does not reach it. FN-J is a missing word: the structured ``displaced`` field
# the design plans for the answer supplies it, and I5f is then satisfied HERE as well, by an
# answer that names the orders and restores none of them. What stands behind this verdict
# is not the word. In the sequence that shows it, the exit had cancelled both waiting legs
# of a bracket: the entry is left working with no stop and no target. DECISION NEEDED,
# before that field is added: should the approve path put back what a rejected exit
# displaced, as the protective path does, or is naming it enough? (The strict xfail of this
# finding flips with FN-J's when the field arrives. That is the moment to decide, and not
# the moment to delete it.)
# ---------------------------------------------------------------------------

FN_AF = Finding(
    'FN-AF', 'An exit through the approve path that the broker rejects inside the call had cancelled the caller\'s '
             'working orders to make room; they are not put back, and the answer does not name them. The '
             'protective path puts back what a rejected order displaced and the direct path names it; the approve '
             'path keeps no account of it at all. Naming the orders (the structured field planned for FN-J) would '
             'end the verdict and restore nothing. DECISION NEEDED: put back, or only say so.',
    ('messaging/trader_service_api.py:588-598 (the approve path: the result goes back as it came)',
     'trading/trading_runtime.py:4071-4074 (the protective path puts back what a rejected order displaced)',
     'messaging/trader_service_api.py:271-288 (the direct path names it)', 'trading/trading_runtime.py:4093-4120'),
    (Shape('I5f', 'undisclosed',
           lambda v, step, record: _a_failure_of_the_approve_path_that_names_nothing(v, step)
           and _its_one_order_was_rejected_by_the_broker(step),
           'a failure through the approve path whose answer names no cancelled order at all; every order the '
           'verdict names has ended; and the one order the call sent on that side, for which they were cancelled, '
           'the broker ended unfilled of its own accord'),))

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
    ('sdk.py:1469-1477',),
    (Shape('I10', 'legs', lambda v, step, record: _the_stop_that_had_ended_is_sent_again(v, step),
           'a conversion to market of an order that had no working stop; the one attached order it sent is a '
           'stop for all of what opens, and is a stop of that order that had ended when the call began, again: '
           'the same side and the same trigger'),))

FOUND = (FN_W, FN_AB, FN_AC, FN_AD, FN_AE, FN_AF, FN_G)

# id -> where each finding found here is pinned as a sequence, and by what name elsewhere.
WHERE = {
    'FN-W': 'tests/invariants/test_execution_path.py::test_fn_w_nothing_opens_while_the_broker_is_not_answering_for_'
            'the_positions (the single-step product, tests/test_execution_model_table.py, records it as FN-V)',
    'FN-AB': 'tests/test_execution_model.py (made by the exploration: the lag family, execution reports late)',
    'FN-AC': 'tests/test_execution_model.py (made by the exploration: the rejections family, a prompt broker)',
    'FN-AD': 'tests/test_execution_model.py (made by the exploration: one request of every class, after a drop)',
    'FN-AE': 'tests/test_execution_model.py (made by the exploration: one request of every class, a rejection '
             'inside the call)',
    'FN-AF': 'tests/test_execution_model.py (made by the exploration: attached legs, a rejection inside the call; '
             'on record as a further shape of FN-J until the review of the exploration gave it a name of its own)',
    'FN-G': 'tests/invariants/test_execution_path.py::test_fn_g_a_conversion_to_market_does_not_bring_back_a_stop_'
            'the_operator_cancelled (the design\'s own finding; the predicate was written with the SDK bridge, which '
            'runs the conversions: the family of them)',
}


def _pinned() -> tuple:
    unknown = set(FURTHER) - {finding.id for finding in findings.PINNED}
    if unknown:
        raise ValueError(f'further shapes are on record for {sorted(unknown)}, which no pinned finding is called')
    with_further = tuple(dataclasses.replace(finding, shapes=finding.shapes + FURTHER.get(finding.id, ()))
                         for finding in findings.PINNED)
    return with_further + FOUND


PINNED = _pinned()
