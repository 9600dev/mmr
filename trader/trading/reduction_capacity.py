"""How many shares the working reductions on one side of an instrument still reserve.

WHY THIS MODULE EXISTS
    Before the chokepoint places an exit it asks what the OTHER working orders
    on that side can still execute (``TradeExecutioner._coordinate_reduction``).
    If their capacity plus the new order exceeds the position, the new order
    is clamped, deferred, or replaces the caller's own orders. Every one of
    those decisions starts from one number, and that number was computed by a
    closure inside the coordinator and a private reader beside it: pure
    arithmetic that could be neither contracted, symbolically checked nor
    mutation-tested.

    It showed. Replacing the sum over independent orders with their maximum
    passed 717 tests (stops of 60 and 40 on 100 held then let a third SELL 30
    work: 130 against 100). The one-cancels-all branch was executed by no
    test at all. The ``remaining`` term and the unset-sentinel clause of the
    reader could each be deleted with the suite green. The arithmetic is
    extracted here verbatim; the coordinator still reads the fields off each
    ``Trade`` and still decides what to do with the answer.

THE RULE, AS IT IS TODAY
    One working order reserves ``max(0, total - filled, remaining)``:

      * ``total - filled`` is what this session believes is unfilled;
      * ``remaining`` is what the broker last reported. It can be the larger
        one (the order was raised at the broker) and it can be zero while the
        order works in full (a native PendingSubmit reports ``remaining=0``
        despite its send), so the LARGER estimate is reserved;
      * a report that cannot be believed — not finite, negative, or IBKR's
        unset sentinel (the largest finite double, which is finite and
        positive and so defeats every ordinary sanity guard) — is UNKNOWN. It
        is never read as a quantity, zero included.

    A book of working orders reserves

      * the SUM of the orders that can all execute, and
      * for each BLOCKING one-cancels-all group (``ocaType`` 1 or 2) only its
        LARGEST member: the members are alternatives, and a fill of one
        cancels or blocks the others;
      * ``ocaType`` 3 reduces its siblings WITHOUT blocking, so it has no
        overfill protection and stays additive. So does a group name with any
        other type, and an order with no group.

    Under-counting is the harm (an exit placed beside working orders that
    together exceed the position: an oversell). Over-counting defers or
    shrinks an exit that had room.

CONTRACTS
    No ``deal.has()`` / ``deal.pure``: at runtime those swap ``sys.stdout``,
    ``sys.stderr`` and ``socket.socket`` process-wide for the duration of the
    call, and this runs on the exit path of a multi-threaded service. The
    postconditions on ``reserved_capacity`` are guarded by "every quantity is
    a float, finite and >= 0" (which is what the chokepoint hands over: the
    readers turn every broker number into a float before
    ``working_quantity`` sees it), so a caller that hands over something else
    gets the answer it got inline and never a contract error. "A float" is
    part of the guard for a reason: the clauses compare a float result with
    the quantities themselves, and an exact number a double cannot hold (an
    int above 2**53, a Fraction) is rounded on its way into the sum. Without
    it ``reserved_capacity([(2**64 + 1, '', 0)])`` raised a contract error
    where the inline arithmetic returned 1.8446744073709552e+19. The
    postconditions read ``orders`` a second time, so it has to be a real
    sequence, as annotated (the chokepoint passes a list): a one-shot
    iterable is used up by the body and then fails the contract.

    The clauses are true of IEEE doubles, not only of real numbers. That is
    why the two exact ones compare against the same left-to-right running sum
    the body computes (Python 3.12's built-in ``sum`` is compensated and would
    differ in the last place: ``sum([0.1, 0.2, 0.3]) == 0.6`` while the
    running sum is ``0.6000000000000001``), and why the upper bound carries an
    explicit rounding allowance.

    The lower bounds are the ones that matter (an under-count is the
    oversell). They pin: every single order; the sum of the independent
    orders; and the independent orders plus each blocking member — so a group
    is never read as an alternative to an order outside it. Each rests on
    monotonic rounding and on one fact about the compensated sum of the
    groups: it is never below any one of its non-negative terms. NOT pinned by
    a contract, on purpose: the sum over SEVERAL blocking groups (a book with
    two groups that reserves only the larger one satisfies every clause). The
    only clause for it that is exact in doubles restates the body — the same
    compensated sum over the same terms in the same order; any independent
    formulation can differ from it in the last place, and a clause with a
    tolerance would be one more thing that could refuse an exit. That
    direction is held by the tests (the exact-arithmetic oracle over generated
    books and the two-group examples), not by CrossHair.

    ``working_quantity`` states both halves of "UNKNOWN iff the report cannot
    be believed": a postcondition for the answers and ``deal.reason`` for the
    refusal. CrossHair reads the first and not the second.
"""

import functools
import math
import operator
import sys

from typing import List, NamedTuple, Optional, Sequence, Tuple

import deal


# ib_async represents an unset numeric field as sys.float_info.max (its
# UNSET_DOUBLE). Named here rather than imported so this module stays free of
# broker dependencies and CrossHair-checkable (the order_math convention).
_UNSET_SENTINEL = sys.float_info.max


@deal.ensure(
    lambda _: _.result == (bool(_.oca_group) and (_.oca_type == 1 or _.oca_type == 2)),
    message='only a named OCA group of type 1 or 2 blocks its siblings')
@deal.ensure(
    lambda _: not (_.result and _.oca_type == 3),
    message='ocaType 3 has no overfill protection and must never be treated as blocking')
def is_blocking(oca_group: str, oca_type: int) -> bool:
    """True iff an order with this ``ocaGroup`` / ``ocaType`` is one of several
    ALTERNATIVES: a named group whose type cancels (1) or reduces (2) its
    siblings with overfill protection."""
    return bool(oca_group and oca_type in (1, 2))


@deal.raises(RuntimeError)
# UNKNOWN is for a report that cannot be believed and for nothing else. The
# clause below and this one are the two halves of "UNKNOWN iff unbelievable":
# without this half, a guard that also refuses a believable zero (every fresh
# order reports filled 0) satisfies every postcondition, and every exit beside
# a working order answers UNKNOWN. deal.reason is checked when the function
# raises; it is enforced at runtime and by the tests. CrossHair does not read
# this kind of contract, so it does not see an over-refusal.
@deal.reason(
    RuntimeError,
    lambda _: any(not (math.isfinite(number) and 0 <= number < sys.float_info.max)
                  for number in (_.total, _.filled, _.remaining)),
    message='answered UNKNOWN for a report in which every number can be believed')
@deal.ensure(
    lambda _: all(math.isfinite(number) and 0 <= number < sys.float_info.max
                  for number in (_.total, _.filled, _.remaining)),
    message='returned a capacity for a report that cannot be believed (not finite, '
            'negative, or the unset sentinel): that is UNKNOWN, never a number')
@deal.ensure(
    lambda _: _.result >= _.remaining,
    message='reserved less than the broker reports as remaining')
@deal.ensure(
    lambda _: _.result >= _.total - _.filled,
    message='reserved less than the unfilled quantity of the order')
@deal.ensure(
    lambda _: _.result in (0.0, _.total - _.filled, _.remaining),
    message='reserved a quantity that is none of: the unfilled quantity, the reported remainder, zero')
def working_quantity(total: float, filled: float, remaining: float) -> float:
    """Shares one working order can still execute, from its total quantity and
    the ``filled`` / ``remaining`` its last status reported.

    The caller has already turned ib_async's ``None`` ("not reported yet")
    into ``0.0`` for ``filled`` / ``remaining`` and an unset ``total`` into
    NaN. Raises ``RuntimeError('UNKNOWN: ...')`` when any of the three cannot
    be believed.
    """
    if any(not math.isfinite(value) or value < 0 or value >= _UNSET_SENTINEL
           for value in (total, filled, remaining)):
        raise RuntimeError('UNKNOWN: competing reduction quantity is unreadable')
    # Native PendingSubmit initially reports remaining=0 despite its send.
    return max(0.0, total - filled, remaining)


# Every clause below is guarded by "all quantities are floats, finite and >= 0"
# (see CONTRACTS in the module docstring for why "floats").
#
# No order's claim is lost: the book reserves at least each single order.
@deal.ensure(
    lambda _: (not all(isinstance(q, float) and math.isfinite(q) and q >= 0 for q, _g, _t in _.orders)
               or all(_.result >= q for q, _g, _t in _.orders)),
    message='a book reserved less than one of its own working orders')
# Orders that can all execute add up: nothing outside a blocking group is
# absorbed by another order. (The sum -> max mutant dies here.)
@deal.ensure(
    lambda _: (not all(isinstance(q, float) and math.isfinite(q) and q >= 0 for q, _g, _t in _.orders)
               or _.result >= functools.reduce(
                   operator.add, [q for q, g, t in _.orders if not (g and t in (1, 2))], 0.0)),
    message='independent working orders (ocaType 3 included) must reserve their SUM')
# A blocking group is an alternative among its OWN members, never to the orders
# outside it: the book reserves the independent orders AND each blocking
# member. Without this clause `max(independent, groups)` satisfied every other
# one (20 alone beside a blocking 50 | 30 reserving 50, not 70) — an
# under-count on a mixed book, which is the harmful direction. Stated per
# member, so it needs no per-group maximum, and against the same running sum
# as above, so it is exact in doubles: the body adds the groups' compensated
# sum, which is never below any one of its non-negative terms, and float
# addition is monotonic.
@deal.ensure(
    lambda _: (not all(isinstance(q, float) and math.isfinite(q) and q >= 0 for q, _g, _t in _.orders)
               or (lambda independent: all(
                   _.result >= independent + q for q, g, t in _.orders if g and t in (1, 2)))(
                       functools.reduce(
                           operator.add, [q for q, g, t in _.orders if not (g and t in (1, 2))], 0.0))),
    message='a blocking OCA group is no alternative to the orders outside it: '
            'the book must reserve the independent orders plus each blocking member')
# With no blocking group the answer is exactly that running sum: nothing is
# counted twice either.
@deal.ensure(
    lambda _: (not all(isinstance(q, float) and math.isfinite(q) and q >= 0 for q, _g, _t in _.orders)
               or any(g and t in (1, 2) for _q, g, t in _.orders)
               or _.result == functools.reduce(operator.add, [q for q, _g, _t in _.orders], 0.0)),
    message='a book with no blocking OCA group must reserve exactly the sum of its orders')
# One blocking group holding every order reserves exactly its largest member.
@deal.ensure(
    lambda _: (not all(isinstance(q, float) and math.isfinite(q) and q >= 0 for q, _g, _t in _.orders)
               or len(_.orders) == 0
               or not all(g and t in (1, 2) for _q, g, t in _.orders)
               or len({g for _q, g, _t in _.orders}) != 1
               or _.result == max(q for q, _g, _t in _.orders)),
    message='one blocking OCA group must reserve exactly its largest member')
# Never more than every order executing in full. The factor allows for float
# rounding only: a sum of n non-negative doubles is within n ulps of exact.
@deal.ensure(
    lambda _: (not all(isinstance(q, float) and math.isfinite(q) and q >= 0 for q, _g, _t in _.orders)
               or _.result <= sum(q for q, _g, _t in _.orders)
               * (1.0 + 4.0 * len(_.orders) * sys.float_info.epsilon)),
    message='a book reserved more than the sum of all its working orders')
def reserved_capacity(orders: Sequence[Tuple[float, str, int]]) -> float:
    """Shares a book of working same-side orders can still execute.

    ``orders`` is one ``(quantity, ocaGroup, ocaType)`` per working order, the
    quantity being ``working_quantity`` of that order.
    """
    groups: dict = {}
    independent = 0.0
    for quantity, oca_group, oca_type in orders:
        if is_blocking(oca_group, oca_type):
            # Blocking OCA alternatives reserve their maximum, not their sum.
            groups[oca_group] = max(groups.get(oca_group, 0.0), quantity)
        else:
            # Type 3 lacks overfill protection and must remain additive.
            independent += quantity
    return independent + sum(groups.values())


# ---------------------------------------------------------------------------
# Working exits larger than the position they would close (owner decision 20)
# ---------------------------------------------------------------------------
#
# A position can shrink with no order of ours: a written call is assigned, an
# option expires, a trade is made in TWS or the IBKR app. An operator's stop
# for 140 shares then stays working over 40, or over none. The owner's
# decision 20 of 2026-12-13: "operator exits never touched, mismatch reported
# in reconcile and the pulse". This is the arithmetic of that report - the
# coordinator's own (``reserved_capacity``), asked of a whole book instead of
# beside one new order. It decides nothing about any order.

EXITS_EXCEED_POSITION = 'exits_exceed_position'
STOP_WITHOUT_POSITION = 'stop_without_position'


class WorkingOrder(NamedTuple):
    """One working order as the report reads it. The caller hands over only
    orders that count: working, of the pinned account, and not ended at the
    broker without this client being told."""
    con_id: int
    order_id: int                # the API order id; 0 for an order placed by hand
    action: str                  # 'BUY' | 'SELL'; anything else is on no side
    quantity: Optional[float]    # working_quantity of the order; None: it could not be read
    oca_group: str
    oca_type: int
    stop: bool                   # STP, STP LMT, TRAIL, TRAIL LIMIT
    parent_id: int               # the order this one is attached to; 0: none


class ExitMismatch(NamedTuple):
    """One instrument whose working exits do not fit its position."""
    kind: str                    # EXITS_EXCEED_POSITION | STOP_WITHOUT_POSITION
    con_id: int
    position: float              # signed; 0.0 for STOP_WITHOUT_POSITION
    working: float               # what the readable orders named here can execute
    orders: Tuple[int, ...]      # indices into the input: the orders the finding is about, quantity read
    unreadable: Tuple[int, ...]  # indices into the input: the same, quantity NOT read (counted as nothing)


def _readable(quantity: Optional[float]) -> bool:
    """A quantity that can be counted: a finite number, not negative, not
    IBKR's unset sentinel. Anything else is named and counted as nothing."""
    return quantity is not None and math.isfinite(quantity) and 0 <= quantity < _UNSET_SENTINEL


def _attached(order: WorkingOrder, orders: Sequence[WorkingOrder]) -> bool:
    """True for the attached child of an order that is itself still listed on
    the same instrument: a bracket's stop and target while its entry works.
    They cannot execute before the entry does, and the entry adds the shares
    they would sell. An order id of 0 names no order (a hand-placed one)."""
    return order.parent_id > 0 and any(
        parent.order_id == order.parent_id and parent.con_id == order.con_id for parent in orders)


def _capacity(orders: Sequence[WorkingOrder], indices: Sequence[int]) -> float:
    return reserved_capacity([
        (float(orders[index].quantity or 0.0), orders[index].oca_group,
         orders[index].oca_type if orders[index].oca_group else 0)
        for index in indices])


@deal.safe
# Each instrument at most once, in conId order: the report is read by people.
@deal.ensure(
    lambda _: all(earlier.con_id < later.con_id for earlier, later in zip(_.result, _.result[1:])),
    message='an instrument was reported twice, or out of order')
# What a finding says is true of the inputs: more can execute than is held
# (never said of a flat instrument, whose reducing side is not known, nor of a
# position that cannot be read), or nothing is held.
@deal.ensure(
    lambda _: all(
        (found.kind == EXITS_EXCEED_POSITION and math.isfinite(found.position) and found.position != 0
         and found.working > abs(found.position))
        or (found.kind == STOP_WITHOUT_POSITION and found.position == 0
            and len(found.orders) + len(found.unreadable) > 0)
        for found in _.result),
    message='a finding that its own numbers do not support')
# ... and of the orders it names: each is on the reported instrument, not an
# attached child of a listed order, and on the reducing side (or a stop, when
# nothing is held). Nothing is named twice.
@deal.ensure(
    lambda _: all(
        len(set(found.orders + found.unreadable)) == len(found.orders) + len(found.unreadable)
        and all(0 <= index < len(_.orders)
                and _.orders[index].con_id == found.con_id
                and (_.orders[index].stop if found.kind == STOP_WITHOUT_POSITION
                     else _.orders[index].action == ('SELL' if found.position > 0 else 'BUY'))
                for index in found.orders + found.unreadable)
        for found in _.result),
    message='a finding names an order that is not an exit of its instrument')
# Agreement with coordination, both ways: an instrument with a position is
# reported IFF what coordination would count on its reducing side - the
# unattached orders whose quantity was read, through reserved_capacity -
# exceeds what is held.
@deal.ensure(
    lambda _: all(
        (con_id in {found.con_id for found in _.result if found.kind == EXITS_EXCEED_POSITION})
        == (reserved_capacity([
            (float(order.quantity or 0.0), order.oca_group, order.oca_type if order.oca_group else 0)
            for order in _.orders
            if order.con_id == con_id and order.action == ('SELL' if position > 0 else 'BUY')
            and _readable(order.quantity) and not _attached(order, _.orders)]) > abs(position))
        for con_id, position in _position_by_instrument(_.positions).items()
        if math.isfinite(position) and position != 0),
    message='exits_exceed_position must be reported exactly when the reducing side can execute more than is held')
# ... and a flat instrument IFF an unattached stop is working on it.
@deal.ensure(
    lambda _: all(
        (order.con_id in {found.con_id for found in _.result if found.kind == STOP_WITHOUT_POSITION})
        == any(other.con_id == order.con_id and other.stop and not _attached(other, _.orders)
               for other in _.orders)
        for order in _.orders if _position_by_instrument(_.positions).get(order.con_id, 0.0) == 0),
    message='stop_without_position must be reported exactly when an unattached stop works over no position')
def exits_exceeding_position(positions: Sequence[Tuple[int, float]],
                             orders: Sequence[WorkingOrder]) -> List[ExitMismatch]:
    """The instruments whose working exits do not fit the position, in conId
    order. Report only: what to do about one is the operator's.

    ``positions`` is one ``(conId, signed quantity)`` per position row of the
    account (rows of one instrument add up; an instrument with no row is
    flat). ``orders`` is every working order that counts (``WorkingOrder``).

      * ``EXITS_EXCEED_POSITION``: something is held, and the orders on the
        side that reduces it can execute MORE than is held - blocking
        one-cancels-all alternatives counted once, as ``reserved_capacity``
        counts them for a new exit.
      * ``STOP_WITHOUT_POSITION``: nothing is held and a stop-type order is
        working. (A limit order over no position cannot be told from an
        opening order and is not reported; neither is a stop on the
        position's own side, which is not an exit.)

    The attached child of an order that is itself still listed is in neither:
    a bracket added to a held, protected position would otherwise read as too
    many exits while its entry works. An order whose quantity could not be
    read is named (``unreadable``) and counted as nothing, so a finding reads
    "at least"; one that only such orders could make is not made. A position
    that is not a finite number is not judged.
    """
    held = _position_by_instrument(positions)
    found: List[ExitMismatch] = []
    for con_id in sorted({order.con_id for order in orders}):
        position = held.get(con_id, 0.0)
        if not math.isfinite(position):
            continue
        free = [index for index, order in enumerate(orders)
                if order.con_id == con_id and not _attached(order, orders)]
        if position == 0:
            stops = [index for index in free if orders[index].stop]
            if stops:
                counted = tuple(index for index in stops if _readable(orders[index].quantity))
                found = found + [ExitMismatch(
                    STOP_WITHOUT_POSITION, con_id, 0.0, _capacity(orders, counted), counted,
                    tuple(index for index in stops if not _readable(orders[index].quantity)))]
            continue
        side = 'SELL' if position > 0 else 'BUY'
        exits = [index for index in free if orders[index].action == side]
        counted = tuple(index for index in exits if _readable(orders[index].quantity))
        working = _capacity(orders, counted)
        if working > abs(position):
            found = found + [ExitMismatch(
                EXITS_EXCEED_POSITION, con_id, position, working, counted,
                tuple(index for index in exits if not _readable(orders[index].quantity)))]
    return found


def _position_by_instrument(positions: Sequence[Tuple[int, float]]) -> dict:
    """conId -> the signed sum of its position rows."""
    held: dict = {}
    for con_id, quantity in positions:
        held[con_id] = held.get(con_id, 0.0) + quantity
    return held


# ---------------------------------------------------------------------------
# How much of a cancelled exit is put back (owner decision 4)
# ---------------------------------------------------------------------------
#
# Reduction coordination cancels the caller's own working exits to make room
# for a new one. When the broker then REJECTS the new one, the cancelled exits
# are put back - and until 2026-12 at the size they had, with no look at the
# position: a SELL STP 100 over the 40 shares that were left, or over a flat
# position, where it opens a short when it triggers (the chokepoint reads the
# position only when something else is working beside the order). The owner's
# decision 4 of 2026-12-13: "after an IB rejection on an operator command the
# cancelled exits are put back no larger than the live position; `protect`
# restore gets the same clamp". This is that size. It places nothing.

def _was_left(left: Optional[float], total: float) -> float:
    """What was left of a cancelled order: the remaining quantity its last
    status reported when that is a number above zero, the order's own
    quantity when none was recorded (None, zero, not a number)."""
    return left if left is not None and left > 0 else total


@deal.safe
@deal.pre(
    lambda left, total, held, action: _was_left(left, total) > 0,
    message='what was left of the cancelled order must be a quantity above zero')
@deal.pre(
    lambda left, total, held, action: action in ('BUY', 'SELL'),
    message="the cancelled order's side must be BUY or SELL")
# None is "the position cannot be read", and nothing else.
@deal.ensure(
    lambda _: (_.result is None) == (_.held is None or not math.isfinite(_.held)),
    message='None must be answered for a position that cannot be read, and only for one')
# Never more than is held ...
@deal.ensure(
    lambda _: _.result is None or 0 <= _.result <= abs(_.held),
    message='an exit must never be put back larger than the position')
# ... and never more than there was to put back.
@deal.ensure(
    lambda _: _.result is None or _.result <= _was_left(_.left, _.total),
    message='an exit must never be put back larger than what was left of it')
# Something goes back exactly when the order still reduces the position: a
# SELL over a long one, a BUY over a short one. Flat, or on the side the order
# would ADD to, is nothing.
@deal.ensure(
    lambda _: _.result is None or (_.result > 0) == (
        (_.action == 'SELL' and _.held > 0) or (_.action == 'BUY' and _.held < 0)),
    message='an exit is put back exactly when it still reduces the position')
# It is one of the two numbers, never something in between: an exit that
# fits goes back for all that was left of it.
@deal.ensure(
    lambda _: _.result is None or _.result in (0.0, abs(_.held), _was_left(_.left, _.total)),
    message='the quantity put back is what was left, the position, or nothing')
def restorable_quantity(left: Optional[float], total: float, held: Optional[float],
                        action: str) -> Optional[float]:
    """The quantity a cancelled exit is put back for.

    ``left`` is the remaining quantity recorded when the order was cancelled
    (None or 0.0: none was recorded), ``total`` the order's own quantity,
    ``held`` the signed position read at the moment of the restore (None: it
    could not be read) and ``action`` the cancelled order's side.

      * None  - the position cannot be read (None, NaN, an infinity): "no
        larger than the position" cannot be established, and what is done
        then is the caller's;
      * 0.0   - nothing is held, or what is held is on the side the order
        would ADD to (a SELL over a short position): it is not put back;
      * otherwise ``min(what was left, |held|)``.

    The position read is the only evidence: no fill arithmetic is done.
    """
    if held is None or not math.isfinite(held):
        return None
    reducible = held if action == 'SELL' else -held
    if reducible <= 0:
        return 0.0
    return min(_was_left(left, total), reducible)
