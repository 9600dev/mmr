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

from typing import Sequence, Tuple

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
