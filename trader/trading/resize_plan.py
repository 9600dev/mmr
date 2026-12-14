"""Pure plan for a server-coordinated resize: what it may send, if anything.

WHY THIS MODULE EXISTS
    ``Trader.resize_position`` is an RPC, and the order it places is minted
    EXIT-CLASS from its own arithmetic: no risk gate, no trading filter, no
    proposal approval, no approver tier. Exit-class is direction-aware and not
    size-clamped, the chokepoint's corroboration of the claim is log-only, and
    with nothing else working on that side the reduction coordinator returns
    before any clamp. So the decision below is the ONLY thing between a
    caller's ``target_quantity`` and an ungated order:

        held +100, target  -50   without it:  SELL 150   (a short nobody gated)
        held +100, target  150   without it:  SELL  50   (a "grow" that sells)
        held    0, target    5   without it:  BUY    5   (an ungated opening)

    It was four lines inside ``_resize_position``, between two broker requests,
    executed by one test (a long trimmed from 100 to 60). Removing the guard
    left every test green. Extracted, it is contracted, symbolically checked
    and mutation-tested like the rest of the kernel.

WHAT A RESIZE IS
    A resize only SHRINKS: a target strictly inside the position, on the
    position's own side of zero (zero included), is a TRIM of the difference
    in the direction that reduces. A target equal to the position is
    UNCHANGED. Everything else sends nothing: a grow, a target through zero
    and an open from flat are DEFERRED (an opening needs a reviewed proposal),
    a position the broker reports as not a number is DEFERRED, and a target
    that is not a number is REFUSED.

THE RULE IS TWO COMPARISONS (owner's decision 63, 2026-12-13)
    A resize is a TRIM exactly when the target lies between zero and the
    position, zero included and the position excluded:

        (held > 0 and 0 <= target < held) or (held < 0 and held < target <= 0)

    Everything else that is not UNCHANGED is DEFERRED. The decision uses no
    product and no ``abs()``. Until this was so it read
    ``held * target < 0 or abs(target) > abs(held)``, and both halves could
    lie:

        resize_plan(1e-170, -1e-170)          was a SELL of 2e-170: the product
            of two magnitudes below about 1.5e-162 underflows to zero, so a
            target through zero was not seen (found by CrossHair, WP03-F1)
        resize_plan(0.25, -5e-324)            was a SELL of 0.25, for the same
            reason; it happened to flatten the position exactly, and is now
            DEFERRED like any other target on the other side of zero
            (``mmr close`` flattens a position)

    The contract below states the harm for every pair of numbers, with no
    exemption for a product that underflowed.

A CORNER THAT REMAINS: THE SIZE OF A TRIM (found in review, 2026-12-10)
    The decision is made with comparisons and the trim with a subtraction.
    Python compares an int with a float exactly, and subtracts them as
    doubles. For an INTEGER that no double represents (above 2**53 in size)
    handed in beside a float, the two therefore work on different numbers:

        resize_plan(9007199254740996.0, 9007199254740995)   a trim of 0.0:
            the one share between them is lost when the integer is converted
        resize_plan(10**30, 8702.0)                         a trim of 1e30,
            the double nearest to the position, which is larger than it

    The inline code returned exactly these. ``Trader._resize_position`` cannot
    get there: the position it passes is a sum of floats, a target beyond it
    is a grow, and no account holds 2**53 shares. A caller's target can be an
    integer (the RPC accepts one), so the contract states its two arithmetic
    clauses for numbers that are doubles (``_integers_are_doubles``) rather
    than fire on a value the function has always returned;
    tests/test_money_kernel.py pins what comes back in the corner.

NUMBERS WHOSE ARITHMETIC IS NOT PYTHON'S OWN (found in review, 2026-12-10)
    The RPC delivers whatever number the client sent, and a numpy scalar
    survives the wire. For a numpy fixed-width integer both halves of the old
    decision could lie: a product wraps, and the ``abs()`` of a signed type's
    minimum is that minimum again, a negative number that is "not larger"
    than anything. These were all planned as trims, and the order a trim
    becomes is minted exit-class:

        resize_plan(np.int16(300), -200)      was a SELL of 500: 300 x -200
            wraps to a positive number (a numpy integer as the POSITION,
            which ``Trader._resize_position`` never hands in)
        resize_plan(0.0, np.int8(-128))       was a BUY of 128 from FLAT
        resize_plan(-100.0, np.int16(-32768)) was a BUY of 32,668 against a
            short of 100: asked to grow the short, it bought through zero

    numpy compares a fixed-width integer with a Python number, or with
    another numpy number, without wrapping. Each of these is DEFERRED now,
    and the two clauses of the contract that state the harm - a trim's target
    is never on the other side of zero or beyond the position, and a flat
    position is never trimmed - are stated for every kind of number, with no
    exemption.

    "Between zero and the position" means what Python's comparison operators
    answer for the two objects handed in, and the contract asks them the same
    questions the decision asks (``_beyond_the_position``). One pair of kinds
    is known to answer wrongly: a ``Fraction`` compares itself with a numpy
    fixed-width integer by cross-multiplying in that integer's width, which
    wraps (``Fraction(-7, 2) < np.int8(-128)`` is True). And one pair refuses
    to answer: ``Decimal < numpy integer`` raises TypeError (the other way
    round it answers), so a short Decimal position beside a numpy target
    raises where the old rule multiplied them. Both need a POSITION that is
    not a Python number, and the position ``Trader._resize_position`` passes
    is a sum of Python floats, or the int 0 - beside which every number a
    caller can send is compared without wrapping - so this is stated, not
    guarded.

    What REMAINS for such numbers is the SIZE, which is still the
    subtraction, made in the type the two numbers have. With a 16- or 32-bit
    numpy float as the target it is rounded in that type, up as well as down:

        resize_plan(2051.0, np.float16(0.0))       a SELL of 2,052
        resize_plan(16777219.0, np.float32(0.0))   a SELL of 16,777,220

    Both are trims by the comparisons, and both sell one share more than is
    held. That is not decided and not changed here; the two clauses about the
    size say nothing about a number that is not a Python int or float
    (``_integers_are_doubles``) rather than raise where the arithmetic
    returns. tests/test_money_kernel.py pins what comes back.

Contracts are postconditions only. ``deal.has()`` / ``deal.pure`` are
deliberately absent: at runtime they replace ``sys.stdout``, ``sys.stderr``
and ``socket.socket`` process-wide for the duration of the call, and this
runs on the order path of a multi-threaded service. Without ``deal.safe`` a
non-number argument also raises the same ``TypeError`` the inline arithmetic
raised, rather than a contract error.
"""

import math

from typing import NamedTuple

import deal

UNCHANGED = 'UNCHANGED'
DEFERRED = 'DEFERRED'
REFUSED = 'REFUSED'
TRIM = 'TRIM'

# The refusal texts are part of the behaviour: `DEFERRED:` is what makes the
# intent journal file the refusal as retryable, and operators read the rest.
REASON_TARGET = 'resize requires finite target and exact conId'
REASON_POSITION = 'DEFERRED: broker position is not finite'
REASON_GROWTH = 'DEFERRED: coordinated resize supports reductions; use a reviewed proposal to grow'


class ResizePlan(NamedTuple):
    """What a resize does. Only a TRIM carries an order."""
    verdict: str        # UNCHANGED | DEFERRED | REFUSED | TRIM
    action: str         # 'SELL' or 'BUY' for a TRIM, '' otherwise
    quantity: float     # > 0 for a TRIM, 0.0 otherwise
    reason: str         # the refusal text for DEFERRED / REFUSED, '' otherwise


def _other_side_of_zero(held: float, target: float) -> bool:
    return (held > 0 and target < 0) or (held < 0 and target > 0)


def _beyond_the_position(held: float, target: float) -> bool:
    """At the position or further from zero, on the position's own side; for
    a flat position, every target.

    The two numbers are compared exactly as the decision compares them -
    ``target < held`` for a long, ``held < target`` for a short - and never
    the other way round. For Python's own numbers that is the same thing. It
    is not for every pair a caller can hand in: a ``Fraction`` beside a numpy
    fixed-width integer answers ``a < b`` and ``b > a`` differently (the
    Fraction cross-multiplies in the integer's width, and that wraps), and a
    clause that asked the mirrored question would fire on a plan the decision
    had just made."""
    if held > 0:
        return not target < held
    if held < 0:
        return not held < target
    return True


def _integers_are_doubles(held: float, target: float) -> bool:
    """False only in the corner that remains, the SIZE of a trim: an integer
    that no double represents, beside a float. There the comparisons that
    decide (exact) and the subtraction that sizes the trim (in doubles) are
    made on different numbers, and the two clauses about the size below have
    nothing true to say.

    Two integers are subtracted exactly, so they are never the corner. A
    number that is neither an int nor a float (a numpy fixed-width integer, a
    32-bit float, a Decimal) is subtracted in its own type, and its size is
    not judged at all. A ``bool`` is an int and a numpy ``float64`` is a
    float: both compute as Python's own numbers do, and both are judged."""
    if not (isinstance(held, (int, float)) and isinstance(target, (int, float))):
        return False
    if not (isinstance(held, float) or isinstance(target, float)):
        return True
    try:
        return float(held) == held and float(target) == target
    except OverflowError:
        return False


@deal.ensure(
    lambda _: _.result.verdict in (UNCHANGED, DEFERRED, REFUSED, TRIM),
    message='a resize plan has exactly four verdicts')
@deal.ensure(
    lambda _: ((_.result.verdict == TRIM
                and (_.result.quantity > 0 or not _integers_are_doubles(_.held, _.target))
                and _.result.action in ('SELL', 'BUY') and _.result.reason == '')
               or (_.result.verdict != TRIM and _.result.quantity == 0.0
                   and _.result.action == '')),
    message='only a trim carries an order, and a trim always carries one')
@deal.ensure(
    lambda _: (_.result.reason != '') == (_.result.verdict in (DEFERRED, REFUSED)),
    message='a refusal names its reason and nothing else does')
@deal.ensure(
    lambda _: math.isfinite(_.target) or _.result.verdict == REFUSED,
    message='a target that is not a number was not refused')
@deal.ensure(
    lambda _: (not math.isfinite(_.target) or math.isfinite(_.held)
               or _.result.verdict == DEFERRED),
    message='a position that is not a number was not deferred')
@deal.ensure(
    lambda _: _.result.verdict != UNCHANGED or _.target == _.held,
    message='UNCHANGED for a target that is not the position')
@deal.ensure(
    lambda _: (_.result.verdict != TRIM
               or _.result.action == ('SELL' if _.held > 0 else 'BUY') and _.held != 0),
    message='the trim is on the side that ADDS to the position')
@deal.ensure(
    lambda _: (_.result.verdict != TRIM
               or not _integers_are_doubles(_.held, _.target)
               or _.result.quantity <= abs(_.held)),
    message='a resize would trade more than the position: it crosses zero')
@deal.ensure(
    lambda _: (_.result.verdict != TRIM
               or not (_other_side_of_zero(_.held, _.target)
                       or _beyond_the_position(_.held, _.target))),
    message='a resize grows the position or takes it through zero')
def resize_plan(held: float, target: float) -> ResizePlan:
    """What resizing a signed position of ``held`` to ``target`` may send.

    ``held`` is the SIGNED broker position in the pinned account (> 0 long,
    < 0 short, 0 flat); ``target`` is the signed position asked for.

    The order of the checks is the order they had inline, because it decides
    which refusal a doubly-wrong request gets: target first, then position.

    A TRIM exactly when the target lies between zero and the position (zero
    included, the position excluded). Two comparisons, no product and no
    ``abs()``: neither can underflow or wrap, whatever kind of number the
    caller sent.
    """
    if not math.isfinite(target):
        return ResizePlan(REFUSED, '', 0.0, REASON_TARGET)
    if not math.isfinite(held):
        return ResizePlan(DEFERRED, '', 0.0, REASON_POSITION)
    if target == held:
        return ResizePlan(UNCHANGED, '', 0.0, '')
    if not ((held > 0 and 0 <= target < held) or (held < 0 and held < target <= 0)):
        return ResizePlan(DEFERRED, '', 0.0, REASON_GROWTH)
    action = 'SELL' if held > 0 else 'BUY'
    return ResizePlan(TRIM, action, abs(held - target), '')
