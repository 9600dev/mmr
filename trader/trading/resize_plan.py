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

A KNOWN, STATED GAP (not fixed here: this module is an extraction, and the
behaviour is exactly what was inline)
    "Other side of zero" is decided by the sign of ``held * target``. For two
    non-zero magnitudes below about 1.5e-162 that product underflows to zero,
    the test does not fire, and a target through zero is planned as a trim of
    ``|held| + |target|``. No broker reports a position of that size, so it
    cannot be reached, but the contract below says so explicitly instead of
    claiming more than is true (``_sign_test_is_exact``), and
    tests/invariants/test_resize_plan.py pins the case as an expected failure.

A SECOND CORNER, STATED THE SAME WAY (found in review, 2026-12-10)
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

A THIRD CORNER (found in review, 2026-12-10): NUMBERS WHOSE ARITHMETIC IS NOT
PYTHON'S OWN
    The decision is ``held * target < 0 or abs(target) > abs(held)``. For a
    numpy fixed-width integer both halves can lie: a product wraps, and the
    ``abs()`` of a signed type's minimum is that minimum again, a negative
    number that is "not larger" than anything.

        resize_plan(np.int16(300), -200)      a SELL of 500: 300 x -200 wraps
            to a positive number, so the target through zero is not seen
        resize_plan(0.0, np.int8(-128))       a BUY of 128 from FLAT
        resize_plan(-100.0, np.int16(-32768)) a BUY of 32,668 against a short
            of 100: asked to grow the short, it buys through zero

    The inline code returned exactly these. The first needs a numpy integer as
    the POSITION, which ``Trader._resize_position`` never hands in (it passes
    a sum of Python floats). The other two need one as the TARGET, and that is
    the caller's: the RPC delivers whatever number the client sent, and a
    numpy scalar survives the wire. That is a defect of the arithmetic, older
    than this module, and it is NOT fixed here (WP03-F2: pinned as expected
    failures in tests/invariants/test_resize_plan.py and
    tests/test_resize_server.py).

    Until it is, the clauses that state the harm say nothing about a number
    that is not a Python int or float (``_pythons_own_numbers``, and
    ``_integers_are_doubles`` for the size of the trim) rather than raise
    where the inline code returned. The first version of this contract did
    raise for a flat position and such a target - a different answer on the
    order path, which a behaviour-preserving extraction may not give and
    which was not a reviewed fix: the short's case went through all the same.
    tests/test_money_kernel.py pins what comes back, and that every one of
    these plans IS refused when the same numbers are Python's own.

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


def _sign_test_is_exact(held: float, target: float) -> bool:
    """False only in the stated gap: both non-zero and ``held * target``
    underflowed to zero, so its sign says nothing."""
    return held == 0 or target == 0 or held * target != 0


def _other_side_of_zero(held: float, target: float) -> bool:
    return (held > 0 and target < 0) or (held < 0 and target > 0)


def _integers_are_doubles(held: float, target: float) -> bool:
    """False only in the second stated corner: an integer that no double
    represents, beside a float. There the comparisons that decide (exact) and
    the subtraction that sizes the trim (in doubles) are made on different
    numbers, and the two arithmetic clauses below have nothing true to say.

    Two integers are subtracted exactly, so they are never the corner. A
    number that is neither an int nor a float is not judged at all."""
    if not (isinstance(held, (int, float)) and isinstance(target, (int, float))):
        return False
    if not (isinstance(held, float) or isinstance(target, float)):
        return True
    try:
        return float(held) == held and float(target) == target
    except OverflowError:
        return False


def _pythons_own_numbers(held: float, target: float) -> bool:
    """False in the third stated corner: a number that is neither a Python
    int nor a Python float (a numpy fixed-width integer, a 32-bit float, a
    Decimal). Its products can wrap and the ``abs()`` of its minimum can be
    negative, so the comparisons the decision is made with do not mean what
    the two harm clauses below say, and those clauses have nothing true to
    say about what comes back.

    A ``bool`` is an int and a numpy ``float64`` is a float: both compute as
    Python's own numbers do, and both are judged."""
    return isinstance(held, (int, float)) and isinstance(target, (int, float))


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
               or _.result.action == ('SELL' if _.held > 0 else 'BUY')
               and (_.held != 0 or not _pythons_own_numbers(_.held, _.target))),
    message='the trim is on the side that ADDS to the position')
@deal.ensure(
    lambda _: (_.result.verdict != TRIM or not _sign_test_is_exact(_.held, _.target)
               or not _integers_are_doubles(_.held, _.target)
               or _.result.quantity <= abs(_.held)),
    message='a resize would trade more than the position: it crosses zero')
@deal.ensure(
    lambda _: (_.result.verdict != TRIM or not _pythons_own_numbers(_.held, _.target)
               or not _sign_test_is_exact(_.held, _.target)
               or (abs(_.target) < abs(_.held) and not _other_side_of_zero(_.held, _.target))),
    message='a resize grows the position or takes it through zero')
def resize_plan(held: float, target: float) -> ResizePlan:
    """What resizing a signed position of ``held`` to ``target`` may send.

    ``held`` is the SIGNED broker position in the pinned account (> 0 long,
    < 0 short, 0 flat); ``target`` is the signed position asked for.

    The order of the checks is the order they had inline, because it decides
    which refusal a doubly-wrong request gets: target first, then position.
    """
    if not math.isfinite(target):
        return ResizePlan(REFUSED, '', 0.0, REASON_TARGET)
    if not math.isfinite(held):
        return ResizePlan(DEFERRED, '', 0.0, REASON_POSITION)
    if target == held:
        return ResizePlan(UNCHANGED, '', 0.0, '')
    if held * target < 0 or abs(target) > abs(held):
        return ResizePlan(DEFERRED, '', 0.0, REASON_GROWTH)
    action = 'SELL' if held > 0 else 'BUY'
    return ResizePlan(TRIM, action, abs(held - target), '')
