"""The trader's money kernel as plain functions: examples, and proof that each
extraction is the code it replaced.

``trader/trading/resize_plan.py``, ``gate_valuation.py`` and ``base_amount.py``
were lifted out of ``trading_runtime.py`` unchanged. Three kinds of test here:

  * EXAMPLES for every branch, with numbers that are not units (a short, a
    multiplier of 100, bid != ask != last). The properties in
    tests/invariants say what must hold for all inputs; these say what the
    answer IS for one.

  * EQUIVALENCE: each function against a transcription of the inline code it
    replaced (``trading_runtime.py`` at bb94882, line numbers given), over
    generated inputs that include everything a caller could hand in - None,
    NaN, infinity, IB's -1, zero, text, Decimal, a zero or negative
    multiplier - comparing value, flag, the I/O the caller is told it needs,
    and the exception type when there is one. That is what "behaviour-
    preserving" means, and it is checked rather than argued. The
    transcriptions are frozen: when a rule is deliberately changed (the fix
    for BUG-01), its transcription goes with it.

    ONE RULE HAS BEEN CHANGED, DELIBERATELY (the owner's decision 63,
    2026-12-13): a resize is a trim exactly when the target lies between zero
    and the position, decided by two comparisons instead of a product and an
    ``abs()``. Its transcription (``_resize_inline``) is kept as the OLD rule,
    and every test that compares with it says "equal, except in the corners,
    which are these": a product that underflowed, a product that wrapped, the
    ``abs()`` of a signed minimum, a product the arithmetic refused to make.

  * The contracts hold on whatever ``deal`` generates from the type hints -
    and, because the type hints say ``float`` and callers hand in more than
    floats, NO postcondition fires on any value a function returns, whatever
    kind of number it was given: an integer no double represents, a Decimal,
    a numpy scalar of any width (a fixed-width integer WRAPS; that is where
    the last two false clauses were, 2026-12-10). A postcondition that is
    false for some input is a new exception on the order path where the
    inline code returned a number - so each of these properties also holds
    the function to the transcription of the inline code, value for value
    and exception for exception.

    Where a contract is silent it is silent about the KIND of number only:
    the same wrong plan with Python's own numbers is refused, and that is
    tested here too (``deal.introspection`` hands each clause a result). The
    two clauses of ``resize_plan`` that state its harm - a grow, a target
    through zero, a trim from flat - are silent about no kind of number.

    A complex number and a numpy array are numbers to arithmetic as well, and
    a result that is one makes a clause that reads it RAISE rather than
    answer. Four of the five functions are held to the inline code for those
    kinds too. The fifth, ``aggregate_exposure``, is not the inline code for
    one class of them; that is in production code, and it is pinned here as
    strict expected failures (NEW-WP-03-1), not repaired.
"""

import asyncio
import math
import pathlib
import tempfile
from decimal import Decimal
from fractions import Fraction
from types import SimpleNamespace

import deal
import numpy as np
import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st

from gate_money_fixtures import (
    base_stock, close_trader, direct_order, money_trader, option, quote, stock,
)
from trader.trading import base_amount, gate_valuation, resize_plan as resize_rule
from trader.trading.base_amount import NO_RATE, local_amount, shares_for_base_amount
from trader.trading.gate_valuation import (
    aggregate_exposure, exposure_readable, opening_needs_live_price, opening_valuation,
    tier_live_price, tier_valuation,
)
from trader.trading.order_math import order_notional, whole_shares_for_notional
from trader.trading.resize_plan import ResizePlan, resize_plan
from trader.trading.trading_runtime import _is_transient_refusal

NAN = float('nan')
INF = float('inf')


def _same(a, b):
    """Equal, where NaN equals NaN."""
    if isinstance(a, tuple) and isinstance(b, tuple):
        return len(a) == len(b) and all(_same(x, y) for x, y in zip(a, b))
    if isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b):
        return True
    return a == b


def _outcome(call):
    """What a call did: ('value', result) or ('raised', exception type)."""
    try:
        return ('value', call())
    except Exception as ex:
        return ('raised', type(ex))


# ===========================================================================
# resize_plan
# ===========================================================================

GROWTH = 'DEFERRED: coordinated resize supports reductions; use a reviewed proposal to grow'


@pytest.mark.parametrize(('held', 'target', 'expected'), [
    # a trim: the difference, on the side that reduces
    (100, 60, ResizePlan('TRIM', 'SELL', 40, '')),
    (100, 0, ResizePlan('TRIM', 'SELL', 100, '')),
    (100, -0.0, ResizePlan('TRIM', 'SELL', 100, '')),
    (-100, -60, ResizePlan('TRIM', 'BUY', 40, '')),
    (-100, 0, ResizePlan('TRIM', 'BUY', 100, '')),
    (7.5, 2.25, ResizePlan('TRIM', 'SELL', 5.25, '')),
    (-7.5, -2.25, ResizePlan('TRIM', 'BUY', 5.25, '')),
    # already there
    (100, 100, ResizePlan('UNCHANGED', '', 0.0, '')),
    (-100, -100, ResizePlan('UNCHANGED', '', 0.0, '')),
    (0, 0, ResizePlan('UNCHANGED', '', 0.0, '')),
    (0.0, -0.0, ResizePlan('UNCHANGED', '', 0.0, '')),
    # a grow, a sign cross, an opening from flat
    (100, 100.0001, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (100, 150, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (100, -50, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (100, -100, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (100, -0.0001, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (-100, -150, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (-100, 50, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (0, 5, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (0, -5, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (1e308, -1e308, ResizePlan('DEFERRED', '', 0.0, GROWTH)),        # the product overflows: still a cross
    # not numbers
    (100, NAN, ResizePlan('REFUSED', '', 0.0, 'resize requires finite target and exact conId')),
    (100, INF, ResizePlan('REFUSED', '', 0.0, 'resize requires finite target and exact conId')),
    (100, -INF, ResizePlan('REFUSED', '', 0.0, 'resize requires finite target and exact conId')),
    (NAN, 60, ResizePlan('DEFERRED', '', 0.0, 'DEFERRED: broker position is not finite')),
    (INF, 60, ResizePlan('DEFERRED', '', 0.0, 'DEFERRED: broker position is not finite')),
    (-INF, 60, ResizePlan('DEFERRED', '', 0.0, 'DEFERRED: broker position is not finite')),
    # both wrong: the target is judged first
    (NAN, NAN, ResizePlan('REFUSED', '', 0.0, 'resize requires finite target and exact conId')),
    (INF, -INF, ResizePlan('REFUSED', '', 0.0, 'resize requires finite target and exact conId')),
])
def test_resize_plan_examples(held, target, expected):
    assert resize_plan(held, target) == expected


def test_resize_verdict_names_are_the_four_the_caller_branches_on():
    assert (resize_rule.UNCHANGED, resize_rule.DEFERRED, resize_rule.REFUSED, resize_rule.TRIM) == (
        'UNCHANGED', 'DEFERRED', 'REFUSED', 'TRIM')


def test_a_deferred_resize_is_retryable_and_a_malformed_one_is_not():
    """The refusal text is behaviour: the intent journal files a ``DEFERRED:``
    refusal as RETRYABLE (the same intent can be asked again once the position
    reads properly) and anything else as REJECTED."""
    assert _is_transient_refusal(resize_plan(NAN, 60).reason)
    assert _is_transient_refusal(resize_plan(100, 150).reason)
    assert not _is_transient_refusal(resize_plan(100, NAN).reason)
    assert (resize_rule.REASON_POSITION, resize_rule.REASON_GROWTH, resize_rule.REASON_TARGET) == (
        resize_plan(NAN, 60).reason, resize_plan(100, 150).reason, resize_plan(100, NAN).reason)


def _resize_inline(held, target):
    """trading_runtime.py@bb94882, Trader._resize_position, lines 3863-3882
    (the conId half of the first check and the broker reads left out).

    This is the OLD rule: "a grow" is ``held * target < 0 or abs(target) >
    abs(held)``. ``resize_plan`` decides with two comparisons since decision
    63; the tests below hold it to this transcription everywhere but in the
    corners where the product or the ``abs()`` lied, and name those corners."""
    if not math.isfinite(target):
        return 'resize requires finite target and exact conId'
    if not math.isfinite(held):
        return 'DEFERRED: broker position is not finite'
    if target == held:
        return 'UNCHANGED'
    if held * target < 0 or abs(target) > abs(held):
        return 'DEFERRED: coordinated resize supports reductions; use a reviewed proposal to grow'
    action = 'SELL' if held > 0 else 'BUY'
    trim_qty = abs(held - target)
    return (action, trim_qty)


_any_number = st.one_of(
    st.floats(allow_nan=True, allow_infinity=True, allow_subnormal=True),
    st.floats(min_value=-1e6, max_value=1e6),
    st.integers(min_value=-1000, max_value=1000),
    st.sampled_from([0, 0.0, -0.0, 5e-324, -5e-324, 1e-170, -1e-170, 1e308, -1e308]),
)


def _between_zero_and_the_position(held, target):
    """The rule as it stands since decision 63, written out here: the target
    lies between zero and the position, zero included, the position not."""
    return bool((held > 0 and 0 <= target < held) or (held < 0 and held < target <= 0))


def _differs_only_where_the_product_underflowed(held, target):
    """For Python's own numbers the old rule and the new one give the same
    verdict, side and size - or the same exception - for every pair but one
    kind: both non-zero, on opposite sides of zero, and so small that
    ``held * target`` is zero. There the old rule planned a trim through zero
    and the new one defers."""
    then = _outcome(lambda: _resize_inline(held, target))
    now = _outcome(lambda: _resize_now(held, target))
    if _same(then, now):
        return
    assert held != 0 and target != 0 and held * target == 0, (held, target, then, now)
    assert (held > 0) != (target > 0), (held, target, then, now)
    assert then[0] == 'value' and isinstance(then[1], tuple), (held, target, then, now)
    assert now == ('value', GROWTH), (held, target, then, now)


@settings(max_examples=5000, deadline=None)
@given(held=_any_number, target=_any_number)
@example(held=1e-170, target=-1e-170)
@example(held=-3.647716365040595e-304, target=1.6465652757783702e-304)
@example(held=0.25, target=-5e-324)
@example(held=5e-324, target=5e-324)
@example(held=1e-170, target=5e-324)
@example(held=100.0, target=-100.0)
@example(held=0, target=0.0)
def test_resize_plan_is_the_inline_code_it_replaced(held, target):
    """... except in the corner the old rule had: two magnitudes so small that
    ``held * target`` underflows (a target through zero then read as a trim).
    The extraction preserved it and the spec pinned it as a defect; the rule
    as two comparisons (decision 63) defers it."""
    _differs_only_where_the_product_underflowed(held, target)


@pytest.mark.parametrize(('held', 'target', 'then'), [
    (1e-170, -1e-170, ('SELL', 2e-170)),                                    # twice the position
    (-3.647716365040595e-304, 1.6465652757783702e-304,                      # CrossHair's counterexample
     ('BUY', 3.647716365040595e-304 + 1.6465652757783702e-304)),
    (0.25, -5e-324, ('SELL', 0.25)),            # ... this one happened to flatten the position exactly
    (-0.25, 5e-324, ('BUY', 0.25)),
    (5e-324, -5e-324, ('SELL', 1e-323)),
])
def test_a_target_through_zero_that_an_underflowing_product_hid_is_deferred(held, target, then):
    """The corner, by value: what the old rule planned, and that nothing is
    planned now. A target on the other side of zero is not between zero and
    the position, however small the two numbers are."""
    assert _resize_inline(held, target) == then
    assert resize_plan(held, target) == ResizePlan('DEFERRED', '', 0.0, GROWTH)


@pytest.mark.parametrize(('held', 'target', 'expected'), [
    # same side of zero: the product underflows to zero as well, and the two
    # rules agree (a product of zero never read as "the other side")
    (1e-170, 5e-324, ResizePlan('TRIM', 'SELL', 1e-170, '')),
    (5e-324, 1e-170, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (-1e-170, -5e-324, ResizePlan('TRIM', 'BUY', 1e-170, '')),
    (5e-324, 5e-324, ResizePlan('UNCHANGED', '', 0.0, '')),
])
def test_two_tiny_numbers_on_one_side_of_zero_are_judged_as_any_others(held, target, expected):
    assert resize_plan(held, target) == expected
    assert _resize_inline(held, target) == (
        (expected.action, expected.quantity) if expected.verdict == 'TRIM'
        else 'UNCHANGED' if expected.verdict == 'UNCHANGED' else expected.reason)


# --- an integer that no double represents, beside a float -------------------
#
# The second corner the module states. Python compares an int with a float
# exactly and subtracts them as doubles, so the decision (comparisons) and the
# trim (a subtraction) are made on different numbers. What comes back is what
# the inline arithmetic returned; the contract says nothing about it rather
# than raise (it raised, until a review found it).

@pytest.mark.parametrize(('held', 'target', 'expected'), [
    # the one share between them is lost when the integer is converted
    (9007199254740996.0, 9007199254740995, ResizePlan('TRIM', 'SELL', 0.0, '')),
    (-9007199254740993, -9007199254740992.0, ResizePlan('TRIM', 'BUY', 0.0, '')),
    (1e30, 1000000000000000019884624838653, ResizePlan('TRIM', 'SELL', 0.0, '')),
    # the trim is the double nearest to the position, which is larger than it
    (10 ** 30, 8702.0, ResizePlan('TRIM', 'SELL', 1e30, '')),
    # two integers are subtracted exactly: no corner
    (2 ** 53 + 1, 2 ** 53, ResizePlan('TRIM', 'SELL', 1, '')),
    (10 ** 30, 8702, ResizePlan('TRIM', 'SELL', 10 ** 30 - 8702, '')),
    (-(2 ** 53 + 3), -5, ResizePlan('TRIM', 'BUY', 2 ** 53 - 2, '')),
    # an integer that IS a double behaves as that double
    (100.0, 60, ResizePlan('TRIM', 'SELL', 40.0, '')),
    (2.0 ** 60, 2 ** 59, ResizePlan('TRIM', 'SELL', 2.0 ** 59, '')),
    # and what a caller can really send - a huge integer target beside an
    # ordinary position - is a grow or a cross, as any other number that size
    (100.0, 2 ** 53 + 1, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (100.0, -(2 ** 53 + 1), ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (0.0, 2 ** 64 - 1, ResizePlan('DEFERRED', '', 0.0, GROWTH)),
    (-100.0, -(10 ** 30), ResizePlan('DEFERRED', '', 0.0, GROWTH)),
])
def test_resize_plan_with_an_integer_that_no_double_represents(held, target, expected):
    assert resize_plan(held, target) == expected
    assert _resize_inline(held, target) == (
        (expected.action, expected.quantity) if expected.verdict == 'TRIM' else expected.reason)


@pytest.mark.parametrize(('held', 'target', 'doubles'), [
    (100.0, 60.0, True), (100.0, 60, True), (100, 60.0, True), (100, 60, True),
    (True, 0.5, True), (0, 5.0, True), (2.0 ** 60, 2 ** 59, True),
    (1e30, 1000000000000000019884624838656, True),          # that integer IS the double 1e30
    (2 ** 53 + 1, 2 ** 53, True), (10 ** 30, 8702, True),   # two integers: exact, whatever their size
    (10 ** 400, 5, True),
    (9007199254740996.0, 9007199254740995, False),
    (-9007199254740993, -9007199254740992.0, False),
    (10 ** 30, 8702.0, False),
    (1e30, 1000000000000000019884624838653, False),
    (100.0, 2 ** 53 + 1, False),
    (100.0, 10 ** 400, False),                              # too large to be a double at all
    (10 ** 400, 100.0, False),
    # not Python's arithmetic: no claim either way
    (Decimal('100'), 60.0, False), (100.0, Decimal('60'), False), (Decimal('100'), Decimal('60'), False),
    (Fraction(100), 60, False), (100.0, None, False), ('100', 60.0, False),
    (np.float32(100.0), 60.0, False),
])
def test_the_resize_contract_exempts_only_an_integer_that_is_not_a_double_beside_a_float(
        held, target, doubles):
    assert resize_rule._integers_are_doubles(held, target) is doubles


_whole = st.one_of(
    st.integers(min_value=-2 ** 64, max_value=2 ** 64),
    st.sampled_from([2 ** 53 + 1, -(2 ** 53 + 1), 9007199254740995, 10 ** 17 + 1, 10 ** 30, -10 ** 30,
                     10 ** 400, -10 ** 400]),
)
# A float position of 2**53 shares or more beside an integer one or three away:
# where the corner is.
_beside_a_whole = st.integers(min_value=2 ** 53, max_value=2 ** 64).flatmap(lambda n: st.sampled_from([
    (float(n), n - 1), (float(n), n - 3), (float(n), n + 1), (-float(n), -(n - 1)),
    (n + 1, float(n)), (n - 1, float(n)), (n, float(n) - 2048.0), (float(n) + 2048.0, n),
]))


@settings(max_examples=5000, deadline=None)
@given(case=st.one_of(st.tuples(st.one_of(_any_number, _whole), st.one_of(_any_number, _whole)),
                      _beside_a_whole))
@example(case=(9007199254740996.0, 9007199254740995))
@example(case=(10 ** 30, 8702.0))
@example(case=(1e30, 1000000000000000019884624838653))
@example(case=(-9007199254740993, -9007199254740992.0))
@example(case=(10 ** 400, 1.0))
@example(case=(1.0, 10 ** 400))
def test_resize_plan_is_the_inline_code_whatever_kind_of_whole_number_it_is_given(case):
    """Value or exception type, integers above 2**53 and above 1e308 included:
    no postcondition stands between the caller and what the inline code did.
    (The one corner is the underflowing product, as above: this pool holds the
    tiny floats too. Which huge integers are a trim is decided exactly, by
    Python's own comparison of an int with a float, as it always was.)"""
    held, target = case
    _differs_only_where_the_product_underflowed(held, target)


# --- a number whose arithmetic is not Python's own ---------------------------
#
# A numpy fixed-width integer wraps: a product can come back with the other
# sign, and the abs() of a signed type's minimum is that minimum again, a
# negative number. The OLD rule decided with a product and an abs(), so for
# such numbers it planned trims that were no trims (WP03-F2, BUG-113 / 116 /
# 125): a BUY from flat and a BUY through zero from a short, for a target that
# is a numpy signed integer at its type's minimum; a SELL through zero for a
# numpy position whose product with the target wrapped. A comparison does not
# wrap: the rule as two comparisons (decision 63) defers every one of them.
# The table below says what the old rule returned (``then``, the frozen
# transcription) and what is returned now.
#
# What REMAINS is the size. A trim is still the subtraction, made in the type
# the two numbers have: a 16- or 32-bit float rounds it to its own digits, up
# as well as down. Those rows are the same then and now, and the contract says
# nothing about them rather than raise.

def _same_number(a, b):
    """Equal, for numbers of any kind: NaN equals NaN, and a value equals only
    a value of its own type (the numpy int16 500 is not the int 500: it is
    what a 16-bit subtraction produced)."""
    if isinstance(a, tuple) and isinstance(b, tuple):
        return len(a) == len(b) and all(_same_number(x, y) for x, y in zip(a, b))
    try:
        if a != a and b != b:
            return True
    except Exception:
        pass
    try:
        return type(a) is type(b) and bool(a == b)
    except Exception:
        return repr(a) == repr(b)


def _resize_now(held, target):
    """``resize_plan``'s answer in the terms of the inline code it replaced."""
    plan = resize_plan(held, target)
    return ((plan.action, plan.quantity) if plan.verdict == 'TRIM'
            else 'UNCHANGED' if plan.verdict == 'UNCHANGED' else plan.reason)


def _differs_only_where_the_old_arithmetic_lied(held, target, same):
    """For numbers of any kind: the old rule and the new one did the same -
    the same value, or an exception of the same type - or they differ on ONE
    question, whether this is a trim, and the answer now is the comparisons':

      * not between zero and the position: the old rule planned a trim (a
        product that underflowed or wrapped, the abs() of a signed minimum) or
        raised making the product (a Decimal beside a float, a Python integer
        a fixed-width type cannot hold), and now it is deferred;
      * between zero and the position: the old rule deferred (a product that
        wrapped to a negative number) or raised making the product, and now it
        is the trim the inline subtraction gives - or the exception that
        subtraction raises.

      * the two kinds refuse the comparison the rule asks (a short Decimal
        position beside a numpy integer: the product was made, ``Decimal <
        numpy integer`` raises TypeError): the exception of the comparison,
        where the old rule answered.

    The last two need a number as the POSITION that the call site never hands
    in - a numpy integer, a Decimal (see the property for what it does)."""
    then = _outcome(lambda: _resize_inline(held, target))
    now = _outcome(lambda: _resize_now(held, target))
    if same(then, now):
        return
    inside = _outcome(lambda: _between_zero_and_the_position(held, target))
    if inside[0] == 'raised':
        assert then[0] == 'value' and now == inside, (held, target, then, now, inside)
    elif inside[1]:
        assert then == ('value', GROWTH) or then[0] == 'raised', (held, target, then, now)
        trim = _outcome(lambda: ('SELL' if held > 0 else 'BUY', abs(held - target)))
        assert same(now, trim), (held, target, then, now)
    else:
        assert then[0] == 'raised' or isinstance(then[1], tuple), (held, target, then, now)
        assert same(now, ('value', GROWTH)), (held, target, then, now)


SAME = object()         # "what is returned now is what the old rule returned"


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy scalars overflow, by design
@pytest.mark.parametrize(('held', 'target', 'then', 'now'), [
    # a product that wrapped: the target through zero was not seen (a numpy
    # integer as the POSITION - the order path never hands one in)
    (np.int16(300), -200, ('SELL', np.int16(500)), GROWTH),
    (536, np.int16(-200), ('SELL', np.int16(736)), GROWTH),
    (np.int64(2 ** 62), -751, ('SELL', np.int64(2 ** 62 + 751)), GROWTH),
    # the abs() of a signed minimum is negative, "not larger" than anything
    # (a numpy integer as the TARGET - the caller's, over the RPC): WP03-F2
    (0.0, np.int8(-128), ('BUY', np.float64(128.0)), GROWTH),                  # a BUY from FLAT
    (-0.0, np.int16(-32768), ('BUY', np.float64(32768.0)), GROWTH),
    (0.0, np.int64(-2 ** 63), ('BUY', np.float64(2.0 ** 63)), GROWTH),
    (-100.0, np.int16(-32768), ('BUY', np.float64(32668.0)), GROWTH),          # through zero from a short
    (-63.0, np.int8(-128), ('BUY', np.float64(65.0)), GROWTH),
    (-100.0, np.int8(-128), ('BUY', np.float64(28.0)), GROWTH),                # asked to grow a short, it bought
    # ... flat with no position row at all is the int 0: the old rule's "trim"
    # was -128, which the placement chokepoint then refused as malformed
    (0, np.int8(-128), ('BUY', np.int8(-128)), GROWTH),
    # ... and the other way about, for a numpy integer as the POSITION only: a
    # product that wrapped to a NEGATIVE number hid a target that does lie
    # between zero and the position (100 x 2 is -56 in eight bits)
    (np.int8(100), np.int8(2), GROWTH, ('SELL', np.int8(98))),
    # THE SIZE, which is what remains: a narrower float as the target, and the
    # trim is a number of that width - one share more than is held
    (100.0, np.float32(60.1), ('SELL', np.float32(39.9)), SAME),
    (16777219.0, np.float32(0.0), ('SELL', np.float32(16777220.0)), SAME),
    (2051.0, np.float16(0.0), ('SELL', np.float16(2052.0)), SAME),
    # ... and what was never in a corner although the number is numpy's: any
    # other target beside a float position is computed in doubles
    (100.0, np.int8(60), ('SELL', np.float64(40.0)), SAME),
    (-100.0, np.int16(-60), ('BUY', np.float64(40.0)), SAME),
    (100.0, np.uint8(60), ('SELL', np.float64(40.0)), SAME),
    (100.0, np.int8(-128), GROWTH, SAME),
    (100.0, np.int16(300), GROWTH, SAME),
    (-100.0, np.int8(100), GROWTH, SAME),
    (-100.0, np.int16(-300), GROWTH, SAME),
    (0.0, np.int16(5), GROWTH, SAME),
    (0.0, np.int8(-127), GROWTH, SAME),                                # one above the minimum: a grow
    (0, np.uint64(2 ** 63), GROWTH, SAME),
    (100.0, np.int64(100), 'UNCHANGED', SAME),
])
def test_resize_plan_with_a_number_whose_arithmetic_is_not_pythons_own(held, target, then, now):
    assert _same_number(_resize_inline(held, target), then)
    assert _same_number(_resize_now(held, target), then if now is SAME else now)


@pytest.mark.parametrize(('held', 'target', 'then'), [
    # a Decimal beside a float: the old rule raised making the product. A
    # target that is not between zero and the position is deferred before any
    # arithmetic now; one that is still raises, at the subtraction
    (100.0, Decimal('150'), TypeError), (100.0, Decimal('-60'), TypeError), (0.0, Decimal('5'), TypeError),
])
def test_a_decimal_target_that_is_no_trim_is_deferred_where_the_product_raised(held, target, then):
    assert _outcome(lambda: _resize_inline(held, target)) == ('raised', then)
    assert resize_plan(held, target) == ResizePlan('DEFERRED', '', 0.0, GROWTH)


def test_a_decimal_target_that_is_a_trim_still_raises_at_the_subtraction():
    assert _outcome(lambda: _resize_inline(100.0, Decimal('60'))) == ('raised', TypeError)
    assert _outcome(lambda: resize_plan(100.0, Decimal('60'))) == ('raised', TypeError)


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # the old rule's abs() of a signed minimum
@pytest.mark.parametrize(('held', 'target'), [
    (Decimal('-3'), np.int64(7)), (Decimal('-100'), np.int8(-60)), (Decimal('-3'), np.int16(-32768)),
])
def test_a_short_decimal_position_beside_a_numpy_integer_is_refused_by_the_comparison(held, target):
    """Two kinds that can be multiplied and subtracted, and compared one way
    round only: ``numpy integer < Decimal`` answers, ``Decimal < numpy
    integer`` raises TypeError. The old rule answered for a short Decimal
    position; the rule as comparisons asks ``held < target`` and raises what
    that raises. The server never has a Decimal position (it sums floats), and
    a Decimal TARGET beside its float position compares exactly."""
    assert _outcome(lambda: _resize_inline(held, target))[0] == 'value'
    assert _outcome(lambda: resize_plan(held, target)) == ('raised', TypeError)


def test_a_long_decimal_position_beside_a_numpy_integer_is_judged_as_before():
    assert _resize_inline(Decimal('100'), np.int8(60)) == ('SELL', Decimal('40'))
    assert resize_plan(Decimal('100'), np.int8(60)) == ResizePlan('TRIM', 'SELL', Decimal('40'), '')
    assert _resize_inline(Decimal('100'), np.int16(300)) == GROWTH
    assert resize_plan(Decimal('100'), np.int16(300)) == ResizePlan('DEFERRED', '', 0.0, GROWTH)


def _clauses_that_refuse(function, arguments, result):
    """The messages of the postconditions of ``function`` that refuse
    ``result`` as its answer for ``arguments``."""
    refused = []
    for contract in deal.introspection.get_contracts(function):
        try:
            contract.validate(*arguments, result=result)
        except deal.PostContractError:
            refused.append(contract.message)
    return sorted(refused)


FROM_FLAT = 'the trim is on the side that ADDS to the position'
TOO_MUCH = 'a resize would trade more than the position: it crosses zero'
GROWS = 'a resize grows the position or takes it through zero'


@pytest.mark.parametrize(('held', 'target', 'plan', 'refused_by'), [
    # the three harms, for numbers that are Python's own: each is refused,
    # and by the clause that names it
    (100.0, -50.0, ResizePlan('TRIM', 'SELL', 150.0, ''), [GROWS, TOO_MUCH]),          # through zero
    (-100.0, 50.0, ResizePlan('TRIM', 'BUY', 150.0, ''), [GROWS, TOO_MUCH]),
    (100.0, 150.0, ResizePlan('TRIM', 'SELL', 50.0, ''), [GROWS]),                     # a grow that sells
    (0.0, 5.0, ResizePlan('TRIM', 'BUY', 5.0, ''), [GROWS, TOO_MUCH, FROM_FLAT]),      # an opening from flat
    (0, 5, ResizePlan('TRIM', 'BUY', 5, ''), [GROWS, TOO_MUCH, FROM_FLAT]),
    (100.0, 60.0, ResizePlan('TRIM', 'BUY', 40.0, ''), [FROM_FLAT]),                   # the side that adds
    (-100.0, -60.0, ResizePlan('TRIM', 'SELL', 40.0, ''), [FROM_FLAT]),
    (100.0, 60.0, ResizePlan('TRIM', 'SELL', 140.0, ''), [TOO_MUCH]),                  # more than is held
    # ... the very plans of the third corner, with the same numbers as
    # Python's own (which the function then never returns): all refused
    (300, -200, ResizePlan('TRIM', 'SELL', 500, ''), [GROWS, TOO_MUCH]),
    (0.0, -128.0, ResizePlan('TRIM', 'BUY', 128.0, ''), [GROWS, TOO_MUCH, FROM_FLAT]),
    (0.0, -128, ResizePlan('TRIM', 'BUY', 128.0, ''), [GROWS, TOO_MUCH, FROM_FLAT]),
    (-100.0, -32768.0, ResizePlan('TRIM', 'BUY', 32668.0, ''), [GROWS, TOO_MUCH]),
    (-63.0, -128, ResizePlan('TRIM', 'BUY', 65.0, ''), [GROWS, TOO_MUCH]),
    (-100.0, -128.0, ResizePlan('TRIM', 'BUY', 28.0, ''), [GROWS]),
    # ... and a numpy float64 computes as a Python float does, and is judged
    (np.float64(0.0), np.float64(-128.0), ResizePlan('TRIM', 'BUY', np.float64(128.0), ''),
     [GROWS, TOO_MUCH, FROM_FLAT]),
    (100.0, np.float64(-50.0), ResizePlan('TRIM', 'SELL', np.float64(150.0), ''), [GROWS, TOO_MUCH]),
    # what is right is not refused
    (100.0, 60.0, ResizePlan('TRIM', 'SELL', 40.0, ''), []),
    (-100.0, 0.0, ResizePlan('TRIM', 'BUY', 100.0, ''), []),
    (100.0, 150.0, ResizePlan('DEFERRED', '', 0.0, GROWTH), []),
])
def test_the_resize_contract_refuses_a_plan_that_adds_to_the_position_or_crosses_zero(
        held, target, plan, refused_by):
    assert _clauses_that_refuse(resize_plan, (held, target), plan) == sorted(refused_by)


@pytest.mark.filterwarnings('ignore::RuntimeWarning')
@pytest.mark.parametrize(('held', 'target', 'plan', 'refused_by'), [
    # the plans the old rule returned for numbers that are not Python's own,
    # handed to the contract as it is attached: each is refused, by the clause
    # that names its harm. (Until decision 63 the two harm clauses said nothing
    # about such a number, because the function returned these.)
    (np.int16(300), -200, ResizePlan('TRIM', 'SELL', np.int16(500), ''), [GROWS]),
    (536, np.int16(-200), ResizePlan('TRIM', 'SELL', np.int16(736), ''), [GROWS]),
    (np.int64(2 ** 62), -751, ResizePlan('TRIM', 'SELL', np.int64(2 ** 62 + 751), ''), [GROWS]),
    (0.0, np.int8(-128), ResizePlan('TRIM', 'BUY', np.float64(128.0), ''), [GROWS, FROM_FLAT]),
    (0, np.int8(-128), ResizePlan('TRIM', 'BUY', np.int8(-128), ''), [GROWS, FROM_FLAT]),
    (0.0, np.int64(-2 ** 63), ResizePlan('TRIM', 'BUY', np.float64(2.0 ** 63), ''), [GROWS, FROM_FLAT]),
    (-100.0, np.int16(-32768), ResizePlan('TRIM', 'BUY', np.float64(32668.0), ''), [GROWS]),
    (-63.0, np.int8(-128), ResizePlan('TRIM', 'BUY', np.float64(65.0), ''), [GROWS]),
    (-100.0, np.int8(-128), ResizePlan('TRIM', 'BUY', np.float64(28.0), ''), [GROWS]),
    # ... a narrower float, a Decimal and a rational are judged as well
    (100.0, np.float32(-50.0), ResizePlan('TRIM', 'SELL', np.float32(150.0), ''), [GROWS]),
    (np.float16(100.0), np.float16(150.0), ResizePlan('TRIM', 'SELL', np.float16(50.0), ''), [GROWS]),
    (Decimal('100'), Decimal('150'), ResizePlan('TRIM', 'SELL', Decimal('50'), ''), [GROWS]),
    (Decimal('0'), Decimal('5'), ResizePlan('TRIM', 'BUY', Decimal('5'), ''), [GROWS, FROM_FLAT]),
    (Fraction(-100), Fraction(1, 2), ResizePlan('TRIM', 'BUY', Fraction(201, 2), ''), [GROWS]),
    (np.int8(100), np.int8(60), ResizePlan('TRIM', 'BUY', np.int8(40), ''), [FROM_FLAT]),
    # what is right is not refused, whatever kind of number states it
    (100.0, np.int8(60), ResizePlan('TRIM', 'SELL', np.float64(40.0), ''), []),
    (np.int8(100), np.int8(2), ResizePlan('TRIM', 'SELL', np.int8(98), ''), []),
    (-100.0, np.int16(0), ResizePlan('TRIM', 'BUY', np.float64(100.0), ''), []),
    (Decimal('100'), Decimal('60'), ResizePlan('TRIM', 'SELL', Decimal('40'), ''), []),
])
def test_the_resize_contract_judges_every_kind_of_number(held, target, plan, refused_by):
    """Was ``..._judges_only_numbers_that_are_pythons_own``: the exemption it
    pinned (``_pythons_own_numbers``) no longer exists. The clause about the
    SIZE of a trim (``TOO_MUCH``) is the one that still says nothing about a
    number that is not a Python int or float, and no row here needs it."""
    assert _clauses_that_refuse(resize_plan, (held, target), plan) == sorted(refused_by)


@pytest.mark.filterwarnings('ignore::RuntimeWarning')
@pytest.mark.parametrize(('held', 'target', 'verdict'), [
    (np.int16(300), -200, 'DEFERRED'), (536, np.int16(-200), 'DEFERRED'),
    (np.int64(2 ** 62), -751, 'DEFERRED'),
    (0.0, np.int8(-128), 'DEFERRED'), (0, np.int8(-128), 'DEFERRED'), (0.0, np.int64(-2 ** 63), 'DEFERRED'),
    (-100.0, np.int16(-32768), 'DEFERRED'), (-63.0, np.int8(-128), 'DEFERRED'),
    # the size: still a TRIM, of one share more than is held, and still
    # nothing the contract speaks of
    (16777219.0, np.float32(0.0), 'TRIM'), (2051.0, np.float16(0.0), 'TRIM'),
])
def test_the_resize_contract_says_nothing_about_what_comes_back_in_the_third_corner(held, target, verdict):
    """What the function returns for the numbers of the old third corner: no
    clause objects. Eight of them are no longer a TRIM at all (the rule as
    comparisons defers them); the two that remain are the SIZE of a trim in a
    narrower float, which the owner's decision 63 does not cover."""
    plan = resize_plan(held, target)
    assert plan.verdict == verdict
    if verdict == 'TRIM':
        assert plan.quantity == held + 1, 'the row is here because it sells one share more than is held'
    else:
        assert plan == ResizePlan('DEFERRED', '', 0.0, GROWTH)
    assert _clauses_that_refuse(resize_plan, (held, target), plan) == []


_NUMPY_INTEGERS = (np.int8, np.int16, np.int32, np.int64, np.uint8, np.uint16, np.uint32, np.uint64)
_NUMPY_FLOATS = {np.float16: 16, np.float32: 32, np.float64: 64}


@st.composite
def _numpy_scalar(draw):
    """A numpy scalar of any width: at the ends of its range, near zero, and
    anywhere in between."""
    kind = draw(st.sampled_from([*_NUMPY_INTEGERS, *_NUMPY_FLOATS]))
    if kind in _NUMPY_FLOATS:
        return kind(draw(st.floats(allow_nan=True, allow_infinity=True, width=_NUMPY_FLOATS[kind])))
    low, high = int(np.iinfo(kind).min), int(np.iinfo(kind).max)
    return kind(draw(st.one_of(
        st.sampled_from([low, low + 1, high, high - 1, 0, 1, high // 2 + 1]),
        st.integers(min_value=max(low, -1000), max_value=min(high, 1000)),
        st.integers(min_value=low, max_value=high))))


# What ``Trader._resize_position`` hands in as the position: a sum of Python
# floats, or the int 0 when the account has no row for the instrument.
_position_at_the_call_site = st.one_of(
    st.sampled_from([0, 0.0, -0.0, 100.0, -100.0, 63.0, -63.0, 64.0, -64.0, 127.0, -128.0, 32767.0,
                     -32768.0, 2.0 ** 31, -2.0 ** 31, 2.0 ** 62, -2.0 ** 63, 1e-9, -1e-9, 16777219.0]),
    st.integers(min_value=-10 ** 6, max_value=10 ** 6).map(float),
    st.floats(min_value=-1e6, max_value=1e6),
)


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy scalars overflow, by design
@settings(max_examples=5000, deadline=None)
@given(held=_position_at_the_call_site, target=_numpy_scalar())
@example(held=0.0, target=np.int8(-128))
@example(held=0, target=np.int8(-128))
@example(held=-100.0, target=np.int16(-32768))
@example(held=0.0, target=np.int64(-2 ** 63))
@example(held=100.0, target=np.float32(60.1))
@example(held=100.0, target=np.uint64(2 ** 64 - 1))
def test_resize_plan_is_the_inline_code_for_any_numpy_target_beside_a_position_the_call_site_reads(held, target):
    """What the order path can reach: the position is the server's own read,
    the target is whatever number the client sent. The same plan or the same
    exception as the inline code - never a contract error in between - except
    in ONE direction: a trim the old rule planned for a target that does not
    lie between zero and the position is deferred. Nothing the old rule
    deferred or refused is sent."""
    assert _postcondition_that_fired(lambda: resize_plan(held, target)) is None
    then = _outcome(lambda: _resize_inline(held, target))
    now = _outcome(lambda: _resize_now(held, target))
    if not _same_number(then, now):
        assert then[0] == 'value' and isinstance(then[1], tuple), (held, target, then, now)
        assert now == ('value', GROWTH), (held, target, then, now)
        assert not _between_zero_and_the_position(held, target), (held, target, then, now)


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy scalars overflow, by design
@settings(max_examples=5000, deadline=None)
@given(held=st.one_of(_numpy_scalar(), _position_at_the_call_site),
       target=st.one_of(_numpy_scalar(), _position_at_the_call_site, st.integers(-1000, 1000)))
@example(held=np.int16(300), target=-200)
@example(held=536, target=np.int16(-200))
@example(held=np.int64(2 ** 62), target=-751)
@example(held=np.int8(-128), target=np.int8(-128))
@example(held=np.uint8(200), target=np.int8(-128))
def test_resize_plan_is_the_inline_code_for_numpy_numbers_on_either_side(held, target):
    """... and what it cannot reach: a numpy number as the position too. Equal
    except where the old product or abs() lied, and there the comparisons
    decide - in both directions."""
    assert _postcondition_that_fired(lambda: resize_plan(held, target)) is None
    _differs_only_where_the_old_arithmetic_lied(held, target, _same_number)


_SIGNED_AND_FLOATS = (np.int8, np.int16, np.int32, np.int64, np.float16, np.float32, np.float64)


@st.composite
def _signed_numpy_scalar(draw):
    kind = draw(st.sampled_from(_SIGNED_AND_FLOATS))
    if kind in _NUMPY_FLOATS:
        return kind(draw(st.floats(allow_nan=False, allow_infinity=False, width=_NUMPY_FLOATS[kind])))
    low, high = int(np.iinfo(kind).min), int(np.iinfo(kind).max)
    return kind(draw(st.one_of(
        st.sampled_from([low, low + 1, high, high - 1, 0, 1, -1]),
        st.integers(min_value=max(low, -1000), max_value=min(high, 1000)),
        st.integers(min_value=low, max_value=high))))


def _as_python_holds_it(number):
    return number.item() if isinstance(number, np.generic) else number


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # the SIZE of a trim can still overflow
@settings(max_examples=5000, deadline=None)
@given(held=st.one_of(_signed_numpy_scalar(), _position_at_the_call_site),
       target=st.one_of(_signed_numpy_scalar(), _position_at_the_call_site))
@example(held=0.0, target=np.int8(-128))
@example(held=-100.0, target=np.int16(-32768))
@example(held=-20000.0, target=np.int16(-32768))
@example(held=0.0, target=np.int32(-2 ** 31))
@example(held=np.int16(300), target=np.int16(-200))
@example(held=np.int8(-128), target=np.int8(-127))
@example(held=np.int64(-2 ** 63), target=np.int64(-2 ** 63 + 1))
@example(held=np.float16(100.0), target=np.float32(-1e-45))
def test_a_trim_is_planned_only_for_a_target_between_zero_and_the_position_whatever_numpy_number_states_it(
        held, target):
    """RULE 2 of decision 63, for numpy signed integers and floats of every
    width on either side: a TRIM comes back only when the target lies between
    zero and the position as Python compares the two numbers themselves (an
    int and a float exactly) - and then on the side that reduces. The other
    verdicts send nothing."""
    plan = resize_plan(held, target)
    if plan.verdict != 'TRIM':
        assert (plan.action, plan.quantity) == ('', 0.0)
        return
    exact_held, exact_target = _as_python_holds_it(held), _as_python_holds_it(target)
    assert _between_zero_and_the_position(exact_held, exact_target), (held, target, plan)
    assert plan.action == ('SELL' if exact_held > 0 else 'BUY')


# ===========================================================================
# opening_valuation
# ===========================================================================

@pytest.mark.parametrize(('order', 'expected'), [
    # (action, order_type, limit, live, quantity, multiplier)
    # a BUY limit: its limit bounds it, whatever the market
    (('BUY', 'LIMIT', 9.00, None, 793, 1.0), (7137.0, True)),
    (('BUY', 'LIMIT', 9.00, 10.10, 793, 1.0), (7137.0, True)),
    (('BUY', 'LIMIT', 12.00, 10.10, 595, 1.0), (7140.0, True)),
    (('BUY', 'LIMIT', 5.00, 5.10, 14, 100.0), (7000.0, True)),
    (('BUY', 'LIMIT', 9.00, None, -793, 1.0), (7137.0, True)),            # a size, not a direction
    # a MARKET order: the live price; a limit left in the spec is not on it
    (('BUY', 'MARKET', None, 10.10, 707, 1.0), (7140.7, True)),
    (('BUY', 'MARKET', 0.01, 10.10, 707, 1.0), (7140.7, True)),
    (('SELL', 'MARKET', 99.0, 9.90, 721, 1.0), (7137.9, True)),
    (('BUY', 'MARKET', None, 5.10, 14, 100.0), (7140.0, True)),
    # a SELL limit is a floor: max(live, limit)
    (('SELL', 'LIMIT', 1.00, 9.90, 721, 1.0), (7137.9, True)),
    (('SELL', 'LIMIT', 12.00, 9.90, 595, 1.0), (7140.0, True)),
    (('SELL', 'LIMIT', 0.05, 4.90, 14, 100.0), (6860.0, True)),
    # no live price where one is needed: not evaluable, never the client's limit
    (('SELL', 'LIMIT', 12.00, None, 595, 1.0), (0.0, False)),
    (('SELL', 'MARKET', None, None, 595, 1.0), (0.0, False)),
    (('BUY', 'MARKET', 0.01, None, 595, 1.0), (0.0, False)),
    # a limit that is no limit: None, zero, empty - the order needs a live price
    (('BUY', 'LIMIT', None, 10.10, 100, 1.0), (1010.0, True)),
    (('BUY', 'LIMIT', 0, 10.10, 100, 1.0), (1010.0, True)),
    (('BUY', 'LIMIT', 0.0, None, 100, 1.0), (0.0, False)),
    (('BUY', 'LIMIT', '', None, 100, 1.0), (0.0, False)),
    (('BUY', 'LIMIT', 'nine', 10.10, 100, 1.0), (1010.0, True)),
    # only an exact BUY is a BUY here: the caller normalises the action first
    (('buy', 'LIMIT', 9.00, 10.10, 100, 1.0), (1010.0, True)),
])
def test_opening_valuation_examples(order, expected):
    value, evaluable = opening_valuation(*order)
    assert evaluable is expected[1]
    assert value == pytest.approx(expected[0], rel=1e-12)


@pytest.mark.parametrize(('action', 'order_type', 'limit', 'needs'), [
    ('BUY', 'LIMIT', 9.00, False),          # the one order that is bounded by its own limit
    ('BUY', 'LIMIT', '9', False),
    ('BUY', 'LMT', 9.00, False),            # anything that is not 'MARKET' carries its limit
    ('BUY', 'LIMIT', None, True),
    ('BUY', 'LIMIT', 0, True),
    ('BUY', 'LIMIT', 'nine', True),
    ('BUY', 'MARKET', 9.00, True),
    ('BUY', 'MARKET', None, True),
    ('SELL', 'LIMIT', 9.00, True),
    ('SELL', 'MARKET', None, True),
    ('buy', 'LIMIT', 9.00, True),
])
def test_which_opening_orders_need_a_live_price(action, order_type, limit, needs):
    assert opening_needs_live_price(action, order_type, limit) is needs


def _opening_inline(action, order_type, limit_price, marketable_price, quantity, multiplier):
    """trading_runtime.py@bb94882, Trader._place_expressive_order, lines
    3509-3538. ``marketable_price`` stands for ``await self._marketable_price``
    and is only called where the original called it; returns the two values
    and whether the snapshot was asked for."""
    asked = []
    position_value = 0.0
    position_value_evaluable = False
    limit_value = None
    if order_type != 'MARKET' and limit_price:
        try:
            limit_value = float(limit_price)
        except (TypeError, ValueError):
            limit_value = None
    if limit_value is not None and action == 'BUY':
        position_value = abs(float(quantity) * limit_value) * multiplier
        position_value_evaluable = True
    else:
        asked.append(True)
        live = marketable_price
        if live is not None:
            price = max(live, limit_value) if limit_value is not None else live
            position_value = abs(float(quantity)) * price * multiplier
            position_value_evaluable = True
    return (position_value, position_value_evaluable), bool(asked)


# Integers that no double represents (the RPC carries an integer as an
# integer), and one too large to be a double at all.
_BEYOND_A_DOUBLE = [2 ** 53 + 1, 9007199254740995, 10 ** 17 + 1, 2 ** 64 - 1, -(2 ** 53 + 1)]
_TOO_LARGE = 10 ** 400

_odd = st.sampled_from([None, NAN, INF, -INF, -1.0, 0.0, -0.0, 'abc', '12.5', '', Decimal('10.25'),
                        7, 0, True, False, 1.7976931348623157e308, 5e-324, *_BEYOND_A_DOUBLE])
_limit = st.one_of(_odd, st.floats(allow_nan=True, allow_infinity=True),
                   st.floats(min_value=0.01, max_value=1e6), st.just(_TOO_LARGE))
_live = st.one_of(st.none(), st.floats(min_value=1e-3, max_value=1e6),
                  st.floats(allow_nan=True, allow_infinity=True),
                  st.sampled_from([*_BEYOND_A_DOUBLE, _TOO_LARGE, 7]))
_quantity = st.one_of(st.floats(allow_nan=True, allow_infinity=True),
                      st.floats(min_value=-1e6, max_value=1e6),
                      st.integers(min_value=-5, max_value=10**6),
                      st.sampled_from([0, 0.0, -0.0, NAN, 1e308, 5e-324, '10', 'ten', None,
                                       *_BEYOND_A_DOUBLE, _TOO_LARGE]))
_multiplier = st.one_of(st.floats(allow_nan=True, allow_infinity=True),
                        st.sampled_from([1.0, 100.0, 0.0, -1.0, 0.001, NAN, 100, *_BEYOND_A_DOUBLE,
                                         _TOO_LARGE]))


@settings(max_examples=5000, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL', 'buy', 'HOLD', '']),
       order_type=st.sampled_from(['MARKET', 'LIMIT', 'MKT', 'LMT', 'market', '']),
       limit=_limit, live=_live, quantity=_quantity, multiplier=_multiplier)
def test_opening_valuation_is_the_inline_code_it_replaced(
        action, order_type, limit, live, quantity, multiplier):
    then = _outcome(lambda: _opening_inline(action, order_type, limit, live, quantity, multiplier))

    def now():
        needs = opening_needs_live_price(action, order_type, limit)
        return opening_valuation(action, order_type, limit, live if needs else None,
                                 quantity, multiplier), needs

    assert _same(then, _outcome(now))


# ===========================================================================
# tier_valuation
# ===========================================================================

QUOTE = dict(bid=9.90, ask=10.10, last=10.00, close=9.50)


@pytest.mark.parametrize(('quote', 'order', 'expected'), [
    # (action, order_type, limit, quantity, multiplier[, anchor, limit_pushes_up])
    (QUOTE, ('BUY', 'MARKET', None, 10, 1.0), (101.0, True)),
    (QUOTE, ('SELL', 'MARKET', None, 10, 1.0), (99.0, True)),
    (QUOTE, (' sell ', 'MARKET', None, 10, 1.0), (99.0, True)),
    (QUOTE, ('SELL', 'LIMIT', 1.00, 10, 1.0), (99.0, True)),
    (QUOTE, ('SELL', 'LIMIT', 12.00, 10, 1.0), (120.0, True)),
    (QUOTE, ('BUY', 'LIMIT', 9.00, 10, 1.0), (101.0, True)),
    (QUOTE, ('BUY', 'MARKET', 99.0, 10, 1.0), (101.0, True)),
    (QUOTE, ('BUY', 'LMT', 99.0, 10, 1.0), (990.0, True)),
    (QUOTE, ('BUY', 'MARKET', None, 6, 100.0), (6060.0, True)),
    (QUOTE, ('BUY', 'MARKET', None, -6, 100.0), (6060.0, True)),
    (QUOTE, ('BUY', 'LIMIT', 99.0, 10, 1.0, 'last', False), (100.0, True)),
    (QUOTE, ('BUY', 'LIMIT', 99.0, 10, 1.0, 'last', True), (990.0, True)),
    (QUOTE, ('BUY', 'LIMIT', 99.0, 10, 1.0, 'marketable', False), (101.0, True)),
    (dict(QUOTE, ask=NAN), ('BUY', 'MARKET', None, 10, 1.0), (100.0, True)),
    (dict(QUOTE, ask=None, last=-1.0), ('BUY', 'MARKET', None, 10, 1.0), (95.0, True)),
    (dict(QUOTE, last=None), ('BUY', 'MARKET', None, 10, 1.0, 'last'), (101.0, True)),
    (dict(QUOTE, last=None, ask=0.0), ('BUY', 'MARKET', None, 10, 1.0, 'last'), (95.0, True)),
    (dict(bid=NAN, ask=NAN, last=None, close=None), ('SELL', 'LIMIT', 1.00, 20, 1.0), (0.0, False)),
    (dict(bid=None, ask=None, last=None, close=None), ('BUY', 'LIMIT', 1.00, 20, 1.0), (0.0, False)),
    (QUOTE, ('BUY', 'MARKET', None, 1, NAN), (0.0, False)),
    (QUOTE, ('BUY', 'MARKET', None, 1, 0.0), (0.0, False)),
    (QUOTE, ('BUY', 'MARKET', None, 0, 1.0), (0.0, False)),
    (QUOTE, ('BUY', 'MARKET', None, NAN, 1.0), (0.0, False)),
])
def test_tier_valuation_examples(quote, order, expected):
    action, order_type, limit, quantity, multiplier, *options = order
    keywords = dict(zip(('anchor', 'limit_pushes_up'), options))
    notional, evaluable = tier_valuation(quote['bid'], quote['ask'], quote['last'], quote['close'],
                                         action, order_type, limit, quantity, multiplier, **keywords)
    assert evaluable is expected[1]
    assert notional == pytest.approx(expected[0], rel=1e-12)


def _tier_inline(tick, action, order_type, limit_price, quantity, multiplier,
                 anchor='marketable', limit_pushes_up=True):
    """trading_runtime.py@bb94882, Trader._tier_notional, lines 1928-1970 (the
    snapshot request and the currency conversion left out)."""
    act = str(action).strip().upper()
    snapshot_price = None
    try:
        marketable = tick.ask if act == 'BUY' else tick.bid
        last = getattr(tick, 'last', None)
        candidates = ((last, marketable) if anchor == 'last' else (marketable, last))
        for candidate in (*candidates, getattr(tick, 'close', None)):
            try:
                price = float(candidate)
            except (TypeError, ValueError):
                continue
            if math.isfinite(price) and price > 0:
                snapshot_price = price
                break
    except Exception:
        pass
    limit_val = None
    if limit_pushes_up and str(order_type).strip().upper() != 'MARKET':
        try:
            lp = float(limit_price)
            if math.isfinite(lp) and lp > 0:
                limit_val = lp
        except (TypeError, ValueError):
            pass
    if snapshot_price is None:
        return (0.0, False)
    price = max(snapshot_price, limit_val) if limit_val is not None else snapshot_price
    return order_notional((price,), quantity, multiplier)


_tick_price = st.one_of(_odd, st.floats(allow_nan=True, allow_infinity=True),
                        st.floats(min_value=0.01, max_value=1e6))


@settings(max_examples=5000, deadline=None)
@given(bid=_tick_price, ask=_tick_price, last=_tick_price, close=_tick_price,
       action=st.sampled_from(['BUY', 'SELL', 'buy', ' sell ', 'Buy', 'HOLD', '', 'BUY ']),
       order_type=st.sampled_from(['MARKET', 'LIMIT', 'MKT', 'LMT', ' market ', 'limit', '']),
       limit=_tick_price, quantity=_quantity, multiplier=_multiplier,
       anchor=st.sampled_from(['marketable', 'last', 'other']), pushes=st.booleans())
def test_tier_valuation_is_the_inline_code_it_replaced(
        bid, ask, last, close, action, order_type, limit, quantity, multiplier, anchor, pushes):
    tick = SimpleNamespace(bid=bid, ask=ask, last=last, close=close)
    then = _outcome(lambda: tuple(_tier_inline(tick, action, order_type, limit, quantity, multiplier,
                                               anchor, pushes)))
    now = _outcome(lambda: tuple(tier_valuation(bid, ask, last, close, action, order_type, limit,
                                                quantity, multiplier, anchor=anchor,
                                                limit_pushes_up=pushes)))
    assert _same(then, now)


# --- the live price the tier anchors on, and how lazily it is found ---------

class _Uncoercible:
    """float() raises something that is neither TypeError nor ValueError."""

    def __float__(self):
        raise RuntimeError('no float here')


@pytest.mark.parametrize(('quote', 'action', 'anchor', 'price'), [
    (QUOTE, 'BUY', 'marketable', 10.10),                      # a BUY pays the ask
    (QUOTE, 'SELL', 'marketable', 9.90),                      # a SELL receives the bid
    (QUOTE, ' buy ', 'marketable', 10.10),
    (QUOTE, 'HOLD', 'marketable', 9.90),                      # anything that is not a BUY: the bid
    (QUOTE, 'BUY', 'last', 10.00),                            # the budget anchor: the last trade first
    (QUOTE, 'SELL', 'last', 10.00),
    (QUOTE, 'BUY', 'anything-else', 10.10),
    (dict(QUOTE, ask=NAN), 'BUY', 'marketable', 10.00),       # then the last trade
    (dict(QUOTE, ask=-1.0, last=0.0), 'BUY', 'marketable', 9.50),     # then the close
    (dict(QUOTE, last=None), 'BUY', 'last', 10.10),           # the last anchor falls back to the side
    (dict(QUOTE, last=None, bid=INF), 'SELL', 'last', 9.50),
    (dict(QUOTE, ask='10.10'), 'BUY', 'marketable', 10.10),   # a price as text is a price
    (dict(QUOTE, ask=Decimal('10.10')), 'BUY', 'marketable', 10.10),
    (dict(bid=NAN, ask=NAN, last=None, close=None), 'BUY', 'marketable', None),
    (dict(bid=9.90, ask=None, last=-1.0, close=0.0), 'BUY', 'marketable', None),    # only the other side
    (dict(bid=None, ask=None, last=None, close=None), 'SELL', 'last', None),
])
def test_the_live_price_the_tier_anchors_on(quote, action, anchor, price):
    found = tier_live_price(quote['bid'], quote['ask'], quote['last'], quote['close'], action, anchor)
    assert found == price
    assert price is None or type(found) is float


@pytest.mark.parametrize(('quote', 'action', 'anchor', 'price'), [
    # a field AFTER the first usable one is never looked at
    (dict(QUOTE, last=10 ** 400), 'BUY', 'marketable', 10.10),
    (dict(QUOTE, close=_Uncoercible()), 'BUY', 'marketable', 10.10),
    (dict(QUOTE, ask=_Uncoercible()), 'SELL', 'marketable', 9.90),     # the other side: never read
    (dict(QUOTE, ask=10 ** 400, bid=_Uncoercible()), 'BUY', 'last', 10.00),
    (dict(QUOTE, ask=NAN, close=10 ** 400), 'BUY', 'marketable', 10.00),
])
def test_the_walk_over_the_quote_stops_at_the_first_price(quote, action, anchor, price):
    assert tier_live_price(quote['bid'], quote['ask'], quote['last'], quote['close'],
                           action, anchor) == price
    # ... and neither the valuation nor its contract goes back for the rest
    assert tier_valuation(quote['bid'], quote['ask'], quote['last'], quote['close'], action,
                          'MARKET', None, 10, 1.0, anchor=anchor) == (
        pytest.approx(10 * price, rel=1e-12), True)


@pytest.mark.parametrize(('quote', 'action', 'anchor', 'error'), [
    # a field BEFORE the first usable one that cannot be coerced at all raises:
    # the caller walks the quote inside its guard so that this is "no price"
    (dict(QUOTE, ask=10 ** 400), 'BUY', 'marketable', OverflowError),
    (dict(QUOTE, bid=_Uncoercible()), 'SELL', 'marketable', RuntimeError),
    (dict(QUOTE, last=10 ** 400), 'BUY', 'last', OverflowError),
    (dict(QUOTE, ask=NAN, last=_Uncoercible()), 'BUY', 'marketable', RuntimeError),
    (dict(QUOTE, ask=None, last=None, close=-(10 ** 400)), 'BUY', 'marketable', OverflowError),
])
def test_a_field_that_cannot_be_coerced_at_all_raises_out_of_the_walk(quote, action, anchor, error):
    with pytest.raises(error):
        tier_live_price(quote['bid'], quote['ask'], quote['last'], quote['close'], action, anchor)
    with pytest.raises(error):
        tier_valuation(quote['bid'], quote['ask'], quote['last'], quote['close'], action,
                       'MARKET', None, 10, 1.0, anchor=anchor)


def _tier_as_the_call_site_runs_it(tick, action, order_type, limit_price, quantity, multiplier,
                                   anchor='marketable', limit_pushes_up=True):
    """``Trader._tier_notional`` as it is now (the snapshot request and the
    currency conversion left out): only the side the order trades against is
    read, the quote is walked once inside the guard, and what fails there is
    "no live price"."""
    act = str(action).strip().upper()
    bid = ask = last = close = None
    try:
        if act == 'BUY':
            ask = tick.ask
        else:
            bid = tick.bid
        last, close = getattr(tick, 'last', None), getattr(tick, 'close', None)
        tier_live_price(bid, ask, last, close, act, anchor)
    except Exception:
        bid = ask = last = close = None
    return tier_valuation(bid, ask, last, close, act, order_type, limit_price, quantity, multiplier,
                          anchor=anchor, limit_pushes_up=limit_pushes_up)


_ABSENT = object()
_any_tick_field = st.one_of(_tick_price, st.sampled_from([_TOO_LARGE, -_TOO_LARGE]),
                            st.builds(_Uncoercible), st.just(_ABSENT))


@settings(max_examples=5000, deadline=None)
@given(bid=_any_tick_field, ask=_any_tick_field, last=_any_tick_field, close=_any_tick_field,
       action=st.sampled_from(['BUY', 'SELL', 'buy', ' sell ', 'Buy', 'HOLD', '', 'BUY ']),
       order_type=st.sampled_from(['MARKET', 'LIMIT', 'MKT', 'LMT', ' market ', 'limit', '']),
       limit=st.one_of(_tick_price, st.just(_TOO_LARGE)), quantity=_quantity, multiplier=_multiplier,
       anchor=st.sampled_from(['marketable', 'last', 'other']), pushes=st.booleans())
@example(bid=_ABSENT, ask=10.10, last=10.00, close=9.50, action='BUY', order_type='MARKET',
         limit=None, quantity=10, multiplier=1.0, anchor='marketable', pushes=True)
@example(bid=9.90, ask=_TOO_LARGE, last=10.00, close=9.50, action='BUY', order_type='MARKET',
         limit=None, quantity=10, multiplier=1.0, anchor='marketable', pushes=True)
@example(bid=9.90, ask=_TOO_LARGE, last=10.00, close=9.50, action='BUY', order_type='LIMIT',
         limit=99.0, quantity=10, multiplier=1.0, anchor='last', pushes=False)
def test_the_tier_as_the_call_site_runs_it_is_the_inline_code_for_any_snapshot_object(
        bid, ask, last, close, action, order_type, limit, quantity, multiplier, anchor, pushes):
    """The pure valuation alone is NOT the inline code for a quote it cannot
    read (it raises; the inline loop stood inside a guard). With the call
    site's guard around the walk it is: snapshots with missing attributes,
    fields that are not numbers, fields that cannot be coerced at all. The
    real method is held to the same in tests/test_tier_wiring.py."""
    tick = SimpleNamespace(**{name: value for name, value in
                              (('bid', bid), ('ask', ask), ('last', last), ('close', close))
                              if value is not _ABSENT})
    then = _outcome(lambda: tuple(_tier_inline(tick, action, order_type, limit, quantity, multiplier,
                                               anchor, pushes)))
    now = _outcome(lambda: tuple(_tier_as_the_call_site_runs_it(
        tick, action, order_type, limit, quantity, multiplier, anchor, pushes)))
    assert _same(then, now)


# ===========================================================================
# aggregate_exposure
# ===========================================================================

@pytest.mark.parametrize(('order', 'expected'), [
    # (held, action, quantity, pending, order_value)
    ((0, 'BUY', 100, 0.0, 1414.0), 1414.0),                 # from flat: the order itself
    ((100, 'BUY', 41, 0.0, 579.74), 1993.74),               # 141 shares at 14.14
    ((-100, 'SELL', 44, 0.0, 609.84), 1995.84),             # a short plus a SELL: 144 shares
    ((-100, 'SELL', 100, 0.0, 1386.0), 2772.0),             # "short 100 plus SELL 100 is 200 shares"
    ((0, 'BUY', 58, 100.0, 730.8), 1990.8),                 # 100 already working on this side
    ((-37.5, 'SELL', 106, 0.0, 1469.16), 1988.91),
    ((0, 'buy', 100, 0.0, 1414.0), 1414.0),
    # an order against the position: what is left of it
    ((-100, 'BUY', 30, 0.0, 300.0), 700.0),
    ((100, 'SELL', 130, 0.0, 1300.0), 300.0),
    ((100, 'SELL', 100, 0.0, 1000.0), 0.0),
])
def test_aggregate_exposure_examples(order, expected):
    assert aggregate_exposure(*order) == pytest.approx(expected, rel=1e-12)


@pytest.mark.parametrize('order', [
    (None, 'BUY', 100, 0.0, 1414.0),
    (NAN, 'BUY', 100, 0.0, 1414.0),
    (INF, 'SELL', 100, 0.0, 1414.0),
    (-INF, 'SELL', 100, 0.0, 1414.0),
    (100, 'BUY', 0, 0.0, 1414.0),
    (100, 'BUY', -5, 0.0, 1414.0),
    (100, 'BUY', -0.0, 0.0, 1414.0),
])
def test_an_exposure_that_cannot_be_computed_is_nan(order):
    assert math.isnan(aggregate_exposure(*order))
    assert exposure_readable(order[0], order[2]) is False


@pytest.mark.parametrize(('held', 'quantity'), [(0, 1), (0.0, 0.001), (-100, 5), (100.5, 5), (1e12, 1e-9)])
def test_an_exposure_that_can_be_computed_is_readable(held, quantity):
    assert exposure_readable(held, quantity) is True


def _aggregate_inline(held, action, quantity, working, order_value):
    """trading_runtime.py@bb94882, Trader.aggregate_position_value, lines
    1689-1702. ``working`` stands for the working-order read and is only
    called where the original read the book."""
    if held is None or not math.isfinite(held) or quantity <= 0:
        return float('nan')
    sign = 1 if str(action).upper() == 'BUY' else -1
    pending = working()
    return abs(held + sign * (quantity + pending)) * (order_value / quantity)


_whole_or_too_large = st.sampled_from([*_BEYOND_A_DOUBLE, _TOO_LARGE, 7, 0, True])
_held = st.one_of(st.none(), st.floats(allow_nan=True, allow_infinity=True),
                  st.floats(min_value=-1e6, max_value=1e6), st.integers(min_value=-1000, max_value=1000),
                  _whole_or_too_large)


@settings(max_examples=5000, deadline=None)
@given(held=_held, action=st.sampled_from(['BUY', 'SELL', 'buy', 'Sell', ' BUY', '']),
       quantity=st.one_of(st.floats(allow_nan=True, allow_infinity=True),
                          st.floats(min_value=-10, max_value=1e6), st.integers(-3, 1000),
                          st.sampled_from(['10', None]), _whole_or_too_large),
       pending=st.one_of(st.floats(min_value=0, max_value=1e6),
                         st.floats(allow_nan=True, allow_infinity=True), _whole_or_too_large),
       order_value=st.one_of(st.floats(min_value=0, max_value=1e9),
                             st.floats(allow_nan=True, allow_infinity=True), _whole_or_too_large))
def test_aggregate_exposure_is_the_inline_code_it_replaced(held, action, quantity, pending, order_value):
    """Value, exception type, and whether the working-order book is read."""
    then_reads, now_reads = [], []

    def then():
        return _aggregate_inline(held, action, quantity,
                                 lambda: then_reads.append(1) or pending, order_value)

    def now():                                  # Trader.aggregate_position_value, as it is now
        working = 0.0
        if exposure_readable(held, quantity):
            now_reads.append(1)
            working = pending
        return aggregate_exposure(held, action, quantity, working, order_value)

    assert _same(_outcome(then), _outcome(now))
    assert then_reads == now_reads


# ===========================================================================
# base_amount
# ===========================================================================

@pytest.mark.parametrize(('amount', 'rate', 'expected'), [
    (1420.0, 1.40, 1420.0 / 1.40),          # 1,014.29 USD
    (1420.0, 1.0, 1420.0),
    (1420.0, 0.5, 2840.0),                  # a currency worth half a base unit
    (0.0, 1.40, 0.0),
    (1420, 2, 710.0),
])
def test_a_base_amount_is_divided_by_the_rate(amount, rate, expected):
    assert local_amount(amount, rate) == expected


@pytest.mark.parametrize('rate', [None, 0, 0.0, -0.0, -1.40, -INF])
def test_no_usable_rate_is_no_amount(rate):
    assert local_amount(1420.0, rate) is None


@pytest.mark.parametrize(('order', 'shares'), [
    # (amount_base, price_local, base_per_local, multiplier)
    ((1420.0, 10.10, 1.40, 1.0), 100),
    ((1420.0, 9.90, 1.40, 1.0), 102),
    ((2900.0, 5.10, 1.40, 100.0), 4),
    ((1420.0, 14.10, 1.0, 1.0), 100),
    ((14.14, 10.10, 1.40, 1.0), 1),
    ((1420.0, 10.10, 0.5, 1.0), 281),       # 2,840 / 10.10
])
def test_shares_for_a_base_amount(order, shares):
    assert shares_for_base_amount(*order) == shares
    amount, price, rate, multiplier = order
    assert shares == whole_shares_for_notional(amount / rate, price, multiplier)


def test_shares_for_a_base_amount_defaults_to_a_multiplier_of_one():
    assert shares_for_base_amount(1420.0, 10.10, 1.40) == 100


@pytest.mark.parametrize(('order', 'message'), [
    ((1420.0, 10.10, None, 1.0), NO_RATE),
    ((1420.0, 10.10, 0.0, 1.0), NO_RATE),
    ((1420.0, 10.10, -1.40, 1.0), NO_RATE),
    ((14.13, 10.10, 1.40, 1.0), 'does not cover one whole share'),
    ((700.0, 5.10, 1.40, 100.0), 'does not cover one whole share'),
    ((1420.0, NAN, 1.40, 1.0), 'price must be a finite number > 0'),
    ((1420.0, 0.0, 1.40, 1.0), 'price must be a finite number > 0'),
    ((NAN, 10.10, 1.40, 1.0), 'amount must be a finite number > 0'),
    ((-5.0, 10.10, 1.40, 1.0), 'amount must be a finite number > 0'),
    ((1420.0, 10.10, NAN, 1.0), 'amount must be a finite number > 0'),     # a NaN rate is a NaN amount
    ((1420.0, 10.10, 1.40, 0.0), 'multiplier must be a finite number > 0'),
])
def test_what_cannot_be_sized_raises_and_names_why(order, message):
    with pytest.raises(ValueError, match=message):
        shares_for_base_amount(*order)


def test_the_refusal_text_is_the_one_the_order_path_reports():
    assert NO_RATE == 'Cannot size base-currency amount: FX rate unavailable'
    assert base_amount.NO_RATE is NO_RATE


def _amount_inline(equity_amount, base_per_local):
    """trading_runtime.py@bb94882, Trader._place_order_simple, lines 4227-4230."""
    if base_per_local is None or base_per_local <= 0:
        return 'Cannot size base-currency amount: FX rate unavailable'
    return equity_amount / base_per_local


@pytest.mark.parametrize(('amount', 'rate', 'expected'), [
    (2 ** 53 + 1, 1.0, 9007199254740992.0),            # one below the integer: the nearest double
    (9007199254740995, 1.0, 9007199254740996.0),       # one above it
    (2 ** 53 + 1, 1, 9007199254740992.0),              # an integer rate: the quotient is rounded the same way
    (2 ** 53 + 1, True, 9007199254740992.0),
    (10 ** 30, 1.0, 1e30),
    (10 ** 17 + 1, 1.40, 1e17 / 1.40),
    (2 ** 53 + 1, 0.5, 2.0 ** 54),
    (2 ** 64 - 1, 0.9999999999999999, 2.0 ** 64 / 0.9999999999999999),
])
def test_an_integer_amount_is_divided_as_the_double_nearest_to_it(amount, rate, expected):
    """The RPC accepts an integer amount; one above 2**53 is not exactly any
    double. The quotient is what the inline division gave - and it comes back:
    a contract clause that compared it with the INTEGER raised instead, at a
    rate of exactly 1, i.e. for every instrument in the account's currency."""
    assert local_amount(amount, rate) == expected == _amount_inline(amount, rate)


@settings(max_examples=3000, deadline=None)
@given(amount=st.one_of(st.floats(allow_nan=True, allow_infinity=True),
                        st.floats(min_value=0, max_value=1e9), st.integers(-5, 10**7),
                        st.integers(min_value=2 ** 53, max_value=2 ** 64),
                        st.sampled_from(['1420', Decimal('1420'), Decimal('0.1'), True, 10 ** 30,
                                         *_BEYOND_A_DOUBLE, _TOO_LARGE])),
       rate=st.one_of(st.none(), st.floats(allow_nan=True, allow_infinity=True),
                      st.floats(min_value=0.001, max_value=1000), st.integers(-2, 5),
                      st.sampled_from(['1.4', Decimal('1.4'), Decimal('1'), 1.0, 1.0, 1, True,
                                       0.9999999999999999, 1.0000000000000002, 0.73,
                                       2 ** 53 + 1, _TOO_LARGE])))
@example(amount=2 ** 53 + 1, rate=1.0)
@example(amount=9007199254740995, rate=1.0)
@example(amount=10 ** 30, rate=True)
@example(amount=Decimal('0.1'), rate=1)
@example(amount=2 ** 53 + 1, rate=Decimal('1'))
def test_local_amount_is_the_inline_code_it_replaced(amount, rate):
    then = _outcome(lambda: _amount_inline(amount, rate))

    def now():
        local = local_amount(amount, rate)
        return NO_RATE if local is None else local

    assert _same(then, _outcome(now))


# ===========================================================================
# The contract clauses have teeth
# ===========================================================================
#
# A postcondition is only worth what it would refuse. Each clause below is
# handed a result that commits the harm it names and must say no - and the
# right result, and must say yes. (The clauses are private helpers of the
# modules; they are tested directly because a clause that quietly accepts
# everything looks exactly like one that is satisfied.)

@pytest.mark.parametrize(('held', 'target', 'plan', 'refused_by'), [
    # the plans the old rule returned where the product underflowed, handed to
    # the contract as it is attached: refused, like any other trim through zero
    (1e-170, -1e-170, ResizePlan('TRIM', 'SELL', 2e-170, ''), [GROWS, TOO_MUCH]),
    (-3.647716365040595e-304, 1.6465652757783702e-304,
     ResizePlan('TRIM', 'BUY', 3.647716365040595e-304 + 1.6465652757783702e-304, ''), [GROWS, TOO_MUCH]),
    (5e-324, -5e-324, ResizePlan('TRIM', 'SELL', 1e-323, ''), [GROWS, TOO_MUCH]),
    (0.25, -5e-324, ResizePlan('TRIM', 'SELL', 0.25, ''), [GROWS]),     # no larger than the position: still
    (-0.25, 5e-324, ResizePlan('TRIM', 'BUY', 0.25, ''), [GROWS]),      # a target on the other side of zero
    # two tiny numbers on ONE side of zero: a trim, and not refused
    (1e-170, 5e-324, ResizePlan('TRIM', 'SELL', 1e-170, ''), []),
    (1e-150, 1e-151, ResizePlan('TRIM', 'SELL', 9e-151, ''), []),
])
def test_the_resize_contract_has_no_exemption_for_a_product_that_underflows(held, target, plan, refused_by):
    """Was ``..._exempts_only_the_underflowing_sign_test``: the exemption it
    pinned (``_sign_test_is_exact``) no longer exists, because the decision
    makes no product. The contract judges every pair of numbers."""
    assert _clauses_that_refuse(resize_plan, (held, target), plan) == sorted(refused_by)


@pytest.mark.parametrize(('held', 'target', 'other_side'), [
    (100.0, -50.0, True), (-100.0, 50.0, True), (1e-170, -1e-170, True), (-1e-170, 1e-170, True),
    (1.0, -100.0, True), (-100.0, 1.0, True), (100.0, -1.0, True), (-1.0, 100.0, True),
    (100.0, 50.0, False), (-100.0, -50.0, False), (100.0, 0.0, False), (100.0, -0.0, False),
    (-100.0, 0.0, False), (-100.0, -0.0, False),
    (0.0, 5.0, False), (0.0, -5.0, False), (0.0, 0.0, False),
])
def test_the_resize_contract_knows_the_other_side_of_zero(held, target, other_side):
    assert resize_rule._other_side_of_zero(held, target) is other_side


@pytest.mark.parametrize(('order', 'result', 'holds'), [
    # (action, order_type, limit, live, quantity, multiplier), (value, evaluable)
    (('SELL', 'LIMIT', 1.00, 9.90, 721, 1.0), (721 * 9.90 * 1.0, True), True),
    (('SELL', 'LIMIT', 1.00, 9.90, 721, 1.0), (721.0, True), False),         # valued at its own limit
    (('SELL', 'LIMIT', 12.00, 9.90, 595, 1.0), (7140.0, True), True),
    (('BUY', 'MARKET', 0.01, 10.10, 707, 1.0), (7.07, True), False),         # valued at a stray limit
    (('BUY', 'MARKET', None, 10.10, 707, 1.0), (707 * 10.10 * 1.0, True), True),
    (('BUY', 'MARKET', None, 5.10, 14, 100.0), (71.4, True), False),         # the multiplier dropped
    (('BUY', 'MARKET', None, 5.10, 14, 100.0), (0.714, True), False),        # ... or divided
    (('BUY', 'LIMIT', 9.00, 10.10, 793, 1.0), (7137.0, True), True),         # a BUY limit: its limit
    (('BUY', 'LIMIT', 9.00, 10.10, 793, 1.0), (0.0, True), False),
    (('BUY', 'LIMIT', 9.00, 10.10, 793, 1.0), (713.7, True), False),
    (('BUY', 'LIMIT', 5.00, None, 14, 100.0), (70.0, True), False),
    (('BUY', 'LIMIT', 5.00, None, 14, 100.0), (7000.0, True), True),
    (('BUY', 'MARKET', None, 10.10, 707, 0.5), (100.0, True), False),        # a multiplier below one is one
    (('BUY', 'MARKET', None, 10.10, 707, 0.5), (707 * 10.10 * 0.5, True), True),
    (('BUY', 'MARKET', None, 10.10, 707, 0.0), (-5.0, True), False),         # worth nothing is not worth less
    (('BUY', 'MARKET', None, 10.10, 707, 0.0), (0.0, True), True),
    # no claim: not evaluable, not a number, or inputs the clause cannot express
    (('SELL', 'LIMIT', 1.00, 9.90, 721, 1.0), (0.0, False), True),
    (('SELL', 'LIMIT', 1.00, 9.90, 721, 1.0), (NAN, True), True),
    (('SELL', 'LIMIT', 1.00, None, 721, 1.0), (5.0, True), True),
    (('SELL', 'LIMIT', 1.00, 9.90, 721, NAN), (5.0, True), True),
    (('SELL', 'LIMIT', 1.00, 9.90, 721, -1.0), (5.0, True), True),
    (('SELL', 'LIMIT', 1.00, 9.90, 'many', 1.0), (5.0, True), True),
    (('BUY', 'LIMIT', -9.00, None, 793, 1.0), (5.0, True), True),
    # no claim either for a live price or a multiplier whose arithmetic is not
    # Python's own: the function multiplies by them as they are, the clause
    # restates the bound in doubles, and the two differ in the last place
    (('BUY', 'MARKET', None, np.float32(10.1), 707, 1.0), (7.07, True), True),
    (('BUY', 'MARKET', None, 10.10, 707, np.float32(1.0)), (7.07, True), True),
    (('BUY', 'MARKET', None, Fraction(101, 10), 707, 1.0), (7.07, True), True),
    (('BUY', 'MARKET', None, Decimal('10.10'), 707, 1.0), (7.07, True), True),
    (('BUY', 'LIMIT', 9.00, None, 793, Fraction(1)), (0.0, True), True),
    (('BUY', 'MARKET', None, 10.10, 707, np.int64(1)), (7.07, True), True),
    # ... while Python's ints, of any size, and numpy's float64 (which IS a
    # Python float) are judged like any float
    (('BUY', 'MARKET', None, 10, 707, 1), (7.07, True), False),
    (('BUY', 'MARKET', None, 10, 707, 1), (7070, True), True),
    (('BUY', 'MARKET', None, np.float64(10.10), 707, np.float64(1.0)), (7.07, True), False),
    (('SELL', 'MARKET', None, 2 ** 53 + 1, 2, 1), (2.0 ** 54, True), True),
    (('SELL', 'MARKET', None, 2 ** 53 + 1, 2, 1), (2.0 ** 53, True), False),
])
def test_the_opening_value_clause_refuses_a_value_below_what_the_order_can_cost(order, result, holds):
    action, order_type, limit, live, quantity, multiplier = order
    assert gate_valuation._opening_not_below_what_it_can_fill_at(
        action, order_type, limit, live, quantity, multiplier, result) is holds


@pytest.mark.parametrize(('action', 'order_type', 'limit', 'bounded'), [
    ('BUY', 'LIMIT', 9.00, True), ('BUY', 'LMT', 9.00, True),
    ('BUY', 'MARKET', 9.00, False), ('SELL', 'LIMIT', 9.00, False),
    ('BUY', 'LIMIT', None, False), ('BUY', 'LIMIT', 0, False), ('BUY', 'LIMIT', '', False),
])
def test_the_contracts_own_statement_of_a_buy_limit(action, order_type, limit, bounded):
    assert gate_valuation._is_a_buy_limit(action, order_type, limit) is bounded


@pytest.mark.parametrize(('order', 'result', 'holds'), [
    # (bid, ask, action, quantity, multiplier, anchor), (notional, evaluable)
    ((9.90, 10.10, 'BUY', 10, 1.0, 'marketable'), (101.0, True), True),
    ((9.90, 10.10, 'BUY', 10, 1.0, 'marketable'), (99.0, True), False),      # a BUY valued at the bid
    ((9.90, 10.10, 'SELL', 10, 1.0, 'marketable'), (99.0, True), True),
    ((9.90, 10.10, 'SELL', 10, 1.0, 'marketable'), (10.0, True), False),     # at a lowball limit
    ((4.90, 5.10, 'BUY', 6, 100.0, 'marketable'), (30.6, True), False),      # the multiplier dropped
    ((4.90, 5.10, ' buy ', 6, 100.0, 'marketable'), (3060.0, True), True),
    ((9.90, 10.10, 'BUY', -10, 1.0, 'marketable'), (99.0, True), False),     # a size, not a direction
    # no claim: the last anchor, no marketable price, not evaluable
    ((9.90, 10.10, 'BUY', 10, 1.0, 'last'), (99.0, True), True),
    ((9.90, NAN, 'BUY', 10, 1.0, 'marketable'), (1.0, True), True),
    ((9.90, 10.10, 'BUY', 10, 1.0, 'marketable'), (0.0, False), True),
    ((9.90, 10.10, 'BUY', 'ten', 1.0, 'marketable'), (1.0, True), True),
])
def test_the_tier_clause_refuses_a_notional_below_the_marketable_value(order, result, holds):
    bid, ask, action, quantity, multiplier, anchor = order
    assert gate_valuation._tier_not_below_the_market(
        bid, ask, action, quantity, multiplier, anchor, result) is holds


@pytest.mark.parametrize(('quote', 'action', 'result', 'holds'), [
    ((NAN, NAN, None, None), 'SELL', (20.0, True), False),       # a notional with no live price at all
    ((NAN, NAN, None, None), 'SELL', (0.0, True), False),        # "evaluable" is the claim, not the number
    ((NAN, NAN, None, None), 'SELL', (0.0, False), True),
    ((9.90, NAN, None, None), 'BUY', (20.0, True), False),       # only the side it does not trade against
    ((9.90, NAN, None, None), 'SELL', (99.0, True), True),
    ((NAN, NAN, 10.0, None), 'BUY', (100.0, True), True),        # the last trade is a live price
    ((NAN, NAN, None, 9.5), 'BUY', (95.0, True), True),          # so is the close
    ((0.0, -1.0, 'x', INF), 'BUY', (5.0, True), False),
    # A field that cannot be coerced at all is not a price - and not an error
    # in the clause: with anchor='last' the function never looked at the side.
    ((10 ** 400, 10 ** 400, 10.0, None), 'BUY', (100.0, True), True),
    ((_Uncoercible(), _Uncoercible(), None, 9.5), 'SELL', (95.0, True), True),
    ((10 ** 400, 10 ** 400, None, None), 'BUY', (5.0, True), False),
    ((None, _Uncoercible(), 'x', -(10 ** 400)), 'BUY', (5.0, True), False),
])
def test_the_tier_clause_refuses_a_notional_with_no_live_price_behind_it(quote, action, result, holds):
    bid, ask, last, close = quote
    assert gate_valuation._tier_used_a_live_price(bid, ask, last, close, action, result) is holds


@pytest.mark.parametrize(('bid', 'ask', 'action', 'side'), [
    (9.90, 10.10, 'BUY', 10.10), (9.90, 10.10, ' buy ', 10.10),
    (9.90, 10.10, 'SELL', 9.90), (9.90, 10.10, 'sell', 9.90), (9.90, 10.10, 'HOLD', 9.90),
])
def test_the_contracts_own_statement_of_the_marketable_side(bid, ask, action, side):
    assert gate_valuation._marketable_side(bid, ask, action) == side


@pytest.mark.parametrize(('price', 'usable'), [
    (10.1, 10.1), ('12.5', 12.5), (Decimal('10.25'), 10.25), (7, 7.0), (5e-324, 5e-324),
    (None, None), (NAN, None), (INF, None), (-INF, None), (0.0, None), (-0.0, None), (-1.0, None),
    ('n/a', None), ('', None),
])
def test_what_counts_as_a_price(price, usable):
    assert gate_valuation._usable_price(price) == usable


@pytest.mark.parametrize(('order', 'result', 'holds'), [
    # (held, action, quantity, pending, order_value), result
    ((100, 'BUY', 41, 0.0, 579.74), 1993.74, True),
    ((100, 'BUY', 41, 0.0, 579.74), 579.74, True),               # at least the order itself: the floor
    ((100, 'BUY', 41, 0.0, 579.74), 579.0, False),               # less than the order alone
    ((-100, 'SELL', 100, 0.0, 1386.0), 0.0, False),              # a short plus a SELL read as flat
    ((-100, 'SELL', 100, 0.0, 1386.0), 2772.0, True),
    ((0, 'SELL', 100, 50.0, 1386.0), 100.0, False),
    ((0, 'BUY', 100, 50.0, 1414.0), 100.0, False),               # from flat counts as adding, either side
    ((0, 'buy', 100, 0.0, 1414.0), 100.0, False),
    ((0, 'BUY', 1, 0.0, 10.10), 5.0, False),                     # one share is an order too
    ((0, 'SELL', 0.5, 0.0, 4.95), 1.0, False),                   # ... and so is half of one
    ((0, 'BUY', 1, 0.0, 10.10), 10.10, True),
    ((100, 'BUY', 41, 0.0, 0.0), -1.0, False),                   # a zero-value order: still not negative
    ((100, 'BUY', 41, 0.0, 0.0), 0.0, True),
    ((0, 'BUY', 100, 0.0, 1414.0), NAN, True),                   # NaN is refused by the gate
    # no claim: the order reduces, or inputs the clause cannot express
    ((-100, 'BUY', 30, 0.0, 300.0), 0.0, True),
    ((100, 'SELL', 30, 0.0, 300.0), 0.0, True),
    ((None, 'BUY', 30, 0.0, 300.0), 0.0, True),
    ((NAN, 'BUY', 30, 0.0, 300.0), 0.0, True),
    ((100, 'BUY', 0, 0.0, 300.0), 0.0, True),
    ((100, 'BUY', 30, -1.0, 300.0), 0.0, True),
    ((100, 'BUY', 30, 0.0, -300.0), -900.0, True),
    ((100, 'BUY', 30, INF, 300.0), 0.0, True),
    ((100, 'BUY', '30', 0.0, 300.0), 0.0, True),
    # no claim for a number whose arithmetic is not Python's own
    ((np.float32(1.4), 'BUY', 100, 0.0, 1414.0), 5.0, True),
    ((0, 'BUY', Fraction(100), 0.0, 1414.0), 5.0, True),
    ((0, 'BUY', 100, np.int64(7), 1414.0), 5.0, True),
    ((0, 'BUY', 100, 0.0, Fraction(1414)), 5.0, True),
    ((Decimal('0'), 'BUY', 100, 0.0, 1414.0), 5.0, True),
    ((0, 'BUY', 10 ** 400, 0, 1414), 5.0, True),                 # nor for one too large to be a double
    # ... while Python's ints, of any size, and numpy's float64 are judged
    ((0, 'BUY', 100, 0, 1414), 5.0, False),
    ((0, 'BUY', 2 ** 53 + 1, 0, 2 ** 53 + 1), 5.0, False),
    ((0, 'BUY', 2 ** 53 + 1, 0, 2 ** 53 + 1), 2.0 ** 53, True),
    ((np.float64(0.0), 'BUY', 100, 0.0, 1414.0), 5.0, False),
])
def test_the_exposure_clause_refuses_an_add_judged_on_less_than_itself(order, result, holds):
    assert gate_valuation._never_below_the_order_itself(*order, result) is holds


@pytest.mark.parametrize(('amount', 'rate', 'result', 'holds'), [
    (1420.0, 1.40, 1014.2857142857144, True),
    (1420.0, 1.40, 1988.0, False),               # multiplied: more units of a dearer currency
    (1420.0, 0.5, 2840.0, True),
    (1420.0, 0.5, 710.0, False),                 # multiplied: fewer units of a cheaper currency
    (1420.0, 1.0, 1420.0, True),
    (1420.0, 1.0, 1421.0, False),
    (1420.0, 1.0, 1419.0, False),
    (0.0, 1.40, 5.0, False),                     # nothing converts to something
    (0.0, 1.40, 0.0, True),
    # an integer amount is judged as the double the division used ...
    (1420, 1.40, 1014.2857142857144, True),
    (1420, 1.40, 1988.0, False),
    (1420, 2, 710.0, True), (1420, 2, 2840.0, False),
    (True, 1.0, 1.0, True), (True, 1.0, 2.0, False),
    # ... so the nearest double to an integer no double represents is right,
    # at a rate of exactly 1 too (2**53 + 1 is not 2**53: the integer
    # comparison called this "fewer" and raised on the order path)
    (2 ** 53 + 1, 1.0, 9007199254740992.0, True),
    (9007199254740995, 1.0, 9007199254740996.0, True),
    (2 ** 53 + 1, 1, 9007199254740992.0, True),
    (10 ** 30, True, 1e30, True),
    # ... and a wrong result for such an amount is still refused
    (2 ** 53 + 1, 1.0, 9007199254740994.0, False),
    (2 ** 53 + 1, 1.0, 9007199254740990.0, False),
    (2 ** 53 + 1, 2.0, 2.0 ** 54, False),            # multiplied
    (2 ** 53 + 1, 2.0, 2.0 ** 52, True),
    (2 ** 53 + 1, 0.5, 2.0 ** 52, False),            # multiplied
    (2 ** 53 + 1, 0.5, 2.0 ** 54, True),
    # no claim
    (1420.0, None, None, True), (1420.0, 1.40, None, True), (-5.0, 1.40, 99.0, True),
    (NAN, 1.40, 99.0, True), (1420.0, INF, 99.0, True), ('1420', 1.40, 99.0, True),
    # ... nor for arithmetic that is not Python's floats: a Decimal divides and
    # rounds by its own rules (Decimal('0.1') / 1 is below the double 0.1)
    (Decimal('0.1'), 1, Decimal('0.1'), True),
    (Decimal('1420'), 2, Decimal('2840'), True),
    (2 ** 53 + 1, Decimal('1'), Decimal(2 ** 53 + 1), True),
    (1420.0, Fraction(7, 5), 99.0, True),
    (np.float32(1420.0), 1.40, 99.0, True),
    (1420.0, np.float32(1.4), 99.0, True),
    (np.float64(1420.0), 1.40, 1988.0, False),       # a numpy float64 IS a Python float
    # ... nor for an integer too large to be a double at all
    (10 ** 400, 1, 5.0, True), (1420, 10 ** 400, 5.0, True),
])
def test_the_conversion_clause_refuses_an_amount_converted_the_wrong_way(amount, rate, result, holds):
    assert base_amount._converted_in_the_right_direction(amount, rate, result) is holds


# ===========================================================================
# The contracts, on whatever deal generates from the type hints
# ===========================================================================

@pytest.mark.parametrize('function', [
    resize_plan, opening_valuation, tier_valuation, aggregate_exposure, local_amount,
], ids=lambda function: function.__name__)
def test_the_contracts_hold_on_generated_inputs(function):
    """``deal.cases`` draws arguments from the annotations and runs the
    postconditions on every call; a violated contract raises."""
    for case in deal.cases(function, count=400):
        case()


# ===========================================================================
# No postcondition fires on a value a function returns, whatever it is given
# ===========================================================================
#
# ``deal.cases`` and CrossHair both draw from the type hints, and the hints
# say ``float``. Callers hand in more than floats: the RPC carries a whole
# number as an integer of any size, ib_async delivers Decimals, a frame
# delivers numpy scalars. A postcondition that is false for one of those is
# not a caught bug - it is a NEW exception on the order path, where the inline
# code returned a number. The first version of this kernel had four such
# clauses (found in review, and by the differential tests, 2026-12-10).
#
# So: for arguments of every kind, a function either returns - and then no
# postcondition objects - or the arithmetic itself refuses the argument with
# the exception it always raised. It never ends in a contract error.
#
# "With the exception it always raised" is checked, not assumed: each property
# below also runs the transcription of the inline code on the same arguments
# and demands the same value or the same exception type. (Until a second
# review these properties took every exception that was not a contract error
# for the arithmetic's own. A postcondition that itself RAISED - rather than
# answered False - would have passed as that.)
#
# "Every kind" is every kind in the pool below. Two kinds it does not hold - a
# complex number and a numpy array - have a section of their own after these
# five properties, because for them the statement is true of four functions
# and FALSE of the fifth (NEW-WP-03-1, pinned there). Put into this pool they
# would turn the last property below red for a defect that is not this
# file's to repair; when it is repaired the two pools can be one.

_any_kind_of_number = st.one_of(
    st.floats(allow_nan=True, allow_infinity=True, allow_subnormal=True),
    st.floats(min_value=-1e6, max_value=1e6),
    st.integers(min_value=-1000, max_value=1000),
    st.integers(min_value=-2 ** 70, max_value=2 ** 70),
    st.sampled_from([
        0, 0.0, -0.0, 1, 1.0, True, False, 5e-324, 1e-170, -1e-170, 1e308, 0.9999999999999999,
        *_BEYOND_A_DOUBLE, 9007199254740996.0, 10 ** 30, 1e30, _TOO_LARGE, -_TOO_LARGE,
        Decimal('10.5'), Decimal('0.1'), Decimal(2 ** 53 + 1), Decimal('NaN'), Decimal('-3'),
        Fraction(1, 3), Fraction(2 ** 53 + 1), Fraction(-7, 2),
        np.float64(10.1), np.float64(2.0 ** 53), np.float32(1.4), np.int64(7),
        # numpy integers of a fixed width, where arithmetic WRAPS: a product
        # that does not fit comes back with any sign, and the abs() of a
        # signed type's minimum is that minimum again. (This pool held
        # np.int64(7) and nothing that wraps until a review, 2026-12-10, and
        # two clauses of resize_plan fired on such numbers unseen.)
        np.int8(100), np.int8(-128), np.int8(127), np.int16(300), np.int16(-200), np.int16(-32768),
        np.int32(2 ** 30), np.int32(-2 ** 31), np.int64(2 ** 62), np.int64(-2 ** 63), np.int64(2 ** 63 - 1),
        np.uint8(200), np.uint16(65535), np.uint64(2 ** 63), np.float16(2.5), np.float32(16777217.0),
        None, '10', 'ten',
    ]),
    _numpy_scalar(),
)
# Two numbers that are nearly the same, in different clothes: where a
# comparison and a subtraction can disagree.
_a_number_and_its_neighbour = _any_kind_of_number.flatmap(lambda x: st.tuples(st.just(x), st.one_of(
    st.just(x), st.sampled_from([0, 0.0, -0.0]), _any_kind_of_number,
    st.sampled_from([-1, 1, -3, 2048.0, 0.5, -0.25]).map(lambda d: _or(lambda: x + d, x)),
    st.sampled_from([-1.0, 0.5, 2.0, 3]).map(lambda f: _or(lambda: x * f, x)),
    st.sampled_from([float, int]).map(lambda kind: _or(lambda: kind(x), x)),
)))


def _or(compute, otherwise):
    try:
        return compute()
    except Exception:
        return otherwise


def _postcondition_that_fired(call):
    """The message of the contract error ``call`` ended in, or None."""
    try:
        call()
    except deal.PostContractError as ex:
        return str(ex).split(' (where')[0]
    except Exception:
        return None             # not a contract error; whether it is the arithmetic's own is the
    return None                 # question _is_the_inline_code answers


def _is_the_inline_code(now, then):
    """``now`` - a function as its call site runs it - did what ``then`` - the
    transcription of the inline code it replaced - did: the same value (of the
    same type), or an exception of the same type. A postcondition that fires,
    and one that itself raises, are both a difference."""
    return _same_number(_outcome(then), _outcome(now))


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy scalars overflow, by design
@settings(max_examples=4000, deadline=None)
@given(pair=st.one_of(st.tuples(_any_kind_of_number, _any_kind_of_number), _a_number_and_its_neighbour))
@example(pair=(9007199254740996.0, 9007199254740995))
@example(pair=(10 ** 30, 8702.0))
@example(pair=(-9007199254740993, -9007199254740992.0))
@example(pair=(1e-170, -1e-170))
@example(pair=(np.int16(300), -200))                       # a product that wraps
@example(pair=(536, np.int16(-200)))
@example(pair=(np.int64(2 ** 62), -751))
@example(pair=(0.0, np.int8(-128)))                        # the abs() of a signed minimum
@example(pair=(0, np.int8(-128)))
@example(pair=(-100.0, np.int16(-32768)))
@example(pair=(np.uint16(0), np.int16(-32768)))
# a Fraction beside a numpy integer answers `a < b` and `b > a` differently
# (its cross-multiplication wraps): a clause that asked the decision's
# question the other way round fired on this plan (found while D113 was built)
@example(pair=(np.int8(-128), Fraction(-7, 2)))
@example(pair=(np.int8(127), Fraction(7, 2)))
@example(pair=(Fraction(-7, 2), np.int8(-128)))
@example(pair=(Decimal('-3'), np.int64(7)))                # can be multiplied, cannot be compared
@example(pair=(np.int16(300), Decimal('10.5')))
def test_no_postcondition_of_resize_plan_fires_on_what_it_returns(pair):
    """... and what it returns is what the inline code returned, except where
    the old product or abs() lied (decision 63): there the comparisons decide."""
    assert _postcondition_that_fired(lambda: resize_plan(*pair)) is None
    _differs_only_where_the_old_arithmetic_lied(*pair, _same_number)


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy scalars overflow, by design
@settings(max_examples=4000, deadline=None)
@given(amount=_any_kind_of_number,
       rate=st.one_of(_any_kind_of_number, st.sampled_from([None, 1.0, 1, True, 1.4, 0.73])))
@example(amount=2 ** 53 + 1, rate=1.0)
@example(amount=10 ** 30, rate=True)
@example(amount=Decimal('0.1'), rate=1)
@example(amount=2 ** 53 + 1, rate=Decimal('1'))
def test_no_postcondition_of_local_amount_fires_on_what_it_returns(amount, rate):
    assert _postcondition_that_fired(lambda: local_amount(amount, rate)) is None
    assert _postcondition_that_fired(lambda: shares_for_base_amount(amount, 10.10, rate, 1.0)) is None

    def now():
        local = local_amount(amount, rate)
        return NO_RATE if local is None else local

    assert _is_the_inline_code(now, lambda: _amount_inline(amount, rate))


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy scalars overflow, by design
@settings(max_examples=4000, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL', 'buy', '']),
       order_type=st.sampled_from(['MARKET', 'LIMIT', 'LMT', '']),
       limit=st.one_of(st.none(), _any_kind_of_number), live=st.one_of(st.none(), _any_kind_of_number),
       quantity=_any_kind_of_number,
       multiplier=st.one_of(st.sampled_from([1.0, 100.0, 100, 0.01]), _any_kind_of_number))
@example(action='BUY', order_type='MARKET', limit=None, live=np.float32(1.4), quantity=3.0, multiplier=0.01)
@example(action='BUY', order_type='LMT', limit=None, live=6312.0, quantity=-314.89,
         multiplier=np.float32(1.4))
def test_no_postcondition_of_opening_valuation_fires_on_what_it_returns(
        action, order_type, limit, live, quantity, multiplier):
    assert _postcondition_that_fired(lambda: opening_valuation(
        action, order_type, limit, live, quantity, multiplier)) is None

    def now():                                  # as Trader._place_expressive_order runs it
        needs = opening_needs_live_price(action, order_type, limit)
        return opening_valuation(action, order_type, limit, live if needs else None,
                                 quantity, multiplier), needs

    assert _is_the_inline_code(
        now, lambda: _opening_inline(action, order_type, limit, live, quantity, multiplier))


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy scalars overflow, by design
@settings(max_examples=4000, deadline=None)
@given(bid=st.one_of(st.none(), _any_kind_of_number), ask=st.one_of(st.none(), _any_kind_of_number),
       last=st.one_of(st.none(), _any_kind_of_number), close=st.one_of(st.none(), _any_kind_of_number),
       action=st.sampled_from(['BUY', 'SELL', ' buy ', 'HOLD']),
       order_type=st.sampled_from(['MARKET', 'LIMIT', 'LMT', 'MKT', ' market ']),
       limit=st.one_of(st.none(), _any_kind_of_number), quantity=_any_kind_of_number,
       multiplier=st.one_of(st.sampled_from([1.0, 100.0, 100, 0.01]), _any_kind_of_number),
       anchor=st.sampled_from(['marketable', 'last', 'x']), pushes=st.booleans())
@example(bid=9.90, ask=_TOO_LARGE, last=10.00, close=9.50, action='BUY', order_type='LIMIT',
         limit=99.0, quantity=10, multiplier=1.0, anchor='last', pushes=False)
def test_no_postcondition_of_tier_valuation_fires_on_what_it_returns(
        bid, ask, last, close, action, order_type, limit, quantity, multiplier, anchor, pushes):
    assert _postcondition_that_fired(lambda: tier_valuation(
        bid, ask, last, close, action, order_type, limit, quantity, multiplier,
        anchor=anchor, limit_pushes_up=pushes)) is None
    tick = SimpleNamespace(bid=bid, ask=ask, last=last, close=close)
    order = (tick, action, order_type, limit, quantity, multiplier, anchor, pushes)
    assert _is_the_inline_code(lambda: tuple(_tier_as_the_call_site_runs_it(*order)),
                               lambda: tuple(_tier_inline(*order)))


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy scalars overflow, by design
@settings(max_examples=4000, deadline=None)
@given(held=st.one_of(st.none(), _any_kind_of_number), action=st.sampled_from(['BUY', 'SELL', 'buy', '']),
       quantity=_any_kind_of_number, pending=st.one_of(st.just(0.0), _any_kind_of_number),
       order_value=_any_kind_of_number)
@example(held=np.float32(1.4), action='BUY', quantity=10000000000000000000002, pending=0.0,
         order_value=1341068619663964900806)
@example(held=1e-170, action='BUY', quantity=100000000000000003, pending=0, order_value=Fraction(1, 3))
@example(held=6258.0, action='buy', quantity=9223372036854775806, pending=np.int64(7),
         order_value=3.744192290867815e-29)
def test_no_postcondition_of_aggregate_exposure_fires_on_what_it_returns(
        held, action, quantity, pending, order_value):
    assert _postcondition_that_fired(lambda: aggregate_exposure(
        held, action, quantity, pending, order_value)) is None

    def now():                                  # as Trader.aggregate_position_value runs it
        working = pending if exposure_readable(held, quantity) else 0.0
        return aggregate_exposure(held, action, quantity, working, order_value)

    assert _is_the_inline_code(
        now, lambda: _aggregate_inline(held, action, quantity, lambda: pending, order_value))


# ===========================================================================
# ... and when a number is not a real scalar at all
# ===========================================================================
#
# Two more kinds of number are taken by arithmetic and cross the RPC wire
# (checked 2026-12-12: a complex number and a numpy array each come back from
# clientserver.pack / unpack as what they were): a COMPLEX number, and a numpy
# ARRAY of any shape. (An array of several elements has no truth value, so a
# comparison of one raises wherever its answer is needed - in the inline code
# and in the function alike.) With such an argument a RESULT need not be a
# real scalar either. The inline exposure code returned (nan+nanj) for a
# complex order value beside a NaN quantity, and array([nan]) for a NaN
# quantity that is an array.
#
# A clause that reads its result with math.isnan() does not answer False for
# a result like that. It RAISES, TypeError, where the inline code returned -
# which is the kind of difference the properties above exist to exclude, and
# which they could not see: `_any_kind_of_number` held neither kind until a
# review (2026-12-10) found exactly this in the first clause of
# aggregate_exposure.
#
# Each property below draws at least one such argument beside every kind
# above. Four of the five functions are the inline code for them, value for
# value and exception for exception. The fifth is that review's finding. It is
# in production code and is PINNED here, not repaired: NEW-WP-03-1. Until it
# is repaired, "for arguments of every kind" (above) is true of every kind in
# `_any_kind_of_number` for all five functions, and of complex numbers and
# arrays for four of them.
#
# The order path does not reach that class today: both callers of
# Trader.aggregate_position_value pass a float order value, and a quantity
# that has been through the structural check, which refuses a NaN, a complex
# number and an array of one dimension or more (seen on both paths,
# 2026-12-12; an array of no dimension that holds a positive number goes
# through as that number - and the class needs a NaN). What is held here is
# what the extraction said of itself: it is the code it replaced.

_every_float = st.floats(allow_nan=True, allow_infinity=True)
_an_everyday_number = st.one_of(st.floats(min_value=-1e6, max_value=1e6), st.integers(-1000, 1000))
_not_a_real_scalar = st.one_of(
    # complex numbers - Python's and numpy's, with no imaginary part at all,
    # with NaN in either part
    st.sampled_from([complex(60, 0), complex(0, 1), complex(NAN, 0), complex(0, NAN), complex(1.5, -2),
                     complex(INF, 0), 0j, np.complex128(60 + 0j), np.complex64(1.5 - 2j)]),
    st.complex_numbers(allow_nan=True, allow_infinity=True),
    st.builds(complex, st.floats(min_value=-1e6, max_value=1e6), st.sampled_from([0.0, -0.0, 1.0])),
    # arrays of no dimension
    st.one_of(_every_float, _an_everyday_number).map(np.array),
    # ... of one element, in one dimension and in two
    st.one_of(_every_float, _an_everyday_number).map(lambda x: np.array([x])),
    _every_float.map(lambda x: np.array([[x]])),
    # ... of none and of several (no truth value)
    st.lists(_every_float, max_size=3).map(lambda xs: np.array(xs, dtype=float)),
    # ... and of other element types: integers of a fixed width, 32-bit floats, booleans
    st.tuples(st.sampled_from([np.int8, np.int64, np.uint8, np.float32, np.bool_]),
              st.integers(min_value=0, max_value=127), st.booleans()).map(
        lambda drawn: np.array(drawn[1] if drawn[2] else [drawn[1]]).astype(drawn[0])),
)


def _is_not_a_real_scalar(value):
    return isinstance(value, (complex, np.ndarray))


def _with_one_that_is_not_a_real_scalar(*ordinary):
    """One argument per strategy in ``ordinary``: each of its own kind, or a
    complex number or an array - and at least one of them the latter."""
    def force(drawn):
        arguments, position, odd = drawn
        if not any(_is_not_a_real_scalar(argument) for argument in arguments):
            arguments = (*arguments[:position], odd, *arguments[position + 1:])
        return arguments

    return st.tuples(
        st.tuples(*(st.one_of(strategy, _not_a_real_scalar) for strategy in ordinary)),
        st.integers(min_value=0, max_value=len(ordinary) - 1), _not_a_real_scalar).map(force)


def _same_result(a, b):
    """Equal, for results that need not be real scalars. An array equals an
    array of the same element type and shape with the same elements; a complex
    number equals a complex number of the same type that prints the same. NaN
    equals NaN wherever it sits, and neither kind equals the real scalar it
    could be read as. Everything else is compared as ``_same_number`` does."""
    if isinstance(a, tuple) and isinstance(b, tuple):
        return len(a) == len(b) and all(_same_result(x, y) for x, y in zip(a, b))
    if isinstance(a, np.ndarray) or isinstance(b, np.ndarray):
        return (type(a) is type(b) and a.dtype == b.dtype and a.shape == b.shape
                and repr(a.tolist()) == repr(b.tolist()))
    if isinstance(a, complex) or isinstance(b, complex):
        return type(a) is type(b) and repr(a) == repr(b)
    return _same_number(a, b)


@pytest.mark.parametrize(('a', 'b', 'same'), [
    (np.array([NAN]), np.array([NAN]), True), (complex(NAN, NAN), complex(NAN, NAN), True),
    (np.array([1993.74]), np.array([1993.74]), True), (complex(60, 0), complex(60, 0), True),
    (('value', np.array(NAN)), ('value', np.array(NAN)), True),
    (('raised', TypeError), ('raised', TypeError), True),
    (np.array([NAN]), np.array(NAN), False),                         # another shape
    (np.array([NAN]), np.array([[NAN]]), False),
    (np.array([NAN]), NAN, False), (np.array(NAN), NAN, False),      # not the scalar it holds
    (np.array(NAN), np.float64(NAN), False),
    (np.array([7.0]), np.array([7]), False),                         # another element type
    (np.array([7.0]), np.array([7.5]), False),
    (complex(NAN, NAN), NAN, False), (complex(60, 0), 60.0, False),  # not its real part
    (complex(NAN, 0), complex(NAN, NAN), False),
    (complex(60, 0), np.complex128(60 + 0j), False),
    (('value', np.array([NAN])), ('raised', TypeError), False),
    (('raised', TypeError), ('raised', ValueError), False),
])
def test_how_results_that_are_not_real_scalars_are_compared(a, b, same):
    """The comparison the properties below rest on tells these apart; one that
    took any two NaN-like results for equal would not see a function that
    answered array([nan]) where the inline code answered nan."""
    assert _same_result(a, b) is same
    assert _same_result(b, a) is same


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy overflows and invalid values, by design
@settings(max_examples=3000, deadline=None)
@given(pair=_with_one_that_is_not_a_real_scalar(_any_kind_of_number, _any_kind_of_number))
@example(pair=(np.array(100.0), 60.0))
@example(pair=(100.0, np.array([60.0])))
@example(pair=(np.array([100.0]), np.array([60.0])))
@example(pair=(100.0, complex(60, 0)))
@example(pair=(np.array(NAN), np.array([NAN])))
@example(pair=(0.0, np.array(-128, dtype=np.int8)))
def test_resize_plan_is_the_inline_code_for_a_number_that_is_not_a_real_scalar(pair):
    """... except where the old product or abs() lied (decision 63), as for
    every other kind: an array of one int8 at its minimum, beside a flat
    position, was a BUY of 128 and is deferred."""
    assert _postcondition_that_fired(lambda: resize_plan(*pair)) is None
    _differs_only_where_the_old_arithmetic_lied(*pair, _same_result)


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy overflows and invalid values, by design
@settings(max_examples=3000, deadline=None)
@given(pair=_with_one_that_is_not_a_real_scalar(
    _any_kind_of_number, st.one_of(_any_kind_of_number, st.sampled_from([None, 1.0, 1, True, 1.4, 0.73]))))
@example(pair=(complex(1420, 0), 1.4))
@example(pair=(1420.0, np.array([1.4])))
@example(pair=(np.array(1420.0), np.array(1.4)))
@example(pair=(np.array([NAN]), complex(1.4, 0)))
def test_local_amount_is_the_inline_code_for_a_number_that_is_not_a_real_scalar(pair):
    amount, rate = pair
    assert _postcondition_that_fired(lambda: local_amount(amount, rate)) is None
    assert _postcondition_that_fired(lambda: shares_for_base_amount(amount, 10.10, rate, 1.0)) is None

    def now():
        local = local_amount(amount, rate)
        return NO_RATE if local is None else local

    assert _same_result(_outcome(lambda: _amount_inline(amount, rate)), _outcome(now))


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy overflows and invalid values, by design
@settings(max_examples=3000, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL', 'buy', '']),
       order_type=st.sampled_from(['MARKET', 'LIMIT', 'LMT', '']),
       numbers=_with_one_that_is_not_a_real_scalar(
           st.one_of(st.none(), _any_kind_of_number), st.one_of(st.none(), _any_kind_of_number),
           _any_kind_of_number, st.one_of(st.sampled_from([1.0, 100.0, 100, 0.01]), _any_kind_of_number)))
@example(action='SELL', order_type='MARKET', numbers=(None, complex(10.1, 0), 707.0, 1.0))
@example(action='BUY', order_type='LIMIT', numbers=(np.array([9.0]), None, 793.0, 1.0))
@example(action='SELL', order_type='LIMIT', numbers=(12.0, np.array(9.9), np.array([595.0]), 100.0))
@example(action='BUY', order_type='MARKET', numbers=(None, 10.1, NAN, np.array([NAN])))
def test_opening_valuation_is_the_inline_code_for_a_number_that_is_not_a_real_scalar(
        action, order_type, numbers):
    limit, live, quantity, multiplier = numbers
    assert _postcondition_that_fired(lambda: opening_valuation(
        action, order_type, limit, live, quantity, multiplier)) is None

    def now():                                  # as Trader._place_expressive_order runs it
        needs = opening_needs_live_price(action, order_type, limit)
        return opening_valuation(action, order_type, limit, live if needs else None,
                                 quantity, multiplier), needs

    assert _same_result(
        _outcome(lambda: _opening_inline(action, order_type, limit, live, quantity, multiplier)),
        _outcome(now))


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy overflows and invalid values, by design
@settings(max_examples=3000, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL', ' buy ', 'HOLD']),
       order_type=st.sampled_from(['MARKET', 'LIMIT', 'LMT', 'MKT', ' market ']),
       numbers=_with_one_that_is_not_a_real_scalar(
           *[st.one_of(st.none(), _any_kind_of_number)] * 5, _any_kind_of_number,
           st.one_of(st.sampled_from([1.0, 100.0, 100, 0.01]), _any_kind_of_number)),
       anchor=st.sampled_from(['marketable', 'last', 'x']), pushes=st.booleans())
@example(action='BUY', order_type='MARKET', numbers=(9.9, complex(10.1, 0), 10.0, 9.5, None, 10.0, 1.0),
         anchor='marketable', pushes=True)
@example(action='SELL', order_type='LIMIT', numbers=(np.array(9.9), 10.1, 10.0, 9.5, np.array([12.0]), 10.0, 100.0),
         anchor='marketable', pushes=True)
@example(action='BUY', order_type='MARKET', numbers=(9.9, 10.1, np.array([NAN]), 9.5, None, np.array([NAN]), 1.0),
         anchor='last', pushes=False)
def test_tier_valuation_is_the_inline_code_for_a_number_that_is_not_a_real_scalar(
        action, order_type, numbers, anchor, pushes):
    bid, ask, last, close, limit, quantity, multiplier = numbers
    assert _postcondition_that_fired(lambda: tier_valuation(
        bid, ask, last, close, action, order_type, limit, quantity, multiplier,
        anchor=anchor, limit_pushes_up=pushes)) is None
    tick = SimpleNamespace(bid=bid, ask=ask, last=last, close=close)
    order = (tick, action, order_type, limit, quantity, multiplier, anchor, pushes)
    assert _same_result(_outcome(lambda: tuple(_tier_inline(*order))),
                        _outcome(lambda: tuple(_tier_as_the_call_site_runs_it(*order))))


# --- NEW-WP-03-1: the fifth function is not ---------------------------------

NEW_WP_03_1 = (
    'NEW-WP-03-1: the first postcondition of gate_valuation.aggregate_exposure reads its result with '
    'math.isnan(), which raises TypeError for a result that is not a real scalar (a Python complex number, '
    'a numpy array of one dimension or more) where the inline code it replaced returned that result')


def _math_cannot_read(value):
    """A result ``math.isnan`` raises on: a Python complex number, an array
    that is not of no dimension. (It READS numpy's own complex scalar - by its
    real part, with a ComplexWarning - and an array of no dimension.)"""
    return type(value) is complex or (isinstance(value, np.ndarray) and value.ndim >= 1)


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy's ComplexWarning is one
@pytest.mark.parametrize(('value', 'raises'), [
    (complex(NAN, NAN), True), (complex(60, 0), True),
    (np.array([NAN]), True), (np.array([[579.74]]), True), (np.array([], dtype=float), True),
    (np.array([NAN, 1.0]), True),
    (np.array(NAN), False), (np.complex128(complex(NAN, NAN)), False),
    (NAN, False), (np.float64(NAN), False), (np.float32(1.4), False), (Decimal('NaN'), False), (7, False),
])
def test_which_results_math_isnan_cannot_read(value, raises):
    """The premise of NEW-WP-03-1, checked against the libraries rather than
    remembered: which results a clause ending in ``math.isnan(result)``
    raises on."""
    assert _math_cannot_read(value) is raises
    if raises:
        with pytest.raises(TypeError):
            math.isnan(value)
    else:
        assert math.isnan(value) in (True, False)


def _exposure_now(held, action, quantity, pending, order_value):
    """``aggregate_exposure`` as ``Trader.aggregate_position_value`` runs it."""
    working = pending if exposure_readable(held, quantity) else 0.0
    return aggregate_exposure(held, action, quantity, working, order_value)


def _exposure_then(held, action, quantity, pending, order_value):
    return _aggregate_inline(held, action, quantity, lambda: pending, order_value)


# (held, action, quantity, pending, order_value) and what trading_runtime.py
# @bb94882 returned for it. In each the position is readable and the quantity
# is "not above zero" without being "zero or below" - a NaN - so the function
# computes, the first half of the clause is false, and the clause goes on to
# ask math.isnan() of a result it cannot read.
_NOT_A_REAL_SCALAR_COMES_BACK = [
    pytest.param((100.0, 'BUY', NAN, 0.0, complex(60, 0)), complex(NAN, NAN),
                 id='a-complex-order-value'),                                    # the review's first input
    pytest.param((100.0, 'BUY', np.array([NAN]), 0.0, 1414.0), np.array([NAN]),
                 id='a-quantity-that-is-an-array'),                              # ... and its second
    pytest.param((100.0, 'SELL', NAN, np.array([7.0]), 1414.0), np.array([NAN]),
                 id='working-orders-that-are-an-array'),
    pytest.param((-37.5, 'SELL', NAN, 0.0, np.array([[579.74]])), np.array([[NAN]]),
                 id='an-order-value-that-is-an-array-of-two-dimensions'),
    pytest.param((np.array(100.0), 'buy', np.array([NAN]), np.array(7.0), 1414.0), np.array([NAN]),
                 id='a-position-and-working-orders-that-are-arrays-of-no-dimension'),
    # ... and a result of SEVERAL elements, or of NONE. Every result above is
    # a complex number or an array of exactly one element, and those are the
    # two kinds for which the nearest wrong repair of the clause is silent as
    # well: `result != result` in place of math.isnan(result). It answers for
    # a complex number and for one element. An array of several elements has
    # no truth value, and neither has an empty one: there that clause raises
    # ValueError where the inline code returned - the same defect, one step
    # on. With the five rows above it could not be told from the right repair
    # (found by the verifier of the first follow-up, 2026-12-12).
    pytest.param((100.0, 'BUY', NAN, 0.0, np.array([579.74, 1.0])), np.array([NAN, NAN]),
                 id='an-order-value-that-is-an-array-of-several-elements'),
    pytest.param((100.0, 'SELL', NAN, np.array([7.0, 8.0]), 1414.0), np.array([NAN, NAN]),
                 id='working-orders-that-are-an-array-of-several-elements'),
    pytest.param((100.0, 'BUY', NAN, 0.0, np.array([], dtype=float)), np.array([], dtype=float),
                 id='an-order-value-that-is-an-array-of-none'),
    # ... of several elements in two dimensions, and of several elements
    # through a quantity that is itself an array of one (a NaN there is
    # spread over every element of the others)
    pytest.param((-37.5, 'SELL', NAN, 0.0, np.array([[579.74, 1.0], [2.5, 44.0]])),
                 np.array([[NAN, NAN], [NAN, NAN]]),
                 id='an-order-value-that-is-an-array-of-several-elements-in-two-dimensions'),
    pytest.param((100.0, 'BUY', np.array([NAN]), np.array([7.0, 8.0, 9.0]), 1414.0), np.array([NAN, NAN, NAN]),
                 id='a-quantity-of-one-element-beside-working-orders-of-several'),
]


@pytest.mark.filterwarnings('ignore::RuntimeWarning')
@pytest.mark.parametrize(('order', 'returned'), _NOT_A_REAL_SCALAR_COMES_BACK)
def test_what_the_inline_exposure_code_returned_when_the_result_is_not_a_real_scalar(order, returned):
    """The control for the expected failures below: the inline code computed
    these, and returned them."""
    assert _same_result(_exposure_then(*order), returned)


@pytest.mark.xfail(strict=True, raises=TypeError, reason=NEW_WP_03_1)
@pytest.mark.filterwarnings('ignore::RuntimeWarning')
@pytest.mark.parametrize(('order', 'returned'), _NOT_A_REAL_SCALAR_COMES_BACK)
def test_aggregate_exposure_returns_what_the_inline_code_returned_when_the_result_is_not_a_real_scalar(
        order, returned):
    """The function computes the same result - and then its own contract
    raises TypeError on the way out."""
    assert _same_result(_exposure_now(*order), returned)


@pytest.mark.xfail(strict=True, raises=TypeError, reason=NEW_WP_03_1)
@pytest.mark.filterwarnings('ignore::RuntimeWarning')
@pytest.mark.parametrize(('quantity', 'order_value', 'returned'), [
    pytest.param(NAN, complex(60, 0), complex(NAN, NAN), id='a-complex-order-value'),
    pytest.param(np.array([NAN]), 1414.0, np.array([NAN]), id='a-quantity-that-is-an-array'),
    # a result of several elements, and of none (see the rows above)
    pytest.param(NAN, np.array([579.74, 1.0]), np.array([NAN, NAN]),
                 id='an-order-value-that-is-an-array-of-several-elements'),
    pytest.param(NAN, np.array([], dtype=float), np.array([], dtype=float),
                 id='an-order-value-that-is-an-array-of-none'),
])
def test_the_real_method_returns_what_it_returned_before_the_extraction_when_the_result_is_not_a_real_scalar(
        tmp_path, quantity, order_value, returned):
    """``Trader.aggregate_position_value`` itself, over a real position read
    (long 100) and an empty working-order book: where the review saw it."""
    trader = money_trader(tmp_path, positions=[(stock(), 100)])
    try:
        assert _same_result(trader.aggregate_position_value(stock(), 'BUY', quantity, order_value), returned)
    finally:
        close_trader(trader)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=NEW_WP_03_1)
@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy overflows and invalid values, by design
@settings(max_examples=3000, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL', 'buy', '']),
       numbers=_with_one_that_is_not_a_real_scalar(
           st.one_of(st.none(), _any_kind_of_number), _any_kind_of_number,
           st.one_of(st.just(0.0), _any_kind_of_number), _any_kind_of_number))
@example(action='BUY', numbers=(100.0, NAN, 0.0, complex(60, 0)))
@example(action='BUY', numbers=(100.0, np.array([NAN]), 0.0, 1414.0))
@example(action='SELL', numbers=(100.0, NAN, np.array([7.0]), 1414.0))
# a result of several elements, and of none: where `result != result` raises
# as math.isnan(result) does, with another exception
@example(action='BUY', numbers=(100.0, NAN, 0.0, np.array([579.74, 1.0])))
@example(action='SELL', numbers=(100.0, NAN, np.array([7.0, 8.0]), 1414.0))
@example(action='BUY', numbers=(100.0, NAN, 0.0, np.array([], dtype=float)))
def test_aggregate_exposure_is_the_inline_code_for_a_number_that_is_not_a_real_scalar(action, numbers):
    """The statement the four properties above make, for the fifth function.
    False today for one class of input (the pinned examples); when the clause
    is silent for a result it cannot read, this passes, the strict marker
    turns that into a failure, and the marker comes off."""
    held, quantity, pending, order_value = numbers
    order = (held, action, quantity, pending, order_value)
    assert _postcondition_that_fired(lambda: aggregate_exposure(*order)) is None
    assert _same_result(_outcome(lambda: _exposure_then(*order)), _outcome(lambda: _exposure_now(*order)))


MUST_BE_NAN = ('an unreadable position or a non-positive order size must give NaN, '
               'never a number the gate could pass')
FEWER_THAN_ITS_OWN = 'an order that adds to the position was judged on fewer shares than its own'


@pytest.mark.parametrize(('order', 'result', 'refused_by'), [
    # (held, action, quantity, pending, order_value), a result, the clauses that refuse it
    # an unreadable position, or an order with no positive size, answered with a NUMBER
    pytest.param((None, 'BUY', 100, 0.0, 1414.0), 1414.0, [MUST_BE_NAN], id='no-position-read-as-flat'),
    pytest.param((None, 'BUY', 100, 0.0, 1414.0), 0.0, [MUST_BE_NAN], id='no-position-read-as-nothing'),
    pytest.param((NAN, 'SELL', 100, 0.0, 1386.0), 1386.0, [MUST_BE_NAN], id='nan-position-a-number'),
    pytest.param((INF, 'BUY', 100, 0.0, 1414.0), INF, [MUST_BE_NAN], id='infinite-position-infinity'),
    pytest.param((-INF, 'SELL', 44, 7.0, 609.84), 706.86, [MUST_BE_NAN], id='infinite-short-a-number'),
    pytest.param((100, 'BUY', 0, 0.0, 1414.0), 1414.0, [MUST_BE_NAN], id='no-size-a-number'),
    pytest.param((100, 'BUY', -5, 0.0, 1414.0), 0.0, [MUST_BE_NAN], id='negative-size-zero'),
    pytest.param((100.0, 'BUY', NAN, 0.0, 1414.0), 1414.0, [MUST_BE_NAN], id='nan-size-a-number'),
    pytest.param((-37.5, 'SELL', -0.0, 0.0, 1469.16), -1.0, [MUST_BE_NAN], id='minus-zero-size-a-number'),
    # ... answered with a number that is not a FLOAT. "Anything but NaN" is not
    # floats only: a body that answered 0 for a position it could not read
    # would hand the gate a number it passes. One way of making the clause
    # silent for a result it cannot read is to make it silent for whatever is
    # not a float - and with that every row above still passed.
    pytest.param((None, 'BUY', 100, 0.0, 1414.0), 0, [MUST_BE_NAN], id='no-position-the-integer-zero'),
    pytest.param((NAN, 'SELL', 100, 0.0, 1386.0), 1386, [MUST_BE_NAN], id='nan-position-an-integer'),
    pytest.param((100, 'BUY', -5, 0.0, 1414.0), 1414, [MUST_BE_NAN], id='negative-size-an-integer'),
    # ... answered with NaN: accepted
    pytest.param((None, 'BUY', 100, 0.0, 1414.0), NAN, [], id='no-position-nan'),
    pytest.param((INF, 'BUY', 100, 0.0, 1414.0), NAN, [], id='infinite-position-nan'),
    pytest.param((100, 'BUY', -5, 0.0, 1414.0), NAN, [], id='negative-size-nan'),
    pytest.param((100.0, 'BUY', NAN, 0.0, 1414.0), NAN, [], id='nan-size-nan'),
    # a readable position and a positive size: this clause has nothing to
    # say, whatever came back (the other clause has)
    pytest.param((100, 'BUY', 41, 0.0, 579.74), 1993.74, [], id='readable-the-right-answer'),
    pytest.param((-100, 'BUY', 30, 0.0, 300.0), 0.0, [], id='readable-a-reduction'),
    pytest.param((100, 'BUY', 41, 0.0, 579.74), 579.0, [FEWER_THAN_ITS_OWN], id='readable-too-little'),
])
def test_the_exposure_contract_refuses_a_number_for_a_position_or_a_size_that_cannot_be_read(
        order, result, refused_by):
    """The clause NEW-WP-03-1 is about, held to what it is FOR - so that the
    repair (silence for a result it cannot read) cannot be silence altogether:
    with Python's own numbers an unreadable position or a size that is not
    positive, answered with anything but NaN, is refused by this clause and by
    name. (Nothing else in the suite runs it against a wrong answer; mutation
    testing changes function bodies, not contract clauses.)"""
    assert _clauses_that_refuse(aggregate_exposure, order, result) == sorted(refused_by)


@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy overflows and invalid values, by design
@settings(max_examples=3000, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL', 'buy', '']),
       numbers=_with_one_that_is_not_a_real_scalar(
           st.one_of(st.none(), _any_kind_of_number), _any_kind_of_number,
           st.one_of(st.just(0.0), _any_kind_of_number), _any_kind_of_number))
@example(action='BUY', numbers=(100.0, np.array([41.0]), 0.0, 579.74))
@example(action='BUY', numbers=(100.0, 41.0, 0.0, complex(579.74, 0)))
@example(action='SELL', numbers=(np.array(-100.0), 44.0, np.array([0.0]), 609.84))
@example(action='BUY', numbers=(100.0, np.array([-5.0]), 0.0, complex(60, 0)))
@example(action='BUY', numbers=(100.0, NAN, 0.0, complex(60, 0)))
@example(action='BUY', numbers=(100.0, np.array([NAN]), 0.0, 1414.0))
# a result of several elements, and of none: today TypeError, as for one
# element - and with `result != result` in the clause, ValueError
@example(action='BUY', numbers=(100.0, NAN, 0.0, np.array([579.74, 1.0])))
@example(action='SELL', numbers=(100.0, NAN, np.array([7.0, 8.0]), 1414.0))
@example(action='BUY', numbers=(100.0, NAN, 0.0, np.array([], dtype=float)))
@example(action='SELL', numbers=(-37.5, NAN, 0.0, np.array([[579.74, 1.0], [2.5, 44.0]])))
@example(action='BUY', numbers=(100.0, np.array([NAN]), np.array([7.0, 8.0, 9.0]), 1414.0))
def test_that_one_clause_is_the_only_way_aggregate_exposure_differs_for_such_a_number(action, numbers):
    """NEW-WP-03-1 is ONE class of input and no more: for a complex number or
    an array the function still never ends in a contract error, and whenever
    it does not do what the inline code did, the inline code RETURNED a result
    that math.isnan() cannot read and the function raised TypeError. (Anything
    else here would be a second finding.)"""
    held, quantity, pending, order_value = numbers
    order = (held, action, quantity, pending, order_value)
    assert _postcondition_that_fired(lambda: aggregate_exposure(*order)) is None
    then, now = _outcome(lambda: _exposure_then(*order)), _outcome(lambda: _exposure_now(*order))
    if not _same_result(then, now):
        assert then[0] == 'value' and _math_cannot_read(then[1]), (then, now)
        assert now == ('raised', TypeError), (then, now)


# ===========================================================================
# Every clause, as it is attached, refuses a wrong answer
# ===========================================================================
#
# The clause tests further up call the HELPERS that five of the clauses are
# written with. They do not show that a helper is attached to its function,
# and the other clauses have no helper at all. Measured 2026-12-12, on the
# tests as they stood after the third review: of the twenty ``deal.ensure``
# clauses on the kernel's six contracted functions, SEVENTEEN could be
# replaced by ``lambda _: True``, one at a time, and no test noticed - all
# but the three harm clauses of resize_plan, which the introspection test
# further up hands wrong plans. Nothing else looks, and nothing else can: a
# clause that is true of the function is invisible to every test of the
# function, mutation testing changes function bodies and never a contract,
# and CrossHair checks a body against whatever its contract still says.
#
# So each clause is handed, through ``deal.introspection`` - the contract as
# it is ATTACHED to the function - an answer it exists to refuse, and must
# refuse it by name; and the function's own answer for the same arguments is
# refused by nothing.

FOUR_VERDICTS = 'a resize plan has exactly four verdicts'
ONLY_A_TRIM = 'only a trim carries an order, and a trim always carries one'
NAMES_ITS_REASON = 'a refusal names its reason and nothing else does'
TARGET_NOT_REFUSED = 'a target that is not a number was not refused'
POSITION_NOT_DEFERRED = 'a position that is not a number was not deferred'
NOT_UNCHANGED = 'UNCHANGED for a target that is not the position'
NOT_GUESSED = 'a non-evaluable opening value must be reported as 0.0, never guessed'
NO_LIVE_PRICE = 'an order that can fill above its limit was valued without a live price'
BELOW_ITS_FILL = 'an opening order was valued below what it can fill at'
TIER_NOT_GUESSED = 'a tier notional is never negative, and a non-evaluable one is 0.0, never a guess'
BARE_LIMIT = 'the tier valued an order with no live price: a bare client limit was trusted'
BELOW_THE_MARKET = 'the tier valued an order below the live marketable price'
NO_RATE_NO_SIZE = 'no usable rate must size nothing - and a usable rate must size something'
WRONG_DIRECTION = 'the amount was converted in the wrong direction (multiplied by the rate)'
COSTS_MORE = "the shares cost more, in the instrument's currency, than the converted amount"

_CONTRACTED = (resize_plan, opening_valuation, tier_valuation, aggregate_exposure, local_amount,
               shares_for_base_amount)
_QUOTED = (9.90, 10.10, 10.00, 9.50)            # bid, ask, last, close
_DARK = (NAN, NAN, None, None)

# (what is wrong with it, function, arguments, the answer, the clauses that refuse it)
_A_WRONG_ANSWER = [
    # --- resize_plan(held, target) ----------------------------------------------------------
    ('a-fifth-verdict', resize_plan, (100.0, 60.0), ResizePlan('MAYBE', '', 0.0, ''), [FOUR_VERDICTS]),
    ('a-deferral-that-carries-an-order', resize_plan, (100.0, 150.0),
     ResizePlan('DEFERRED', 'SELL', 50.0, GROWTH), [ONLY_A_TRIM]),
    ('a-trim-of-nothing', resize_plan, (100.0, 60.0), ResizePlan('TRIM', 'SELL', 0.0, ''), [ONLY_A_TRIM]),
    ('a-trim-with-no-side', resize_plan, (100.0, 60.0), ResizePlan('TRIM', 'HOLD', 40.0, ''),
     [ONLY_A_TRIM, FROM_FLAT]),
    ('a-deferral-without-a-reason', resize_plan, (100.0, 150.0), ResizePlan('DEFERRED', '', 0.0, ''),
     [NAMES_ITS_REASON]),
    ('a-reason-on-what-is-not-a-refusal', resize_plan, (100.0, 100.0),
     ResizePlan('UNCHANGED', '', 0.0, 'no change'), [NAMES_ITS_REASON]),
    ('a-trim-with-a-reason', resize_plan, (100.0, 60.0), ResizePlan('TRIM', 'SELL', 40.0, 'because'),
     [NAMES_ITS_REASON, ONLY_A_TRIM]),
    ('a-nan-target-deferred-not-refused', resize_plan, (100.0, NAN),
     ResizePlan('DEFERRED', '', 0.0, GROWTH), [TARGET_NOT_REFUSED]),
    ('an-infinite-target-traded', resize_plan, (100.0, -INF), ResizePlan('TRIM', 'SELL', INF, ''),
     [TARGET_NOT_REFUSED, TOO_MUCH, GROWS]),
    ('a-nan-position-refused-not-deferred', resize_plan, (NAN, 60.0),
     ResizePlan('REFUSED', '', 0.0, resize_rule.REASON_TARGET), [POSITION_NOT_DEFERRED]),
    ('unchanged-for-another-target', resize_plan, (100.0, 60.0), ResizePlan('UNCHANGED', '', 0.0, ''),
     [NOT_UNCHANGED]),
    ('unchanged-for-an-infinite-position', resize_plan, (-INF, 60.0), ResizePlan('UNCHANGED', '', 0.0, ''),
     [NOT_UNCHANGED, POSITION_NOT_DEFERRED]),
    ('a-trim-through-zero', resize_plan, (100.0, -50.0), ResizePlan('TRIM', 'SELL', 150.0, ''),
     [GROWS, TOO_MUCH]),
    ('a-trim-on-the-side-that-adds', resize_plan, (100.0, 60.0), ResizePlan('TRIM', 'BUY', 40.0, ''),
     [FROM_FLAT]),
    # --- opening_valuation(action, order_type, limit, live, quantity, multiplier) ------------
    ('a-value-with-no-price-behind-it', opening_valuation, ('SELL', 'MARKET', None, None, 707.0, 1.0),
     (6999.3, False), [NOT_GUESSED]),
    ('a-short-valued-at-its-own-limit-with-no-quote', opening_valuation,
     ('SELL', 'LIMIT', 1.0, None, 400.0, 1.0), (400.0, True), [NO_LIVE_PRICE]),
    ('a-market-order-valued-at-a-stray-limit', opening_valuation,
     ('BUY', 'MARKET', 0.01, None, 5000.0, 1.0), (50.0, True), [NO_LIVE_PRICE]),
    ('a-short-valued-at-its-limit-below-the-market', opening_valuation,
     ('SELL', 'LIMIT', 1.0, 50.0, 400.0, 1.0), (400.0, True), [BELOW_ITS_FILL]),
    ('a-buy-limit-valued-without-the-multiplier', opening_valuation,
     ('BUY', 'LIMIT', 5.0, None, 14.0, 100.0), (70.0, True), [BELOW_ITS_FILL]),
    # --- tier_valuation(bid, ask, last, close, action, order_type, limit, quantity, multiplier)
    ('a-negative-notional', tier_valuation, (*_QUOTED, 'BUY', 'MARKET', None, 10.0, 1.0), (-101.0, True),
     [TIER_NOT_GUESSED, BELOW_THE_MARKET]),
    ('a-notional-that-is-not-evaluable-and-not-zero', tier_valuation,
     (*_DARK, 'BUY', 'MARKET', None, 10.0, 1.0), (55.0, False), [TIER_NOT_GUESSED]),
    ('a-bare-client-limit-with-no-quote', tier_valuation, (*_DARK, 'SELL', 'LIMIT', 1.0, 20.0, 1.0),
     (20.0, True), [BARE_LIMIT]),
    ('a-lowball-limit-under-the-bid', tier_valuation, (*_QUOTED, 'SELL', 'LIMIT', 1.0, 20.0, 1.0),
     (20.0, True), [BELOW_THE_MARKET]),
    ('a-buy-valued-at-the-bid', tier_valuation, (*_QUOTED, 'BUY', 'MARKET', None, 10.0, 1.0),
     (99.0, True), [BELOW_THE_MARKET]),
    ('an-option-valued-without-the-multiplier', tier_valuation,
     (4.90, 5.10, 5.00, 4.50, 'BUY', 'MARKET', None, 6.0, 100.0), (30.6, True), [BELOW_THE_MARKET]),
    # --- aggregate_exposure(held, action, quantity, pending, order_value) --------------------
    ('an-unreadable-position-read-as-flat', aggregate_exposure, (None, 'BUY', 100, 0.0, 1414.0), 1414.0,
     [MUST_BE_NAN]),
    ('an-add-judged-on-the-order-less-a-cent', aggregate_exposure, (100, 'BUY', 41, 0.0, 579.74), 579.73,
     [FEWER_THAN_ITS_OWN]),
    # --- local_amount(amount, rate) ----------------------------------------------------------
    ('no-rate-read-as-a-rate-of-one', local_amount, (1420.0, None), 1420.0, [NO_RATE_NO_SIZE]),
    ('a-zero-rate-read-as-a-rate-of-one', local_amount, (1420.0, 0.0), 1420.0, [NO_RATE_NO_SIZE]),
    ('a-rate-and-no-amount', local_amount, (1420.0, 1.40), None, [NO_RATE_NO_SIZE]),
    ('multiplied-by-a-rate-above-one', local_amount, (1420.0, 1.40), 1988.0, [WRONG_DIRECTION]),
    ('multiplied-by-a-rate-below-one', local_amount, (1420.0, 0.5), 710.0, [WRONG_DIRECTION]),
    # --- shares_for_base_amount(amount, price, rate, multiplier) -----------------------------
    ('the-amount-not-converted', shares_for_base_amount, (1420.0, 10.10, 1.40, 1.0), 140, [COSTS_MORE]),
    ('one-share-too-many', shares_for_base_amount, (1420.0, 10.10, 1.40, 1.0), 101, [COSTS_MORE]),
    ('the-multiplier-forgotten', shares_for_base_amount, (2900.0, 5.10, 1.40, 100.0), 406, [COSTS_MORE]),
    ('one-contract-too-many', shares_for_base_amount, (2900.0, 5.10, 1.40, 100.0), 5, [COSTS_MORE]),
    ('rounded-up-to-one-share', shares_for_base_amount, (14.13, 10.10, 1.40), 1, [COSTS_MORE]),
    ('no-shares-at-all', shares_for_base_amount, (1420.0, 10.10, 1.40), 0, [COSTS_MORE]),
]


def _postconditions(function):
    """The ``deal.ensure`` clauses attached to ``function``."""
    return [contract for contract in deal.introspection.get_contracts(function)
            if isinstance(contract, deal.introspection.Ensure)]


def _refused_by(function, arguments, answer):
    """The messages of the clauses attached to ``function`` that refuse
    ``answer`` as what it returned for ``arguments``."""
    refused = []
    for clause in _postconditions(function):
        try:
            clause.validate(*arguments, result=answer)
        except deal.PostContractError:
            refused.append(clause.message)
    return sorted(refused)


@pytest.mark.parametrize(('function', 'arguments', 'answer', 'refused_by'),
                         [pytest.param(*row[1:], id=f'{row[1].__name__}-{row[0]}') for row in _A_WRONG_ANSWER])
def test_each_clause_as_it_is_attached_refuses_a_wrong_answer(function, arguments, answer, refused_by):
    assert refused_by, 'every row is an answer that has to be refused'
    assert _refused_by(function, arguments, answer) == sorted(refused_by)
    # ... and it is not the function's own answer, which nothing refuses
    try:
        own = function(*arguments)
    except ValueError:
        return                      # the function has no answer for these arguments at all
    assert own != answer
    assert _refused_by(function, arguments, own) == []


def test_every_clause_attached_to_the_kernel_is_shown_an_answer_it_refuses():
    """The table above is complete, and stays so: a clause that is attached
    to one of the six functions and refuses no row of it fails here - a new
    clause needs its row - and so does a row naming a clause that is no
    longer attached, and a function left with no clause at all."""
    attached = {(function.__name__, clause.message)
                for function in _CONTRACTED for clause in _postconditions(function)}
    shown = {(function.__name__, message)
             for _, function, _, _, refused_by in _A_WRONG_ANSWER for message in refused_by}
    assert shown == attached
    assert {name for name, _ in attached} == {function.__name__ for function in _CONTRACTED}


# ===========================================================================
# What production composes in two steps is shares_for_base_amount
# ===========================================================================
#
# Nothing in production calls ``shares_for_base_amount``: the direct path
# reaches the same composition in two places (``local_amount`` in
# ``Trader._place_order_simple``, the share count in ``TradeExecutioner.
# helper_create_order``). This is the check that the function says what the
# path does - through the real RPC handler, intent journal, gates and
# chokepoint, in a CAD account with a rate, a multiplier and a spread.

_AMOUNT_INSTRUMENTS = {'stock': (stock, 1.0, True), 'option': (option, 100.0, True),
                       'base': (base_stock, 1.0, False)}


def _placed_for_an_amount(name, action, amount, rate, bid, ask):
    instrument, _, _ = _AMOUNT_INSTRUMENTS[name]
    with tempfile.TemporaryDirectory(prefix='mmr-kernel-amount-') as directory:
        contract = instrument()
        book = {contract.conId: quote(contract, bid=bid, ask=ask, last=(bid + ask) / 2, close=bid)}
        trader = money_trader(pathlib.Path(directory), net_liquidation=1e15, quotes=book,
                              rates={} if rate is None else {'USD': rate})
        try:
            result = asyncio.run(direct_order(trader, contract, action, None, amount=amount))
            return result, [(t.order.action, float(t.order.totalQuantity)) for t in trader.placed]
        finally:
            close_trader(trader)


def _what_the_function_says(name, action, amount, rate, bid, ask):
    """The shares, or the refusal text."""
    _, multiplier, foreign = _AMOUNT_INSTRUMENTS[name]
    try:
        return shares_for_base_amount(amount, ask if action == 'BUY' else bid,
                                      rate if foreign else 1.0, multiplier)
    except ValueError as ex:
        return str(ex)


@pytest.mark.parametrize(('name', 'action', 'amount', 'rate', 'shares'), [
    ('stock', 'BUY', 1420.0, 1.40, 100),            # 1,014.29 USD / 10.10
    ('stock', 'SELL', 1420.0, 1.40, 102),           # 1,014.29 USD /  9.90
    ('option', 'BUY', 2900.0, 1.40, 2),             # 2,071.43 USD / 1,010 (the option's ask here is 10.10)
    ('base', 'BUY', 1420.0, 1.40, 140),             # no conversion: 1,420 CAD / 10.10
    ('stock', 'BUY', 1420, 0.5, 281),               # an integer amount; a currency worth half a base unit
    ('stock', 'BUY', 14.13, 1.40, 'does not cover one whole share'),
    ('stock', 'BUY', 1420.0, None, NO_RATE),
])
def test_what_the_direct_path_places_for_an_amount_is_what_shares_for_base_amount_says(
        name, action, amount, rate, shares):
    said = _what_the_function_says(name, action, amount, rate, 9.90, 10.10)
    result, orders = _placed_for_an_amount(name, action, amount, rate, 9.90, 10.10)
    if isinstance(shares, int):
        assert said == shares
        assert result.is_success(), result.error
        assert orders == [(action, float(shares))]
    else:
        assert shares in said and shares in result.error
        assert not result.is_success() and orders == []


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(name=st.sampled_from(sorted(_AMOUNT_INSTRUMENTS)), action=st.sampled_from(['BUY', 'SELL']),
       amount=st.one_of(st.integers(min_value=1, max_value=50_000_000).map(lambda cents: cents / 100),
                        st.integers(min_value=1, max_value=500_000)),
       rate=st.one_of(st.none(), st.integers(min_value=200, max_value=500_000).map(lambda n: n / 10_000)),
       bid=st.integers(min_value=5, max_value=500_000).map(lambda cents: cents / 100),
       spread=st.integers(min_value=1, max_value=200).map(lambda cents: cents / 100))
def test_for_any_amount_the_direct_path_places_what_shares_for_base_amount_says(
        name, action, amount, rate, bid, spread):
    ask = round(bid + spread, 2)
    said = _what_the_function_says(name, action, amount, rate, bid, ask)
    result, orders = _placed_for_an_amount(name, action, amount, rate, bid, ask)
    if isinstance(said, int):
        assert result.is_success(), result.error
        assert orders == [(action, float(said))]
    else:
        assert not result.is_success() and orders == []
        assert said in result.error


def test_the_modules_export_what_the_order_path_imports():
    assert gate_valuation.opening_valuation is opening_valuation
    assert gate_valuation.tier_valuation is tier_valuation
    assert gate_valuation.tier_live_price is tier_live_price
    assert gate_valuation.aggregate_exposure is aggregate_exposure
