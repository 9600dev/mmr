"""Tests for trader.trading.order_math.whole_shares_for_notional.

The invariant under test: result >= 1 and result * price * multiplier <= amount,
or ValueError. Never a bump-to-1 — that's the bug class this function kills.

The last section is order_notional at the two edges of the float range.
"""

import math
import os
import sys
from fractions import Fraction

import deal
import pytest
from hypothesis import example, given, settings, strategies as st

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from trader.trading.order_math import order_notional, whole_shares_for_notional


class TestExactFloors:
    def test_exact_multiple(self):
        assert whole_shares_for_notional(1000.0, 10.0) == 100

    def test_floors_partial_share(self):
        assert whole_shares_for_notional(1050.0, 100.0) == 10

    def test_floors_never_rounds_up(self):
        # round() would give 36 (36 * 140 = 5040 > 5000); floor gives 35
        assert whole_shares_for_notional(5000.0, 140.0) == 35

    def test_just_below_two_shares(self):
        assert whole_shares_for_notional(199.99, 100.0) == 1

    def test_exactly_one_share(self):
        assert whole_shares_for_notional(100.0, 100.0) == 1

    def test_multiplier(self):
        # options-style contract: 100x multiplier
        assert whole_shares_for_notional(10_000.0, 3.0, multiplier=100.0) == 33

    def test_multiplier_refusal(self):
        with pytest.raises(ValueError, match='fractional shares'):
            whole_shares_for_notional(250.0, 3.0, multiplier=100.0)

    def test_fp_boundary_never_exceeds_notional(self):
        # 8.28 / 2.76 == 3.0000000000000004 in floats, but 3 * 2.76 > 8.28
        shares = whole_shares_for_notional(8.28, 2.76)
        assert shares * 2.76 <= 8.28
        assert shares >= 1


class TestRefusal:
    def test_brka_class_regression(self):
        # amount=$5000 on a $700k stock must REFUSE, never return 1
        with pytest.raises(ValueError) as excinfo:
            whole_shares_for_notional(5000.0, 700_000.0)
        msg = str(excinfo.value)
        assert '5000' in msg
        assert '700000' in msg
        assert 'fractional shares' in msg

    def test_auto_sized_amount_below_price(self):
        # the live bug: ~$340 auto-sized amount on a >$510 stock became 1 share
        with pytest.raises(ValueError, match='fractional shares'):
            whole_shares_for_notional(340.0, 510.0)

    def test_refusal_names_amount_and_price(self):
        with pytest.raises(ValueError, match=r'340\.0.*510\.0'):
            whole_shares_for_notional(340.0, 510.0)


class TestBadInputs:
    @pytest.mark.parametrize('amount', [0.0, -1.0, -5000.0, float('nan'), float('inf'), float('-inf')])
    def test_bad_amount(self, amount):
        with pytest.raises(ValueError, match='amount'):
            whole_shares_for_notional(amount, 100.0)

    @pytest.mark.parametrize('price', [0.0, -0.01, float('nan'), float('inf')])
    def test_bad_price(self, price):
        with pytest.raises(ValueError, match='price'):
            whole_shares_for_notional(1000.0, price)

    @pytest.mark.parametrize('multiplier', [0.0, -100.0, float('nan'), float('inf')])
    def test_bad_multiplier(self, multiplier):
        with pytest.raises(ValueError, match='multiplier'):
            whole_shares_for_notional(1000.0, 10.0, multiplier=multiplier)

    def test_non_numeric_price(self):
        with pytest.raises(ValueError, match='price'):
            whole_shares_for_notional(1000.0, '10')

    def test_non_numeric_amount(self):
        with pytest.raises(ValueError, match='amount'):
            whole_shares_for_notional(None, 10.0)

    def test_error_names_offending_value(self):
        with pytest.raises(ValueError, match=r'-1\.0'):
            whole_shares_for_notional(-1.0, 100.0)


class TestProperties:
    @given(
        amount=st.floats(min_value=1.0, max_value=1e7, allow_nan=False, allow_infinity=False),
        price=st.floats(min_value=0.01, max_value=1e6, allow_nan=False, allow_infinity=False),
    )
    def test_result_within_notional_or_refuses(self, amount, price):
        try:
            shares = whole_shares_for_notional(amount, price)
        except ValueError:
            # refusal happens exactly when one share is unaffordable
            assert price > amount
            return
        assert isinstance(shares, int)
        assert shares >= 1
        assert shares * price <= amount

    @given(
        amount=st.floats(min_value=1.0, max_value=1e7, allow_nan=False, allow_infinity=False),
        price=st.floats(min_value=0.01, max_value=1e6, allow_nan=False, allow_infinity=False),
        multiplier=st.floats(min_value=1.0, max_value=1000.0, allow_nan=False, allow_infinity=False),
    )
    def test_multiplier_property(self, amount, price, multiplier):
        try:
            shares = whole_shares_for_notional(amount, price, multiplier)
        except ValueError:
            assert price * multiplier > amount
            return
        assert shares >= 1
        assert shares * price * multiplier <= amount

    @given(
        amount=st.floats(min_value=1.0, max_value=1e7, allow_nan=False, allow_infinity=False),
        price=st.floats(min_value=0.01, max_value=1e6, allow_nan=False, allow_infinity=False),
    )
    def test_one_more_share_would_exceed(self, amount, price):
        """The floor is tight: buying one extra share would cost more than amount."""
        try:
            shares = whole_shares_for_notional(amount, price)
        except ValueError:
            return
        assert (shares + 1) * price > amount or math.isclose((shares + 1) * price, amount)


class TestLargeFiniteQuantities:
    @pytest.mark.timeout(2)
    @pytest.mark.parametrize(('amount', 'price', 'multiplier'), [
        (1e30, 0.1, 100.0),
        (sys.float_info.max, 0.1, 100.0),
        (1e308, 1e308, 1e-308),
    ])
    def test_extreme_sizing_finishes_without_overspending(self, amount, price, multiplier):
        # The old one-share correction could need trillions of iterations
        # while many neighboring Python ints converted to the same float.
        # The final case also covers an overflowing intermediate product.
        quantity = whole_shares_for_notional(amount, price, multiplier)
        assert isinstance(quantity, int)
        assert quantity >= 1
        assert quantity * price * multiplier <= amount
        assert (quantity + 1) * price * multiplier > amount

    @pytest.mark.timeout(2)
    def test_large_affordable_floor_keeps_the_existing_fast_path_result(self):
        amount = 1e300
        quantity = whole_shares_for_notional(amount, 1.0)
        assert quantity == math.floor(amount)
        assert quantity * 1.0 <= amount


@pytest.mark.parametrize('price', [10**18, 1e18], ids=['integer-price', 'float-price'])
def test_exact_integer_budget_cannot_round_up_to_one_share(price):
    with pytest.raises(ValueError, match='does not cover one whole share'):
        whole_shares_for_notional(10**18 - 1, price)

    assert whole_shares_for_notional(10**18, price) == 1


# ---------------------------------------------------------------------------
# order_notional: a product that leaves the float range
# ---------------------------------------------------------------------------
#
# quantity x price x multiplier of three finite, positive numbers can still
# underflow to 0.0 or overflow to inf, and neither is a valuation. Until
# 2026-12-11 only the overflow was refused: 1e-200 shares at a price of 1e-200
# came back (0.0, True) - a zero that claimed to be a valuation (BUG-61). The
# approver tier read it as "under every threshold", the audit record as a real
# figure, and a day's turnover as free. The invariants of record are in
# tests/invariants/test_order_notional.py; this is the arithmetic at the two
# edges, checked against exact rational arithmetic.

SMALLEST = 5e-324                                      # the smallest positive double, 2 ** -1074
LARGEST_PRICE = math.nextafter(sys.float_info.max, 0.0)   # sys.float_info.max itself is "unset"
# An exact product at or below half the smallest double rounds to zero (a tie
# goes to the even neighbour, which is zero); one at or above the largest
# double plus half its last place rounds to infinity.
ROUNDS_TO_ZERO = Fraction(1, 2 ** 1075)
ROUNDS_TO_INFINITY = Fraction(sys.float_info.max) + Fraction(2 ** 970)

EVALUABLE_ZERO = 'an evaluable notional is strictly positive: zero is "could not value", never a valuation'
GUESSED = 'a non-evaluable notional must be reported as 0.0, never guessed'
NEGATIVE = 'a notional cannot be negative'

_anywhere_positive = st.one_of(
    st.floats(min_value=SMALLEST, max_value=LARGEST_PRICE),
    st.floats(min_value=SMALLEST, max_value=1e-150),      # weighted toward both ends of the range:
    st.floats(min_value=1e150, max_value=LARGEST_PRICE),  # that is where products leave it
    st.floats(min_value=1e-6, max_value=1e6),
)


class TestANotionalThatLeavesTheFloatRange:
    @pytest.mark.parametrize(('candidates', 'quantity', 'multiplier', 'expected'), [
        # the smallest positive double is still a valuation ...
        ((SMALLEST,), 1.0, 1.0, (SMALLEST, True)),
        ((SMALLEST,), 0.75, 1.0, (SMALLEST, True)),            # rounds UP to it
        ((1e-161,), 1e-162, 1.0, (1e-161 * 1e-162, True)),     # 1e-323: two steps above zero
        ((1.0,), 1.0, SMALLEST, (SMALLEST, True)),
        # ... and anything that rounds to zero is not one
        ((SMALLEST,), 0.5, 1.0, (0.0, False)),                 # exactly half: the tie goes to zero
        ((SMALLEST,), 0.25, 1.0, (0.0, False)),
        ((1e-200,), 1e-200, 1.0, (0.0, False)),
        ((1e-200,), -1e-200, 1.0, (0.0, False)),               # a size, not a direction
        ((1e-100,), 1e-100, 1e-200, (0.0, False)),             # through the multiplier
        ((0.5,), 1.0, SMALLEST, (0.0, False)),
        # the first usable price decides: a later candidate is not tried ...
        ((1e-200, 10.0), 1e-200, 1.0, (0.0, False)),           # not 1e-199 at the second
        ((0, None, 1e-200, 10.0), 1e-200, 1.0, (0.0, False)),  # (what is no price is still skipped)
        # ... which is the rule the overflow always had
        ((1e200, 10.0), 1e200, 1.0, (0.0, False)),
        ((1e200,), 1e200, 1.0, (0.0, False)),
        ((1e154,), 1e154, 1.0, (1e154 * 1e154, True)),         # 1e308: still a double
        # ordinary values on either side of one dollar
        ((0.25,), 2.0, 1.0, (0.5, True)),
        ((1.0,), 1.0, 1.0, (1.0, True)),
        ((0.01,), 1.0, 100.0, (1.0, True)),
    ])
    def test_the_edges_of_the_float_range(self, candidates, quantity, multiplier, expected):
        assert order_notional(candidates, quantity, multiplier) == expected

    @settings(max_examples=3000, deadline=None)
    @given(price=_anywhere_positive, quantity=_anywhere_positive, short=st.booleans())
    @example(price=SMALLEST, quantity=0.5, short=False)                    # the tie: zero
    @example(price=SMALLEST, quantity=0.5000000000000001, short=False)     # one step past it
    @example(price=1e-200, quantity=1e-200, short=True)
    @example(price=LARGEST_PRICE, quantity=1.0000000000000002, short=False)   # just past the top
    @example(price=sys.float_info.max / 2, quantity=2.0, short=False)      # the largest double itself
    def test_a_price_and_a_size_are_valued_exactly_when_their_exact_product_is_a_positive_double(
            self, price, quantity, short):
        """For every positive price below the unset sentinel and every size,
        against exact rational arithmetic: the order has a value exactly when
        the true product rounds to a positive, finite double - and the value
        is that double. Otherwise it is (0.0, False), at both ends."""
        exact = Fraction(price) * Fraction(quantity)
        notional, evaluable = order_notional((price,), -quantity if short else quantity)
        if ROUNDS_TO_ZERO < exact < ROUNDS_TO_INFINITY:
            assert (notional, evaluable) == (float(exact), True)
            assert 0.0 < notional < math.inf
        else:
            assert (notional, evaluable) == (0.0, False)

    @pytest.mark.parametrize(('answer', 'refused_by'), [
        ((0.0, False), []),
        ((19.5, True), []),
        ((SMALLEST, True), []),
        ((0.0, True), [EVALUABLE_ZERO]),                       # BUG-61: what underflow used to return
        ((-0.0, True), [EVALUABLE_ZERO]),
        ((19.5, False), [GUESSED]),
        ((-19.5, True), [NEGATIVE, EVALUABLE_ZERO]),
        ((-19.5, False), [GUESSED, NEGATIVE]),
        ((float('nan'), True), [NEGATIVE, EVALUABLE_ZERO]),
    ])
    def test_the_contract_refuses_a_zero_that_claims_to_be_a_valuation(self, answer, refused_by):
        """The postconditions, each handed an answer: a clause that quietly
        accepts everything looks exactly like one that is satisfied."""
        refused = []
        for contract in deal.introspection.get_contracts(order_notional):
            if not isinstance(contract, deal.introspection.Ensure):
                continue
            try:
                contract.validate((1e-200,), 1e-200, 1.0, result=answer)
            except deal.PostContractError:
                refused.append(contract.message)
        assert sorted(refused) == sorted(refused_by)


class _NoFloat:
    """A price field whose float() raises something that is neither TypeError nor
    ValueError - what an integer too large for a double does, by another route."""

    def __float__(self):
        raise RuntimeError('this field has no float')

    def __repr__(self):
        return '_NoFloat()'


# No size to value: a quantity or a multiplier that is zero, not finite, negative or not a
# number at all.
_NO_SIZE = [(0.0, 1.0), (-0.0, 1.0), (0, 1.0), (float('inf'), 1.0), (float('nan'), 1.0), (None, 1.0),
            ('ten', 1.0), (10.0, 0.0), (10.0, -0.0), (10.0, -1.0), (10.0, float('inf')),
            (10.0, float('nan')), (10.0, 'x')]


@pytest.mark.parametrize(('quantity', 'multiplier'), _NO_SIZE)
@pytest.mark.parametrize('candidates', [(10 ** 400,), (_NoFloat(),), (10 ** 400, 19.5), (19.5,), ()],
                         ids=['too-large-for-a-double', 'no-float', 'unreadable-then-a-price', 'a-price',
                              'no-price'])
def test_an_order_with_no_size_is_not_valued_whatever_its_prices_are(candidates, quantity, multiplier):
    """Nothing to multiply is (0.0, False), and it is so BEFORE a single price is read: a
    price field that cannot be read at all does not turn "no valuation" into an exception.

    Why this is stated at all. Until 2026-12-11 the two guards on the quantity and on the
    multiplier were what kept a zero or a negative product from being reported as a
    valuation. The product itself is checked now (it must be finite and above zero), so
    for every VALUE the function returns those guards have become redundant - weaken
    either of them and no result changes. What they still decide is the order of events:
    an order with no size is answered without looking at the prices. That is the property
    here, and it is what tells the guards from their absence."""
    assert order_notional(candidates, quantity, multiplier) == (0.0, False)
