"""``trader.trading.base_currency``: the contract on ``to_base`` is live and says what it means.

The properties of the conversion are the spec
(``tests/invariants/test_base_currency.py``). This file is about the
CONTRACT that sits on the function, because a contract can be wrong in two
quiet ways the spec does not see:

* it can be switched off, or never evaluated - then CrossHair proves nothing
  and a wrong implementation runs in production with no objection;
* its predicates can be weaker than their names - "same side" that accepts
  the opposite sign, "scaled the way the rate says" that accepts anything.
  The mutation pass never mutates the lambdas inside ``@deal.ensure`` (they
  are the spec), so the predicates are named functions here and are pinned
  by the truth tables below: weakening one fails a test.

It also pins the exceptions the contract lets through unchanged, which is
what makes the move out of ``trader/sdk.py`` behaviour-preserving.
"""
import math
from decimal import Decimal

import deal
import pytest

from trader.sdk import MMR
from trader.trading import base_currency
from trader.trading.base_currency import _same_side, _scaled_the_way_the_rate_says, to_base


class TestSameSide:
    """value, result -> may the contract accept it?"""

    @pytest.mark.parametrize(('value', 'result', 'accepted'), [
        (5.0, 7.0, True),
        (5.0, 0.0, True),           # a tiny product rounds to zero
        (5.0, -0.0, True),
        (5.0, -7.0, False),         # a long valued as a short
        (5.0, -1e-300, False),
        (-5.0, -7.0, True),
        (-5.0, 0.0, True),
        (-5.0, -0.0, True),
        (-5.0, 7.0, False),         # a short valued as a long
        (-5.0, 1e-300, False),
        (0.0, 0.0, True),
        (-0.0, 0.0, True),
        (0.0, -0.0, True),
        (0.0, 1e-300, False),       # nothing is worth something
        (0.0, -1e-300, False),
        (1e-300, 1e-300, True),
        (-1e-300, -1e-300, True),
    ])
    def test_truth_table(self, value, result, accepted):
        assert _same_side(value, result) is accepted


class TestScaledTheWayTheRateSays:
    """value, rate, result -> may the contract accept it?"""

    @pytest.mark.parametrize(('value', 'rate', 'result', 'accepted'), [
        # a rate above 1: the base figure is at least as large
        (10.0, 1.4, 14.0, True),
        (10.0, 1.4, 10.0, True),
        (10.0, 1.4, 9.999, False),
        (10.0, 1.4, 7.142857, False),       # divided instead of multiplied
        (10.0, 1.0000001, 9.999, False),    # just above 1 counts as above 1
        (10.0, 1.5, 9.0, False),            # between 1 and 2
        (10.0, 2.0, 5.0, False),
        # a rate below 1: at most as large
        (10.0, 0.9, 9.0, True),
        (10.0, 0.9, 10.0, True),
        (10.0, 0.9, 10.001, False),
        (10.0, 0.9, 11.111111, False),      # divided instead of multiplied
        (10.0, 0.9999999, 10.001, False),
        (10.0, 0.5, 20.0, False),
        # a rate of exactly 1: the same size, either way round
        (10.0, 1.0, 10.0, True),
        (10.0, 1.0, 10.001, False),
        (10.0, 1.0, 9.999, False),
        # size, not sign: a short is measured by its magnitude
        (-10.0, 1.4, -14.0, True),
        (-10.0, 1.4, -9.0, False),
        (-10.0, 0.9, -9.0, True),
        (-10.0, 0.9, -11.0, False),
        (10.0, 1.4, -14.0, True),           # (the sign is the other predicate's business)
        # zero is every size's lower bound
        (0.0, 1.4, 0.0, True),
        (0.0, 0.9, 0.0, True),
        (0.0, 0.9, 1.0, False),
        (10.0, 0.9, 0.0, True),
        (10.0, 1.4, 0.0, False),
    ])
    def test_truth_table(self, value, rate, result, accepted):
        assert _scaled_the_way_the_rate_says(value, rate, result) is accepted

    def test_an_integer_value_is_measured_as_the_float_it_is_converted_to(self):
        """2**53 + 1 has no float; the product is computed from its nearest
        float, and so is the comparison - or a rate of 1 would 'shrink' it."""
        big = 2 ** 53 + 1
        assert float(big) < big
        assert _scaled_the_way_the_rate_says(big, 1.0, float(big)) is True
        assert to_base(big, 'USD', {'USD': 1.0}) == float(big)


class TestTheContractIsLive:

    @pytest.mark.parametrize(('predicate', 'message'), [
        ('_same_side', 'other side of zero'),
        ('_scaled_the_way_the_rate_says', 'base currency per unit of local currency'),
    ])
    def test_a_result_the_predicate_rejects_is_not_returned(self, monkeypatch, predicate, message):
        """Stand a predicate on its head: the very next conversion is refused by
        the contract, so the predicates are evaluated on every call."""
        assert to_base(10.0, 'USD', {'USD': 1.4}) == pytest.approx(14.0)
        monkeypatch.setattr(base_currency, predicate, lambda *args: False)
        with pytest.raises(deal.PostContractError, match=message):
            to_base(10.0, 'USD', {'USD': 1.4})

    def test_an_exception_the_contract_does_not_declare_is_a_contract_violation(self):
        """The one place where the contracted function differs from the method it
        came from: a rate table whose own lookup raises something other than
        ValueError / TypeError / OverflowError. No caller passes one (the table
        is the dict the RPC returned); if one ever does, it is told the
        contract was broken instead of being handed the stray exception."""
        class _Broken(dict):
            def __contains__(self, key):
                raise LookupError('the table itself is broken')

        with pytest.raises(deal.RaisesContractError):
            to_base(10.0, 'USD', _Broken(USD=1.4))

    def test_the_sdk_entry_point_runs_under_the_same_contract(self, monkeypatch):
        monkeypatch.setattr(base_currency, '_same_side', lambda *args: False)
        with pytest.raises(deal.PostContractError):
            MMR._to_base(10.0, 'USD', {'USD': 1.4})


class TestWhatTheContractLetsThrough:
    """The exceptions a caller saw before the conversion carried a contract are
    the exceptions it sees now: none is wrapped in a contract error."""

    @pytest.mark.parametrize(('value', 'rates', 'exception', 'text'), [
        (100.0, {}, ValueError, "FX rate unavailable for 'USD'"),
        (100.0, {'USD': 0.0}, ValueError, "invalid FX valuation for 'USD'"),
        (float('nan'), {'USD': 1.4}, ValueError, "invalid FX valuation for 'USD'"),
        (1e308, {'USD': 1e10}, ValueError, "FX valuation overflow for 'USD'"),
        (100.0, {'USD': 'one point four'}, ValueError, 'could not convert string to float'),
        (100.0, {'USD': None}, TypeError, 'NoneType'),
        (None, {'USD': 1.4}, TypeError, 'must be real number'),
        (Decimal('100'), {'USD': 1.4}, TypeError, 'Decimal'),
        (100.0, {'USD': 10 ** 400}, OverflowError, 'too large'),
        (10 ** 400, {'USD': 1.4}, OverflowError, 'too large'),
    ])
    def test_exception_type_and_text(self, value, rates, exception, text):
        with pytest.raises(exception) as raised:
            to_base(value, 'USD', rates)
        assert type(raised.value) is exception and text in str(raised.value)
        assert not isinstance(raised.value, deal.ContractError)


class TestTheArithmetic:
    """Plain cases, one per line of the function."""

    @pytest.mark.parametrize(('value', 'currency', 'rates', 'expected'), [
        (10.0, 'USD', {'USD': 1.4}, 14.0),
        (1000.0, 'AUD', {'AUD': 0.9, 'USD': 1.4}, 900.0),
        (-5000.0, 'USD', {'USD': 1.4}, -7000.0),
        (1_000_000.0, 'JPY', {'JPY': 0.0095}, 9500.0),
        (123.45, 'CAD', {'CAD': 1.0}, 123.45),
        (0.0, 'USD', {'USD': 1.4}, 0.0),
        (2.0, 'USD', {'USD': 0.5}, 1.0),            # a rate between 0 and 1 is a rate
        (2.0, 'USD', {'USD': 1.0}, 2.0),
        (2.0, 'USD', {'USD': 1e-9}, 2e-9),          # however small, if positive
    ])
    def test_value_times_rate(self, value, currency, rates, expected):
        assert to_base(value, currency, rates) == pytest.approx(expected, rel=1e-12)

    def test_the_result_is_a_float(self):
        assert type(to_base(7, 'USD', {'USD': 2})) is float

    @pytest.mark.parametrize('currency', ['', None, 0])
    def test_a_blank_currency_is_refused_even_when_the_table_has_that_key(self, currency):
        with pytest.raises(ValueError, match='FX rate unavailable'):
            to_base(1.0, currency, {currency: 1.0})

    def test_the_smallest_positive_rate_is_accepted_and_zero_is_not(self):
        assert to_base(1.0, 'USD', {'USD': 5e-324}) == 5e-324
        with pytest.raises(ValueError, match='invalid FX valuation'):
            to_base(1.0, 'USD', {'USD': 0.0})

    def test_the_largest_finite_product_is_an_answer(self):
        largest = 1.7976931348623157e308
        assert to_base(largest, 'USD', {'USD': 1.0}) == largest
        assert math.isfinite(to_base(largest / 2, 'USD', {'USD': 2.0}))
