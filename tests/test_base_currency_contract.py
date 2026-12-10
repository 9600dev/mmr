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

It also pins what makes the move out of ``trader/sdk.py`` behaviour-preserving:
the exceptions the contract lets through unchanged, and that the contract asks
no more of a value than the method did (a value that is a number only by
conversion is answered as before). Where the contracted function does differ
from the method, a condition of the contract is false, and each such place is
stated as a test: an exception type the contract does not declare, a value
whose own product contradicts its own number, and a result that reads
differently the second time it is read. No real number does any of them.
"""
import math
from decimal import Decimal

import deal
import pytest

from trader.sdk import MMR
from trader.trading import base_currency
from trader.trading.base_currency import (_can_be_valued, _same_side, _scaled_the_way_the_rate_says,
                                          to_base)

NAN, INF = float('nan'), float('inf')


class TestCanBeValued:
    """value, currency, rate table -> may a number come back at all?"""

    @pytest.mark.parametrize(('value', 'currency', 'rates', 'accepted'), [
        (100.0, 'USD', {'USD': 1.4}, True),
        (-100.0, 'USD', {'USD': 1.4}, True),
        (0.0, 'USD', {'USD': 1.4}, True),
        (100.0, 'USD', {'USD': 1.0}, True),
        (100.0, 'USD', {'USD': 0.5}, True),                 # below 1 is a rate
        (100.0, 'USD', {'USD': 5e-324}, True),              # however small, if positive
        (100.0, 'USD', {'USD': '1.4'}, True),               # text that reads as a number is used as one
        (100.0, 'USD', {'CAD': 1.0, 'USD': 1.4}, True),
        # the rate
        (100.0, 'USD', {'USD': 0.0}, False),                # every position worth nothing
        (100.0, 'USD', {'USD': -0.0}, False),
        (100.0, 'USD', {'USD': -1.4}, False),               # a long valued as a short
        (100.0, 'USD', {'USD': NAN}, False),
        (100.0, 'USD', {'USD': INF}, False),
        (100.0, 'USD', {'USD': -INF}, False),
        # the currency
        (100.0, 'JPY', {'USD': 1.4}, False),                # no rate for this currency
        (100.0, 'USD', {}, False),
        (100.0, 'usd', {'USD': 1.4}, False),                # another spelling is another key
        (100.0, '', {'': 1.0}, False),                      # no currency, even where the table has that key
        (100.0, None, {None: 1.0}, False),
        (100.0, 0, {0: 1.0}, False),
        # the value
        (NAN, 'USD', {'USD': 1.4}, False),                  # a position IB has not marked
        (INF, 'USD', {'USD': 1.4}, False),
        (-INF, 'USD', {'USD': 1.4}, False),
    ])
    def test_truth_table(self, value, currency, rates, accepted):
        assert _can_be_valued(value, currency, rates) is accepted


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
        ('_can_be_valued', 'only for a finite value in a named currency'),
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
        """One of the places where the contracted function differs from the
        method it came from (the others are the next-but-one test and
        ``TestAValueThatIsANumberOnlyByConversion::
        test_a_value_whose_own_product_contradicts_its_own_number``): a rate
        table whose own lookup raises something other than ValueError /
        TypeError / OverflowError. No caller passes one (the table is the dict
        the RPC returned); if one ever does, it is told the contract was broken
        instead of being handed the stray exception."""
        class _Broken(dict):
            def __contains__(self, key):
                raise LookupError('the table itself is broken')

        with pytest.raises(deal.RaisesContractError):
            to_base(10.0, 'USD', _Broken(USD=1.4))

    def test_the_sdk_entry_point_runs_under_the_same_contract(self, monkeypatch):
        monkeypatch.setattr(base_currency, '_same_side', lambda *args: False)
        with pytest.raises(deal.PostContractError):
            MMR._to_base(10.0, 'USD', {'USD': 1.4})

    def test_the_condition_that_the_result_is_finite_is_there_too(self):
        """It has no predicate to stand on its head: the body refuses a product
        that is not finite, and the contract's first condition says the same
        of what is returned. A result that stops being finite between the
        body's look and the contract's shows the condition is evaluated - and
        is the third place where the contracted function differs from the
        method it came from, which read the result once and returned it."""
        class Decaying:
            """Finite the first time it is read, infinite ever after."""
            reads = 0

            def __float__(self):
                self.reads += 1
                return 14.0 if self.reads == 1 else INF

        with pytest.raises(deal.PostContractError, match='always a finite number'):
            to_base(_Money(10.0, times=lambda amount, rate: Decaying()), 'USD', {'USD': 1.4})


class TestWhatTheContractLetsThrough:
    """The exceptions a caller saw before the conversion carried a contract are
    the exceptions it sees now: none is wrapped in a contract error."""

    @pytest.mark.parametrize(('value', 'rates', 'exception', 'text'), [
        # raised by the function, in its own words
        (100.0, {}, ValueError, "FX rate unavailable for 'USD'"),
        (100.0, {'USD': 0.0}, ValueError, "invalid FX valuation for 'USD'"),
        (float('nan'), {'USD': 1.4}, ValueError, "invalid FX valuation for 'USD'"),
        (1e308, {'USD': 1e10}, ValueError, "FX valuation overflow for 'USD'"),
        # raised by the interpreter on the function's behalf: the type is what
        # a caller can rely on, the wording is CPython's and is not pinned
        (100.0, {'USD': 'one point four'}, ValueError, ''),
        (100.0, {'USD': None}, TypeError, ''),
        (None, {'USD': 1.4}, TypeError, ''),
        (Decimal('100'), {'USD': 1.4}, TypeError, ''),
        (100.0, {'USD': 10 ** 400}, OverflowError, ''),
        (10 ** 400, {'USD': 1.4}, OverflowError, ''),
    ])
    def test_exception_type_and_text(self, value, rates, exception, text):
        with pytest.raises(exception) as raised:
            to_base(value, 'USD', rates)
        assert type(raised.value) is exception and text in str(raised.value)
        assert not isinstance(raised.value, deal.ContractError)


class _Money:
    """A number only by conversion: ``float()`` and ``*`` work, nothing else does
    (no ordering, no ``abs``). ``times`` is what its own ``*`` answers."""

    def __init__(self, amount, times=lambda amount, rate: amount * rate):
        self.amount, self._times = amount, times

    def __float__(self):
        return float(self.amount)

    def __mul__(self, rate):
        return self._times(self.amount, rate)


class TestAValueThatIsANumberOnlyByConversion:
    """The method this function came from asked two things of a value: that
    ``math.isfinite`` accept it and that it multiply with a float. The contract
    must not ask more - evaluated on the value itself (``value > 0``) it
    refused such a value with a ``TypeError`` from inside a predicate, where
    the method returned the product. It is evaluated on ``float(value)`` and
    ``float(result)``, which the body has already required to exist."""

    @pytest.mark.parametrize('convert', [to_base, MMR._to_base], ids=['to_base', 'MMR._to_base'])
    @pytest.mark.parametrize(('amount', 'rate', 'expected'), [
        (10.0, 1.4, 10.0 * 1.4), (-10.0, 1.4, -10.0 * 1.4), (10.0, 0.9, 10.0 * 0.9), (0.0, 1.4, 0.0),
        (7, 2, 14.0),
    ])
    def test_it_is_answered_with_its_own_product(self, convert, amount, rate, expected):
        assert convert(_Money(amount), 'USD', {'USD': rate}) == expected

    @pytest.mark.parametrize('convert', [to_base, MMR._to_base], ids=['to_base', 'MMR._to_base'])
    def test_a_product_that_is_itself_such_a_value_is_handed_back_as_it_is(self, convert):
        boxed = _Money(10.0, times=lambda amount, rate: _Money(amount * rate))
        result = convert(boxed, 'USD', {'USD': 1.4})
        assert isinstance(result, _Money) and result.amount == 10.0 * 1.4

    @pytest.mark.parametrize('convert', [to_base, MMR._to_base], ids=['to_base', 'MMR._to_base'])
    @pytest.mark.parametrize('rate', [1.4, 1.0, 0.9])
    def test_a_test_double_is_answered_with_its_own_product(self, convert, rate):
        """What a caller under test hands over when its position row is a mock."""
        from unittest.mock import MagicMock
        value = MagicMock()
        assert convert(value, 'USD', {'USD': rate}) is value.__mul__.return_value

    @pytest.mark.parametrize('convert', [to_base, MMR._to_base], ids=['to_base', 'MMR._to_base'])
    @pytest.mark.parametrize(('amount', 'rate'), [(NAN, 1.4), (INF, 1.4), (10.0, 0.0), (1e308, 1e10)])
    def test_it_is_refused_like_any_other_value(self, convert, amount, rate):
        with pytest.raises(ValueError):
            convert(_Money(amount), 'USD', {'USD': rate})

    @pytest.mark.parametrize(('times', 'message'), [
        (lambda amount, rate: -amount * rate, 'other side of zero'),
        (lambda amount, rate: amount / rate, 'base currency per unit of local currency'),
    ])
    def test_a_value_whose_own_product_contradicts_its_own_number(self, times, message):
        """Another place where the contracted function differs from the method
        it came from. The method returned whatever the value's ``*`` produced;
        the contract compares that with the number the value converts to, and a
        value whose product is on the other side of zero, or scaled against
        the rate, is a broken conversion - reported, not returned. No real
        number does this, and no caller passes anything else."""
        with pytest.raises(deal.PostContractError, match=message):
            to_base(_Money(10.0, times=times), 'USD', {'USD': 1.4})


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
