"""``MMR._to_base``: what the SDK's currency conversion answers, input by input.

Every base-currency number the SDK shows or sizes with goes through this one
static method: the resize plan, the risk report, the portfolio snapshot, the
leverage estimate of `propose` and the amount-to-shares step of `approve`.
Its refusals - a zero, negative or non-finite rate, a value that is not a
finite number, a product that overflows - were executed by no test (register
G55, S08-D23): the whole guard could be deleted, or `rate <= 0` dropped from
it, with every test green.

This file states the method's behaviour AT THE SDK'S OWN ENTRY POINT and
through one of its callers. It was written against the method as it stood
(the arithmetic inline in ``trader/sdk.py``) and has to pass unchanged when
that arithmetic moves into a contracted pure function: it is the evidence
that such a move changes nothing. The properties over all inputs belong to
the pure function and are in ``tests/invariants/test_base_currency.py``.
"""
import math
from decimal import Decimal
from fractions import Fraction

import numpy as np
import pytest

from command_harness import AMD, SHOP, TOYOTA, Desk, Holding, sdk_over
from trader.sdk import MMR

NAN, INF = float('nan'), float('inf')
RATES = {'CAD': 1.0, 'USD': 1.40, 'AUD': 0.90, 'JPY': 0.0095}


class TestItMultipliesByTheRate:

    @pytest.mark.parametrize(('value', 'currency', 'expected'), [
        (10.0, 'USD', 10.0 * 1.40),              # a rate above 1 makes the number larger
        (1000.0, 'AUD', 1000.0 * 0.90),          # a rate below 1 makes it smaller
        (1_000_000.0, 'JPY', 1_000_000.0 * 0.0095),
        (123.45, 'CAD', 123.45),                 # the base currency is itself
        (-5000.0, 'USD', -5000.0 * 1.40),        # a short's value stays negative
        (0.0, 'USD', 0.0),
        (-0.0, 'AUD', 0.0),
        (7, 'USD', 7 * 1.40),                    # an int is a number
        (0.1 + 0.2, 'USD', (0.1 + 0.2) * 1.40),
    ])
    def test_value_times_rate(self, value, currency, expected):
        result = MMR._to_base(value, currency, RATES)
        assert result == expected and isinstance(result, float)

    def test_the_direction_is_base_per_unit_of_local(self):
        """1 USD = 1.40 CAD: ten dollars are fourteen, not seven and a bit."""
        assert MMR._to_base(10.0, 'USD', {'USD': 1.40}) == pytest.approx(14.0)
        assert MMR._to_base(10.0, 'USD', {'USD': 1.40}) != pytest.approx(10.0 / 1.40)

    @pytest.mark.parametrize('rate', ['1.4', np.float64(1.4), Fraction(7, 5), Decimal('1.4'), 1])
    def test_a_rate_that_reads_as_a_number_is_used_as_one(self, rate):
        assert MMR._to_base(10.0, 'USD', {'USD': rate}) == 10.0 * float(rate)

    @pytest.mark.parametrize('value', [np.float64(10.0), Fraction(10), True])
    def test_a_value_that_multiplies_with_a_float_is_converted(self, value):
        assert MMR._to_base(value, 'USD', RATES) == float(value) * 1.40

    def test_a_value_that_is_a_number_only_by_conversion_is_converted(self):
        """All the method asks of a value is that ``math.isfinite`` accept it and
        that it multiply with a float. It need not be ordered against a number
        or have an absolute value - and a contract on the conversion must not
        start asking for either (the first one did: ``TypeError`` from inside a
        predicate, where the method returns the product)."""
        class Money:
            def __init__(self, amount):
                self.amount = amount

            def __float__(self):
                return float(self.amount)

            def __mul__(self, rate):
                return self.amount * rate

        assert MMR._to_base(Money(10.0), 'USD', RATES) == 10.0 * 1.40
        assert MMR._to_base(Money(-250.0), 'AUD', RATES) == -250.0 * 0.90
        with pytest.raises(ValueError, match="invalid FX valuation for 'USD'"):
            MMR._to_base(Money(NAN), 'USD', RATES)

    def test_a_test_double_is_handed_its_own_product(self):
        """What reaches the conversion when a caller under test holds a mock."""
        from unittest.mock import MagicMock
        value = MagicMock()
        assert MMR._to_base(value, 'USD', RATES) is value.__mul__.return_value

    def test_a_tiny_value_at_a_tiny_rate_can_round_to_zero(self):
        """Not a refusal today: the product underflows and the answer is 0.0."""
        assert MMR._to_base(1e-300, 'JPY', {'JPY': 1e-300}) == 0.0


class TestItRefusesWhatItCannotValue:

    @pytest.mark.parametrize(('currency', 'rates'), [
        ('JPY', {'USD': 1.0}),          # a currency with no rate
        ('usd', {'USD': 1.4}),          # the key is exact
        ('', {'': 1.0}),                # no currency at all, even if a blank key exists
        (None, {None: 1.0}),
        ('USD', {}),
    ])
    def test_an_unknown_currency(self, currency, rates):
        with pytest.raises(ValueError, match='FX rate unavailable') as refusal:
            MMR._to_base(100.0, currency, rates)
        assert repr(currency) in str(refusal.value)

    @pytest.mark.parametrize('rate', [0.0, -0.0, -1.4, NAN, INF, -INF, '0', 'nan', '-1.4'])
    def test_a_rate_that_is_not_a_positive_finite_number(self, rate):
        with pytest.raises(ValueError, match="invalid FX valuation for 'USD'"):
            MMR._to_base(100.0, 'USD', {'USD': rate})

    @pytest.mark.parametrize('value', [NAN, INF, -INF, np.float64('nan'), Decimal('NaN')])
    def test_a_value_that_is_not_finite(self, value):
        with pytest.raises(ValueError, match="invalid FX valuation for 'USD'"):
            MMR._to_base(value, 'USD', RATES)

    @pytest.mark.parametrize(('value', 'rate'), [(1e308, 1e10), (-1e308, 1e10), (1.7e308, 1.1)])
    def test_a_product_too_large_to_be_a_number(self, value, rate):
        with pytest.raises(ValueError, match="FX valuation overflow for 'USD'"):
            MMR._to_base(value, 'USD', {'USD': rate})

    def test_a_rate_that_is_text_and_not_a_number(self):
        with pytest.raises(ValueError):
            MMR._to_base(100.0, 'USD', {'USD': 'one point four'})

    @pytest.mark.parametrize(('value', 'rates'), [
        (100.0, {'USD': None}),             # a rate that was never filled in
        (None, RATES),                      # a value that was never filled in
        ('100', RATES),                     # text
        (Decimal('100'), RATES),            # IB's own number type does not multiply with a float
        (100.0, {'USD': 10 ** 400}),        # an integer no float can hold
        (10 ** 400, RATES),
        (100.0, None),                      # no rates at all
        (100.0, {'USD': [1.4]}),
    ])
    def test_garbage_is_never_a_number(self, value, rates):
        """Not a ``ValueError`` today, and the callers that catch one do not
        catch these; what holds is that no number comes back."""
        with pytest.raises((ValueError, TypeError, OverflowError)) as refusal:
            MMR._to_base(value, 'USD', rates)
        assert type(refusal.value) in (ValueError, TypeError, OverflowError)

    def test_nothing_is_changed_in_the_rates_it_was_given(self):
        rates = dict(RATES)
        MMR._to_base(10.0, 'USD', rates)
        with pytest.raises(ValueError):
            MMR._to_base(10.0, 'GBP', rates)
        assert rates == RATES


class TestACallerThatCatchesTheRefusal:
    """``portfolio_snapshot`` catches ``ValueError`` from the conversion and
    reports the totals as unavailable instead of failing: the refusal has to
    stay a ``ValueError`` for that to keep working."""

    def _snapshot(self, rates):
        desk = Desk(net_liquidation=100_000.0, fx_rates=rates, holdings=[
            Holding(AMD, 10, 100.0, daily_pnl=-100.0),          # 1,000 USD
            Holding(SHOP, 20, 100.0, daily_pnl=50.0),           # 2,000 CAD
            Holding(TOYOTA, 100, 2000.0, daily_pnl=1000.0),     # 200,000 JPY
        ])
        mmr, _ = sdk_over(desk)
        return mmr.portfolio_snapshot()

    def test_totals_are_in_base_currency(self):
        snapshot = self._snapshot(RATES)
        assert snapshot['currency'] == 'CAD'
        assert snapshot['total_value'] == pytest.approx(1000 * 1.4 + 2000 + 200_000 * 0.0095)
        assert snapshot['daily_pnl'] == pytest.approx(-100 * 1.4 + 50 + 1000 * 0.0095)
        assert snapshot['exposure_pct'] == pytest.approx(5300 / 100_000, abs=1e-4)

    @pytest.mark.parametrize('usd', ['missing', 0.0, -1.4, NAN, INF])
    def test_a_rate_the_conversion_refuses_leaves_the_totals_out_and_says_why(self, usd):
        rates = {k: v for k, v in RATES.items() if k != 'USD'}
        if usd != 'missing':
            rates['USD'] = usd
        snapshot = self._snapshot(rates)
        assert snapshot['total_value'] is None and snapshot['exposure_pct'] is None
        assert any('AMD' in warning and 'FX' in warning for warning in snapshot['warnings'])
        assert math.isfinite(snapshot['net_liquidation'])
