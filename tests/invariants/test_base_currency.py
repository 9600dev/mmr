"""SPEC: a value is converted to base currency by its own currency's rate, or not at all.

WHY THIS FILE EXISTS
    The account is in one currency and its positions are in several. Every
    base-currency figure the SDK shows or acts on - the book a resize is
    measured against, the weights and warnings of the risk report, the
    portfolio totals, the leverage estimate of a proposal, the share count
    an approved amount buys - is a local value times an FX rate, computed by
    one function (``trader.trading.base_currency.to_base``, reached through
    ``MMR._to_base``).

    The failure it must not have is quiet. A missing rate read as 1, a rate
    of zero, a NaN that propagates: each produces a finite, plausible number
    that is wrong by the FX factor (or is zero), and nothing downstream can
    tell. Before 2026-12-10 the guard against a zero, negative or non-finite
    rate was executed by no test and could be deleted with the suite green
    (register G55).

WHAT IS PINNED
      1. A number comes back only for a finite value and a finite, positive
         rate FOR THAT CURRENCY. Anything else - a currency with no rate, a
         blank currency, a rate of zero, a negative rate, NaN, infinity, a
         product too large to be a number, a value or rate that is not a
         number at all - is refused. A rate is never substituted.
      2. When a number comes back it is the value times the rate: the float
         nearest the exact product. In particular a short stays a short, a
         rate above 1 never shrinks a value, and a rate below 1 never grows
         one - the direction is base per unit of local, not its inverse.
      3. A valid conversion is not refused.
      4. Only the value's own currency matters, and the rate table is left as
         it was.
      5. The SDK's entry point IS this rule: ``MMR._to_base`` answers what
         ``to_base`` answers, for every input.

    1 alone is satisfied by refusing everything; 2 alone by today's code
    without its guards. 3 closes the first hole and 1 the second.

    The refusal is a ``ValueError`` for every input of the right TYPE, which
    is what callers catch. A ``None``, text, or an integer no float can hold
    raises ``TypeError`` / ``OverflowError`` today; what this spec requires
    of those is only that no number comes back.
"""
import math
from decimal import Decimal
from fractions import Fraction

import pytest
from hypothesis import assume, example, given, settings, strategies as st

from trader.sdk import MMR
from trader.trading.base_currency import to_base

_SETTINGS = settings(max_examples=500, deadline=None)

_any_float = st.floats(allow_nan=True, allow_infinity=True)
_finite = st.floats(allow_nan=False, allow_infinity=False)
_rate = st.floats(min_value=0, exclude_min=True, allow_nan=False, allow_infinity=False)
_market_rate = st.floats(min_value=1e-4, max_value=1e4)                 # anything an FX rate has been
_market_value = st.floats(min_value=-1e12, max_value=1e12)
_currency = st.sampled_from(['CAD', 'USD', 'AUD', 'JPY', 'EUR'])
# Neither a number nor text that reads as one (a rate of '1.4' IS used: ``float`` parses it).
_not_a_number = st.sampled_from([None, 'abc', '', b'abc', [], {}, object(), Decimal('NaN'), 10 ** 400, -10 ** 400])


def _exact_product(value: float, rate: float) -> float:
    """The float nearest ``value x rate`` computed exactly, with no float multiplication."""
    return float(Fraction(value) * Fraction(rate))


def _convert(value, currency, rates):
    """``('number', x)`` or ``('refused', exception)``; any other exception is the test's failure."""
    try:
        return 'number', to_base(value, currency, rates)
    except (ValueError, TypeError, OverflowError) as refusal:
        return 'refused', refusal


# --------------------------------------------------------------------------- 1. when a number comes back

@_SETTINGS
@given(value=_any_float, rate=_any_float)
@example(value=100.0, rate=0.0)
@example(value=100.0, rate=-0.0)
@example(value=100.0, rate=-1.4)
@example(value=100.0, rate=float('nan'))
@example(value=100.0, rate=float('inf'))
@example(value=float('nan'), rate=1.4)
@example(value=float('inf'), rate=1.4)
@example(value=float('-inf'), rate=1.4)
@example(value=1e308, rate=1e10)
@example(value=-1e308, rate=1e10)
def test_a_number_comes_back_only_for_a_finite_value_at_a_finite_positive_rate(value, rate):
    outcome, answer = _convert(value, 'USD', {'USD': rate})

    usable = math.isfinite(value) and math.isfinite(rate) and rate > 0
    if outcome == 'number':
        assert usable, f'{value!r} at rate {rate!r} came back as {answer!r}'
        assert math.isfinite(answer)
    else:
        assert type(answer) is ValueError            # floats in, so the refusal is the one callers catch
        assert "'USD'" in str(answer)                # and it says which currency could not be valued


@_SETTINGS
@given(value=_finite, currency=st.one_of(_currency, st.just(''), st.none()),
       rates=st.dictionaries(_currency, _rate, max_size=5))
@example(value=100.0, currency='JPY', rates={'USD': 1.0})
@example(value=100.0, currency='USD', rates={})
@example(value=100.0, currency='', rates={'': 1.0})
def test_a_currency_without_a_rate_is_refused_and_no_rate_stands_in_for_it(value, currency, rates):
    assume(not currency or currency not in rates)

    outcome, answer = _convert(value, currency, rates)

    assert outcome == 'refused' and type(answer) is ValueError, f'{currency!r} was valued as {answer!r}'
    assert 'FX rate unavailable' in str(answer) and repr(currency) in str(answer)


# Ways of writing a code that are not the code: another case, padding, a prefix.
_spelled_differently = st.sampled_from([str.lower, str.title, lambda code: code + ' ', lambda code: ' ' + code,
                                        lambda code: code[:2]])


@_SETTINGS
@given(value=_finite, currency=_currency, rate=_rate, respell=_spelled_differently,
       respelled=st.sampled_from(['the currency asked for', 'the key in the table']))
@example(value=100.0, currency='USD', rate=1.4, respell=str.lower, respelled='the currency asked for')
def test_a_rate_filed_under_another_spelling_is_not_this_currencys_rate(value, currency, rate, respell, respelled):
    """'usd', 'Usd', 'USD ' and 'US' have no entry in a table that lists 'USD',
    and 'USD' has none in a table that lists 'usd'. A lookup that tidied the
    code up would be supplying a rate the table does not hold for it - the
    substitution this function exists to refuse, by another route."""
    other = respell(currency)
    asked, filed = (other, currency) if respelled == 'the currency asked for' else (currency, other)

    outcome, answer = _convert(value, asked, {filed: rate})

    assert outcome == 'refused' and type(answer) is ValueError, (
        f'{asked!r} was valued as {answer!r} at the rate filed under {filed!r}')


@_SETTINGS
@given(value=st.one_of(_any_float, _not_a_number), rate=st.one_of(_any_float, _not_a_number))
@example(value=100.0, rate=None)
@example(value=None, rate=1.4)
@example(value='100', rate=1.4)
@example(value=Decimal('100'), rate=1.4)
def test_what_is_not_a_number_never_becomes_one(value, rate):
    assume(not (isinstance(value, float) and isinstance(rate, float)))      # that case is the property above

    outcome, answer = _convert(value, 'USD', {'USD': rate})

    assert outcome == 'refused', f'{value!r} at rate {rate!r} came back as {answer!r}'


# --------------------------------------------------------------------------- 2. which number

@_SETTINGS
@given(value=_finite, rate=_rate)
@example(value=10.0, rate=1.4)
@example(value=-5000.0, rate=1.4)
@example(value=1_000_000.0, rate=0.0095)
@example(value=5e-324, rate=0.5)             # the smallest float, halved: rounds to zero
@example(value=1e-300, rate=1e-300)          # underflow
def test_the_number_is_the_value_times_the_rate(value, rate):
    outcome, answer = _convert(value, 'USD', {'USD': rate})
    assume(outcome == 'number')                 # an overflowing product is refused: see the property below

    assert answer == _exact_product(value, rate)
    # What that means for a book, stated without the multiplication:
    assert not (value > 0 and answer < 0) and not (value < 0 and answer > 0)      # a short stays a short
    if value == 0:
        assert answer == 0
    if rate >= 1:
        assert abs(answer) >= abs(value)        # base per unit of local, not its inverse
    if rate <= 1:
        assert abs(answer) <= abs(value)


@_SETTINGS
@given(value=_market_value, rate=_market_rate)
def test_a_short_is_valued_as_the_mirror_image_of_the_long(value, rate):
    assert to_base(-value, 'USD', {'USD': rate}) == -to_base(value, 'USD', {'USD': rate})


@_SETTINGS
@given(smaller=_market_value, larger=_market_value, rate=_market_rate)
def test_a_larger_value_is_never_converted_to_a_smaller_one(smaller, larger, rate):
    assume(smaller <= larger)
    assert to_base(smaller, 'AUD', {'AUD': rate}) <= to_base(larger, 'AUD', {'AUD': rate})


@_SETTINGS
@given(value=_market_value)
def test_the_base_currency_is_worth_itself(value):
    assert to_base(value, 'CAD', {'CAD': 1.0, 'USD': 1.4}) == value


# --------------------------------------------------------------------------- 3. a valid conversion is not refused

@_SETTINGS
@given(value=_finite, rate=_rate)
@example(value=1.7976931348623157e308, rate=1.0)        # the largest float at par: still a number
@example(value=1.7976931348623157e308, rate=1.0000000000000002)
def test_a_finite_value_at_a_usable_rate_is_refused_only_when_the_product_is_not_a_number(value, rate):
    outcome, answer = _convert(value, 'USD', {'USD': rate})

    try:
        product = _exact_product(value, rate)
    except OverflowError:
        product = None                                   # the exact product is beyond any float
    if product is None or not math.isfinite(product):
        assert outcome == 'refused' and type(answer) is ValueError and 'overflow' in str(answer)
    else:
        assert outcome == 'number' and answer == product


@_SETTINGS
@given(value=_market_value, rate=_market_rate, currency=_currency)
def test_every_market_sized_conversion_is_answered(value, rate, currency):
    """Nothing an account can hold, at any rate a currency has traded at, is refused."""
    assert math.isfinite(to_base(value, currency, {currency: rate}))


# --------------------------------------------------------------------------- 4. only its own rate

@_SETTINGS
@given(value=_market_value, currency=_currency, rate=_market_rate,
       others=st.dictionaries(_currency, st.one_of(_any_float, st.none(), st.text(max_size=3)), max_size=5))
def test_only_the_values_own_currency_matters(value, currency, rate, others):
    """Whatever the table says about other currencies - nothing, nonsense, a
    different rate - the answer is the one the value's own rate gives."""
    rates = {**others, currency: rate}
    before = repr(rates)

    assert to_base(value, currency, rates) == to_base(value, currency, {currency: rate})

    assert repr(rates) == before                         # and the table is left as it was


# --------------------------------------------------------------------------- 5. the SDK's entry point is this rule

def _sdk_convert(value, currency, rates):
    try:
        return 'number', MMR._to_base(value, currency, rates)
    except Exception as refusal:                         # noqa: BLE001 - whatever it is, it must match
        return 'refused', refusal


@_SETTINGS
@given(value=st.one_of(_any_float, _not_a_number), currency=st.one_of(_currency, st.just(''), st.none()),
       rates=st.dictionaries(_currency, st.one_of(_any_float, _not_a_number), max_size=5))
@example(value=10.0, currency='USD', rates={'USD': 1.4})
@example(value=10.0, currency='USD', rates={'USD': 0.0})
@example(value=10.0, currency='JPY', rates={'USD': 1.4})
def test_the_sdk_answers_exactly_what_the_rule_answers(value, currency, rates):
    sdk, rule = _sdk_convert(value, currency, rates), _convert(value, currency, rates)

    assert sdk[0] == rule[0]
    if sdk[0] == 'number':
        assert sdk[1] == rule[1]
    else:
        assert type(sdk[1]) is type(rule[1]) and str(sdk[1]) == str(rule[1])


# --------------------------------------------------------------------------- pinned

class TestPinned:
    """The cases behind the properties, by name."""

    def test_a_missing_rate_is_never_read_as_one(self):
        """The fallback this function exists to refuse: 100 JPY is not 100 CAD."""
        with pytest.raises(ValueError, match="FX rate unavailable for 'JPY'"):
            to_base(100.0, 'JPY', {'CAD': 1.0, 'USD': 1.4})

    @pytest.mark.parametrize('rate', [0.0, -1.4, float('nan'), float('inf'), float('-inf')])
    def test_the_guard_no_test_used_to_execute(self, rate):
        """Zero would value every position at nothing; a negative rate turns a
        long into a short; NaN and infinity poison every total they touch."""
        with pytest.raises(ValueError, match="invalid FX valuation for 'USD'"):
            to_base(9300.0, 'USD', {'USD': rate})

    @pytest.mark.parametrize('value', [float('nan'), float('inf'), float('-inf')])
    def test_a_value_ib_has_not_marked_is_refused(self, value):
        with pytest.raises(ValueError, match="invalid FX valuation for 'USD'"):
            to_base(value, 'USD', {'USD': 1.4})

    def test_a_product_beyond_the_largest_float_is_refused(self):
        with pytest.raises(ValueError, match="FX valuation overflow for 'USD'"):
            to_base(1e308, 'USD', {'USD': 1e10})

    def test_usd_in_a_cad_account(self):
        """9,300 USD at 1.40 is 13,020 CAD - 13% of a 100,000 account, where
        the unconverted figure reads 9.3% and raises no concentration warning."""
        assert to_base(9300.0, 'USD', {'CAD': 1.0, 'USD': 1.4}) == pytest.approx(13020.0)

    def test_yen_in_a_cad_account(self):
        assert to_base(1_000_000.0, 'JPY', {'CAD': 1.0, 'JPY': 0.0095}) == pytest.approx(9500.0)

    def test_a_tiny_product_rounds_to_zero_and_is_still_an_answer(self):
        """Found by reading the contract against CrossHair's float model: the
        sign of a value survives conversion only weakly. 1e-300 at 1e-300 is
        0.0, which is not a refusal today."""
        assert to_base(1e-300, 'JPY', {'JPY': 1e-300}) == 0.0
        assert to_base(-1e-300, 'JPY', {'JPY': 1e-300}) == 0.0
