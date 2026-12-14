"""The boundary between ib_async 3's data model and MMR's (trader/common/ib_compat.py).

ib_async 3 reads order / execution / position / bar numbers as ``Decimal | None``
and writes ``None`` where 2.x wrote a sentinel. MMR's kernel is float. These
tests pin the conversion rules, against REAL ib_async objects wherever the
behaviour being relied on is ib_async's — so an upgrade that changes it fails
here rather than in a trade.
"""
import asyncio
import json
import math
import sys
from decimal import Decimal

import pytest
from ib_async import IB, AccountValue, Contract, IBDefaults, Order, OrderStatus, Stock, Ticker

from trader.common import ib_compat
from trader.common.ib_compat import (
    DEFAULT_TIF, IB_DEFAULTS, UNSET_DOUBLE, OrderNotSent, account_money, ensure_tif, forget_unanswered,
    forget_unanswered_startup_request, is_inventory_listing_route, is_unset, new_ib,
    new_limit_order, new_market_order, new_order, new_stop_limit_order, new_stop_order, new_ticker,
    num, num_or_none, place_order_checked, plain, reported, set_order_number,
    withdrawing_unanswered_startup_requests,
)
from trader.trading.order_structure import rejection_for_order


# ---------------------------------------------------------------------------
# Reading numbers
# ---------------------------------------------------------------------------

class TestNum:
    def test_a_decimal_becomes_a_float(self):
        assert num(Decimal('75.97090909090909')) == 75.97090909090909
        assert type(num(Decimal('11'))) is float
        assert num('7.25') == 7.25 and num(5) == 5.0

    def test_none_takes_the_default(self):
        assert math.isnan(num(None))
        assert num(None, 0.0) == 0.0
        assert num_or_none(None) is None

    def test_the_ib_unset_sentinel_takes_the_default(self):
        # ib_async 2 wrote 1.797e308 into an order's unused price fields. A
        # hand-built or stored object can still carry it.
        assert UNSET_DOUBLE == sys.float_info.max
        assert math.isnan(num(UNSET_DOUBLE)) and num(UNSET_DOUBLE, 0.0) == 0.0
        assert num(Decimal(str(UNSET_DOUBLE)), 0.0) == 0.0
        assert num_or_none(UNSET_DOUBLE) is None

    def test_nan_and_infinity_are_values_not_absences(self):
        # A NaN turned into the default 0.0 would read "nothing filled".
        assert math.isnan(num(float('nan'), 0.0))
        assert num(float('inf'), 0.0) == float('inf')
        assert num(-float('inf'), 0.0) == -float('inf')
        assert math.isnan(num(Decimal('NaN'), 0.0))
        assert num(Decimal('Infinity'), 0.0) == float('inf')

    def test_zero_and_negative_are_values(self):
        assert num(0, 5.0) == 0.0 and num(Decimal('0'), 5.0) == 0.0
        assert num(-1, 5.0) == -1.0          # IB's "no quote" price

    def test_a_non_number_takes_the_default(self):
        assert num('abc', 3.0) == 3.0
        assert num(True, 3.0) == 3.0          # True is not a quantity
        assert num(object(), 3.0) == 3.0

    def test_num_or_none_hides_nan_and_keeps_infinity(self):
        assert num_or_none(float('nan')) is None
        assert num_or_none(Decimal('NaN')) is None
        assert num_or_none(float('inf')) == float('inf')
        assert num_or_none(Decimal('9.2')) == 9.2
        assert num_or_none(0) == 0.0

    @pytest.mark.parametrize('value, unset', [
        (None, True), (float('nan'), True), (UNSET_DOUBLE, True), ('x', True), (True, True),
        (0, False), (0.0, False), (Decimal('5'), False), (float('inf'), False), (-1, False),
    ])
    def test_is_unset(self, value, unset):
        assert is_unset(value) is unset


class TestReported:
    """``OrderStatus.filled`` / ``remaining`` / ``avgFillPrice``."""

    def test_a_real_orderstatus_is_none_until_ib_reports(self):
        # The fact the helper exists for. If ib_async goes back to 0.0 this
        # fails and the helper can go.
        status = OrderStatus(orderId=1, status='PendingSubmit')
        assert status.filled is None and status.remaining is None and status.avgFillPrice is None

    def test_only_none_takes_the_default(self):
        assert reported(None) == 0.0
        assert reported(None, 7.0) == 7.0
        assert reported(Decimal('40')) == 40.0 and type(reported(Decimal('40'))) is float

    def test_an_unbelievable_report_reaches_the_reader(self):
        assert math.isnan(reported(float('nan')))
        assert reported(float('inf')) == float('inf')
        assert reported(-1.0) == -1.0
        assert reported(UNSET_DOUBLE) == UNSET_DOUBLE

    def test_a_non_number_raises_as_float_does(self):
        with pytest.raises((TypeError, ValueError)):
            reported('abc')
        with pytest.raises(TypeError):
            reported(object())


class TestPlain:
    def test_decimal_to_float_everything_else_untouched(self):
        assert plain(Decimal('1.5')) == 1.5 and type(plain(Decimal('1.5'))) is float
        assert plain(None) is None and plain('x') == 'x' and plain(3) == 3
        assert math.isnan(plain(Decimal('NaN')))

    def test_the_point_of_it_json(self):
        with pytest.raises(TypeError):
            json.dumps({'position': Decimal('11')})
        assert json.dumps({'position': plain(Decimal('11'))}) == '{"position": 11.0}'


# ---------------------------------------------------------------------------
# Account money: the NetLiquidation row and the FX-rate rows
# ---------------------------------------------------------------------------
#
# These rows arrive as TEXT, and IBKR has shipped its unset sentinels in them.
# float() - the reader they had - believes every one: an account worth 2.1
# billion, a currency converting at 1.8e308 (BUG-17). account_money asks
# ib_async's own typed reader whether the text is a number at all.
#
# The NetLiquidation row is read with it, and so are the FX-rate rows
# (Trader.fx_rates_to_base): what dropping a sentinel there does to orders is
# in tests/test_account_rows_exchange_rate.py, as the owner decided it.
# This file is about the reader, whoever calls it.

# IBKR's unset sentinels as they are SPELLED in a monetary account row. Written
# out, not imported: the list is ib_async's (ib_async/_proto/safe.py) and this
# is the pin on it.
SENTINEL_SPELLINGS = [
    '2147483647',                   # the unset integer, 2**31 - 1
    '9223372036854775807',          # the unset long, 2**63 - 1
    '-9223372036854775808',         # the most negative long
    '1.7976931348623157E308',       # the unset double, as IBKR writes it
    '1.7976931348623157e+308',      # ... as Python prints it
    '1.7976931348623157e308',
]
# The tags of the rows this reader is for. account_money asks under the first.
MONEY_TAGS = ['NetLiquidation', 'ExchangeRate', '$LEDGER-ExchangeRate']
# Text the library reads as a number and float() refuses: Decimal drops every
# underscore and strips the control characters 0x1c-0x1f.
ONLY_THE_LIBRARY_READS = ['1_', '_1', '1__0', '1e_5', '1_000_', '+_1', '\x1c12.5', '12.5\x1f']
# The other way round: text float() reads and the library does not. A Decimal
# cannot hold an exponent beyond decimal.MAX_EMAX (999999999999999999) or
# below decimal.MIN_ETINY (-1999999999999999997). To float() such text is a
# zero whatever its digits (upwards, with digits that are not zero, it is an
# infinity: no number to anyone).
ONLY_FLOAT_READS = [
    # the three the review of this reader found
    '0e1000000000000000000', '-0e+99999999999999999999', '-6E-78049024703215312753',
    # one past the upper end, in the ways a zero can be written
    '0E1000000000000000000', '00e1000000000000000000', '+0e1000000000000000000', ' 0e1000000000000000000 ',
    '0_0e1_000_000_000_000_000_000', '0.00e1000000000000000002',
    # one past the lower end: a zero, and digits float() underflows to one
    '0e-1999999999999999998', '-0e-1999999999999999998', '0.0e-1999999999999999997',
    '1e-1999999999999999998', '2.5e-1999999999999999997', '250000e-1999999999999999998',
    # far past either end
    '0e9223372036854775808', '0e-9223372036854775809', '0e' + '9' * 40, '1e-' + '9' * 40,
]
# ... and the same spellings at the last exponent a Decimal can hold: text both
# parsers read, and float() reads each as a zero.
BOTH_READ_AS_A_ZERO = [
    '0e999999999999999999', '00e999999999999999999', '+0e999999999999999999', '0.0e1000000000000000000',
    '0.00e1000000000000000001',
    '0e-1999999999999999997', '-0e-1999999999999999997', '0.0e-1999999999999999996',
    '1e-1999999999999999997', '2.5e-1999999999999999996', '250000e-1999999999999999997',
    '0e400', '-0e-400', '1e-400',
]


def _library(text, tag='NetLiquidation'):
    return AccountValue(account='DU1', tag=tag, value=text, currency='CAD', modelCode='').decimalValue


class TestTheLibraryReaderAccountMoneyReliesOn:
    """ib_async's ``AccountValue.decimalValue``, pinned against the real
    library: an upgrade that changes any of this fails here, not as an account
    worth 1.8e308."""

    @pytest.mark.parametrize('tag', MONEY_TAGS)
    @pytest.mark.parametrize('text', SENTINEL_SPELLINGS + ['', 'NaN', 'nan', 'Infinity', '-Infinity', 'inf', 'garbage'])
    def test_it_answers_none_for_a_row_that_carries_no_number(self, tag, text):
        assert _library(text, tag) is None

    @pytest.mark.parametrize('tag', MONEY_TAGS)
    def test_it_answers_the_number_under_each_tag_these_rows_carry(self, tag):
        assert _library('1020304.05', tag) == Decimal('1020304.05')
        assert _library('1.3774216', tag) == Decimal('1.3774216')
        assert _library('0', tag) == 0 and _library('-5000', tag) == -5000

    @pytest.mark.parametrize('tag', ['AccountType', 'Currency', 'AccountCode', ''])
    def test_under_a_tag_that_is_not_money_it_answers_none_for_a_number(self, tag):
        # Why account_money asks under a fixed monetary tag: under any other
        # the library answers None for everything, and every row would be
        # unreadable.
        assert _library('1020304.05', tag) is None

    @pytest.mark.parametrize('text', [' 2147483647', '2147483647 ', '+2147483647', '2147483647.0', '2147483647.00'])
    def test_it_matches_a_sentinel_by_exact_spelling(self, text):
        assert _library(text) == 2147483647

    @pytest.mark.parametrize('text', ['1.7976931348623157E+308', '-1.7976931348623157E308', '17976931348623157E292'])
    def test_it_does_not_know_every_spelling_of_the_unset_double(self, text):
        # ... which is what account_money's bound is for.
        assert abs(float(_library(text))) == sys.float_info.max

    @pytest.mark.parametrize('text', ONLY_THE_LIBRARY_READS)
    def test_it_reads_spellings_float_refuses(self, text):
        # ... which is why the NUMBER account_money answers is float()'s.
        assert _library(text) is not None
        with pytest.raises(ValueError):
            float(text)

    @pytest.mark.parametrize('text', ONLY_FLOAT_READS)
    def test_it_answers_none_for_an_exponent_no_decimal_can_hold_where_float_reads_a_zero(self, text):
        # ... which is why account_money answers None for a row float() read:
        # the library is asked first. What float() read there is only a zero.
        assert _library(text) is None
        assert float(text) == 0.0

    @pytest.mark.parametrize('text', BOTH_READ_AS_A_ZERO)
    def test_it_reads_text_up_to_the_last_exponent_a_decimal_can_hold(self, text):
        assert _library(text) is not None and float(_library(text)) == 0.0
        assert float(text) == 0.0

    @pytest.mark.parametrize('text', ['1e1000000000000000000', '-250000e999999999999999999', '10e999999999999999999'])
    def test_past_the_upper_end_digits_that_are_not_zero_are_an_infinity_to_float(self, text):
        assert _library(text) is None
        assert math.isinf(float(text))

    def test_the_exponents_a_decimal_can_hold_are_those_of_the_c_module_on_a_64_bit_build(self):
        # What the two tables above rest on. The pure-Python decimal module has
        # no such ends (it would read every text of ONLY_FLOAT_READS, as a
        # zero), and a 32-bit build has nearer ones.
        import decimal
        assert decimal.MAX_EMAX == 999999999999999999
        assert decimal.MIN_ETINY == -1999999999999999997
        assert Decimal('0e999999999999999999') == 0 and Decimal('0e-1999999999999999997') == 0
        for text in ('0e1000000000000000000', '0e-1999999999999999998'):
            with pytest.raises(decimal.InvalidOperation):
                Decimal(text)


class _StrRaises:
    def __init__(self, error):
        self.error = error

    def __str__(self):
        raise self.error


class _StrIsNotText:
    def __str__(self):
        return 250000        # str() raises TypeError


class TestAccountMoney:
    @pytest.mark.parametrize('text', SENTINEL_SPELLINGS)
    def test_an_unset_sentinel_is_no_money(self, text):
        assert math.isfinite(float(text)), 'the reader these rows had believed it'
        assert account_money(text) is None

    @pytest.mark.parametrize('text, number', [
        # the unset integer's neighbours, and itself written any other way
        ('2147483646', 2147483646.0), ('2147483648', 2147483648.0), ('-2147483647', -2147483647.0),
        (' 2147483647', 2147483647.0), ('2147483647 ', 2147483647.0), ('+2147483647', 2147483647.0),
        ('2147483647.0', 2147483647.0), ('2147483647.00', 2147483647.0), ('2147483647e0', 2147483647.0),
        # the unset long's
        ('9223372036854775806', 9223372036854775806.0), ('9223372036854775808', 9223372036854775808.0),
        ('9223372036854775807.0', 9223372036854775807.0), (' 9223372036854775807', 9223372036854775807.0),
        ('-9223372036854775807', -9223372036854775807.0), ('-9223372036854775808.0', -9223372036854775808.0),
    ])
    def test_the_sentinel_match_is_by_exact_spelling(self, text, number):
        assert account_money(text) == number and type(account_money(text)) is float

    @pytest.mark.parametrize('text', [
        '1.7976931348623157E+308', '-1.7976931348623157E308', '-1.7976931348623157e+308',
        '1.7976931348623158E308', '17976931348623157E292', ' 1.7976931348623157E308 ', '+1.7976931348623157e308',
    ])
    def test_the_unset_double_is_refused_however_it_is_written(self, text):
        assert abs(float(text)) == sys.float_info.max
        assert account_money(text) is None

    @pytest.mark.parametrize('text, number', [
        ('9.99e299', 9.99e299), ('-9.99e299', -9.99e299), ('1e299', 1e299),
        (repr(math.nextafter(1e300, 0.0)), math.nextafter(1e300, 0.0)),
        ('1e300', None), ('-1e300', None), ('1E+300', None), (repr(math.nextafter(1e300, math.inf)), None),
        ('1e301', None), ('1E400', None), ('-1E400', None), ('1e1000000', None), ('1' + '0' * 300, None),
    ])
    def test_a_magnitude_of_1e300_or_more_is_no_money(self, text, number):
        assert account_money(text) == number

    @pytest.mark.parametrize('text', [
        '', ' ', 'garbage', 'N/A', '--', '1,000', '$5', '1.5.2', '0x10', '1e', 'None', 'null', 'True',
        'nan', 'NaN', '-nan', 'sNaN', 'nan123', 'inf', '-inf', '+inf', 'Infinity', '-Infinity', "b'250000'",
    ])
    def test_text_that_is_not_a_number_is_no_money(self, text):
        assert account_money(text) is None

    @pytest.mark.parametrize('text', ONLY_THE_LIBRARY_READS)
    def test_what_float_cannot_read_is_no_money_although_the_library_reads_it(self, text):
        # Nothing is read that was not read before: these rows were unreadable
        # to float(), and an open was refused on them.
        assert account_money(text) is None

    @pytest.mark.parametrize('text', ONLY_FLOAT_READS)
    def test_an_exponent_no_decimal_can_hold_is_no_money_although_float_reads_a_zero(self, text):
        # The one kind of text float() read, below the bound and not a
        # sentinel, that this does not: the library is asked first, and its
        # Decimal cannot hold the exponent. It was only ever a zero - and on a
        # NetLiquidation of zero an opening order is refused as on one that
        # could not be read (tests/test_account_rows_order_paths.py).
        assert float(text) == 0.0, 'the reader these rows had read it, as a zero'
        assert account_money(text) is None

    @pytest.mark.parametrize('text', BOTH_READ_AS_A_ZERO)
    def test_a_zero_up_to_the_last_exponent_a_decimal_can_hold_is_the_number_zero(self, text):
        answer = account_money(text)
        assert type(answer) is float and answer == 0.0

    @pytest.mark.parametrize('text', ['1e1000000000000000000', '-250000e999999999999999999', '10e999999999999999999'])
    def test_an_infinity_to_float_is_no_money_whatever_its_exponent(self, text):
        assert math.isinf(float(text))
        assert account_money(text) is None

    @pytest.mark.parametrize('text', [
        '1020304.05', '250000', '250000.00', '2.5e5', '2.5E+5', ' 250000 ', '\t250000\n', '+250000', '1_000',
        '10176', '0.9050644', '1.00', '1.3774216', '0.0094', '1e-05', '0', '0.00', '-0', '-5000', '-0.01',
        '5e-324', '1e-400', '.5', '1.',
    ])
    def test_a_number_is_read_as_float_reads_it(self, text):
        answer = account_money(text)
        assert type(answer) is float and answer == float(text)

    def test_zero_and_a_negative_are_numbers(self):
        # What they mean is the caller's to judge: NetLiquidation of 0 refuses
        # an open by itself, a rate of 0 is dropped by the rate reader.
        assert account_money('0') == 0.0 and account_money('-5000') == -5000.0

    @pytest.mark.parametrize('value, number', [
        (250000, 250000.0), (250000.0, 250000.0), (Decimal('250000.5'), 250000.5), (1e22, 1e22),
        (2147483647.0, 2147483647.0),            # prints as '2147483647.0': a number
        (0, 0.0), (-5000, -5000.0),
    ])
    def test_a_value_that_is_not_text_is_read_as_it_prints(self, value, number):
        assert account_money(value) == number and type(account_money(value)) is float

    @pytest.mark.parametrize('value', [
        None, True, False, float('nan'), float('inf'), -float('inf'), sys.float_info.max, -sys.float_info.max,
        Decimal('NaN'), Decimal('Infinity'), Decimal('1.7976931348623157E308'),
        2147483647, 2 ** 63 - 1, -2 ** 63,       # they print as the sentinels
        10 ** 400, b'250000', [1], {}, (1.0,), 1 + 2j, object(),
    ])
    def test_a_value_with_no_number_in_it_is_no_money(self, value):
        assert account_money(value) is None

    @pytest.mark.parametrize('value', [
        _StrRaises(RuntimeError('no text today')), _StrRaises(KeyError('value')), _StrRaises(OverflowError()),
        _StrIsNotText(),
    ], ids=['RuntimeError', 'KeyError', 'OverflowError', 'str-returns-a-number'])
    def test_it_never_raises(self, value):
        # The readers of account rows sit on the order path: an exception out
        # of this would be an exception out of them.
        assert account_money(value) is None

    def test_the_bound_is_the_one_the_margin_fields_have(self):
        from trader.trading.risk_gate import _margin_number
        assert ib_compat.ACCOUNT_MONEY_BOUND == 1e300
        below, at = math.nextafter(1e300, 0.0), 1e300
        assert _margin_number({'x': below}, 'x') == below and account_money(repr(below)) == below
        assert math.isnan(_margin_number({'x': at}, 'x')) and account_money(repr(at)) is None


# ---------------------------------------------------------------------------
# Tickers
# ---------------------------------------------------------------------------

class TestTickerDefaults:
    def test_ib_async_itself_defaults_to_none(self):
        # Why IB_DEFAULTS exists: a plain Ticker's unset fields are None.
        assert Ticker().bid is None and IBDefaults().unset is None

    def test_mmr_tickers_are_unset_as_nan(self):
        ticker = new_ticker(Stock('AAPL', 'SMART', 'USD'))
        for name in ('bid', 'ask', 'last', 'close', 'volume', 'vwap', 'lastSize', 'halted', 'shortableShares'):
            assert math.isnan(getattr(ticker, name)), name
        assert ticker.contract.symbol == 'AAPL'
        assert ticker.time is None and ticker.marketDataType is None

    def test_fields_given_are_kept(self):
        ticker = new_ticker(None, bid=87.05, ask=87.06, lastSize=0)
        assert (ticker.bid, ticker.ask, ticker.lastSize) == (87.05, 87.06, 0)
        assert math.isnan(ticker.last)

    def test_ib_asyncs_constructor_would_have_lost_them(self):
        # Why new_ticker assigns after construction: with a non-None `unset`,
        # Ticker.__post_init__ overwrites what the constructor was given.
        assert math.isnan(Ticker(defaults=IB_DEFAULTS, bid=87.05).bid)
        with pytest.raises(AttributeError):
            new_ticker(None, no_such_field=1)     # slotted: a typo is refused

    def test_an_mmr_connection_builds_the_same_tickers(self):
        ib = new_ib()
        assert ib.wrapper.defaults is IB_DEFAULTS
        assert math.isnan(IB_DEFAULTS.unset)
        # ib_async's own values for a side with no quote, and its timezone, are untouched.
        assert (IB_DEFAULTS.emptyPrice, IB_DEFAULTS.emptySize) == (-1, 0)
        assert IB_DEFAULTS.timezone == IBDefaults().timezone

    def test_ib_async_reads_a_nan_unset_ticker_as_having_no_price(self):
        ticker = new_ticker(None)
        assert ticker.marketPrice() is None and ticker.midpoint() is None and not ticker.hasBidAsk()


# ---------------------------------------------------------------------------
# Orders
# ---------------------------------------------------------------------------

class TestOrderBuilders:
    def test_they_build_the_plain_order_ib_async_2_did(self):
        market = new_market_order('BUY', 100.0, account='DU1', orderRef='orb', outsideRth=True)
        assert (market.orderType, market.action, market.totalQuantity) == ('MKT', 'BUY', Decimal('100.0'))
        assert market.lmtPrice is None and market.auxPrice is None
        assert (market.account, market.orderRef, market.outsideRth) == ('DU1', 'orb', True)

        limit = new_limit_order('SELL', 5, 10.5, tif='GTC', parentId=7, transmit=False)
        assert (limit.orderType, limit.lmtPrice, limit.tif, limit.parentId, limit.transmit) == (
            'LMT', Decimal('10.5'), 'GTC', 7, False)

        stop = new_stop_order('SELL', 5, 9.25)
        assert (stop.orderType, stop.auxPrice, stop.lmtPrice) == ('STP', Decimal('9.25'), None)

        stop_limit = new_stop_limit_order('SELL', 5, 9.0, 9.25)
        assert (stop_limit.orderType, stop_limit.lmtPrice, stop_limit.auxPrice) == (
            'STP LMT', Decimal('9.0'), Decimal('9.25'))
        assert type(market) is type(limit) is type(stop) is type(stop_limit) is Order

    def test_keyword_forms_used_on_the_order_path(self):
        assert new_limit_order(action='BUY', totalQuantity=1, lmtPrice=2.5).lmtPrice == Decimal('2.5')
        assert new_stop_order(action='SELL', totalQuantity=1, stopPrice=2.5).auxPrice == Decimal('2.5')
        common = dict(action='BUY', totalQuantity=3, account='DU1', orderRef='x', tif='DAY', outsideRth=True)
        assert new_market_order(**common).totalQuantity == Decimal('3')

    def test_ib_asyncs_own_constructor_raises_where_ours_does_not(self):
        # The reason for the builders: the refusal of a malformed order has
        # one place (order_structure, at the chokepoint), and it is not an
        # exception out of an order constructor.
        from ib_async import MarketOrder
        with pytest.raises(ValueError):
            MarketOrder('BUY', float('nan'))
        order = new_market_order('BUY', float('nan'))
        assert order.totalQuantity is None

    @pytest.mark.parametrize('build', [
        lambda: new_market_order('BUY', float('nan')),
        lambda: new_market_order('BUY', float('inf')),
        lambda: new_market_order('BUY', 0),
        lambda: new_market_order('BUY', -5),
        lambda: new_market_order('HOLD', 5),
        lambda: new_limit_order('BUY', 5, 0),
        lambda: new_limit_order('BUY', 5, float('nan')),
        lambda: new_limit_order('BUY', 5, None),
        lambda: new_stop_order('SELL', 5, None),
        lambda: new_stop_order('SELL', 5, UNSET_DOUBLE),
        lambda: new_stop_limit_order('SELL', 5, 9.0, 0),
    ])
    def test_a_malformed_order_is_built_and_then_refused_by_name(self, build):
        reason = rejection_for_order(build())
        assert isinstance(reason, str) and reason

    def test_well_formed_orders_pass_the_structural_check(self):
        for order in (new_market_order('BUY', 100), new_limit_order('SELL', 1, 0.01),
                      new_stop_order('SELL', 3, 9.25), new_stop_limit_order('BUY', 3, 9.5, 9.25)):
            assert rejection_for_order(order) is None, order

    def test_new_order_is_the_constructor(self):
        trail = new_order(orderType='TRAIL', action='SELL', totalQuantity=3.0, tif='GTC')
        assert type(trail) is Order and trail.totalQuantity == Decimal('3.0') and trail.auxPrice is None


class TestTimeInForce:
    """An order with no time in force is REJECTED by TWS over the protobuf
    protocol (10052 "Invalid time in force:Empty", found live 2026-12-08).
    ib_async 2 sent the empty field and TWS applied the account preset (DAY)."""

    def test_an_empty_tif_is_left_off_the_wire(self):
        # The fact the default exists for. If ib_async starts sending a value
        # for an empty tif this fails, and the default can be reconsidered.
        from ib_async._proto.orders import createOrderProto
        order = new_market_order('SELL', 1)
        assert order.tif == ''
        assert not createOrderProto(order).HasField('tif')
        assert createOrderProto(new_market_order('SELL', 1, tif='DAY')).tif == 'DAY'

    def test_the_default_is_what_the_tws_preset_supplied(self):
        assert DEFAULT_TIF == 'DAY'

    def test_ensure_tif_fills_only_a_missing_one(self):
        order = new_market_order('SELL', 1)
        assert ensure_tif(order) is True and order.tif == 'DAY'
        assert ensure_tif(order) is False
        for stated in ('GTC', 'IOC', 'GTD', 'OPG'):
            order = new_limit_order('BUY', 1, 2.0, tif=stated)
            assert ensure_tif(order) is False and order.tif == stated
        blank = new_market_order('SELL', 1, tif='  ')
        assert ensure_tif(blank) is True and blank.tif == 'DAY'


class TestSetOrderNumber:
    def test_plain_assignment_is_not_coerced_which_is_the_problem(self):
        from ib_async._proto.orders import createOrderProto
        order = new_market_order('SELL', 100)
        order.totalQuantity = 33.333333333333336      # what a clamp computes
        assert type(order.totalQuantity) is float
        assert createOrderProto(order).totalQuantity == '33.333333333333336'

    def test_assignment_through_the_helper_matches_the_constructor(self):
        order = new_market_order('SELL', 100)
        set_order_number(order, 'totalQuantity', 60.0)
        assert order.totalQuantity == Decimal('60.0') and type(order.totalQuantity) is Decimal
        assert order.totalQuantity == new_market_order('SELL', 60.0).totalQuantity
        set_order_number(order, 'auxPrice', 9.25)
        set_order_number(order, 'trailingPercent', 2.0)
        assert (order.auxPrice, order.trailingPercent) == (Decimal('9.25'), Decimal('2.0'))

    def test_a_non_number_becomes_unset(self):
        order = new_limit_order('SELL', 100, 10.0)
        for bad in (float('nan'), float('inf'), None, UNSET_DOUBLE, ''):
            set_order_number(order, 'lmtPrice', bad)
            assert order.lmtPrice is None, bad

    def test_what_goes_on_the_wire(self):
        from ib_async._proto.orders import createOrderProto
        order = new_limit_order('SELL', 100, 10.0)
        set_order_number(order, 'totalQuantity', 7)
        set_order_number(order, 'lmtPrice', 10.25)
        proto = createOrderProto(order)
        assert (proto.totalQuantity, proto.lmtPrice) == ('7', 10.25)


# ---------------------------------------------------------------------------
# Handing an order to ib_async
# ---------------------------------------------------------------------------
#
# place_order_checked turns ONE failure of the hand-over into OrderNotSent: the
# library's own ConnectionError, on a client that reports not connected, with
# no Trade on record under the order's key. That is a proof that no frame was
# written for the order, and the placement chokepoint releases the order's
# reservation on it - so every other cell of the table below must leave as it
# was raised. (That ib_async really behaves as the proof assumes is pinned
# against the library in tests/test_ib_async3_port.py.)

_CLIENT, _ORDER_ID, _PERM_ID = 7, 41, 900_041


class _Session:
    """What place_order_checked reads of an ``IB``: whether the client is
    connected, and the Trades the session has on record, under ib_async's own
    key rule."""

    def __init__(self, connected, recorded=(), client_id=_CLIENT):
        self.client = _Client(connected)
        self.wrapper = _Wrapper(client_id, recorded)


class _Client:
    def __init__(self, connected):
        self._connected = connected

    def isConnected(self):
        if isinstance(self._connected, BaseException):
            raise self._connected
        return self._connected


class _Wrapper:
    def __init__(self, client_id, recorded):
        self.clientId = client_id
        self.trades = {key: f'the Trade under {key}' for key in recorded}

    def orderKey(self, client_id, order_id, perm_id):      # ib_async's Wrapper.orderKey, word for word
        return perm_id if order_id <= 0 else (client_id, order_id)


def _an_order(order_id=_ORDER_ID, perm_id=0):
    return new_market_order('SELL', 25, orderId=order_id, permId=perm_id, account='DU_FAKE', tif='DAY')


def _handed(session, order, outcome, contract='the contract'):
    """Hand ``order`` over to a ``place`` that returns or raises ``outcome``;
    returns (what came back or was raised, how ``place`` was called)."""
    calls = []

    def place(*args, **kwargs):
        calls.append((args, kwargs))
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    try:
        return place_order_checked(session, contract, order, place), calls
    except BaseException as raised:      # noqa: BLE001 - the table reads whatever leaves
        return raised, calls


# What a hand-over can raise. The first two are the library's own: a plain
# ConnectionError (its text is not what makes it the proof). The rest are not.
_LIBRARY_REFUSALS = [ConnectionError('Not connected'), ConnectionError('')]
_OTHER_FAILURES = [
    ConnectionResetError(54, 'Connection reset by peer'), BrokenPipeError(32, 'Broken pipe'),
    ConnectionAbortedError('aborted'), ConnectionRefusedError('refused'),
    OSError('the network is unreachable'), TimeoutError('no receipt'), RuntimeError('Not connected'),
    ValueError('server version 178 has no field for includeEarly'), KeyError('Not connected'),
    asyncio.CancelledError(),
]
_CONNECTED = [False, True, None, 0, '', 'no', object()]
_RECORDED = [False, True]


class TestPlaceOrderChecked:
    @pytest.mark.parametrize('recorded', _RECORDED)
    @pytest.mark.parametrize('connected', _CONNECTED, ids=repr)
    def test_a_hand_over_that_returns_is_passed_on_untouched(self, connected, recorded):
        trade = object()
        order = _an_order()
        session = _Session(connected, [(_CLIENT, _ORDER_ID)] if recorded else [])
        came_back, calls = _handed(session, order, trade, contract='AAPL')
        assert came_back is trade
        assert calls == [(('AAPL', order), {})], 'the hand-over is made once, with the contract and the order'

    @pytest.mark.parametrize('recorded', _RECORDED)
    @pytest.mark.parametrize('connected', _CONNECTED, ids=repr)
    @pytest.mark.parametrize('failure', _LIBRARY_REFUSALS + _OTHER_FAILURES, ids=lambda e: type(e).__name__)
    def test_the_whole_table_has_one_cell_that_is_not_sent(self, failure, connected, recorded):
        """(what the hand-over raised) x (what the client says) x (a Trade on
        record or not): OrderNotSent exactly where the library's own
        ConnectionError met a client that says False and no Trade - and in
        every other cell the SAME exception object that was raised."""
        order = _an_order()
        session = _Session(connected, [(_CLIENT, _ORDER_ID)] if recorded else [])
        raised, calls = _handed(session, order, failure)
        proof = type(failure) is ConnectionError and connected is False and not recorded
        assert len(calls) == 1
        if proof:
            assert type(raised) is OrderNotSent
            assert raised.__cause__ is failure, 'the library error it was read from stays attached'
            assert str(raised) == str(failure)
        else:
            assert raised is failure, f'{type(failure).__name__} left as {type(raised).__name__}'

    def test_the_one_cell_is_reached_by_exactly_two_of_the_168(self):
        """The table above is not vacuous: the proof is in it, twice (the two
        texts of the library's refusal), and nowhere else."""
        cells = [(failure, connected, recorded) for failure in _LIBRARY_REFUSALS + _OTHER_FAILURES
                 for connected in _CONNECTED for recorded in _RECORDED]
        proofs = [cell for cell in cells
                  if type(_handed(_Session(cell[1], [(_CLIENT, _ORDER_ID)] if cell[2] else []),
                                  _an_order(), cell[0])[0]) is OrderNotSent]
        assert len(cells) == 168 and len(proofs) == 2
        assert {(type(failure), connected, recorded) for failure, connected, recorded in proofs} == {
            (ConnectionError, False, False)}

    def test_it_is_still_a_connection_error_and_says_what_the_library_said(self):
        raised, _ = _handed(_Session(False), _an_order(), ConnectionError('Not connected'))
        assert isinstance(raised, ConnectionError) and issubclass(OrderNotSent, ConnectionError)
        assert str(raised) == 'Not connected'

    def test_the_proof_is_not_taken_from_the_words(self):
        # the library's words on a client that says it is connected: no proof ...
        words = ConnectionError('Not connected')
        assert _handed(_Session(True), _an_order(), words)[0] is words
        # ... and other words on a client that says it is not: the proof all the same
        raised, _ = _handed(_Session(False), _an_order(), ConnectionError('the socket is gone'))
        assert type(raised) is OrderNotSent and str(raised) == 'the socket is gone'

    @pytest.mark.parametrize('order_id, perm_id, recorded, proof', [
        # an order with an id of its own is looked up under (this client, its id) ...
        (_ORDER_ID, 0, [], True),
        (_ORDER_ID, 0, [(_CLIENT, _ORDER_ID)], False),
        (_ORDER_ID, _PERM_ID, [(_CLIENT, _ORDER_ID)], False),
        # ... so a Trade of another client, of another order, or under the permanent id is not it
        (_ORDER_ID, 0, [(_CLIENT + 1, _ORDER_ID)], True),
        (_ORDER_ID, 0, [(_CLIENT, _ORDER_ID + 1)], True),
        (_ORDER_ID, _PERM_ID, [_PERM_ID], True),
        (_ORDER_ID, 0, [None], True),
        (_ORDER_ID, 0, [(None, _ORDER_ID)], True),
        (_ORDER_ID, 0, [(_CLIENT, None)], True),
        # an order with no id of its own is known by its permanent id alone
        (0, _PERM_ID, [], True),
        (0, _PERM_ID, [_PERM_ID], False),
        (0, _PERM_ID, [(_CLIENT, 0)], True),
        (0, 0, [], True),
        (0, 0, [0], False),
        (-1, _PERM_ID, [_PERM_ID], False),
    ])
    def test_the_trade_is_looked_up_under_the_key_ib_async_records_it_under(
            self, order_id, perm_id, recorded, proof):
        """wrapper.orderKey(the session's client id, the order's id, its
        permanent id) - the key IB.placeOrder itself uses. A Trade on record
        there means the order is at the broker already (a modification) or
        that the raise came after the send: never 'not sent'."""
        refusal = ConnectionError('Not connected')
        raised, _ = _handed(_Session(False, recorded), _an_order(order_id, perm_id), refusal)
        assert (type(raised) is OrderNotSent) is proof
        assert proof or raised is refusal

    def test_the_client_id_of_the_key_is_the_sessions_own(self):
        refusal = ConnectionError('Not connected')
        other_session = _Session(False, [(_CLIENT, _ORDER_ID)], client_id=_CLIENT + 1)
        assert type(_handed(other_session, _an_order(), refusal)[0]) is OrderNotSent
        same_session = _Session(False, [(_CLIENT + 1, _ORDER_ID)], client_id=_CLIENT + 1)
        assert _handed(same_session, _an_order(), refusal)[0] is refusal

    @pytest.mark.parametrize('broken', [
        'no client', 'isConnected raises', 'no wrapper', 'orderKey raises', 'trades is not a mapping',
        'an order with no id', 'an order with no permanent id', 'an order id that is not a number',
    ])
    def test_what_cannot_be_read_is_no_proof(self, broken):
        """The proof needs both facts read. A session or an order that cannot
        answer leaves the library's error as it was raised: the caller files
        that as it always did (the outcome is not known)."""
        from types import SimpleNamespace
        session, order = _Session(False), _an_order()
        if broken == 'no client':
            del session.client
        elif broken == 'isConnected raises':
            session = _Session(RuntimeError('the client is being torn down'))
        elif broken == 'no wrapper':
            del session.wrapper
        elif broken == 'orderKey raises':
            session.wrapper.orderKey = lambda *args: (_ for _ in ()).throw(TypeError('not a key'))
        elif broken == 'trades is not a mapping':
            session.wrapper.trades = None
        elif broken == 'an order with no id':
            order = SimpleNamespace(permId=0)
        elif broken == 'an order with no permanent id':
            order = SimpleNamespace(orderId=_ORDER_ID)
        else:
            order = SimpleNamespace(orderId=None, permId=0)
        refusal = ConnectionError('Not connected')
        assert _handed(session, order, refusal)[0] is refusal

    def test_a_trade_on_record_that_is_falsy_is_still_on_record(self):
        """Only the absence of an entry is "no Trade". (ib_async never stores
        a falsy Trade; a session double might.)"""
        session = _Session(False)
        session.wrapper.trades[(_CLIENT, _ORDER_ID)] = 0
        refusal = ConnectionError('Not connected')
        assert _handed(session, _an_order(), refusal)[0] is refusal

    def test_a_fake_session_made_of_mocks_proves_nothing(self):
        """A MagicMock answers every question with another MagicMock: 'not
        connected' has to be the boolean False, not something falsy-looking."""
        from unittest.mock import MagicMock
        refusal = ConnectionError('Not connected')
        assert _handed(MagicMock(), _an_order(), refusal)[0] is refusal


# ---------------------------------------------------------------------------
# Routing
# ---------------------------------------------------------------------------

class TestInventoryListingRoute:
    @pytest.mark.parametrize('exchange', ['NYSE', 'NASDAQ', 'ARCA', 'AMEX', 'BATS', 'IEX', 'ISLAND', ' nasdaq '])
    def test_a_us_stock_naming_only_its_listing_exchange(self, exchange):
        assert is_inventory_listing_route(Contract(secType='STK', conId=1, exchange=exchange))

    def test_a_home_listing_row_is_the_same_shape(self):
        # Contract details asked for with the listing exchange answer
        # exchange == primaryExchange, and the SDK's resolver prefers that
        # row. Found live 2026-12-08: `mmr sell AIG` went out NYSE / NYSE.
        assert is_inventory_listing_route(Contract(secType='STK', conId=1, exchange='NYSE', primaryExchange='NYSE'))
        assert is_inventory_listing_route(Contract(secType='STK', conId=1, exchange='nasdaq', primaryExchange='NASDAQ'))

    def test_the_shapes_that_are_already_routes(self):
        smart = Contract(secType='STK', conId=1, exchange='SMART', primaryExchange='NASDAQ')
        blank = Contract(secType='STK', conId=1, exchange='', primaryExchange='NASDAQ')
        assert not any(is_inventory_listing_route(c) for c in (smart, blank))
        assert not is_inventory_listing_route(Contract(secType='STK', conId=1, exchange='SMART'))
        # Two DIFFERENT venues is somebody's statement, not this shape.
        assert not is_inventory_listing_route(
            Contract(secType='STK', conId=1, exchange='ARCA', primaryExchange='NYSE'))

    def test_only_us_stocks(self):
        # A non-US listing exchange is a valid direct route; SMART is a
        # per-listing capability there.
        assert not is_inventory_listing_route(Contract(secType='STK', conId=1, exchange='ASX', currency='AUD'))
        assert not is_inventory_listing_route(Contract(secType='STK', conId=1, exchange='SEHK'))
        assert not is_inventory_listing_route(Contract(secType='FUT', conId=1, exchange='CME'))
        assert not is_inventory_listing_route(Contract(secType='CASH', conId=1, exchange='IDEALPRO'))
        assert not is_inventory_listing_route(Contract(secType='OPT', conId=1, exchange='NASDAQ'))

    def test_it_reads_dicts_free_objects_and_missing_fields(self):
        from types import SimpleNamespace
        assert is_inventory_listing_route(SimpleNamespace(secType='STK', exchange='NYSE', primaryExchange=None))
        assert not is_inventory_listing_route(SimpleNamespace())
        assert not is_inventory_listing_route(None)


# ---------------------------------------------------------------------------
# Requests MMR gives up on
# ---------------------------------------------------------------------------

def _ib_with_recorded_clock():
    ib = IB()
    sent = []
    ib.client.reqCurrentTime = lambda: sent.append('currentTime')
    return ib, sent


class TestForgetUnanswered:
    """One lost reply must not make every later request of that kind fail."""

    @pytest.mark.asyncio
    async def test_ib_async_gives_the_next_answer_to_the_abandoned_request(self):
        # The behaviour being worked around, pinned: without the withdrawal
        # the reply to the SECOND request is discarded as the first's.
        ib, sent = _ib_with_recorded_clock()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ib.reqCurrentTimeAsync(), 0.05)
        second = ib.reqCurrentTimeAsync()
        ib.wrapper.currentTime(1_800_000_002)
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(second, 0.05)
        assert sent == ['currentTime', 'currentTime']

    @pytest.mark.asyncio
    async def test_a_withdrawn_request_leaves_the_next_one_answerable(self):
        ib, sent = _ib_with_recorded_clock()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ib.reqCurrentTimeAsync(), 0.05)
        assert forget_unanswered(ib, 'currentTime') is True
        second = ib.reqCurrentTimeAsync()
        ib.wrapper.currentTime(1_800_000_002)
        answer = await asyncio.wait_for(second, 0.5)
        assert answer.timestamp() == 1_800_000_002
        assert sent == ['currentTime', 'currentTime']

    @pytest.mark.asyncio
    async def test_single_flight_withdraws_what_it_gives_up_on(self):
        from trader.listeners.ibreactive import single_flight
        ib, sent = _ib_with_recorded_clock()
        with pytest.raises(asyncio.TimeoutError):
            await single_flight(ib, 'currentTime', ib.reqCurrentTimeAsync, 0.05)

        async def answered():
            future = ib.reqCurrentTimeAsync()
            ib.wrapper.currentTime(1_800_000_005)
            return await future

        answer = await single_flight(ib, 'currentTime', answered, 0.5)
        assert answer.timestamp() == 1_800_000_005

    @pytest.mark.asyncio
    async def test_positions_and_open_orders_use_the_same_keys(self):
        # The names single_flight is called with must be ib_async's keys.
        from ib_async._requests import SingletonKey
        ib = IB()
        ib.client.reqPositions = lambda: None
        ib.client.reqOpenOrders = lambda: None
        positions, orders = ib.reqPositionsAsync(), ib.reqOpenOrdersAsync()
        assert ib.wrapper.requests.get(SingletonKey('positions')) is not None
        assert ib.wrapper.requests.get(SingletonKey('openOrders')) is not None
        for future in (positions, orders):
            future.cancel()
        await asyncio.sleep(0)
        assert forget_unanswered(ib, 'positions') and forget_unanswered(ib, 'openOrders')
        again = ib.reqPositionsAsync()
        ib.wrapper.positionEnd()
        assert await asyncio.wait_for(again, 0.5) == []

    def test_an_unreachable_registry_is_reported_not_swallowed(self, caplog):
        import logging
        from types import SimpleNamespace
        caplog.set_level(logging.WARNING, logger='ib_compat')
        assert forget_unanswered(SimpleNamespace(wrapper=None), 'currentTime') is False
        assert 'could not withdraw' in caplog.text


def _ib_that_sends_nothing():
    ib = IB()
    for request in ('reqPositions', 'reqOpenOrders', 'reqAllOpenOrders', 'reqCompletedOrders', 'reqCurrentTime'):
        setattr(ib.client, request, lambda *args: None)
    return ib


# What ib_async's connect calls a start-up request, the request setup makes
# under the same key, and the gateway's end-of-answer message for it.
STARTUP_REQUESTS = {
    'positions': (lambda ib: ib.reqPositionsAsync(), lambda ib: ib.wrapper.positionEnd()),
    'open orders': (lambda ib: ib.reqAllOpenOrdersAsync(), lambda ib: ib.wrapper.openOrderEnd()),
    'completed orders': (lambda ib: ib.reqCompletedOrdersAsync(False), lambda ib: ib.wrapper.completedOrdersEnd()),
}
STARTUP_REQUEST_OF_THE_CONNECT = {
    'positions': lambda ib: ib.reqPositionsAsync(),
    'open orders': lambda ib: ib.reqOpenOrdersAsync(),
    'completed orders': lambda ib: ib.reqCompletedOrdersAsync(False),
}


class TestStartupRequestsIbAsyncGaveUpOn:
    """BUG-436: the requests ib_async's own connect gives up on are withdrawn
    as MMR's own are, so that the next request of the kind keeps its reply."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('name', list(STARTUP_REQUESTS))
    async def test_one_ib_async_reports_as_timed_out_during_the_connect_is_withdrawn(self, name):
        ask, answer = STARTUP_REQUESTS[name]
        ib = _ib_that_sends_nothing()
        with withdrawing_unanswered_startup_requests(ib):
            assert len(ib.requestTimeoutEvent) == 1
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(STARTUP_REQUEST_OF_THE_CONNECT[name](ib), 0.05)
            await asyncio.sleep(0)
            ib._timedOut(name, 0.05)                    # what ib_async's connect does about it
        assert len(ib.requestTimeoutEvent) == 0
        assert ib.wrapper.tally.requestsWithdrawn == 0  # (nothing live was ended: only the owed answer was dropped)
        again = ask(ib)
        answer(ib)
        assert await asyncio.wait_for(again, 0.5) == []

    @pytest.mark.asyncio
    async def test_without_it_the_next_answer_is_discarded(self):
        # The control of the test above: the same sequence with nobody listening.
        ib = _ib_that_sends_nothing()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ib.reqOpenOrdersAsync(), 0.05)
        await asyncio.sleep(0)
        ib._timedOut('open orders', 0.05)
        again = ib.reqAllOpenOrdersAsync()
        ib.wrapper.openOrderEnd()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(again, 0.05)

    @pytest.mark.asyncio
    async def test_a_request_another_caller_is_still_waiting_on_is_left_to_that_caller(self):
        # A caller that shared the start-up request (ib_async gives each
        # caller of one fixed-key request its own future) keeps it when the
        # connect gives up: its wait is not ended by a cancellation, and a
        # late answer still reaches it.
        ib = _ib_that_sends_nothing()
        of_the_connect, of_another_caller = ib.reqPositionsAsync(), ib.reqPositionsAsync()
        with withdrawing_unanswered_startup_requests(ib):
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(of_the_connect, 0.05)
            await asyncio.sleep(0)
            ib._timedOut('positions', 0.05)
        await asyncio.sleep(0)
        assert not of_another_caller.done() and ib.wrapper.tally.requestsWithdrawn == 0
        assert forget_unanswered_startup_request(ib, 'positions') is False
        ib.wrapper.positionEnd()
        assert await asyncio.wait_for(of_another_caller, 0.5) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize('name', ['currentTime', 'executions', 'account updates', 'reqHistoricalDataAsync',
                                      'openOrders', 'Positions', '', None, 7])
    async def test_anything_that_is_not_one_of_the_three_start_up_requests_is_left_alone(self, name):
        # A request abandoned under another name stays owed: ib_async discards
        # the next answer for it, exactly as it did (pinned above).
        ib, sent = _ib_with_recorded_clock()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ib.reqCurrentTimeAsync(), 0.05)
        await asyncio.sleep(0)
        with withdrawing_unanswered_startup_requests(ib):
            ib._timedOut(name, 0.05)
        assert forget_unanswered_startup_request(ib, name) is False
        second = ib.reqCurrentTimeAsync()
        ib.wrapper.currentTime(1_800_000_002)
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(second, 0.05)

    @pytest.mark.asyncio
    async def test_the_listener_is_gone_when_the_connect_ends_however_it_ends(self):
        ib = _ib_that_sends_nothing()
        with pytest.raises(ConnectionRefusedError):
            with withdrawing_unanswered_startup_requests(ib):
                raise ConnectionRefusedError('the gateway is down')
        assert len(ib.requestTimeoutEvent) == 0
        # ... so a request that times out later is its caller's to withdraw
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(ib.reqPositionsAsync(), 0.05)
        await asyncio.sleep(0)
        ib._timedOut('positions', 0.05)
        again = ib.reqPositionsAsync()
        ib.wrapper.positionEnd()
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(again, 0.05)

    def test_a_registry_or_an_event_that_cannot_be_reached_is_reported_and_never_raised(self, caplog):
        import logging
        from types import SimpleNamespace
        caplog.set_level(logging.WARNING, logger='ib_compat')
        assert forget_unanswered_startup_request(SimpleNamespace(wrapper=None), 'positions') is False
        assert 'could not tell whether the start-up' in caplog.text
        caplog.clear()
        ran = []
        with withdrawing_unanswered_startup_requests(SimpleNamespace()):
            ran.append('the connect')
        assert ran == ['the connect'] and 'could not listen for the start-up requests' in caplog.text

    def test_the_names_are_the_ones_ib_asyncs_connect_uses_and_the_keys_the_ones_its_requests_use(self):
        # ib_async names its start-up requests in IB._startupRequests and
        # registers each under a fixed key; both are read off the library here.
        from ib_async._requests import SingletonKey
        from ib_async.ib import StartupFetchALL
        from trader.common.ib_compat import STARTUP_REQUEST_KEYS
        async def keys_of_the_three():
            ib = _ib_that_sends_nothing()
            ib.reqConfigAsync = lambda: asyncio.sleep(0)        # TWS's config: none, so this client's open orders
            named = ib._startupRequests(StartupFetchALL, False, 'DU_FAKE', ['DU_FAKE'])
            assert set(named) - set(STARTUP_REQUEST_KEYS) == {'account updates', 'account updates for DU_FAKE'}
            found = {}
            for name in STARTUP_REQUEST_KEYS:
                request = asyncio.ensure_future(named[name]())
                for _ in range(3):
                    await asyncio.sleep(0)
                found[name] = [key for key in ('positions', 'openOrders', 'completedOrders', 'currentTime')
                               if SingletonKey(key) in ib.wrapper.requests]
                request.cancel()
                for _ in range(3):
                    await asyncio.sleep(0)
            return found

        assert asyncio.run(keys_of_the_three()) == {name: [key] for name, key in STARTUP_REQUEST_KEYS.items()}


def test_the_module_is_the_only_place_that_needs_ib_asyncs_private_registry():
    # forget_unanswered reaches into ib_async._requests. Keep that reach in
    # one module so an ib_async upgrade has one place to break.
    import pathlib
    root = pathlib.Path(ib_compat.__file__).resolve().parents[1]
    offenders = [str(path.relative_to(root)) for path in root.rglob('*.py')
                 if 'ib_async._requests' in path.read_text() and path.name != 'ib_compat.py']
    assert offenders == [], offenders
