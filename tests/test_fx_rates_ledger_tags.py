"""fx_rates_to_base must read the account's ledger FX rows (review 2026-09-11).

reqAccountUpdates delivers per-currency FX as ``$LEDGER-ExchangeRate`` rows;
only some account types expose the plain ``ExchangeRate`` tag. Matching the
plain tag alone returned ``{base: 1.0}`` on a ledger account, which made
every non-base position value non-evaluable and refused every non-base open
fail-closed (and broke amount-based sizing with "FX rate unavailable").
"""
from types import SimpleNamespace

import pytest

from trader.trading.trading_runtime import Trader

ACCOUNT = 'U11111111'


def _av(tag, value, currency, account=ACCOUNT):
    return SimpleNamespace(account=account, tag=tag, value=value, currency=currency)


def _trader(values):
    trader = object.__new__(Trader)
    trader.ib_account = ACCOUNT
    trader.client = SimpleNamespace(ib=SimpleNamespace(accountValues=lambda: values))
    return trader


def test_ledger_exchange_rate_rows_are_read():
    """The shape of a ledger account's rows (see test_trading_runtime's cash tests)."""
    trader = _trader([
        _av('NetLiquidation', '10176', 'CAD'),
        _av('$LEDGER-CashBalance', '10176', 'BASE'),
        _av('$LEDGER-ExchangeRate', '0.9050644', 'AUD'),
        _av('$LEDGER-ExchangeRate', '1.00', 'CAD'),
        _av('$LEDGER-ExchangeRate', '1.3774216', 'USD'),
    ])
    assert trader.fx_rates_to_base() == pytest.approx({'AUD': 0.9050644, 'CAD': 1.0, 'USD': 1.3774216})
    assert trader.convert_notional(1000.0, 'USD') == pytest.approx(1377.4216)
    assert trader.convert_notional(1000.0, 'AUD') == pytest.approx(905.0644)
    assert trader.convert_notional(1000.0, 'CAD') == pytest.approx(1000.0)


def test_ledger_form_wins_over_plain_and_bad_rows_are_dropped():
    trader = _trader([
        _av('NetLiquidation', '100000', 'USD'),
        _av('ExchangeRate', '0.5', 'JPY'),
        _av('$LEDGER-ExchangeRate', '0.01', 'JPY'),
        _av('$LEDGER-ExchangeRate', '99', 'JPY', account='OTHER_ACCOUNT'),
        _av('$LEDGER-ExchangeRate', 'nan', 'GBP'),
        _av('$LEDGER-ExchangeRate', '-1', 'EUR'),
        _av('$LEDGER-ExchangeRate', '7', 'BASE'),
    ])
    assert trader.fx_rates_to_base() == pytest.approx({'USD': 1.0, 'JPY': 0.01})
    assert trader.convert_notional(100.0, 'GBP') is None, 'missing FX is never an implicit rate of one'
    assert trader.convert_notional(100.0, 'EUR') is None


def test_plain_exchange_rate_rows_still_work():
    trader = _trader([
        _av('NetLiquidation', '1000', 'USD'),
        _av('ExchangeRate', '0.01', 'JPY'),
    ])
    assert trader.fx_rates_to_base() == pytest.approx({'USD': 1.0, 'JPY': 0.01})
    assert trader.convert_notional(1000.0, 'JPY') == pytest.approx(10.0)


# ---------------------------------------------------------------------------
# A rate row that carries no number (BUG-17)
# ---------------------------------------------------------------------------
#
# The rows are text, IBKR has shipped its unset sentinels in account rows, and
# float() reads each sentinel as a rate: 2147483647 base units per unit, or
# 1.8e308. The reader is ib_compat.account_money (tests/test_ib_compat.py).

TAGS = ['ExchangeRate', '$LEDGER-ExchangeRate']
# float() reads every one of these as a positive number.
NO_NUMBER = [
    '2147483647',                   # IBKR's unset integer
    '9223372036854775807',          # its unset long
    '1.7976931348623157E308',       # its unset double, as IBKR writes it,
    '1.7976931348623157e+308',      # as Python prints it,
    '1.7976931348623157E+308',      # and a spelling no list names
    '1e300',                        # the bound
    '1E400',
]


@pytest.mark.parametrize('tag', TAGS)
@pytest.mark.parametrize('text', NO_NUMBER)
def test_a_rate_row_that_carries_no_number_is_no_rate(tag, text):
    assert float(text) > 2e9, 'float(), the reader this row had, read a rate'
    trader = _trader([
        _av('NetLiquidation', '10176', 'CAD'),
        _av(tag, text, 'USD'),
        _av(tag, '0.98', 'AUD'),
    ])
    assert trader.fx_rates_to_base() == pytest.approx({'CAD': 1.0, 'AUD': 0.98})
    # Into the base currency, out of it, and across: a conversion that needs
    # the rate has no answer. (Divided by 2147483647, a USD figure came out
    # as next to nothing, which is how the approver tier read it.)
    assert trader.convert_notional(1000.0, 'USD') is None
    assert trader.convert_notional(1000.0, 'CAD', 'USD') is None
    assert trader.convert_notional(1000.0, 'AUD', 'USD') is None
    # One that does not need it is untouched.
    assert trader.convert_notional(1000.0, 'AUD') == pytest.approx(980.0)
    assert trader.convert_notional(1000.0, 'USD', 'USD') == 1000.0


@pytest.mark.parametrize('tag', TAGS)
@pytest.mark.parametrize('text, rate', [
    ('2147483646', 2147483646.0), ('2147483648', 2147483648.0), ('2147483647.0', 2147483647.0),
    (' 2147483647', 2147483647.0), ('+2147483647', 2147483647.0), ('9223372036854775806', 9223372036854775806.0),
    ('1.3774216', 1.3774216), ('0.0094', 0.0094), ('1e-05', 1e-05),
])
def test_a_rate_row_that_only_resembles_a_sentinel_is_a_rate(tag, text, rate):
    """The sentinel match is by exact spelling. Whether a rate of two billion
    makes sense is not this reader's question: the row carries a number."""
    trader = _trader([_av('NetLiquidation', '10176', 'CAD'), _av(tag, text, 'USD')])
    assert trader.fx_rates_to_base() == {'CAD': 1.0, 'USD': rate}


@pytest.mark.parametrize('text', ['nan', 'inf', '0', '-1.42', 'n/a', ''] + NO_NUMBER)
def test_a_ledger_row_that_is_no_rate_leaves_the_plain_row_in_force(text):
    """"The ledger form wins" - when it is a rate. A ledger row that is not
    one has always been dropped, which leaves the currency with the rate of
    its plain row: that was so for NaN, an infinity, zero, a negative and
    text, and is now so for a row that carries no number at all."""
    trader = _trader([
        _av('NetLiquidation', '10176', 'CAD'),
        _av('ExchangeRate', '1.42', 'USD'),
        _av('$LEDGER-ExchangeRate', text, 'USD'),
    ])
    assert trader.fx_rates_to_base() == pytest.approx({'CAD': 1.0, 'USD': 1.42})
    assert trader.convert_notional(1000.0, 'USD') == pytest.approx(1420.0)


@pytest.mark.parametrize('text', NO_NUMBER)
def test_a_plain_row_that_is_no_rate_does_not_displace_the_ledger_row(text):
    trader = _trader([
        _av('NetLiquidation', '10176', 'CAD'),
        _av('$LEDGER-ExchangeRate', '1.42', 'USD'),
        _av('ExchangeRate', text, 'USD'),
    ])
    assert trader.fx_rates_to_base() == pytest.approx({'CAD': 1.0, 'USD': 1.42})


class _CannotBePrinted:
    def __str__(self):
        raise RuntimeError('this row cannot be printed')


@pytest.mark.parametrize('value', [_CannotBePrinted(), None, True, object(), [], 10 ** 400],
                         ids=['str-raises', 'None', 'True', 'object', 'list', 'int-too-large-for-a-double'])
def test_a_rate_value_that_is_not_text_at_all_is_dropped_and_nothing_raises(value):
    """The rate reader runs for the audit record of every order, an exit's
    included: whatever a row holds, it answers."""
    trader = _trader([
        _av('NetLiquidation', '10176', 'CAD'),
        _av('ExchangeRate', value, 'USD'),
        _av('ExchangeRate', '0.98', 'AUD'),
    ])
    assert trader.fx_rates_to_base() == pytest.approx({'CAD': 1.0, 'AUD': 0.98})
    assert trader.convert_notional(1000.0, 'USD') is None
