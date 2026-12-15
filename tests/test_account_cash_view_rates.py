"""The cash-by-currency view shows no rate where the trader has none (BUG-401).

``TraderServiceApi.get_account_cash_by_currency`` is what ``mmr account`` and
the dashboard show. It read the cash and exchange-rate rows with a bare
``float()``: IBKR's "no value" marker in a rate row was shown as an exchange
rate of 2,147,483,647, the currency's cash as a base value billions of times
too large, and the total was wrong with it. Unlike the order path's reader it
also let a ledger-form row holding not-a-number, zero or a negative win over a
real plain row.

Since owner decision 54 the trader's one rate reader (``Trader.fx_rates_to_base``)
drops such a row. The view now takes every rate from that reader, so the two
cannot disagree, and reads the cash rows with ``ib_compat.account_money``, the
account-number helper the order path uses. A currency without a usable rate has
an empty exchange rate and base value, is left out of the total, and the total
says that it is partial.

No order reads this view. These tests run the real endpoint over the real
``Trader.fx_rates_to_base``.
"""
from types import SimpleNamespace

import itertools
import pytest

from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.trading_runtime import Trader


ACCOUNT = 'U11111111'
OTHER = 'U22222222'

MARKER = '2147483647'                       # IBKR's unset integer, as it is spelled in an account row
UNSET_DOUBLE = '1.7976931348623157E308'

# What a rate row can hold that is no rate: the brief's four, and their neighbours in the same reader.
NO_RATE = [MARKER, 'nan', '0', '-1.36', UNSET_DOUBLE, 'inf', '', 'n/a']
NO_RATE_IDS = ['marker', 'nan', 'zero', 'negative', 'unset-double', 'infinity', 'empty', 'text']


def _av(tag, value, currency, account=ACCOUNT):
    return SimpleNamespace(account=account, tag=tag, value=value, currency=currency)


def _trader(values, account=ACCOUNT):
    trader = object.__new__(Trader)
    trader.ib_account = account
    trader.client = SimpleNamespace(ib=SimpleNamespace(
        accountValues=lambda: values, managedAccounts=lambda: [account]))
    return trader


def _view(values):
    return TraderServiceApi(_trader(values)).get_account_cash_by_currency()


def _rate_rows(form, value, currency='USD'):
    """The rate rows of one currency in a row form: ledger, plain, or both."""
    tags = {'ledger': ['$LEDGER-ExchangeRate'], 'plain': ['ExchangeRate'],
            'both': ['ExchangeRate', '$LEDGER-ExchangeRate']}[form]
    return [_av(tag, value, currency) for tag in tags]


def _account(rate_rows, cash_tag='$LEDGER-CashBalance'):
    """A CAD account holding 4,250 CAD and 4,250 USD, with the given USD rate rows."""
    return [
        _av('NetLiquidation', '10030', 'CAD'),
        _av(cash_tag, '4250', 'CAD'),
        _av(cash_tag, '4250', 'USD'),
        _av(cash_tag, '10030', 'BASE'),
        _av('$LEDGER-ExchangeRate', '1.00', 'CAD'),
        *rate_rows,
    ]


# ---------------------------------------------------------------------------- a rate row that holds no rate

@pytest.mark.parametrize('form', ['ledger', 'plain', 'both'])
@pytest.mark.parametrize('value', NO_RATE, ids=NO_RATE_IDS)
def test_a_rate_row_that_holds_no_rate_gives_an_empty_rate_and_base_value(value, form):
    """The measured case is the marker: an exchange rate of 2,147,483,647 and a base value of
    10,737,418,235,000 for 4,250 USD, summed into the total."""
    out = _view(_account(_rate_rows(form, value)))
    usd = out['currencies']['USD']
    assert usd == {'cash': 4250.0, 'exchange_rate': None, 'base_value': None}
    # the other currency is untouched, and the total is that currency alone
    assert out['currencies']['CAD'] == {'cash': 4250.0, 'exchange_rate': 1.0, 'base_value': 4250.0}
    assert out['total_base_value'] == pytest.approx(4250.0)
    assert out['total_partial'] is True


@pytest.mark.parametrize('value', NO_RATE, ids=NO_RATE_IDS)
def test_a_ledger_row_that_holds_no_rate_does_not_hide_a_real_plain_row(value):
    """The trader's reader gives the currency the rate of its other tag form. The view let the ledger row
    win whatever it held."""
    out = _view(_account([_av('ExchangeRate', '1.36', 'USD'), _av('$LEDGER-ExchangeRate', value, 'USD')]))
    assert out['currencies']['USD'] == {'cash': 4250.0, 'exchange_rate': 1.36,
                                        'base_value': pytest.approx(5780.0)}
    assert out['total_base_value'] == pytest.approx(10030.0)
    assert out['total_partial'] is False


@pytest.mark.parametrize('value', [MARKER, 'nan', '0', '-1'], ids=['marker', 'nan', 'zero', 'negative'])
def test_the_base_currency_is_at_one_whatever_its_own_rate_row_holds(value):
    out = _view([
        _av('NetLiquidation', '4250', 'CAD'),
        _av('$LEDGER-CashBalance', '4250', 'CAD'),
        _av('$LEDGER-ExchangeRate', value, 'CAD'),
    ])
    assert out['currencies'] == {'CAD': {'cash': 4250.0, 'exchange_rate': 1.0, 'base_value': 4250.0}}
    assert out['total_base_value'] == pytest.approx(4250.0)
    assert out['total_partial'] is False


@pytest.mark.parametrize('ledger, plain', list(itertools.product(
    [None, '1.3774216', MARKER, 'nan', '0', '-2', '2147483646'], repeat=2)))
def test_the_view_and_the_order_path_cannot_disagree_about_a_rate(ledger, plain):
    """Every rate the view shows is the one ``Trader.fx_rates_to_base`` answers for the same rows, and a
    currency the reader has no rate for has none in the view."""
    rows = []
    if plain is not None:
        rows.append(_av('ExchangeRate', plain, 'USD'))
    if ledger is not None:
        rows.append(_av('$LEDGER-ExchangeRate', ledger, 'USD'))
    values = _account(rows)
    believed = _trader(values).fx_rates_to_base()
    out = _view(values)
    for currency, row in out['currencies'].items():
        assert row['exchange_rate'] == believed.get(currency), currency
        if currency in believed:
            assert row['base_value'] == pytest.approx(row['cash'] * believed[currency])
        else:
            assert row['base_value'] is None
    valued = [row['base_value'] for row in out['currencies'].values() if row['base_value'] is not None]
    assert out['total_base_value'] == pytest.approx(sum(valued))
    assert out['total_partial'] is (len(valued) < len(out['currencies']))


def test_another_accounts_rate_is_not_this_accounts():
    out = _view(_account([_av('$LEDGER-ExchangeRate', '1.36', 'USD', account=OTHER)]))
    assert out['currencies']['USD'] == {'cash': 4250.0, 'exchange_rate': None, 'base_value': None}
    assert out['total_partial'] is True


# ---------------------------------------------------------------------------- the total says what it holds

def test_a_currency_with_no_rate_row_at_all_makes_the_total_partial():
    """Already left out of the total before; nothing said so."""
    out = _view(_account([]))
    assert out['currencies']['USD'] == {'cash': 4250.0, 'exchange_rate': None, 'base_value': None}
    assert out['total_base_value'] == pytest.approx(4250.0)
    assert out['total_partial'] is True


def test_no_currency_valued_is_no_total_and_says_so():
    out = _view([
        _av('$LEDGER-CashBalance', '4250', 'USD'),
        _av('$LEDGER-ExchangeRate', MARKER, 'USD'),
    ])
    assert out['currencies'] == {'USD': {'cash': 4250.0, 'exchange_rate': None, 'base_value': None}}
    assert out['total_base_value'] is None
    assert out['total_partial'] is True


@pytest.mark.parametrize('cash_tag', ['$LEDGER-CashBalance', 'CashBalance'])
@pytest.mark.parametrize('form', ['ledger', 'plain', 'both'])
def test_healthy_rows_are_shown_as_they_were(form, cash_tag):
    out = _view(_account(_rate_rows(form, '1.36'), cash_tag=cash_tag))
    assert out == {
        'account': ACCOUNT,
        'base_currency': 'CAD',
        'currencies': {
            'CAD': {'cash': 4250.0, 'exchange_rate': 1.0, 'base_value': 4250.0},
            'USD': {'cash': 4250.0, 'exchange_rate': 1.36, 'base_value': pytest.approx(5780.0)},
        },
        'total_base_value': pytest.approx(10030.0),
        'total_partial': False,
        'consolidated': False,
    }


# ---------------------------------------------------------------------------- a cash row that holds no number

NO_NUMBER = [MARKER, 'nan', 'inf', '-inf', UNSET_DOUBLE, '9223372036854775807', '', 'n/a']


@pytest.mark.parametrize('cash_tag', ['$LEDGER-CashBalance', 'CashBalance'])
@pytest.mark.parametrize('value', NO_NUMBER)
def test_a_cash_row_that_holds_no_number_gives_no_cash_figure(value, cash_tag):
    """The marker was shown as 2,147,483,647.00 USD of cash, worth 2,920,577,759.92 CAD."""
    out = _view([
        _av('NetLiquidation', '4250', 'CAD'),
        _av(cash_tag, '4250', 'CAD'),
        _av(cash_tag, value, 'USD'),
        _av('$LEDGER-ExchangeRate', '1.36', 'USD'),
    ])
    assert out['currencies'] == {'CAD': {'cash': 4250.0, 'exchange_rate': 1.0, 'base_value': 4250.0}}
    assert out['total_base_value'] == pytest.approx(4250.0)


@pytest.mark.parametrize('value', NO_NUMBER)
def test_a_ledger_cash_row_that_holds_no_number_leaves_the_plain_row_standing(value):
    out = _view([
        _av('NetLiquidation', '4250', 'CAD'),
        _av('CashBalance', '700', 'USD'),
        _av('$LEDGER-CashBalance', value, 'USD'),
        _av('$LEDGER-ExchangeRate', '1.36', 'USD'),
    ])
    assert out['currencies'] == {'USD': {'cash': 700.0, 'exchange_rate': 1.36, 'base_value': pytest.approx(952.0)}}


@pytest.mark.parametrize('value, cash', [('0', 0.0), ('-1250.5', -1250.5), ('2147483646', 2147483646.0)])
def test_a_zero_and_a_debit_balance_are_cash_figures(value, cash):
    """What is no RATE is still a balance: a zero, a negative (a debit), the marker's neighbour."""
    out = _view([
        _av('NetLiquidation', '4250', 'CAD'),
        _av('$LEDGER-CashBalance', value, 'USD'),
        _av('$LEDGER-ExchangeRate', '1.36', 'USD'),
    ])
    assert out['currencies'] == {'USD': {'cash': cash, 'exchange_rate': 1.36,
                                         'base_value': pytest.approx(cash * 1.36)}}
    assert out['total_base_value'] == pytest.approx(cash * 1.36)
    assert out['total_partial'] is False


@pytest.mark.parametrize('value', NO_NUMBER)
def test_a_consolidated_cash_row_that_holds_no_number_gives_no_cash_figure(value):
    """The fallback for an account with no per-currency rows reads ``TotalCashValue``."""
    out = _view([
        _av('NetLiquidation', '10176.85', 'CAD'),
        _av('TotalCashValue', value, 'CAD'),
    ])
    assert out['currencies'] == {}
    assert out['total_base_value'] is None
    assert out['consolidated'] is False


def test_a_healthy_consolidated_cash_row_is_shown_as_it_was():
    out = _view([
        _av('NetLiquidation', '10176.85', 'CAD'),
        _av('TotalCashValue', '10176.85', 'CAD'),
        _av('TotalCashValue', '10176.85', 'BASE'),
    ])
    assert out == {
        'account': ACCOUNT,
        'base_currency': 'CAD',
        'currencies': {'CAD': {'cash': 10176.85, 'exchange_rate': 1.0, 'base_value': 10176.85}},
        'total_base_value': pytest.approx(10176.85),
        'total_partial': False,
        'consolidated': True,
    }
