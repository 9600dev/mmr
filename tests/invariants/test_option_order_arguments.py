"""An option order reaches the server as it was given - or not at all.

HARM. ``mmr options buy|sell`` ends in ``MMR.buy_option`` / ``MMR.sell_option``.
Between the operator's words and the order the server receives there are two
steps, and a mistake in either trades something nobody asked for:

  * the QUESTION put to IB (which option is this?) - asked for the wrong
    right, strike, expiry or underlying, IB answers truthfully about another
    contract and the order is placed on it;
  * the ORDER handed to trader_service - a sale sent as a purchase, a hundred
    times the size, a limit dropped and replaced by "at market".

Until this file neither step was asserted anywhere: the suite passed with
``sell_option`` sending BUY, with the quantity multiplied by 100, with the
limit dropped, and with ``sell_option`` sending nothing at all and reporting
success.

What is stated, for ALL underlyings, expiry dates, strikes, rights, sizes and
price instructions - a price instruction being ONE of two: at market, or at a
limit. An order that states both is two instructions, and what becomes of it
is not stated here: it is the option twin of BUG-77 and the owner's decision
22 (refuse the pair, and at which layer), and what happens today is pinned by
name among the examples (tests/test_cli_options_dispatch.py and
tests/test_option_reply_envelope.py).

  1. IB is asked for the option that was named.
     It is asked about a contract of the SIZE the order is then sent on:
     asked about a mini - a tenth of the shares - IB answers truthfully about
     a mini, and the order goes out claiming the full size.
  2. Exactly one order reaches the server; its side is the method's, its
     size and price instruction are the caller's, its contract is the one IB
     answered with, it is never sized from an amount, and the caller is told
     what the server answered.
     Nothing rides on it that changes the price the caller gave: under the
     server's ``debug`` flag a limit of 1.00 reaches the broker as 1.10 (a
     sale) or 0.81 (a purchase), and is answered as a success.
     The contract is IB's answer in every field the server reads - identity,
     security type, currency, size and route: the server decides which checks
     an order meets, and what it is worth, from its contract.
  3. An order with no price instruction is refused before anything is asked
     or sent.
  4. When IB answers with more than one contract, nothing is ordered
     (xfail: BUG-72 - today the first row is ordered).
  5. When IB answers with something that is not the option asked for -
     another underlying, not an option, another multiplier or currency -
     nothing is ordered (xfail: BUG-72 - the answer is never compared with
     the request, and the contract sent claims a multiplier of 100 whatever
     IB said).

The server is a recording stand-in for the two RPCs involved; the SDK is the
real one. Recorded calls are read by the SERVER's parameter names, so the
statements do not depend on how the SDK spells a call.
"""
import datetime as dt

import pytest
from hypothesis import example, given, settings, strategies as st

from non_stock_harness import OptionDesk, definition, sdk_over
from trader.common.reactivex import SuccessFail

_SETTINGS = settings(max_examples=200, deadline=None)

SIDES = {'buy_option': 'BUY', 'sell_option': 'SELL'}

_symbols = st.sampled_from(['AAPL', 'SPY', 'BRK B', 'ES', 'X'])
_expiries = st.dates(min_value=dt.date(2026, 1, 1), max_value=dt.date(2035, 12, 31))
_strikes = st.integers(min_value=1, max_value=2_000_000).map(lambda cents: cents / 100)
_rights = st.sampled_from(['C', 'P', 'c', 'p'])
_quantities = st.one_of(st.integers(min_value=1, max_value=5_000),
                        st.floats(min_value=0.01, max_value=5_000, allow_nan=False, allow_infinity=False))
_limits = st.integers(min_value=1, max_value=500_000).map(lambda cents: cents / 100)
# (limit price, market flag): at market, or at a limit - the two instructions
# an order can carry. The pair that states both is left to the named pins
# among the examples (owner decision 22): a statement here that it is
# forwarded would go red against the implementation that refuses it.
_prices = st.one_of(st.tuples(st.none(), st.just(True)),
                    st.tuples(_limits, st.just(False)))
_con_ids = st.integers(min_value=1, max_value=2**31 - 1)


def _row(con_id, symbol='AAPL'):
    return definition(conId=con_id, symbol=symbol, secType='OPT', exchange='SMART', currency='USD',
                      multiplier='100')


@_SETTINGS
@given(method=st.sampled_from(sorted(SIDES)), symbol=_symbols, expiry=_expiries, strike=_strikes, right=_rights,
       quantity=_quantities, price=_prices, con_id=_con_ids)
def test_ib_is_asked_for_the_option_that_was_named(method, symbol, expiry, strike, right, quantity, price, con_id):
    limit, market = price
    desk = OptionDesk([_row(con_id, symbol)])
    getattr(sdk_over(desk), method)(symbol, expiry.isoformat(), strike, right, quantity,
                                    limit_price=limit, market=market)
    question, = desk.asked
    assert question.symbol == symbol
    assert question.secType == 'OPT'
    assert question.lastTradeDateOrContractMonth == expiry.strftime('%Y%m%d')
    assert question.strike == strike
    assert question.right == right.upper()
    assert question.currency and question.exchange, 'an unrouted, currency-less query is answered with every listing'
    order, = desk.orders
    assert not question.multiplier or float(question.multiplier) == float(order['contract'].multiplier), (
        'IB was asked about a contract of another size than the one the order is sent on')


@_SETTINGS
@given(method=st.sampled_from(sorted(SIDES)), symbol=_symbols, expiry=_expiries, strike=_strikes, right=_rights,
       quantity=_quantities, price=_prices, con_id=_con_ids)
def test_exactly_one_order_reaches_the_server_and_it_is_the_one_given(
        method, symbol, expiry, strike, right, quantity, price, con_id):
    limit, market = price
    answer = SuccessFail.success()
    desk = OptionDesk([_row(con_id, symbol)], reply=answer)

    told = getattr(sdk_over(desk), method)(symbol, expiry.isoformat(), strike, right, quantity,
                                           limit_price=limit, market=market)

    order, = desk.orders
    assert order['action'] == SIDES[method]
    assert order['quantity'] == quantity
    assert order['equity_amount'] is None, 'an option order is never sized from an amount'
    assert order['limit_price'] == limit
    assert order['market_order'] is market
    assert not order['stop_loss_percentage']
    assert not order['debug'], 'under the debug flag the server moves the limit price by ten percent'
    contract = order['contract']
    assert contract is not None and contract.conId == con_id
    assert (contract.lastTradeDateOrContractMonth, contract.strike, contract.right) == (
        expiry.strftime('%Y%m%d'), strike, right.upper())
    assert told is answer, 'the caller is told what the server answered, nothing else'


_venues = st.sampled_from(['SMART', 'CBOE', 'ISE', 'PHLX'])


@_SETTINGS
@given(method=st.sampled_from(sorted(SIDES)), symbol=_symbols, con_id=_con_ids, venue=_venues,
       listed_on=st.sampled_from(['', 'CBOE', 'AMEX']))
def test_the_contract_ordered_is_in_every_field_the_one_ib_answered_with(method, symbol, con_id, venue, listed_on):
    """The server judges an order by its CONTRACT, not by what the caller
    meant: the security type decides which checks apply (a currency pair
    skips the margin preview and the size cap), the multiplier what the
    order is worth, the currency how that converts, the exchange where it is
    sent. An option answered by IB is ordered as that option."""
    row = definition(conId=con_id, symbol=symbol, secType='OPT', exchange=venue, primaryExchange=listed_on,
                     currency='USD', multiplier='100')
    desk = OptionDesk([row])
    getattr(sdk_over(desk), method)(symbol, '2026-03-20', 250.0, 'C', 1, market=True)
    order, = desk.orders
    contract = order['contract']
    assert (contract.conId, contract.symbol, contract.secType, contract.currency) == (
        row.conId, row.symbol, row.secType, row.currency)
    assert (contract.exchange, contract.primaryExchange) == (row.exchange, row.primaryExchange)
    assert float(contract.multiplier) == float(row.multiplier)


@_SETTINGS
@given(method=st.sampled_from(sorted(SIDES)), symbol=_symbols, expiry=_expiries, strike=_strikes, right=_rights,
       quantity=_quantities)
def test_an_order_with_no_price_instruction_is_refused_before_anything_is_asked_or_sent(
        method, symbol, expiry, strike, right, quantity):
    desk = OptionDesk([_row(1, symbol)])
    with pytest.raises(ValueError):
        getattr(sdk_over(desk), method)(symbol, expiry.isoformat(), strike, right, quantity)
    assert desk.asked == [] and desk.orders == []


@pytest.mark.xfail(strict=True, reason='BUG-72: option resolution orders the first of several contracts IB '
                                       'returns instead of refusing the request')
@_SETTINGS
@example(method='buy_option', con_ids=[111, 222])
@example(method='sell_option', con_ids=[222, 111])
@given(method=st.sampled_from(sorted(SIDES)),
       con_ids=st.lists(_con_ids, min_size=2, max_size=6, unique=True))
def test_an_answer_with_more_than_one_contract_orders_none_of_them(method, con_ids):
    desk = OptionDesk([_row(con_id) for con_id in con_ids])
    try:
        getattr(sdk_over(desk), method)('AAPL', '2026-03-20', 250.0, 'C', 1, market=True)
    except ValueError:
        pass
    assert desk.orders == []


# What IB can answer that is not the option asked for, in the fields an
# answer carries today (a stored definition has no expiry, strike or right).
_OTHER_ANSWERS = st.sampled_from([
    dict(symbol='SPY'),                     # another underlying
    dict(secType='STK', multiplier=''),     # not an option at all
    dict(multiplier='10'),                  # a mini contract: a tenth of the size asked about
    dict(multiplier='1000'),
    dict(currency='CAD'),                   # the same ticker listed in another currency
])


@pytest.mark.xfail(strict=True, reason='BUG-72: the answer IB gives to an option query is not compared with '
                                       'the request - a definition for another underlying, security type, '
                                       'multiplier or currency is ordered as if it were the option named')
@_SETTINGS
@example(method='sell_option', other=dict(multiplier='1000'), con_id=4242)
@given(method=st.sampled_from(sorted(SIDES)), other=_OTHER_ANSWERS, con_id=_con_ids)
def test_an_answer_that_is_not_the_option_asked_for_is_not_ordered(method, other, con_id):
    fields = dict(conId=con_id, symbol='AAPL', secType='OPT', exchange='SMART', currency='USD', multiplier='100')
    fields.update(other)
    desk = OptionDesk([definition(**fields)])
    try:
        getattr(sdk_over(desk), method)('AAPL', '2026-03-20', 250.0, 'C', 1, market=True)
    except ValueError:
        pass
    assert desk.orders == []
