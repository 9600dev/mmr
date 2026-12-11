"""What the SDK asks IB when it is told to trade an option, and which answer it takes.

``MMR.buy_option`` / ``sell_option`` name a contract by underlying, expiry,
strike and right; ``_resolve_option_contract`` turns that into a question for
IB's contract details and builds the order's contract from the answer. Until
this file the question was read by no test: asking for a call when a put was
named, another strike, a contract MONTH, a stock, or another underlying all
passed, because the one existing test inspects the contract that comes BACK,
whose strike, right and expiry are the caller's own arguments echoed.

The server here is a recording stand-in for trader_service's two RPCs
(``resolve_contract``, ``place_order_simple``); the SDK is the real one.

Defects pinned here as strict xfails (they assert the CORRECT behaviour):
BUG-72 - the first of several contracts IB returns is ordered, and a text
that is not a date is passed on to IB as an expiry.
"""
import pytest

from non_stock_harness import OptionDesk, definition, sdk_over


def _row(con_id=999, **fields):
    base = dict(conId=con_id, symbol='AAPL', secType='OPT', exchange='SMART', currency='USD', multiplier='100')
    base.update(fields)
    return definition(**base)


def _ask(right='C', strike=250.0, expiration='2026-03-20', symbol='AAPL', rows=None):
    desk = OptionDesk(rows if rows is not None else [_row()])
    contract = sdk_over(desk)._resolve_option_contract(symbol, expiration, strike, right)
    return desk, contract


# --------------------------------------------------------------------------
# The question
# --------------------------------------------------------------------------

@pytest.mark.parametrize('right', ['C', 'P'])
@pytest.mark.parametrize('strike', [250.0, 7.5, 5125.0])
@pytest.mark.parametrize('expiration, as_ib_reads_it', [('2026-03-20', '20260320'), ('2027-01-15', '20270115')])
def test_ib_is_asked_for_the_option_that_was_named(right, strike, expiration, as_ib_reads_it):
    desk, _ = _ask(right=right, strike=strike, expiration=expiration)
    question, = desk.asked                                  # asked once, and only once
    assert question.symbol == 'AAPL'
    assert question.secType == 'OPT'
    assert question.lastTradeDateOrContractMonth == as_ib_reads_it      # the DAY, not the month
    assert question.strike == strike
    assert question.right == right
    # An option query with no currency and no route is answered with every
    # listing of that strike on every exchange.
    assert question.currency == 'USD'
    assert question.exchange == 'SMART'
    # ... and one with another multiplier is a question about another contract:
    # '10' is the mini, a tenth of the shares, and IB answers truthfully about it.
    assert question.multiplier == '100'


def test_the_question_names_the_underlying_that_was_asked_for():
    for symbol in ('AAPL', 'SPY', 'BRK B'):
        desk, _ = _ask(symbol=symbol)
        assert [question.symbol for question in desk.asked] == [symbol]


def test_a_lower_case_right_is_asked_as_the_same_right():
    desk, contract = _ask(right='p')
    assert desk.asked[0].right == 'P'
    assert contract.right == 'P'


def test_a_put_is_never_asked_for_as_a_call_nor_a_call_as_a_put():
    put, _ = _ask(right='P')
    call, _ = _ask(right='C')
    assert (put.asked[0].right, call.asked[0].right) == ('P', 'C')


# --------------------------------------------------------------------------
# The answer
# --------------------------------------------------------------------------

@pytest.mark.parametrize('right', ['C', 'P'])
def test_the_contract_to_order_is_the_one_ib_answered_with(right):
    row = _row(con_id=4242, exchange='CBOE', primaryExchange='CBOE', currency='USD')
    _, contract = _ask(right=right, strike=7.5, expiration='2027-01-15', rows=[row])
    # identity and route: IB's
    assert contract.conId == 4242
    assert (contract.symbol, contract.secType, contract.exchange, contract.currency) == ('AAPL', 'OPT', 'CBOE', 'USD')
    # the terms: the ones that were named
    assert (contract.lastTradeDateOrContractMonth, contract.strike, contract.right) == ('20270115', 7.5, right)
    # the size: the one that was asked about, which is the one IB answered with
    assert contract.multiplier == row.multiplier == '100'


def test_the_currency_of_the_contract_is_the_listing_s_not_a_constant():
    for currency in ('USD', 'CAD'):
        _, contract = _ask(rows=[_row(currency=currency)])
        assert contract.currency == currency


@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
def test_the_size_of_contract_asked_about_is_the_size_of_contract_ordered(method):
    desk = OptionDesk([_row()])
    getattr(sdk_over(desk), method)('AAPL', '2026-03-20', 250.0, 'C', 3, limit_price=2.5)
    question, = desk.asked
    order, = desk.orders
    assert question.multiplier == order['contract'].multiplier == '100'


def test_no_answer_is_a_refusal_naming_the_option():
    with pytest.raises(ValueError, match='Could not resolve option contract: AAPL 2026-03-20 250.0 C'):
        _ask(rows=[])


@pytest.mark.parametrize('order', [(111, 222, 333), (333, 222, 111), (222, 333, 111)])
def test_several_answers_never_resolve_to_a_later_row(order):
    """Which of several contracts is taken is BUG-72 (below). What is true
    today and stays true once it is fixed: the contract ordered is the first
    IB listed, or nothing is ordered at all - never a later row."""
    rows = [_row(con_id=con_id) for con_id in order]
    try:
        _, contract = _ask(rows=rows)
    except ValueError:
        return
    assert contract.conId == order[0]


@pytest.mark.xfail(strict=True, reason='BUG-72: option resolution orders the first of several contracts IB '
                                       'returns instead of refusing the request')
@pytest.mark.parametrize('order', [(111, 222), (222, 111)])
def test_more_than_one_distinct_contract_is_refused(order):
    """A contract MONTH (or an index option's two trading classes on one
    date) is answered with several contracts. Which one the operator meant is
    not IB's row order to decide."""
    rows = [_row(con_id=con_id) for con_id in order]
    desk = OptionDesk(rows)
    with pytest.raises(ValueError):
        sdk_over(desk).buy_option('AAPL', '2026-03-20', 250.0, 'C', 1, market=True)
    assert desk.orders == []


def test_venue_copies_of_one_contract_are_one_contract():
    """Not ambiguity: the same conId listed on two venues is one option."""
    rows = [_row(con_id=777, exchange='CBOE'), _row(con_id=777, exchange='SMART')]
    _, contract = _ask(rows=rows)
    assert contract.conId == 777


@pytest.mark.xfail(strict=True, reason='BUG-72: a text that is not a date is passed to IB as an expiry '
                                       '(a contract month is answered with every expiry of the month)')
@pytest.mark.parametrize('text', ['2026-03', '202603', 'foobar', '2026-13-45', ''])
def test_an_expiry_that_is_not_a_date_is_refused(text):
    desk = OptionDesk([_row()])
    with pytest.raises(ValueError):
        sdk_over(desk).buy_option('AAPL', text, 250.0, 'C', 1, market=True)
    assert desk.orders == []
