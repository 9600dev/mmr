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
        desk, _ = _ask(symbol=symbol, rows=[_row(symbol=symbol)])      # answered about what was asked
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


def _ordered(desk, method, *option_and_size, **price):
    """One order through `buy_option` / `sell_option`: (what the caller was answered, what it saw raised)."""
    try:
        return getattr(sdk_over(desk), method)(*option_and_size, **price), None
    except Exception as raised:
        return None, raised


@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
def test_an_order_for_an_option_ib_does_not_know_is_that_refusal_and_nothing_is_ordered(method):
    """The test above asks the resolution by itself. Through the two methods that ORDER, the refusal
    is what the caller sees - raised, whole, with nothing after it - and nothing was handed over. With
    the resolution inside the `try` a fix of BUG-73 puts around the order call, the caller was given an
    answer instead: 'UNKNOWN: ...: Could not resolve option contract: ...; reconcile before retrying'
    - the order may be at the broker - for an order that never left. (Statement 6 of
    tests/invariants/test_option_order_arguments.py says it for any option.)"""
    desk = OptionDesk([])
    told, seen = _ordered(desk, method, 'SPY', '2026-06-19', 520.5, 'P', 7, limit_price=1.15)
    assert told is None, f'nothing was handed over and the caller is given an answer: {told.error!r}'
    assert (type(seen), str(seen)) == (ValueError, 'Could not resolve option contract: SPY 2026-06-19 520.5 P'), (
        f'IB knows no such option and the caller sees {seen!r}')
    assert len(desk.asked) == 1 and desk.orders == []


@pytest.mark.parametrize('method', ['buy_option', 'sell_option'])
@pytest.mark.parametrize('unanswered', [TimeoutError('RPC resolve_contract timed out after 10.0s; outcome UNKNOWN'),
                                        ConnectionError('RPC resolve_contract: no route before send deadline')],
                         ids=['timeout', 'no route'])
def test_an_order_whose_question_ib_does_not_answer_is_that_error_and_nothing_is_ordered(unanswered, method):
    """The question was put and not answered: nothing was handed over, so there is no order whose
    outcome could be unknown. The caller sees the error the question raised - its type and its
    words - and is not answered UNKNOWN in its place, whatever the error is: a timeout here is not
    the timeout of an order."""

    class _NoAnswer(OptionDesk):
        def resolve_contract(self, contract):
            super().resolve_contract(contract)
            raise unanswered

    desk = _NoAnswer([])
    told, seen = _ordered(desk, method, 'BRK B', '2027-01-15', 7.5, 'C', 500, market=True)
    assert told is None, f'nothing was handed over and the caller is given an answer: {told.error!r}'
    assert (type(seen), str(seen)) == (type(unanswered), str(unanswered)), (
        f'the question raised {unanswered!r} and the caller sees {seen!r}')
    assert len(desk.asked) == 1 and desk.orders == []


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
