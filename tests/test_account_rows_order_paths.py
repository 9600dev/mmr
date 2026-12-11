"""An account row that carries no number is unreadable — on both order paths.

IB sends the account's NetLiquidation as TEXT, and IBKR has shipped its unset
sentinels in that row (ib_async's own ``AccountValue.decimalValue`` exists
because of "a fake 1.8e308 / 2.1B NetLiquidation"). ``float()`` reads every one
of them as a balance, and against an account worth 1.8e308 or 2.1 billion the
concentration and leverage checks pass for an order of any size (BUG-17).

The reader is ``trader.common.ib_compat.account_money`` (its own tests:
tests/test_ib_compat.py). These tests follow a row through the real
``Trader.gather_risk_inputs`` to the broker, entered at the RPC handler, once
per order path, on the review harness (real Trader, real RiskGate, real
splitter, real chokepoint and audit writer; the broker acknowledges and never
fills). The account is CAD, the instrument USD at 1.42, and a second account's
rows are always present.

What is asserted:

  * an order that OPENS exposure is refused, and the refusal names
    NetLiquidation — also with ``min_margin_cushion: 0``, where nothing
    refused it before;
  * an order that only REDUCES a position is placed whole, in the very states
    that refuse the open: a close, a partial close, a cover, an option, a
    protective stop, a close beside its own working stop, the reduction half of
    a flip, an emergency close, a resize trim, an executor's close, with market
    data dark. An exit never reads the row at all;
  * a currency conversion (CASH) is unaffected;
  * a row that IS a number stays one: the sentinels' neighbours, and the
    sentinels written any other way;
  * the one kind of row ``float()`` read that the reader does not - a zero
    written with an exponent no ``Decimal`` can hold - changes nothing an
    order can tell: the open is refused in the words a row of '0' gets, the
    exit is placed.

HARM, one way: an opening order sized against an account value that was never
set. The other way: an exit that does not go out because an account row is
unreadable.
"""

from __future__ import annotations

import asyncio
import logging
import re
from unittest.mock import AsyncMock

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import Forex

from gate_harness import (PATHS, audit, audit_call, gate_trader, place, shut_down, submissions,
                          use_real_account_reader)
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskLimits

NET_LIQUIDATION = 250_000.0

# NetLiquidation rows that carry no number, each of which float() reads as one
# (the last as an infinity): IBKR's unset sentinels as they are spelled in this
# row, the unset double written other ways, and 1e300 and beyond.
NO_NUMBER = {
    'unset-double': '1.7976931348623157E308',
    'unset-double-as-python-prints-it': '1.7976931348623157e+308',
    'unset-double-lowercase': '1.7976931348623157e308',
    'unset-double-with-a-plus': '1.7976931348623157E+308',
    'minus-unset-double': '-1.7976931348623157E308',
    'unset-integer': '2147483647',
    'unset-long': '9223372036854775807',
    'most-negative-long': '-9223372036854775808',
    '1e300': '1e300',
    'minus-1e300': '-1e300',
    '1E400': '1E400',
}
# The three the heavier tests run under: one sentinel of each kind and the bound.
KEY_TEXTS = [NO_NUMBER['unset-double'], NO_NUMBER['unset-integer'], NO_NUMBER['1e300']]


def _no_number(pool=None):
    pool = NO_NUMBER if pool is None else {label: text for label, text in NO_NUMBER.items() if text in pool}
    return pytest.mark.parametrize('text', list(pool.values()), ids=list(pool))


def _trader(durable_dir=None, **options):
    """A harness trader whose NetLiquidation is parsed by production code."""
    trader, books = gate_trader(net_liquidation=NET_LIQUIDATION, durable_dir=durable_dir, **options)
    use_real_account_reader(trader)
    return trader, books


def _count_net_liquidation_reads(trader) -> list:
    """Every call of the real ``gather_risk_inputs`` from here on."""
    calls: list = []
    real = type(trader).gather_risk_inputs.__get__(trader)

    def counted():
        calls.append(1)
        return real()

    trader.gather_risk_inputs = counted
    return calls


def _sent(trader) -> list:
    """What reached the broker, in order: (conId, action, quantity, order
    type, limit, stop, status now)."""
    rows = []
    for trade in trader.placed:
        order = trade.order
        rows.append((int(trade.contract.conId), str(order.action), float(order.totalQuantity), str(order.orderType),
                     None if order.lmtPrice is None else float(order.lmtPrice),
                     None if order.auxPrice is None else float(order.auxPrice),
                     str(trade.orderStatus.status)))
    return rows


# --------------------------------------------------------------------------
# The reader
# --------------------------------------------------------------------------

@_no_number()
def test_a_net_liquidation_row_with_no_number_is_not_evaluable_and_the_log_quotes_it(text, caplog):
    assert abs(float(text)) > 2e9, 'float(), the reader this row had, believed it'
    trader, books = _trader()
    books.net_liquidation_text = text
    with caplog.at_level(logging.WARNING):
        inputs = trader.gather_risk_inputs()
    shut_down(trader)
    assert inputs.portfolio_value_evaluable is False
    assert inputs.portfolio_value == 0.0
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert any('NetLiquidation' in line and repr(text) in line for line in warnings), warnings


def _the_account_feed_raises(trader) -> None:
    def feed():
        raise ConnectionError('account feed unavailable')

    trader.client.ib.accountValues = feed


def test_an_account_feed_that_raises_is_not_evaluable_and_the_log_says_why(caplog):
    """The other way NetLiquidation cannot be read, as before: the feed itself
    fails. (A row of text used to end in the same handler, by way of
    ``float()`` raising; it is told apart now, and this is what is left.)"""
    trader, _ = _trader()
    _the_account_feed_raises(trader)
    with caplog.at_level(logging.WARNING):
        inputs = trader.gather_risk_inputs()
    shut_down(trader)
    assert inputs.portfolio_value_evaluable is False
    assert inputs.portfolio_value == 0.0
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert any('could not read NetLiquidation' in line and 'account feed unavailable' in line
               for line in warnings), warnings


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_open_is_refused_naming_net_liquidation_when_the_account_feed_raises(path):
    trader, _ = _trader()
    _the_account_feed_raises(trader)
    result = await place(trader, path, audit(), 'BUY', 100, limit=10.0)
    shut_down(trader)
    assert not result.is_success()
    assert _sent(trader) == [] and submissions(trader.event_store.events) == []
    assert 'netliquidation' in (result.error or '').lower(), result.error


@pytest.mark.parametrize('text', [
    '2147483646', '2147483648', '2147483647.00', '2147483647.0', ' 2147483647', '+2147483647',
    '9223372036854775806', '9223372036854775807.0', '250000', '250000.00', '2.5e5', '1020304.05', '9.99e299',
])
def test_a_net_liquidation_row_that_is_a_number_stays_evaluable(text):
    """The sentinels' neighbours, the sentinels written any other way, and
    ordinary balances: each is the number ``float()`` reads."""
    trader, books = _trader()
    books.net_liquidation_text = text
    inputs = trader.gather_risk_inputs()
    shut_down(trader)
    assert inputs.portfolio_value_evaluable is True
    assert inputs.portfolio_value == float(text)


@pytest.mark.parametrize('text, value', [('0', 0.0), ('0.00', 0.0), ('-5000', -5000.0), ('-0.01', -0.01)])
def test_zero_and_a_negative_net_liquidation_stay_numbers(text, value):
    """They are read, not "unreadable": the leverage and concentration checks
    refuse an open on them by themselves (tests/test_gate_inputs_order_path.py)."""
    trader, books = _trader()
    books.net_liquidation_text = text
    inputs = trader.gather_risk_inputs()
    shut_down(trader)
    assert inputs.portfolio_value_evaluable is True and inputs.portfolio_value == value


@pytest.mark.parametrize('first, second, evaluable', [
    ('1.7976931348623157E308', '250000', False),
    ('2147483647', '250000', False),
    ('250000', '2147483647', True),
    # two rows that are both numbers: the first is the value, be it the
    # smaller or the larger
    ('250000', '900000', True),
    ('900000', '250000', True),
])
def test_the_first_net_liquidation_row_of_the_account_decides(first, second, evaluable, caplog):
    """The reader stops at the first row of the pinned account, as it always
    did: a row with no number is not skipped in favour of a later one, and a
    row with a number is not replaced by a later one. The second row is never
    looked at."""
    from types import SimpleNamespace
    trader, _ = _trader()
    account = trader.ib_account
    trader.client.ib.accountValues = lambda: [
        SimpleNamespace(account=account, tag='NetLiquidation', currency='CAD', value=first),
        SimpleNamespace(account=account, tag='NetLiquidation', currency='CAD', value=second)]
    with caplog.at_level(logging.WARNING):
        inputs = trader.gather_risk_inputs()
    shut_down(trader)
    assert inputs.portfolio_value_evaluable is evaluable
    assert inputs.portfolio_value == (float(first) if evaluable else 0.0)
    unreadable = [record.getMessage() for record in caplog.records
                  if record.levelno == logging.WARNING and 'could not read NetLiquidation' in record.getMessage()]
    if evaluable:
        assert unreadable == [], 'the row after the first was read'
    else:
        assert len(unreadable) == 1 and repr(first) in unreadable[0], unreadable


def test_three_rows_of_the_account_and_the_first_is_the_value():
    """... also when rows of another account, a BASE row and another tag
    stand before it and between them."""
    from types import SimpleNamespace
    trader, _ = _trader()
    account = trader.ib_account

    def row(owner, value, tag='NetLiquidation', currency='CAD'):
        return SimpleNamespace(account=owner, tag=tag, currency=currency, value=value)

    trader.client.ib.accountValues = lambda: [
        row('U_ANOTHER', '111111'), row(account, '700000', currency='BASE'), row(account, '5', tag='BuyingPower'),
        row(account, '250000'), row('U_ANOTHER', '222222'), row(account, '900000'), row(account, '400000')]
    inputs = trader.gather_risk_inputs()
    shut_down(trader)
    assert account != 'U_ANOTHER'
    assert inputs.portfolio_value_evaluable is True
    assert inputs.portfolio_value == 250000.0


# --------------------------------------------------------------------------
# A zero written with an exponent no Decimal can hold
# --------------------------------------------------------------------------
#
# The one kind of row float() read, below the bound and not a sentinel, that
# the reader does not: it asks the library first, and the library's Decimal
# cannot hold an exponent past 999999999999999999 (or below
# -1999999999999999997). float() made a zero of each of these, so the account
# was "worth nothing" and is now "could not be read". Nothing an order can
# tell apart: the opening order is refused in the same words, and an exit
# never reads the row.
A_ZERO_FAR_OUT = ['0e1000000000000000000', '-0e+99999999999999999999', '-6E-78049024703215312753',
                  '250000e-1999999999999999998']


@pytest.mark.parametrize('text', A_ZERO_FAR_OUT)
def test_a_zero_with_an_exponent_no_decimal_can_hold_is_not_evaluable_and_the_log_quotes_it(text, caplog):
    assert float(text) == 0.0, 'float(), the reader this row had, read a zero'
    trader, books = _trader()
    books.net_liquidation_text = text
    with caplog.at_level(logging.WARNING):
        inputs = trader.gather_risk_inputs()
    shut_down(trader)
    assert inputs.portfolio_value_evaluable is False
    assert inputs.portfolio_value == 0.0
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert any('NetLiquidation' in line and repr(text) in line for line in warnings), warnings


@pytest.mark.parametrize('text', ['0e999999999999999999', '0e-1999999999999999997', '250000e-1999999999999999997'])
def test_a_zero_at_the_last_exponent_a_decimal_can_hold_stays_the_number_zero(text):
    trader, books = _trader()
    books.net_liquidation_text = text
    inputs = trader.gather_risk_inputs()
    shut_down(trader)
    assert inputs.portfolio_value_evaluable is True and inputs.portfolio_value == 0.0


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('cushion', [0.10, 0.0], ids=['default-cushion', 'cushion-0'])
@pytest.mark.parametrize('text', A_ZERO_FAR_OUT)
async def test_an_open_on_such_a_row_is_refused_in_the_words_a_row_of_zero_gets(path, cushion, text):
    """BUY 100 at 10.00 under the row, and under '0' - what float() made of
    it: refused both times, nothing sent, nothing charged to the audit trail,
    and the same reply word for word."""
    replies = []
    for row in (text, '0'):
        trader, books = _trader(limits=RiskLimits(min_margin_cushion=cushion))
        books.net_liquidation_text = row
        trader.check_order_margin = AsyncMock(return_value={
            'initMarginAfter': 2_500.0, 'equityWithLoanAfter': NET_LIQUIDATION})
        result = await place(trader, path, audit(), 'BUY', 100, limit=10.0)
        shut_down(trader)
        assert not result.is_success()
        assert _sent(trader) == [] and submissions(trader.event_store.events) == []
        replies.append(result.error or '')
    assert replies[0] == replies[1]
    assert 'netliquidation' in replies[0].lower(), replies[0]


def _without_its_intent_id(reply: str) -> str:
    """A reply with the id of its order's intent taken out: 32 hex digits, new
    for every order a durable trader claims."""
    return re.sub(r'[0-9a-f]{32}', '<intent>', reply)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('text', A_ZERO_FAR_OUT)
async def test_under_a_durable_intent_such_a_row_refuses_the_open_as_a_row_of_zero_does(tmp_path, path, text):
    """The branch production takes: one trader, one journal, an intent claimed
    per order. The row is such a zero, then '0', then a balance. The first two
    refuse the open in the same words (the intent's id aside) and send
    nothing; under the balance the same order is placed."""
    trader, books = _trader(durable_dir=tmp_path)
    replies = []
    for row in (text, '0'):
        books.net_liquidation_text = row
        refused = await place(trader, path, audit(), 'BUY', 100, limit=10.0)
        assert not refused.is_success()
        assert _sent(trader) == [] and submissions(trader.event_store.events) == []
        replies.append(_without_its_intent_id(refused.error or ''))
    assert replies[0] == replies[1], replies
    assert 'netliquidation' in replies[0].lower(), replies[0]

    books.net_liquidation_text = '250000.00'
    accepted = await place(trader, path, audit(), 'BUY', 100, limit=10.0)
    shut_down(trader)
    assert accepted.is_success(), accepted.error
    assert [row[:5] for row in _sent(trader)] == [(100, 'BUY', 100.0, 'LMT', 10.0)]


# --------------------------------------------------------------------------
# An opening order is refused, naming the row
# --------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('cushion', [0.10, 0.0], ids=['default-cushion', 'cushion-0'])
@_no_number()
async def test_an_open_is_refused_naming_net_liquidation(path, cushion, text):
    """BUY 100 at 10.00 USD is 1,420 CAD, 0.57% of what the account is really
    worth, with a margin preview no limit objects to: only the unreadable row
    stands in the way. With the cushion at 0 the same order was PLACED when
    the row read as 1.8e308."""
    trader, books = _trader(limits=RiskLimits(min_margin_cushion=cushion))
    books.net_liquidation_text = text
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': 2_500.0, 'equityWithLoanAfter': NET_LIQUIDATION})
    result = await place(trader, path, audit(), 'BUY', 100, limit=10.0)
    shut_down(trader)
    assert not result.is_success()
    assert _sent(trader) == []
    assert submissions(trader.event_store.events) == [], 'a refused open is not charged to the audit trail'
    assert 'netliquidation' in (result.error or '').lower(), result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@_no_number(KEY_TEXTS)
async def test_under_a_durable_intent_the_open_is_refused_and_a_readable_row_places_it(tmp_path, path, text):
    """The branch production takes (an intent claimed per order in a real
    journal). The second half is the control: the same order on the same
    trader is placed once the row carries a number."""
    trader, books = _trader(durable_dir=tmp_path)
    books.net_liquidation_text = text
    refused = await place(trader, path, audit(), 'BUY', 100, limit=10.0)
    assert not refused.is_success() and 'netliquidation' in refused.error.lower()
    assert _sent(trader) == [] and submissions(trader.event_store.events) == []

    books.net_liquidation_text = '250000.00'
    accepted = await place(trader, path, audit(), 'BUY', 100, limit=10.0)
    shut_down(trader)
    assert accepted.is_success(), accepted.error
    assert [row[:5] for row in _sent(trader)] == [(100, 'BUY', 100.0, 'LMT', 10.0)]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('text', ['2147483646', '2147483647.00', ' 2147483647'])
async def test_an_open_is_placed_on_a_balance_that_only_resembles_the_unset_integer(path, text):
    """The other side of "by exact spelling": an account that really is worth
    2,147,483,646 — or 2,147,483,647 written with its cents — trades."""
    trader, books = _trader()
    books.net_liquidation_text = text
    balance = float(text)
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': 0.01 * balance, 'equityWithLoanAfter': balance})
    result = await place(trader, path, audit(), 'BUY', 100, limit=10.0)
    shut_down(trader)
    assert result.is_success(), result.error
    assert [row[:5] for row in _sent(trader)] == [(100, 'BUY', 100.0, 'LMT', 10.0)]


# --------------------------------------------------------------------------
# An exit is placed whole, in the states that refuse the open
# --------------------------------------------------------------------------

# name -> (instrument, position held, action, quantity, limit or None for a market order)
EXITS = {
    'close': (audit, 500, 'SELL', 500, None),
    'partial-close-limit': (audit, 500, 'SELL', 200, 10.0),
    'cover-a-short': (audit, -300, 'BUY', 300, None),
    'partial-cover-limit': (audit, -300, 'BUY', 120, 10.05),
    'option-close-limit': (audit_call, 3, 'SELL', 3, 5.0),
}


def _an_exit_is_placed_whole(trader, books, path, name) -> None:
    instrument, held, action, quantity, limit = EXITS[name]
    if instrument is audit_call:
        books.quote(audit_call(), bid=4.90, ask=5.10, last=5.00)
    books.hold(instrument(), held)
    reads = _count_net_liquidation_reads(trader)
    result = asyncio.run(place(trader, path, instrument(), action, quantity, limit=limit))
    assert result.is_success(), result.error
    assert _sent(trader) == [(int(instrument().conId), action, float(quantity), 'MKT' if limit is None else 'LMT',
                              limit, None, 'Submitted')]
    row, = submissions(trader.event_store.events)
    assert row.metadata['exit_class'] is True
    assert reads == [], 'an exit does not read NetLiquidation'
    assert trader.check_order_margin.await_count == 0, 'an exit is not previewed for margin'


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('name', list(EXITS))
@_no_number()
def test_an_exit_is_placed_whole_whatever_the_net_liquidation_row_carries(path, name, text):
    trader, books = _trader()
    books.net_liquidation_text = text
    try:
        _an_exit_is_placed_whole(trader, books, path, name)
    finally:
        shut_down(trader)


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('name', list(EXITS))
@pytest.mark.parametrize('text', A_ZERO_FAR_OUT)
def test_an_exit_is_placed_whole_on_a_zero_with_an_exponent_no_decimal_can_hold(path, name, text):
    trader, books = _trader()
    books.net_liquidation_text = text
    try:
        _an_exit_is_placed_whole(trader, books, path, name)
    finally:
        shut_down(trader)


_any_row_text = st.one_of(
    st.sampled_from(list(NO_NUMBER.values()) + A_ZERO_FAR_OUT
                    + ['', ' ', 'garbage', 'nan', 'inf', '-inf', '0', '-5000', '250000']),
    st.text(max_size=12),
    st.floats(allow_nan=True, allow_infinity=True).map(repr),
    st.integers(-2 ** 64, 2 ** 64).map(str))


@settings(max_examples=80, deadline=None, suppress_health_check=list(HealthCheck))
@given(path=st.sampled_from(PATHS), name=st.sampled_from(sorted(EXITS)), text=_any_row_text)
def test_an_exit_is_placed_whole_whatever_text_the_net_liquidation_row_holds(path, name, text):
    """For ALL texts the row can hold — numbers, sentinels, NaN, garbage,
    nothing: an order that only reduces a position reaches the broker whole,
    on either path."""
    trader, books = _trader()
    books.net_liquidation_text = text
    try:
        _an_exit_is_placed_whole(trader, books, path, name)
    finally:
        shut_down(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@_no_number()
async def test_the_reduction_of_a_flip_is_placed_and_its_opening_remainder_refused(path, text):
    """SELL 150 against 100 held is two orders: the 100 that close are placed,
    the 50 that would open a short are refused for the unreadable row — and
    the reply says both."""
    trader, books = _trader()
    books.hold(audit(), 100)
    books.net_liquidation_text = text
    result = await place(trader, path, audit(), 'SELL', 150)
    shut_down(trader)
    assert _sent(trader) == [(100, 'SELL', 100.0, 'MKT', None, None, 'Submitted')]
    assert 'PARTIAL' in result.error and 'netliquidation' in result.error.lower(), result.error
    rows = submissions(trader.event_store.events)
    assert [(row.quantity, row.metadata['exit_class']) for row in rows] == [(100.0, True)]


# The other exits, on the branch production takes (a durable intent per order,
# the broker's working set is what was placed). Each returns what must have
# reached the broker.

async def _a_protective_stop(trader, books, api):
    books.hold(audit(), 100)
    result = await api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=7.0)
    assert result.is_success(), result.error
    return [(100, 'SELL', 100.0, 'STP', None, 7.0, 'Submitted')]


async def _a_stop_for_a_short(trader, books, api):
    books.hold(audit(), -100)
    result = await api.place_standalone_order(audit(), 'BUY', 100, 'STP', aux_price=13.0)
    assert result.is_success(), result.error
    return [(100, 'BUY', 100.0, 'STP', None, 13.0, 'Submitted')]


async def _a_close_beside_its_own_working_stop(trader, books, api):
    books.hold(audit(), 100)
    stop = await api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=7.0)
    close = await place(trader, 'direct', audit(), 'SELL', 100)
    assert stop.is_success() and close.is_success(), (stop.error, close.error)
    assert trader.client.ib.cancelOrder.call_count == 1, 'the stop, and only the stop, is cancelled to make room'
    return [(100, 'SELL', 100.0, 'STP', None, 7.0, 'Cancelled'), (100, 'SELL', 100.0, 'MKT', None, None, 'Submitted')]


async def _an_emergency_close(trader, books, api):
    books.hold(audit(), 100)
    result = await api.emergency_close_position(100, 100.0, 'orb_alpha', 'emergency:orb_alpha:100:1')
    assert result.is_success(), result.error
    return [(100, 'SELL', 100.0, 'MKT', None, None, 'Submitted')]


async def _a_resize_trim(trader, books, api):
    books.hold(audit(), 100)
    result = await api.resize_position(audit(), 60.0)
    assert result.is_success(), result.error
    return [(100, 'SELL', 40.0, 'MKT', None, None, 'Submitted')]


async def _an_executors_close_with_approval_required(trader, books, api):
    """What ``MMR.approve`` sends for a strategy's close, in the deployed
    configuration (``require_proposal_approval: true``): the strategy's name,
    its intent, and no proposal an exit would need."""
    books.hold(audit(), 100)
    trader.require_proposal_approval = True
    result = await api.place_expressive_order(
        audit(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb_alpha',
        client_intent_id='close:orb_alpha:100:7')
    assert result.is_success(), result.error
    return [(100, 'SELL', 100.0, 'MKT', None, None, 'Submitted')]


async def _a_direct_close_with_approval_required(trader, books, api):
    books.hold(audit(), 100)
    trader.require_proposal_approval = True
    result = await place(trader, 'direct', audit(), 'SELL', 100)
    assert result.is_success(), result.error
    return [(100, 'SELL', 100.0, 'MKT', None, None, 'Submitted')]


async def _a_close_with_market_data_dark(trader, books, api):
    books.hold(audit(), 100)
    books.no_quote(audit())
    result = await place(trader, 'direct', audit(), 'SELL', 100)
    assert result.is_success(), result.error
    return [(100, 'SELL', 100.0, 'MKT', None, None, 'Submitted')]


OTHER_EXITS = [_a_protective_stop, _a_stop_for_a_short, _a_close_beside_its_own_working_stop, _an_emergency_close,
               _a_resize_trim, _an_executors_close_with_approval_required, _a_direct_close_with_approval_required,
               _a_close_with_market_data_dark]


def _net_liquidation(text):
    def apply(trader, books):
        books.net_liquidation_text = text
    return apply


# The account-row states the exits below are run under: name -> what is done to the books.
ACCOUNT_ROW_STATES = {f'NetLiquidation={label}': _net_liquidation(NO_NUMBER[label])
                      for label in ('unset-double', 'unset-integer', 'unset-long', '1e300')}
# ... and under a zero written with an exponent no Decimal can hold: what
# float() read as 0.0 and the reader calls unreadable.
ACCOUNT_ROW_STATES.update({f'NetLiquidation={text}': _net_liquidation(text)
                           for text in ('0e1000000000000000000', '-6E-78049024703215312753')})


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_order', OTHER_EXITS, ids=lambda function: function.__name__.strip('_'))
@pytest.mark.parametrize('state', list(ACCOUNT_ROW_STATES))
async def test_every_other_kind_of_exit_is_placed_under_a_durable_intent(tmp_path, exit_order, state):
    trader, books = _trader(durable_dir=tmp_path)
    ACCOUNT_ROW_STATES[state](trader, books)
    reads = _count_net_liquidation_reads(trader)
    try:
        expected = await exit_order(trader, books, TraderServiceApi(trader))
    finally:
        shut_down(trader)
    assert _sent(trader) == expected
    rows = submissions(trader.event_store.events)
    assert len(rows) == len(expected) and all(row.metadata['exit_class'] is True for row in rows)
    assert reads == [], 'an exit does not read NetLiquidation'
    assert trader.check_order_margin.await_count == 0


# --------------------------------------------------------------------------
# A currency conversion is unaffected
# --------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@_no_number()
async def test_a_forex_open_is_placed_whatever_the_net_liquidation_row_carries(path, text):
    """A CASH order is exempt from the margin preview and from concentration,
    the two checks NetLiquidation feeds: it is placed as it always was."""
    eurusd = Forex('EURUSD', conId=12087792)
    trader, books = _trader()
    books.quote(eurusd, bid=1.08, ask=1.10)
    books.net_liquidation_text = text
    result = await place(trader, path, eurusd, 'BUY', 20_000)
    shut_down(trader)
    assert result.is_success(), result.error
    assert _sent(trader) == [(12087792, 'BUY', 20_000.0, 'MKT', None, None, 'Submitted')]
