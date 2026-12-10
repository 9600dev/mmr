"""What the risk gate is TOLD, followed through both order paths to the broker.

The gate's arithmetic is unit-tested to its boundaries. What was not tested is
whether an order path acts on it: in 3,594 tests ``check_leverage`` reached
through ``margin_checks`` never returned a refusal, a ``fail`` verdict could be
handed back as an approval, and each ``isfinite`` guard on an account value
could be deleted. An account value is a string on the wire; the tests here
feed the strings.

Everything runs on the review harness (real Trader, real RiskGate, real
chokepoint; the broker acknowledges and never fills), entered at the RPC
handler, once per order path. The account is CAD, the instrument USD at 1.42,
bid != ask != last, and a second account's rows are always present.

HARM: an opening order reaches the broker although an input the gate needed
was unreadable, non-finite or in breach.
"""

from __future__ import annotations

import asyncio
import itertools
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import Contract, Forex, Future

from gate_harness import (OTHER_ACCOUNT, PATHS, audit, audit_call, gate_trader, place, placed,
                          shut_down, submissions, use_real_account_reader)
from trader.trading.risk_gate import RiskInputs, RiskLimits

NAN = float('nan')
INF = float('inf')
SENTINEL = sys.float_info.max                      # ib_async's UNSET_DOUBLE
SENTINEL_TEXT = '1.7976931348623157E308'           # the same value as IB writes it

NET_LIQUIDATION = 250_000.0


async def _open(trader, path, quantity=100, limit=10.0):
    return await place(trader, path, audit(), 'BUY', quantity, limit=limit)


def _refused(trader, result, *naming) -> None:
    """Nothing reached the broker, nothing was charged to the audit trail, and
    the refusal names what it is about."""
    assert not result.is_success(), 'an open that should have been refused was reported placed'
    assert placed(trader) == []
    assert submissions(trader.event_store.events) == []
    text = (result.error or '').lower()
    assert any(word in text for word in naming), f'the refusal does not name {naming}: {result.error!r}'


# --------------------------------------------------------------------------
# The margin preview: a breach is a refusal on both paths
# --------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_preview_showing_three_times_leverage_places_nothing(path):
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': 3 * NET_LIQUIDATION, 'equityWithLoanAfter': 3.2 * NET_LIQUIDATION})
    result = await _open(trader, path)
    shut_down(trader)
    _refused(trader, result, 'leverage')
    assert '3.00x' in result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_preview_leaving_a_five_percent_cushion_places_nothing(path):
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': 0.95 * NET_LIQUIDATION, 'equityWithLoanAfter': NET_LIQUIDATION})
    result = await _open(trader, path)
    shut_down(trader)
    _refused(trader, result, 'margin cushion')
    assert '5.00%' in result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('init_margin, equity, expected', [
    # leverage exactly 1.00x and cushion exactly 10%: both limits are strict
    (250_000.0, 275_000.0, 'placed'),
    (250_000.01, 275_000.01, 'leverage'),
    (250_000.0, 274_999.99, 'margin cushion'),
], ids=['at-both-limits', 'one-cent-over-leverage', 'one-cent-under-cushion'])
async def test_the_leverage_and_cushion_limits_bind_exactly_where_they_say(
        path, init_margin, equity, expected):
    """The preview is compared with THIS account's NetLiquidation, in the
    account's own figures: a ratio taken against another number moves these
    boundaries and one of the three cases flips."""
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': init_margin, 'equityWithLoanAfter': equity})
    result = await _open(trader, path)
    shut_down(trader)
    if expected == 'placed':
        assert result.is_success(), result.error
        assert placed(trader) == [(100, 'BUY', 100.0, 'LMT', 10.0)]
    else:
        _refused(trader, result, expected)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('preview', [
    {},
    {'equityWithLoanAfter': NET_LIQUIDATION},
    {'initMarginAfter': None, 'equityWithLoanAfter': NET_LIQUIDATION},
    {'initMarginAfter': NAN, 'equityWithLoanAfter': NET_LIQUIDATION},
    {'initMarginAfter': INF, 'equityWithLoanAfter': NET_LIQUIDATION},
    {'initMarginAfter': SENTINEL, 'equityWithLoanAfter': NET_LIQUIDATION},
    {'initMarginAfter': 1e300, 'equityWithLoanAfter': NET_LIQUIDATION},
    {'initMarginAfter': 0.0, 'equityWithLoanAfter': NET_LIQUIDATION},
    {'initMarginAfter': -2_500.0, 'equityWithLoanAfter': NET_LIQUIDATION},
    {'initMarginAfter': 'n/a', 'equityWithLoanAfter': NET_LIQUIDATION},
    {'initMarginAfter': 2_500.0},
    {'initMarginAfter': 2_500.0, 'equityWithLoanAfter': None},
    {'initMarginAfter': 2_500.0, 'equityWithLoanAfter': NAN},
    {'initMarginAfter': 2_500.0, 'equityWithLoanAfter': -INF},
    {'initMarginAfter': 2_500.0, 'equityWithLoanAfter': SENTINEL},
    {'initMarginAfter': 2_500.0, 'equityWithLoanAfter': 0.0},
], ids=lambda preview: ','.join(f'{k[:4]}={v!r}' for k, v in preview.items()) or 'empty')
async def test_a_preview_that_cannot_be_read_places_nothing(path, preview):
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    trader.check_order_margin = AsyncMock(return_value=preview)
    result = await _open(trader, path)
    shut_down(trader)
    _refused(trader, result, 'margin impact')


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_preview_the_broker_never_answered_places_nothing(path):
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    trader.check_order_margin = AsyncMock(side_effect=TimeoutError('whatIfOrder gave no margin reply'))
    result = await _open(trader, path)
    shut_down(trader)
    _refused(trader, result, 'margin impact could not be computed')


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_exit_is_placed_whatever_the_preview_would_say(path):
    """The other half of the rule: the preview is an opening check. A reduction
    is placed without asking for one, however bad the answer would be."""
    trader, books = gate_trader(net_liquidation=NET_LIQUIDATION)
    books.hold(audit(), 500)
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': 3 * NET_LIQUIDATION, 'equityWithLoanAfter': NET_LIQUIDATION})
    result = await place(trader, path, audit(), 'SELL', 200, limit=10.0)
    shut_down(trader)
    assert result.is_success(), result.error
    assert placed(trader) == [(100, 'SELL', 200.0, 'LMT', 10.0)]
    assert trader.check_order_margin.await_count == 0


@pytest.mark.asyncio
async def test_a_forex_order_is_not_previewed_and_its_record_says_so():
    """The documented exemption, asserted on the function that grants it."""
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': 3 * NET_LIQUIDATION, 'equityWithLoanAfter': NET_LIQUIDATION})
    eurusd = Forex('EURUSD', conId=12087792)
    order = SimpleNamespace(action='BUY', totalQuantity=20_000, orderType='MKT')
    verdict = await trader.margin_checks(eurusd, order)
    shut_down(trader)
    assert verdict.approved is True
    assert verdict.checks == {'leverage': 'skipped:forex-cash', 'margin_cushion': 'skipped:forex-cash'}
    assert trader.check_order_margin.await_count == 0


@pytest.mark.asyncio
async def test_a_stock_order_is_previewed_and_its_record_carries_both_checks():
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    order = SimpleNamespace(action='BUY', totalQuantity=100, orderType='MKT')
    verdict = await trader.margin_checks(audit(), order)
    shut_down(trader)
    assert verdict.approved is True
    assert verdict.checks == {'leverage': 'pass', 'margin_cushion': 'pass'}
    assert trader.check_order_margin.await_count == 1


# --------------------------------------------------------------------------
# WHICH instruments are previewed: every one that is not a currency conversion
# --------------------------------------------------------------------------
#
# Every preview test above places the same stock. The exemption is one
# comparison on the contract's security type, and nothing said on which side
# of it an option, a future or a contract that does not state its type falls:
# with the preview applied to stocks ONLY, all of the above still passed, and
# an option order whose preview showed three times leverage was placed.

def _future() -> Future:
    """One contract is 10 x the price: 1,005 USD at the ask, 1,427.10 CAD."""
    return Future('ZZZ', '202703', 'CME', multiplier='10', currency='USD', conId=300)


def _type_not_stated() -> Contract:
    """The harness's stock as a raw RPC caller may send it: a conId, a route and
    a currency, and no security type at all."""
    return Contract(conId=100, symbol='AUDIT', exchange='SMART', primaryExchange='NASDAQ', currency='USD')


# name -> (contract, quantity, limit, quote or None when the harness already quotes it)
_NOT_A_CURRENCY_CONVERSION = {
    'option-x100': (audit_call, 1, 5.10, dict(bid=4.90, ask=5.10, last=5.00)),
    'future-x10': (_future, 1, 100.5, dict(bid=99.5, ask=100.5, last=100.0)),
    'type-not-stated': (_type_not_stated, 10, 10.0, None),
}

_BREACH = {'initMarginAfter': 3 * NET_LIQUIDATION, 'equityWithLoanAfter': 3.2 * NET_LIQUIDATION}


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('instrument', sorted(_NOT_A_CURRENCY_CONVERSION))
async def test_a_preview_showing_three_times_leverage_places_nothing_whatever_the_instrument(
        path, instrument):
    """An option (one contract is 100 shares), a future, and a contract whose
    security type the request leaves blank: each is previewed, and a preview
    in breach places nothing. With a healthy preview the SAME order is placed,
    so the refusal is the preview's and nothing else about the instrument."""
    contract, quantity, limit, quote = _NOT_A_CURRENCY_CONVERSION[instrument]
    trader, books = gate_trader(net_liquidation=NET_LIQUIDATION)
    if quote is not None:
        books.quote(contract(), **quote)

    trader.check_order_margin = AsyncMock(return_value=_BREACH)
    refused = await place(trader, path, contract(), 'BUY', quantity, limit=limit)
    _refused(trader, refused, 'leverage')
    assert '3.00x' in refused.error
    assert trader.check_order_margin.await_count == 1, 'the order was refused without being previewed'

    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': 2_500.0, 'equityWithLoanAfter': NET_LIQUIDATION})
    accepted = await place(trader, path, contract(), 'BUY', quantity, limit=limit)
    shut_down(trader)
    assert accepted.is_success(), accepted.error
    assert placed(trader) == [(int(contract().conId), 'BUY', float(quantity), 'LMT', limit)]


@pytest.mark.asyncio
@pytest.mark.parametrize('sec_type, exempt', [
    ('CASH', True), ('cash', True), ('Cash', True),
    ('STK', False), ('OPT', False), ('FUT', False), ('FOP', False), ('CFD', False), ('BOND', False),
    ('CRYPTO', False), ('IND', False), ('', False), (None, False), ('CASHX', False), (' CASH', False),
], ids=lambda value: repr(value) if not isinstance(value, bool) else None)
async def test_only_a_security_type_of_cash_is_exempt_from_the_margin_preview(sec_type, exempt):
    """The exemption, on the function that grants it, for every security type:
    CASH (in any case) is not previewed and its record says why; anything else
    — a type that is blank, absent or merely resembles CASH included — is
    previewed, and a preview in breach is a refusal recorded as a failed
    leverage check."""
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    trader.check_order_margin = AsyncMock(return_value=_BREACH)
    contract = Contract(conId=100, symbol='AUDIT', secType=sec_type, exchange='SMART', currency='USD')
    order = SimpleNamespace(action='BUY', totalQuantity=100, orderType='MKT')
    verdict = await trader.margin_checks(contract, order)
    shut_down(trader)
    if exempt:
        assert verdict.approved is True
        assert verdict.checks == {'leverage': 'skipped:forex-cash', 'margin_cushion': 'skipped:forex-cash'}
        assert trader.check_order_margin.await_count == 0
    else:
        assert verdict.approved is False
        assert verdict.checks == {'leverage': 'fail'}
        assert verdict.reason == 'post-trade leverage 3.00x exceeds limit 1.00x'
        assert trader.check_order_margin.await_count == 1


# --------------------------------------------------------------------------
# NetLiquidation, as the account feed writes it, through the real reader
# --------------------------------------------------------------------------

def _other_account_only(books):
    return [SimpleNamespace(account=OTHER_ACCOUNT, tag='NetLiquidation', currency='CAD', value='900000000000')]


def _base_row_only(books):
    return [SimpleNamespace(account=books.trader.ib_account, tag='NetLiquidation', currency='BASE',
                            value='250000')]


# (how the feed looks, whether the reader may call it evaluable)
UNUSABLE_NET_LIQUIDATION = {
    'nan': ('nan', True),
    'inf': ('inf', True),
    '-inf': ('-inf', True),
    'negative': ('-5000', True),
    'zero': ('0', True),
    'not-a-number': ('garbage', False),
    'empty': ('', False),
    'none': (None, False),
    'no-row': (lambda books: [], False),
    'another-accounts-row': (_other_account_only, False),
    'base-summary-row-only': (_base_row_only, False),
}


def _feed(trader, books, case) -> None:
    feed, _ = UNUSABLE_NET_LIQUIDATION[case]
    if callable(feed):
        trader.client.ib.accountValues = lambda: feed(books)
    else:
        books.net_liquidation_text = feed
        if feed is None:
            trader.client.ib.accountValues = lambda: [
                SimpleNamespace(account=trader.ib_account, tag='NetLiquidation', currency='CAD', value=None)]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('case', list(UNUSABLE_NET_LIQUIDATION))
async def test_an_open_is_refused_when_net_liquidation_is_not_a_usable_number(path, case):
    trader, books = gate_trader(net_liquidation=NET_LIQUIDATION)
    use_real_account_reader(trader)
    _feed(trader, books, case)
    result = await _open(trader, path)
    shut_down(trader)
    _refused(trader, result, 'netliquidation')


@pytest.mark.parametrize('case', list(UNUSABLE_NET_LIQUIDATION))
def test_the_reader_never_invents_a_net_liquidation(case):
    """What the reader hands the gate for each of those feeds: either "could
    not read", or exactly the number the row carried — never a substitute."""
    trader, books = gate_trader(net_liquidation=NET_LIQUIDATION)
    use_real_account_reader(trader)
    _feed(trader, books, case)
    inputs = trader.gather_risk_inputs()
    shut_down(trader)
    feed, may_be_evaluable = UNUSABLE_NET_LIQUIDATION[case]
    if not may_be_evaluable:
        assert inputs.portfolio_value_evaluable is False
        assert inputs.portfolio_value == 0.0
    elif inputs.portfolio_value_evaluable:
        carried = float(feed)
        assert inputs.portfolio_value == carried or (carried != carried and
                                                    inputs.portfolio_value != inputs.portfolio_value)


def test_a_usable_net_liquidation_is_read_from_the_pinned_account_only():
    trader, books = gate_trader(net_liquidation=NET_LIQUIDATION)
    use_real_account_reader(trader, daily_pnl=(-12.5, True), open_orders=3)
    inputs = trader.gather_risk_inputs()
    shut_down(trader)
    assert inputs == RiskInputs(open_order_count=3, daily_pnl=-12.5, daily_pnl_evaluable=True,
                                portfolio_value=NET_LIQUIDATION, portfolio_value_evaluable=True)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_another_accounts_net_liquidation_never_makes_room_for_an_open(path):
    """BUY 3,000 at 10.00 USD is 42,600 CAD: 17% of this account, far inside
    10% of the account listed first in the feed."""
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    use_real_account_reader(trader)
    refused = await _open(trader, path, quantity=3_000)
    allowed = await _open(trader, path, quantity=1_500)        # 21,300 CAD = 8.52%
    shut_down(trader)
    assert not refused.is_success() and 'concentration' in refused.error
    assert allowed.is_success(), allowed.error
    assert placed(trader) == [(100, 'BUY', 1_500.0, 'LMT', 10.0)]


# --------------------------------------------------------------------------
# Daily PnL and the open-order count
# --------------------------------------------------------------------------

def _account(trader, **overrides):
    values = dict(open_order_count=0, daily_pnl=0.0, daily_pnl_evaluable=True,
                  portfolio_value=NET_LIQUIDATION, portfolio_value_evaluable=True)
    values.update(overrides)
    trader.gather_risk_inputs = lambda: RiskInputs(**values)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('daily_pnl, readable', [
    (0.0, False), (NAN, True), (INF, True), (-INF, True), (NAN, False),
], ids=['not-read', 'nan', 'inf', '-inf', 'nan-not-read'])
async def test_an_open_is_refused_when_daily_pnl_is_not_a_usable_number(path, daily_pnl, readable):
    """A value the feed marked readable is still not a number when it is NaN
    or infinite: ``NaN < -limit`` is False, so without the guard a NaN daily
    PnL passes the daily-loss limit."""
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    _account(trader, daily_pnl=daily_pnl, daily_pnl_evaluable=readable)
    result = await _open(trader, path)
    shut_down(trader)
    _refused(trader, result, 'daily pnl')


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_daily_loss_limit_binds_through_the_order_path(path):
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION, limits=RiskLimits(max_daily_loss=750.0))
    _account(trader, daily_pnl=-750.0)
    at_the_limit = await _open(trader, path)
    _account(trader, daily_pnl=-750.01)
    beyond = await _open(trader, path)
    shut_down(trader)
    assert at_the_limit.is_success(), at_the_limit.error
    assert not beyond.is_success() and 'daily loss limit exceeded' in beyond.error
    assert len(placed(trader)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_open_order_cap_binds_through_the_order_path(path):
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION, limits=RiskLimits(max_open_orders=4))
    use_real_account_reader(trader, open_orders=3)
    below = await _open(trader, path)
    use_real_account_reader(trader, open_orders=4)
    at_the_cap = await _open(trader, path)
    shut_down(trader)
    assert below.is_success(), below.error
    assert not at_the_cap.is_success() and 'max open orders exceeded: 4 >= 4' in at_the_cap.error
    assert len(placed(trader)) == 1


# --------------------------------------------------------------------------
# One property over every input at once: placed iff every input is good
# --------------------------------------------------------------------------

_GOOD_PREVIEW = {'initMarginAfter': 2_500.0, 'equityWithLoanAfter': NET_LIQUIDATION}

# Each value an input can take, and whether it is good: (what the feed carries, is it usable).
_ACCOUNT_INPUTS = {
    'net_liquidation': [
        ('250000', True), ('250000.00', True), ('2.5e5', True),
        ('nan', False), ('inf', False), ('-inf', False), ('-250000', False), ('0', False),
        ('garbage', False), ('', False)],
    'daily_pnl': [
        ((0.0, True), True), ((-999.99, True), True), ((1e9, True), True),
        ((0.0, False), False), ((NAN, True), False), ((INF, True), False), ((-INF, True), False),
        ((-1_000.01, True), False)],
    'preview': [
        (_GOOD_PREVIEW, True),
        ({'initMarginAfter': 250_000.0, 'equityWithLoanAfter': 275_000.0}, True),
        ({}, False),
        ({'initMarginAfter': None, 'equityWithLoanAfter': NET_LIQUIDATION}, False),
        ({'initMarginAfter': NAN, 'equityWithLoanAfter': NET_LIQUIDATION}, False),
        ({'initMarginAfter': SENTINEL, 'equityWithLoanAfter': NET_LIQUIDATION}, False),
        ({'initMarginAfter': 2_500.0, 'equityWithLoanAfter': INF}, False),
        ({'initMarginAfter': 2_500.0, 'equityWithLoanAfter': SENTINEL}, False),
        ({'initMarginAfter': 750_000.0, 'equityWithLoanAfter': 800_000.0}, False),
        ({'initMarginAfter': 240_000.0, 'equityWithLoanAfter': 250_000.0}, False)],
    'open_orders': [(0, True), (14, True), (15, False), (400, False)],
}


def _placed_exactly_when_every_account_input_is_good(path, net_liquidation, daily_pnl, preview,
                                                     open_orders) -> None:
    trader, books = gate_trader(net_liquidation=NET_LIQUIDATION)
    use_real_account_reader(trader, daily_pnl=daily_pnl[0], open_orders=open_orders[0])
    books.net_liquidation_text = net_liquidation[0]
    trader.check_order_margin = AsyncMock(return_value=preview[0])
    try:
        result = asyncio.run(_open(trader, path))
    finally:
        shut_down(trader)
    every_input_good = net_liquidation[1] and daily_pnl[1] and preview[1] and open_orders[1]
    assert result.is_success() is every_input_good, (
        f'placed={result.is_success()} with inputs good={every_input_good}: {result.error!r} '
        f'(NetLiquidation {net_liquidation[0]!r}, daily PnL {daily_pnl[0]!r}, preview {preview[0]!r}, '
        f'open orders {open_orders[0]!r})')
    assert len(placed(trader)) == (1 if every_input_good else 0)


@settings(max_examples=60, deadline=None, suppress_health_check=list(HealthCheck))
@given(path=st.sampled_from(PATHS),
       net_liquidation=st.sampled_from(_ACCOUNT_INPUTS['net_liquidation']),
       daily_pnl=st.sampled_from(_ACCOUNT_INPUTS['daily_pnl']),
       preview=st.sampled_from(_ACCOUNT_INPUTS['preview']),
       open_orders=st.sampled_from(_ACCOUNT_INPUTS['open_orders']))
def test_an_open_is_placed_only_when_every_account_input_is_readable_and_within_its_limit(
        path, net_liquidation, daily_pnl, preview, open_orders):
    """For ALL combinations of a NetLiquidation row, a daily-PnL reading, a
    margin preview and an open-order count, each independently good,
    unreadable, non-finite or in breach: the open reaches the broker exactly
    when every one of them is good."""
    _placed_exactly_when_every_account_input_is_good(path, net_liquidation, daily_pnl, preview, open_orders)


def _every_input_good_and_each_one_spoiled_alone():
    """The part of that product a sample must not be trusted to find: every
    combination of good values, then each bad value of each input beside good
    values of the other three."""
    good = {name: [case for case in pool if case[1]] for name, pool in _ACCOUNT_INPUTS.items()}
    cases = [dict(zip(good, combination)) for combination in itertools.product(*good.values())]
    for name, pool in _ACCOUNT_INPUTS.items():
        cases.extend({**{other: good[other][0] for other in good}, name: case}
                     for case in pool if not case[1])
    return cases


@pytest.mark.parametrize('path', PATHS)
def test_each_account_input_decides_alone_whether_an_open_is_placed(path):
    """ENUMERATED, on each path: the 36 combinations in which all four inputs
    are good are placed, and each of the 22 cases in which exactly one input is
    unreadable, non-finite or in breach — the other three good — is refused.
    The property above draws 60 of 6,400 combinations and most of its draws
    have two bad inputs, where either one alone explains the refusal; a reader
    that called an unread daily PnL readable went unnoticed by it four runs in
    five."""
    cases = _every_input_good_and_each_one_spoiled_alone()
    assert len(cases) == 36 + 22
    for case in cases:
        _placed_exactly_when_every_account_input_is_good(path, **case)


# --------------------------------------------------------------------------
# The same for what the market and the broker say: price, FX rate, position,
# working orders
# --------------------------------------------------------------------------

def _quote(**prices):
    return lambda trader, books: books.quote(audit(), **prices)


def _rate(text):
    def apply(trader, books):
        books.fx['USD'] = text
    return apply


def _unreadable(what):
    def apply(trader, books):
        def read():
            raise ConnectionError(f'{what} unavailable')
        if what == 'positions':
            trader.get_positions = read
        else:
            trader.client.ib.openTrades = read
    return apply


_MARKET_INPUTS = {
    # (what is done to the books, is the input still good)
    'price': {
        'quoted': (lambda trader, books: None, True),
        'no-quote': (lambda trader, books: books.no_quote(audit()), False),
        'nan': (_quote(bid=NAN, ask=NAN, last=NAN, close=NAN), False),
        'zero': (_quote(bid=0.0, ask=0.0, last=0.0, close=0.0), False),
        'ib-none-marker': (_quote(bid=-1.0, ask=-1.0, last=-1.0, close=-1.0), False),
        'infinite': (_quote(bid=INF, ask=INF, last=INF, close=INF), False),
    },
    'fx-rate': {
        'known': (lambda trader, books: None, True),
        'absent': (lambda trader, books: books.fx.pop('USD'), False),
        'nan': (_rate('nan'), False),
        'zero': (_rate('0'), False),
        'negative': (_rate('-1.42'), False),
        'text': (_rate('n/a'), False),
        'infinite': (_rate('inf'), False),
        'sentinel': (_rate(SENTINEL_TEXT), False),
    },
    'position': {
        'flat': (lambda trader, books: None, True),
        'unreadable': (_unreadable('positions'), False),
    },
    'working-orders': {
        'none': (lambda trader, books: None, True),
        'unreadable': (_unreadable('working orders'), False),
    },
}


@pytest.mark.parametrize('path', PATHS)
def test_a_market_open_is_placed_only_when_price_rate_position_and_working_orders_can_all_be_read(path):
    """For ALL combinations of a quote, an FX rate, a position read and a
    working-order read, each independently good, absent, non-finite, a
    sentinel or failing: a market order that opens exposure reaches the broker
    exactly when all four are good. An order that cannot be valued in the
    account's currency, or whose resulting exposure cannot be known, is not
    sent.

    Every one of the 192 combinations is run on each path: the product is
    small, and a sample of it was the only test that noticed a zero or
    negative FX rate being taken as a rate."""
    combinations = list(itertools.product(*(sorted(_MARKET_INPUTS[kind]) for kind in _MARKET_INPUTS)))
    assert len(combinations) == 6 * 8 * 2 * 2
    placed_cases = 0
    for combination in combinations:
        trader, books = gate_trader(net_liquidation=NET_LIQUIDATION)
        chosen = dict(zip(_MARKET_INPUTS, combination))
        good = True
        for kind, case in chosen.items():
            apply, is_good = _MARKET_INPUTS[kind][case]
            apply(trader, books)
            good = good and is_good
        try:
            result = asyncio.run(place(trader, path, audit(), 'BUY', 100))
        finally:
            shut_down(trader)
        assert result.is_success() is good, f'placed={result.is_success()} with {chosen}: {result.error!r}'
        assert placed(trader) == ([(100, 'BUY', 100.0, 'MKT', None)] if good else [])
        placed_cases += good
    assert placed_cases == 1, 'exactly one combination has all four inputs good'


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('kind, case, names', [
    ('price', 'no-quote', 'no price available'),
    ('price', 'ib-none-marker', 'no price available'),
    ('position', 'unreadable', 'aggregate position could not be valued'),
    ('working-orders', 'unreadable', 'working orders unreadable'),
])
async def test_the_refusal_names_the_input_that_could_not_be_read(path, kind, case, names):
    """Pinned, one per kind, with what the refusal says. (A missing FX rate is
    refused too, but as "no price available": see the package report.)"""
    trader, books = gate_trader(net_liquidation=NET_LIQUIDATION)
    _MARKET_INPUTS[kind][case][0](trader, books)
    result = await place(trader, path, audit(), 'BUY', 100)
    shut_down(trader)
    _refused(trader, result, names)


# --------------------------------------------------------------------------
# BUG-17
# --------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason=(
    'BUG-17: gather_risk_inputs marks any text float() parses as an evaluable NetLiquidation, '
    "including IBKR's unset sentinel 1.7976931348623157E308"))
def test_the_unset_sentinel_is_not_an_evaluable_net_liquidation():
    """docs/STRATEGY_EXECUTION_CONTRACT.md: "Unreadable, nonfinite or sentinel
    ... account values ... refuse opens." The sentinel means the field was
    never set; it is not a portfolio worth 1.8e308."""
    trader, books = gate_trader(net_liquidation=NET_LIQUIDATION)
    use_real_account_reader(trader)
    books.net_liquidation_text = SENTINEL_TEXT
    inputs = trader.gather_risk_inputs()
    shut_down(trader)
    assert inputs.portfolio_value_evaluable is False


@pytest.mark.xfail(strict=True, reason=(
    'BUG-17: a sentinel NetLiquidation is believed, so concentration and leverage pass for any '
    'size; with min_margin_cushion 0 nothing refuses and a 29%-of-NAV open is placed'))
@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_open_is_refused_when_net_liquidation_is_the_unset_sentinel(path):
    """An operator may set min_margin_cushion to 0. Then nothing stands between
    this order (BUY 5,000 at 10.00 USD = 71,000 CAD, 28.4% of the 250,000 the
    account is really worth) and the broker."""
    trader, books = gate_trader(net_liquidation=NET_LIQUIDATION,
                                limits=RiskLimits(min_margin_cushion=0.0))
    use_real_account_reader(trader)
    books.net_liquidation_text = SENTINEL_TEXT
    trader.check_order_margin = AsyncMock(return_value={
        'initMarginAfter': 71_000.0, 'equityWithLoanAfter': NET_LIQUIDATION})
    result = await _open(trader, path, quantity=5_000)
    shut_down(trader)
    assert not result.is_success()
    assert placed(trader) == []


@pytest.mark.xfail(strict=True, reason=(
    'BUG-17: under the default min_margin_cushion a sentinel NetLiquidation is refused only by '
    "the cushion check, by accident, with the reason 'margin cushion 0.00% below minimum 10.00%' "
    'instead of naming the account value that could not be read'))
@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_refusal_on_a_sentinel_net_liquidation_names_the_account_value(path):
    trader, books = gate_trader(net_liquidation=NET_LIQUIDATION)
    use_real_account_reader(trader)
    books.net_liquidation_text = SENTINEL_TEXT
    result = await _open(trader, path)
    shut_down(trader)
    assert not result.is_success() and placed(trader) == []
    assert 'netliquidation' in (result.error or '').lower()


# --------------------------------------------------------------------------
# BUG-27: the gate values an order with the multiplier the CALLER wrote
# --------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_half_the_account_in_one_stock_is_refused_by_the_concentration_cap(path):
    """The control for the xfail below: BUY 8,800 at 10.00 USD is 124,960 CAD,
    49.98% of a 250,000 CAD account, against a 10% cap."""
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    result = await _open(trader, path, quantity=8_800)
    shut_down(trader)
    _refused(trader, result, 'concentration')
    assert '49.98%' in result.error


@pytest.mark.xfail(strict=True, reason=(
    "BUG-27: every server-side valuation is scaled by the client's Contract.multiplier — a stock "
    "contract sent with multiplier '0.001' is valued at a thousandth of its size (and '0' at "
    'nothing: concentration skipped:zero-notional), so a 50%-of-NAV open passes the 10% cap'))
@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('multiplier', ['0.001', '0'])
async def test_a_stock_is_valued_as_a_stock_whatever_multiplier_the_caller_wrote(path, multiplier):
    """The same order, the same conId; only a field the RPC client controls has
    changed. What the gates read about an instrument must be the instrument's,
    not the caller's description of it."""
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    described = audit()
    described.multiplier = multiplier
    result = await place(trader, path, described, 'BUY', 8_800, limit=10.0)
    shut_down(trader)
    assert not result.is_success()
    assert placed(trader) == []


@pytest.mark.xfail(strict=True, reason=(
    "BUG-27: the order's notional is converted at the rate of the currency the CLIENT wrote on the "
    'contract — the same USD stock described as JPY is converted at 0.0094 instead of 1.42, a '
    '150th of its size, so a 50%-of-NAV open passes the 10% cap'))
@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_stock_is_valued_in_its_own_currency_whatever_currency_the_caller_wrote(path):
    """conId 100 trades in USD. Described as a JPY instrument, BUY 8,800 at
    10.00 is 827 CAD to the gate and 124,960 CAD at the broker."""
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    described = audit()
    described.currency = 'JPY'
    result = await place(trader, path, described, 'BUY', 8_800, limit=10.0)
    shut_down(trader)
    assert not result.is_success()
    assert placed(trader) == []


@pytest.mark.xfail(strict=True, reason=(
    'BUG-27: the forex exemption is granted on the security type the CLIENT wrote — the same stock '
    "described as secType 'CASH' is not previewed for margin and skips the concentration cap, so a "
    '50%-of-NAV open is placed'))
@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_stock_is_not_exempt_as_forex_because_the_caller_called_it_cash(path):
    """A currency conversion is exempt from concentration and from the margin
    preview. Whether an order IS one must be read from the instrument the conId
    names, not from a field of the request."""
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION)
    described = audit()
    described.secType = 'CASH'
    result = await place(trader, path, described, 'BUY', 8_800, limit=10.0)
    shut_down(trader)
    assert not result.is_success()
    assert placed(trader) == []


# --------------------------------------------------------------------------
# The production branch: the same answers under a durable intent
# --------------------------------------------------------------------------
#
# Everything above runs the review harness's light trader, which has no
# database path and therefore places each order without a durable intent — a
# branch production never takes. The gates sit below that fork, so the answers
# must not depend on it; these run the fork production does take
# (``_coordinated_trader``: a real server order journal, an intent claimed per
# order, the broker id reserved before the audit row is written).

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('preview, names', [
    ({'initMarginAfter': 3 * NET_LIQUIDATION, 'equityWithLoanAfter': 3.2 * NET_LIQUIDATION}, 'leverage'),
    ({'initMarginAfter': 0.95 * NET_LIQUIDATION, 'equityWithLoanAfter': NET_LIQUIDATION}, 'margin cushion'),
    ({'initMarginAfter': NAN, 'equityWithLoanAfter': NET_LIQUIDATION}, 'margin impact'),
], ids=['leverage', 'cushion', 'unreadable'])
async def test_under_a_durable_intent_a_bad_preview_places_nothing_and_a_good_one_places_the_order(
        tmp_path, path, preview, names):
    trader, _ = gate_trader(net_liquidation=NET_LIQUIDATION, durable_dir=tmp_path)
    trader.check_order_margin = AsyncMock(return_value=preview)
    refused = await _open(trader, path)
    assert not refused.is_success() and names in refused.error.lower()
    assert placed(trader) == [] and submissions(trader.event_store.events) == []

    trader.check_order_margin = AsyncMock(return_value=_GOOD_PREVIEW)
    accepted = await _open(trader, path)
    shut_down(trader)
    assert accepted.is_success(), accepted.error
    assert placed(trader) == [(100, 'BUY', 100.0, 'LMT', 10.0)]
    row, = submissions(trader.event_store.events)
    assert row.order_id == trader.placed[0].order.orderId > 0, 'the audit row carries the reserved order id'


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('case', ['nan', 'negative', 'not-a-number', 'no-row'])
async def test_under_a_durable_intent_an_unusable_net_liquidation_places_nothing(tmp_path, path, case):
    trader, books = gate_trader(net_liquidation=NET_LIQUIDATION, durable_dir=tmp_path)
    use_real_account_reader(trader)
    _feed(trader, books, case)
    result = await _open(trader, path)
    shut_down(trader)
    _refused(trader, result, 'netliquidation')
