"""An unset sentinel in an exchange-rate row, TODAY: what goes out and what is refused.

BUG-17 names two raw reads of the account rows. The NetLiquidation row is
repaired (tests/test_account_rows_order_paths.py). The exchange-rate rows are
NOT: ``Trader.fx_rates_to_base`` reads them with ``float()``, so IBKR's unset
integer in the USD row is a rate of 2,147,483,647 base units per dollar.

The repair of that reader was written (a rate row that carries no number is
dropped, as ``ib_compat.account_money`` reads it) and taken out again at
review, 2026-12-11, because it is not only a refusal:

  1. It REFUSES an order the server classifies as an exit and sends today. An
     order sized from a base-currency AMOUNT needs the rate, and with the rate
     dropped it has no size ("FX rate unavailable"). Today an amount of more
     than 2.1 billion times the share price still covers a share after the
     division, and that SELL goes out.
  2. It PLACES orders that are refused today. When the account carries both
     tag forms for a currency and the LEDGER row is the sentinel, dropping it
     leaves the plain row's real rate in force. Opening orders that are
     refused today - for the wrong reason, as a position 2.1 billion times
     its size - are then gated on real numbers and placed; a resize plan
     trims in proportion where today it sells everything.

Whether an exit may be refused for that, and which row answers for a currency
that has two, are the owner's to say. Until then this file holds both sides.

PART 1 is what the system does today in those two states, and in a third the
review found beside them, order by order, on the review harness (real RPC
handlers, real Trader on its durable-intent branch, real splitter, gate,
chokepoint and audit writer, the real ``MMR`` and the real ``AutoExecutor``;
the broker acknowledges, and fills only when told). These tests PASS and
their names say ``today``: they are a record, not an endorsement, and some of
what they record is wrong. They exist so that no change to the rate reader
alters what reaches the broker without failing here.

PART 2 is what is wrong, as strict xfails that name the decision.

HARM, one way: an exit that goes out today is refused because an account row
holds a sentinel. The other way: an opening order that is refused today is
placed, without anyone having decided that it should be.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pandas as pd
import pytest
from ib_async import Forex

from gate_harness import PATHS, audit, audit_call, bhp, place, shut_down, submissions, use_real_account_reader
from review.test_review_strategy_contract import TS, make_work
from test_account_rows_order_paths import _sent, _trader
from test_executor_close_identity import HELD, NATIVE_OWNER, OTHER, native  # noqa: F401  (native is a fixture)
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR

# IBKR's unset integer as an account row spells it. float() reads 2147483647.0.
SENTINEL = '2147483647'
UNSET_DOUBLE = '1.7976931348623157E308'


# --------------------------------------------------------------------------
# The account-row states. Each is applied to a harness trader and its books
# (a CAD account, USD at 1.42, AUD at 0.91, unless the state says otherwise).
# --------------------------------------------------------------------------

def _ledger_row(trader, text):
    return SimpleNamespace(account=trader.ib_account, tag='$LEDGER-ExchangeRate', currency='USD', value=text)


def _the_usd_row_is_the_sentinel(trader, books):
    books.fx['USD'] = SENTINEL


def _the_usd_row_and_net_liquidation_are_sentinels(trader, books):
    books.fx['USD'] = SENTINEL
    books.net_liquidation_text = UNSET_DOUBLE


def _only_the_first_read_carries_the_sentinel(trader, books):
    """The account feed as it is while it settles: the first read of the rows
    has the sentinel in the USD row, every later one the real rate."""
    reads = []

    def rows():
        reads.append(1)
        books.fx['USD'] = SENTINEL if len(reads) == 1 else 1.42
        return books.account_values()

    trader.client.ib.accountValues = rows


def _the_ledger_row_is_the_sentinel_beside_a_real_plain_row(trader, books):
    """Both tag forms for USD: ``$LEDGER-ExchangeRate`` holds the sentinel,
    ``ExchangeRate`` the real 1.42. "The ledger form wins", so today the rate
    is the sentinel."""
    rows = books.account_values
    trader.client.ib.accountValues = lambda: rows() + [_ledger_row(trader, SENTINEL)]


# name -> (how the harness trader is built, what is done to its rows)
SENTINEL_STATES = {
    'USD-row': ({}, _the_usd_row_is_the_sentinel),
    'USD-row-on-an-AUD-account': ({'base_currency': 'AUD'}, _the_usd_row_is_the_sentinel),
    'USD-row-and-NetLiquidation': ({}, _the_usd_row_and_net_liquidation_are_sentinels),
    'first-read-of-the-feed-only': ({}, _only_the_first_read_carries_the_sentinel),
    'ledger-row-beside-a-real-plain-row': ({}, _the_ledger_row_is_the_sentinel_beside_a_real_plain_row),
}


async def _by_amount(trader, action, amount):
    """`mmr buy / sell --amount`: an amount in the account's base currency."""
    return await TraderServiceApi(trader).place_order_simple(
        audit(), action, equity_amount=amount, quantity=None, limit_price=None, market_order=True)


# ==========================================================================
# PART 1 - today
# ==========================================================================

# --------------------------------------------------------------------------
# 1. An exit sized from an amount of more than 2.1 billion times the price
# --------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('approval_required', [False, True], ids=['', 'approval-required'])
@pytest.mark.parametrize('state', list(SENTINEL_STATES))
async def test_today_an_exit_sized_from_a_very_large_amount_goes_out_under_a_sentinel_rate(
        tmp_path, approval_required, state):
    """`sell --amount 3e10` against 100 AUDIT held. Divided by a rate of
    2,147,483,647 the amount is 13.97 USD, which covers ONE share at the bid
    of 9.98: SELL 1 reaches the broker as an exit, in every state the sentinel
    can be in and with ``require_proposal_approval`` on or off.

    It is not the order that was asked for (the control below is). It is an
    order the server classifies as an exit and sends, and a reader that drops
    the sentinel refuses it: "FX rate unavailable"."""
    options, apply = SENTINEL_STATES[state]
    trader, books = _trader(durable_dir=tmp_path, **options)
    trader.require_proposal_approval = approval_required
    books.hold(audit(), 100)
    apply(trader, books)
    result = await _by_amount(trader, 'SELL', 3e10)
    shut_down(trader)
    assert result.is_success(), result.error
    assert _sent(trader) == [(100, 'SELL', 1.0, 'MKT', None, None, 'Submitted')]
    row, = submissions(trader.event_store.events)
    assert row.metadata['exit_class'] is True


@pytest.mark.asyncio
@pytest.mark.parametrize('approval_required', [False, True], ids=['', 'approval-required'])
async def test_with_a_real_rate_the_same_request_closes_the_whole_holding(tmp_path, approval_required):
    """The control: what `sell --amount 3e10` means when the USD row is a
    rate. The 100 held are sold; the rest of the amount would open a short,
    and that half is refused."""
    trader, books = _trader(durable_dir=tmp_path)
    trader.require_proposal_approval = approval_required
    books.hold(audit(), 100)
    result = await _by_amount(trader, 'SELL', 3e10)
    shut_down(trader)
    assert _sent(trader) == [(100, 'SELL', 100.0, 'MKT', None, None, 'Submitted')]
    assert 'PARTIAL' in result.error, result.error
    row, = submissions(trader.event_store.events)
    assert row.metadata['exit_class'] is True


# --------------------------------------------------------------------------
# 2. The ledger row is the sentinel, the plain row a real rate
# --------------------------------------------------------------------------

# name -> (instrument, action, quantity, limit or None for a market order)
OPENS = {
    'buy-limit': (audit, 'BUY', 100, 10.0),
    'buy-market': (audit, 'BUY', 100, None),
    'sell-short-limit': (audit, 'SELL', 100, 9.9),
    'buy-a-call-limit': (audit_call, 'BUY', 1, 5.0),
}


async def _an_open(trader, books, path, name):
    instrument, action, quantity, limit = OPENS[name]
    if instrument is audit_call:
        books.quote(audit_call(), bid=4.90, ask=5.10, last=5.00)
    return await place(trader, path, instrument(), action, quantity, limit=limit)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('name', list(OPENS))
async def test_today_an_open_is_refused_when_the_ledger_row_is_the_sentinel(tmp_path, path, name):
    """BUY 100 AUDIT at 10.00 is 1,420 CAD, 0.57% of the account. Valued at
    the ledger row's 2,147,483,647 it is a position many times the size of the
    account, and the concentration check refuses it. A reader that drops the
    ledger row values it at the plain row's 1.42 and PLACES it (the control
    below shows the gates have nothing else against it)."""
    trader, books = _trader(durable_dir=tmp_path)
    _the_ledger_row_is_the_sentinel_beside_a_real_plain_row(trader, books)
    result = await _an_open(trader, books, path, name)
    shut_down(trader)
    assert not result.is_success()
    assert _sent(trader) == [] and submissions(trader.event_store.events) == []
    assert 'position concentration too high' in result.error, result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('name', list(OPENS))
async def test_the_same_open_is_placed_on_an_account_with_the_plain_row_alone(tmp_path, path, name):
    """The control."""
    trader, books = _trader(durable_dir=tmp_path)
    result = await _an_open(trader, books, path, name)
    shut_down(trader)
    assert result.is_success(), result.error
    instrument, action, quantity, limit = OPENS[name]
    assert [row[:5] for row in _sent(trader)] == [
        (int(instrument().conId), action, float(quantity), 'MKT' if limit is None else 'LMT', limit)]


@pytest.mark.asyncio
@pytest.mark.parametrize('approval_required', [False, True], ids=['', 'approval-required'])
@pytest.mark.parametrize('held, action', [(500, 'SELL'), (-500, 'BUY'), (0, 'BUY')],
                         ids=['sell-of-a-long', 'cover-of-a-short', 'open'])
async def test_today_an_order_sized_from_an_ordinary_amount_is_refused_when_the_ledger_row_is_the_sentinel(
        tmp_path, approval_required, held, action):
    """500 CAD divided by 2,147,483,647 "does not cover one whole share",
    whichever way the order trades: the sell of a long and the cover of a
    short are stuck with the open. A reader that drops the ledger row sizes
    all three at the plain row's 1.42 and sends them (the control below)."""
    trader, books = _trader(durable_dir=tmp_path)
    trader.require_proposal_approval = approval_required
    if held:
        books.hold(audit(), held)
    _the_ledger_row_is_the_sentinel_beside_a_real_plain_row(trader, books)
    result = await _by_amount(trader, action, 500.0)
    shut_down(trader)
    assert not result.is_success()
    assert 'does not cover one whole share' in result.error, result.error
    assert _sent(trader) == [] and submissions(trader.event_store.events) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('held, action', [(500, 'SELL'), (-500, 'BUY'), (0, 'BUY')],
                         ids=['sell-of-a-long', 'cover-of-a-short', 'open'])
async def test_the_same_amount_is_sized_and_sent_on_an_account_with_the_plain_row_alone(tmp_path, held, action):
    """The control. 500 CAD at 1.42 is 352.11 USD: 35 shares at the bid of
    9.98, and 35 at the ask of 10.02."""
    trader, books = _trader(durable_dir=tmp_path)
    if held:
        books.hold(audit(), held)
    result = await _by_amount(trader, action, 500.0)
    shut_down(trader)
    assert result.is_success(), result.error
    assert _sent(trader) == [(100, action, 35.0, 'MKT', None, None, 'Submitted')]


# The executor. The stack of tests/test_account_rows_executor_close.py: the
# real AutoExecutor, MMR.propose / approve, the RPC handler and the
# durable-intent Trader, the account rows read by production code.

def _the_strategys_account_rows(ctx, ledger_usd=None):
    """NetLiquidation 100,000 CAD and a plain USD rate of 1.25, read by
    production code on the server and handed to the SDK by the server's own
    ``get_fx_rates``. ``ledger_usd`` adds a ``$LEDGER-ExchangeRate`` row."""
    server = ctx.server
    rows = [SimpleNamespace(account=server.ib_account, tag='NetLiquidation', currency='CAD', value='100000'),
            SimpleNamespace(account=server.ib_account, tag='ExchangeRate', currency='USD', value='1.25')]
    if ledger_usd is not None:
        rows.append(_ledger_row(server, ledger_usd))
    server.client.ib.accountValues = lambda: rows
    use_real_account_reader(server)
    # The order book the server is asked about: nothing open to count, and an
    # order looked up among those placed (the executor's cancel of its stop).
    server.book = SimpleNamespace(
        get_open_order_count=lambda: 0,
        get_order=lambda order_id: next(
            (trade.order for trade in server.placed if trade.order.orderId == order_id), None))
    ctx.sdk._client.rpc().get_fx_rates = lambda: ctx.api.get_fx_rates()


# name -> what the strategy's BUY signal carries
ENTRIES = {'four-shares': dict(quantity=4), 'an-amount-of-500': dict(trade_amount=500.0)}


@pytest.mark.parametrize('entry', list(ENTRIES))
def test_today_a_strategys_entry_is_refused_when_the_ledger_row_is_the_sentinel(native, entry):
    ctx = native
    _the_strategys_account_rows(ctx, ledger_usd=SENTINEL)
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=OTHER.conId, **ENTRIES[entry]))
    assert ctx.server.placed == []
    opening, = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=OTHER.conId, kind='OPEN')
    assert opening['status'] == 'REJECTED'


@pytest.mark.parametrize('entry, shares', [('four-shares', 4.0), ('an-amount-of-500', 40.0)])
def test_the_same_entry_is_placed_on_an_account_with_the_plain_row_alone(native, entry, shares):
    """The control. (500 CAD at 1.25 is 400 USD: 40 shares at 10.00.)"""
    ctx = native
    _the_strategys_account_rows(ctx)
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=OTHER.conId, **ENTRIES[entry]))
    assert [(trade.contract.conId, trade.order.action, float(trade.order.totalQuantity), trade.order.orderType)
            for trade in ctx.server.placed] == [(OTHER.conId, 'BUY', shares, 'MKT')]


def _stops(server) -> list:
    """Every stop that reached the broker: (action, quantity, trigger, status now)."""
    return [(trade.order.action, float(trade.order.totalQuantity), float(trade.order.auxPrice),
             trade.orderStatus.status) for trade in server.placed if trade.order.orderType == 'STP']


def _a_holding_of_four_with_its_stop_working(ctx, monkeypatch) -> None:
    """A strategy that may add once holds 4 AUDIT, bought and filled on
    readable rows, with its 8% disaster stop working at the broker. (The
    fixture has the stop switched off and an SDK that can neither place nor
    cancel one; both are put right here.)"""
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
    ctx.sdk._contract_map = {}
    rpc = ctx.sdk._client.rpc()
    rpc.place_standalone_order = lambda **arguments: asyncio.run(ctx.api.place_standalone_order(**arguments))
    rpc.cancel_order = lambda order_id: ctx.api.cancel_order(order_id)
    _the_strategys_account_rows(ctx)
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, quantity=4,
                                          pyramid_max_adds=1))
    entry, = ctx.server.placed
    ctx.fill(entry)
    ctx.manager.manage_positions()
    assert _stops(ctx.server) == [('SELL', 4.0, 9.2, 'Submitted')]


def _the_strategy_says_buy_again(ctx) -> list:
    """The add, one bar later. Whatever it bought is filled and the executor
    manages its holdings twice. Returns the BUY orders it placed."""
    server = ctx.server
    before = len(server.placed)
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId, quantity=4,
                                          pyramid_max_adds=1, bar_ts=TS + pd.Timedelta(minutes=1)))
    added = [trade for trade in server.placed[before:] if trade.order.action == 'BUY']
    for trade in added:
        ctx.fill(trade)
    ctx.manager.manage_positions()
    ctx.manager.manage_positions()
    return added


def test_today_a_strategys_add_is_refused_and_its_working_stop_left_alone_when_the_ledger_row_is_the_sentinel(
        native, monkeypatch):
    """The add is refused like any other open, so the stop that covers the
    four shares held is not touched. A reader that drops the ledger row
    places the add, and the executor then cancels that stop to place one for
    eight (the control): a working protective order cancelled where today it
    stays working."""
    ctx = native
    _a_holding_of_four_with_its_stop_working(ctx, monkeypatch)
    _the_strategys_account_rows(ctx, ledger_usd=SENTINEL)

    assert _the_strategy_says_buy_again(ctx) == []

    assert _stops(ctx.server) == [('SELL', 4.0, 9.2, 'Submitted')]
    assert ctx.server.client.ib.cancelOrder.call_count == 0
    assert ctx.manager.state.open_position(NATIVE_OWNER, HELD.conId)['quantity'] == 4
    assert sorted(intent['status'] for intent in ctx.manager.intents.all(
        strategy=NATIVE_OWNER, conid=HELD.conId, kind='OPEN')) == ['FILLED', 'REJECTED']


def test_the_same_add_is_placed_and_the_stop_resized_on_an_account_with_the_plain_row_alone(native, monkeypatch):
    """The control."""
    ctx = native
    _a_holding_of_four_with_its_stop_working(ctx, monkeypatch)

    added = _the_strategy_says_buy_again(ctx)

    assert [(trade.order.action, float(trade.order.totalQuantity)) for trade in added] == [('BUY', 4.0)]
    assert _stops(ctx.server) == [('SELL', 4.0, 9.2, 'Cancelled'), ('SELL', 8.0, 9.2, 'Submitted')]
    assert ctx.manager.state.open_position(NATIVE_OWNER, HELD.conId)['quantity'] == 8


# The SDK's resize plan. `mmr resize-positions --max-bound N` over 100 AUDIT
# (1,000 USD) and 50 BHP (2,000 AUD): at 1.42 and 0.91 the book is worth 3,240
# CAD.

def _sdk_over(trader) -> MMR:
    """A real ``MMR`` whose RPC calls land on this trader's real handlers."""
    api = TraderServiceApi(trader)
    rpc = SimpleNamespace(
        get_fx_rates=lambda: api.get_fx_rates(),
        get_trades=lambda: {},
        resize_position=lambda **arguments: asyncio.run(api.resize_position(**arguments)))
    sdk = MMR.__new__(MMR)
    sdk._client = SimpleNamespace(is_setup=True, rpc=lambda **options: rpc)
    return sdk


def _resize_the_book(trader, books, max_bound):
    """The SDK's plan, executed through the server's resize. Returns the plan."""
    books.quote(bhp(), bid=39.0, ask=41.0)
    books.hold(audit(), 100)
    books.hold(bhp(), 50)
    sdk = _sdk_over(trader)
    sdk._contract_map = {'AUDIT': audit(), 'BHP': bhp()}
    sdk.portfolio = lambda: pd.DataFrame([
        dict(account=trader.ib_account, conId=100, symbol='AUDIT', position=100.0, mktPrice=10.0, avgCost=10.0,
             marketValue=1_000.0, currency='USD', unrealizedPNL=0.0, realizedPNL=0.0, dailyPNL=0.0),
        dict(account=trader.ib_account, conId=102, symbol='BHP', position=50.0, mktPrice=40.0, avgCost=40.0,
             marketValue=2_000.0, currency='AUD', unrealizedPNL=0.0, realizedPNL=0.0, dailyPNL=0.0)])
    plan = sdk.compute_resize_plan(max_bound=max_bound)
    executed = sdk.execute_resize_plan(plan)
    assert executed['failures'] == []
    return plan


@pytest.mark.parametrize('max_bound', [2_000.0, 5_000.0], ids=['a-real-trim', 'a-bound-the-book-is-inside'])
def test_today_a_resize_plan_sells_the_whole_book_when_the_ledger_row_is_the_sentinel(tmp_path, max_bound):
    """The SDK values the 1,000 USD position at 2.1 trillion CAD, scales every
    position to zero, and the server sells all of both - also under a bound
    the book is already inside. Each of those orders is a trim the server
    classifies as an exit, so a reader that drops the ledger row changes the
    size of an exit: SELL 39 and SELL 20 under the first bound, nothing under
    the second (the control)."""
    trader, books = _trader(durable_dir=tmp_path)
    _the_ledger_row_is_the_sentinel_beside_a_real_plain_row(trader, books)
    plan = _resize_the_book(trader, books, max_bound)
    shut_down(trader)
    assert plan['current_total'] > 2e12
    assert [row[:4] for row in _sent(trader)] == [(100, 'SELL', 100.0, 'MKT'), (102, 'SELL', 50.0, 'MKT')]


def test_with_readable_rates_a_resize_plan_trims_in_proportion_or_not_at_all(tmp_path):
    """The control."""
    for name in ('trim', 'inside'):
        (tmp_path / name).mkdir()
    trader, books = _trader(durable_dir=tmp_path / 'trim')
    plan = _resize_the_book(trader, books, max_bound=2_000.0)
    shut_down(trader)
    assert plan['current_total'] == pytest.approx(3_240.0)
    assert [row[:4] for row in _sent(trader)] == [(100, 'SELL', 39.0, 'MKT'), (102, 'SELL', 20.0, 'MKT')]

    trader, books = _trader(durable_dir=tmp_path / 'inside')
    plan = _resize_the_book(trader, books, max_bound=5_000.0)
    shut_down(trader)
    assert plan['adjustments'] == [] and _sent(trader) == []


# --------------------------------------------------------------------------
# 3. A forex order whose position cannot be read, with the approver tier on
# --------------------------------------------------------------------------
#
# Not one of the two states above, and inside what the repair says it
# refuses (an order the server calls an open). It is recorded because the
# review found it, and because the order may be the close of a position
# nobody could read.

def _usdcad() -> Forex:
    return Forex('USDCAD', conId=15016062)


async def _sell_usdcad_unread_with_the_tier_on(trader, books, path):
    """SELL 20,000 USD.CAD at 1.35 / 1.37 while the position cannot be read,
    the tier at 50,000 USD and no key. The server classifies an order whose
    position it cannot read as an OPEN, by design; a currency conversion skips
    the margin and concentration checks, so only the tier stands in its way."""
    def positions():
        raise ConnectionError('positions unavailable')

    books.quote(_usdcad(), bid=1.35, ask=1.37)
    trader.get_positions = positions
    trader.approver_required_above_usd = 50_000.0
    trader.approver_key = 'the-approver-key'
    return await place(trader, path, _usdcad(), 'SELL', 20_000)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('state', ['USD-row', 'USD-row-and-NetLiquidation'])
async def test_today_a_forex_order_whose_position_cannot_be_read_is_placed_under_the_tier(tmp_path, path, state):
    """The order is about 27,000 CAD. Divided by a USD row of 2,147,483,647
    that is next to nothing to the tier, and the order is placed without a
    key - as it is on readable rows, where it is about 19,000 USD and under
    the threshold (the control). A reader that drops the sentinel leaves the
    tier with no USD figure for the order, and the tier refuses it: "the
    order notional could not be valued"."""
    options, apply = SENTINEL_STATES[state]
    trader, books = _trader(durable_dir=tmp_path, **options)
    apply(trader, books)
    result = await _sell_usdcad_unread_with_the_tier_on(trader, books, path)
    shut_down(trader)
    assert result.is_success(), result.error
    assert _sent(trader) == [(15016062, 'SELL', 20_000.0, 'MKT', None, None, 'Submitted')]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_same_forex_order_is_placed_on_readable_rows(tmp_path, path):
    """The control."""
    trader, books = _trader(durable_dir=tmp_path)
    result = await _sell_usdcad_unread_with_the_tier_on(trader, books, path)
    shut_down(trader)
    assert result.is_success(), result.error
    assert _sent(trader) == [(15016062, 'SELL', 20_000.0, 'MKT', None, None, 'Submitted')]


# ==========================================================================
# PART 2 - what is wrong with it
# ==========================================================================
#
# Three statements that do not depend on how the owner answers: whichever
# row answers for a currency that has two, and whatever becomes of an exit
# sized from an amount, an unset sentinel is not a rate, the approver tier is
# not divided by one, and a book inside its bound is not sold. Each fails
# today. They are strict, so they say so the day the reader is repaired.

_DECISION_NEEDED = (
    'BUG-17, exchange-rate rows - decision needed (new: returned to the owner by fix unit U03, 2026-12-11). '
    'Trader.fx_rates_to_base believes an unset sentinel in an ExchangeRate / $LEDGER-ExchangeRate row as a rate. '
    'Dropping the row refuses an exit that goes out today and places orders that are refused today (PART 1 of '
    'this file), so the repair is the owner\'s decision.')


@pytest.mark.xfail(strict=True, reason=_DECISION_NEEDED)
@pytest.mark.parametrize('tag', ['ExchangeRate', '$LEDGER-ExchangeRate'])
@pytest.mark.parametrize('text', [SENTINEL, '9223372036854775807', UNSET_DOUBLE],
                         ids=['unset-integer', 'unset-long', 'unset-double'])
def test_an_unset_sentinel_in_the_only_rate_row_of_a_currency_is_not_a_rate(tag, text):
    """The account has ONE row for USD and it holds a sentinel: USD has no
    rate, and a value is converted neither into the base currency through it
    nor out of it. (Which row answers when a currency has two is the question
    PART 1 leaves with the owner; this says nothing about it.)"""
    trader, books = _trader()
    del books.fx['USD']
    rows = books.account_values
    trader.client.ib.accountValues = lambda: rows() + [
        SimpleNamespace(account=trader.ib_account, tag=tag, currency='USD', value=text)]
    rates = trader.fx_rates_to_base()
    into_base = trader.convert_notional(1_000.0, 'USD')
    out_of_base = trader.convert_notional(1_000.0, books.base_currency, 'USD')
    shut_down(trader)
    assert 'USD' not in rates, rates
    assert into_base is None and out_of_base is None


async def _an_aud_order_over_the_tier_without_a_key(trader, books, path):
    """BUY 100 BHP at 41.00 on the CAD account with the tier at 1,000 USD
    and no key: 3,731 CAD, about 2,627 USD."""
    books.quote(bhp(), bid=39.0, ask=41.0)
    trader.approver_required_above_usd = 1_000.0
    trader.approver_key = 'the-approver-key'
    return await place(trader, path, bhp(), 'BUY', 100, limit=41.0)


@pytest.mark.xfail(strict=True, reason=_DECISION_NEEDED)
@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_approver_tier_is_not_divided_away_by_a_sentinel_usd_rate(tmp_path, path):
    """The tier converts INTO USD. Divided by a USD row of 2,147,483,647 an
    order of 2,627 USD is worth a fraction of a cent to it, and goes out
    without a key."""
    trader, books = _trader(durable_dir=tmp_path)
    _the_usd_row_is_the_sentinel(trader, books)
    result = await _an_aud_order_over_the_tier_without_a_key(trader, books, path)
    shut_down(trader)
    assert not result.is_success()
    assert _sent(trader) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_same_order_is_refused_by_the_tier_when_the_usd_row_is_a_rate(tmp_path, path):
    """The control, which holds today."""
    trader, books = _trader(durable_dir=tmp_path)
    result = await _an_aud_order_over_the_tier_without_a_key(trader, books, path)
    shut_down(trader)
    assert not result.is_success()
    assert 'exceeds the approver threshold' in result.error, result.error
    assert _sent(trader) == []


@pytest.mark.xfail(strict=True, reason=_DECISION_NEEDED)
@pytest.mark.parametrize('state', ['USD-row', 'ledger-row-beside-a-real-plain-row'])
def test_a_resize_under_a_bound_the_book_is_inside_sells_nothing(tmp_path, state):
    """The book is worth 3,240 CAD and the bound is 5,000: there is nothing
    to trim. Valued through a sentinel it is worth trillions, and all of it is
    sold. A plan that refuses to value the book is one way of selling nothing;
    a plan with nothing in it is the other."""
    options, apply = SENTINEL_STATES[state]
    trader, books = _trader(durable_dir=tmp_path, **options)
    apply(trader, books)
    try:
        _resize_the_book(trader, books, max_bound=5_000.0)
    except ValueError as refusal:
        assert 'FX rate unavailable' in str(refusal)
    shut_down(trader)
    assert _sent(trader) == []
