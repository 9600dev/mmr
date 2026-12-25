"""An OPENING in a currency the account holds none of is valued at IB's last price of the pair.

IB states an exchange rate only for a currency the account holds. The first share in a new one had no value in the
account's currency, and the risk gate refused it beside a live quote (Toyota, paper, 2026-12-24). The owner's decision
of 2026-12-25: such an opening may be valued at IB's last price of that currency pair, if it is a few days old at most;
openings alone.

The order path here is the real one of ``tests/staged_broker.py`` with the real risk gate: 100,000 CAD, a cap of 10 % a
position, a dollar at 1.40 CAD that the account holds, and 160 yen to the dollar that it does not: 1,000 yen are 8.75 CAD.
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import json
import logging
import math
from types import SimpleNamespace

import pytest
from hypothesis import given, strategies as st
from ib_async import Contract, Forex, Stock

from staged_broker import ACCOUNT, OTHER_ACCOUNT, staged_stack
from trader import mmr_cli as cli
from trader.trading import position_picture
from trader.trading.pair_prices import PairPrices
from trader.trading.pair_rate import (base_per_dollar, checked_base_per_dollar, checked_rate_to_base, dollar_pair,
                                      MAX_AGE_DAYS, NO_CURRENCY_OF_THE_ACCOUNT, rate_to_base)

TOYOTA, NESTLE, PAIR = 7203, 7204, 7205
NOW = dt.datetime(2026, 12, 27, 23, 30, tzinfo=dt.timezone.utc)              # Tokyo opens on Monday morning
FRIDAY = dt.date(2026, 12, 25)


def toyota() -> Contract:
    return Stock('7203', 'SMART', 'JPY', conId=TOYOTA)


def nestle() -> Contract:
    return Stock('NESN', 'SMART', 'CHF', conId=NESTLE)


# ── the rule ─────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('currency, pair', [('JPY', ('USD', 'JPY')), (' hkd ', ('USD', 'HKD')), ('CHF', ('USD', 'CHF')), ('CAD', ('USD', 'CAD')),
                                            ('EUR', ('EUR', 'USD')), ('GBP', ('GBP', 'USD')), ('AUD', ('AUD', 'USD')), ('NZD', ('NZD', 'USD')),
                                            ('USD', None), ('', None), ('BASE', None), ('J1Y', None), ('ЯПН', None)])
def test_the_pair_is_named_as_idealpro_lists_it(currency, pair):
    assert dollar_pair(currency) == pair


@pytest.mark.parametrize('price, dollar_first, worth', [(160.0, True, 0.00875), (1.25, False, 1.75), (0.8, True, 1.75), (7.8, True, 1.4 / 7.8)])
def test_which_way_a_price_is_read(price, dollar_first, worth):
    assert rate_to_base(1.4, price, dollar_first, 1) == checked_rate_to_base(1.4, price, dollar_first, 1) == pytest.approx(worth)


def test_what_a_dollar_is_worth_to_an_account_that_holds_none():
    assert checked_base_per_dollar(1.4, True, 0) == 1.4 and checked_base_per_dollar(1.25, False, 0) == 0.8


@pytest.mark.parametrize('days, used', [(-2, False), (-1, True), (0, True), (4, True), (MAX_AGE_DAYS, True), (MAX_AGE_DAYS + 1, False), (400, False)])
def test_a_price_is_used_for_a_few_days(days, used):
    assert (rate_to_base(1.4, 160.0, True, days) is not None) is (base_per_dollar(1.4, True, days) is not None) is used


@pytest.mark.parametrize('price', [0.0, -1.0, math.nan, math.inf, -math.inf])
def test_what_is_no_price_gives_no_rate(price):
    for first in (True, False):
        assert rate_to_base(1.4, price, first, 0) is None and base_per_dollar(price, first, 0) is None and rate_to_base(price, 1.4, first, 0) is None


@given(st.floats(), st.floats(), st.booleans(), st.integers(-10, 10))
def test_the_contracts_hold_for_every_number(per_dollar, price, dollar_first, days):
    checked_rate_to_base(per_dollar, price, dollar_first, days)
    checked_base_per_dollar(price, dollar_first, days)


# ── an order ─────────────────────────────────────────────────────────────────

@pytest.fixture
def desk(tmp_path):
    """The staged stack for an account in CAD, IB's prices of the pairs, and what was asked of it."""
    stack = staged_stack(tmp_path, gate=True)
    stack.prices = {'USD.JPY': (160.0, FRIDAY), 'USD.CHF': (0.8, FRIDAY), 'USD.CAD': (1.4, FRIDAY)}
    stack.asked, stack.under_the_lock, stack.now = [], [], NOW

    async def last_daily_price(pair, within):
        name = f'{pair.symbol}.{pair.currency}'
        assert (pair.secType, pair.exchange, within) == ('CASH', 'IDEALPRO', PairPrices.WAIT_S)
        stack.asked.append((name, len(stack.broker.sent)))
        stack.under_the_lock += [name] if getattr(stack.trader, '_order_lock_owner', None) is not None else []
        await asyncio.sleep(0)
        if stack.prices.get(name) is None:
            raise LookupError('HMDS query returned no data (IB 162)')
        return stack.prices[name]

    stack.trader.client.last_daily_price = last_daily_price
    stack.trader._pair_prices()._clock = lambda: stack.now.timestamp()
    stack.trader._positions_synced_ib = stack.trader.client.ib               # this connection has read the account's positions
    stack.trader.client.ib.isConnected = lambda: True
    stack.trader.client.ib.positions = lambda account='': stack.broker._position_rows(every_account=True)   # another account's too
    stack.rates = {'USD': '1.4'}
    stack.trader.client.ib.accountValues = lambda: [
        SimpleNamespace(tag='NetLiquidation', currency='CAD', account=ACCOUNT, value='100000'),
        SimpleNamespace(tag='NetLiquidation', currency='EUR', account=OTHER_ACCOUNT, value='9'),
        SimpleNamespace(tag='$LEDGER-ExchangeRate', currency='JPY', account=OTHER_ACCOUNT, value='77'),
        *(SimpleNamespace(tag='$LEDGER-ExchangeRate', currency=name, account=ACCOUNT, value=value) for name, value in stack.rates.items())]
    stack.broker.quote(toyota(), bid=999.0, ask=1000.0, last=1000.0)
    stack.broker.quote(nestle(), bid=79.9, ask=80.0, last=80.0)
    yield stack
    stack.close()
    assert stack.under_the_lock == []           # no question while an order of the account holds the others up


@contextlib.asynccontextmanager
async def _taken_for_an_order(trader, contract, action, **how):
    """What an order does with the price of a pair: asks for it first of all, and may be valued at it later."""
    await trader._learn_the_price_of_a_pair(contract, action, how.get('may_open', True))
    async with trader._priced_by_its_pair(contract, action, **how):
        yield


async def _order(stack, path, contract, action, quantity=None, *, amount=None, limit=None):
    before = len(stack.broker.sent)
    if path == 'direct':
        reply = await stack.api.place_order_simple(contract, action, amount, quantity, limit, market_order=limit is None)
    else:
        spec = {'order_type': 'LIMIT', 'limit_price': limit} if limit else {'order_type': 'MARKET'}
        reply = await stack.api.place_expressive_order(contract, action, quantity, spec)
    return [(sent.action, sent.quantity) for sent in stack.broker.sent[before:]], str(reply.error or '')


def _recorded(stack, event='ORDER_SUBMITTED'):
    return [each.metadata for each in reversed(stack.trader.event_store.query_all(limit=50)) if each.event_type.name == event]


PATHS = pytest.mark.parametrize('path', ['direct', 'expressive'])


@pytest.mark.asyncio
@PATHS
@pytest.mark.parametrize('limit', [None, 1000.0])
async def test_an_opening_is_valued_at_the_price_of_the_pair(desk, path, limit, caplog):
    """1,100 shares at 1,000 yen are 9,625 CAD, under the cap of 10,000; 1,200 are 10,500."""
    with caplog.at_level(logging.INFO):
        assert await _order(desk, path, toyota(), 'BUY', 1100, limit=limit) == ([('BUY', 1100)], '')
    assert desk.asked == [('USD.JPY', 0)]                                    # once, and before anything was sent
    assert "an opening in 7203 (conId 7203) is valued at IB's price of USD.JPY, 160 of 2026-12-25" in caplog.text
    row = _recorded(desk)[-1]
    assert row['notional_evaluable'] is True and row['notional'] == pytest.approx(9625.0)
    desk.broker.sent.clear()
    sent, refused = await _order(desk, path, toyota(), 'BUY', 1200, limit=limit)
    assert sent == [] and 'concentration too high' in refused
    assert len(desk.asked) == 1                                              # what was told a moment ago is used


@pytest.mark.asyncio
@PATHS
async def test_a_short_is_opened_the_same_way(desk, path):
    assert await _order(desk, path, toyota(), 'SELL', 1100) == ([('SELL', 1100)], '')
    assert desk.asked == [('USD.JPY', 0)]


@pytest.mark.asyncio
async def test_an_amount_buys_what_it_pays_for(desk):
    """1,000 CAD are 114,285 yen: 114 shares at 1,000."""
    assert await _order(desk, 'direct', toyota(), 'BUY', amount=1000.0) == ([('BUY', 114)], '')
    assert desk.asked == [('USD.JPY', 0)]


@pytest.mark.asyncio
@PATHS
async def test_the_rate_the_account_states_is_the_one_that_is_used(desk, path):
    desk.rates['JPY'] = '0.005'                                              # 1,900 shares are 9,500 CAD at it, and 16,625 at the pair's
    assert await _order(desk, path, toyota(), 'BUY', 1900) == ([('BUY', 1900)], '')
    assert desk.asked == []


@pytest.mark.asyncio
@PATHS
async def test_a_rate_that_is_stated_later_takes_over(desk, path):
    assert (await _order(desk, path, toyota(), 'BUY', 100))[0] == [('BUY', 100)]
    desk.rates['JPY'] = '0.05'
    sent, refused = await _order(desk, path, toyota(), 'BUY', 1000)
    assert sent == [] and 'concentration too high' in refused


@pytest.mark.asyncio
@PATHS
@pytest.mark.parametrize('price', [None, (160.0, FRIDAY - dt.timedelta(days=4)), (math.nan, FRIDAY), (0.0, FRIDAY), (160.0, FRIDAY + dt.timedelta(days=9))])
async def test_without_a_recent_price_it_is_refused_as_it_was(desk, path, price):
    desk.prices['USD.JPY'] = price
    sent, refused = await _order(desk, path, toyota(), 'BUY', 100)
    assert sent == [] and 'no price available to value the position' in refused
    assert _recorded(desk) == [] and all(row['notional_evaluable'] is False for row in _recorded(desk, 'RISK_GATE_REJECTED'))
    if path == 'direct':
        sent, refused = await _order(desk, path, toyota(), 'BUY', amount=1000.0)
        assert sent == [] and 'FX rate unavailable' in refused


@pytest.mark.asyncio
async def test_a_price_is_asked_for_again_and_the_last_one_kept_while_it_is_recent(desk, caplog):
    assert (await _order(desk, 'expressive', toyota(), 'BUY', 100))[0] == [('BUY', 100)]
    desk.now += dt.timedelta(minutes=14)
    assert (await _order(desk, 'expressive', toyota(), 'BUY', 100))[0] == [('BUY', 100)] and len(desk.asked) == 1
    desk.now += dt.timedelta(minutes=2)
    desk.prices['USD.JPY'] = None
    with caplog.at_level(logging.WARNING):
        assert (await _order(desk, 'expressive', toyota(), 'BUY', 100))[0] == [('BUY', 100)] and len(desk.asked) == 2
    assert 'is used while it is recent' in caplog.text and 'IB 162' in caplog.text
    desk.now += dt.timedelta(days=4)
    sent, refused = await _order(desk, 'expressive', toyota(), 'BUY', 100)
    assert sent == [] and 'no price available to value the position' in refused


@pytest.mark.asyncio
@PATHS
async def test_an_account_without_dollars_asks_for_its_own_currency_too(desk, path):
    """What a franc is worth in CAD goes by the dollar: 0.80 francs and 1.40 CAD for one. 70 shares at 80 francs are 9,800 CAD."""
    desk.rates.clear()
    assert await _order(desk, path, nestle(), 'BUY', 70) == ([('BUY', 70)], '')
    assert sorted(desk.asked) == [('USD.CAD', 0), ('USD.CHF', 0)]
    sent, refused = await _order(desk, path, nestle(), 'BUY', 80)
    assert sent == [] and 'concentration too high' in refused


@pytest.mark.asyncio
async def test_ib_is_waited_for_no_longer_than_the_bound(desk):
    """The adapter is given the bound (asserted in ``desk``); a price that does not come in it is no price."""
    async def slow(_pair, _within):
        raise asyncio.TimeoutError('IB did not answer the request for bars of USD within 4s')
    desk.trader.client.last_daily_price = slow
    sent, refused = await _order(desk, 'expressive', toyota(), 'BUY', 100, limit=1000.0)
    assert sent == [] and 'no price available to value the position' in refused


# ── exits ────────────────────────────────────────────────────────────────────

@pytest.mark.asyncio
@PATHS
@pytest.mark.parametrize('held, action', [(9000, 'SELL'), (-9000, 'BUY')])
@pytest.mark.parametrize('limit', [None, 990.0])
async def test_an_exit_asks_nothing_and_waits_for_nothing(desk, path, held, action, limit):
    """And is recorded as it was: without a value, for the account states no rate - also where an opening before it was told the pair's price."""
    desk.broker.hold(toyota(), held)
    assert (await _order(desk, path, toyota(), action, 9000, limit=limit))[0] == [(action, 9000)]
    assert desk.asked == [] and _recorded(desk)[-1]['notional_evaluable'] is False
    await desk.trader._pair_prices().ask(['JPY'])
    desk.broker.hold(toyota(), held)
    assert (await _order(desk, path, toyota(), action, 10, limit=limit))[0] == [(action, 10)]
    assert _recorded(desk)[-1]['notional_evaluable'] is False


@pytest.mark.asyncio
async def test_an_exit_by_amount_is_answered_as_it_was(desk):
    desk.broker.hold(toyota(), 500)
    await desk.trader._pair_prices().ask(['JPY'])
    desk.asked.clear()
    sent, refused = await _order(desk, 'direct', toyota(), 'SELL', amount=1000.0)
    assert sent == [] and 'FX rate unavailable' in refused and desk.asked == []


@pytest.mark.asyncio
@PATHS
@pytest.mark.parametrize('told_before', [False, True])
async def test_the_part_that_closes_goes_out_and_the_part_that_opens_is_refused(desk, path, told_before):
    """Whatever has been told for an order before it: the opening part went out once the price was known, and was refused until then (the critic, 137)."""
    desk.broker.hold(toyota(), 100)
    if told_before:
        assert (await desk.api.get_opening_rate('JPY'))['rate']
        desk.asked.clear()
    sent, said = await _order(desk, path, toyota(), 'SELL', 160)
    assert sent == [('SELL', 100)] and desk.asked == [] and 'no price available to value the position' in said


def _no_size(desk):
    desk.trader.client.ib.positions = lambda account='': [SimpleNamespace(account=ACCOUNT, contract=toyota(), position=None, avgCost=0.0)]


def _not_synced(desk):
    desk.trader._positions_synced_ib = None


def _unreadable(desk):
    """And the cache behind it is empty: flat, by that."""
    desk.trader.client.ib.positions = lambda account='': 1 / 0


def _link_down(desk):
    desk.trader.client.ib.isConnected = lambda: False


def _a_fill_of_its_own(desk, signed):
    """An order of the trader's own has filled, and the broker's list does not show it yet."""
    now = desk.trader._picture_clock()
    desk.trader._position_pictures()[TOYOTA] = position_picture.after_own_fill(position_picture.FLAT, signed, now, desk.trader.POSITION_PICTURE_WAIT_S, 0.25)


def _a_fill_more(desk, signed):
    trader = desk.trader
    trader._position_pictures()[TOYOTA] = position_picture.after_own_fill(trader._picture_of(TOYOTA), signed, trader._picture_clock(), trader.POSITION_PICTURE_WAIT_S, 0.25)


def _behind(desk):
    _a_fill_of_its_own(desk, 100.0)


@pytest.mark.asyncio
@PATHS
@pytest.mark.parametrize('in_doubt', [_no_size, _not_synced, _unreadable, _link_down, _behind])
async def test_an_order_that_may_be_a_close_waits_for_no_price(desk, path, in_doubt, monkeypatch):
    """A row that states no size reads as nothing held: the sale of the hundred that came back a moment later had waited for USD.JPY (the critic, 138)."""
    monkeypatch.setattr(type(desk.trader), 'POSITION_PICTURE_WAIT_S', 0.05)
    in_doubt(desk)
    assert desk.trader._needs_the_price_of_a_pair(toyota(), 'SELL') is False
    await _order(desk, path, toyota(), 'SELL', 100)
    assert desk.asked == []


def _while_the_quote_is_read(desk, then):
    read = desk.trader.client.get_snapshot

    async def snapshot(*args, **kwargs):
        then()
        return await read(*args, **kwargs)
    desk.trader.client.get_snapshot = snapshot


@pytest.mark.asyncio
@PATHS
async def test_a_holding_that_comes_while_the_order_waits_makes_it_one_through_zero(desk, path):
    """Flat when it was looked at, a hundred held when it had its quote: the hundred are sold and no short of sixty is opened (the critic, 137, a second time)."""
    _while_the_quote_is_read(desk, lambda: desk.broker.hold(toyota(), 100))
    sent, said = await _order(desk, path, toyota(), 'SELL', 160)
    assert sent == [('SELL', 100)] and 'no price available to value the position' in said


@pytest.mark.asyncio
async def test_an_amount_that_has_become_a_reduction_is_answered_as_it_was(desk):
    """700 CAD are 80 shares by the pair, and were sold of the hundred that had come in the meantime (147)."""
    _while_the_quote_is_read(desk, lambda: desk.broker.hold(toyota(), 100))
    sent, said = await _order(desk, 'direct', toyota(), 'SELL', amount=700.0)
    assert sent == [] and 'FX rate unavailable' in said


@pytest.mark.asyncio
@PATHS
async def test_an_order_that_fills_meanwhile_is_not_left_out_of_the_cap(desk, path):
    """700 fill while the next 700 have their quote taken, and the first share of a name is reported 1 to 2 s late: 12,250 CAD went past a cap of
    10,000, for the gate counted 6,125 (the critic, 152). The same order is refused as too large where the first is still working or has been reported."""
    read = desk.trader.client.get_snapshot
    _while_the_quote_is_read(desk, lambda: _a_fill_of_its_own(desk, 700.0))
    sent, said = await _order(desk, path, toyota(), 'BUY', 700)
    assert sent == [] and 'no price available to value the position' in said
    desk.trader.client.get_snapshot = read
    desk.broker.hold(toyota(), 700)
    desk.trader._position_pictures()[TOYOTA] = position_picture.after_positions_read(700.0)
    sent, said = await _order(desk, path, toyota(), 'BUY', 700)
    assert sent == [] and 'concentration too high' in said


@pytest.mark.asyncio
async def test_an_amount_is_not_made_into_shares_beside_a_fill_that_is_not_reported(desk):
    """875 CAD sold a hundred that had been bought a second before (152)."""
    _while_the_quote_is_read(desk, lambda: _a_fill_of_its_own(desk, 100.0))
    sent, said = await _order(desk, 'direct', toyota(), 'SELL', amount=875.0)
    assert sent == [] and 'FX rate unavailable' in said


def _while_ib_is_asked(desk, then):
    """``then`` happens while the price of the pair is asked for, 0.1 s after the question."""
    asked = desk.trader.client.last_daily_price

    async def meanwhile(pair, within):
        await asyncio.sleep(0.1)
        then()
        return await asked(pair, within)
    desk.trader.client.last_daily_price = meanwhile


@pytest.mark.asyncio
@PATHS
@pytest.mark.parametrize('states_its_rate', [False, True])
@pytest.mark.parametrize('size, refused', [(700, 'concentration too high'), (400, '')])
async def test_a_fill_of_the_time_that_ib_was_asked_in_is_waited_for(desk, path, states_its_rate, size, refused):
    """The order before it fills while the price is asked for, and the account may state its own rate for the yen then: at that rate the second 700
    went out, judged on a position without the first (the critic, 152, a second time). It waits for the report now, and is judged with it."""
    loop, trader = asyncio.get_running_loop(), desk.trader
    trader._connection_in_force = lambda: True

    def reported():
        desk.broker.hold(toyota(), 700)
        trader._position_pictures()[TOYOTA] = position_picture.after_position_message(trader._picture_of(TOYOTA), 700.0, trader._picture_clock(), 3.0, 0.25)
        trader._position_picture_changed()

    def filled():
        _a_fill_of_its_own(desk, 700.0)
        desk.rates.update({'JPY': '0.00875'} if states_its_rate else {})
        loop.call_later(0.3, reported)
    _while_ib_is_asked(desk, filled)
    began = loop.time()
    sent, said = await _order(desk, path, toyota(), 'BUY', size)
    assert sent == ([] if refused else [('BUY', size)]) and refused in said
    assert 0.35 < loop.time() - began < 2.5                                  # as long as the report took, and no longer
    from trader.trading import trading_runtime
    assert trading_runtime._PICTURE_WAIT_ENDS.get() is None                  # the next order has its own


@pytest.mark.asyncio
@PATHS
@pytest.mark.parametrize('fails_at', [1, 2])
async def test_a_line_of_the_log_refuses_no_order(desk, path, fails_at, monkeypatch, caplog):
    """What it reads of the account raised, and a hundred shares that had their value were refused for it (the critic, 154)."""
    from trader.trading import trading_runtime
    rows, said = desk.trader.client.ib.accountValues, trading_runtime.Trader._say_the_price_of_a_pair

    def say(trader, contract):
        reads = []

        def values():
            reads.append(1)
            if len(reads) == fails_at:
                raise ConnectionError('no rows')
            return rows()
        trader.client.ib.accountValues = values
        try:
            said(trader, contract)
        finally:
            trader.client.ib.accountValues = rows
    monkeypatch.setattr(trading_runtime.Trader, '_say_the_price_of_a_pair', say)
    with caplog.at_level(logging.INFO):
        assert await _order(desk, path, toyota(), 'BUY', 100) == ([('BUY', 100)], '')
    assert 'is valued at the price of its pair (ConnectionError' in caplog.text                 # it did fail there


@pytest.mark.asyncio
@PATHS
async def test_what_has_become_a_close_while_ib_was_asked_takes_no_quote(desk, path):
    """Flat when the price of the pair was asked for, 700 held when it came: the order only closes now. It went for a quote all the same, the stop
    of the 700 filled during it, and the sale of 700 opened a short (the critic, 155). A close uses no quote: 9915150e asked for none."""
    quotes, read = [], desk.trader.client.get_snapshot

    async def snapshot(*args, **kwargs):
        quotes.append(args)
        return await read(*args, **kwargs)
    desk.trader.client.get_snapshot = snapshot
    _while_ib_is_asked(desk, lambda: desk.broker.hold(toyota(), 700))
    assert (await _order(desk, path, toyota(), 'SELL', 700))[0] == [('SELL', 700)]
    assert desk.asked == [('USD.JPY', 0)] and quotes == []


@pytest.mark.asyncio
@PATHS
@pytest.mark.parametrize('behind_at_once', [True, False])
async def test_an_order_has_one_wait_for_its_position(desk, path, monkeypatch, behind_at_once):
    """A fill before the order, or one of the time in which IB was asked, and more of it during the wait: one bound for all of them (the critic, 157)."""
    loop, trader = asyncio.get_running_loop(), desk.trader
    trader._connection_in_force = lambda: True
    monkeypatch.setattr(type(trader), 'POSITION_PICTURE_WAIT_S', 0.6)

    def reported():
        desk.broker.hold(toyota(), 300)
        trader._position_pictures()[TOYOTA] = position_picture.after_position_message(trader._picture_of(TOYOTA), 300.0, trader._picture_clock(), 0.6, 0.25)
        trader._position_picture_changed()
    if behind_at_once:
        _a_fill_of_its_own(desk, 300.0)
        loop.call_later(0.2, lambda: _a_fill_more(desk, 300.0))              # and more, that is never reported
        loop.call_later(0.4, reported)
    _while_ib_is_asked(desk, lambda: _a_fill_of_its_own(desk, 300.0))        # that is never reported
    waits, wait = [], trader._wait_for_the_position_picture
    trader._wait_for_the_position_picture = lambda contract: waits.append(contract.conId) or wait(contract)
    began = loop.time()
    await _order(desk, path, toyota(), 'BUY', 100)
    assert waits == [toyota().conId] and loop.time() - began > (0.55 if behind_at_once else 0.65)               # 0.6 s for the position, once, after 0.1 for IB


@pytest.mark.asyncio
async def test_what_was_told_for_the_order_before_it_prices_one_that_waited(desk):
    """The second share of a name, a second after the first: it waits for the report, and IB is not asked again."""
    loop, trader = asyncio.get_running_loop(), desk.trader
    trader._connection_in_force = lambda: True
    assert (await _order(desk, 'expressive', toyota(), 'BUY', 100))[0] == [('BUY', 100)]

    def reported():
        desk.broker.hold(toyota(), 100)
        trader._position_pictures()[TOYOTA] = position_picture.after_positions_read(100.0)
        trader._position_picture_changed()
    _a_fill_of_its_own(desk, 100.0)
    loop.call_later(0.2, reported)
    assert await _order(desk, 'expressive', toyota(), 'BUY', 100) == ([('BUY', 100)], '') and len(desk.asked) == 1


@pytest.mark.asyncio
async def test_a_fill_that_is_not_reported_holds_the_price_back_for_the_bound_and_no_longer(desk):
    async with _taken_for_an_order(desk.trader, toyota(), 'BUY'):
        assert desk.trader.convert_at_a_pair_price(1000.0, toyota()) == pytest.approx(8.75)
        _a_fill_of_its_own(desk, 100.0)
        assert desk.trader.convert_at_a_pair_price(1000.0, toyota()) is None
        assert desk.trader._only_opens_by_ibs_list(NESTLE, 'BUY') is True                    # it is a matter of the one instrument
        now = desk.trader._picture_clock()
        desk.trader._picture_clock = lambda: now + desk.trader.POSITION_PICTURE_WAIT_S + 0.1
        assert desk.trader.convert_at_a_pair_price(1000.0, toyota()) == pytest.approx(8.75)


SAID = "the account states no exchange rate for JPY: an opening in 7203 (conId 7203) is valued at IB's price of USD.JPY, 160 of 2026-12-25"


@pytest.mark.asyncio
@PATHS
@pytest.mark.parametrize('meanwhile, times', [(lambda desk: None, 1), (lambda desk: desk.rates.update(JPY='0.009'), 0), (lambda desk: desk.broker.hold(toyota(), 100), 0)])
async def test_what_an_opening_is_valued_at_is_said_where_it_is_used(desk, path, meanwhile, times, caplog):
    """It was said before the order had its quote: of one that was valued at the account's own rate, and of one that had become a close (149)."""
    _while_the_quote_is_read(desk, lambda: meanwhile(desk))
    with caplog.at_level(logging.INFO):
        assert (await _order(desk, path, toyota(), 'SELL', 100))[0] == [('SELL', 100)]
    assert caplog.text.count(SAID) == caplog.text.count('is valued at') == times


@pytest.mark.asyncio
async def test_a_look_before_the_order_says_nothing(desk, caplog):
    """The budget of an approved amount is compared first, in the same words (149)."""
    with caplog.at_level(logging.INFO):
        async with _taken_for_an_order(desk.trader, toyota(), 'BUY', ahead=True):
            assert desk.trader.convert_at_a_pair_price(1000.0, toyota()) == pytest.approx(8.75)
        assert 'is valued at' not in caplog.text
        async with _taken_for_an_order(desk.trader, toyota(), 'BUY'):
            assert desk.trader.convert_at_a_pair_price(1000.0, toyota()) == desk.trader.convert_at_a_pair_price(1000.0, toyota())
    assert caplog.text.count(SAID) == 1


@pytest.mark.asyncio
@PATHS
@pytest.mark.parametrize('fails_at, asks', [(1, 0), (2, 0), (3, 0), (4, 1), (5, 1)])
async def test_a_failure_of_what_the_price_needs_stops_no_order(desk, path, fails_at, asks):
    """The exit of a hundred beside a list of positions that is empty for a moment, and the account's rows raising at any of the reads (138)."""
    rows, reads = desk.trader.client.ib.accountValues, []

    def values():
        reads.append(1)
        if len(reads) == fails_at:
            raise ConnectionError('no rows')
        return rows()
    desk.trader.client.ib.accountValues = values
    listed = desk.trader.client.ib.positions
    desk.broker.hold(toyota(), 100)
    looked = []
    desk.trader.client.ib.positions = lambda account='': looked.append(1) or ([] if len(looked) == 1 else listed(account=account) if account else listed())
    async with _taken_for_an_order(desk.trader, toyota(), 'SELL'):
        pass
    assert len(reads) >= fails_at and len(desk.asked) == asks                # it has failed in there, and stopped nothing
    desk.trader._pair_prices()._told.clear()
    for each in (looked, reads, desk.asked):
        each.clear()
    assert await _order(desk, path, toyota(), 'SELL', 100) == ([('SELL', 100)], '')
    assert len(reads) >= fails_at and len(desk.asked) == asks


@pytest.mark.parametrize('held, side, opens', [(0, 'BUY', True), (0, 'SELL', True), (50, 'BUY', True), (50, 'SELL', False), (-50, 'SELL', True), (-50, 'buy', False), (0, 'HOLD', False), (math.nan, 'SELL', False), (math.nan, 'BUY', False)])
def test_what_opens_whatever_its_size(desk, held, side, opens):
    desk.trader.client.ib.positions = lambda account='': [SimpleNamespace(account=ACCOUNT, contract=toyota(), position=held, avgCost=0.0),
                                                          SimpleNamespace(account=OTHER_ACCOUNT, contract=toyota(), position=-7 if side == 'BUY' else 7, avgCost=0.0)]
    assert desk.trader._needs_the_price_of_a_pair(toyota(), side) is opens
    assert desk.trader._needs_the_price_of_a_pair(Forex('EURJPY', conId=PAIR), side) is False
    desk.rates['JPY'] = '0.009'
    assert desk.trader._needs_the_price_of_a_pair(toyota(), side) is False


@pytest.mark.asyncio
async def test_the_mark_of_an_order_is_gone_after_it(desk):
    """The next order of the same task is not valued at a pair because the one before it was."""
    from trader.trading import trading_runtime
    assert (await _order(desk, 'expressive', toyota(), 'BUY', 100))[0] == [('BUY', 100)]
    assert trading_runtime._AT_A_PAIR_PRICE.get() is None
    assert desk.trader.convert_at_a_pair_price(1000.0, toyota()) is None
    async with _taken_for_an_order(desk.trader, toyota(), 'BUY'):
        assert desk.trader.convert_at_a_pair_price(1000.0, toyota()) == pytest.approx(8.75) and desk.trader.convert_at_a_pair_price(1000.0, nestle()) is None
        desk.broker.hold(toyota(), -100)                                     # it covers now
        assert desk.trader.convert_at_a_pair_price(1000.0, toyota()) is None
    desk.broker.hold(toyota(), 0)
    async with _taken_for_an_order(desk.trader, toyota(), 'BUY', may_open=False):
        assert desk.trader.convert_at_a_pair_price(1000.0, toyota()) is None


@pytest.mark.asyncio
@PATHS
async def test_a_currency_pair_keeps_what_it_had(desk, path):
    """It is not judged by its value: placed, unvalued, and nothing asked."""
    pair = Forex('EURJPY', conId=PAIR)
    desk.broker.quote(pair, bid=176.0, ask=176.1, last=176.0)
    assert (await _order(desk, path, pair, 'BUY', 30000))[0] == [('BUY', 30000)]
    assert desk.asked == [] and _recorded(desk)[-1]['notional_evaluable'] is False


@pytest.mark.asyncio
async def test_the_approver_threshold_is_compared_with_money(desk):
    """2,000 USD are 320,000 yen."""
    desk.trader.approver_required_above_usd, desk.trader.approver_key = 2000.0, 'a-key-nobody-sends'
    assert (await _order(desk, 'expressive', toyota(), 'BUY', 310, limit=1000.0))[0] == [('BUY', 310)]
    sent, refused = await _order(desk, 'expressive', toyota(), 'BUY', 330, limit=1000.0)
    assert sent == [] and 'approver' in refused.lower() and 'could not be valued' not in refused


# ── what the client is told ──────────────────────────────────────────────────

@pytest.mark.asyncio
async def test_the_trader_says_what_an_opening_is_valued_at(desk):
    assert await desk.api.get_opening_rate('USD') == {'rate': 1.4, 'of_the_account': True, 'price': None, 'why': ''}
    assert await desk.api.get_opening_rate(' jpy') == {
        'rate': pytest.approx(0.00875), 'of_the_account': False, 'price': "IB's price of USD.JPY, 160 of 2026-12-25", 'why': ''}
    assert desk.asked == [('USD.JPY', 0)]
    told = await desk.api.get_opening_rate('SEK')
    assert told['rate'] is None and told['why'] == 'the account holds no SEK, and IB gave no price of USD.SEK from the last days'
    desk.rates.clear()                                                       # and no dollars either: its own currency's price is missing, not the yen's
    desk.prices['USD.CAD'] = None
    assert (await desk.api.get_opening_rate('JPY'))['why'] == 'the account holds no JPY, and IB gave no price of USD.CAD from the last days'
    assert (await desk.api.get_opening_rate('USD'))['why'] == 'the account holds no USD, and IB gave no price of USD.CAD from the last days'
    desk.prices['USD.CAD'] = (1.4, FRIDAY)
    assert await desk.api.get_opening_rate('USD') == {'rate': 1.4, 'of_the_account': False, 'price': "IB's price of USD.CAD, 1.4 of 2026-12-25", 'why': ''}
    assert (await desk.api.get_opening_rate('JPY'))['price'] == "IB's price of USD.JPY, 160 of 2026-12-25 and IB's price of USD.CAD, 1.4 of 2026-12-25"
    desk.rates['USD'] = '1.4'
    assert (await desk.api.get_opening_rate('seven'))['why'] == 'SEVEN is no currency IB lists a pair of'
    assert (await desk.api.get_opening_rate(''))['rate'] is None
    assert desk.trader.fx_rates_to_base() == {'CAD': 1.0, 'USD': 1.4}        # and the account's own rates are what they were


@pytest.mark.asyncio
async def test_an_account_that_has_not_told_its_currency_is_no_pair_that_is_missing(desk):
    desk.trader.client.ib.accountValues = lambda: []
    for currency in ('USD', 'JPY'):
        assert 'has not told its own currency yet' in (await desk.api.get_opening_rate(currency))['why']


@pytest.mark.asyncio
async def test_the_rate_for_an_order_is_told_only_while_the_trader_knows_that_it_opens(desk):
    """An amount that a client had taken for an opening, on a list of positions that was empty for a moment, was made into an exit of eighty shares (148)."""
    assert (await desk.api.get_opening_rate('JPY', toyota(), 'SELL'))['rate'] == pytest.approx(0.00875)
    asked = desk.trader.client.last_daily_price
    desk.trader._pair_prices()._told.clear()

    async def meanwhile(pair, within):
        desk.broker.hold(toyota(), 100)
        return await asked(pair, within)
    desk.trader.client.last_daily_price = meanwhile
    assert await desk.api.get_opening_rate('JPY', toyota(), 'SELL') == {
        'rate': None, 'of_the_account': False, 'price': None, 'why': 'the account states no rate for JPY, and it is not known any more that the order only opens'}
    desk.asked.clear()
    told = await desk.api.get_opening_rate('JPY', toyota(), 'SELL')
    assert told['rate'] is None and 'known to open' in told['why'] and desk.asked == []
    assert (await desk.api.get_opening_rate('JPY', toyota(), 'BUY'))['rate'] == pytest.approx(0.00875)       # to add to it
    desk.rates['JPY'] = '0.009'
    assert (await desk.api.get_opening_rate('JPY', toyota(), 'SELL'))['rate'] == 0.009


@pytest.mark.asyncio
async def test_a_rate_the_account_states_while_ib_is_asked_is_the_accounts(desk):
    asked = desk.trader.client.last_daily_price

    async def meanwhile(pair, within):
        desk.rates['JPY'] = '0.009'
        return await asked(pair, within)
    desk.trader.client.last_daily_price = meanwhile
    assert await desk.api.get_opening_rate('JPY') == {'rate': 0.009, 'of_the_account': True, 'price': None, 'why': ''}


@pytest.mark.asyncio
@pytest.mark.parametrize('rows, answer', [
    ([(dt.date(2026, 12, 24), 161.9), (dt.date(2026, 12, 25), 160.0)], (160.0, FRIDAY)),
    ([(FRIDAY, 160.0), (dt.datetime(2026, 12, 28, tzinfo=dt.timezone.utc), None)], (160.0, FRIDAY)),
    ([(FRIDAY, 160.0), (dt.datetime(2026, 12, 28, tzinfo=dt.timezone.utc), 161.0)], (161.0, dt.date(2026, 12, 28))),
    ([(FRIDAY, -1), (FRIDAY, 0)], 'no price in the last five days'), ([], 'HMDS query returned no data \\(IB 162\\)')])
async def test_the_newest_price_of_a_pair_and_its_day(rows, answer):
    from trader.listeners.ibreactive import IBAIORx
    asked = []

    async def bars(*what):
        asked.append(what)
        return SimpleNamespace(rows=[SimpleNamespace(date=day, close=close) for day, close in rows], said=[] if rows else [(162, 'HMDS query returned no data')])
    adapter = IBAIORx.__new__(IBAIORx)
    adapter._history = lambda: SimpleNamespace(bars=bars)
    pair = Contract(secType='CASH', symbol='USD', currency='JPY', exchange='IDEALPRO')
    if isinstance(answer, str):
        with pytest.raises(LookupError, match=answer):
            await adapter.last_daily_price(pair, 4.0)
    else:
        assert await adapter.last_daily_price(pair, 4.0) == answer
    assert asked == [(pair, '5 D', '1 day', 'MIDPOINT', False, 4.0)]


def _sdk(tmp_duckdb_path, told, *, held=0.0, rates=None):
    import test_sdk as fakes
    client = fakes._make_mock_rpc()
    listing = fakes.FakeSecurityDefinition('7203', TOYOTA, exchange='TSEJ', primaryExchange='TSEJ', currency='JPY')
    listing.priceMagnifier = 1
    rpc = client.rpc.return_value
    rpc.resolve_symbol.return_value = [listing]
    ticker = fakes.FakeTicker()
    ticker.last = 1000.0
    rpc.get_opening_quote.return_value = fakes.opening_quote_answer(fakes.live_now(ticker))
    rpc.get_snapshot.return_value = ticker
    rpc.get_fx_rates.return_value = rates or {'CAD': 1.0, 'USD': 1.4}
    rpc.get_opening_rate.side_effect = told if isinstance(told, Exception) else None
    rpc.get_opening_rate.return_value = told
    rpc.get_positions.return_value = [SimpleNamespace(contract=toyota(), position=held, account=ACCOUNT, avgCost=1.0)] if held else []
    mmr = fakes._make_mmr_with_mock(client)
    mmr._container.config.return_value = {'duckdb_path': tmp_duckdb_path}
    return mmr, rpc


TOLD = {'rate': 0.00875, 'of_the_account': False, 'price': "IB's price of USD.JPY, 160 of 2026-12-25", 'why': ''}
NOT_TOLD = {'rate': None, 'of_the_account': False, 'price': None, 'why': 'the account holds no JPY, and IB gave no price of USD.CAD from the last days'}


@pytest.mark.parametrize('action, held, told, rates, shares, asked', [
    ('BUY', 0.0, TOLD, None, 114, 1), ('SELL', 0.0, TOLD, None, 114, 1), ('BUY', 300.0, TOLD, None, 114, 1),
    ('BUY', 0.0, NOT_TOLD, None, None, 1), ('BUY', 0.0, ConnectionError('an older service'), None, None, 1),
    ('SELL', 300.0, TOLD, None, None, 0),                                                    # it reduces: as it was, refused for want of a rate
    ('BUY', 0.0, TOLD, {'CAD': 1.0, 'JPY': 0.01}, 100, 0)])
def test_an_approved_amount_buys_what_it_pays_for(tmp_duckdb_path, action, held, told, rates, shares, asked):
    from trader.common.reactivex import SuccessFail
    from trader.data.proposal_store import ProposalStore
    from trader.trading.proposal import ExecutionSpec, TradeProposal
    mmr, rpc = _sdk(tmp_duckdb_path, told, held=held, rates=rates)
    rpc.place_expressive_order.return_value = SuccessFail.success(obj=[])
    proposal_id = ProposalStore(tmp_duckdb_path).add(TradeProposal(
        symbol='7203', action=action, amount=1000.0, exchange='TSEJ', currency='JPY', execution=ExecutionSpec(order_type='MARKET')))
    result = mmr.approve(proposal_id)
    assert result.is_success() is (shares is not None), result.error
    assert rpc.get_opening_rate.call_count == asked
    if asked:
        (currency, contract, side), _ = rpc.get_opening_rate.call_args
        assert (currency, contract.conId, side) == ('JPY', TOYOTA, action)
    if shares is None:
        assert 'FX rate unavailable' in str(result.error) and not rpc.place_expressive_order.called
    else:
        assert rpc.place_expressive_order.call_args.kwargs['quantity'] == shares


@pytest.mark.parametrize('told, error, said', [
    (TOLD, 'risk gate rejected: no price available to value the position', None),                            # it was the quote that was missing
    (NOT_TOLD, 'risk gate rejected: no price available to value the position', 'gave no price of USD.CAD from the last days: the order could not be valued'),
    (NOT_TOLD, 'risk gate rejected: position concentration too high', None)])
def test_a_refusal_for_want_of_a_rate_says_so(told, error, said):
    """(Before the account has told its own currency there is nothing to buy: the next test.)"""
    mmr = SimpleNamespace(last_resolved=toyota(), _fx_rates=lambda: {'CAD': 1.0}, opening_rate=lambda currency: told)
    note = cli._no_rate_note(mmr, error)
    assert (note is None) if said is None else (said in note and '`mmr sell USDJPY --sectype CASH --market --quantity 30`' in note)


def test_nothing_is_to_be_bought_while_the_account_has_not_told_its_currency():
    mmr = SimpleNamespace(last_resolved=toyota(), _fx_rates=lambda: {}, opening_rate=lambda currency: {**NOT_TOLD, 'why': NO_CURRENCY_OF_THE_ACCOUNT})
    note = str(cli._no_rate_note(mmr, 'risk gate rejected: no price available to value the position'))
    assert 'has not told its own currency yet' in note and 'Try again' in note and 'USDJPY' not in note and 'buy' not in note


def test_an_approved_amount_of_a_pair_is_sized_as_it_was(tmp_duckdb_path):
    """EURJPY for 1,000 CAD had no rate and failed; it bought 649 euros (the critic, 141)."""
    mmr, rpc = _sdk(tmp_duckdb_path, TOLD)
    with pytest.raises(ValueError, match='unavailable'):
        mmr._to_base(1.0, 'JPY', mmr._rates_of_an_opening(Forex('EURJPY'), 'BUY'))
    assert not rpc.get_opening_rate.called and mmr._rates_of_an_opening(toyota(), 'BUY')['JPY'] == 0.00875


@pytest.mark.parametrize('as_json', [True, False])
@pytest.mark.parametrize('error, sent', [('Risk gate rejected: no price available to value the position', False),
                                         ('PARTIAL: flip split: reduction 100 submitted, but the opening remainder of 100 was refused: no price available to value the position', True)])
def test_nobody_is_told_to_try_again_what_went_out_in_part(monkeypatch, capsys, error, sent, as_json):
    """`sell 200` beside 100 held: the hundred were sold, and the screen said "Try again", which sells two hundred more (the critic, 156)."""
    from trader.common.reactivex import SuccessFail
    asked = []
    mmr = SimpleNamespace(last_resolved=toyota(), _fx_rates=lambda: {'CAD': 1.0}, opening_rate=lambda currency: asked.append(currency) or NOT_TOLD)
    monkeypatch.setattr(cli, '_json_mode', as_json)
    cli._print_direct_order(mmr, SuccessFail.fail(error=error), 'SELL', '7203')
    said = ''.join(capsys.readouterr())
    assert len(asked) == (0 if sent else 1) and ('Try again' in ' '.join(said.split())) is not sent


@pytest.mark.parametrize('error, asks', [('Risk gate: no price available to value the position', 1),
                                         ('PARTIAL: flip split: reduction 100 submitted, but the opening remainder of 60 was refused: no price available to value the position', 0)])
def test_the_receipt_of_an_approved_exit_does_not_wait_for_the_advice(monkeypatch, capsys, error, asks):
    """The critic, 140: a hundred were sold, and the answer waited for the price of USD.JPY."""
    from trader.common.reactivex import SuccessFail
    asked = []
    mmr = SimpleNamespace(last_resolved=toyota(), _fx_rates=lambda: {'CAD': 1.0}, opening_rate=lambda currency: asked.append(currency) or NOT_TOLD,
                          approve=lambda *_a, **_k: SuccessFail.fail(error=error))
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_approve(mmr, cli.build_parser().parse_args(['approve', '7']))
    assert len(asked) == asks and json.loads(capsys.readouterr().out)['success'] is False


@pytest.mark.parametrize('words, currency, held, rates, said, borrowed', [
    ('BUY --quantity 100', 'JPY', 0.0, {'CAD': 1.0}, True, True), ('SELL --quantity 100', 'JPY', 0.0, {'CAD': 1.0}, True, False),
    ('BUY --quantity 100', 'JPY', 50.0, {'CAD': 1.0}, True, True), ('SELL --quantity 100', 'JPY', -50.0, {'CAD': 1.0}, True, False),
    # a cover, a sale through zero and a cover through zero: none of them is valued at the price of a pair (139)
    ('BUY --quantity 100', 'JPY', -300.0, {'CAD': 1.0}, False, False), ('SELL --quantity 200', 'JPY', 100.0, {'CAD': 1.0}, False, False),
    ('BUY --quantity 400', 'JPY', -300.0, {'CAD': 1.0}, False, False), ('SELL --quantity 100', 'JPY', 100.0, {'CAD': 1.0}, False, False),
    ('BUY --quantity 100', 'JPY', math.nan, {'CAD': 1.0}, False, False),                     # not known
    ('BUY --quantity 100', 'JPY', 0.0, {'CAD': 1.0, 'JPY': 0.01}, False, False)])
def test_a_proposal_says_what_an_opening_is_valued_at_and_asks_for_nothing(tmp_duckdb_path, monkeypatch, capsys, words, currency, held, rates, said, borrowed):
    """Not IB, not the positions once more (the critic, 139 twice): `propose` stands in front of every exit that is proposed. A short sale borrows no money (143)."""
    mmr, rpc = _sdk(tmp_duckdb_path, TOLD, held=held, rates=rates)
    rpc.get_account_values.return_value = {'NetLiquidation': {'value': '100000', 'currency': 'CAD'}, 'GrossPositionValue': {'value': '0'}, 'BuyingPower': {'value': '200000'}}
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_propose(mmr, cli.build_parser().parse_args(['propose', '7203', *words.split(), '--limit', '1000', '--exchange', 'TSEJ', '--currency', currency]))
    document = json.loads(capsys.readouterr().out)
    notes = [each for each in document.get('notes', ()) if 'holds no JPY' in each]
    assert not rpc.get_opening_rate.called and len(notes) == said and ('borrowed JPY' in ''.join(notes)) is borrowed
    assert not said or "valued at IB's last price of USD.JPY and USD.CAD, a few days old" in notes[0]
    assert (document['data']['leverage'] is None) is ('JPY' not in rates)    # an estimate is not worth a question that an exit would wait for
    read, (other, rpc_other) = rpc.get_positions.call_count, _sdk(tmp_duckdb_path + '2', TOLD, held=held, rates={'CAD': 1.0, 'JPY': 0.01})
    cli._handle_propose(other, cli.build_parser().parse_args(['propose', '7203', *words.split(), '--limit', '1000', '--exchange', 'TSEJ', '--currency', currency]))
    assert read == rpc_other.get_positions.call_count


def test_a_share_in_dollars_that_are_not_held(tmp_duckdb_path, monkeypatch, capsys):
    """The account's own currency is the one that is asked for; `propose` said nothing of it."""
    mmr, rpc = _sdk(tmp_duckdb_path, TOLD, rates={'CAD': 1.0})
    rpc.resolve_symbol.return_value[0].currency = 'USD'
    rpc.get_account_values.return_value = {'NetLiquidation': {'value': '100000', 'currency': 'CAD'}, 'GrossPositionValue': {'value': '0'}, 'BuyingPower': {'value': '200000'}}
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_propose(mmr, cli.build_parser().parse_args(['propose', '7203', 'BUY', '--quantity', '100', '--limit', '10', '--exchange', 'TSEJ', '--currency', 'USD']))
    notes = json.loads(capsys.readouterr().out)['notes']
    assert any("holds no USD: this opening is valued at IB's last price of USD.CAD, a few days old at most" in note and 'borrowed USD' in note for note in notes)


@pytest.mark.parametrize('typed, note', [(['MNQ', 'BUY', '--sectype', 'FUT', '--expiration', '2027-03'], False), (['7203', 'BUY'], True), (['7203', 'BUY', '--expiration', '2027-01-15', '--strike', '3000', '--right', 'C'], False)])
def test_only_shares_are_paid_for_with_borrowed_money(typed, note):
    args = cli.build_parser().parse_args(['propose', *typed, '--quantity', '1', '--limit', '3'])
    said = str(cli._not_held_note(SimpleNamespace(currency_without_a_rate='JPY', pairs_that_price_it=('USD.JPY',), held_at_the_proposal=0.0), args))
    assert 'holds no JPY' in said and ('borrowed' in said) is note
    assert cli._not_held_note(SimpleNamespace(currency_without_a_rate='', held_at_the_proposal=0.0), args) is None and cli._not_held_note(SimpleNamespace(), args) is None


NO_LIVE_DATA = 'reqId: 10399, errorCode: 354, errorString: Requested market data is not subscribed. Check API status by selecting the Account menu'


@pytest.mark.parametrize('words, held, noted, rates_read', [
    ('BUY --quantity 100 --limit 1000', 0.0, True, 1), ('BUY --quantity 100 --market', 0.0, True, 1), ('SELL --quantity 100 --limit 1000', 0.0, True, 1),
    ('SELL --quantity 100 --market', 100.0, False, 0)])                                       # an exit asks for no quote, and for nothing else than it did
def test_a_proposal_on_a_market_without_live_data_says_both(tmp_duckdb_path, monkeypatch, capsys, words, held, noted, rates_read):
    """Tokyo on the paper account, 2026-12-25: the quote was refused, and with it went all that is read after it: the proposal was made without a word
    of the yen that the account does not hold, and of the quote it did not get."""
    mmr, rpc = _sdk(tmp_duckdb_path, TOLD, held=held, rates={'CAD': 1.0, 'USD': 1.4})
    rpc.get_account_values.return_value = {'NetLiquidation': {'value': '100000', 'currency': 'CAD'}, 'GrossPositionValue': {'value': '0'}, 'BuyingPower': {'value': '200000'}}

    def refused(*_args, **_kwargs):
        raise RuntimeError(NO_LIVE_DATA)
    mmr.snapshot = refused
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_propose(mmr, cli.build_parser().parse_args(['propose', '7203', *words.split(), '--exchange', 'TSEJ', '--currency', 'JPY']))
    document = json.loads(capsys.readouterr().out)
    said = ' '.join(document.get('notes', ()))
    assert document['data']['proposal_id'] and ("valued at IB's last price of USD.JPY" in said) is noted
    assert ('made without a quote (Requested market data is not subscribed.)' in said) is noted and rpc.get_fx_rates.call_count == rates_read
