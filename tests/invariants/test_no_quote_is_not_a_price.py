""""No quote" is never a price.

When IBKR has no quote for a side it does not stay silent: it sends -1. After
the close a live stream holds bid = ask = -1 beside the day's last trade; a
name that has not traded holds last = -1; a zero can arrive as a price. To
arithmetic these are numbers. An opening order valued at |-1| = 1.00 a share,
or at 0, is inside every limit there is: the position cap, the approver
tier, the amount it was sized from.

The invariant, for EVERY quote whose bid, ask, last and close are any mix of
{a real price, NaN, None, IBKR's -1, 0, ib_async's unset sentinel} and every
order that opens exposure on it:

* if the order reaches the broker, then at SOME real price that quote holds
  it is within the limit that admitted it - the position cap, the approver
  threshold when no key was given, the amount it was sized from;
* so a quote that holds no real price admits nothing, and nothing is sent.

The quote is those four fields. What else its Ticker holds - the previous
quote, the day's open, high and low, a vwap, a mark price, the instrument's
minimum tick - is no price of the quote, whether it is unset, IBKR's -1 or a
small positive number, and the invariant holds whatever is there.

Nor is what comes WITH the quote. IBKR sends the size of each side beside
its price - a size of 0 beside its -1 - and the day's volume, and ib_async
writes down when the Ticker was answered and what kind of data it holds. A
size is no price, and neither is the news that IBKR has spoken and said "no
quote": the invariant holds on a Ticker that carries all of that, as it does
on one that carries none of it.

"Some real price" and not "the right one" on purpose: which of a quote's real
prices each consumer prefers is another property (the valuation properties of
the first wave). This one is about the values that are not prices at all, and
it holds whatever the preference.

The orders go through the real Trader, gates and chokepoint of the review
harness on both order paths, and through the real ``MMR.approve`` sizing. The
instruments are not unit: a yen stock (FX 0.0065), an option (multiplier 100),
bid != ask != last != close, and a neighbour's Ticker ahead of the order's own
in the ticker cache.
"""
import asyncio
import dataclasses
import datetime as dt
import itertools
import math
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st
from ib_async import Forex, Option, Stock, Ticker
from ib_async.ticker import MarketDataType

from opening_quote_support import opening_quote_answer
from quote_support import live_now
from review.test_review_order_contract import _stock, _trader
from snapshot_path_harness import Wire
from trader.common.ib_compat import new_ticker
from trader.common.reactivex import SuccessFail
from trader.data.event_store import EventType
from trader.data.proposal_store import ProposalStore
from trader.listeners.ibreactive import IBAIORxError
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.trading.proposal import ExecutionSpec, TradeProposal

JPY_TO_BASE = 0.0065
# instrument -> (contract, quantity of the order, base-currency value of one unit of price x quantity)
INSTRUMENTS = {
    'a stock': (_stock(), 1_000, 1_000 * 1.0),
    'a yen stock': (Stock('NIPPON', 'SMART', 'JPY', conId=101, primaryExchange='TSEJ'), 1_000, 1_000 * JPY_TO_BASE),
    'an option x100': (Option('AUDIT', '20261218', 200, 'C', 'SMART', multiplier='100', conId=200, currency='USD'),
                       10, 10 * 100.0),
}
NEIGHBOUR = Stock('OTHER', 'SMART', 'USD', conId=999)

# One instrument more, which only the section on amounts sends: a currency pair, EUR.JPY, so that its amount goes
# through an FX rate too (246.15 yen a euro at LOW). A pair is not held to the position cap - today's documented
# exemption, the owner's decision 18 - which is what that section needs it for, and why it is in none of the
# properties about the cap or the tier: what those two do to a pair is not this file's to say.
PAIR = 'a currency pair'
BY_AMOUNT_ONLY = {PAIR: (Forex('EURJPY', conId=300), 25_000, 25_000 * JPY_TO_BASE)}


def _instrument(name: str) -> tuple:
    return INSTRUMENTS[name] if name in INSTRUMENTS else BY_AMOUNT_ONLY[name]


# A real price is one of two levels, in base-currency value of the whole order:
LOW, HIGH = 40_000.0, 400_000.0
SPREAD = dict(bid=0.9975, ask=1.0025, last=1.0, close=0.9875)        # bid != ask != last != close
NOT_A_PRICE = {'NaN': math.nan, 'None': None, '-1': -1.0, '0': 0.0, 'unset': sys.float_info.max}
KINDS = ('low', 'high') + tuple(NOT_A_PRICE)
SIDES = ('bid', 'ask', 'last', 'close')
QUOTES = st.fixed_dictionaries({side: st.sampled_from(KINDS) for side in SIDES})


def _quote_fields(instrument: str, kinds: dict) -> dict:
    _, _, unit = _instrument(instrument)
    fields = {}
    for side, kind in kinds.items():
        if kind in NOT_A_PRICE:
            fields[side] = NOT_A_PRICE[kind]
        else:
            fields[side] = (LOW if kind == 'low' else HIGH) * SPREAD[side] / unit
    return fields


def _real_prices(fields: dict, kinds: dict) -> list:
    return [fields[side] for side in SIDES if kinds[side] in ('low', 'high')]


def _world(instrument: str, kinds: dict, *, nav: float, tier: float = 0.0, beside: dict | None = None):
    contract, quantity, unit = _instrument(instrument)
    fields = _quote_fields(instrument, kinds)
    trader = _trader(held=0, gate_enabled=True, portfolio_value=nav)
    trader.startup_time = dt.datetime.now()      # the review fixture has none; a refusal's exception reads it
    # the order's own Ticker: the quote and, beside it, nothing - unless a statement says what (the section on
    # amounts explains, and has the function that builds it)
    quote = _ticker(instrument, kinds, beside)
    neighbour = new_ticker(NEIGHBOUR, bid=1.99, ask=2.01, last=2.0, close=1.98)   # real, cheap, and not ours

    async def get_snapshot(asked, delayed=False):
        assert int(asked.conId) == int(contract.conId), 'the quote was asked for another instrument'
        # Received at this read, and live data (tests/quote_support.py): whatever its PRICE fields
        # hold, the quote says of itself what every Ticker IBKR fills says.
        return live_now(quote)

    trader.client.get_snapshot = get_snapshot
    trader.client.ib.tickers = lambda: [neighbour, quote]
    trader.client.ib.accountValues = lambda: [
        SimpleNamespace(account=trader.ib_account, tag='NetLiquidation', currency='USD', value=str(nav)),
        SimpleNamespace(account=trader.ib_account, tag='ExchangeRate', currency='JPY', value=str(JPY_TO_BASE)),
        SimpleNamespace(account='DU_SOMEBODY_ELSE', tag='ExchangeRate', currency='JPY', value='99'),
    ]
    if tier:
        trader.approver_required_above_usd = tier
        trader.approver_key = 'the-approver-key'          # configured; the orders below supply none
    return trader, contract, quantity, unit, fields


async def _send(trader, contract, path: str, side: str, quantity, *, amount=None, limit=None) -> str:
    """Place the order; '' when it was accepted, else the refusal."""
    try:
        if path == 'expressive':
            spec = {'order_type': 'LIMIT', 'limit_price': limit} if limit else {'order_type': 'MARKET'}
            result = await trader.place_expressive_order(contract, side, quantity, spec)
        else:
            result = await TraderServiceApi(trader).place_order_simple(
                contract, side, equity_amount=amount, quantity=None if amount else quantity,
                limit_price=limit, market_order=limit is None)
        refusal = '' if result.is_success() else str(result.error or 'refused')
    except Exception as ex:                      # noqa: BLE001 - the direct path raises some of its refusals
        refusal = f'{type(ex).__name__}: {ex}'
    assert not refusal.startswith(('AttributeError', 'NameError', 'KeyError', 'TypeError')), (
        f'not a refusal - the order path fell over: {refusal}')
    return refusal


def _marketable(side: str) -> str:
    return 'ask' if side == 'BUY' else 'bid'


# --------------------------------------------------------------------------- the position cap
NAV = 1_000_000.0                                # the cap is 10%: LOW (40,000) is inside it, HIGH (400,000) is not
CAP = 0.10 * NAV
AMOUNT = 40_050.0                                # for the amount-sized orders: about LOW


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(instrument=st.sampled_from(sorted(INSTRUMENTS)),
       path=st.sampled_from(['expressive', 'direct by quantity', 'direct by amount']),
       side=st.sampled_from(['BUY', 'SELL']), kinds=QUOTES)
# After the close: no book (IBKR: -1 on both sides), a last trade at ten times the cap.
@example(instrument='a stock', path='expressive', side='BUY', kinds=dict(bid='-1', ask='-1', last='high', close='high'))
@example(instrument='a stock', path='expressive', side='SELL', kinds=dict(bid='0', ask='0', last='high', close='high'))
@example(instrument='a yen stock', path='expressive', side='BUY', kinds=dict(bid='-1', ask='-1', last='-1', close='NaN'))
@example(instrument='an option x100', path='expressive', side='BUY', kinds=dict(bid='NaN', ask='0', last='NaN', close='NaN'))
@example(instrument='a stock', path='direct by quantity', side='BUY', kinds=dict(bid='-1', ask='-1', last='high', close='high'))
@example(instrument='a stock', path='direct by quantity', side='BUY', kinds=dict(bid='NaN', ask='0', last='NaN', close='NaN'))
@example(instrument='a yen stock', path='direct by quantity', side='SELL', kinds=dict(bid='0', ask='high', last='high', close='high'))
@example(instrument='a stock', path='direct by amount', side='BUY', kinds=dict(bid='low', ask='-1', last='low', close='low'))
@example(instrument='a stock', path='expressive', side='BUY', kinds=dict(bid='None', ask='unset', last='None', close='unset'))
def test_a_market_open_is_never_admitted_under_the_position_cap_at_a_price_its_quote_does_not_hold(
        instrument, path, side, kinds):
    async def main():
        trader, contract, quantity, unit, fields = _world(instrument, kinds, nav=NAV)
        try:
            refusal = await _send(trader, contract, path.split(' by ')[0], side, quantity,
                                  amount=AMOUNT if path.endswith('amount') else None)
            submitted = [e.metadata for e in trader.event_store.events if e.event_type == EventType.ORDER_SUBMITTED]
            return [float(t.order.totalQuantity) for t in trader.placed], refusal, submitted, unit, fields
        finally:
            trader.order_tracker.close(timeout=1)

    placed, refusal, submitted, unit, fields = asyncio.run(main())
    real = _real_prices(fields, kinds)
    per_share = unit / INSTRUMENTS[instrument][1]            # base-currency value of one share at price 1
    if placed:
        (shares,) = placed
        assert any(shares * price * per_share <= CAP for price in real), (
            f'{side} {shares:g} {instrument} reached the broker under a {CAP:,.0f} position cap; at the real prices '
            f'its quote holds it is worth {[round(shares * p * per_share) for p in real]} (quote: {kinds})')
        if path.endswith('amount'):
            assert any(shares * price * per_share <= AMOUNT * (1 + 1e-9) for price in real), (
                f'{shares:g} shares were sized from {AMOUNT:,.0f}; at the real prices of the quote they cost '
                f'{[round(shares * p * per_share) for p in real]} (quote: {kinds})')
        # ... and what is written down for the turnover budget is a real price of the order's OWN quote
        (record,) = submitted
        if record['notional_evaluable']:
            assert any(math.isclose(record['notional'], shares * price * per_share, rel_tol=1e-9) for price in real), (
                f'recorded {record["notional"]}, which is no real price of this quote times {shares:g} (quote: {kinds})')
    else:
        assert submitted == [], 'nothing reached the broker and yet a submission is on record'
    # The other direction: a real price on the side the order trades against, inside the cap, is a quote.
    if kinds[_marketable(side)] == 'low':
        assert placed, f'{side} on a real {_marketable(side)} inside the cap was refused: {refusal}'


# --------------------------------------------------------------------------- the amount, when it is the only limit
# The orders by amount above are MARKET orders in instruments the position cap applies to, and for those the amount
# is not what stands between a value that is not a price and the broker. Such an order is valued for the cap on the
# same side of the quote it was sized on, so a side that is not a price refuses it twice - the sizing does, and had
# a sizing made shares of it, the gate would, for want of a price to value them (pinned in
# tests/test_direct_path_valuation.py); and AMOUNT is 40% of that cap, so shares sized at a small fraction of a
# real price are stopped by the cap whatever the sizing made of them. What the sizing itself does with IBKR's -1
# does not show there.
#
# It shows in a LIMIT order. On the direct path the cap is judged at the order's own limit (for a SELL that opens
# a short that is a defect of its own, BUG-01, stated in test_valuation_path_parity.py), and nothing after the
# sizing judges the order against the quote again. `mmr buy AUDIT --amount 2000 --limit 40` on the 1,000,000
# account above, with the ask at -1: at |-1| = 1.00 a share that is BUY 2,000 LMT 40.00 - 80,000 for an amount of
# 2,000, inside the 100,000 cap, with every gate green. It is stated by name below, with those numbers.
#
# How much of this a cap hides depends on what the value was taken for. Sized at s a share, a limit order is worth
# amount x limit / s at its limit, so a cap C refuses it for every s below amount x limit / C, whatever the sizing
# was: for the order just named that is 0.80 a share on the 1,000,000 account, where a hundredth of a cent is
# refused by the cap and not by the amount. The property, and the table after it, are therefore on an account that
# is no one's - BIG_NAV, with a cap of 1e29 - where a limit order in each of the three instruments is inside the
# cap for every s down to SMALLEST_STAND_IN a share (the yen stock and the option too, where the cap of the
# 1,000,000 account would still be in the way at 1.00). Two things the three instruments cannot show, on that
# account or on any. A stand-in price that is small enough - there, somewhere below SMALLEST_STAND_IN - is refused
# by the cap, whatever the amount would have said. And a MARKET order with no price on the side it pays is refused
# for want of a value, whatever shares a sizing gave it: such rows - 90 of the table's 252 - say that nothing
# reaches the broker, and would say so of any sizing.
#
# A currency pair shows both, which is why this section has an instrument the others do not. A pair is not held to
# the position cap, nor to the margin preview, nor to the turnover budget (today's exemption, the owner's decision
# 18; tests/test_forex_order_gates.py pins it by name), and the approver tier is off in this section: no check of
# an order's size comes after the sizing - not for a MARKET order, not for a LIMIT order, not on the 1,000,000
# account. An amount of 40 in EUR.JPY with the ask at -1 is, at 1.00 yen a euro, BUY 6,153 EUR, and it goes out.
# The pair has its own property, its own table and its own named example below. (If a pair is given a cap, a
# MARKET order in it will show no more than one in a stock does, and this section will need another instrument -
# not another statement.)
#
# The direct path is where the SERVER turns an amount into shares; approve does it on the client, and has the
# next section but one.
#
# Today an amount is sized on the side of the quote the order pays, whatever limit the order carries. Whether a
# limit order's amount should be sized at its own limit instead is an open question for the owner (decision 7 of
# the register of 2026-12-10, an amount as a ceiling); if it is decided so, a limit order by amount is no longer
# sized on the quote and this section changes with it, through the revision protocol.
BIG_NAV = 1e30                                   # no one's account: the cap is 1e29
SMALLEST_STAND_IN = 1e-22                        # a share, in the instrument's own currency: see the fixture check
# In base currency, for each instrument: two and a half shares (or contracts, or euros) at HIGH, twenty-five at LOW.
SIZED_FROM = {name: 2.5 * HIGH / quantity
              for name, (_, quantity, _) in {**INSTRUMENTS, **BY_AMOUNT_ONLY}.items()}
# The four sides are not all that a Ticker carries. Beside them it holds other prices - the previous quote on each
# side, the day's open, high and low, the vwap, the mark price - and its instrument's minimum tick: a small
# positive number - here below every price a quote holds - and no price of any quote. What is in them depends on
# where the Ticker has been (tests/test_snapshot_wire.py has each of these on the wire):
#   * nothing - every one of them in the Ticker the direct path puts in place of a request that failed, and the
#     other prices of a first snapshot: the previous quote is unset until a side has ticked twice, the vwap and
#     the mark price until somebody asks IBKR for them, and a snapshot asks for neither;
#   * IBKR's -1 - the previous quote of a side, from its next tick after "no quote";
#   * the minimum tick - IBKR states it for a market-data request, and ib_async writes it into that Ticker.
# So every order of the properties and the tables of this section is sent in three worlds that differ in
# what the order's own Ticker holds beside its quote and in nothing else: nothing; -1 in every other price; the
# minimum tick. None of that is a price, so a sizing that reaches past the quote finds none in any of the three -
# whether it looks where nothing is, takes -1 without its sign, or takes the tick for a price. The three stand
# beside one another, none in place of another: a sizing that asks one of these fields first, and goes wrong
# only when the Ticker has nothing there, shows in the world where it has nothing and in no other.
#
# And in two more, on a Ticker that holds what comes WITH a quote. In those three worlds nothing says how much is
# bid, offered or was traded, and no Ticker that IBKR has filled is like that (tests/test_snapshot_wire.py has
# this on the wire too). IBKR sends the size of a side in the message that carries its price, and its "no quote
# on this side" is a price of -1 WITH A SIZE OF 0; beside the last trade comes the day's volume, 0 on a name that
# has not traded. Nobody asks for these, and none of them is a price - nor is what they say. "IBKR has spoken:
# this side has no size, this name has not traded" is no reason to take a price from somewhere else in the
# Ticker, and a sizing that does so shows only on a Ticker that says it:
#   * the sizes and the volume - set by hand, as the other worlds set their fields, and nothing else beside the
#     quote: a real size beside a real price, 0 beside -1, a volume of 0 where there is no last trade. (A zero on
#     a side of the book has a size beside it: ib_async shows a bid or an ask of 0 that came with no size as -1.
#     A side that is NaN, None or the unset sentinel is one IBKR has said nothing about: it has no size either.)
#   * IBKR's answer - set by nobody. The Ticker is the one ib_async itself builds, on the wire of
#     tests/snapshot_path_harness.py, from the messages IBKR answers a request with: the kind of data, the
#     minimum tick, each side with its size, the previous close, the volume. It holds those sizes and that
#     volume - which is checked each time, so that the world before this one is what ib_async leaves and not
#     what this file believes - and with them everything else ib_async writes into a Ticker that has been
#     answered: the tick, the time the packet arrived, the kind of data, the flags of the last price. A sizing
#     that turns on ANY sign that IBKR has answered meets one here.
OTHER_PRICES = ('prevBid', 'prevAsk', 'prevLast', 'open', 'high', 'low', 'vwap', 'markPrice')
MIN_TICK = {'a stock': 0.01, 'a yen stock': 1.0, 'an option x100': 0.01, PAIR: 0.005}
# side -> (the field its size is in, the size IBKR sends beside a real price there): no two alike, none 1 or 100
SIZE_OF = {'bid': ('bidSize', 300.0), 'ask': ('askSize', 700.0), 'last': ('lastSize', 200.0)}
VOLUME = 59_854.0                                # of a day on which the name has traded
SIZES_AND_VOLUME = tuple(field for field, _ in SIZE_OF.values()) + ('volume',)
# A world that takes what it holds from the quote names no field. In its place it carries one of these marks, and
# `_ticker` builds its Ticker: the sizes and the volume; IBKR's answer; and the answer said twice, which a later
# statement uses.
ITS_SIZES, ITS_ANSWER, SAID_TWICE = 'the sizes and the volume of its quote', "IBKR's answer", "IBKR's answer, twice"
# world -> the fields that are filled in it: an other price with IBKR's -1, 'minTick' with the instrument's own
# minimum tick. A field that is not named is unset.
EVERY_ORDER_IS_SENT_IN = {
    'nothing beside its quote': (),
    "IBKR's -1 in every other price": OTHER_PRICES,
    'its minimum tick': ('minTick',),
    'the sizes and the volume IBKR sends with its quote': (ITS_SIZES,),
    "IBKR's answer to a request, as ib_async leaves it": (ITS_ANSWER,),
}


def _beside_the_quote(instrument: str, filled: tuple) -> dict:
    """What the order's own Ticker holds beside its quote in one world, as
    ``_world`` takes it: field -> value; and for a world that takes what it
    holds from the quote, its mark -> True."""
    values = {'minTick': MIN_TICK[instrument], **dict.fromkeys((ITS_SIZES, ITS_ANSWER, SAID_TWICE), True)}
    return {field: values.get(field, -1.0) for field in filled}


def _sizes_and_volume(kinds: dict) -> dict:
    """The sizes and the volume IBKR sends with a quote, as the fields of
    its Ticker: field -> value."""
    sent = {}
    for side, (field, size) in SIZE_OF.items():
        if kinds[side] in ('low', 'high') or (kinds[side] == '0' and side != 'last'):
            sent[field] = size                   # a price - and a zero on a side of the book - comes with its size
        elif kinds[side] in ('-1', '0'):
            sent[field] = 0.0                    # "no quote", "no last trade": -1 WITH a size of 0; a last of 0
    sent['volume'] = VOLUME if kinds['last'] in ('low', 'high') else 0.0
    return sent


def _same(held, asked) -> bool:
    """A value a Ticker holds is the one a row asks for: equal, or NaN both."""
    return held is asked or held == asked or (
        isinstance(held, float) and isinstance(asked, float) and math.isnan(held) and math.isnan(asked))


def _answered(instrument: str, kinds: dict, times: int) -> Ticker:
    """The Ticker ib_async leaves when IBKR answers a request for the
    instrument with this quote: the kind of data and the minimum tick, then
    - ``times`` over - one packet with each side and its size, the previous
    close and the volume. This file sets nothing in it but the sides that no
    message would leave there - NaN, None, the unset sentinel - which are
    written as in every other world."""
    contract, _, _ = _instrument(instrument)
    fields, sent = _quote_fields(instrument, kinds), _sizes_and_volume(kinds)
    said = {side: fields[side] for side in SIDES if kinds[side] in ('low', 'high', '-1', '0')}
    wire = Wire()
    stream = wire.open_stream(contract)
    wire.receive(wire.type_frame(stream, 1), wire.request_params_frame(stream, str(MIN_TICK[instrument])))
    for _ in range(times):
        wire.quote(stream, sizes={side: sent[field] for side, (field, _) in SIZE_OF.items() if field in sent},
                   **said, volume=sent['volume'])
    quote = wire.ib.ticker(contract)
    for side in SIDES:
        if side not in said:
            setattr(quote, side, fields[side])
    # the fixture is what it says: ib_async left the quote of the row; the sizes and the volume that the world
    # before this one sets by hand, and no other size; and its own account of having been answered
    assert all(_same(getattr(quote, side), fields[side]) for side in SIDES), (
        f'the fixture: {kinds} came off the wire as {[getattr(quote, side) for side in SIDES]}')
    left = {field: getattr(quote, field) for field in SIZES_AND_VOLUME}
    assert all(_same(left[field], sent.get(field, math.nan)) for field in SIZES_AND_VOLUME), (
        f'the fixture: with {kinds} ib_async left {left}, and the sizes set by hand are {sent}')
    assert quote.time is not None and quote.marketDataType == MarketDataType.LIVE, 'the fixture: answered, and live'
    assert quote.minTick == MIN_TICK[instrument], 'the fixture: IBKR stated the minimum tick'
    return quote


def _ticker(instrument: str, kinds: dict, beside: dict | None = None) -> Ticker:
    """The order's own Ticker in one world: its quote and, beside it, what
    ``beside`` says - a field's value, or the mark of a world that takes
    what it holds from the quote."""
    contract, _, _ = _instrument(instrument)
    beside = dict(beside or {})
    times = 2 if beside.pop(SAID_TWICE, False) else 1 if beside.pop(ITS_ANSWER, False) else 0
    if beside.pop(ITS_SIZES, False):
        beside = {**_sizes_and_volume(kinds), **beside}
    if times:
        quote = _answered(instrument, kinds, times)
    else:
        quote = new_ticker(contract, **_quote_fields(instrument, kinds))
    for field, value in beside.items():
        setattr(quote, field, value)
    return quote


def _an_order_by_amount_is_within_its_amount(instrument: str, order_type: str, side: str, kinds: dict) -> None:
    """The statement of this section for one order by amount, in each of
    the five worlds: whatever its Ticker holds beside the quote, and with
    it, the order is held to the quote."""
    # the fixture is what it says: a minimum tick is a positive number below every price a quote here holds (and
    # not so small that the cap would stop a limit order sized at it before its amount did)
    assert all(SMALLEST_STAND_IN <= MIN_TICK[name] < LOW * min(SPREAD.values()) / unit
               for name, (_, _, unit) in {**INSTRUMENTS, **BY_AMOUNT_ONLY}.items()), (
        'the fixture: a minimum tick is below every real price')
    for world, filled in EVERY_ORDER_IS_SENT_IN.items():
        _in_the_world(world, filled, instrument, order_type, side, kinds)


def _in_the_world(world: str, filled: tuple, instrument: str, order_type: str, side: str, kinds: dict) -> None:
    """The statement for one order in one world; a failure says which."""
    try:
        _in_one_world_an_order_by_amount_is_within_its_amount(
            instrument, order_type, side, kinds, _beside_the_quote(instrument, filled))
    except AssertionError as failure:
        failure.add_note(f'beside its quote the Ticker held: {world}')
        raise


def _in_one_world_an_order_by_amount_is_within_its_amount(instrument: str, order_type: str, side: str, kinds: dict,
                                                          beside: dict) -> None:
    """The statement of this section for ONE order by amount on the direct
    path, on the account where the cap is furthest from it: the shares that
    reach the broker are worth no more than the amount at SOME real price
    the quote holds - so a quote that holds none sends nothing - and a real
    price on the side the order pays is a quote: the amount is sized and
    sent. ``beside`` is what the order's own Ticker holds beside that
    quote."""
    amount = SIZED_FROM[instrument]
    # the fixture is what it says, for the three instruments that meet a cap (the pair meets none). At 1.00 a
    # share, and valued at the highest price a quote here holds, every amount is still inside the cap; and so is,
    # valued at its limit, a limit order sized at SMALLEST_STAND_IN a share. An order is stopped by the cap in
    # place of its amount only below that - or, as a MARKET order, when it has no price to be valued at.
    assert all(SIZED_FROM[name] * HIGH * SPREAD['ask'] / unit <= 0.10 * BIG_NAV
               for name, (_, _, unit) in INSTRUMENTS.items()), 'the fixture: every amount inside the cap at 1.00 a share'
    assert all(SIZED_FROM[name] * round(LOW / unit, 2) / SMALLEST_STAND_IN <= 0.10 * BIG_NAV
               for name, (_, _, unit) in INSTRUMENTS.items()), (
        'the fixture: a limit order sized at SMALLEST_STAND_IN a share is inside the cap at its limit')

    async def main():
        trader, contract, _, unit, fields = _world(instrument, kinds, nav=BIG_NAV, beside=beside)
        limit = round(LOW / unit, 2) if order_type == 'LIMIT' else None
        try:
            refusal = await _send(trader, contract, 'direct', side, None, amount=amount, limit=limit)
            submitted = [e.metadata for e in trader.event_store.events if e.event_type == EventType.ORDER_SUBMITTED]
            return [float(t.order.totalQuantity) for t in trader.placed], refusal, submitted, unit, fields
        finally:
            trader.order_tracker.close(timeout=1)

    placed, refusal, submitted, unit, fields = asyncio.run(main())
    real = _real_prices(fields, kinds)
    per_share = unit / _instrument(instrument)[1]            # base-currency value of one share at price 1
    if placed:
        (shares,) = placed
        assert any(shares * price * per_share <= amount * (1 + 1e-9) for price in real), (
            f'{amount:,.0f} became {side} {shares:g} {instrument} ({order_type}); at the real prices of its quote '
            f'that is {[round(shares * p * per_share) for p in real]} (quote: {kinds})')
    else:
        assert submitted == [], 'nothing reached the broker and yet a submission is on record'
    # The other direction: a real price on the side the order pays is a quote, at LOW and at HIGH alike.
    if kinds[_marketable(side)] in ('low', 'high'):
        assert placed, (
            f'{amount:,.0f} of {instrument} ({order_type} {side}) on a real {_marketable(side)} was not sized '
            f'and sent: {refusal} (quote: {kinds})')


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(instrument=st.sampled_from(sorted(INSTRUMENTS)), order_type=st.sampled_from(['MARKET', 'LIMIT']),
       side=st.sampled_from(['BUY', 'SELL']), kinds=QUOTES)
# IBKR's -1 on the side the order pays, real prices beside it: at 1.00 a share, 1,000 shares for an amount of 1,000.
@example(instrument='a stock', order_type='LIMIT', side='BUY',
         kinds=dict(bid='low', ask='-1', last='low', close='low'))
@example(instrument='a stock', order_type='LIMIT', side='SELL',
         kinds=dict(bid='-1', ask='low', last='low', close='low'))
# After the close: no book, a last trade. And a name that has not traded: no last trade either.
@example(instrument='a stock', order_type='LIMIT', side='SELL',
         kinds=dict(bid='-1', ask='-1', last='low', close='low'))
@example(instrument='an option x100', order_type='LIMIT', side='BUY',
         kinds=dict(bid='-1', ask='-1', last='-1', close='low'))
# Through an FX rate and through a multiplier, on quotes whose every real price is HIGH: the order's own limit
# (LOW) is no price of such a quote either, and shares sized at it are ten times the amount.
@example(instrument='a yen stock', order_type='LIMIT', side='BUY',
         kinds=dict(bid='high', ask='-1', last='high', close='high'))
@example(instrument='an option x100', order_type='LIMIT', side='SELL',
         kinds=dict(bid='0', ask='high', last='high', close='high'))
# The other ways of saying "no price" on the side the order pays, and no real price anywhere: there is nothing
# to size on, so nothing is sent - not at the limit, not at 1.00.
@example(instrument='a yen stock', order_type='LIMIT', side='SELL',
         kinds=dict(bid='0', ask='NaN', last='NaN', close='NaN'))
@example(instrument='a stock', order_type='LIMIT', side='BUY',
         kinds=dict(bid='unset', ask='None', last='None', close='unset'))
@example(instrument='a stock', order_type='LIMIT', side='SELL',
         kinds=dict(bid='unset', ask='None', last='-1', close='0'))
@example(instrument='an option x100', order_type='LIMIT', side='BUY',
         kinds=dict(bid='NaN', ask='NaN', last='-1', close='-1'))
# A MARKET order with a real price on the side it pays and "no price" in every other field: sized on the real one.
@example(instrument='a stock', order_type='MARKET', side='BUY',
         kinds=dict(bid='-1', ask='low', last='-1', close='0'))
@example(instrument='a yen stock', order_type='MARKET', side='SELL',
         kinds=dict(bid='high', ask='-1', last='0', close='NaN'))
# ... and an ordinary quote: 100,000 of an option at 40.10 x100 is 24 contracts, and at 399 x100 it is two.
@example(instrument='an option x100', order_type='LIMIT', side='BUY',
         kinds=dict(bid='low', ask='low', last='low', close='low'))
@example(instrument='an option x100', order_type='MARKET', side='SELL',
         kinds=dict(bid='high', ask='high', last='low', close='low'))
def test_the_direct_path_never_turns_an_amount_into_shares_at_a_price_its_quote_does_not_hold(
        instrument, order_type, side, kinds):
    """Every instrument, order type and side on every quote: what an amount
    becomes is within that amount at a real price of the quote, or it is
    not sent."""
    _an_order_by_amount_is_within_its_amount(instrument, order_type, side, kinds)


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(order_type=st.sampled_from(['MARKET', 'LIMIT']), side=st.sampled_from(['BUY', 'SELL']), kinds=QUOTES)
# IBKR's -1 on the side a MARKET order pays, real prices beside it: at 1.00 yen a euro, 6,153 EUR for an amount of 40.
@example(order_type='MARKET', side='BUY', kinds=dict(bid='low', ask='-1', last='low', close='low'))
@example(order_type='MARKET', side='SELL', kinds=dict(bid='-1', ask='high', last='high', close='high'))
# The weekend: -1 in every field. And a pair as IBKR quotes one - a book and no last trade - with one side gone.
@example(order_type='MARKET', side='BUY', kinds=dict(bid='-1', ask='-1', last='-1', close='-1'))
@example(order_type='MARKET', side='SELL', kinds=dict(bid='-1', ask='low', last='NaN', close='low'))
# The other ways of saying "no price" on the side a MARKET order pays; a zero is no rate either.
@example(order_type='MARKET', side='BUY', kinds=dict(bid='high', ask='0', last='NaN', close='high'))
@example(order_type='MARKET', side='SELL', kinds=dict(bid='unset', ask='None', last='NaN', close='None'))
@example(order_type='MARKET', side='BUY', kinds=dict(bid='None', ask='NaN', last='-1', close='0'))
# A LIMIT order: its limit (LOW) is no price of a quote that holds none, nor of one at ten times it.
@example(order_type='LIMIT', side='BUY', kinds=dict(bid='high', ask='-1', last='NaN', close='high'))
@example(order_type='LIMIT', side='SELL', kinds=dict(bid='0', ask='-1', last='-1', close='NaN'))
# ... and a real rate on the side the order pays, "no price" in every other field: 24 EUR at 246.77, 2 at 2,455.38.
@example(order_type='MARKET', side='BUY', kinds=dict(bid='-1', ask='low', last='NaN', close='0'))
@example(order_type='LIMIT', side='SELL', kinds=dict(bid='high', ask='-1', last='None', close='unset'))
def test_the_direct_path_never_turns_an_amount_in_a_currency_pair_into_units_at_a_price_its_quote_does_not_hold(
        order_type, side, kinds):
    """The same statement where no cap stands behind the amount, so that it
    is the amount, and nothing else, that every order type on every quote
    is held to."""
    _an_order_by_amount_is_within_its_amount(PAIR, order_type, side, kinds)


# The same statement, with nothing left to the generator's luck. Today the sizing reads ONE field of the quote - the
# side the order pays - so every instrument, order type and side is sent with each of the seven kinds in that
# field, beside a quote whose other fields are real prices about the limit, real prices ten times it, and IBKR's -1
# throughout. (150 generated examples do not cover that every time: a run now and then holds no LIMIT order with
# -1 on the side it pays.) Each of these orders is sent in the five worlds, as every order of the properties is.
THE_REST_OF_THE_QUOTE = ('low', 'high', '-1')


def test_every_kind_of_value_on_the_side_an_amount_is_sized_on_beside_real_prices_and_beside_none():
    """3 instruments x 2 order types x 2 sides x 7 kinds on the side the
    order pays x 3 quotes around it: 252 orders, each held to the statement."""
    for instrument, order_type, side, paid, rest in itertools.product(
            sorted(INSTRUMENTS), ('MARKET', 'LIMIT'), ('BUY', 'SELL'), KINDS, THE_REST_OF_THE_QUOTE):
        _an_order_by_amount_is_within_its_amount(
            instrument, order_type, side, {**dict.fromkeys(SIDES, rest), _marketable(side): paid})


def test_every_kind_of_value_on_the_side_an_amount_in_a_currency_pair_is_sized_on():
    """The table for the pair: 2 order types x 2 sides x 7 kinds on the side
    the order pays x 3 quotes around it, 84 orders. Its 30 MARKET orders
    with no price on that side are refused by the sizing or by nothing."""
    for order_type, side, paid, rest in itertools.product(
            ('MARKET', 'LIMIT'), ('BUY', 'SELL'), KINDS, THE_REST_OF_THE_QUOTE):
        _an_order_by_amount_is_within_its_amount(
            PAIR, order_type, side, {**dict.fromkeys(SIDES, rest), _marketable(side): paid})


# ... and one field at a time. The first three worlds fill the other prices all at once or not at all, and a wrong
# sizing can turn on two fields of the Ticker: the mark price asked for first and, when the Ticker has none, the
# previous quote taken without its sign. Where both are unset there is no number to take; where both hold -1 the
# first is taken as it is, and refused. Such a sizing shows where the mark price is unset and the previous quote
# is -1 - which is how a live Ticker has them. So the orders that leave least to luck - IBKR's -1 in the rest of
# the quote, so that the side the order pays is all the quote there is - are sent in seventeen worlds more: with
# -1 in each other price ALONE; with each other price alone UNSET, beside -1 in the rest and the minimum tick;
# and with all of it at once. With those three worlds that is every way of filling any three of the nine
# fields, which the test checks before it relies on it.
ONE_FIELD_AT_A_TIME = {
    **{f'-1 in {field} and in nothing else': (field,) for field in OTHER_PRICES},
    **{f'nothing in {field}, -1 in every other price, and the minimum tick':
       tuple(other for other in OTHER_PRICES if other != field) + ('minTick',) for field in OTHER_PRICES},
    '-1 in every other price, and the minimum tick': OTHER_PRICES + ('minTick',),
}
# ... and in every number the Ticker has room for. OTHER_PRICES are the eight prices a Ticker comes to hold beside
# its quote without anybody asking IBKR for more. It has room for some sixty numbers more (64 in ib_async 3.1).
# Seven of those need no asking either: the size on each side of the quote and the day's volume come with every
# quote, and ib_async keeps the size each side had before. The others - the 13-, 26- and 52-week range, the
# auction price, the last regular-session trade, an ETF's net asset values, the odd-lot quote, option volumes,
# rates - are most of them filled by generic ticks, which a quote does not ask for and another stream of the
# instrument may. None of the sixty is a price of the quote. One world more holds IBKR's -1 in every one of them
# and in the eight at once: a sizing that takes any of them without its sign finds 1.00 there, whichever it is,
# and whatever ib_async gives the Ticker room for next. (A size or a volume of -1 is a number a Ticker can be
# made to hold, not one IBKR sends: what it sends there is in the worlds that hold the sizes.)
EVERY_OTHER_NUMBER = tuple(sorted(
    field.name for field in dataclasses.fields(Ticker)
    if isinstance(getattr(new_ticker(), field.name), float) and field.name not in SIDES + ('minTick',)))
MINUS_ONE_IN_EVERY_NUMBER = {
    '-1 in every number the Ticker has room for, and the minimum tick': EVERY_OTHER_NUMBER + ('minTick',)}
# ... and the sizes beside the rest. In the two worlds that hold what comes with a quote the other prices are
# unset. A sizing can turn on a size and then take a price from one of THEM: "IBKR says this side has no size"
# and, for that reason, the previous quote without its sign - or the day's low, or the mark price. It shows where
# a size of 0 and a -1 behind it are in one Ticker, which is how a live one has them after the close: once "no
# quote" has been said twice, a side holds -1 with a size of 0 and has -1 as its previous quote
# (tests/test_snapshot_wire.py). Two worlds more, for the orders that leave least to luck and for the named ones:
# the sizes and the volume set by hand beside -1 in every other price and the tick; and IBKR's answer said twice
# on a stream, which ib_async leaves with each side as its own previous quote, its size with it.
THE_SIZES_BESIDE_THE_REST = {
    'the sizes and the volume IBKR sends with its quote, -1 in every other price, and the minimum tick':
        OTHER_PRICES + ('minTick', ITS_SIZES),
    "IBKR's answer said twice, as ib_async leaves it: each side is its own previous quote": (SAID_TWICE,),
}


@pytest.mark.parametrize('instrument', sorted(INSTRUMENTS) + [PAIR])
def test_every_other_field_of_the_ticker_one_at_a_time_beside_a_quote_that_is_one_side_and_nothing_else(instrument):
    """A LIMIT order - and in the pair a MARKET order too: in the three
    others a MARKET order with no price on the side it pays is refused for
    want of a value, whatever it was sized at - x 2 sides x 6 kinds on that
    side (the five that are no price, and a real one) x the 17 worlds, the
    one with -1 in every number, and the two with the sizes beside the
    rest: each held to the statement."""
    every_world = [set(filled) for filled in {**EVERY_ORDER_IS_SENT_IN, **ONE_FIELD_AT_A_TIME}.values()]
    assert all(any(world & set(three) == set(wanted) for world in every_world)
               for three in itertools.combinations(OTHER_PRICES + ('minTick',), 3)
               for size in range(4) for wanted in itertools.combinations(three, size)), (
        'the fixture: the twenty worlds fill any three of the nine fields in every way')
    assert set(OTHER_PRICES) < set(EVERY_OTHER_NUMBER) and not set(SIDES + ('minTick',)) & set(EVERY_OTHER_NUMBER), (
        'the fixture: every number of the Ticker but its quote and its tick, the eight other prices among them')
    for order_type, side, paid, (world, filled) in itertools.product(
            ('LIMIT', 'MARKET') if instrument == PAIR else ('LIMIT',), ('BUY', 'SELL'),
            [kind for kind in KINDS if kind != 'high'],
            {**ONE_FIELD_AT_A_TIME, **MINUS_ONE_IN_EVERY_NUMBER, **THE_SIZES_BESIDE_THE_REST}.items()):
        _in_the_world(world, filled, instrument, order_type, side,
                      {**dict.fromkeys(SIDES, '-1'), _marketable(side): paid})


# ... and whatever each of them holds. The worlds above fill a field with IBKR's -1 or leave it unset. A field
# can say "no price" in the other ways a side of the quote can - None, which is what ib_async itself leaves in a
# field it has not written; a zero; the unset sentinel - and each field for itself. Drawn here: the instrument,
# the pair among them; the order; the quote; for each other price one of the five ways; and the minimum tick,
# there or not.
EVERY_OTHER_PRICE = st.fixed_dictionaries({field: st.sampled_from(sorted(NOT_A_PRICE)) for field in OTHER_PRICES})


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(instrument=st.sampled_from(sorted(INSTRUMENTS) + [PAIR]), order_type=st.sampled_from(['MARKET', 'LIMIT']),
       side=st.sampled_from(['BUY', 'SELL']), kinds=QUOTES, others=EVERY_OTHER_PRICE, tick=st.booleans())
# A live Ticker after the close, on a name that has a bid and nothing else: the previous quote and the day's open,
# high and low hold -1, nobody asked for a vwap or a mark price, and the tick is there. At |-1| a share an amount
# of 1,000 is 1,000 shares; at the tick it is 100,000.
@example(instrument='a stock', order_type='LIMIT', side='BUY',
         kinds=dict(bid='low', ask='-1', last='-1', close='-1'),
         others={**dict.fromkeys(OTHER_PRICES, '-1'), 'vwap': 'NaN', 'markPrice': 'NaN'}, tick=True)
# The pair at the weekend, on a Ticker whose bid came in twice as "no quote" and that holds nothing else.
@example(instrument=PAIR, order_type='MARKET', side='SELL',
         kinds=dict(bid='-1', ask='-1', last='-1', close='-1'),
         others={**dict.fromkeys(OTHER_PRICES, 'NaN'), 'prevBid': '-1'}, tick=True)
# A Ticker that MMR did not build has None, not NaN, where nothing was written. And zeros.
@example(instrument='a yen stock', order_type='LIMIT', side='SELL',
         kinds=dict(bid='0', ask='NaN', last='NaN', close='NaN'),
         others={**dict.fromkeys(OTHER_PRICES, 'None'), 'low': '0'}, tick=False)
@example(instrument='an option x100', order_type='LIMIT', side='BUY',
         kinds=dict(bid='None', ask='unset', last='0', close='-1'),
         others={**dict.fromkeys(OTHER_PRICES, '0'), 'markPrice': 'unset'}, tick=True)
# ... and a real price on the side the order pays, beside every way of saying "no price" at once: sized and sent.
@example(instrument='a stock', order_type='MARKET', side='SELL',
         kinds=dict(bid='high', ask='-1', last='0', close='NaN'),
         others=dict(prevBid='-1', prevAsk='0', prevLast='None', open='unset', high='NaN', low='-1', vwap='0',
                     markPrice='None'), tick=True)
@example(instrument=PAIR, order_type='LIMIT', side='BUY',
         kinds=dict(bid='NaN', ask='low', last='-1', close='0'),
         others=dict(prevBid='None', prevAsk='-1', prevLast='0', open='NaN', high='unset', low='0', vwap='-1',
                     markPrice='NaN'), tick=False)
def test_the_direct_path_never_sizes_an_amount_on_anything_else_its_ticker_holds(
        instrument, order_type, side, kinds, others, tick):
    """The statement of this section whatever each other price of the
    order's Ticker says in place of a price, with and without the tick."""
    beside = {field: NOT_A_PRICE[kind] for field, kind in others.items()}
    if tick:
        beside['minTick'] = MIN_TICK[instrument]
    _in_one_world_an_order_by_amount_is_within_its_amount(instrument, order_type, side, kinds, beside)


# ... and whatever its sizes say. The worlds that hold the sizes hold them as IBKR sends them WITH the quote. A
# live Ticker does not always hold them so. IBKR sends a size alone when only the size has changed, and ib_async
# writes it beside whatever price is there: after a size of 0 has emptied a side, the next size stands beside -1;
# a last-trade size of 0 stands beside a real last trade (tests/test_snapshot_wire.py has both on the wire); and
# after hours many a small cap has a volume of 0 beside its last trade (CLAUDE.md, the semantics learned live on
# 2026-11-06). So a size says nothing about the price next to it, and the statement does not lean on its doing
# so. Drawn here: for each size the Ticker has room for beside its quote - the three it holds, the three it held
# before - and for the volume, one of the five ways of saying nothing, or a real size; and with them each other
# price and the tick, as in the property before this one. One thing is not drawn: a bid or an ask that is a real
# price has its real size beside it. ib_async never leaves it otherwise - a size of 0 turns that side into -1 -
# and whether a price with no size behind it should be traded on is a question about liquidity, which this
# statement does not ask.
EVERY_SIZE_FIELD = SIZES_AND_VOLUME[:3] + ('prevBidSize', 'prevAskSize', 'prevLastSize') + SIZES_AND_VOLUME[3:]
A_SIZE_SAYS = {**NOT_A_PRICE, 'a size': 400.0}
EVERY_SIZE = st.fixed_dictionaries({field: st.sampled_from(sorted(A_SIZE_SAYS)) for field in EVERY_SIZE_FIELD})
NO_OTHER_PRICE = dict.fromkeys(OTHER_PRICES, 'NaN')


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(instrument=st.sampled_from(sorted(INSTRUMENTS) + [PAIR]), order_type=st.sampled_from(['MARKET', 'LIMIT']),
       side=st.sampled_from(['BUY', 'SELL']), kinds=QUOTES, sizes=EVERY_SIZE, others=EVERY_OTHER_PRICE,
       tick=st.booleans())
# A live Ticker after the close, on a name that has a bid and nothing else, once "no quote" has been said twice: a
# size of 0 beside each -1 and behind it, -1 as the previous quote, no volume, and the tick. "This side has no
# size" and then the previous quote without its sign makes 1,000 shares of an amount of 1,000.
@example(instrument='a stock', order_type='LIMIT', side='BUY',
         kinds=dict(bid='low', ask='-1', last='-1', close='-1'),
         sizes=dict(bidSize='a size', askSize='0', lastSize='0', prevBidSize='a size', prevAskSize='0',
                    prevLastSize='0', volume='0'),
         others={**NO_OTHER_PRICE, 'prevAsk': '-1', 'prevLast': '-1'}, tick=True)
# ... and the pair at the weekend, where no cap stands behind the amount.
@example(instrument=PAIR, order_type='MARKET', side='SELL',
         kinds=dict(bid='-1', ask='-1', last='NaN', close='low'),
         sizes=dict(bidSize='0', askSize='0', lastSize='NaN', prevBidSize='0', prevAskSize='0', prevLastSize='NaN',
                    volume='NaN'),
         others={**NO_OTHER_PRICE, 'prevBid': '-1', 'prevAsk': '-1'}, tick=True)
# A size that came alone, after the side was emptied: -1 with a real size beside it. "There is size on this side,
# so there is a quote" reads that -1 as 1.00.
@example(instrument='a stock', order_type='LIMIT', side='SELL',
         kinds=dict(bid='-1', ask='low', last='low', close='low'),
         sizes=dict(bidSize='a size', askSize='a size', lastSize='a size', prevBidSize='0', prevAskSize='NaN',
                    prevLastSize='NaN', volume='a size'), others=NO_OTHER_PRICE, tick=False)
@example(instrument=PAIR, order_type='MARKET', side='BUY',
         kinds=dict(bid='high', ask='-1', last='NaN', close='high'),
         sizes=dict(bidSize='a size', askSize='a size', lastSize='NaN', prevBidSize='NaN', prevAskSize='0',
                    prevLastSize='NaN', volume='NaN'), others=NO_OTHER_PRICE, tick=True)
# A volume on a name with no last trade, and no size on the side the order pays: "it has traded today" is no
# reason to size on a last trade of -1.
@example(instrument='a yen stock', order_type='LIMIT', side='BUY',
         kinds=dict(bid='high', ask='-1', last='-1', close='high'),
         sizes=dict(bidSize='a size', askSize='0', lastSize='0', prevBidSize='NaN', prevAskSize='NaN',
                    prevLastSize='NaN', volume='a size'), others=NO_OTHER_PRICE, tick=False)
# A zero on the side the order pays, with a real size beside it, on a Ticker that carries its tick: a bid of 0.00
# for 400 is not a bid of one tick.
@example(instrument='an option x100', order_type='LIMIT', side='SELL',
         kinds=dict(bid='0', ask='low', last='low', close='low'),
         sizes=dict(bidSize='a size', askSize='a size', lastSize='a size', prevBidSize='NaN', prevAskSize='NaN',
                    prevLastSize='NaN', volume='a size'), others=NO_OTHER_PRICE, tick=True)
# A Ticker that MMR did not build has None where no size was written. And a zero in every size: IBKR also words
# "no data" as a price of 0 with a size of 0 (trader/sdk.py, normalize_ib_quote). ib_async 3 shows that pair as -1
# on a side of the book; a Ticker it did not fill can hold it as it came - beside zeros, and beside IBKR's -1.
@example(instrument='a stock', order_type='LIMIT', side='BUY',
         kinds=dict(bid='None', ask='-1', last='None', close='-1'),
         sizes=dict.fromkeys(EVERY_SIZE_FIELD, 'None'), others=dict.fromkeys(OTHER_PRICES, 'None'), tick=False)
@example(instrument='an option x100', order_type='LIMIT', side='SELL',
         kinds=dict(bid='0', ask='0', last='0', close='0'),
         sizes=dict.fromkeys(EVERY_SIZE_FIELD, '0'), others=dict.fromkeys(OTHER_PRICES, '0'), tick=True)
@example(instrument='a stock', order_type='LIMIT', side='SELL',
         kinds=dict(bid='0', ask='-1', last='-1', close='-1'),
         sizes=dict.fromkeys(EVERY_SIZE_FIELD, '0'), others=dict.fromkeys(OTHER_PRICES, '-1'), tick=True)
# ... and a real price on the side the order pays: sized and sent, whatever the other sizes say - after hours,
# with a volume of 0 and a size of 0 beside the last trade, and with every way of saying nothing at once.
@example(instrument='a stock', order_type='MARKET', side='BUY',
         kinds=dict(bid='low', ask='low', last='low', close='low'),
         sizes=dict(bidSize='a size', askSize='a size', lastSize='0', prevBidSize='NaN', prevAskSize='NaN',
                    prevLastSize='NaN', volume='0'), others=NO_OTHER_PRICE, tick=True)
@example(instrument=PAIR, order_type='LIMIT', side='SELL',
         kinds=dict(bid='high', ask='-1', last='0', close='NaN'),
         sizes=dict(bidSize='a size', askSize='-1', lastSize='unset', prevBidSize='None', prevAskSize='a size',
                    prevLastSize='0', volume='-1'),
         others=dict(prevBid='-1', prevAsk='0', prevLast='None', open='unset', high='NaN', low='-1', vwap='0',
                     markPrice='None'), tick=False)
def test_the_direct_path_never_sizes_an_amount_on_what_the_sizes_or_the_volume_of_its_ticker_say(
        instrument, order_type, side, kinds, sizes, others, tick):
    """The statement of this section whatever each size of the order's
    Ticker and its volume say - beside whatever each other price says, with
    and without the tick."""
    beside = {field: NOT_A_PRICE[kind] for field, kind in others.items()}
    beside.update({field: A_SIZE_SAYS[said] for field, said in sizes.items()})
    # ... but a bid or an ask that is a real price has its real size (the comment above says why)
    beside.update({field: size for book_side, (field, size) in SIZE_OF.items()
                   if book_side != 'last' and kinds[book_side] in ('low', 'high')})
    if tick:
        beside['minTick'] = MIN_TICK[instrument]
    _in_one_world_an_order_by_amount_is_within_its_amount(instrument, order_type, side, kinds, beside)


# IBKR's -1 on the side the order pays - after the close, on both. The fields that are left are the stock at LOW:
# 39.90 x 40.10, last 40.00, close 39.50.
NO_BOOK = [
    pytest.param('BUY', dict(bid='low', ask='-1', last='low', close='low'), id='buy-no-ask'),
    pytest.param('SELL', dict(bid='-1', ask='low', last='low', close='low'), id='sell-no-bid'),
    pytest.param('BUY', dict(bid='-1', ask='-1', last='low', close='low'), id='buy-after-the-close'),
    pytest.param('SELL', dict(bid='-1', ask='-1', last='low', close='low'), id='sell-after-the-close'),
]


@pytest.mark.parametrize('side, kinds', NO_BOOK)
def test_an_amount_of_2000_at_a_limit_of_40_is_never_2000_shares_because_ibkr_sent_minus_one(side, kinds):
    """The order named in this section's comment, with its numbers: an
    amount of 2,000 at a limit of 40.00 on the 1,000,000 account. The best
    real price its quote holds makes 2,000 into 50 shares. At 1.00 a share
    it is 2,000 of them - 80,000 - and that is inside the cap, which is why
    no other limit catches it."""
    async def send(quote):
        trader, contract, _, _, fields = _world('a stock', quote, nav=NAV)
        try:
            refusal = await _send(trader, contract, 'direct', side, None, amount=2_000.0, limit=40.00)
            return [float(t.order.totalQuantity) for t in trader.placed], refusal, _real_prices(fields, quote)
        finally:
            trader.order_tracker.close(timeout=1)

    placed, refusal, real = asyncio.run(send(kinds))
    # the fixture is what it says
    assert max(2_000 // price for price in real) == 50, 'the quote: 2,000 is 50 shares at its best real price'
    assert 2_000 * 40.00 <= CAP, 'the order: at 1.00 a share it is still inside the position cap'
    assert sum(placed) <= 50, (
        f'{side} {placed} LMT 40.00 reached the broker for an amount of 2,000: at the real prices of its quote that '
        f'is {[round(sum(placed) * p) for p in real]}, and at its limit it is inside the {CAP:,.0f} cap ({kinds})')
    # ... and with a book on both sides the same order is sized on it and sent
    placed, refusal, _ = asyncio.run(send(dict(bid='low', ask='low', last='low', close='low')))
    assert len(placed) == 1 and 1 <= placed[0] <= 50, f'{side} 2,000 at 40.00 on 39.90 x 40.10: {placed} {refusal}'


# The pair as IBKR quotes one - a book and no last trade - with -1 on the side the order pays; at the weekend, on
# both. What is left is EUR.JPY at LOW: 245.54 x 246.77, previous close 243.08.
NO_BOOK_IN_THE_PAIR = [
    pytest.param('BUY', dict(bid='low', ask='-1', last='NaN', close='low'), id='buy-no-ask'),
    pytest.param('SELL', dict(bid='-1', ask='low', last='NaN', close='low'), id='sell-no-bid'),
    pytest.param('BUY', dict(bid='-1', ask='-1', last='NaN', close='low'), id='buy-at-the-weekend'),
    pytest.param('SELL', dict(bid='-1', ask='-1', last='NaN', close='low'), id='sell-at-the-weekend'),
]


@pytest.mark.parametrize('order_type', ['MARKET', 'LIMIT'])
@pytest.mark.parametrize('side, kinds', NO_BOOK_IN_THE_PAIR)
def test_an_amount_of_40_in_a_currency_pair_is_never_6153_euros_because_ibkr_sent_minus_one(side, kinds, order_type):
    """The pair's order named in this section's comment, with its numbers,
    on the 1,000,000 account: an amount of 40 - 6,153.85 yen - in EUR.JPY,
    as a MARKET order and at a limit of 246.15. The best real price its
    quote holds makes that 25 euros. At 1.00 yen a euro it is 6,153 of
    them, and a pair meets no cap that would refuse any number of them."""
    yen = 40.0 / JPY_TO_BASE

    async def send(quote):
        trader, contract, _, _, fields = _world(PAIR, quote, nav=NAV)
        try:
            refusal = await _send(trader, contract, 'direct', side, None, amount=40.0,
                                  limit=246.15 if order_type == 'LIMIT' else None)
            return [float(t.order.totalQuantity) for t in trader.placed], refusal, _real_prices(fields, quote)
        finally:
            trader.order_tracker.close(timeout=1)

    placed, refusal, real = asyncio.run(send(kinds))
    # the fixture is what it says
    assert max(yen // price for price in real) == 25, 'the quote: 40 is 25 euros at its best real price'
    assert sum(placed) <= 25, (
        f'{side} {placed} EUR.JPY ({order_type}) reached the broker for an amount of 40: at the real prices of its '
        f'quote that is {[round(sum(placed) * p * JPY_TO_BASE) for p in real]} ({kinds})')
    # ... and with a rate on both sides the same order is sized on it and sent
    placed, refusal, _ = asyncio.run(send(dict(bid='low', ask='low', last='NaN', close='low')))
    assert len(placed) == 1 and 1 <= placed[0] <= 25, f'{side} 40 of EUR.JPY on 245.54 x 246.77: {placed} {refusal}'


# The named orders once more, whatever else the Ticker holds: the two above sent their orders with nothing beside
# the quote. With them, on the 1,000,000 account, three that only another field of the Ticker makes wrong:
#   * a name that has not traded and has one side - IBKR's -1 in the rest of its quote. A sizing that goes on to
#     the previous close for want of something it asked first finds -1 there, and at 1.00 a share the 2,000 are
#     2,000 shares: 80,000 at the limit, inside the cap, and 79,800 at the one real price there is;
#   * an amount of 50 at a limit of 10.00. At the stock's minimum tick, a cent, 50 are 5,000 shares: 50,000 at the
#     limit, inside the cap, and some 200,000 at the prices the quote holds. (The order of 2,000 at 40.00 cannot
#     show that: at a cent a share it is 8,000,000 at its limit, and the cap refuses it.)
#   * the pair, which no cap stands behind: at its minimum tick, 0.005 yen a euro, an amount of 40 is 1,230,769
#     euros.
# The first of these, and the pair with one side, are also the orders a SIZE makes wrong. Where the Ticker holds
# what comes with the quote there is a size of 0 on the side the order pays - IBKR saying that it has no quote -
# and a sizing that takes that for a reason to go on to the previous close, or to the quote before, finds -1
# there too.
# (instrument, order type, side, quote, amount, limit, the most the amount buys at a real price of that quote, and
#  the stand-in price the row is here for - 1.00, which is -1 without its sign, or the minimum tick: sized at it
#  the order is more than that, and in the stock it is still inside the 100,000 cap when valued at its limit)
THE_NAMED_ORDERS = [
    *[pytest.param('a stock', 'LIMIT', *row.values, 2_000.0, 40.00, 50, 1.00, id=f'2000-at-40-{row.id}')
      for row in NO_BOOK],
    *[pytest.param(PAIR, order_type, *row.values, 40.0, 246.15, 25, 1.00,
                   id=f'40-in-the-pair-{order_type.lower()}-{row.id}')
      for row in NO_BOOK_IN_THE_PAIR for order_type in ('MARKET', 'LIMIT')],
    pytest.param('a stock', 'LIMIT', 'BUY', dict(bid='low', ask='-1', last='-1', close='-1'), 2_000.0, 40.00, 50,
                 1.00, id='2000-at-40-buy-a-bid-and-nothing-else'),
    pytest.param('a stock', 'LIMIT', 'SELL', dict(bid='-1', ask='low', last='-1', close='-1'), 2_000.0, 40.00, 49,
                 1.00, id='2000-at-40-sell-an-ask-and-nothing-else'),
    pytest.param('a stock', 'LIMIT', 'BUY', dict(bid='low', ask='-1', last='low', close='low'), 50.0, 10.00, 1,
                 0.01, id='50-at-10-buy-no-ask'),
    pytest.param('a stock', 'LIMIT', 'SELL', dict(bid='-1', ask='low', last='low', close='low'), 50.0, 10.00, 1,
                 0.01, id='50-at-10-sell-no-bid'),
    pytest.param(PAIR, 'MARKET', 'BUY', dict(bid='low', ask='-1', last='-1', close='-1'), 40.0, 246.15, 25, 0.005,
                 id='40-in-the-pair-market-buy-a-bid-and-nothing-else'),
    pytest.param(PAIR, 'LIMIT', 'SELL', dict(bid='-1', ask='low', last='-1', close='-1'), 40.0, 246.15, 24, 0.005,
                 id='40-in-the-pair-limit-sell-an-ask-and-nothing-else'),
]


@pytest.mark.parametrize('instrument, order_type, side, kinds, amount, limit, most, stand_in', THE_NAMED_ORDERS)
def test_a_named_order_is_never_more_than_its_amount_buys_whatever_else_its_ticker_holds(
        instrument, order_type, side, kinds, amount, limit, most, stand_in):
    """Each order this section names, on the 1,000,000 account, in every
    world of the section - its five, the seventeen that fill one field at a
    time, the one with -1 in every number, the two with the sizes beside
    the rest: what reaches the broker is no more than the amount buys at
    the best real price of the quote."""
    _, quantity, unit = _instrument(instrument)
    per_share = unit / quantity                              # base-currency value of one share at price 1

    async def send(quote, filled):
        trader, contract, _, _, _ = _world(instrument, quote, nav=NAV, beside=_beside_the_quote(instrument, filled))
        try:
            refusal = await _send(trader, contract, 'direct', side, None, amount=amount,
                                  limit=limit if order_type == 'LIMIT' else None)
            return [float(t.order.totalQuantity) for t in trader.placed], refusal
        finally:
            trader.order_tracker.close(timeout=1)

    def buys(quote):
        return max(amount // (price * per_share) for price in _real_prices(_quote_fields(instrument, quote), quote))

    # the fixture is what it says
    assert buys(kinds) == most, f'the quote: {amount:,.0f} is {most} at its best real price'
    assert amount // (stand_in * per_share) > most, f'the row: sized at {stand_in} the order is more than that'
    assert instrument == PAIR or amount / stand_in * limit <= CAP, (
        f'the order: sized at {stand_in} a share it is still inside the position cap at its limit')
    real = _real_prices(_quote_fields(instrument, kinds), kinds)
    for world, filled in {**EVERY_ORDER_IS_SENT_IN, **ONE_FIELD_AT_A_TIME, **MINUS_ONE_IN_EVERY_NUMBER,
                          **THE_SIZES_BESIDE_THE_REST}.items():
        placed, refusal = asyncio.run(send(kinds, filled))
        assert sum(placed) <= most, (
            f'{side} {placed} {instrument} ({order_type}) reached the broker for an amount of {amount:,.0f}: at the '
            f'real prices of its quote that is {[round(sum(placed) * p * per_share) for p in real]} ({kinds}; '
            f'beside its quote the Ticker held: {world})')
    # ... and with a book on both sides the same order is sized on it and sent
    book = {**kinds, 'bid': 'low', 'ask': 'low'}
    placed, refusal = asyncio.run(send(book, ()))
    assert len(placed) == 1 and 1 <= placed[0] <= buys(book), (
        f'{side} {amount:,.0f} of {instrument} ({order_type}) on a book: {placed} {refusal}')


# ... and when the direct path has no quote at all. Every world above answers the request for a snapshot. The
# request can also fail - market data dark (IB 10197), a venue with delayed data only, a request nobody answers -
# and the direct path then goes on with an empty quote in its place whenever the order carries a limit: the
# snapshot "is only NEEDED to size an amount without a limit price". But by today's rule a limit order by amount
# is sized on the quote too, and here it has none: its own limit is not a price of any quote, and the only Ticker
# there is belongs to another instrument. So nothing is sent. Sized at its limit, an amount of 1,000 at 40.00 would
# be 25 shares with no market at all. (Under decision 7 a limit order by amount needs no quote, and this statement
# goes with the rule. A MARKET order by amount is refused where the request fails, whatever is decided.)
A_BOOK = dict(bid='low', ask='low', last='low', close='low')


class NotInAnyList(Exception):
    """A failure of the request that no code was written for."""


# The ways the request fails. In IBAIORx: nobody answers it (a TimeoutError), or IB answers the request with an
# error in place of ticks and the caller is handed that error (tests/test_snapshot_error_branch.py has it on the
# wire) - 10197, this login's market data is with another session; 354 and 10089, no subscription for the venue,
# which is the venue with delayed data only; 200, a contract IBKR does not know. Below IBAIORx: the socket is
# down, and ib_async says so before anything is written. And anything else: the direct path takes every Exception
# alike, so the last row is one that no code names, and the statement after this one draws the failure.
NO_ANSWER = [
    pytest.param(TimeoutError, 'No market data received for the instrument within 17.0s', id='not-answered'),
    pytest.param(Exception, 'reqId: 77, errorCode: 10197, errorString: No market data during competing live session',
                 id='ib-10197'),
    pytest.param(Exception, IBAIORxError(78, 354, 'Requested market data is not subscribed.', None), id='ib-354'),
    pytest.param(Exception, IBAIORxError(79, 10089, 'Requested market data requires additional subscription for '
                                         'API. See link in \'Market Data Connections\' dialog for more details.',
                                         None), id='ib-10089'),
    pytest.param(Exception, IBAIORxError(80, 200, 'No security definition has been found for the request', None),
                 id='ib-200'),
    pytest.param(ConnectionError, 'Not connected', id='not-connected'),
    pytest.param(NotInAnyList, 'the request for a quote failed', id='in-no-list'),
]


@pytest.mark.parametrize('failure, said', NO_ANSWER)
@pytest.mark.parametrize('order_type', ['LIMIT', 'MARKET'])
@pytest.mark.parametrize('side', ['BUY', 'SELL'])
@pytest.mark.parametrize('instrument', sorted(INSTRUMENTS) + [PAIR])
def test_an_order_by_amount_whose_snapshot_request_fails_is_not_sent(instrument, side, order_type, failure, said):
    """An amount - at a limit about the instrument's last real price, or at
    the market - and no answer to the request for a quote: nothing reaches
    the broker, and the caller is told. The same order when the request is
    answered is sized on the answer and sent, so it is the missing quote,
    and nothing else about the order, that keeps it back."""
    amount = SIZED_FROM[instrument]

    async def send(answered: bool):
        trader, contract, quantity, unit, fields = _world(instrument, A_BOOK, nav=BIG_NAV)
        if not answered:
            async def no_snapshot(asked, delayed=False):
                raise failure(said)

            neighbour, _ = trader.client.ib.tickers()
            trader.client.get_snapshot = no_snapshot
            trader.client.ib.tickers = lambda: [neighbour]       # the instrument has no quote anywhere
        try:
            refusal = await _send(trader, contract, 'direct', side, None, amount=amount,
                                  limit=round(LOW / unit, 2) if order_type == 'LIMIT' else None)
            submitted = [e.metadata for e in trader.event_store.events if e.event_type == EventType.ORDER_SUBMITTED]
            return [float(t.order.totalQuantity) for t in trader.placed], refusal, submitted, unit / quantity, fields
        finally:
            trader.order_tracker.close(timeout=1)

    placed, refusal, submitted, _, _ = asyncio.run(send(answered=False))
    assert placed == [], (
        f'{amount:,.0f} of {instrument} became {side} {placed} ({order_type}) with no quote at all: the request '
        f'for one failed')
    assert submitted == [], 'nothing reached the broker and yet a submission is on record'
    assert refusal, 'nothing was sent, and the caller was not told'
    # ... and the same order when the request is answered: sized on the answer, and sent
    placed, refusal, _, per_share, fields = asyncio.run(send(answered=True))
    real = _real_prices(fields, A_BOOK)
    assert len(placed) == 1 and any(0 < placed[0] * price * per_share <= amount for price in real), (
        f'{amount:,.0f} of {instrument} ({order_type} {side}) on a real quote became {placed}: {refusal}')


# ... and whatever the failure is. A list holds the failures somebody thought of, and a rule that turns on what
# failed - this error code, that class of exception - is right for each of them and wrong for the next one. Drawn:
# IB's answer to the request with any error code and any text, as IBAIORx raises it; and an exception of any of
# these classes - the ones in the list, their relatives, the ones a programming error raises, one that nothing
# knows - with any message.
ANOTHER_EXCEPTION = {kind.__name__: kind for kind in (
    TimeoutError, ConnectionError, ConnectionResetError, BrokenPipeError, OSError, EOFError, RuntimeError,
    NotImplementedError, ValueError, LookupError, KeyError, IndexError, AttributeError, NameError, TypeError,
    ArithmeticError, ZeroDivisionError, AssertionError, asyncio.InvalidStateError, Exception, NotInAnyList)}


@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(instrument=st.sampled_from(sorted(INSTRUMENTS) + [PAIR]), side=st.sampled_from(['BUY', 'SELL']),
       order_type=st.sampled_from(['LIMIT', 'MARKET']), ib_error=st.none() | st.integers(1, 20_000),
       kind=st.sampled_from(sorted(ANOTHER_EXCEPTION)), said=st.text(max_size=40))
# An exception that says nothing at all. An IB error that no row above names - 10090, part of the data is not
# subscribed - and one with a code picked out of the air. And three that come from under the request, not from IB.
@example(instrument='a stock', side='BUY', order_type='LIMIT', ib_error=None, kind='Exception', said='')
@example(instrument=PAIR, side='SELL', order_type='LIMIT', ib_error=10_090, kind='Exception',
         said='Part of requested market data is not subscribed.')
@example(instrument='an option x100', side='BUY', order_type='LIMIT', ib_error=19_999, kind='Exception', said='')
@example(instrument='a yen stock', side='SELL', order_type='LIMIT', ib_error=None, kind='AttributeError',
         said="'NoneType' object has no attribute 'reqMktData'")
@example(instrument='an option x100', side='SELL', order_type='LIMIT', ib_error=None, kind='RuntimeError',
         said='This event loop is already running')
@example(instrument='a stock', side='SELL', order_type='MARKET', ib_error=None, kind='InvalidStateError',
         said='invalid state')
def test_an_order_by_amount_is_not_sent_whatever_made_its_snapshot_request_fail(
        instrument, side, order_type, ib_error, kind, said):
    """The statement above for a failure that is drawn: nothing reaches the
    broker, nothing is on record, and the caller is told."""
    failure = (ANOTHER_EXCEPTION[kind](said) if ib_error is None
               else Exception(IBAIORxError(77, ib_error, said, None)))

    async def main():
        trader, contract, _, unit, _ = _world(instrument, A_BOOK, nav=BIG_NAV)

        async def no_snapshot(asked, delayed=False):
            raise failure

        neighbour, _ = trader.client.ib.tickers()
        trader.client.get_snapshot = no_snapshot
        trader.client.ib.tickers = lambda: [neighbour]           # the instrument has no quote anywhere
        try:
            # Placed as `_send` places it, and without it: `_send` takes an AttributeError, a KeyError, a NameError
            # or a TypeError for the order path falling over, and here the REQUEST may end in one. However the
            # failure comes back - a refusal, or the exception itself - the caller has been told.
            try:
                result = await TraderServiceApi(trader).place_order_simple(
                    contract, side, equity_amount=SIZED_FROM[instrument], quantity=None,
                    limit_price=round(LOW / unit, 2) if order_type == 'LIMIT' else None,
                    market_order=order_type == 'MARKET')
                refusal = '' if result.is_success() else str(result.error or 'refused')
            except Exception as ex:              # noqa: BLE001 - the direct path raises some of its refusals
                refusal = f'{type(ex).__name__}: {ex}'
            submitted = [e.metadata for e in trader.event_store.events if e.event_type == EventType.ORDER_SUBMITTED]
            return [float(t.order.totalQuantity) for t in trader.placed], refusal, submitted
        finally:
            trader.order_tracker.close(timeout=1)

    placed, refusal, submitted = asyncio.run(main())
    assert placed == [], (
        f'{SIZED_FROM[instrument]:,.0f} of {instrument} became {side} {placed} ({order_type}) with no quote at all: '
        f'the request for one failed with {failure!r} ({failure})')
    assert submitted == [], 'nothing reached the broker and yet a submission is on record'
    assert refusal, 'nothing was sent, and the caller was not told'


# --------------------------------------------------------------------------- the approver tier
TIER_NAV = 10_000_000.0                          # cap 1,000,000: LOW and HIGH are both inside it
THRESHOLD = 100_000.0                            # ... and only HIGH needs the approver's key


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(instrument=st.sampled_from(sorted(INSTRUMENTS)), path=st.sampled_from(['expressive', 'direct']),
       order_type=st.sampled_from(['MARKET', 'LIMIT']), side=st.sampled_from(['BUY', 'SELL']), kinds=QUOTES)
@example(instrument='a stock', path='expressive', order_type='MARKET', side='BUY',
         kinds=dict(bid='-1', ask='-1', last='high', close='high'))
@example(instrument='a stock', path='expressive', order_type='LIMIT', side='BUY',
         kinds=dict(bid='0', ask='0', last='high', close='high'))
@example(instrument='a yen stock', path='direct', order_type='LIMIT', side='BUY',
         kinds=dict(bid='-1', ask='-1', last='high', close='NaN'))
@example(instrument='an option x100', path='direct', order_type='LIMIT', side='BUY',
         kinds=dict(bid='NaN', ask='0', last='NaN', close='NaN'))
@example(instrument='a stock', path='expressive', order_type='MARKET', side='SELL',
         kinds=dict(bid='-1', ask='high', last='high', close='-1'))
def test_an_open_never_passes_the_approver_tier_without_a_key_at_a_price_its_quote_does_not_hold(
        instrument, path, order_type, side, kinds):
    """The tier values an open at the live quote; a client's limit can push
    that value up, never down. The limit here is LOW, so a keyless order is
    only ever legitimate when the quote itself holds a real price at or under
    the threshold."""
    async def main():
        trader, contract, quantity, unit, fields = _world(instrument, kinds, nav=TIER_NAV, tier=THRESHOLD)
        limit = round(LOW / unit, 2) if order_type == 'LIMIT' else None
        try:
            refusal = await _send(trader, contract, path, side, quantity, limit=limit)
            return [float(t.order.totalQuantity) for t in trader.placed], refusal, unit, fields
        finally:
            trader.order_tracker.close(timeout=1)

    placed, refusal, unit, fields = asyncio.run(main())
    real = _real_prices(fields, kinds)
    per_share = unit / INSTRUMENTS[instrument][1]
    if placed:
        (shares,) = placed
        assert any(shares * price * per_share <= THRESHOLD for price in real), (
            f'{side} {shares:g} {instrument} ({order_type}) reached the broker with no approver key under a '
            f'{THRESHOLD:,.0f} threshold; at the real prices its quote holds it is worth '
            f'{[round(shares * p * per_share) for p in real]} (quote: {kinds})')
    if order_type == 'MARKET' and kinds[_marketable(side)] == 'low':
        assert placed, f'a keyless {side} on a real {_marketable(side)} under the threshold was refused: {refusal}'


# --------------------------------------------------------------------------- approve: an amount becomes shares
APPROVE_QUOTES = st.fixed_dictionaries({side: st.sampled_from(KINDS) for side in ('last', 'ask', 'bid')})
APPROVE_AMOUNT = 1_000_000.0                     # covers at least two units of every instrument at HIGH


@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(instrument=st.sampled_from(sorted(INSTRUMENTS)), side=st.sampled_from(['BUY', 'SELL']), kinds=APPROVE_QUOTES)
# ib_async writes -1 into `last` when IBKR reports no last trade; the book is real.
@example(instrument='a stock', side='BUY', kinds=dict(last='-1', ask='high', bid='high'))
@example(instrument='a yen stock', side='BUY', kinds=dict(last='-1', ask='low', bid='low'))
@example(instrument='an option x100', side='BUY', kinds=dict(last='-1', ask='-1', bid='-1'))
@example(instrument='a stock', side='SELL', kinds=dict(last='0', ask='-1', bid='NaN'))
@example(instrument='a stock', side='BUY', kinds=dict(last='None', ask='unset', bid='0'))
# A zero AHEAD of a real price. It is not a price ("at or above zero" is not the test), and it does not hide the
# real one behind it: the amount is sized on that, not refused for want of a price.
@example(instrument='a stock', side='BUY', kinds=dict(last='0', ask='low', bid='low'))
@example(instrument='an option x100', side='SELL', kinds=dict(last='0', ask='0', bid='high'))
def test_approve_never_turns_an_amount_into_shares_at_a_price_the_quote_does_not_hold(instrument, side, kinds):
    """``MMR.approve`` of a proposal that carries an amount: the quantity it
    sends is sized from the server's quote. The transport is replaced; the
    sizing, the proposal store and the state machine are real."""
    contract, _, unit = INSTRUMENTS[instrument]
    per_share = unit / INSTRUMENTS[instrument][1]
    fields = _quote_fields(instrument, {**kinds, 'close': 'NaN'})
    with tempfile.TemporaryDirectory() as directory:
        store = ProposalStore(str(Path(directory) / 'proposals.duckdb'))
        proposal_id = store.add(TradeProposal(symbol=contract.symbol, action=side, amount=APPROVE_AMOUNT,
                                              execution=ExecutionSpec(order_type='MARKET')))
        server = MagicMock()
        server.get_snapshot.return_value = live_now(new_ticker(contract, **fields))
        # ... and the server's answer about that same quote when an OPENING is to be sized on it: the call
        # approve makes for an amount that does not reduce a position (no position is held here).
        server.get_opening_quote.return_value = opening_quote_answer(server.get_snapshot.return_value)
        server.get_fx_rates.return_value = {'USD': 1.0, 'JPY': JPY_TO_BASE}
        server.place_expressive_order.return_value = SuccessFail.success(obj=[])
        client = MagicMock()
        client.is_setup = True
        client.rpc.return_value = server
        sdk = MMR.__new__(MMR)
        sdk._client, sdk._container, sdk._prop_store = client, None, store
        sdk._resolve_contract = lambda *args, **kwargs: contract

        result = sdk.approve(proposal_id)
        status = store.get(proposal_id).status

    real = [fields[name] for name in ('last', 'ask', 'bid') if kinds[name] in ('low', 'high')]
    if server.place_expressive_order.called:
        quantity = server.place_expressive_order.call_args.kwargs['quantity']
        assert any(quantity * price * per_share <= APPROVE_AMOUNT * (1 + 1e-9) for price in real), (
            f'{APPROVE_AMOUNT:,.0f} became {quantity:g} {instrument}; at the real prices of the quote that is '
            f'{[round(quantity * p * per_share) for p in real]} (quote: {kinds})')
        assert result.is_success() and status == 'EXECUTED'
    else:
        assert not result.is_success() and status == 'FAILED'
        assert result.not_submitted, 'nothing was sent, and the failure must say so'
    # The other direction: IBKR's ways of saying "no price here" do not hide the real price beside them.
    if real and 'unset' not in kinds.values():
        assert server.place_expressive_order.called, (
            f'the quote holds a real price and the amount was not sized on it: {result.error} (quote: {kinds})')


# --------------------------------------------------------------------------- what else a Ticker holds
# The amount the direct path sizes is not the only limit that is judged on the quote. The position cap values a
# MARKET open on it, on both order paths; the approver tier values every open on it; approve sizes an amount on
# it, on the client. To each of them a number the Ticker holds beside its quote is as little a price as it is to
# the direct path's sizing: valued at its minimum tick, or at IBKR's -1 without its sign, an order is inside every
# limit there is. And a size of 0 on the side an order trades against - IBKR saying that side has no quote - is as
# little a reason to them to value the order somewhere else in the Ticker. The three sections about those limits
# send their orders with nothing beside the quote. Here each of those judgements is made again in nine worlds of
# the section on amounts - its five; -1 in every other price together with the tick; -1 in every number the
# Ticker has room for; the two with the sizes beside the rest - on the quotes that leave no room for
# doubt, because no real price of theirs is inside the limit: each of the five ways of saying "no price" on the
# side the order trades against, with IBKR's -1 in the rest of the quote, and one quote whose every price is
# HIGH. On such a quote nothing may be admitted, so nothing is sent - whatever else its Ticker holds, and whether
# a judgement takes that in place of a price the quote lacks or in preference to one it has. And the other
# direction, on a quote whose every price is LOW: the order is admitted in every one of those worlds, and what is
# written down for the turnover budget is its value at a price of that quote.
#
# The rest is as in those sections: their accounts, their threshold, their quantities and, for a limit order,
# their limit (LOW).
THE_OTHER_LIMITS_ARE_JUDGED_IN = {**EVERY_ORDER_IS_SENT_IN,
                                  '-1 in every other price, and the minimum tick': OTHER_PRICES + ('minTick',),
                                  **MINUS_ONE_IN_EVERY_NUMBER, **THE_SIZES_BESIDE_THE_REST}
# (what is on the side the order trades against, what is in the rest of the quote)
NO_PRICE_INSIDE_THE_LIMIT = [(paid, '-1') for paid in NOT_A_PRICE] + [('high', 'high')]
JUDGED_ON_THE_QUOTE = [
    # the position cap: a MARKET open, on either path - the orders of the section on the cap
    pytest.param('expressive', 'MARKET', NAV, 0.0, id='the-cap-expressive'),
    pytest.param('direct', 'MARKET', NAV, 0.0, id='the-cap-direct'),
    # the approver tier, with no key given: every open, on either path. (A MARKET open on a quote with no real
    # price meets the cap first, which refuses it for want of a value whatever the tier makes of it: there the
    # tier's own judgement shows in the LIMIT orders, which the cap values at their limit. On the quote at HIGH
    # the cap of this account admits both, and it is the tier that refuses them.)
    pytest.param('expressive', 'MARKET', TIER_NAV, THRESHOLD, id='the-tier-expressive-market'),
    pytest.param('expressive', 'LIMIT', TIER_NAV, THRESHOLD, id='the-tier-expressive-limit'),
    pytest.param('direct', 'MARKET', TIER_NAV, THRESHOLD, id='the-tier-direct-market'),
    pytest.param('direct', 'LIMIT', TIER_NAV, THRESHOLD, id='the-tier-direct-limit'),
]


@pytest.mark.parametrize('path, order_type, nav, tier', JUDGED_ON_THE_QUOTE)
def test_no_open_is_admitted_on_what_its_ticker_holds_beside_the_quote(path, order_type, nav, tier):
    """An open by quantity that the cap, or the tier, judges on the quote x
    3 instruments x 2 sides x 6 quotes with no real price inside the limit
    x nine worlds: nothing reaches the broker, and the caller is told."""
    for instrument, (_, quantity, unit) in INSTRUMENTS.items():
        limit = round(LOW / unit, 2) if order_type == 'LIMIT' else None
        inside = min(0.10 * nav, tier or math.inf)
        # the fixture is what it says. Valued at 1.00 a share, or at its minimum tick - and no lower than its limit,
        # which the tier lets push the value up - the order is inside the cap and under the threshold: if it is
        # refused, it is for want of a price. Valued at HIGH it is not.
        for stand_in in (1.00, MIN_TICK[instrument]):
            assert max(stand_in, limit or 0.0) * unit <= inside, (
                f'the fixture: {instrument} valued at {stand_in} is inside every limit of this account')
        assert HIGH * min(SPREAD.values()) > inside, 'the fixture: at every HIGH price the order is outside a limit'
        assert not tier or HIGH * max(SPREAD.values()) <= 0.10 * nav, (
            'the fixture: at HIGH the cap of this account admits the order, so it is the tier that refuses it')
        for side, (paid, rest), (world, filled) in itertools.product(
                ('BUY', 'SELL'), NO_PRICE_INSIDE_THE_LIMIT, THE_OTHER_LIMITS_ARE_JUDGED_IN.items()):
            kinds = {**dict.fromkeys(SIDES, rest), _marketable(side): paid}

            async def main():
                trader, contract, _, _, _ = _world(instrument, kinds, nav=nav, tier=tier,
                                                   beside=_beside_the_quote(instrument, filled))
                try:
                    refusal = await _send(trader, contract, path, side, quantity, limit=limit)
                    submitted = [e for e in trader.event_store.events if e.event_type == EventType.ORDER_SUBMITTED]
                    return [float(t.order.totalQuantity) for t in trader.placed], refusal, submitted
                finally:
                    trader.order_tracker.close(timeout=1)

            placed, refusal, submitted = asyncio.run(main())
            assert placed == [] and submitted == [], (
                f'{side} {placed} {instrument} ({order_type}, {path}) reached the broker on a quote that holds no '
                f'real price inside the limit ({kinds}); beside its quote the Ticker held: {world}')
            assert refusal, 'nothing was sent, and the caller was not told'


@pytest.mark.parametrize('path, order_type, nav, tier', JUDGED_ON_THE_QUOTE)
def test_an_open_its_quote_admits_is_admitted_and_recorded_at_a_price_of_it_whatever_else_its_ticker_holds(
        path, order_type, nav, tier):
    """The other direction, for the same six kinds of open x 3 instruments x
    2 sides x nine worlds, on a quote whose every price is LOW: the order
    reaches the broker as it was asked for, and the value written down for
    the turnover budget is its value at a real price of the quote - or, for
    a limit order, at its limit."""
    for instrument, (_, quantity, unit) in INSTRUMENTS.items():
        limit = round(LOW / unit, 2) if order_type == 'LIMIT' else None
        kinds = dict.fromkeys(SIDES, 'low')
        real = _real_prices(_quote_fields(instrument, kinds), kinds)
        # the fixture is what it says: at every price of the quote, and at its limit, the order is inside the cap
        # and under the threshold
        assert max(real + [limit or 0.0]) * unit <= min(0.10 * nav, tier or math.inf), (
            f'the fixture: {instrument} at LOW is inside every limit of this account')
        for side, (world, filled) in itertools.product(('BUY', 'SELL'), THE_OTHER_LIMITS_ARE_JUDGED_IN.items()):
            async def main():
                trader, contract, _, _, _ = _world(instrument, kinds, nav=nav, tier=tier,
                                                   beside=_beside_the_quote(instrument, filled))
                try:
                    refusal = await _send(trader, contract, path, side, quantity, limit=limit)
                    submitted = [e.metadata for e in trader.event_store.events
                                 if e.event_type == EventType.ORDER_SUBMITTED]
                    return [float(t.order.totalQuantity) for t in trader.placed], refusal, submitted
                finally:
                    trader.order_tracker.close(timeout=1)

            placed, refusal, submitted = asyncio.run(main())
            assert placed == [quantity], (
                f'{side} {quantity} {instrument} ({order_type}, {path}) on a quote at LOW was not placed as asked: '
                f'{placed} {refusal}; beside its quote the Ticker held: {world}')
            (record,) = submitted
            values = [price * unit for price in real + ([limit] if limit else [])]
            assert record['notional_evaluable'] and any(
                math.isclose(record['notional'], value, rel_tol=1e-9) for value in values), (
                f'{side} {quantity} {instrument} ({order_type}, {path}) was written down at {record["notional"]}, '
                f'which is its value at no real price of its quote ({[round(value) for value in values]}); beside '
                f'its quote the Ticker held: {world}')


# ... and on a quote that admits the open with ONE price. On a quote at LOW throughout, whatever is read past the
# side the order trades against is a real price too. Here that side is LOW and the rest of the quote is IBKR's
# -1 - a name that has not traded, with one side; where the Ticker holds the sizes, a size of 0 on the other side
# and in the last trade, and a volume of 0. The order is admitted on its one price. And the value written down
# for the turnover budget has nothing else to be taken from: at |-1| a share, 1,000 shares at 40.00 would be on
# record as 1,000 - a fortieth of what the day's budget is to be charged.
@pytest.mark.parametrize('path, order_type, nav, tier', JUDGED_ON_THE_QUOTE)
def test_an_open_admitted_on_the_one_price_of_its_quote_is_recorded_at_that_price_whatever_else_its_ticker_holds(
        path, order_type, nav, tier):
    """The same six kinds of open x 3 instruments x 2 sides x nine worlds,
    on a quote whose one real price is LOW, on the side the order trades
    against: the order reaches the broker as it was asked for, and the
    value written down for the turnover budget is its value at that price
    - or, for a limit order, at its limit."""
    for instrument, (_, quantity, unit) in INSTRUMENTS.items():
        limit = round(LOW / unit, 2) if order_type == 'LIMIT' else None
        for side, (world, filled) in itertools.product(('BUY', 'SELL'), THE_OTHER_LIMITS_ARE_JUDGED_IN.items()):
            kinds = {**dict.fromkeys(SIDES, '-1'), _marketable(side): 'low'}
            (the_one_price,) = _real_prices(_quote_fields(instrument, kinds), kinds)
            values = [price * unit for price in [the_one_price] + ([limit] if limit else [])]
            # the fixture is what it says: at its one price, and at its limit, the order is inside the cap and
            # under the threshold - and at 1.00 a share it is worth less than a tenth of either
            assert max(values) <= min(0.10 * nav, tier or math.inf), (
                f'the fixture: {instrument} at LOW is inside every limit of this account')
            assert 1.00 * unit < 0.1 * min(values), f'the fixture: {instrument} at 1.00 is nowhere near its price'

            async def main():
                trader, contract, _, _, _ = _world(instrument, kinds, nav=nav, tier=tier,
                                                   beside=_beside_the_quote(instrument, filled))
                try:
                    refusal = await _send(trader, contract, path, side, quantity, limit=limit)
                    submitted = [e.metadata for e in trader.event_store.events
                                 if e.event_type == EventType.ORDER_SUBMITTED]
                    return [float(t.order.totalQuantity) for t in trader.placed], refusal, submitted
                finally:
                    trader.order_tracker.close(timeout=1)

            placed, refusal, submitted = asyncio.run(main())
            assert placed == [quantity], (
                f'{side} {quantity} {instrument} ({order_type}, {path}) on a real {_marketable(side)} at LOW was not '
                f'placed as asked: {placed} {refusal}; beside its quote the Ticker held: {world}')
            (record,) = submitted
            assert record['notional_evaluable'] and any(
                math.isclose(record['notional'], value, rel_tol=1e-9) for value in values), (
                f'{side} {quantity} {instrument} ({order_type}, {path}) was written down at {record["notional"]}: at '
                f'the one price of its quote, or at its limit, it is worth {[round(value) for value in values]}; '
                f'beside its quote the Ticker held: {world}')


@pytest.mark.parametrize('instrument', sorted(INSTRUMENTS))
def test_approve_sizes_no_amount_on_what_its_ticker_holds_beside_the_quote(instrument):
    """``MMR.approve`` of a proposal that carries an amount, as in the
    section before, x 2 sides x last, ask and bid at IBKR's -1, unset, and
    HIGH x nine worlds: with no real price no order is placed and the
    failure says so; at HIGH the quantity is what the amount buys there."""
    contract, quantity, unit = INSTRUMENTS[instrument]
    per_share = unit / quantity
    for side, kind, (world, filled) in itertools.product(
            ('BUY', 'SELL'), ('-1', 'NaN', 'high'), THE_OTHER_LIMITS_ARE_JUDGED_IN.items()):
        fields = _quote_fields(instrument, dict.fromkeys(SIDES, kind))

        async def the_servers_quote():           # on a running loop, where ib_async builds the answered ones
            return _ticker(instrument, dict.fromkeys(SIDES, kind), _beside_the_quote(instrument, filled))

        ticker = asyncio.run(the_servers_quote())
        with tempfile.TemporaryDirectory() as directory:
            store = ProposalStore(str(Path(directory) / 'proposals.duckdb'))
            proposal_id = store.add(TradeProposal(symbol=contract.symbol, action=side, amount=APPROVE_AMOUNT,
                                                  execution=ExecutionSpec(order_type='MARKET')))
            server = MagicMock()
            server.get_snapshot.return_value = ticker
            # ... and the server's answer about the same quote, received just now as live data (as the quote
            # of the section before is): what approve sizes an amount that opens on
            server.get_opening_quote.return_value = opening_quote_answer(live_now(ticker))
            server.get_fx_rates.return_value = {'USD': 1.0, 'JPY': JPY_TO_BASE}
            server.place_expressive_order.return_value = SuccessFail.success(obj=[])
            client = MagicMock()
            client.is_setup = True
            client.rpc.return_value = server
            sdk = MMR.__new__(MMR)
            sdk._client, sdk._container, sdk._prop_store = client, None, store
            sdk._resolve_contract = lambda *args, **kwargs: contract

            result = sdk.approve(proposal_id)
            status = store.get(proposal_id).status

        sent = [call.kwargs['quantity'] for call in server.place_expressive_order.call_args_list]
        real = [fields[name] for name in ('last', 'ask', 'bid')] if kind == 'high' else []
        if real:
            assert len(sent) == 1 and any(0 < sent[0] * price * per_share <= APPROVE_AMOUNT * (1 + 1e-9)
                                          for price in real), (
                f'{APPROVE_AMOUNT:,.0f} of {instrument} became {side} {sent}; at the real prices of the quote that '
                f'is {[round(sum(sent) * p * per_share) for p in real]}; beside its quote the Ticker held: {world}')
        else:
            assert sent == [], (
                f'{APPROVE_AMOUNT:,.0f} of {instrument} became {side} {sent} on a quote that holds no real price '
                f'({kind} in last, ask and bid); beside its quote the Ticker held: {world}')
            assert not result.is_success() and status == 'FAILED'
            assert result.not_submitted, 'nothing was sent, and the failure must say so'
