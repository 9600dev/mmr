"""The direct path values an opening order no lower than the documented rule (BUG-01).

``mmr buy`` / ``mmr sell`` reach the risk gate through
``Trader._place_order_simple`` -> ``TradeExecutioner.place_order``. Until
2026-12 the value handed to the concentration check there was the order's own
limit first, whatever its type or side, and the executioner backfilled a
missing value from the order's limit as well. So, flat, on a 50.00 stock with
a 180,000 account and a 10% cap:

    SELL 400 MARKET        20,000  refused
    SELL 400 LIMIT 49.50   19,800  refused
    SELL 400 LIMIT 20.00    8,000  PLACED   - the same 20,000 short

and with market data dark a short opened with any limit was "worth" that
limit. ``approve`` and the AutoExecutor (the expressive path) have refused all
of these since 2026-11-14.

The value is now ``gate_valuation.direct_opening_valuation``: the larger of
the old figure and the expressive path's rule for the order that was built,
and "not evaluable" when either has none (tests/test_direct_opening_valuation.py
is about the function). This file is the same statement through the REAL
stack - RPC handler, Trader, executioner, gate, chokepoint; only the broker
is fake - with numbers that are not units (CAD account, USD instrument at
1.40, bid 9.90 / ask 10.10 / last 10.00 / close 9.50, an option x100):

  * the seven rows of the valuation table, the direct path beside the
    expressive one, one share either side of the cap. Five rows agree; the two
    that do not are the direct path being the STRICTER one, and are the
    owner's decision, pinned here as they are;
  * the same rows with a position that makes the order an EXIT: placed whole
    in every row, with the valuation working, raising, or answering nonsense;
  * what the gate was handed, for generated orders and quotes: never below
    the rule on the same quote, never below the old figure;
  * ``TradeExecutioner.place_order`` with no value from its caller: a BUY is
    valued at its limit, an opening SELL is not valued at all;
  * a position-crossing order whose opening half is now refused: the close
    stands, the reply names the stop the close cancelled, nothing is re-placed.

Added by the review of the repair (2026-12-13), each a part of it that could
be undone with every test above still passing, or a sentence of its record
that was not true:

  * the multiplier is read INSIDE the block that values the order: when it
    cannot be read the valuation fails, not the order - an exit goes out (it
    did not before the repair), an open is not placed;
  * an order sized from an amount is valued at the quantity that was BUILT;
  * a close the server classifies BEFORE its position read lists the holding
    is an open - and for it the repair is not a no-op: six rows the direct
    path placed are refused now, as the expressive path always refused them.
    That is the state in which this repair refuses an order that may be
    reducing a real STOCK holding.

HARM: an opening order goes out although the position it leaves is larger
than the cap, because of the limit that was typed with it.
"""

import asyncio
import math
import pathlib
import tempfile
from unittest.mock import AsyncMock

import deal
import pytest
import reactivex.operators as ops
from hypothesis import HealthCheck, event, example, given, settings, strategies as st
from ib_async import Position

from gate_money_fixtures import (
    NAN, close_trader, dark, direct_order, money_trader, option, placed, proposal_path_order, quote,
    sent, stock, submissions,
)
from staged_broker import audit, other, staged_stack
from trader.objects import Action, ContractOrderPair, ExecutorCondition
from trader.trading import trading_runtime as runtime_module
from trader.trading.executioner import TradeExecutioner
from trader.trading.gate_valuation import opening_valuation

TOO_CONCENTRATED = 'position concentration too high'
NO_PRICE = 'no price available to value the position'
# The owner's decision 6 of 2026-12-13 (fix unit D79): a direct order that says
# MARKET and states a limit price is not sent where it opens exposure - it is
# not valued at all - and is placed as it always was where it only reduces.
SAYS_BOTH = 'this order says market and states a limit price of'
USD_IN_CAD = 1.40


@pytest.fixture
def desk(tmp_path):
    made = []

    def make(**kwargs):
        trader = money_trader(tmp_path / f'desk{len(made)}', **kwargs)
        made.append(trader)
        return trader

    yield make
    for trader in made:
        close_trader(trader)


# ---------------------------------------------------------------------------
# The measured case
# ---------------------------------------------------------------------------

def _fifty_dollar_stock(desk, **kwargs):
    """Flat, 180,000 USD account, cap 10% = 18,000; the stock is 50.00 bid."""
    return desk(net_liquidation=180_000.0, base='USD', rates={},
                quotes={100: quote(stock(), bid=50.00, ask=50.10, last=50.05, close=49.00)}, **kwargs)


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', [None, 49.50, 20.00, 1.00, 0.01], ids=lambda limit: f'limit-{limit}')
async def test_a_short_that_does_not_fit_the_cap_is_refused_whatever_limit_is_typed_with_it(desk, limit):
    """SELL 400 on a stock bid at 50.00 is a 20,000 short. At the market and
    with a limit of 49.50 it always was refused; with a limit of 20.00 it was
    valued at 8,000 and placed."""
    trader = _fifty_dollar_stock(desk)
    result = await direct_order(trader, stock(), 'SELL', 400, limit)
    assert not result.is_success()
    assert TOO_CONCENTRATED in result.error
    assert trader.placed == [] and submissions(trader) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', [None, 49.50, 20.00, 0.01], ids=lambda limit: f'limit-{limit}')
async def test_a_short_that_fits_the_cap_is_placed_whatever_limit_is_typed_with_it(desk, limit):
    """The other half, so that "refuse every short" does not pass: 359 x 50.00
    is 17,950, inside the cap; 361 x 50.00 is 18,050, over it at every limit."""
    trader = _fifty_dollar_stock(desk)
    assert (await direct_order(trader, stock(), 'SELL', 359, limit)).is_success()
    assert placed(trader) == [('SELL', 359.0, 'MKT' if limit is None else 'LMT', limit)]
    over = _fifty_dollar_stock(desk)
    refused = await direct_order(over, stock(), 'SELL', 361, limit)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error and over.placed == []


@pytest.mark.asyncio
async def test_a_sell_limit_above_the_market_is_still_valued_at_its_limit(desk):
    """Unchanged: a short offered at 70.00 fills at 70.00 or better.
    257 x 70 = 17,990 fits; 258 x 70 = 18,060 does not."""
    trader = _fifty_dollar_stock(desk)
    assert (await direct_order(trader, stock(), 'SELL', 257, 70.00)).is_success()
    refused = await direct_order(_fifty_dollar_stock(desk), stock(), 'SELL', 258, 70.00)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error


# ---------------------------------------------------------------------------
# The seven rows, the direct path beside the expressive one
# ---------------------------------------------------------------------------
#
# NetLiquidation 100,000 CAD, cap 10,000 CAD, 1 USD = 1.40 CAD.
#   at the ask  10.10:  707 fit (9,996.98), 708 do not
#   at the bid   9.90:  721 fit (9,993.06), 722 do not
#   at 9.00 (a limit):  793 fit (9,991.80), 794 do not
#
# (id, action, kind, limit, quote fields that are unset, quantity,
#  placed on the direct path, placed on the expressive path)
DARK = dict(bid=NAN, ask=NAN, last=None, close=None)
ROWS = [
    # 1. BUY LIMIT L: its limit, on both paths
    ('buy-limit/fits', 'BUY', 'limit', 9.00, {}, 793, True, True),
    ('buy-limit/over', 'BUY', 'limit', 9.00, {}, 794, False, False),
    ('buy-limit/dark-quote', 'BUY', 'limit', 9.00, DARK, 793, True, True),
    # 2. SELL LIMIT L with a price in the quote: max(market, L). BUG-01: the
    #    direct path placed the "over" row (722 x 1.00 x 1.4 = 1,010.80)
    ('sell-limit/fits', 'SELL', 'limit', 1.00, {}, 721, True, True),
    ('sell-limit/over', 'SELL', 'limit', 1.00, {}, 722, False, False),
    ('sell-limit/no-bid-a-last-trade/fits', 'SELL', 'limit', 1.00, dict(bid=NAN), 714, True, True),   # x 10.00
    ('sell-limit/no-bid-a-last-trade/over', 'SELL', 'limit', 1.00, dict(bid=NAN), 715, False, False),
    # 3. SELL LIMIT L with no price at all: not evaluable. BUG-01: placed
    ('sell-limit/dark-quote', 'SELL', 'limit', 1.00, DARK, 5, False, False),
    # 4. a plain MARKET order: the side it trades against
    ('market/fits', 'BUY', 'market', None, {}, 707, True, True),
    ('market/over', 'BUY', 'market', None, {}, 708, False, False),
    ('sell-market/fits', 'SELL', 'market', None, {}, 721, True, True),
    ('sell-market/over', 'SELL', 'market', None, {}, 722, False, False),
    # 6. MARKET with a low limit riding along: the market on the expressive
    #    path. BUG-01: the direct path placed the "over" rows (valued at 0.01
    #    a share). Since decision 6 (D79) the direct path sends NO opening that
    #    says market and states a limit - the rows that fit included - and
    #    says why in the contradiction's words (SAYS_BOTH), not the gate's.
    ('market+low-limit/fits', 'BUY', 'market+limit', 0.01, {}, 707, False, True),
    ('market+low-limit/over', 'BUY', 'market+limit', 0.01, {}, 708, False, False),
    ('sell-market+low-limit/over', 'SELL', 'market+limit', 0.01, {}, 722, False, False),
    ('market+low-limit/no-ask-a-last-trade/fits', 'BUY', 'market+limit', 0.01, dict(ask=NAN), 714, False, True),
    ('market+low-limit/no-ask-a-last-trade/over', 'BUY', 'market+limit', 0.01, dict(ask=NAN), 715, False, False),
    # 7. MARKET with a limit and no price at all: not evaluable. BUG-01: placed
    ('market+limit/dark-quote', 'BUY', 'market+limit', 0.01, DARK, 5, False, False),
    ('sell-market+limit/dark-quote', 'SELL', 'market+limit', 99.0, DARK, 5, False, False),
]
# The two rows where the paths still answer differently. In both the DIRECT
# path is the stricter one, so nothing goes out that the expressive path
# refuses; making them agree would place orders that are refused today, which
# is the owner's decision (what `--market --limit` means; what a quote is).
THE_OWNERS_ROWS = [
    # 5. MARKET, the side it trades against unset, a last trade in the quote
    ('market/no-ask-a-last-trade', 'BUY', 'market', None, dict(ask=NAN), 5, False, True),
    ('sell-market/no-bid-a-last-trade', 'SELL', 'market', None, dict(bid=-1.0), 5, False, True),
    # 6'. MARKET with a limit ABOVE the market: 700 x 10.10 x 1.4 = 9,898 fits,
    #     and the direct path values it at 100.00 a share
    ('market+high-limit', 'BUY', 'market+limit', 100.0, {}, 700, False, True),
]


def _ids(rows):
    return [row[0] for row in rows]


async def _send(trader, path, contract, action, kind, limit, quantity, **kwargs):
    if path == 'direct':
        return await direct_order(trader, contract, action, quantity,
                                  None if kind == 'market' else limit, market=kind != 'limit', **kwargs)
    spec = {'order_type': 'LIMIT' if kind == 'limit' else 'MARKET'}
    if kind != 'market':
        spec['limit_price'] = limit
    return await proposal_path_order(trader, contract, action, quantity, spec=spec)


def _expected_order(action, kind, limit, quantity):
    return (action, float(quantity), 'LMT' if kind == 'limit' else 'MKT', limit if kind == 'limit' else None)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct', 'proposal'])
@pytest.mark.parametrize(('name', 'action', 'kind', 'limit', 'unset', 'quantity', 'direct', 'expressive'),
                         ROWS + THE_OWNERS_ROWS, ids=_ids(ROWS + THE_OWNERS_ROWS))
async def test_the_valuation_table_on_both_paths(
        desk, path, name, action, kind, limit, unset, quantity, direct, expressive):
    trader = desk(quotes={100: quote(stock(), **unset)})
    result = await _send(trader, path, stock(), action, kind, limit, quantity)
    goes_out = direct if path == 'direct' else expressive
    if goes_out:
        assert result.is_success(), result.error
        assert placed(trader) == [_expected_order(action, kind, limit, quantity)]
    else:
        assert not result.is_success()
        if path == 'direct' and kind == 'market+limit':
            # decision 6: the request contradicts itself and would open. It
            # is not valued; the words are the contradiction's.
            assert SAYS_BOTH in result.error
            assert TOO_CONCENTRATED not in result.error and NO_PRICE not in result.error
        else:
            assert TOO_CONCENTRATED in result.error or NO_PRICE in result.error
        assert trader.placed == [] and submissions(trader) == []


def test_the_paths_agree_on_every_row_but_the_owners():
    says_both = [(direct, expressive) for _, _, kind, *_, direct, expressive in ROWS + THE_OWNERS_ROWS
                 if kind == 'market+limit']
    assert all(direct == expressive for _, _, kind, *_, direct, expressive in ROWS if kind != 'market+limit')
    # ... the rows on which the paths differ BY DECISION (6): the direct path
    # sends no opening that says market and states a limit, whatever the
    # expressive path makes of the market order (it places the ones that fit)
    assert says_both and all(not direct for direct, _ in says_both)
    assert any(expressive for _, expressive in says_both)
    # ... and where they do not agree, it is the direct path that refuses
    assert all((direct, expressive) == (False, True) for *_, direct, expressive in THE_OWNERS_ROWS)


# An option (x100) quoted 4.90 / 5.10 / 5.00 / 4.50. One contract is a hundred
# shares, and the value handed to the gate has to say so:
#   at the ask 5.10: 14 contracts fit (9,996 CAD), 15 do not (10,710)
#   at the bid 4.90: 14 contracts fit (9,604 CAD), 15 do not (10,290)
OPTION_ROWS = [
    ('sell-limit-lowball/fits', 'SELL', 'limit', 0.05, {}, 14, True),
    ('sell-limit-lowball/over', 'SELL', 'limit', 0.05, {}, 15, False),       # BUG-01: 15 x 0.05 x 100 = 75 USD
    # placed on the EXPRESSIVE path; on the direct path an opening that says
    # market and states a limit is not sent at all (decision 6, D79)
    ('market+low-limit/fits', 'BUY', 'market+limit', 0.05, {}, 14, True),
    ('market+low-limit/over', 'BUY', 'market+limit', 0.05, {}, 15, False),   # BUG-01
    ('sell-limit/dark-quote', 'SELL', 'limit', 0.05, DARK, 1, False),        # BUG-01
    ('buy-limit/dark-quote', 'BUY', 'limit', 5.00, DARK, 14, True),          # 14 x 5.00 x 100 x 1.4 = 9,800
]


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['direct', 'proposal'])
@pytest.mark.parametrize(('name', 'action', 'kind', 'limit', 'unset', 'contracts', 'goes_out'),
                         OPTION_ROWS, ids=_ids(OPTION_ROWS))
async def test_the_valuation_of_an_option_carries_its_multiplier_on_both_paths(
        desk, path, name, action, kind, limit, unset, contracts, goes_out):
    book = {200: quote(option(), **{**dict(bid=4.90, ask=5.10, last=5.00, close=4.50), **unset})}
    trader = desk(quotes=book)
    result = await _send(trader, path, option(), action, kind, limit, contracts)
    if path == 'direct' and kind == 'market+limit':
        # decision 6: not sent and not valued, whether or not it would fit
        assert not result.is_success()
        assert SAYS_BOTH in result.error
        assert trader.placed == [] and submissions(trader) == []
    elif goes_out:
        assert result.is_success(), result.error
        assert placed(trader) == [_expected_order(action, kind, limit, contracts)]
    else:
        assert not result.is_success()
        assert TOO_CONCENTRATED in result.error or NO_PRICE in result.error
        assert trader.placed == [] and submissions(trader) == []


# ---------------------------------------------------------------------------
# The same rows as EXITS: placed whole, whatever the valuation does
# ---------------------------------------------------------------------------

def _raises(*args, **kwargs):
    raise RuntimeError('the valuation is broken')


@deal.ensure(lambda _: _.result[1], message='a postcondition that fires on every answer')
def _violates_its_contract(action, order_type, limit_price, built_limit, marketable, last, close,
                           quantity, multiplier):
    return (0.0, False)


# What stands in for gate_valuation.direct_opening_valuation at its call site.
VALUATIONS = {
    'working': None,
    'raises': _raises,
    'contract-error': _violates_its_contract,                       # deal.PostContractError
    'answers-nonsense': lambda *args, **kwargs: 'not a pair',
    'answers-a-fortune': lambda *args, **kwargs: (1e300, True),
    'answers-not-evaluable': lambda *args, **kwargs: (0.0, False),
}


def test_the_stand_in_that_violates_its_contract_does():
    with pytest.raises(deal.PostContractError):
        _violates_its_contract('SELL', 'LIMIT', 1.0, 1.0, 9.9, 10.0, 9.5, 5.0, 1.0)


@pytest.mark.asyncio
@pytest.mark.parametrize('valuation', list(VALUATIONS))
@pytest.mark.parametrize('instrument', [stock, option], ids=['stock', 'option'])
@pytest.mark.parametrize(('name', 'action', 'kind', 'limit', 'unset', 'quantity', 'direct', 'expressive'),
                         ROWS + THE_OWNERS_ROWS, ids=_ids(ROWS + THE_OWNERS_ROWS))
async def test_every_row_of_the_table_is_placed_whole_when_it_reduces_a_position(
        desk, monkeypatch, name, action, kind, limit, unset, quantity, direct, expressive, instrument, valuation):
    """Each order of the table against a position twice its size on the other
    side: an exit. It goes out whole in every row - the rows an OPEN is refused
    in included - with the account worth 1 CAD, and with the valuation working,
    raising, violating its own contract or answering anything at all. The
    value is computed before the order is classified; an exit never reads it."""
    contract = instrument()
    held = 2 * quantity if action == 'SELL' else -2 * quantity
    trader = desk(positions=[(contract, held)], net_liquidation=1.0,
                  quotes={contract.conId: quote(contract, **unset)})
    if VALUATIONS[valuation] is not None:
        monkeypatch.setattr(runtime_module, 'direct_opening_valuation', VALUATIONS[valuation])
    result = await _send(trader, 'direct', contract, action, kind, limit, quantity)
    assert result.is_success(), result.error
    assert placed(trader) == [_expected_order(action, kind, limit, quantity)]
    record, = submissions(trader)
    assert record.metadata['exit_class'] is True


@pytest.mark.asyncio
@pytest.mark.parametrize('valuation', list(VALUATIONS))
@pytest.mark.parametrize('snapshot', ['dark', 'fails'])
async def test_an_exit_with_a_lowball_limit_goes_out_with_market_data_dark(desk, monkeypatch, snapshot, valuation):
    """The state the repair newly refuses an opening SELL in - a limit far
    below the market and no price to value it against - with a position
    behind the order: SELL 100 LIMIT 0.01 of 100 held is a close and is sent."""
    trader = desk(positions=[(stock(), 100)], net_liquidation=1.0, quotes={100: dark(stock())})
    if snapshot == 'fails':
        trader.client.get_snapshot = AsyncMock(side_effect=RuntimeError('10197: no market data'))
    if VALUATIONS[valuation] is not None:
        monkeypatch.setattr(runtime_module, 'direct_opening_valuation', VALUATIONS[valuation])
    result = await direct_order(trader, stock(), 'SELL', 100, 0.01)
    assert result.is_success(), result.error
    assert placed(trader) == [('SELL', 100.0, 'LMT', 0.01)]


@pytest.mark.asyncio
@pytest.mark.parametrize('valuation', [name for name in VALUATIONS if name != 'working'])
async def test_a_valuation_that_fails_refuses_an_open_and_never_raises_out_of_the_placement(
        desk, monkeypatch, caplog, valuation):
    """The block that values the order is total: whatever happens in it the
    order is handed over as "not evaluable". A short is then refused; a BUY
    limit is still valued - at its limit, by the executioner's own fallback."""
    monkeypatch.setattr(runtime_module, 'direct_opening_valuation', VALUATIONS[valuation])
    trader = desk()
    short = await direct_order(trader, stock(), 'SELL', 5, 12.00)
    market = await direct_order(trader, stock(), 'BUY', 5)
    if valuation == 'answers-a-fortune':
        assert TOO_CONCENTRATED in short.error and TOO_CONCENTRATED in market.error
    else:
        assert NO_PRICE in short.error and NO_PRICE in market.error
    assert trader.placed == []
    if valuation in ('raises', 'contract-error', 'answers-nonsense'):
        assert any('could not value' in record.getMessage() and record.levelname == 'ERROR'
                   for record in caplog.records)
    bounded = await direct_order(trader, stock(), 'BUY', 793, 9.00)
    if valuation == 'answers-a-fortune':
        assert not bounded.is_success() and TOO_CONCENTRATED in bounded.error
    else:
        assert bounded.is_success(), bounded.error
        assert placed(trader) == [('BUY', 793.0, 'LMT', 9.00)]
        over = await direct_order(desk(), stock(), 'BUY', 794, 9.00)
        assert not over.is_success() and TOO_CONCENTRATED in over.error


# ---------------------------------------------------------------------------
# The multiplier is read INSIDE the block
# ---------------------------------------------------------------------------
#
# TradeExecutioner._multiplier answers NaN for a multiplier that is not a
# number - but float() of an integer too large for a double raises
# OverflowError, which it does not catch. Until the repair this path read the
# multiplier before it valued the order, outside any guard, so that exception
# failed EVERY direct order on such a contract: a close as much as an open.
# It is one of the arguments of the valuation now and is read inside the
# block, which is the one part of "the block is total" that changes what an
# EXIT does - in its favour: it goes out. An open is still not placed.

def _the_reader_raises(contract):
    raise OverflowError('int too large to convert to float')


def _with_a_multiplier_that_cannot_be_read(monkeypatch, how):
    """The harness's stock, with a multiplier no reader can turn into a number."""
    contract = stock()
    if how == 'the-reader-raises':
        monkeypatch.setattr(TradeExecutioner, '_multiplier', staticmethod(_the_reader_raises))
    else:
        assert how == 'too-large-for-a-float'
        contract.multiplier = 10 ** 400
        with pytest.raises(OverflowError):
            TradeExecutioner._multiplier(contract)
    return contract


_NO_MULTIPLIER = ['the-reader-raises', 'too-large-for-a-float']


@pytest.mark.asyncio
@pytest.mark.parametrize('how', _NO_MULTIPLIER)
@pytest.mark.parametrize(('held', 'action', 'limit'), [
    pytest.param(100, 'SELL', 0.01, id='close-at-a-lowball-limit'),
    pytest.param(100, 'SELL', None, id='close-at-the-market'),
    pytest.param(-100, 'BUY', None, id='cover-at-the-market'),
    pytest.param(-100, 'BUY', 99.0, id='cover-at-a-high-limit'),
])
async def test_an_exit_goes_out_when_the_multiplier_cannot_be_read(desk, monkeypatch, caplog, held, action, limit, how):
    """The whole holding, in an account worth 1 CAD. The valuation fails on
    the multiplier, says so at ERROR, and the exit - which never reads the
    value - is placed as sent."""
    contract = _with_a_multiplier_that_cannot_be_read(monkeypatch, how)
    trader = desk(positions=[(contract, held)], net_liquidation=1.0)
    result = await direct_order(trader, contract, action, 100, limit)
    assert result.is_success(), result.error
    assert placed(trader) == [(action, 100.0, 'MKT' if limit is None else 'LMT', limit)]
    assert any('could not value' in record.getMessage() and 'OverflowError' in record.getMessage()
               and record.levelname == 'ERROR' for record in caplog.records)


@pytest.mark.asyncio
@pytest.mark.parametrize('how', _NO_MULTIPLIER)
async def test_the_reduction_of_a_flip_goes_out_when_the_multiplier_cannot_be_read(desk, monkeypatch, how):
    """Long 10, SELL 15: the 10 that close are placed; the 5 that would open
    a short have no value and are not."""
    contract = _with_a_multiplier_that_cannot_be_read(monkeypatch, how)
    trader = desk(positions=[(contract, 10)])
    result = await direct_order(trader, contract, 'SELL', 15, 9.00)
    assert placed(trader) == [('SELL', 10.0, 'LMT', 9.00)]
    outcome = result.execution_outcome
    assert outcome['reduction']['status'] == 'SUBMITTED' and outcome['reduction']['quantity'] == 10.0
    assert outcome['opening']['status'] == 'REJECTED' and outcome['opening']['quantity'] == 5.0


@pytest.mark.asyncio
@pytest.mark.parametrize('how', _NO_MULTIPLIER)
@pytest.mark.parametrize(('action', 'limit'), [
    pytest.param('BUY', 9.00, id='buy-limit'),
    pytest.param('BUY', None, id='buy-market'),
    pytest.param('SELL', 12.00, id='sell-limit'),
    pytest.param('SELL', None, id='sell-market'),
])
async def test_an_open_is_not_placed_when_the_multiplier_cannot_be_read(desk, monkeypatch, action, limit, how):
    """Five shares, flat, a 10,000 CAD cap they would fit many times over:
    with no multiplier there is no value, and an open without one is refused
    (a BUY limit by the executioner's own reading of the same multiplier)."""
    contract = _with_a_multiplier_that_cannot_be_read(monkeypatch, how)
    trader = desk()
    result = await direct_order(trader, contract, action, 5, limit)
    assert not result.is_success()
    assert trader.placed == [] and submissions(trader) == []


# ---------------------------------------------------------------------------
# An order sized from an amount is valued at the quantity that was BUILT
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize(('action', 'fits', 'shares', 'over'), [
    # 1 USD = 1.40 CAD; a BUY is sized at the ask (10.10), a SELL at the bid (9.90)
    pytest.param('BUY', 9_997.0, 707, 10_012.0, id='buy'),      # 707 x 10.10 x 1.4 = 9,996.98; 708 -> 10,011.12
    pytest.param('SELL', 9_994.0, 721, 10_008.0, id='sell'),    # 721 x  9.90 x 1.4 = 9,993.06; 722 -> 10,006.92
])
async def test_an_order_sized_from_an_amount_is_valued_at_the_quantity_that_was_built(
        desk, action, fits, shares, over):
    """`mmr buy X --market --amount A` names no quantity: the order is built
    with the whole shares A buys, and those are the shares that are valued.
    One share either side of the 10,000 CAD cap."""
    trader = desk()
    result = await direct_order(trader, stock(), action, None, amount=fits)
    assert result.is_success(), result.error
    assert placed(trader) == [(action, float(shares), 'MKT', None)]
    refused = desk()
    result = await direct_order(refused, stock(), action, None, amount=over)
    assert not result.is_success() and TOO_CONCENTRATED in result.error
    assert refused.placed == []


# ---------------------------------------------------------------------------
# debug=True is retired: the limit that is built IS the limit that was named
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_with_debug_the_built_limit_is_the_named_limit_and_is_what_is_valued(desk):
    """``debug`` used to build a SELL limit ten per cent above the one named (12.00 went
    out at 13.20 and a short was valued at 13.20 a share: 541 fitted the 10,000 CAD cap,
    542 did not). The flag is ignored now (the owner's decision 57): the order goes out
    at the 12.00 it names and is valued there, as without the flag - 595 x 12.00 x 1.4 =
    9,996 fits, 596 does not - and an exit goes out at its limit whatever its value."""
    trader = desk()
    assert (await direct_order(trader, stock(), 'SELL', 595, 12.00, debug=True)).is_success()
    assert placed(trader) == [('SELL', 595.0, 'LMT', 12.00)]
    over = desk()
    refused = await direct_order(over, stock(), 'SELL', 596, 12.00, debug=True)
    assert not refused.is_success() and TOO_CONCENTRATED in refused.error and over.placed == []
    exit_ = desk(positions=[(stock(), 1000)], net_liquidation=1.0)
    assert (await direct_order(exit_, stock(), 'SELL', 1000, 12.00, debug=True)).is_success()
    assert placed(exit_) == [('SELL', 1000.0, 'LMT', 12.00)]


# ---------------------------------------------------------------------------
# What the gate was handed, for generated orders and quotes
# ---------------------------------------------------------------------------

_INSTRUMENTS = {'stock': (stock, 1.0), 'option': (option, 100.0)}
_QUOTE_FIELD = st.sampled_from([NAN, None, -1.0, 0.0, 9.50, 9.90, 10.00, 10.10, 25.00])
_LIMIT = st.sampled_from([0.01, 1.00, 9.89, 9.90, 10.10, 10.11, 12.00, 100.0])


def _price(value):
    try:
        price = float(value)
    except (TypeError, ValueError):
        return None
    return price if math.isfinite(price) and price > 0 else None


@st.composite
def _direct_openings(draw):
    """A direct order with an opening part - from flat, onto a position, or
    through one - on a quote any field of which may not be a price."""
    name = draw(st.sampled_from(sorted(_INSTRUMENTS)))
    action = draw(st.sampled_from(['BUY', 'SELL']))
    kind = draw(st.sampled_from(['limit', 'market', 'market+limit']))
    limit = None if kind == 'market' else draw(_LIMIT)
    shape = draw(st.sampled_from(['flat', 'add', 'cross']))
    size = draw(st.integers(min_value=1, max_value=50))
    toward = size if action == 'BUY' else -size
    held = {'flat': 0, 'add': toward, 'cross': -toward}[shape]
    opening = draw(st.integers(min_value=1, max_value=400))
    quantity = opening + (size if shape == 'cross' else 0)
    fields = {field: draw(_QUOTE_FIELD) for field in ('bid', 'ask', 'last', 'close')}
    fx = draw(st.sampled_from([1.0, 1.4]))
    return dict(name=name, action=action, kind=kind, limit=limit, held=held, quantity=quantity,
                opening=opening, fields=fields, fx=fx, shape=shape)


def _what_the_gate_was_handed(order):
    """Send the order down the direct path; return the gate's ``position_value``
    / ``position_value_evaluable`` for its opening part (None if the gate was
    never asked) and what reached the broker."""
    instrument, _ = _INSTRUMENTS[order['name']]
    contract = instrument()
    with tempfile.TemporaryDirectory(prefix='mmr-direct-rule-') as directory:
        trader = money_trader(pathlib.Path(directory), positions=[(contract, order['held'])],
                              net_liquidation=1e12, rates={'USD': order['fx']},
                              quotes={contract.conId: quote(contract, **order['fields'])})
        seen = []
        evaluate = trader.risk_gate.evaluate

        def watched(**kwargs):
            seen.append((kwargs['position_value'], kwargs['position_value_evaluable']))
            return evaluate(**kwargs)

        trader.risk_gate.evaluate = watched
        try:
            asyncio.run(_send(trader, 'direct', contract, order['action'], order['kind'], order['limit'],
                              order['quantity']))
            orders = sent(trader)
        finally:
            close_trader(trader)
    assert len(seen) <= 1
    return (seen[0] if seen else None), orders


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(order=_direct_openings())
@example(order=dict(name='stock', action='SELL', kind='limit', limit=0.01, held=0, quantity=5000, opening=5000,
                    fields=dict(bid=9.90, ask=10.10, last=10.00, close=9.50), fx=1.4, shape='flat'))
@example(order=dict(name='stock', action='SELL', kind='limit', limit=1.00, held=10, quantity=1010, opening=1000,
                    fields=dict(bid=9.90, ask=10.10, last=10.00, close=9.50), fx=1.4, shape='cross'))
@example(order=dict(name='option', action='BUY', kind='market+limit', limit=0.01, held=0, quantity=14, opening=14,
                    fields=dict(bid=NAN, ask=None, last=5.00, close=-1.0), fx=1.0, shape='flat'))
@example(order=dict(name='stock', action='SELL', kind='limit', limit=1.00, held=0, quantity=5, opening=5,
                    fields=dict(bid=NAN, ask=NAN, last=None, close=0.0), fx=1.4, shape='flat'))
def test_the_gate_is_never_handed_less_than_the_rule_gives_the_same_order_on_the_same_quote(order):
    """For ALL direct orders with an opening part - either side, LIMIT or
    MARKET, a limit absent, below or above the market, every quote field a
    price or NaN / None / -1 / 0, a stock and an option x100, FX 1 and 1.4:

      * an order the gate was told it could value was valued at no less than
        ``opening_valuation`` gives it on the same quote (in the account's
        currency) - and at no less than the direct path's old figure;
      * an order the rule cannot value was never called evaluable, and its
        opening part did not reach the broker.

    An order that says MARKET and states a limit is drawn apart (the owner's
    decision 6, fix unit D79): its opening part is not sent and never reaches
    the gate - nothing is valued - and the reducing half of one that crosses
    a position goes out as it always did."""
    if order['kind'] == 'market+limit':
        handed, orders = _what_the_gate_was_handed(order)
        event('market+limit: the opening part is not sent, and not valued')
        assert handed is None, 'an opening that says market and states a limit reached the gate'
        assert orders == ([(order['action'], float(abs(order['held'])))] if order['shape'] == 'cross' else [])
        return
    _, multiplier = _INSTRUMENTS[order['name']]
    fields = order['fields']
    marketable = fields['ask'] if order['action'] == 'BUY' else fields['bid']
    live = next((price for price in map(_price, (marketable, fields['last'], fields['close']))
                 if price is not None), None)
    rule, rule_evaluable = opening_valuation(
        order['action'], 'LIMIT' if order['kind'] == 'limit' else 'MARKET',
        order['limit'] if order['kind'] == 'limit' else None, live, order['opening'], multiplier)
    today_price = _price(order['limit']) or _price(marketable)
    handed, orders = _what_the_gate_was_handed(order)
    opened = len(orders) == (2 if order['shape'] == 'cross' else 1)
    assert handed is not None, 'the opening part never reached the gate'
    value, evaluable = handed
    event(f'{order["kind"]}: {"valued" if evaluable else "not evaluable"}')
    if not rule_evaluable or today_price is None:
        assert not evaluable and not opened
        return
    assert evaluable
    # (to a part in 10^12: the opening half of a crossing order is valued as
    # its share of the whole order's value, one rounding away from its own)
    assert value >= rule * order['fx'] * (1 - 1e-12)
    assert value >= order['opening'] * today_price * multiplier * order['fx'] * (1 - 1e-12)
    # the reduction half of a crossing order went out whatever the gate said
    if order['shape'] == 'cross':
        assert orders[0] == (order['action'], float(abs(order['held'])))


# ---------------------------------------------------------------------------
# TradeExecutioner.place_order with no value from its caller
# ---------------------------------------------------------------------------

async def _through_the_executioner(trader, contract, action, quantity, limit, **kwargs):
    """``TradeExecutioner.place_order`` with NO value from its caller."""
    pair = trader.executioner.helper_create_order(
        contract, action, quote(contract), None, quantity, limit, False, 0.0, 'global')
    assert isinstance(pair, ContractOrderPair)
    observable = await trader.executioner.place_order(pair, ExecutorCondition.SANITY_CHECK, **kwargs)
    try:
        return await observable.pipe(ops.take(1)), ''
    except Exception as ex:
        return None, str(ex)


@pytest.mark.asyncio
@pytest.mark.parametrize(('instrument', 'limit'), [
    pytest.param(stock, 1.00, id='stock-lowball'),
    pytest.param(stock, 12.00, id='stock-above-the-market'),
    pytest.param(option, 0.05, id='option-lowball'),
])
async def test_an_opening_sell_handed_over_without_a_value_is_not_valued_at_its_limit(desk, instrument, limit):
    """One share, a cap of 10,000 CAD: at its limit this order "fits" whatever
    the limit is. A SELL limit is a floor, not a valuation; with no value from
    the caller the order has none, and an open that cannot be valued is
    refused."""
    trader = desk()
    trade, error = await _through_the_executioner(trader, instrument(), Action.SELL, 1, limit)
    assert trade is None and NO_PRICE in error
    assert trader.placed == [] and submissions(trader) == []


@pytest.mark.asyncio
async def test_a_buy_handed_over_without_a_value_is_still_valued_at_its_limit(desk):
    """793 x 9.00 x 1.4 = 9,991.80 CAD fits, 794 does not: unchanged."""
    trader = desk()
    trade, error = await _through_the_executioner(trader, stock(), Action.BUY, 793, 9.00)
    assert error == '' and placed(trader) == [('BUY', 793.0, 'LMT', 9.00)]
    over = desk()
    trade, error = await _through_the_executioner(over, stock(), Action.BUY, 794, 9.00)
    assert trade is None and TOO_CONCENTRATED in error and over.placed == []


@pytest.mark.asyncio
async def test_an_opening_sell_handed_over_with_a_value_is_judged_on_that_value(desk):
    """The caller's value still decides: 7,142 USD is 9,998.80 CAD and fits."""
    trader = desk()
    trade, error = await _through_the_executioner(
        trader, stock(), Action.SELL, 700, 1.00, position_value_hint=7142.0)
    assert error == '' and sent(trader) == [('SELL', 700.0)]
    over = desk()
    trade, error = await _through_the_executioner(
        over, stock(), Action.SELL, 700, 1.00, position_value_hint=7143.0)
    assert trade is None and TOO_CONCENTRATED in error


@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'action'), [(100, Action.SELL), (-100, Action.BUY)], ids=['close', 'cover'])
async def test_an_exit_handed_over_without_a_value_goes_out(desk, held, action):
    """An exit needs no value: the whole holding at a limit of one cent, in an
    account worth 1 CAD."""
    trader = desk(positions=[(stock(), held)], net_liquidation=1.0)
    trade, error = await _through_the_executioner(trader, stock(), action, 100, 0.01)
    assert error == '' and trade is not None
    assert placed(trader) == [(str(action), 100.0, 'LMT', 0.01)]
    record, = submissions(trader)
    assert record.metadata['exit_class'] is True


# ---------------------------------------------------------------------------
# A position-crossing order whose opening half is now refused
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_flip_with_a_lowball_limit_closes_and_does_not_open(desk):
    """Long 10, `mmr sell X --limit 1 --quantity 1010`: 10 close; 1,000 would
    open a 13,860 CAD short that was valued at 1,400 and placed."""
    trader = desk(positions=[(stock(), 10)])
    result = await direct_order(trader, stock(), 'SELL', 1010, 1.00)
    assert placed(trader) == [('SELL', 10.0, 'LMT', 1.00)]
    outcome = result.execution_outcome
    assert outcome['reduction'] == {'status': 'SUBMITTED', 'quantity': 10.0, 'order_ids': [1]}
    assert outcome['opening']['status'] == 'REJECTED' and outcome['opening']['quantity'] == 1000.0
    assert TOO_CONCENTRATED in outcome['opening']['error']
    assert result.error.startswith('PARTIAL: reduction SUBMITTED; opening REJECTED')
    assert [record.metadata.get('exit_class') for record in submissions(trader)] == [True]


@pytest.mark.asyncio
async def test_a_flip_whose_opening_half_fits_at_the_market_still_goes_out_whole(desk):
    """Long 10, SELL 731 LIMIT 1.00: 721 open a 9,993.06 CAD short - inside
    the cap at the bid, so both halves are placed, as before."""
    trader = desk(positions=[(stock(), 10)])
    result = await direct_order(trader, stock(), 'SELL', 731, 1.00)
    assert result.is_success(), result.error
    assert placed(trader) == [('SELL', 10.0, 'LMT', 1.00), ('SELL', 721.0, 'LMT', 1.00)]
    over = desk(positions=[(stock(), 10)])
    await direct_order(over, stock(), 'SELL', 732, 1.00)
    assert placed(over) == [('SELL', 10.0, 'LMT', 1.00)]


@pytest.mark.asyncio
async def test_a_refused_opening_half_leaves_the_close_placed_and_names_the_stop_it_cancelled(tmp_path):
    """Long 10 with the operator's stop working on all 10. SELL 1210 LIMIT
    1.00 on the direct path: the close of 10 cancels the stop to make room for
    itself and is placed; the 1,200 that would open a short are 11,976 USD at
    the bid against a 10,000 cap and are refused (valued at their limit they
    were 1,200 USD, and placed).

    The reply is PARTIAL: reduction SUBMITTED, opening REJECTED. It names the
    stop the close cancelled, and nothing is put back - the close that
    replaced it is working, and the opening half sent nothing."""
    stack = staged_stack(tmp_path, held=10, other_held=50, gate=True)
    broker = stack.broker
    try:
        stop = await stack.api.place_standalone_order(audit(), 'SELL', 10, 'STP', aux_price=8.25)
        assert stop.is_success(), stop.error
        stop_id = stop.obj.order.orderId
        before = len(broker.sent)

        result = await stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=1210, limit_price=1.00, market_order=False,
            client_intent_id='crossing')

        outcome = result.execution_outcome
        assert outcome['reduction']['status'] == 'SUBMITTED' and outcome['reduction']['quantity'] == 10.0
        assert outcome['opening']['status'] == 'REJECTED' and outcome['opening']['quantity'] == 1200.0
        assert TOO_CONCENTRATED in outcome['opening']['error']
        assert result.error.startswith('PARTIAL: reduction SUBMITTED; opening REJECTED')
        # what reached the broker after the stop: the close, and nothing else
        assert [(s.order_type, s.action, s.quantity, s.limit_price) for s in broker.sent[before:]] == [
            ('LMT', 'SELL', 10.0, 1.00)]
        # the stop was cancelled for the close, is named, and is not put back
        assert broker.cancels == [stop_id]
        (line,) = result.warnings
        assert f'(order {stop_id})' in line and 'cancelled working STP SELL 10 AUDIT' in line
        assert [(s.order_type, s.quantity) for s in broker.working(audit())] == [('LMT', 10.0)]
        assert stack.trader.executioner.__dict__.get('_displaced', []) == []
        assert stack.journal('crossing')['status'] == 'PARTIAL'
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# A close the server classifies before its position read lists the holding
# ---------------------------------------------------------------------------
#
# "An exit" is what the server classifies against the position the broker
# reports AT THE MOMENT IT CLASSIFIES THE ORDER (Trader.split_for_order, then
# order_reduces_exposure). The concentration check reads the position again
# one step later, after the margin preview. On a connection that is still
# receiving its positions - the other holding is listed, this one not yet; a
# read that raises behaves the same - the first reads can miss a holding the
# later one sees. The order is then an OPEN, by design: it is gated, nothing
# is cancelled to make room for it, and the position it is judged to leave is
# |held - sold - what is already working on that side| at the order's value.
#
# For such an order the repair is not a no-op, and its own record said it
# was: "for a stock that ends at the concentration check on both trees", and
# "the same order sent MARKET or with a near-market limit was refused before".
# The first is true of a position that cannot be read at ANY read, the second
# of a holding that no read lists. Both are false in this state.
# Held 1,500 AUDIT, bid 9.98, NetLiquidation 100,000 USD, cap 10%:
#
#   SELL 1500 on the direct path          before the repair          now
#   LIMIT 9.97 / 0.01, no price           PLACED (valued at its      refused (no price)
#                                         limit; leaves nothing)
#   LIMIT 0.01, the own stop working      PLACED beside the stop:    refused (14.97% > 10%)
#                                         3,000 on offer, 1,500 held
#   MARKET + limit 0.01, stop / no price  PLACED / PLACED            refused / refused
#   LIMIT, a price, no stop               placed                     placed
#   MARKET, a price / no price            placed / refused           placed / refused
#
# Each order the repair stops here went to the chokepoint as an OPEN before
# it, so these are opens it newly refuses - but they are opens that may be
# reducing a real holding, which is what its record denied for a stock. The
# expressive path has answered every row this way since 2026-11-14; the direct
# path now gives the same answer in each.

_LISTED_LATE_ROWS = [
    # (id, limit, MARKET, the book, the operator's stop working, placed)
    ('limit-near-the-market/no-price', 9.97, False, 'dark', False, False),            # was PLACED
    ('limit-lowball/no-price', 0.01, False, 'dark', False, False),                    # was PLACED
    ('limit-lowball/no-snapshot', 0.01, False, 'no-snapshot', False, False),          # was PLACED
    ('limit-lowball/own-stop-working', 0.01, False, 'quoted', True, False),           # was PLACED beside the stop
    ('market+low-limit/own-stop-working', 0.01, True, 'quoted', True, False),         # was PLACED beside the stop
    ('market+low-limit/no-price', 0.01, True, 'dark', False, False),                  # was PLACED
    # the same before and after
    ('limit-lowball/a-price', 0.01, False, 'quoted', False, True),
    ('limit-near-the-market/a-price', 9.97, False, 'quoted', False, True),
    ('limit-above-the-market/a-price', 12.00, False, 'quoted', False, True),
    ('limit-near-the-market/own-stop-working', 9.97, False, 'quoted', True, False),
    ('market/a-price', None, True, 'quoted', False, True),
    ('market/no-price', None, True, 'dark', False, False),
    ('market/own-stop-working', None, True, 'quoted', True, False),
    ('market+low-limit/a-price', 0.01, True, 'quoted', False, True),
]
HELD = 1500


def _positions_read(stack, when):
    """``listed``: every read lists the holding. Otherwise the first three
    reads - the look the server takes at the order before the account order
    lock (the owner's decision 16a, D41: does any part of it use a quote?)
    and its classification of the order under the lock, two reads - do not:
    ``not-yet-listed`` answers with the other holding only, ``unreadable``
    raises. The read after them (the concentration check's) is the broker's.
    (Until D41 there was no look before the lock, and it was the first two.)"""
    if when == 'listed':
        return
    listed = stack.trader.get_positions
    reads = []

    def get_positions():
        reads.append(1)
        if len(reads) <= 3:
            if when == 'unreadable':
                raise ConnectionError('positions feed down')
            return [Position(stack.trader.ib_account, other(), 50, 20.0)]
        return listed()

    stack.trader.get_positions = get_positions


async def _close_all(stack, path, limit, market):
    if path == 'direct':
        return await stack.api.place_order_simple(
            audit(), 'SELL', equity_amount=None, quantity=HELD, limit_price=limit, market_order=market,
            client_intent_id='the-close')
    spec = {'order_type': 'MARKET'} if market else {'order_type': 'LIMIT'}
    if limit is not None:
        spec['limit_price'] = limit
    return await stack.api.place_expressive_order(
        audit(), 'SELL', HELD, spec, algo_name='proposal', client_intent_id='the-close')


@pytest.mark.asyncio
@pytest.mark.parametrize('when', ['listed', 'not-yet-listed', 'unreadable'])
@pytest.mark.parametrize('path', ['direct', 'expressive'])
@pytest.mark.parametrize(('name', 'limit', 'market', 'book', 'stop', 'goes_out'), _LISTED_LATE_ROWS,
                         ids=_ids(_LISTED_LATE_ROWS))
async def test_a_close_of_a_holding_the_server_has_not_listed_yet_is_an_open_on_both_paths(
        tmp_path, name, limit, market, book, stop, goes_out, path, when):
    """SELL 1500 of 1,500 held, every row of the table, on both paths.

    ``listed``: the order is an exit. It goes out whole in EVERY row - with no
    price, with a lowball limit, in an account it would be 15% of - and a stop
    that was working is cancelled to make room for it.

    ``not-yet-listed`` / ``unreadable``: the same order is an open. It gets the
    verdict of the table, the same on both paths, nothing is cancelled for it,
    and a stop that was working still is."""
    stack = staged_stack(tmp_path, held=HELD, other_held=50, gate=True)
    try:
        stop_id = None
        if stop:
            protected = await stack.api.place_standalone_order(audit(), 'SELL', HELD, 'STP', aux_price=8.25)
            assert protected.is_success(), protected.error
            stop_id = protected.obj.order.orderId
        if book == 'dark':
            stack.broker.quotes[audit().conId] = dark(audit())
        elif book == 'no-snapshot':
            del stack.broker.quotes[audit().conId]
        before = len(stack.broker.sent)
        _positions_read(stack, when)

        reply = await _close_all(stack, path, limit, market)

        sent = [(s.action, s.quantity, s.order_type, s.limit_price) for s in stack.broker.sent[before:]]
        the_order = ('SELL', float(HELD), 'MKT' if market else 'LMT', None if market else limit)
        if when == 'listed':
            assert reply.is_success(), reply.error
            assert sent == [the_order]
            assert stack.broker.cancels == ([stop_id] if stop else [])
            assert [s.order_type for s in stack.broker.working(audit())] == [the_order[2]]
            return
        if goes_out:
            assert reply.is_success(), reply.error
            assert sent == [the_order]
        else:
            assert not reply.is_success()
            assert (TOO_CONCENTRATED if book == 'quoted' else NO_PRICE) in reply.error
            assert sent == []
        # an open: nothing was cancelled to make room for it
        assert stack.broker.cancels == []
        assert [s.order_type for s in stack.broker.working(audit())] == (
            ['STP'] if stop else [the_order[2]] if goes_out else [])
    finally:
        stack.close()
