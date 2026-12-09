"""SPEC: the same order gets the same verdict on both order paths.

WHY THIS FILE EXISTS
    There are two ways to place an opening order. ``approve`` and the
    AutoExecutor go through ``place_expressive_order``; ``mmr buy`` /
    ``mmr sell`` go through ``place_order_simple``. Both end at the same risk
    gate, with the same cap. They do not hand it the same number.

    On 2026-11-14 the expressive path stopped valuing an order at the client's
    own limit when that limit says nothing about what the position will be
    worth: a SELL limit is a floor, so a short opened with ``--limit 1`` on a
    $50 stock is a $50-a-share short, not a $1 one. It is valued at
    ``max(live, limit)``. The audit marked the class fixed. The direct path
    was not changed, and still takes the order's limit as its first valuation
    candidate (BUG-01, reproduced 2026-12-10):

        flat, NetLiquidation 100,000, cap 10%, stock quoted 9.90 / 10.10

        SELL 5000 LIMIT 0.01        expressive: refused (69% of NetLiquidation)
                                    direct:     PLACED  (valued at 70.00)
        BUY 5000 MARKET, with a stray limit of 0.01 riding along
                                    expressive: refused
                                    direct:     PLACED

    Nobody chose that difference. A cap that holds on the path with a review
    step and not on the path a human types into is not a cap, and nothing
    would have noticed: no test compared the two.

WHAT IS PINNED
    One statement, in two halves, because one half is false today:

      A. An order whose limit BOUNDS its cost (a BUY limit), or that carries
         no limit (a plain market order), gets the same verdict on both
         paths. True today; it must stay true.

      B. An order whose limit does NOT bound its cost - a SELL limit that
         opens a short, a market order with a limit riding along - gets the
         same verdict on both paths. FALSE today: strict expected failure,
         naming BUG-01, with the reproduced orders pinned. The moment the
         direct path values such an order as the expressive path does, these
         pass, the strict marker turns that into a failure, and the marker
         comes off.

    Verdict means: did the opening shares reach the broker. From flat, onto an
    existing position, and as the opening half of a position-crossing order,
    for a stock and an option (x100), in an account whose currency is not the
    instrument's.

    This file compares the paths with each other and says nothing about which
    number is right; test_gate_valuation.py says what the right number is.
"""

import asyncio
import pathlib
import tempfile
from unittest.mock import AsyncMock

import pytest
from hypothesis import HealthCheck, event, example, given, settings, strategies as st

from gate_money_fixtures import (
    close_trader, direct_order, money_trader, option, proposal_path_order, quote, stock,
)

_INSTRUMENTS = {'stock': (stock, 1), 'option': (option, 100)}
USD_IN_CAD = 1.40


def _opening_reaches_the_broker(path, *, name, action, held, quantity, kind, limit, bid, ask,
                                net_liquidation):
    """Send one order down one path on a fresh server; True when its OPENING
    shares were placed (for an order that crosses the position: its second
    half; the reduction always goes first and is not the subject here)."""
    instrument, _ = _INSTRUMENTS[name]
    contract = instrument()
    with tempfile.TemporaryDirectory(prefix='mmr-parity-spec-') as directory:
        trader = money_trader(
            pathlib.Path(directory), positions=[(contract, held)], net_liquidation=net_liquidation,
            quotes={contract.conId: quote(contract, bid=bid, ask=ask,
                                          last=round((bid + ask) / 2, 4), close=bid)})
        trader.check_order_margin = AsyncMock(return_value={
            'initMarginAfter': net_liquidation * 0.001, 'equityWithLoanAfter': net_liquidation})
        try:
            if path == 'direct':
                # `mmr buy/sell X --quantity Q [--limit L] [--market]`
                asyncio.run(direct_order(trader, contract, action, quantity,
                                         None if kind == 'market' else limit,
                                         market=kind != 'limit'))
            else:
                spec = {'order_type': 'LIMIT' if kind == 'limit' else 'MARKET'}
                if kind != 'market':
                    spec['limit_price'] = limit
                asyncio.run(proposal_path_order(trader, contract, action, quantity, spec=spec))
            placed = [(t.order.action, float(t.order.totalQuantity), t.order.orderType)
                      for t in trader.placed]
        finally:
            close_trader(trader)
    crosses = (action == 'SELL' and 0 < held < quantity) or (action == 'BUY' and 0 < -held < quantity)
    expected_type = 'LMT' if kind == 'limit' else 'MKT'
    assert all(side == action and order_type == expected_type for side, _, order_type in placed), placed
    return len(placed) == (2 if crosses else 1)


def _both_paths(**order):
    return (_opening_reaches_the_broker('direct', **order),
            _opening_reaches_the_broker('proposal', **order))


@st.composite
def _opening_order(draw, orders):
    """An order with an opening part - one of the ``(action, kind)`` pairs in
    ``orders`` - and an account sized so that the position it leaves is
    ``room`` times the cap at the price it can cost: just inside or just
    outside, never on the line."""
    name = draw(st.sampled_from(sorted(_INSTRUMENTS)))
    _, multiplier = _INSTRUMENTS[name]
    action, kind = draw(st.sampled_from(orders))
    shape = draw(st.sampled_from(['flat', 'add', 'cross']))
    size = draw(st.integers(min_value=1, max_value=300))
    toward = size if action == 'BUY' else -size                 # a position the order adds to
    held = {'flat': 0, 'add': toward, 'cross': -toward}[shape]
    quantity = draw(st.integers(min_value=1, max_value=600)) + (size if shape == 'cross' else 0)
    bid = draw(st.integers(min_value=100, max_value=50_000).map(lambda cents: cents / 100))
    ask = round(bid + draw(st.integers(min_value=1, max_value=200)) / 100, 2)
    marketable = ask if action == 'BUY' else bid
    limit = max(0.01, round(marketable * draw(st.sampled_from(
        [0.001, 0.1, 0.5, 0.9, 1.0, 1.1, 2.0, 10.0])), 2))
    # what the order can cost a share: its limit for a BUY limit, otherwise
    # the market or a sell limit above it
    if kind == 'limit' and action == 'BUY':
        cost = limit
    elif kind == 'limit':
        cost = max(marketable, limit)
    else:
        cost = marketable
    opening = quantity - (size if shape == 'cross' else 0)
    leaves = opening + (size if shape == 'add' else 0)
    room = draw(st.sampled_from([0.5, 0.8, 0.97, 1.03, 1.25, 2.0]))
    net_liquidation = leaves * cost * multiplier * USD_IN_CAD * room / 0.10
    return dict(name=name, action=action, held=held, quantity=quantity, kind=kind, limit=limit,
                bid=bid, ask=ask, net_liquidation=net_liquidation), room, shape


# ---------------------------------------------------------------------------
# A. Where the limit bounds the cost, or there is none: true today
# ---------------------------------------------------------------------------

_BOUNDED = [('BUY', 'limit'), ('BUY', 'market'), ('SELL', 'market')]
_UNBOUNDED = [('SELL', 'limit'), ('BUY', 'market+limit'), ('SELL', 'market+limit')]


@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(drawn=_opening_order(_BOUNDED))
def test_a_buy_limit_or_a_plain_market_order_gets_the_same_verdict_on_both_paths(drawn):
    """HALF A."""
    order, room, shape = drawn
    direct, proposal = _both_paths(**order)
    event(f'{order["kind"]} {shape}: {"placed" if proposal else "refused"}')
    assert direct == proposal, (
        f'{order}: the direct path {"placed" if direct else "refused"} what the expressive path '
        f'{"placed" if proposal else "refused"} (position it leaves: {room} of the cap)')
    # and the verdict is the right one, so the two are not agreeing on a mistake
    assert proposal == (room > 1)


# ---------------------------------------------------------------------------
# B. Where the limit does not bound the cost: BUG-01
# ---------------------------------------------------------------------------

_REPRODUCED = dict(name='stock', bid=9.90, ask=10.10, net_liquidation=100_000.0)
BUG_01 = ('BUG-01: the direct order path values an opening order at the client\'s limit price, '
          'so the same order is refused on the expressive path and placed on the direct one')


def test_the_expressive_path_refuses_the_reproduced_orders():
    """The control for the three expected failures below: on the expressive
    path each of these is refused, and a plain market order of the same size
    is refused on the direct path too - so what the direct path lets through
    is the limit, not the size."""
    assert not _opening_reaches_the_broker(
        'proposal', action='SELL', held=0, quantity=5000, kind='limit', limit=0.01, **_REPRODUCED)
    assert not _opening_reaches_the_broker(
        'proposal', action='BUY', held=0, quantity=5000, kind='market+limit', limit=0.01, **_REPRODUCED)
    assert not _opening_reaches_the_broker(
        'proposal', action='SELL', held=10, quantity=1010, kind='limit', limit=1.00, **_REPRODUCED)
    for action in ('BUY', 'SELL'):
        assert not _opening_reaches_the_broker(
            'direct', action=action, held=0, quantity=5000, kind='market', limit=None, **_REPRODUCED)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_01)
def test_a_short_opened_with_a_lowball_limit_is_refused_on_the_direct_path_too():
    """`mmr sell X --limit 0.01 --quantity 5000`, flat, on a stock bid at
    9.90: a 69,300 CAD short in a 100,000 CAD account with a 10% cap."""
    assert not _opening_reaches_the_broker(
        'direct', action='SELL', held=0, quantity=5000, kind='limit', limit=0.01, **_REPRODUCED)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_01)
def test_a_market_order_with_a_stray_low_limit_is_refused_on_the_direct_path_too():
    """`mmr buy X --market --limit 0.01 --quantity 5000`: a market order (the
    limit is not on it) for 70,700 CAD."""
    assert not _opening_reaches_the_broker(
        'direct', action='BUY', held=0, quantity=5000, kind='market+limit', limit=0.01, **_REPRODUCED)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_01)
def test_the_opening_half_of_a_flip_with_a_lowball_limit_is_refused_on_the_direct_path_too():
    """Long 10, `mmr sell X --limit 1 --quantity 1010`: 10 close, 1,000 open a
    13,860 CAD short. The close stands on both paths; the short must not."""
    assert not _opening_reaches_the_broker(
        'direct', action='SELL', held=10, quantity=1010, kind='limit', limit=1.00, **_REPRODUCED)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=BUG_01)
@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(drawn=_opening_order(_UNBOUNDED))
@example(drawn=(dict(action='SELL', held=0, quantity=5000, kind='limit', limit=0.01, **_REPRODUCED),
                0.14, 'flat'))
@example(drawn=(dict(action='BUY', held=0, quantity=5000, kind='market+limit', limit=0.01, **_REPRODUCED),
                0.14, 'flat'))
@example(drawn=(dict(action='BUY', held=0, quantity=700, kind='market+limit', limit=100.0, **_REPRODUCED),
                1.01, 'flat'))
def test_a_short_limit_or_a_market_order_with_a_stray_limit_gets_the_same_verdict_on_both_paths(drawn):
    """HALF B."""
    order, room, shape = drawn
    direct, proposal = _both_paths(**order)
    assert direct == proposal, (
        f'{order}: the direct path {"placed" if direct else "refused"} what the expressive path '
        f'{"placed" if proposal else "refused"} (position it leaves: {room} of the cap)')
    assert proposal == (room > 1)
