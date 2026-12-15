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
    was not changed, and went on taking the order's limit as its first
    valuation candidate (BUG-01, reproduced 2026-12-10):

        flat, NetLiquidation 100,000, cap 10%, stock quoted 9.90 / 10.10

        SELL 5000 LIMIT 0.01        expressive: refused (69% of NetLiquidation)
                                    direct:     PLACED  (valued at 70.00)
        BUY 5000 MARKET, with a stray limit of 0.01 riding along
                                    expressive: refused
                                    direct:     PLACED

    Nobody chose that difference. A cap that holds on the path with a review
    step and not on the path a human types into is not a cap, and nothing
    would have noticed: no test compared the two.

    Since 2026-12 the direct path hands the gate the LARGER of its old figure
    and the expressive path's rule for the order that was built, and nothing
    where either has none (``gate_valuation.direct_opening_valuation``). The
    orders above are refused on both paths. What it deliberately did not do
    is make the two paths equal where the direct one was the stricter: that
    would place orders that are refused today, which is a decision and not a
    repair (the second part of B below).

WHAT IS PINNED
    One statement, in two halves, because in one half the paths differ - by
    the owner's decision since fix unit D79, by accident before it:

      A. An order whose limit BOUNDS its cost (a BUY limit), or that carries
         no limit (a plain market order), gets the same verdict on both
         paths - whenever the quote has the side the order trades against
         (the ask for a BUY, the bid for a SELL). True today; it must stay
         true.

         With that side UNSET and a last trade or a close still in the
         quote, the paths do not agree today, and "the same verdict" would
         be false: the expressive path goes on to the last trade and then
         the close and can place the order; the direct path reads the ask /
         the bid and nothing else, and refuses it. Nobody chose that
         difference either, but it is in the cautious direction, so what is
         pinned for such a quote is the harm alone: the direct path never
         places an opening that the expressive path refuses. (What the
         direct path answers today is pinned, as it is, in
         tests/test_direct_path_valuation.py.)

      B. An order whose limit does NOT bound its cost - a SELL limit that
         opens a short, a market order with a limit riding along - gets the
         same verdict on both paths. This was FALSE in both directions until
         BUG-01's repair, and in one until the owner decided what a
         contradictory pair means (below). So it is pinned twice:

         The harm - TRUE since the repair, and stated for EVERY order with an
         opening part, whether its limit bounds it or not: the direct path
         never places an opening that the expressive path refuses. The three
         reproduced orders stood here as strict expected failures naming
         BUG-01; they are plain tests now. And so that "the direct path
         refuses everything" does not satisfy it: except for the one shape
         named next, the direct path gives the SAME verdict as the expressive
         one.

         The statement in full was FALSE in one direction until fix unit
         D79: a MARKET order carrying a limit ABOVE the market was valued at
         that limit on the direct path, so it was refused there and placed on
         the expressive path (``mmr buy X --market --limit 100 --quantity 700``
         on a 10.10 stock). It stood here as a strict expected failure,
         'decision needed: 22': what a contradictory ``--market --limit`` pair
         means was the owner's.

         DECIDED 2026-12-13 (decision 6, question 22c): "refuse openings
         only" - the direct path sends NO opening that says market and states
         a limit, whatever the limit, and the expressive path is unchanged.
         So the paths differ for that one kind of order BY DECISION, always
         in the cautious direction, and the statement in full is now two:
         a SELL limit that opens a short gets the same verdict on both paths;
         a market-and-limit opening is refused on the direct path whatever
         the expressive path says of the market order.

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

from hypothesis import HealthCheck, event, example, given, settings, strategies as st

from gate_money_fixtures import (
    close_trader, direct_order, money_trader, option, proposal_path_order, quote, stock,
)

_INSTRUMENTS = {'stock': (stock, 1), 'option': (option, 100)}
USD_IN_CAD = 1.40


def _opening_reaches_the_broker(path, *, name, action, held, quantity, kind, limit, bid, ask,
                                unset=None,
                                net_liquidation):
    """Send one order down one path on a fresh server; True when its OPENING
    shares were placed (for an order that crosses the position: its second
    half; the reduction always goes first and is not the subject here).

    ``unset`` names fields of the quote to blank, as ``{field: value}`` with a
    value that is not a price (NaN, None, IB's -1 and 0)."""
    instrument, _ = _INSTRUMENTS[name]
    contract = instrument()
    with tempfile.TemporaryDirectory(prefix='mmr-parity-spec-') as directory:
        trader = money_trader(
            pathlib.Path(directory), positions=[(contract, held)], net_liquidation=net_liquidation,
            quotes={contract.conId: quote(contract, bid=bid, ask=ask,
                                          last=round((bid + ask) / 2, 4), close=bid)})
        trader.check_order_margin = AsyncMock(return_value={
            'initMarginAfter': net_liquidation * 0.001, 'equityWithLoanAfter': net_liquidation})
        for field, not_a_price in (unset or {}).items():
            setattr(trader.quotes[contract.conId], field, not_a_price)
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
# A BUY limit that CROSSES a short: the short is covered and the rest opens a
# long. On the direct path the opening half is handed its share of the value of
# the whole order at its limit - one line, reached by nothing else in the spec
# and, until a review (2026-12-10), by no example anywhere. With that share
# valued at zero this property passed under one Hypothesis seed in twenty: a
# limit order that crosses a position AND is over the cap was drawn once in
# 120 examples. Pinned on either side of the cap, below the market and above
# it, for a stock and an option (x100). The account is sized as `_opening_order`
# sizes it: opening shares x limit x multiplier x 1.40 x room / 10%.
@example(drawn=(dict(name='stock', action='BUY', held=-10, quantity=110, kind='limit', limit=9.00,
                     bid=9.90, ask=10.10, net_liquidation=100 * 9.00 * 1.40 * 0.97 / 0.10), 0.97, 'cross'))
@example(drawn=(dict(name='stock', action='BUY', held=-10, quantity=110, kind='limit', limit=9.00,
                     bid=9.90, ask=10.10, net_liquidation=100 * 9.00 * 1.40 * 1.03 / 0.10), 1.03, 'cross'))
@example(drawn=(dict(name='option', action='BUY', held=-3, quantity=8, kind='limit', limit=6.00,
                     bid=4.90, ask=5.10, net_liquidation=5 * 6.00 * 100 * 1.40 * 0.8 / 0.10), 0.8, 'cross'))
@example(drawn=(dict(name='option', action='BUY', held=-3, quantity=8, kind='limit', limit=6.00,
                     bid=4.90, ask=5.10, net_liquidation=5 * 6.00 * 100 * 1.40 * 1.25 / 0.10), 1.25, 'cross'))
# ... and a short that is most of the order, so that the opening half's share
# of the whole is small: 40 of 290 shares.
@example(drawn=(dict(name='stock', action='BUY', held=-250, quantity=290, kind='limit', limit=9.00,
                     bid=9.90, ask=10.10, net_liquidation=40 * 9.00 * 1.40 * 0.97 / 0.10), 0.97, 'cross'))
@example(drawn=(dict(name='stock', action='BUY', held=-250, quantity=290, kind='limit', limit=9.00,
                     bid=9.90, ask=10.10, net_liquidation=40 * 9.00 * 1.40 * 1.03 / 0.10), 1.03, 'cross'))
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


# What one field of a quote looks like when it is not a price: unset (NaN in
# MMR's tickers, None in ib_async 3), and IB's -1 and 0 for "no quote".
_NOT_A_PRICE = [float('nan'), None, -1.0, 0.0]
_PLAIN_MARKET = [('BUY', 'market'), ('SELL', 'market')]


def _sides(action):
    """(the field the order trades against, the other one)."""
    return ('ask', 'bid') if action == 'BUY' else ('bid', 'ask')


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(drawn=_opening_order(_PLAIN_MARKET), missing=st.sampled_from(_NOT_A_PRICE),
       also=st.sampled_from([(), ('last',), ('close',), ('last', 'close')]))
@example(drawn=(dict(name='stock', action='BUY', held=0, quantity=707, kind='market', limit=None,
                     bid=9.90, ask=10.10, net_liquidation=100_000.0), 1.0003, 'flat'),
         missing=float('nan'), also=('last', 'close'))
def test_a_quote_without_the_side_the_order_does_not_trade_against_changes_nothing(drawn, missing, also):
    """HALF A holds whatever else is missing from the quote: a BUY needs the
    ask and a SELL the bid, on both paths, and neither needs the other side,
    the last trade or the close."""
    order, room, shape = drawn
    _, other = _sides(order['action'])
    direct, proposal = _both_paths(unset={field: missing for field in (other, *also)}, **order)
    assert direct == proposal, (
        f'{order} without {(other, *also)}: the direct path {"placed" if direct else "refused"} '
        f'what the expressive path {"placed" if proposal else "refused"}')
    assert proposal == (room > 1)


@settings(max_examples=100, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(drawn=_opening_order(_PLAIN_MARKET), missing=st.sampled_from(_NOT_A_PRICE),
       last_too=st.booleans())
@example(drawn=(dict(name='stock', action='BUY', held=0, quantity=100, kind='market', limit=None,
                     bid=9.90, ask=10.10, net_liquidation=100_000.0), 7.07, 'flat'),
         missing=float('nan'), last_too=False)
@example(drawn=(dict(name='stock', action='SELL', held=0, quantity=100, kind='market', limit=None,
                     bid=9.90, ask=10.10, net_liquidation=100_000.0), 7.21, 'flat'),
         missing=0.0, last_too=True)
@example(drawn=(dict(name='option', action='BUY', held=-3, quantity=5, kind='market', limit=None,
                     bid=4.90, ask=5.10, net_liquidation=100_000.0), 7.0, 'cross'),
         missing=None, last_too=False)
# A spread wide enough (1.00 / 1.04) that the close - the bid here - and the
# last trade - the mid-point, 1.02 - fall on either side of the cap. The
# expressive path values at the last trade and refuses both orders. A direct
# path that reached for the cheaper of the two would place them:
#   BUY  100: 142.80 CAD at the last trade, 140.00 at the close, cap 141.23
#   SELL 100: 142.80 CAD at the last trade, 140.00 at the close, cap 141.40
@example(drawn=(dict(name='stock', action='BUY', held=0, quantity=100, kind='market', limit=None,
                     bid=1.00, ask=1.04, net_liquidation=1412.32), 0.97, 'flat'),
         missing=float('nan'), last_too=False)
@example(drawn=(dict(name='stock', action='SELL', held=0, quantity=100, kind='market', limit=None,
                     bid=1.00, ask=1.04, net_liquidation=1414.0), 1.01, 'flat'),
         missing=float('nan'), last_too=False)
def test_with_the_side_it_trades_against_unset_the_direct_path_never_places_what_the_expressive_path_refuses(
        drawn, missing, last_too):
    """HALF A, for a quote WITHOUT the side the order trades against but with
    a last trade (or only a close) in it. The two paths do not give the same
    verdict here today - the expressive path values the order at the last
    trade, then the close; the direct path does not value it at all - so what
    is stated is the harm: an opening the expressive path refuses does not go
    out on the direct path.

    And so that "both refuse everything" does not satisfy it: where the price
    the expressive path falls back to is not above the one the account was
    sized at, an order that fits the cap IS placed there."""
    order, room, shape = drawn
    traded, _ = _sides(order['action'])
    unset = {field: missing for field in ((traded, 'last') if last_too else (traded,))}
    direct, proposal = _both_paths(unset=unset, **order)
    event(f'expressive {"placed" if proposal else "refused"}, direct {"placed" if direct else "refused"}')
    assert proposal or not direct, (
        f'{order} without {tuple(unset)}: the direct path placed an opening that the expressive '
        f'path refused (position it leaves at the marketable price: {room} of the cap)')
    # The fallback is the mid-point (below the ask, above the bid) or, with the
    # last trade unset too, the close, which this quote puts at the bid.
    fallback_is_not_dearer = order['action'] == 'BUY' or last_too
    if room > 1 and fallback_is_not_dearer:
        assert proposal, f'{order} without {tuple(unset)}: refused on the expressive path although it fits'


# ---------------------------------------------------------------------------
# B. Where the limit does not bound the cost: BUG-01
# ---------------------------------------------------------------------------

_REPRODUCED = dict(name='stock', bid=9.90, ask=10.10, net_liquidation=100_000.0)


def test_the_expressive_path_refuses_the_reproduced_orders():
    """The control for the three reproduced orders below: on the expressive
    path each of these is refused, and a plain market order of the same size
    is refused on the direct path too - so what the direct path let through
    was the limit, not the size."""
    assert not _opening_reaches_the_broker(
        'proposal', action='SELL', held=0, quantity=5000, kind='limit', limit=0.01, **_REPRODUCED)
    assert not _opening_reaches_the_broker(
        'proposal', action='BUY', held=0, quantity=5000, kind='market+limit', limit=0.01, **_REPRODUCED)
    assert not _opening_reaches_the_broker(
        'proposal', action='SELL', held=10, quantity=1010, kind='limit', limit=1.00, **_REPRODUCED)
    for action in ('BUY', 'SELL'):
        assert not _opening_reaches_the_broker(
            'direct', action=action, held=0, quantity=5000, kind='market', limit=None, **_REPRODUCED)


def test_a_short_opened_with_a_lowball_limit_is_refused_on_the_direct_path_too():
    """`mmr sell X --limit 0.01 --quantity 5000`, flat, on a stock bid at
    9.90: a 69,300 CAD short in a 100,000 CAD account with a 10% cap."""
    assert not _opening_reaches_the_broker(
        'direct', action='SELL', held=0, quantity=5000, kind='limit', limit=0.01, **_REPRODUCED)


def test_a_market_order_with_a_stray_low_limit_is_refused_on_the_direct_path_too():
    """`mmr buy X --market --limit 0.01 --quantity 5000`: a market order (the
    limit is not on it) for 70,700 CAD."""
    assert not _opening_reaches_the_broker(
        'direct', action='BUY', held=0, quantity=5000, kind='market+limit', limit=0.01, **_REPRODUCED)


def test_the_opening_half_of_a_flip_with_a_lowball_limit_is_refused_on_the_direct_path_too():
    """Long 10, `mmr sell X --limit 1 --quantity 1010`: 10 close, 1,000 open a
    13,860 CAD short. The close stands on both paths; the short must not."""
    assert not _opening_reaches_the_broker(
        'direct', action='SELL', held=10, quantity=1010, kind='limit', limit=1.00, **_REPRODUCED)


def _a_limit_rides_on_a_market_order(order):
    """The one shape in which the direct path is the stricter of the two BY
    DECISION (the owner's decision 6 of 2026-12-13, question 22c; fix unit
    D79): the request says MARKET and states a limit price. The direct path
    sends no opening part of such an order, whatever the limit and whatever
    the expressive path makes of the market order (it places the ones that
    fit). Until D79 this was the narrower "a limit ABOVE the market rides on
    a market order", which the direct path refused for a value the order
    would never have."""
    return order['kind'] == 'market+limit'


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(drawn=_opening_order(_BOUNDED + _UNBOUNDED))
@example(drawn=(dict(action='SELL', held=0, quantity=5000, kind='limit', limit=0.01, **_REPRODUCED),
                0.14, 'flat'))
@example(drawn=(dict(action='BUY', held=0, quantity=5000, kind='market+limit', limit=0.01, **_REPRODUCED),
                0.14, 'flat'))
@example(drawn=(dict(action='SELL', held=10, quantity=1010, kind='limit', limit=1.00, **_REPRODUCED),
                0.72, 'cross'))
@example(drawn=(dict(action='BUY', held=0, quantity=700, kind='market+limit', limit=100.0, **_REPRODUCED),
                1.01, 'flat'))
def test_the_direct_path_never_places_an_opening_that_the_expressive_path_refuses(drawn):
    """HALF B, the harm - for every order with an opening part, bounded by
    its limit or not: an opening the expressive path refuses does not go out
    on the direct path.

    And so that "the direct path refuses everything" does not satisfy it:
    except where a limit rides on a MARKET order (refused on the direct path
    where it opens, by decision 6), the direct path gives the same verdict as
    the expressive one - and that verdict is the right one, so the two are
    not agreeing on a mistake."""
    order, room, shape = drawn
    direct, proposal = _both_paths(**order)
    event(f'{order["kind"]} {shape}: expressive {"placed" if proposal else "refused"}, '
          f'direct {"placed" if direct else "refused"}')
    assert proposal or not direct, (
        f'{order}: the direct path placed an opening that the expressive path refused '
        f'(position it leaves: {room} of the cap)')
    assert proposal == (room > 1)
    if not _a_limit_rides_on_a_market_order(order):
        assert direct == proposal, (
            f'{order}: the direct path refused what the expressive path placed '
            f'(position it leaves: {room} of the cap)')


# HALF B, in full, was ONE statement until D79 - "a short limit or a market
# order with a stray limit gets the same verdict on both paths" - and a strict
# xfail for decision 22: it failed on BUY 700 MARKET with a limit of 100
# riding along (9,898 CAD at the ask, inside the cap, refused on the direct
# path for the 98,000 CAD it would never cost). The owner decided the stray
# limit (decision 6): it is split into its two halves.

@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(drawn=_opening_order([('SELL', 'limit')]))
@example(drawn=(dict(action='SELL', held=0, quantity=5000, kind='limit', limit=0.01, **_REPRODUCED),
                0.14, 'flat'))
def test_a_short_limit_gets_the_same_verdict_on_both_paths(drawn):
    """The short-limit half: a SELL limit that opens a short is placed on the
    direct path exactly when it is placed on the expressive one - and that is
    when the position it leaves fits the cap at what it can cost."""
    order, room, shape = drawn
    direct, proposal = _both_paths(**order)
    assert direct == proposal, (
        f'{order}: the direct path {"placed" if direct else "refused"} what the expressive path '
        f'{"placed" if proposal else "refused"} (position it leaves: {room} of the cap)')
    assert proposal == (room > 1)


@settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(drawn=_opening_order([('BUY', 'market+limit'), ('SELL', 'market+limit')]))
@example(drawn=(dict(action='BUY', held=0, quantity=5000, kind='market+limit', limit=0.01, **_REPRODUCED),
                0.14, 'flat'))
@example(drawn=(dict(action='BUY', held=0, quantity=700, kind='market+limit', limit=100.0, **_REPRODUCED),
                1.01, 'flat'))
def test_a_market_and_limit_opening_is_refused_on_the_direct_path_whatever_the_expressive_path_says(drawn):
    """The stray-limit half, as decided (decision 6, D79): an opening that
    says MARKET and states a limit is not sent on the direct path - a limit
    below the market or above it, inside the cap or outside, from flat, onto
    a position or through one - while the expressive path goes on judging
    the market order by what it can cost."""
    order, room, shape = drawn
    direct, proposal = _both_paths(**order)
    event(f'{shape}: expressive {"placed" if proposal else "refused"}')
    assert not direct, (
        f'{order}: the direct path placed an opening that says market and states a limit '
        f'(position it leaves: {room} of the cap)')
    assert proposal == (room > 1)
