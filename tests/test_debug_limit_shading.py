"""``debug=True`` on the direct order path: what it does today, and the state its repair waits on.

``debug`` is a parameter of the ``place_order_simple`` RPC and of ``MMR.buy`` /
``MMR.sell``. Nothing in the CLI, the helpers or the dashboard sets it (the last
test here reads the tree for that). A caller who does gets a LIMIT order moved
away from the market so that it rests: "if debug, move the buy/sell by 10%". A
SELL limit is built at 1.1 of its limit. A BUY limit is multiplied by 0.9 TWICE
and built at 0.81 of its limit: the second half of BUG-61, pinned as a strict
xfail in ``tests/test_standalone_boundaries.py``.

THAT HALF IS NOT REPAIRED, AND WHY. Shading the BUY side once was committed on
2026-12-11 and taken out again the same day, because it does more than move a
resting price nearer the market. The shaded price is rounded to cents, so a
small enough limit has no price left and the order is refused as malformed
before anything is sent or cancelled. Today that is every BUY limit below
about 0.0062 (0.81 of 0.0061 rounds to 0.00, of 0.0062 to 0.01). Shaded once
it is every limit below about 0.0056 - and an order that IS built is placed.
A cover that is placed beside the caller's own working protective orders
cancels them: reduction coordination makes room for the new exit. Measured
through this stack with the once-shading applied: short 40, the operator's own
BUY STP 40 working, BUY 40 (and BUY 15) LIMIT 0.0056 / 0.006 / 0.0061 with
``debug`` - the stop cancelled, the only working order a BUY LMT at 0.01;
beside a TRAIL 20 and a STP 20, both cancelled; as a flip (BUY 60), the stop
cancelled and an OPENING BUY 20 at 0.01 placed as well. Today the order is
refused and the protective orders stay working. No repair of arithmetic cancels
a working protective order without the owner saying so; the section "Under a
cent" pins that state as it is today, and fails if the BUY side is shaded once
again.

What is pinned here, on the real stack (``tests/staged_broker.py``):

  * the SELL side, for every limit in cents: ten per cent up, to the cent;
  * what holds for the BUY side whichever way that is decided: a whole number
    of cents, at or under the limit;
  * ``debug`` changes a limit price and nothing else - not the size, not a
    MARKET order, not how an amount is sized;
  * under a cent, with and without the caller's own protective orders beside
    the order.
"""
import ast
import inspect
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import example, given, settings, strategies as st

from staged_broker import audit, other, staged_stack
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action
from trader.sdk import MMR
from trader.trading.executioner import TradeExecutioner
from trader.trading.trading_runtime import Trader

REPOSITORY = Path(__file__).resolve().parents[1]


@pytest.fixture(scope='module')
def builder(tmp_path_factory):
    """One stack for the order builder alone: it reads the trader's account and nothing else."""
    stack = staged_stack(tmp_path_factory.mktemp('debug-builder'), held=100, other_held=-40)
    yield stack
    stack.close()


def _build(stack, **overrides):
    arguments = dict(contract=audit(), action=Action.BUY,
                     latest_tick=SimpleNamespace(bid=9.98, ask=10.02, last=10.0),
                     equity_amount=None, quantity=37, limit_price=None, market_order=True,
                     stop_loss_percentage=0.0, algo_name='global')
    arguments.update(overrides)
    return stack.trader.executioner.helper_create_order(**arguments).order


def _fields(order):
    return (order.action, float(order.totalQuantity), order.orderType,
            None if order.lmtPrice is None else float(order.lmtPrice),
            order.tif, order.orderRef, order.account, order.outsideRth)


# ---------------------------------------------------------------------------
# The arithmetic
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('limit, sent', [
    (100.0, 110.0),
    (20.0, 22.0),
    (12.0, 13.2),
    (1234.56, 1358.02),
    (0.5, 0.55),
])
def test_debug_moves_a_sell_limit_ten_per_cent_up(builder, limit, sent):
    order = _build(builder, action=Action.SELL, market_order=False, limit_price=limit, debug=True)
    assert float(order.lmtPrice) == sent


@settings(max_examples=600, deadline=None)
@given(cents=st.integers(min_value=1, max_value=100_000_000))
@example(cents=10_000)
@example(cents=1)
def test_for_every_sell_limit_the_debug_price_is_ten_per_cent_up_to_the_cent(builder, cents):
    """Against exact decimal arithmetic: the price sent is 1.1 of the limit, rounded to a
    cent - within half a cent of it, a whole number of cents, and never under the limit."""
    limit = cents / 100
    order = _build(builder, action=Action.SELL, market_order=False, limit_price=limit, debug=True)
    sent = Decimal(repr(float(order.lmtPrice)))
    exact = Decimal(cents) / 100 * Decimal('1.1')
    assert abs(sent - exact) <= Decimal('0.005') + Decimal('0.000001')
    assert sent == sent.quantize(Decimal('0.01'))
    assert sent >= Decimal(cents) / 100


@settings(max_examples=600, deadline=None)
@given(cents=st.integers(min_value=1, max_value=100_000_000))
@example(cents=10_000)
@example(cents=1)
def test_for_every_buy_limit_the_debug_price_is_whole_cents_at_or_under_the_limit(builder, cents):
    """What holds for the BUY side whichever way BUG-61 is decided: the price is a whole
    number of cents on the resting side of the limit, never through it. HOW FAR under is
    the open question (0.81 of the limit today, where the comment says ten per cent) and
    is deliberately not asserted here."""
    limit = cents / 100
    order = _build(builder, action=Action.BUY, market_order=False, limit_price=limit, debug=True)
    sent = Decimal(repr(float(order.lmtPrice)))
    assert sent == sent.quantize(Decimal('0.01'))
    assert sent <= Decimal(cents) / 100


@settings(max_examples=300, deadline=None)
@given(cents=st.integers(min_value=1, max_value=100_000_000), action=st.sampled_from([Action.BUY, Action.SELL]),
       quantity=st.integers(min_value=1, max_value=10_000))
def test_debug_changes_the_limit_price_and_nothing_else(builder, cents, action, quantity):
    limit = cents / 100
    plain = _build(builder, action=action, quantity=quantity, market_order=False, limit_price=limit)
    shaded = _build(builder, action=action, quantity=quantity, market_order=False, limit_price=limit,
                    debug=True)
    assert float(plain.lmtPrice) == limit                          # without debug: the limit as given
    assert _fields(shaded)[:3] + _fields(shaded)[4:] == _fields(plain)[:3] + _fields(plain)[4:]


@pytest.mark.parametrize('action', [Action.BUY, Action.SELL])
@pytest.mark.parametrize('size', [dict(quantity=37), dict(quantity=None, equity_amount=400.0)],
                         ids=['a-quantity', 'an-amount'])
def test_debug_does_nothing_to_a_market_order(builder, action, size):
    """A MARKET order has no price to move, and an amount is sized at the quote either way."""
    plain = _build(builder, action=action, **size)
    shaded = _build(builder, action=action, debug=True, **size)
    assert _fields(shaded) == _fields(plain)
    assert shaded.orderType == 'MKT' and shaded.lmtPrice is None


@pytest.mark.parametrize('action, shares', [(Action.BUY, 39.0), (Action.SELL, 40.0)])
def test_debug_does_not_change_how_an_amount_is_sized(builder, action, shares):
    """400 dollars at an ask of 10.02 are 39 shares, at a bid of 9.98 are 40: the quote sizes
    the order, the shaded limit does not."""
    for debug in (False, True):
        order = _build(builder, action=action, quantity=None, equity_amount=400.0, market_order=False,
                       limit_price=10.0, debug=debug)
        assert float(order.totalQuantity) == shares


# ---------------------------------------------------------------------------
# Through the RPC
# ---------------------------------------------------------------------------

def _sent(stack):
    return [(s.symbol, s.action, s.quantity, s.order_type, s.limit_price) for s in stack.broker.sent]


def _working(stack):
    """What is at the exchange: (side, quantity, type, limit, stop price, trailing percent)."""
    return [(s.action, s.quantity, s.order_type, s.limit_price, s.aux_price, s.trailing_percent)
            for s in stack.broker.working()]


async def _direct(stack, contract, action, quantity, limit, **kwargs):
    return await stack.api.place_order_simple(
        contract, action, None, quantity, limit, market_order=False, debug=True, **kwargs)


@pytest.mark.asyncio
async def test_a_debug_close_of_a_long_goes_out_ten_per_cent_over_its_limit(tmp_path):
    stack = staged_stack(tmp_path, held=100, gate=True)
    try:
        result = await _direct(stack, audit(), 'SELL', 100, 12.0)
        assert result.is_success(), result.error
        assert _sent(stack) == [('AUDIT', 'SELL', 100.0, 'LMT', 13.2)]
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# Under a cent: the state the repair of the BUY side waits on
# ---------------------------------------------------------------------------

# Debug BUY limits, by what is left of them. Today's price is the limit times 0.9, times
# 0.9 again, rounded to cents; shaded once it would be the limit times 0.9, rounded to cents.
NO_PRICE_EITHER_WAY = [0.005, 0.0055]         # 0.00 both ways
THE_BAND = [0.0056, 0.006, 0.0061]            # 0.00 today; 0.01 if the BUY side were shaded once
ONE_CENT_EITHER_WAY = [0.0062]                # 0.01 both ways
REFUSED_TODAY = NO_PRICE_EITHER_WAY + THE_BAND

# The operator's own protective orders for a short of 40 OTHER, as `_working` reports them.
OWN_STOP = ('BUY', 40.0, 'STP', None, 24.0, None)
OWN_TRAIL_AND_STOP = [('BUY', 20.0, 'TRAIL', None, None, 5.0), ('BUY', 20.0, 'STP', None, 24.0, None)]


@pytest.mark.parametrize('limit', NO_PRICE_EITHER_WAY + THE_BAND + ONE_CENT_EITHER_WAY)
def test_the_price_a_debug_buy_limit_under_a_cent_is_built_with(builder, limit):
    """The builder itself: no price below 0.0062, one cent from there. The last line is the
    arithmetic the three lists above claim: the band is exactly where shading once would
    leave a cent and shading twice leaves nothing."""
    order = _build(builder, action=Action.BUY, market_order=False, limit_price=limit, debug=True)
    assert float(order.lmtPrice) == (0.01 if limit in ONE_CENT_EITHER_WAY else 0.0)
    assert round(limit * 0.9, 2) == (0.0 if limit in NO_PRICE_EITHER_WAY else 0.01)


@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['an-open', 'a-cover'])
@pytest.mark.parametrize('limit, built', [(limit, False) for limit in REFUSED_TODAY]
                         + [(limit, True) for limit in ONE_CENT_EITHER_WAY])
async def test_a_debug_buy_limit_that_rounds_to_no_price_is_refused_and_to_a_cent_is_built(
        tmp_path, kind, limit, built):
    """With nothing beside it: a limit with no price left is refused as malformed before
    anything is sent or cancelled, an opening and a cover alike; from 0.0062 the order is
    built at one cent and placed."""
    stack = staged_stack(tmp_path, other_held=-40 if kind == 'a-cover' else 0, gate=True)
    try:
        contract = other() if kind == 'a-cover' else audit()
        result = await _direct(stack, contract, 'BUY', 10, limit)
        assert result.is_success() is built, result.error
        assert _sent(stack) == ([(contract.symbol, 'BUY', 10.0, 'LMT', 0.01)] if built else [])
        assert stack.broker.cancels == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('quantity', [40, 15])
@pytest.mark.parametrize('limit', REFUSED_TODAY)
async def test_a_debug_cover_with_no_price_left_leaves_the_callers_own_stop_working(tmp_path, quantity, limit):
    """Short 40 OTHER, the operator's own BUY STP 40 at 24.00 working. A debug BUY LIMIT
    that covers all of the short, or 15 of it, at a limit with no price left: refused, no
    cancel sent, the stop still at the exchange and the only order there.

    For the three limits of the band this is the state BUG-61's second half waits on.
    Shaded once the cover is built at 0.01 and placed, and placing it cancels this stop
    (measured 2026-12-11: cancels [1], the stop Cancelled, a BUY LMT at 0.01 the only
    working order)."""
    stack = staged_stack(tmp_path, other_held=-40, gate=True)
    try:
        stop = await stack.api.place_standalone_order(other(), 'BUY', 40, 'STP', aux_price=24.0)
        assert stop.is_success(), stop.error

        result = await _direct(stack, other(), 'BUY', quantity, limit)

        assert not result.is_success()
        assert stack.broker.cancels == []
        assert stack.broker.status(stop.obj.order.orderId) == 'Submitted'
        assert _working(stack) == [OWN_STOP]
        assert len(stack.broker.sent) == 1                        # the stop, and nothing after it
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', REFUSED_TODAY)
async def test_a_debug_cover_with_no_price_left_leaves_a_trailing_stop_and_a_stop_working(tmp_path, limit):
    """The same short protected by two orders of the operator's own, a TRAIL 20 and a STP
    20. Refused; both still working. (Shaded once, in the band: both cancelled.)"""
    stack = staged_stack(tmp_path, other_held=-40, gate=True)
    try:
        trail = await stack.api.place_standalone_order(other(), 'BUY', 20, 'TRAIL', trailing_percent=5.0)
        stop = await stack.api.place_standalone_order(other(), 'BUY', 20, 'STP', aux_price=24.0)
        assert trail.is_success() and stop.is_success(), (trail.error, stop.error)

        result = await _direct(stack, other(), 'BUY', 40, limit)

        assert not result.is_success()
        assert stack.broker.cancels == []
        assert [stack.broker.status(placed.obj.order.orderId) for placed in (trail, stop)] == ['Submitted'] * 2
        assert _working(stack) == OWN_TRAIL_AND_STOP
        assert len(stack.broker.sent) == 2                        # the two of them, and nothing after
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', REFUSED_TODAY)
async def test_a_debug_flip_with_no_price_left_sends_neither_half_and_leaves_the_stop_working(tmp_path, limit):
    """Short 40 with the operator's own stop, BUY 60: 40 would cover, 20 would open a long.
    Neither half is sent and the stop stays. (Shaded once, in the band: the stop cancelled,
    the cover placed at 0.01 and an OPENING BUY 20 at 0.01 placed with it.)"""
    stack = staged_stack(tmp_path, other_held=-40, gate=True)
    try:
        stop = await stack.api.place_standalone_order(other(), 'BUY', 40, 'STP', aux_price=24.0)
        assert stop.is_success(), stop.error

        result = await _direct(stack, other(), 'BUY', 60, limit)

        assert not result.is_success()
        assert stack.broker.cancels == []
        assert stack.broker.status(stop.obj.order.orderId) == 'Submitted'
        assert _working(stack) == [OWN_STOP]
        assert len(stack.broker.sent) == 1                        # the stop, and neither half
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', ONE_CENT_EITHER_WAY)
@pytest.mark.parametrize('protection, quantity, working', [
    ('a-stop', 40, [('BUY', 40.0, 'LMT', 0.01, None, None)]),
    ('a-stop', 15, [('BUY', 15.0, 'LMT', 0.01, None, None)]),
    ('a-trailing-stop-and-a-stop', 40, [('BUY', 40.0, 'LMT', 0.01, None, None)]),
    ('a-stop', 60, [('BUY', 40.0, 'LMT', 0.01, None, None), ('BUY', 20.0, 'LMT', 0.01, None, None)]),
], ids=['cover-40-beside-a-stop', 'cover-15-beside-a-stop', 'cover-40-beside-a-trail-and-a-stop',
        'flip-60-beside-a-stop'])
async def test_the_first_debug_buy_limit_with_a_price_is_placed_and_displaces_the_callers_own_exits(
        tmp_path, limit, protection, quantity, working):
    """The control, and what "built" means beside protective orders: from 0.0062 the order
    has a price of one cent, is placed like any cover, and the caller's own working exits
    are cancelled to make room for it - as for every cover, with ``debug`` or without. So
    the refusals above are the price having rounded away, not the protective orders
    standing in the way. These rows are the same whichever way the BUY side is shaded."""
    stack = staged_stack(tmp_path, other_held=-40, gate=True)
    try:
        if protection == 'a-stop':
            placed = [await stack.api.place_standalone_order(other(), 'BUY', 40, 'STP', aux_price=24.0)]
        else:
            placed = [await stack.api.place_standalone_order(other(), 'BUY', 20, 'TRAIL', trailing_percent=5.0),
                      await stack.api.place_standalone_order(other(), 'BUY', 20, 'STP', aux_price=24.0)]
        assert all(reply.is_success() for reply in placed), [reply.error for reply in placed]
        protective = [reply.obj.order.orderId for reply in placed]

        result = await _direct(stack, other(), 'BUY', quantity, limit)

        assert result.is_success(), result.error
        assert stack.broker.cancels == protective
        assert [stack.broker.status(order_id) for order_id in protective] == ['Cancelled'] * len(protective)
        assert _working(stack) == working
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# Who sets debug
# ---------------------------------------------------------------------------

# The order-entry calls that take ``debug``:
# MMR.buy / sell -> MMR._place_order -> the RPC -> Trader.place_order_simple ->
# Trader._place_order_simple -> TradeExecutioner.helper_create_order.
_ORDER_ENTRY = {
    'buy': (MMR,), 'sell': (MMR,), '_place_order': (MMR,),
    'place_order_simple': (TraderServiceApi, Trader), '_place_order_simple': (Trader,),
    'helper_create_order': (TradeExecutioner,),
}


def _debug_positions():
    """Where ``debug`` sits when it is passed by position, read from the signatures
    themselves so that a parameter added in front of it cannot make this scan read
    another argument."""
    positions = {}
    for name, owners in _ORDER_ENTRY.items():
        found = set()
        for owner in owners:
            parameters = [parameter for parameter in inspect.signature(getattr(owner, name)).parameters
                          if parameter != 'self']
            found.add(parameters.index('debug'))
        positions[name] = found
    return positions


def _debug_arguments(tree, positions):
    """Every value handed to a ``debug`` parameter of an order-entry call in one module."""
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = node.func.attr if isinstance(node.func, ast.Attribute) else getattr(node.func, 'id', None)
        if name not in positions:
            continue
        for keyword in node.keywords:
            if keyword.arg == 'debug':
                yield node.lineno, keyword.value
        for position in positions[name]:
            if len(node.args) > position:
                yield node.lineno, node.args[position]


def test_no_production_caller_turns_debug_on():
    """The shading is reachable only by a caller that passes ``debug`` through the SDK or
    the RPC. Every order-entry call in the tree hands on the ``debug`` it was given or the
    constant False; the day one of them says True (or wires a command-line flag to it),
    that is a new way to build a price nobody typed, and this names the line."""
    positions = _debug_positions()
    offenders, seen = [], 0
    for folder in ('trader', 'skills', 'web', 'scripts', 'pycron', 'strategies'):
        for path in sorted((REPOSITORY / folder).rglob('*.py')):
            for line, value in _debug_arguments(ast.parse(path.read_text(), filename=str(path)), positions):
                seen += 1
                handed_on = isinstance(value, ast.Name) and value.id == 'debug'
                off = isinstance(value, ast.Constant) and value.value is False
                if not (handed_on or off):
                    offenders.append(f'{path.relative_to(REPOSITORY)}:{line}: debug={ast.unparse(value)}')
    assert seen >= 10, 'the scan no longer finds the order-entry calls it is about'
    assert offenders == []
