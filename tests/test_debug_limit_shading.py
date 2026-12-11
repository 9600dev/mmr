"""``debug=True`` moves a direct LIMIT order ten per cent away from the market, once.

``debug`` is a parameter of the ``place_order_simple`` RPC and of ``MMR.buy`` /
``MMR.sell``. Nothing in the CLI, the helpers or the dashboard sets it. A caller
who does gets a limit order that rests instead of filling: a SELL limit ten per
cent higher, a BUY limit ten per cent lower - "if debug, move the buy/sell by
10%". Until 2026-12-11 the BUY side was multiplied by 0.9 twice and went out at
0.81 of its limit (BUG-61).

What is pinned here, on the real stack (``tests/staged_broker.py``):

  * the arithmetic, for every limit in cents and both sides: ten per cent, to
    the cent, and nothing else about the order moves;
  * an EXIT built with ``debug`` - a BUY that covers a short - still reaches the
    broker, with the approver tier on, with proposal approval required, beside
    its own stop, and as the reduction half of a flip. It rests NEARER the
    market than it used to (0.90 of its limit, not 0.81), never further;
  * what follows for an OPENING order: the tier and the audit row read the
    limit the order is SENT with, so a debug BUY limit above the market is
    tiered at 0.90 of its limit.
"""
import ast
import datetime as dt
import inspect
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import example, given, settings, strategies as st

from staged_broker import ACCOUNT, audit, other, staged_stack
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action
from trader.sdk import MMR
from trader.trading.executioner import TradeExecutioner
from trader.trading.trading_runtime import Trader

KEY = 'server-secret'
NEEDS_KEY = 'exceeds the approver threshold'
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

@pytest.mark.parametrize('action, limit, sent', [
    (Action.BUY, 100.0, 90.0),            # the register's case: it went out at 81.0
    (Action.BUY, 20.0, 18.0),
    (Action.BUY, 12.0, 10.8),
    (Action.BUY, 1234.56, 1111.1),
    (Action.BUY, 0.5, 0.45),
    (Action.SELL, 100.0, 110.0),
    (Action.SELL, 20.0, 22.0),
    (Action.SELL, 12.0, 13.2),
    (Action.SELL, 1234.56, 1358.02),
    (Action.SELL, 0.5, 0.55),
])
def test_debug_moves_a_limit_ten_per_cent_away_from_the_market(builder, action, limit, sent):
    order = _build(builder, action=action, market_order=False, limit_price=limit, debug=True)
    assert float(order.lmtPrice) == sent


@settings(max_examples=600, deadline=None)
@given(cents=st.integers(min_value=1, max_value=100_000_000), action=st.sampled_from([Action.BUY, Action.SELL]))
@example(cents=10_000, action=Action.BUY)
@example(cents=12, action=Action.BUY)             # from here up, 0.81x and 0.90x are different cents
@example(cents=1, action=Action.BUY)
def test_for_every_limit_the_debug_price_is_ten_per_cent_off_to_the_cent(builder, cents, action):
    """Against exact decimal arithmetic: the price sent is 0.9 (a BUY) or 1.1 (a SELL) of the
    limit, rounded to a cent - within half a cent of it, and a whole number of cents."""
    limit = cents / 100
    order = _build(builder, action=action, market_order=False, limit_price=limit, debug=True)
    sent = Decimal(repr(float(order.lmtPrice)))
    exact = Decimal(cents) / 100 * (Decimal('0.9') if action == Action.BUY else Decimal('1.1'))
    assert abs(sent - exact) <= Decimal('0.005') + Decimal('0.000001')
    assert sent == sent.quantize(Decimal('0.01'))
    # ... on the resting side of the limit, never through it
    assert sent <= Decimal(cents) / 100 if action == Action.BUY else sent >= Decimal(cents) / 100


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
# Through the RPC: an exit built with debug still goes out
# ---------------------------------------------------------------------------

def _sent(stack):
    return [(s.symbol, s.action, s.quantity, s.order_type, s.limit_price) for s in stack.broker.sent]


def _submissions(stack):
    rows = stack.trader.event_store.query_since(dt.datetime(2000, 1, 1), EventType.ORDER_SUBMITTED)
    return [(row.action, row.quantity, bool((row.metadata or {}).get('exit_class')), row.metadata['notional'])
            for row in sorted(rows, key=lambda row: row.order_id)]


async def _direct(stack, contract, action, quantity, limit, **kwargs):
    return await stack.api.place_order_simple(
        contract, action, None, quantity, limit, market_order=False, debug=True, **kwargs)


@pytest.mark.asyncio
@pytest.mark.parametrize('state', ['plain', 'tier-on-no-key', 'approval-required'])
async def test_a_debug_cover_of_a_short_goes_out_ten_per_cent_under_its_limit(tmp_path, state):
    """Short 40 OTHER (quoted 19.90 / 20.10). BUY 40 LIMIT 20.00 with debug is an exit: it is
    sent at 18.00 - not 16.20 - whatever would stand in the way of an opening order."""
    stack = staged_stack(tmp_path, other_held=-40, gate=True)
    try:
        if state == 'tier-on-no-key':
            stack.trader.approver_required_above_usd = 100.0
            stack.trader.approver_key = KEY
        elif state == 'approval-required':
            stack.trader.require_proposal_approval = True

        result = await _direct(stack, other(), 'BUY', 40, 20.0)

        assert result.is_success(), result.error
        (sent,) = stack.broker.sent
        assert (sent.con_id, sent.action, sent.quantity, sent.order_type, sent.limit_price) == (
            200, 'BUY', 40.0, 'LMT', 18.0)
        assert (sent.account, sent.transmit, sent.tif, sent.outside_rth) == (ACCOUNT, True, 'DAY', True)
        assert stack.broker.cancels == []
        assert _submissions(stack) == [('BUY', 40.0, True, 40 * 18.0)]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_debug_close_of_a_long_goes_out_ten_per_cent_over_its_limit(tmp_path):
    stack = staged_stack(tmp_path, held=100, gate=True)
    try:
        result = await _direct(stack, audit(), 'SELL', 100, 12.0)
        assert result.is_success(), result.error
        assert _sent(stack) == [('AUDIT', 'SELL', 100.0, 'LMT', 13.2)]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_debug_cover_replaces_its_own_working_stop_as_any_cover_does(tmp_path):
    """The operator's own stop holds the 40 shares; the cover displaces it and is placed."""
    stack = staged_stack(tmp_path, other_held=-40, gate=True)
    try:
        stop = await stack.api.place_standalone_order(other(), 'BUY', 40, 'STP', aux_price=24.0)
        assert stop.is_success(), stop.error

        result = await _direct(stack, other(), 'BUY', 40, 20.0)

        assert result.is_success(), result.error
        assert _sent(stack)[1:] == [('OTHER', 'BUY', 40.0, 'LMT', 18.0)]
        assert stack.broker.cancels == [stop.obj.order.orderId]
        assert [s.order_type for s in stack.broker.working()] == ['LMT']
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_both_halves_of_a_debug_flip_carry_the_price_shaded_once(tmp_path):
    """Short 40, BUY 60 LIMIT 20.00 with debug: the cover of 40 and the new long of 20 are
    each built from the limit as given, so each goes out at 18.00."""
    stack = staged_stack(tmp_path, other_held=-40, gate=True)
    try:
        result = await _direct(stack, other(), 'BUY', 60, 20.0)
        assert result.is_success(), result.error
        assert _sent(stack) == [('OTHER', 'BUY', 40.0, 'LMT', 18.0), ('OTHER', 'BUY', 20.0, 'LMT', 18.0)]
        assert [row[2] for row in _submissions(stack)] == [True, False]      # the exit, then the open
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# An OPENING order: the tier and the audit row read the limit that is sent
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_debug_buy_limit_above_the_market_is_tiered_at_the_limit_it_is_sent_with(tmp_path):
    """AUDIT asks 10.02. BUY 10 LIMIT 12.00 with debug is sent at 10.80, which is still above
    the ask, so that is what it can cost: 108 dollars against a threshold of 105. (Sent at
    9.72 it rested under the ask and was tiered at the ask: 100.20, no key.)"""
    stack = staged_stack(tmp_path, gate=True)
    try:
        stack.trader.approver_required_above_usd = 105.0
        stack.trader.approver_key = KEY

        refused = await _direct(stack, audit(), 'BUY', 10, 12.0)
        assert not refused.is_success() and NEEDS_KEY in refused.error and '108.00' in refused.error
        assert stack.broker.sent == []

        keyed = await _direct(stack, audit(), 'BUY', 10, 12.0, approver_key=KEY)
        assert keyed.is_success(), keyed.error
        # The control: a limit whose shaded price (10.35) values the order under the threshold.
        under = await _direct(stack, audit(), 'BUY', 10, 11.5)
        assert under.is_success(), under.error
        assert _sent(stack) == [('AUDIT', 'BUY', 10.0, 'LMT', 10.8), ('AUDIT', 'BUY', 10.0, 'LMT', 10.35)]
        # ... and the audit rows charge each at the limit it went out with.
        assert _submissions(stack) == [('BUY', 10.0, False, 108.0), ('BUY', 10.0, False, 103.5)]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_cover_in_that_state_needs_no_key(tmp_path):
    """The same tier, a cover whose shaded limit values it at 720 dollars, no key: an exit."""
    stack = staged_stack(tmp_path, other_held=-40, gate=True)
    try:
        stack.trader.approver_required_above_usd = 105.0
        stack.trader.approver_key = KEY
        result = await _direct(stack, other(), 'BUY', 40, 20.0)
        assert result.is_success(), result.error
        assert _sent(stack) == [('OTHER', 'BUY', 40.0, 'LMT', 18.0)]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_cover_half_of_a_debug_flip_is_placed_when_its_opening_half_needs_the_key(tmp_path):
    """One request, both states. Short 40 OTHER (ask 20.10), BUY 60 LIMIT 24.00 with debug,
    threshold 420, no key. Both halves are built at 21.60. The 40 that cover the short are
    an exit and go out; the 20 that open a long can cost 432 dollars and need the key.
    (Built at 19.44 the opening half was tiered at the ask, 402 dollars, and went out too.)"""
    stack = staged_stack(tmp_path, other_held=-40, gate=True)
    try:
        stack.trader.approver_required_above_usd = 420.0
        stack.trader.approver_key = KEY

        result = await _direct(stack, other(), 'BUY', 60, 24.0)

        assert _sent(stack) == [('OTHER', 'BUY', 40.0, 'LMT', 21.6)]
        assert stack.broker.cancels == []
        outcome = result.execution_outcome
        assert outcome['reduction']['status'] == 'SUBMITTED' and outcome['reduction']['quantity'] == 40.0
        assert outcome['opening']['status'] == 'REJECTED' and outcome['opening']['quantity'] == 20.0
        assert NEEDS_KEY in outcome['opening']['error'] and '432.00' in outcome['opening']['error']
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# Under a cent
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('kind', ['an-open', 'a-cover'])
@pytest.mark.parametrize('limit, built', [(0.005, False), (0.0055, False), (0.0056, True), (0.006, True),
                                          (0.0061, True), (0.0062, True)])
async def test_a_debug_buy_limit_that_rounds_to_no_price_is_refused_and_to_a_cent_is_built(
        tmp_path, kind, limit, built):
    """The shaded price is rounded to cents, so a limit under about half a cent has none
    left and the order is refused as malformed before anything is sent or cancelled. The
    boundary moved with the fix, and this is the one place it moved toward PLACING: from
    0.0056 up to 0.0062 the price was 0.81 of the limit, rounded to 0.00, and refused; at
    0.90 it rounds to 0.01 and the order is built - an opening and a cover alike."""
    stack = staged_stack(tmp_path, other_held=-40 if kind == 'a-cover' else 0, gate=True)
    try:
        contract = other() if kind == 'a-cover' else audit()
        result = await _direct(stack, contract, 'BUY', 10, limit)
        assert result.is_success() is built, result.error
        assert _sent(stack) == ([(contract.symbol, 'BUY', 10.0, 'LMT', 0.01)] if built else [])
        assert stack.broker.cancels == []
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
