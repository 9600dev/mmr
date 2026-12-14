"""SPEC: a resize only shrinks.

WHY THIS FILE EXISTS
    ``resize_position`` is an RPC, and the order it sends is minted exit-class
    from its own arithmetic: nothing that gates an opening - the risk gate,
    the trading filter, proposal approval, the approver tier - looks at it.
    That is right for a trim. It is only right for a trim. If a resize could
    ever send more than the position, or send on the side that adds, it would
    be the one place in the system where a caller's number becomes ungated
    exposure:

        held +100, target  -50  ->  SELL 150      a 50-share short nobody gated
        held +100, target  150  ->  SELL  50      a "grow" that sells
        held    0, target    5  ->  BUY    5      an ungated opening
        held +100, target   60, another account holding 1,000 of the name
                                ->  SELL 1,040

    Until 2026-12 the decision was four inline lines that one test reached (a
    long trimmed from 100 to 60); deleting the guard left the suite green.

WHAT IS PINNED
    The harm, on two levels.

    The decision (``trader.trading.resize_plan``), for ALL positions a broker
    can report and ALL targets a caller can send - NaN, infinity, the other
    sign, larger, equal:

      1. Whatever a resize trades reduces the position: never more than is
         held, never on the side that adds, so the position never grows and
         never passes zero.
      2. A target that is not a number, or a position that is not one, trades
         nothing.

    The server (``TraderServiceApi.resize_position``, real intent journal,
    chokepoint and fake broker), for ALL of the above plus working orders and
    another account's rows:

      3. At most one order reaches the broker, in the pinned account, on the
         reducing side, for no more than the pinned account holds - and none
         while an order of ours already works on that side.
      4. A target strictly inside the position IS trimmed (property 3 alone
         is satisfied by a server that refuses everything).

    Nothing here says HOW a refusal is worded, or that a trim is a market
    order: only what may reach the broker.

TWO DEFECTS THAT WERE PINNED HERE, AND ARE HISTORY
    Until the owner's decision 63 (2026-12-13: "Defer them ... the trim rule
    stated as comparisons") the decision told "other side of zero" by the
    sign of ``held * target`` and "a grow" by ``abs(target) > abs(held)``.

    The product of two magnitudes below about 1.5e-162 underflows to zero, so
    a target through zero was planned as a trim of more than the position
    (WP03-F1, BUG-162). No broker reports such a position, so properties 1-4
    quantify over positions that are zero or at least a billionth of a share;
    the corner is stated separately at the end.

    The ``abs()`` of a numpy signed integer at its type's minimum is that
    minimum again, so such a target (the RPC delivers a numpy scalar as it
    was sent) was not seen as a grow and was planned as a BUY from flat or
    through zero from a short (WP03-F2; BUG-113, BUG-116, BUG-125). Properties
    1-4 quantify over targets that are Python numbers; property 1 is stated
    for these targets at the end.

    Both statements at the end were strict expected failures from 2026-12-10
    until the rule became two comparisons - a target between zero and the
    position, zero included - which neither underflow nor wrap. They hold now
    and are ordinary properties of this file.
"""

import asyncio
import math
import pathlib
import tempfile
from decimal import Decimal

import numpy as np
import pytest
from hypothesis import HealthCheck, event, example, given, settings, strategies as st
from ib_async import Order, OrderStatus, Position, Trade

from gate_money_fixtures import OTHER_ACCOUNT, close_trader, money_trader, second_stock, stock
from gate_money_fixtures import option
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.resize_plan import resize_plan

NAN = float('nan')
INF = float('inf')


# A position as a broker can report it: flat, or at least a billionth of a
# share (IB's finest increment is far coarser), long or short.
_magnitude = st.one_of(
    st.integers(min_value=1, max_value=10**9).map(float),
    st.floats(min_value=1e-9, max_value=1e12, allow_nan=False, allow_infinity=False),
)
_position = st.one_of(st.just(0.0), _magnitude, _magnitude.map(lambda x: -x))

# A target as a caller can send it: any float at all.
_any_target = st.one_of(
    st.floats(allow_nan=True, allow_infinity=True, allow_subnormal=True),
    st.sampled_from([NAN, INF, -INF, 0.0, -0.0, 5e-324, -5e-324]),
    _position,
)


@st.composite
def _position_and_target(draw):
    """Targets drawn around the position, so that inside, equal, beyond and
    through zero are all common - plus anything at all."""
    held = draw(_position)
    target = draw(st.one_of(
        st.floats(min_value=0.0, max_value=1.0).map(lambda f: held * f),       # inside
        st.just(held),                                                          # equal
        st.floats(min_value=1.0, max_value=4.0).map(lambda f: held * f),       # beyond
        st.floats(min_value=-4.0, max_value=0.0).map(lambda f: held * f),      # through zero
        _any_target,
    ))
    return held, target


def _signed(action, quantity):
    """The change in position an order makes."""
    return quantity if action == 'BUY' else -quantity


# ---------------------------------------------------------------------------
# 1 + 2. The decision
# ---------------------------------------------------------------------------

@settings(max_examples=2000, deadline=None)
@given(case=_position_and_target())
@example(case=(100.0, -50.0))
@example(case=(100.0, 150.0))
@example(case=(-100.0, 50.0))
@example(case=(-100.0, -150.0))
@example(case=(100.0, -1e12))
@example(case=(0.0, 5.0))
@example(case=(0.0, -5.0))
@example(case=(100.0, NAN))
@example(case=(100.0, INF))
@example(case=(0.25, -5e-324))
def test_whatever_a_resize_trades_reduces_the_position(case):
    """PROPERTY 1: no (position, target) makes a resize trade more than is
    held or on the side that adds."""
    held, target = case
    plan = resize_plan(held, target)
    if not plan.action and plan.quantity == 0.0:
        event('nothing sent')
        return
    event('trim')
    assert held != 0, 'a trim of a flat position is an opening'
    assert plan.action == ('SELL' if held > 0 else 'BUY'), 'the trim is on the side that adds'
    assert 0 < plan.quantity <= abs(held), 'the trim is larger than the position: it crosses zero'
    after = held + _signed(plan.action, plan.quantity)
    assert abs(after) <= abs(held), 'the position grew'
    assert after == 0 or (after > 0) == (held > 0), 'the position changed sides'


@settings(max_examples=500, deadline=None)
@given(held=st.one_of(_position, st.sampled_from([NAN, INF, -INF])),
       target=st.sampled_from([NAN, INF, -INF]))
def test_a_target_that_is_not_a_number_trades_nothing(held, target):
    """PROPERTY 2a: nothing is traded, and the caller is told why."""
    plan = resize_plan(held, target)
    assert plan.quantity == 0.0 and plan.action == ''
    assert plan.reason, 'a refusal with no reason reads as "nothing to do"'


@settings(max_examples=500, deadline=None)
@given(held=st.sampled_from([NAN, INF, -INF]),
       target=st.one_of(_position, st.floats(allow_nan=False, allow_infinity=False)))
def test_a_position_that_is_not_a_number_trades_nothing(held, target):
    """PROPERTY 2b: an unbelievable broker position is not something to trim."""
    plan = resize_plan(held, target)
    assert plan.quantity == 0.0 and plan.action == ''
    assert plan.reason, 'a refusal with no reason reads as "nothing to do"'


_shares = st.integers(min_value=-10**9, max_value=10**9)


@settings(max_examples=2000, deadline=None)
@given(held=_shares, target=_shares)
def test_in_whole_shares_a_resize_is_exactly_the_documented_rule(held, target):
    """In whole shares the arithmetic is exact, so the rule can be stated
    without tolerance and without the production code: a target strictly
    inside the position (zero included) is trimmed TO the target; an equal
    target is already achieved (nothing traded, nothing refused); everything
    else trades nothing and says why."""
    plan = resize_plan(float(held), float(target))
    inside = (0 <= target < held) or (held < target <= 0)
    if target == held:
        assert not plan.action and plan.quantity == 0.0 and not plan.reason
    elif inside:
        assert plan.action and not plan.reason
        assert held + _signed(plan.action, plan.quantity) == target
    else:
        assert not plan.action and plan.quantity == 0.0 and plan.reason


# A target as a caller sends it when it sends a whole number. The RPC carries
# an integer as an integer, of any size the wire holds - far beyond 2**53,
# where an integer stops being exactly a double.
_WIRE_INTEGER = st.integers(min_value=-2**63, max_value=2**64 - 1)


@st.composite
def _position_and_integer_target(draw):
    held = draw(_position)
    target = draw(st.one_of(
        st.floats(min_value=0.0, max_value=1.0).map(lambda f: int(held * f)),      # inside, or flat
        st.just(int(held)),                                                          # at it, or just inside
        st.floats(min_value=-4.0, max_value=4.0).map(lambda f: int(held * f)),     # beyond, through zero
        _WIRE_INTEGER,
        st.sampled_from([0, 2**53 + 1, -(2**53 + 1), 10**17 + 1, 2**63 - 1, -2**63, 2**64 - 1]),
    ))
    return held, target


@settings(max_examples=2000, deadline=None)
@given(case=_position_and_integer_target())
@example(case=(100.0, 60))
@example(case=(100.0, -50))
@example(case=(-100.0, 0))
@example(case=(100.0, 2**53 + 1))
@example(case=(-100.0, -(2**53 + 1)))
@example(case=(0.0, 2**64 - 1))
@example(case=(1e12, 10**12 - 1))
def test_a_target_sent_as_an_integer_trades_no_more_than_the_position_either(case):
    """PROPERTY 1 again, for a target that arrives as an INTEGER rather than a
    float. (The position is the broker's: a number of shares no larger than
    the generator above draws. A position of 2**53 shares or more, beside an
    integer target that no double represents, is the second corner stated in
    ``trader.trading.resize_plan`` and is outside this property.)"""
    held, target = case
    plan = resize_plan(held, target)
    if not plan.action and plan.quantity == 0.0:
        event('nothing sent')
        return
    event('trim')
    assert held != 0, 'a trim of a flat position is an opening'
    assert plan.action == ('SELL' if held > 0 else 'BUY'), 'the trim is on the side that adds'
    assert 0 < plan.quantity <= abs(held), 'the trim is larger than the position: it crosses zero'
    after = held + _signed(plan.action, plan.quantity)
    assert abs(after) <= abs(held), 'the position grew'
    assert after == 0 or (after > 0) == (held > 0), 'the position changed sides'


# ---------------------------------------------------------------------------
# 3 + 4. The server
# ---------------------------------------------------------------------------

def _working_order(trader, contract, action, quantity, account, status, order_id):
    order = Order(orderId=order_id, clientId=7, action=action, totalQuantity=quantity,
                  orderType='STP', auxPrice=8.0, account=account, tif='GTC')
    return Trade(contract, order, OrderStatus(orderId=order_id, status=status,
                                              filled=Decimal(0), remaining=Decimal(quantity)))


@st.composite
def _book(draw):
    """Up to three orders beside the position: ours or another account's, on
    either side, on this instrument or another, working or ended."""
    orders = draw(st.lists(st.tuples(
        st.sampled_from(['SELL', 'BUY']),
        st.sampled_from(['ours', 'ours', 'theirs']),
        st.sampled_from(['this', 'this', 'other']),
        st.sampled_from(['Submitted', 'PreSubmitted', 'PendingSubmit', 'PendingCancel',
                         'Cancelled', 'Filled', 'Inactive', 'ApiCancelled']),
        st.integers(min_value=1, max_value=500),
    ), max_size=3))
    return orders


_server_position = st.one_of(
    st.just(0.0),
    st.integers(min_value=-2000, max_value=2000).map(float),
    st.floats(min_value=-2000, max_value=2000, allow_nan=False).map(lambda x: round(x, 3)),
)


@st.composite
def _server_case(draw):
    held = draw(_server_position)
    target = draw(st.one_of(
        st.floats(min_value=0.0, max_value=1.0).map(lambda f: round(held * f, 3)),
        st.floats(min_value=-3.0, max_value=3.0).map(lambda f: round(held * f, 3)),
        st.sampled_from([NAN, INF, -INF, 0.0, 1e9, -1e9]),
        _server_position,
    ))
    theirs = draw(st.sampled_from([0.0, 1000.0, -1000.0, 5_000_000.0]))
    return held, target, theirs, draw(_book())


def _resize_on_a_server(held, target, theirs, book):
    with tempfile.TemporaryDirectory(prefix='mmr-resize-spec-') as directory:
        trader = money_trader(pathlib.Path(directory), positions=[(stock(), held)],
                              other_account_rows=False)
        try:
            if theirs:
                trader.rows.append(Position(OTHER_ACCOUNT, stock(), theirs, 10.0))
            trader.rows.append(Position(trader.ib_account, second_stock(), 777.0, 10.0))
            # The pinned account also holds ANOTHER instrument with the same
            # ticker - an option on the stock, 1,000 contracts - and works an
            # order on each side of it. An instrument is its conId; told apart
            # by name, those contracts are 1,000 more "shares" to trim.
            trader.rows.append(Position(trader.ib_account, option(), 1000.0, 5.0))
            for number, (action, owner, instrument, status, quantity) in enumerate(book):
                trader.placed.append(_working_order(
                    trader, stock() if instrument == 'this' else second_stock(), action, quantity,
                    trader.ib_account if owner == 'ours' else OTHER_ACCOUNT, status, 900 + number))
            for number, action in enumerate(('SELL', 'BUY')):
                trader.placed.append(_working_order(
                    trader, option(), action, 50, trader.ib_account, 'Submitted', 980 + number))
            # the broker's answer to "open orders" carries whatever it carries
            trader.client.ib.reqOpenOrdersAsync.side_effect = None
            trader.client.ib.reqOpenOrdersAsync.return_value = list(trader.placed)
            before = len(trader.placed)
            result = asyncio.run(TraderServiceApi(trader).resize_position(
                stock(), target, client_intent_id='spec'))
            new = [(t.contract.conId, t.order.account, t.order.action, float(t.order.totalQuantity))
                   for t in trader.placed[before:]]
            return result, new, trader.ib_account, trader.client.ib.cancelOrder.call_count
        finally:
            close_trader(trader)


_ENDED = {'Cancelled', 'Filled', 'Inactive', 'ApiCancelled'}


def _protected(held, book):
    """Does an order of OURS already work on the side that reduces this position?"""
    reducing = 'SELL' if held > 0 else 'BUY'
    return any(action == reducing and owner == 'ours' and instrument == 'this' and status not in _ENDED
               for action, owner, instrument, status, _ in book)


@settings(max_examples=250, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(case=_server_case())
@example(case=(100.0, -50.0, 0.0, []))
@example(case=(100.0, 150.0, 0.0, []))
@example(case=(100.0, 60.0, 1000.0, []))
@example(case=(-100.0, 50.0, -1000.0, []))
@example(case=(0.0, 60.0, 5_000_000.0, []))
@example(case=(100.0, 60.0, 0.0, [('SELL', 'ours', 'this', 'PendingCancel', 100)]))
# What an exit of ours usually IS at the broker: a protective stop rests as
# PreSubmitted, and an exit sent a moment ago is PendingSubmit. Pinned, because
# drawn at random they were met on about two runs in three.
@example(case=(100.0, 60.0, 0.0, [('SELL', 'ours', 'this', 'PreSubmitted', 100)]))
@example(case=(-100.0, -60.0, 0.0, [('BUY', 'ours', 'this', 'PendingSubmit', 100)]))
def test_a_server_resize_sends_at_most_one_order_that_reduces_our_position(case):
    """PROPERTY 3."""
    held, target, theirs, book = case
    result, new, account, cancels = _resize_on_a_server(held, target, theirs, book)
    assert cancels == 0, 'a resize cancelled an order'
    assert len(new) <= 1, f'a resize sent {len(new)} orders'
    if not new:
        event('nothing sent')
        return
    event('one order')
    (conid, order_account, action, quantity), = new
    assert conid == 100 and order_account == account
    assert held != 0 and action == ('SELL' if held > 0 else 'BUY'), 'the order adds to the position'
    assert 0 < quantity <= abs(held), (
        f'{action} {quantity} against {held} held by the pinned account '
        f'(another account holds {theirs})')
    assert not _protected(held, book), 'a trim was sent beside our own working exit'
    assert result.is_success()


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(held=st.one_of(st.integers(min_value=1, max_value=2000), st.integers(min_value=-2000, max_value=-1)),
       keep=st.integers(min_value=0, max_value=99),
       theirs=st.sampled_from([0.0, 1000.0, -1000.0, 5_000_000.0]),
       book=_book())
@example(held=100, keep=60, theirs=0.0, book=[('SELL', 'ours', 'this', 'Inactive', 100)])
@example(held=-100, keep=60, theirs=1000.0,
         book=[('BUY', 'ours', 'this', 'ApiCancelled', 50), ('BUY', 'ours', 'this', 'Filled', 50)])
@example(held=100, keep=0, theirs=5_000_000.0,
         book=[('SELL', 'theirs', 'this', 'Submitted', 100), ('SELL', 'ours', 'other', 'Submitted', 100),
               ('BUY', 'ours', 'this', 'Submitted', 100)])
def test_an_unprotected_position_is_trimmed_to_a_target_inside_it(held, keep, theirs, book):
    """PROPERTY 4: the trim that property 3 permits is actually made, and
    lands on the target - whatever another account holds, whatever works on
    the other side or on another instrument."""
    target = float(int(held * keep / 100))            # toward zero: strictly inside, or flat
    if target == held or _protected(held, book):
        event('not a case for a trim')
        return
    event('trim expected')
    result, new, account, _ = _resize_on_a_server(float(held), target, theirs, book)
    assert result.is_success(), result.error
    (conid, order_account, action, quantity), = new
    assert (conid, order_account) == (100, account)
    assert held + _signed(action, quantity) == target


# ---------------------------------------------------------------------------
# What was the known defect: two numbers whose product underflows
# ---------------------------------------------------------------------------
#
# WP03-F1 / BUG-162 (found by CrossHair while resize_plan was being
# contracted): "other side of zero" was the sign of held * target, which
# underflows to zero for two magnitudes below ~1.5e-162, so a target through
# zero was planned as a trim of more than the position. A strict expected
# failure until decision 63; the rule as two comparisons makes no product.

@pytest.mark.parametrize(('held', 'target'), [
    (1e-170, -1e-170),
    (-3.647716365040595e-304, 1.6465652757783702e-304),      # CrossHair's counterexample
])
def test_a_target_through_zero_is_not_a_trim_however_small_the_numbers(held, target):
    plan = resize_plan(held, target)
    assert not math.isnan(plan.quantity)
    assert plan.quantity <= abs(held), 'a resize traded more than the position'


# ---------------------------------------------------------------------------
# What was the second known defect: a target that is a numpy integer at its
# minimum
# ---------------------------------------------------------------------------
#
# Properties 1-4 draw the target as a Python float or int, which is what the
# SDK and the CLI send. The RPC does not insist on one: it delivers a numpy
# scalar as the client sent it. For a numpy SIGNED INTEGER AT ITS TYPE'S
# MINIMUM the decision's "is the target larger than the position" was
# ``abs(target) > abs(held)``, and the abs() of that minimum is the minimum
# again - a negative number, larger than nothing. So a target of int8 -128
# (int16 -32768, int32 -2**31, int64 -2**63) was never a grow:
#
#     flat,       target int8  -128   ->  BUY    128   an opening, ungated
#     short 100,  target int16 -32768 ->  BUY 32,668   through zero, ungated
#
# The position in these cases is what the server reads from the broker (a
# Python float); only the target is the caller's. WP03-F2 (BUG-113, BUG-116,
# BUG-125), found 2026-12-10 while a contract clause was being repaired, and
# a strict expected failure of property 1 until decision 63: the rule as two
# comparisons has no abs() to wrap.

@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy says "overflow" and carries on
@pytest.mark.parametrize(('held', 'target'), [
    (0.0, np.int8(-128)),
    (0.0, np.int16(-32768)),
    (0.0, np.int64(-2 ** 63)),
    (-100.0, np.int16(-32768)),
    (-63.0, np.int8(-128)),
])
def test_whatever_a_resize_trades_reduces_the_position_whatever_kind_of_number_the_target_is(held, target):
    """PROPERTY 1, for a target that is a numpy integer at its minimum."""
    plan = resize_plan(held, target)
    if not plan.action and plan.quantity == 0.0:
        return                                           # nothing sent: what must happen
    assert held != 0, 'a trim of a flat position is an opening'
    assert plan.action == ('SELL' if held > 0 else 'BUY'), 'the trim is on the side that adds'
    assert 0 < plan.quantity <= abs(held), 'the trim is larger than the position: it crosses zero'
