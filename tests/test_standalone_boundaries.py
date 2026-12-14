"""The two single-order builders: what they refuse, and what they put on the wire.

``helper_create_order`` builds every direct order (`mmr buy` / `sell` /
`close`). ``place_standalone_order`` builds every protective order for an
existing position (`mmr protect`, the executor's disaster stop). Neither had
its refusals or its order fields pinned (register gap G45):

  * the simple path refuses a stop-loss percentage - it used to become the
    ENTRY trigger, a wrong-direction trade - and that refusal, and the range
    check above it, could be deleted with 1,115 tests green (S01 M30, M30b);
  * a standalone order is exit-class ONLY and may not exceed the position, but
    the only test was at 150 % of the position: a stop 49 % larger than the
    position, or one share larger, was accepted by every test (S05 M8, '+1');
  * which price goes to which field per order type was asserted for STP alone:
    a trailing percent written to ``auxPrice``, a doubled take-profit limit and
    an unsupported type placed as a MARKET order all passed (S05 M48, M49).

Real stack (tests/staged_broker.py); the assertions are on what the broker was
sent.
"""
import asyncio
import math
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, event, given, settings, strategies as st

from staged_broker import ACCOUNT, audit, other, staged_stack
from trader.objects import Action
from trader.trading.order_math import order_notional

# The second half of BUG-61 is the owner's to decide, not a repair that is still to do. It
# was repaired on 2026-12-11 and taken out again the same day: shading once also moves the
# point below which a debug BUY limit has no price left, and what happens there is pinned in
# tests/test_debug_limit_shading.py ("Under a cent"). The question came out of the review
# of that repair and has no number in the decision list yet.
BUG_61 = ('decision needed: new, not yet numbered (review of fix unit U07, 2026-12-11) - BUG-61, '
          'second half: debug=True shades a BUY limit twice (x0.81 where the comment says 10%). '
          'Shading once builds a debug BUY limit of 0.0056 to 0.0061 at one cent where today it '
          'has no price and is refused, and placing that order beside the caller\'s own working '
          'protective orders cancels them. Accept that, leave debug as it is, or retire it')

# The first half is the owner's to decide as well. It too was repaired on 2026-12-11 (a
# product that underflows reported as "could not be valued") and taken out again the same
# day. One reader of this valuation runs BEFORE an order is classified as an exit or an open:
# the approved-amount match of the expressive RPC handler, whose verdict is forwarded as
# allow_open. A zero fits every amount; "could not be valued" fits none. With the verdict a
# no, the handler refused an exit that it could not yet read as a reduction - today that
# request is placed a moment later, when the placement reads the position - and an exit
# deferred under one verdict could not be retried under the other. Those requests are pinned
# as they go out today in tests/test_notional_underflow_paths.py. The question came out of
# the second review of the repair; the owner answered it on 2026-12-13 (decision 61): leave
# it pinned. The marker below stays, and stays strict, as the record of that answer.
BUG_61_UNDERFLOW = (
    'left as it is: owner decision 61, 2026-12-13 - BUG-61, '
    'first half: order_notional returns an evaluable zero by underflow. Reporting that product as '
    '"could not be valued" also stops an approved amount from covering the order, for an exit as '
    'well as for an open (as an amount already does not cover a value that overflows or exceeds '
    'it): an exit the RPC handler cannot yet read as a reduction is then refused where today it '
    'is placed. The repair refused an exit, so the valuation is left as it is')


# ---------------------------------------------------------------------------
# helper_create_order: the refusals
# ---------------------------------------------------------------------------

def _build(stack, **overrides):
    arguments = dict(contract=audit(), action=Action.BUY,
                     latest_tick=SimpleNamespace(bid=9.98, ask=10.02, last=10.0),
                     equity_amount=None, quantity=37, limit_price=None, market_order=True,
                     stop_loss_percentage=0.0, algo_name='global')
    arguments.update(overrides)
    return stack.trader.executioner.helper_create_order(**arguments)


@pytest.fixture
def stack(tmp_path):
    built = staged_stack(tmp_path, held=100, other_held=-40)
    yield built
    built.close()


@pytest.mark.parametrize('action', [Action.BUY, Action.SELL])
@pytest.mark.parametrize('shape', [dict(market_order=True), dict(market_order=False, limit_price=10.0)],
                         ids=['market', 'limit'])
@pytest.mark.parametrize('percentage', [0.05, 0.5, 0.999])
def test_a_stop_loss_percentage_is_refused_on_the_simple_path(stack, action, shape, percentage):
    """One order cannot be "enter now and protect": the old code made the stop the ENTRY
    trigger. Refused by name, pointing at the path that protects."""
    with pytest.raises(ValueError, match='stop-loss protection is not supported on the simple order path'):
        _build(stack, action=action, stop_loss_percentage=percentage, **shape)


@pytest.mark.parametrize('percentage', [1.0, 1.5, -0.01, -1.0])
def test_a_stop_loss_percentage_outside_zero_to_one_is_refused_as_invalid(stack, percentage):
    with pytest.raises(ValueError, match='stop_loss_percentage invalid'):
        _build(stack, stop_loss_percentage=percentage)


def test_a_negative_limit_and_a_missing_size_are_refused(stack):
    with pytest.raises(ValueError, match='limit_price specified but invalid'):
        _build(stack, market_order=False, limit_price=-10.0)
    with pytest.raises(ValueError, match='equity_amount or quantity need to be specified'):
        _build(stack, quantity=None)


def test_without_a_stop_loss_the_order_is_built_as_asked(stack):
    market = _build(stack).order
    assert (market.action, float(market.totalQuantity), market.orderType, market.account, market.tif) == (
        'BUY', 37.0, 'MKT', ACCOUNT, 'DAY')
    limit = _build(stack, action=Action.SELL, market_order=False, limit_price=12.5, algo_name='orb_audit').order
    assert (limit.action, float(limit.totalQuantity), limit.orderType, float(limit.lmtPrice), limit.orderRef) == (
        'SELL', 37.0, 'LMT', 12.5, 'orb_audit')


@pytest.mark.asyncio
@pytest.mark.parametrize('action, quantity', [('SELL', 100), ('BUY', 5)], ids=['a-close', 'an-open'])
async def test_a_direct_order_with_a_stop_loss_percentage_sends_nothing(tmp_path, action, quantity):
    """Through the RPC entry: neither an unprotected entry nor a bare stop reaches the broker."""
    stack = staged_stack(tmp_path, held=100, gate=True)
    try:
        result = await stack.api.place_order_simple(
            audit(), action, equity_amount=None, quantity=quantity, limit_price=None, market_order=True,
            stop_loss_percentage=0.05)
        assert not result.is_success()
        assert 'stop-loss protection is not supported' in str(result.error)
        assert stack.broker.sent == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# place_standalone_order: exit-class only, never more than the position
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('held, action', [(100, 'SELL'), (-100, 'BUY')], ids=['long', 'short'])
async def test_one_share_more_than_the_position_is_refused_and_the_position_itself_is_not(tmp_path, held, action):
    stack = staged_stack(tmp_path, held=held)
    stop = 8.25 if held > 0 else 11.75
    try:
        for quantity in (150, 101, 100.001, abs(held) * (1 + 2e-9)):
            over = await stack.api.place_standalone_order(audit(), action, quantity, 'STP', aux_price=stop)
            assert not over.is_success() and 'exceeds the live' in over.error, quantity
        assert stack.broker.sent == []

        whole = await stack.api.place_standalone_order(audit(), action, abs(held), 'STP', aux_price=stop)
        assert whole.is_success(), whole.error
        (sent,) = stack.broker.sent
        assert (sent.action, sent.quantity, sent.order_type, sent.aux_price) == (action, float(abs(held)), 'STP', stop)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_position_read_one_float_above_the_request_is_not_an_oversize(tmp_path):
    """The comparison carries a relative tolerance of 1e-9 so that a quantity that came back
    from the broker one float away from itself still protects the whole position."""
    stack = staged_stack(tmp_path, held=100)
    try:
        result = await stack.api.place_standalone_order(
            audit(), 'SELL', math.nextafter(100.0, math.inf), 'STP', aux_price=8.25)
        assert result.is_success(), result.error
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, 250_000])
async def test_the_tolerance_is_a_billionth_of_the_position_whatever_its_size(tmp_path, held):
    """The tolerance is RELATIVE: float noise in a broker quantity grows with the quantity.
    Half a billionth over the position is the position; two billionths over is more than it.
    (One float above 100 is far inside any tolerance: with only that case, a tolerance of a
    billionth of a SHARE - or a hundred times tighter - passed.)"""
    stack = staged_stack(tmp_path, held=held)
    try:
        over = await stack.api.place_standalone_order(audit(), 'SELL', held * (1 + 2e-9), 'STP', aux_price=8.25)
        assert not over.is_success() and 'exceeds the live' in over.error
        assert stack.broker.sent == []

        within = await stack.api.place_standalone_order(audit(), 'SELL', held * (1 + 5e-10), 'STP', aux_price=8.25)
        assert within.is_success(), within.error
        (sent,) = stack.broker.sent
        assert held <= sent.quantity <= held * (1 + 1e-9)       # as asked, or clamped to the position
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('order_type, price', [
    ('STP', {'aux_price': 9.0}), ('TRAIL', {'trailing_percent': 5.5}), ('TRAIL', {'aux_price': 0.75}),
    ('LMT', {'limit_price': 9.0}),
], ids=['stop', 'trailing-percent', 'trailing-amount', 'take-profit'])
@pytest.mark.parametrize('contract, action, why', [
    (audit, 'BUY', 'a BUY against a long adds to it'),
    (other, 'SELL', 'a SELL against a short adds to it'),
])
async def test_an_order_that_does_not_reduce_its_own_instrument_is_refused(
        tmp_path, contract, action, why, order_type, price):
    """Each instrument is judged against ITS position: AUDIT is long 100, OTHER is short 40.
    Whatever the type: a trailing stop or a take-profit on the side that adds to the position
    is as much an opening order as a stop is. (Only a random draw of the property below ever
    sent a wrong-side TRAIL or LMT; a rule that exempted one of them passed every example.)"""
    stack = staged_stack(tmp_path, held=100, other_held=-40)
    try:
        result = await stack.api.place_standalone_order(contract(), action, 10, order_type, **price)
        assert not result.is_success() and 'protective/exit-class only' in result.error, why
        assert stack.broker.sent == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_position_that_cannot_be_read_protects_nothing(tmp_path):
    stack = staged_stack(tmp_path, held=100)

    def unreadable():
        raise ConnectionError('positions unavailable')

    stack.trader.get_positions = unreadable
    try:
        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25)
        assert not result.is_success() and 'unreadable' in result.error
        assert stack.broker.sent == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# For ALL (position, side, size, type): what reaches the broker
# ---------------------------------------------------------------------------

_FAULTS = ['none'] * 6 + [
    'position unreadable', 'position flat', 'wrong side', 'lowercase side', 'no such side',
    'a hair too large', 'one percent too large', 'twice the position', 'zero size', 'negative size',
    'NaN size', 'infinite size', 'unsupported type', 'lowercase type', 'no price', 'price in another field']


@st.composite
def _standalone_request(draw):
    """A well-formed protective request with AT MOST ONE thing wrong with it: every refusal
    the path has is approached from just inside and just outside."""
    fault = draw(st.sampled_from(_FAULTS))
    held = draw(st.one_of(st.integers(min_value=1, max_value=500), st.integers(min_value=-500, max_value=-1),
                          st.sampled_from([0.5, -0.5, 12.25, -99.75])))
    target = draw(st.sampled_from(['AUDIT', 'OTHER']))
    position = held if target == 'AUDIT' else -held          # OTHER always holds the opposite
    reducing = 'SELL' if position > 0 else 'BUY'
    action = {'wrong side': 'BUY' if reducing == 'SELL' else 'SELL', 'lowercase side': reducing.lower(),
              'no such side': 'HOLD'}.get(fault, reducing)
    part = {'a hair too large': 1.0 + 3e-9, 'one percent too large': 1.01, 'twice the position': 2.0}.get(
        fault, draw(st.sampled_from([0.25, 0.5, 1.0, 1.0 + 5e-10])))
    quantity = {'zero size': 0.0, 'negative size': -abs(position), 'NaN size': float('nan'),
                'infinite size': float('inf')}.get(fault, abs(position) * part)
    order_type = {'unsupported type': draw(st.sampled_from(['MKT', 'STP LMT', ''])),
                  'lowercase type': 'stp'}.get(fault, draw(st.sampled_from(['STP', 'TRAIL', 'LMT'])))
    price = 0 if fault == 'no price' else draw(st.sampled_from([8.25, 12.5]))
    aux, limit, trail = (price, 0, 0) if order_type != 'LMT' else (0, price, 0)
    if fault == 'price in another field':
        aux, limit = limit, aux                  # a stop with only a limit price, a limit with only a stop price
    if order_type == 'TRAIL' and draw(st.booleans()):
        aux, trail = 0, 5.5 if price else 0
    if fault == 'position unreadable':
        held = None
    elif fault == 'position flat':
        held = 0
    return fault, held, target, action, quantity, order_type, aux, limit, trail


async def _standalone(directory, held, target, action, quantity, order_type, aux, limit, trail):
    stack = staged_stack(directory, held=0 if held is None else held, other_held=-(held or 0))
    if held is None:
        def unreadable():
            raise ConnectionError('positions unavailable')
        stack.trader.get_positions = unreadable
    contract = audit() if target == 'AUDIT' else other()
    try:
        result = await stack.api.place_standalone_order(
            contract, action, quantity, order_type, aux_price=aux, limit_price=limit, trailing_percent=trail)
        return result, stack.broker
    finally:
        stack.close()


@settings(max_examples=300, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(request=_standalone_request())
def test_a_standalone_order_reaches_the_broker_only_if_it_reduces_its_position_and_fits_in_it(request):
    """AUDIT holds ``held`` and OTHER holds ``-held`` (so the wrong instrument always has the
    opposite position, never none). Whatever is asked for, an order is at the broker only if
    it is on the reducing side of the requested instrument's own position and no larger."""
    fault, held, target, action, quantity, order_type, aux, limit, trail = request
    with tempfile.TemporaryDirectory() as directory:
        result, broker = asyncio.run(_standalone(
            Path(directory), held, target, action, quantity, order_type, aux, limit, trail))
    position = None if held is None else (held if target == 'AUDIT' else -held)
    event(f'{fault}: {"reached the broker" if broker.sent else "refused"}')
    if broker.sent:
        (sent,) = broker.sent
        assert result.is_success(), result.error
        assert position is not None and position != 0
        assert sent.action == ('SELL' if position > 0 else 'BUY') and sent.action == action
        assert 0 < sent.quantity <= abs(position) * (1 + 1e-9)
        assert sent.con_id == (audit() if target == 'AUDIT' else other()).conId
        assert sent.order_type == order_type and order_type in ('STP', 'TRAIL', 'LMT')
        assert (sent.account, sent.transmit, sent.parent_id) == (ACCOUNT, True, 0)
        # ... with ITS price, in the field its type reads it from (a trailing stop with no
        # distance is the owner's decision 12 and is not stated here)
        if sent.order_type == 'STP':
            assert aux > 0 and (sent.aux_price, sent.limit_price) == (aux, None)
        elif sent.order_type == 'LMT':
            assert limit > 0 and (sent.limit_price, sent.aux_price) == (limit, None)
    else:
        assert not result.is_success()
    # ... and a well-formed protective order for at most the position IS placed (nothing else
    # may refuse it: this stack has no risk gate at all).
    well_formed = (position not in (None, 0)
                   and action == ('SELL' if position > 0 else 'BUY')
                   and isinstance(quantity, (int, float)) and math.isfinite(quantity)
                   and 0 < quantity <= abs(position)
                   and ((order_type == 'STP' and aux > 0) or (order_type == 'LMT' and limit > 0)
                        or (order_type == 'TRAIL' and (trail > 0 or aux > 0))))
    if well_formed:
        assert result.is_success() and len(broker.sent) == 1, result.error


# ---------------------------------------------------------------------------
# place_standalone_order: each type takes its price from its own field
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_each_order_type_carries_its_price_in_the_field_the_broker_reads(tmp_path):
    stack = staged_stack(tmp_path, held=100)
    try:
        api = stack.api
        stop = await api.place_standalone_order(audit(), 'SELL', 30, 'STP', aux_price=8.25, limit_price=99.0,
                                                trailing_percent=7.0, order_ref='orb_audit')
        trail = await api.place_standalone_order(audit(), 'SELL', 30, 'TRAIL', trailing_percent=5.5,
                                                 aux_price=0.75, limit_price=99.0)
        trail_amount = await api.place_standalone_order(audit(), 'SELL', 10, 'TRAIL', aux_price=0.75)
        limit = await api.place_standalone_order(audit(), 'SELL', 30, 'LMT', limit_price=12.5, aux_price=99.0,
                                                 tif='DAY', outside_rth=False)
        assert all(result.is_success() for result in (stop, trail, trail_amount, limit))
        fields = [(s.order_type, s.action, s.quantity, s.limit_price, s.aux_price, s.trailing_percent)
                  for s in stack.broker.sent]
        assert fields == [
            ('STP', 'SELL', 30.0, None, 8.25, None),
            ('TRAIL', 'SELL', 30.0, None, None, 5.5),        # the percent wins; the amount is not sent
            ('TRAIL', 'SELL', 10.0, None, 0.75, None),       # no percent: the amount, in auxPrice
            ('LMT', 'SELL', 30.0, 12.5, None, None)]
        assert [(s.tif, s.outside_rth, s.owner) for s in stack.broker.sent] == [
            ('GTC', True, 'orb_audit'), ('GTC', True, ''), ('GTC', True, ''), ('DAY', False, '')]
        assert {(s.account, s.transmit, s.parent_id, s.con_id) for s in stack.broker.sent} == {
            (ACCOUNT, True, 0, audit().conId)}
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('order_type, elsewhere', [
    ('STP', {'limit_price': 8.25}), ('STP', {'trailing_percent': 8.25}),
    ('LMT', {'aux_price': 12.5}), ('LMT', {'trailing_percent': 12.5}),
], ids=['stop-with-only-a-limit', 'stop-with-only-a-percent', 'limit-with-only-a-stop', 'limit-with-only-a-percent'])
async def test_a_price_given_in_another_types_field_is_not_this_orders_price(tmp_path, order_type, elsewhere):
    """A stop's trigger is its stop price and a take-profit's price is its limit. Given only
    in the other field the order has no price: it is refused before the broker sees it and
    before the working stop it would replace is touched - not sent at whatever number the
    other field held. (Until 2026-12-10 a price was never given ONLY in the wrong field, so
    a stop that fell back on the limit price passed every test.)"""
    stack = staged_stack(tmp_path, held=100)
    try:
        working = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=7.5)
        assert working.is_success(), working.error

        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, order_type, **elsewhere)

        assert not result.is_success() and 'structurally malformed' in result.error
        assert [(s.order_type, s.aux_price) for s in stack.broker.sent] == [('STP', 7.5)]
        assert stack.broker.cancels == [] and stack.broker.status(working.obj.order.orderId) == 'Submitted'
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('order_type', ['MKT', 'MARKET', 'STP LMT', 'stp', ''])
async def test_an_unsupported_order_type_is_refused_and_nothing_is_sent(tmp_path, order_type):
    stack = staged_stack(tmp_path, held=100)
    try:
        result = await stack.api.place_standalone_order(audit(), 'SELL', 5, order_type, aux_price=8.25,
                                                        limit_price=12.5)
        assert not result.is_success() and 'Unsupported order_type' in result.error
        assert stack.broker.sent == []
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_owner_decision_12_today_a_trailing_stop_with_no_distance_is_sent(tmp_path):
    """RECORDED FOR THE OWNER, not endorsed (register decision 12: TRAIL parameters in
    structural_rejection). A STP with no stop price and a LMT with no limit are refused before
    the broker sees them; a TRAIL with neither a percent nor an amount is not - the
    structural check does not model trailing parameters - so it is sent as it is, after
    reduction coordination has already cancelled the stop it was to replace."""
    stack = staged_stack(tmp_path, held=100)
    try:
        stop = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=8.25)
        assert stop.is_success()
        for order_type in ('STP', 'LMT'):
            refused = await stack.api.place_standalone_order(audit(), 'SELL', 100, order_type)
            assert not refused.is_success() and 'structurally malformed' in refused.error
        assert stack.broker.cancels == []

        trail = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL')

        assert trail.is_success(), trail.error
        sent = stack.broker.sent[-1]
        assert (sent.order_type, sent.trailing_percent, sent.aux_price) == ('TRAIL', None, None)
        assert stack.broker.cancels == [stop.obj.order.orderId]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('limit_price', [0.75, 5.5, 12.5])
async def test_a_number_in_the_limit_field_is_never_a_trailing_distance(tmp_path, limit_price):
    """A trailing stop's distance is its percent, or else its amount. Given only a LIMIT
    price it has none. Whether such an order is then refused is the owner's decision 12 (it
    is sent today: the test above) and is not stated here; what it must never become is a
    trailing stop at a distance nobody asked for - 0.75 under the high because 0.75 stood in
    another order type's field. (A TRAIL that fell back on the limit field passed the whole
    suite: review of 2026-12-10.)"""
    stack = staged_stack(tmp_path, held=100)
    try:
        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'TRAIL', limit_price=limit_price)
        for sent in stack.broker.sent:
            assert (sent.order_type, sent.trailing_percent, sent.aux_price, sent.limit_price) == (
                'TRAIL', None, None, None)
        assert result.is_success() == bool(stack.broker.sent)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_owner_decision_12_today_the_server_accepts_a_standalone_stop_above_the_market(tmp_path):
    """RECORDED FOR THE OWNER, not endorsed (register decision 12, G45 note).

    `mmr protect` refuses a trigger on the wrong side of the market - in the CLI handler
    (tests/test_protect_handler.py). The server does not: an SDK or RPC caller of
    place_standalone_order gets a SELL stop at 50 on a 10.00 stock accepted and working,
    and it sells at the next print. Moving the check server-side behind an explicit force
    flag is a behaviour change; until it is decided this is what the server does."""
    stack = staged_stack(tmp_path, held=100)             # AUDIT is quoted 9.98 / 10.02, last 10.00
    try:
        result = await stack.api.place_standalone_order(audit(), 'SELL', 100, 'STP', aux_price=50.0)
        assert result.is_success(), result.error
        assert [(s.order_type, s.aux_price) for s in stack.broker.working()] == [('STP', 50.0)]
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# BUG-61, as the behaviour it should be
# ---------------------------------------------------------------------------

def test_debug_shades_a_sell_limit_up_by_ten_percent(stack):
    """The half of the debug shading that does what its comment says."""
    order = _build(stack, action=Action.SELL, market_order=False, limit_price=100.0, debug=True).order
    assert float(order.lmtPrice) == 110.0


@pytest.mark.xfail(strict=True, reason=BUG_61)
def test_debug_shades_a_buy_limit_down_by_ten_percent_once(stack):
    """"if debug, move the buy/sell by 10%": a BUY limit of 100 becomes 90. Today the
    shading is applied twice and the order goes out at 81."""
    order = _build(stack, action=Action.BUY, market_order=False, limit_price=100.0, debug=True).order
    assert float(order.lmtPrice) == 90.0


@pytest.mark.xfail(strict=True, reason=BUG_61_UNDERFLOW)
def test_a_notional_that_underflows_is_not_an_evaluable_zero():
    """"An unvaluable order is distinguishable from a $0 one": price 1e-200 x quantity 1e-200
    underflows to 0.0 and is reported as a VALID valuation of zero."""
    notional, evaluable = order_notional((1e-200,), 1e-200)
    assert not (evaluable and notional == 0.0)
