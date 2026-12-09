"""How much of a position the working reductions reserve, through the REAL path.

When an exit meets other working orders on the same side of the same
instrument, the chokepoint asks how many shares those orders can still execute
(``TradeExecutioner._coordinate_reduction``: the ``capacity`` closure and
``_working_reduction_quantity``). Under-counting lets a second exit work
beside them and oversell the position; over-counting refuses or shrinks an
exit that had room.

The rule, as documented in the code:

  * one working order reserves ``max(0, total - filled, remaining)``; a report
    that cannot be believed (unset quantity, NaN, infinity, a negative, IBKR's
    unset sentinel) is UNKNOWN, never a number;
  * independent orders reserve the SUM of their quantities;
  * the members of a BLOCKING one-cancels-all group (ocaType 1 or 2) are
    alternatives and reserve the group's LARGEST member;
  * an ocaType 3 group has no overfill protection and stays additive.

Before this file no test built a working order with an ``ocaGroup``, no test
had two competing orders whose sum mattered, and the ``remaining`` term and the
sentinel clause could each be deleted with the whole suite green.

Everything here runs the production code unmodified — the review harness's
Trader (real coordinator, real ``working_trades`` and position read, real
reservation journal and lifecycle tracker), real ib_async ``Trade`` / ``Order``
/ ``OrderStatus`` objects carrying Decimals and ``None`` as ib_async 3 delivers
them, and only the IB adapter replaced. It passes on the code as it stood at
a46ee8a and is the before/after net for moving the arithmetic into
``trader/trading/reduction_capacity.py``: this file, unedited, must pass on
both sides of that extraction.

The last section pins ``Trader._reserved_quantity`` (the capacity of an
unconfirmed earlier send), which stays where it is: its two refusals were
executed by no test, and the subtraction of confirmed fills by no example.
"""
import asyncio
import math
import pathlib
import sys
import tempfile
from decimal import Decimal
from fractions import Fraction

import pytest
from hypothesis import HealthCheck, event, given, settings, strategies as st
from ib_async import Order, OrderStatus, Stock, Trade

from review.test_review_order_contract import _coordinated_trader, _stock
from trader.common.ib_compat import new_market_order, new_stop_order, num, reported
from trader.trading.approved_order import ExitReason, mint_approved_order
from trader.trading.executioner import _working_reduction_quantity
from trader.trading.trading_runtime import Trader

UNSET = sys.float_info.max
UNREADABLE = 'UNKNOWN: competing reduction quantity is unreadable'
OTHER_INSTRUMENT = Stock('OTHER', 'SMART', 'USD', conId=200)


# ---------------------------------------------------------------------------
# Fixtures: a broker book this trader did not place
# ---------------------------------------------------------------------------

def _working(account, order_id, quantity, *, action='SELL', status='Submitted', owner='orb_other',
             oca_group='', oca_type=0, filled=Decimal(0), remaining='rest', contract=None,
             order_type='STP'):
    """A working order as the session reports it (another owner's, client id 3)."""
    order = Order(orderId=order_id, clientId=3, permId=5000 + order_id, action=action,
                  totalQuantity=quantity, orderType=order_type, auxPrice=8, lmtPrice=12, account=account,
                  orderRef=owner, tif='GTC', ocaGroup=oca_group, ocaType=oca_type)
    if isinstance(remaining, str):
        remaining = Decimal(str(quantity)) - (filled or Decimal(0))
    return Trade(contract or _stock(), order, OrderStatus(
        orderId=order_id, permId=5000 + order_id, status=status, filled=filled, remaining=remaining))


def _report(trader, *trades):
    """Make the broker's open-order set report ``trades`` beside the session's own."""
    session = trader.client.ib.openTrades
    trader.client.ib.openTrades = lambda: session() + list(trades)


def _close_harness(trader):
    trader.order_tracker.close(timeout=1)
    journal = getattr(trader, '_server_order_journal', None)
    if journal is not None:
        journal.journal.close()


@pytest.fixture
def make(tmp_path):
    traders = []

    def build(held=100):
        trader = _coordinated_trader(tmp_path, held=held)
        traders.append(trader)
        return trader

    yield build
    for trader in traders:
        _close_harness(trader)


def _exit(trader, quantity, *, action='SELL', owner='global', intent='exit'):
    return trader.place_expressive_order(_stock(), action, quantity, {'order_type': 'MARKET'},
                                         algo_name=owner, client_intent_id=intent)


def _sent(trader):
    return [(t.order.orderType, t.order.action, float(t.order.totalQuantity)) for t in trader.placed]


def _assert_deferred(trader, result, *order_ids):
    assert not result.is_success()
    assert result.error.startswith('DEFERRED: ') and 'UNKNOWN' not in result.error, result.error
    for order_id in order_ids:
        assert f'{order_id} (owner ' in result.error, 'the refusal names every order that holds the shares'
    assert trader.placed == [], 'an exit was sent beside working orders that already reserve the position'
    trader.client.ib.cancelOrder.assert_not_called()


# ---------------------------------------------------------------------------
# 1. One working order: max(0, total - filled, remaining), or UNKNOWN
# ---------------------------------------------------------------------------

def _trade(total, filled, remaining, status='Submitted'):
    order = Order(orderId=7, action='SELL', orderType='STP', auxPrice=8, totalQuantity=total)
    return Trade(_stock(), order, OrderStatus(orderId=7, status=status, filled=filled, remaining=remaining))


D = Decimal

_READABLE = [
    # (total, filled, remaining, reserved)
    (D('100'), D('0'), D('100'), 100.0),
    (D('100'), D('40'), D('60'), 60.0),
    (D('100'), None, None, 100.0),             # just placed: nothing reported yet, the whole order works
    (D('100'), D('0'), D('0'), 100.0),         # native PendingSubmit: remaining 0 despite its send
    (D('100'), D('100'), D('0'), 0.0),         # fully filled, nothing left
    (D('100'), D('120'), D('0'), 0.0),         # over-reported fill: never negative
    (D('60'), D('0'), D('100'), 100.0),        # modified at the broker: the REPORTED remainder is larger
    (D('60'), D('10'), D('75.5'), 75.5),       # ... and wins over total - filled
    (D('100'), D('30'), D('20'), 70.0),        # the two estimates disagree: the larger one is reserved
    (D('0.125'), D('0'), D('0.125'), 0.125),   # fractional
    (D('33.3'), D('3.3'), None, 33.3 - 3.3),   # float arithmetic exactly as the coordinator does it
    (100, 40.0, 60, 60.0),                     # floats and ints from a fake are read the same way
    (D('100'), D('0'), None, 100.0),
    (D('100'), None, D('25'), 100.0),
]


@pytest.mark.parametrize('total, filled, remaining, reserved', _READABLE)
def test_a_working_order_reserves_the_larger_of_its_unfilled_and_reported_remainder(
        total, filled, remaining, reserved):
    value = _working_reduction_quantity(_trade(total, filled, remaining))
    assert type(value) is float and value == reserved


_UNBELIEVABLE = [
    # (field, value) written onto an otherwise healthy SELL 100, filled 0, remaining 100
    ('filled', float('nan')), ('filled', float('inf')), ('filled', -1.0), ('filled', D('-0.5')),
    ('filled', UNSET), ('filled', D(repr(UNSET))), ('filled', 'x'), ('filled', object()),
    ('filled', float('-inf')),
    ('remaining', float('nan')), ('remaining', float('inf')), ('remaining', -5.0),
    ('remaining', UNSET), ('remaining', D(repr(UNSET))), ('remaining', 'x'), ('remaining', []),
    ('remaining', float('-inf')),
    ('total', None), ('total', float('nan')), ('total', float('inf')), ('total', -1), ('total', UNSET),
    ('total', 'x'), ('total', True),
]


def _label(value):
    """A parametrize id that is the same on every run (no object addresses)."""
    return repr(value)[:28] if type(value) in (int, float, str, bool, list, Decimal, type(None)) else type(value).__name__


@pytest.mark.parametrize('field, bad', _UNBELIEVABLE, ids=[f'{f}={_label(v)}' for f, v in _UNBELIEVABLE])
def test_an_unbelievable_report_is_unknown_and_never_a_capacity(field, bad):
    """Including the unset sentinel in ``filled`` / ``remaining``: a finite,
    positive 1.797e308 that every ordinary sanity guard waves through. Read as
    a fill it makes the order reserve nothing; read as a remainder it reserves
    more shares than exist."""
    trade = _trade(D('100'), D('0'), D('100'))
    if field == 'total':
        trade.order.totalQuantity = bad          # set after construction: Order() would coerce it
    else:
        setattr(trade.orderStatus, field, bad)
    with pytest.raises(RuntimeError) as unknown:
        _working_reduction_quantity(trade)
    assert str(unknown.value) == UNREADABLE


def _quantity_as_written_at_a46ee8a(trade):
    """executioner.py:116-126 at a46ee8a, verbatim, as the oracle."""
    try:
        total, filled, remaining = (num(trade.order.totalQuantity),
                                    reported(trade.orderStatus.filled),
                                    reported(trade.orderStatus.remaining))
    except (ValueError, TypeError) as ex:
        raise RuntimeError('UNKNOWN: competing reduction quantity is unreadable') from ex
    if any(not math.isfinite(value) or value < 0 or value >= sys.float_info.max
           for value in (total, filled, remaining)):
        raise RuntimeError('UNKNOWN: competing reduction quantity is unreadable')
    # Native PendingSubmit initially reports remaining=0 despite its send.
    return max(0.0, total - filled, remaining)


_DECIMALS = st.decimals(min_value=D('-5'), max_value=D('100000'), places=4, allow_nan=False, allow_infinity=False)
_FLOATS = st.floats(allow_nan=True, allow_infinity=True, width=64)
_ODD = st.sampled_from([None, UNSET, -UNSET, D(repr(UNSET)), 0, True, 'x', '12.5', D('NaN'), D('Infinity'),
                        10 ** 400, 5e-324, -0.0])
_REPORTED = st.one_of(_DECIMALS, _FLOATS, _ODD, st.integers(min_value=-3, max_value=10 ** 6))


def _outcome(reader, trade):
    try:
        value = reader(trade)
    except Exception as ex:           # noqa: BLE001 - the exception type is part of what is compared
        return (type(ex).__name__, str(ex))
    return (type(value).__name__, value)


@settings(max_examples=1500, deadline=None)
@given(total=_REPORTED, filled=_REPORTED, remaining=_REPORTED)
def test_the_reader_answers_exactly_as_the_inline_code_did(total, filled, remaining):
    """Differential, for ALL reports: same value, or the same refusal. (An
    integer too large for a float raises OverflowError on both sides: that is
    today's behaviour, recorded, not endorsed.)"""
    trade = _trade(D('1'), filled, remaining)
    trade.order.totalQuantity = total
    expected = _outcome(_quantity_as_written_at_a46ee8a, trade)
    actual = _outcome(_working_reduction_quantity, trade)
    if expected[0] == 'float' and actual[0] == 'float':
        assert actual[1] == expected[1] and math.copysign(1, actual[1]) == math.copysign(1, expected[1])
    else:
        assert actual == expected


# ---------------------------------------------------------------------------
# 2. A book of working orders, through the real placement path
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('quantities', [(60, 40), (40, 60), (20, 30, 50), (D('33.5'), D('66.5'))])
async def test_independent_working_orders_reserve_their_sum(make, quantities):
    """Stops of 60 and 40 on 100 held: a third SELL has no share left. Counting
    the largest (or the last) instead of the sum would put 130 to work."""
    trader = make()
    book = [_working(trader.ib_account, 9001 + i, q) for i, q in enumerate(quantities)]
    _report(trader, *book)
    _assert_deferred(trader, await _exit(trader, 30), *(t.order.orderId for t in book))
    assert [t.orderStatus.status for t in book] == ['Submitted'] * len(book)


@pytest.mark.asyncio
@pytest.mark.parametrize('held, action', [(100, 'SELL'), (-100, 'BUY')])
async def test_an_exit_is_clamped_to_what_the_sum_leaves(make, held, action):
    """30 + 30 reserved of 100: an exit of 50 goes out as 40, on a long and on a short."""
    trader = make(held=held)
    book = [_working(trader.ib_account, 9001, 30, action=action),
            _working(trader.ib_account, 9002, 30, action=action, owner='orb_third|mmr:reserved-9002')]
    _report(trader, *book)
    result = await _exit(trader, 50, action=action)
    assert result.is_success(), result.error
    assert _sent(trader) == [('MKT', action, 40.0)]
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
async def test_fractional_working_orders_are_summed_exactly(make):
    trader = make()
    _report(trader, _working(trader.ib_account, 9001, D('12.5')), _working(trader.ib_account, 9002, D('25.25')),
            _working(trader.ib_account, 9003, D('30.125'), order_type='LMT'))
    result = await _exit(trader, 40)
    assert result.is_success(), result.error
    assert _sent(trader) == [('MKT', 'SELL', 100 - 67.875)]


@pytest.mark.asyncio
@pytest.mark.parametrize('first_type, second_type', [(1, 1), (2, 2), (1, 2), (2, 1)])
async def test_a_blocking_oca_group_reserves_its_largest_member(make, first_type, second_type):
    """A stop of 60 and a target of 40 that cancel each other cannot both fill:
    60 are reserved, and a SELL 40 fits beside them."""
    trader = make()
    _report(trader, _working(trader.ib_account, 9001, 60, oca_group='bracket-7', oca_type=first_type),
            _working(trader.ib_account, 9002, 40, oca_group='bracket-7', oca_type=second_type, order_type='LMT'))
    result = await _exit(trader, 40)
    assert result.is_success(), result.error
    assert _sent(trader) == [('MKT', 'SELL', 40.0)]
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
async def test_a_blocking_group_leaves_no_more_than_its_largest_member_frees(make):
    """The same group, one share too many: 60 reserved of 100 leaves 40, so 41 is clamped."""
    trader = make()
    _report(trader, _working(trader.ib_account, 9001, 40, oca_group='bracket-7', oca_type=1),
            _working(trader.ib_account, 9002, 60, oca_group='bracket-7', oca_type=1, order_type='LMT'))
    result = await _exit(trader, 41)
    assert result.is_success(), result.error
    assert _sent(trader) == [('MKT', 'SELL', 40.0)]


@pytest.mark.asyncio
@pytest.mark.parametrize('oca_type', [3, 0])
async def test_a_group_without_overfill_protection_stays_additive(make, oca_type):
    """ocaType 3 reduces siblings without blocking, so both can fill; a group
    name with no OCA type is not a group at all. 60 + 40 reserve all 100."""
    trader = make()
    book = [_working(trader.ib_account, 9001, 60, oca_group='bracket-7', oca_type=oca_type),
            _working(trader.ib_account, 9002, 40, oca_group='bracket-7', oca_type=oca_type)]
    _report(trader, *book)
    _assert_deferred(trader, await _exit(trader, 40), 9001, 9002)


@pytest.mark.asyncio
async def test_two_blocking_groups_reserve_the_sum_of_their_largest_members(make):
    trader = make(held=120)
    _report(trader,
            _working(trader.ib_account, 9001, 60, oca_group='a', oca_type=1),
            _working(trader.ib_account, 9002, 50, oca_group='a', oca_type=1),
            _working(trader.ib_account, 9003, 10, oca_group='b', oca_type=2),
            _working(trader.ib_account, 9004, 40, oca_group='b', oca_type=2))
    result = await _exit(trader, 30)                       # 60 + 40 reserved of 120
    assert result.is_success(), result.error
    assert _sent(trader) == [('MKT', 'SELL', 20.0)]


@pytest.mark.asyncio
async def test_a_mixed_book_reserves_independents_plus_each_groups_largest(make):
    """20 alone, a blocking pair (50 | 30), a non-blocking pair (10 + 5): 85 of 100."""
    trader = make()
    _report(trader,
            _working(trader.ib_account, 9001, 20),
            _working(trader.ib_account, 9002, 50, oca_group='a', oca_type=1),
            _working(trader.ib_account, 9003, 30, oca_group='a', oca_type=1),
            _working(trader.ib_account, 9004, 10, oca_group='h', oca_type=3),
            _working(trader.ib_account, 9005, 5, oca_group='h', oca_type=3))
    result = await _exit(trader, 30)
    assert result.is_success(), result.error
    assert _sent(trader) == [('MKT', 'SELL', 15.0)]


@pytest.mark.asyncio
async def test_a_displacing_exit_is_clamped_around_the_sum_of_the_other_owners_orders(make):
    """The operator's own stop for the whole position is replaced by the
    operator's close; two strategies' stops (30 + 20) are not, and the close is
    cut to the 50 they leave — their sum, not their largest."""
    trader = make()
    own = await trader.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8)
    assert own.is_success(), own.error
    others = [_working(trader.ib_account, 9001, 30, owner='orb_googl'),
              _working(trader.ib_account, 9002, 20, owner='orb_pltr|mmr:reserved-9002')]
    _report(trader, *others)
    result = await _exit(trader, 80)
    assert result.is_success(), result.error
    assert _sent(trader) == [('STP', 'SELL', 100.0), ('MKT', 'SELL', 50.0)]
    assert trader.placed[0].orderStatus.status == 'Cancelled'
    assert trader.client.ib.cancelOrder.call_count == 1
    assert [t.orderStatus.status for t in others] == ['Submitted', 'Submitted']


async def _spend_exit(trader, order):
    observable = await trader.executioner.subscribe_place_order_direct(mint_approved_order(
        _stock(), order, is_exit=True, exit_reason=ExitReason.VALIDATED_STANDALONE))
    errors = []
    observable.subscribe(on_next=lambda _trade: None, on_error=errors.append)
    return errors


@pytest.mark.asyncio
async def test_an_exit_joining_a_working_blocking_group_is_not_counted_against_that_group(make):
    """executioner.py:299-303, a branch no production path reaches today (the
    resize hand-off that built such orders was removed) and no test executed.
    Pinned as it behaves because the extraction changes the function it calls:
    a new SELL 60 that is itself a member of blocking group 'g' is an
    alternative to the group's working 60, not an addition to it, so with 30
    more working elsewhere (90 of 100 reserved) it still goes out whole."""
    trader = make()
    _report(trader, _working(trader.ib_account, 9001, 60, oca_group='g', oca_type=1),
            _working(trader.ib_account, 9002, 30))
    joining = new_stop_order('SELL', 60, 8.25, account=trader.ib_account, tif='GTC', orderRef='global',
                             ocaGroup='g', ocaType=1)
    assert await _spend_exit(trader, joining) == []
    assert _sent(trader) == [('STP', 'SELL', 60.0)]
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('group, oca_type', [('g', 2), ('other', 1), ('g', 3), ('', 1)])
async def test_an_exit_in_another_group_or_of_another_type_gets_no_such_credit(make, group, oca_type):
    """Same book; the new order is NOT a blocking member of the working group
    (another OCA type, another group, a non-blocking type, no group): the 90
    reserved leave 10."""
    trader = make()
    _report(trader, _working(trader.ib_account, 9001, 60, oca_group='g', oca_type=1),
            _working(trader.ib_account, 9002, 30))
    other = new_stop_order('SELL', 60, 8.25, account=trader.ib_account, tif='GTC', orderRef='global',
                           ocaGroup=group, ocaType=oca_type)
    assert await _spend_exit(trader, other) == []
    assert _sent(trader) == [('STP', 'SELL', 10.0)]
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
async def test_a_joining_exit_is_credited_its_own_quantity_not_the_whole_group(make):
    """The same branch, and the amount of the credit: min(new order, what the
    group's working members reserve). A joining order stands in for at most
    ITSELF among the group's alternatives. Both examples above join with an
    order as large as the group's working member, where the two readings
    agree; here the joining SELL is 20 against a working 60, beside 50 more
    elsewhere - a book that already reserves 110 of the 100 held. Credited its
    own 20, 90 stay reserved and 90 + 20 does not fit: the exit is deferred
    behind the other owner's orders and nothing is sent or cancelled. Credited
    the whole group (60), 50 + 20 would read as fitting and the order would go
    out beside a book that already exceeds the position."""
    trader = make()
    _report(trader, _working(trader.ib_account, 9001, 60, oca_group='g', oca_type=1),
            _working(trader.ib_account, 9002, 50))
    joining = new_stop_order('SELL', 20, 8.25, account=trader.ib_account, tif='GTC', orderRef='global',
                             ocaGroup='g', ocaType=1)
    errors = await _spend_exit(trader, joining)
    assert len(errors) == 1 and str(errors[0]).startswith('DEFERRED: ') and 'UNKNOWN' not in str(errors[0])
    assert '9001 (owner ' in str(errors[0]) and '9002 (owner ' in str(errors[0])
    assert trader.placed == []
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
async def test_a_joining_exit_larger_than_its_group_is_credited_only_what_the_group_reserves(make):
    """The other bound of the same min(): a SELL 50 joining a group whose
    working member is 30, beside 60 more elsewhere (90 of 100 reserved). It is
    an alternative to 30 shares, not to 50: credited 30, 60 + 50 does not fit
    and the order is clamped. Credited its own 50 it would go out whole, and
    the worst case would be max(50, 30) + 60 = 110 against 100. (As it behaves
    today the clamp leaves 10 - it does not apply the credit a second time;
    anything up to 40 would keep the worst case inside the position.)"""
    trader = make()
    _report(trader, _working(trader.ib_account, 9001, 30, oca_group='g', oca_type=1),
            _working(trader.ib_account, 9002, 60))
    joining = new_stop_order('SELL', 50, 8.25, account=trader.ib_account, tif='GTC', orderRef='global',
                             ocaGroup='g', ocaType=1)
    assert await _spend_exit(trader, joining) == []
    assert _sent(trader) == [('STP', 'SELL', 10.0)]
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
async def test_an_exit_joining_a_group_without_overfill_protection_gets_no_credit(make):
    """The credit is for BLOCKING groups only, on the new order's side of the
    comparison too (the coordinator classifies the new order itself, beside
    the kernel's classification of the working ones). A SELL 60 that joins a
    working ocaType 3 group - same name, same type - is an addition to its
    sibling, not an alternative: 60 + 30 are reserved and it is cut to the 10
    they leave. Read as an alternative it would go out whole, 150 working
    against 100."""
    trader = make()
    _report(trader, _working(trader.ib_account, 9001, 60, oca_group='g', oca_type=3),
            _working(trader.ib_account, 9002, 30))
    joining = new_stop_order('SELL', 60, 8.25, account=trader.ib_account, tif='GTC', orderRef='global',
                             ocaGroup='g', ocaType=3)
    assert await _spend_exit(trader, joining) == []
    assert _sent(trader) == [('STP', 'SELL', 10.0)]
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
async def test_the_brokers_reported_remainder_counts_when_it_is_the_larger(make):
    """A stop this session knows as 60 was raised to 100 at the broker: its
    status says 100 remain. The whole position is reserved."""
    trader = make()
    _report(trader, _working(trader.ib_account, 9001, 60, remaining=D('100')))
    _assert_deferred(trader, await _exit(trader, 40), 9001)


@pytest.mark.asyncio
async def test_a_partly_filled_working_order_reserves_only_what_is_left(make):
    trader = make(held=100)
    _report(trader, _working(trader.ib_account, 9001, 100, filled=D('70'), remaining=D('30')))
    result = await _exit(trader, 80)
    assert result.is_success(), result.error
    assert _sent(trader) == [('MKT', 'SELL', 70.0)]


@pytest.mark.asyncio
async def test_a_just_placed_order_with_no_status_yet_reserves_its_whole_quantity(make):
    trader = make()
    _report(trader, _working(trader.ib_account, 9001, 100, status='PendingSubmit', filled=None, remaining=None))
    _assert_deferred(trader, await _exit(trader, 100), 9001)


@pytest.mark.asyncio
@pytest.mark.parametrize('field, bad', [
    ('filled', UNSET), ('remaining', UNSET), ('filled', float('nan')), ('remaining', float('inf')),
    ('filled', D('-1')), ('remaining', 'x'), ('total', None)])
async def test_an_unreadable_competing_order_makes_the_exit_unknown_not_placed(make, field, bad):
    """One order in the book cannot be read. The answer is UNKNOWN: nothing is
    sent and nothing is cancelled. (With the sentinel read as a fill, that
    order would reserve nothing and the exit would go out beside it.)"""
    trader = make()
    odd = _working(trader.ib_account, 9002, 100)
    if field == 'total':
        odd.order.totalQuantity = bad
    else:
        setattr(odd.orderStatus, field, bad)
    _report(trader, _working(trader.ib_account, 9001, 10), odd)
    result = await _exit(trader, 30)
    assert not result.is_success() and result.error == UNREADABLE
    assert trader.placed == []
    trader.client.ib.cancelOrder.assert_not_called()


# ---------------------------------------------------------------------------
# 3. Generated books at the real sink
# ---------------------------------------------------------------------------

_EIGHTHS = st.integers(min_value=1, max_value=1600).map(lambda n: Fraction(n, 8))      # 0.125 .. 200
_OWNERS_BY_EXIT = {
    'global': ['orb_googl', 'orb_pltr|mmr:reserved', 'vwap_reclaim'],
    'orb_x': ['', 'global|mmr:close-1', 'proposal', 'manual', 'orb_googl'],
}


@st.composite
def _competing_order(draw):
    total = draw(_EIGHTHS)
    shape = draw(st.sampled_from(['resting', 'unreported', 'partly-filled', 'raised-at-broker', 'pending-zero']))
    if shape == 'resting':
        filled, remaining = Fraction(0), total
    elif shape == 'unreported':
        filled, remaining = None, None
    elif shape == 'partly-filled':
        filled = Fraction(draw(st.integers(min_value=0, max_value=int(total * 8))), 8)
        remaining = total - filled
    elif shape == 'raised-at-broker':
        filled = Fraction(0)
        remaining = total + draw(_EIGHTHS)
    else:                               # native PendingSubmit: remaining 0 despite its send
        filled, remaining = Fraction(0), Fraction(0)
    group = draw(st.sampled_from(['', 'g1', 'g1', 'g2']))
    oca_type = draw(st.sampled_from([0, 1, 1, 2, 3]))
    status = draw(st.sampled_from(['Submitted', 'PreSubmitted', 'PendingSubmit', 'PendingCancel']))
    return dict(total=total, filled=filled, remaining=remaining, group=group, oca_type=oca_type,
                status=status, shape=shape)


def _reserved_by(order):
    """The documented rule for one order, in exact arithmetic."""
    filled = order['filled'] or Fraction(0)
    remaining = order['remaining'] or Fraction(0)
    return max(Fraction(0), order['total'] - filled, remaining)


def _reserved_by_book(book):
    """The documented rule for a book, in exact arithmetic and with no shared
    code: independents add up, a blocking group counts its largest member."""
    blocking, total = {}, Fraction(0)
    for order in book:
        if order['group'] and order['oca_type'] in (1, 2):
            blocking.setdefault(order['group'], []).append(_reserved_by(order))
        else:
            total += _reserved_by(order)
    return total + sum(max(members) for members in blocking.values())


def _as_decimal(value):
    return None if value is None else Decimal(value.numerator) / Decimal(value.denominator)


@settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(book=st.lists(_competing_order(), min_size=0, max_size=6),
       # The position is drawn RELATIVE to what the book reserves, so that the
       # three outcomes (fits, clamped, deferred) are all common and the exact
       # boundary (slack 0, requested == slack) is hit.
       slack=st.one_of(st.integers(min_value=-200, max_value=0), st.integers(min_value=1, max_value=1600),
                       st.integers(min_value=1, max_value=1600)).map(lambda n: Fraction(n, 8)),
       requested=_EIGHTHS, short=st.booleans(), exit_owner=st.sampled_from(sorted(_OWNERS_BY_EXIT)),
       data=st.data())
def test_generated_books_reserve_what_the_documented_rule_says(book, slack, requested, short, exit_owner, data):
    """For ALL books of other owners' working orders — several at once,
    grouped or not, part-filled, unreported, raised at the broker — on a long
    or a short position: the exit that reaches the broker is exactly the
    requested quantity when it fits beside what the rule reserves, the
    unreserved remainder when it does not, and nothing at all when the book
    already reserves the position. Nothing is ever cancelled. Orders on the
    other side, another instrument, another account, or already ended, reserve
    nothing."""
    action = 'BUY' if short else 'SELL'
    other_side = 'SELL' if short else 'BUY'
    owners = [data.draw(st.sampled_from(_OWNERS_BY_EXIT[exit_owner])) for _ in book]
    noise = data.draw(st.lists(st.sampled_from(['other-side', 'other-instrument', 'other-account', 'ended']),
                               max_size=3))
    reserved = _reserved_by_book(book)
    held = max(Fraction(1, 8), reserved + slack)
    event(f'competing orders: {min(len(book), 3)}{"+" if len(book) > 3 else ""}')
    event(f'blocking group with 2+ members: '
          f'{any(sum(1 for o in book if o["group"] == g and o["oca_type"] in (1, 2)) > 1 for g in ("g1", "g2"))}')
    event(f'short position: {short}')

    async def run(directory):
        trader = _coordinated_trader(pathlib.Path(directory), held=float(-held if short else held))
        try:
            trades = [
                _working(trader.ib_account, 9001 + i, _as_decimal(order['total']), action=action,
                         status=order['status'], owner=owner, oca_group=order['group'],
                         oca_type=order['oca_type'], filled=_as_decimal(order['filled']),
                         remaining=_as_decimal(order['remaining']))
                for i, (order, owner) in enumerate(zip(book, owners))]
            for i, kind in enumerate(noise):
                order_id = 9101 + i
                if kind == 'other-side':
                    trades.append(_working(trader.ib_account, order_id, 500, action=other_side))
                elif kind == 'other-instrument':
                    trades.append(_working(trader.ib_account, order_id, 500, action=action,
                                           contract=OTHER_INSTRUMENT))
                elif kind == 'other-account':
                    trades.append(_working('DU_SOMEONE_ELSE', order_id, 500, action=action))
                else:
                    trades.append(_working(trader.ib_account, order_id, 500, action=action,
                                           status=('Cancelled', 'Filled', 'Inactive', 'ApiCancelled')[i % 4]))
            _report(trader, *trades)
            statuses = [t.orderStatus.status for t in trades]
            order = new_market_order(action, float(requested), account=trader.ib_account, tif='DAY',
                                     orderRef=exit_owner)
            observable = await trader.executioner.subscribe_place_order_direct(mint_approved_order(
                _stock(), order, is_exit=True, exit_reason=ExitReason.POSITION_CLASSIFIED))
            errors = []
            observable.subscribe(on_next=lambda _trade: None, on_error=errors.append)
            assert trader.client.ib.cancelOrder.call_count == 0, 'another owner\'s order was sent a cancel'
            assert [t.orderStatus.status for t in trades] == statuses
            return [float(t.order.totalQuantity) for t in trader.placed], [str(e) for e in errors]
        finally:
            _close_harness(trader)

    with tempfile.TemporaryDirectory(prefix='wp01-capacity-') as directory:
        sent, errors = asyncio.run(run(directory))

    if not book:
        # Nothing competes: placed as requested. Bounding an exit to the
        # position is the splitter's job, not the coordinator's (property 1 of
        # tests/invariants/test_reduction_coordination.py).
        event('outcome: nothing competes')
        assert (sent, errors) == ([float(requested)], [])
    elif reserved + requested <= held:
        event('outcome: fits beside the book')
        assert (sent, errors) == ([float(requested)], []), f'{float(reserved)} reserved of {float(held)}'
    elif held - reserved <= 0:
        event('outcome: deferred, the book reserves the position')
        assert sent == [] and len(errors) == 1 and errors[0].startswith('DEFERRED: '), (sent, errors)
    else:
        event('outcome: clamped to the unreserved remainder')
        assert (sent, errors) == ([float(held - reserved)], []), f'{float(reserved)} reserved of {float(held)}'


# ---------------------------------------------------------------------------
# 4. An unconfirmed earlier send: Trader._reserved_quantity
# ---------------------------------------------------------------------------

KEY = ('intent-1', 7, 41)
QUANTITY_UNAVAILABLE = 'UNKNOWN: competing order quantity is unavailable'
FILL_UNREADABLE = 'UNKNOWN: competing cumulative fill quantity is unreadable'


def _verdict(quantity, observation=None):
    return dict(physical_key=KEY, reference='intent-1', observation=observation, conid=100, side='SELL',
                quantity=quantity, settle=False, settle_reason=None, scope_error=None)


def _reserved_quantity(verdict, visible=None):
    return Trader._reserved_quantity(object.__new__(Trader), verdict, visible or {})


@pytest.mark.parametrize('quantity', [None, 'x', '40', True, False, float('nan'), float('inf'), float('-inf'),
                                      0, 0.0, -5, -0.125, UNSET, Decimal('40'), [40]])
def test_a_claim_whose_quantity_cannot_be_read_is_unknown(quantity):
    """Never zero capacity and never the garbage itself — with or without a broker row."""
    for observation in (None, dict(status='Submitted', filled=0.0), dict(status='Unknown')):
        with pytest.raises(RuntimeError) as unknown:
            _reserved_quantity(_verdict(quantity, observation))
        assert str(unknown.value) == QUANTITY_UNAVAILABLE


@pytest.mark.parametrize('filled', [None, 'x', True, float('nan'), float('inf'), -1, -0.125, UNSET,
                                    Decimal('10'), float('-inf')])
@pytest.mark.parametrize('status', ['Submitted', 'PreSubmitted', 'PendingCancel', 'Cancelled', 'Filled'])
def test_a_matched_claim_whose_fill_cannot_be_read_is_unknown(status, filled):
    with pytest.raises(RuntimeError) as unknown:
        _reserved_quantity(_verdict(100.0, dict(status=status, filled=filled)))
    assert str(unknown.value) == FILL_UNREADABLE
    with pytest.raises(RuntimeError) as unknown:
        _reserved_quantity(_verdict(100.0, dict(status=status)))            # no 'filled' at all
    assert str(unknown.value) == FILL_UNREADABLE


@pytest.mark.parametrize('quantity, observation, visible, reserved', [
    (100.0, None, {}, 100.0),                                               # never seen: the whole send
    (100, None, {KEY: 60.0}, 100.0),                                        # ... whatever is visible
    (100.0, dict(status='Unknown', filled='garbage'), {KEY: 60.0}, 100.0),  # status Unknown says nothing
    (100.0, dict(status='Submitted', filled=0.0), {}, 100.0),               # matched, not visible, unfilled
    (100.0, dict(status='Submitted', filled=40.0), {}, 60.0),               # confirmed fills come off
    (100.0, dict(status='Submitted', filled=40), {KEY: 60.0}, 0.0),         # ... and so does the visible rest
    (100.0, dict(status='Submitted', filled=0.0), {KEY: 100.0}, 0.0),       # a working order is not counted twice
    (100.0, dict(status='Submitted', filled=25.5), {KEY: 30.25}, 44.25),
    (100.0, dict(status='Submitted', filled=40.0), {('intent-2', 7, 42): 60.0}, 60.0),   # another order's rest
    (100.0, dict(status='PendingCancel', filled=100.0), {}, 0.0),
    (100.0, dict(status='Submitted', filled=130.0), {KEY: 10.0}, 0.0),      # never negative
    (0.125, dict(status='Submitted', filled=0.0), {}, 0.125),
])
def test_a_claim_reserves_its_quantity_less_confirmed_fills_and_its_visible_remainder(
        quantity, observation, visible, reserved):
    value = _reserved_quantity(_verdict(quantity, observation), visible)
    assert type(value) is float and value == reserved


@pytest.mark.asyncio
@pytest.mark.parametrize('requested, sent', [(50, 50.0), (80, 50.0)],
                         ids=['fits-beside-the-claim', 'clamped-around-the-claim'])
async def test_an_unseen_part_filled_send_reserves_only_its_unfilled_remainder(make, requested, sent):
    """Through the real reservation reader. A strategy's stop for 100 filled 40
    and then dropped out of the session's order list (a reconnect) while the
    tracker's last word is still 'working': 60 can execute, not 100. On the 110
    left, another owner's close of 50 fits beside it and goes out whole; the
    ledger counting the 40 that already filled would have cut it to 10. A
    close of 80 does not fit and is cut to the 50 the claim leaves: the claim
    is not only computed, it reaches the coordinator (with the claim dropped
    from the reservation, all 80 would go out beside the unseen 60)."""
    trader = make(held=150)
    stop = await trader.place_standalone_order(_stock(), 'SELL', 100, 'STP', aux_price=8,
                                               order_ref='orb_x', client_intent_id='stop-1')
    assert stop.is_success(), stop.error
    (working,) = trader.placed
    assert await trader.unobserved_reduction_quantity(_stock(), 'SELL') == 0.0     # visible: not counted twice
    working.orderStatus.filled, working.orderStatus.remaining = Decimal(40), Decimal(60)
    working.orderStatus.avgFillPrice = 8.0
    trader.order_tracker.on_trade(working)
    trader.inventory = 110
    assert await trader.unobserved_reduction_quantity(_stock(), 'SELL') == 0.0
    trader.client.ib.openTrades = lambda: []            # the new session does not list the order
    trader._submitted_trades = []
    assert await trader.unobserved_reduction_quantity(_stock(), 'SELL') == 60.0
    assert trader._unobserved_reservation_detail == [
        dict(intent_id='stop-1', client_id=7, order_id=working.order.orderId, quantity=60.0)]
    result = await _exit(trader, requested, owner='global', intent='close-beside-the-claim')
    assert result.is_success(), result.error
    assert _sent(trader)[-1] == ('MKT', 'SELL', sent)
    trader.client.ib.cancelOrder.assert_not_called()
