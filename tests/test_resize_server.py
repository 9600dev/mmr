"""What the server-coordinated resize sends, through the real RPC handler.

``Trader.resize_position`` is an RPC. It mints its order EXIT-CLASS from its
own arithmetic - no risk gate, no trading filter, no approval, no approver
tier - so the few lines that decide what it may send are the only thing
between a caller's ``target_quantity`` and an ungated order:

    resize(held +100, target -50)   without them:  SELL 150   (a short, ungated)
    resize(held +100, target 150)   without them:  SELL  50   (a "grow" that sells)
    resize(held +100, target  60)   reading another account's 1,000 shares
                                    as its own:    SELL 1,040

Before this file the suite called ``resize_position`` four times: three
positions with a protective stop (deferred) and one long trimmed from 100 to
60. The refusals, a short, a target equal to the position and a row of another
account were executed by no test.

Everything here runs the real ``TraderServiceApi`` -> ``Trader`` (durable
intent journal) -> chokepoint -> fake broker. The fake's position records
always include a large position of ANOTHER account in the same instrument,
and the account is CAD-based with a four-price quote, so nothing here is a
unit fixture. The expected answers are written out in the tests, never
computed by the code under test.
"""

import asyncio
import math
import tempfile
from decimal import Decimal
from unittest.mock import AsyncMock

import numpy as np
import pytest
from hypothesis import HealthCheck, event, example, given, settings, strategies as st
from ib_async import Order, OrderStatus, Position, Stock, Trade

from gate_money_fixtures import (
    OTHER_ACCOUNT, close_trader, money_trader, option, second_stock, sent, stock, submissions,
)
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskLimits

NAN = float('nan')
INF = float('inf')


@pytest.fixture
def resize_on(tmp_path):
    """``resize(held, target)`` on a fresh server; returns (result, trader)."""
    made = []

    async def run(held, target, *, contract=None, prepare=None, intent='resize-under-test'):
        trader = money_trader(tmp_path / f'case{len(made)}', positions=[(stock(), held)])
        made.append(trader)
        if prepare is not None:
            await prepare(trader)
        before = len(trader.placed)
        result = await TraderServiceApi(trader).resize_position(
            stock() if contract is None else contract, target, client_intent_id=intent)
        trader.new_orders = trader.placed[before:]
        return result, trader

    yield run
    for trader in made:
        close_trader(trader)


def _new(trader):
    return [(t.order.action, float(t.order.totalQuantity), t.order.orderType)
            for t in trader.new_orders]


# ---------------------------------------------------------------------------
# What a resize sends
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'target', 'order'), [
    (100, 60, ('SELL', 40.0, 'MKT')),          # the one case the suite had
    (100, 1, ('SELL', 99.0, 'MKT')),
    (100, 0, ('SELL', 100.0, 'MKT')),          # down to flat is a reduction
    (-100, -60, ('BUY', 40.0, 'MKT')),         # a short is trimmed by BUYING
    (-100, -1, ('BUY', 99.0, 'MKT')),
    (-100, 0, ('BUY', 100.0, 'MKT')),
    (7, 2.5, ('SELL', 4.5, 'MKT')),
    (-7, -2.5, ('BUY', 4.5, 'MKT')),
])
async def test_a_smaller_target_on_the_same_side_is_trimmed_with_one_market_order(
        resize_on, held, target, order):
    result, trader = await resize_on(held, target)
    assert result.is_success(), result.error
    assert _new(trader) == [order]
    trim, = trader.new_orders
    assert result.obj == {'status': 'SUBMITTED', 'order_ids': [trim.order.orderId],
                          'target_quantity': target, 'protection': 'NO_EXISTING_PROTECTION'}
    # the pinned account, a plain order, and the position after it is the target
    assert trim.order.account == trader.ib_account
    assert not trim.order.ocaGroup and not trim.order.parentId
    signed = -order[1] if order[0] == 'SELL' else order[1]
    assert held + signed == target


@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'target'), [
    (100, 150),        # grow a long
    (100, 100.5),      # grow it by half a share
    (100, -50),        # through zero
    (100, -100),       # to the mirror position
    (100, -0.5),
    (-100, -150),      # grow a short
    (-100, 50),        # through zero from the short side
    (-100, 100),
    (0, 5),            # open from flat
    (0, -5),
    (100, 1e12),
    (100, -1e12),      # the skeptics' SELL 1,000,000,000,100
])
async def test_a_target_that_grows_or_crosses_zero_is_deferred_and_sends_nothing(
        resize_on, held, target):
    result, trader = await resize_on(held, target)
    assert not result.is_success()
    assert result.error == ('DEFERRED: coordinated resize supports reductions; '
                            'use a reviewed proposal to grow')
    assert trader.placed == []
    assert submissions(trader) == []
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('held', [100, -100, 0, 2.5])
async def test_a_target_equal_to_the_position_is_unchanged_and_sends_nothing(resize_on, held):
    result, trader = await resize_on(held, held)
    assert result.is_success(), result.error
    assert result.obj == {'status': 'UNCHANGED', 'order_ids': []}
    assert trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('target', [NAN, INF, -INF])
async def test_a_target_that_is_not_a_number_is_refused_before_the_broker_is_asked(
        resize_on, target):
    result, trader = await resize_on(100, target)
    assert not result.is_success()
    assert result.error == 'resize requires finite target and exact conId'
    assert trader.placed == []
    # Refused on its own terms: the open-orders and positions requests (which
    # run under the account-wide order lock) were never made.
    assert trader.client.ib.reqOpenOrdersAsync.await_count == 0
    assert trader.client.ib.reqPositionsAsync.await_count == 0


@pytest.mark.asyncio
@pytest.mark.parametrize('target', [50, 0, 100])
async def test_a_contract_without_an_exact_conid_is_refused_before_the_broker_is_asked(
        resize_on, target):
    nameless = Stock('AUDIT', 'SMART', 'USD')          # conId 0: "whatever AUDIT is"
    result, trader = await resize_on(100, target, contract=nameless)
    assert not result.is_success()
    assert result.error == 'resize requires finite target and exact conId'
    assert trader.placed == []
    assert trader.client.ib.reqPositionsAsync.await_count == 0


# ---------------------------------------------------------------------------
# Which position is being resized
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_only_the_pinned_accounts_shares_are_resized(resize_on):
    """The broker read behind a resize returns every account's rows. The other
    account holds 5,000,000 of the same instrument: counted in, the trim to 60
    would be SELL 5,000,040 against a 100-share holding."""
    result, trader = await resize_on(100, 60)
    assert [(p.account, float(p.position)) for p in trader.rows
            if p.contract.conId == 100] == [(trader.ib_account, 100.0), (OTHER_ACCOUNT, 5_000_000.0)]
    assert result.is_success(), result.error
    assert _new(trader) == [('SELL', 40.0, 'MKT')]


@pytest.mark.asyncio
async def test_a_position_only_another_account_holds_is_not_ours_to_resize(resize_on):
    """Flat in the pinned account, 5,000,000 in another: a target of 60 is a
    grow from zero, not a trim of someone else's shares."""
    result, trader = await resize_on(0, 60)
    assert not result.is_success() and result.error.startswith('DEFERRED')
    assert trader.placed == []


@pytest.mark.asyncio
async def test_rows_of_one_instrument_are_summed_and_other_instruments_ignored(resize_on):
    async def two_lots_and_a_bystander(trader):
        trader.rows.append(Position(trader.ib_account, stock(), 20.0, 11.0))         # second lot
        trader.rows.append(Position(trader.ib_account, second_stock(), 900.0, 3.0))  # another name

    result, trader = await resize_on(100, 90, prepare=two_lots_and_a_bystander)
    assert result.is_success(), result.error
    assert _new(trader) == [('SELL', 30.0, 'MKT')]                # 100 + 20 held, down to 90
    assert trader.new_orders[0].contract.conId == 100


def _same_ticker_elsewhere():
    """Two more instruments that are ALSO called 'AUDIT': an option on the
    stock (conId 200) and a second listing of it on another exchange (conId
    150). An instrument is its conId; a ticker is only a name."""
    return option(), Stock('AUDIT', 'ASX', 'AUD', conId=150)


@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'target', 'order'), [
    (100, 60, ('SELL', 40.0, 'MKT')),
    (-100, -60, ('BUY', 40.0, 'MKT')),
])
async def test_another_instrument_with_the_same_ticker_is_not_this_position(
        resize_on, held, target, order):
    """The pinned account holds 1,000 contracts of an option on the stock and
    is short 300 of a second listing. Told apart by ticker instead of conId
    they are 700 more "shares": the trim of 100 to 60 becomes SELL 740 - minted
    exit-class, against a 100-share holding."""
    async def an_option_and_a_second_listing(trader):
        contracts, listing = _same_ticker_elsewhere()
        assert contracts.symbol == listing.symbol == stock().symbol
        assert len({contracts.conId, listing.conId, stock().conId}) == 3
        trader.rows.append(Position(trader.ib_account, contracts, 1000.0, 5.0))
        trader.rows.append(Position(trader.ib_account, listing, -300.0, 14.0))

    result, trader = await resize_on(held, target, prepare=an_option_and_a_second_listing)
    assert result.is_success(), result.error
    assert _new(trader) == [order]
    assert trader.new_orders[0].contract.conId == 100


@pytest.mark.asyncio
@pytest.mark.parametrize('target', [60, 0, 1000, -60])
async def test_a_holding_in_another_instrument_of_the_same_ticker_is_not_ours_to_resize(
        resize_on, target):
    """Flat in the stock, long 1,000 contracts of its option: a target for the
    STOCK is a grow from zero (or nothing to do), never a trim of the option."""
    async def only_the_option(trader):
        trader.rows.append(Position(trader.ib_account, option(), 1000.0, 5.0))

    result, trader = await resize_on(0, target, prepare=only_the_option)
    if target == 0:
        assert result.is_success() and result.obj == {'status': 'UNCHANGED', 'order_ids': []}
    else:
        assert not result.is_success() and result.error.startswith('DEFERRED')
    assert trader.placed == []


@pytest.mark.asyncio
async def test_a_broker_position_delivered_as_a_decimal_is_read_as_a_number(resize_on):
    """ib_async 3 delivers ``Position.position`` as a Decimal."""
    async def as_delivered(trader):
        trader.rows[0] = Position(trader.ib_account, stock(), Decimal('100'), Decimal('10'))

    result, trader = await resize_on(100, 60, prepare=as_delivered)
    assert result.is_success(), result.error
    assert _new(trader) == [('SELL', 40.0, 'MKT')]


@pytest.mark.asyncio
@pytest.mark.parametrize('reported', [NAN, INF, -INF])
async def test_a_position_the_broker_reports_as_not_a_number_is_deferred(resize_on, reported):
    async def unbelievable(trader):
        trader.rows[0] = Position(trader.ib_account, stock(), reported, 10.0)

    result, trader = await resize_on(100, 60, prepare=unbelievable)
    assert not result.is_success()
    assert result.error == 'DEFERRED: broker position is not finite'
    assert trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('request_name', ['reqOpenOrdersAsync', 'reqPositionsAsync'])
async def test_broker_state_that_cannot_be_read_defers_the_resize(resize_on, request_name):
    async def unreadable(trader):
        setattr(trader.client.ib, request_name,
                AsyncMock(side_effect=ConnectionError('socket closed')))

    result, trader = await resize_on(100, 60, prepare=unreadable)
    assert not result.is_success()
    assert result.error == 'DEFERRED: complete broker state unavailable: socket closed'
    assert trader.placed == []


# ---------------------------------------------------------------------------
# Working orders beside the position
# ---------------------------------------------------------------------------

def _working(trader, contract, action, quantity, account=None, status='Submitted', order_id=900):
    order = Order(orderId=order_id, clientId=7, action=action, totalQuantity=quantity,
                  orderType='STP', auxPrice=8.0, account=account or trader.ib_account, tif='GTC')
    trade = Trade(contract, order, OrderStatus(orderId=order_id, status=status,
                                               filled=Decimal(0), remaining=Decimal(quantity)))
    trader.placed.append(trade)
    return trade


@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'side', 'target'), [(100, 'SELL', 60), (-100, 'BUY', -60)])
async def test_working_exits_on_the_reducing_side_defer_the_resize_untouched(
        resize_on, held, side, target):
    async def two_stops(trader):
        _working(trader, stock(), side, 50, order_id=901)
        _working(trader, stock(), side, 50, order_id=902)

    result, trader = await resize_on(held, target, prepare=two_stops)
    assert not result.is_success()
    assert result.error.startswith(f'DEFERRED: 2 working {side} order(s) protect this position')
    assert trader.new_orders == []
    trader.client.ib.cancelOrder.assert_not_called()
    assert [t.orderStatus.status for t in trader.placed] == ['Submitted', 'Submitted']


# Which statuses mean "still working". A protective stop RESTS at IB as
# PreSubmitted, an exit sent a moment ago is PendingSubmit, one being cancelled
# is PendingCancel until the broker answers, and a dropped socket leaves every
# live order Disconnected: none of these has ended, and a trim sent beside any
# of them is sent beside a working exit (the chokepoint's coordinator would
# then cancel that exit to make room). Written out here, not read from the
# code under test - and held against the broker library's own lists, so that a
# status it adds is noticed.
NOT_ENDED = ['PendingSubmit', 'PreSubmitted', 'Submitted', 'ApiPending', 'ApiUpdate', 'PendingCancel',
             'ValidationError', 'Disconnected']
ENDED = ['Cancelled', 'ApiCancelled', 'Filled', 'Inactive']


def test_the_statuses_listed_here_are_the_ones_the_broker_library_knows():
    assert sorted(NOT_ENDED) == sorted(OrderStatus.ActiveStates | OrderStatus.UncertainStates)
    assert sorted(ENDED) == sorted(OrderStatus.DoneStates)


@pytest.mark.asyncio
@pytest.mark.parametrize('status', [*NOT_ENDED, ''])          # '' = not reported on yet
@pytest.mark.parametrize(('held', 'side', 'target'), [(100, 'SELL', 60), (-100, 'BUY', -60)])
async def test_an_exit_of_ours_in_any_status_that_has_not_ended_defers_the_resize(
        resize_on, held, side, target, status):
    async def one_exit(trader):
        _working(trader, stock(), side, 100, status=status, order_id=901)

    result, trader = await resize_on(held, target, prepare=one_exit)
    assert not result.is_success()
    assert result.error.startswith(f'DEFERRED: 1 working {side} order(s) protect this position')
    assert trader.new_orders == [], f'a trim was sent beside an exit that is {status or "unreported"}'
    trader.client.ib.cancelOrder.assert_not_called()
    assert [t.orderStatus.status for t in trader.placed] == [status]


@pytest.mark.asyncio
@pytest.mark.parametrize('status', ENDED)
@pytest.mark.parametrize(('held', 'side', 'target', 'order'), [
    (100, 'SELL', 60, ('SELL', 40.0, 'MKT')), (-100, 'BUY', -60, ('BUY', 40.0, 'MKT'))])
async def test_an_exit_of_ours_that_has_ended_does_not_defer_the_resize(
        resize_on, held, side, target, order, status):
    """The other half: an order that is over is not protection, whichever side
    the position is on. (Still in the open-orders answer: one that ended a
    moment ago can be.)"""
    async def one_ended_exit(trader):
        _working(trader, stock(), side, 100, status=status, order_id=901)
        trader.client.ib.reqOpenOrdersAsync = AsyncMock(return_value=list(trader.placed))

    result, trader = await resize_on(held, target, prepare=one_ended_exit)
    assert result.is_success(), result.error
    assert _new(trader) == [order]
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize('bystander', [
    dict(action='BUY'),                              # the other side: an add, not an exit
    dict(action='SELL', account=OTHER_ACCOUNT),      # another account's stop
    dict(action='SELL', contract='other'),           # a stop on another instrument
    dict(action='SELL', contract='option'),          # ... on an option with the same ticker
    dict(action='SELL', contract='listing'),         # ... on another listing with the same ticker
    dict(action='SELL', status='Cancelled'),         # no longer working
    dict(action='SELL', status='Filled'),
    dict(action='SELL', status='ApiCancelled'),
    dict(action='SELL', status='Inactive'),          # rejected by the broker: it has ended too
])
async def test_orders_that_do_not_protect_this_position_do_not_defer_its_trim(resize_on, bystander):
    async def one_bystander(trader):
        contract = {'other': second_stock(), 'option': _same_ticker_elsewhere()[0],
                    'listing': _same_ticker_elsewhere()[1]}.get(bystander.get('contract'), stock())
        _working(trader, contract, bystander['action'], 100,
                 account=bystander.get('account'), status=bystander.get('status', 'Submitted'))
        # The answer to the open-orders request, whatever its status: an order
        # that ended a moment ago can still be in it.
        trader.client.ib.reqOpenOrdersAsync = AsyncMock(return_value=list(trader.placed))

    result, trader = await resize_on(100, 60, prepare=one_bystander)
    assert result.is_success(), result.error
    assert _new(trader) == [('SELL', 40.0, 'MKT')]
    trader.client.ib.cancelOrder.assert_not_called()


# ---------------------------------------------------------------------------
# The trim is an exit: nothing that gates an opening may refuse it
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_trim_is_recorded_as_an_exit_and_is_not_subject_to_the_gates(tmp_path):
    """NetLiquidation 1 and an unreachable risk gate: every opening order is
    refused on this server. The trim still goes out, stamped exit-class."""
    trader = money_trader(tmp_path, positions=[(stock(), 100)], net_liquidation=1.0,
                          limits=RiskLimits(max_open_orders=0, max_signals_per_hour=0))
    try:
        opening = await TraderServiceApi(trader).place_order_simple(
            second_stock(), 'BUY', None, 1, None, market_order=True)
        assert not opening.is_success() and trader.placed == []       # the gates are closed

        result = await TraderServiceApi(trader).resize_position(stock(), 60, client_intent_id='trim')
        assert result.is_success(), result.error
        assert sent(trader) == [('SELL', 40.0)]
        record, = submissions(trader)
        assert record.metadata['exit_class'] is True
        assert record.event_type == EventType.ORDER_SUBMITTED

        trader.risk_gate = None                                        # no gate at all
        again = await TraderServiceApi(trader).resize_position(stock(), 50, client_intent_id='trim-2')
        assert not again.is_success() and again.error.startswith('DEFERRED: 1 working SELL')
    finally:
        close_trader(trader)


@pytest.mark.asyncio
async def test_the_same_resize_intent_never_sends_twice(resize_on):
    result, trader = await resize_on(100, 60, intent='one-trim')
    assert result.is_success()
    repeat = await TraderServiceApi(trader).resize_position(stock(), 60, client_intent_id='one-trim')
    assert not repeat.is_success() and 'UNKNOWN' in repeat.error
    assert sent(trader) == [('SELL', 40.0)]


# ---------------------------------------------------------------------------
# A target that arrives as a numpy number
# ---------------------------------------------------------------------------
#
# The SDK and the CLI send the target as a Python number. The RPC does not
# insist on one: a numpy scalar crosses the wire as it was sent (the restricted
# unpickler admits numpy scalars) and reaches the resize arithmetic unchanged.
# Beside a position the server read itself - a Python float - that arithmetic
# is done in doubles for every numpy target but one kind (the next section),
# and the answers below are the right ones.

@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'target', 'order'), [
    (100, np.float64(60.0), ('SELL', 40.0, 'MKT')),        # a numpy float64 IS a Python float
    (-100, np.float64(-60.0), ('BUY', 40.0, 'MKT')),
    (100, np.float64(0.0), ('SELL', 100.0, 'MKT')),
])
async def test_a_numpy_float_target_inside_the_position_is_trimmed_like_any_other(resize_on, held, target, order):
    result, trader = await resize_on(held, target)
    assert result.is_success(), result.error
    assert _new(trader) == [order]


@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'target'), [
    (100, np.int16(300)),            # grow a long
    (100, np.int8(-50)),             # through zero
    (100, np.int8(-128)),            # ... as far as an int8 goes
    (100, np.float32(100.5)),
    (100, np.uint64(2 ** 64 - 1)),
    (-100, np.int16(-300)),          # grow a short
    (-100, np.int8(50)),             # through zero from the short side
    (0, np.int16(5)),                # open from flat
    (0, np.int8(-5)),
    (0, np.int8(-127)),              # one above the least an int8 can hold
    (0, np.float64(-128.0)),
])
async def test_a_numpy_target_that_grows_or_crosses_zero_is_deferred_like_any_other(resize_on, held, target):
    result, trader = await resize_on(held, target)
    assert not result.is_success()
    assert result.error == ('DEFERRED: coordinated resize supports reductions; '
                            'use a reviewed proposal to grow')
    assert trader.placed == [] and submissions(trader) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('target', [np.float64('nan'), np.float32('inf'), np.float64('-inf')])
async def test_a_numpy_target_that_is_not_a_number_is_refused_like_any_other(resize_on, target):
    result, trader = await resize_on(100, target)
    assert not result.is_success()
    assert result.error == 'resize requires finite target and exact conId'
    assert trader.placed == []
    assert trader.client.ib.reqPositionsAsync.await_count == 0


# ---------------------------------------------------------------------------
# BUG-186: a trim that went out is answered SUBMITTED, whatever kind of
# number its target was
# ---------------------------------------------------------------------------
#
# The resize echoed the caller's target into its reply as it arrived, and the
# durable intent journal wrote the reply as JSON with no fallback. A target
# that is a numpy integer or a 32-bit float is neither a Python int nor a
# Python float (a numpy float64 is one):
#
#     held 100, target np.int16(60)   SELL 40 sent once - and then
#         'UNKNOWN: intent ...: Object of type int16 is not JSON serializable',
#         journal UNKNOWN, for an order that is working.
#
# Nothing was sent twice and nothing withheld; the reply and the record were
# wrong. The reply now carries the target as a plain float and the journal's
# write of an outcome cannot fail on a number (tests/test_server_order_journal
# _outcome.py). The target is NOT converted before the request's checksum: the
# same request sent again is still the same request.

NUMPY_TRIMS = [
    (100, np.int16(60), ('SELL', 40.0, 'MKT')),
    (100, np.float32(60.0), ('SELL', 40.0, 'MKT')),
    (-100, np.int8(-60), ('BUY', 40.0, 'MKT')),
]
TRIMS_THAT_WERE_ALWAYS_ANSWERED = [                 # the controls
    (100, np.float64(60.0), ('SELL', 40.0, 'MKT')),
    (100, 60, ('SELL', 40.0, 'MKT')),
    (100, 60.0, ('SELL', 40.0, 'MKT')),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'target', 'order'), NUMPY_TRIMS + TRIMS_THAT_WERE_ALWAYS_ANSWERED)
async def test_a_trim_that_went_out_is_answered_submitted_whatever_kind_of_number_the_target_was(
        resize_on, held, target, order):
    result, trader = await resize_on(held, target, intent='the-trim')
    assert _new(trader) == [order]                                   # sent once, as before
    trim, = trader.new_orders
    assert result.is_success(), result.error
    assert result.obj == {'status': 'SUBMITTED', 'order_ids': [trim.order.orderId],
                          'target_quantity': float(target), 'protection': 'NO_EXISTING_PROTECTION'}
    assert result.client_intent_id == 'the-trim'

    record = trader.server_order_journal().get('the-trim')
    assert record['status'] == 'SUBMITTED' and record['error'] == ''
    assert [leg['orderId'] for leg in record['orders']] == [trim.order.orderId]
    assert record['outcome'] == {'status': 'SUBMITTED', 'order_ids': [trim.order.orderId],
                                 'target_quantity': float(target), 'protection': 'NO_EXISTING_PROTECTION'}

    # the same request again: the same checksum, so it is the claimed intent and sends nothing
    repeat = await TraderServiceApi(trader).resize_position(stock(), target, client_intent_id='the-trim')
    assert not repeat.is_success() and 'already claimed' in repeat.error
    assert 'different account or payload' not in repeat.error
    assert len(trader.placed) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'target', 'order'), NUMPY_TRIMS + TRIMS_THAT_WERE_ALWAYS_ANSWERED)
async def test_the_reply_of_a_trim_states_its_target_as_a_plain_float(resize_on, held, target, order):
    """The reply crosses the RPC boundary and is written into the journal: the
    target in it is a Python float, not the object the caller sent."""
    result, trader = await resize_on(held, target)
    assert result.is_success(), result.error
    assert type(result.obj['target_quantity']) is float
    assert result.obj['target_quantity'] == float(target)
    assert type(result.obj['order_ids'][0]) is int


@pytest.mark.asyncio
async def test_the_target_is_not_converted_before_the_requests_checksum(resize_on):
    """An intent id is one request. A numpy int16 60 and a Python 60 are two
    spellings the checksum tells apart today, and it still does: converting
    the target before the checksum would make a request journaled by an
    older build "a different request" when it is sent again."""
    result, trader = await resize_on(100, np.int16(60), intent='the-trim')
    assert result.is_success(), result.error
    other_spelling = await TraderServiceApi(trader).resize_position(stock(), 60, client_intent_id='the-trim')
    assert not other_spelling.is_success() and 'different account or payload' in other_spelling.error
    assert len(trader.placed) == 1


# ---------------------------------------------------------------------------
# WP03-F2: a target that is a numpy integer at the least its type can hold
# ---------------------------------------------------------------------------
#
# The one kind of numpy target for which the answer was NOT right, until the
# trim rule was stated as two comparisons (the owner's decision 63,
# 2026-12-13; BUG-113, BUG-116, BUG-125). "Is the target larger than the
# position" was ``abs(target) > abs(held)``, and the abs() of a numpy signed
# integer at its type's minimum (int8 -128, int16 -32768, int32 -2**31, int64
# -2**63) is that minimum again: a negative number, larger than nothing. Such
# a target was never seen as a grow, and the order it became was minted
# exit-class - no risk gate, no approval, no tier:
#
#     flat,       target int8  -128    ->  BUY    128   an opening
#     short 100,  target int16 -32768  ->  BUY 32,668   through zero, a long of 32,568
#     short 100,  target int8  -128    ->  BUY     28   asked to GROW the short, it bought
#
# The same numbers as Python's own were always a grow and deferred (the tests
# above, and test_a_target_that_grows_or_crosses_zero_is_deferred_...). The
# tests below were strict expected failures from 2026-12-10 until the rule
# changed; a comparison does not wrap, and they pass.


async def _a_row_of_zero(trader):
    """Flat, as IB reports an instrument that was closed during the session:
    the answer to a positions request still carries its row, with a size of
    zero (ib_async 3 delivers the Decimal)."""
    trader.rows.insert(0, Position(trader.ib_account, stock(), Decimal('0'), Decimal('10')))


@pytest.mark.asyncio
@pytest.mark.filterwarnings('ignore::RuntimeWarning')      # numpy says "overflow" and carries on
@pytest.mark.parametrize('target', [np.int8(-128), np.int16(-32768), np.int32(-2 ** 31), np.int64(-2 ** 63)])
async def test_a_resize_of_a_flat_position_sends_nothing_whatever_kind_of_number_the_target_is(
        resize_on, target):
    """Flat in the pinned account. A target of -128 sent as a numpy int8 put
    a BUY of 128 at the broker; as an int64, -2**63 put one of nine
    quintillion shares there."""
    result, trader = await resize_on(0, target, prepare=_a_row_of_zero)
    assert trader.placed == [], f'{_new(trader)} sent from a flat position'
    assert not result.is_success()


@pytest.mark.asyncio
@pytest.mark.filterwarnings('ignore::RuntimeWarning')
@pytest.mark.parametrize(('held', 'target'), [
    (-100, np.int16(-32768)),        # BUY 32,668: through zero, into a long of 32,568
    (-63, np.int8(-128)),            # BUY 65: through zero by two shares
    (-100, np.int8(-128)),           # BUY 28: a reduction nobody asked for
    (-20_000, np.int16(-32768)),     # BUY 12,768
])
async def test_a_resize_asked_to_grow_a_short_sends_nothing_whatever_kind_of_number_the_target_is(
        resize_on, held, target):
    """A target BEYOND the short is a grow: an opening, which a resize never
    sends. Read through a wrapped abs() it was a "trim" - of the distance from
    the position to the far end of the type's range."""
    result, trader = await resize_on(held, target)
    assert trader.placed == [], f'{_new(trader)} sent for a target beyond a short of {-held}'
    assert not result.is_success()


@pytest.mark.asyncio
@pytest.mark.filterwarnings('ignore::RuntimeWarning')
@pytest.mark.parametrize('target', [np.int8(-128), np.int64(-2 ** 63)])
async def test_with_no_position_row_at_all_such_a_target_reaches_the_broker_as_nothing(resize_on, target):
    """The same request for an instrument the account has no row for: the
    position is the int 0, the "trim" was the wrapped number itself (-128), and
    the placement chokepoint refused a negative quantity. Nothing is sent -
    before decision 63 by that accident, since then by the rule. Only the harm
    is asserted, so this held either way."""
    result, trader = await resize_on(0, target)
    assert trader.placed == [] and submissions(trader) == []
    assert not result.is_success()


GROW = 'DEFERRED: coordinated resize supports reductions; use a reviewed proposal to grow'


@pytest.mark.asyncio
@pytest.mark.filterwarnings('ignore::RuntimeWarning')
@pytest.mark.parametrize(('held', 'target', 'row_of_zero'), [
    (0, np.int8(-128), True), (0, np.int64(-2 ** 63), True),            # flat (BUG-113)
    (0, np.int8(-128), False), (0, np.int16(-32768), False),            # ... with no row at all
    (-100, np.int16(-32768), False), (-63, np.int8(-128), False),       # asked to grow a short (BUG-125)
    (-100, np.int8(-128), False), (-100, np.int64(-2 ** 63), False),
])
async def test_such_a_target_is_answered_as_the_grow_it_is(resize_on, held, target, row_of_zero):
    """What the caller is told, and how it is filed: the DEFERRED text of any
    other grow (retryable in the intent journal), no order, no audit row of a
    submission, no cancel."""
    result, trader = await resize_on(held, target, prepare=_a_row_of_zero if row_of_zero else None)
    assert not result.is_success() and result.error == GROW
    assert trader.placed == [] and submissions(trader) == []
    trader.client.ib.cancelOrder.assert_not_called()


# ---------------------------------------------------------------------------
# WP03-F1 / BUG-162: a target through zero, in numbers so small that their
# product underflows
# ---------------------------------------------------------------------------
#
# "The other side of zero" was the sign of ``held * target``. For two
# magnitudes whose product is below the smallest double that product is zero,
# the test did not fire, and a target through zero was sent as a trim. No
# broker reports a position of 1e-170 shares; a position of a quarter share
# and a target of -5e-324 is the reachable form, and what went out for it
# happened to flatten the position exactly. A target below zero is not
# between zero and a long position: since decision 63 it is deferred, like
# -0.5 and -50 (``mmr close`` flattens a position).

@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'target'), [
    (0.25, -5e-324),            # was SELL 0.25
    (-0.25, 5e-324),            # was BUY 0.25
    (1e-170, -1e-170),          # was SELL 2e-170: twice the position
    (100, -5e-324),             # always deferred: 100 x 5e-324 does not underflow
])
async def test_a_target_through_zero_is_deferred_however_small_the_numbers(resize_on, held, target):
    result, trader = await resize_on(held, target)
    assert not result.is_success() and result.error == GROW
    assert trader.placed == [] and submissions(trader) == []
    trader.client.ib.cancelOrder.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(('held', 'target', 'order'), [
    (0.25, 0.0, ('SELL', 0.25, 'MKT')),             # to flat is still a trim, zero of either sign
    (0.25, -0.0, ('SELL', 0.25, 'MKT')),
    (-0.25, -0.0, ('BUY', 0.25, 'MKT')),
    (0.25, 5e-324, ('SELL', 0.25, 'MKT')),          # the smallest target on the position's own side
])
async def test_a_target_at_zero_or_just_inside_it_is_still_trimmed(resize_on, held, target, order):
    result, trader = await resize_on(held, target)
    assert result.is_success(), result.error
    assert _new(trader) == [order]


# ---------------------------------------------------------------------------
# For all (held, target): the rule, against an oracle written here
# ---------------------------------------------------------------------------

def _expected(held, target):
    """The documented rule, restated without the production arithmetic: a
    resize is a TRIM only for a target strictly inside the position, on its own
    side of zero (zero included); equal is UNCHANGED; anything else sends
    nothing."""
    if not math.isfinite(target):
        return 'REFUSED'
    if target == held:
        return 'UNCHANGED'
    if held > 0 and 0 <= target < held:
        return ('SELL', held - target)
    if held < 0 and held < target <= 0:
        return ('BUY', target - held)
    return 'DEFERRED'


_quantity = st.one_of(
    st.integers(min_value=-500, max_value=500).map(float),
    st.floats(min_value=-500, max_value=500, allow_nan=False).map(lambda x: round(x, 4)),
)


@st.composite
def _position_and_target(draw):
    """A position and a target drawn so that every verdict is common: inside
    the position, beyond it, through zero, and anything a caller can type."""
    held = draw(_quantity)
    target = draw(st.one_of(
        st.floats(min_value=0.0, max_value=1.0).map(lambda f: round(held * f, 4)),     # inside
        st.floats(min_value=1.0, max_value=3.0).map(lambda f: round(held * f, 4)),     # beyond
        st.floats(min_value=-3.0, max_value=0.0).map(lambda f: round(held * f, 4)),    # through zero
        _quantity,
        st.sampled_from([NAN, INF, -INF, 0.0, -0.0, 1e9, -1e9]),
        st.floats(allow_nan=True, allow_infinity=True, width=32),
    ))
    return held, target


def _resize_once(held, target):
    with tempfile.TemporaryDirectory(prefix='mmr-resize-') as directory:
        import pathlib
        trader = money_trader(pathlib.Path(directory), positions=[(stock(), held)])
        # Beside the other account's 5,000,000 shares, the pinned account's own
        # holding in an instrument that shares the ticker and not the conId.
        trader.rows.append(Position(trader.ib_account, option(), 1000.0, 5.0))
        try:
            result = asyncio.run(TraderServiceApi(trader).resize_position(
                stock(), target, client_intent_id='property'))
            return result, [(t.order.action, float(t.order.totalQuantity), t.order.orderType,
                             t.order.account) for t in trader.placed], trader.ib_account
        finally:
            close_trader(trader)


@settings(max_examples=250, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(case=_position_and_target())
@example(case=(100.0, -50.0))
@example(case=(100.0, 150.0))
@example(case=(-100.0, 50.0))
@example(case=(-100.0, -150.0))
@example(case=(100.0, -1e9))
@example(case=(0.0, 5.0))
@example(case=(100.0, NAN))
@example(case=(100.0, -0.0))
@example(case=(-100.0, 0.0))
@example(case=(0.0, -0.0))
def test_for_any_position_and_target_the_server_sends_exactly_what_the_rule_allows(case):
    held, target = case
    expected = _expected(held, target)
    event(expected if isinstance(expected, str) else f'TRIM {expected[0]}')
    result, orders, account = _resize_once(held, target)
    if expected == 'UNCHANGED':
        assert result.is_success() and result.obj == {'status': 'UNCHANGED', 'order_ids': []}
        assert orders == []
    elif expected in ('REFUSED', 'DEFERRED'):
        assert not result.is_success()
        assert orders == []
        assert result.error.startswith('DEFERRED') == (expected == 'DEFERRED')
    else:
        side, quantity = expected
        assert result.is_success(), result.error
        assert orders == [(side, quantity, 'MKT', account)]
        # the harm, independently of the oracle: never more than is held,
        # never on the side that adds
        assert 0 < quantity <= abs(held)
        assert side == ('SELL' if held > 0 else 'BUY')
