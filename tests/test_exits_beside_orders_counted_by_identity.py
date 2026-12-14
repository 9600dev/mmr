"""Exits beside orders that are now counted one by one (owner decision 12).

The open-order count behind ``max_open_orders`` used to be read from the
book's history, which is keyed by the BARE order number: every manual order
(order number 0) was one entry together, and so were two API clients' orders
of one number. The count is now by who an order is (``order_identity``) and
only for the pinned account, so:

* fifteen manual orders of the pinned account are fifteen open orders (they
  were ONE): an OPENING order is newly refused beside them;
* fifteen orders of fifteen other API clients that share one number are
  fifteen (they were ONE): the same;
* fifteen orders stated for ANOTHER account of the login are none (they were
  fifteen): an opening that was refused beside them is placed.

The count is an opening-policy input and nothing else. This file sends every
kind of exit tests/test_open_order_count_and_exits.py knows - a close, a
partial close, a limit close, the cover of a short, a close beside the
owner's working stop, a stop replaced by a trailing stop, a strategy's close
and its stop, the emergency close, a resize trim, an option - and the
reduction half of an order that crosses the position, through the real stack
(``TraderServiceApi``, ``Trader``, ``TradeExecutioner``, ``RiskGate``, a real
``BookSubject`` and a real ib_async ``IB``), in the states in which the count
newly refuses, and compares every frame written to the socket with the same
exit beside a book that holds nothing else.

The orders this client did not place are put into the BOOK as the
connect-time all-clients read delivers them (``book.on_next``), and nowhere
else: reduction coordination reads the session, not the book, and what an
order of another client does to an exit there is not this file's subject.
"""
import asyncio
import logging
import re
from typing import Optional

import pytest
from ib_async import Order, OrderStatus, Stock, Trade

from ib_boundary_harness import close_trader
from test_open_order_count_and_exits import CAP, EXITS, FLIPS, OPENS, Seen, _traffic, _world

OTHER_ACCOUNT = 'DU_NOT_THE_PINNED_ONE'


def _other(index: int, *, client_id: int, order_id: int, perm_id: int, account: str) -> Trade:
    """A working order in another instrument that this client did not place."""
    contract = Stock(f'OTH{index:02d}', 'SMART', 'USD', conId=500 + index)
    order = Order(orderId=order_id, clientId=client_id, permId=perm_id, action='BUY', totalQuantity=1,
                  orderType='LMT', lmtPrice=5.0, account=account, tif='GTC')
    return Trade(contract, order, OrderStatus(orderId=order_id, clientId=client_id, permId=perm_id,
                                              status='Submitted'))


# name -> (the fifteen orders the all-clients read delivered, the count before this unit, the count now)
BOOKS = {
    'fifteen manual orders': (
        lambda account: [_other(i, client_id=0, order_id=0, perm_id=7000 + i, account=account) for i in range(CAP)],
        1, CAP),
    'fifteen clients, one order number': (
        lambda account: [_other(i, client_id=20 + i, order_id=900, perm_id=8000 + i, account=account)
                         for i in range(CAP)],
        1, CAP),
    "fifteen orders of another account": (
        lambda account: [_other(i, client_id=9, order_id=901 + i, perm_id=9000 + i, account=OTHER_ACCOUNT)
                         for i in range(CAP)],
        CAP, 0),
}
REFUSING = sorted(name for name, (_, _, now) in BOOKS.items() if now >= CAP)


async def _beside(directory, request, book: Optional[str], **position) -> Seen:
    """``request`` in a world whose book also holds the fifteen orders of
    ``book`` (``None``: nothing else - the control; this session has placed
    the same orders in both, so an order number means the same in both).
    ``counted`` is what the risk gate is handed."""
    trader, api, ib, gateway = await _world(directory, others=None, **position)
    try:
        for trade in (BOOKS[book][0](trader.ib_account) if book else []):
            trader.book.on_next(trade)
        counted, start = trader.gather_risk_inputs().open_order_count, len(gateway.sent)
        result = await request(trader, api)
        await asyncio.sleep(0)
        return Seen(result.is_success(), re.sub(r'[0-9a-f]{32}', '<intent>', str(result.error or '')),
                    _traffic(gateway, start), counted)
    finally:
        close_trader(trader)


# --------------------------------------------------------------------------
# The count itself, as the gate and the pulse read it
# --------------------------------------------------------------------------

@pytest.mark.parametrize('book', sorted(BOOKS))
@pytest.mark.asyncio
async def test_the_gate_and_the_pulse_read_the_pinned_accounts_orders_each_once(tmp_path, book, caplog):
    _, before, now = BOOKS[book]
    trader, api, ib, gateway = await _world(tmp_path / 'count', others=None, held=0)
    try:
        for trade in BOOKS[book][0](trader.ib_account):
            trader.book.on_next(trade)
        assert len(trader.book.get_orders()) == before          # the bare numbers: what was counted
        assert trader.gather_risk_inputs().open_order_count == now
        trader._ib_upstream_connected = True                    # a bare harness Trader; the pulse reads it
        with caplog.at_level(logging.INFO):
            trader._log_pulse()
        pulses = [record.getMessage() for record in caplog.records if record.getMessage().startswith('pulse ')]
        assert len(pulses) == 1 and f' open_orders={now} ' in pulses[0], pulses
    finally:
        close_trader(trader)


# --------------------------------------------------------------------------
# Exits: frame for frame what they are when the book holds nothing else
# --------------------------------------------------------------------------

@pytest.mark.parametrize('book', REFUSING)
@pytest.mark.parametrize('name', sorted(EXITS))
@pytest.mark.asyncio
async def test_an_exit_writes_the_same_frames_beside_orders_that_are_now_counted_apart(tmp_path, name, book):
    position, request, expected = EXITS[name]
    control = await _beside(tmp_path / 'control', request, None, **position)
    beside = await _beside(tmp_path / 'beside', request, book, **position)
    assert (control.counted, beside.counted) == (0, CAP)
    assert beside.ok, beside.error
    assert beside.traffic == control.traffic
    assert beside.orders() == expected


@pytest.mark.parametrize('book', REFUSING)
@pytest.mark.parametrize('name', sorted(FLIPS))
@pytest.mark.asyncio
async def test_a_crossing_order_keeps_its_reduction_and_loses_only_its_opening_half(tmp_path, name, book):
    control = await _beside(tmp_path / 'control', FLIPS[name], None, held=100)
    beside = await _beside(tmp_path / 'beside', FLIPS[name], book, held=100)
    assert control.ok and control.orders() == [('MKT', 'SELL', 100.0), ('MKT', 'SELL', 50.0)], control.error
    assert beside.counted == CAP
    assert beside.traffic == control.traffic[:1]            # the reduction: the same frame
    assert beside.orders() == [('MKT', 'SELL', 100.0)]
    assert 'PARTIAL' in beside.error and 'max open orders exceeded' in beside.error


@pytest.mark.parametrize('book', REFUSING)
@pytest.mark.asyncio
async def test_an_open_is_refused_beside_them_and_the_close_of_a_position_is_not(tmp_path, book):
    async def open_then_close(trader, api):
        opened = await OPENS['limit, expressive path'](trader, api)
        assert not opened.is_success() and f'max open orders exceeded: {CAP} >= {CAP}' in opened.error
        return await EXITS['close, expressive path'][1](trader, api)

    seen = await _beside(tmp_path / 'beside', open_then_close, book, held=100)
    assert seen.counted == CAP
    assert seen.ok, seen.error
    assert seen.orders() == [('MKT', 'SELL', 100.0)]


# --------------------------------------------------------------------------
# Opens: newly refused, and newly placed
# --------------------------------------------------------------------------

@pytest.mark.parametrize('book', REFUSING)
@pytest.mark.parametrize('name', sorted(OPENS))
@pytest.mark.asyncio
async def test_an_opening_order_is_refused_beside_fifteen_orders_that_used_to_be_one(tmp_path, name, book):
    seen = await _beside(tmp_path / 'beside', OPENS[name], book, held=0)
    assert seen.counted == CAP
    assert not seen.ok
    assert f'max open orders exceeded: {CAP} >= {CAP}' in seen.error
    assert seen.traffic == []                               # nothing was placed and nothing was cancelled


@pytest.mark.parametrize('name', sorted(OPENS))
@pytest.mark.asyncio
async def test_an_opening_order_is_placed_beside_fifteen_orders_of_another_account(tmp_path, name):
    seen = await _beside(tmp_path / 'beside', OPENS[name], 'fifteen orders of another account', held=0)
    assert seen.counted == 0
    assert seen.ok, seen.error
    assert [order[1:] for order in seen.orders()] == [('BUY', 10.0)]
