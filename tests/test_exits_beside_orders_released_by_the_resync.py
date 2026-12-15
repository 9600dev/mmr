"""Exits beside orders that a completed open-order read has released from
the open-order count (owner decision 11: "old-session Disconnected orders
stop counting once the new session's read completes").

A dropped socket leaves every live order ``Disconnected`` in the book, and
the book counts that status as open. After the reconnect,
``Trader.setup_subscriptions`` hands the all-clients open-order read to
``BookSubject.resync``; an order the read does not list stops counting. Two
states follow, and this file sends orders in both:

* ``UNKNOWN`` - fifteen orders the previous session left ``Disconnected``,
  no read taken in yet: fifteen open orders, as before the change. An
  OPENING order is refused beside them, as it always was;
* ``RELEASED`` - the same fifteen after a completed read that lists none of
  them: no open order. An opening order is PLACED - that is the change, and
  the only one ("stop counting").

The count is an opening-policy input and nothing else. Every kind of exit
tests/test_open_order_count_and_exits.py knows - a close, a partial close, a
limit close, the cover of a short, a close beside the owner's working stop,
a stop replaced by a trailing stop, a strategy's close and its stop, the
emergency close, a resize trim, an option - goes through the real stack
(``TraderServiceApi``, ``Trader``, ``TradeExecutioner``, ``RiskGate``, a real
``BookSubject`` and a real ib_async ``IB``) in both states and writes, frame
for frame, what it writes when the book holds nothing else; an order that
crosses the position keeps its reduction in both.

One of the fifteen is the previous session's own protective STOP over the
very position being closed (it ended during the outage). A released order is
not an ended one for anybody but the count: nothing cancels it, nothing
treats its shares as free, and no exit is cut down or held for it - reduction
coordination reads the connection's own orders, never this book.
"""
import asyncio
import logging
import re
from typing import Optional

import pytest
from ib_async import Order, OrderStatus, Stock, Trade

from ib_boundary_harness import close_trader
from review.test_review_order_contract import _stock
from test_open_order_count_and_exits import CAP, EXITS, FLIPS, OPENS, Seen, _traffic, _world

UNKNOWN, RELEASED = 'left Disconnected, no read yet', 'released by a completed read'
STATES = (UNKNOWN, RELEASED)
COUNTED = {None: 0, UNKNOWN: CAP, RELEASED: 0}


def _left_behind(trader) -> list:
    """Fifteen orders of THIS client, from the session before this one (their
    numbers are below the new session's), as the dropped socket left them."""
    client_id, account = trader.trading_runtime_ib_client_id, trader.ib_account

    def order(index, contract, action, order_type, **prices) -> Trade:
        record = Order(orderId=60 + index, clientId=client_id, permId=7000 + index, action=action,
                       totalQuantity=100 if index == 0 else 1, orderType=order_type, account=account, tif='GTC',
                       **prices)
        return Trade(contract, record, OrderStatus(orderId=60 + index, clientId=client_id, permId=7000 + index,
                                                   status='Disconnected'))

    return ([order(0, _stock(), 'SELL', 'STP', auxPrice=8.0)]             # the old stop over the position itself
            + [order(index, Stock(f'OTH{index:02d}', 'SMART', 'USD', conId=500 + index), 'BUY', 'LMT', lmtPrice=5.0)
               for index in range(1, CAP)])


def _enter(trader, state: Optional[str]) -> None:
    if state is None:
        return
    for trade in _left_behind(trader):
        trader.book.on_next(trade)                      # the old session's last word on each
    if state == RELEASED:
        released = trader.book.resync([])               # the new session's completed read lists none of them
        assert len(released) == CAP


async def _beside(directory, request, state: Optional[str], **position) -> Seen:
    """``request`` in a world whose book is in ``state`` (``None``: the book
    holds nothing else - the control). ``counted`` is what the risk gate is
    handed."""
    trader, api, ib, gateway = await _world(directory, others=None, **position)
    try:
        _enter(trader, state)
        counted, start = trader.gather_risk_inputs().open_order_count, len(gateway.sent)
        result = await request(trader, api)
        await asyncio.sleep(0)
        return Seen(result.is_success(), re.sub(r'[0-9a-f]{32}', '<intent>', str(result.error or '')),
                    _traffic(gateway, start), counted)
    finally:
        close_trader(trader)


_CONTROL: dict = {}


async def _control(tmp_path, kind: str, name: str, request, **position) -> Seen:
    """The request beside a book that holds nothing else: observed once and kept (plain data)."""
    if (kind, name) not in _CONTROL:
        _CONTROL[kind, name] = await _beside(tmp_path / 'control', request, None, **position)
    return _CONTROL[kind, name]


# --------------------------------------------------------------------------
# The count itself, as the gate and the pulse read it
# --------------------------------------------------------------------------

@pytest.mark.parametrize('state', STATES)
@pytest.mark.asyncio
async def test_the_gate_and_the_pulse_read_the_count_of_the_state(tmp_path, state, caplog):
    trader, api, ib, gateway = await _world(tmp_path / 'count', others=None, held=100)
    try:
        _enter(trader, state)
        assert trader.gather_risk_inputs().open_order_count == COUNTED[state]
        trader._ib_upstream_connected = True                    # a bare harness Trader; the pulse reads it
        with caplog.at_level(logging.INFO):
            trader._log_pulse()
        pulses = [record.getMessage() for record in caplog.records if record.getMessage().startswith('pulse ')]
        assert len(pulses) == 1 and f' open_orders={COUNTED[state]} ' in pulses[0], pulses
        # In either state the fifteen are still in the book, as the drop left them.
        assert len(trader.book.get_trades()) == CAP
        assert {trades[0].orderStatus.status for trades in trader.book.get_trades().values()} == {'Disconnected'}
    finally:
        close_trader(trader)


# --------------------------------------------------------------------------
# Exits: frame for frame what they are when the book holds nothing else
# --------------------------------------------------------------------------

@pytest.mark.parametrize('state', STATES)
@pytest.mark.parametrize('name', sorted(EXITS))
@pytest.mark.asyncio
async def test_an_exit_writes_the_same_frames_in_either_state(tmp_path, name, state):
    position, request, expected = EXITS[name]
    control = await _control(tmp_path, 'exit', name, request, **position)
    beside = await _beside(tmp_path / 'beside', request, state, **position)
    assert (control.counted, beside.counted) == (0, COUNTED[state])
    assert beside.ok, beside.error
    assert beside.traffic == control.traffic
    assert beside.orders() == expected
    assert beside.error == control.error


@pytest.mark.parametrize('name', sorted(FLIPS))
@pytest.mark.asyncio
async def test_a_crossing_order_keeps_its_reduction_in_either_state(tmp_path, name):
    control = await _control(tmp_path, 'flip', name, FLIPS[name], held=100)
    assert control.ok and control.orders() == [('MKT', 'SELL', 100.0), ('MKT', 'SELL', 50.0)], control.error

    unknown = await _beside(tmp_path / 'unknown', FLIPS[name], UNKNOWN, held=100)
    assert unknown.counted == CAP
    assert unknown.traffic == control.traffic[:1]           # the reduction: the same frame
    assert 'PARTIAL' in unknown.error and 'max open orders exceeded' in unknown.error

    # Released: the reduction is the same frame, and the opening half is no
    # longer refused for orders that do not exist.
    released = await _beside(tmp_path / 'released', FLIPS[name], RELEASED, held=100)
    assert released.counted == 0
    assert released.ok, released.error
    assert released.traffic == control.traffic


# --------------------------------------------------------------------------
# Opens: refused while nobody knows, placed once the read has released them
# --------------------------------------------------------------------------

@pytest.mark.parametrize('name', sorted(OPENS))
@pytest.mark.asyncio
async def test_an_opening_order_is_refused_before_the_read_and_placed_after_it(tmp_path, name):
    unknown = await _beside(tmp_path / 'unknown', OPENS[name], UNKNOWN, held=0)
    assert unknown.counted == CAP
    assert not unknown.ok
    assert f'max open orders exceeded: {CAP} >= {CAP}' in unknown.error
    assert unknown.traffic == []                            # nothing was placed and nothing was cancelled

    control = await _control(tmp_path, 'open', name, OPENS[name], held=0)
    released = await _beside(tmp_path / 'released', OPENS[name], RELEASED, held=0)
    assert released.counted == 0
    assert released.ok, released.error
    assert released.traffic == control.traffic
    assert [order[1:] for order in released.orders()] == [('BUY', 10.0)]


@pytest.mark.asyncio
async def test_an_open_refused_before_the_read_does_not_stop_the_close_that_follows(tmp_path):
    async def open_then_close(trader, api):
        opened = await OPENS['limit, expressive path'](trader, api)
        assert not opened.is_success() and f'max open orders exceeded: {CAP} >= {CAP}' in opened.error
        return await EXITS['close, expressive path'][1](trader, api)

    seen = await _beside(tmp_path / 'beside', open_then_close, UNKNOWN, held=100)
    assert seen.counted == CAP
    assert seen.ok, seen.error
    assert seen.orders() == [('MKT', 'SELL', 100.0)]
