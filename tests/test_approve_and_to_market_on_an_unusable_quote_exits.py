"""Sixteen exits on a quote no opening may be sized or valued on, through ``MMR.approve``
and ``MMR.to_market``: what reaches the broker on the tree before "approve sizes an amount
only on a quote the server calls usable; to-market looks before it cancels" (D61; owner
decision 7 of 2026-12-13, BUG-64) and on the tree with it.

The unit adds two refusals, both on the CLIENT's side of the RPC and both for an OPENING:
``approve`` does not turn an amount into shares, and ``to-market`` does not cancel, when the
entry does not reduce a position and the server says the instrument's quote is not usable.
``approve`` and ``to-market`` are exit paths as well - every close of a proposal, every
executor close, every resting exit an operator converts goes through them - so this file
sends exits through both in exactly the state the refusals are about (the server's quote is
seven hours old) and pins, order by order and cancel by cancel, what the broker receives.

It was written as a DIFFERENTIAL: every scenario was run on the tree before the unit
(a3e90556) and on the tree with it, each test leaving what it saw in
``record_property('trace', ...)`` (``--junitxml``). THE RESULT (2026-12-15): the sixteen
traces are identical on the two trees - orders, cancels, their order, what is left working,
what the caller was told and the proposal rows. The expected values below are the ones
recorded BEFORE the unit.

Through ``approve`` (the SDK, the proposal store, ``TraderServiceApi`` and the coordinated
Trader with the approval requirement ON, the deployed setting; a holding of 100 at 10.00):

  A01 a plain close                         A06 a close given as an AMOUNT
  A02 a partial close at a limit            A07 ... while the client's positions read raises
  A03 a close beside its owner's stop       A08 ... while that read answers a row with no size
  A04 a strategy's close beside its stop    A09 an AMOUNT that sells through zero
  A05 an order through zero, by quantity    A10 a short covered by an AMOUNT

Through ``to-market`` (the SDK over the real handlers, book, Trader and journal; the staged
broker):

  M01 a resting SELL limit on a long        M04 a resting SELL limit beside the position's stop
  M02 a resting BUY limit on a short        M05 a resting SELL limit LARGER than the holding
  M03 a strategy's resting SELL limit       M06 a resting SELL limit on a long while the
                                                client's positions read raises

A07, A08 and M06 are the state a repair gets wrong: the client cannot read the position,
"does it reduce?" answers False, and an exit would be asked the opening's question. M05 is
N19 on this path, stated and not changed: a close of 150 rests and the position has since
fallen to 100, so the limit crosses it. It "reduces", so the question is not asked; it is
cancelled, the 100 that close are placed at market, and the 50 that would open are refused
by the server (the quote) - they are gone, and the reply says why.
"""
from __future__ import annotations

import asyncio
import datetime as dt
import json
import math
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from ib_async import Position

from gate_harness import GateClock
from staged_broker import audit, other
from test_approve_exit_orders import Stack, cancelled, placed, stack  # noqa: F401  (stack: the fixture)
from test_opening_quote_is_judged_exits import _quotes_are, _seven_hours_old
from test_to_market_at_the_broker import CONVERTED, FAILED, Desk, lmt, mkt, stp
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.proposal import ExecutionSpec

#: the tree has the unit (it adds this endpoint)
WITH_THE_UNIT = hasattr(TraderServiceApi, 'get_opening_quote')
STRATEGY = {'strategy': 'orb_audit', 'client_intent_id': 'orb_audit:close:1'}
STRATEGY_OWNER = 'orb_audit|mmr:orb_audit:close:1'
LIMIT = ExecutionSpec(order_type='LIMIT', limit_price=10.5, exit_type='NONE')


# --------------------------------------------------------------------------- approve
def _on_a_seven_hour_old_quote(s: Stack) -> Stack:
    """The server's quote of the instrument is seven hours old from here on, and the SDK
    reads it - and, on the tree with the unit, asks about it - through the real handlers."""
    quote = SimpleNamespace(contract=s.contract, last=10.0, ask=10.0, bid=10.0, close=10.0,
                            time=dt.datetime.fromtimestamp(time.time() - 7 * 3_600, dt.timezone.utc),
                            marketDataType=1, halted=math.nan, delayedHalted=math.nan)
    s.server.client.get_snapshot = AsyncMock(return_value=quote)
    s.server.client.ib.tickers = lambda: [quote]
    s.rpc.get_snapshot = lambda contract, delayed: asyncio.run(s.api.get_snapshot(contract, delayed))
    if WITH_THE_UNIT:
        s.rpc.get_opening_quote = lambda contract: asyncio.run(s.api.get_opening_quote(contract))
    return s


def _the_clients_positions_read_raises(s: Stack) -> None:
    def no_answer():
        raise TimeoutError('get_positions timed out')
    s.rpc.get_positions = no_answer


def _the_clients_positions_read_has_a_row_with_no_size(s: Stack) -> None:
    s.rpc.get_positions = lambda: [Position(s.server.ib_account, s.contract, None, None)]


def _a01(make):
    s = _on_a_seven_hour_old_quote(make(held=100))
    return s, s.propose('SELL', quantity=100)


def _a02(make):
    s = _on_a_seven_hour_old_quote(make(held=100))
    return s, s.propose('SELL', quantity=40, execution=LIMIT)


def _a03(make):
    s = _on_a_seven_hour_old_quote(make(held=100))
    s.working_stop(100)
    return s, s.propose('SELL', quantity=100, metadata={'strategy': 'manual'})


def _a04(make):
    s = _on_a_seven_hour_old_quote(make(held=100))
    s.working_stop(100, owner='orb_audit')
    return s, s.propose('SELL', quantity=100, metadata=STRATEGY)


def _a05(make):
    s = _on_a_seven_hour_old_quote(make(held=100))
    return s, s.propose('SELL', quantity=130)


def _a06(make):
    s = _on_a_seven_hour_old_quote(make(held=100))
    return s, s.propose('SELL', amount=600)


def _a07(make):
    s = _on_a_seven_hour_old_quote(make(held=100))
    proposal_id = s.propose('SELL', amount=600)
    _the_clients_positions_read_raises(s)
    return s, proposal_id


def _a08(make):
    s = _on_a_seven_hour_old_quote(make(held=100))
    proposal_id = s.propose('SELL', amount=600)
    _the_clients_positions_read_has_a_row_with_no_size(s)
    return s, proposal_id


def _a09(make):
    s = _on_a_seven_hour_old_quote(make(held=100))
    return s, s.propose('SELL', amount=1_300)


def _a10(make):
    s = _on_a_seven_hour_old_quote(make(held=-100))
    return s, s.propose('BUY', amount=600)


def _sold(wire, *, order_id=1, status='EXECUTED', success=True, side='SELL') -> dict:
    """What approve left behind: the wire, the one order working, the reply and the row."""
    return dict(wire=wire, working=[order_id], success=success, flagged=False, rows=[[side, status, [order_id]]])


#: the reducing 100 of an order through zero: placed; the 30 that would open are refused by the server (D60)
_THROUGH_ZERO = _sold([placed(1, 'SELL', 'MKT', 100)], status='FAILED', success=False)
_SIXTY = _sold([placed(1, 'SELL', 'MKT', 60)])        # 600 at the quote's 10.00, whatever its age

APPROVED = {
    'A01 a plain close': (_a01, _sold([placed(1, 'SELL', 'MKT', 100)])),
    'A02 a partial close at a limit': (_a02, _sold([placed(1, 'SELL', 'LMT', 40, limit=10.5)])),
    'A03 a close beside the working stop of its own owner': (_a03, _sold([
        placed(1, 'SELL', 'STP', 100, stop=8.0, tif='GTC', owner='|mmr:protective-*'),
        cancelled(1),
        placed(2, 'SELL', 'MKT', 100, owner='manual|mmr:proposal:1')], order_id=2)),
    'A04 a strategy\'s close beside its stop': (_a04, _sold([
        placed(1, 'SELL', 'STP', 100, stop=8.0, tif='GTC', owner='orb_audit|mmr:protective-*'),
        cancelled(1),
        placed(2, 'SELL', 'MKT', 100, owner=STRATEGY_OWNER)], order_id=2)),
    'A05 an order through zero, by quantity': (_a05, _THROUGH_ZERO),
    'A06 a close given as an amount': (_a06, _SIXTY),
    'A07 a close given as an amount while the client\'s positions read raises': (_a07, _SIXTY),
    'A08 a close given as an amount while that read answers a row with no size': (_a08, _SIXTY),
    'A09 an amount that sells through zero': (_a09, _THROUGH_ZERO),
    'A10 a short covered by an amount': (_a10, _sold([placed(1, 'BUY', 'MKT', 60)], side='BUY')),
}


def _seen_of_approve(s: Stack, reply) -> dict:
    return dict(wire=list(s.wire), working=s.working(), success=reply.is_success(),
                flagged=bool(reply.not_submitted), rows=[[row[1], row[2], row[3]] for row in s.rows()])


@pytest.mark.parametrize('name', list(APPROVED))
def test_an_approved_exit_reaches_the_broker_as_it_did_before_the_unit(stack, record_property, name):  # noqa: F811
    arrange, expected = APPROVED[name]
    s, proposal_id = arrange(stack)

    reply = s.sdk.approve(proposal_id)

    seen = _seen_of_approve(s, reply)
    record_property('trace', json.dumps(dict(seen, error=str(reply.error)), default=str, sort_keys=True))
    assert seen == expected, reply.error


# --------------------------------------------------------------------------- to-market
def _m01(desk):
    order_id = desk.rest(audit(), 'SELL', 100, 10.5)
    _quotes_are(desk.stack, _seven_hours_old)
    desk.to_market(order_id)


def _m02(desk):
    order_id = desk.rest(other(), 'BUY', 40, 19.5)
    _quotes_are(desk.stack, _seven_hours_old)
    desk.to_market(order_id)


def _m03(desk):
    order_id = desk.rest(audit(), 'SELL', 100, 10.5, owner='orb_audit')
    _quotes_are(desk.stack, _seven_hours_old)
    desk.to_market(order_id)


def _m04(desk):
    desk.stop(audit(), 'SELL', 60, 8.25)
    order_id = desk.rest(audit(), 'SELL', 40, 10.5)
    _quotes_are(desk.stack, _seven_hours_old)
    desk.to_market(order_id)


def _m05(desk):
    order_id = desk.rest(audit(), 'SELL', 150, 10.5)        # a close of all 150, resting
    desk.broker.hold(audit(), 100)                          # ... and 50 of them are sold elsewhere
    _quotes_are(desk.stack, _seven_hours_old)
    desk.to_market(order_id)


def _m06(desk):
    order_id = desk.rest(audit(), 'SELL', 100, 10.5)
    _quotes_are(desk.stack, _seven_hours_old)

    def no_answer():
        raise TimeoutError('get_positions timed out')
    desk.service.get_positions = no_answer
    desk.to_market(order_id)


_SOLD_AT_MARKET = dict(told=[CONVERTED], cancels=[1],
                       sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 100)],
                       working=[(100, 'SELL', 100.0, 'MKT')])

CONVERSIONS = {
    'M01 a resting SELL limit on a long': (_m01, dict(held=100), _SOLD_AT_MARKET),
    'M02 a resting BUY limit on a short: the cover': (_m02, dict(other_held=-40), dict(
        told=[CONVERTED], cancels=[1],
        sent=[lmt(other(), 'BUY', 40, 19.5), mkt(other(), 'BUY', 40)],
        working=[(200, 'BUY', 40.0, 'MKT')])),
    'M03 a strategy\'s resting SELL limit': (_m03, dict(held=100), dict(
        told=[CONVERTED], cancels=[1],
        sent=[lmt(audit(), 'SELL', 100, 10.5, owner='orb_audit'), mkt(audit(), 'SELL', 100, owner='orb_audit')],
        working=[(100, 'SELL', 100.0, 'MKT')])),
    'M04 a resting SELL limit beside the position\'s own stop': (_m04, dict(held=100), dict(
        told=[CONVERTED], cancels=[2],
        sent=[stp(audit(), 'SELL', 60, 8.25), lmt(audit(), 'SELL', 40, 10.5), mkt(audit(), 'SELL', 40)],
        working=[(100, 'SELL', 40.0, 'MKT'), (100, 'SELL', 60.0, 'STP')])),
    # The 100 that close are placed; the 50 that would open are refused by the server for the quote, after
    # the cancel (N19: stated, not changed). The command answers a failure that names the quote.
    'M05 a resting SELL limit larger than the holding (N19)': (_m05, dict(held=150, gate=True), dict(
        told=[FAILED], cancels=[1],
        sent=[lmt(audit(), 'SELL', 150, 10.5), mkt(audit(), 'SELL', 100)],
        working=[(100, 'SELL', 100.0, 'MKT')])),
    'M06 a resting SELL limit on a long while the client\'s positions read raises': (
        _m06, dict(held=100), _SOLD_AT_MARKET),
}


@pytest.mark.parametrize('name', list(CONVERSIONS))
def test_a_resting_exit_is_converted_as_it_was_before_the_unit(name, tmp_path, monkeypatch, record_property):
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)     # one trading day, whatever the wall clock
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)
    arrange, stack_kwargs, expected = CONVERSIONS[name]
    desk = Desk(tmp_path, **stack_kwargs)
    try:
        arrange(desk)
        seen = dict(told=list(desk.told), sent=desk.sent(), cancels=list(desk.broker.cancels),
                    working=desk.working())
        errors = [str(getattr(reply, 'error', reply)) for reply in desk.replies]
    finally:
        desk.stack.close()

    record_property('trace', json.dumps(dict(seen, errors=errors), default=str, sort_keys=True))
    assert seen == expected, errors


def test_n19_of_a_resting_limit_that_crosses_the_position_the_part_that_would_open_is_gone_and_the_reply_says_why(
        tmp_path, monkeypatch):
    """M05, in words. The question is not asked (the order reduces), the limit is cancelled,
    the 100 that close go to market, and the 50 that would have opened a short are refused by
    the server for the quote - after the cancel, so they no longer rest. Not changed by the
    unit (N19); what the caller is told is this."""
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)
    desk = Desk(tmp_path, held=150, gate=True)
    try:
        _m05(desk)
        reply = desk.replies[-1]
        assert not reply.is_success()
        assert 'no quote this opening can be sized or valued on' in str(reply.error)
        assert 'the last tick arrived' in str(reply.error)
        assert desk.working() == [(100, 'SELL', 100.0, 'MKT')]
    finally:
        desk.stack.close()
