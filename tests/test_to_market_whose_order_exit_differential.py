"""Exits beside an order number that two API clients share: the differential.

The repair of BUG-231 makes ``MMR.to_market`` ask, before it cancels anything,
whose order it read: when the entries the book holds under the number were
placed by more than one API client and the newest is positively another
client's, nothing is cancelled and nothing is placed. The first rule of the
system is that an exit is never refusable, so the repair must take no exit
away and change none: not the conversion of an order of OURS whose number an
order of another client carries too, and not any other exit made while such
a pair sits in the book.

This file is the acceptance test for that. It is written against the rows
the stack sends, and uses nothing the repair added: every test here passes,
row for row, on the tree before the repair (d34c447b) and on the tree with
it. Passing on both is the differential.

The stack is that of tests/test_to_market_at_the_broker.py: the real ``MMR``
methods over the real RPC handlers (every reply and request crossing the real
wire encoding), the real book, the real Trader with its gates, splitter,
reduction coordination, chokepoint and journal, and the staged broker as the
far side of the IB adapter. The trader's API client is 7; the other client
is 9. The trader's own ``execution_snapshot`` handler is served too (it is
what the repaired SDK asks which client the trader is; the tree before the
repair never calls it).

A. `to-market` of an order of OURS that is the newest under a number an older
   order of client 9 carries too - each an exit: the whole long, part of it,
   a part beside the position's working stop, a position-crossing order while
   opens need an approved proposal (its reduction goes out, its opening part
   is refused), and a strategy's order.
B. Client 9's order is the NEWEST under the number of one of ours (a resting
   cover of the OTHER short): `to-market` of that number sends nothing on
   either tree, and beside it a close, a partial close at a limit, a
   strategy's close, a new protective stop and the conversion of another
   working order of ours go out as they did.

HARM: an exit that does not go out, goes out changed, or is preceded by a
cancel it was not preceded by, because two clients share an order number.
"""
import datetime as dt

import pytest
from ib_async import Order, OrderStatus, Trade

from gate_harness import GateClock
from non_stock_harness import run
from staged_broker import audit, other
from test_to_market_at_the_broker import (CONVERTED, FAILED, PARTIAL, PLACED, Desk, lmt, mkt, stp)
from trader.messaging.clientserver import pack, unpack

OTHER_CLIENT = 9


def _desk(tmp_path, monkeypatch, **stack_kwargs) -> Desk:
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)
    desk = Desk(tmp_path, **stack_kwargs)
    assert desk.trader.trading_runtime_ib_client_id == 7
    # The trader's own handler, over the wire encoding, as the other reads are served.
    desk.service.execution_snapshot = lambda intent_id='', order_ids=None: unpack(pack(run(
        desk.stack.api.execution_snapshot(intent_id, order_ids))))
    return desk


def _client_9s(desk, number, contract, side, quantity, price):
    """Client 9's working order of that NUMBER reaches the trader's book, as
    an all-clients open-order read delivers it. It is not an order of ours
    and is never at the staged broker under our client."""
    order = Order(orderId=number, clientId=OTHER_CLIENT, permId=990000 + number, action=side,
                  totalQuantity=quantity, orderType='LMT', lmtPrice=price, tif='DAY')
    desk.book.add_update_trade(Trade(contract, order, OrderStatus(orderId=number, clientId=OTHER_CLIENT,
                                                                 status='Submitted', remaining=quantity)))


def _placers(desk, number):
    return [trade.order.clientId for trade in desk.book.get_trades()[number]]


def _seen(desk):
    return dict(told=desk.told, sent=desk.sent(), cancels=list(desk.broker.cancels), working=desk.working())


# ---------------------------------------------------------------------------
# A. our order is the newest under a shared number: converted, as it always was
# ---------------------------------------------------------------------------

def test_a_whole_long_is_converted_under_a_number_another_client_shares(tmp_path, monkeypatch):
    desk = _desk(tmp_path, monkeypatch, held=100)
    try:
        _client_9s(desk, 1, other(), 'BUY', 30, 19.5)
        order_id = desk.rest(audit(), 'SELL', 100, 10.5)
        assert order_id == 1 and _placers(desk, 1)[0] == 7 and OTHER_CLIENT in _placers(desk, 1)

        desk.to_market(order_id)

        assert _seen(desk) == dict(
            told=[CONVERTED], cancels=[1],
            sent=[lmt(audit(), 'SELL', 100, 10.5), mkt(audit(), 'SELL', 100)],
            working=[(100, 'SELL', 100.0, 'MKT')])
    finally:
        desk.stack.close()


def test_a_part_of_the_long_is_converted_under_a_number_another_client_shares(tmp_path, monkeypatch):
    desk = _desk(tmp_path, monkeypatch, held=100)
    try:
        _client_9s(desk, 1, other(), 'BUY', 30, 19.5)
        order_id = desk.rest(audit(), 'SELL', 40, 10.5)
        assert order_id == 1 and _placers(desk, 1)[0] == 7

        desk.to_market(order_id)

        assert _seen(desk) == dict(
            told=[CONVERTED], cancels=[1],
            sent=[lmt(audit(), 'SELL', 40, 10.5), mkt(audit(), 'SELL', 40)],
            working=[(100, 'SELL', 40.0, 'MKT')])
    finally:
        desk.stack.close()


def test_a_conversion_beside_the_positions_working_stop_leaves_the_stop_working(tmp_path, monkeypatch):
    desk = _desk(tmp_path, monkeypatch, held=100)
    try:
        stop = desk.stop(audit(), 'SELL', 60, 8.25)
        _client_9s(desk, 2, other(), 'BUY', 30, 19.5)
        order_id = desk.rest(audit(), 'SELL', 40, 10.5)
        assert (stop, order_id) == (1, 2) and _placers(desk, 2)[0] == 7

        desk.to_market(order_id)

        assert _seen(desk) == dict(
            told=[CONVERTED], cancels=[2],
            sent=[stp(audit(), 'SELL', 60, 8.25), lmt(audit(), 'SELL', 40, 10.5), mkt(audit(), 'SELL', 40)],
            working=[(100, 'SELL', 40.0, 'MKT'), (100, 'SELL', 60.0, 'STP')])
        assert desk.broker.status(stop) == 'Submitted'
    finally:
        desk.stack.close()


def test_the_reduction_of_a_position_crossing_conversion_goes_out_and_the_reply_says_what_it_displaced(
        tmp_path, monkeypatch):
    """50 held (of a long that was 100 when the orders were placed), the
    operator's stop for 30 working, a resting SELL limit for 70, and opens
    need an approved proposal. `to-market` of the limit: the
    reduction of 50 goes out at market and displaces the stop; the opening 20
    is refused. The reply the SDK hands on holds the reduction's order and
    names the stop (the SDK half of BUG-233: what the command line then has
    to print)."""
    desk = _desk(tmp_path, monkeypatch, held=100)
    try:
        stop = desk.stop(audit(), 'SELL', 30, 8.25)
        at_the_broker = len(desk.broker.sent)
        _client_9s(desk, len(desk.broker.sent) + 1, other(), 'BUY', 30, 19.5)
        order_id = desk.rest(audit(), 'SELL', 70, 10.5)             # beside the stop: 100 are held
        assert _placers(desk, order_id)[0] == 7
        desk.broker.hold(audit(), 50)                               # 50 of the long have been sold since
        resting, cancelled = len(desk.broker.sent), list(desk.broker.cancels)
        desk.approval_required()

        reply = desk.to_market(order_id)

        assert desk.told == [FAILED] and str(reply.error).startswith('PARTIAL: flip split: reduction 50 submitted')
        assert desk.sent()[resting:] == [mkt(audit(), 'SELL', 50)]
        assert order_id in desk.broker.cancels[len(cancelled):]
        assert desk.working() == [(100, 'SELL', 50.0, 'MKT')]
        # what the SDK hands the command line
        assert reply.obj['reduction']['quantity'] == 50 and reply.obj['reduction']['status'] == 'SUBMITTED'
        assert reply.obj['reduction']['order_ids'] == [desk.broker.sent[-1].order_id]
        assert reply.obj['opening']['quantity'] == 20
        assert at_the_broker == 1 and desk.broker.status(stop) != 'Submitted'
        assert any(f'#{stop}' in line or str(stop) in line for line in reply.warnings), reply.warnings
        assert any('STP' in line.upper() or 'stop' in line.lower() for line in reply.warnings), reply.warnings
    finally:
        desk.stack.close()


def test_a_strategys_order_is_converted_under_a_number_another_client_shares(tmp_path, monkeypatch):
    desk = _desk(tmp_path, monkeypatch, held=100)
    try:
        _client_9s(desk, 1, other(), 'BUY', 30, 19.5)
        order_id = desk.rest(audit(), 'SELL', 100, 10.5, owner='orb_audit')
        assert order_id == 1 and _placers(desk, 1)[0] == 7

        desk.to_market(order_id)

        assert _seen(desk) == dict(
            told=[CONVERTED], cancels=[1],
            sent=[lmt(audit(), 'SELL', 100, 10.5, owner='orb_audit'), mkt(audit(), 'SELL', 100, owner='orb_audit')],
            working=[(100, 'SELL', 100.0, 'MKT')])
    finally:
        desk.stack.close()


# ---------------------------------------------------------------------------
# B. another client's order is the newest under the number of one of ours
# ---------------------------------------------------------------------------

def _theirs_is_the_newest(tmp_path, monkeypatch) -> Desk:
    """Long 100 AUDIT, short 40 OTHER. Ours #1: a resting BUY 40 of OTHER (a
    cover). Newer under the same number: client 9's SELL 30 of AUDIT."""
    desk = _desk(tmp_path, monkeypatch, held=100, other_held=-40)
    assert desk.rest(other(), 'BUY', 40, 19.5) == 1
    _client_9s(desk, 1, audit(), 'SELL', 30, 10.5)
    assert _placers(desk, 1)[0] == OTHER_CLIENT and 7 in _placers(desk, 1)
    return desk


COVER = lmt(other(), 'BUY', 40, 19.5)

BESIDE = {
    'to-market of the shared number sends nothing': (
        lambda desk: desk.to_market(1),
        dict(told=[FAILED], cancels=[], sent=[COVER], working=[(200, 'BUY', 40.0, 'LMT')])),
    'close: the whole long': (
        lambda desk: desk.tell(lambda: desk.sdk.close_position('AUDIT', con_id=100, _pos_size=100.0)),
        dict(told=[PLACED], cancels=[], sent=[COVER, mkt(audit(), 'SELL', 100)],
             working=[(100, 'SELL', 100.0, 'MKT'), (200, 'BUY', 40.0, 'LMT')])),
    'sell: part of the long at a limit': (
        lambda desk: desk.tell(lambda: desk.sdk.sell('AUDIT', quantity=40, limit_price=9.5)),
        dict(told=[PLACED], cancels=[], sent=[COVER, lmt(audit(), 'SELL', 40, 9.5)],
             working=[(100, 'SELL', 40.0, 'LMT'), (200, 'BUY', 40.0, 'LMT')])),
    'a strategy\'s close under its own intent': (
        lambda desk: desk.tell(lambda: desk.service.place_expressive_order(
            audit(), 'SELL', 100, {'order_type': 'MARKET'}, algo_name='orb_audit',
            client_intent_id='close:orb_audit:100:1')),
        dict(told=[PLACED], cancels=[], sent=[COVER, mkt(audit(), 'SELL', 100, owner='orb_audit')],
             working=[(100, 'SELL', 100.0, 'MKT'), (200, 'BUY', 40.0, 'LMT')])),
    'a new protective stop': (
        lambda desk: desk.tell(lambda: run(desk.stack.api.place_standalone_order(
            audit(), 'SELL', 100, 'STP', aux_price=8.25))),
        dict(told=[PLACED], cancels=[], sent=[COVER, stp(audit(), 'SELL', 100, 8.25)],
             working=[(100, 'SELL', 100.0, 'STP'), (200, 'BUY', 40.0, 'LMT')])),
    'to-market of another working order of ours': (
        lambda desk: desk.to_market(desk.rest(audit(), 'SELL', 100, 10.4)),
        dict(told=[CONVERTED], cancels=[2],
             sent=[COVER, lmt(audit(), 'SELL', 100, 10.4), mkt(audit(), 'SELL', 100)],
             working=[(100, 'SELL', 100.0, 'MKT'), (200, 'BUY', 40.0, 'LMT')])),
}


@pytest.mark.parametrize('what', list(BESIDE))
def test_beside_another_clients_order_under_our_number(what, tmp_path, monkeypatch):
    call, expected = BESIDE[what]
    desk = _theirs_is_the_newest(tmp_path, monkeypatch)
    try:
        reply = call(desk)
        assert _seen(desk) == expected
        if what.startswith('to-market of the shared number'):
            assert not reply.is_success()
            assert f'API client {OTHER_CLIENT}' in reply.error, 'on either tree the answer names whose order it is'
            assert desk.broker.status(1) == 'Submitted', 'our own cover was cancelled'
    finally:
        desk.stack.close()


def test_and_after_it_the_cover_itself_is_still_ours_to_close(tmp_path, monkeypatch):
    """`to-market 1` sent nothing; the short it would have covered is closed
    by the command that exits now."""
    desk = _theirs_is_the_newest(tmp_path, monkeypatch)
    try:
        desk.to_market(1)
        at_the_broker = len(desk.broker.sent)

        close = desk.tell(lambda: desk.sdk.close_position('OTHER', con_id=200, _pos_size=-40.0))

        assert desk.told == [FAILED, PLACED], close.error
        assert desk.sent()[at_the_broker:] == [mkt(other(), 'BUY', 40)]
    finally:
        desk.stack.close()
