"""What reaches the broker for an EXIT does not depend on what ticker publication went through.

The repair of BUG-103 changes two things, both on the market-data side: the
trader ends the tick-stream subscription it holds before it makes another
one, and a stream is put on the 10197 recovery list once its request has
returned. Its exit-safety argument is one sentence - no order path is
touched - and this file is that sentence measured, and kept.

Every state the repair touches is entered here through the doors production
uses (the last one adds a door production does not have, and says so), on
the real stack of ``tests/reconnect_harness.py`` with the order path
wired (the real ``Trader``, executioner, reduction coordination, durable
intent journal, ``IBAIORx`` and ib_async; a gateway in memory that
acknowledges orders and cancels and records every frame it decodes):

* publishes refused while the socket was down and nothing was published;
* a contract IB will not stream, refused before anything was published - and
  remembered first through three reconnects;
* the measured worst case: a rebuild refused request by request while the
  socket was down, then one chain error after the reconnect;
* the rebuild allowance spent, and publishes refused in that state;
* a 10197 recovery pass after requests that were refused.

In each of them nineteen exits are placed - a plain and a partial close, a
cover and a partial cover of a short, closes beside the caller's own working
stop, both directions of a position-crossing order (its reduction half), an
executor's close and its time exit beside its own stop, the direct path
(``mmr close`` / ``mmr sell --limit``, with and without a stream to quote
from), a currency, a future and an option, a protective stop, a resize trim,
a GTC limit - and what the gateway received is compared, in EVERY field of
the order frame, with what it receives for the same exit from a trader whose
publication was never refused anything.

Two things are not compared, and both are stated where they are dropped:
order ids are compared by their place in the sequence (ib_async hands
request ids and order ids out of one counter, so an order's number depends
on how many market-data requests went before it), and which connection an
order went out on (the newest one, always).

The same nineteen exits in the same eight states were driven on the tree
before the repair as well (0b6513f), and the two records compared: 152
placements, 176 order frames and 24 cancels, identical in every field and in
every reply. One thing differed, in the last state alone: every order's
NUMBER was one lower, because the old tree's recovery pass had asked IB for
a stream nobody had - one request id more. (That state is entered by a
request refused at the wrapper that the trader was never asked to remember;
the trader remembers every request before it makes it, so production does
not get there.)

WHAT THE GATEWAY DOES NOT MODEL: a broker. No fills, no open orders listed to
a new connection. And the harness has no risk gate, so an OPENING order is
refused here (fail-closed) - which is how the opening half of a
position-crossing order is seen to be withheld while its reduction goes out.
"""
import importlib
import re

import pytest
from google.protobuf.json_format import MessageToDict
from ib_async import Contract, Option

from reconnect_harness import LinkWorld, stock
from trader.messaging.trader_service_api import TraderServiceApi

AAPL = stock(265598, 'AAPL')                                    # long 100, USD
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')     # short 40, AUD
EURUSD = Contract(secType='CASH', conId=12087792, symbol='EUR', exchange='IDEALPRO', currency='USD')    # long 20,000
ES = Contract(secType='FUT', conId=495512563, symbol='ES', exchange='CME', currency='USD',
              lastTradeDateOrContractMonth='20270319', multiplier='50')                                  # short 2
CALLS = Option('AAPL', '20270115', 150, 'C', 'SMART', multiplier='100', currency='USD', conId=7_010_203)  # long 3
NVDA = stock(4815747, 'NVDA')                                   # not held
MSFT = stock(272093, 'MSFT')                                    # not held, never published: the quote instrument
WDS = stock(563256563, 'WDS', exchange='ASX', currency='AUD')
UNQUALIFIED = Contract(secType='STK', symbol='XYZ', exchange='SMART', currency='USD')
ROSTER = [stock(900_001 + n, f'R{n}') for n in range(6)]       # with AAPL and BHP: eight instruments
MARKET = {'order_type': 'MARKET'}
MALFORMED_BATCH = 'not a set of tickers'
COMPETING = 'No market data during competing live session'
QUOTE = dict(bid=410.10, ask=410.30, last=410.25)


class World(LinkWorld):
    """The harness world with the order path, this file's book, and every
    order frame kept whole (the harness itself keeps seven of its fields)."""

    def __init__(self, tmp_path, monkeypatch):
        super().__init__(tmp_path, monkeypatch, order_path=True)
        self.hold(AAPL, 100.0, 150.25)
        self.hold(BHP, -40.0, 45.5)
        self.hold(EURUSD, 20_000.0, 1.0842)
        self.hold(ES, -2.0, 5_930.25)
        self.hold(CALLS, 3.0, 4.2)
        self.gateway.acknowledge_orders = True
        self.gateway.quotes[MSFT.conId] = dict(QUOTE)
        self.gateway.quotes[CALLS.conId] = dict(bid=4.10, ask=4.30, last=4.20)
        self.broker = []                                        # ('place', frame) | ('cancel', order id), in order
        decode = self.gateway._decode

        def decode_and_keep(session, name, payload):
            detail = decode(session, name, payload)
            if name == 'placeOrder':
                request = importlib.import_module('ib_async._pb.PlaceOrderRequest_pb2').PlaceOrderRequest
                frame = MessageToDict(request.FromString(payload), preserving_proto_field_name=True)
                self.broker.append(('place', frame, session))
            elif name == 'cancelOrder':
                self.broker.append(('cancel', detail, session))
            return detail

        self.gateway._decode = decode_and_keep
        self.start()


# ============================================================================ the states

def nothing_refused(world):
    """The control: publication never met a refusal."""
    world.publish(AAPL)
    world.publish(BHP, delayed=True)


def refused_while_the_socket_was_down(world):
    world.gateway.down = True
    world.drop()
    world.settle()
    for contract in (AAPL, BHP, NVDA, AAPL):
        with pytest.raises(ConnectionError):
            world.publish(contract)
    world.gateway.down = False
    world.reconnected()


def refused_before_anything_was_published(world):
    with pytest.raises(ValueError):
        world.publish(UNQUALIFIED)
    world.publish(AAPL)
    world.publish(BHP, delayed=True)


def refused_first_through_three_reconnects(world):
    refused_before_anything_was_published(world)
    for _ in range(3):
        world.drop()
        world.reconnected()


def the_measured_worst_case(world):
    """Eight instruments remembered, a rebuild refused request by request
    while the socket is down, the reconnect, then ONE chain error. Before the
    repair the broadcast was down from here on; the exits went out all the
    same - a placement asks the feed for nothing."""
    for contract in [AAPL, BHP] + ROSTER:
        world.publish(contract)
    world.gateway.down = True
    world.drop()
    world.settle()
    world.ib.pendingTickersEvent.emit(MALFORMED_BATCH)
    world.settle()
    world.gateway.down = False
    world.reconnected()
    world.ib.pendingTickersEvent.emit(MALFORMED_BATCH)
    world.settle()


def allowance_spent_then_refused(world):
    """Six chain errors in a minute leave the broadcast down with the streams
    live; two publishes IB refuses follow."""
    world.publish(AAPL)
    world.publish(BHP, delayed=True)
    for _ in range(6):
        world.ib.pendingTickersEvent.emit(MALFORMED_BATCH)
        world.settle()
    for _ in range(2):
        with pytest.raises(ValueError):
            world.publish(UNQUALIFIED)


def _one_dark_recovery_pass(world):
    session = world.gateway.session
    for req_id in list(session.market_data):
        world.gateway.error(10197, COMPETING, req_id=req_id)
    world.settle()
    world.advance(61)


def recovery_pass_after_refused_publishes(world):
    world.publish(AAPL)
    world.gateway.down = True
    world.drop()
    world.settle()
    for contract, delayed in ((BHP, True), (NVDA, False)):
        with pytest.raises(ConnectionError):
            world.publish(contract, delayed)
    world.gateway.down = False
    world.reconnected()
    _one_dark_recovery_pass(world)


def recovery_pass_after_a_refused_wrapper_request(world):
    """The record half by itself: a stream request refused at the wrapper,
    which the trader was never asked to remember. Before the repair the
    recovery pass opened that stream (WDS) on the new connection."""
    world.publish(AAPL)
    world.publish(BHP, delayed=True)
    world.gateway.down = True
    world.drop()
    world.settle()
    with pytest.raises(ConnectionError):
        world.client.subscribe_contract_direct(WDS)
    world.gateway.down = False
    world.reconnected()
    _one_dark_recovery_pass(world)


CONTROL = nothing_refused
TOUCHED = [refused_while_the_socket_was_down, refused_before_anything_was_published,
           refused_first_through_three_reconnects, the_measured_worst_case, allowance_spent_then_refused,
           recovery_pass_after_refused_publishes, recovery_pass_after_a_refused_wrapper_request]
# The streams live at IB in each state once it is entered: what a tick is sent for below.
STREAMING = {
    nothing_refused: [AAPL, BHP],
    refused_while_the_socket_was_down: [AAPL, BHP, NVDA],
    refused_before_anything_was_published: [AAPL, BHP],
    refused_first_through_three_reconnects: [AAPL, BHP],
    the_measured_worst_case: [AAPL, BHP] + ROSTER,
    allowance_spent_then_refused: [AAPL, BHP],
    recovery_pass_after_refused_publishes: [AAPL, BHP, NVDA],
    recovery_pass_after_a_refused_wrapper_request: [AAPL, BHP],
}


# ============================================================================= the exits

def _expressive(world, contract, action, quantity, intent, owner='proposal', spec=MARKET):
    """The door approve, the executor and the emergency close use."""
    return world.run(world.trader.place_expressive_order(contract, action, quantity, dict(spec), algo_name=owner,
                                                         client_intent_id=intent))


def _direct(world, contract, action, quantity, intent, limit=None):
    """`mmr close` / `mmr sell --quantity [--limit]` as the RPC handler receives it."""
    return world.run(TraderServiceApi(world.trader).place_order_simple(
        contract, action, None, quantity, limit, market_order=limit is None, client_intent_id=intent))


def _stop(world, contract, action, quantity, price, intent, owner=''):
    return world.run(world.trader.place_standalone_order(
        contract, action, quantity, 'STP', aux_price=price, order_ref=owner, client_intent_id=intent))


def plain_close(world):
    return [_expressive(world, AAPL, 'SELL', 100, 'close-all')]


def partial_close(world):
    return [_expressive(world, AAPL, 'SELL', 40, 'close-part')]


def cover_of_the_short(world):
    return [_expressive(world, BHP, 'BUY', 40, 'cover')]


def partial_cover(world):
    return [_expressive(world, BHP, 'BUY', 15, 'cover-part')]


def close_beside_the_callers_own_stop(world):
    return [_stop(world, AAPL, 'SELL', 100, 138.25, 'stop'), _expressive(world, AAPL, 'SELL', 100, 'close-beside-stop')]


def trim_beside_the_callers_own_stop(world):
    return [_stop(world, AAPL, 'SELL', 100, 138.25, 'stop'), _expressive(world, AAPL, 'SELL', 30, 'trim-beside-stop')]


def sell_through_the_long(world):
    """SELL 150 against 100 held: the reduction goes out, the opening 50 is withheld."""
    return [_expressive(world, AAPL, 'SELL', 150, 'flip')]


def buy_through_the_short(world):
    return [_expressive(world, BHP, 'BUY', 55, 'flip-cover')]


def executor_close(world):
    return [_expressive(world, AAPL, 'SELL', 100, 'orb_aapl:close:signal', owner='orb_aapl')]


def executor_time_exit_beside_its_stop(world):
    return [_stop(world, AAPL, 'SELL', 100, 138.25, 'orb_aapl:stop', owner='orb_aapl'),
            _expressive(world, AAPL, 'SELL', 100, 'orb_aapl:close:time', owner='orb_aapl')]


def direct_close(world):
    return [_direct(world, AAPL, 'SELL', 100, 'direct-close')]


def direct_limit_cover(world):
    return [_direct(world, BHP, 'BUY', 40, 'direct-limit-cover', limit=44.9)]


def direct_sale_of_a_call(world):
    """The direct path asks for a quote before it places anything, also for
    an exit that does not use one (BUG-66's subject, not this file's). For an
    instrument with no stream that is a one-time snapshot REQUEST - made by
    the function the repair edits, on the branch it leaves alone."""
    return [_direct(world, CALLS, 'SELL', 1, 'direct-call')]


def close_of_the_currency(world):
    return [_expressive(world, EURUSD, 'SELL', 20_000, 'close-eur')]


def cover_of_the_future(world):
    return [_expressive(world, ES, 'BUY', 2, 'cover-es')]


def sale_of_two_calls(world):
    return [_expressive(world, CALLS, 'SELL', 2, 'sell-calls')]


def protective_stop_for_the_short(world):
    return [_stop(world, BHP, 'BUY', 40, 49.75, 'cover-stop')]


def resize_trim(world):
    return [world.run(world.trader.resize_position(AAPL, 60.0, client_intent_id='trim-to-60'))]


def limit_close_good_till_cancelled(world):
    return [_expressive(world, AAPL, 'SELL', 100, 'limit-close',
                        spec={'order_type': 'LIMIT', 'limit_price': 151.0, 'tif': 'GTC'})]


EXITS = [plain_close, partial_close, cover_of_the_short, partial_cover, close_beside_the_callers_own_stop,
         trim_beside_the_callers_own_stop, sell_through_the_long, buy_through_the_short, executor_close,
         executor_time_exit_beside_its_stop, direct_close, direct_limit_cover, direct_sale_of_a_call,
         close_of_the_currency,
         cover_of_the_future, sale_of_two_calls, protective_stop_for_the_short, resize_trim,
         limit_close_good_till_cancelled]

# What each exit sends in the control state, read off the gateway: ('place', action, quantity, order type,
# conId, the owner the order carries) and ('cancel', which of this exit's orders, by its place). An exit that
# stopped going out, or went out as something else, fails here before any state is compared.
SENT = {
    plain_close: [('place', 'SELL', 100, 'MKT', AAPL.conId, 'proposal')],
    partial_close: [('place', 'SELL', 40, 'MKT', AAPL.conId, 'proposal')],
    cover_of_the_short: [('place', 'BUY', 40, 'MKT', BHP.conId, 'proposal')],
    partial_cover: [('place', 'BUY', 15, 'MKT', BHP.conId, 'proposal')],
    close_beside_the_callers_own_stop: [('place', 'SELL', 100, 'STP', AAPL.conId, ''), ('cancel', 1),
                                        ('place', 'SELL', 100, 'MKT', AAPL.conId, 'proposal')],
    trim_beside_the_callers_own_stop: [('place', 'SELL', 100, 'STP', AAPL.conId, ''), ('cancel', 1),
                                       ('place', 'SELL', 30, 'MKT', AAPL.conId, 'proposal')],
    sell_through_the_long: [('place', 'SELL', 100, 'MKT', AAPL.conId, 'proposal')],
    buy_through_the_short: [('place', 'BUY', 40, 'MKT', BHP.conId, 'proposal')],
    executor_close: [('place', 'SELL', 100, 'MKT', AAPL.conId, 'orb_aapl')],
    executor_time_exit_beside_its_stop: [('place', 'SELL', 100, 'STP', AAPL.conId, 'orb_aapl'), ('cancel', 1),
                                         ('place', 'SELL', 100, 'MKT', AAPL.conId, 'orb_aapl')],
    direct_close: [('place', 'SELL', 100, 'MKT', AAPL.conId, 'global')],
    direct_limit_cover: [('place', 'BUY', 40, 'LMT', BHP.conId, 'global')],
    direct_sale_of_a_call: [('place', 'SELL', 1, 'MKT', CALLS.conId, 'global')],
    close_of_the_currency: [('place', 'SELL', 20_000, 'MKT', EURUSD.conId, 'proposal')],
    cover_of_the_future: [('place', 'BUY', 2, 'MKT', ES.conId, 'proposal')],
    sale_of_two_calls: [('place', 'SELL', 2, 'MKT', CALLS.conId, 'proposal')],
    protective_stop_for_the_short: [('place', 'BUY', 40, 'STP', BHP.conId, '')],
    resize_trim: [('place', 'SELL', 40, 'MKT', AAPL.conId, '')],
    limit_close_good_till_cancelled: [('place', 'SELL', 100, 'LMT', AAPL.conId, 'proposal')],
}

# What each exit asks MARKET DATA for, in the control state. Nothing, on every door.
#
# Integration, batch 15, for fix unit D41 (BUG-66; the owner's decision 16a of 2026-12-13: "reductions wait
# for no quote"). When this table was written the direct door asked for a quote first, whatever the order:
# 'live data' and, when the instrument has no stream to answer from, one snapshot request - so the three
# direct exits read [('marketDataType', 1)], [('marketDataType', 1)] and [('marketDataType', 1),
# SNAPSHOT_OF_THE_CALLS]. D41's rule 1: "A direct order that states its quantity and only reduces (every
# `mmr close`, `sell --quantity` within the holding, a cover) requests no quote, before the lock or under it."
# The three rows stay, each with what is asked now: nothing. The comparison is the exact one it was.
SNAPSHOT_OF_THE_CALLS = ('mktData', {'conId': CALLS.conId, 'snapshot': True, 'genericTickList': ''})
ASKED_OF_MARKET_DATA = {
    direct_close: [],
    direct_limit_cover: [],
    direct_sale_of_a_call: [],
}


# ============================================================================ the record

def _reply(result):
    placed = getattr(result, 'obj', None)
    if placed is not None and not isinstance(placed, (list, tuple)):
        placed = [placed]
    return {'success': bool(result.is_success()), 'error': str(result.error) if result.error else '',
            'not_submitted': bool(getattr(result, 'not_submitted', False)),
            'warnings': [str(line) for line in (getattr(result, 'warnings', None) or [])],
            'placed': len(placed or [])}


def _by_place(broker, replies):
    """Order ids replaced by their place in this exit's sequence (1, 2, ...),
    in the frames, in the cancels and where a reply names an order - the one
    thing that is not compared as it was sent - and the connection dropped."""
    place = {}
    for kind, what, _session in broker:
        if kind == 'place':
            place.setdefault(what['orderId'], len(place) + 1)
    frames = []
    for kind, what, _session in broker:
        if kind == 'place':
            frame = {**what, 'orderId': place[what['orderId']]}
            order = dict(frame['order'])
            if order.get('parentId'):
                order['parentId'] = place.get(order['parentId'], order['parentId'])
            frame['order'] = order
            frames.append(('place', frame))
        else:
            frames.append(('cancel', place.get(what, f'not an order of this exit: {what}')))

    def named(text):
        return re.sub(r'\(order (\d+)\)', lambda m: f'(order #{place.get(int(m.group(1)), m.group(1))})', text)

    replies = [{**reply, 'error': named(reply['error']), 'warnings': [named(line) for line in reply['warnings']]}
               for reply in replies]
    return frames, replies


def drive(tmp_path, state, exit_):
    """One world: enter the state, place the exit, return what went where."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        world = World(tmp_path, monkeypatch)
        try:
            state(world)
            del world.broker[:]
            sent_before = {session.index: len(session.requests) for session in world.gateway.sessions}
            replies = [_reply(result) for result in exit_(world)]
            world.settle()
            newest = world.gateway.session
            assert all(session is newest for _kind, _what, session in world.broker), (
                'an order went out on a connection that is not the live one')
            frames, replies = _by_place(world.broker, replies)
            market_data = [(name, {k: v for k, v in detail.items() if k != 'reqId'} if name == 'mktData' else detail)
                           for session in world.gateway.sessions
                           for name, detail in session.requests[sent_before.get(session.index, 0):]
                           if name in ('mktData', 'cancelMktData', 'marketDataType')]
            return {'frames': frames, 'replies': replies, 'market_data': market_data,
                    'raw': list(world.broker), 'loop_errors': list(world.errors)}
        finally:
            world.close()


@pytest.fixture(scope='module')
def control(tmp_path_factory):
    """Every exit, placed by a trader whose publication was never refused anything."""
    return {exit_: drive(tmp_path_factory.mktemp(f'control-{exit_.__name__}'), CONTROL, exit_) for exit_ in EXITS}


def _named(functions):
    return [pytest.param(function, id=function.__name__) for function in functions]


# ============================================================================== the tests

def _summary(frames):
    out = []
    for kind, what in frames:
        if kind == 'cancel':
            out.append(('cancel', what))
        else:
            order = what['order']
            out.append(('place', order['action'], float(order['totalQuantity']), order['orderType'],
                        what['contract']['conId'], order['orderRef'].split('|mmr:', 1)[0]))
    return out


@pytest.mark.parametrize('exit_', _named(EXITS))
def test_in_the_control_state_each_exit_reaches_the_broker_as_stated(control, exit_):
    record = control[exit_]
    assert _summary(record['frames']) == [
        entry if entry[0] == 'cancel' else entry[:2] + (float(entry[2]),) + entry[3:] for entry in SENT[exit_]]
    assert all(frame['order']['account'] == 'DU_FAKE' for kind, frame in record['frames'] if kind == 'place')
    assert record['market_data'] == ASKED_OF_MARKET_DATA.get(exit_, [])
    assert record['loop_errors'] == []
    # every order that went out is one its reply stands for: a reduction placed, never an opening share
    last = record['replies'][-1]
    crossing = exit_ in (sell_through_the_long, buy_through_the_short)
    assert last['success'] is not crossing
    if crossing:
        assert last['error'].startswith('PARTIAL: flip split: reduction') and 'opening remainder' in last['error']


@pytest.mark.parametrize('state', _named(TOUCHED))
def test_in_every_state_a_refusal_leaves_each_exit_reaches_the_broker_as_in_the_control_state(
        tmp_path, control, state):
    """The frames whole - contract, action, quantity, type, prices, time in
    force, account, owner and intent, parent, transmit: every field the order
    was sent with - the cancels in their place, the replies, and that no exit
    asks market data for anything."""
    different = []
    for exit_ in EXITS:
        directory = tmp_path / exit_.__name__
        directory.mkdir()
        record = drive(directory, state, exit_)
        for what in ('frames', 'replies', 'market_data', 'loop_errors'):
            if record[what] != control[exit_][what]:
                different.append((exit_.__name__, what, record[what], control[exit_][what]))
    assert different == [], f'{len(different)} difference(s) from the control state; the first: {different[0]}'


@pytest.mark.parametrize('state', _named([CONTROL] + TOUCHED))
def test_in_every_state_each_live_stream_is_published_once_and_an_order_does_not_change_that(tmp_path, state):
    """The other half of exit safety: a holding's time exits ride this feed.
    One packet for each instrument streaming at IB reaches the publisher
    once - before the exits and after them. (Before the repair: 4, 2, 5 and
    2 copies in four of these states, and none at all in the measured worst
    case, where the broadcast was down.)"""
    with pytest.MonkeyPatch.context() as monkeypatch:
        world = World(tmp_path, monkeypatch)
        try:
            state(world)

            def copies():
                out = {}
                for contract in STREAMING[state]:
                    world.publisher.clear()
                    assert world.gateway.tick(contract.conId, bid=10.0, ask=10.2, last=10.1) == 1, (
                        f'{contract.symbol} has no one live stream')
                    world.settle()
                    out[contract.symbol] = len(world.publisher.tickers(contract.conId))
                return out

            once = {contract.symbol: 1 for contract in STREAMING[state]}
            assert world.gateway.session.streams() == {contract.conId: 1 for contract in STREAMING[state]}
            assert copies() == once
            assert plain_close(world)[0].is_success() and cover_of_the_short(world)[0].is_success()
            world.settle()
            assert copies() == once
            assert world.errors == []
        finally:
            world.close()


@pytest.mark.parametrize('state', _named([CONTROL] + TOUCHED))
def test_in_every_state_the_quote_an_order_asks_for_is_one_snapshot_request(tmp_path, state):
    """An order that needs a price (an amount to size, an opening order to
    value) asks through this door. The request is a one-time snapshot, which
    the repair leaves alone: 'live data', then ONE request for the
    instrument, answered with what IB sent - and never put on the recovery
    list, whatever that list went through."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        world = World(tmp_path, monkeypatch)
        try:
            state(world)
            session = world.gateway.session
            sent, listed = len(session.requests), dict(world.client._streaming_contracts)

            ticker = world.run(TraderServiceApi(world.trader).get_snapshot(MSFT, False))

            assert (ticker.bid, ticker.ask, ticker.last) == (QUOTE['bid'], QUOTE['ask'], QUOTE['last'])
            asked = [(name, {k: v for k, v in detail.items() if k != 'reqId'} if name == 'mktData' else detail)
                     for name, detail in session.requests[sent:]]
            assert asked == [('marketDataType', 1),
                             ('mktData', {'conId': MSFT.conId, 'snapshot': True, 'genericTickList': ''})]
            assert world.client._streaming_contracts == listed
            assert MSFT.conId not in session.streams()
        finally:
            world.close()


@pytest.mark.parametrize('exit_', _named([plain_close, cover_of_the_short, direct_close, sale_of_two_calls]))
def test_an_exit_refused_by_the_closed_socket_beside_refused_publishes_goes_out_once_the_socket_is_back(
        tmp_path, control, exit_):
    """The state in which the publishes are refused, before the reconnect.
    The exit is refused there too - by the same closed socket, with nothing
    sent and the answer saying so - and when the link is back the same exit
    under a new intent reaches the broker as in the control state."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        world = World(tmp_path, monkeypatch)
        try:
            world.gateway.down = True
            world.drop()
            world.settle()
            for contract in (AAPL, BHP, NVDA):
                with pytest.raises(ConnectionError):
                    world.publish(contract)
            del world.broker[:]

            refused = exit_(world)[-1]

            assert not refused.is_success() and refused.not_submitted is True
            assert world.broker == [], 'an order frame left the process while the socket was down'
        finally:
            world.close()
    directory = tmp_path / 'once-the-socket-is-back'
    directory.mkdir()
    record = drive(directory, refused_while_the_socket_was_down, exit_)
    assert record['frames'] == control[exit_]['frames'] and record['replies'] == control[exit_]['replies']
