"""What is sent to IB while more waits than a second has room for (trader/common/orders_first.py).

ib_async sends 45 messages a second and keeps the rest in ONE queue, first in, first out. On the paper account, 2026-12-23: an order
for one ounce of gold took 1.2 seconds, and 13 while four scans and two glances had begun just before it: about 400 requests for
market data stood in front of it. An exit would have waited as long.

The client is ib_async's own; replaced are the clock of its throttle and the socket.
"""

import contextlib
import struct
from collections import Counter
from typing import Any, Dict, List, Tuple

import pytest
from hypothesis import example, given, settings, strategies as st
from ib_async import Contract, LimitOrder, MarketOrder, _pb_msgids as ids, client as ib_client

from trader.common.ib_compat import new_ib
from trader.common.orders_first import _begins_with, ALONE, asked_for, goes_first, MANY, MORE_FOR_THE_FIRST, ORDER


class Clock:
    """The loop as the throttle knows it: its time, and what is to be called when."""

    def __init__(self) -> None:
        self.now, self.due = 1000.0, []

    def time(self) -> float:
        return self.now

    def call_at(self, when: float, what: Any, *args: Any) -> None:
        self.due.append((when, len(self.due), what, args))

    def until(self, then: float) -> None:
        for _ in range(200_000):
            ready = [each for each in self.due if each[0] <= then]
            if not ready:
                break
            first = min(ready, key=lambda each: each[:2])
            self.due.remove(first)
            self.now = max(self.now, first[0] + 1e-6)         # a loop is never early
            first[2](*first[3])
        else:
            raise AssertionError('the throttle calls itself without end')
        self.now = max(self.now, then)


class Wire:
    def __init__(self, client: Any, clock: Clock) -> None:
        self.sent: List[Tuple[float, int, bytes]] = []
        client.conn = self
        client.connState, client._apiReady, client._serverVersion = ib_client.Client.CONNECTED, True, 222
        self.client, self.clock = client, clock

    def isConnected(self) -> bool:
        return True

    def sendMsg(self, frame: bytes) -> None:
        self.sent.append((self.clock.now, struct.unpack('>I', frame[4:8])[0] - ids.PROTOBUF_MSG_ID, frame))

    def when(self, *kinds: int) -> List[float]:
        return [at for at, kind, _frame in self.sent if kind in kinds]


@pytest.fixture
def clock(monkeypatch) -> Clock:
    stand_in = Clock()
    monkeypatch.setattr(ib_client, 'getLoop', lambda: stand_in)
    return stand_in


def _wire(clock: Clock) -> Wire:
    return Wire(new_ib().client, clock)


SHARE = Contract(conId=265598, symbol='AAPL', secType='STK', exchange='SMART', currency='USD')


def _market_data(client: Any, count: int) -> None:
    for number in range(count):
        client.reqMktData(1000 + number, SHARE, '', False, False, [])


def test_an_order_does_not_wait_for_the_market_data_of_a_scan(clock):
    wire = _wire(clock)
    _market_data(wire.client, 400)
    clock.until(clock.now + 0.2)
    placed = clock.now
    wire.client.placeOrder(1, SHARE, MarketOrder('SELL', 5, tif='DAY'))
    clock.until(clock.now + 60)
    assert wire.when(ids.PLACE_ORDER)[0] - placed <= 0.01


def test_nor_does_a_cancel(clock):
    wire = _wire(clock)
    _market_data(wire.client, 400)
    placed = clock.now
    wire.client.cancelOrder(1)
    wire.client.reqGlobalCancel()
    clock.until(clock.now + 60)
    assert max(wire.when(ids.CANCEL_ORDER, ids.REQ_GLOBAL_CANCEL)) - placed <= 0.01


def test_a_bracket_and_the_question_before_it_go_in_the_first_second(clock):
    wire = _wire(clock)
    _market_data(wire.client, 400)
    placed = clock.now
    for number, order in enumerate([LimitOrder('BUY', 5, 10.0, tif='DAY', whatIf=True), *(LimitOrder('BUY', 5, 10.0, tif='DAY', parentId=parent) for parent in (0, 2, 2))]):
        wire.client.placeOrder(number + 1, SHARE, order)
    clock.until(clock.now + 60)
    assert wire.when(ids.PLACE_ORDER) == [placed] * 4


def test_the_kind_of_quotes_stands_where_it_was_given(clock):
    """`reqMarketDataType(1)` for one that is to be live came before those that wait for delayed quotes, had it been let through."""
    wire = _wire(clock)
    wire.client.reqMarketDataType(3)
    _market_data(wire.client, 100)
    wire.client.reqMarketDataType(1)
    wire.client.reqMktData(9999, SHARE, '', True, False, [])
    clock.until(clock.now + 60)
    kinds = [kind for _at, kind, _frame in wire.sent]
    assert kinds == [ids.REQ_MARKET_DATA_TYPE, *[ids.REQ_MKT_DATA] * 100, ids.REQ_MARKET_DATA_TYPE, ids.REQ_MKT_DATA]


# ── against ib_async's own queue ─────────────────────────────────────────────

ASK = {
    'order': lambda client, n: client.placeOrder(n, SHARE, MarketOrder('SELL', n, tif='DAY')), 'cancel': lambda client, n: client.cancelOrder(n),
    'positions': lambda client, _n: client.reqPositions(), 'details': lambda client, n: client.reqContractDetails(n, SHARE),
    'quote': lambda client, n: client.reqMktData(n, SHARE, '', False, False, []), 'kind': lambda client, n: client.reqMarketDataType(1 + n % 4), 'no quote': lambda client, n: client.cancelMktData(n)}
STEPS = st.lists(st.tuples(st.sampled_from(sorted(ASK)), st.integers(1, 60), st.sampled_from([0.0, 0.0, 0.0, 0.01, 0.4, 1.0, 3.0])), max_size=14)


def _played(plays: Any, steps: List[Tuple[str, int, float]], own: bool) -> Wire:
    clock = Clock()
    plays.setattr(ib_client, 'getLoop', lambda: clock)
    ib = new_ib()
    if not own:
        ib.client.__class__ = ib_client.Client
    wire, number = Wire(ib.client, clock), 0
    for what, times, pause in steps:
        for _ in range(times):
            number += 1
            ASK[what](wire.client, number)
        clock.until(clock.now + pause)
    clock.until(clock.now + 120)
    return wire


@settings(max_examples=300, deadline=None)
@given(STEPS)
def test_every_message_is_sent_once_as_it_was_and_no_order_later_than_before(steps):
    with pytest.MonkeyPatch.context() as plays:
        ours, before = _played(plays, steps, True), _played(plays, steps, False)
    assert type(ours.client).__name__ == 'OrdersFirst' and type(before.client) is ib_client.Client and not ours.client.transportState().queuedFrames
    assert Counter(frame for *_, frame in ours.sent) == Counter(frame for *_, frame in before.sent)
    kinds = {frame: goes_first(frame[4:]) for *_, frame in ours.sent}
    for kind in set(kinds.values()):                          # in each queue the sequence is the one in which they were given
        assert [frame for *_, frame in ours.sent if kinds[frame] == kind] == [frame for *_, frame in before.sent if kinds[frame] == kind]
    orders = [[at for at, _kind, frame in wire.sent if kinds[frame]] for wire in (ours, before)]
    assert all(now <= then + 1e-3 for now, then in zip(*orders))
    times = [at for at, *_ in ours.sent]                       # never as many as the 50 a second at which IBKR ends the connection
    assert all(later - first >= 1.0 for first, later in zip(times, times[49:]))
    rest = [at for at, _kind, frame in ours.sent if not kinds[frame]]
    assert all(later - first >= 1.0 for first, later in zip(rest, rest[45:]))


@settings(max_examples=60, deadline=None)
@given(st.lists(st.tuples(st.sampled_from(['order', 'cancel']), st.integers(1, 60), st.sampled_from([0.0, 0.3, 2.0])), max_size=8))
def test_orders_alone_go_in_their_sequence_and_no_later(steps):
    with pytest.MonkeyPatch.context() as plays:
        ours, before = _played(plays, steps, True).sent, _played(plays, steps, False).sent
    assert [frame for *_, frame in ours] == [frame for *_, frame in before] and all(now[0] <= then[0] + 1e-3 for now, then in zip(ours, before))


@settings(max_examples=200, deadline=None)
@given(st.lists(st.tuples(st.sampled_from(sorted(ASK)), st.integers(1, 4), st.sampled_from([0.0, 0.1, 0.4])), max_size=11))
def test_while_nothing_waits_it_is_ib_asyncs_own_to_the_message_and_to_the_moment(steps):
    with pytest.MonkeyPatch.context() as plays:
        ours, before = _played(plays, steps, True), _played(plays, steps, False)
    assert ours.sent == before.sent and before.client.tally.mostQueued == 0


def test_without_a_limit_nothing_waits(clock):
    wire = _wire(clock)
    wire.client.MaxRequests = 0
    _market_data(wire.client, 300)
    assert len(wire.sent) == 300 and not wire.client.transportState().queuedFrames


def test_the_connection_of_the_trader_has_it():
    from trader.common.orders_first import OrdersFirst
    from trader.listeners.ibreactive import IBAIORx
    assert type(IBAIORx('127.0.0.1', 0, 7).ib.client) is OrdersFirst


def test_what_goes_first_is_what_an_exit_waits_for():
    from trader.common.orders_first import FIRST
    names = {name for name in dir(ids) if name.isupper() and name != 'PROTOBUF_MSG_ID' and getattr(ids, name) in FIRST}
    assert {'PLACE_ORDER', 'CANCEL_ORDER', 'REQ_GLOBAL_CANCEL', 'REQ_ALL_OPEN_ORDERS', 'REQ_OPEN_ORDERS', 'REQ_POSITIONS', 'REQ_EXECUTIONS', 'REQ_COMPLETED_ORDERS'} <= names
    assert not {name for name in names if 'MKT' in name or 'HISTORICAL' in name or 'MARKET_DATA' in name or 'CONTRACT' in name}


# ── what an order reads, one that is asked for alone, and many ───────────────
#
# On the paper account, 2026-12-24: a contract lookup took 0.4 seconds alone and 4.7 beside three scans and two glances, and an order in an instrument
# without a stream waits for its price as long.

WHOSE = {'an order': ORDER, 'alone': ALONE, 'many': MANY}
MIXED = st.lists(st.tuples(st.sampled_from(sorted(WHOSE)), st.sampled_from(sorted(ASK)), st.integers(1, 60), st.sampled_from([0.0, 0.0, 0.0, 0.01, 0.05, 0.4, 1.0, 3.0])), max_size=14)


def _mixed(plays: Any, steps: List[Tuple[str, str, int, float]], own: bool) -> Tuple[Wire, Dict[bytes, str]]:
    """As ``_played``, for one after another of them. A `no quote` is of a quote that somebody has asked for, whoever that was."""
    clock = Clock()
    plays.setattr(ib_client, 'getLoop', lambda: clock)
    ib = new_ib()
    if not own:
        ib.client.__class__ = ib_client.Client
    wire, number, whose_is, quotes = Wire(ib.client, clock), 0, {}, []
    given, moments, real = [], [], ib.client.sendProto

    def told(what: int, body: bytes) -> None:
        given.append(ib.client._prefix(struct.pack('>I', what + ids.PROTOBUF_MSG_ID) + body))
        moments.append((clock.now, given[-1]))
        real(what, body)
    ib.client.sendProto = told
    for whose, what, times, pause in steps:
        for _ in range(times):
            number += 1
            of = number
            if what == 'no quote':
                if not quotes:
                    continue
                of = quotes.pop(0)
            if what == 'quote':
                quotes.append(number)
            with asked_for(WHOSE[whose]):
                ASK[what](wire.client, of)
            whose_is[given[-1]] = whose
        clock.until(clock.now + pause)
    clock.until(clock.now + 300)
    wire.given, wire.moments = given, moments
    return wire, whose_is


def _kinds(frames: List[bytes]) -> Dict[int, int]:
    """Of each quote, by its number: what kind of quotes the connection had been asked for when it went out."""
    kind, of = 1, {}
    for frame in frames:
        what, number = struct.unpack('>I', frame[4:8])[0] - ids.PROTOBUF_MSG_ID, _begins_with(frame[4:])
        if what == ids.REQ_MARKET_DATA_TYPE:
            kind = number
        elif what == ids.REQ_MKT_DATA:
            of[number] = kind
    return of


@settings(max_examples=400, deadline=None)
@given(MIXED)
def test_whoever_asks_each_message_goes_out_once_and_each_quote_is_of_the_kind_it_was_asked_as(steps):
    with pytest.MonkeyPatch.context() as plays:
        (ours, whose), (before, _) = _mixed(plays, steps, True), _mixed(plays, steps, False)
    sent, told = [frame for *_, frame in ours.sent], ids.REQ_MARKET_DATA_TYPE
    assert ours.given == before.given == [frame for *_, frame in before.sent] and not ours.client.transportState().queuedFrames
    differ = (Counter(sent) - Counter(ours.given)) + (Counter(ours.given) - Counter(sent))
    assert {struct.unpack('>I', frame[4:8])[0] - ids.PROTOBUF_MSG_ID for frame in differ} <= {told}          # said again where it is needed, and not said where it is not
    assert _kinds(sent) == _kinds(ours.given)                                  # what one queue would have made of them
    place = {frame: at for at, frame in enumerate(sent) if struct.unpack('>I', frame[4:8])[0] - ids.PROTOBUF_MSG_ID != told}
    asked = {_begins_with(frame[4:]): place[frame] for frame in place if struct.unpack('>I', frame[4:8])[0] - ids.PROTOBUF_MSG_ID == ids.REQ_MKT_DATA}
    assert all(asked[_begins_with(frame[4:])] < at for frame, at in place.items() if struct.unpack('>I', frame[4:8])[0] - ids.PROTOBUF_MSG_ID == ids.CANCEL_MKT_DATA)
    delayed = {number for number, kind in _kinds(ours.given).items() if kind in (3, 4)}
    for each in WHOSE:                                                         # of one and the same the sequence stays; a `no quote` goes with its quote, and one of delayed prices with many
        mine = [frame for frame in ours.given if whose[frame] == each and frame in place and not goes_first(frame[4:]) and struct.unpack('>I', frame[4:8])[0] - ids.PROTOBUF_MSG_ID != ids.CANCEL_MKT_DATA
                and not (struct.unpack('>I', frame[4:8])[0] - ids.PROTOBUF_MSG_ID == ids.REQ_MKT_DATA and _begins_with(frame[4:]) in delayed)]
        assert mine == sorted(mine, key=place.__getitem__)
    times = [at for at, *_ in ours.sent]
    assert all(later - first >= 1.0 for first, later in zip(times, times[49:]))
    rest = [at for at, _kind, frame in ours.sent if not goes_first(frame[4:])]
    assert all(later - first >= 1.0 for first, later in zip(rest, rest[45:]))


@settings(max_examples=200, deadline=None)
@given(MIXED)
def test_four_orders_a_second_go_at_once_whatever_is_asked_and_more_of_them_no_later_than_in_one_queue(steps):
    """An exit is one message, one with its question and two legs four."""
    with pytest.MonkeyPatch.context() as plays:
        (ours, _), (before, _) = _mixed(plays, steps, True), _mixed(plays, steps, False)
    orders = [[at for at, _kind, frame in wire.sent if goes_first(frame[4:])] for wire in (ours, before)]
    assert len(orders[0]) == len(orders[1]) and all(now <= then + 1e-3 for now, then in zip(*orders))
    given = [at for at, frame in ours.moments if goes_first(frame[4:])]
    assert all(at - asked <= 1e-3 for number, (asked, at) in enumerate(zip(given, orders[0]))
               if number < MORE_FOR_THE_FIRST or asked - orders[0][number - MORE_FOR_THE_FIRST] >= 1.0)


@settings(max_examples=100, deadline=None)
@given(STEPS, st.sampled_from(['an order', 'alone']))
def test_with_nothing_of_many_the_rest_goes_as_in_one_queue(steps, whose):
    """To the message and to the moment, but for what goes first: as it was."""
    steps = [(whose, *step) for step in steps if step[0] not in ('order', 'cancel', 'positions')]
    with pytest.MonkeyPatch.context() as plays:
        (ours, _), (before, _) = _mixed(plays, steps, True), _mixed(plays, steps, False)
    assert [frame for *_, frame in ours.sent] == [frame for *_, frame in before.sent]
    assert all(abs(now[0] - then[0]) < 1e-3 for now, then in zip(ours.sent, before.sent))


def _scans(client: Any, count: int, first: int = 1000) -> None:
    with asked_for(MANY):
        for number in range(count):
            client.reqMktData(first + number, SHARE, '', True, False, [])


@pytest.mark.parametrize('whose', ['an order', 'alone'])
@pytest.mark.parametrize('after', [0.0, 0.3, 0.99, 1.9])
def test_a_price_does_not_wait_for_the_prices_of_a_scan(clock, whose, after):
    wire = _wire(clock)
    wire.client.reqMarketDataType(1)
    _scans(wire.client, 400)
    clock.until(clock.now + after)
    asked = clock.now
    with asked_for(WHOSE[whose]):
        wire.client.reqMarketDataType(1)
        wire.client.reqContractDetails(1, SHARE)
        wire.client.reqMktData(2, SHARE, '', True, False, [])
    clock.until(clock.now + 60)
    went = next(at for at, _kind, frame in wire.sent if _begins_with(frame[4:]) == 2 and _kind == ids.REQ_MKT_DATA)
    assert went - asked <= 1.01, went - asked                                  # when the second of the 45 before it is over; in one queue after up to eight more


def test_whatever_else_is_asked_for_many_go_on(clock):
    """Somebody who asks for one thing after another, as fast as they go, does not keep a scan from its prices."""
    wire = _wire(clock)
    begun = clock.now
    _scans(wire.client, 40)
    for number in range(200):
        for more in range(5):
            wire.client.reqContractDetails(10_000 + 10 * number + more, SHARE)
        clock.until(clock.now + 0.05)
    assert wire.when(ids.REQ_MKT_DATA)[-1] - begun <= 40 / 20 + 0.3


@pytest.mark.parametrize('whose', ['alone', 'an order'])
def test_five_scans_have_their_prices_in_time_whatever_else_is_asked_for(clock, whose):
    """Forty lookups a second beside them: with five of the 45 for many, half of the two hundred prices came after the fifteen seconds that a quote waits (the 33rd review)."""
    wire = _wire(clock)
    begun = clock.now
    _scans(wire.client, 200)
    for number in range(600):
        with asked_for(WHOSE[whose]):
            for more in range(2):
                wire.client.reqContractDetails(10_000 + 10 * number + more, SHARE)
        clock.until(clock.now + 0.05)
    assert wire.when(ids.REQ_MKT_DATA)[-1] - begun <= 10.1


@settings(max_examples=600, deadline=None)
@example([('alone', 'details', 2, 0.93), ('alone', 'details', 43, 0.0), ('an order', 'quote', 1, 0.02), ('many', 'quote', 40, 3.0)])        # the 41st review: 0.93 s later
@example([('many', 'quote', 40, 1.27), ('alone', 'quote', 13, 0.005), ('many', 'quote', 17, 0.005), ('an order', 'quote', 1, 3.0)])           # the 42nd: 0.45 s
@example([('alone', 'quote', 1, 0.8), ('many', 'quote', 43, 0.01), ('alone', 'details', 1, 0.01), ('an order', 'quote', 1, 3.0)])              # the 43rd: a sale's lookup 0.8 s
@example([('many', 'quote', 178, 2.1), ('alone', 'quote', 1, 0.1), ('an order', 'details', 1, 5.0)])                                          # the 45th: the stream that an order's price comes from
@example([('many', 'quote', 40, 1.01), ('alone', 'quote', 7, 0.01), ('alone', 'cancel', 25, 0.01), ('alone', 'order', 1, 3.0)])               # and an exit 0.5 s
@given(MIXED)
def test_only_the_sequence_is_another_and_nothing_goes_later_but_what_is_asked_for_by_the_dozen(steps):
    """Something goes at each moment at which something went in one queue, of what goes first and of the rest; so an exit goes when it went, and
    everything but what is asked for by the dozen when it did or before: what an order waits for may be somebody else's. In one queue: with everything asked for by nobody in particular."""
    with pytest.MonkeyPatch.context() as plays:
        ours, whose = _mixed(plays, steps, True)
        plays.setitem(WHOSE, 'many', ALONE)
        plays.setitem(WHOSE, 'an order', ALONE)
        before, _ = _mixed(plays, steps, True)
    assert ours.given == before.given
    assert [(at, goes_first(frame[4:])) for at, _kind, frame in ours.sent] == [(at, goes_first(frame[4:])) for at, _kind, frame in before.sent]
    assert [each for each in ours.sent if goes_first(each[2][4:])] == [each for each in before.sent if goes_first(each[2][4:])]
    then = {frame: at for at, _kind, frame in before.sent}                     # each has a number of its own, but for the word for the kind of quotes;
    no_reads = (ids.REQ_MARKET_DATA_TYPE, ids.CANCEL_MKT_DATA)                 # and that a quote is not wanted stays with the quote, which somebody else may have asked for
    assert all(at <= then[frame] for at, kind, frame in ours.sent if whose[frame] != 'many' and kind not in no_reads)


@pytest.mark.parametrize('most', [5, 20, 45])
def test_what_an_order_reads_comes_whatever_the_limit_is(clock, most):
    """Twenty of the second for many were all of it, with a limit of twenty (the 41st review)."""
    wire = _wire(clock)
    wire.client.MaxRequests = most
    _scans(wire.client, 8 * most)
    clock.until(clock.now + 0.5)
    asked = clock.now
    with asked_for(ORDER):
        wire.client.reqContractDetails(1, SHARE)
    wire.client.reqContractDetails(2, SHARE)
    clock.until(clock.now + 60)
    assert max(wire.when(ids.REQ_CONTRACT_DATA)) - asked <= 1.01


@pytest.mark.parametrize('kind', ['cancels', 'quotes'])
def test_one_that_cannot_be_written_does_not_keep_the_others(clock, kind):
    """The fifth cancel of nine raised, and the four after it stayed for as long as nobody asked for anything else (the 41st review). It is not sent again: IB may have it."""
    wire = _wire(clock)
    wire.client.reqMarketDataType(1)
    _market_data(wire.client, 44)
    for number in range(9):
        wire.client.cancelOrder(number) if kind == 'cancels' else wire.client.reqMktData(5000 + number, SHARE, '', True, False, [])
    write, tried = wire.sendMsg, []

    def broken(frame: bytes) -> None:
        tried.append(frame)
        if len(tried) == 2:
            raise ConnectionError('it could not be written')
        write(frame)
    waiting, wire.sendMsg = wire.client.transportState().queuedFrames, broken
    with pytest.raises(ConnectionError):                                       # the loop reports it, as it did
        clock.until(clock.now + 20)
    clock.until(clock.now + 20)
    assert waiting and len(tried) == waiting == len(set(tried)) and not wire.client.transportState().queuedFrames


def test_what_is_asked_for_alone_does_not_push_a_scan_back_for_an_order_that_waits_behind_it(clock):
    """Ten scans, and in each second twelve single quotes and the lookup of an order after them: the last request of the scans went out after 17 seconds, and a quote
    is waited for fifteen (the 44th review)."""
    wire = _wire(clock)
    begun = clock.now
    _scans(wire.client, 400)
    for second in range(15):
        clock.until(begun + second + 0.25)
        for number in range(12):
            wire.client.reqMarketDataType(1)
            wire.client.reqMktData(20_000 + 100 * second + number, SHARE, '', True, False, [])
        clock.until(begun + second + 0.35)
        with asked_for(ORDER):
            wire.client.reqContractDetails(30_000 + second, SHARE)
    clock.until(clock.now + 60)
    out = [at for at, kind, frame in wire.sent if kind == ids.REQ_MKT_DATA and _begins_with(frame[4:]) < 20_000]
    assert len(out) == 400 and out[-1] - begun <= 13.1


@pytest.mark.parametrize('scans, after', [(400, 3.5), (400, 5.5), (800, 0.5), (800, 9.5)])
def test_what_an_order_reads_does_not_wait_behind_scans_that_have_waited_for_long(clock, scans, after):
    """In one queue it went out with the last of them, after up to fourteen seconds more."""
    wire = _wire(clock)
    _scans(wire.client, scans)
    clock.until(clock.now + after)
    wire.client.reqContractDetails(2, SHARE)                                   # somebody else's
    asked = clock.now
    with asked_for(ORDER):
        wire.client.reqContractDetails(1, SHARE)
    clock.until(clock.now + 60)
    assert wire.when(ids.REQ_CONTRACT_DATA)[1] - asked <= 0.51


@pytest.mark.parametrize('scans, a_second, delayed, within', [(5, 24, True, 4.4), (5, 24, False, 6.1), (16, 26, False, 14.4)])
def test_nor_does_a_crowd_of_scans_beside_many_questions_wait_much_longer_than_in_one_queue(clock, scans, a_second, delayed, within):
    """Of forty names each. In one queue they were out after 4.35 and 14.35 s (the 34th review)."""
    wire = _wire(clock)
    begun = clock.now
    with asked_for(MANY):
        wire.client.reqMarketDataType(3 if delayed else 1)
    _scans(wire.client, 40 * scans)
    for number in range(30 * a_second):
        if delayed:                                            # one live quote after the other
            wire.client.reqMarketDataType(1)
            wire.client.reqMktData(20_000 + number, SHARE, '', True, False, [])
        else:
            wire.client.reqContractDetails(20_000 + number, SHARE)
        clock.until(clock.now + 1 / a_second)
    clock.until(clock.now + 60)
    out = [at for at, kind, frame in wire.sent if kind == ids.REQ_MKT_DATA and 1000 <= _begins_with(frame[4:]) < 1000 + 40 * scans]
    assert len(out) == 40 * scans and out[-1] - begun <= within, out[-1] - begun
    kinds = _kinds([frame for *_, frame in wire.sent])
    assert all(kind == (3 if delayed and number < 20_000 else 1) for number, kind in kinds.items())


def _served(wire: Wire, after: float = 0.3) -> Dict[int, int]:
    """Of each quote the kind that IB gives it: it looks at the word when it serves the quote, and not when it gets it (paper, 2026-12-23)."""
    words = [(at, _begins_with(frame[4:])) for at, kind, frame in wire.sent if kind == ids.REQ_MARKET_DATA_TYPE]
    return {_begins_with(frame[4:]): next((word for said, word in reversed(words) if said <= at + after), 1) for at, kind, frame in wire.sent if kind == ids.REQ_MKT_DATA}


@settings(max_examples=200, deadline=None)
@example([('many', 'details', 81, 0.0), ('alone', 'details', 60, 0.0), ('alone', 'details', 40, 0.0)])
@given(MIXED)
def test_no_request_of_a_scan_goes_out_more_than_three_seconds_later_for_what_is_asked_alone(steps):
    steps = [step for step in steps if step[0] != 'an order' and step[1] not in ('order', 'cancel', 'positions', 'kind', 'no quote')]
    with pytest.MonkeyPatch.context() as plays:
        (ours, whose), (before, _) = _mixed(plays, steps, True), _mixed(plays, steps, False)
    then = {frame: at for at, _kind, frame in before.sent}
    assert all(at <= then[frame] + 3.0 for at, _kind, frame in ours.sent if whose[frame] == 'many')


OF_ANOTHER_KIND = st.lists(st.tuples(st.sampled_from(sorted(WHOSE)), st.sampled_from(sorted(set(ASK) - {'order', 'cancel', 'positions'})), st.integers(1, 60),
                                     st.sampled_from([0.0, 0.0, 0.01, 0.05, 0.4, 1.0, 3.0])), max_size=14)


@settings(max_examples=400, deadline=None)
@given(OF_ANOTHER_KIND)
def test_while_quotes_of_another_kind_are_asked_for_there_is_one_queue(steps):
    """To the message and to the moment. IB looks at the word when it serves a quote: whatever went before another took the word from it, or gave it its own - to
    a stream for as long as that lasted (four rounds of the review)."""
    steps = [('alone', 'delayed', 1, 0.0), *steps]
    with pytest.MonkeyPatch.context() as plays:
        plays.setitem(ASK, 'delayed', lambda client, _n: client.reqMarketDataType(3))
        plays.setitem(ASK, 'kind', lambda client, n: client.reqMarketDataType(2 + n % 3))        # and never live again
        (ours, _), (before, _) = _mixed(plays, steps, True), _mixed(plays, steps, False)
    assert [frame for *_, frame in ours.sent] == [frame for *_, frame in before.sent]
    assert all(abs(now[0] - then[0]) < 1e-3 for now, then in zip(ours.sent, before.sent))


@pytest.mark.parametrize('in_front', [0, 45, 200])
def test_nothing_goes_between_a_stream_of_delayed_prices_and_its_two_words(clock, in_front):
    """3, the request, 1: the owner's specification of a stream. In the midst of a scan the last word of it was left out once, and the stream was one of delayed
    prices where it is refused as not subscribed (the 35th review)."""
    wire = _wire(clock)
    for number in range(in_front):
        wire.client.reqContractDetails(5000 + number, SHARE)
    _scans(wire.client, 15)
    clock.until(clock.now + 0.01)
    wire.client.reqMarketDataType(3)
    wire.client.reqMktData(2, SHARE, '', False, False, [])
    wire.client.reqMarketDataType(1)
    with asked_for(ORDER):
        wire.client.reqMktData(3, SHARE, '', True, False, [])
    clock.until(clock.now + 60)
    told = [(kind, _begins_with(frame[4:])) for _at, kind, frame in wire.sent if kind != ids.REQ_CONTRACT_DATA]
    assert told[-4:] == [(ids.REQ_MARKET_DATA_TYPE, 3), (ids.REQ_MKT_DATA, 2), (ids.REQ_MARKET_DATA_TYPE, 1), (ids.REQ_MKT_DATA, 3)]
    assert len(told) == 19 and _served(wire)[3] == 1


@pytest.mark.parametrize('in_front', [0, 45])
def test_a_live_stream_in_the_midst_of_a_scan_of_delayed_prices_is_a_live_one(clock, in_front):
    """The word of the scan came 22 ms after it and IB looks at it 300 ms later: an exit was sized on what that stream said (the 34th and 35th review)."""
    wire = _wire(clock)
    for number in range(in_front):
        wire.client.reqContractDetails(5000 + number, SHARE)
    with asked_for(MANY):
        wire.client.reqMarketDataType(3)
    _scans(wire.client, 15)
    clock.until(clock.now + 0.01)
    wire.client.reqMarketDataType(1)
    wire.client.reqMktData(2, SHARE, '', False, False, [])
    clock.until(clock.now + 60)
    assert _served(wire)[2] == 1 and wire.sent[-1][1] == ids.REQ_MKT_DATA


def test_after_that_an_order_goes_before_a_scan_again(clock):
    wire = _wire(clock)
    wire.client.reqMarketDataType(3)
    wire.client.reqMktData(2, SHARE, '', True, False, [])
    clock.until(clock.now + 3.0)
    wire.client.reqMarketDataType(1)
    _scans(wire.client, 200)
    clock.until(clock.now + 0.5)
    asked = clock.now
    with asked_for(ORDER):
        wire.client.reqMarketDataType(1)
        wire.client.reqMktData(3, SHARE, '', True, False, [])
    clock.until(clock.now + 60)
    assert next(at for at, kind, frame in wire.sent if kind == ids.REQ_MKT_DATA and _begins_with(frame[4:]) == 3) - asked <= 0.51           # in one queue: four seconds


def test_what_is_not_wanted_any_more_is_said_after_it_was_asked_for(clock):
    wire = _wire(clock)
    _scans(wire.client, 100)
    wire.client.cancelMktData(1099)                                            # by whoever cleans up, and that waits for nothing
    wire.client.cancelMktData(1000)                                            # this one is out already
    assert len(wire.sent) == 45
    clock.until(clock.now + 60)
    numbers = [(kind, _begins_with(frame[4:])) for _at, kind, frame in wire.sent]
    assert numbers.index((ids.REQ_MKT_DATA, 1099)) < numbers.index((ids.CANCEL_MKT_DATA, 1099)) and numbers[45] == (ids.CANCEL_MKT_DATA, 1000)


def test_who_asks_when_a_scans_request_was_sent_is_told_that(clock):
    wire = _wire(clock)
    _scans(wire.client, 90)
    scan = wire.client.mark()
    wire.client.reqContractDetails(1, SHARE)
    alone = wire.client.mark()
    assert wire.client.sent_ago(scan) is None and wire.client.sent_ago(alone) is None
    clock.until(clock.now + 3.0)
    assert 0.9 <= wire.client.sent_ago(scan) <= 1.1 and 1.9 <= wire.client.sent_ago(alone) <= 2.1       # the later one went before it
    wire.client.reset()
    assert wire.client.sent_ago(scan) == float('inf')


@pytest.mark.parametrize('ask, whose', [
    (lambda rx, some: rx.get_snapshots_batch(some, False), 'many'), (lambda rx, some: rx.get_snapshots_batch(some[:1], False), 'alone'),
    (lambda rx, some: rx.get_glance(some), 'many'), (lambda rx, some: rx.get_glance(some[:1]), 'alone'),
    (lambda rx, some: rx.get_history_bars(some[0]), 'many'), (lambda rx, some: rx.get_snapshot(some[0]), 'alone')])
def test_what_is_asked_for_by_the_dozen_is_of_many(ask, whose):
    assert _stood_in(lambda wire, some: ask(wire.rx, some)) == {WHOSE[whose]}


def _stood_in(ask: Any) -> set:
    """In which queues what is asked of IB in ``ask`` stands."""
    import asyncio
    from snapshot_path_harness import Wire as RealWire, run_virtual, stock
    from trader.common import orders_first

    async def main() -> set:
        wire, stood = RealWire(), set()
        real = wire.ib.client.sendMsg

        def seen(message: Any) -> None:
            if message and not goes_first(message):
                stood.add(orders_first._WHOSE.get())
            real(message)
        wire.ib.client.sendMsg = seen
        pending = asyncio.ensure_future(ask(wire, [stock(1, 'AAPL'), stock(2, 'MSFT')]))
        await asyncio.sleep(2.0)
        pending.cancel()
        return stood
    return run_virtual(main)


@pytest.mark.parametrize('ask', [
    lambda trader, one: trader._quote_for_order(one), lambda trader, one: trader.opening_quote(one), lambda trader, one: trader._learn_the_price_unit(one)])
def test_what_an_order_reads_stands_before_that(ask):
    from trader.trading.trading_runtime import Trader

    async def through_the_trader(wire: Any, some: list) -> None:
        trader = Trader.__new__(Trader)
        trader.client = wire.rx
        some[0].currency = 'GBP'                             # whose unit is asked for
        await ask(trader, some[0])
    assert _stood_in(through_the_trader) == {ORDER}


def test_and_so_does_its_quote_before_it_has_the_lock():
    from trader.trading.trading_runtime import Trader

    async def through_the_trader(wire: Any, some: list) -> None:
        trader = Trader.__new__(Trader)
        trader.client = wire.rx
        async with trader._quote_read_before_the_lock(some[0], True):
            pass
    assert _stood_in(through_the_trader) == {ORDER}


def test_the_word_for_it_ends_where_it_is_said_to_end():
    from trader.common import orders_first
    assert orders_first._WHOSE.get() == ALONE
    with asked_for(MANY):
        with asked_for(ORDER):
            assert orders_first._WHOSE.get() == ORDER
        assert orders_first._WHOSE.get() == MANY
    with contextlib.suppress(KeyError), asked_for(MANY):
        raise KeyError
    assert orders_first._WHOSE.get() == ALONE


# ── the twentieth review ─────────────────────────────────────────────────────

def test_the_read_of_the_working_orders_is_not_kept_from_ib_by_lookups_and_previews(clock):
    """It is given up after five seconds, and from then on an order of another client that has ended holds shares until the next connection: an exit of 100
    went out as one of 60, or not at all."""
    wire = _wire(clock)
    for number in range(224):
        wire.client.reqContractDetails(number, SHARE)
    asked = clock.now
    wire.client.reqAllOpenOrders()
    for number in range(6):
        clock.until(clock.now + 0.5)
        wire.client.placeOrder(number + 1, SHARE, LimitOrder('BUY', 5, 10.0, tif='DAY', whatIf=True))
    clock.until(clock.now + 60)
    assert wire.when(ids.REQ_ALL_OPEN_ORDERS)[0] - asked <= 0.01


def test_lookups_do_not_keep_a_new_stream_from_ib(clock):
    wire = _wire(clock)
    _market_data(wire.client, 45)
    asked = clock.now
    wire.client.reqMktData(7777, SHARE, '', False, False, [])
    for second in range(20):
        for number in range(45):
            wire.client.reqContractDetails(10_000 + 100 * second + number, SHARE)
        clock.until(clock.now + 1.0)
    clock.until(clock.now + 60)
    assert wire.when(ids.REQ_MKT_DATA)[45] - asked <= 1.1


def test_what_is_written_slowly_counts_from_when_it_was_written(clock):
    """Seventy-five in a second, where every one of a flush had the time of the first."""
    wire = _wire(clock)
    real = wire.sendMsg

    def slowly(frame: bytes) -> None:
        clock.now += 0.01 if 45 <= len(wire.sent) < 90 else 1e-5              # the second flush, all of it in one call
        real(frame)
    wire.sendMsg = slowly
    _market_data(wire.client, 135)
    for number in range(4):
        clock.until(clock.now + 0.3)
        wire.client.placeOrder(number + 1, SHARE, MarketOrder('SELL', 5, tif='DAY'))
    clock.until(clock.now + 60)
    times = [at for at, *_ in wire.sent]
    assert len(times) == 139 and all(later - first >= 1.0 for first, later in zip(times, times[49:]))


def test_who_asks_when_it_was_sent_is_told_that_and_not_when_it_was_given(clock):
    wire = _wire(clock)
    _market_data(wire.client, 100)
    number = wire.client.mark()
    assert wire.client.sent_ago(number) is None
    clock.until(clock.now + 2.5)
    ago = wire.client.sent_ago(number)
    assert ago is not None and 0.4 <= ago <= 0.6 and wire.client.sent_ago(wire.client.mark()) is not None
    clock.until(clock.now + 1000)
    _market_data(wire.client, 1)
    wire.client.mark()
    assert wire.client.sent_ago(number) == float('inf')         # nobody has to remember it for longer than IB's rules last
    wire.client.reset()
    assert wire.client.sent_ago(number) == float('inf')


def _recorded(wire: Any) -> List[Tuple[float, int]]:
    """When each frame of a ``snapshot_path_harness.Wire`` was written, on the loop's clock."""
    from snapshot_path_harness import now
    written, real = [], wire.ib.client.conn.sendMsg

    def tap(frame: bytes) -> None:
        written.append((now(), struct.unpack('>I', frame[4:8])[0] - ids.PROTOBUF_MSG_ID))
        real(frame)
    wire.ib.client.conn.sendMsg = tap
    return written


def test_delayed_data_are_accepted_until_ib_has_served_the_request_however_long_it_waited():
    """The three seconds ran from the moment at which it was given: behind hundreds of others the request and the end of them reached IB together."""
    import asyncio
    from snapshot_path_harness import Wire as RealWire, run_virtual, stock
    from trader.listeners.ibreactive import IBAIORx

    async def main() -> List[Tuple[float, int]]:
        wire = RealWire()
        written = _recorded(wire)
        for number in range(200):
            wire.ib.client.reqContractDetails(5000 + number, SHARE)
        pending = asyncio.ensure_future(wire.rx.get_snapshot(stock(4036812, 'BHP', 'AUD', 'ASX', 'ASX'), delayed=True))
        await asyncio.sleep(12.0)
        pending.cancel()
        return written
    written = run_virtual(main)
    asked, back = next(at for at, kind in written if kind == ids.REQ_MKT_DATA), [at for at, kind in written if kind == ids.REQ_MARKET_DATA_TYPE][-1]
    assert asked >= written[0][0] + 3.9 and 0.0 <= back - asked - IBAIORx.DELAYED_HELD_S <= 0.5


@pytest.mark.parametrize('what, cost', [('TRADES', 1), ('BID_ASK', 2)])
@pytest.mark.parametrize('in_front, slow', [(200, 0.0), (0, 0.02)])
def test_history_is_counted_from_when_ib_hears_it(what, cost, in_front, slow):
    """Five of one instrument in two seconds: they were counted as they were given, waited behind others, and reached IB together; and one that takes a
    moment to be written was counted from before it."""
    import asyncio
    from snapshot_path_harness import Wire as RealWire, run_virtual, stock
    from trader.listeners.history_requests import HistoryRequests

    async def main() -> List[Tuple[float, int]]:
        wire = RealWire()
        written, history, real, first = _recorded(wire), HistoryRequests(wire.ib), wire.ib.client.conn.sendMsg, [True]

        def slowly(frame: bytes) -> None:
            if slow and first and first.pop():
                asyncio.get_running_loop()._virtual_now += slow          # type: ignore[attr-defined]
            real(frame)
        wire.ib.client.conn.sendMsg = slowly
        for number in range(in_front):
            wire.ib.client.reqContractDetails(5000 + number, SHARE)
        asking = [asyncio.ensure_future(history.bars(stock(1, 'AAPL'), f'{60 + number} S', '1 secs', what, False, 20.0)) for number in range(7)]
        await asyncio.sleep(15.0)
        for each in asking:
            each.cancel()
        await asyncio.sleep(0)
        return written
    asked = [at for at, kind in run_virtual(main) if kind == ids.REQ_HISTORICAL_DATA]
    assert len(asked) == 7 and all(later - first >= 2.0 for first, later in zip(asked, asked[5 // cost:]))


def test_history_and_a_new_stream_come_whatever_comes_first():
    """Lookups at 45 a second kept a request for history from being sent at all, and reads of the account at 49 a second a stream (the twenty-first review)."""
    import asyncio
    from snapshot_path_harness import Wire as RealWire, run_virtual, stock
    from trader.listeners.history_requests import HistoryRequests

    async def main() -> List[Tuple[float, int]]:
        wire = RealWire()
        written, history = _recorded(wire), HistoryRequests(wire.ib)
        for number in range(45):
            wire.ib.client.reqContractDetails(5000 + number, SHARE)
        asking = asyncio.ensure_future(history.bars(stock(1, 'AAPL'), '60 S', '1 secs', 'TRADES', False, 25.0))
        await asyncio.sleep(0)
        wire.ib.client.reqMktData(7777, SHARE, '', False, False, [])
        for second in range(20):
            for number in range(45):
                wire.ib.client.reqContractDetails(10_000 + 100 * second + number, SHARE)
            for _ in range(49):
                wire.ib.client.reqPositions()
            await asyncio.sleep(1.0)
        asking.cancel()
        return written
    written = run_virtual(main)
    begun = written[0][0]
    assert all(next(at for at, kind in written if kind == what) - begun <= 2.1 for what in (ids.REQ_HISTORICAL_DATA, ids.REQ_MKT_DATA))


@pytest.mark.parametrize('answered, waits', [(True, 20.0), (False, 6.0), (False, 30.0)])
def test_the_same_history_is_not_asked_twice_within_fifteen_seconds_of_when_ib_heard_it(answered, waits):
    """The fifteen seconds ran from when it was given: behind two hundred others the second one reached IB eleven seconds after the first, and behind more of them,
    given up and asked again, both went out together (the twenty-second review)."""
    import asyncio
    from snapshot_path_harness import Wire as RealWire, run_virtual, stock
    from trader.listeners.history_requests import HistoryRequests

    async def main() -> Tuple[List[float], List[float]]:
        wire = RealWire()
        written, history, ages = _recorded(wire), HistoryRequests(wire.ib), []
        for number in range(400):
            wire.ib.client.reqContractDetails(5000 + number, SHARE)
        loop = asyncio.get_running_loop()
        began, first = loop.time(), wire.ib.client._reqIdSeq
        while loop.time() < began + 40.0:
            asking = asyncio.ensure_future(history.bars(stock(1, 'AAPL'), '60 S', '1 secs', 'TRADES', False, waits))
            if answered:
                while not asking.done() and ids.REQ_HISTORICAL_DATA not in [kind for _at, kind in written]:
                    await asyncio.sleep(0.05)
                await asyncio.sleep(0.3)
                if first is not None:
                    wire.ib.wrapper.historicalDataEnd(first, '', '')
                    first = None
            with contextlib.suppress(asyncio.TimeoutError):
                ages.append((await asking).age)
            await asyncio.sleep(1.0)
        return [at for at, kind in written if kind == ids.REQ_HISTORICAL_DATA], ages
    asked, ages = run_virtual(main)
    assert len(asked) >= 2 and all(later - before >= 15.0 for before, later in zip(asked, asked[1:]))
    assert not answered or 0.25 <= ages[0] <= 0.5 and all(age < 15.0 for age in ages)        # since IB heard it, not since it was given
