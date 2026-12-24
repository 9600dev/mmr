"""What is sent to IB while more waits than a second has room for (trader/common/orders_first.py).

ib_async sends 45 messages a second and keeps the rest in ONE queue, first in, first out. On the paper account, 2026-12-23: an order
for one ounce of gold took 1.2 seconds, and 13 while four scans and two glances had begun just before it: about 400 requests for
market data stood in front of it. An exit would have waited as long.

The client is ib_async's own; replaced are the clock of its throttle and the socket.
"""

import struct
from collections import Counter
from typing import Any, List, Tuple

import pytest
from hypothesis import given, settings, strategies as st
from ib_async import Contract, LimitOrder, MarketOrder, _pb_msgids as ids, client as ib_client

from trader.common.ib_compat import new_ib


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


def _told(wire: Wire) -> List[Tuple[float, int, bytes]]:
    told, said = [], b''
    for at, kind, frame in wire.sent:
        if kind == ids.REQ_MARKET_DATA_TYPE:
            said = frame[8:]
        else:
            told.append((at, kind, frame + said if kind == ids.REQ_MKT_DATA else frame))
    return told


@settings(max_examples=300, deadline=None)
@given(STEPS)
def test_every_message_is_sent_once_as_it_was_and_no_order_later_than_before(steps):
    from trader.common.orders_first import ORDERS, class_of
    with pytest.MonkeyPatch.context() as plays:
        ours, before = _played(plays, steps, True), _played(plays, steps, False)
    assert type(ours.client).__name__ == 'OrdersFirst' and type(before.client) is ib_client.Client and not ours.client._msgQ
    ours.sent, before.sent = _told(ours), _told(before)       # which kind each quote is of, instead of how often it was said
    assert Counter(frame for *_, frame in ours.sent) == Counter(frame for *_, frame in before.sent)
    kinds = {frame: class_of(frame[4:]) for *_, frame in ours.sent}
    for kind in set(kinds.values()):                          # in each class the sequence is the one in which they were given
        assert [frame for *_, frame in ours.sent if kinds[frame] == kind] == [frame for *_, frame in before.sent if kinds[frame] == kind]
    orders = [[at for at, _kind, frame in wire.sent if kinds[frame] == ORDERS] for wire in (ours, before)]
    assert all(now <= then + 1e-3 for now, then in zip(*orders))
    times = [at for at, *_ in ours.sent]                       # never as many as the 50 a second at which IBKR ends the connection
    assert all(later - first >= 1.0 for first, later in zip(times, times[49:]))
    rest = [at for at, _kind, frame in ours.sent if kinds[frame] != ORDERS]
    assert all(later - first >= 1.0 for first, later in zip(rest, rest[45:]))


@settings(max_examples=60, deadline=None)
@given(st.lists(st.tuples(st.sampled_from(['order', 'cancel']), st.integers(1, 60), st.sampled_from([0.0, 0.3, 2.0])), max_size=8))
def test_orders_alone_go_in_their_sequence_and_no_later(steps):
    with pytest.MonkeyPatch.context() as plays:
        ours, before = _played(plays, steps, True).sent, _played(plays, steps, False).sent
    assert [frame for *_, frame in ours] == [frame for *_, frame in before] and all(now[0] <= then[0] + 1e-3 for now, then in zip(ours, before))


def test_that_quotes_are_to_be_live_is_said_once_for_a_batch_and_again_after_another_kind(clock):
    wire = _wire(clock)

    def ask(kind: int) -> None:
        wire.client.reqMarketDataType(kind)
        wire.client.reqMktData(1000 + len(wire.sent), SHARE, '', True, False, [])
    for kind in [1] * 30 + [3, 3, 1, 1]:
        ask(kind)
    assert len(wire.when(ids.REQ_MARKET_DATA_TYPE)) == 4 and len(wire.when(ids.REQ_MKT_DATA)) == 34       # a 3 is always said: the owner's specification states where
    clock.until(clock.now + 2.5)                               # and after two seconds, whatever IB made of the one before
    ask(1)
    assert len(wire.when(ids.REQ_MARKET_DATA_TYPE)) == 5
    wire.client.reset()                                        # another connection was told nothing
    Wire(wire.client, clock)
    wire = wire.client.conn
    ask(1)
    assert len(wire.when(ids.REQ_MARKET_DATA_TYPE)) == 1


def test_without_a_limit_nothing_waits(clock):
    wire = _wire(clock)
    wire.client.MaxRequests = 0
    _market_data(wire.client, 300)
    assert len(wire.sent) == 300 and not wire.client._msgQ


def test_the_connection_of_the_trader_has_it():
    from trader.common.orders_first import OrdersFirst
    from trader.listeners.ibreactive import IBAIORx
    assert type(IBAIORx('127.0.0.1', 0, 7).ib.client) is OrdersFirst


def test_every_kind_of_message_that_mmr_asks_for_data_with_is_named():
    """A new one would go before the quotes: harmless, and to be decided."""
    from trader.common import orders_first
    named = {name for name in dir(ids) if name.isupper() and orders_first._CLASS_OF.get(getattr(ids, name)) is not None}
    assert {'PLACE_ORDER', 'CANCEL_ORDER', 'REQ_GLOBAL_CANCEL'} <= named
    reads = {name for name in dir(ids) if name.isupper() and name.startswith('REQ_') and name not in named}
    assert not {name for name in reads if 'MKT_DATA' in name or 'HISTORICAL' in name or 'SCANNER' in name}
