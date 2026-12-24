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


@pytest.mark.xfail(strict=True, reason='one queue, first in, first out: an order waits behind every request for market data')
def test_an_order_does_not_wait_for_the_market_data_of_a_scan(clock):
    wire = _wire(clock)
    _market_data(wire.client, 400)
    clock.until(clock.now + 0.2)
    placed = clock.now
    wire.client.placeOrder(1, SHARE, MarketOrder('SELL', 5, tif='DAY'))
    clock.until(clock.now + 60)
    assert wire.when(ids.PLACE_ORDER)[0] - placed <= 0.01


@pytest.mark.xfail(strict=True, reason='one queue, first in, first out: an order waits behind every request for market data')
def test_nor_does_a_cancel(clock):
    wire = _wire(clock)
    _market_data(wire.client, 400)
    placed = clock.now
    wire.client.cancelOrder(1)
    wire.client.reqGlobalCancel()
    clock.until(clock.now + 60)
    assert max(wire.when(ids.CANCEL_ORDER, ids.REQ_GLOBAL_CANCEL)) - placed <= 0.01
