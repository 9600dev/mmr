"""What is sent to IB while more waits than a second has room for (trader/common/orders_first.py).

ib_async sends 45 messages a second and keeps the rest in ONE queue, first in, first out. On the paper account, 2026-12-23: an order
for one ounce of gold took 1.2 seconds, and 13 while four scans and two glances had begun just before it: about 400 requests for
market data stood in front of it. An exit would have waited as long.

The client is ib_async's own; replaced are the clock of its throttle and the socket.
"""

import contextlib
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


@settings(max_examples=300, deadline=None)
@given(STEPS)
def test_every_message_is_sent_once_as_it_was_and_no_order_later_than_before(steps):
    from trader.common.orders_first import goes_first
    with pytest.MonkeyPatch.context() as plays:
        ours, before = _played(plays, steps, True), _played(plays, steps, False)
    assert type(ours.client).__name__ == 'OrdersFirst' and type(before.client) is ib_client.Client and not ours.client._msgQ and not ours.client._first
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
    assert len(wire.sent) == 300 and not wire.client._msgQ


def test_the_connection_of_the_trader_has_it():
    from trader.common.orders_first import OrdersFirst
    from trader.listeners.ibreactive import IBAIORx
    assert type(IBAIORx('127.0.0.1', 0, 7).ib.client) is OrdersFirst


def test_what_goes_first_is_what_an_exit_waits_for():
    from trader.common.orders_first import FIRST
    names = {name for name in dir(ids) if name.isupper() and name != 'PROTOBUF_MSG_ID' and getattr(ids, name) in FIRST}
    assert {'PLACE_ORDER', 'CANCEL_ORDER', 'REQ_GLOBAL_CANCEL', 'REQ_ALL_OPEN_ORDERS', 'REQ_OPEN_ORDERS', 'REQ_POSITIONS', 'REQ_EXECUTIONS', 'REQ_COMPLETED_ORDERS'} <= names
    assert not {name for name in names if 'MKT' in name or 'HISTORICAL' in name or 'MARKET_DATA' in name or 'CONTRACT' in name}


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
