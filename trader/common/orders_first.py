"""Orders before everything else that waits to be sent to IB.

IBKR takes 50 messages a second from a client. ib_async sends 45 and keeps what is more in ONE queue, first in, first out: an order that is
placed while scans run stood behind all that they had asked for (paper, 2026-12-23: 13 seconds instead of 1.2, with some 400 requests before
it; an exit waits as long). ``OrdersFirst`` is ib_async's client with another sequence in that queue, and with four messages
more in a second that only orders may use. What a message says is untouched, and so is the sequence of the messages of one class:

* ``ORDERS``: an order, a cancel. The first to be sent, in the sequence in which they were given.
* ``READS``: everything that is named in neither list: positions, open orders, executions, contract details, IB's clock.
* ``DATA``: quotes, bars, ticks, scans, news. With it ``reqMarketDataType``, which says of what kind the quotes are that are asked for AFTER
  it: before them it would change those that wait.

One message is left out: that quotes are to be live (``reqMarketDataType(1)``) where the last one said the same, less than ``SAID_S`` before. It
is asked for before every single quote, which made it half of the messages of a scan, and the gateway takes 1.4 seconds for forty of any kind.

Nothing here decides whether an order is sent.
"""

from __future__ import annotations

import logging
import struct
from typing import Any, Optional, Sequence

from ib_async import _pb_msgids as ids
from ib_async import client as ib_client
from ib_async._pb import MarketDataTypeRequest_pb2

ORDERS, READS, DATA = 0, 1, 2
_KIND = struct.pack('>I', ids.REQ_MARKET_DATA_TYPE + ids.PROTOBUF_MSG_ID)
_LIVE = _KIND + MarketDataTypeRequest_pb2.MarketDataTypeRequest(marketDataType=1).SerializeToString()
_CLASS_OF = {**dict.fromkeys((ids.PLACE_ORDER, ids.CANCEL_ORDER, ids.REQ_GLOBAL_CANCEL, ids.EXERCISE_OPTIONS), ORDERS),
             **dict.fromkeys((
                 ids.REQ_MARKET_DATA_TYPE, ids.REQ_MKT_DATA, ids.CANCEL_MKT_DATA, ids.REQ_MKT_DEPTH, ids.CANCEL_MKT_DEPTH, ids.REQ_TICK_BY_TICK_DATA, ids.CANCEL_TICK_BY_TICK_DATA,
                 ids.REQ_REAL_TIME_BARS, ids.CANCEL_REAL_TIME_BARS, ids.REQ_HISTORICAL_DATA, ids.CANCEL_HISTORICAL_DATA, ids.REQ_HISTORICAL_TICKS, ids.CANCEL_HISTORICAL_TICKS,
                 ids.REQ_HEAD_TIMESTAMP, ids.CANCEL_HEAD_TIMESTAMP, ids.REQ_HISTOGRAM_DATA, ids.CANCEL_HISTOGRAM_DATA, ids.REQ_SCANNER_PARAMETERS, ids.REQ_SCANNER_SUBSCRIPTION,
                 ids.CANCEL_SCANNER_SUBSCRIPTION, ids.REQ_NEWS_PROVIDERS, ids.REQ_NEWS_ARTICLE, ids.REQ_HISTORICAL_NEWS, ids.REQ_CALC_IMPLIED_VOLAT, ids.CANCEL_CALC_IMPLIED_VOLAT,
                 ids.REQ_CALC_OPTION_PRICE, ids.CANCEL_CALC_OPTION_PRICE), DATA)}
MORE_FOR_ORDERS = 4                                          # of the five between ib_async's 45 a second and IBKR's 50: a bracket, and the question before it

SAID_S = 2.0


def class_of(message: bytes) -> int:
    """Of a message as ``Client.sendProto`` hands it on: its number, and what it says."""
    return _CLASS_OF.get(struct.unpack('>I', message[:4])[0] - ids.PROTOBUF_MSG_ID, READS) if len(message) >= 4 else READS


def place_of(waiting: Sequence[bytes], message: bytes) -> int:
    """Where it goes in the queue: behind all of its own class and of those before it."""
    kind = class_of(message)
    if kind == DATA:
        return len(waiting)
    return next((place for place, each in enumerate(waiting) if class_of(each) > kind), len(waiting))


def may_be_sent(message: bytes, sent: int, most: int) -> bool:
    """``sent``: how many went out within the last second, of at most ``most`` (0: no limit). What is no order goes at the pace at which it always went, so
    that no order is later than it was in one queue: a slower one would leave more behind that is in the way of many orders at once."""
    return not most or sent < most + (MORE_FOR_ORDERS if class_of(message) == ORDERS else 0)


class OrdersFirst(ib_client.Client):
    """``sendMsg`` is the one way to the socket for every request, and this is ib_async's (3.1) but for what is asked above."""

    _live_at: Optional[float] = None                         # when this connection was last told that quotes are to be live, if it was not told another kind since

    def reset(self) -> None:
        super().reset()
        self._live_at = None

    def sendMsg(self, msg: Optional[bytes]) -> None:
        loop = ib_client.getLoop()
        now, sent, waiting = loop.time(), self._timeQ, self._msgQ
        if msg and msg[:4] == _KIND:
            if msg == _LIVE and self._live_at is not None and now - self._live_at < SAID_S:
                return                                       # the quotes wait in one sequence with it, so that it holds for what comes now as well
            self._live_at = now if msg == _LIVE else None
        while sent and now - sent[0] > self.RequestsInterval:
            sent.popleft()
        if msg:
            waiting.insert(place_of(waiting, msg), msg)
        while waiting and may_be_sent(waiting[0], len(sent), self.MaxRequests):
            message = waiting.popleft()
            frame = self._prefix(message)
            self.conn.sendMsg(frame)
            self._counted(frame)
            sent.append(now)
            if self._logger.isEnabledFor(logging.DEBUG):
                self._logger.debug('>>> %r', message)
        if waiting:
            self.tally.mostQueued = max(self.tally.mostQueued, len(waiting))
            if not self._isThrottling:
                self._isThrottling = True
                self.tally.throttleStarts += 1
                self.throttleStart.emit()
                self._logger.debug('Started to throttle requests')
            loop.call_at(sent[0] + self.RequestsInterval, self.sendMsg, None)
        elif self._isThrottling:
            self._isThrottling = False
            self.throttleEnd.emit()
            self._logger.debug('Stopped to throttle requests')


def orders_first(ib: Any) -> Any:
    """``ib``, a new one, with this client. It is the client that ``IB`` made, with everything that is wired to it."""
    if type(ib.client) is ib_client.Client:
        ib.client.__class__ = OrdersFirst
    return ib
