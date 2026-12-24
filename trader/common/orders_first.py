"""Orders before everything else that waits to be sent to IB.

IBKR takes 50 messages a second from a client. ib_async sends 45 and keeps what is more in ONE queue, first in, first out: an order that is
placed while scans run stood behind all that they had asked for (paper, 2026-12-23: 13 seconds instead of 1.2, with some 400 requests before
it; an exit waits as long). ``OrdersFirst`` is ib_async's client with two queues:

* what an exit depends on: orders, cancels, and the reads of the account that come before one (working orders, positions, executions). They are
  sent first, in the sequence in which they were given, and have four messages more in a second that nothing else uses. While something else waits they
  leave it as many, so that they go at the 45 a second at which everything went, and a price that is waited for comes all the same.
* the rest, in the sequence in which it was given. ``reqMarketDataType`` stands among it: it says of what kind the quotes are that are asked for
  AFTER it. Contract details do as well: before the quotes they could keep a price from coming for as long as a scan of a whole market lasts.

What a message says is untouched. One is left out: that quotes are to be live (``reqMarketDataType(1)``) where the last one said the same, less
than ``SAID_S`` before. It is asked for before every single quote, which made it half of the messages of a scan, and the gateway takes 1.4
seconds for forty of any kind.

Nothing here decides whether an order is sent.
"""

from __future__ import annotations

import logging
import math
import struct
from collections import deque
from typing import Any, Deque, Dict, Optional, Tuple

from ib_async import _pb_msgids as ids
from ib_async import client as ib_client
from ib_async._pb import MarketDataTypeRequest_pb2

FIRST = frozenset((
    ids.PLACE_ORDER, ids.CANCEL_ORDER, ids.REQ_GLOBAL_CANCEL, ids.EXERCISE_OPTIONS,
    ids.REQ_OPEN_ORDERS, ids.REQ_ALL_OPEN_ORDERS, ids.REQ_AUTO_OPEN_ORDERS, ids.REQ_COMPLETED_ORDERS, ids.REQ_EXECUTIONS, ids.REQ_POSITIONS, ids.CANCEL_POSITIONS,
    ids.REQ_ACCT_DATA, ids.REQ_PNL, ids.CANCEL_PNL, ids.REQ_CURRENT_TIME, ids.REQ_IDS, ids.REQ_MANAGED_ACCTS, ids.START_API))
_KIND = struct.pack('>I', ids.REQ_MARKET_DATA_TYPE + ids.PROTOBUF_MSG_ID)
_LIVE = _KIND + MarketDataTypeRequest_pb2.MarketDataTypeRequest(marketDataType=1).SerializeToString()
MORE_FOR_THE_FIRST = 4                                       # of the five between ib_async's 45 a second and IBKR's 50: a bracket, and the question before it
SAID_S, KEPT_S = 2.0, 900.0


def goes_first(message: bytes) -> bool:
    """Of a message as ``Client.sendProto`` hands it on: its number, and what it says."""
    return len(message) >= 4 and struct.unpack('>I', message[:4])[0] - ids.PROTOBUF_MSG_ID in FIRST


class OrdersFirst(ib_client.Client):
    """``sendMsg`` is the one way to the socket for every request, and ib_async's (3.1) is the model of this one. ``_msgQ`` and ``_timeQ`` are its own: the
    rest that waits, and when each message of the last second was sent."""

    def reset(self) -> None:                                 # for every connection, the first one included
        super().reset()
        self._live_at: Optional[float] = None                # when it was last told that quotes are to be live, if it was not told another kind since
        self._first: Deque[bytes] = deque()
        self._of_the_rest: Deque[float] = deque()            # when each of the rest was sent, within the last second
        self._given = self._gone = 0                         # of the rest: how many so far
        self._marks: Dict[int, Optional[float]] = {}         # of those that somebody asked about: when it was sent

    def sendMsg(self, msg: Optional[bytes]) -> None:
        loop = ib_client.getLoop()
        if msg and msg[:4] == _KIND:
            now = loop.time()
            if msg == _LIVE and self._live_at is not None and now - self._live_at < SAID_S:
                return                                       # the quotes wait in one sequence with it, so that it holds for what comes now as well
            self._live_at = now if msg == _LIVE else None
        if msg and goes_first(msg):
            self._first.append(msg)
        elif msg:
            self._msgQ.append(msg)
            self._given += 1
        while (queue := self._next(loop.time())) is not None:
            message = queue.popleft()
            frame = self._prefix(message)
            self.conn.sendMsg(frame)
            self._counted(frame)
            sent = loop.time()                               # of each: what is written slowly is not all of the moment at which the first was
            self._timeQ.append(sent)
            if queue is self._msgQ:
                self._of_the_rest.append(sent)
                self._gone += 1
                if self._gone in self._marks:
                    self._marks[self._gone] = sent
            if self._logger.isEnabledFor(logging.DEBUG):
                self._logger.debug('>>> %r', message)
        waiting = len(self._first) + len(self._msgQ)
        if waiting:
            self.tally.mostQueued = max(self.tally.mostQueued, waiting)
            if not self._isThrottling:
                self._isThrottling = True
                self.tally.throttleStarts += 1
                self.throttleStart.emit()
                self._logger.debug('Started to throttle requests')
            loop.call_at(self._timeQ[0] + self.RequestsInterval, self.sendMsg, None)
        elif self._isThrottling:
            self._isThrottling = False
            self.throttleEnd.emit()
            self._logger.debug('Stopped to throttle requests')

    def _room(self, now: float) -> Tuple[bool, bool]:
        """Whether one more may be sent now: of the first, and of the rest. ``MaxRequests`` = 0: there is no limit."""
        def fewer_than(most: int, sent: int) -> bool:
            return not self.MaxRequests or sent < most
        for sent in (self._timeQ, self._of_the_rest):
            while sent and now >= sent[0] + self.RequestsInterval:
                sent.popleft()
        most, rest = self.MaxRequests, len(self._of_the_rest)
        for_all = fewer_than(most + MORE_FOR_THE_FIRST, len(self._timeQ))
        return for_all and (not self._msgQ or fewer_than(most, len(self._timeQ) - rest)), for_all and fewer_than(most, rest)

    def _next(self, now: float) -> Optional[Deque[bytes]]:
        """The queue whose first message is to be sent now."""
        first, rest = self._room(now)
        return self._first if self._first and first else self._msgQ if self._msgQ and rest else None

    # ── for those who have to know when IB gets to hear it ───────────────────

    def mark(self) -> int:
        """The number of the last of the rest that was given, for ``sent_ago``: for ``KEPT_S``, which is longer than any of IB's rules."""
        now = ib_client.getLoop().time()
        self._marks = {number: at for number, at in self._marks.items() if at is None or now - at < KEPT_S}
        self._marks.setdefault(self._given, None if self._gone < self._given else self._of_the_rest[-1] if self._of_the_rest else now)
        return self._given

    def sent_ago(self, number: int) -> Optional[float]:
        """Seconds since it was sent; None while it waits; without end for one that is forgotten, or was of another connection."""
        if number not in self._marks:
            return math.inf
        at = self._marks[number]
        return None if at is None else ib_client.getLoop().time() - at


def orders_first(ib: Any) -> Any:
    """``ib``, a new one, with this client. It is the client that ``IB`` made, with everything that is wired to it."""
    if type(ib.client) is ib_client.Client:
        ib.client.__class__ = OrdersFirst
        ib.client.reset()
    return ib
