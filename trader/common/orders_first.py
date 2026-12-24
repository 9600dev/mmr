"""What is sent to IB first, while more waits than a second has room for.

IBKR takes 50 messages a second from a client. ib_async sends 45 and keeps what is more in ONE queue, first in, first out: an order that is
placed while scans run stood behind all that they had asked for (paper, 2026-12-23: 13 seconds instead of 1.2, with some 400 requests before
it; an exit waits as long). ``OrdersFirst`` is ib_async's client with four queues, each in the sequence in which it was given:

* what goes first, by what the message is (``FIRST``): orders, cancels, and the reads of the account that an exit depends on (working orders, positions, executions).
  They have four messages more in a second that nothing else uses. While something else waits they leave it as many, so that they go at the 45 a
  second at which everything went, and a price that is waited for comes all the same.
* ``ORDER``, by who asks (``asked_for``): what an order reads before it can go out, its price above all.
* ``ALONE``: everything else. One quote, a lookup, a stream.
* ``MANY``: what is asked for by the dozen, the quotes and the contract details of a scan.

Of these three only the many stand back: for whatever else is asked for until they have waited for three seconds, with twenty of the 45 a second left to them; and
after that, or where more than 400 wait (``CROWD``), only while an order waits for what it reads, for a minute at most (``AHEAD_S``) and with 35 a second left to
them. So nobody is kept waiting without end, and a scan's request goes out at most three seconds later than it did in one queue, however much is asked for alone,
if no order is. Everything else goes in the sequence in which it was given: what an order waits for may have been asked for by somebody else, a stream, a lookup.

Only the sequence is another: something goes at every moment at which something went in one queue, and as much. So of the same requests none but a scan's goes later
than it did. (An order that goes out a second earlier has its place in that second: beside others, one more may wait for
the end of it.) That is why the many are not spread over the second either, though a burst of forty keeps the gateway busy for more than one and what is
asked for after it waits there (paper, 2026-12-24): what is sent late has its second later, and 25 cancels and an exit found no room in the next (the 42nd review).

``reqMarketDataType`` says of what kind the quotes are that are asked for AFTER it, for everybody on the connection, and IB looks at it when it serves a
quote, up to a second after it got it. So all this is for live quotes. As soon as any of another kind waits, or IB was told another kind last, there is ONE queue
for everything but what goes first, as it was, to the moment, until IB has been told that they are to be live again. And what is not wanted any more is said
after it was asked for, never before.

No message is changed or left out, and while nothing waits everything is sent at once, in the sequence in which it was given: what ib_async does.
Nothing here decides whether an order is sent.
"""

from __future__ import annotations

import contextlib
import dataclasses
import logging
import math
import struct
from collections import deque
from contextvars import ContextVar
from typing import Any, Deque, Dict, Iterator, NamedTuple, Optional, Tuple

from ib_async import _pb_msgids as ids
from ib_async import client as ib_client

FIRST = frozenset((
    ids.PLACE_ORDER, ids.CANCEL_ORDER, ids.REQ_GLOBAL_CANCEL, ids.EXERCISE_OPTIONS,
    ids.REQ_OPEN_ORDERS, ids.REQ_ALL_OPEN_ORDERS, ids.REQ_AUTO_OPEN_ORDERS, ids.REQ_COMPLETED_ORDERS, ids.REQ_EXECUTIONS, ids.REQ_POSITIONS, ids.CANCEL_POSITIONS,
    ids.REQ_ACCT_DATA, ids.REQ_PNL, ids.CANCEL_PNL, ids.REQ_CURRENT_TIME, ids.REQ_IDS, ids.REQ_MANAGED_ACCTS, ids.START_API))
NOT_WANTED = frozenset(number for name, number in vars(ids).items() if name.startswith('CANCEL_')) - FIRST
MORE_FOR_THE_FIRST = 4                                       # of the five between ib_async's 45 a second and IBKR's 50: a bracket, and the question before it
LEFT_FOR_MANY, LEFT_FOR_A_CROWD = 20, 35                     # of the 45, while some of them wait; and when those have waited for long, or are more than CROWD
KEPT_S = 900.0
LIVE = 1                                                     # of IB's market-data types

_FIRST, ORDER, ALONE, MANY = range(4)
AHEAD_S = {ORDER: 60.0, ALONE: 3.0}                          # of many, that have waited for less
CROWD = 400                                                  # of many, which take nine of the fifteen seconds that a quote is waited for
_WHOSE: ContextVar[int] = ContextVar('mmr_asked_for', default=ALONE)


@contextlib.contextmanager
def asked_for(whose: Optional[int]) -> Iterator[None]:
    """What is asked of IB in here, and by the tasks that are begun in here, is for an ``ORDER``, or one of ``MANY``. None: whose it was before."""
    before = _WHOSE.set(_WHOSE.get() if whose is None else whose)
    try:
        yield
    finally:
        _WHOSE.reset(before)


def _number_of(message: bytes) -> Optional[int]:
    """Of a message as ``Client.sendProto`` hands it on: what it is."""
    return struct.unpack('>I', message[:4])[0] - ids.PROTOBUF_MSG_ID if len(message) >= 4 else None


def goes_first(message: bytes) -> bool:
    return _number_of(message) in FIRST


def _begins_with(message: bytes) -> Optional[int]:
    """The number in its first field: of the request, in every message about one; of ``reqMarketDataType`` the kind."""
    if message[4:5] != b'\x08':
        return None
    value = 0
    for place, byte in enumerate(message[5:15]):
        value |= (byte & 0x7f) << 7 * place
        if byte < 0x80:
            return value
    return None


class _Waiting(NamedTuple):
    message: bytes
    what: Optional[int]
    about: Optional[int]                                     # the number of the request
    given: int                                               # how many had been given with it, without those that go first
    since: float                                             # when it was given
    other_kind: bool                                         # a quote that is not to be of live prices, or the word for that


class OrdersFirst(ib_client.Client):
    """``sendMsg`` is the one way to the socket for every request, and ib_async's (3.1) is the model of this one. ``_timeQ`` is its own: when each message
    of the last second was sent."""

    def reset(self) -> None:                                 # for every connection, the first one included
        super().reset()
        self._queues: Tuple[Deque[_Waiting], ...] = (deque(), deque(), deque(), deque())
        self._of_the_rest: Deque[float] = deque()            # when each that does not go first was sent, within the last second
        self._of_many: Deque[float] = deque()                # and each of many
        self._wakes_at: Optional[float] = None
        self._where: Dict[int, int] = {}                     # the requests that wait: in which queue
        self._kind_given = self._kind_told = LIVE            # which it is when nothing was said
        self._others_wait = 0                                # how many ``other_kind``
        self._given = 0                                      # without those that go first: how many so far
        self._last_sent: Optional[float] = None              # when the last one that was given was sent
        self._marks: Dict[int, Optional[float]] = {}         # of those that somebody asked about: when it was sent

    def sendMsg(self, msg: Optional[bytes]) -> None:
        loop = ib_client.getLoop()
        if msg:
            self._take(msg, loop.time())
        else:
            self._wakes_at = None
        try:
            while (whose := self._whose_turn(loop.time())) is not None:
                self._send(self._queues[whose].popleft(), whose, loop)
        except Exception:                                    # one that could not be written does not keep the others
            if self._how_many_wait():
                loop.call_at(loop.time(), self.sendMsg, None)
            raise
        self._wake_for_the_rest(loop)

    def _send(self, one: _Waiting, whose: int, loop: Any) -> None:
        frame = self._prefix(one.message)
        try:
            self.conn.sendMsg(frame)
            self._counted(frame)
        finally:                                             # also of one that could not be written: IB may have it, and it is not sent again
            self._went(one, whose, loop.time())              # of each: what is written slowly is not all of the moment at which the first was
        if self._logger.isEnabledFor(logging.DEBUG):
            self._logger.debug('>>> %r', one.message)

    def _wake_for_the_rest(self, loop: Any) -> None:
        waiting = self._how_many_wait()
        if waiting:
            self.tally.mostQueued = max(self.tally.mostQueued, waiting)
            if not self._isThrottling:
                self._isThrottling = True
                self.tally.throttleStarts += 1
                self.throttleStart.emit()
                self._logger.debug('Started to throttle requests')
            room = self._timeQ[0] + self.RequestsInterval
            if self._wakes_at is None or room < self._wakes_at:
                self._wakes_at = room
                loop.call_at(room, self.sendMsg, None)
        elif self._isThrottling:
            self._isThrottling = False
            self.throttleEnd.emit()
            self._logger.debug('Stopped to throttle requests')

    def _take(self, message: bytes, now: float) -> None:
        what, about = _number_of(message), _begins_with(message)
        if what in FIRST:
            self._queues[_FIRST].append(_Waiting(message, what, about, -1, now, False))
            return
        whose = _WHOSE.get()
        if what == ids.REQ_MARKET_DATA_TYPE:
            self._kind_given = LIVE if about is None else about
        elif about is not None and what in NOT_WANTED:
            whose = self._where.get(about, whose)            # after the request, if that still waits
        elif about is not None:
            self._where[about] = whose
        other_kind = self._kind_given != LIVE and what in (ids.REQ_MARKET_DATA_TYPE, ids.REQ_MKT_DATA)
        self._others_wait += other_kind
        self._given += 1
        self._last_sent = None
        self._queues[whose].append(_Waiting(message, what, about, self._given, now, other_kind))

    def _went(self, one: _Waiting, whose: int, sent: float) -> None:
        self._timeQ.append(sent)
        if whose == _FIRST:
            return
        self._of_the_rest.append(sent)
        if whose == MANY:
            self._of_many.append(sent)
        self._others_wait -= one.other_kind
        if one.what == ids.REQ_MARKET_DATA_TYPE:
            self._kind_told = LIVE if one.about is None else one.about
        elif one.about is not None and one.what not in NOT_WANTED:
            self._where.pop(one.about, None)
        if one.given == self._given:
            self._last_sent = sent
        if one.given in self._marks:
            self._marks[one.given] = sent

    def _whose_turn(self, now: float) -> Optional[int]:
        """The queue whose first message is to be sent now. ``MaxRequests`` = 0: there is no limit."""
        for sent in (self._timeQ, self._of_the_rest, self._of_many):
            while sent and now >= sent[0] + self.RequestsInterval:
                sent.popleft()
        others = [whose for whose in (ORDER, ALONE, MANY) if self._queues[whose]]
        most, all_, rest = self.MaxRequests, len(self._timeQ), len(self._of_the_rest)
        if most and all_ >= most + MORE_FOR_THE_FIRST:
            return None
        if self._queues[_FIRST] and (not most or not others or all_ - rest < most):
            return _FIRST
        if not others or most and rest >= most:
            return None
        first, many = min(others, key=lambda whose: self._queues[whose][0].given), self._queues[MANY]
        if self._others_wait or self._kind_told != LIVE or first != MANY or len(others) == 1:     # one queue; or in the sequence in which they were given anyway
            return first
        waited = now - many[0].since
        if waited < AHEAD_S[ALONE] and len(many) <= CROWD:
            theirs = LEFT_FOR_MANY
        elif self._queues[ORDER] and waited < AHEAD_S[ORDER]:
            theirs = LEFT_FOR_A_CROWD
        else:
            return MANY
        if most and rest - len(self._of_many) >= most - most * theirs // 45:
            return MANY
        return min(others[:-1], key=lambda whose: self._queues[whose][0].given)

    def _how_many_wait(self) -> int:
        return sum(len(queue) for queue in self._queues)

    def transportState(self) -> Any:
        return dataclasses.replace(super().transportState(), queuedFrames=self._how_many_wait())

    # ── for those who have to know when IB gets to hear it ───────────────────

    def mark(self) -> int:
        """The number of the last that was given, of those that do not go first, for ``sent_ago``: for ``KEPT_S``, which is longer than any of IB's rules."""
        now = ib_client.getLoop().time()
        self._marks = {number: at for number, at in self._marks.items() if at is None or now - at < KEPT_S}
        self._marks.setdefault(self._given, self._last_sent if self._given else now)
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
