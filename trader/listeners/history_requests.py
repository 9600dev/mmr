"""History asked of IB on the connection that also trades: `mmr recent`, `mmr glance` and the days of `mmr ideas`.

What makes it different from asking ib_async directly:

* A request is never abandoned or withdrawn there. ib_async counts those, and from the first one on
  ``Trader._no_request_given_up`` lets no other client's ended order stop holding shares: an exit would be deferred
  because a chart was slow. Whoever waited too long stops waiting, IB is told that the answer is not wanted any more
  (it then says 366 or 162, which ends the request like any refusal), and the request keeps its place until it has ended.
* Two that ask the same at the same time share one request.
* What IB said of a request is told to those who asked it: the number is read as the request goes out.
* IB allows sixty requests for ticks and for bars of less than a minute in ten minutes, five of one instrument in two
  seconds, and none twice within fifteen (its "pacing" rules: more of them are refused, for every program of this login).
"""

from __future__ import annotations

import asyncio
import datetime as dt
import math
import time
from collections import deque
from typing import Any, Awaitable, Callable, Deque, Dict, Hashable, List, NamedTuple, Optional, Set, Tuple

AT_ONCE = 20                             # IB takes fifty, and the other services of this login ask too
IN_TEN_MINUTES, OF_ONE_IN_TWO_SECONDS, SAME_AGAIN_S = 60, 5, 15.0
SMALL = ('1 secs', '5 secs', '10 secs', '15 secs', '30 secs')


class Answer(NamedTuple):
    rows: list
    said: List[Tuple[int, str]]          # what IB said of it: code and words
    age: float                           # seconds since it was asked
    at: float                            # and the moment at which it came, by the clock
    again: bool = False                  # it had come before, and was not asked for now


class _Counted(NamedTuple):
    mark: Optional[int]                  # its number in the queue to the socket (``OrdersFirst.mark``)
    given: float
    cost: int
    of: Hashable


class HistoryRequests:
    """Of one ``ib_async.IB``; a new connection has a new one."""

    def __init__(self, ib: Any) -> None:
        self.ib = ib
        self._open: Dict[Hashable, Tuple[asyncio.Task, int, _Counted, List[int]]] = {}      # what was asked: the task, its number, by what its age is known, and how many wait for it
        self._said: Dict[int, List[Tuple[int, str]]] = {}
        self._given_up: Set[int] = set()                     # that IB was told nobody waits for
        self._sent: Deque[_Counted] = deque()                # what counts for the pacing rules
        self._last: Dict[Hashable, Tuple[_Counted, Optional[Tuple[list, float]], List[Tuple[int, str]]]] = {}       # of those that count: the last one, and what came when
        ib.errorEvent += self._heard

    def _heard(self, number: Any, code: Any, words: Any, *_more: Any) -> None:
        if number in self._said:
            self._said[number].append((code, ' '.join(str(words).split())))

    async def bars(self, contract: Any, duration: str, bar_size: str, what: str, regular: bool, within: float, dates: int = 2) -> Answer:
        key = ('bars', *_of(contract), duration, bar_size, what, regular, dates)
        async def ask() -> list:                             # 0: ib_async waits as long as it takes, and we do not
            return list(await self.ib.reqHistoricalDataAsync(contract, endDateTime='', durationStr=duration, barSizeSetting=bar_size, whatToShow=what, useRTH=regular, formatDate=dates, timeout=0) or [])
        return await self._ask(key, ask, self.ib.client.cancelHistoricalData, within, f'bars of {contract.symbol}', (*_of(contract), what) if bar_size in SMALL else None, 2 if what == 'BID_ASK' else 1)

    async def ticks(self, contract: Any, before: int, number: int, what: str, within: float) -> Answer:
        """The newest ``number`` before that second (which is not in them), and the whole of the first second that they reach."""
        async def ask() -> list:
            return list(await self.ib.reqHistoricalTicksAsync(contract, '', dt.datetime.fromtimestamp(before, dt.timezone.utc), number, what, False, True) or [])
        return await self._ask(('ticks', *_of(contract), before, number, what), ask, self.ib.client.cancelHistoricalTicks, within, f'ticks of {contract.symbol}', (*_of(contract), what), 2 if what == 'BID_ASK' else 1)

    async def _ask(self, key: Hashable, ask: Callable[[], Awaitable[list]], cancel: Callable[[int], Any], within: float, name: str, counts_for: Any, cost: int) -> Answer:
        loop = asyncio.get_running_loop()
        until = loop.time() + within
        while key not in self._open:
            last, came, words = self._last.get(key, (None, None, []))
            since = math.inf if last is None else self._age(last, loop.time())
            if counts_for is not None and since < SAME_AGAIN_S:
                if came is not None:
                    return Answer(came[0], words, since, came[1], True)
                if loop.time() + SAME_AGAIN_S - since >= until:             # it came to nothing, and asking the same again now is not allowed
                    raise asyncio.TimeoutError(f'{name} was asked for {since:.0f} seconds ago without an answer, and IB allows the same request once in {SAME_AGAIN_S:.0f}')
                await asyncio.sleep(SAME_AGAIN_S - since)
                continue
            if len(self._open) >= AT_ONCE:
                await asyncio.wait([each[0] for each in self._open.values()], timeout=max(0.0, until - loop.time()), return_when=asyncio.FIRST_COMPLETED)
                if len(self._open) >= AT_ONCE and loop.time() >= until:
                    raise asyncio.TimeoutError(f'IB has not answered {AT_ONCE} earlier requests for history: {name} was not asked for')
                continue
            if counts_for is not None and (wait := self._pause(counts_for, cost, loop.time())):
                if loop.time() + wait >= until:
                    raise asyncio.TimeoutError(f'{name} was not asked for: IB allows few of these requests at a time')
                await asyncio.sleep(wait)
                continue
            self._begin(key, ask, loop, counts_for, cost)
        task, number, asked, waiting = self._open[key]
        said = self._said[number]
        waiting[0] += 1
        try:
            await asyncio.wait({task}, timeout=max(0.0, until - loop.time()))         # which leaves it running, also if this caller is cancelled
        finally:
            waiting[0] -= 1
            if not task.done() and not waiting[0]:           # and whoever asks the same from now on asks anew
                self._open[('given up', number)] = self._open.pop(key)
                self._given_up.add(number)
                self._not_wanted(number, cancel)
        if not task.done():
            raise asyncio.TimeoutError(f'IB did not answer the request for {name} within {within:g}s')
        if task.cancelled():
            raise ConnectionError(f'the connection to IB ended before the {name} came')
        rows, at = task.result()
        return Answer(rows, said, self._age(asked, loop.time()), at)

    def _begin(self, key: Hashable, ask: Callable[[], Awaitable[list]], loop: asyncio.AbstractEventLoop, counts_for: Any, cost: int) -> None:
        number = self.ib.client._reqIdSeq                    # that it is about to get: it is given to the socket before the next line, with nothing between them
        said = self._said[number] = []

        async def answered() -> Tuple[list, float]:
            return await ask(), time.time()
        task: asyncio.Task = asyncio.Task(answered(), loop=loop, eager_start=True)
        mark, now = getattr(self.ib.client, 'mark', None), loop.time()
        asked = _Counted(None if mark is None else mark(), now, cost, counts_for)
        self._open[key] = (task, number, asked, [0])
        if counts_for is not None:
            self._sent.append(asked)
            self._last = {each: last for each, last in self._last.items() if self._age(last[0], now) < SAME_AGAIN_S} | {key: (asked, None, [])}

        def over(ended: asyncio.Task) -> None:
            for each in [each for each, (of, *_rest) in self._open.items() if of is ended]:
                del self._open[each]
            if self._said.get(number) is said:
                del self._said[number]
            failed = None if ended.cancelled() else ended.exception()              # nobody may be waiting for it any more
            if not ended.cancelled() and failed is None and number not in self._given_up and self._last.get(key, (None,))[0] is asked:
                self._last[key] = (asked, ended.result(), said)
            self._given_up.discard(number)
        task.add_done_callback(over)

    @staticmethod
    def _not_wanted(number: int, cancel: Callable[[int], Any]) -> None:
        try:
            cancel(number)
        except Exception:                                    # noqa: BLE001 - no connection: the request ends with it
            pass

    def _pause(self, of: Hashable, cost: int, now: float) -> float:
        """Seconds until IB's rules allow one more; 0 if they do. They count from when IB hears a request: one that still stands behind others in the queue to the
        socket is as new as can be. What is sent later than this one was given later, so that there are never more within the time when it is sent."""
        while self._sent and self._age(self._sent[0], now) >= 600:
            self._sent.popleft()
        if sum(each.cost for each in self._sent) + cost > IN_TEN_MINUTES:
            raise RuntimeError(f'IB allows {IN_TEN_MINUTES} requests for ticks and for bars of less than a minute in ten minutes, and they are used up: the next one in '
                               f'{600 - self._age(self._sent[0], now):.0f} s. Bars of "1 min" and longer do not count')
        close = [each for each in self._sent if each.of == of and self._age(each, now) < 2.0]
        if sum(each.cost for each in close) + cost > OF_ONE_IN_TWO_SECONDS:
            return max(0.01, 2.0 - self._age(close[0], now))
        return 0.0

    def _age(self, one: _Counted, now: float) -> float:
        if one.mark is None:                                 # another client than ours: it is taken to have been sent as it was given
            return now - one.given
        return self.ib.client.sent_ago(one.mark) or 0.0


def _of(contract: Any) -> Tuple[Any, ...]:
    return tuple(getattr(contract, name, None) for name in ('conId', 'symbol', 'secType', 'exchange', 'currency', 'lastTradeDateOrContractMonth', 'strike', 'right', 'multiplier'))
