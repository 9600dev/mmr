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
from collections import deque
from typing import Any, Awaitable, Callable, Deque, Dict, Hashable, List, NamedTuple, Tuple

AT_ONCE = 20                             # IB takes fifty, and the other services of this login ask too
IN_TEN_MINUTES, OF_ONE_IN_TWO_SECONDS, SAME_AGAIN_S = 60, 5, 15.0
SMALL = ('1 secs', '5 secs', '10 secs', '15 secs', '30 secs')


class Answer(NamedTuple):
    rows: list
    said: List[Tuple[int, str]]          # what IB said of it: code and words
    age: float                           # seconds since it was asked


class HistoryRequests:
    """Of one ``ib_async.IB``; a new connection has a new one."""

    def __init__(self, ib: Any) -> None:
        self.ib = ib
        self._open: Dict[Hashable, Tuple[asyncio.Task, int, Callable[[int], Any], List[int]]] = {}    # what was asked: the task, its number, how to tell IB that nobody waits, and how many do
        self._said: Dict[int, List[Tuple[int, str]]] = {}
        self._sent: Deque[Tuple[float, int, Hashable]] = deque()           # what counts for the pacing rules: when, how much, and of what
        self._kept: Dict[Hashable, Tuple[float, Answer]] = {}
        ib.errorEvent += self._heard

    def _heard(self, number: Any, code: Any, words: Any, *_more: Any) -> None:
        if number in self._said:
            self._said[number].append((code, ' '.join(str(words).split())))

    async def bars(self, contract: Any, duration: str, bar_size: str, what: str, regular: bool, within: float, dates: int = 2) -> Answer:
        key = ('bars', *_of(contract), duration, bar_size, what, regular, dates)
        small, now = bar_size in SMALL, asyncio.get_running_loop().time()
        self._kept = {each: kept for each, kept in self._kept.items() if now - kept[0] < SAME_AGAIN_S}
        if small and key in self._kept:
            return self._kept[key][1]._replace(age=now - self._kept[key][0])

        async def ask() -> list:                             # 0: ib_async waits as long as it takes, and we do not
            return list(await self.ib.reqHistoricalDataAsync(contract, endDateTime='', durationStr=duration, barSizeSetting=bar_size, whatToShow=what, useRTH=regular, formatDate=dates, timeout=0) or [])
        answer = await self._ask(key, ask, self.ib.client.cancelHistoricalData, within, f'bars of {contract.symbol}', (*_of(contract), what) if small else None, 2 if what == 'BID_ASK' else 1)
        if small:
            self._kept[key] = (now, answer)
        return answer

    async def ticks(self, contract: Any, end: Any, number: int, what: str, within: float) -> Answer:
        async def ask() -> list:
            return list(await self.ib.reqHistoricalTicksAsync(contract, '', end, number, what, False, True) or [])
        return await self._ask(('ticks', *_of(contract), end, number, what), ask, self.ib.client.cancelHistoricalTicks, within, f'ticks of {contract.symbol}', (*_of(contract), what), 2 if what == 'BID_ASK' else 1)

    async def _ask(self, key: Hashable, ask: Callable[[], Awaitable[list]], cancel: Callable[[int], Any], within: float, name: str, counts_for: Any, cost: int) -> Answer:
        loop = asyncio.get_running_loop()
        began = loop.time()
        until = began + within
        while key not in self._open:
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
            self._begin(key, ask, cancel, loop)
        task, number, _cancel, waiting = self._open[key]
        said = self._said[number]
        waiting[0] += 1
        try:
            await asyncio.wait({task}, timeout=max(0.0, until - loop.time()))         # which leaves it running, also if this caller is cancelled
        finally:
            waiting[0] -= 1
            if not task.done() and not waiting[0]:           # and whoever asks the same from now on asks anew
                self._open[('given up', number)] = self._open.pop(key)
                self._not_wanted(number, cancel)
        if not task.done():
            raise asyncio.TimeoutError(f'IB did not answer the request for {name} within {within:g}s')
        if task.cancelled():
            raise ConnectionError(f'the connection to IB ended before the {name} came')
        return Answer(task.result(), said, loop.time() - began)

    def _begin(self, key: Hashable, ask: Callable[[], Awaitable[list]], cancel: Callable[[int], Any], loop: asyncio.AbstractEventLoop) -> None:
        number = self.ib.client._reqIdSeq                    # that it is about to get: it is sent before the next line, with nothing between them
        said = self._said[number] = []
        task: asyncio.Task = asyncio.Task(ask(), loop=loop, eager_start=True)          # type: ignore[arg-type]
        self._open[key] = (task, number, cancel, [0])

        def over(ended: asyncio.Task) -> None:
            for each in [each for each, (of, *_rest) in self._open.items() if of is ended]:
                del self._open[each]
            if self._said.get(number) is said:
                del self._said[number]
            if not ended.cancelled():
                ended.exception()                            # nobody may be waiting for it any more
        task.add_done_callback(over)

    @staticmethod
    def _not_wanted(number: int, cancel: Callable[[int], Any]) -> None:
        try:
            cancel(number)
        except Exception:                                    # noqa: BLE001 - no connection: the request ends with it
            pass

    def _pause(self, of: Hashable, cost: int, now: float) -> float:
        """Seconds until IB's rules allow one more; 0 if they do, and then it is counted."""
        while self._sent and now - self._sent[0][0] >= 600:
            self._sent.popleft()
        if sum(each[1] for each in self._sent) + cost > IN_TEN_MINUTES:
            raise RuntimeError(f'IB allows {IN_TEN_MINUTES} requests for ticks and for bars of less than a minute in ten minutes, and they are used up: the next one in '
                               f'{600 - (now - self._sent[0][0]):.0f} s. Bars of "1 min" and longer do not count')
        close = [each for each in self._sent if each[2] == of and now - each[0] < 2.0]
        if sum(each[1] for each in close) + cost > OF_ONE_IN_TWO_SECONDS:
            return max(0.01, 2.0 - (now - close[0][0]))
        self._sent.append((now, cost, of))
        return 0.0


def _of(contract: Any) -> Tuple[Any, ...]:
    return tuple(getattr(contract, name, None) for name in ('conId', 'symbol', 'secType', 'exchange', 'currency', 'lastTradeDateOrContractMonth', 'strike', 'right', 'multiplier'))
