"""History that `mmr recent`, `mmr glance` and `mmr ideas` ask of IB on the connection that trades (trader/listeners/history_requests.py).

A critic showed what an unanswered chart did: ib_async gave the request up after a minute and counted it, and from then on
``Trader._no_request_given_up`` let no ended order of another client stop holding shares. A close and a stop that went out
before were deferred. The first tests are of the real ``Trader``, ``IBAIORx`` and ib_async over a gateway in memory.
"""

import asyncio
from types import SimpleNamespace

import pytest
from ib_async import Contract

from reconnect_harness import LinkWorld, stock
from test_ib_lookups_are_bounded import _counters, _timed
from trader.listeners.history_requests import AT_ONCE, IN_TEN_MINUTES, HistoryRequests
from trader.listeners.ibreactive import IBAIORx, LOOKUP_TIMEOUT_S
from trader.messaging.trader_service_api import TraderServiceApi

ASK, CANCEL, ASK_TICKS, CANCEL_TICKS = 20, 25, 96, 107       # the numbers of the messages on the wire


@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch)
    world.hold(stock(265598, 'AAPL'), 100.0, 150.25)
    world.start()
    yield world
    world.close()


def _share(con_id=4391, symbol='AMD'):
    return Contract(conId=con_id, symbol=symbol, secType='STK', exchange='SMART', primaryExchange='NASDAQ', currency='USD')


CALLS = {
    'recent bars': (lambda api: api.get_recent(_share(), 600.0, 'TRADES', '5 secs', '600 S'), IBAIORx.RECENT_WITHIN_S, 'bars of AMD', (ASK, CANCEL)),
    'recent ticks': (lambda api: api.get_recent(_share(), 600.0, 'TRADES'), IBAIORx.RECENT_WITHIN_S, 'ticks of AMD', (ASK_TICKS, CANCEL_TICKS)),
    'days of ideas': (lambda api: api.get_history_bars(_share()), LOOKUP_TIMEOUT_S, 'bars of AMD', (ASK, CANCEL))}


def _sent(world):
    return [(message[0] if isinstance(message, tuple) else message) for message in world.gateway.session.unhandled]


@pytest.mark.parametrize('name', sorted(CALLS))
def test_history_that_never_comes_is_no_request_given_up(world, name):
    call, within, named, messages = CALLS[name]
    assert world.trader._no_request_given_up(world.ib) is True, 'premise'
    before, sent = _counters(world), len(_sent(world))
    outcome, took = _timed(world, call(TraderServiceApi(world.trader)))
    assert isinstance(outcome, TimeoutError) and str(outcome) == f'IB did not answer the request for {named} within {within:g}s' and took == pytest.approx(within)
    assert tuple(_sent(world)[sent:]) == messages            # and IB is told that nobody waits for it
    _timed(world, asyncio.sleep(200))
    assert _counters(world) == before and world.trader._no_request_given_up(world.ib) is True


def test_the_answer_to_the_cancel_ends_the_request(world):
    number = world.ib.client._reqIdSeq
    _timed(world, CALLS['recent bars'][0](TraderServiceApi(world.trader)))
    open_ones = world.trader.client._history()._open
    assert len(open_ones) == 1 and world.ib.wrapper.requests.find_by_reqid(number) is not None
    world.gateway.error(366, 'No historical data query found for ticker id', number)
    _timed(world, asyncio.sleep(1))
    assert not open_ones and world.ib.wrapper.requests.find_by_reqid(number) is None and world.trader._no_request_given_up(world.ib) is True


def test_each_is_told_what_ib_said_of_its_own_request(world):
    api = TraderServiceApi(world.trader)

    async def both():
        first = world.ib.client._reqIdSeq
        tasks = [asyncio.ensure_future(api.get_recent(_share(con_id, symbol), 600.0, 'TRADES', '1 min', '600 S')) for con_id, symbol in ((1, 'AA'), (2, 'BB'))]
        await asyncio.sleep(1)
        world.gateway.error(162, 'no data for BB', first + 1)
        world.gateway.error(200, 'no such AA', first)
        return await asyncio.gather(*tasks, return_exceptions=True)
    said, _took = _timed(world, both())
    assert [str(each) for each in said] == ['IB has nothing of it (error 200): no such AA', 'IB has nothing of it (error 162): no data for BB']


def test_a_glance_at_twelve_that_nobody_answers_ends_and_leaves_no_trace(world):
    shares = [_share(5000 + number, f'S{number}') for number in range(12)]
    before = _counters(world)
    outcome, took = _timed(world, TraderServiceApi(world.trader).get_glance(shares))
    assert took == pytest.approx(IBAIORx.RECENT_WITHIN_S, abs=0.5) and len(outcome) == 12
    assert all(each['minutes'] == each['days'] == [] and each['quote'] == {} and each['hours'] is None and len(each['wrong']) == 3 for each in outcome)
    _timed(world, asyncio.sleep(200))
    assert _counters(world) == before and world.trader._no_request_given_up(world.ib) is True


# ── the rules, with an IB that a test answers ────────────────────────────────

class _Ib:
    def __init__(self):
        self.client = SimpleNamespace(_reqIdSeq=1, cancelHistoricalData=self._cancel, cancelHistoricalTicks=self._cancel)
        self.asked, self.cancelled, self.answers, self.errorEvent = [], [], {}, self

    def __iadd__(self, handler):
        self.heard = handler
        return self

    def _cancel(self, number):
        self.cancelled.append(number)

    async def _request(self, name):
        number, self.client._reqIdSeq = self.client._reqIdSeq, self.client._reqIdSeq + 1
        self.asked.append((round(asyncio.get_running_loop().time(), 1), name))
        self.answers[number] = asyncio.get_running_loop().create_future()
        return await self.answers[number]

    async def reqHistoricalDataAsync(self, contract, **asked):
        assert asked['timeout'] == 0                         # ib_async would abandon it otherwise
        return await self._request(contract.symbol)

    async def reqHistoricalTicksAsync(self, contract, *_asked):
        return await self._request(contract.symbol)


def _run(test):
    from reconnect_harness import VirtualClockLoop
    loop = VirtualClockLoop()
    try:
        return loop.run_until_complete(test(_Ib()))
    finally:
        loop.close()


def test_two_who_ask_the_same_share_a_request_until_nobody_waits():
    async def test(ib):
        history = HistoryRequests(ib)

        def bars(within):
            return asyncio.ensure_future(history.bars(_share(), '2 D', '1 min', 'TRADES', False, within))
        impatient, patient = bars(5), bars(50)
        await asyncio.wait([impatient])
        assert isinstance(impatient.exception(), TimeoutError) and ib.cancelled == [] and len(ib.asked) == 1
        ib.answers[1].set_result(['bar'])
        late = await patient
        assert late.rows == ['bar'] and late.age > 4 and not late.again and not history._open           # slow, and not told a second time
        alone = bars(5)
        await asyncio.wait([alone])
        assert ib.cancelled == [2]
        anew = bars(5)                                       # what was cancelled is not waited for by the next one
        await asyncio.sleep(1)
        ib.answers[3].set_result(['new'])
        assert (await anew).rows == ['new'] and len(history._open) == 1
        ib.answers[2].set_result([])
        await asyncio.sleep(0.1)
        assert not history._open and not history._said
    _run(test)


def test_a_caller_who_is_cancelled_leaves_the_request_to_ib():
    async def test(ib):
        history = HistoryRequests(ib)
        caller = asyncio.ensure_future(history.ticks(_share(), 100, 1000, 'TRADES', 20))
        await asyncio.sleep(1)
        caller.cancel()
        await asyncio.wait([caller])
        assert caller.cancelled() and ib.cancelled == [1] and not ib.answers[1].done()
    _run(test)


def test_ibs_pacing_rules_are_kept():
    async def test(ib):
        history, loop = HistoryRequests(ib), asyncio.get_running_loop()

        async def answered():
            while True:
                for each in ib.answers.values():
                    if not each.done():
                        each.set_result(['row'])
                await asyncio.sleep(0.05)
        answering = asyncio.ensure_future(answered())
        began = loop.time()
        await asyncio.gather(*(history.ticks(_share(), end, 1000, 'TRADES', 20) for end in range(7)))
        assert [round(at - began) for at, _name in ib.asked] == [0] * 5 + [2] * 2           # five of one instrument in two seconds
        again = [await history.bars(_share(1, 'AA'), '600 S', '5 secs', 'TRADES', False, 20) for _ in range(2)]
        assert len(ib.asked) == 8 and again[1].rows == again[0].rows                        # the same within fifteen seconds is not asked again
        assert [answer.age > 0.04 for answer in again] == [True, True]
        ticks = [await history.ticks(_share(2, 'BB'), 100, 1000, 'TRADES', 20) for _ in range(2)]
        assert len(ib.asked) == 9 and ticks[0].rows == ticks[1].rows
        await asyncio.sleep(16)
        await history.bars(_share(1, 'AA'), '600 S', '5 secs', 'TRADES', False, 20)
        assert len(ib.asked) == 10
        for number in range(IN_TEN_MINUTES - 10):
            await history.ticks(_share(100 + number, f'S{number}'), 100, 1000, 'TRADES', 20)
        with pytest.raises(RuntimeError, match=r'IB allows 60 requests .* in ten minutes, and they are used up: the next one in 5\d\d s\. Bars of "1 min" and longer do not count'):
            await history.ticks(_share(99, 'ONE'), 100, 1000, 'TRADES', 20)
        assert (await history.bars(_share(99, 'ONE'), '2 D', '1 min', 'TRADES', False, 20)).rows == ['row']
        await asyncio.sleep(600)
        assert (await history.ticks(_share(99, 'ONE'), 100, 1000, 'BID_ASK', 20)).rows == ['row'] and sum(each.cost for each in history._sent) == 2     # a quote counts twice
        answering.cancel()
    _run(test)


def test_what_came_to_nothing_is_not_asked_again_within_fifteen_seconds():
    """Counted from when it was sent, and not from when it was wished for."""
    async def test(ib):
        history, loop = HistoryRequests(ib), asyncio.get_running_loop()
        began = loop.time()
        with pytest.raises(asyncio.TimeoutError):
            await history.ticks(_share(), 100, 1000, 'TRADES', 5)
        with pytest.raises(asyncio.TimeoutError, match='was asked for 5 seconds ago without an answer, and IB allows the same request once in 15'):
            await history.ticks(_share(), 100, 1000, 'TRADES', 5)
        patient = asyncio.ensure_future(history.ticks(_share(), 100, 1000, 'TRADES', 20))
        await asyncio.sleep(11)
        assert [round(at - began) for at, _name in ib.asked] == [0, 15] and ib.cancelled == [1]
        ib.answers[2].set_result(['late'])
        assert (await patient).rows == ['late'] and (await history.ticks(_share(), 100, 1000, 'TRADES', 5)).rows == ['late'] and len(ib.asked) == 2
    _run(test)


def test_no_more_than_so_many_are_open_at_once():
    async def test(ib):
        history = HistoryRequests(ib)
        asking = [asyncio.ensure_future(history.bars(_share(number + 1, f'S{number}'), '2 D', '1 min', 'TRADES', False, 60)) for number in range(AT_ONCE)]
        await asyncio.sleep(0.1)
        late = asyncio.ensure_future(history.bars(_share(77, 'LATE'), '2 D', '1 min', 'TRADES', False, 5))
        await asyncio.wait([late])
        assert len(ib.asked) == AT_ONCE and str(late.exception()) == f'IB has not answered {AT_ONCE} earlier requests for history: bars of LATE was not asked for'
        patient = asyncio.ensure_future(history.bars(_share(77, 'LATE'), '2 D', '1 min', 'TRADES', False, 5))
        await asyncio.sleep(1)
        ib.answers[1].set_result([])
        await asyncio.sleep(0.1)
        assert ib.asked[-1][1] == 'LATE'
        for each in ib.answers.values():
            each.done() or each.set_result([])
        await asyncio.gather(*asking, patient)
    _run(test)


def test_all_pages_of_ticks_have_one_deadline():
    """Five pages of twelve seconds each were a minute, for a caller that waits half of one."""
    async def test(ib):
        rx = IBAIORx.__new__(IBAIORx)
        rx.ib = ib
        import time
        now = time.time()

        async def slowly():
            for number in range(1, 6):
                while number not in ib.answers:
                    await asyncio.sleep(0.05)
                await asyncio.sleep(12)
                import datetime as dt
                ib.answers[number].set_result([SimpleNamespace(time=dt.datetime.fromtimestamp(int(now) - 10 * number + at, dt.timezone.utc), price=1.0, size=1.0, exchange='X') for at in range(10)])
        answering, began = asyncio.ensure_future(slowly()), asyncio.get_running_loop().time()
        said = await rx.get_recent(_share(), 3600.0, 'TRADES')
        assert asyncio.get_running_loop().time() - began == pytest.approx(IBAIORx.RECENT_WITHIN_S, abs=0.2)
        assert said['whole'] is False and len(said['rows']) == 20 and 'IB did not answer the request for ticks of AMD' in said['said'][0]
        answering.cancel()
    _run(test)


def test_an_answer_is_of_the_moment_at_which_it_came(monkeypatch):
    """Five seconds asked for behind two seconds of pacing had seven bars; and the same answer, given again four seconds later, "nothing came in the last 5 seconds"."""
    from trader.data import recent
    from trader.listeners import history_requests

    async def test(ib):
        loop = asyncio.get_running_loop()
        monkeypatch.setattr(history_requests.time, 'time', lambda: 1_798_000_000.0 + loop.time())
        import datetime as dt
        rx = IBAIORx.__new__(IBAIORx)
        rx.ib = ib

        async def answered():
            while True:
                for each in ib.answers.values():
                    if not each.done():
                        now = int(history_requests.time.time())
                        each.set_result([SimpleNamespace(date=dt.datetime.fromtimestamp(now - age, dt.timezone.utc), open=1.0, high=1.0, low=1.0, close=1.0, volume=1.0, average=1.0, barCount=1) for age in range(30, 0, -1)])
                await asyncio.sleep(0.05)
        answering = asyncio.ensure_future(answered())
        for number in range(5):                              # what the rules allow in two seconds
            await rx._history().ticks(_share(), 100 + number, 10, 'TRADES', 20)
        asked_at = history_requests.time.time()
        first = await rx.get_recent(_share(), 5.0, 'TRADES', '1 secs', '30 S')
        assert first['at'] - asked_at == pytest.approx(2, abs=0.2)
        await asyncio.sleep(4)
        again = await rx.get_recent(_share(), 5.0, 'TRADES', '1 secs', '30 S')
        told = [recent.told(each['rows'], recent.asked(5, bar_size='1 secs'), each['at'], 5) for each in (first, again)]
        assert again['at'] == first['at'] and told[0] == told[1] and len(told[0]['rows']) in (5, 6) and 'notes' not in told[0]
        assert first['said'] == [] and again['said'] == ['asked of IB 4 seconds ago: it answers the same question once in fifteen seconds']
        answering.cancel()
    _run(test)
