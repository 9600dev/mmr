"""The strategy service's start does its waiting off the event loop (STRAT-4).

The loop carries the tick intake, the management pass that keeps time exits
running, the RPC server and the pulse. At start it also made, itself, one call
to trader_service after another - every holding's exit feed, every declared
instrument, up to ten seconds each when the trader does not answer - read the
universes from the database, and looked up a hundred days of exchange calendar
at the first bar of the first instrument (2.8 s, 0.1 ms once they are known).

What is held here is WHERE each of these runs, not how long it took: a bound on
real time fails on a busy machine. What the start asks for, in which order, and
what it refuses are recorded from the tree before the change (``THE_ORDER``).
"""
import logging
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pandas as pd
import pytest
from ib_async import Contract

import trader.data.market_session as market_session
import trader.data.session_guard as session_guard
from test_runtime_authority_machine import LISTINGS, Stack, _asx, _environment  # noqa: F401  (autouse)
from test_runtime_disable_not_saved import HELD, _holding
from test_runtime_refused_entries import _a_process_that_has_loaded_nothing, _serve, _Trader
from test_strategy_runtime_b3 import M1, Recorder, _install, _runtime, _tick
from trader.objects import BarSize

D1 = BarSize.Days1
RIO = Contract(conId=4444, symbol='RIO', secType='STK', exchange='ASX', primaryExchange='ASX', currency='AUD')
AAPL = Contract(conId=265598, symbol='AAPL', secType='STK', exchange='SMART', primaryExchange='NASDAQ', currency='USD')
#: What the start asks trader_service and the universes for, in this order: the
#: loader reads the strategy's universe; then comes the holding's exit feed; the
#: instruments to hold; and the strategy's own, its universe last.
THE_ORDER = [('universe', 'asx'), ('resolve', HELD), ('publish', HELD), ('universe', 'asx'),
             ('resolve', 1111), ('publish', 1111), ('resolve', HELD), ('resolve', 3333), ('publish', 3333),
             ('universe', 'asx'), ('publish', 4444)]


def _in_sydney(row):
    row.timeZoneId = 'Australia/Sydney'                      # what the backfill reads off a catalogue row
    return row


class _Watched(_Trader):
    """The trader of the harness; notes each call and the thread it came from."""

    def __init__(self, calls):
        super().__init__()
        self.calls, self.connect = calls, AsyncMock()

    def _note(self, what, which):
        self.calls.append((what, which, threading.get_ident()))

    def resolve_symbol(self, conid):
        self._note('resolve', conid)
        return [_in_sydney(row) for row in super().resolve_symbol(conid)]

    def publish_contract(self, contract, delayed=False):
        self._note('publish', int(contract.conId))
        super().publish_contract(contract, delayed)


def _on_the_loop(calls):
    return [call[:2] for call in calls if call[2] == threading.get_ident()]


@pytest.fixture
def calendars(monkeypatch):
    """Every calendar unread, as in a new process; the days looked up, with the thread."""
    looked_up = []
    monkeypatch.setattr(market_session, '_schedule_cache', {})
    monkeypatch.setattr(market_session, '_calendar_cache', {})
    load = market_session._calendar

    def noted(name):
        looked_up.append(('calendar', name, threading.get_ident()))
        return load(name)
    monkeypatch.setattr(market_session, '_calendar', noted)
    return looked_up


@pytest.fixture
def started(tmp_path, monkeypatch, calendars):
    """A start with a holding on BHP and a strategy on three instruments and a
    universe, up to the service's own loop."""
    stack = Stack(tmp_path)
    calls = []
    try:
        _holding(stack, max_hold_bars=30)
        stack.entries['alpha'] = stack.entry('alpha', universe='asx')
        stack.write()
        runtime, _ = _a_process_that_has_loaded_nothing(stack, monkeypatch)
        runtime.trader_client = _Watched(calls)

        def universe(name):
            calls.append(('universe', name, threading.get_ident()))
            return SimpleNamespace(security_definitions=[_in_sydney(_asx(HELD)), _in_sydney(RIO)])
        runtime.universe_accessor = SimpleNamespace(get=universe)
        market_session._schedule_cache.clear()               # what the holding's own bars looked up
        market_session._calendar_cache.clear()
        calendars.clear()
        yield SimpleNamespace(stack=stack, runtime=runtime, calls=calls, serve=lambda: _serve(runtime, monkeypatch))
    finally:
        stack.close()


def test_the_start_asks_for_the_same_things_in_the_same_order(started):
    assert started.serve() == 1
    assert [call[:2] for call in started.calls] == THE_ORDER
    assert started.runtime.get_strategy('alpha') in started.runtime.strategies[4444]


def test_none_of_it_waits_on_the_loop(started):
    started.serve()
    assert started.calls and not _on_the_loop(started.calls)


def test_the_calendar_of_an_instrument_is_known_before_its_first_tick_can_come(started, calendars):
    published = []
    publish = started.runtime.trader_client.publish_contract

    def noted(contract, delayed=False):
        published.append(('ASX' in market_session._calendar_cache, len(market_session._schedule_cache)))
        publish(contract, delayed)
    started.runtime.trader_client.publish_contract = noted
    started.serve()
    assert published and all(loaded and days >= 3 for loaded, days in published), 'today and the days beside it'
    assert calendars and not _on_the_loop(calendars)


def test_a_conid_nothing_answers_for_still_puts_the_strategy_in_error(started, caplog):
    started.stack.entries['alpha'] = started.stack.entry('alpha', conids=[1111, 5555])
    started.stack.write()
    with caplog.at_level(logging.ERROR):
        assert started.serve() == 1
    alpha = started.runtime.get_strategy('alpha')
    assert alpha.state.name == 'ERROR' and alpha in started.runtime.strategies[1111]
    assert any('could not find security definition for conId 5555' in r.getMessage() for r in caplog.records)


def test_a_trader_that_does_not_answer_still_ends_the_start(started):
    """The supervisor starts the service again: as before, and not a service
    that runs with half its instruments unsubscribed."""
    answer = started.runtime.trader_client.resolve_symbol

    def silent(conid):
        if conid == 3333:
            raise TimeoutError('resolve_symbol')
        return answer(conid)
    started.runtime.trader_client.resolve_symbol = silent
    with pytest.raises(TimeoutError, match='resolve_symbol'):
        started.serve()


def test_a_strategy_replaced_while_the_start_subscribes_is_not_subscribed_after_it(started):
    """The RPC server answers during the start now, so a deploy can retire a
    strategy between two of its instruments. Subscribed all the same, the
    retired one would take the bars its replacement is waiting for: the two
    share one watermark."""
    runtime, trader, gone = started.runtime, started.runtime.trader_client, []
    answer = trader.resolve_symbol

    def retired_meanwhile(conid):
        if conid == 3333 and not gone:
            gone.append(runtime.get_strategy('alpha'))
            runtime.strategy_implementations.remove(gone[0])
        return answer(conid)
    trader.resolve_symbol = retired_meanwhile
    started.serve()
    assert gone[0] not in runtime.strategies.get(3333, []) and gone[0] not in runtime.strategies.get(4444, [])


def test_the_history_backfill_waits_off_the_loop_too(started, monkeypatch):
    runtime, calls, fetched = started.runtime, started.calls, []
    del runtime.get_historical_data                          # the real one

    def missing(security, calendar, date_range):
        fetched.append(security.conId)
        return []
    runtime.storage = SimpleNamespace(get_tickdata=lambda bar_size: SimpleNamespace(missing=missing))

    def calendar_for(security):
        calls.append(('exchange calendar', security.conId, threading.get_ident()))
        return object()
    monkeypatch.setattr(session_guard, 'calendar_for', calendar_for)
    started.serve()
    assert fetched == [1111, HELD, 3333, 4444]
    assert not runtime._backfill_failures and not runtime._backfill_pending
    assert not _on_the_loop(calls)


# ---------------------------------------------------------------------------
# The first bar of an instrument
# ---------------------------------------------------------------------------

def _now():
    """A minute with two more behind it on the same UTC day: the days beside
    it are then the days beside today, whenever the test is run."""
    now = pd.Timestamp.now(tz='UTC').floor('min')
    return now if (now + pd.Timedelta(minutes=3)).date() == now.date() else now - pd.Timedelta(minutes=5)


def _stored(rt, monkeypatch, bar_size, days=40):
    end = _now()
    if bar_size == D1:
        index = pd.date_range(end=end.normalize(), periods=days, freq='1D', name='date')
    else:
        index = pd.date_range(end=end, periods=24 * days, freq='1h', name='date')
    bars = pd.DataFrame({'open': 99.0, 'high': 99.0, 'low': 99.0, 'close': 99.0, 'volume': 10.0}, index=index)
    monkeypatch.setattr('trader.data.duckdb_store.DuckDBDataStore.read', lambda self, *args, **kwargs: bars.copy())


@pytest.mark.parametrize('bar_size', [M1, D1], ids=['1 min', '1 day'])
def test_the_history_is_judged_before_the_loop_is_handed_it(tmp_path, monkeypatch, calendars, bar_size):
    """The days a stored history spans are looked up by the thread that reads it."""
    rt = _runtime(tmp_path)
    _stored(rt, monkeypatch, bar_size)
    strategy = _install(rt, Recorder(), name='s', days=30)
    strategy.ctx.bar_size = bar_size
    rt.trader_client = _Watched([])
    subscribing = threading.Thread(target=rt.subscribe, args=(strategy, AAPL))
    subscribing.start()
    subscribing.join()
    calendars.clear()

    start = _now()
    rt.on_ticker_next(_tick(AAPL, start, volume=1.0))
    for job in list(rt._history_jobs.values()):
        job.result()
    assert len(rt._hist_bars[(AAPL.conId, bar_size)])
    for minute in (1, 2):
        rt.on_ticker_next(_tick(AAPL, start + pd.Timedelta(minutes=minute), volume=1.0 + minute))
    assert strategy.state.name == 'RUNNING'
    assert len(calendars) >= 35, 'each day of the history, by the reading thread'
    assert not _on_the_loop(calendars)


def test_a_calendar_that_cannot_be_judged_ahead_costs_the_history_nothing(tmp_path, monkeypatch):
    rt = _runtime(tmp_path)
    _stored(rt, monkeypatch, M1)
    rt._contracts = {AAPL.conId: AAPL}
    monkeypatch.setattr(rt, '_history_in_session', lambda *args: (_ for _ in ()).throw(RuntimeError('no calendar')))
    rt._prime_hist_bars(AAPL.conId, M1)
    assert len(rt._hist_bars[(AAPL.conId, M1)]) == 960


def test_a_calendar_that_cannot_be_looked_up_ahead_costs_no_feed(started, monkeypatch, caplog):
    """A holding's time exit rides on its feed; nothing done ahead of the feed
    may stand in front of it."""
    def broken(*args):
        raise RuntimeError('no calendar library')
    monkeypatch.setattr(market_session, 'calendar_name_for', broken)
    with caplog.at_level(logging.WARNING):
        started.serve()
    assert [call[:2] for call in started.calls] == THE_ORDER
    assert any('no calendar library' in record.getMessage() for record in caplog.records)
