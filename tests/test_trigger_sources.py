"""What several sources say, put in one order (trader/triggers/service.py): the two logs after an outage, prices that waited.

A signal and a fill are read from two files, and each price comes by itself. Which of them was first decides which belong
together, what a rest leaves out, and whether a level was reached before another one or after it.
"""

import asyncio
import datetime as dt
import json
import sqlite3
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from trader.data.execution_journal import ExecutionJournal
from trader.data.signal_log import path_of
from trader.triggers import service as services
from trader.triggers.book import TriggerBook
from trader.triggers.service import TriggerService

T0 = 1_000_000.0
A, FILLED = {'signal': 'a'}, {'order': 'filled'}


def _payload(second, what, number, order_id=None, **metadata):
    signal = what in ('a', 'b')
    return json.dumps({'event_type': 'SIGNAL' if signal else f'ORDER_{what.upper()}', 'timestamp': dt.datetime.fromtimestamp(T0 + second).isoformat(), 'strategy_name': what if signal else 'x',
                       'conid': number, 'symbol': f'S{number}', 'action': 'BUY', 'quantity': 1.0, 'price': 10.0, 'order_id': number if order_id is None else order_id, 'signal_probability': 1.0,
                       'metadata': {'remaining': 0, 'status': 'Filled', **metadata}})


class _Desk:
    """The service without its loops, on two logs that a test writes. ``fired``: when, in seconds."""

    def __init__(self, directory, clock):
        self.path, self.fired = str(Path(directory) / 'mmr.duckdb'), []
        if not Path(path_of(self.path)).exists():
            with sqlite3.connect(path_of(self.path)) as signals:
                signals.executescript('CREATE TABLE signals (id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT, payload TEXT); CREATE TABLE complete (one INTEGER PRIMARY KEY, up_to REAL)')
            ExecutionJournal(self.path).close()
        self.service = service = TriggerService(self.path)
        service.clock, service.loop, service.something = clock, asyncio.get_running_loop(), asyncio.Event()
        service.book = TriggerBook(str(Path(directory) / 'triggers.sqlite'))
        service.book.away = service.away
        service.mmr = SimpleNamespace(link_to_ib=lambda: ('', True))
        found = service.book._found
        service.book._found = lambda trigger, events, at, *more: self.fired.append(at - T0) or found(trigger, events, at, *more)

    def write(self, *rows, complete):
        with sqlite3.connect(path_of(self.path)) as signals, sqlite3.connect(self.path + '.execution.sqlite3') as orders:
            for second, what, number, *more in rows:
                if what in ('a', 'b'):
                    signals.execute('INSERT INTO signals (at, payload) VALUES (?, ?)', ['', _payload(second, what, number)])
                else:
                    orders.execute('INSERT INTO broker_event_outbox (identity, payload) VALUES (?, ?)', [f'{second} {what} {number} {more}', _payload(second, what, number, **(more[0] if more else {}))])
            signals.execute('INSERT OR REPLACE INTO complete VALUES (1, ?)', [T0 + complete])

    def close(self):
        self.service.book.close()
        for each in self.service.opened.values():
            each.close()


def _on_a_desk(play):
    async def main():
        now = [T0]
        with tempfile.TemporaryDirectory() as directory:
            desk = _Desk(directory, lambda: now[0])
            try:
                return await play(desk, now)
            finally:
                desk.close()
    return asyncio.run(main())


def _after_an_outage(when, rows, looks, cooldown=0.0, at_once=500):
    """When it fires if the service looks at these seconds only."""
    async def play(desk, now):
        service, left = desk.service, list(rows)
        services.EVENTS_AT_ONCE = at_once
        service.book.add('default', 't', {'when': when, 'expires_s': 7200, 'repeat': True, 'cooldown_s': cooldown or None}, T0)
        for look in looks:
            now[0] = T0 + look
            desk.write(*[row for row in left if row[0] <= look], complete=look)
            left = [row for row in left if row[0] > look]
            await service.ask_trader()
            await service.read_logs()
            await service.pass_time()
        return desk.fired
    before = services.EVENTS_AT_ONCE
    try:
        return _on_a_desk(play)
    finally:
        services.EVENTS_AT_ONCE = before


def test_the_signal_and_the_fill_that_belong_together_after_an_outage():
    """Signals at 1 and 6, fills at 5 and 11: two pairs. The log of signals was read first, and 5 and 6 were the only one."""
    when, rows = {'all': [A, FILLED], 'within': '6s', 'same_symbol': False}, [(1, 'a', 1), (5, 'filled', 1), (6, 'a', 1), (11, 'filled', 1)]
    assert _after_an_outage(when, rows, range(1, 30)) == [5, 11] == _after_an_outage(when, rows, [60])


def test_a_rest_leaves_out_what_came_in_it_and_nothing_before_it():
    when = {'any': [A, FILLED]}
    assert _after_an_outage(when, [(60, 'a', 1), (10, 'filled', 1)], [100], cooldown=30) == [10, 60]


_WHEN = st.sampled_from([
    {'any': [A, FILLED]}, {'all': [A, FILLED], 'within': 20, 'same_symbol': False}, {'then': [A, FILLED], 'within': 30}, {'then': [FILLED, A], 'within': 30, 'same_symbol': False},
    {'after': A, 'unless': FILLED, 'within': 15}, {'any': [{'after': A, 'unless': FILLED, 'within': 15}, {'order': 'cancelled'}]}, {'count': {'any': [A, FILLED]}, 'times': 3, 'within': 60, 'same_symbol': False},
    {'then': [A, {'order': 'cancelled'}, {'time': 'every 1m'}], 'within': '3m', 'same_symbol': False}, {'all': [A, {'time': 'every 1m'}], 'within': 50}])


@settings(max_examples=40, deadline=None)
@given(_WHEN, st.lists(st.tuples(st.integers(1, 240), st.sampled_from(['a', 'b', 'filled', 'cancelled']), st.integers(1, 2)), max_size=12, unique_by=lambda row: row[0]),
       st.lists(st.integers(1, 250), max_size=3), st.sampled_from([0, 40]), st.sampled_from([2, 3, 500]))
def test_two_logs_say_the_same_whenever_they_are_read(when, rows, looks, cooldown, at_once):
    rows = sorted(rows)
    assert sorted(_after_an_outage(when, rows, [*sorted(set(looks)), 260], cooldown, at_once)) == sorted(_after_an_outage(when, rows, [*range(1, 260, 2), 260], cooldown))


def test_a_log_that_cannot_be_read_does_not_hold_up_the_other():
    async def play(desk, now):
        desk.service.book.add('default', 't', {'when': {'any': [A, FILLED]}, 'expires_s': 7200, 'repeat': True}, T0)
        now[0] = T0 + 50
        desk.write((10, 'a', 1), complete=50)
        Path(desk.path + '.execution.sqlite3').unlink()
        await desk.service.read_logs()
        return desk.fired
    assert _on_a_desk(play) == [10]


# ── after a restart ──────────────────────────────────────────────────────────

@pytest.mark.parametrize('before', [700.0, 760.0])
def test_a_clock_of_the_time_away_does_not_go_by_the_price_from_before_it(before):
    """`every 1m while SPY below 730`, and ten minutes away: 760 from before it left the minutes out, and 700 told them as if it were known."""
    async def play(desk, now):
        service = desk.service
        spec = {'when': {'on': {'time': 'every 1m'}, 'while': {'price': 'SPY', 'below': 730}}, 'expires_s': 7200, 'repeat': True, 'when_busy': 'queue',
                'listings': {'1': {'conId': 5, 'contract': {'conId': 5, 'symbol': 'SPY', 'secType': 'STK', 'currency': 'USD'}, 'quoted_in': 'USD'}}}
        service.book.add('default', 't', spec, T0)
        await service.ask_trader()
        await service.read_logs()
        service._price(5, {'price': before, 'symbol': 'SPY', 'at': T0 + 1})
        now[0] = T0 + 2
        await service.pass_time()
        service.book.close()
        now[0] = T0 + 605
        again = _Desk(Path(desk.path).parent, desk.service.clock)
        await again.service.pass_time()
        assert again.fired == []                             # the logs come first
        await again.service.read_logs()
        await again.service.pass_time()
        assert again.fired == [60.0 * n for n in range(1, 11)]
        call, _why = again.service.book.take('default', now[0])
        assert call['signals'][0]['found'][0]['not_known'] == [{'leaf': 'state', 'of': 'SPY below 730', 'from_at': T0 + 60, 'to_at': T0 + 60}]
        await again.service.ask_trader()
        again.service._price(5, {'price': 760.0, 'symbol': 'SPY', 'at': T0 + 606})
        now[0] = T0 + 661
        await again.service.pass_time()
        assert len(again.fired) == 10                        # it is known again, and is not so
        again.close()
        desk.service.book = TriggerBook(':memory:')
    _on_a_desk(play)


# ── prices that waited ───────────────────────────────────────────────────────

def test_prices_of_two_instruments_are_looked_at_in_the_order_in_which_they_came():
    """F was at 9, then SPY at 101, then F at 11: F went above 10 while SPY was above 100. All of F was looked at before SPY."""
    async def play(desk, now):
        listing = lambda conid, symbol: {'conId': conid, 'contract': {'conId': conid, 'symbol': symbol, 'secType': 'STK', 'currency': 'USD'}, 'quoted_in': 'USD'}
        spec = {'when': {'on': {'price': 'F', 'above': 10}, 'while': {'price': 'SPY', 'above': 100}}, 'expires_s': 7200, 'listings': {'0': listing(5, 'F'), '1': listing(6, 'SPY')}}
        desk.service.book.add('default', 't', spec, T0)
        await desk.service.ask_trader()
        now[0] = T0 + 9
        for second, conid, price in ((1, 5, 8.0), (2, 6, 99.0), (3, 5, 9.0), (4, 6, 101.0), (5, 5, 11.0)):
            desk.service._price(conid, {'price': price, 'symbol': 'F' if conid == 5 else 'SPY', 'at': T0 + second})
        await asyncio.sleep(0.05)
        return desk.fired
    assert _on_a_desk(play) == [5.0]


def test_a_full_disk_is_asked_again_in_a_second_and_not_at_once():
    async def play(desk, now):
        service, tried = desk.service, []
        def price(conid, quote):
            tried.append(quote)
            raise OSError('no space left')
        service.price = price
        for number in range(3 * services.PRICES_IN_A_ROW):
            service._price(5, {'price': float(number)})
        await asyncio.sleep(0.2)
        assert len(tried) == 1 and len(service.prices) == 3 * services.PRICES_IN_A_ROW and service.prices[0][1] == {'price': 0.0}
        service.price = lambda conid, quote: tried.append(quote)
        await asyncio.sleep(1.1)
        assert [each['price'] for each in tried[1:]] == [float(number) for number in range(3 * services.PRICES_IN_A_ROW)] and not service.prices and not service.trouble
    _on_a_desk(play)


# ── an order that is over ────────────────────────────────────────────────────

def test_an_order_that_is_over_is_not_waited_for():
    """`no order filled #1934 for 10m` was set a second after it had been filled, and after ten minutes said that it was not."""
    async def play(desk, now):
        now[0] = T0 + 100
        desk.write((10, 'filled', 1, {'order_id': 1934}), (20, 'filled', 1, {'order_id': 7, 'remaining': 3, 'status': 'Submitted'}), complete=100)
        service, newest = desk.service, desk.service._newest('order')
        with pytest.raises(ValueError, match='order 1934 is over: it was filled at .* Nothing more comes of it'):
            service._is_not_over(1934, newest)
        service._is_not_over(7, newest), service._is_not_over(1, newest)
        service._is_not_over(1934, newest - 2)               # it comes after the row up to which was looked: it is an event
        now[0] = T0 + 10 + 86401
        service._is_not_over(1934, newest)                   # the number of another day's order
    _on_a_desk(play)
