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
from hypothesis import example, given, settings, strategies as st

from trader.data.execution_journal import ExecutionJournal
from trader.data.signal_log import path_of
from trader.triggers import service as services
from trader.triggers.book import TriggerBook
from trader.triggers.conditions import leaves, parse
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
        service.book.away, service.book.fate = service.away, service._fate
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
        for each in self.service.workers.values():
            each.shutdown()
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


def _after_an_outage(when, rows, looks, cooldown=0.0, at_once=100, locked={}):
    """When it fires if the service looks at these seconds only. ``rows``: in the order in which they were written."""
    async def play(desk, now):
        service, left = desk.service, list(rows)
        services.EVENTS_AT_ONCE = at_once
        service.book.add('default', 't', {'when': when, 'expires_s': 7200, 'repeat': True, 'cooldown_s': cooldown or None}, T0)
        for number, look in enumerate(looks):
            now[0] = T0 + look
            desk.write(*[row for row in left if row[0] <= look], complete=look)
            left = [row for row in left if row[0] > look]
            await service.ask_trader()
            only = number in locked and len(locked) > 2      # it is locked all the time
            if number in locked:                             # one of the two cannot be read just now
                read = service._rows_after

                def rows_after(kind, *more):
                    if kind == locked[number]:
                        raise sqlite3.OperationalError('database is locked')
                    return read(kind, *more)
                service._rows_after = rows_after
                await service.read_logs()
                service._rows_after = read
            if not only:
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
    for source in ('order', 'signal'):
        assert _after_an_outage(when, rows, [60], locked={0: source}) == [5, 11]


def test_fills_that_were_written_in_another_order_than_they_were_made():
    """Signals at 5 and 11, and fills of 6 and of 1 in this order: two pairs, and there was one."""
    when = {'all': [A, FILLED], 'within': '6s', 'same_symbol': False}
    assert _after_an_outage(when, [(5, 'a', 1), (11, 'a', 1), (6, 'filled', 1), (1, 'filled', 1)], [60]) == [5, 11]


def test_what_did_not_come_is_told_before_what_came_after_it():
    """Nothing followed the signal of 1 by 16, and at 20 an order was cancelled. With a rest of 40 s it is told of 16; after an outage it was 20, and 16 as well."""
    when, rows = {'any': [{'after': A, 'unless': FILLED, 'within': 15}, {'order': 'cancelled'}]}, [(1, 'a', 1), (20, 'cancelled', 1)]
    assert _after_an_outage(when, rows, range(1, 30), 40) == [16] == _after_an_outage(when, rows, [60], 40)


def test_what_is_on_the_next_page_of_a_log_is_waited_for():
    """A signal at 1, and its fill of 5 was heard of after a hundred others: "nothing was filled by 11" was told after the first hundred."""
    for others in (98, 99, 100, 101):
        rows = [(1, 'a', 1), *((20, 'filled', 2, {'order_id': 100 + number}) for number in range(others)), (5, 'filled', 1)]
        assert _after_an_outage({'after': A, 'unless': FILLED, 'within': 10}, rows, [60]) == []


@pytest.mark.parametrize('others', [96, 97, 98, 99, 100])
def test_one_log_is_read_to_its_end_too_before_its_rows_are_put_together(others):
    """Fills of 1, 6, 5 and 12 in this order, two within six seconds: 1 and 5, 6 and 12. With the page ending between them it was 1 and 6."""
    rows = [*((0, 'submitted', 9, {'order_id': 100 + number}) for number in range(others)), *((second, 'filled', 1, {'order_id': second}) for second in (1, 6, 5, 12))]
    assert _after_an_outage({'count': FILLED, 'times': 2, 'within': 6}, rows, [60]) == [5, 12]


PRICES = {'price': 'F', 'above': 100}


@pytest.mark.parametrize('looks', [[5.125, 12, 15, 20], [5.5, 12, 15, 20], [1.5, 5.2, 5.4, 11, 13, 20], [30]])
def test_a_price_is_not_put_together_with_what_a_log_says_before_the_log_was_read(looks):
    """Two of any: prices at 1 and 5.25, signals at 5 and 11.25. Read at 5.5 the price was ahead of the signal of 5, and 1 and 5.25 were the only pair."""
    assert _with_prices({'count': {'any': [A, PRICES]}, 'times': 2, 'within': '6s', 'same_symbol': False}, [(5, 'a', 1), (11.25, 'a', 1)], [1, 5.25], looks) == [5, 11.25]


def test_no_two_are_told_within_the_rest_whatever_was_heard_of_first():
    """A price of 50 is told at once, and then a locked log gives up its signals of 5 and 6: the first of them is told and not both."""
    assert _with_prices({'any': [A, PRICES]}, [(5, 'a', 1), (6, 'a', 1)], [50], [51, 60], cooldown=40, locked=1) == [50, 5]
    assert _with_prices({'any': [A, PRICES]}, [(5, 'a', 1), (6, 'a', 1)], [50], [7, 60], cooldown=40) == [5, 50]


@settings(max_examples=60, deadline=None)
@given(st.sampled_from([{'count': {'any': [A, PRICES]}, 'times': 2, 'within': '6s', 'same_symbol': False}, {'then': [PRICES, A], 'within': '8s', 'same_symbol': False},
                        {'then': [A, PRICES], 'within': '8s', 'same_symbol': False}, {'all': [A, PRICES, FILLED], 'within': '20s', 'same_symbol': False},
                        {'count': {'any': [{'time': 'every 1m'}, A, FILLED]}, 'times': 2, 'within': '9s', 'same_symbol': False}]),
       st.lists(st.tuples(st.integers(1, 150).map(lambda number: number / 2), st.sampled_from(['a', 'filled'])), max_size=8, unique=True),
       st.lists(st.integers(1, 150).map(lambda number: number / 2 + 0.25), max_size=5, unique=True), st.lists(st.integers(1, 320).map(lambda number: number / 4), max_size=4), st.integers(0, 2))
@example({'count': {'any': [A, PRICES]}, 'times': 2, 'within': '6s', 'same_symbol': False}, [(0.5, 'a')], [0.75, 1.25, 11.25], [], 0)      # a whole run found it, 2026-12-23
def test_prices_and_logs_say_the_same_whenever_the_logs_are_read(when, rows, prices, looks, locked):
    """Or it says what was not known: a log that nobody could read for ten seconds is not waited for any longer."""
    rows = [(second, what, number + 1) for number, (second, what) in enumerate(sorted(rows))]
    looks = sorted({*looks, 85.0})                           # the clock strikes at 60
    gaps, often = [], sorted(_with_prices(when, rows, prices, [number / 2 for number in range(1, 171)]))
    assert sorted(_with_prices(when, rows, prices, looks, locked=min(locked, len(looks) - 1), gaps=gaps)) == often or any(gap['to_at'] - gap['from_at'] >= 0 for gap in gaps)


def test_a_rest_is_held_against_every_time_that_a_log_can_still_speak_of():
    """A hundred prices were told while the log was locked, and the hundred and first moment was forgotten: 5 AND 6 were told then."""
    prices = [50 + 40 * number for number in range(101)]
    told = _with_prices({'any': [A, PRICES]}, [(5, 'a', 1), (6, 'a', 1)], prices, [4100, 4101], cooldown=40, locked=1)
    assert told == [*prices, 5]


@pytest.mark.parametrize('beside', [False, True])
def test_what_was_not_waited_for_any_longer_is_said(beside):
    """The strategy service says for 20 s that its log is complete up to 0. A pair of prices is told after ten of them, and that a signal may belong between them."""
    async def play(desk, now):
        gaps, book = [], desk.service.book
        found = book._found
        book._found = lambda trigger, events, at, seen, not_known=(), absent=(): gaps.extend(not_known) or found(trigger, events, at, seen, not_known, absent)
        pair = {'count': {'any': [A, PRICES]}, 'times': 2, 'within': '6s', 'same_symbol': False}
        book.add('default', 't', {'when': {'any': [pair, {'no': A, 'for': 60}]} if beside else pair, 'expires_s': 7200, 'repeat': True, 'listings': {'1': {'conId': 5}}}, T0)
        book.level(T0, 5, 'price', 99.0, {'kind': 'price', 'symbol': 'F', 'price': 99.0})
        for look in (1, 5.25, 8, 11, 14, 17, 20):
            now[0] = T0 + look
            if look in (1, 5.25):
                for price in (101.0, 99.0):
                    book.level(now[0], 5, 'price', price, {'kind': 'price', 'symbol': 'F', 'price': price})
            desk.write(complete=0)
            await desk.service.ask_trader()
            await desk.service.read_logs()
            await desk.service.pass_time()
        return desk.fired, [(gap['leaf'], gap['from_at'] - T0, gap['to_at'] - T0) for gap in gaps]
    assert _on_a_desk(play) == ([5.25], [('signal', 1.0, 5.25)])


def test_a_clock_is_not_put_together_with_a_log_that_was_not_read_up_to_it():
    """Every minute or a signal, twice within a minute: signals at 119.75 and 179.75. Whether the clock of 120 was looked at first made another pair of it."""
    when, rows = {'count': {'any': [{'time': 'every 1m'}, A]}, 'times': 2, 'within': '60s', 'same_symbol': False}, [(119.75, 'a', 1), (179.75, 'a', 1)]
    often = _with_prices(when, rows, [], [number / 4 for number in range(1, 740)])
    assert often == _with_prices(when, rows, [], [60, 120, 180, 185]) == _with_prices(when, rows, [], [119, 120.5, 185]) and len(often) >= 1


def _with_prices(when, rows, prices, looks, cooldown=None, locked=0, gaps=None):
    """``prices``: when F is above 100 (and below it again at once). ``locked``: at so many of the first looks the logs cannot be read."""
    async def play(desk, now):
        service, left, coming = desk.service, sorted(rows), sorted(prices)
        if gaps is not None:
            found = service.book._found
            service.book._found = lambda trigger, events, at, seen, not_known=(), absent=(): gaps.extend(not_known) or found(trigger, events, at, seen, not_known, absent)
        service.book.add('default', 't', {'when': when, 'expires_s': 7200, 'repeat': True, 'cooldown_s': cooldown, 'listings': {str(leaf): {'conId': 5} for leaf in (0, 1)}}, T0)
        service.book.level(T0, 5, 'price', 99.0, {'kind': 'price', 'symbol': 'F', 'price': 99.0})
        for number, look in enumerate(looks):
            for at in [each for each in coming if each <= look]:
                now[0] = T0 + at
                for price in (101.0, 99.0):
                    service.book.level(now[0], 5, 'price', price, {'kind': 'price', 'symbol': 'F', 'price': price})
                coming.remove(at)
            now[0] = T0 + look
            desk.write(*[row for row in left if row[0] <= look], complete=look)
            left = [row for row in left if row[0] > look]
            await service.ask_trader()
            if number >= locked:
                await service.read_logs()
            await service.pass_time()
        for more in (3, 6):                                  # what waits for a log to be complete is looked at when it is
            now[0] = T0 + looks[-1] + more
            desk.write(complete=looks[-1] + more)
            await service.ask_trader()
            await service.read_logs()
            await service.pass_time()
        return desk.fired
    return _on_a_desk(play)


def test_what_came_from_one_log_alone_is_not_put_together_while_the_other_is_locked():
    """Two of any, signals at 1 and 6 and fills at 5 and 12: after ten seconds 1 and 6 were taken, and nothing said that there had been more."""
    when, rows = {'count': {'any': [A, FILLED]}, 'times': 2, 'within': 6, 'same_symbol': False}, [(1, 'a', 1), (5, 'filled', 1), (6, 'a', 1), (12, 'filled', 1)]
    assert _after_an_outage(when, rows, [12, 15, 20, 24, 26], locked={number: 'order' for number in range(4)}) == [5, 12]


def test_a_page_that_could_not_be_written_down_was_not_read():
    when, rows = {'count': {'any': [A, FILLED]}, 'times': 2, 'within': 6, 'same_symbol': False}, [(1, 'a', 1), (6, 'filled', 1), (5, 'filled', 1), (12, 'filled', 1)]

    async def play(desk, now):
        desk.service.book.add('default', 't', {'when': when, 'expires_s': 7200, 'repeat': True}, T0)
        desk.write(*rows, complete=60)
        now[0], services.EVENTS_AT_ONCE = T0 + 60, 1
        await desk.service.ask_trader()
        desk.service.book.db.execute("CREATE TRIGGER full BEFORE INSERT ON happened WHEN (SELECT COUNT(*) FROM happened) = 2 BEGIN SELECT RAISE(ABORT, 'disk is full'); END")
        with pytest.raises(sqlite3.Error):
            await desk.service.read_logs()
        desk.service.has_read_logs = True
        await desk.service.pass_time()
        assert desk.fired == []
        desk.service.book.db.execute('DROP TRIGGER full')
        await desk.service.read_logs()
        await desk.service.pass_time()
        return desk.fired
    before = services.EVENTS_AT_ONCE
    try:
        assert _on_a_desk(play) == [5, 12]
    finally:
        services.EVENTS_AT_ONCE = before


def test_a_signal_is_judged_by_the_prices_that_came_before_it_and_still_wait():
    """SPY went to 760 at 302 behind 1,200 other prices, and a signal of 302.5 was told "while SPY is at 710"."""
    async def play(desk, now):
        spec = {'when': {'on': A, 'while': {'price': 'SPY', 'below': 730}}, 'expires_s': 7200, 'listings': {'1': {'conId': 6, 'contract': {'conId': 6, 'symbol': 'SPY', 'secType': 'STK', 'currency': 'USD'}, 'quoted_in': 'USD'}}}
        desk.service.book.add('default', 't', spec, T0)
        await desk.service.ask_trader()
        desk.write((302, 'a', 1), complete=303)
        now[0] = T0 + 303
        for number in range(1201):
            desk.service._price(6, {'price': 710.0 if number < 1200 else 760.0, 'symbol': 'SPY', 'at': T0 + number / 4})
        await desk.service.read_logs()
        assert not desk.service.prices
        return desk.fired
    assert _on_a_desk(play) == []


def test_an_order_that_ends_while_a_trigger_on_it_is_set_is_not_missed():
    """Another trigger read its fill between the last look at the log and the first of the new one: ten minutes later it "was not filled"."""
    async def play(desk, now):
        service = desk.service
        service.registering, service.feed = asyncio.Lock(), SimpleNamespace(wanted={})
        service.book.add('default', 'other', {'when': {'order': 'any'}, 'expires_s': 7200, 'repeat': True}, T0)
        now[0] = T0 + 5
        look, looks = service._not_over, []

        async def the_other_one_reads_it():
            desk.write((5, 'filled', 1, {'order_id': 1934}), complete=5)
            service.book.rows([(T0 + 5, 'order', 1, services.recorded_event(_payload(5, 'filled', 1, order_id=1934)), '')], {'order': 1}, set(), now[0])

        def not_over(*args):
            looks.append(args[2])
            found = look(*args)
            if len(looks) == 1:
                asyncio.run_coroutine_threadsafe(the_other_one_reads_it(), service.loop).result(10)
            return found
        service._not_over = not_over
        with pytest.raises(ValueError, match='order 1934 is over: it was filled'):
            await service.register('default', 'late', {'when': {'no': {'order': 'filled', 'order_id': 1934}, 'for': '10m'}, 'expires_s': 7200})
        assert looks == [0, 1] and desk.fired == [5] and [each.name for each in service.book.active()] == ['other']
    _on_a_desk(play)


def test_a_log_that_was_locked_for_long_is_put_in_its_place():
    """Signals at 1 and 6, and the fills of 5 and 11 could not be read for eleven seconds: two pairs all the same."""
    when, rows = {'all': [A, FILLED], 'within': '6s', 'same_symbol': False}, [(1, 'a', 1), (5, 'filled', 1), (6, 'a', 1), (11, 'filled', 1)]
    assert _after_an_outage(when, rows, [12, 15, 20, 24, 26], locked={number: 'order' for number in range(4)}) == [5, 11]


@pytest.mark.parametrize('rows', [[(1, 'a', 1), (17, 'cancelled', 1), (56, 'cancelled', 1)], [(1, 'a', 1), (17, 'cancelled', 1), (57, 'cancelled', 1)]])
def test_what_comes_a_second_after_something_was_due(rows):
    """Due at 16, a cancellation at 17, and a rest of 40 s: live 17 was told, and after an outage 16."""
    when = {'any': [{'after': A, 'unless': FILLED, 'within': 15}, {'order': 'cancelled'}]}
    assert _after_an_outage(when, rows, range(1, 80), 40) == [16, *([56] if rows[-1][0] == 56 else [57])] == _after_an_outage(when, rows, [80], 40)


def test_a_silence_after_hundreds_of_signals():
    """200 signals half a minute apart, and nothing for 20 s after each: it was told 225 times, of 40 as well, though one came at 30."""
    when, rows = {'no': A, 'for': 20}, [(30 * number, 'a', 1) for number in range(1, 201)]
    assert _after_an_outage(when, rows, [6003]) == [20, *(30 * number + 20 for number in range(1, 200))]


def test_a_rest_leaves_out_what_came_in_it_and_nothing_before_it():
    when = {'any': [A, FILLED]}
    assert _after_an_outage(when, [(60, 'a', 1), (10, 'filled', 1)], [100], cooldown=30) == [10, 60]


_WHEN = st.sampled_from([
    {'any': [A, FILLED]}, {'all': [A, FILLED], 'within': 20, 'same_symbol': False}, {'then': [A, FILLED], 'within': 30}, {'then': [FILLED, A], 'within': 30, 'same_symbol': False},
    {'after': A, 'unless': FILLED, 'within': 17}, {'any': [{'after': A, 'unless': FILLED, 'within': 17}, {'order': 'cancelled'}]}, {'any': [{'no': A, 'for': 32}, FILLED]}, {'any': [{'no': A, 'for': 22}, {'no': FILLED, 'for': 42}]}, {'count': {'any': [A, FILLED]}, 'times': 3, 'within': 60, 'same_symbol': False},
    {'then': [A, {'order': 'cancelled'}, {'time': 'every 1m'}], 'within': '3m', 'same_symbol': False}, {'all': [A, {'time': 'every 1m'}], 'within': 50}])


_ROWS = st.lists(st.tuples(st.integers(1, 240), st.sampled_from(['a', 'b', 'filled', 'cancelled']), st.integers(1, 2)), max_size=14, unique=True)


@settings(max_examples=40, deadline=None)
@given(_WHEN, _ROWS, st.randoms(use_true_random=False), st.lists(st.integers(1, 250), max_size=3), st.sampled_from([0, 40]), st.sampled_from([2, 3, 100]), st.sampled_from([{}, {0: 'order'}, {0: 'signal', 1: 'order'}]))
def test_two_logs_say_the_same_whenever_they_are_read(when, rows, chance, looks, cooldown, at_once, locked):
    """Any second, several things in one second, in pages, written in another order than they happened, one log locked at first."""
    looks, written = [*sorted(set(looks)), 260], sorted(rows)
    order = {row: number for number, row in enumerate(written)}
    chance.shuffle(written)                                  # what is heard of late is written late; of one second the log's own order stands
    for second in {row[0] for row in rows}:
        places = [place for place, row in enumerate(written) if row[0] == second]
        for place, row in zip(places, sorted((written[place] for place in places), key=order.get)):
            written[place] = row
    live = _after_an_outage(when, sorted(rows), [*range(1, 260), 260], cooldown)
    assert sorted(_after_an_outage(when, written, looks, cooldown, at_once, locked)) == sorted(live)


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
        more = [(30, 'filled', 9, {'order_id': 100 + number}) for number in range(5001)]
        desk.write((10, 'filled', 1, {'order_id': 1934, 'broker_identity': 'X:perm:1'}), (20, 'filled', 1, {'order_id': 7, 'remaining': 3, 'status': 'Submitted'}),
                   (21, 'filled', 1, {'order_id': 17, 'broker_identity': 'X:perm:2'}), (22, 'filled', 2, {'order_id': 17, 'broker_identity': 'X:perm:3', 'remaining': 3, 'status': 'Submitted'}), *more, complete=100)
        service, newest = desk.service, desk.service._newest('order')

        def asked(number, symbol='', up_to=newest, pairs={}):
            return service._not_over(leaves(parse({'order': 'filled', 'order_id': number, **({'symbol': symbol} if symbol else {})})), pairs, up_to)
        for later in (0, 40 * 86400):                        # however many rows ago, and however long
            now[0] = T0 + 100 + later
            with pytest.raises(ValueError, match='order 1934 is over: it was filled at .* Nothing more comes of it'):
                asked(1934)
        assert asked(7) == [] == asked(1) and asked(1934, up_to=0) == []                     # it comes after the row up to which was looked: it is an event
        assert 'another order 17 was filled at' in asked(17)[0] and asked(17, 'S2') == []    # one of the two goes on
        for symbol, pairs in (('S1', {}), ('EURGBP', {1: 'EURGBP'})):                        # the journal has one half of a pair
            with pytest.raises(ValueError, match='order 17 is over'):
                asked(17, symbol, pairs=pairs)
        desk.write((99, 'submitted', 1, {'order_id': 1934}), complete=100)                   # the number was given again
        assert 'another order 1934 was filled' in asked(1934, up_to=newest + 1)[0]
    _on_a_desk(play)


def _told_of_an_order(when, rows, looks, restarts=()):
    """``([when it fires], [what had become of the orders, of each notice], is it over)``: the service over a real journal. ``restarts``: before which looks it is
    another process, on the same files."""
    async def play(desk, now):
        fired, told = [], []

        def listening(service):
            found = service.book._found
            service.book._found = lambda trigger, events, at, *more: fired.append((round(at - T0), [(each['order_id'], each['symbol'], each['was'], round(each['at'] - T0))
                                                                                                    for each in events[0].get('fate', [])])) or found(trigger, events, at, *more)
        listening(desk.service)
        desk.service.book.add('default', 't', {'when': when, 'expires_s': 7200, 'repeat': True}, T0)
        left = list(rows)
        for look in looks:
            now[0] = T0 + look
            if look in restarts:
                desk.service.book.db.close()
                desk = _Desk(Path(desk.path).parent, desk.service.clock)
                listening(desk.service)
            desk.write(*[row for row in left if row[0] <= look], complete=look)
            left = [row for row in left if row[0] > look]
            await desk.service.ask_trader()
            await desk.service.read_logs()
            await desk.service.pass_time()
        told = desk.service.book.db.execute('SELECT SUM(merged) FROM inbox').fetchone()[0] or 0
        assert told == len(fired)
        return [at for at, _fate in fired], [fate for _at, fate in fired if fate], not desk.service.book.active()
    return _on_a_desk(play)


def _of(number, name, **more):
    return {'order_id': number, 'broker_identity': f'X:perm:{name}', **more}


PART = {'remaining': 3, 'status': 'Submitted'}


def test_an_order_that_was_cancelled_is_not_said_to_be_unfilled_for_ever():
    when = {'no': {'order': 'filled', 'order_id': 5101}, 'for': '1m'}
    assert _told_of_an_order(when, [(80, 'cancelled', 1, _of(5101, 1))], range(1, 400)) == ([60, 120], [[(5101, 'S1', 'cancelled', 80)]], True)
    assert _told_of_an_order(when, [(80, 'cancelled', 1, _of(5102, 1))], range(1, 200)) == ([60, 120, 180], [], False)          # another order
    assert _told_of_an_order({**when, 'no': {**when['no'], 'symbol': 'S2'}}, [(80, 'cancelled', 1, _of(5101, 1))], range(1, 200))[2] is False
    assert _told_of_an_order({'no': {'order': 'filled'}, 'for': '1m'}, [(80, 'cancelled', 1, _of(5101, 1))], range(1, 200))[0] == [60, 120, 180]     # of every order


@pytest.mark.parametrize('looks, restarts', [(range(1, 400), ()), (range(1, 400), range(7, 400, 30)), ([300], ()), ([1, 300], (300,)), ([90, 200, 260, 330], (200, 330))])
def test_what_had_become_of_it_is_told_as_of_the_moment_that_is_told(looks, restarts):
    """After an hour without the service the notice of the first minute named a cancellation of the fourth, and the watch ended there (the twenty-second review)."""
    when, rows = {'no': {'order': 'filled', 'order_id': 17}, 'for': '1m'}, [(3, 'submitted', 1, {'order_id': 17}), (210, 'cancelled', 1, _of(17, 2))]
    assert _told_of_an_order(when, rows, looks, restarts) == ([60, 120, 180, 240], [[(17, 'S1', 'cancelled', 210)]], True)


def test_one_that_was_filled_after_all_was_not_cancelled():
    """IB says `Cancelled` of an order that it fills 25 ms later, and the journal keeps both rows."""
    when, rows = {'no': {'order': 'rejected', 'order_id': 17}, 'for': '1m'}, [(20, 'cancelled', 1, _of(17, 2)), (21, 'filled', 1, _of(17, 2, superseded='Cancelled'))]
    assert _told_of_an_order(when, rows, range(1, 100)) == ([60], [[(17, 'S1', 'filled', 21)]], True)

    async def play(desk, now):
        desk.write(*rows, complete=30)
        with pytest.raises(ValueError, match='order 17 is over: it was filled at'):
            desk.service._not_over(leaves(parse({'order': 'rejected', 'order_id': 17})), {}, 9)
    _on_a_desk(play)


@pytest.mark.parametrize('rows', [
    [(5, 'filled', 1, _of(17, 2, **PART)), (6, 'filled', 1, _of(17, 3, **PART)), (20, 'cancelled', 1, _of(17, 2))],                  # of two clients
    [(3, 'submitted', 1, {'order_id': 17}), (4, 'submitted', 1, {'order_id': 17}), (20, 'cancelled', 1, _of(17, 2))],
    [(3, 'submitted', 1, {'order_id': 17}), (20, 'cancelled', 2, _of(17, 2))],                                                       # ours works, another one's ended
    [(20, 'cancelled', 1, _of(17, 2)), (30, 'submitted', 1, {'order_id': 17})],                                                      # and the number was given again
    [(20, 'cancelled', 1, _of(17, 2)), (30, 'submitted', 2, {'order_id': 17})]])
def test_while_one_of_two_orders_with_a_number_goes_on_nothing_is_said_and_so_does_the_watch(rows):
    when = {'no': {'order': 'filled', 'order_id': 17}, 'for': '1m'}
    for looks in (range(25, 200), [200]):
        fired, told, over = _told_of_an_order(when, rows, looks)
        assert fired[-2:] == [120, 180] and told == [] and not over


@pytest.mark.parametrize('looks, restarts', [(range(1, 400), ()), ([300], ()), ([30, 300], (300,))])
def test_when_all_with_the_number_have_ended_each_is_told_as_far_as_it_was_known(looks, restarts):
    """And one that is sent with the same number later is another one: hours without the service made it one of those that were asked about (the twenty-third review)."""
    when, ends = {'no': {'order': 'filled', 'order_id': 17}, 'for': '1m'}, [(20, 'cancelled', 1, _of(17, 2)), (70, 'rejected', 2, _of(17, 3))]
    begun = [(3, 'submitted', 1, {'order_id': 17}), (4, 'submitted', 2, {'order_id': 17})]
    assert _told_of_an_order(when, [*begun, *ends], looks, restarts) == ([60, 120], [[(17, 'S1', 'cancelled', 20), (17, 'S2', 'rejected', 70)]], True)
    assert _told_of_an_order({**when, 'no': {**when['no'], 'symbol': 'S1'}}, [*begun, *ends], looks, restarts) == ([60], [[(17, 'S1', 'cancelled', 20)]], True)
    assert _told_of_an_order(when, [ends[0], (90, 'submitted', 2, {'order_id': 17})], looks, restarts) == ([60], [[(17, 'S1', 'cancelled', 20)]], True)


def test_the_end_of_another_clients_order_is_not_that_of_ours():
    """The same number, share and side: the row that says that ours was sent names our client, as the broker's name of an order does (the twenty-fourth review)."""
    def ours(name):
        return {'order_id': 17, name: 'submission:X:7:direct:ab:17' if name[0] == 's' else 'X:2026-12-24:7:17'}
    theirs, when = {'order_id': 17, 'broker_identity': 'X:2026-12-24:9:17'}, {'no': {'order': 'filled', 'order_id': 17}, 'for': '1m'}
    rows = [(10, 'submitted', 1, ours('submission_identity')), (20, 'cancelled', 1, theirs), (210, 'cancelled', 1, ours('broker_identity'))]
    for each in (rows, [(5, 'filled', 1, {**theirs, **PART}), *rows]):
        for looks in (range(1, 400), [300]):
            assert _told_of_an_order(when, each, looks) == ([60, 120, 180, 240], [[(17, 'S1', 'cancelled', 20), (17, 'S1', 'cancelled', 210)]], True)

    async def play(desk, now):
        desk.write(*rows[:2], complete=30)
        assert 'another order 17 was cancelled' in desk.service._not_over(leaves(parse(when['no'])), {}, 9)[0]
    _on_a_desk(play)


@pytest.mark.parametrize('end', ['cancelled', 'rejected', 'filled'])
@pytest.mark.parametrize('client, over', [(7, True), (9, False), (None, False)])
def test_whose_order_it_is_when_the_broker_names_it_by_its_own_number(end, client, over):
    """The journal's name of an order that IB had numbered before we heard of it is ``account:perm:...``: the client is in what is known of the order
    (the twenty-fifth review). Where it is not, that ours has ended is not certain."""
    when, name = {'no': {'order': 'filled' if end != 'filled' else 'cancelled', 'order_id': 17}, 'for': '1m'}, 'X:perm:500100'
    rows = [(10, 'submitted', 1, {'order_id': 17, 'submission_identity': 'submission:X:7:direct:ab:17'}), (20, end, 1, {'order_id': 17, 'broker_identity': name})]

    async def play(desk, now):
        with sqlite3.connect(desk.path + '.execution.sqlite3') as orders:
            if client is not None:
                orders.execute('INSERT INTO broker_order_progress (identity, cumulative, notional, terminal, snapshot) VALUES (?, 0, 0, NULL, ?)', [name, json.dumps({'clientId': client})])
        desk.service.book.add('default', 't', {'when': when, 'expires_s': 7200, 'repeat': True}, T0)
        desk.write(*rows, complete=30)
        for look in range(31, 200, 10):
            now[0] = T0 + look
            desk.write(complete=look)
            await desk.service.ask_trader()
            await desk.service.read_logs()
            await desk.service.pass_time()
        assert desk.fired == ([60] if over else [60, 120, 180]) and bool(desk.service.book.active()) is not over
        if over:
            with pytest.raises(ValueError, match=f'order 17 is over: it was {end}'):
                desk.service._not_over(leaves(parse(when['no'])), {}, 9)
        else:
            assert 'another order 17 was' in desk.service._not_over(leaves(parse(when['no'])), {}, 9)[0]
    _on_a_desk(play)


def test_which_of_two_orders_with_a_number_is_meant_is_said_by_its_symbol_its_side_and_its_strategy():
    """Asked for the sale of one that works, `mmr triggers add` said that it had been cancelled: a purchase with the same number had (the twenty-third review)."""
    async def play(desk, now):
        def asked(**more):
            return desk.service._not_over(leaves(parse({'order': 'filled', 'order_id': 17, **more})), {}, 99)
        desk.write((3, 'submitted', 1, {'order_id': 17}), (20, 'cancelled', 2, _of(17, 2)), complete=30)
        assert 'another order 17 was cancelled' in asked()[0] and asked(symbol='S1') == [] == asked(action='SELL') == asked(strategy='y')
        with pytest.raises(ValueError, match='order 17 is over: it was cancelled'):
            asked(symbol='S2', action='BUY', strategy='x')
        with sqlite3.connect(desk.path + '.execution.sqlite3') as orders:
            orders.execute('INSERT INTO broker_event_outbox (identity, payload) VALUES (?, ?)', ['z', json.dumps(json.loads(_payload(3, 'cancelled', 1, order_id=17)) | {'timestamp': 'not a time'})])
        assert 'cannot be read' in asked()[0]
    _on_a_desk(play)


@pytest.mark.parametrize('end', ['filled', 'cancelled'])
def test_what_had_ended_before_the_watch_is_not_what_became_of_it(end):
    """A new order had the number of an old one: its first silence was told with the end of the old one, and was the last (the twenty-third review)."""
    async def play(desk, now):
        now[0] = T0 + 100
        desk.write((10, end, 1, _of(17, 1)), (99, 'submitted', 1, {'order_id': 17}), complete=100)
        spec = {'when': {'no': {'order': 'filled', 'order_id': 17, 'symbol': 'S1'}, 'for': '1m'}, 'expires_s': 7200, 'repeat': True}
        desk.service.book.add('default', 't', spec, T0 + 100, {'order': 2})
        for look, more in ((165, []), (225, [(200, 'cancelled', 1, _of(17, 2))])):
            now[0] = T0 + look
            desk.write(*more, complete=look)
            await desk.service.ask_trader()
            await desk.service.read_logs()
            await desk.service.pass_time()
            events = json.loads(desk.service.book.db.execute('SELECT * FROM inbox ORDER BY id DESC').fetchone()['events'])
            told = [(each['was'], round(each['at'] - T0)) for each in events[-1]['events'][0].get('fate', [])]
            assert told == ([] if look == 165 else [('cancelled', 200)]) and bool(desk.service.book.active()) == (look == 165)
        assert desk.fired == [160, 220]
    _on_a_desk(play)


def test_a_row_that_nobody_can_read_ends_no_watch_and_stops_no_other_order():
    when = {'any': [{'no': {'order': 'filled', 'order_id': 17}, 'for': '1m'}, {'order': 'filled', 'order_id': 99}]}
    async def play(desk, now):
        service = desk.service
        service.book.add('default', 't', {'when': when, 'expires_s': 7200, 'repeat': True}, T0)
        with sqlite3.connect(desk.path + '.execution.sqlite3') as orders:
            row = json.loads(_payload(3, 'cancelled', 1, order_id=17)) | {'timestamp': 'not a time'}
            orders.execute('INSERT INTO broker_event_outbox (identity, payload) VALUES (?, ?)', ['x', json.dumps(row)])
        desk.write((20, 'cancelled', 1, _of(17, 2)), (30, 'filled', 9, _of(99, 3)), complete=130)
        now[0] = T0 + 130
        await service.ask_trader()
        await service.read_logs()
        await service.pass_time()
        return desk.fired, bool(service.book.active())
    assert _on_a_desk(play) == ([30, 60, 120], True)
