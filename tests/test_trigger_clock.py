"""When it is so late (trader/triggers/clock.py): over a weekend, a holiday, a short day and a change of the clocks."""

import datetime as dt
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from trader.data import market_session
from trader.triggers import clock

NEW_YORK = ZoneInfo('America/New_York')


def _at(text, zone=NEW_YORK):
    return dt.datetime.fromisoformat(text).replace(tzinfo=zone).timestamp()


def _next(text, now, times=1, zone=NEW_YORK, since=None):
    """The next ``times`` moments after ``now``, as New York (or ``zone``) says them."""
    read, moment, said = clock.read(text), _at(now, zone), []
    for _ in range(times):
        moment = clock.next_after(read, moment, _at(since or now, zone))
        if moment is None:
            return [*said, None]
        said.append(dt.datetime.fromtimestamp(moment, zone).strftime('%m-%d %H:%M'))
    return said


@pytest.mark.parametrize('text, now, says', [
    ('close-10m NYSE', '2026-12-23T15:49', ['12-23 15:50', '12-24 12:50', '12-28 15:50']),                    # a short day, Christmas and a weekend
    ('close-10m nyse', '2026-12-23T15:50', ['12-24 12:50']), ('open+5m NASDAQ', '2026-12-24T09:35', ['12-28 09:35']), ('open NYSE', '2026-12-24T09:00', ['12-24 09:30']),
    ('close+10h NYSE', '2026-12-24T01:00', ['12-24 02:00', '12-24 23:00', '12-29 02:00']),                    # after midnight it is yesterday's
    ('15:50 NYSE', '2026-12-23T16:00', ['12-24 15:50', '12-28 15:50']), ('08:00 Europe/London', '2026-12-24T01:00', ['12-24 03:00', '12-25 03:00']),
    ('every 30m', '2026-12-26T03:07', ['12-26 03:37', '12-26 04:07']), ('every 1h NYSE', '2026-12-24T11:15', ['12-24 12:15', '12-28 10:15', '12-28 11:15']),
    ('2026-12-24T12:50-05:00', '2026-12-24T12:00', ['12-24 12:50']), ('2026-12-24T17:50Z', '2026-12-24T12:50', [None]),
    ('2026-12-24 10:50 America/Denver', '2026-12-24T12:00', ['12-24 12:50']), ('2026-12-24T12:50:30 NYSE', '2026-12-24T12:00', ['12-24 12:50']), ('2026-12-24 17:50 utc', '2026-12-24T12:00', ['12-24 12:50'])])
def test_when_it_comes_next(text, now, says):
    assert _next(text, now, len(says)) == says


def test_the_session_of_tokyo_has_a_break_and_a_day_of_sydney_begins_the_evening_before():
    tokyo = ZoneInfo('Asia/Tokyo')
    assert _next('every 1h TSEJ', '2026-12-23T09:45', 6, tokyo) == ['12-23 10:45', '12-23 12:45', '12-23 13:45', '12-23 14:45', '12-24 09:45', '12-24 10:45']
    assert _next('open+5m ASX', '2026-12-23T16:00', 1) == ['12-23 18:05']


def test_a_time_of_day_stays_when_the_clocks_change():
    assert _next('close-10m NYSE', '2027-03-12T16:00', 2) == ['03-15 15:50', '03-16 15:50'] and _next('02:30 America/New_York', '2027-03-13T12:00', 2) == ['03-14 03:30', '03-15 02:30']


@pytest.mark.parametrize('text, says', [
    ('close NOWHERE', 'the hours of \'NOWHERE\' are not known'), ('15:50 CME', 'a zone like America/Chicago'), ('15:50', 'says not where'), ('close', 'says not where'), ('25:00 NYSE', 'no time of day'),
    ('every 10s', 'from 1m to 7d'), ('every', 'from 1m to 7d'), ('every 8d', 'from 1m to 7d'), ('2026-12-24T12:50', 'says no zone'), ('soon', 'a time is "close-10m NYSE"'), ('close-13h NYSE', 'at most 12h'),
    ('15:50 America/Nowhere', 'no time zone'), ('15:50 ../x', 'no time zone'), ('2026-12-24 12:50 America/Nowhere', 'no time zone'), ('2026-12-24 12:50 NOWHERE', 'are not known'),
    ('2026-12-24T12:50-05:00 America/New_York', 'says two zones'), ('2026-12-24 25:50 America/Denver', 'a time is'), ('in 10m', 'is "every 10m" without --repeat'), ('in 30s', 'needs a time from 1m to 7d'), ('in 8d', 'needs a time from 1m to 7d'), ('2027-03-14 02:30 America/Denver', 'does not exist')])
def test_what_is_no_time(text, says):
    with pytest.raises(ValueError, match=says):
        clock.read(text)


def test_a_day_is_said_with_its_hours():
    """15:50 of a day that ends at 13:00 is after the close: whoever is woken is told."""
    said = clock.in_words(clock.read('15:50 NYSE'), _at('2026-12-24T15:50'))
    assert said == 'NYSE is open from 09:30 to 13:00 on Thu 24 Dec (America/New_York)' and clock.in_words(clock.read('08:00 Europe/London'), 0.0) == ''
    assert clock.in_words(clock.read('close+10h NYSE'), _at('2026-12-26T03:00')) == 'NYSE has no session on Sat 26 Dec'


def test_hours_that_cannot_be_read_are_not_guessed(monkeypatch):
    monkeypatch.setattr(market_session, 'regular_session', lambda *_: SimpleNamespace(evaluable=False, intervals=()))
    with pytest.raises(ValueError, match='could not be read'):
        clock.next_after(clock.read('close NYSE'), _at('2026-12-23T12:00'), 0.0)
