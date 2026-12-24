"""When each market trades, as a called LLM is told it and `mmr market-hours --sessions` prints it (trader/data/trading_windows.py).

"NYSE closed, opens in 12h 2m" was all that an LLM knew on the evening before Christmas Eve: not that New York closes at 13:00
the next day and Sydney at 14:10 this one, nor that Tokyo's "closes in 2m" was its lunch.
"""

import datetime as dt
import json
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pytest

from trader import mmr_cli as cli
from trader.data import trading_windows
from trader.triggers import briefing

DENVER, NEW_YORK = ZoneInfo('America/Denver'), ZoneInfo('America/New_York')
EVE = dt.datetime(2026, 12, 23, 19, 29, tzinfo=DENVER)


def _of(now, market, here=DENVER):
    return next(each for each in trading_windows.windows(now, here) if each['market'].startswith(market))


def _new_york(day, hour, minute=0, month=12):
    return _of(dt.datetime(2026, month, day, hour, minute, tzinfo=NEW_YORK), 'New York')


def test_the_evening_before_christmas_eve():
    assert _of(EVE, 'New York') == {
        'market': 'New York (NYSE, NASDAQ, ARCA)', 'there': 'Wed 21:29', 'now': 'overnight', 'until': 'Thu 03:55', 'minutes_left': 386, 'no_session': ['Fri 2026-12-25'],
        'sessions': [{'day': 'Thu 2026-12-24', 'hours': '09:30-13:00', 'here': 'Thu 07:30-11:00', 'before_and_after': '04:00-17:00', 'short': True},
                     {'day': 'Mon 2026-12-28', 'hours': '09:30-16:00', 'here': 'Mon 07:30-14:00', 'before_and_after': '04:00-20:00'}]}
    sydney = _of(EVE, 'Sydney')
    assert (sydney['now'], sydney['until'], sydney['minutes_left'], sydney['no_session']) == ('open', '14:10', 41, ['Fri 2026-12-25', 'Mon 2026-12-28']) and sydney['sessions'][0]['short'] and sydney['sessions'][1]['day'] == 'Tue 2026-12-29'
    assert trading_windows.in_words(sydney) == (
        'Sydney (ASX): OPEN until 14:10 (41 minutes), it is Thu 13:29 there. Regular hours: Thu 2026-12-24 10:00-14:10 (a SHORT day) = Wed 16:00-20:10 here; Tue 2026-12-29 10:00-16:10 = Mon 16:00-22:10 here. '
        'No session on Fri 2026-12-25, Mon 2026-12-28. The last ten minutes are the closing auction, continuous trading ends before them')


def test_a_break_is_no_end_of_the_day():
    before, during = _of(EVE, 'Tokyo'), _of(EVE + dt.timedelta(minutes=2), 'Tokyo')
    assert (before['now'], before['until'], before['minutes_left']) == ('open', '11:30', 1) and (during['now'], during['until']) == ('paused', '12:30')
    assert during['sessions'][0]['pause'] == '11:30-12:30' and during['sessions'][0]['day'] == 'Thu 2026-12-24' and 'in its break until 12:30 (59 minutes)' in trading_windows.in_words(during)
    assert 'pause' not in _of(EVE, 'Hong Kong')['sessions'][0]                      # a short day ends where its break would begin


@pytest.mark.parametrize('day, hour, minute, now, until', [
    (22, 3, 0, 'overnight', '03:55'), (22, 3, 57, 'closed', '04:00'), (22, 5, 0, 'before hours', '09:30'), (22, 9, 30, 'open', '16:00'), (22, 15, 59, 'open', '16:00'), (22, 16, 0, 'after hours', '20:00'), (22, 20, 0, 'closed', '21:00'),
    (22, 21, 0, 'overnight', 'Wed 03:55'), (24, 12, 59, 'open', '13:00'), (24, 13, 0, 'after hours', '17:00'), (24, 17, 0, 'closed', 'Sun 21:00'), (26, 12, 0, 'closed', 'Sun 21:00')])
def test_every_part_of_a_day_in_new_york(day, hour, minute, now, until):
    said = _new_york(day, hour, minute)
    assert (said['now'], said['until']) == (now, until)


def test_a_session_that_began_on_the_day_before():
    gold = _of(EVE, 'gold')
    assert (gold['now'], gold['until'], gold['sessions'][0]['hours'], gold['sessions'][0]['here'], gold['sessions'][1]['hours']) == ('open', 'Thu 12:45', 'Wed 17:00-Thu 12:45', 'Wed 16:00-Thu 11:45', 'Sun 17:00-Mon 16:00')
    assert _of(dt.datetime(2026, 12, 22, 16, 30, tzinfo=ZoneInfo('America/Chicago')), 'gold')['now'] == 'closed'


def test_a_long_holiday_is_looked_over():
    """Tokyo is closed from 31 December to 3 January."""
    said = _of(dt.datetime(2026, 12, 30, 18, 0, tzinfo=ZoneInfo('Asia/Tokyo')), 'Tokyo')
    assert said['now'] == 'closed' and said['sessions'][0]['day'] == 'Mon 2027-01-04' and said['no_session'] == ['Thu 2026-12-31', 'Fri 2027-01-01']


def test_the_clocks_of_two_places_change_on_different_days():
    """In the last week of March London is an hour nearer to New York."""
    assert [_of(dt.datetime(2027, 3, day, 12, 0, tzinfo=dt.timezone.utc), 'London', NEW_YORK)['sessions'][0]['here'] for day in (10, 17, 30)] == ['Wed 03:00-11:30', 'Wed 04:00-12:30', 'Tue 03:00-11:30']


def test_they_say_what_the_bars_are_judged_by():
    """Every quarter of an hour of three weeks: what is open here is a regular session there."""
    from trader.data import market_session
    for number in range(0, 21 * 96, 7):
        now = dt.datetime(2026, 12, 14, tzinfo=dt.timezone.utc) + dt.timedelta(minutes=15 * number)
        for (_name, calendar, _zone), said in zip(trading_windows.MARKETS[:8], trading_windows.windows(now, DENVER)):
            assert (said['now'] == 'open') is market_session.in_regular_session(now, calendar), (now, calendar)


def test_a_calendar_that_cannot_be_read_takes_no_other_with_it(monkeypatch):
    whole = trading_windows._sessions
    monkeypatch.setattr(trading_windows, '_sessions', lambda calendar, first: 1 / 0 if calendar == 'ASX' else whole(calendar, first))
    said = {each['market'][:6]: trading_windows.in_words(each) for each in trading_windows.windows(EVE, DENVER)}
    assert said['Sydney'] == 'Sydney (ASX): its hours could not be read (ZeroDivisionError)' and 'OPEN' in said['Tokyo '] and len(said) == len(trading_windows.MARKETS)
    with pytest.raises(ValueError):
        trading_windows.windows(dt.datetime(2026, 12, 23))


def test_the_prompt_has_the_time_and_every_market():
    said = briefing.prompt('desk', {'now': EVE.isoformat(), 'call': 1, 'signals': []}, [])
    document = json.loads(said[said.rindex('\n{\n'):])
    assert document['time'].endswith('02:29 UTC') and document['time'].startswith('Wednesday 2026-12-23 ') or document['time'].startswith('Thursday 2026-12-24 ')
    assert len(document['markets']) == len(trading_windows.MARKETS) + 1 and any(line.startswith('Sydney (ASX): OPEN until 14:10 (41 minutes)') for line in document['markets'])
    assert sum(map(len, document['markets'])) < 4_000 and '`time` and `markets`' in said and '--sessions' in said
    broken = briefing.prompt('desk', {'now': 'no time', 'call': 1, 'signals': []}, [])
    assert 'when they trade could not be read (ValueError)' in broken


@pytest.mark.parametrize('json_mode', [False, True])
def test_the_command(monkeypatch, capsys, json_mode):
    monkeypatch.setattr(cli, '_json_mode', json_mode)
    cli._dispatch(SimpleNamespace(), cli.build_parser().parse_args([*(['--json'] if json_mode else []), 'market-hours', '--sessions']))
    out = capsys.readouterr().out
    assert (len(json.loads(out)['data']['markets']) == len(trading_windows.MARKETS)) if json_mode else all(name.split(' (')[0] in out for name, *_ in trading_windows.MARKETS)
