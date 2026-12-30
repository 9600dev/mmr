"""``mmr glance``: what an instrument did in the last minute, ten minutes, ... and year, side by side (trader/data/glance.py, MMR.glance)."""

import asyncio
import datetime as dt
import json
import math
import time
from types import SimpleNamespace

import pytest
from ib_async import Contract

from trader import mmr_cli as cli
from trader.data import glance, trading_windows
from trader.sdk import MMR
from trader.triggers import cli as triggers, gate

NOW = dt.datetime(2026, 12, 23, 16, 0, tzinfo=dt.timezone.utc).timestamp()
DAY = 86_400


HOURS = ('20261222:0930-20261222:1600;20261223:0930-20261223:1600;20261224:0930-20261224:1300;20261225:CLOSED', 'US/Eastern', '20261223:0930-20261223:1600;20261224:0930-20261224:1300')      # it is 11:00 there


def _minutes(number=1500, end=NOW, price=100.0, volume=10.0):
    """Every minute at one price, and in the last ten a cent more in each."""
    return [[end - 60 * (number - at), price, price + .05, price - .05, price + max(0, at - number + 11) * .01, volume * (3 if number - at <= 10 else 1), price, 5] for at in range(number)]


def _days(number=366, last=0, price=100.0):
    """A session a day up to ``last`` days ago, each a tenth above the one before, and the newest at ``price``."""
    midnight = NOW - NOW % DAY - last * DAY
    return [[midnight - DAY * (number - 1 - at), *([price - (number - 1 - at) / 10] * 4), 1_000.0, 50.0, 9] for at in range(number)]


def _rows(said):
    return {row[0]: dict(zip(said['columns'], row)) for row in said['rows']}


def _told(minutes=None, days=None, quote=None, now=NOW, **more):
    return glance.told(_minutes() if minutes is None else minutes, _days() if days is None else days, quote or {}, now, **{'hours': HOURS, **more})


def test_every_window_is_measured_from_the_price_before_it():
    days = _days()
    days[-1] = [days[-1][0], 99.95, 101.0, 74.0, 100.1, 500.0, 100.0, 9]
    said = _told(days=days, quote={'bid': 100.09, 'ask': 100.11, 'last': 100.1}, money=.01)
    rows = _rows(said)
    assert list(rows) == ['1m', '10m', '30m', '2h', 'session', '1w', '1mo', '3mo', '6mo', '1y']
    assert (rows['1m']['change_pct'], rows['10m']['change_pct'], rows['session']['change_pct'], rows['1w']['change_pct']) == (.01, .1, .2, round((100.1 / 99.5 - 1) * 100, 2))
    assert (rows['10m']['volume'], rows['10m']['volume_x_usual'], rows['30m']['volume_x_usual'], rows['2h']['volume_x_usual']) == (300, 3.0, 1.67, None)     # of a day ago an hour is there
    assert (rows['session']['volume'], rows['session']['volume_x_usual'], rows['session']['low'], rows['session']['high'], rows['session']['at_pct_of_range']) == (500, 2.17, 74.0, 101.0, 97)      # half a usual day, in 23% of one
    assert said['session'] == {'day': 'Wed 2026-12-23', 'is': 'running', 'gone_pct': 23, 'close_before_it': 99.9, 'opened_pct': .05} and said['spread_pct'] == .02
    assert said['usual_day'] == {'volume': 1000, 'worth': 1001} and 'notes' not in said and (rows['1y']['low'], rows['1y']['high']) == (63.6, 101.0)
    assert len(json.dumps(said)) < 2_600                     # it is read by an LLM, several of them at once


def test_the_volume_of_a_running_session_is_held_against_the_part_of_it_that_is_gone():
    """SAP on 2026-12-28 after a third of its session: 0.13 times a usual day, which reads as a dead market. In the first minutes it says nothing, and a
    session that is over, or whose hours nobody states, is held against a whole day."""
    began, ended = glance.session_of(_days()[-1][0], HOURS, NOW)[1:]
    of = lambda now, **more: _told(minutes=_minutes(end=now), now=now, **more)
    third = of(began + (ended - began) / 3)
    assert third['session']['gone_pct'] == 33 and _rows(third)['session']['volume_x_usual'] == 3.0          # a whole usual day by then
    assert _rows(of(began + (ended - began) / 25))['session']['volume_x_usual'] is None
    for whole in (of(ended + 3600), of(began + (ended - began) / 3, hours=None)):
        assert 'gone_pct' not in whole['session'] and _rows(whole)['session']['volume_x_usual'] == 1.0


def test_a_session_is_over_when_its_hours_are_and_what_came_after_it_stands_beside_it():
    """The evening of the same day, and the morning after it before the next one: IB's own hours say it, and no nearness of two prices."""
    evening = dt.datetime(2026, 12, 23, 23, 0, tzinfo=dt.timezone.utc).timestamp()
    minutes = _minutes(end=evening, price=110.0)
    said = _told(minutes, _days(), now=evening)
    rows = _rows(said)
    assert said['session'] == {'day': 'Wed 2026-12-23', 'is': 'over', 'close_before_it': 99.9, 'opened_pct': .1, 'close': 100.0}
    assert (rows['session']['change_pct'], rows['after it']['change_pct'], rows['after it']['volume']) == (.1, 10.1, 2 * 60 * 10 - 10 * 10 + 10 * 30) and rows['after it']['low'] == 109.95
    assert rows['1w']['change_pct'] == round((110.1 / 99.5 - 1) * 100, 2) and rows['1w']['high'] == 110.1 and said['trend']['pct_from_high_of_the_year'] == 0
    morning = _told(_minutes(price=110.0), _days(last=1))                              # it is 11:00 on the 23rd, and IB's days end with the 22nd
    assert morning['session']['day'] == 'Tue 2026-12-22' and morning['session']['is'] == 'over' and _rows(morning)['session']['change_pct'] == .1 and _rows(morning)['after it']['change_pct'] == 10.1
    running = _told(_minutes(price=110.0), _days())
    assert running['session']['is'] == 'running' and 'after it' not in _rows(running) and _rows(running)['session']['change_pct'] == round((110.1 / 99.9 - 1) * 100, 2)
    long_ago = _told(_minutes(price=110.0), _days(last=1), hours=(HOURS[2], *HOURS[1:]))              # of the Friday IB says nothing on the Monday
    assert long_ago['session']['is'] == 'over' and long_ago['rows'][5][:4] == ['after it', 10.1, None, None]
    unknown = _told(hours=None)
    assert unknown['session']['is'] == 'not known to be over' and 'IB does not say when this session ends' in unknown['notes'][0]


@pytest.mark.parametrize('hours, day, now, says', [
    (('20261223:0900-20261223:1130;20261223:1230-20261223:1530', 'Japan'), (2026, 12, 23), (3, 0), False),              # its lunch
    (('20261223:0900-20261223:1130;20261223:1230-20261223:1530', 'Japan'), (2026, 12, 23), (7, 0), True), (('20261222:1700-20261223:1600', 'US/Central'), (2026, 12, 23), (3, 0), False),
    (('20261223:1700-20261224:1215', 'US/Central'), (2026, 12, 23), (23, 30), True), (('20261223:CLOSED', 'Japan'), (2026, 12, 22), (3, 0), None), (('no hours', 'Japan'), (2026, 12, 23), (3, 0), None),
    (('20261223:0900-20261223:1130', 'Nowhere/Else'), (2026, 12, 23), (3, 0), None), (('', ''), (2026, 12, 23), (3, 0), None)])
def test_whether_a_session_is_over(hours, day, now, says):
    assert glance.session_of(dt.datetime(*day, tzinfo=dt.timezone.utc).timestamp(), (*hours, ''), dt.datetime(2026, 12, 23, *now, tzinfo=dt.timezone.utc).timestamp())[0] is says


def test_a_daily_bar_of_a_session_that_has_not_begun_is_what_was_traded_since_the_last_one():
    """Toyota at four in the morning, 2026-12-25: IB has a daily bar of that day with the trades of the night (17:00 to 06:00), and its session, which
    begins at nine, was told as running, and the minutes of the night as older than it."""
    now = dt.datetime(2026, 12, 23, 19, 10, tzinfo=dt.timezone.utc).timestamp()                          # 04:10 of the 24th there
    days = [*_days(), [dt.datetime(2026, 12, 24, tzinfo=dt.timezone.utc).timestamp(), 100.2, 103.0, 100.2, 102.0, 11_000.0, 101.0, 9]]
    night = _minutes(end=now, price=102.0)
    hours = ('20261224:0900-20261224:1130;20261224:1230-20261224:1530', 'Japan', '')
    said = _told(night, days, now=now, hours=hours)
    rows = _rows(said)
    assert said['session'] == {'day': 'Wed 2026-12-23', 'is': 'over', 'close_before_it': 99.9, 'opened_pct': .1, 'close': 100.0} and said['price_is_of'].startswith('the newest minute')
    assert (rows['after it']['low'], rows['after it']['high'], rows['after it']['volume']) == (100.2, 103.0, 11_000) and rows['after it']['change_pct'] == round((said['price'] / 100 - 1) * 100, 2)
    assert '10m' in rows and rows['1w']['high'] == 103.0 and rows['1w']['change_pct'] == round((said['price'] / 99.5 - 1) * 100, 2)
    assert 'the session of Thu 2026-12-24 has not begun; what was traded for it already stands in "after it"' in said['notes']
    without = _told([], days, now=now, hours=hours)
    assert without['price'] == 102.0 and without['price_is_of'] == 'the daily bar of Thu 2026-12-24' and without['session']['is'] == 'over'
    at_ten = _told(_minutes(end=now + 6 * 3600, price=102.0), days, now=now + 6 * 3600, hours=hours)
    assert at_ten['session']['day'] == 'Thu 2026-12-24' and at_ten['session']['is'] == 'running'


def test_what_was_traded_for_a_session_that_has_not_begun_is_told_once_and_whole(capsys, monkeypatch):
    """The 48th review. Yesterday's last minute was taken for the price beside a newer night; the ranges knew the daily bar and not the minutes that are newer; the
    minute that is not over was in the volume; and of two days there was no row of it at all."""
    now = dt.datetime(2026, 12, 23, 19, 10, tzinfo=dt.timezone.utc).timestamp()
    hours = ('20261224:0900-20261224:1130;20261224:1230-20261224:1530', 'Japan', '')
    early = [dt.datetime(2026, 12, 24, tzinfo=dt.timezone.utc).timestamp(), 101.0, 103.0, 101.0, 102.0, 11_000.0, 102.0, 9]
    of_the_day = _minutes(end=dt.datetime(2026, 12, 23, 6, 30, tzinfo=dt.timezone.utc).timestamp())      # to 15:30 there
    said = _told(of_the_day, [*_days(), early], now=now, hours=hours)
    assert (said['price'], said['price_is_of'], _rows(said)['after it']['change_pct']) == (102.0, 'the daily bar of Thu 2026-12-24', 2.0) and '10m' not in _rows(said)
    assert any('before that: the minutes are not used' in note for note in said['notes'])

    night = [*of_the_day, [now - 90, 102.0, 110.0, 99.0, 104.0, 40.0, 104.0, 3], [now - 30, 104.0, 104.0, 104.0, 104.0, 500.0, 104.0, 3]]
    rows = _rows(_told(night, [*_days(), early], now=now, hours=hours))
    assert (rows['after it']['low'], rows['after it']['high'], rows['after it']['volume'], rows['1w']['high']) == (99.0, 110.0, 11_000, 110.0)
    assert 'is in no volume of 1m to 2h; that of the session and of the time after it can have it' in glance.MEANING          # 11,000 has the 500 (the 50th review)
    night[-2][5] = 11_500.0                                  # the day was asked for before that minute was over
    assert _rows(_told(night, [*_days(), early], now=now, hours=hours))['after it']['volume'] == 11_500

    young = _told(night, [_days()[-1], early], now=now, hours=hours)
    assert (young['price'], young['session']) == (104.0, {'day': 'Wed 2026-12-23', 'is': 'over', 'close': 100.0}) and _rows(young)['after it']['change_pct'] == 4.0
    monkeypatch.setattr(cli, '_json_mode', False)
    cli._print_glance({'symbol': 'YYY', 'exchange': 'TSEJ', 'currency': 'JPY', **young})
    assert 'session: Wed 2026-12-23 (over), closed 100.0' in capsys.readouterr().out

    # The day before had other hours, and IB says so: its last minute is none of the night, though the next session ends earlier in the day.
    stated = ('20261223:0930-20261223:1600;20261224:0930-20261224:1300', 'US/Eastern', '')
    before_dawn = dt.datetime(2026, 12, 24, 13, 10, tzinfo=dt.timezone.utc).timestamp()
    till_four = _minutes(end=dt.datetime(2026, 12, 23, 21, 0, tzinfo=dt.timezone.utc).timestamp())
    said = _told(till_four, [*_days(), early], now=before_dawn, hours=stated)
    assert (said['price'], _rows(said)['after it']['change_pct']) == (102.0, 2.0)


def test_what_the_columns_of_long_windows_are_of():
    """Four sessions of a thousand and one of a hundred thousand were a week of 104,000, and "1.0 times the usual". And 110 was 10% above the high of a year whose high was 120."""
    days = _days()
    for row in days[-6:]:
        row[5] = 1_000.0
    days[-1][5], days[-1][2] = 100_000.0, 120.0
    evening = dt.datetime(2026, 12, 23, 23, 0, tzinfo=dt.timezone.utc).timestamp()
    over, running = _rows(_told(_minutes(end=evening), days, now=evening)), _told(days=days)
    assert over['1w']['volume'] == 104_000 and over['1w']['volume_x_usual'] == round(20_800 / (sum(row[5] for row in days) / len(days)), 2) and _rows(running)['1w']['volume'] == 4_000 and _rows(running)['1w']['volume_x_usual'] == 1.0
    assert running['trend']['pct_from_high_of_the_year'] == round((100.1 / 120 - 1) * 100, 2)
    after_hours = _minutes(end=evening)
    after_hours[-30][2] = 130.0
    days[0][2], days[0][3] = 500.0, 1.0                      # the day that the year is measured from is not in it
    said = _told(after_hours, days, now=evening)
    assert _rows(said)['1y']['high'] == 130.0 and said['trend']['pct_from_high_of_the_year'] == round((100.1 / 130 - 1) * 100, 2) and said['trend']['pct_from_low_of_the_year'] == round((100.1 / _rows(said)['1y']['low'] - 1) * 100, 2)


def test_volatility_can_be_compared_between_minutes_and_months():
    """A minute that moves by a, in a market of so many minutes a day, is a day that moves by a times the root of them."""
    step = .001
    def minute(at):
        return [NOW - 60 * at, 100.0, 101.0, 99.0, 100 * math.exp(step * (at % 2)), 1.0, 100.0, 1]
    today, yesterday = [minute(at) for at in range(120, 0, -1)], [minute(at) for at in range(1440 + 120, 1440 - 270, -1)]           # 390 a day, the second one from 9 o'clock on
    days = [[row[0], 100.0, 101.0, 99.0, 100 * math.exp(step * 20 * (number % 2)), 1.0, 100.0, 1] for number, row in enumerate(_days())]
    rows = _rows(_told([*yesterday, *today], days))
    assert glance.minutes_a_day([*yesterday, *today], HOURS) == 390 and rows['30m']['moves_pct_a_day'] == pytest.approx(step * math.sqrt(390) * 100, rel=.05) and rows['6mo']['moves_pct_a_day'] == pytest.approx(step * 2000, rel=.02)
    monday = [[row[0] - 2 * DAY, *row[1:]] for row in yesterday]
    assert glance.minutes_a_day([*monday, *today], HOURS) == 390 and glance.minutes_a_day([*yesterday, *today], None) is None and glance.minutes_a_day([], HOURS) is None
    for little in (today, [minute(3 * 1440), *today]):       # a morning is no day, and none with one minute of three days ago beside it either
        assert glance.minutes_a_day(little, HOURS) is None and {row['moves_pct_a_day'] for name, row in _rows(_told(little, days)).items() if name in ('10m', '30m')} == {None}
    after_a_night = [*yesterday, *([row[0], *(each * 2 for each in row[1:5]), *row[5:]] for row in today[-5:])]
    assert _rows(_told(after_a_night, days))['10m']['moves_pct_a_day'] < 3                                                          # what it did over the night is no minute of it


def test_a_window_is_there_if_the_bars_reach_back_to_it():
    """One minute was all four of them, and a "2h" of 0.01 times the usual volume."""
    assert [row[0] for row in _told(_minutes(1), [])['rows']] == [] and [row[0] for row in _told(_minutes(2), [])['rows']] == ['1m'] and [row[0] for row in _told(_minutes(40), [])['rows']] == ['1m', '10m', '30m']
    opened = [*_minutes(300, NOW - 10 * 3600), *_minutes(30)]
    said = _told(opened, [])
    assert said['notes'] == ['2h: it was open, or traded, for 30 minutes of that'] and _rows(said)['2h']['volume_x_usual'] is None         # of what is traded at that time nothing is known


@pytest.mark.parametrize('number, longest', [(366, '1y'), (225, '224 sessions'), (127, '6mo'), (126, '125 sessions'), (31, '30 sessions'), (22, '1mo'), (6, '1w'), (3, 'session'), (2, 'session'), (1, '2h'), (0, '2h')])
def test_a_young_instrument_has_the_windows_that_there_are(number, longest):
    """A share of 225 sessions ended in an IndexError, and one of 200 had a "year"."""
    assert _told(days=_days(number))['rows'][-1][0] == longest


def test_an_auction_is_no_quote():
    """OBM in the closing auction of Sydney, 23 December 2026: 1.585 bid and 1.395 asked, and 1.495 traded."""
    said = _told(quote={'bid': 1.585, 'ask': 1.395})
    assert (said['bid'], said['ask'], said['spread_pct']) == (None, None, None) and said['notes'] == ['the bid of 1.585 is above the ask of 1.395: the book is crossed, as it is while orders are collected for an auction, and neither is a price']


def test_a_minute_that_has_just_begun_is_no_quiet_one():
    """Sixty in every minute, and one in the first second of this one: "0.02 times the usual"."""
    minutes = [[NOW - 60 * (1500 - at) + 59, 100.0, 100.0, 100.0, 100.0, 60.0, 100.0, 5] for at in range(1500)]
    minutes[-1][5], minutes[-1][2], minutes[-1][4] = 1.0, 105.0, 104.0
    said = _told(minutes)
    assert [(row['volume'], row['volume_x_usual']) for name, row in _rows(said).items() if name in ('1m', '10m')] == [(60, 1.0), (600, 1.0)]
    assert (_rows(said)['1m']['change_pct'], _rows(said)['1m']['high'], said['price']) == (4.0, 105.0, 104.0)           # and what it was traded at counts


def _shares(day, volume, until=dt.time(20, 0)):
    """The minutes of a US share from 04:00 to ``until``: ``volume(minute of the day)`` in each."""
    begins = dt.datetime.combine(day, dt.time(4, 0), trading_windows.zone_of('US/Eastern'))
    return [[begins.timestamp() + 60 * (at - 240), 100.0, 100.0, 100.0, 100.0, float(volume(at)), 100.0, 5] for at in range(240, until.hour * 60 + until.minute)]


def _curve(at):
    """Ten a minute before the bell and after the close, 3,000 in its first half hour, and a thousand in the others."""
    return 10 if not 570 <= at < 960 else 3_000 if at < 600 else 1_000


@pytest.mark.parametrize('before', [dt.date(2026, 12, 22), dt.date(2026, 12, 18)])                      # the day before, and one that five days ago was the last
@pytest.mark.parametrize('at, times', [(dt.time(12, 30), 1.0), (dt.time(9, 40), 1.0), (dt.time(9, 25), 1.0), (dt.time(17, 0), 1.0), (dt.time(12, 30), 0.5), (dt.time(9, 31), 2.0)])
def test_a_minute_is_held_against_that_time_of_the_day_and_not_against_the_night(at, times, before):
    """F on 2026-12-30: "four times the usual" at every hour of a day that was like the one before, for the average had the night and the early morning
    in it. XLE had "1.8 times the usual" on half the volume; a desk took such a figure for the confirmation of a break."""
    today = _shares(dt.date(2026, 12, 23), lambda minute: _curve(minute) * times, at)
    said = _told([*_shares(before, _curve), *today], _days(), now=today[-1][0] + 60)
    rows = _rows(said)
    assert rows['1m']['volume_x_usual'] == times and rows['1m']['volume'] == round(_curve(at.hour * 60 + at.minute - 1) * times)
    if at.hour == 12:                                        # where the volume changes at once, as at the bell, an average of a quarter of an hour is less exact
        assert (rows['10m']['volume_x_usual'], rows['30m']['volume_x_usual'], rows['2h']['volume_x_usual']) == (times, times, times)


def test_the_closing_auction_is_held_against_the_closing_auction():
    """NVDA eight minutes after the close of 2026-12-30: the last minute was "0.03 times the usual", and the ten with the auction in them "2.97 times"."""
    def with_an_auction(at):
        return 400_000 if at == 960 else _curve(at)
    usual = glance.usual_at(_shares(dt.date(2026, 12, 22), with_an_auction), HOURS)
    today = _shares(dt.date(2026, 12, 23), with_an_auction, dt.time(16, 8))
    assert [usual(row[0]) for row in (today[-10], today[-8], today[-1])] == [1_000.0, 400_000.0, 10.0]
    rows = _rows(_told([*_shares(dt.date(2026, 12, 22), with_an_auction), *today], _days(), now=today[-1][0] + 60))
    assert (rows['1m']['volume_x_usual'], rows['10m']['volume_x_usual']) == (1.0, 1.0)


def test_a_clock_that_was_changed_in_between_is_the_clock_there():
    """New York on Monday 2 November 2026: noon is an hour later in UTC than on the Friday before."""
    today = _shares(dt.date(2026, 11, 2), _curve, dt.time(9, 40))
    usual = glance.usual_at([*_shares(dt.date(2026, 10, 30), _curve), *today], ('', 'US/Eastern', '20261102:0930-20261102:1600'))
    assert (usual(today[-1][0]), usual(today[-11][0]), usual(today[-1][0] - 4 * 86_400)) == (3_000.0, 10.0, None)


def test_where_nothing_was_traded_at_that_time_no_figure_is_made_up():
    today = _shares(dt.date(2026, 12, 23), lambda _minute: 5, dt.time(12, 0))
    said = _told([*_shares(dt.date(2026, 12, 22), lambda _minute: 0), *today], _days(), now=today[-1][0] + 60)
    assert {_rows(said)[name]['volume_x_usual'] for name in ('1m', '10m', '30m', '2h')} == {None}


def test_the_first_minute_after_a_night_is_not_the_last_one_before_it():
    """At 09:30:01, with one share traded, "1m" was the closing auction of the day before: 6,000, and 80 times the usual."""
    opens = dt.datetime(2026, 12, 23, 14, 30, tzinfo=dt.timezone.utc).timestamp()
    yesterday = [[row[0], *row[1:5], 100.0, *row[6:]] for row in _minutes(390, end=opens - 17.5 * 3600)]
    yesterday[-1][4], yesterday[-1][5] = 100.0, 6_000.0
    said = _told([*yesterday, [opens, 101.0, 102.0, 101.0, 102.0, 1.0, 101.0, 1]], _days(), now=opens + 1)
    for name, minutes in (('1m', 0), ('10m', 0), ('2h', 0)):
        row = _rows(said)[name]
        assert (row['change_pct'], row['low'], row['high'], row['volume'], row['volume_x_usual']) == (2.0, 101.0, 102.0, None, None) and f'{name}: it was open, or traded, for 0 minutes of that' in said['notes']
    later = _told([*yesterday, *([opens + 60 * at, 101.0, 102.0, 101.0, 102.0, 50.0, 101.0, 1] for at in range(3))], _days(), now=opens + 121)
    assert (_rows(later)['1m']['volume'], _rows(later)['10m']['volume'], _rows(later)['1m']['change_pct'], _rows(later)['10m']['change_pct']) == (50, 100, 0.0, 2.0)


def test_the_price_is_of_the_newest_that_was_traded_and_says_which():
    """A `last` of 220 beside a bid of 110 made a day of +120%, and a minute of yesterday stood before today's bar."""
    days = _days(price=110.0)
    said = _told([], days, {'bid': 109.9, 'ask': 110.1, 'last': 220.0})
    assert (said['price'], said['price_is_of'], _rows(said)['session']['change_pct'], _rows(said)['session']['high']) == (110.0, 'the daily bar of Wed 2026-12-23', .09, 110.0)
    said = _told(_minutes(end=NOW - 20 * 3600), days)
    assert said['price'] == 110.0 and said['rows'][0][0] == 'session' and 'before the session of the newest daily bar: the minutes are not used' in said['notes'][0]
    assert _told()['price_is_of'].startswith('the newest minute, 2026-12-2')
    unknown = _told(_minutes(end=NOW - 20 * 3600), days, hours=None)
    assert (unknown['price'], _rows(unknown)['session']['change_pct'], unknown['rows'][0][0]) == (110.0, .09, 'session') and 'whether the newest daily bar is newer is not known' in unknown['notes'][0]
    assert _told(days=days, hours=None)['price'] == 100.1                             # a minute of just now is newer than anything
    assert _told([], [], {'last': 5.0})['price_is_of'] == 'a quote, of which nobody knows how old it is'


def test_an_instrument_of_which_there_is_little():
    assert _rows(_told([]))['session']['change_pct'] == .1
    assert _told([], [], {'last': 5.0})['price'] == 5.0 and _told([], [], {'bid': 5.0, 'ask': 7.0})['price'] == 6.0
    with pytest.raises(ValueError, match='there is no price of it'):
        _told([], [], {'bid': 0.0, 'ask': -1.0, 'last': None})
    index = _told([[*row[:5], None, None, None] for row in _minutes()], [[*row[:5], None, None, None] for row in _days()])
    assert {row[5] for row in index['rows']} == {None} and index['usual_day'] == {'volume': None, 'worth': None}
    assert _told(money=None)['usual_day'] == {'volume': 1000, 'worth': None}       # pence or pounds is not known, or how large a contract is
    assert 'the newest session that IB has of it is of Tue 2026-12-15' in _told([], _days(last=8))['notes'][0]


def test_a_quote_that_the_minutes_contradict_is_not_used():
    """IB answered 1.0674 for EURUSD while it traded at 1.0690: a quote that is asked for once can be hours old, and does not say so."""
    minutes = [[NOW - 60 * (1500 - at), 1.0690, 1.06905, 1.06895, 1.0690, None, None, None] for at in range(1500)]
    said = _told(minutes, [], {'bid': 1.0674, 'ask': 1.0674, 'close': 1.0676, 'high': 3.0})
    assert (said['price'], said['bid'], said['ask'], said['spread_pct']) == (1.069, None, None, None) and 'the quote says 1.0674 to 1.0674, and the last five minutes were from 1.06895 to 1.06905' in said['notes'][0]
    assert _told(minutes, [], {'bid': 1.0692, 'ask': 1.0692})['bid'] == 1.0692          # it can have moved on
    assert _told(minutes, [], {'bid': 1.05, 'ask': 1.09})['bid'] == 1.05               # nobody makes a close market: that is no contradiction
    assert _told(_minutes(end=NOW - 7200), [], {'bid': 90.0, 'ask': 90.1})['bid'] == 90.0           # and minutes of two hours ago contradict nothing


# ── the call ─────────────────────────────────────────────────────────────────

SHARES = {'AAA': Contract(conId=1, symbol='AAA', secType='STK', exchange='SMART', primaryExchange='ASX', currency='AUD'), 'LLL': Contract(conId=2, symbol='LLL', secType='STK', exchange='SMART', primaryExchange='LSE', currency='GBP'),
          'FFF': Contract(conId=3, symbol='FFF', secType='FUT', exchange='CME', currency='USD', multiplier='50'), 'GGG': Contract(conId=4, symbol='GGG', secType='FUT', exchange='CME', currency='USD', multiplier='')}


class _Service:
    """``trader_service`` as ``MMR.glance`` asks it."""
    is_setup = True

    def __init__(self, **other):
        self.other, self.asked = other, []

    def rpc(self, return_type=None):
        return self

    def get_glance(self, contracts):
        self.asked.append([contract.symbol for contract in contracts])
        return [{'minutes': _minutes(), 'days': _days(), 'quote': {'bid': 100.0, 'ask': 100.2}, 'hours': list(HOURS), 'at': NOW, 'wrong': [], **self.other} for _ in contracts]


def _mmr(service, monkeypatch):
    monkeypatch.setattr('trader.sdk.consume', lambda answer: answer)
    mmr = MMR.__new__(MMR)
    mmr._client, mmr._price_magnifiers = service, {1: 1, 2: 100, 3: 1, 4: 1}

    def resolve(symbol, **_how):
        if symbol not in SHARES:
            raise ValueError(f'Could not resolve symbol: {symbol}')
        return SHARES[symbol]
    mmr._resolve_contract = resolve
    return mmr


def test_several_are_one_request_and_one_that_nobody_knows_is_none(monkeypatch):
    """A client is asked one thing at a time, whatever the number of threads: eight symbols took thirty seconds, and three of them had no price."""
    service = _Service()
    first, unknown, pence, future, sizeless = _mmr(service, monkeypatch).glance(['AAA', 'NOPE', 'LLL', 'FFF', 'GGG'])
    assert service.asked == [['AAA', 'LLL', 'FFF', 'GGG']] and (first['symbol'], first['conId'], first['exchange'], first['price']) == ('AAA', 1, 'ASX', 100.1) and 'notes' not in first
    assert unknown == {'symbol': 'NOPE', 'error': 'Could not resolve symbol: NOPE'}
    assert pence['price_magnifier'] == 100 and pence['notes'] == ['these prices are in hundredths of GBP'] and [each['usual_day']['worth'] for each in (first, pence, future, sizeless)] == [100_100, 1_001, 5_005_000, None]


def test_what_cannot_be_had_is_said_and_the_rest_is_told(monkeypatch):
    said = _mmr(_Service(minutes=[], quote={}, wrong=['no minutes today', 'no minutes today']), monkeypatch).glance(['AAA'])[0]
    assert said['price'] == 100.0 and said['rows'][0][0] == 'session' and said['notes'] == ['there is no quote of it now', 'no minutes today']
    nothing = _mmr(_Service(minutes=[], days=[], quote={}, wrong=['no permission']), monkeypatch).glance(['AAA'])[0]
    assert nothing == {'symbol': 'AAA', 'conId': 1, 'error': 'there is no price of it, no minute and no day; no permission'}
    assert 'the quote is delayed: 15 minutes or more behind' in _mmr(_Service(quote={'bid': 1.0, 'market_data': 'delayed'}), monkeypatch).glance(['AAA'])[0]['notes']


def test_the_service_asks_for_all_of_it_at_once_and_waits_for_no_quote(monkeypatch):
    from trader.listeners import ibreactive
    rx, asked = ibreactive.IBAIORx.__new__(ibreactive.IBAIORx), []

    async def recent_(contract, seconds, what, size, duration):
        asked.append((contract.symbol, what, size))
        await asyncio.sleep(.1)
        if (contract.symbol, size) == ('LLL', '1 min'):
            raise RuntimeError('no minutes')
        if size == '1 day' and contract.symbol == 'AAA':
            await asyncio.sleep(.2)                          # the days come later than the minutes, and those are of when they came
        return {'rows': [size], 'at': 7.0 if size == '1 min' else 9.0, 'said': ['IB said so'] if contract.symbol == 'FFF' else []}

    async def quote(contract, delayed, one_of_many):
        assert not delayed and one_of_many
        await asyncio.sleep(3 if contract.symbol == 'AAA' else .05)
        return 1.0

    async def details(_ib, contract, timeout):
        return [SimpleNamespace(contract=contract, liquidHours='regular', tradingHours='all', timeZoneId='zone')]
    monkeypatch.setattr(glance, 'QUOTE_WITHIN_S', .2)
    monkeypatch.setattr(ibreactive, 'contract_details_within', details)
    rx.ib, rx.get_recent, rx.get_snapshot, rx._quote_row, rx._no_live_prices = None, recent_, quote, lambda _contract, bid: {'bid': bid}, set()
    began = time.monotonic()
    first, second, future = asyncio.run(rx.get_glance([SHARES['AAA'], Contract(conId=9, symbol='LLL', secType='STK', currency='USD'), SHARES['FFF']]))
    assert time.monotonic() - began < 1 and (first['quote'], second['quote'], first['minutes'], second['minutes'], second['days'], second['wrong']) == ({}, {'bid': 1.0}, ['1 min'], [], ['1 day'], ['no minutes'])
    assert [each['hours'] for each in (first, second, future)] == [('all', 'zone', 'regular'), ('regular', 'zone', 'regular'), ('all', 'zone', 'regular')] and len(asked) == 6 and future['wrong'] == ['IB said so'] * 2 and [each['at'] for each in (first, second, future)] == [7.0, 9.0, 7.0]          # Sydney's close is in its auction, a future's day is a trading day


def test_it_asks_for_live_prices_and_for_delayed_ones_only_where_ib_has_no_others():
    """While delayed prices are asked for everybody's requests stand in one queue, an order's price behind a scan (trader/common/orders_first.py)."""
    from snapshot_path_harness import Wire, at, run_virtual, stock

    async def main():
        wire, one, two = Wire(), stock(1, 'AAA'), stock(2, 'BBB')
        rows, asked = [], []
        for _ in range(2):
            mark, pending = wire.mark(), asyncio.ensure_future(wire.rx.get_glance([one, two]))
            await asyncio.sleep(0.05)
            wire.quote(wire.request_id(1, mark), bid=10.0, ask=10.2, last=10.1, close=9.9, volume=5.0)
            if not wire.rx._no_live_prices:
                wire.error(wire.request_id(2, mark), 354, 'Requested market data is not subscribed.')
                await asyncio.sleep(0.05)
            delayed = wire.request_id(2, mark)
            wire.receive(*wire.quote_frames(delayed, delayed=True, bid=20.0, ask=20.2, last=20.1, close=19.9, volume=5.0))
            at(2.5, lambda pending=pending: pending.cancel())
            await asyncio.sleep(2.0)
            asked.append([row for row in wire.sent(mark) if row[0] in ('type', 'request')])
            rows.append(pending)
            await asyncio.gather(pending, return_exceptions=True)
            await asyncio.sleep(4.0)
        return asked
    first, second = run_virtual(main)
    assert first[:5] == [('type', 1), ('request', first[1][1], 1, True, ''), ('request', first[2][1], 2, True, ''), ('type', 3), ('request', first[4][1], 2, True, '')]
    assert len([row for row in second if row[0] == 'request' and row[2] == 2]) == 1 and ('type', 3) in second      # it is not asked for live ones of that again


# ── the command ──────────────────────────────────────────────────────────────

def test_several_kinds_in_one_glance_are_asked_for_one_kind_after_the_other():
    """Named by turns, each of them changed the kind for the one before it, which IB had not served yet: four of eight quotes came (the 46th review)."""
    from snapshot_path_harness import Wire, run_virtual, stock

    async def main():
        wire, names = Wire(), [stock(number, 'ABCDE'[number - 1] * 3) for number in range(1, 6)]
        wire.rx._no_live_prices = {1, 3, 5}
        pending = asyncio.ensure_future(wire.rx.get_glance(names))
        await asyncio.sleep(0.05)
        asked = [row for row in wire.sent() if row[0] in ('type', 'request')]
        for number in range(1, 6):
            price = dict(bid=10.0 * number, ask=10.0 * number + 0.2, last=10.0 * number + 0.1, close=9.9, volume=5.0)
            wire.receive(*wire.quote_frames(wire.request_id(number), delayed=number in (1, 3, 5), **price))
        await asyncio.sleep(1.0)
        said = [row['quote'].get('symbol') for row in await pending]
        return asked, said
    asked, said = run_virtual(main)
    assert [row[1] if row[0] == 'type' else f'request {row[2]}' for row in asked] == [1, 'request 2', 'request 4', 3, 'request 1', 'request 3', 'request 5']
    assert said == ['AAA', 'BBB', 'CCC', 'DDD', 'EEE']


@pytest.mark.parametrize('json_mode', [False, True])
def test_the_command(monkeypatch, capsys, json_mode):
    asked = []
    known = {'symbol': 'LLL', 'exchange': 'LSE', 'currency': 'GBP', 'price_magnifier': 100, **_told(quote={'bid': 100.0, 'ask': 100.2})}
    mmr = SimpleNamespace(glance=lambda *more, **how: asked.append((more, how)) or [known, {'symbol': 'NO[/x]PE', 'error': 'Could not resolve symbol'}], check_ib_upstream=lambda *_, **__: None)
    monkeypatch.setattr(cli, '_json_mode', json_mode)
    cli._dispatch(mmr, cli.build_parser().parse_args([*(['--json'] if json_mode else []), 'glance', 'LLL', 'NO[/x]PE', '--exchange', 'LSE']))
    out = capsys.readouterr().out
    assert asked == [((['LLL', 'NO[/x]PE'],), {'exchange': 'LSE', 'currency': '', 'sec_type': 'STK'})]
    if json_mode:
        assert [each['symbol'] for each in json.loads(out)['data']] == ['LLL', 'NO[/x]PE']
    else:
        assert all(word in out for word in ('GBP / 100', '10m', '+0.10%', 'moves/day', 'NO[/x]PE: Could not resolve symbol', 'up of the last 10', 'close before it 99.9', 'worth 100,100 GBP'))


def test_a_called_llm_may_ask_for_it_and_a_trigger_may_attach_it():
    line = gate.read(['glance', 'AAA', 'BBB'])
    assert (line.command, line.action) in gate.READS and line.capability == 'READ'
    triggers.only_reads(['glance', 'AAA', '--exchange', 'ASX'])


@pytest.mark.parametrize('extreme, price, name', [(3, 12.0, 'low'), (2, 900.0, 'high'), (3, 62.0, None), (2, 150.0, None)])
def test_one_trade_far_from_its_day_is_said(extreme, price, name):
    """IB's daily bar of BTC of 2026-12-04 has a low of 7,919.75 on a day about 50,000: `at_pct_of_range` and the low of the year were told from it without a word."""
    days = _days()
    days[-30][extreme] = price
    notes = _told(days=days).get('notes', [])
    assert [f'the {name} of ' in note and f', {price}, is far from' in note for note in notes] == ([True] if name else [])


def test_what_is_said_of_an_odd_trade_holds_while_the_session_runs():
    days = _days()
    days[-1][3] = 12.0
    note, = _told(days=days)['notes']
    assert 'first and the last price of that session' in note and 'closed' not in note and note.endswith('the windows that hold that day reach to it')


def test_a_part_of_a_bitcoin_is_a_volume():
    from trader.data.glance import _short_number
    assert [_short_number(each) for each in (0.1312, 12.5, 7.0, 0.0, 397.6, 12_345.0)] == ['0.131', '12.5', '7', '0', '398', '12.35K']


def test_a_minute_of_a_bitcoin_has_the_volume_it_had():
    """0.1312 became 0 before it was formatted, and ten such minutes 1 (the twentieth review)."""
    from trader.data import glance, trading_windows
    minutes = [[NOW - 60 * back, 100.0, 101.0, 99.0, 100.0, 0.1312, 100.0, 5] for back in range(30, 0, -1)]
    said = glance.told(minutes, _days(), {}, NOW)
    rows = {row[0]: row[5] for row in said['rows']}
    assert rows['1m'] == 0.1312 and rows['10m'] == pytest.approx(1.312) and any('0.131' in ' '.join(map(str, row)) for row in glance.in_words(said))
