"""When each market trades, as a called LLM is told it and `mmr market-hours --sessions` prints it (trader/data/trading_windows.py).

"NYSE closed, opens in 12h 2m" was all that an LLM knew on the evening before Christmas Eve: not that New York closes at 13:00
the next day and Sydney at 14:10 this one, nor that Tokyo's "closes in 2m" was its lunch.
"""

import contextlib
import datetime as dt
import json
import re
from pathlib import Path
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
    assert (sydney['now'], sydney['until'], sydney['minutes_left'], sydney['no_session']) == ('open', '14:00', 31, ['Fri 2026-12-25', 'Mon 2026-12-28']) and sydney['sessions'][0]['short'] and sydney['sessions'][1]['day'] == 'Tue 2026-12-29'
    assert trading_windows.in_words(sydney) == (
        'Sydney (ASX): OPEN until 14:00 (31 minutes), it is Thu 13:29 there. Regular hours: Thu 2026-12-24 10:00-14:00 (a SHORT day, then an auction until 14:11, at the closing price until 14:21) = Wed 16:00-20:00 here; '
        'Tue 2026-12-29 10:00-16:00 (then an auction until 16:11, at the closing price until 16:21) = Mon 16:00-22:00 here. No session on Fri 2026-12-25, Mon 2026-12-28')


@pytest.mark.parametrize('market, zone, day, hour, minute, now, until', [
    ('Sydney', 'Australia/Sydney', 23, 15, 59, 'open', '16:00'), ('Sydney', 'Australia/Sydney', 23, 16, 0, 'closing auction', '16:11'), ('Sydney', 'Australia/Sydney', 23, 16, 15, 'closing price', '16:21'), ('Sydney', 'Australia/Sydney', 24, 14, 15, 'closing price', '14:21'), ('Sydney', 'Australia/Sydney', 23, 16, 21, 'closing price', '16:21'), ('Sydney', 'Australia/Sydney', 23, 16, 22, 'closed', 'Thu 10:00'),
    ('Tokyo', 'Asia/Tokyo', 23, 15, 24, 'open', '15:25'), ('Tokyo', 'Asia/Tokyo', 23, 15, 28, 'closing auction', '15:30'), ('Hong Kong', 'Asia/Hong_Kong', 24, 12, 4, 'closing auction', '12:10'),
    ('Hong Kong', 'Asia/Hong_Kong', 23, 12, 4, 'paused', '13:00'), ('London', 'Europe/London', 24, 12, 32, 'closing auction', '12:35')])
def test_a_closing_auction_is_neither_open_nor_closed(market, zone, day, hour, minute, now, until):
    said = _of(dt.datetime(2026, 12, day, hour, minute, tzinfo=ZoneInfo(zone)), market)
    assert (said['now'], said['until']) == (now, until) and ('no continuous trading' in trading_windows.in_words(said)) is (now == 'closing auction')


def test_the_futures_of_an_exchange_close_at_different_minutes_on_a_short_day():
    """MES 12:15 and ZC 12:05, by IBKR; the calendar has 12:00 for both. At 12:02 they were closed until Sunday."""
    chicago = ZoneInfo('America/Chicago')
    for market, first in (('futures on US', 'Wed 17:00-Thu 12:00'), ('grain', 'Wed 19:00-Thu 12:00')):
        said = _of(EVE, market)
        assert said['sessions'][0]['hours'] == first and said['sessions'][0]['some_close_until'] == '12:30' and 'some_close_until' not in said['sessions'][1]
        assert ('until about Thu 12:00' in trading_windows.in_words(said)) is ('about' in said) is (market != 'grain')                # the grains have a break first, and that is at its time
        for minute, now in ((2, 'closing'), (29, 'closing'), (30, 'closed')):
            said = _of(dt.datetime(2026, 12, 24, 12, minute, tzinfo=chicago), market)
            assert said['now'] == now and ('OPEN OR CLOSED, by product: the last of them close by 12:30, ask `market-hours SYMBOL`' in trading_windows.in_words(said)) is (now == 'closing')
            assert (said['sessions'][0]['day'] == 'Thu 2026-12-24') is (now == 'closing')
        assert _of(dt.datetime(2026, 12, 23, 16, 5, tzinfo=chicago), market)['now'] == 'closed'                                     # an ordinary day ends when it ends
    assert 'market-hours SYMBOL' in trading_windows.FUTURES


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
        for (_name, calendar, _zone, (_within, beyond), *_), said in zip(trading_windows.MARKETS[:8], trading_windows.windows(now, DENVER)):
            judged = market_session.in_regular_session(now, calendar)
            assert (said['now'] == 'open') is judged or (said['now'] in ('closing auction', 'closing price') and (judged or beyond)), (now, calendar)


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
    assert len(document['markets']) == len(trading_windows.MARKETS) + 2 and any(line.startswith('Sydney (ASX): OPEN until 14:00 (31 minutes)') for line in document['markets'])
    assert sum(map(len, document['markets'])) < 4_200 and '`time` and `markets`' in said and '--sessions' in said
    broken = briefing.prompt('desk', {'now': 'no time', 'call': 1, 'signals': []}, [])
    assert 'when they trade could not be read (ValueError)' in broken


@pytest.mark.parametrize('json_mode', [False, True])
def test_the_command(monkeypatch, capsys, json_mode):
    monkeypatch.setattr(cli, '_json_mode', json_mode)
    cli._dispatch(SimpleNamespace(), cli.build_parser().parse_args([*(['--json'] if json_mode else []), 'market-hours', '--sessions']))
    out = capsys.readouterr().out
    assert (len(json.loads(out)['data']['markets']) == len(trading_windows.MARKETS)) if json_mode else all(name.split(' (')[0] in out for name, *_ in trading_windows.MARKETS)


# ── one instrument ───────────────────────────────────────────────────────────

OUTSIDE = 'trading outside its regular hours: a market order and a stop wait for them'
MES = ('20261222:1700-20261223:1600;20261223:1700-20261224:1215;20261225:CLOSED;20261227:1700-20261228:1600', '20261223:0830-20261223:1600;20261224:0830-20261224:1215;20261225:CLOSED;20261228:0830-20261228:1600', 'US/Central')


def test_what_ibkr_states_for_one_instrument():
    said = trading_windows.of_instrument(*MES, EVE, DENVER)
    assert said == {'now': OUTSIDE, 'there': 'Wed 20:29 (US/Central)', 'until': 'Thu 08:30', 'minutes_left': 721, 'all_trading_until': 'Thu 12:15',
                    'regular_hours': ['Thu 12-24 08:30-12:15 = Thu 07:30-Thu 11:15 here', 'Mon 12-28 08:30-16:00 = Mon 07:30-Mon 15:00 here'],
                    'all_hours': ['Wed 12-23 17:00-Thu 12:15 = Wed 16:00-Thu 11:15 here', 'Sun 12-27 17:00-Mon 16:00 = Sun 16:00-Mon 15:00 here'], 'closed_on': ['Fri 2026-12-25']}
    assert trading_windows.of_instrument(*MES, EVE + dt.timedelta(hours=14), DENVER)['now'] == 'regular hours' and trading_windows.of_instrument(*MES, EVE - dt.timedelta(hours=4), DENVER)['until'] == 'Wed 17:00'
    # An LLM stayed out of gold all night: its stop would wait for the morning, it was told. What was measured is said, and not that it is so everywhere.
    future = trading_windows.of_instrument(*MES, EVE, DENVER, sec_type='FUT')
    assert 'a limit order works; a market order and a stop did for gold futures' in future['now'] and future['until'] == 'Thu 08:30' and future['regular_hours'] == said['regular_hours']
    bitcoin = '20261223:1601-20261224:1600;20261224:1601-20261225:1600;20261226:CLOSED;20261225:1601-20261226:1600;20261226:1601-20261227:1600'       # as IBKR states it
    coin = trading_windows.of_instrument(bitcoin, bitcoin, 'US/Eastern', EVE, DENVER, sec_type='CRYPTO')
    assert 'closed_on' not in coin and coin['now'] == 'regular hours' and 'no stop' in coin['orders']
    new_york = ('20261223:0400-20261223:2000;20261224:0400-20261224:1700', '20261223:0930-20261223:1600;20261224:0930-20261224:1300', 'US/Eastern')
    for hour, says in ((3, ('closed', 'Wed 04:00', 60, None)), (9, (OUTSIDE, 'Wed 09:30', 30, 'Wed 20:00')), (10, ('regular hours', 'Wed 16:00', 360, 'Wed 20:00')),
                       (16, (OUTSIDE, 'Wed 20:00', 240, None)), (20, ('closed', 'Thu 04:00', 480, None))):
        said = trading_windows.of_instrument(*new_york, dt.datetime(2026, 12, 23, hour, tzinfo=NEW_YORK), DENVER)
        assert (said['now'], said['until'], said['minutes_left'], said.get('all_trading_until')) == says
    beside = trading_windows.of_instrument('20261223:0400-20261223:0930;20261223:0930-20261223:2000', '20261223:0930-20261223:1200;20261223:1200-20261223:1600', 'US/Eastern', dt.datetime(2026, 12, 23, 9, tzinfo=NEW_YORK), DENVER)
    assert (beside['until'], beside['all_trading_until'], len(beside['all_hours']), len(beside['regular_hours'])) == ('Wed 09:30', 'Wed 20:00', 1, 1)
    for wrong, says in ((('', '', 'US/Central'), 'states no hours'), ((MES[0], MES[1], 'Nowhere/Else'), 'time zone that is not known'), (('20261223:1700', '', 'US/Central'), 'not enough values'), (('20261223:1700-20261223:1600', '', 'US/Central'), 'is no time')):
        with pytest.raises(ValueError, match=says):
            trading_windows.of_instrument(*wrong, EVE, DENVER)


def test_the_command_for_one_instrument_asks_ibkr_and_not_the_catalogue(monkeypatch, capsys):
    from trader.sdk import MMR
    from ib_async import Contract
    asked = []
    service = SimpleNamespace(is_setup=True, rpc=lambda return_type=None: SimpleNamespace(resolve_contract=lambda contract: asked.append(contract.conId) or [
        SimpleNamespace(conId=7, tradingHours='20261224:CLOSED', liquidHours='', timeZoneId='Japan'), SimpleNamespace(conId=8, tradingHours=MES[0], liquidHours=MES[1], timeZoneId=MES[2])]))
    mmr = MMR.__new__(MMR)
    mmr._client, mmr._resolve_contract = service, lambda symbol, **_how: Contract(conId=8, symbol=symbol, secType='FUT', exchange='CME', currency='USD')
    monkeypatch.setattr('trader.sdk.consume', lambda answer: answer)
    # The hours of MES above are those of one week: read on the evening before, and not on the day the suite runs (red since 2026-12-28).
    stated = trading_windows.of_instrument
    monkeypatch.setattr(trading_windows, 'of_instrument', lambda trading, regular, zone, _now, **more: stated(trading, regular, zone, EVE, **more))
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._dispatch(mmr, cli.build_parser().parse_args(['--json', 'market-hours', 'MES', '--sectype', 'FUT']))
    said = json.loads(capsys.readouterr().out)['data']
    assert asked == [8] and said['symbol'] == 'MES' and said['closed_on'] == ['Fri 2026-12-25'] and said['regular_hours']


@pytest.mark.parametrize('text', ['the hours of an instrument', 'the briefing'])
def test_the_order_for_a_cryptocurrency_that_is_shown_is_one_for_a_cryptocurrency(text, monkeypatch, capsys):
    """`propose BTC BUY --limit 50000 --tif IOC` stood there: a share of a fund that is listed as BTC (the twenty-second review)."""
    words = trading_windows.NO_STOPS if text != 'the briefing' else Path(briefing.__file__).read_text()
    (command,) = [each for each in re.findall(r'`(propose SYMBOL [^`]*)`', words) if 'IOC' in each]
    asked = []
    sdk = SimpleNamespace(propose=lambda *args, **kwargs: asked.append((args, kwargs)) or (1, None, None))
    with contextlib.suppress(AttributeError):                # what it prints afterwards needs more of the SDK than this
        cli._handle_propose(sdk, cli.build_parser().parse_args(command.replace('SYMBOL', 'BTC').replace('PRICE', '50000').split()))
    (args, kwargs), = asked
    assert (kwargs.get('symbol', args[:1] and args[0]), kwargs['sec_type'], kwargs['exchange'], kwargs['execution'].tif, kwargs['execution'].limit_price) == ('BTC', 'CRYPTO', 'PAXOS', 'IOC', 50000.0)
