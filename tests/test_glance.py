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
from trader.data import glance
from trader.sdk import MMR
from trader.triggers import cli as triggers, gate

NOW = dt.datetime(2026, 12, 23, 16, 0, tzinfo=dt.timezone.utc).timestamp()
DAY = 86_400


HOURS = ('20261222:0930-20261222:1600;20261223:0930-20261223:1600;20261224:0930-20261224:1300;20261225:CLOSED', 'US/Eastern')      # it is 11:00 there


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
    usual = sum(row[5] for row in _minutes()) / 1500
    assert (rows['10m']['volume'], rows['10m']['volume_x_usual']) == (300, round(30 / usual, 2))
    assert (rows['session']['volume'], rows['session']['volume_x_usual'], rows['session']['low'], rows['session']['high'], rows['session']['at_pct_of_range']) == (500, .5, 74.0, 101.0, 97)
    assert said['session'] == {'day': 'Wed 2026-12-23', 'is': 'running', 'close_before_it': 99.9, 'opened_pct': .05} and said['spread_pct'] == .02
    assert said['usual_day'] == {'volume': 1000, 'worth': 1001} and 'notes' not in said and (rows['1y']['low'], rows['1y']['high']) == (63.6, 101.0)
    assert len(json.dumps(said)) < 2_600                     # it is read by an LLM, several of them at once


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
    unknown = _told(hours=None)
    assert unknown['session']['is'] == 'not known to be over' and 'IB does not say when this session ends' in unknown['notes'][0]


@pytest.mark.parametrize('hours, day, now, says', [
    (('20261223:0900-20261223:1130;20261223:1230-20261223:1530', 'Japan'), (2026, 12, 23), (3, 0), False),              # its lunch
    (('20261223:0900-20261223:1130;20261223:1230-20261223:1530', 'Japan'), (2026, 12, 23), (7, 0), True), (('20261222:1700-20261223:1600', 'US/Central'), (2026, 12, 23), (3, 0), False),
    (('20261223:1700-20261224:1215', 'US/Central'), (2026, 12, 23), (23, 30), True), (('20261223:CLOSED', 'Japan'), (2026, 12, 22), (3, 0), None), (('no hours', 'Japan'), (2026, 12, 23), (3, 0), None),
    (('20261223:0900-20261223:1130', 'Nowhere/Else'), (2026, 12, 23), (3, 0), None), (('', ''), (2026, 12, 23), (3, 0), None)])
def test_whether_a_session_is_over(hours, day, now, says):
    assert glance.session_of(dt.datetime(*day, tzinfo=dt.timezone.utc).timestamp(), hours, dt.datetime(2026, 12, 23, *now, tzinfo=dt.timezone.utc).timestamp())[0] is says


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


def test_volatility_can_be_compared_between_minutes_and_months():
    """A minute that moves by a, in a market of so many minutes a day, is a day that moves by a times the root of them."""
    step = .001
    def minute(at):
        return [NOW - 60 * at, 100.0, 101.0, 99.0, 100 * math.exp(step * (at % 2)), 1.0, 100.0, 1]
    today, yesterday = [minute(at) for at in range(120, 0, -1)], [minute(at) for at in range(1440 + 120, 1440 - 270, -1)]           # 390 a day, the second one from 9 o'clock on
    days = [[row[0], 100.0, 101.0, 99.0, 100 * math.exp(step * 20 * (number % 2)), 1.0, 100.0, 1] for number, row in enumerate(_days())]
    rows = _rows(_told([*yesterday, *today], days))
    assert glance.minutes_a_day([*yesterday, *today]) == 390 and rows['30m']['moves_pct_a_day'] == pytest.approx(step * math.sqrt(390) * 100, rel=.05) and rows['6mo']['moves_pct_a_day'] == pytest.approx(step * 2000, rel=.02)
    monday = [[row[0] - 2 * DAY, *row[1:]] for row in yesterday]
    assert glance.minutes_a_day([*monday, *today]) == 390 and glance.minutes_a_day(today) is None and glance.minutes_a_day([]) is None
    assert {row['moves_pct_a_day'] for name, row in _rows(_told(today, days)).items() if name in ('10m', '30m')} == {None}           # of one morning alone nobody knows how long a day is
    after_a_night = [*yesterday, *([row[0], *(each * 2 for each in row[1:5]), *row[5:]] for row in today[-5:])]
    assert _rows(_told(after_a_night, days))['10m']['moves_pct_a_day'] < 3                                                          # what it did over the night is no minute of it


def test_a_window_is_there_if_the_bars_reach_back_to_it():
    """One minute was all four of them, and a "2h" of 0.01 times the usual volume."""
    assert [row[0] for row in _told(_minutes(1), [])['rows']] == [] and [row[0] for row in _told(_minutes(2), [])['rows']] == ['1m'] and [row[0] for row in _told(_minutes(40), [])['rows']] == ['1m', '10m', '30m']
    opened = [*_minutes(300, NOW - 10 * 3600), *_minutes(30)]
    said = _told(opened, [])
    assert said['notes'] == ['2h: it was open, or traded, for 30 minutes of that'] and _rows(said)['2h']['volume_x_usual'] == round((500 / 30) / (sum(row[5] for row in opened) / 330), 2)


@pytest.mark.parametrize('number, longest', [(366, '1y'), (225, '224 sessions'), (127, '6mo'), (126, '125 sessions'), (31, '30 sessions'), (22, '1mo'), (6, '1w'), (3, 'session'), (2, 'session'), (1, '2h'), (0, '2h')])
def test_a_young_instrument_has_the_windows_that_there_are(number, longest):
    """A share of 225 sessions ended in an IndexError, and one of 200 had a "year"."""
    assert _told(days=_days(number))['rows'][-1][0] == longest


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
        return {'rows': [size]}

    async def quotes(contracts, delayed):
        await asyncio.sleep(3 if contracts[0].symbol == 'AAA' else .05)
        return [{'bid': 1.0}]

    async def details(_ib, contract, timeout):
        return [SimpleNamespace(contract=contract, liquidHours='regular', tradingHours='all', timeZoneId='zone')]
    monkeypatch.setattr(glance, 'QUOTE_WITHIN_S', .2)
    monkeypatch.setattr(ibreactive, 'contract_details_within', details)
    rx.ib, rx.get_recent, rx.get_snapshots_batch = None, recent_, quotes
    began = time.monotonic()
    first, second, future = asyncio.run(rx.get_glance([SHARES['AAA'], Contract(conId=9, symbol='LLL', secType='STK', currency='USD'), SHARES['FFF']]))
    assert time.monotonic() - began < 1 and (first['quote'], second['quote'], first['minutes'], second['minutes'], second['days'], second['wrong']) == ({}, {'bid': 1.0}, ['1 min'], [], ['1 day'], ['no minutes'])
    assert [each['hours'] for each in (first, second, future)] == [('all', 'zone'), ('regular', 'zone'), ('all', 'zone')] and len(asked) == 6          # Sydney's close is in its auction, a future's day is a trading day


# ── the command ──────────────────────────────────────────────────────────────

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
