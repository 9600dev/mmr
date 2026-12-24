"""``mmr glance``: what an instrument did in the last minute, ten minutes, ... and year, side by side (trader/data/glance.py, MMR.glance)."""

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


def _minutes(number=600, end=NOW, price=100.0, volume=10.0):
    """Every minute at one price, and in the last ten a cent more in each."""
    return [[end - 60 * (number - at), price, price + .05, price - .05, price + max(0, at - number + 11) * .01, volume * (3 if number - at <= 10 else 1), price, 5] for at in range(number)]


def _days(number=251, today=True, end=NOW):
    """A session a day, each a tenth above the one before; the last one is today's."""
    midnight = end - end % DAY
    return [[midnight - DAY * (number - 1 - at + (not today)), *([50 + at / 10] * 4), 1_000.0, 50.0, 9] for at in range(number)]


def _rows(said):
    return {row[0]: dict(zip(said['columns'], row)) for row in said['rows']}


def test_every_window_is_measured_from_the_price_before_it():
    said = glance.told(_minutes(), _days(), {'bid': 100.09, 'ask': 100.11, 'last': 100.1, 'open': 75.0, 'high': 101.0, 'low': 74.0, 'close': 74.9, 'volume': 500.0}, NOW, .01)
    rows = _rows(said)
    assert list(rows) == ['1m', '10m', '30m', '2h', 'today', '1w', '1mo', '3mo', '6mo', '1y']
    assert (rows['10m']['change_pct'], rows['1m']['change_pct'], rows['today']['change_pct'], rows['1w']['change_pct']) == (.1, .01, round((100.1 / 74.9 - 1) * 100, 2), round((100.1 / 74.5 - 1) * 100, 2))
    assert (rows['10m']['volume'], rows['10m']['volume_x_usual']) == (300, round(300 / 10 / (sum(row[5] for row in _minutes()) / 600), 2))
    assert (rows['today']['volume'], rows['today']['volume_x_usual'], rows['today']['low'], rows['today']['high'], rows['today']['at_pct_of_range']) == (500, .5, 74.0, 101.0, 97)
    assert (rows['1y']['low'], rows['1y']['high'], rows['1y']['volume_x_usual']) == (50.1, 101.0, 1.0)
    assert (said['previous_close'], said['gap_today_pct'], said['spread_pct']) == (74.9, .13, .02) and said['usual_day'] == {'volume': 1000, 'worth': 1001} and 'notes' not in said
    assert said['trend']['days_up_of_the_last_10'] == 10 and said['trend']['pct_from_average_of_20_days'] == round((100.1 / 73.95 - 1) * 100, 2)
    assert len(json.dumps(said)) < 2_500                     # it is read by an LLM, several of them at once


def test_volatility_can_be_compared_between_a_minute_and_a_year():
    """A minute that moves by a in a market of so many minutes a day is a day that moves by a times the root of them."""
    step = .001
    minutes = [[NOW - 60 * (400 - at), 100.0, 101.0, 99.0, 100 * math.exp(step * (at % 2)), 1.0, 100.0, 1] for at in range(400)]
    days = [[NOW - NOW % DAY - DAY * (250 - at), 100.0, 101.0, 99.0, 100 * math.exp(step * 20 * (at % 2)), 1.0, 100.0, 1] for at in range(251)]
    rows = _rows(glance.told(minutes, days, {'close': days[-2][4]}, NOW))
    assert rows['2h']['volatility_pct_a_day'] == pytest.approx(step * 20 * 100, rel=.02) and rows['6mo']['volatility_pct_a_day'] == pytest.approx(step * 20 * 100, rel=.02)


@pytest.mark.parametrize('number, longest', [(251, '1y'), (225, '1y'), (201, '1y'), (190, '6mo'), (30, '1mo'), (6, '1w'), (3, 'today'), (1, 'today'), (0, 'today')])
def test_a_young_instrument_has_the_windows_that_there_are(number, longest):
    """A share of 225 sessions ended in an IndexError."""
    said = glance.told(_minutes(), _days(number), {'last': 100.1}, NOW)
    assert said['rows'][-1][0] == longest


def test_an_instrument_of_which_there_is_little():
    assert _rows(glance.told([], _days(), {}, NOW))['today']['change_pct'] == round((75 / 74.9 - 1) * 100, 2)
    assert glance.told([], [], {'last': 5.0}, NOW)['price'] == 5.0
    with pytest.raises(ValueError, match='there is no price of it'):
        glance.told([], [], {'bid': 0.0, 'ask': -1.0, 'last': None}, NOW)
    index = glance.told([[*row[:5], None, None, None] for row in _minutes()], [[*row[:5], None, None, None] for row in _days()], {}, NOW)
    assert {row[5] for row in index['rows']} == {None} and index['usual_day'] == {'volume': None, 'worth': None}
    assert glance.told(_minutes(), _days(), {}, NOW, None)['usual_day'] == {'volume': 1000, 'worth': None}       # pence or pounds is not known


def test_a_quote_that_the_minutes_contradict_is_not_used():
    """IB answered 1.0674 for EURUSD while it traded at 1.0690: a quote that is asked for once can be hours old, and does not say so."""
    minutes = [[NOW - 60 * (600 - at), 1.0690, 1.06905, 1.06895, 1.0690, None, None, None] for at in range(600)]
    said = glance.told(minutes, [], {'bid': 1.0674, 'ask': 1.0674, 'close': 1.0676}, NOW)
    assert (said['price'], said['bid'], said['ask']) == (1.069, None, None) and 'the quote says 1.0674, and the last five minutes were from 1.06895 to 1.06905' in said['notes'][0]
    assert glance.told(minutes, [], {'bid': 1.0692, 'ask': 1.0692, 'close': 1.0676}, NOW)['price'] == 1.0692     # it can have moved on
    assert glance.told([[*row[:5], 1.0, 1.0, 1] for row in _minutes(end=NOW - 7200)], [], {'last': 90.0}, NOW)['price'] == 90.0                    # minutes of two hours ago contradict nothing


def test_today_is_the_last_session_until_another_one_has_begun():
    """London at night: IB's close before today was that of today already, and a day of +1.4% was one of nothing."""
    yesterday, days = {'close': 75.0, 'high': 76.0, 'low': 74.5, 'open': 74.95}, _days()
    closed = glance.told(_minutes(end=NOW - 9 * 3600, price=75.0), days, yesterday, NOW)
    assert (closed['previous_close'], _rows(closed)['today']['change_pct'], _rows(closed)['today']['low'], closed['gap_today_pct']) == (74.9, round((75.1 / 74.9 - 1) * 100, 2), 74.5, .13)
    assert closed['notes'] == ['the newest minute is 9 hours old: the market is closed, nothing is traded, or this account has no live data for it']
    overnight = glance.told(_minutes(price=80.0), days, {'close': 75.0, 'open': 74.95, 'last': 80.1}, NOW)
    assert (overnight['previous_close'], _rows(overnight)['today']['change_pct'], _rows(overnight)['today']['low'], overnight['gap_today_pct']) == (75.0, 6.8, None, None)
    assert overnight['notes'] == ['a new day has begun, and its low and high are not known yet']


# ── the call ─────────────────────────────────────────────────────────────────

SHARES = {'AAA': Contract(conId=1, symbol='AAA', secType='STK', exchange='SMART', primaryExchange='ASX', currency='AUD'), 'LLL': Contract(conId=2, symbol='LLL', secType='STK', exchange='SMART', primaryExchange='LSE', currency='GBP')}


class _Service:
    """``trader_service`` as ``MMR.glance`` asks it."""
    is_setup = True

    def __init__(self, bars=None, quote=None):
        self.bars, self.quote, self.asked = bars or (lambda _contract, size: _minutes(end=time.time()) if size == '1 min' else _days(end=time.time())), quote or (lambda _contract: [{'last': 100.1}]), []

    def rpc(self, return_type=None):
        return self

    def get_recent(self, contract, seconds, what, size, duration):
        self.asked.append((contract.symbol, what, size, duration))
        return {'rows': self.bars(contract, size), 'whole': True, 'said': []}

    def get_snapshots_batch(self, contracts, delayed):
        return self.quote(contracts[0])


def _mmr(service, monkeypatch, magnifiers={2: 100}):
    monkeypatch.setattr('trader.sdk.consume', lambda answer: answer)
    mmr = MMR.__new__(MMR)
    mmr._client = service
    mmr._price_magnifiers = {1: 1, **magnifiers}

    def resolve(symbol, **_how):
        if symbol not in SHARES:
            raise ValueError(f"Could not resolve symbol: {symbol}")
        return SHARES[symbol]
    mmr._resolve_contract = resolve
    return mmr


def test_several_at_once_and_one_that_nobody_knows(monkeypatch):
    service = _Service()
    first, unknown, pence = _mmr(service, monkeypatch).glance(['AAA', 'NOPE', 'LLL'])
    assert (first['symbol'], first['conId'], first['exchange'], first['price']) == ('AAA', 1, 'ASX', 100.1) and 'notes' not in first
    assert unknown == {'symbol': 'NOPE', 'error': 'Could not resolve symbol: NOPE'}
    assert pence['price_magnifier'] == 100 and pence['notes'] == ['these prices are in hundredths of GBP'] and pence['usual_day']['worth'] == first['usual_day']['worth'] // 100
    assert sorted(service.asked) == sorted((symbol, 'TRADES', *of) for symbol in ('AAA', 'LLL') for of in (glance.MINUTES, glance.DAYS))


def test_what_cannot_be_had_is_said_and_the_rest_is_told(monkeypatch):
    def bars(_contract, size):
        if size == '1 min':
            raise RuntimeError('no minutes today')
        return _days(end=time.time())

    def quote(_contract):
        raise RuntimeError('no quote either')
    said = _mmr(_Service(bars, quote), monkeypatch).glance(['AAA'])[0]
    assert said['price'] == 75.0 and said['rows'][0][0] == 'today' and sorted(said['notes']) == ['no minutes today', 'no quote either']
    nothing = _mmr(_Service(lambda *_: [], lambda _contract: []), monkeypatch).glance(['AAA'])[0]
    assert nothing == {'symbol': 'AAA', 'error': 'there is no price of it, no minute and no day'}


def test_a_quote_that_does_not_come_is_not_waited_for(monkeypatch):
    """An index has no bid and no ask, and a market that is closed no quote: IB was waited for six seconds."""
    monkeypatch.setattr(glance, 'QUOTE_WITHIN_S', .2)
    began = time.monotonic()
    said = _mmr(_Service(quote=lambda _contract: time.sleep(3) or [{'last': 1.0}]), monkeypatch).glance(['AAA'])[0]
    assert time.monotonic() - began < 2 and said['price'] == 100.1 and said['notes'] == ['there is no quote of it now']


# ── the command ──────────────────────────────────────────────────────────────

@pytest.mark.parametrize('json_mode', [False, True])
def test_the_command(monkeypatch, capsys, json_mode):
    asked = []
    known = {'symbol': 'LLL', 'exchange': 'LSE', 'currency': 'GBP', 'price_magnifier': 100, **glance.told(_minutes(), _days(), {'last': 100.1, 'bid': 100.0, 'ask': 100.2}, NOW)}
    mmr = SimpleNamespace(glance=lambda *more, **how: asked.append((more, how)) or [known, {'symbol': 'NO[/x]PE', 'error': 'Could not resolve symbol'}], check_ib_upstream=lambda *_, **__: None)
    monkeypatch.setattr(cli, '_json_mode', json_mode)
    cli._dispatch(mmr, cli.build_parser().parse_args([*(['--json'] if json_mode else []), 'glance', 'LLL', 'NO[/x]PE', '--exchange', 'LSE']))
    out = capsys.readouterr().out
    assert asked == [((['LLL', 'NO[/x]PE'],), {'exchange': 'LSE', 'currency': '', 'sec_type': 'STK'})]
    if json_mode:
        assert [each['symbol'] for each in json.loads(out)['data']] == ['LLL', 'NO[/x]PE']
    else:
        assert all(word in out for word in ('GBP / 100', '10m', '+0.10%', 'moves/day', 'NO[/x]PE: Could not resolve symbol', 'days up of the last 10'))


def test_a_called_llm_may_ask_for_it_and_a_trigger_may_attach_it():
    line = gate.read(['glance', 'AAA', 'BBB'])
    assert (line.command, line.action) in gate.READS and line.capability == 'READ'
    triggers.only_reads(['glance', 'AAA', '--exchange', 'ASX'])
