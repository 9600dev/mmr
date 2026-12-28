"""``mmr recent``: the last minutes of an instrument from IB, as bars or as every tick (trader/data/recent.py, IBAIORx.get_recent).

An LLM bought a share on a snapshot: it had asked for the bars of the last hour, and `mmr data query` has only what was stored.
"""

import re
import asyncio
import datetime as dt
import json
import time
from types import SimpleNamespace

import pytest
from ib_async import Contract

from trader import mmr_cli as cli
from trader.data import recent
from trader.listeners.ibreactive import IBAIORx
from trader.triggers import cli as triggers, gate

NOW = dt.datetime(2026, 12, 23, 19, 0, 0).timestamp()


# ── what is asked for ────────────────────────────────────────────────────────

@pytest.mark.parametrize('seconds, more, asks', [
    (600, {}, ('TRADES', '5 secs', '600 S')), (3600, {}, ('TRADES', '30 secs', '3600 S')), (7200, {}, ('TRADES', '1 min', '7200 S')), (86_400, {}, ('TRADES', '15 mins', '86400 S')), (3 * 86_400, {}, ('TRADES', '1 hour', '3 D')),
    (30 * 86_400, {}, ('TRADES', '1 day', '30 D')), (5, {}, ('TRADES', '1 secs', '30 S')), (600, {'sec_type': 'CASH'}, ('MIDPOINT', '5 secs', '600 S')), (3600, {'bar_size': '5 mins'}, ('TRADES', '5 mins', '3600 S')),
    (600, {'ticks': True}, ('TRADES', '', '')), (600, {'quotes': True}, ('BID_ASK', '', '')), (600, {'ticks': True, 'sec_type': 'CASH'}, ('MIDPOINT', '', '')),
    (600, {'sec_type': 'CRYPTO'}, ('AGGTRADES', '5 secs', '600 S')), (10, {'quotes': True, 'sec_type': 'CRYPTO'}, ('BID_ASK', '', ''))])
def test_what_is_asked_of_ib(seconds, more, asks):
    asked = recent.asked(seconds, **more)
    assert asked == asks and (not asked.bar_size or more.get('bar_size') or seconds / dict((name, size) for name, size, _ in recent.SIZES)[asked.bar_size] <= recent.ROWS)


@pytest.mark.parametrize('seconds, more, says', [(0, {}, 'from 1s to 30d'), (31 * 86_400, {}, 'from 1s to 30d'), (600, {'bar_size': '7 mins'}, 'is no bar here; there are: 1 secs'), (86_400, {'bar_size': '1 secs'}, 'for 30 minutes at most'),
                                                (600, {'bar_size': '1 min', 'ticks': True}, 'state one'), (600, {'sec_type': 'CRYPTO', 'ticks': True}, 'does not give every trade of a cryptocurrency')])
def test_what_ib_does_not_have_is_refused(seconds, more, says):
    with pytest.raises(ValueError, match=says):
        recent.asked(seconds, **more)


# ── what it comes to ─────────────────────────────────────────────────────────

def test_bars_in_a_summary_and_rows():
    rows = [[NOW - 120, 10.0, 11.0, 9.5, 10.5, 100.0, 10.2, 7], [NOW - 60, 10.5, 12.0, 10.5, 11.0, 300.0, 11.0, 9]]
    said = recent.told(rows, recent.asked(120, bar_size='1 min'), NOW, 120)
    assert said['summary'] == {'first': 10.0, 'last': 11.0, 'change_pct': 10.0, 'high': 12.0, 'high_at': '18:59:00', 'low': 9.5, 'low_at': '18:58:00', 'volume': 400, 'vwap': 10.8, 'trades': 16}
    assert (said['of'], said['columns'], said['rows'][1]) == ('bars of 1 min', ['at', 'open', 'high', 'low', 'close', 'volume'], ['18:59:00', 10.5, 12.0, 10.5, 11.0, 300]) and 'notes' not in said


def test_what_has_no_volume_shows_none_and_a_day_is_a_day():
    said = recent.told([[NOW - 60, 1.1, 1.2, 1.0, 1.15, 0.0, None, 0]], recent.asked(120, 'CASH', '1 min'), NOW, 120)
    assert said['columns'] == ['at', 'open', 'high', 'low', 'close'] and 'volume' not in said['summary'] and 'middle of bid and ask' in said['of']
    days = [dt.datetime(2026, 12, day, tzinfo=dt.timezone.utc).timestamp() for day in (22, 23)]
    said = recent.told([[day, 1.0, 2.0, 1.0, 2.0, 5.0, 1.5, 1] for day in days], recent.asked(20 * 86_400, bar_size='1 day'), NOW, 20 * 86_400)
    assert [row[0] for row in said['rows']] == ['2026-12-22', '2026-12-23'] == [said['from'], said['to']] and said['summary']['high_at'] == '2026-12-22' and 'notes' not in said


def test_trades_say_who_was_in_a_hurry():
    rows = [[NOW - 9, 10.0, 5.0, 'ASX', ''], [NOW - 8, 10.1, 7.0, 'ASX', ''], [NOW - 7, 10.1, 3.0, 'CHIXAU', ''], [NOW - 6, 10.0, 4.0, 'ASX', '']]
    said = recent.told(rows, recent.asked(10, ticks=True), NOW, 10)
    assert said['summary'] | {'high_at': 0, 'low_at': 0} == {'first': 10.0, 'last': 10.0, 'change_pct': 0.0, 'high': 10.1, 'high_at': 0, 'low': 10.0, 'low_at': 0, 'trades': 4, 'volume': 19, 'vwap': 10.052632,
                                                             'volume_while_rising': 10, 'volume_while_falling': 4, 'largest': ['18:59:52', 10.1, 7]}
    assert said['rows'][-1] == ['18:59:54', 10.0, 4, 'ASX']


def test_quotes_and_their_spread():
    said = recent.told([[NOW - 3, 10.0, 10.2, 5.0, 6.0], [NOW - 2, 0.0, 10.2, 0.0, 6.0], [NOW - 1, 10.1, 10.2, 5.0, 6.0]], recent.asked(10, quotes=True), NOW, 10)
    assert (said['summary']['spread_now'], said['summary']['spread_usual'], said['summary']['changes'], said['summary']['first']) == (0.1, 0.2, 3, 10.1)


def test_a_side_that_is_gone_is_not_quoted():
    said = recent.told([[NOW - 3, 100.0, 101.0, 5.0, 6.0], [NOW - 1, 0.0, 100.0, 0.0, 6.0]], recent.asked(10, quotes=True), NOW, 10)
    assert {name: said['summary'][name] for name in ('bid_now', 'ask_now', 'spread_now', 'last', 'spread_usual')} == {'bid_now': None, 'ask_now': 100.0, 'spread_now': None, 'last': 100.5, 'spread_usual': 1.0}
    assert 'there is no bid now' in said['notes'][0]
    assert 'first' not in recent.told([[NOW - 1, 0.0, 100.0, 0.0, 6.0]], recent.asked(10, quotes=True), NOW, 10)['summary']


def test_a_crossed_book_is_no_spread():
    said = recent.told([[NOW - 3, 1.49, 1.5, 5.0, 6.0], [NOW - 1, 1.585, 1.395, 5.0, 6.0]], recent.asked(10, quotes=True), NOW, 10)
    assert {name: said['summary'][name] for name in ('bid_now', 'ask_now', 'spread_now', 'last')} == {'bid_now': 1.585, 'ask_now': 1.395, 'spread_now': None, 'last': 1.495} and 'the book is crossed' in said['notes'][0]


def test_what_is_missing_is_said():
    rows = [[NOW - 900 + number / 10, 10.0, 1.0, '', ''] for number in range(5_000)]
    notes = recent.told(rows, recent.asked(3600, ticks=True), NOW, 3600, whole=False)['notes']
    assert ['the newest is 7 minutes old' in notes[0], 'they reach back 15 minutes only' in notes[1], 'the newest 200 of 5000 are listed' in notes[2]] == [True] * 3


def test_only_the_time_that_was_asked_for_is_told():
    """Thirty seconds are the least that IB gives: a fall before the five that were asked for is none in them."""
    rows = [[NOW - 30 + at, 100.0 if at < 20 else 20.0, 100.0 if at < 20 else 20.0, 20.0, 20.0, 1.0, 20.0, 1] for at in range(30)]
    said = recent.told(rows, recent.asked(5, bar_size='1 secs'), NOW, 5)
    assert len(said['rows']) == 5 and said['summary']['change_pct'] == 0 and said['summary']['volume'] == 5 and 'notes' not in said
    assert recent.told([[NOW - 600, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1]], recent.asked(3600, bar_size='1 hour'), NOW, 3600)['to'] == recent._stamp(NOW)       # the hour is not over
    longer = recent.told([[NOW - 90, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1], [NOW - 30, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1]], recent.asked(60, bar_size='1 min'), NOW, 60)
    assert len(longer['rows']) == 2 and longer['notes'] == ['the first bar began 30 seconds before that time', 'the last bar is not over: it has 30 seconds to go']


@pytest.mark.parametrize('zone', ['America/Vancouver', 'Asia/Tokyo', 'UTC'])
def test_the_days_are_the_same_wherever_the_machine_stands(monkeypatch, zone):
    """Two days asked for at one moment were +11% in Vancouver and none in Tokyo, where one day was an IndexError."""
    monkeypatch.setenv('TZ', zone)
    time.tzset()
    try:
        now, midnight = [dt.datetime(2026, 12, *when, tzinfo=dt.timezone.utc).timestamp() for when in ((23, 16), (22, 0))]
        rows = [[midnight - 86_400, 90.0, 90.0, 90.0, 90.0, 1.0, 90.0, 1], [midnight, 100.0, 100.0, 100.0, 100.0, 1.0, 100.0, 1]]
        two, one = (recent.told(rows, recent.asked(number * 86_400, bar_size='1 day'), now, number * 86_400) for number in (2, 1))
        assert [row[0] for row in two['rows']] == ['2026-12-21', '2026-12-22'] and two['summary']['change_pct'] == 11.111 and [row[0] for row in one['rows']] == ['2026-12-22']
    finally:
        monkeypatch.undo()
        time.tzset()


def test_trades_that_are_all_unreported_have_no_prices_of_the_tape():
    said = recent.told([[NOW - 9, 50.0, 5.0, 'X', recent.ODD], [NOW - 8, 100.0, 7.0, 'X', recent.ODD]], recent.asked(10, ticks=True), NOW, 10)
    assert not {'first', 'last', 'high', 'low', 'change_pct'} & set(said['summary']) and said['summary']['volume'] == 12 and '2 of the trades are unreported' in said['notes'][0]


@pytest.mark.parametrize('of, row', [({'ticks': True}, lambda at: [at, 10.0, 1.0, 'X', '']), ({'bar_size': '5 secs'}, lambda at: [at, 10.0, 10.0, 10.0, 10.0, 1.0, 10.0, 1])])
def test_a_market_that_is_closed_has_its_last_minutes(of, row):
    rows = [row(NOW - 7200 - age) for age in range(600, -1, -5)]
    said = recent.told(rows, recent.asked(60, **of), NOW, 60)
    assert 12 <= len(said['rows']) <= 13 and len(said['notes']) == 1 and said['notes'][0].startswith('nothing came in the last 1 minute: this is the last 1 minute before ') and said['notes'][0].endswith('2 hours ago')


def test_a_halt_is_no_trade():
    """IB marks one with a price and a size of nought: a trade at 100 and then a loss of all of it."""
    def tick(ago, price, size, **marks):
        return SimpleNamespace(time=dt.datetime.fromtimestamp(NOW - ago, dt.timezone.utc), price=price, size=size, exchange='X', tickAttribLast=SimpleNamespace(**{'pastLimit': False, 'unreported': False, **marks}))
    of = recent.asked(60, ticks=True)
    rows = [recent.tick_row(each, of.what) for each in (tick(50, 100.0, 10.0), tick(40, 0.0, 0.0, pastLimit=True), tick(30, 99.0, 5.0), tick(20, 250.0, 3.0, unreported=True))]
    said = recent.told(rows, of, NOW, 60)
    assert {name: said['summary'][name] for name in ('last', 'low', 'high', 'change_pct', 'trades', 'volume', 'volume_while_rising', 'volume_while_falling')} == {
        'last': 99.0, 'low': 99.0, 'high': 100.0, 'change_pct': -1.0, 'trades': 3, 'volume': 18, 'volume_while_rising': 0, 'volume_while_falling': 8}
    assert said['notes'][0] == 'halted or resumed at 18:59:20' and '1 of the trades are unreported' in said['notes'][1] and said['columns'][-1] == 'kind'
    with pytest.raises(ValueError, match='nothing was traded in that time; halted or resumed at 18:59:20'):
        recent.told(rows[1:2], of, NOW, 60)


def test_what_ib_does_not_state_of_every_bar_is_not_told():
    def bar(ago, average, count):
        return SimpleNamespace(date=dt.datetime.fromtimestamp(NOW - ago, dt.timezone.utc), open=100.0, high=100.0, low=100.0, close=100.0, volume=10.0, average=average, barCount=count)
    of = recent.asked(120, bar_size='1 min')
    whole = recent.told([recent.bar_row(bar(120, 100.0, 2)), recent.bar_row(bar(60, 108.0, 3))], of, NOW, 120)
    assert (whole['summary']['vwap'], whole['summary']['trades']) == (104.0, 5)
    said = recent.told([recent.bar_row(bar(120, 100.0, 2)), recent.bar_row(bar(60, -1.0, -1))], of, NOW, 120)
    assert not {'vwap', 'trades'} & set(said['summary']) and said['summary']['volume'] == 20 and said['notes'] == ['IB does not state the average price of every bar: there is no vwap']


# ── the request ──────────────────────────────────────────────────────────────

class _Ib:
    """IB with trades of every half second for an hour; ``pages`` are the requests that it got. ``error``: what it says of each from the ``after``th on."""

    def __init__(self, first=3600.0, error=None, after=0):
        self.now, self.first, self.error, self.after, self.asked, self.handlers = time.time(), first, error, after, [], []
        self.client = SimpleNamespace(_reqIdSeq=7, cancelHistoricalData=None, cancelHistoricalTicks=None)

    @property
    def errorEvent(self):
        return self

    @errorEvent.setter
    def errorEvent(self, _value):
        pass

    def __iadd__(self, handler):
        self.handlers.append(handler)
        return self

    def __isub__(self, handler):
        self.handlers.remove(handler)
        return self

    async def reqHistoricalTicksAsync(self, contract, start, end, number, what, rth, ignore):
        number_, self.client._reqIdSeq = self.client._reqIdSeq, self.client._reqIdSeq + 1
        self.asked.append((round(self.now - end.timestamp()), what))
        for handler in self.handlers:
            handler(number_ + 100, 200, 'of another request')
            if self.error and len(self.asked) > self.after:
                handler(number_, *self.error)
        if self.error and len(self.asked) > self.after:
            return []
        times = [self.now - self.first + step / 2 for step in range(int(self.first * 2) + 1)]
        newest = [at for at in times if int(at) < int(end.timestamp())][-number:]                                   # measured: the second of the end is not in it,
        whole = [at for at in times if newest and int(newest[0]) <= int(at) < int(end.timestamp())]                 # and the first one is whole
        return [SimpleNamespace(time=dt.datetime.fromtimestamp(int(at), dt.timezone.utc), price=at - self.now, size=1.0, exchange='X') for at in whole]


def _asked(ib, seconds, what='TRADES'):
    rx = IBAIORx.__new__(IBAIORx)
    rx.ib = ib
    return asyncio.run(rx.get_recent(Contract(conId=1, symbol='AAA'), seconds, what))


@pytest.mark.parametrize('seconds, pages, whole', [(60, 1, True), (900, 2, True), (3000, 5, False)])
def test_ticks_come_in_pages_and_each_is_there_once(seconds, pages, whole):
    ib = _Ib()
    said = _asked(ib, seconds)
    prices = [row[1] for row in said['rows']]
    assert len(ib.asked) == pages and said['whole'] is whole and prices == sorted(prices) and len(set(prices)) == len(prices)
    assert len(prices) == pytest.approx(min(2 * seconds, 5_000), abs=12) and said['said'] == []


def test_a_refusal_is_raised_in_ibs_words():
    with pytest.raises(RuntimeError, match=r'IB has nothing of it \(error 162\): no data'):
        _asked(_Ib(error=(162, 'no  data')), 60)


def test_a_page_that_is_refused_is_not_the_beginning_of_it_all():
    said = _asked(_Ib(error=(162, 'pacing violation'), after=1), 900)
    assert said['whole'] is False and said['said'] == ['pacing violation (IB 162)'] and 1_000 <= len(said['rows']) <= 1_002


def test_a_market_that_is_closed_is_asked_once_and_nothing_is_nothing():
    ib = _Ib()
    ib.now -= 10_000
    said = _asked(ib, 60)
    assert len(ib.asked) == 1 and said['whole'] is True and 118 <= len(said['rows']) <= 122
    ib.first = -1.0
    nothing = _asked(ib, 60)
    assert (nothing['rows'], nothing['whole'], nothing['said']) == ([], True, []) and abs(nothing['at'] - time.time()) < 5


# ── the command ──────────────────────────────────────────────────────────────

@pytest.mark.parametrize('json_mode', [False, True])
def test_the_command(monkeypatch, capsys, json_mode):
    said, asked = {'symbol': 'AAA', 'exchange': 'ASX', 'currency': 'AUD', **recent.told([[NOW - 60, 1.0, 2.0, 1.0, 2.0, 5.0, 1.5, 1]], recent.asked(120, bar_size='1 min'), NOW + 900, 1020)}, []
    mmr = SimpleNamespace(recent=lambda *more, **how: asked.append((more, how)) or said, check_ib_upstream=lambda *_, **__: None)
    monkeypatch.setattr(cli, '_json_mode', json_mode)
    cli._dispatch(mmr, cli.build_parser().parse_args([*(['--json'] if json_mode else []), 'recent', 'AAA', '--exchange', 'ASX', '--last', '2m', '--bar-size', '1 min']))
    out = capsys.readouterr().out
    assert asked == [(('AAA', 120.0, '1 min', False, False), {'exchange': 'ASX', 'currency': '', 'sec_type': 'STK'})]
    assert (json.loads(out)['data'] == json.loads(json.dumps(said))) if json_mode else ('bars of 1 min' in out and 'note: the newest is' in out)


def test_a_called_llm_may_ask_for_it_and_a_trigger_may_attach_it():
    line = gate.read(['recent', 'AAA', '--last', '10m', '--ticks'])
    assert (line.command, line.action) in gate.READS and line.capability == 'READ'
    triggers.only_reads(['recent', 'AAA', '--last', '10m'])
    assert '--last' in gate.read(['recent', 'AAA', '--last', '0s']).text


@pytest.mark.parametrize('seconds, answer, words', [
    (600, RuntimeError('IB has nothing of it (error 162): HMDS query returned no data: ASML@AEB Trades'), 'no live data for it: then what IB has ends fifteen minutes ago. Ask for a longer time, like --last 1h (IB has'),
    (86_400, RuntimeError('IB has nothing of it (error 162): HMDS query returned no data: ASML@AEB Trades'), 'the market was closed, or nothing was traded. Ask for a longer time (IB has'),
    (600, {'rows': []}, 'no live data for it'), (600, RuntimeError('IB has nothing of it (error 162): No market data permissions for IBIS STK'), 'No market data permissions')])
def test_nothing_in_that_time_says_what_it_can_mean(monkeypatch, seconds, answer, words):
    """ASML in Amsterdam on 2026-12-28: "no data" of the last ten minutes, and an hour of it was there. The account has it fifteen minutes late."""
    from types import SimpleNamespace

    from ib_async import Contract

    from trader.sdk import MMR

    def get_recent(*_asked):
        if isinstance(answer, Exception):
            raise answer
        return answer
    sdk = MMR.__new__(MMR)
    monkeypatch.setattr(MMR, '_rpc', SimpleNamespace(rpc=lambda **_: SimpleNamespace(get_recent=get_recent)))
    sdk._resolve_contract = lambda *_a, **_k: Contract(conId=117589399, symbol='ASML', secType='STK', exchange='AEB', currency='EUR')
    with pytest.raises(type(answer) if 'permissions' in words else ValueError, match=re.escape(words)):
        sdk.recent('ASML', seconds)
