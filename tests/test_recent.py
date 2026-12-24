"""``mmr recent``: the last minutes of an instrument from IB, as bars or as every tick (trader/data/recent.py, IBAIORx.get_recent).

An LLM bought a share on a snapshot: it had asked for the bars of the last hour, and `mmr data query` has only what was stored.
"""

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
    (600, {'ticks': True}, ('TRADES', '', '')), (600, {'quotes': True}, ('BID_ASK', '', '')), (600, {'ticks': True, 'sec_type': 'CASH'}, ('MIDPOINT', '', ''))])
def test_what_is_asked_of_ib(seconds, more, asks):
    asked = recent.asked(seconds, **more)
    assert asked == asks and (not asked.bar_size or more.get('bar_size') or seconds / dict((name, size) for name, size, _ in recent.SIZES)[asked.bar_size] <= recent.ROWS)


@pytest.mark.parametrize('seconds, more, says', [(0, {}, 'from 1s to 30d'), (31 * 86_400, {}, 'from 1s to 30d'), (600, {'bar_size': '7 mins'}, 'is no bar here; there are: 1 secs'), (86_400, {'bar_size': '1 secs'}, 'for 30 minutes at most'),
                                                (600, {'bar_size': '1 min', 'ticks': True}, 'state one')])
def test_what_ib_does_not_have_is_refused(seconds, more, says):
    with pytest.raises(ValueError, match=says):
        recent.asked(seconds, **more)


# ── what it comes to ─────────────────────────────────────────────────────────

def test_bars_in_a_summary_and_rows():
    rows = [[NOW - 120, 10.0, 11.0, 9.5, 10.5, 100.0, 10.2, 7], [NOW - 60, 10.5, 12.0, 10.5, 11.0, 300.0, 11.0, 9]]
    said = recent.told(rows, recent.asked(120, bar_size='1 min'), NOW, NOW - 120)
    assert said['summary'] == {'first': 10.0, 'last': 11.0, 'change_pct': 10.0, 'high': 12.0, 'high_at': '18:59:00', 'low': 9.5, 'low_at': '18:58:00', 'volume': 400, 'vwap': 10.8, 'trades': 16}
    assert (said['of'], said['columns'], said['rows'][1]) == ('bars of 1 min', ['at', 'open', 'high', 'low', 'close', 'volume'], ['18:59:00', 10.5, 12.0, 10.5, 11.0, 300]) and 'notes' not in said


def test_what_has_no_volume_shows_none_and_a_day_is_a_day():
    said = recent.told([[NOW - 60, 1.1, 1.2, 1.0, 1.15, 0.0, None, 0]], recent.asked(120, 'CASH', '1 min'), NOW, NOW - 120)
    assert said['columns'] == ['at', 'open', 'high', 'low', 'close'] and 'volume' not in said['summary'] and 'middle of bid and ask' in said['of']
    days = [dt.datetime(2026, 12, day, tzinfo=dt.timezone.utc).timestamp() for day in (22, 23)]
    said = recent.told([[day, 1.0, 2.0, 1.0, 2.0, 5.0, 1.5, 1] for day in days], recent.asked(20 * 86_400, bar_size='1 day'), NOW, 0)
    assert [row[0] for row in said['rows']] == ['2026-12-22', '2026-12-23']


def test_trades_say_who_was_in_a_hurry():
    rows = [[NOW - 9, 10.0, 5.0, 'ASX'], [NOW - 8, 10.1, 7.0, 'ASX'], [NOW - 7, 10.1, 3.0, 'CHIXAU'], [NOW - 6, 10.0, 4.0, 'ASX']]
    said = recent.told(rows, recent.asked(10, ticks=True), NOW, NOW - 10)
    assert said['summary'] | {'high_at': 0, 'low_at': 0} == {'first': 10.0, 'last': 10.0, 'change_pct': 0.0, 'high': 10.1, 'high_at': 0, 'low': 10.0, 'low_at': 0, 'trades': 4, 'volume': 19, 'vwap': 10.052632,
                                                             'volume_while_rising': 10, 'volume_while_falling': 4, 'largest': ['18:59:52', 10.1, 7]}
    assert said['rows'][-1] == ['18:59:54', 10.0, 4, 'ASX']


def test_quotes_and_their_spread():
    said = recent.told([[NOW - 3, 10.0, 10.2, 5.0, 6.0], [NOW - 2, 0.0, 10.2, 0.0, 6.0], [NOW - 1, 10.1, 10.2, 5.0, 6.0]], recent.asked(10, quotes=True), NOW, NOW - 10)
    assert (said['summary']['spread_now'], said['summary']['spread_usual'], said['summary']['changes'], said['summary']['first']) == (0.1, 0.2, 3, 10.1)


def test_what_is_missing_is_said():
    rows = [[NOW - 900 + number / 10, 10.0, 1.0, ''] for number in range(5_000)]
    notes = recent.told(rows, recent.asked(3600, ticks=True), NOW, NOW - 3600, whole=False)['notes']
    assert ['they reach back 15 minutes only' in notes[0], 'the newest 200 of 5000 are listed' in notes[1], 'the newest is 7 minutes old' in notes[2]] == [True] * 3


# ── the request ──────────────────────────────────────────────────────────────

class _Ib:
    """IB with trades of every half second for an hour; ``pages`` are the requests that it got."""

    def __init__(self, first=3600.0, error=None):
        self.now, self.first, self.error, self.asked, self.handlers = time.time(), first, error, [], []
        self.client = SimpleNamespace(_reqIdSeq=7)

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
            if self.error:
                handler(number_, *self.error)
        if self.error:
            return []
        times = [self.now - self.first + step / 2 for step in range(int(self.first * 2) + 1)]
        newest = [at for at in times if int(at) <= int(end.timestamp())][-number:]
        whole = [at for at in times if newest and int(newest[0]) <= int(at) <= int(end.timestamp())]                # the first second is whole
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
    assert len(ib.asked) == pages and said['whole'] is whole and prices == sorted(prices) and len(set(prices)) == len(prices) and ib.handlers == []
    assert len(prices) == pytest.approx(min(2 * seconds, 5_000), abs=12) and said['said'] == []


def test_a_refusal_is_raised_in_ibs_words():
    with pytest.raises(RuntimeError, match=r'IB has nothing of it \(error 162\): no data'):
        _asked(_Ib(error=(162, 'no  data')), 60)


def test_a_market_that_was_closed_all_that_time_has_nothing():
    ib = _Ib()
    ib.now -= 10_000
    assert _asked(ib, 60) == {'rows': [], 'whole': True, 'said': []}


# ── the command ──────────────────────────────────────────────────────────────

@pytest.mark.parametrize('json_mode', [False, True])
def test_the_command(monkeypatch, capsys, json_mode):
    said, asked = {'symbol': 'AAA', 'exchange': 'ASX', 'currency': 'AUD', **recent.told([[NOW - 60, 1.0, 2.0, 1.0, 2.0, 5.0, 1.5, 1]], recent.asked(120, bar_size='1 min'), NOW + 900, NOW - 120)}, []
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
