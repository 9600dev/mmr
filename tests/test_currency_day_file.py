"""The day's currency trades outlive the process (trader/data/currency_day_file.py)."""
import asyncio
import json
import logging
import threading

import pytest
from hypothesis import given, strategies as st

from trader.data import currency_day_file as cf
from trader.data.currency_day_file import CurrencyDayFile, as_text, from_text
from trader.trading.currency_day import A_DAY_S, NONE, Day, Entry, Since, Trade, after_break, told_anew

DAY = Day(figure=-652.0, realized=-84.7, offset=-541.2, worth=9.0, base=110.8, awaited=(Trade(-650.0, 990.0),), standing=(Entry(-652.0, 991.0, 650.0),),
          since=Since(-116.0, 90_000.0, 990.0))
AMOUNTS = st.floats(-1e9, 1e9)


def test_the_next_process_knows_it_on_its_own_clock():
    text = as_text('DU1', DAY, now=1_000.0, written=5_000.0)
    day = from_text(text, 'DU1', now=30.0, read=5_060.0)                                     # a minute later, on a clock that was started anew
    assert day.awaited == (Trade(-650.0, -40.0),) and day.standing == (Entry(-652.0, -39.0, 650.0),) and day.since == Since(-116.0, 90_000.0, -40.0)
    assert (day.realized, day.base, day.offset) == (-84.7, 110.8, pytest.approx(-541.2)) and day.broken and day.worth is None and day.level is None


@given(realized=AMOUNTS, base=AMOUNTS, amount=AMOUNTS, at=st.floats(0, 1e6), wait=st.floats(0, 80_000), clock=st.floats(0, 1e6))
def test_nothing_changes_but_the_clock(realized, base, amount, at, wait, clock):
    day = Day(realized=realized, base=base, standing=(Entry(amount, at, abs(amount)),), since=Since(amount, base, at))
    back = from_text(as_text('DU1', day, at + 5.0, 1e9), 'DU1', clock, 1e9 + wait)
    assert (back.realized, back.base, back.standing[0].amount, back.since[:2]) == (realized, base, amount, (amount, base))
    assert back.standing[0].at == back.since.at == pytest.approx(clock - wait - 5.0, abs=1e-3)


@pytest.mark.parametrize('account, read', [('DU2', 5_060.0), ('DU1', 5_000.0 + A_DAY_S), ('DU1', 4_999.0)])
def test_another_account_and_another_day_are_none_of_this_one(account, read):
    assert from_text(as_text('DU1', DAY, 1_000.0, 5_000.0), account, 30.0, read) == NONE


@pytest.mark.parametrize('spoil', [
    lambda said: said.pop('since'), lambda said: said.update(base='110'), lambda said: said.update(base=True), lambda said: said.update(standing=[[1.0]]),
    lambda said: said.update(clock=None), lambda said: said.update(standing=[[1.0, 2.0, 1.7976931348623157e308]])])
def test_a_file_that_is_no_such_file_is_none(tmp_path, caplog, spoil):
    file = CurrencyDayFile(str(tmp_path / 'mmr.duckdb'))
    said = json.loads(as_text('DU1', DAY, 1_000.0, cf.time.time()))
    spoil(said)
    with open(file.path, 'w') as out:
        out.write(json.dumps(said))
    assert file.read('DU1', 30.0) == NONE and 'cannot be read' in caplog.text


def test_no_file_is_no_trade_and_no_word_of_it(tmp_path, caplog):
    assert CurrencyDayFile(str(tmp_path / 'mmr.duckdb')).read('DU1', 30.0) == NONE and not caplog.records


def test_it_is_written_on_a_thread_and_the_newest_state_is_what_stays(tmp_path, monkeypatch):
    file, seen, put = CurrencyDayFile(str(tmp_path / 'mmr.duckdb')), [], cf.os.replace
    monkeypatch.setattr(cf.os, 'replace', lambda *paths: (seen.append(threading.current_thread() is threading.main_thread()), put(*paths)))

    async def a_minute():
        for amount in range(50):
            file.keep('DU1', DAY._replace(standing=(Entry(-600.0 - amount, 991.0, 650.0),)), 1_000.0 + amount)
            if amount % 10 == 0:
                await asyncio.sleep(0.002)
    asyncio.run(a_minute())
    assert file.read('DU1', 2_000.0).standing[0].amount == -649.0 and not file.writing and 0 < len(seen) < 50 and not any(seen)


def test_one_writes_at_a_time(tmp_path, monkeypatch):
    file, handed = CurrencyDayFile(str(tmp_path / 'mmr.duckdb')), []
    monkeypatch.setattr(file, '_write', lambda: handed.append(file.waiting))
    for amount in range(3):
        file.keep('DU1', DAY._replace(standing=(Entry(-600.0 - amount, 991.0, 650.0),)), 1_000.0)
    assert len(handed) == 1 and file.writing and '-602.0' in str(file.waiting)              # the one that writes takes the newest along


def test_only_what_is_new_is_written(tmp_path):
    file = CurrencyDayFile(str(tmp_path / 'mmr.duckdb'))
    file.keep('DU1', Day(5.0, 0.0, 5.0, 9.0, base=5.0), 1_000.0)
    assert not (tmp_path / 'mmr.duckdb.currency_day.json').exists()                          # no currency trade: nothing to be known
    file.keep('DU1', DAY, 1_000.0)
    first = file.path and open(file.path).read()
    file.keep('DU1', DAY._replace(figure=-650.0, worth=3.0, base=110.9), 1_001.0)
    assert open(file.path).read() == first
    file.keep('DU1', DAY._replace(standing=()), 1_002.0)
    assert file.read('DU1', 1_003.0).standing == () and file.read('DU1', 1_003.0).since is not None


@pytest.mark.parametrize('other, new', [
    ({'figure': 1.0, 'worth': 1.0, 'offset': 1.0}, False), ({'realized': -90.0}, False), ({'realized': 0.0}, True), ({'realized': None}, True), ({'base': 111.2}, False), ({'base': 111.4}, True),
    ({'standing': (Entry(-652.4, 991.0, 650.0),)}, False), ({'standing': (Entry(-652.6, 991.0, 650.0),)}, True), ({'awaited': ()}, True), ({'since': None}, True), ({'base': None}, True)])
def test_what_is_new(other, new):
    assert told_anew(DAY, DAY._replace(**other)) is new
    assert told_anew(DAY._replace(**other), DAY) is new or not DAY._replace(**other).standing
    assert told_anew(NONE, DAY) and not told_anew(DAY, NONE) and not told_anew(DAY, after_break(NONE))


def test_a_disk_that_refuses_is_said_once_and_asked_again(tmp_path, caplog):
    file = CurrencyDayFile(str(tmp_path / 'later' / 'mmr.duckdb'))
    file.keep('DU1', DAY, 1_000.0)
    file.keep('DU1', DAY, 1_001.0)
    assert [line.levelno for line in caplog.records] == [logging.WARNING] and not file.writing
    (tmp_path / 'later').mkdir()
    file.keep('DU1', DAY, 1_002.0)
    assert file.read('DU1', 1_003.0).standing == (Entry(-652.0, pytest.approx(992.0, abs=0.5), 650.0),)
