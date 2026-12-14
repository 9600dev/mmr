"""The two vendor programs, RUN (BUG-78).

tests/test_helper_vendor_programs.py and the spec hold the TEXT of the program a
vendor helper builds. This file starts it. The path is the real one end to end -
``_massive_daily_closes`` / ``_twelvedata_last_close`` -> ``_run_sdk_script`` ->
``_invoke`` -> ``subprocess.run`` -> ``python -c <program>`` in a child process -
with two things replaced so that nothing leaves this machine:

* the command prefix: where a helper says ``uv run --project <repo>`` (or ``docker
  exec``), a prefix that lands in THIS interpreter and runs nothing but ``python
  -c``;
* the vendor packages: stand-ins for ``massive`` and ``twelvedata``, first on the
  child's import path, which write down what they were asked for and answer.

So what is asserted is what the vendor would have been asked: exactly the symbol,
the look-back and the limit that were passed - for the values people pass (a
number, text that is a number, a symbol with a blank or a dot in it), and for the
strings that were code until fix unit U17. Each of those carries a statement that
writes a marker file; before the repair the child wrote it while the helper
returned an ordinary answer (the reproduction of BUG-78). Now the string is a
ticker - the stand-in is asked for it, verbatim - and no marker is written.

No docker, no ``mmr`` command, no service, no network: the child imports ``os``,
``json``, ``datetime`` and the stand-ins. (This module does not use the
agent-surface harness, whose tests may not start a process at all.)
"""
from __future__ import annotations

import asyncio
import datetime as dt
import importlib.util
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

HELPERS = Path(__file__).resolve().parents[1] / 'skills' / 'mmr-skill' / 'scripts' / 'mmr_helpers.py'

# `<this interpreter> -c <trampoline> python -c <program>`: drops the word `python`
# and becomes `<this interpreter> -c <program>`. Anything that is not `python -c
# ...` is refused - a helper that reached for the CLI here would start nothing.
#
# The place a program lands has the vendors' keys of its own, as the container
# has: a helper decides WHICH vendor to ask by the keys in the session, and the
# program runs with the keys that are there where it runs. (Until fix unit D81
# the helper module kept a copy of the environment from its import and handed
# that to every child; the fixture below replaced the copy, keys included. A
# child now gets the session's environment as it is at the call, so everything
# else the child needs is set there.)
_LANDS_IN_THIS_INTERPRETER = (
    "import os, sys\n"
    "if sys.argv[1:3] != ['python', '-c'] or len(sys.argv) != 4:\n"
    "    sys.exit('only `python -c <program>` runs here: ' + repr(sys.argv[1:3]))\n"
    "os.environ.update(MASSIVE_API_KEY='not-a-key', TWELVEDATA_API_KEY='not-a-key')\n"
    "os.execv(sys.executable, [sys.executable, '-c', sys.argv[3]])\n"
)

_MASSIVE_STAND_IN = '''
import json, os


class _Bar:
    def __init__(self, close):
        self.close = close


class RESTClient:
    def __init__(self, api_key=None):
        self.api_key = api_key

    def list_aggs(self, *args, **kwargs):
        with open(os.environ['VENDOR_WAS_ASKED'], 'a') as asked:
            asked.write(json.dumps({'vendor': 'massive', 'args': list(args), 'kwargs': kwargs,
                                    'kinds': [type(arg).__name__ for arg in args]
                                             + [type(value).__name__ for value in kwargs.values()]}) + '\\n')
        return [_Bar(close) for close in (100.0, 101.5, 99.25, 102.75, 104.0, 103.5)]
'''

_TWELVEDATA_STAND_IN = '''
import json, os


class _Quote:
    def as_json(self):
        return {'previous_close': '41.62', 'close': '41.9'}


class TDClient:
    def __init__(self, apikey=None):
        self.apikey = apikey

    def quote(self, **kwargs):
        with open(os.environ['VENDOR_WAS_ASKED'], 'a') as asked:
            asked.write(json.dumps({'vendor': 'twelvedata', 'kwargs': kwargs,
                                    'kinds': [type(value).__name__ for value in kwargs.values()]}) + '\\n')
        return _Quote()
'''

CLOSES = [100.0, 101.5, 99.25, 102.75, 104.0, 103.5]


@pytest.fixture
def vendors(tmp_path, monkeypatch):
    """The helper module with its commands landing in this interpreter and the two
    vendors replaced by stand-ins. ``asked()`` is what the stand-ins were asked,
    oldest first; ``marker`` is a file no test creates."""
    spec = importlib.util.spec_from_file_location('mmr_helpers_run_for_real', HELPERS)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module._exec_mode_cache = 'host'
    module._exec_mode_host_fallback_at = None
    stand_ins = tmp_path / 'vendors'
    for name, source in (('massive', _MASSIVE_STAND_IN), ('twelvedata', _TWELVEDATA_STAND_IN)):
        (stand_ins / name).mkdir(parents=True)
        (stand_ins / name / '__init__.py').write_text(source)
    record = tmp_path / 'asked.jsonl'
    monkeypatch.setattr(module, '_py_prefix', lambda: [sys.executable, '-c', _LANDS_IN_THIS_INTERPRETER])
    for name in ('POLYGON_API_KEY', 'PYTHONSTARTUP'):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv('PYTHONPATH', str(stand_ins))
    monkeypatch.setenv('VENDOR_WAS_ASKED', str(record))

    def asked() -> list:
        return [json.loads(line) for line in record.read_text().splitlines()] if record.exists() else []

    return SimpleNamespace(helpers=module, asked=asked, marker=tmp_path / 'the-symbol-ran')


def _span(asked: dict) -> int:
    """The number of days between the start and the end the vendor was asked for."""
    start, end = asked['args'][3], asked['args'][4]
    return (dt.date.fromisoformat(end) - dt.date.fromisoformat(start)).days


# --------------------------------------------------------------------------- the values people pass

@pytest.mark.parametrize('symbol,days,limit', [
    ('BHP', 90, 250), ('BHP', 10, 5), ('GOOGL', '90', '250'), ('BRK B', 30, 250), ('BRK.B', 45.5, 100),
    ('0700', ' 60 ', 250), (700, 365, 5000), (' BHP ', 30, 250), ('BHP', -5, 250),
], ids=['the defaults', 'the one-bar call', 'numbers as text', 'a blank in the symbol', 'a fractional look-back',
        'blanks around the number', 'a symbol that is a number', 'blanks around the symbol',
        'a look-back that points forward'])
def test_massive_is_asked_for_the_symbol_the_look_back_and_the_limit_that_were_passed(vendors, symbol, days, limit):
    """What worked before works now, and means the same: the ticker as text, a
    look-back of that many days back from today, the limit as a whole number.
    The program takes nothing away on the way: the blanks around a symbol and
    the sign of a look-back reach the vendor as they were given, as they did
    when the values were pasted."""
    answer = asyncio.run(vendors.helpers._massive_daily_closes(symbol, days=days, limit=limit))
    assert answer == (CLOSES, 'massive')
    (asked,) = vendors.asked()
    assert asked['args'][:3] == [str(symbol), 1, 'day'] and asked['kwargs'] == {'limit': int(limit)}
    assert asked['kinds'] == ['str', 'int', 'str', 'str', 'str', 'int']
    assert _span(asked) == int(float(days))
    assert asked['args'][4] in (dt.date.today().isoformat(), (dt.date.today() - dt.timedelta(days=1)).isoformat())


@pytest.mark.parametrize('symbol', ['BHP', 'BRK B', 'BRK.B', '0700', 700, 'EUR/USD', ' BHP '])
def test_twelvedata_is_asked_for_the_symbol_that_was_passed(vendors, symbol):
    assert asyncio.run(vendors.helpers._twelvedata_last_close(symbol)) == 41.62
    assert vendors.asked() == [{'vendor': 'twelvedata', 'kwargs': {'symbol': str(symbol)}, 'kinds': ['str']}]


# --------------------------------------------------------------------------- the strings that were code

def _writes_the_marker(marker) -> str:
    return f"open({str(marker)!r}, 'w').write('ran')"


# Each closes what the old source had open around the value, carries a statement,
# and opens it again so that the program stays valid: the forms the two programs
# could be broken out of, and a few that never worked, for good measure.
SYMBOLS_THAT_WERE_CODE = {
    'out of the massive call': lambda run: (
        f"X', 1, 'day', '2020-01-01', '2020-01-02')); {run}; aggs = list(client.list_aggs('X"),
    'out of the twelvedata call': lambda run: f"X').as_json(); {run}; q = c.quote(symbol='X",
    'a statement on a line of its own': lambda run: f"X'\n{run}\n'",
    'a statement after the value': lambda run: f"X'; {run}; '",
    'out of a double-quoted literal': lambda run: f'X"; {run}; "',
    'out of a triple-quoted literal': lambda run: f"X'''; {run}; '''",
    'a backslash that eats the closing quote': lambda run: f"X\\', {run}) #",
    'an expression in the value': lambda run: f"' + str({run}) + '",
}


@pytest.mark.parametrize('form', SYMBOLS_THAT_WERE_CODE)
def test_a_symbol_that_carried_a_statement_is_a_ticker_massive_does_not_know(vendors, form):
    """The reproduction of BUG-78, the other way round: the statement does not run,
    the vendor is asked for the whole string as a ticker, and the caller gets the
    vendor's answer for it."""
    symbol = SYMBOLS_THAT_WERE_CODE[form](_writes_the_marker(vendors.marker))
    answer = asyncio.run(vendors.helpers._massive_daily_closes(symbol, days=5))
    assert not vendors.marker.exists(), 'the "symbol" ran as Python'
    (asked,) = vendors.asked()
    assert asked['args'][:3] == [symbol, 1, 'day'] and asked['kwargs'] == {'limit': 250}
    assert answer == (CLOSES, 'massive')


@pytest.mark.parametrize('form', SYMBOLS_THAT_WERE_CODE)
def test_a_symbol_that_carried_a_statement_is_a_ticker_twelvedata_does_not_know(vendors, form):
    symbol = SYMBOLS_THAT_WERE_CODE[form](_writes_the_marker(vendors.marker))
    answer = asyncio.run(vendors.helpers._twelvedata_last_close(symbol))
    assert not vendors.marker.exists(), 'the "symbol" ran as Python'
    assert vendors.asked() == [{'vendor': 'twelvedata', 'kwargs': {'symbol': symbol}, 'kinds': ['str']}]
    assert answer == 41.62


NUMBERS_THAT_WERE_CODE = {
    'a statement in the look-back': lambda run: f"1); {run}; (1",
    'a call in the look-back': lambda run: f"({run}, 90)[1]",
    'a statement on a line of its own': lambda run: f"90\n{run}\n",
}


@pytest.mark.parametrize('argument', ['days', 'limit'])
@pytest.mark.parametrize('form', NUMBERS_THAT_WERE_CODE)
def test_a_look_back_or_a_limit_that_carried_a_statement_does_not_run(vendors, form, argument):
    """The same defect through the other two arguments. Text that is not a number
    fails INSIDE the program, as it always did - the vendor is not asked and the
    caller is told there is no data - but it is no longer Python on the way."""
    value = NUMBERS_THAT_WERE_CODE[form](_writes_the_marker(vendors.marker))
    answer = asyncio.run(vendors.helpers._massive_daily_closes('BHP', **{'days': 90, 'limit': 250, argument: value}))
    assert not vendors.marker.exists(), f'the "{argument}" ran as Python'
    assert vendors.asked() == []
    assert answer == ([], 'massive (parse failed)')


@pytest.mark.parametrize('argument', ['days', 'limit'])
@pytest.mark.parametrize('value', ['abc', '', None, 'ninety', '90 days', '30+60', '0x10', 'nan', 'inf', '1e999'])
def test_what_is_not_a_number_is_no_data_and_the_vendor_is_not_asked(vendors, value, argument):
    answer = asyncio.run(vendors.helpers._massive_daily_closes('BHP', **{'days': 90, 'limit': 250, argument: value}))
    assert answer == ([], 'massive (parse failed)') and vendors.asked() == []


@pytest.mark.parametrize('limit', [250.0, '250.0', '2.5e2', '250 5'])
def test_a_limit_that_is_not_a_whole_number_is_no_data_and_the_vendor_is_not_asked(vendors, limit):
    """The limit is a count. Text that is a whole number is one ('250', ' 250 '); a
    number with a decimal point is not - `int()` does not take '250.0' - and it
    is not rounded into one. (Pasted into the source, 250.0 reached the vendor
    as a float.)"""
    answer = asyncio.run(vendors.helpers._massive_daily_closes('BHP', days=90, limit=limit))
    assert answer == ([], 'massive (parse failed)') and vendors.asked() == []


@pytest.mark.parametrize('argument', ['days', 'limit'])
@pytest.mark.parametrize('value', ['[90]', [90], '[100.0, 101.5, 99.25, 102.75, 104.0, 103.5]', '90 [1, 2, 3]', '[]'])
def test_a_list_of_numbers_given_for_a_number_does_not_come_back_as_the_closes(vendors, value, argument):
    """The helper takes the first list of numbers in the program's output - its error
    output included - for the closes. Python's own "could not convert string to
    float: '[90]'" would hand the caller's text back as a close of 90.0 (and six
    numbers as a history to estimate from): the program ends in a word of its own
    instead, and the answer is "no data", as it was when the text was pasted."""
    answer = asyncio.run(vendors.helpers._massive_daily_closes('BHP', **{'days': 90, 'limit': 250, argument: value}))
    assert answer == ([], 'massive (parse failed)') and vendors.asked() == []


# --------------------------------------------------------------------------- through the public helper

async def _no_local_bars(*args, timeout=30):
    """The CLI's answer to `data query` / `options chain` when the local store has
    nothing: the helper then turns to the vendors. (The CLI itself is not started.)"""
    return {'data': []}


def _only(monkeypatch, *keys):
    """The vendor keys the HELPER sees (it asks a vendor for a last close only when
    that vendor's key is in its own environment)."""
    for name in ('MASSIVE_API_KEY', 'POLYGON_API_KEY', 'TWELVEDATA_API_KEY'):
        monkeypatch.delenv(name, raising=False)
    for name in keys:
        monkeypatch.setenv(name, 'not-a-key')


def test_implied_move_asks_massive_for_the_last_close_and_the_history_and_answers(vendors, monkeypatch):
    """``MMRHelpers.implied_move`` end to end with the programs really run: a last
    close (ten days, five bars), then the history for the look-back - given as
    text - and an estimate from it."""
    monkeypatch.setattr(vendors.helpers, '_run_cli_json', _no_local_bars)
    _only(monkeypatch, 'MASSIVE_API_KEY', 'TWELVEDATA_API_KEY')
    result = asyncio.run(vendors.helpers.MMRHelpers.implied_move('BRK B', dte=2, history_days='120'))
    assert [(a['vendor'], a['args'][0], a['kwargs'], _span(a)) for a in vendors.asked()] == [
        ('massive', 'BRK B', {'limit': 5}, 10), ('massive', 'BRK B', {'limit': 250}, 120)]
    assert result['method'] == 'realized_vol' and result['source_rows'] == len(CLOSES) and result['spot'] == CLOSES[-1]
    assert result.get('error') is None


def test_implied_move_asks_twelvedata_for_the_last_close_when_only_its_key_is_set(vendors, monkeypatch):
    """The other vendor's program on the public route."""
    monkeypatch.setattr(vendors.helpers, '_run_cli_json', _no_local_bars)
    _only(monkeypatch, 'TWELVEDATA_API_KEY')
    result = asyncio.run(vendors.helpers.MMRHelpers.implied_move('BRK B', dte=2, history_days=120))
    first, second = vendors.asked()
    assert first == {'vendor': 'twelvedata', 'kwargs': {'symbol': 'BRK B'}, 'kinds': ['str']}
    assert (second['vendor'], second['args'][0], second['kwargs'], _span(second)) == (
        'massive', 'BRK B', {'limit': 250}, 120)
    assert result['method'] == 'realized_vol' and result.get('error') is None


def test_implied_move_with_a_symbol_and_a_look_back_that_were_code_runs_neither(vendors, monkeypatch):
    """The public route of the reproduction: the symbol from text, three programs."""
    monkeypatch.setattr(vendors.helpers, '_run_cli_json', _no_local_bars)
    _only(monkeypatch, 'MASSIVE_API_KEY', 'TWELVEDATA_API_KEY')
    run = _writes_the_marker(vendors.marker)
    symbol, look_back = f"X'); {run}; ('", f"1); {run}; (1"
    result = asyncio.run(vendors.helpers.MMRHelpers.implied_move(symbol, dte=2, history_days=look_back))
    assert not vendors.marker.exists(), 'something a caller passed ran as Python'
    # the last close came from Massive (asked for the string as a ticker); the
    # history program stopped at the look-back, so that vendor call never happened
    assert [(a['vendor'], a['args'][0]) for a in vendors.asked()] == [('massive', symbol)]
    assert result['method'] is None and 'Insufficient history' in result['error']
