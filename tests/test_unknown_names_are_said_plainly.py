"""A name nothing knows is answered in plain words (found on the paper stack, 2026-12-21).

`mmr snapshot NOPE` printed the data vendor's own error: a JSON document about a
"**symbol** or **figi** parameter". `mmr strategies disable nope` answered
"Strategy not found or error", for an enable and a disable alike. Both now say
what was not found and what to look at; nothing else about either command
changed, and a vendor error that is NOT "unknown symbol" is raised as it came.
"""
import asyncio
from types import SimpleNamespace

import pytest

from trader import sdk as sdk_module
from trader.messaging.strategy_service_api import StrategyServiceApi
from trader.sdk import MMR

VENDOR_404 = ('{"code":404,"message":"**symbol** or **figi** parameter is missing or invalid. Please provide a '
              'valid symbol according to API documentation: https://twelvedata.com/docs#reference-data",'
              '"status":"error"}')


class _Vendor:
    def __init__(self, answer):
        self.answer = answer
        self.asked = []

    def quote(self, symbol):
        self.asked.append(symbol)
        if isinstance(self.answer, BaseException):
            raise self.answer
        return SimpleNamespace(as_json=lambda: self.answer)


def _mmr(answer) -> MMR:
    m = object.__new__(MMR)
    vendor = _Vendor(answer)
    m._twelvedata_rest_client = vendor
    return m, vendor


@pytest.fixture(autouse=True)
def the_vendor_client_is_the_fake(monkeypatch):
    monkeypatch.setattr(MMR, '_twelvedata_client', property(lambda self: self._twelvedata_rest_client))


def test_a_symbol_the_vendor_does_not_know_is_said_as_that():
    m, vendor = _mmr(RuntimeError(VENDOR_404))
    with pytest.raises(ValueError) as said:
        m.snapshot('nope', source='twelvedata')
    words = str(said.value)
    assert "twelvedata does not know the symbol 'NOPE'" in words
    assert '--source ib' in words and 'mmr resolve NOPE' in words
    assert '**' not in words and 'figi' not in words and 'https://' not in words
    assert vendor.asked == ['NOPE']
    assert isinstance(said.value.__cause__, RuntimeError)          # the vendor's own error is kept beside it


@pytest.mark.parametrize('error', [
    RuntimeError('{"code":401,"message":"**apikey** parameter is incorrect","status":"error"}'),
    RuntimeError('{"code":429,"message":"You have run out of API credits for the current minute"}'),
    RuntimeError('{"code":404,"message":"endpoint not found"}'),
    TimeoutError('timed out'),
])
def test_any_other_vendor_error_is_raised_as_it_came(error):
    m, _vendor = _mmr(error)
    with pytest.raises(type(error)) as raised:
        m.snapshot('AAPL', source='twelvedata')
    assert raised.value is error


def test_a_symbol_the_vendor_knows_is_quoted_as_before():
    m, _vendor = _mmr({'symbol': 'AAPL', 'close': '271.5', 'previous_close': '270', 'exchange': 'NASDAQ',
                       'currency': 'USD', 'name': 'Apple Inc'})
    quote = m.snapshot('aapl', source='twelvedata')
    assert (quote['symbol'], quote['last'], quote['close'], quote['source']) == ('AAPL', 271.5, 270.0, 'twelvedata')


def test_the_rule_reads_the_vendors_404_about_a_symbol_and_nothing_else():
    assert sdk_module._vendor_does_not_know_the_symbol(RuntimeError(VENDOR_404))
    assert not sdk_module._vendor_does_not_know_the_symbol(RuntimeError('symbol AAPL: rate limit'))
    assert not sdk_module._vendor_does_not_know_the_symbol(RuntimeError('404'))


# --------------------------------------------------------------------------- a strategy nobody loaded

class _Runtime:
    def __init__(self, names):
        self.names = names

    def get_strategy(self, name):
        return None

    def get_strategies(self):
        return [SimpleNamespace(name=name) for name in self.names]


@pytest.mark.parametrize('act', ['enable_strategy', 'disable_strategy'])
def test_a_strategy_that_is_not_loaded_is_named_with_what_is(act):
    api = StrategyServiceApi(_Runtime(['orb_googl', 'global']))
    answer = asyncio.run(getattr(api, act)('nope'))
    assert not answer.is_success()
    assert answer.error == ("no strategy named 'nope' is loaded in strategy_service (loaded: global, orb_googl); "
                            '`mmr strategies` lists them')


def test_with_nothing_loaded_it_says_so():
    answer = asyncio.run(StrategyServiceApi(_Runtime([])).disable_strategy('nope'))
    assert "no strategy named 'nope' is loaded in strategy_service (no strategy is loaded)" in answer.error
