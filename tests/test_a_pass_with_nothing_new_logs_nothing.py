"""The strategy runtime's 30-second pass writes no DEBUG line about what it already has.

Every pass subscribes every strategy to every instrument again and asks the
trader for each one's catalogue row; both are no-ops when nothing has changed.
The lines about it were 9 of every 10 in debug.log. They are at TRACE now, as
the portfolio marks are; what a pass does that is new, and a symbol that is not
found, are said as before.
"""
import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

from ib_async import Contract

from trader.common.logging_helper import TRACE
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.trading_runtime import Trader

AMD = Contract(conId=4391, symbol='AMD')


def _runtime():
    runtime = object.__new__(StrategyRuntime)
    runtime.strategies = {}
    runtime._published_conids = set()
    runtime.trader_client = MagicMock()
    runtime._ensure_lookback = lambda con_id, strategy: None
    runtime.universe_accessor = SimpleNamespace(get=lambda name: SimpleNamespace(security_definitions=[]))
    return runtime


def _said(caplog, level):
    caplog.clear()
    caplog.set_level(level)
    for name in ('strategy_runtime', 'trading_runtime'):
        caplog.set_level(level, logger=name)
    return lambda: [r.getMessage() for r in caplog.records if 'subscribe' in r.getMessage() or 'resolve_symbol' in r.getMessage()]


def test_a_repeated_subscription_is_silent_and_a_new_one_is_not(caplog):
    runtime = _runtime()
    said = _said(caplog, logging.DEBUG)
    runtime.subscribe('orb', AMD)
    assert len(said()) == 1 and '4391' in said()[0]
    runtime.subscribe('orb', AMD)
    runtime.subscribe('orb', AMD)
    assert len(said()) == 1
    runtime.subscribe('vwap', AMD)                   # another strategy
    runtime._published_conids.clear()                # the trader restarted: it is asked to publish again
    runtime.subscribe('orb', AMD)
    assert len(said()) == 3
    assert runtime.strategies == {4391: ['orb', 'vwap']}
    assert runtime.trader_client.rpc().publish_contract.call_count == 2


def test_the_universe_of_a_pass_is_silent(caplog):
    said = _said(caplog, logging.DEBUG)
    _runtime().subscribe_universe('orb', 'portfolio')
    assert said() == []


def test_the_repeats_are_there_when_trace_is_asked_for(caplog):
    runtime = _runtime()
    runtime.subscribe('orb', AMD)
    said = _said(caplog, TRACE)
    runtime.subscribe('orb', AMD)
    runtime.subscribe_universe('orb', 'portfolio')
    assert len(said()) == 2 and {r.levelno for r in caplog.records} == {TRACE}


def test_a_catalogue_question_is_silent_and_one_without_an_answer_is_not(caplog):
    trader = object.__new__(Trader)
    trader.universe_accessor = SimpleNamespace(
        resolve_symbol=lambda symbol, **_: ['the row'] if symbol == 4391 else [])
    said = _said(caplog, logging.DEBUG)
    assert asyncio.run(trader.resolve_symbol(4391)) == ['the row']
    assert said() == []
    assert asyncio.run(trader.resolve_symbol(5)) == []
    assert [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING] == [
        'conId 5 not found in local universe DB']

    said = _said(caplog, TRACE)
    asyncio.run(trader.resolve_symbol(4391))
    assert len(said()) == 1 and '4391' in said()[0]
