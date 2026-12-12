"""What exits a holding while an entry of strategy_runtime.yaml holds a conId that is not an integer.

BUG-22 is NOT fixed. A quoted conId (``'4391'``) is asked of the resolver as a
TICKER and the strategy is subscribed to the listing that answers. That is
pinned as ``xfail(strict)`` - tests/invariants/test_tick_routing.py,
tests/test_runtime_executor_composition.py, tests/test_runtime_conid_identity.py
- and it is the owner's decision, because of what THIS file states.

The wrong subscription is not only how a strategy comes to watch an instrument
it never declared. Today it is also what ASKS THE TRADER FOR THAT LISTING'S
FEED - in the service's startup, and again in every reconcile pass after the
trader restarted - and what BACKFILLS ITS HISTORY. A holding's time exit is
evaluated on the bars of its instrument: it goes out only while that feed
ticks, and ``max_hold_bars`` counts the bars that are reported from its frame
- each once, and none that is older than the newest bar already counted.

Three shapes of a repair were tried in the 2026-12 remediation (unit U11): the
first two were committed and reverted, the third was measured and never
committed. Each was run against the tree without it - the same probe file
inside each tree, a real ``StrategyRuntime`` and a real ``AutoExecutor`` - and
in each an exit went out later, or not at all, in a state the repair's brief
did not name:

1. REFUSING THE ENTRY in the loader, so that nothing is loaded under the
   strategy's name. A holding whose exit policy was not recorded with it -
   adopted with ``mmr strategies adopt``, or attributed before 2026-09-13 -
   takes its bar interval and its session from the strategy LOADED under its
   name. After a restart of either service it had no managed context, no exit
   feed and no time exit: SELL BHP 7 without the refusal, no order and 7 still
   held with it. ``TestTheLoaderLoadsSuchAnEntry``.

2. USING A RESOLVER'S ROW ONLY WHEN ITS conId IS THE ONE ASKED, at the three
   places that resolve a configured conId. What changed an exit were two of
   them, the service's startup and the history backfill. A holding ON the
   listing that answers the quoted number (opened by the defect) then got its
   feed from the first reconcile pass - 30 s after the startup backfill
   returns - instead of from the startup, and the bars that formed while the
   service was down were not backfilled for it. Its SELL went out later by
   120 s / 300 s (max_hold_bars, a backfill of 90 s / 300 s) and by 60 s /
   240 s (close_by_time), and not at all when an entry the loader refuses was
   added to the file ten seconds after the start (every reload then returns
   before the feed of a managed holding is asked for) - where the trader had
   restarted as well; a trader that is still publishing the listing does not
   have to be asked, and there these three are nil (measured).

   When fifteen bars had formed while the service was down the SELL went out
   later by 590 or 600 s (ten bars to hold) and by 900 s (twenty) - IN A
   START IN WHICH THE STORED BARS OF THE DOWNTIME ARE IN A FRAME OF THE
   LISTING BEFORE A LIVE BAR OF IT IS REPORTED, which the harness arranges by
   not ticking until the startup backfill has returned (590 or 600: without
   the comparison the exit then goes out on the listing's first tick after
   the start or on its second, by the order of a thread race). That is one
   schedule of a start, not what a start is. Once a live bar of the listing
   has been reported first, the bars of the downtime are never counted, with
   the comparison or without it: measured with the listing ticking through a
   minute boundary while the service started and the trader still publishing
   it, second 480 either way. 'The bars of a downtime, and when they count'
   below has the rule, and the tests of the other schedules.
   ``TestAfterAStartOfTheService``.

3. THE SAME COMPARISON IN THE RECONCILE PASS ONLY. After a restart of the
   TRADER the strategy's wrong subscription is what asks for the listing's
   feed again. A holding of ANOTHER strategy on that listing which has no
   managed context of its own - adopted, and its strategy retired in this
   process - is time-exited through the retired deployment only while the
   listing ticks: SELL RIO 5 without the comparison, no order and 5 still held
   with it. ``TestAfterARestartOfTheTrader``.

Every test below that carries no xfail marker PASSES on the code as it is:
each states an exit that goes out today, and when - ON THE SCHEDULE ITS
HARNESS MAKES, which is stated wherever the second depends on it. None of
them endorses the subscription that serves it. They are what a repair of
BUG-22 has to leave alone, or what the owner has to be asked about before it
lands. Each test, or case of one, that is not labelled a control fails on the
shape of the repair its part is named for.

Real ``StrategyRuntime`` and real ``AutoExecutor`` throughout; the trader
service is a stand-in that answers ``resolve_symbol`` through the real
``UniverseAccessor`` and under which AN INSTRUMENT TICKS ONLY ONCE IT WAS ASKED
TO PUBLISH IT. Two harnesses:

* the stack of tests/test_runtime_authority_machine.py (parts 1 and 3): a
  service process is a new runtime and one reconcile pass, the strategy's code
  is a stand-in;
* a real start (parts 1 and 2): the real constructor, ``connect()`` and
  ``run()``, and then what the running service does ON ITS OWN SCHEDULE - a
  management pass every step, the first reconcile pass thirty seconds after
  the startup backfill returns and one every thirty seconds after that. The
  startup backfill either takes a stated number of seconds, or is the real
  ``get_historical_data`` over the real history store with an IB link that
  answers the bars that formed while the service was down. A harness that
  runs a reconcile pass before the first tick cannot see shape 2 at all.
  Two things in such a start the runtime does not decide; there the harness
  does, and says so. One is a thread race - whether the stored bars of an
  instrument are in the frame of the tick that asks for them or only of a
  later one: each test that depends on it names the order it pins ('The
  history read and the tick' below). The other is whether an instrument
  ticks while the service is still starting: with a real backfill nothing
  ticks until it has returned, unless a test says when ('The bars of a
  downtime, and when they count').
"""
import asyncio
import concurrent.futures
import dataclasses
import datetime as dt
import os
import queue
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pandas as pd
import pytest
import yaml
from ib_async import Contract

import test_runtime_authority_machine as machine
import trader.strategy.strategy_runtime as runtime_module
from review.test_review_market_data_contract import _ticker
from review.test_review_strategy_contract import _write_strategy
from test_intent_support import inline_worker
from test_runtime_authority_machine import (  # noqa: F401  (_environment: the stack's autouse fixture)
    BASE, ELSEWHERE, Stack, _EXECUTOR_NOW, _armed_and_running, _environment)
from test_runtime_executor_composition import (  # noqa: F401  (service: a fixture)
    BAR, _NoHistory, _NoTicks, _buy, _row, _wire_broker, service)
from trader.data.data_access import SecurityDefinition
from trader.data.universe import Universe, UniverseAccessor
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor, BarWork, SignalWork
from trader.strategy.execution_queue import ManagementWork
from trader.trading.strategy import Signal, StrategyState

LISTED = dict(machine.LISTINGS)                          # 1111 WDS, 2222 BHP, 3333 CSL: what the strategy declares
HELD = 2222                                              # BHP
QUOTED = '4391'                                          # a conId as an operator's hand wrote it: in quotes
NUMERIC = ELSEWHERE                                      # conId 4444, whose TICKER is 4391 (RIO at the broker)

# An entry's conids that are not all integers. Each LOADS, and what it is
# subscribed to differs from shape to shape; what must not differ is that a
# holding of the strategy is exited.
NOT_ALL_INTEGERS = {
    'a quoted conId beside the integers': [1111, 2222, 3333, QUOTED],
    'every conId quoted': ['1111', '2222', '3333'],
    'a float beside the integers': [1111, 2222.0, 3333],
    'a boolean beside the integers': [1111, 2222, 3333, True],
    'conids false': False,
}
EVERY_SHAPE = {'control: the integers': [1111, 2222, 3333], **NOT_ALL_INTEGERS}
QUOTED_BESIDE_THE_INTEGERS = NOT_ALL_INTEGERS['a quoted conId beside the integers']


def _definition(**values):
    blank = {'str': '', 'int': 0, 'float': 0.0, 'bool': False}
    fields = {}
    for field in dataclasses.fields(SecurityDefinition):
        kind = field.type if isinstance(field.type, str) else field.type.__name__
        fields[field.name] = blank[kind]
    fields.update(values)
    return SecurityDefinition(**fields)


class Catalogue:
    """trader_service reduced to what the runtime asks of it: ``Trader.resolve_symbol``
    over the real universe store (first match only for an integer), a boot id,
    and what it was asked to publish ticks for.

    ``numeric_ticker``: whether the catalogue also holds the listing whose
    TICKER is the quoted number. Without it a quoted conId is answered with
    nothing; with it, with that listing's row."""

    def __init__(self, directory, numeric_ticker):
        Path(directory).mkdir(parents=True, exist_ok=True)
        self.accessor = UniverseAccessor(str(Path(directory) / 'catalogue.duckdb'), 'Universes')
        listing = dict(secType='STK', exchange='SMART', primaryExchange='ASX', currency='AUD',
                       timeZoneId='Australia/Sydney')
        self.accessor.update(Universe('asx', [_definition(symbol=ticker, conId=conid, **listing)
                                              for conid, ticker in sorted(LISTED.items())]))
        if numeric_ticker:
            self.accessor.update(Universe('numeric', [_definition(symbol=QUOTED, conId=NUMERIC, **listing)]))
        self.boot = 'boot-1'
        self.second = None                               # where a start's own timeline stands, when a test keeps one
        self.asked = []                                  # (second, conId) of every publish request, in order
        self.publishing = set()                          # what THIS trader process publishes ticks for

    def get_status(self):
        return {'boot_id': self.boot}

    def resolve_symbol(self, symbol):
        return self.accessor.resolve_symbol(symbol, first_only=type(symbol) is int)

    def publish_contract(self, contract, delayed=False):
        self.asked.append((self.second, contract.conId))
        self.publishing.add(contract.conId)

    def restart(self):
        """A new trader process: nothing the previous one published is published any more."""
        self.boot = 'boot-2'
        self.publishing.clear()

    def first_asked(self, conid):
        return next((second for second, asked in self.asked if asked == conid), None)


def _tick_contract(conid):
    return Contract(conId=conid, symbol=LISTED.get(conid, QUOTED), secType='STK', exchange='ASX',
                    primaryExchange='ASX', currency='AUD')


# ---------------------------------------------------------------------------
# The stack: a service process is a new runtime and one reconcile pass.
# ---------------------------------------------------------------------------

@pytest.fixture
def running(tmp_path, monkeypatch):
    """``stack, trader = running(numeric_ticker=...)``: a strategy service whose
    every process - the first and each restarted one - talks to one trader."""
    built = []

    def build(numeric_ticker):
        trader = Catalogue(tmp_path / 'trader', numeric_ticker)
        monkeypatch.setattr(machine, '_TraderRpc', lambda: trader)
        stack = Stack(tmp_path / 'service')
        built.append(stack)
        return stack, trader

    yield build
    for stack in built:
        stack.close()


def _bar(stack, trader, conid=HELD):
    """One more minute passes. The instrument's tick reaches the service only if
    the trader process is publishing it: nobody asked, nothing arrives."""
    stack.minute += 1
    if conid in trader.publishing:
        stack.volume[conid] = stack.volume.get(conid, 1000) + 7
        when = BASE + pd.Timedelta(minutes=stack.minute, seconds=10)
        stack.runtime.on_ticker_next(_ticker(_tick_contract(conid), when, 100.0, stack.volume[conid]))
    _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
    stack.run_executor()


def _manage(stack):
    """One pass of the service's one-second management loop."""
    _EXECUTOR_NOW[0] = BASE + pd.Timedelta(minutes=stack.minute, seconds=70)
    stack.process(ManagementWork())
    stack.runtime._refresh_management_contexts()


def _tick_of_the_service(stack):
    """What the running service does between two bars: a management pass and a reconcile pass."""
    _manage(stack)
    stack.runtime._reconcile_sync()


def _bars(stack, trader, count, conid=HELD):
    for _ in range(count):
        _bar(stack, trader, conid)
        _tick_of_the_service(stack)


def _orders(stack):
    """What was sent to the broker since the holding existed: (action, symbol, quantity, for which strategy)."""
    return [(call['action'], call['symbol'], call['quantity'], call['metadata'].get('strategy'))
            for call in stack.sdk.propose_calls[getattr(stack, 'orders_counted_from', 0):]]


def _adopted(stack, name='alpha', conid=HELD, quantity=7, max_hold_bars=None, close_by_time=None):
    """A holding attributed to ``name`` by a build that recorded no opening
    intent, adopted by the operator. Its bar interval and its session are
    recorded nowhere: only the strategy loaded under its name knows them."""
    executor = stack.executor
    entry = (BASE + pd.Timedelta(minutes=stack.minute)).to_pydatetime()
    executor.state.record_open(name, conid, float(quantity), entry, 51, close_by_time, max_hold_bars)
    executor.state.db.execute(
        "UPDATE auto_exec_positions SET ownership_epoch=NULL, ownership_started_at=NULL "
        "WHERE strategy=? AND conid=?", [name, conid])
    stack.sdk.broker[conid] = float(quantity)
    inline_worker(executor).adopt_legacy_holding(name, conid, avg_cost=100.0)
    stack.run_executor()
    assert stack.executor.state.open_position(name, conid)['quantity'] == float(quantity)
    assert _orders(stack) == [], 'the holding was adopted, not bought'


def _opened_by_the_executor(stack, name='alpha', conid=HELD, quantity=7, **exit_rule):
    """The strategy's BUY, handed to the executor the way the runtime hands every
    signal over. The bar interval and the session are recorded with the holding."""
    strategy = stack.runtime.get_strategy(name)
    bar_ts = BASE + pd.Timedelta(minutes=stack.minute)
    _EXECUTOR_NOW[0] = bar_ts + pd.Timedelta(seconds=70)
    stack.runtime._submit_auto_execution(
        strategy, conid, Signal('x', Action.BUY, 0.6, 0.4, quantity=quantity, **exit_rule), bar_ts)
    stack.run_executor()
    assert stack.executor.state.open_position(name, conid)['quantity'] == float(quantity)
    stack.orders_counted_from = len(stack.sdk.propose_calls)     # the orders that count start after the entry


def _the_entry_is_written(stack, conids, name='alpha'):
    """The operator edits an entry; the running service picks the edit up on its next pass."""
    stack.entries[name] = stack.entry(name, conids=conids)
    stack.apply()
    _tick_of_the_service(stack)


def _the_service_restarts(stack):
    stack.start()
    _tick_of_the_service(stack)


def _the_trader_restarts(stack, trader):
    trader.restart()
    _tick_of_the_service(stack)


def _sold(stack, symbol='BHP', quantity=7.0, conid=HELD, name='alpha'):
    return (_orders(stack) == [('SELL', symbol, quantity, name)] and stack.sdk.broker.get(conid) == 0.0
            and stack.flat(name, conid))


def _seen(stack):
    return f'orders {_orders(stack)}, the broker holds {stack.sdk.broker}'


# ---------------------------------------------------------------------------
# A real start: the real constructor, connect() and run(); then the running
# service on its own schedule.
# ---------------------------------------------------------------------------

_WATCHES = '''
from trader.trading.strategy import Strategy

class Watcher(Strategy):
    THRESHOLD = 20
    def on_prices(self, prices):
        return None
'''


def _drain(executor):
    """What the executor's worker thread does, until its queue is empty."""
    while True:
        try:
            work = executor._queue.get(timeout=0)
        except queue.Empty:
            return
        if isinstance(work, SignalWork):
            executor._reconcile_once()
            executor._process_signal(work)
        elif isinstance(work, BarWork):
            executor._process_bar(work)
        elif isinstance(work, ManagementWork):
            executor._management_queued = False
            executor.manage_positions()


class HistoryLink:
    """The IB history link: connected. A request for a contract is recorded and
    answered with ``bars`` - the 1-minute bars that formed for it while the
    service was down, in the frame ``IBHistoryWorker.get_contract_history``
    returns - or, for a contract it has none for, with nothing."""
    connected = True
    bars = {}                                            # conId -> bar-start instants (UTC)
    requested = []                                       # the conId of every request, in order

    def __init__(self, *args, **kwargs):
        pass

    async def connect_async(self):
        pass

    def shutdown(self):
        pass

    async def get_contract_history(self, security, what_to_show, bar_size, start_date, end_date, tz_info='US/Eastern'):
        type(self).requested.append(security.conId)
        stamps = type(self).bars.get(security.conId, [])
        if not stamps:
            return pd.DataFrame()
        index = pd.DatetimeIndex(stamps, name='date').tz_convert(tz_info)
        return pd.DataFrame(dict(
            open=100.0, high=100.5, low=99.5, close=100.0, volume=1000.0, average=100.0, bar_count=10,
            bar_size=str(bar_size), what_to_show=int(what_to_show)), index=index)


@pytest.fixture(autouse=True)
def _no_history_left_over():
    HistoryLink.bars, HistoryLink.requested = {}, []
    yield
    HistoryLink.bars, HistoryLink.requested = {}, []


# The history read and the tick.
#
# ``StrategyRuntime._strategy_frame`` hands the read of an instrument's stored
# bars to a two-thread pool (``_history_pool.submit(self._prime_hist_bars, ...)``)
# and, some twenty lines further down IN THE SAME CALL, builds the frame from
# whatever history is there by then. Nothing in the runtime orders the two.
# Usually the tick goes on before the read has finished: the tick that asks
# for the read sees no stored bar, and the stored bars are in the frame of the
# instrument's first tick after the read has finished. When the pool thread
# finishes first - a busy machine is enough - the tick that asked already
# holds them. The code is the same on 768b2d5, the tree unit U11 started
# from, and so is the race.
#
# A test that states a second therefore has to say which order it is stated
# for, and the harness has to make that order happen: ``_a_start`` takes it as
# ``history_read`` and serves the reads itself (``_HistoryReads``), in the
# usual order unless a test says otherwise - a read is then finished once the
# ticks of its step have been handled, so that the stored bars are in the
# frame of the instrument's NEXT tick. As first committed, three tests of
# part 2 asserted 'second 10' over the runtime's own pool: true in the usual
# order only, and they failed with 'second 0' in 5 of about 144 executions on
# a machine at load 30 to 50 (third review of U11).
#
# What the race decides for a time exit depends on the tick it falls on - the
# next section. Where the tick that asks for the read completes no live bar
# of the instrument, and none is complete before the read is in, it is which
# tick carries an exit the stored bars make due: that tick, or the first one
# after the read has finished (in this harness: its neighbour). Where that
# tick completes the instrument's first live bar, it is whether the bars of
# a downtime are counted at all.

THE_TICK_GOES_ON_FIRST = 'the tick goes on before the history read has finished'
THE_READ_FINISHES_FIRST = 'the history read finishes before the tick goes on'
ON_THE_RUNTIMES_OWN_POOL = 'on the pool of the runtime, where nothing orders the two'


# The bars of a downtime, and when they count.
#
# The runtime reports the bars of a holding's instrument to the executor from
# the frame of a tick, whenever that frame ends on a newer bar than the last
# frame it reported (``_dispatch_management_bar``). The executor counts a
# reported bar once, and only if it is NEWER than the newest bar it has
# counted for the holding (``IntentStore._advance_bars``: 'late older bars
# cannot move the watermark backwards'; docs/STRATEGY_EXECUTION_CONTRACT.md:
# 'Only forward observations count'). No bar that formed while the service
# was down is newer than a live bar of the new process. So those bars count
# towards ``max_hold_bars`` only if they are in a frame of the instrument NO
# LATER THAN THE FIRST FRAME FROM WHICH A LIVE BAR OF IT IS REPORTED. Once a
# live bar has been reported without them they are never counted, and the
# count goes on by the live bars alone.
#
# The runtime does not decide which of the two a start is. Its tick
# subscription is attached before the configuration is loaded; today's
# startup asks the trader for the feed of every instrument it subscribes
# BEFORE its history backfill begins; the bars of a holding are reported
# whatever the state of that backfill; and it is that backfill which fetches
# the bars of the downtime. A live one-minute bar is complete as soon as the
# instrument has ticked in two different minutes of the new process.
#
# ``_a_start`` with ``down_bars`` makes, unless a test says otherwise, a start
# in which the bars of the downtime DO count: nothing ticks until the startup
# backfill has returned; the first tick of anything comes at second 0, which
# opens a minute, so that no live bar is complete before second 60; and a
# read is finished before the instrument's next tick, one step later. Every
# figure of this file about the bars of a downtime that is not in one of the
# three tests named below is a figure FOR THAT SCHEDULE: the exit those bars
# make due goes out on the listing's first tick whose frame holds them -
# second 0 or second 10, by the order of the history read - against second
# 600 under shape 2 (ten bars to hold; 300 against 1200 for twenty).
#
# ``ticks_during_the_start`` makes the other starts: every instrument the
# trader publishes ticks at the stated seconds before second 0, after the
# startup's subscriptions and before its backfill has fetched anything.
# Measured that way (the fourth review of U11, with ticks delivered while the
# backfill's first request was in flight, and this revision; 768b2d5 and
# U11's tree alike; down for fifteen bars, ten to hold, the policy recorded
# with the holding):
#
#   THROUGH_A_MINUTE_BOUNDARY   Ticks 70 s and 5 s before second 0. The
#                               listing's first live bar is complete, and
#                               reported, before the backfill has fetched
#                               anything: the stored bars older than it never
#                               count, and the exit goes out after ten live
#                               bars, second 480, in each order of the history
#                               read. Under shape 2, with the trader still
#                               publishing the listing: second 480 as well -
#                               there the comparison costs that exit nothing.
#   INSIDE_ONE_MINUTE           Ticks 40 s and 5 s before second 0. The
#                               listing's first live bar completes on its
#                               first tick after the backfill - the tick that
#                               asks for the read. The read finishes first:
#                               that frame holds the bars of the downtime, and
#                               the exit goes out at second 0. The tick goes
#                               on first: the live bar is reported alone, the
#                               stored bars older than it never count, and the
#                               exit goes out at second 540. Under shape 2,
#                               with the trader still publishing the listing:
#                               second 540 in each order.
#
# With the trader restarted as well, today's code gives the same seconds (its
# startup asks for the listing's feed before the backfill) and shape 2 gives
# second 600 on each of the three schedules: the listing does not tick until
# the first reconcile pass has asked for its feed, at second 30. The tests are
# ``test_control_a_live_bar_was_reported_first_and_the_bars_of_the_downtime_never_count``,
# ``test_both_services_restarted_and_a_live_bar_was_reported_first`` and
# ``test_the_race_decides_whether_the_downtime_counts_when_the_first_live_bar_completes_on_that_tick``.
# After second 0 they tick every thirty seconds instead of every ten; their
# seconds (480, 540, 0, and the 600 of shape 2) were measured with both.

THROUGH_A_MINUTE_BOUNDARY = (70, 5)
INSIDE_ONE_MINUTE = (40, 5)


class _HistoryRead(concurrent.futures.Future):
    """One read the runtime asked its pool for. It is done when the harness
    says so - and at once for a caller that WAITS for it: a tick that waits
    for its read is the order in which the read finishes first, so a runtime
    changed to wait shows as the other second, not as a test that hangs."""

    def __init__(self, read, arguments, keywords):
        super().__init__()
        self._asked = read, arguments, keywords

    def finish(self):
        if self.done():
            return
        read, arguments, keywords = self._asked
        try:
            self.set_result(read(*arguments, **keywords))
        except Exception as ex:                          # pragma: no cover - _prime_hist_bars reports and returns
            self.set_exception(ex)

    def result(self, timeout=None):
        self.finish()
        return super().result(timeout)


class _HistoryReads:
    """Stands in for ``StrategyRuntime._history_pool`` in a start whose order is
    decided. The read is the runtime's own (``_prime_hist_bars`` over the real
    history store); what is taken from the pool is WHEN it is done: before
    ``submit`` returns, or once the ticks of the step have been handled."""

    def __init__(self, order):
        self.before_the_tick_goes_on = order == THE_READ_FINISHES_FIRST
        self.asked = []

    def submit(self, read, *arguments, **keywords):
        job = _HistoryRead(read, arguments, keywords)
        if self.before_the_tick_goes_on:
            job.finish()
        else:
            self.asked.append(job)
        return job

    def finish(self):
        """The ticks of the step have been handled: every read they asked for is done now."""
        while self.asked:
            self.asked.pop(0).finish()

    def shutdown(self, wait=True, cancel_futures=False):
        pass


def _the_previous_process(service, tmp_path, monkeypatch, clock, *, held, adopted, max_hold_bars, close_by_time,
                          stop_pct):
    """A strategy service that ran before: 'watcher' declared the three
    integers there, the operator enabled it, and it leaves a holding behind -
    7 BHP, or 5 of the listing whose ticker is the quoted number (opened by
    the defect) - with the holding's broker stop when stops are switched on.
    Returns the broker and what it had been sent."""
    monkeypatch.setattr(AutoExecutor, '_now_utc', lambda self: clock[0].to_pydatetime())
    if stop_pct is not None:
        monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', str(stop_pct))
    quantity = 7.0 if held == HELD else 5.0
    first = service(trading_mode='paper')
    executor, sdk = _wire_broker(first, monkeypatch)
    sdk.LISTINGS = {**sdk.LISTINGS, NUMERIC: ('RIO', 'ASX', 'AUD')}      # the broker trades it as readily
    module = _write_strategy(tmp_path / 'strategies', 'watcher', _WATCHES)
    first.load_strategy(name='watcher', bar_size_str='1 min', conids=[1111, 2222, 3333], universe=None,
                        historical_days_prior=0, module=str(module), class_name='Watcher', description='',
                        auto_execute=True, params={'THRESHOLD': 5})
    assert first.enable_strategy('watcher') == StrategyState.RUNNING     # and that is saved
    if adopted:
        executor.state.record_open('watcher', held, quantity, BAR.to_pydatetime(), 51, close_by_time, max_hold_bars)
        executor.state.db.execute(
            "UPDATE auto_exec_positions SET ownership_epoch=NULL, ownership_started_at=NULL "
            "WHERE strategy=? AND conid=?", ['watcher', held])
        sdk.broker[held] = quantity
        inline_worker(executor).adopt_legacy_holding('watcher', held, avg_cost=100.0)
    else:
        first._submit_auto_execution(first.get_strategy('watcher'), held,
                                     _buy(quantity=quantity, max_hold_bars=max_hold_bars,
                                          close_by_time=close_by_time), BAR)
    _drain(executor)
    if stop_pct:
        for _ in range(3):
            executor.submit_management()
            _drain(executor)
    assert sdk.broker.get(held) == quantity and executor.state.open_position('watcher', held)['quantity'] == quantity
    executor.intents.journal.close()                      # that process is gone
    return sdk, module


def _a_start(service, tmp_path, monkeypatch, *, conids, held=HELD, adopted=False, numeric_ticker=True,
             max_hold_bars=None, close_by_time=None, stop_pct=None, backfill_seconds=0, down_bars=None,
             seconds=190, step=10, trader_still_publishing=False, refused_entry_at=None,
             history_read=THE_TICK_GOES_ON_FIRST, ticks_during_the_start=()):
    """The strategy service starts on an entry whose conids are ``conids``,
    over the holding a previous process left behind, and runs for ``seconds``.

    The start is the service's own: the configuration is loaded and the
    instruments subscribed by its startup, then its startup history backfill
    runs. After that the test makes happen, in steps of ``step`` seconds, what
    the running service does on its own schedule:

        every step                  a management pass and the refresh of the managed contexts
        backfill + 30, + 30, ...    a reconcile pass
        every step                  one tick of every instrument THE TRADER WAS ASKED TO PUBLISH

    ``backfill_seconds``: how long the startup backfill takes (nothing is
    fetched; the steps begin when it begins, so what the trader publishes
    ticks while it runs). ``down_bars``: instead, the service was down for
    that many one-minute bars after the entry, and the backfill is the real
    ``get_historical_data`` over the real history store, the IB link answering
    a request for a contract with those bars; it takes no time, and the steps
    begin when it has returned.

    ``ticks_during_the_start``: with ``down_bars``, seconds BEFORE second 0 at
    which the same happens while the service is still starting - after its
    startup has made its subscriptions and before its history backfill has
    fetched anything: a management pass, and one tick of every instrument the
    trader publishes by then (no reconcile pass: that loop begins when the
    backfill has returned). Without it a start with ``down_bars`` is one in
    which NOTHING TICKS UNTIL THE STARTUP BACKFILL HAS RETURNED, and the first
    tick of anything, at second 0, opens a minute: the schedule on which the
    bars of a downtime count ('The bars of a downtime, and when they count'
    above).

    ``history_read``: when the stored bars a tick asks for are read ('The
    history read and the tick' above). ``THE_TICK_GOES_ON_FIRST``, the usual
    order: once the ticks of the step have been handled, so that they are in
    the frame of the instrument's next tick. ``THE_READ_FINISHES_FIRST``:
    before the tick that asked goes on, so that they are in its own frame.
    ``ON_THE_RUNTIMES_OWN_POOL``: by the runtime's pool threads, as in the
    service - and then no test may state which of the two it was. It matters
    only where the store holds bars, that is with ``down_bars``.

    Returns what reached the broker after the start - ``sent``: (second,
    action, symbol, quantity), the second negative for a tick during the
    start - and what the start looked like."""
    assert history_read in (THE_TICK_GOES_ON_FIRST, THE_READ_FINISHES_FIRST, ON_THE_RUNTIMES_OWN_POOL)
    assert not ticks_during_the_start or down_bars is not None, 'a start that ticks is one with a real backfill'
    clock = [BAR + pd.Timedelta(seconds=70)]
    sdk, module = _the_previous_process(service, tmp_path, monkeypatch, clock, held=held, adopted=adopted,
                                        max_hold_bars=max_hold_bars, close_by_time=close_by_time, stop_pct=stop_pct)
    orders_before, stops_before = len(sdk.propose_calls), sorted(sdk.active_stops)

    # ---- the venue trades on while the service is down --------------------------------------
    real_backfill = down_bars is not None
    down = [BAR + pd.Timedelta(minutes=k) for k in range(1, (down_bars or 0) + 1)]
    HistoryLink.bars = {conid: list(down) for conid in (*LISTED, NUMERIC)} if down else {}
    started_at = BAR + pd.Timedelta(minutes=len(down) + 1)               # the market's clock at second 0

    # ---- the entry the service finds when it starts ------------------------------------------
    written = dict(name='watcher', module=str(module), class_name='Watcher', bar_size='1 min',
                   # A week of history is declared where the backfill is real: any week holds a
                   # session of the venue, so the store is always asked for something.
                   historical_days_prior=7 if real_backfill else 0,
                   auto_execute=True, params={'THRESHOLD': 5}, conids=conids)
    runtime = service(trading_mode='paper')
    Path(runtime.strategy_config_file).write_text(yaml.safe_dump({'strategies': [written]}))
    started = runtime.auto_executor
    started._sdk_factory = lambda: sdk                    # the same broker
    started.cooldown_seconds = 0
    monkeypatch.setattr(started, 'start', lambda: None)   # this thread is its worker
    trader = Catalogue(tmp_path / 'trader', numeric_ticker)
    if trader_still_publishing:                           # only the strategy service went away: the trader
        trader.publishing.add(held)                       # process still publishes what the last one asked for
    runtime.trader_client = SimpleNamespace(rpc=lambda *args, **kwargs: trader, connect=AsyncMock(),
                                            close=lambda: None)
    runtime.zmq_messagebus_client = SimpleNamespace(connect=AsyncMock(), disconnect=AsyncMock(), write=MagicMock())
    runtime.zmq_strategy_rpc_server = SimpleNamespace(serve=AsyncMock(), aclose=AsyncMock())
    monkeypatch.setattr(runtime_module, 'TopicPubSub', _NoTicks)
    monkeypatch.setattr(runtime_module, 'IBHistoryWorker', HistoryLink if real_backfill else _NoHistory)
    reads = None                                          # None: the runtime's own pool reads, when it gets to it
    if history_read != ON_THE_RUNTIMES_OWN_POOL:
        runtime._history_pool.shutdown(wait=False)        # never used: it starts a thread only when asked to read
        reads = runtime._history_pool = _HistoryReads(history_read)
    sent, volume = [], {}
    the_real_backfill = runtime.get_historical_data

    async def run_the_service():
        backfilling = asyncio.Event()
        failure = []
        seen = orders_before
        first_reconcile = backfill_seconds + 30

        async def at(second):
            """What the service does at one second of the start's timeline, the
            tick of every published instrument, and the executor's work."""
            nonlocal seen
            trader.second = second
            market = started_at + pd.Timedelta(seconds=second)
            clock[0] = market + pd.Timedelta(seconds=1)
            await asyncio.sleep(0)                        # the service's own tasks get their turn
            started.submit_management()                   # the management loop
            _drain(started)
            runtime._refresh_management_contexts()
            if second >= first_reconcile and (second - first_reconcile) % 30 == 0:
                runtime._reconcile_sync()                 # the reconcile loop
            if refused_entry_at == second:
                # The operator adds an entry the loader refuses (no class_name):
                # from here on every reload of the file fails.
                refused = dict(name='broken', module=str(module), bar_size='1 min', conids=[1111])
                Path(runtime.strategy_config_file).write_text(yaml.safe_dump({'strategies': [written, refused]}))
                stamp = os.path.getmtime(runtime.strategy_config_file) + 100
                os.utime(runtime.strategy_config_file, (stamp, stamp))
            for conid in sorted(trader.publishing):       # only a published instrument ticks
                volume[conid] = volume.get(conid, 1000) + 7
                runtime.on_ticker_next(_ticker(_row(conid, LISTED.get(conid, QUOTED)), market, 100.0, volume[conid]))
            if reads is not None:
                reads.finish()                            # the ticks have gone on: now the reads they asked for
            for job in list(runtime._history_jobs.values()):      # on the runtime's own pool: until each is in
                await asyncio.to_thread(job.result, 20)
            _drain(started)
            sent.extend((second, call['action'], call['symbol'], call['quantity'])
                        for call in sdk.propose_calls[seen:])
            seen = len(sdk.propose_calls)

        async def backfill(retry_failed=False):
            try:
                for before in ticks_during_the_start:     # the venue does not wait for a service that is starting
                    await at(-before)
                if real_backfill:
                    await the_real_backfill(retry_failed)
                    runtime._abandon_pending_backfills('')    # what _run_services does when it returns
                    runtime._backfill_startup_done = True
            except Exception as ex:                       # pragma: no cover - reported below, not swallowed
                failure.append(repr(ex))
            backfilling.set()                             # every startup subscription is behind us
            await asyncio.Event().wait()                  # the thirty-second loop is driven below, on schedule
        runtime.get_historical_data = backfill
        trader.second = 0
        service_task = asyncio.ensure_future(runtime.run())
        reached = asyncio.ensure_future(backfilling.wait())
        await asyncio.wait({service_task, reached}, return_when=asyncio.FIRST_COMPLETED)
        assert not service_task.done(), f'the service did not start: {service_task.exception()!r}'
        assert not failure, failure
        loaded = runtime.get_strategy('watcher')
        at_start = SimpleNamespace(
            state=getattr(loaded, 'state', None),
            routed=sorted(repr(conid) for conid, subscribers in runtime.strategies.items() if loaded in subscribers),
            asked=sorted(conid for _, conid in trader.asked),
            history_requested=sorted(set(HistoryLink.requested)))
        for second in range(0, seconds + 1, step):
            await at(second)
        for task in (service_task, reached):
            task.cancel()
        await asyncio.gather(service_task, reached, return_exceptions=True)
        return at_start

    at_start = asyncio.run(run_the_service())
    return SimpleNamespace(
        sent=sent, at_start=at_start, trader=trader, history_read=history_read,
        held=sdk.broker.get(held), still_attributed=started.state.open_position('watcher', held) is not None,
        stops_before=stops_before, stops=sorted(sdk.active_stops), cancels=list(sdk.cancel_calls),
        stops_placed=[(call.get('con_id'), call.get('quantity')) for call in sdk.protective_calls])


def _exited(seen, symbol, quantity):
    """The holding was exited once, in full, and the executor knows it."""
    return ([order[1:] for order in seen.sent] == [('SELL', symbol, quantity)] and seen.held == 0.0
            and not seen.still_attributed)


# ---------------------------------------------------------------------------
# 1. The loader loads an entry whose conids are not all integers.
# ---------------------------------------------------------------------------
#
# The catalogue here holds no listing whose ticker is a number: a quoted conId,
# a float and a boolean are answered with nothing, and the strategy is not
# subscribed to them. What its adopted holding needs is that it is LOADED.
# Each test that is not the control fails with the loader's refusal in place
# (shape 1 of the module docstring): no order, 7 still held.

@pytest.mark.parametrize('shape', sorted(EVERY_SHAPE))
class TestTheLoaderLoadsSuchAnEntry:
    """The time exit of an adopted holding, for every shape and the control."""

    def test_after_a_service_restart(self, running, shape):
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        _adopted(stack, max_hold_bars=2)
        _the_entry_is_written(stack, EVERY_SHAPE[shape])

        _the_service_restarts(stack)
        _bars(stack, trader, 5)

        assert _sold(stack), _seen(stack)

    def test_the_flatten_by_time_after_a_service_restart(self, running, shape):
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        # 00:39 UTC is 20:39 on the New York clock: the session clock a holding
        # without a recorded one is given when its strategy declares none.
        _adopted(stack, close_by_time=dt.time(20, 44))
        _the_entry_is_written(stack, EVERY_SHAPE[shape])

        _the_service_restarts(stack)
        _bars(stack, trader, 8)

        assert _sold(stack), _seen(stack)

    def test_after_an_edit_in_the_running_service_and_then_a_trader_restart(self, running, shape):
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        _adopted(stack, max_hold_bars=3)
        _tick_of_the_service(stack)
        _the_entry_is_written(stack, EVERY_SHAPE[shape])

        _the_trader_restarts(stack, trader)              # nothing is published any more, until the service
        _bars(stack, trader, 6)                          # asks again for the feed of what it holds

        assert _sold(stack), _seen(stack)

    def test_after_a_start_of_the_service(self, service, tmp_path, monkeypatch, shape):
        seen = _a_start(service, tmp_path, monkeypatch, conids=EVERY_SHAPE[shape], numeric_ticker=False,
                        adopted=True, max_hold_bars=2, seconds=210, step=30)
        assert _exited(seen, 'BHP', 7.0), seen


def test_control_in_the_same_process_the_retired_deployment_carries_the_exit_policy(running):
    """Before any restart the retired deployment itself carries the interval and
    the session; it is the restart that leaves only the entry to go by. (This
    one passed with the loader's refusal in place too.)"""
    stack, trader = running(numeric_ticker=False)
    _armed_and_running(stack)
    _adopted(stack, max_hold_bars=2)
    _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
    _bars(stack, trader, 5)
    assert _sold(stack), _seen(stack)


@pytest.mark.xfail(strict=True, reason=(
    'decision needed: new (BUG-22, the loader half; no number in the decision list yet). A deployment loaded '
    'from conids written as a BARE STRING and then retired - by the very edit that repairs the entry - makes '
    'every later tick raise TypeError in on_ticker_next (`conId in (s.conids or [])` is `2222 in "2222"`), so '
    'no bar reaches any strategy or any time exit in that process. Refusing such an entry in the loader closed '
    'it, and the refusal was taken out for the time exit it cost an adopted holding'))
def test_a_bare_string_entry_that_is_then_repaired_does_not_stop_the_ticks(running):
    """The other direction, written down so that it is not lost: what the
    loader's refusal protected against. It is the tick path, which the
    remediation brief of BUG-22 does not name."""
    stack, trader = running(numeric_ticker=False)
    _armed_and_running(stack)
    _opened_by_the_executor(stack, max_hold_bars=3)
    _the_entry_is_written(stack, '2222')                 # the operator's slip: quotes, no brackets ...
    _the_entry_is_written(stack, [1111, 2222, 3333])     # ... and the repair

    _bars(stack, trader, 6)

    assert _sold(stack), _seen(stack)


# ---------------------------------------------------------------------------
# 2. After a start of the service: a holding on the listing that answers the
#    quoted number.
# ---------------------------------------------------------------------------
#
# The catalogue BUG-22 is about. The entry is [1111, 2222, 3333, '4391'] and
# '4391' is the ticker of the listing with conId 4444 (RIO at the broker). A
# previous process left 5 of it behind, attributed to the strategy. Today the
# startup subscribes the strategy to that listing: its feed is asked for at
# second 0 and its history is backfilled with the strategy's instruments.
#
# With a row used only when its conId is the one asked (shape 2), the holding
# is a managed holding nobody subscribes: its feed is asked for by the first
# reconcile pass and its history is not backfilled. What each test then
# measured is in its docstring.
#
# Two things about these starts are the harness's and are said where a second
# depends on them. Unless a test says that the trader is still publishing the
# listing, the trader has restarted as well: it publishes an instrument only
# once this service has asked for it. And unless a test says when the listing
# ticks while the service is starting, a start with the bars of a downtime
# does not tick until its startup backfill has returned ('The bars of a
# downtime, and when they count').

HELD_ON_THE_LISTING = {'policy recorded with it': False, 'adopted, no recorded policy': True}
RECORDED = HELD_ON_THE_LISTING['policy recorded with it']


class TestAfterAStartOfTheService:
    @pytest.mark.parametrize('holding', sorted(HELD_ON_THE_LISTING))
    @pytest.mark.parametrize('backfill_seconds', [90, 300])
    def test_the_max_hold_exit_goes_out_at_second_180_whatever_the_startup_backfill_takes(
            self, service, tmp_path, monkeypatch, holding, backfill_seconds):
        """Three bars to hold. Shape 2: second 300 after a backfill of 90 s,
        second 480 after one of 300 s."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=HELD_ON_THE_LISTING[holding], max_hold_bars=3, backfill_seconds=backfill_seconds)
        assert seen.sent == [(180, 'SELL', 'RIO', 5.0)] and _exited(seen, 'RIO', 5.0), seen
        assert seen.trader.first_asked(NUMERIC) == 0, 'its feed is asked for by the startup'

    @pytest.mark.parametrize('backfill_seconds', [
        pytest.param(0, id='0 (a control: the same under shape 2)'), 90, 300])
    def test_the_flatten_by_time_goes_out_at_second_120_whatever_the_startup_backfill_takes(
            self, service, tmp_path, monkeypatch, backfill_seconds):
        """BAR is 00:39 UTC, 20:39 on the New York clock a holding is given when
        its strategy declares no session; the service starts a minute later and
        the holding is to be flat by 20:41. Shape 2: second 120 / 180 / 360 for
        a backfill of 0 / 90 / 300 s."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=RECORDED, close_by_time=dt.time(20, 41), backfill_seconds=backfill_seconds,
                        seconds=130)
        assert seen.sent == [(120, 'SELL', 'RIO', 5.0)] and _exited(seen, 'RIO', 5.0), seen

    def test_the_exit_beside_a_working_broker_stop(self, service, tmp_path, monkeypatch):
        """The stop the previous process placed is the holding's one stop: kept,
        no second one placed, and cancelled by the exit and by nothing else.
        Shape 2: the same stop handling, the exit at second 300."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=RECORDED, max_hold_bars=3, backfill_seconds=90, stop_pct=8)
        stop, = seen.stops_before
        assert seen.sent == [(180, 'SELL', 'RIO', 5.0)] and _exited(seen, 'RIO', 5.0), seen
        assert seen.stops_placed == [(NUMERIC, 5.0)], 'placed once, by the previous process'
        assert seen.cancels == [stop] and seen.stops == []

    @pytest.mark.parametrize('holding', sorted(HELD_ON_THE_LISTING))
    def test_the_bars_that_formed_while_the_service_was_down_count(self, service, tmp_path, monkeypatch, holding):
        """The service was down for fifteen one-minute bars and the holding was
        to be held for ten. The startup backfill fetches the history of the
        strategy's instruments - today that includes the listing - and the
        bars of the downtime count towards max_hold_bars WHEN THEY ARE IN A
        FRAME OF THE LISTING BEFORE A LIVE BAR OF IT IS REPORTED ('The bars of
        a downtime, and when they count'). This start is one in which they
        are: nothing ticks until the startup backfill has returned. The exit
        is then due on the listing's first tick whose frame holds them - its
        first tick after the start or its second, by the order of the history
        read ('The history read and the tick'). Stated here for the usual
        order, the tick going on first: the second tick, which is second 10
        on this schedule. The other order and the runtime's own pool are
        stated by
        ``test_the_runtime_does_not_decide_which_of_the_first_two_ticks_carries_that_exit``;
        a start in which a live bar of the listing is reported first, by
        ``test_control_a_live_bar_was_reported_first_and_the_bars_of_the_downtime_never_count``.
        Shape 2: history requested for 1111, 2222, 3333 only, and the exit at
        second 600 in either order."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=HELD_ON_THE_LISTING[holding], max_hold_bars=10, down_bars=15, seconds=20,
                        history_read=THE_TICK_GOES_ON_FIRST)
        assert seen.at_start.history_requested == [1111, 2222, 3333, NUMERIC]
        assert seen.sent == [(10, 'SELL', 'RIO', 5.0)] and _exited(seen, 'RIO', 5.0), seen

    def test_the_bars_that_formed_while_the_service_was_down_count_towards_a_longer_hold(
            self, service, tmp_path, monkeypatch):
        """Down for fifteen bars, twenty to hold, on the same schedule: nothing
        ticks until the startup backfill has returned, so the fifteen count,
        and five more bars after the start make twenty. Shape 2: second 1200."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=RECORDED, max_hold_bars=20, down_bars=15, seconds=310)
        assert seen.sent == [(300, 'SELL', 'RIO', 5.0)] and _exited(seen, 'RIO', 5.0), seen

    def test_only_the_strategy_service_restarted_and_the_trader_still_publishes_the_listing(
            self, service, tmp_path, monkeypatch):
        """The trader still publishes the listing, so nobody has to ask for
        its feed again and only the count is in play: fifteen bars formed
        while the strategy service was down and ten were to be held. In THIS
        start the listing's first tick in the new process nevertheless comes
        after the startup backfill has returned - nothing ticks while the
        service starts - so the bars of the downtime count, as above, and the
        exit is due on the listing's first tick whose frame holds them.
        Stated for the usual order, the tick going on first: the second tick,
        second 10 on this schedule (second 0 in the other order). Shape 2:
        second 600 in either order.

        A trader that goes on publishing also ticks WHILE the service starts.
        That start is
        ``test_control_a_live_bar_was_reported_first_and_the_bars_of_the_downtime_never_count``:
        second 480, today and under shape 2 alike."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=RECORDED, max_hold_bars=10, down_bars=15, seconds=20, trader_still_publishing=True,
                        history_read=THE_TICK_GOES_ON_FIRST)
        assert seen.sent == [(10, 'SELL', 'RIO', 5.0)] and _exited(seen, 'RIO', 5.0), seen

    @pytest.mark.parametrize('history_read, one_of', [
        (THE_TICK_GOES_ON_FIRST, {10}), (THE_READ_FINISHES_FIRST, {0}), (ON_THE_RUNTIMES_OWN_POOL, {0, 10})],
        ids=[THE_TICK_GOES_ON_FIRST, THE_READ_FINISHES_FIRST, ON_THE_RUNTIMES_OWN_POOL])
    def test_the_runtime_does_not_decide_which_of_the_first_two_ticks_carries_that_exit(
            self, service, tmp_path, monkeypatch, history_read, one_of):
        """Which tick it is, in the state and on the schedule of the first of
        the three tests above: down for fifteen bars, ten to hold, the policy
        recorded with the holding, and nothing ticking until the startup
        backfill has returned. The three cases differ only in when the stored
        bars a tick asks for are read ('The history read and the tick').

        With the tick going on first the exit is on the listing's second tick
        after the start, second 10 on this schedule; with the read finishing
        first, on its first tick, second 0. The third case leaves the read to
        the runtime's own pool threads, as the service does, and what can be
        stated for it is what the runtime decides ON THIS SCHEDULE and no
        more: one of the two. The 10 of the tests above is therefore the
        usual order of a race and not a property of the runtime, and no more
        is the 0. On another schedule the same race decides more than which
        of two neighbouring ticks:
        ``test_the_race_decides_whether_the_downtime_counts_when_the_first_live_bar_completes_on_that_tick``.

        The two decided cases fail when a change moves the exit to another
        tick in their order. The third cannot tell the two ticks apart; it
        fails when the exit is on neither. Shape 2: second 600 in all three
        (measured).

        768b2d5, the tree unit U11 started from, in the same state (measured,
        this file in a worktree of it): second 10 and second 0 in the two
        decided orders, as on U11's own tree, whose code here is the same.
        Over its own pool: second 10 in 400 starts of 400; U11's tree, second
        10 in 399 of 400 and second 0 once (machine load 28 to 45). The third
        review of U11 saw the pool give second 0 on both trees at load 30 to
        50: in 5 of about 144 executions of the three tests above, and in 1
        of 5 runs of the second review's probe on 768b2d5."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=RECORDED, max_hold_bars=10, down_bars=15, seconds=20, history_read=history_read)
        assert seen.at_start.history_requested == [1111, 2222, 3333, NUMERIC]
        assert _exited(seen, 'RIO', 5.0), seen                # one SELL RIO 5, and the holding is gone
        (second, *_), = seen.sent
        assert second in one_of, seen

    @pytest.mark.parametrize('history_read', [
        THE_TICK_GOES_ON_FIRST, THE_READ_FINISHES_FIRST, ON_THE_RUNTIMES_OWN_POOL])
    def test_control_a_live_bar_was_reported_first_and_the_bars_of_the_downtime_never_count(
            self, service, tmp_path, monkeypatch, history_read):
        """The other schedule of a start, and a CONTROL for shape 2 (the same
        with the comparison as without it). The state is that of
        ``test_only_the_strategy_service_restarted_and_the_trader_still_publishes_the_listing``:
        fifteen bars formed while the strategy service was down, ten were to
        be held, and the trader goes on publishing the listing. Here the
        listing also ticks WHILE THE SERVICE STARTS - 70 s and 5 s before
        second 0, through a minute boundary, after the startup's subscriptions
        and before its backfill has fetched anything. Its first live bar is
        then complete, and reported, before the bars of the downtime are in
        any frame. The bars older than it are fetched and stored all the
        same, and are in the listing's frames from its first or its second
        tick after the backfill - and they are never counted ('The bars of a
        downtime, and when they count'): the exit goes out after ten bars of
        the new process's own, at second 480, whenever the history is read -
        where the start that does not tick until the backfill has returned
        gives second 10 or second 0.

        Shape 2: second 480 in each order (measured): the history it does not
        backfill for the listing is history that does not count here.
        768b2d5, the tree unit U11 started from (measured, this file in a
        worktree of it): second 480 in each of the three orders, as on U11's
        own tree. The fourth review of U11 measured the same on both trees
        and on shape 2 with the two ticks delivered while the backfill's
        first request was in flight."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=RECORDED, max_hold_bars=10, down_bars=15, seconds=490, step=30,
                        trader_still_publishing=True, ticks_during_the_start=THROUGH_A_MINUTE_BOUNDARY,
                        history_read=history_read)
        assert seen.sent == [(480, 'SELL', 'RIO', 5.0)] and _exited(seen, 'RIO', 5.0), seen

    def test_both_services_restarted_and_a_live_bar_was_reported_first(self, service, tmp_path, monkeypatch):
        """The same ticks with the trader restarted as well. Today the
        startup's subscription is what asks the trader for the listing's
        feed, before the backfill, so the listing ticks through the same
        minute boundary while the service starts and the exit goes out at
        the same second 480: the bars of the downtime do not count here
        either. Stated for the usual order of the history read; the second
        does not depend on it (measured in each).

        Shape 2: second 600 (measured). The listing does not tick until the
        first reconcile pass has asked for its feed, at second 30, so the
        ten bars it holds for begin later - the feed, as in the first tests
        of this class, and no longer the count: 120 s here, where the start
        that does not tick until the backfill has returned gives 590 or 600.
        768b2d5 (measured): second 480."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=RECORDED, max_hold_bars=10, down_bars=15, seconds=490, step=30,
                        ticks_during_the_start=THROUGH_A_MINUTE_BOUNDARY)
        assert seen.trader.first_asked(NUMERIC) == 0, 'its feed is asked for by the startup'
        assert seen.sent == [(480, 'SELL', 'RIO', 5.0)] and _exited(seen, 'RIO', 5.0), seen

    @pytest.mark.parametrize('history_read, one_of', [
        (THE_TICK_GOES_ON_FIRST, {540}), (THE_READ_FINISHES_FIRST, {0}), (ON_THE_RUNTIMES_OWN_POOL, {0, 540})],
        ids=[f'{THE_TICK_GOES_ON_FIRST} (a control: the same under shape 2)', THE_READ_FINISHES_FIRST,
             f'{ON_THE_RUNTIMES_OWN_POOL} (a control as well: second 540 under shape 2)'])
    def test_the_race_decides_whether_the_downtime_counts_when_the_first_live_bar_completes_on_that_tick(
            self, service, tmp_path, monkeypatch, history_read, one_of):
        """The state of the control above (only the strategy service
        restarted, the trader still publishing the listing), the listing
        ticking 40 s and 5 s before second 0: inside one minute, so that its
        first live bar completes on its first tick after the startup backfill
        - the very tick that asks for the read of the stored bars. The three
        cases differ only in when that read is done ('The history read and
        the tick').

        With the read finishing first, that tick's frame holds the bars of
        the downtime - the live bar is the last of the fifteen - and all are
        counted: the exit goes out at once, second 0. With the tick going on
        first its frame holds the live bar alone: that bar is reported, the
        fourteen before it are older and are never counted, and the exit
        goes out after ten bars of the new process's own, second 540. Over
        the runtime's own pool it is one of the two. So here the race is not
        between two neighbouring ticks of the listing: it decides whether
        the downtime counts at all, which is nine minutes on this schedule.

        Shape 2: second 540 in each order (measured), so only the case in
        which the read finishes first tells it from today's code. 768b2d5
        (measured, this file in a worktree of it): second 540 and second 0
        in the two decided orders, as on U11's own tree; over its own pool,
        second 540 in 60 starts of 60 (machine load about 55)."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=RECORDED, max_hold_bars=10, down_bars=15, seconds=550, step=30,
                        trader_still_publishing=True, ticks_during_the_start=INSIDE_ONE_MINUTE,
                        history_read=history_read)
        assert _exited(seen, 'RIO', 5.0), seen                # one SELL RIO 5, and the holding is gone
        (second, *_), = seen.sent
        assert second in one_of, seen

    def test_an_entry_the_loader_refuses_is_added_to_the_file_ten_seconds_after_the_start(
            self, service, tmp_path, monkeypatch):
        """Every reload of the file then fails, and a failed reload returns
        before the reconcile pass asks for any feed (a finding of its own, not
        a registered defect). The feed the STARTUP asked for goes on ticking.
        Shape 2: no order in 600 s, 5 still held."""
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, held=NUMERIC,
                        adopted=RECORDED, max_hold_bars=3, refused_entry_at=10)
        assert seen.sent == [(180, 'SELL', 'RIO', 5.0)] and _exited(seen, 'RIO', 5.0), seen

    def test_control_a_holding_on_a_declared_instrument_is_exited_at_the_same_second(
            self, service, tmp_path, monkeypatch):
        """What the tests above are measured against: the same start, the
        holding on BHP, which the entry declares as an integer. (The same under
        shapes 2 and 3 of the repair.)"""
        seen = _a_start(service, tmp_path, monkeypatch, conids=QUOTED_BESIDE_THE_INTEGERS, max_hold_bars=3,
                        backfill_seconds=90)
        assert seen.sent == [(180, 'SELL', 'BHP', 7.0)] and _exited(seen, 'BHP', 7.0), seen


def test_the_feed_of_the_held_listing_is_asked_for_by_the_startup_of_the_real_service_loop(
        service, tmp_path, monkeypatch):
    """Nothing of the service's schedule is emulated here: ``run()`` is real,
    its startup backfill is the real ``get_historical_data`` (the IB link
    answers every request at once, with no bars), the management loop and the
    thirty-second reconcile loop are the service's own tasks on the real
    clock. Measured: the trader is asked for the listing 0.2 s after the
    start. Shape 2: 30.4 s after it, by the first reconcile pass - which is
    when the service asks for the feed of a holding nobody subscribes."""
    clock = [BAR + pd.Timedelta(seconds=70)]
    sdk, module = _the_previous_process(service, tmp_path, monkeypatch, clock, held=NUMERIC, adopted=False,
                                        max_hold_bars=3, close_by_time=None, stop_pct=None)
    written = dict(name='watcher', module=str(module), class_name='Watcher', bar_size='1 min',
                   historical_days_prior=0, auto_execute=True, params={'THRESHOLD': 5},
                   conids=QUOTED_BESIDE_THE_INTEGERS)
    runtime = service(trading_mode='paper')
    Path(runtime.strategy_config_file).write_text(yaml.safe_dump({'strategies': [written]}))
    started = runtime.auto_executor
    started._sdk_factory = lambda: sdk
    monkeypatch.setattr(started, 'start', lambda: None)
    trader = Catalogue(tmp_path / 'trader', numeric_ticker=True)
    runtime.trader_client = SimpleNamespace(rpc=lambda *args, **kwargs: trader, connect=AsyncMock(),
                                            close=lambda: None)
    runtime.zmq_messagebus_client = SimpleNamespace(connect=AsyncMock(), disconnect=AsyncMock(), write=MagicMock())
    runtime.zmq_strategy_rpc_server = SimpleNamespace(serve=AsyncMock(), aclose=AsyncMock())
    monkeypatch.setattr(runtime_module, 'TopicPubSub', _NoTicks)
    monkeypatch.setattr(runtime_module, 'IBHistoryWorker', HistoryLink)
    reconcile_passes = []
    the_real_pass = runtime._reconcile_sync

    def reconcile_sync():
        reconcile_passes.append(time.monotonic())
        return the_real_pass()
    runtime._reconcile_sync = reconcile_sync

    async def run_the_service():
        began = time.monotonic()
        service_task = asyncio.ensure_future(runtime.run())           # everything else is the service's own
        while NUMERIC not in trader.publishing and time.monotonic() - began < 10.0:
            await asyncio.sleep(0.05)
            assert not service_task.done(), f'the service stopped: {service_task.exception()!r}'
            _drain(started)                                           # the executor's worker thread
        waited = time.monotonic() - began
        service_task.cancel()
        await asyncio.gather(service_task, return_exceptions=True)
        return waited

    waited = asyncio.run(run_the_service())
    assert NUMERIC in trader.publishing, f'the feed of the held listing was not asked for in {waited:.1f} s'
    assert reconcile_passes == [], 'and it was the startup that asked, before any reconcile pass'


# ---------------------------------------------------------------------------
# 3. After a restart of the trader: the holding of another strategy on that
#    listing.
# ---------------------------------------------------------------------------
#
# 'beta' declares the listing as an INTEGER (4444) and holds 5 of it, adopted:
# no exit policy is recorded with the holding. 'alpha' declares
# [1111, 2222, 3333, '4391']. Then beta's entry goes - removed from the file,
# or edited into something that does not load - and beta's deployment is
# retired in the running service. The holding has no managed context any more
# ('time exits are deferred' is logged), but in the same process its retired
# deployment still carries the exit policy and evaluates it on every bar of
# the listing. After a restart of the TRADER nothing asks for that listing
# again - except alpha's subscription to it, today.
#
# Recorded, not endorsed. Measured with alpha declaring the integers alone:
# no order after the trader restart, 5 still held, on every tree. With the
# comparison in the reconcile pass (shape 3) the quoted entry ends the same
# way: no order, 5 still held.

def _beta_holds_the_listing(stack, max_hold_bars=3):
    stack.entries['beta'] = stack.entry('beta', conids=[NUMERIC])
    stack.apply()
    assert stack.runtime.enable_strategy('beta') == StrategyState.RUNNING
    _adopted(stack, name='beta', conid=NUMERIC, quantity=5, max_hold_bars=max_hold_bars)
    _tick_of_the_service(stack)


BETA_GOES = {
    'removed from the file': lambda stack: stack.entries.pop('beta'),
    'an edit that does not load': lambda stack: stack.entries.update(
        beta=stack.entry('beta', conids=[NUMERIC], bar_size='1 week')),
}


class TestAfterARestartOfTheTrader:
    @pytest.mark.parametrize('beta_goes', sorted(BETA_GOES))
    def test_the_time_exit_of_a_retired_strategys_adopted_holding_on_the_listing(self, running, beta_goes):
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        _beta_holds_the_listing(stack)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
        BETA_GOES[beta_goes](stack)
        stack.apply()
        _tick_of_the_service(stack)
        assert stack.runtime.get_strategy('beta') is None, 'nothing is loaded under its name any more'

        _the_trader_restarts(stack, trader)
        assert NUMERIC in trader.publishing, 'the listing is asked for again'
        _bars(stack, trader, 6, NUMERIC)

        assert _sold(stack, 'RIO', 5.0, NUMERIC, name='beta'), _seen(stack)

    def test_control_while_beta_is_loaded_its_holding_has_a_feed_of_its_own(self, running):
        """The managed-holding path: exact, and identical under every shape."""
        stack, trader = running(numeric_ticker=True)
        _armed_and_running(stack)
        _beta_holds_the_listing(stack)
        _the_entry_is_written(stack, QUOTED_BESIDE_THE_INTEGERS)
        assert ('beta', NUMERIC) in stack.runtime._managed_contexts

        _the_trader_restarts(stack, trader)
        _bars(stack, trader, 6, NUMERIC)

        assert _sold(stack, 'RIO', 5.0, NUMERIC, name='beta'), _seen(stack)
