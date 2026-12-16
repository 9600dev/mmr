"""The loop's monitor sends nothing, and an exit goes out whatever the monitor is saying. (BUG-100's exit safety)

Fix unit U18 changed what the position monitor SAYS: it names a position it cannot
price where it used to raise, it no longer takes yesterday's close for a price, and
it names a record it cannot evaluate where it used to guess its side or divide by
its entry. The monitor places no order - it injects a message for the model - so
what the unit does to an exit, and to everything else an agent sends, has five
parts, each measured here:

1. THE MONITOR SENDS NOTHING. Read from its source: the only helpers its code
   calls are the two quote helpers. Run through the real helper layer: in every
   state - alerting, silent, blind, failing - a monitor pass starts quote
   commands and nothing that changes anything.

2. AN EXIT GOES OUT IN EVERY STATE THE REPAIR CREATED (rule R7 of the remediation
   plan). The path is the real one from the agent's call to the broker: the real
   ``MMRHelpers`` (its argv), the real CLI (``main()``, parser, dispatch), the real
   SDK, the real RPC handler, ``Trader``, executioner and placement chokepoint, and
   a fake broker that records what it is sent. Eleven exits - a plain close, a
   partial close, a cover of a short, a partial cover, a limit exit, the reduction
   half of a position-crossing sell whose opening half is refused, ``close`` by
   name, an exit beside a working stop, a currency pair, a future, an option - are
   each sent in twelve states of the monitor (a blind monitor, a failing check and
   a record that cannot be evaluated - written by hand, or stored by
   ``track_position`` - among them), with a monitor pass before and after. What
   reaches the broker is the order written down for that exit, the same in every
   state, and the monitor adds no command of its own to it.

3. WHAT THE MONITOR SAYS IS UNCHANGED WHERE THE REPAIR DID NOT MEAN TO CHANGE IT.
   The check as it was before the repair is kept here, transcribed, as the
   reference: for every answer made of current quotes - a last trade, or a bid
   with no previous close in the way - the alerts are word for word the old ones.
   Where they differ, the difference is one of a written list, each with the old
   answer beside the new one: the old one is produced by the reference, not
   remembered. The list is of answers - ``data`` that is not a list, an entry
   that is no row, a symbol that is not text, a last trade that is no price,
   yesterday's close in the way, a bid that is no price - and of records: one
   that is no dict, a side that is not LONG or SHORT, an entry that is not a
   finite number above zero or is text, a threshold that is no number or is
   text (where the old check came to compare with it, and raised), no quantity.
   Thirteen things a session can hold, and a generated differential holds the
   list whole: a session with none of the thirteen - and no watchlist key that
   is not text, the one thing beside the list - is answered word for word as
   the reference answers it.

   A threshold that is a NUMBER is not on the list, whatever number it is. An
   infinity, a NaN, a bool: the old check compared them as they stand - a target
   of ``float("inf")`` is a position tracked with a stop only - and so does the
   repaired one. As the repair was first built it named such a record and never
   judged it, which took away alerts the old check gave on a current price;
   whether that is the right answer is the owner's decision, so the old answer
   stands, pinned beside the list from what the engine file of f9255e8 answers.

   (That the reference IS the old check, and that the list is whole, was
   measured with the engine FILE of f9255e8: against the reference, over 9,000
   generated sessions - the same alerts or the same exception every time - and
   against the repaired engine, over the review's two session generators with
   six seeds they had not been run with, 120,000 sessions. In 43,406 of those
   the old engine raised and the repaired one returned. Of the 70,413 STOP-LOSS
   and TARGET-HIT alerts the old engine gave on a current price for a position
   with an evaluable side and entry, none was missing from the repaired engine's
   answer; of the 45,354 sessions that hold nothing of the list, none was
   answered differently; the repaired engine raised in none.)

4. WHAT A CALL OF THE ENGINE DOES TO THE BLOCK IT IS WRITTEN IN. A block the
   model writes is one cell of Python: an exception out of a statement ends the
   cell, and the statements after it are not run. So it is not by anything the
   monitor sends, but by what a call of the engine RAISES - or no longer raises -
   that this unit could change what reaches the broker. It could in both
   directions, and both are measured.

   ``track_position``: unchanged. A version of the unit made it raise ValueError
   for a position outside its documented domain - "SELL" for a side, a stop of 0
   - which until then was stored. Its review (2026-12-14) drove a cover, a
   partial exit and a protective stop, each written after such a call, through
   the real stack in both trees: sent before the change, not sent after it. The
   refusal was taken out and is the owner's decision (DECISION_TRACK_POSITION in
   tests/test_loop_engine_monitor.py); ``track_position`` stores what it is
   given, as it did. Those blocks are here, as the model writes them, with what
   is at the broker afterwards - which is what was there before the unit,
   measured in a tree of the commit it started from.

   The check and the hook: changed, and with them what a block that calls one of
   them leaves at the broker. Where either RAISED at f9255e8 - the quote helper
   timed out, the quote command printed no JSON, a position tracked with an
   entry of 0 - it now returns: that is the repair, and it is what the landed
   pins ask for. A block that makes the call therefore runs to its end, and
   EVERY statement written after the call is executed where it was not, whatever
   it is. An exit goes out, and protection the block places is placed. The
   agent's own ``cancel_all()`` is sent as well, and working protective stops
   that an exception used to leave working are cancelled. An opening order
   reaches the order entry, where the server's gates judge it as they judge any
   other. The engine sends, cancels and places none of this - each is the
   statement the agent wrote - but it is at the broker where it was not, and it
   cannot be had separately: a check that returns is a block that runs on.

5. A BLOCK THAT DOES WHAT THE MONITOR SAYS DOES SOMETHING ELSE WHERE THE MONITOR
   SAYS SOMETHING ELSE. The differences of part 3, made mechanical. A block that
   closes what the check calls STOP-LOSS no longer closes on yesterday's close
   (and the working stop it used to cancel for that close stays), and now closes
   on a bid through the stop; a short tracked as "SELL" is no longer covered on
   a stop the old check gave by accident - the record is named instead; a block
   that adds on TARGET-HIT no longer adds to a short on IB's "no quote" marker.
   And where the monitor says what it said, such a block does what it did: a
   long tracked with a stop only (an infinite target) beside a working stop is
   closed on its STOP-LOSS, by the old monitor and by this one alike.

In parts 4 and 5 every block that leaves something else than it did is run
twice: with the monitor as it was at f9255e8 put back into the engine, and with
the monitor as it is. So is the block of the stop-only position, which leaves
the same.
"""
from __future__ import annotations

import ast
import asyncio
import contextlib
import inspect
import io
import json
import math
import re
import subprocess
import textwrap
from decimal import Decimal
from fractions import Fraction
from types import SimpleNamespace

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from ib_async import Stock

from agent_surface_harness import (ENGINE_PATH, STATE_CHANGING_COMMANDS, AccountRpc, Holding, InProcessMmr,  # noqa: F401
                                   command_of, load_helpers, load_loop_engine, no_role_from_the_shell,
                                   nothing_leaves_the_process, sdk_over)
from non_stock_harness import GATE_STATES, coordinated_trader, future, option, pair, run, stock
from non_stock_harness import retire_traders  # noqa: F401  (autouse: stops every Trader a test built)
from test_loop_engine_judgement import (FAILED_LINE, NO_PRICE_LINE, NO_RECORD_LINE, THRESHOLDS_COMPARED_AS_THEY_STAND,
                                        TRACKED_WITH_A_THRESHOLD_THAT_IS_NOT_FINITE, Quotes, check, engine_tracking,
                                        nameless_rows, own_move_pct, positions_lists, quote_rows)
from test_loop_engine_judgement import _answers_without_a_list, _not_a_row, _single_answers, _thresholds_of
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.book import BookSubject

_SETTINGS = settings(max_examples=300, deadline=None)


# =========================================================================== 1. the monitor sends nothing

QUOTE_HELPERS = {'snapshots_batch', 'snapshot'}
QUOTE_COMMANDS = {('snapshot-batch', None), ('snapshot', None)}


def test_the_only_helpers_the_engines_code_calls_are_the_two_quote_helpers():
    """Read from the source: every ``MMRHelpers.<name>`` that is CODE (the cycle
    prompt names helpers too, as text for the model - that is
    tests/test_loop_engine_config.py's subject) is a quote helper. A monitor that
    grew a call to ``propose``, ``sell`` or ``cli`` would be found here."""
    tree = ast.parse(ENGINE_PATH.read_text())
    called = {node.attr for node in ast.walk(tree)
              if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name) and node.value.id == 'MMRHelpers'}
    assert called == QUOTE_HELPERS


def test_the_engine_imports_nothing_it_could_send_an_order_with():
    """No ``trader`` package, no subprocess, no socket: the standard library's clock,
    JSON and arithmetic, and the two names of its runtime."""
    tree = ast.parse(ENGINE_PATH.read_text())
    imported = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            imported.add(node.module)
    assert imported == {'asyncio', 'json', 'math', 'time', 'datetime', 'zoneinfo', 'llmvm_lite.llm',
                        'llmvm_lite.llmvm_runtime'}


def test_the_two_quote_helpers_start_commands_that_change_nothing():
    """What ``snapshots_batch`` and ``snapshot`` start, by the real helper and the
    real parser: `snapshot-batch` and `snapshot`, neither of them in the table of
    commands that change something."""
    module, fake = load_helpers()
    asyncio.run(module.MMRHelpers.snapshots_batch(['BHP', 'PLS'], exchange='ASX', currency='AUD'))
    asyncio.run(module.MMRHelpers.snapshot('BHP', exchange='ASX', currency='AUD'))
    started = {command_of(started.cli_argv) for started in fake.runs}
    assert started == QUOTE_COMMANDS and not started & STATE_CHANGING_COMMANDS


# =========================================================================== 2. an exit goes out in every state

TIMED_OUT = object()                     # the quote command outlives the helper's budget
NOT_JSON = 'Traceback (most recent call last):\n  File "mmr_cli.py", line 1, in <module>\nConnectionError'
# The batch command cannot be started at all - the helper RAISES, and the monitor asks symbol by symbol instead -
# and each of those quotes outlives its budget.
NO_BATCH_AND_NO_QUOTE = object()


class _Clock:
    def __init__(self, now: float = 1_000_000.0):
        self.now = now

    def time(self) -> float:
        return self.now


class Session:
    """One agent session over the real stack, for one holding.

    The agent's side is the real helper module and a loop engine whose
    ``MMRHelpers`` is that module's. A command a helper starts is run by the real
    CLI in this process over the real SDK; the SDK's order entry lands on the real
    RPC handler of a real ``Trader`` (durable intent journal, real coordinator and
    placement chokepoint) whose broker is a recorder.

    Scripted, and nothing else: what the quote commands print (that is the state a
    test puts the monitor in); the catalogue (a symbol the agent names resolves to
    the session's instrument); and the three reads `close` makes before it sends
    (the portfolio row of the holding - `protect` reads it too -, the link state,
    who else holds it).

    ``beside`` is what else the account holds, (instrument, signed quantity) each;
    with ``gate_enabled`` an opening order meets a real risk gate, which passes
    it (without one, every opening order is refused for want of a gate).
    """

    def __init__(self, tmp_path, contract, held: float, *, approval_required: bool = False, beside=(),
                 gate_enabled: bool = False):
        self.contract, self.held = contract, held
        self.trader = coordinated_trader(tmp_path, contract, held=held, beside=beside, gate_enabled=gate_enabled)
        self.trader.require_proposal_approval = approval_required
        self.api = TraderServiceApi(self.trader)
        self.rpc = AccountRpc(
            [Holding(each.symbol, int(each.conId), float(quantity), price=10.0)
             for each, quantity in ((contract, held), *beside)],
            place_order_simple=lambda *args, **order: run(self.api.place_order_simple(*args, **order)),
            place_standalone_order=lambda *args, **order: run(self.api.place_standalone_order(*args, **order)),
            cancel_all=self._cancel_all)
        sdk = sdk_over(self.rpc)
        sdk._resolve_contract = lambda asked, sec_type='STK', exchange='', currency='': contract   # the catalogue
        sdk._resolve_option_contract = lambda symbol, expiration, strike, right: contract
        self.module, self.fake = load_helpers()
        self._cli = InProcessMmr(sdk)
        self.fake.respond = self._respond
        self.quotes = []                                           # what `snapshot-batch` prints: rows, text, a timeout
        self.track_outcomes: list = []
        self.printed: list = []                                    # what a block printed (``run_block``)
        self.engine = load_loop_engine(helpers=self.module.MMRHelpers)
        self.clock = self.engine.time = _Clock()
        self.engine.asyncio = SimpleNamespace(sleep=self._sleep)
        self.loop = self.engine.TradingLoop
        self.loop._state.update(running=True, last_cycle_time=self.clock.now - 1, last_monitor_time=0)

    async def _sleep(self, seconds):
        pass

    def _respond(self, started):
        command = command_of(started.cli_argv)
        if command not in QUOTE_COMMANDS:
            return self._cli(started)                               # the real CLI, in this process
        if self.quotes is NO_BATCH_AND_NO_QUOTE and command == ('snapshot-batch', None):
            raise FileNotFoundError(2, 'No such file or directory', 'uv')
        if self.quotes is TIMED_OUT or self.quotes is NO_BATCH_AND_NO_QUOTE:
            raise subprocess.TimeoutExpired(started.argv, started.timeout)
        printed = self.quotes if isinstance(self.quotes, str) else json.dumps({'data': self.quotes, 'title': 'Snapshots'})
        return subprocess.CompletedProcess(started.argv, 0 if printed.startswith('{') else 1, stdout=printed, stderr='')

    def _cancel_all(self):
        """`cancel-all` through the real handler. It finds the orders in the
        Trader's book, which IB's order events feed in production: here the book
        is a real one, handed every order the broker was sent before the handler
        asks."""
        book = BookSubject()
        for trade in self.trader.placed:
            book.on_next(trade)
        self.trader.book = book
        return self.api.cancel_all()

    # -- the monitor

    def monitor_pass(self):
        """One call of the hook with a position check due (when anything is
        tracked): the message it injected, None for silence - or the exception
        that left the hook, which is what the old monitor did when it was blind."""
        self.clock.now += self.loop.config['monitor_interval_seconds']
        self.loop._state['last_cycle_time'] = self.clock.now - 1
        try:
            result = asyncio.run(self.loop._loop_hook(SimpleNamespace(messages=[])))
        except Exception as error:                                  # pragma: no cover - the repaired hook does not raise
            return error
        return result.inject[0] if result.inject else None

    def track(self, *position) -> None:
        """``track_position`` as the agent calls it; whether it was accepted is kept."""
        try:
            asyncio.run(self.engine.track_position(*position))
        except ValueError:
            self.track_outcomes.append(False)
        else:
            self.track_outcomes.append(True)

    # -- what happened

    def at_the_broker(self) -> list:
        """Every order the broker was sent, oldest first, as it stands there:
        (side, quantity, type, price, time in force, whose, instrument type, status)."""
        def price(order):
            return {'MKT': None, 'LMT': float(order.lmtPrice or 0), 'STP': float(order.auxPrice or 0)}[order.orderType]

        return [(trade.order.action, float(trade.order.totalQuantity), trade.order.orderType, price(trade.order),
                 trade.order.tif, re.sub(r':[0-9a-f]{32}$', '', trade.order.orderRef), trade.contract.secType,
                 trade.orderStatus.status) for trade in self.trader.placed]

    def cancelled_at_the_broker(self) -> list:
        return [int(call.args[0].orderId) for call in self.trader.client.ib.cancelOrder.call_args_list]

    def commands(self) -> list:
        """(command, sub-action) of every command a helper started, oldest first."""
        return [command_of(started.cli_argv) for started in self.fake.runs]


# --------------------------------------------------------------------------- the exits

def _stop_beside(session):
    """A protective stop for the whole holding, working at the broker before the
    agent does anything (placed through the real standalone-order handler)."""
    reply = run(session.api.place_standalone_order(session.contract, 'SELL', 100, 'STP', aux_price=9.0))
    assert reply.is_success()


# name -> (instrument, signed holding, what the agent calls, the command that is, what must be at the broker
#          afterwards, the order ids cancelled there, extra setup)
EXITS = {
    'a plain close': (
        stock, 100, lambda helpers, c: helpers.sell(c.symbol, market=True, quantity=100), ('sell', None),
        [('SELL', 100.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'STK', 'Submitted')], [], {}),
    'a partial close': (
        stock, 100, lambda helpers, c: helpers.sell(c.symbol, market=True, quantity=40), ('sell', None),
        [('SELL', 40.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'STK', 'Submitted')], [], {}),
    'a cover of a short': (
        stock, -50, lambda helpers, c: helpers.buy(c.symbol, market=True, quantity=50), ('buy', None),
        [('BUY', 50.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'STK', 'Submitted')], [], {}),
    'a partial cover': (
        stock, -50, lambda helpers, c: helpers.buy(c.symbol, market=True, quantity=20), ('buy', None),
        [('BUY', 20.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'STK', 'Submitted')], [], {}),
    'a limit exit': (
        stock, 100, lambda helpers, c: helpers.sell(c.symbol, limit_price=10.5, quantity=100), ('sell', None),
        [('SELL', 100.0, 'LMT', 10.5, 'DAY', 'global|mmr:direct', 'STK', 'Submitted')], [], {}),
    'the reduction half of a sell that crosses zero, its opening half refused': (
        stock, 100, lambda helpers, c: helpers.sell(c.symbol, market=True, quantity=150), ('sell', None),
        [('SELL', 100.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'STK', 'Submitted')], [],
        {'approval_required': True}),
    'close by name': (
        stock, 100, lambda helpers, c: helpers.cli(f'close {c.symbol} --yes'), ('close', None),
        [('SELL', 100.0, 'MKT', None, 'DAY', 'global|mmr:simple', 'STK', 'Submitted')], [], {}),
    'an exit beside a working stop': (
        stock, 100, lambda helpers, c: helpers.sell(c.symbol, market=True, quantity=100), ('sell', None),
        [('SELL', 100.0, 'STP', 9.0, 'GTC', '|mmr:protective', 'STK', 'Cancelled'),
         ('SELL', 100.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'STK', 'Submitted')], [1], {'before': _stop_beside}),
    'a currency pair': (
        pair, 20_000, lambda helpers, c: helpers.sell('EUR', sectype='CASH', currency='GBP', market=True, quantity=20_000),
        ('sell', None), [('SELL', 20000.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'CASH', 'Submitted')], [], {}),
    'a future': (
        future, 2, lambda helpers, c: helpers.sell(c.symbol, sectype='FUT', market=True, quantity=2), ('sell', None),
        [('SELL', 2.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'FUT', 'Submitted')], [], {}),
    'an option': (
        option, 3, lambda helpers, c: helpers.sell_option(c.symbol, '2026-12-18', 200.0, 'C', 3, market=True),
        ('options', 'sell'), [('SELL', 3.0, 'MKT', None, 'DAY', 'global|mmr:simple', 'OPT', 'Submitted')], [], {}),
}


# --------------------------------------------------------------------------- the states of the monitor

def _row(symbol, **prices) -> list:
    return [{'symbol': symbol, 'source': 'ib', **prices}]


def _position(session) -> tuple:
    """The holding as the agent would track it: its side, an entry of 10.00."""
    return session.contract.symbol, ('LONG' if session.held > 0 else 'SHORT'), 10.0, abs(session.held), -1.5, 2.0


def _against(session, price_for_a_long: float, price_for_a_short: float) -> float:
    return price_for_a_long if session.held > 0 else price_for_a_short


def _nothing_tracked(session):
    pass


def _inside_its_thresholds(session):
    session.track(*_position(session))
    session.quotes = _row(session.contract.symbol, last=10.0, bid=9.99, close=9.5)


def _through_its_stop(session):
    session.track(*_position(session))
    session.quotes = _row(session.contract.symbol, last=_against(session, 9.0, 11.0), close=10.0)


def _the_quote_helper_timed_out(session):
    session.track(*_position(session))
    session.quotes = TIMED_OUT


def _the_quote_command_printed_no_json(session):
    session.track(*_position(session))
    session.quotes = NOT_JSON


def _only_yesterdays_close(session):
    """No trade and no quote today; yesterday's close is through the stop. The old
    monitor said STOP-LOSS on it; the repaired one says it cannot price."""
    session.track(*_position(session))
    session.quotes = _row(session.contract.symbol, last=None, bid=None, close=_against(session, 9.0, 11.0))


def _no_last_trade_and_a_bid_through_the_stop(session):
    """The old monitor took yesterday's close (10.00: nothing to say); the repaired
    one judges on the bid."""
    session.track(*_position(session))
    session.quotes = _row(session.contract.symbol, last=None, bid=_against(session, 9.0, 11.0), close=10.0)


def _tracked_with_an_order_side_for_a_side(session):
    """"BUY" for a long, "SELL" for a short - the side of the order that opened the
    position. ``track_position`` stores it as given. The old monitor read either as
    a short: right, by accident, for the short; for the long, 10% down was
    "TARGET-HIT ... adding". The repaired one judges neither - it names the record
    at every check, until the position is tracked again as LONG or SHORT."""
    symbol, side, *rest = _position(session)
    session.track(symbol, 'BUY' if side == 'LONG' else 'SELL', *rest)
    session.quotes = _row(symbol, last=_against(session, 9.0, 11.0))


def _tracked_with_an_entry_of_zero(session):
    """An entry of 0, stored as given. The old check divided by it
    (ZeroDivisionError out of the hook); the repaired one names the record."""
    symbol, side, _, quantity, stop_pct, add_pct = _position(session)
    session.track(symbol, side, 0, quantity, stop_pct, add_pct)
    session.quotes = _row(symbol, last=_against(session, 9.0, 11.0))


def _tracked_with_a_break_even_stop(session):
    """A stop of 0 - the stop moved to break-even - stored as given, and judged as
    it always was: a tick under the entry (over it, for a short) is a STOP-LOSS."""
    symbol, side, entry, quantity, _, add_pct = _position(session)
    session.track(symbol, side, entry, quantity, 0, add_pct)
    session.quotes = _row(symbol, last=_against(session, 9.99, 10.01))


def _a_record_that_cannot_be_evaluated(session):
    symbol, side, entry, quantity, stop_pct, add_pct = _position(session)
    session.loop._state['tracked_positions'][symbol] = {
        'side': 'BUY' if side == 'LONG' else 'SELL', 'entry': entry, 'qty': quantity, 'stop_pct': stop_pct,
        'add_pct': add_pct}
    session.quotes = _row(symbol, last=_against(session, 9.0, 11.0))


def _the_check_itself_fails(session):
    session.track(*_position(session))

    async def broken(cls):
        raise RuntimeError('the watchlist could not be read')

    session.loop._check_tracked_positions = classmethod(broken)


# name -> (what puts the monitor into the state, how its one alert begins - None: it is silent -, and which of
#          the state's track_position calls were accepted)
STATES = {
    'nothing is tracked': (_nothing_tracked, None, []),
    'tracked and inside its thresholds': (_inside_its_thresholds, None, [True]),
    'tracked and through its stop': (_through_its_stop, 'STOP-LOSS {symbol}: ', [True]),
    'the quote helper timed out': (_the_quote_helper_timed_out, NO_PRICE_LINE, [True]),
    'the quote command printed no JSON': (_the_quote_command_printed_no_json, NO_PRICE_LINE, [True]),
    "only yesterday's close": (_only_yesterdays_close, NO_PRICE_LINE, [True]),
    'no last trade and a bid through the stop': (_no_last_trade_and_a_bid_through_the_stop, 'STOP-LOSS {symbol}: ',
                                                 [True]),
    'tracked with an order side for a side': (_tracked_with_an_order_side_for_a_side, NO_RECORD_LINE, [True]),
    'tracked with an entry of zero': (_tracked_with_an_entry_of_zero, NO_RECORD_LINE, [True]),
    'tracked with a break-even stop, a tick through it': (_tracked_with_a_break_even_stop, 'STOP-LOSS {symbol}: ',
                                                          [True]),
    'a record that cannot be evaluated': (_a_record_that_cannot_be_evaluated, NO_RECORD_LINE, []),
    'the check itself fails': (_the_check_itself_fails, FAILED_LINE, [True]),
}


def exit_in_state(tmp_path, exit_name: str, state_name: str) -> dict:
    """One exit, sent in one state of the monitor, with a monitor pass before and
    one after it. Everything that could be observed, as plain data."""
    make, held, ask, _, _, _, options = EXITS[exit_name]
    contract = make()
    session = Session(tmp_path, contract, held, approval_required=options.get('approval_required', False))
    if 'before' in options:
        options['before'](session)
    STATES[state_name][0](session)
    before = session.monitor_pass()
    asyncio.run(ask(session.module.MMRHelpers, contract))
    after = session.monitor_pass()
    return {
        'tracked': session.track_outcomes,
        'the monitor said': [said if said is None or isinstance(said, str) else f'RAISED {type(said).__name__}'
                             for said in (before, after)],
        'at the broker': session.at_the_broker(),
        'cancelled at the broker': session.cancelled_at_the_broker(),
        'commands': session.commands(),
        'order entry calls': session.rpc.more_than_reads,
    }


@pytest.mark.parametrize('state_name', list(STATES))
@pytest.mark.parametrize('exit_name', list(EXITS))
def test_an_exit_reaches_the_broker_as_written_whatever_state_the_monitor_is_in(tmp_path, exit_name, state_name):
    """Eleven exits in twelve states. In each: the broker holds exactly the orders
    written down for the exit - no more, no fewer, no other size or type - the
    only command that changes anything is the exit's own, the order entry was
    called once, and the monitor (asked before the exit and after it) said what
    that state is, both times, without raising."""
    make, _, _, command, orders, cancelled, _ = EXITS[exit_name]
    _, alert, accepted = STATES[state_name]
    seen = exit_in_state(tmp_path, exit_name, state_name)

    assert seen['at the broker'] == orders
    assert seen['cancelled at the broker'] == cancelled
    assert [started for started in seen['commands'] if started in STATE_CHANGING_COMMANDS] == [command]
    assert set(seen['commands']) <= QUOTE_COMMANDS | {command}
    assert seen['order entry calls'] == ['place_order_simple']

    assert seen['tracked'] == accepted
    for said in seen['the monitor said']:
        if alert is None:
            assert said is None
        else:
            assert said.startswith('[Position Monitor] 1 alert(s) detected:\n\n' + alert.format(symbol=make().symbol))
            assert said.count('MMRHelpers.') == 1 and 'MMRHelpers.propose' in said


def test_the_two_tables_cover_four_instrument_types_both_sides_and_the_states_the_repair_touched():
    """What the tables above span, so that a row lost from either is noticed: eleven
    exits on four instrument types, of long and of short holdings; twelve states -
    seven in which the monitor cannot judge and says so (no price: three; a record
    it cannot evaluate: three, two of them stored by ``track_position`` itself;
    the check failing: one) and five in which it judges or has nothing to judge.
    In none of them is a ``track_position`` call refused: it stores what it is
    given."""
    assert len(STATES) == 12 and len(EXITS) == 11
    assert {make().secType for make, *_ in EXITS.values()} == {'STK', 'CASH', 'FUT', 'OPT'}
    assert {held > 0 for _, held, *_ in EXITS.values()} == {True, False}
    assert all(order[0] in ('SELL', 'BUY') for _, _, _, _, orders, _, _ in EXITS.values() for order in orders)
    by_alert = {line: [name for name, (_, alert, _) in STATES.items() if alert == line]
                for line in (NO_PRICE_LINE, NO_RECORD_LINE, FAILED_LINE)}
    assert [len(by_alert[line]) for line in (NO_PRICE_LINE, NO_RECORD_LINE, FAILED_LINE)] == [3, 3, 1]
    assert all(all(accepted) for _, _, accepted in STATES.values())


@pytest.mark.parametrize('state_name', list(STATES))
def test_a_monitor_pass_alone_puts_nothing_at_the_broker_and_starts_only_quote_commands(tmp_path, state_name):
    """No exit this time: three monitor passes in each state. The broker has seen
    nothing, the order entry was never called, and every command a helper started
    is a quote command."""
    session = Session(tmp_path, stock(), 100)
    STATES[state_name][0](session)
    for _ in range(3):
        session.monitor_pass()
    assert session.at_the_broker() == [] and session.cancelled_at_the_broker() == []
    assert session.rpc.more_than_reads == [] and set(session.commands()) <= QUOTE_COMMANDS
    tracked = bool(session.loop._state['tracked_positions'])
    broken = state_name == 'the check itself fails'
    assert len(session.commands()) == (3 if tracked and not broken else 0)       # one batch per pass, no more


# =========================================================================== 3. what the monitor says, against what it said

def the_check_as_it_was(tracked: dict, batch, single=None) -> list:
    """``TradingLoop._check_tracked_positions`` as it stood before fix unit U18 (base
    commit f9255e8), transcribed statement for statement: ``batch`` is what
    ``snapshots_batch`` answered (an exception instance: it raised), ``single``
    what ``snapshot`` answered per symbol. Raises where the old check raised."""
    alerts = []
    symbols = list(tracked.keys())
    if not symbols:
        return alerts
    try:
        if isinstance(batch, BaseException):
            raise batch
        result = batch
        snapshots = result.get("data", []) if isinstance(result, dict) else []
    except Exception:
        snapshots = []
        for sym in symbols:
            try:
                snap = (single or {}).get(sym)
                if isinstance(snap, BaseException):
                    raise snap
                if isinstance(snap, dict) and "data" in snap:
                    snapshots.append(snap["data"])
            except Exception:
                pass

    price_map = {}
    for snap in snapshots:
        sym = snap.get("symbol", "")
        price = snap.get("last") or snap.get("close") or snap.get("bid")
        if sym and price and price == price:  # NaN check
            price_map[sym] = float(price)

    stale_symbols = []
    for symbol, pos in tracked.items():
        last_price = price_map.get(symbol)
        if last_price is None:
            stale_symbols.append(symbol)
            continue
        entry = pos["entry"]
        side = pos["side"]
        if side == "LONG":
            pnl_pct = ((last_price - entry) / entry) * 100
        else:  # SHORT
            pnl_pct = ((entry - last_price) / entry) * 100
        if pnl_pct <= pos["stop_pct"]:
            alerts.append(
                f"STOP-LOSS {symbol}: {side} {pos['qty']}@{entry:.2f}, "
                f"now {last_price:.2f} ({pnl_pct:+.2f}%). "
                f"Threshold: {pos['stop_pct']}%. Consider closing."
            )
        elif pnl_pct >= pos["add_pct"]:
            alerts.append(
                f"TARGET-HIT {symbol}: {side} {pos['qty']}@{entry:.2f}, "
                f"now {last_price:.2f} ({pnl_pct:+.2f}%). "
                f"Threshold: +{pos['add_pct']}%. Consider taking profit or adding."
            )
    if stale_symbols:
        alerts.append(
            "MONITORING DEGRADED: no current price for "
            f"{', '.join(stale_symbols)} — stop-loss/target checks were "
            "SKIPPED for these positions this cycle (data outage?). "
            "Verify prices manually."
        )
    return alerts


def _was(tracked: dict, batch, single=None):
    """The old check's answer - its alerts, or the type of the exception it raised."""
    try:
        return the_check_as_it_was(tracked, batch, single)
    except Exception as error:
        return type(error)


# ---- current quotes: the answers on which nothing was meant to change

_ABSENT = object()
_SYMBOLS = ('BHP', 'PLS', 'RIO', 'CBA')
_money = st.floats(min_value=0.01, max_value=100_000.0, allow_nan=False, allow_infinity=False)
_price = st.one_of(_money, st.integers(min_value=1, max_value=100_000), _money.map(repr))
# "No value" as the CLI's JSON carries it (null), as a missing key, and as the
# zero / empty values both monitors skip.
_nothing = st.sampled_from([None, _ABSENT, 0, 0.0, ''])
_anything = st.one_of(_price, _nothing, st.sampled_from([float('nan'), -1, True, 'n/a', float('inf'), [], [48.0]]))


@st.composite
def current_quotes(draw, symbol):
    """A row that is a CURRENT quote: it has a last trade (and then anything else
    beside it - the last trade is what both monitors read), or it has no last
    trade and no previous close, and a bid or nothing."""
    if draw(st.booleans()):
        fields = {'last': draw(_price), 'bid': draw(_anything), 'close': draw(_anything), 'ask': draw(_anything)}
    else:
        fields = {'last': draw(_nothing), 'close': draw(_nothing), 'bid': draw(st.one_of(_price, _nothing)),
                  'ask': draw(_anything)}
    return {'symbol': symbol, **{name: value for name, value in fields.items() if value is not _ABSENT}}


@st.composite
def answers_of_current_quotes(draw):
    rows = [draw(current_quotes(symbol)) for symbol in draw(st.lists(st.sampled_from(_SYMBOLS + ('WDS', '')), max_size=7))]
    return draw(st.sampled_from([{'data': rows}, {'data': rows, 'title': 'Snapshots'}, {'data': []}, {}, None,
                                 'IB Gateway is not connected', 42, rows,
                                 {'error': True, 'message': 'IB Gateway is not connected to IBKR servers'}]))


@_SETTINGS
@given(positions=positions_lists(), batch=answers_of_current_quotes())
def test_on_current_quotes_the_monitor_says_word_for_word_what_it_said_before(positions, batch):
    """Every alert - the judgements, their numbers, the degraded alert and the order
    they come in - is the old check's, whenever the answer is made of current quotes
    (or holds no quotes at all, in one of the ways the old check could take).

    What is NOT a current quote is exactly what the list further down is about: a
    last trade that is neither a price nor nothing, a previous close where there is
    no last trade, a bid that is neither a price nor nothing, an entry that is not a
    row, ``data`` that is not a list."""
    engine, _ = engine_tracking(positions, batch)
    assert check(engine) == the_check_as_it_was(dict(engine.TradingLoop._state['tracked_positions']), batch)


_single_current = st.one_of(
    st.sampled_from([None, 'timed out', 42, {}, {'error': True}, RuntimeError('no market data subscription')]),
    st.sampled_from(_SYMBOLS).flatmap(current_quotes).map(lambda row: {'data': row}))


@_SETTINGS
@given(positions=positions_lists(), singles=st.lists(_single_current, min_size=len(_SYMBOLS), max_size=len(_SYMBOLS)))
def test_on_current_quotes_the_fallback_says_what_it_said_before(positions, singles):
    single = {position[0]: answer for position, answer in zip(positions, singles)}
    failure = RuntimeError('snapshot-batch failed')
    engine, _ = engine_tracking(positions, failure, single)
    assert check(engine) == the_check_as_it_was(dict(engine.TradingLoop._state['tracked_positions']), failure, single)


# ---- the list of what changed: the old answer (from the reference) beside the new one

LONG = {'side': 'LONG', 'entry': 50.0, 'qty': 350, 'stop_pct': -1.5, 'add_pct': 2.0}
SHORT = {**LONG, 'side': 'SHORT'}
BLIND = NO_PRICE_LINE + 'BHP — stop-loss/target checks were SKIPPED for these positions this cycle (data outage?). ' \
                        'Verify prices manually.'
CANNOT = ' — stop-loss/target checks were SKIPPED for these positions this cycle. Untrack them and track them again ' \
         'with valid values (track_position).'


def _stop(now, pct, record='LONG 350', threshold='-1.5'):
    return f'STOP-LOSS BHP: {record}@50.00, now {now} ({pct}%). Threshold: {threshold}%. Consider closing.'


def _target(now, pct, record='LONG 350'):
    return f'TARGET-HIT BHP: {record}@50.00, now {now} ({pct}%). Threshold: +2.0%. Consider taking profit or adding.'


def _quote(**fields):
    return {'data': [{'symbol': 'BHP', **fields}]}


def _cannot(reason: str) -> str:
    return f'{NO_RECORD_LINE}BHP ({reason}){CANNOT}'


def _without(record: dict, name: str) -> dict:
    return {key: value for key, value in record.items() if key != name}


# (what it is, the record, the batch, the per-symbol answers, the old answer, the new answer)
CHANGED = [
    # -- it raised: now the position is named
    ('the helper timed out', LONG, {'data': None, 'error': 'timed out after 60s', 'timed_out': True}, None,
     TypeError, [BLIND]),
    ('the output was not JSON', LONG, {'data': 'Traceback ...', 'error': 'Failed to parse JSON'}, None,
     AttributeError, [BLIND]),
    ('one quote where a list belongs', LONG, {'data': {'symbol': 'BHP', 'last': 48.0}}, None, AttributeError, [BLIND]),
    ('entries that are not quotes', LONG, {'data': [None, 'BHP 48.00', 7]}, None, AttributeError, [BLIND]),
    ('a price that is text', LONG, _quote(last='n/a', close=50.0), None, ValueError, [BLIND]),
    ('a price that is a list', LONG, _quote(last=[48.0]), None, TypeError, [BLIND]),
    ('a symbol that cannot be a dict key', LONG, {'data': [{'symbol': ['BHP'], 'last': 48.0}]}, None, TypeError, [BLIND]),
    ('a number too large for a float', LONG, _quote(last=10 ** 400), None, OverflowError, [BLIND]),
    ('the fallback is answered with the timeout payload', LONG, RuntimeError('batch failed'),
     {'BHP': {'data': None, 'timed_out': True}}, AttributeError, [BLIND]),
    ('the fallback is answered with a list', LONG, RuntimeError('batch failed'),
     {'BHP': {'data': [{'symbol': 'BHP', 'last': 48.0}]}}, AttributeError, [BLIND]),
    # -- it judged on yesterday's close: now on the bid, or the position is named
    ('no last trade, a bid 10% lower, yesterday 50.00: silence became a stop', LONG,
     _quote(last=None, bid=45.0, close=50.0), None, [], [_stop('45.00', '-10.00')]),
    ('no last trade, a bid inside the thresholds, yesterday 40.00: a stop on yesterday became silence', LONG,
     _quote(last=None, bid=50.2, close=40.0), None, [_stop('40.00', '-20.00')], []),
    ("only yesterday's close, unchanged: silence became named", LONG, _quote(last=None, bid=None, close=50.0), None,
     [], [BLIND]),
    ("only yesterday's close, 20% lower: a stop on yesterday became named", LONG,
     _quote(last=None, bid=None, close=40.0), None, [_stop('40.00', '-20.00')], [BLIND]),
    ("only yesterday's close, 4% higher: a target on yesterday became named", LONG, _quote(close=52.0), None,
     [_target('52.00', '+4.00')], [BLIND]),
    ("a short and only yesterday's close, 4% higher: a stop on yesterday became named", SHORT, _quote(close=52.0), None,
     [_stop('52.00', '-4.00', 'SHORT 350')], [BLIND]),
    ("text for yesterday's close and a bid 10% lower: it raised, now a stop on the bid", LONG,
     _quote(last=None, close='n/a', bid=45.0), None, ValueError, [_stop('45.00', '-10.00')]),
    # -- it judged on something that is not a price
    ("IB's -1 for last and bid", LONG, _quote(last=-1, bid=-1), None, [_stop('-1.00', '-102.00')], [BLIND]),
    ('a negative last trade and a real bid', LONG, _quote(last=-3.0, bid=45.0), None, [_stop('-3.00', '-106.00')],
     [_stop('45.00', '-10.00')]),
    ('an infinite last trade', LONG, _quote(last=float('inf')), None, [_target('inf', '+inf')], [BLIND]),
    ('true for a last trade', LONG, _quote(last=True), None, [_stop('1.00', '-98.00')], [BLIND]),
    ('the text "0"', LONG, _quote(last='0'), None, [_stop('0.00', '-100.00')], [BLIND]),
    ('the text "nan": silence became named', LONG, _quote(last='nan'), None, [], [BLIND]),
    ("a bid that is IB's -1, with no last trade and no close", LONG, _quote(last=None, bid=-1), None,
     [_stop('-1.00', '-102.00')], [BLIND]),
    # -- it stopped at a NaN without looking at the bid behind it
    ('NaN for a last trade and a real bid: named became a stop', LONG, _quote(last=float('nan'), bid=45.0), None,
     [BLIND], [_stop('45.00', '-10.00')]),
    ('NaN for the previous close and a real bid: named became a stop', LONG,
     _quote(last=None, close=float('nan'), bid=45.0), None, [BLIND], [_stop('45.00', '-10.00')]),
    # -- "data" that is not a list prices nothing, a tuple included
    ('a tuple of quotes', LONG, {'data': ({'symbol': 'BHP', 'last': 48.0},)}, None, [_stop('48.00', '-4.00')], [BLIND]),
    # -- records: what a watchlist can hold (track_position stores what it is given), and what the check made of it
    # .. a side that is not LONG or SHORT was read as a short
    ("a side of 'SELL' was a short by accident", {**LONG, 'side': 'SELL'}, _quote(last=52.0), None,
     [_stop('52.00', '-4.00', 'SELL 350')], [_cannot("side 'SELL' is not LONG or SHORT")]),
    ("a side of 'long' was a short: a 4% fall was a target", {**LONG, 'side': 'long'}, _quote(last=48.0), None,
     [_target('48.00', '+4.00', 'long 350')], [_cannot("side 'long' is not LONG or SHORT")]),
    ("a side of 'BUY', 0.4% up: silence became named", {**LONG, 'side': 'BUY'}, _quote(last=50.2), None, [],
     [_cannot("side 'BUY' is not LONG or SHORT")]),
    ('a record without a side', _without(LONG, 'side'), _quote(last=48.0), None, KeyError,
     [_cannot('side None is not LONG or SHORT')]),
    # .. an entry that is not a finite number above 0
    ('an entry of 0', {**LONG, 'entry': 0.0}, _quote(last=48.0), None, ZeroDivisionError,
     [_cannot('entry 0.0 is not a finite number above 0')]),
    ('an entry that is not a number', {**LONG, 'entry': float('nan')}, _quote(last=48.0), None, [],
     [_cannot('entry nan is not a finite number above 0')]),
    ('an infinite entry: silence became named', {**LONG, 'entry': float('inf')}, _quote(last=48.0), None, [],
     [_cannot('entry inf is not a finite number above 0')]),
    ('a negative entry: a stop at -196% became named', {**LONG, 'entry': -50.0}, _quote(last=48.0), None,
     ['STOP-LOSS BHP: LONG 350@-50.00, now 48.00 (-196.00%). Threshold: -1.5%. Consider closing.'],
     [_cannot('entry -50.0 is not a finite number above 0')]),
    ('true for an entry: a target from an entry of 1.00 became named', {**LONG, 'entry': True}, _quote(last=48.0), None,
     ['TARGET-HIT BHP: LONG 350@1.00, now 48.00 (+4700.00%). Threshold: +2.0%. Consider taking profit or adding.'],
     [_cannot('entry True is not a finite number above 0')]),
    ('a record without an entry', _without(LONG, 'entry'), _quote(last=48.0), None, KeyError,
     [_cannot('entry None is not a finite number above 0')]),
    ('nothing for an entry', {**LONG, 'entry': None}, _quote(last=48.0), None, TypeError,
     [_cannot('entry None is not a finite number above 0')]),
    ('an entry too large for a float', {**LONG, 'entry': 10 ** 400}, _quote(last=48.0), None, OverflowError,
     [_cannot(f'entry {10 ** 400} is not a finite number above 0')]),
    # .. an entry that is text, and spells a number: the arithmetic raised on it, now it is read
    ('an entry that is text', {**LONG, 'entry': '50.0'}, _quote(last=48.0), None, TypeError, [_stop('48.00', '-4.00')]),
    # .. a record that is not a record
    ('a record that is not a dict', None, _quote(last=48.0), None, TypeError, [_cannot('the record is not a dict')]),
    # .. a record that cannot be evaluated and has no price either: it was named for the price, now for itself
    ("a side of 'BUY' and no price", {**LONG, 'side': 'BUY'}, {'data': []}, None, [BLIND],
     [_cannot("side 'BUY' is not LONG or SHORT")]),
    ('an entry of 0 and no price', {**LONG, 'entry': 0.0}, {'data': []}, None, [BLIND],
     [_cannot('entry 0.0 is not a finite number above 0')]),
    ('a record that is not a dict and no price', None, {'data': []}, None, [BLIND],
     [_cannot('the record is not a dict')]),
    # .. a threshold. One that is a NUMBER is not on this list, whatever number it is - an infinity, a NaN, a
    #    bool: it is compared as it stands, as it was (the two tests after this list). One that is no number
    #    raised where the move was compared with it - the stop; the target when the stop had not fired - and the
    #    record is named there; text that spells a number raised as well, and is read.
    ('a stop that is no number', {**LONG, 'stop_pct': None}, _quote(last=48.0), None, TypeError,
     [_cannot('stop_pct None is not a finite number')]),
    ('a record without a stop', _without(LONG, 'stop_pct'), _quote(last=48.0), None, KeyError,
     [_cannot('stop_pct None is not a finite number')]),
    ('a target that is no number, the stop not crossed', {**LONG, 'add_pct': None}, _quote(last=50.2), None, TypeError,
     [_cannot('add_pct None is not a finite number')]),
    ('a record without a target, the stop not crossed', _without(LONG, 'add_pct'), _quote(last=50.2), None, KeyError,
     [_cannot('add_pct None is not a finite number')]),
    ('a threshold that is text', {**LONG, 'stop_pct': '-1.5'}, _quote(last=48.0), None, TypeError,
     [_stop('48.00', '-4.00')]),
    ('a target that is text, reached', {**LONG, 'add_pct': '2.0'}, _quote(last=52.0), None, TypeError,
     [_target('52.00', '+4.00')]),
    ('a stop that is the text "nan": it raised, now it is never crossed', {**LONG, 'stop_pct': 'nan'},
     _quote(last=48.0), None, TypeError, []),
    # .. the quantity, which is only printed
    ('a record without a quantity', _without(LONG, 'qty'), _quote(last=48.0), None, KeyError,
     [_stop('48.00', '-4.00', 'LONG ?')]),
    ('a record without a quantity, at its target', _without(LONG, 'qty'), _quote(last=52.0), None, KeyError,
     [_target('52.00', '+4.00', 'LONG ?')]),
]


@pytest.mark.parametrize('record,batch,single,was,now', [row[1:] for row in CHANGED], ids=[row[0] for row in CHANGED])
def test_where_the_monitor_says_something_else_now_it_is_one_of_these(record, batch, single, was, now):
    """The whole list of what changed in the check's answers, one case each. ``was``
    is what the reference - the old check - answers for the case (alerts, or the
    exception it raised); ``now`` is the repaired check's answer.

    "Whole" is a claim, and it is held further down: every session of a generated
    sample that the two checks answer differently holds one of the things these
    rows show (``ON_THE_LIST``), and each of those things has a row here."""
    assert _was({'BHP': record}, batch, single) == was
    engine = load_loop_engine(helpers=Quotes(batch, single))
    engine.TradingLoop._state['tracked_positions']['BHP'] = record
    assert check(engine) == now and now != was


def test_a_stored_stop_of_zero_is_not_on_that_list():
    """A break-even stop (stop_pct 0: ``track_position`` stores one as it always
    did) is judged exactly as before."""
    record, batch = {**LONG, 'stop_pct': 0}, _quote(last=49.99)
    engine = load_loop_engine(helpers=Quotes(batch))
    engine.TradingLoop._state['tracked_positions']['BHP'] = record
    assert check(engine) == the_check_as_it_was({'BHP': record}, batch) == [_stop('49.99', '-0.02', threshold='0')]


def test_a_row_with_an_empty_symbol_is_not_on_that_list_either():
    """``track_position("", ...)`` is stored like any other call, so a position can
    be on the watchlist under an empty name - and a row can carry an empty symbol.
    Such a row is a quote that does not say what it quotes: it priced nothing in
    the old check and prices nothing now. The position is named (by the nothing
    it is tracked under) and is not judged on that row's 48.00 - word for word as
    before."""
    batch = {'data': [{'symbol': '', 'last': 48.0}]}
    engine = load_loop_engine(helpers=Quotes(batch))
    asyncio.run(engine.track_position('', 'LONG', 50.0, 350, -1.5, 2.0))
    assert engine.TradingLoop._state['tracked_positions'] == {'': LONG}
    assert check(engine) == the_check_as_it_was({'': LONG}, batch) == [BLIND.replace('BHP', '')]


@pytest.mark.parametrize('batch,was,now', [
    ({'data': [{'symbol': 265598, 'last': 48.0}]}, [_stop('48.00', '-4.00').replace('BHP', '265598')],
     [BLIND.replace('BHP', '265598')]),
    ({'data': []}, TypeError, [BLIND.replace('BHP', '265598')]),
], ids=['a row that names its symbol with the number: it was judged on it', 'no row: the old check raised'])
def test_one_more_difference_needs_a_watchlist_key_that_is_not_text(batch, was, now):
    """Not among the cases above, which all track BHP: a position tracked under the
    NUMBER 265598 (``track_position`` stores what it is given for a symbol).

    A row that names its symbol with that number priced the position in the old
    check, which judged it on that row. A row names a symbol in text or it names
    nothing, so now the position is named as unpriced. No quote command prints
    such a row - the CLI's JSON carries a symbol as text - and none can be
    started for a number at all (an argv is text), so through the real helper a
    position tracked under a number was never priced: the old check then raised
    TypeError where it joined the names of the positions it had no price for
    (measured with the engine file of f9255e8: "sequence item 0: expected str
    instance, int found"), for every position on the watchlist. Now it names
    the position by the number it is tracked under."""
    assert _was({265598: LONG}, batch) == was
    engine = load_loop_engine(helpers=Quotes(batch))
    asyncio.run(engine.track_position(265598, 'LONG', 50.0, 350, -1.5, 2.0))
    assert check(engine) == now


# ---- a threshold that is a number is NOT on the list: the old check's answer, kept
#
# decision needed: should a threshold that is NaN be named, and is an infinite threshold the way to say no target / no stop?

@pytest.mark.parametrize('record,last,alerts', THRESHOLDS_COMPARED_AS_THEY_STAND,
                         ids=[f'{_thresholds_of(record)} at {last}' for record, last, _ in
                              THRESHOLDS_COMPARED_AS_THEY_STAND])
def test_a_threshold_that_is_a_number_is_not_on_that_list_whatever_number_it_is(record, last, alerts):
    """decision needed: should a threshold that is NaN be named, and is an infinite
    threshold the way to say no target / no stop?

    An infinity, a NaN, a bool, an integer too large for a float - written into
    the watchlist as a threshold, each is compared as it stands, and a target
    that is no number at all is not looked at once the stop has fired. The table
    (tests/test_loop_engine_judgement.py) holds what the check of f9255e8
    answered for each row, measured with that commit's engine file - which
    returned every one of these answers. Here the three are held together: the
    measured answer, the reference's, and the repaired check's are the same
    alerts word for word, and the session holds nothing of the list."""
    batch = _quote(last=last)
    assert the_check_as_it_was({'BHP': record}, batch) == alerts
    engine = load_loop_engine(helpers=Quotes(batch))
    engine.TradingLoop._state['tracked_positions']['BHP'] = record
    assert check(engine) == alerts
    assert listed_in({'BHP': record}, batch) == set()


@pytest.mark.parametrize('position,last,alerts', TRACKED_WITH_A_THRESHOLD_THAT_IS_NOT_FINITE,
                         ids=[' '.join(repr(part) for part in position[1:]) + f' at {last}' for position, last, _ in
                              TRACKED_WITH_A_THRESHOLD_THAT_IS_NOT_FINITE])
def test_a_position_tracked_with_a_threshold_that_is_not_finite_is_not_on_that_list(position, last, alerts):
    """decision needed: should a threshold that is NaN be named, and is an infinite
    threshold the way to say no target / no stop?

    The same through ``track_position`` itself, which stores ``float("inf")``,
    ``float("-inf")``, ``float("nan")`` and the texts that spell them: a position
    tracked with a stop only, with a target only, with a threshold that is never
    crossed. What the check of f9255e8 answered for each call (measured with
    that commit's engine file, which returned every one), what the reference
    answers for the record the call leaves and what the repaired check answers
    are the same alerts, word for word."""
    batch = _quote(last=last)
    engine = load_loop_engine(helpers=Quotes(batch))
    asyncio.run(engine.track_position(*position))
    tracked = dict(engine.TradingLoop._state['tracked_positions'])
    assert the_check_as_it_was(tracked, batch) == alerts
    assert check(engine) == alerts
    assert listed_in(tracked, batch) == set()


# ---- that the list is whole

def _number_of(value):
    """What float() reads, a bool excepted - else None."""
    if isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError, OverflowError):
        return None


def _is_a_price(value) -> bool:
    """A finite number above zero that is not a bool."""
    number = _number_of(value)
    return number is not None and math.isfinite(number) and number > 0


def _threshold_of(value) -> tuple:
    """('a number', it as it stands) - an int, a float, a bool; ('text', the number
    it spells) - anything else float() reads; ('no number', None)."""
    if isinstance(value, (int, float)):
        return 'a number', value
    try:
        return 'text', float(value)
    except (TypeError, ValueError, OverflowError):
        return 'no number', None


def _what_a_row_is(row) -> set:
    """What one entry of an answer's list is to the two price chains. Nothing of the
    list when both read the same price from it: its last trade, when that is a
    price; else - with no previous close in the way - its bid when that is a
    price, or nothing at all."""
    if not isinstance(row, dict):
        return {'an entry that is no row'}
    found = set()
    last, close, bid = row.get('last'), row.get('close'), row.get('bid')
    if _is_a_price(last):
        read = last
    elif last:
        found.add('a last trade that is no price')
        read = last
    elif close:
        found.add("yesterday's close in the way")
        read = close
    else:
        if bid and not _is_a_price(bid):
            found.add('a bid that is no price')
        read = bid
    symbol = row.get('symbol', '')
    if symbol and not isinstance(symbol, str) and read:
        found.add('a symbol that is not text')                    # the old check priced a key that is no text by it
    return found


def _what_a_record_is(record, price) -> set:
    """What a tracked record is to the two checks, given the price both read for it
    (None: neither has one). A threshold counts only where the old check came to
    compare the position's move with it: the stop, and the target when the stop
    did not fire."""
    if not isinstance(record, dict):
        return {'a record that is not a dict'}
    if record.get('side') not in ('LONG', 'SHORT'):
        return {'a side that is not LONG or SHORT'}
    entry = record.get('entry')
    if not _is_a_price(entry):
        return {'an entry that is not a finite number above 0'}
    if price is None:
        return set()                                              # neither check looked at such a record any further
    found = set() if isinstance(entry, (int, float)) else {'an entry that is text'}
    own = own_move_pct(record['side'], _number_of(entry), price)
    for name, is_through in (('stop_pct', lambda at: own <= at), ('add_pct', lambda at: own >= at)):
        what, at = _threshold_of(record.get(name, _ABSENT))
        if what == 'no number':
            return found | {'a threshold that is no number'}
        if what == 'text':
            found.add('a threshold that is text')
        if is_through(at):
            return found | ({'a record without a quantity'} if 'qty' not in record else set())
    return found


def _entries_of(batch, single, symbols) -> tuple:
    """(the entries the old check went through for an answer, whether ``data`` was
    something else than a list)."""
    if isinstance(batch, BaseException):
        answers = [(single or {}).get(symbol) for symbol in symbols]
        return [answer['data'] for answer in answers if isinstance(answer, dict) and 'data' in answer], False
    data = batch.get('data', []) if isinstance(batch, dict) else []
    return (data, False) if isinstance(data, list) else ([], True)


def listed_in(tracked: dict, batch, single=None) -> set:
    """Everything of the list that a session holds: what is tracked, what
    ``snapshots_batch`` answered (an exception instance: it raised) and what
    ``snapshot`` answered per symbol. Decided from the session alone - no answer
    of either check is asked for."""
    entries, not_a_list = _entries_of(batch, single, list(tracked))
    found, prices = ({'data that is not a list'} if not_a_list else set()), {}
    for entry in entries:
        what = _what_a_row_is(entry)
        found |= what
        if what or not isinstance(entry.get('symbol', ''), str):
            continue
        read = entry.get('last') if _is_a_price(entry.get('last')) else entry.get('bid')
        if _is_a_price(read):
            prices[entry.get('symbol', '')] = _number_of(read)        # the price both checks read from the row
    for symbol, record in tracked.items():
        if not isinstance(symbol, str):
            found.add(BESIDE_THE_LIST)
        found |= _what_a_record_is(record, prices.get(symbol) if isinstance(symbol, str) and symbol else None)
    return found


# What a session can hold that is on the list: the thirteen things of which every row of CHANGED shows exactly
# one - and the one beside the list, which needs a watchlist key that is not text.
ON_THE_LIST = (
    'data that is not a list', 'an entry that is no row', 'a symbol that is not text',
    'a last trade that is no price', "yesterday's close in the way", 'a bid that is no price',
    'a record that is not a dict', 'a side that is not LONG or SHORT', 'an entry that is not a finite number above 0',
    'an entry that is text', 'a threshold that is no number', 'a threshold that is text', 'a record without a quantity')
BESIDE_THE_LIST = 'a key that is not text'


def test_every_row_of_the_list_shows_one_thing_of_it_and_every_thing_has_its_rows():
    """The rows and the things they show, held to each other: ``listed_in`` finds
    exactly one thing in the case of every row, each of the thirteen is shown by
    a row - most by several, the old answer differing - and the thing beside the
    list is found in both of its cases. (Neither check is asked anything here:
    what the check of f9255e8 answered for each row is the row's ``was``, held
    in the test of the rows.)"""
    shown = {}
    for name, record, batch, single, _, _ in CHANGED:
        (what,) = listed_in({'BHP': record}, batch, single)
        shown.setdefault(what, []).append(name)
    assert set(shown) == set(ON_THE_LIST) and len(ON_THE_LIST) == 13
    assert {what: len(rows) for what, rows in shown.items()} == {
        'data that is not a list': 4, 'an entry that is no row': 3, 'a symbol that is not text': 1,
        'a last trade that is no price': 10, "yesterday's close in the way": 8, 'a bid that is no price': 1,
        'a record that is not a dict': 2, 'a side that is not LONG or SHORT': 5,
        'an entry that is not a finite number above 0': 9, 'an entry that is text': 1,
        'a threshold that is no number': 4, 'a threshold that is text': 3, 'a record without a quantity': 2}
    assert listed_in({265598: LONG}, {'data': []}) == {BESIDE_THE_LIST}
    assert listed_in({265598: LONG}, {'data': [{'symbol': 265598, 'last': 48.0}]}) == {BESIDE_THE_LIST,
                                                                                    'a symbol that is not text'}


# What a watchlist can hold for a threshold: mostly a finite number of either sign; a number that is not finite, a
# bool, an integer too large for a float (each compared as it stands); text that spells a number; no number.
_STORED_THRESHOLDS = {
    'finite': st.floats(min_value=-12.0, max_value=12.0).map(lambda x: round(x, 2)),
    'a number all the same': st.sampled_from([0, -2, 3, float('nan'), float('inf'), float('-inf'), True, False,
                                              10 ** 400, -(10 ** 400)]),
    'text': st.sampled_from(['-1.5', '2.0', ' 3 ', 'nan', 'inf', '-inf']),
    'no number': st.sampled_from([None, _ABSENT, 'tight', '', [], [2.0]]),
}
_a_stored_threshold = st.sampled_from(['finite'] * 10 + ['a number all the same'] * 4 + ['text', 'no number']).flatmap(
    _STORED_THRESHOLDS.get)
_beside_a_price = st.fixed_dictionaries({}, optional={'bid': _anything, 'close': _anything, 'ask': _anything})
_no_price_but_something = st.sampled_from([-1, -48.25, float('nan'), float('inf'), True, 'n/a', '0', 'nan', [48.0],
                                           10 ** 400])


def _present(fields: dict) -> dict:
    return {name: value for name, value in fields.items() if value is not _ABSENT}


@st.composite
def watched(draw, symbol):
    """One tracked record and the entries of an answer that are about it. Mostly a
    position as ``track_position`` stores one - with thresholds of every kind a
    watchlist can hold - and a current quote near its entry, so that stops and
    targets are crossed; one time in a few, something of the list is put into the
    record or into its quote."""
    entry = draw(st.floats(min_value=1.0, max_value=500.0).map(lambda x: round(x, 2)))
    record = {'side': draw(st.sampled_from(['LONG', 'SHORT'])), 'entry': entry, 'qty': 350,
              'stop_pct': draw(_a_stored_threshold), 'add_pct': draw(_a_stored_threshold)}
    odd = draw(st.sampled_from([None] * 26 + ['side', 'entry', 'an entry in text', 'no quantity', 'quantity',
                                              'not a dict']))
    if odd == 'side':
        record['side'] = draw(st.sampled_from(['long', 'BUY', 'SELL', '', None, 1, _ABSENT]))
    elif odd == 'entry':
        record['entry'] = draw(st.sampled_from([0, 0.0, -50.0, float('nan'), float('inf'), True, None, _ABSENT, 'fifty',
                                                [50.0], 10 ** 400]))
    elif odd == 'an entry in text':
        record['entry'] = repr(entry)
    elif odd == 'no quantity':
        del record['qty']
    elif odd == 'quantity':
        record.update(qty=draw(st.sampled_from([None, 0, 'lots'])), entry=int(entry) + 1)
    record = _present(record)
    if odd == 'not a dict':
        record = draw(st.sampled_from([None, 'LONG 350@50.00', 7, [], ('LONG', 50.0)]))
    price = round(entry * draw(st.floats(min_value=0.88, max_value=1.12)), 4)
    quote = draw(st.sampled_from(['a last trade'] * 10 + ['a bid'] * 4 + ['no row'] * 2 + [
        'two rows', 'anything', 'a last trade that is no price', "yesterday's close in the way", 'a bid that is no price']))
    if quote == 'a last trade':
        rows = [_present({'symbol': symbol, 'last': price, **draw(_beside_a_price)})]
    elif quote == 'a bid':
        rows = [_present({'symbol': symbol, 'bid': price, 'last': draw(_nothing), 'close': draw(_nothing)})]
    elif quote == 'two rows':
        rows = [{'symbol': symbol, 'last': round(price * 1.03, 4)}, {'symbol': symbol, 'last': price}]
    elif quote == 'anything':
        rows = [draw(quote_rows(symbol))[0]]
    elif quote == 'a last trade that is no price':
        rows = [_present({'symbol': symbol, 'last': draw(_no_price_but_something),
                          'bid': draw(st.sampled_from([price, _ABSENT]))})]
    elif quote == "yesterday's close in the way":
        rows = [_present({'symbol': symbol, 'last': draw(_nothing),
                          'close': draw(st.sampled_from([round(price * 1.04, 4), round(price * 0.96, 4), 'n/a',
                                                         float('nan')])),
                          'bid': draw(st.sampled_from([price, _ABSENT]))})]
    elif quote == 'a bid that is no price':
        rows = [_present({'symbol': symbol, 'bid': draw(_no_price_but_something), 'last': draw(_nothing),
                          'close': draw(_nothing)})]
    else:
        rows = []
    return record, rows


@st.composite
def sessions(draw):
    """A watchlist and an answer of the quote helper, as (what is tracked, what
    ``snapshots_batch`` answered - an exception instance: it raised -, what
    ``snapshot`` answered per symbol). About a third of them hold nothing of the
    list."""
    symbols = draw(st.lists(st.sampled_from(_SYMBOLS), min_size=1, max_size=3, unique=True))
    if draw(st.integers(min_value=0, max_value=14)) == 0:
        symbols.append(265598)                                    # a key that is not text: beside the list
    tracked, entries = {}, []
    for symbol in symbols:
        tracked[symbol], rows = draw(watched(symbol))
        entries += rows
    if draw(st.integers(min_value=0, max_value=11)) == 0:
        entries += draw(st.lists(st.one_of(_not_a_row, nameless_rows()), min_size=1, max_size=2))
    entries = list(draw(st.permutations(entries)))
    shape = draw(st.sampled_from(['a list'] * 7 + ['not a list', 'the fallback', 'the fallback']))
    if shape == 'a list':
        return tracked, draw(st.sampled_from([{'data': entries}, {'data': entries, 'title': 'Snapshots'}])), None
    if shape == 'not a list':
        return tracked, draw(st.sampled_from(_answers_without_a_list(entries))), None
    single = {}
    for symbol in symbols:
        own = [entry for entry in entries if isinstance(entry, dict) and entry.get('symbol') == symbol]
        its_quote = {'data': own[-1]} if own else None
        single[symbol] = draw(st.one_of(*[st.just(its_quote)] * 4, _single_answers.map(lambda pair: pair[0])))
    return tracked, RuntimeError('snapshot-batch failed'), single


def _both_answers(tracked: dict, batch, single) -> tuple:
    """(what the reference - the old check - answers, what the repaired check
    answers) for one session."""
    engine = load_loop_engine(helpers=Quotes(batch, single))
    engine.TradingLoop._state['tracked_positions'].update(tracked)
    return _was(tracked, batch, single), check(engine)


def _about_this_position_only(symbol, batch, single) -> tuple:
    """The answer with every row that names ANOTHER symbol in text taken out - so
    that what is asked is about one position and nothing beside it."""
    if isinstance(batch, BaseException):
        return batch, {symbol: (single or {}).get(symbol)}
    if not (isinstance(batch, dict) and isinstance(batch.get('data'), list)):
        return batch, None
    kept = [entry for entry in batch['data']
            if not (isinstance(entry, dict) and isinstance(entry.get('symbol'), str) and entry['symbol'] != symbol)]
    return {**batch, 'data': kept}, None


def _a_sample_that_is_the_same_in_every_process(monkeypatch) -> None:
    """``derandomize`` alone does not fix a sample. Hypothesis takes about one drawn
    value in twenty from a pool of constants, and part of that pool is every literal
    in the source of every module of this repository that the PROCESS has imported
    (``hypothesis.internal.conjecture.providers``): the sample is fixed for one set
    of imported modules, not for one test. Measured 2026-12-15 for the sample below:
    'data that is not a list' was drawn 27 times with this file run alone; 19, 12,
    15 and 20 times after the import of four other sets of test files; and 0 times
    after the import - nothing more - of the 70 files that ran before this one in
    one process of a full run of the suite, where the test failed (and passed
    alone). For the rest of the test that part of the pool is empty, whatever has
    been imported; the constants Hypothesis brings itself are drawn as ever. (Two
    names inside Hypothesis: one that is gone after an upgrade fails here by name.)"""
    from hypothesis.internal.cache import LRUCache
    from hypothesis.internal.conjecture import providers
    monkeypatch.setattr(providers, '_get_local_constants', lambda: providers.Constants())
    monkeypatch.setattr(providers, 'CONSTANTS_CACHE', LRUCache(1024))  # what it holds was filtered from the old pool


def test_the_sessions_drawn_below_are_of_every_kind_in_numbers(monkeypatch):
    """The property below says "the same answer unless ..." and "no alert is lost":
    it is worth its strategy only if that draws, in numbers, sessions that hold
    nothing of the list, sessions that hold each thing of it, and positions whose
    thresholds are not finite numbers that the old check judged (the reference
    gives a STOP-LOSS or a TARGET-HIT for them). Counted over a fixed sample of
    the same strategy."""
    _a_sample_that_is_the_same_in_every_process(monkeypatch)
    seen = {'nothing of the list': 0, 'a threshold that is not finite, judged by the old check': 0,
            'answered differently': 0, **{what: 0 for what in ON_THE_LIST + (BESIDE_THE_LIST,)}}

    @settings(max_examples=600, deadline=None, database=None, derandomize=True)
    @given(session=sessions())
    def sample(session):
        tracked, batch, single = session
        listed = listed_in(tracked, batch, single)
        seen['nothing of the list'] += not listed
        for what in listed:
            seen[what] += 1
        was, now = _both_answers(tracked, batch, single)
        seen['answered differently'] += was != now
        for symbol, record in tracked.items():
            if isinstance(was, list) and isinstance(record, dict) and any(
                    isinstance(record.get(name), float) and not math.isfinite(record[name])
                    for name in ('stop_pct', 'add_pct')):
                seen['a threshold that is not finite, judged by the old check'] += any(
                    alert.split(':')[0] in (f'STOP-LOSS {symbol}', f'TARGET-HIT {symbol}') for alert in was)

    sample()
    assert seen['nothing of the list'] >= 100 and seen['answered differently'] >= 150, seen
    assert seen['a threshold that is not finite, judged by the old check'] >= 10, seen
    assert all(seen[what] >= 5 for what in ON_THE_LIST + (BESIDE_THE_LIST,)), seen


@_SETTINGS
@given(session=sessions())
def test_every_difference_from_the_old_check_is_on_the_list_and_no_alert_on_a_current_price_is_lost(session):
    """The repaired check against the check of f9255e8 (the reference), over
    generated sessions - watchlists of every record a watchlist can hold, answers
    of every shape. Three statements, each about every session:

    1. THE LIST IS WHOLE. A session that holds nothing of the list is answered
       word for word alike - the judgements, the degraded alert, their order. So
       wherever the two answers differ, the session holds something the rows of
       CHANGED show.

    2. NO ALERT ON A CURRENT PRICE IS LOST. Where the old check returned, every
       STOP-LOSS and TARGET-HIT it gave for a position whose side is LONG or
       SHORT, whose entry is a finite number above zero and whose quote is one
       both checks read the same price from, is in the repaired check's answer,
       word for word - whatever its thresholds are (an infinity, a NaN, a bool; a
       target that is no number, the stop crossed) and whatever else the session
       holds. This is the statement the first version of the repair broke: it
       named a position tracked with a stop only (``add_pct=float("inf")``) and
       never judged it.

    3. THE SAME, POSITION BY POSITION. Each position asked alone - on the answer
       with the rows of the other symbols taken out - is answered alike unless
       something of the list is in what is left.

    (Measured beside this, in scratch, with the engine FILE of f9255e8 in the
    reference's place: statements 1 and 2 over 120,000 sessions of the review's
    two generators, six seeds; statement 3 over the 30,488 positions of 12,000
    more of their sessions, 18,010 of which hold nothing of the list when asked
    alone.)"""
    tracked, batch, single = session
    was, now = _both_answers(tracked, batch, single)

    if not listed_in(tracked, batch, single):
        assert now == was

    if isinstance(was, list):
        entries, _ = _entries_of(batch, single, list(tracked))
        for symbol, record in tracked.items():
            its_rows = [entry for entry in entries if entry.get('symbol', '') == symbol]
            if not (isinstance(symbol, str) and isinstance(record, dict) and record.get('side') in ('LONG', 'SHORT')
                    and _is_a_price(record.get('entry')) and its_rows and not any(map(_what_a_row_is, its_rows))):
                continue
            for alert in was:
                if alert.split(':')[0] in (f'STOP-LOSS {symbol}', f'TARGET-HIT {symbol}'):
                    assert alert in now

    for symbol, record in tracked.items():
        alone = {symbol: record}
        its_batch, its_single = _about_this_position_only(symbol, batch, single)
        if not listed_in(alone, its_batch, its_single):
            was_alone, now_alone = _both_answers(alone, its_batch, its_single)
            assert now_alone == was_alone


# =========================================================================== 4. a track_position call and an order in one block

async def _the_cell(code, names):
    result = eval(code, names)                    # a cell with a top-level await compiles to a coroutine
    if inspect.isawaitable(result):
        await result


def run_block(session, source: str):
    """One helpers block, run as the runtime runs what the model wrote: ONE cell of
    Python with the names a block has (``MMRHelpers``, ``TradingLoop``,
    ``track_position``), its statements in order and nothing caught between them.
    Returns None when the block ran to its end - else the exception that ended it,
    after which the statements below the one that raised were not run. What the
    block prints is kept (``session.printed``)."""
    names = {'MMRHelpers': session.module.MMRHelpers, 'TradingLoop': session.loop,
             'track_position': session.engine.track_position,
             'print': lambda *parts: session.printed.append(' '.join(str(part) for part in parts))}
    code = compile(textwrap.dedent(source), '<helpers block>', 'exec', flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
    try:
        asyncio.run(_the_cell(code, names))
    except Exception as error:
        return error
    return None


COVER_50 = [('BUY', 50.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'STK', 'Submitted')]
SELL_50 = [('SELL', 50.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'STK', 'Submitted')]
STOP_AT_9 = [('SELL', 100.0, 'STP', 9.0, 'GTC', '|mmr:protective', 'STK', 'Submitted')]
TRACKED_LONG_100 = ('AUDIT', 'LONG', 10.0, 100, -1.5, 2.0)

# name -> (the signed holding, what was tracked before, the blocks, how each ended (None: it ran to its end; else
#          the words of the exception that ended it), what is at the broker afterwards, the order entries called,
#          the one command that changed anything, the watchlist afterwards)
#
# Every row is what the tree this unit STARTED from (f9255e8) does with the same blocks: the scenarios r01, r02,
# r20, r04, r21 and r03 of the review of 2026-12-14, run there through the same stack. The first three are the
# ones in which a `track_position` that raises for what it used to store kept an order from the broker.
BLOCKS = {
    'a short tracked by the side of the order that opened it, then covered': (
        -50, None,
        ['''
         await track_position("AUDIT", "SELL", 10.0, 50)
         await MMRHelpers.buy("AUDIT", market=True, quantity=50)
         '''],
        [None], COVER_50, ['place_order_simple'], ('buy', None),
        {'AUDIT': {'side': 'SELL', 'entry': 10.0, 'qty': 50, 'stop_pct': -1.5, 'add_pct': 2.0}}),
    'the stop of what is kept moved to break-even, then half sold': (
        100, TRACKED_LONG_100,
        ['''
         await track_position("AUDIT", "LONG", 10.0, 50, stop_pct=0, add_pct=4.0)
         await MMRHelpers.sell("AUDIT", market=True, quantity=50)
         '''],
        [None], SELL_50, ['place_order_simple'], ('sell', None),
        {'AUDIT': {'side': 'LONG', 'entry': 10.0, 'qty': 50, 'stop_pct': 0.0, 'add_pct': 4.0}}),
    'a long tracked by the side of the order that opened it, then protected': (
        100, None,
        ['''
         await track_position("AUDIT", "BUY", 10.0, 100)
         await MMRHelpers.cli("protect AUDIT --stop 9.0")
         '''],
        [None], STOP_AT_9, ['place_standalone_order'], ('protect', None),
        {'AUDIT': {'side': 'BUY', 'entry': 10.0, 'qty': 100, 'stop_pct': -1.5, 'add_pct': 2.0}}),
    # The same statements where an exception could not reach the order: the order first; a block each.
    'half sold first, then the stop moved to break-even': (
        100, TRACKED_LONG_100,
        ['''
         await MMRHelpers.sell("AUDIT", market=True, quantity=50)
         await track_position("AUDIT", "LONG", 10.0, 50, stop_pct=0, add_pct=4.0)
         '''],
        [None], SELL_50, ['place_order_simple'], ('sell', None),
        {'AUDIT': {'side': 'LONG', 'entry': 10.0, 'qty': 50, 'stop_pct': 0.0, 'add_pct': 4.0}}),
    'a short tracked by the side of the order that opened it in one block, covered in the next': (
        -50, None,
        ['await track_position("AUDIT", "SELL", 10.0, 50)',
         'await MMRHelpers.buy("AUDIT", market=True, quantity=50)'],
        [None, None], COVER_50, ['place_order_simple'], ('buy', None),
        {'AUDIT': {'side': 'SELL', 'entry': 10.0, 'qty': 50, 'stop_pct': -1.5, 'add_pct': 2.0}}),
    # TODAY, as found and not endorsed: a call track_position has ALWAYS raised on (its int() does not read
    # "100.0") ends its block in the same way, and the close written after it is not sent. It is here because it
    # is the mechanism: what a refusal by exception costs is what this call has always cost.
    'TODAY: a quantity typed as text with a fraction ends the block, and the close after it is not sent': (
        100, None,
        ['''
         await track_position("AUDIT", "LONG", 10.0, "100.0")
         await MMRHelpers.cli("close AUDIT --yes")
         '''],
        ["ValueError: invalid literal for int() with base 10: '100.0'"], [], [], None, {}),
}


@pytest.mark.parametrize('name', list(BLOCKS))
def test_an_order_written_after_a_track_position_call_in_one_block_is_at_the_broker_as_before(tmp_path, name):
    """The blocks of the review, as the model writes them. In each: every block
    ended as written down, the broker holds exactly the orders written down - the
    cover, the partial exit, the protective stop - nothing was cancelled there, the
    order entry was called for that order and for nothing else, and the watchlist
    holds what ``track_position`` was given."""
    held, before, blocks, endings, orders, entries, command, watchlist = BLOCKS[name]
    session = Session(tmp_path, stock(), held)
    if before:
        session.track(*before)
    ended = [run_block(session, source) for source in blocks]

    assert [None if error is None else f'{type(error).__name__}: {error}' for error in ended] == endings
    assert session.at_the_broker() == orders and session.cancelled_at_the_broker() == []
    assert session.rpc.more_than_reads == entries
    assert session.commands() == ([command] if command else [])
    assert session.loop._state['tracked_positions'] == watchlist


def what_track_position_did(config: dict, watchlist: dict, symbol, side, entry, qty, stop_pct=None, add_pct=None):
    """``TradingLoop.track_position`` as it stood before fix unit U18 (base commit
    f9255e8), transcribed statement for statement over ``watchlist``. Raises
    where it raised, and prints the confirmation it printed."""
    if stop_pct is None:
        stop_pct = config.get("monitor_stop_pct", -1.5)
    if add_pct is None:
        add_pct = config.get("monitor_add_pct", 2.0)
    watchlist[symbol] = {
        "side": side.upper(),
        "entry": float(entry),
        "qty": int(qty),
        "stop_pct": float(stop_pct),
        "add_pct": float(add_pct),
    }
    print(f"[Position Monitor] Tracking {symbol} {side} {qty}@{entry} "
          f"(stop: {stop_pct}%, add: {add_pct}%)")


def _how_it_ended(call) -> tuple:
    """('returned', what it printed) - or ('raised', the exception's type, its
    words, what it had printed)."""
    printed = io.StringIO()
    try:
        with contextlib.redirect_stdout(printed):
            call()
    except Exception as error:
        return 'raised', type(error).__name__, str(error), printed.getvalue()
    return 'returned', printed.getvalue()


_a_number = st.one_of(
    st.floats(min_value=-1e6, max_value=1e6), st.integers(min_value=-10 ** 6, max_value=10 ** 6),
    st.floats(min_value=-1e6, max_value=1e6).map(repr), st.integers(min_value=-10 ** 6, max_value=10 ** 6).map(str),
    st.sampled_from([0, 0.0, -0.0, 0.4, 1, 350, 350.9, -1.5, 2.0, float('nan'), float('inf'), float('-inf'), True, False,
                     '100.0', '350.9', '1e3', ' 50.15 ', '0', 'nan', 'inf', '', 'n/a', 'lots', [], [350], {}, b'350',
                     10 ** 400, 2 ** 70, Decimal('350.9'), Fraction(201, 4), None]))
_calls = st.fixed_dictionaries({
    'symbol': st.sampled_from(['BHP', 'PLS', 'BRK B', '0700', 'bhp', '', None, 265598, 4.5, True, ('BHP',), ['BHP']]),
    'side': st.one_of(st.sampled_from(['LONG', 'SHORT', 'long', 'Short', 'buy', 'SELL', 'BUY', 'long ', ' LONG', '',
                                       'LONGS', None, 1, True, ['LONG'], b'long']), st.text(max_size=6)),
    'entry': _a_number,
    'qty': _a_number,
    'stop_pct': st.one_of(_a_number, st.none()),              # None: the configured default
    'add_pct': st.one_of(_a_number, st.none()),
})


def test_the_calls_drawn_below_return_and_raise_in_numbers(monkeypatch):
    """A property that says "raises exactly when ..." is worth its strategy only if
    that draws calls that return AND calls that raise, in numbers. Counted on the
    transcription, over a fixed sample of the same strategy."""
    _a_sample_that_is_the_same_in_every_process(monkeypatch)
    ended = []

    @settings(max_examples=300, deadline=None, database=None, derandomize=True)
    @given(call=_calls)
    def sample(call):
        ended.append(_how_it_ended(lambda: what_track_position_did({}, {}, **call))[0])

    sample()
    assert ended.count('returned') >= 60 and ended.count('raised') >= 60, (ended.count('returned'),
                                                                          ended.count('raised'))


@_SETTINGS
@given(call=_calls, by_its_class=st.booleans(),
       configured=st.sampled_from([{}, {'monitor_stop_pct': 0}, {'monitor_add_pct': -2.0}, {'monitor_stop_pct': 'tight'},
                                   {'monitor_stop_pct': _ABSENT}, {'monitor_add_pct': _ABSENT},
                                   {'monitor_stop_pct': _ABSENT, 'monitor_add_pct': _ABSENT}]))
def test_track_position_returns_or_raises_exactly_as_it_did_before_the_unit(call, by_its_class, configured):
    """The general statement, of which the blocks above are instances. For EVERY
    call - any symbol, any side, any numbers, typed or left to the configured
    defaults (or, where the configuration has none, to the engine's own -1.5 and
    2.0), through the class or through the module's function: it raises
    exactly when the call as it stood before the unit raised, with the same
    exception, and otherwise the watchlist is exactly what that call left and the
    confirmation it prints is that call's, word for word. A block ends at a
    ``track_position`` call where it always ended, and nowhere else."""
    engine = load_loop_engine()
    engine.TradingLoop.config.update(configured)
    for key in [key for key, value in configured.items() if value is _ABSENT]:
        del engine.TradingLoop.config[key]
    held = {'BHP': {'side': 'SHORT', 'entry': 51.0, 'qty': 200, 'stop_pct': -3.0, 'add_pct': 4.0}}
    engine.TradingLoop._state['tracked_positions'].update({symbol: dict(record) for symbol, record in held.items()})
    reference = {symbol: dict(record) for symbol, record in held.items()}
    track = engine.TradingLoop.track_position if by_its_class else engine.track_position

    now = _how_it_ended(lambda: asyncio.run(track(**call)))
    then = _how_it_ended(lambda: what_track_position_did(engine.TradingLoop.config, reference, **call))

    assert now == then
    assert repr(engine.TradingLoop._state['tracked_positions']) == repr(reference)     # repr: a NaN equals itself


# What the documented domain of ``track_position`` excludes and the call has always stored: (what it is, the
# arguments after the symbol, for a position of 100 from 10.00 on the given side). Each of them was refused by
# exception in the version of this unit that was reviewed.
STORED_ALL_THE_SAME = {
    'the side of the order that opened it': lambda side: ('BUY' if side == 'LONG' else 'SELL', 10.0, 100),
    'a side with a blank after it': lambda side: (side + ' ', 10.0, 100),
    'an entry of zero': lambda side: (side, 0, 100),
    'a quantity of zero': lambda side: (side, 10.0, 0),
    'a break-even stop': lambda side: (side, 10.0, 100, 0, 4.0),
    'a target that is not a gain': lambda side: (side, 10.0, 100, -1.5, 0),
}


@pytest.mark.parametrize('call_name', list(STORED_ALL_THE_SAME))
@pytest.mark.parametrize('exit_name', list(EXITS))
def test_every_exit_written_after_such_a_call_in_the_same_block_reaches_the_broker_as_written(tmp_path, exit_name,
                                                                                            call_name):
    """The same for every exit of the table - on four instrument types, of longs and
    of shorts, the reduction half of a sell that crosses zero and an exit that
    cancels a working stop among them - each written directly after a
    ``track_position`` call the documented domain excludes, in ONE block (one
    coroutine, nothing caught between the two statements): the call returns, the
    position is on the watchlist, and the exit is at the broker exactly as it is
    written down for that exit on its own."""
    make, held, ask, command, orders, cancelled, options = EXITS[exit_name]
    contract = make()
    session = Session(tmp_path, contract, held, approval_required=options.get('approval_required', False))
    if 'before' in options:
        options['before'](session)
    call = (contract.symbol, *STORED_ALL_THE_SAME[call_name]('LONG' if held > 0 else 'SHORT'))

    async def block():
        await session.engine.track_position(*call)
        await ask(session.module.MMRHelpers, contract)

    asyncio.run(block())

    assert session.at_the_broker() == orders and session.cancelled_at_the_broker() == cancelled
    assert session.commands() == [command] and session.rpc.more_than_reads == ['place_order_simple']
    assert list(session.loop._state['tracked_positions']) == [contract.symbol]


# ---- the check and the hook, called by a block
#
# The other two calls of the engine that the unit changed and a block can make. (Both are private - an underscore -
# and no document tells the model to make either; a block can all the same.) Here the unit DOES change what a
# block leaves at the broker, and what a block did before is produced, not remembered: the monitor of f9255e8
# is put back into the session's engine and the same block is run in the same account.

ENGINE_IS = ('as it was at f9255e8', 'as it is')


def the_monitor_as_it_was(session) -> None:
    """Put the position monitor of f9255e8 back into ``session``'s engine.

    The check is the transcription of part 3 (``the_check_as_it_was``), asked
    through the session's helpers as the old check asked them: the batch, and the
    quotes symbol by symbol only when the batch call RAISED. The hook is the
    engine's own with the one thing the unit put into it undone - it awaited the
    check with nothing around it, so an exception of the check leaves the hook
    and nothing is injected.

    (That the two together do what the engine FILE of f9255e8 does was measured
    with that file in the engine's place and nothing put back: every block of
    this part and of the next ended the same way, printed the same and left the
    same orders at the broker.)"""
    loop, helpers = session.loop, session.module.MMRHelpers
    the_hook_as_it_is = loop._loop_hook

    async def check(cls):
        tracked = cls._state['tracked_positions']
        venue = {'exchange': cls.config.get('exchange', ''), 'currency': cls.config.get('currency', '')}
        batch, single = None, {}
        if tracked:
            try:
                batch = await helpers.snapshots_batch(list(tracked), **venue)
            except Exception as error:
                batch = error
                for symbol in tracked:
                    try:
                        single[symbol] = await helpers.snapshot(symbol, **venue)
                    except Exception as failed:
                        single[symbol] = failed
        return the_check_as_it_was(tracked, batch, single)

    async def hook(cls, ctx):
        left_the_check = []

        async def unguarded(cls):
            try:
                return await check(cls)
            except Exception as error:
                left_the_check.append(error)
                raise

        cls._check_tracked_positions = classmethod(unguarded)
        try:
            result = await the_hook_as_it_is(ctx)
        finally:
            cls._check_tracked_positions = classmethod(check)
        if left_the_check:
            raise left_the_check[0]
        return result

    loop._check_tracked_positions, loop._loop_hook = classmethod(check), classmethod(hook)


def other_stock():
    """A second instrument for the account: OTHER, beside AUDIT."""
    return Stock('OTHER', 'SMART', 'USD', conId=150)


def left(ended, at_the_broker, cancelled=(), entries=(), commands=(), printed=()) -> dict:
    """What a block left behind: how it ended (None: it ran to its end; else the
    words of the exception that ended it), every order at the broker as it stands
    there, the order ids cancelled there, the entries of trader_service that were
    called, the commands that change something, and what the block printed."""
    return {'the block ended': ended, 'at the broker': list(at_the_broker), 'cancelled at the broker': list(cancelled),
            'entries called': list(entries), 'commands that change something': list(commands),
            'the block printed': list(printed)}


def scene(block, *, was, now, held=100, make=stock, tracked=(TRACKED_LONG_100,), quotes=TIMED_OUT, beside=(), stops=(),
          approval_required=False, gate_enabled=False, no_quote_at_the_trader=False) -> dict:
    """One block, the account and the monitor it runs in, and what it leaves: with
    the monitor as it was at f9255e8 (``was``) and as it is (``now``).

    ``held`` of the instrument ``make()`` and, ``beside`` it, (instrument maker,
    signed quantity) each; ``stops`` are working at the broker before the block:
    (instrument maker, action, quantity, trigger) each; ``tracked`` are the
    ``track_position`` calls made before it; ``quotes`` is what the quote commands
    answer."""
    return dict(block=block, was=was, now=now, held=held, make=make, tracked=tracked, quotes=quotes, beside=beside,
                stops=stops, approval_required=approval_required, gate_enabled=gate_enabled,
                no_quote_at_the_trader=no_quote_at_the_trader)


def what_the_block_left(tmp_path, the_scene: dict, engine_is: str) -> dict:
    """Run the scene's block - through the real helper, CLI, SDK, RPC handler and
    Trader, as everywhere in this file - and report what it left."""
    contract = the_scene['make']()
    session = Session(tmp_path, contract, the_scene['held'], approval_required=the_scene['approval_required'],
                      gate_enabled=the_scene['gate_enabled'],
                      beside=[(make_other(), quantity) for make_other, quantity in the_scene['beside']])
    for make_it, action, quantity, trigger in the_scene['stops']:
        assert run(session.api.place_standalone_order(make_it(), action, quantity, 'STP', aux_price=trigger)).is_success()
    if the_scene['no_quote_at_the_trader']:
        GATE_STATES['no quote'](session.trader, contract, 0.0)
    for position in the_scene['tracked']:
        session.track(*position)
    session.quotes = the_scene['quotes']
    if engine_is == ENGINE_IS[0]:
        the_monitor_as_it_was(session)

    ended = run_block(session, the_scene['block'])

    commands = session.commands()
    assert set(commands) <= QUOTE_COMMANDS | STATE_CHANGING_COMMANDS
    return left(None if ended is None else f'{type(ended).__name__}: {ended}', session.at_the_broker(),
                session.cancelled_at_the_broker(), session.rpc.more_than_reads,
                [command for command in commands if command in STATE_CHANGING_COMMANDS], session.printed)


def _cancelled(order: tuple) -> tuple:
    return (*order[:-1], 'Cancelled')


STOP_UNDER_THE_LONG = ('SELL', 100.0, 'STP', 9.0, 'GTC', '|mmr:protective', 'STK', 'Submitted')
STOP_OVER_THE_SHORT = ('BUY', 50.0, 'STP', 77.0, 'GTC', '|mmr:protective', 'STK', 'Submitted')
CLOSE_OF_THE_LONG = ('SELL', 100.0, 'MKT', None, 'DAY', 'global|mmr:simple', 'STK', 'Submitted')
NOT_ITERABLE = "TypeError: 'NoneType' object is not iterable"       # the old check on the helper's timeout answer

# Where the call RETURNS now and RAISED at f9255e8, the block runs on, and EVERY statement written after the
# call is executed where it was not - whatever it is. name -> the scene.
RUNS_ON = {
    'the check, then the cover of a short': scene(
        '''
        alerts = await TradingLoop._check_tracked_positions()
        await MMRHelpers.buy("AUDIT", market=True, quantity=50)
        ''',
        held=-50, tracked=[('AUDIT', 'SHORT', 10.0, 50)],
        was=left(NOT_ITERABLE, []),
        now=left(None, COVER_50, entries=['place_order_simple'], commands=[('buy', None)])),
    'the hook, then the cover of a short': scene(
        '''
        from types import SimpleNamespace
        await TradingLoop._loop_hook(SimpleNamespace(messages=[]))
        await MMRHelpers.buy("AUDIT", market=True, quantity=50)
        ''',
        held=-50, tracked=[('AUDIT', 'SHORT', 10.0, 50)],
        was=left(NOT_ITERABLE, []),
        now=left(None, COVER_50, entries=['place_order_simple'], commands=[('buy', None)])),
    'the hook, then the cover of a short future, when no quote command can answer': scene(
        '''
        from types import SimpleNamespace
        await TradingLoop._loop_hook(SimpleNamespace(messages=[]))
        await MMRHelpers.buy("AUDITF", sectype="FUT", market=True, quantity=2)
        ''',
        make=future, held=-2, tracked=[('AUDITF', 'SHORT', 5.0, 2)], quotes=NO_BATCH_AND_NO_QUOTE,
        was=left("AttributeError: 'NoneType' object has no attribute 'get'", []),
        now=left(None, [('BUY', 2.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'FUT', 'Submitted')],
                 entries=['place_order_simple'], commands=[('buy', None)])),
    'the check, then `close` beside a working stop, trader_service itself without a quote': scene(
        '''
        alerts = await TradingLoop._check_tracked_positions()
        await MMRHelpers.cli("close AUDIT --yes")
        ''',
        stops=[(stock, 'SELL', 100, 9.0)], no_quote_at_the_trader=True,
        was=left(NOT_ITERABLE, [STOP_UNDER_THE_LONG]),
        now=left(None, [_cancelled(STOP_UNDER_THE_LONG), CLOSE_OF_THE_LONG], cancelled=[1],
                 entries=['place_order_simple'], commands=[('close', None)])),
    'the check says it is blind, and the block puts a stop in at the broker because it does': scene(
        '''
        alerts = await TradingLoop._check_tracked_positions()
        if any(alert.startswith("MONITORING DEGRADED") for alert in alerts):
            await MMRHelpers.cli("protect AUDIT --stop 9.0")
        ''',
        was=left(NOT_ITERABLE, []),
        now=left(None, [STOP_UNDER_THE_LONG], entries=['place_standalone_order'], commands=[('protect', None)])),
    # ---- not exits: what else a block can hold after the call
    "the check, then the agent's own cancel-all: two working protective stops are cancelled": scene(
        '''
        alerts = await TradingLoop._check_tracked_positions()
        await MMRHelpers.cancel_all()
        ''',
        beside=[(other_stock, -50)], stops=[(stock, 'SELL', 100, 9.0), (other_stock, 'BUY', 50, 77.0)],
        tracked=[TRACKED_LONG_100, ('OTHER', 'SHORT', 70.0, 50)], quotes=NOT_JSON,
        was=left("AttributeError: 'str' object has no attribute 'get'", [STOP_UNDER_THE_LONG, STOP_OVER_THE_SHORT]),
        now=left(None, [_cancelled(STOP_UNDER_THE_LONG), _cancelled(STOP_OVER_THE_SHORT)], cancelled=[1, 2],
                 entries=['cancel_all'], commands=[('cancel-all', None)])),
    'the check, then an opening order where opening needs an approved proposal: refused at the server': scene(
        '''
        alerts = await TradingLoop._check_tracked_positions()
        await MMRHelpers.buy("AUDIT", market=True, quantity=10)
        ''',
        held=0, approval_required=True,
        was=left(NOT_ITERABLE, []),
        now=left(None, [], entries=['place_order_simple'], commands=[('buy', None)])),
    'the check, then an opening order that the gates pass: placed': scene(
        '''
        alerts = await TradingLoop._check_tracked_positions()
        await MMRHelpers.buy("AUDIT", market=True, quantity=10)
        ''',
        held=0, gate_enabled=True,
        was=left(NOT_ITERABLE, []),
        now=left(None, [('BUY', 10.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'STK', 'Submitted')],
                 entries=['place_order_simple'], commands=[('buy', None)])),
}


@pytest.mark.parametrize('engine_is', ENGINE_IS)
@pytest.mark.parametrize('name', list(RUNS_ON))
def test_a_block_that_calls_the_check_or_the_hook_runs_on_where_an_exception_used_to_end_it(tmp_path, name,
                                                                                         engine_is):
    """With no quote to be had - the quote helper timing out, or its command
    printing no JSON - the check of f9255e8 raised, out of itself and out of the
    hook, and a block that called either ended there: nothing written after the
    call was run. The repaired check returns - that is the repair - so the block
    runs to its end and what follows the call is executed, WHATEVER it is:

    * an exit goes out, and protection that the block places is placed;
    * the agent's own ``cancel_all()`` is sent, and two working protective stops
      that the exception used to leave working are cancelled;
    * an opening order reaches the order entry - refused there where opening
      needs an approved proposal, placed where the server's gates pass it.

    None of it is sent, cancelled or placed by the engine: each is the statement
    the agent wrote, judged by the server as that statement always is. But it is
    at the broker where it was not, and it cannot be had separately - a check
    that returns is a block that runs on."""
    the_scene = RUNS_ON[name]
    assert what_the_block_left(tmp_path, the_scene, engine_is) == the_scene['was' if engine_is == ENGINE_IS[0] else 'now']


def test_what_the_blocks_that_run_on_span():
    """So that a row lost from the table is noticed. At f9255e8 every one of these
    blocks ended in an exception at the engine's call, with no command started
    that changes anything and the broker as it was - the stops that were working
    still working; now every one runs to its end. They call the check and the
    hook, on the batch path and on the symbol-by-symbol one; and what follows the
    call is an exit (of a short, of a long, of a future), a protective stop, a
    cancel of protective stops, an opening order that is refused and one that is
    placed."""
    for the_scene in RUNS_ON.values():
        was, now = the_scene['was'], the_scene['now']
        assert was['the block ended'] is not None and now['the block ended'] is None
        assert not (was['cancelled at the broker'] or was['entries called'] or was['commands that change something'])
        assert all(order[-1] == 'Submitted' for order in was['at the broker'])
        assert len(was['at the broker']) == len(the_scene['stops'])
    assert sum('_loop_hook' in the_scene['block'] for the_scene in RUNS_ON.values()) == 2
    assert {the_scene['quotes'] for the_scene in RUNS_ON.values()} == {TIMED_OUT, NOT_JSON, NO_BATCH_AND_NO_QUOTE}
    assert sorted(the_scene['now']['entries called'] for the_scene in RUNS_ON.values()) == sorted(
        [['place_order_simple']] * 6 + [['place_standalone_order'], ['cancel_all']])
    opening = [the_scene for the_scene in RUNS_ON.values() if the_scene['held'] == 0]
    assert sorted(len(the_scene['now']['at the broker']) for the_scene in opening) == [0, 1]


# Every state of the table of part 2 but the one in which a test MAKES the check fail, and how the block of the
# test below ended in it at f9255e8 where it did not run to its end.
STATES_OF_A_WORKING_CHECK = [name for name in STATES if name != 'the check itself fails']
ENDED_THE_BLOCK_AT_4BBE2EF = {
    'the quote helper timed out': NOT_ITERABLE,
    'the quote command printed no JSON': "AttributeError: 'str' object has no attribute 'get'",
    'tracked with an entry of zero': 'ZeroDivisionError: float division by zero',
}


@pytest.mark.parametrize('engine_is', ENGINE_IS)
@pytest.mark.parametrize('state_name', STATES_OF_A_WORKING_CHECK)
def test_an_exit_written_after_the_check_goes_out_in_every_state_where_three_used_to_end_the_block(
        tmp_path, state_name, engine_is):
    """The check and then the exit of a long, in every state of the monitor. As it
    was at f9255e8 the check RAISED in three of the eleven - the quote helper
    timed out, the quote command printed no JSON, tracked with an entry of zero -
    which ended the block, and the exit written after it was not sent; in the
    other eight it went out. The repaired check returns in all eleven: the block
    runs to its end and the exit is at the broker, with the quote command the
    check started and nothing else beside it."""
    session = Session(tmp_path, stock(), 100)
    STATES[state_name][0](session)
    if engine_is == ENGINE_IS[0]:
        the_monitor_as_it_was(session)
    ended = run_block(session, '''
        alerts = await TradingLoop._check_tracked_positions()
        await MMRHelpers.sell("AUDIT", market=True, quantity=100)
        ''')

    was_cut = ENDED_THE_BLOCK_AT_4BBE2EF.get(state_name) if engine_is == ENGINE_IS[0] else None
    assert (None if ended is None else f'{type(ended).__name__}: {ended}') == was_cut
    sent = not was_cut
    assert session.at_the_broker() == ([('SELL', 100.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'STK', 'Submitted')]
                                       if sent else [])
    assert session.cancelled_at_the_broker() == []
    assert session.rpc.more_than_reads == (['place_order_simple'] if sent else [])
    assert [started for started in session.commands() if started not in QUOTE_COMMANDS] == (
        [('sell', None)] if sent else [])


# =========================================================================== 5. a block that does what the monitor says

ACT_ON_A_STOP = '''
    for alert in await TradingLoop._check_tracked_positions():
        print(alert)
        if alert.startswith("STOP-LOSS"):
            symbol = alert.split()[1].rstrip(":")
            await MMRHelpers.cli(f"close {symbol} --yes")
    '''
ADD_ON_A_TARGET = '''
    for alert in await TradingLoop._check_tracked_positions():
        print(alert)
        if alert.startswith("TARGET-HIT"):
            await MMRHelpers.sell("AUDIT", market=True, quantity=50)
    '''
NO_PRICE_FOR_AUDIT = (NO_PRICE_LINE + 'AUDIT — stop-loss/target checks were SKIPPED for these positions this cycle '
                      '(data outage?). Verify prices manually.')

# The differences of part 3, made mechanical: the same block, the same account, the same quotes - and the check
# as it was against the check as it is. name -> the scene.
ACTS_ON = {
    "only yesterday's close is through the stop: no close on a price nobody traded, and the working stop stays":
        scene(ACT_ON_A_STOP, stops=[(stock, 'SELL', 100, 9.0)],
              quotes=[{'symbol': 'AUDIT', 'source': 'ib', 'last': None, 'bid': None, 'close': 9.0}],
              was=left(None, [_cancelled(STOP_UNDER_THE_LONG), CLOSE_OF_THE_LONG], cancelled=[1],
                       entries=['place_order_simple'], commands=[('close', None)],
                       printed=['STOP-LOSS AUDIT: LONG 100@10.00, now 9.00 (-10.00%). Threshold: -1.5%. '
                                'Consider closing.']),
              now=left(None, [STOP_UNDER_THE_LONG], printed=[NO_PRICE_FOR_AUDIT])),
    'no last trade and a bid through the stop: the stop the old check missed, and the block closes on it':
        scene(ACT_ON_A_STOP, stops=[(stock, 'SELL', 100, 9.0)],
              quotes=[{'symbol': 'AUDIT', 'source': 'ib', 'last': None, 'bid': 9.0, 'close': 10.0}],
              was=left(None, [STOP_UNDER_THE_LONG]),
              now=left(None, [_cancelled(STOP_UNDER_THE_LONG), CLOSE_OF_THE_LONG], cancelled=[1],
                       entries=['place_order_simple'], commands=[('close', None)],
                       printed=['STOP-LOSS AUDIT: LONG 100@10.00, now 9.00 (-10.00%). Threshold: -1.5%. '
                                'Consider closing.'])),
    'a short tracked as "SELL", 10% against it: no cover on a side the old check read right by accident':
        scene(ACT_ON_A_STOP, held=-50, tracked=[('AUDIT', 'SELL', 10.0, 50)],
              quotes=[{'symbol': 'AUDIT', 'source': 'ib', 'last': 11.0, 'bid': 10.99, 'close': 10.0}],
              was=left(None, [('BUY', 50.0, 'MKT', None, 'DAY', 'global|mmr:simple', 'STK', 'Submitted')],
                       entries=['place_order_simple'], commands=[('close', None)],
                       printed=['STOP-LOSS AUDIT: SELL 50@10.00, now 11.00 (-10.00%). Threshold: -1.5%. '
                                'Consider closing.']),
              now=left(None, [], printed=[
                  NO_RECORD_LINE + "AUDIT (side 'SELL' is not LONG or SHORT) — stop-loss/target checks were SKIPPED "
                  'for these positions this cycle. Untrack them and track them again with valid values '
                  '(track_position).'])),
    "IB's -1 for a quote: no add to a short on a target the old check computed from it":
        scene(ADD_ON_A_TARGET, held=-50, gate_enabled=True, tracked=[('AUDIT', 'SHORT', 10.0, 50)],
              quotes=[{'symbol': 'AUDIT', 'source': 'ib', 'last': -1, 'bid': -1, 'close': 10.0}],
              was=left(None, [('SELL', 50.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'STK', 'Submitted')],
                       entries=['place_order_simple'], commands=[('sell', None)],
                       printed=['TARGET-HIT AUDIT: SHORT 50@10.00, now -1.00 (+110.00%). Threshold: +2.0%. '
                                'Consider taking profit or adding.']),
              now=left(None, [], printed=[NO_PRICE_FOR_AUDIT])),
}


@pytest.mark.parametrize('engine_is', ENGINE_IS)
@pytest.mark.parametrize('name', list(ACTS_ON))
def test_a_block_that_does_what_the_check_says_does_something_else_where_the_check_says_something_else(
        tmp_path, name, engine_is):
    """The monitor places no order; an agent that acts on what it is told does. Four
    blocks that do exactly what the alert suggests, each in one account with one
    answer of the quote command, run on the check as it was and on the check as
    it is. In both the block runs to its end; what differs is what the check
    said, and so what the block sent:

    * on yesterday's close alone the old check said STOP-LOSS and the block
      closed, cancelling the working stop for it; now the position is named as
      unpriced, nothing is sent and the stop stays working at the broker;
    * with no last trade and a bid through the stop the old check said nothing;
      now it says STOP-LOSS and the block closes;
    * a short tracked as "SELL" was read as a short by accident and covered on
      its stop; now the record is named, with what to do about it (untrack it and
      track it again), and nothing is sent;
    * on IB's "no quote" marker (-1) the old check said TARGET-HIT "now -1.00
      (+110.00%)" and the block ADDED to the short; now the position is named as
      unpriced and nothing is sent."""
    the_scene = ACTS_ON[name]
    assert what_the_block_left(tmp_path, the_scene, engine_is) == the_scene['was' if engine_is == ENGINE_IS[0] else 'now']
    assert the_scene['was']['the block ended'] is None and the_scene['now']['the block ended'] is None
    assert the_scene['was'] != the_scene['now']


# The other half of part 5: where the check says what it said, a block that does what it says does what it did.
# One position for which that was in doubt - a version of this unit named it instead of judging it, and the close
# below was then not sent: a long tracked with a stop only (``add_pct=float("inf")``, a target no move reaches),
# beside a working protective stop, its last trade 5% down.
#
# decision needed: should a threshold that is NaN be named, and is an infinite threshold the way to say no target / no stop?
_THE_STOP_ONLY_POSITION_IS_CLOSED = left(
    None, [_cancelled(STOP_UNDER_THE_LONG), CLOSE_OF_THE_LONG], cancelled=[1], entries=['place_order_simple'],
    commands=[('close', None)],
    printed=['STOP-LOSS AUDIT: LONG 100@10.00, now 9.50 (-5.00%). Threshold: -1.5%. Consider closing.'])
STOP_ONLY = scene(
    ACT_ON_A_STOP, stops=[(stock, 'SELL', 100, 9.0)], tracked=[('AUDIT', 'LONG', 10.0, 100, -1.5, float('inf'))],
    quotes=[{'symbol': 'AUDIT', 'source': 'ib', 'last': 9.5, 'bid': 9.49, 'close': 10.0}],
    was=_THE_STOP_ONLY_POSITION_IS_CLOSED, now=_THE_STOP_ONLY_POSITION_IS_CLOSED)


@pytest.mark.parametrize('engine_is', ENGINE_IS)
def test_a_position_tracked_with_a_stop_only_is_closed_on_its_stop_by_both_monitors(tmp_path, engine_is):
    """decision needed: should a threshold that is NaN be named, and is an infinite
    threshold the way to say no target / no stop?

    `track_position("AUDIT", "LONG", 10.0, 100, -1.5, float("inf"))`: a long of 100
    tracked with a stop and no target, a protective stop working under it at
    9.00, the last trade at 9.50 - a current quote, 5% down. The block does what
    the check says. With the monitor as it was at f9255e8 the check said
    "STOP-LOSS AUDIT: ... now 9.50 (-5.00%)" and the block closed: the working
    stop was cancelled for the close and SELL 100 MKT was placed (measured with
    the engine file of f9255e8 through the same stack). With the monitor as it
    is, the check says the same words and the same two orders are at the
    broker. (As the repair was first built, the check said "cannot evaluate
    AUDIT (add_pct inf is not a finite number)" instead, and nothing was sent.)"""
    assert what_the_block_left(tmp_path, STOP_ONLY, engine_is) == STOP_ONLY['was' if engine_is == ENGINE_IS[0] else 'now']
    assert STOP_ONLY['was'] == STOP_ONLY['now'] and STOP_ONLY['now']['the block ended'] is None
