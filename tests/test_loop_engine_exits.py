"""The loop's monitor sends nothing, and an exit goes out whatever the monitor is saying. (BUG-100's exit safety)

Fix unit U18 changed what the position monitor SAYS: it names a position it cannot
price where it used to raise, it no longer takes yesterday's close for a price, and
it names a record it cannot evaluate where it used to guess its side or divide by
its entry. The monitor places no order - it injects a message for the model - so
the unit's exit-safety claim has four parts, each measured here:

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
   remembered. (That the reference IS the old check was measured against the old
   tree while the repair was made - 21,000 generated answers, records and
   fallbacks, 11,596 of them cases in which the old check raised: the same alerts
   or the same exception every time. And that the list is complete: of 12,000
   generated answers the old check raised on 5,242, the two agreed on 5,850, and
   each of the 908 they answered differently had a row with a last trade that is
   no price, a previous close in the way or a bid that is no price - or ``data``
   that is not a list.)

4. AN ORDER WRITTEN AFTER A ``track_position`` CALL, IN THE SAME HELPERS BLOCK,
   IS SENT AS IT WAS. A block the model writes is one cell of Python: an
   exception out of a statement ends the cell, and the statements after it are
   not run. So it is not by anything the monitor sends, but by what a call of
   the engine RAISES, that this unit could keep an order from the broker. A
   version of it made ``track_position`` raise ValueError for a position outside
   its documented domain - "SELL" for a side, a stop of 0 - which until then was
   stored. Its review (2026-12-14) drove a cover, a partial exit and a protective
   stop, each written after such a call, through the real stack in both trees:
   sent before the change, not sent after it. The refusal was taken out and is
   the owner's decision (DECISION_TRACK_POSITION in
   tests/test_loop_engine_monitor.py); ``track_position`` stores what it is
   given, as it did. Those blocks are here, as the model writes them, with what
   is at the broker afterwards - which is what was there before the unit,
   measured in a tree of the commit it started from. The check itself can be
   called by a block as well: where it used to raise, and so end its block, it
   now returns, and an exit written after it goes out where it did not - the one
   way this unit changes what a block sends, and it is in the direction of
   sending an exit.
"""
from __future__ import annotations

import ast
import asyncio
import inspect
import json
import re
import subprocess
import textwrap
from decimal import Decimal
from fractions import Fraction
from types import SimpleNamespace

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from agent_surface_harness import (ENGINE_PATH, STATE_CHANGING_COMMANDS, AccountRpc, Holding, InProcessMmr,  # noqa: F401
                                   command_of, load_helpers, load_loop_engine, no_role_from_the_shell,
                                   nothing_leaves_the_process, sdk_over)
from non_stock_harness import coordinated_trader, future, option, pair, run, stock
from non_stock_harness import retire_traders  # noqa: F401  (autouse: stops every Trader a test built)
from test_loop_engine_judgement import (NO_PRICE_LINE, NO_RECORD_LINE, FAILED_LINE, Quotes, check, engine_tracking,
                                        positions_lists)
from trader.messaging.trader_service_api import TraderServiceApi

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
    """

    def __init__(self, tmp_path, contract, held: float, *, approval_required: bool = False):
        self.contract, self.held = contract, held
        self.trader = coordinated_trader(tmp_path, contract, held=held)
        self.trader.require_proposal_approval = approval_required
        self.api = TraderServiceApi(self.trader)
        self.rpc = AccountRpc(
            [Holding(contract.symbol, int(contract.conId), float(held), price=10.0)],
            place_order_simple=lambda *args, **order: run(self.api.place_order_simple(*args, **order)),
            place_standalone_order=lambda *args, **order: run(self.api.place_standalone_order(*args, **order)))
        sdk = sdk_over(self.rpc)
        sdk._resolve_contract = lambda asked, sec_type='STK', exchange='', currency='': contract   # the catalogue
        sdk._resolve_option_contract = lambda symbol, expiration, strike, right: contract
        self.module, self.fake = load_helpers()
        self._cli = InProcessMmr(sdk)
        self.fake.respond = self._respond
        self.quotes = []                                           # what `snapshot-batch` prints: rows, text, a timeout
        self.track_outcomes: list = []
        self.engine = load_loop_engine(helpers=self.module.MMRHelpers)
        self.clock = self.engine.time = _Clock()
        self.engine.asyncio = SimpleNamespace(sleep=self._sleep)
        self.loop = self.engine.TradingLoop
        self.loop._state.update(running=True, last_cycle_time=self.clock.now - 1, last_monitor_time=0)

    async def _sleep(self, seconds):
        pass

    def _respond(self, started):
        if command_of(started.cli_argv) not in QUOTE_COMMANDS:
            return self._cli(started)                               # the real CLI, in this process
        if self.quotes is TIMED_OUT:
            raise subprocess.TimeoutExpired(started.argv, started.timeout)
        printed = self.quotes if isinstance(self.quotes, str) else json.dumps({'data': self.quotes, 'title': 'Snapshots'})
        return subprocess.CompletedProcess(started.argv, 0 if printed.startswith('{') else 1, stdout=printed, stderr='')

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
    commit 4bbe2ef), transcribed statement for statement: ``batch`` is what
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
    ("a side of 'SELL' was a short by accident", {**LONG, 'side': 'SELL'}, _quote(last=52.0), None,
     [_stop('52.00', '-4.00', 'SELL 350')], [f"{NO_RECORD_LINE}BHP (side 'SELL' is not LONG or SHORT){CANNOT}"]),
    ("a side of 'long' was a short: a 4% fall was a target", {**LONG, 'side': 'long'}, _quote(last=48.0), None,
     [_target('48.00', '+4.00', 'long 350')], [f"{NO_RECORD_LINE}BHP (side 'long' is not LONG or SHORT){CANNOT}"]),
    ('an entry of 0', {**LONG, 'entry': 0.0}, _quote(last=48.0), None, ZeroDivisionError,
     [f'{NO_RECORD_LINE}BHP (entry 0.0 is not a finite number above 0){CANNOT}']),
    ('an entry that is not a number', {**LONG, 'entry': float('nan')}, _quote(last=48.0), None, [],
     [f'{NO_RECORD_LINE}BHP (entry nan is not a finite number above 0){CANNOT}']),
    ('a record without an entry', {'side': 'LONG', 'qty': 350, 'stop_pct': -1.5, 'add_pct': 2.0}, _quote(last=48.0),
     None, KeyError, [f'{NO_RECORD_LINE}BHP (entry None is not a finite number above 0){CANNOT}']),
    ('a threshold that is text', {**LONG, 'stop_pct': '-1.5'}, _quote(last=48.0), None, TypeError,
     [_stop('48.00', '-4.00')]),
    ('a record without a quantity', {'side': 'LONG', 'entry': 50.0, 'stop_pct': -1.5, 'add_pct': 2.0},
     _quote(last=48.0), None, KeyError, [_stop('48.00', '-4.00', 'LONG ?')]),
]


@pytest.mark.parametrize('record,batch,single,was,now', [row[1:] for row in CHANGED], ids=[row[0] for row in CHANGED])
def test_where_the_monitor_says_something_else_now_it_is_one_of_these(record, batch, single, was, now):
    """The whole list of what changed in the check's answers, one case each. ``was``
    is what the reference - the old check - answers for the case (alerts, or the
    exception it raised); ``now`` is the repaired check's answer."""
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


def test_one_more_difference_needs_a_watchlist_key_that_is_not_text():
    """Not among the cases above, which all track BHP: a position tracked under the
    NUMBER 265598 (``track_position`` stores what it is given for a symbol) and a
    row that names its symbol with that number. The old check judged the position
    on that row. A row names a symbol in text or it names nothing, so now the
    position is named as unpriced. No quote command prints such a row - the CLI's
    JSON carries a symbol as text - and none can be started for a number at all
    (an argv is text), so through the real helper nothing changed: a position
    tracked under a number was never priced."""
    batch = {'data': [{'symbol': 265598, 'last': 48.0}]}
    assert _was({265598: LONG}, batch) == [_stop('48.00', '-4.00').replace('BHP', '265598')]
    engine = load_loop_engine(helpers=Quotes(batch))
    asyncio.run(engine.track_position(265598, 'LONG', 50.0, 350, -1.5, 2.0))
    assert check(engine) == [BLIND.replace('BHP', '265598')]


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
    after which the statements below the one that raised were not run."""
    names = {'MMRHelpers': session.module.MMRHelpers, 'TradingLoop': session.loop,
             'track_position': session.engine.track_position}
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
# Every row is what the tree this unit STARTED from (4bbe2ef) does with the same blocks: the scenarios r01, r02,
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
    4bbe2ef), transcribed statement for statement - but for the confirmation it
    prints last - over ``watchlist``. Raises where it raised."""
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


def _how_it_ended(call) -> tuple:
    try:
        call()
    except Exception as error:
        return 'raised', type(error).__name__, str(error)
    return ('returned',)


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


def test_the_calls_drawn_below_return_and_raise_in_numbers():
    """A property that says "raises exactly when ..." is worth its strategy only if
    that draws calls that return AND calls that raise, in numbers. Counted on the
    transcription, over a fixed sample of the same strategy."""
    ended = []

    @settings(max_examples=300, deadline=None, database=None, derandomize=True)
    @given(call=_calls)
    def sample(call):
        ended.append(_how_it_ended(lambda: what_track_position_did({}, {}, **call))[0])

    sample()
    assert ended.count('returned') >= 60 and ended.count('raised') >= 60, (ended.count('returned'),
                                                                          ended.count('raised'))


@_SETTINGS
@given(call=_calls, by_its_class=st.booleans(), configured=st.sampled_from([{}, {'monitor_stop_pct': 0},
                                                                             {'monitor_add_pct': -2.0},
                                                                             {'monitor_stop_pct': 'tight'}]))
def test_track_position_returns_or_raises_exactly_as_it_did_before_the_unit(call, by_its_class, configured):
    """The general statement, of which the blocks above are instances. For EVERY
    call - any symbol, any side, any numbers, typed or left to the configured
    defaults, through the class or through the module's function: it raises
    exactly when the call as it stood before the unit raised, with the same
    exception, and otherwise the watchlist is exactly what that call left. A block
    ends at a ``track_position`` call where it always ended, and nowhere else."""
    engine = load_loop_engine()
    engine.TradingLoop.config.update(configured)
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


# The other statement of the engine that the unit changed and a block can call: the check itself. (It is private
# - an underscore - and no document tells the model to call it; a block can all the same.) Every state of the
# table above but the one in which a test MAKES the check fail.
STATES_OF_A_WORKING_CHECK = [name for name in STATES if name != 'the check itself fails']


@pytest.mark.parametrize('state_name', STATES_OF_A_WORKING_CHECK)
def test_an_exit_written_after_the_check_itself_in_one_block_goes_out_in_every_state(tmp_path, state_name):
    """Here the unit changes what reaches the broker, and only in one direction. In
    the tree it started from (4bbe2ef) the check RAISED in three of these states
    - the quote helper timed out (TypeError), the quote command printed no JSON
    (AttributeError), tracked with an entry of zero (ZeroDivisionError) - which
    ended the block, and the exit written after it was not sent (measured there
    through the same stack). The repaired check returns in every state: the block
    runs to its end and the exit is at the broker, with the quote command the check
    started and nothing else beside it."""
    session = Session(tmp_path, stock(), 100)
    STATES[state_name][0](session)
    ended = run_block(session, '''
        alerts = await TradingLoop._check_tracked_positions()
        await MMRHelpers.sell("AUDIT", market=True, quantity=100)
        ''')

    assert ended is None
    assert session.at_the_broker() == [('SELL', 100.0, 'MKT', None, 'DAY', 'global|mmr:direct', 'STK', 'Submitted')]
    assert session.cancelled_at_the_broker() == [] and session.rpc.more_than_reads == ['place_order_simple']
    assert [started for started in session.commands() if started not in QUOTE_COMMANDS] == [('sell', None)]
