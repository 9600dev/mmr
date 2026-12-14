"""Pricing the stop on the instrument's increment changes nothing an exit does (decision 34's exit safety).

The executor's disaster stop is priced on the instrument's own price increment where the
catalogue row states one coarser than a cent (tests/test_executor_stop_increment.py,
tests/invariants/test_protective_stop.py). This file is the measurement behind "and no exit
is touched": every exit a holding can take is driven twice over the model broker (a real
AutoExecutor, tests/executor_model_broker.py) - with the unit, and with the increment
switched off, which is the executor as it was before it (``BEFORE``; the base tree itself was
run through the same scenarios when the unit was built and gave the same record, call for
call) - and the two runs are compared, in every state the catalogue row can put a holding in.

THE EXITS: a strategy's SELL signal beside its working stop, an operator's close, a time
exit, a close clamped to what the account still holds, a part-filled close, a pyramided
stack sold whole (its stop re-placed after the add), a close deferred behind somebody else's
working order, the journal-independent emergency path, a close after a restart, and one of
two strategies selling.

THE STATES (t = ``minTick`` of the holding's catalogue row):
  a. t absent, a tenth of a cent, a cent: every order, every row the executor writes, the
     clock and every log line are the ones from before. One thing differs and is stated by
     the decision's brief: one catalogue lookup immediately before each stop is placed.
  b. t coarser than a cent and the cent price is on its grid (0.05; the stop at 92.00): as a,
     and the 'protective stop placed' line names the grid.
  c. t coarser than a cent and the cent price is NOT on its grid (0.25 at 5001.25: 4601.15;
     0.1 at 123.40: 113.52): the stop goes out at 4601.00 / 113.50 - on the grid, less than
     one increment lower, never nearer the entry - and nothing else differs.
  d. no multiple of t is strictly below the entry (0.25 at an entry of 0.30, 20%): no stop is
     placed and one WARNING says so; before, 0.24 was sent to an exchange that has no such
     price. The exit is the same order, in full.

Compared: every call the executor makes to the trader (name and arguments, in order), every
order at the broker, the executor's own tables, its intent journal, and the model clock at
the end.
"""
import contextlib
import json
from decimal import Decimal
from types import SimpleNamespace
from unittest import mock

import pytest

from executor_model_broker import ALPHA, SDK_CALLS
from test_auto_executor import (  # noqa: F401  (fixtures: the real SDK, proposal store, RPC handlers and Trader)
    TS, _native_open_with_protection, native_protection_owner, native_submit_owner)
from test_executor_unpriceable_stop import OTHER, OWNER, executor_under
from test_executor_unpriceable_stop_exits import (
    _a_pyramided_stack_is_sold_whole, _close_after_a_restart, _close_clamped_to_what_the_account_still_holds,
    _close_deferred_behind_somebody_elses_order, _emergency_exit, _everything, _frozen,
    _one_strategy_sells_and_the_other_keeps_its_shares, _operator_close, _part_filled_close, _sell_signal,
    _at, _time_exit, comparable, reached_the_broker)
from trader.strategy.auto_executor import AutoExecutor

UNIT, BEFORE, UNTOUCHED = 'with the unit', 'the increment switched off', 'the tree as it is'

# name -> (the scenario, OWNER's exits that must have reached the broker as (kind, order type, quantity, status))
EXITS = {
    'sell signal beside the working stop': (_sell_signal, [('close', 'MKT', 140, 'Filled')]),
    'operator close': (_operator_close, [('close', 'MKT', 140, 'Filled')]),
    'time exit': (_time_exit, [('close', 'MKT', 140, 'Filled')]),
    'close clamped to the account': (_close_clamped_to_what_the_account_still_holds, [('close', 'MKT', 60, 'Filled')]),
    'part-filled close': (_part_filled_close, [('close', 'MKT', 140, 'Filled')]),
    'pyramided stack': (_a_pyramided_stack_is_sold_whole, [('close', 'MKT', 200, 'Filled')]),
    'deferred close': (_close_deferred_behind_somebody_elses_order, [('close', 'MKT', 140, 'Filled')]),
    'emergency exit': (_emergency_exit, [('emergency', 'MKT', 140, 'Filled')]),
    'close after a restart': (_close_after_a_restart, [('close', 'MKT', 140, 'Filled')]),
    'two strategies, one sells': (_one_strategy_sells_and_the_other_keeps_its_shares, [('close', 'MKT', 140, 'Filled')]),
}

# name -> (minTick of the catalogue row, stop percentage, entry price, the cent stop, the stop on the grid)
STATES = {
    'a: no minTick': (None, '8', 100.0, 92.0, 92.0),
    'a: a tenth of a cent': (0.001, '8', 100.0, 92.0, 92.0),
    'a: a cent': (0.01, '8', 100.0, 92.0, 92.0),
    'a: a cent, a price off the nickel': (0.01, '8', 123.40, 113.52, 113.52),
    'b: a nickel, the cent price on its grid': (0.05, '8', 100.0, 92.0, 92.0),
    'c: a quarter': (0.25, '8', 5001.25, 4601.15, 4601.0),
    'c: a tenth': (0.1, '8', 123.40, 113.52, 113.5),
    'd: an entry under two increments': (0.25, '20', 0.30, 0.24, None),
}
SAME_PRICE = [name for name, (_tick, _pct, _entry, cent, grid) in STATES.items() if grid == cent]
LOWER_PRICE = [name for name, (_tick, _pct, _entry, cent, grid) in STATES.items() if grid not in (cent, None)]
NO_STOP = [name for name, (_tick, _pct, _entry, _cent, grid) in STATES.items() if grid is None]
LOOKUP = 'the increment lookup'


def _state_the_increment(broker, tick):
    """Every catalogue row the model broker hands out states ``minTick`` (None: it states none)."""
    if tick is None:
        return
    definition = broker._definition

    def stated(item):
        row = definition(item)
        row.minTick = tick
        return row

    broker._definition = stated


def _record(broker, inside):
    """Every call the executor makes to the trader from now on: name and arguments, in
    order - the lookup ``_stop_increment`` makes under a name of its own."""
    calls = []

    def recorded(name, original):
        def call(*args, **kwargs):
            calls.append(_frozen([LOOKUP if inside else name, args, kwargs]))
            return original(*args, **kwargs)
        return call

    for name in SDK_CALLS:
        setattr(broker, name, recorded(name, getattr(broker, name)))
    return calls


def run_exit(exit_name, state_name, mode=UNIT):
    """Drive one exit in one state; return (everything that can be compared, the log lines)."""
    scenario, _sells = EXITS[exit_name]
    tick, pct, entry, _cent, _grid = STATES[state_name]
    inside = []
    with contextlib.ExitStack() as stack:
        if mode == BEFORE:
            stack.enter_context(mock.patch.object(AutoExecutor, '_stop_increment', lambda self, conid: None))
        elif mode == UNIT:
            increment = AutoExecutor._stop_increment

            def within(self, conid):
                inside.append(conid)
                try:
                    return increment(self, conid)
                finally:
                    inside.pop()

            stack.enter_context(mock.patch.object(AutoExecutor, '_stop_increment', within))
        harness, heard = stack.enter_context(executor_under(pct, entry))
        _state_the_increment(harness.broker, tick)
        calls = _record(harness.broker, inside)
        scenario(harness)
        # The lines with every generated identifier replaced by the order in which it first appears.
        return _everything(harness, calls), comparable([message for _level, message in heard.records])


def _exits_sent(record):
    return [(row['kind'], row['orderType'], row['totalQuantity'], row['status']) for row in record['orders']
            if row['orderRef'] == OWNER and row['action'] == 'SELL' and row['kind'] != 'stop']


def _stops(record):
    return [row for row in record['orders'] if row['kind'] == 'stop']


def _without_the_lookups(record):
    return dict(record, calls=[call for call in record['calls'] if call[0] != LOOKUP])


def _each_placement_follows_one_lookup(calls):
    """One lookup of the holding's conId immediately before each stop that is placed, and no other."""
    names = [call[0] for call in calls]
    lookups = [index for index, name in enumerate(names) if name == LOOKUP]
    placements = [index for index, name in enumerate(names) if name == 'place_protective_order']
    return ([index + 1 for index in lookups] == placements
            and all(calls[index][1:] == [[ALPHA.conid], {'sec_type': ''}] for index in lookups))


def _with_the_price(value, grid, cent):
    """``value`` with the stop's price on the grid read as the cent price - the one difference state c allows."""
    if isinstance(value, dict):
        return {key: _with_the_price(item, grid, cent) for key, item in value.items()}
    if isinstance(value, list):
        return [_with_the_price(item, grid, cent) for item in value]
    if isinstance(value, float) and value == grid:
        return cent
    if isinstance(value, str) and value.startswith('{') and repr(grid) in value:        # a payload kept as text
        return json.dumps(_with_the_price(json.loads(value), grid, cent), sort_keys=True)
    return value


def _placed_lines(lines):
    return [line for line in lines if 'protective stop placed' in line]


def _loud(lines):
    return [line for line in lines if 'NO protective stop' in line]


# ---------------------------------------------------------------------------
# States a and b: nothing differs but the lookup before a placement.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('state', SAME_PRICE)
@pytest.mark.parametrize('exit_name', sorted(EXITS))
def test_where_the_price_is_the_cent_price_an_exit_and_its_stop_are_what_they_were(exit_name, state):
    tick, _pct, _entry, cent, _grid = STATES[state]
    _scenario, sells = EXITS[exit_name]

    after, said = run_exit(exit_name, state)
    before, said_before = run_exit(exit_name, state, BEFORE)

    # The scenario is the one it claims to be: the exit went out in full, beside a stop at the cent price.
    assert _exits_sent(after) == sells and after['violations'] == []
    assert _stops(after) and {row['auxPrice'] for row in _stops(after)} == {cent}
    # One catalogue lookup immediately before each stop that is placed - and nothing else differs:
    # not a call, an order, a row the executor wrote, or a reading of the clock.
    assert _each_placement_follows_one_lookup(after['calls'])
    assert LOOKUP not in [call[0] for call in before['calls']]
    assert _without_the_lookups(after) == before
    # What is said: the same lines, and for a grid that is not the cent, the grid.
    suffix = '' if tick is None or tick <= 0.01 else f", priced on the instrument's minimum tick of {tick:g}"
    assert _placed_lines(said) == [line + suffix for line in _placed_lines(said_before)] and _placed_lines(said)
    assert [line for line in said if 'protective stop placed' not in line] \
        == [line for line in said_before if 'protective stop placed' not in line]


# ---------------------------------------------------------------------------
# State c: the stop's price moves onto the grid, away from the entry, and nothing else moves.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('state', LOWER_PRICE)
@pytest.mark.parametrize('exit_name', sorted(EXITS))
def test_where_the_cent_price_is_off_the_grid_only_the_stops_price_differs_and_the_exit_is_what_it_was(
        exit_name, state):
    tick, _pct, entry, cent, grid = STATES[state]
    _scenario, sells = EXITS[exit_name]

    after, said = run_exit(exit_name, state)
    before, said_before = run_exit(exit_name, state, BEFORE)

    assert _exits_sent(after) == sells == _exits_sent(before) and after['violations'] == []
    # Before: a price the exchange does not have. After: on the grid, less than one increment lower.
    assert _stops(before) and {row['auxPrice'] for row in _stops(before)} == {cent}
    assert {row['auxPrice'] for row in _stops(after)} == {grid}
    assert Decimal(repr(cent)) % Decimal(repr(tick)) != 0 and Decimal(repr(grid)) % Decimal(repr(tick)) == 0
    assert cent - tick < grid < cent < entry
    # The same stops otherwise - as many, for the same quantities, ended the same way - and the same everything.
    assert _each_placement_follows_one_lookup(after['calls'])
    assert _with_the_price(_without_the_lookups(after), grid, cent) == before
    assert after != before, 'the comparison cannot tell the two prices apart'
    assert [line.replace(f'STP {grid:g} GTC', f'STP {cent:g} GTC') for line in said] == [
        line + (f", priced on the instrument's minimum tick of {tick:g}" if 'protective stop placed' in line else '')
        for line in said_before]


# ---------------------------------------------------------------------------
# State d: no stop the exchange would reject is sent; the exit is the same order.
# ---------------------------------------------------------------------------

def _trades(record):
    """Every order that is not a stop, without its place in the broker's numbering."""
    return [(row['kind'], row['orderRef'], row['action'], row['orderType'], row['totalQuantity'], row['filled'],
             row['status']) for row in record['orders'] if row['kind'] != 'stop']


def _asked_of_the_trader(record):
    """The executor's order-bearing calls, without the identifiers a stop's intent shifts."""
    asked = []
    for name, args, kwargs in record['calls']:
        if name == 'propose':
            asked.append((name, {key: value for key, value in kwargs.items() if key != 'metadata'}))
        elif name == 'emergency_close_position':
            asked.append((name, {key: value for key, value in kwargs.items() if key != 'client_intent_id'}, args[:3]))
        elif name == 'approve':
            asked.append((name,))
    return asked


@pytest.mark.parametrize('state', NO_STOP)
@pytest.mark.parametrize('exit_name', sorted(EXITS))
def test_where_no_grid_price_is_below_the_entry_no_stop_is_sent_and_the_exit_is_what_it_was(exit_name, state):
    tick, pct, entry, cent, _grid = STATES[state]
    _scenario, sells = EXITS[exit_name]

    after, said = run_exit(exit_name, state)
    before, said_before = run_exit(exit_name, state, BEFORE)

    # The exit: the same orders, in full, asked for in the same words.
    assert _exits_sent(after) == sells == _exits_sent(before)
    assert _trades(after) == _trades(before) and _asked_of_the_trader(after) == _asked_of_the_trader(before)
    assert after['positions'] == before['positions'] and after['owned'] == before['owned']
    assert after['violations'] == [] == before['violations']
    # Before: a stop at a price the exchange does not have (the model broker takes any price; IB
    # rejects it, and the executor retried with backoff). After: none is sent, none is cancelled...
    assert {row['auxPrice'] for row in _stops(before)} == {cent} and Decimal(repr(cent)) % Decimal(repr(tick)) != 0
    assert _stops(after) == []
    assert [call for call in after['calls'] if call[0] in ('place_protective_order', 'cancel')] == []
    # ...and it is said, in words that name the increment (once per holding per process: the
    # count is tests/test_executor_stop_increment.py's; a restart and a second strategy say it again).
    reports = {f"auto-executor: NO protective stop can be placed for {strategy} conId {ALPHA.conid}: no multiple "
               f"of the instrument's minimum tick {tick:g} lies strictly between 0 and the entry cost {entry!r} at "
               f'a stop distance of {float(pct)!r}% (MMR_PROTECTIVE_STOP_PCT); the holding has no broker-side '
               f'disaster stop' for strategy in (OWNER, OTHER)}
    assert _loud(said) and set(_loud(said)) <= reports and len(_loud(said)) <= 2 and _loud(said_before) == []


# ---------------------------------------------------------------------------
# The controls of the comparison, and of the claim that no order path reads the plan.
# ---------------------------------------------------------------------------

def test_the_comparison_can_tell_two_runs_apart():
    """"Equal" above is a finding, not a habit of the comparison: another entry price, another
    exit, or one lookup more is NOT equal."""
    plain, _ = run_exit('operator close', 'a: a cent', BEFORE)
    assert plain != run_exit('operator close', 'a: a cent, a price off the nickel', BEFORE)[0]
    assert plain != run_exit('time exit', 'a: a cent', BEFORE)[0]
    with_the_unit, _ = run_exit('operator close', 'a: a cent')
    assert with_the_unit != plain and _without_the_lookups(with_the_unit) == plain
    # The tree as it is, with nothing patched: the lookup is an ordinary resolve, and it is there.
    untouched, _ = run_exit('operator close', 'a: a cent', UNTOUCHED)
    assert [call[0] for call in untouched['calls']].count('resolve') \
        == [call[0] for call in plain['calls']].count('resolve') + 1


def test_nothing_on_the_traders_order_path_reads_the_stop_plan():
    """The reduction half of a position-crossing order, a direct close, `protect`: the Trader's
    paths. The plan and the increment live in the strategy executor and nowhere else, so no
    order the Trader places can be priced, sized, held or refused by them."""
    import pathlib
    import re

    root = pathlib.Path(__file__).resolve().parent.parent / 'trader'
    readers = sorted(str(path.relative_to(root)) for path in root.rglob('*.py')
                     if re.search(r'protective_stop_plan|_stop_increment|_protective_plan', path.read_text()))
    assert readers == ['strategy/auto_executor.py', 'trading/protective_stop.py']


# ---------------------------------------------------------------------------
# The same through the real SDK, the RPC handlers and the Trader.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('tick, stop_price', [(None, 9.2), (0.001, 9.2), (0.01, 9.2), (0.05, 9.2), (0.25, 9.0), (0.5, 9.0)])
def test_through_the_real_sdk_and_trader_the_stop_reaches_the_broker_on_the_grid_and_nothing_else_moves(
        native_protection_owner, monkeypatch, tick, stop_price):
    """MMR's propose and approve, the RPC handlers, the Trader's coordinator and placement sink
    over a fake broker transport: 40 bought at 10, the stop 8% below. What reaches the broker is
    the same order - action, type, quantity, time in force, owner, instrument - at 9.20, or at
    9.00 where the row's increment is a quarter or a half."""
    ctx = native_protection_owner
    increment, resolve, inside = ctx.manager._stop_increment, ctx.sdk.resolve, []

    def within(conid):
        inside.append(conid)
        try:
            return increment(conid)
        finally:
            inside.pop()

    def row(symbol, **hints):
        # The catalogue row the increment is read from; every other lookup is the fixture's.
        if inside:
            assert (symbol, hints) == (ctx.contract.conId, {'sec_type': ''})
            return [SimpleNamespace(conId=ctx.contract.conId, symbol=ctx.contract.symbol, minTick=tick)]
        return resolve(symbol, **hints)

    ctx.manager._stop_increment, ctx.sdk.resolve = within, row
    _at(ctx, monkeypatch, TS)
    stop, protective = _native_open_with_protection(ctx)

    assert reached_the_broker(ctx) == [
        ('BUY', 'MKT', 40.0, 0.0, 'DAY', ctx.owner, ctx.contract.conId, 'Filled'),
        ('SELL', 'STP', 40.0, stop_price, 'GTC', ctx.owner, ctx.contract.conId, stop.orderStatus.status)]
    assert protective['payload']['stop_price'] == stop_price and protective['payload']['quantity'] == 40
    request, = ctx.protection_calls
    assert (request['action'], request['order_type'], request['quantity'], request['aux_price'], request['tif']) \
        == ('SELL', 'STP', 40, stop_price, 'GTC'), request
    assert ctx.cancel_calls == []
