"""The differential of exits for "an entry is refused when the instant it is SENT is outside
the regular session" (decision 45, unit D70).

The owner's answer: "Yes, opens only, failing closed". This file is the "opens only", and the
acceptance test of the unit. The executor's exits are driven through a real ``AutoExecutor``
(real DuckDB holdings, real SQLite intent journal) over a holding it opened inside the
session, and each is then made AT THE INSTANTS THE RULE NEWLY REFUSES AN ENTRY AT - at the
bell and twenty seconds after it, with the bar that asked ended inside the session - and at
instants where nothing changes: inside the session, the evening after the close, the next
morning before the open, a Saturday. Everything that reaches the broker stand-in - every
proposal, approval, cancel, protective order and emergency close, in order - is written down
during the act and during the management pass that follows at the same instant, with what is
then left of the holding and its stop, and the decision rows.

``BEFORE`` is that record made by this file's scenarios in a tree of the commit before the
unit (9c6361d3; ``MMR_D70_EXITS_DUMP=/some/file`` writes it out, and the scenarios import
nothing the unit added). The test holds the tree to it:

* EVERY EXIT, at every instant, reaches the broker exactly as it did: a strategy's SELL
  beside its working stop, the same with no stop (a plain close), a SELL of a partly filled
  entry (a partial close), a SELL while the entry is still working, a time exit, an
  operator's close through the executor, a management pass beside the working stop (nothing
  is cancelled), stop repair after the stop is gone, and a SELL handed to the emergency path
  and sent by it. None of them is refused, delayed, resized or re-ordered by the instant.
* THE ENTRIES are the only rows that differ, and only at the two instants after the bell: an
  opening and a pyramid add whose bar ended inside the session went out (``BEFORE``) and are
  now not sent (``REFUSED_NOW``). A refused add leaves the stack and its stop as they were.
  At every other instant an entry does what it did: sent inside the session, refused by the
  bar-end rule outside it.

THROUGH THE REAL TRADER (the last section: MMR's propose and approve, the RPC handlers, the
Trader's coordinator and placement sink over a fake broker transport), on a NASDAQ listing
twenty seconds after the bell: a strategy's close beside its working stop cancels the stop
and sells; an operator's partial close and the reduction half of an operator's
position-crossing order are placed (the executor is not on their path, and they are here so
that the comparison says so); the executor's entry is not sent. Each passes unchanged in the
tree before the unit, except the entry.

THE ONE ORDER THE SERVER WOULD HAVE CALLED AN EXIT (N12 of the plan, "not covered by the
answer; planned: refused"): the account goes short in the instrument after the executor's
complete read showed it flat, and the executor's BUY arrives at the Trader as a cover. Sent
twenty seconds after the bell with its bar ended inside the session, that BUY went out before
the unit, stamped exit-class, and IB held it until the next open; it is not sent now, like
every entry outside the session. The executor cannot see that short - "opens only" describes
the order as the executor knows it - and the bar-end rule has always refused the same order
when the BAR ended after the bell. The last test states it by name.

Every size, price and id in this file is invented.
"""
import json
import os
import threading

import pandas as pd
import pytest

from test_auto_executor import native_protection_owner, native_submit_owner  # noqa: F401  (fixtures)
from test_executor_entry_over_unseen_short import (
    _the_short_appears_after_the_executors_read, decisions, reached_the_broker)
from test_executor_position_read_gap_exits import SnapshotTrader
from test_intent_support import CONID, OWNER, build_executor, make_work
from trader.objects import Action
from trader.strategy.auto_executor import BarWork

UTC = 'UTC'
# The fixture instrument is listed on the LSE: 07:00-15:30 UTC on 2026-07-06 (a Monday).
# name: (the instant the executor acts, the start of the one-minute bar that asked)
STATES = {
    'inside the session': ('2026-07-06 10:50:10', '2026-07-06 10:49'),
    'at the bell, the bar ended inside': ('2026-07-06 15:30:00', '2026-07-06 15:28'),
    'twenty seconds after the bell, the bar ended inside': ('2026-07-06 15:30:20', '2026-07-06 15:28'),
    'the evening after the close': ('2026-07-06 19:00:10', '2026-07-06 18:59'),
    'the next morning before the open': ('2026-07-07 06:30:10', '2026-07-07 06:29'),
    'a Saturday': ('2026-07-11 10:40:10', '2026-07-11 10:39'),
}
# The instants at which an entry is newly refused, and what its decision row says.
REFUSED_NOW = {
    'at the bell, the bar ended inside':
        'LSE regular session closed at 16:30; a market order sent at 16:30 Europe/London is held until '
        'the next session',
    'twenty seconds after the bell, the bar ended inside':
        'LSE regular session closed at 16:30; a market order sent at 16:30 Europe/London is held until '
        'the next session',
}


# ── the exits (and, last, the two entries) ───────────────────────────────────────────────────
# Each takes (executor, trader, bar) with the holding there and the clock set, and makes ONE act.

def a_strategy_sell(ex, trader, bar):
    ex._process_signal(make_work(action=Action.SELL, bar_ts=bar))


def a_time_exit_by_max_hold_bars(ex, trader, bar):
    ex._process_bar(BarWork(OWNER, CONID, bar, 20))


def an_operator_close(ex, trader, bar):
    ex._worker = threading.current_thread()         # the calling thread stands in for the worker
    ex._started = True
    ex.operator_close(OWNER, CONID, 'flatten after the bell')


def a_management_pass(ex, trader, bar):
    ex.manage_positions()


def a_management_pass_after_the_stop_is_gone(ex, trader, bar):
    for oid in list(trader.active_stops):
        trader.cancelled_stops[oid] = trader.active_stops.pop(oid)
    ex._snapshot_cache = None
    ex.manage_positions()


def an_emergency_close(ex, trader, bar):
    """The executor's own state cannot be read while a SELL is processed: the exit is handed to
    the emergency path, and the next pass sends it."""
    def unreadable(work):
        raise RuntimeError('local execution state unavailable')
    ex._process_signal_durable = unreadable
    ex._process_signal(make_work(action=Action.SELL, bar_ts=bar))
    ex._snapshot_cache = None
    ex.manage_positions()


def an_opening_on_a_flat_book(ex, trader, bar):
    ex._process_signal(make_work(quantity=9, bar_ts=bar))


def a_pyramid_add(ex, trader, bar):
    ex._process_signal(make_work(quantity=31, pyramid_max_adds=2, bar_ts=bar))


def the_rest_of_the_entry_is_cancelled(trader):
    trader.accepted[0]['status'] = 'Cancelled'


def nothing_more(trader):
    pass


# name: (stop percentage, the first entry or None, set on the trader before it, after it, the act)
EXITS = {
    'a strategy SELL beside its working stop': ('8', dict(quantity=31), {}, nothing_more, a_strategy_sell),
    'a strategy SELL with no stop (a plain close)': ('0', dict(quantity=31), {}, nothing_more, a_strategy_sell),
    'a strategy SELL of a partly filled entry (a partial close)': (
        '8', dict(quantity=31), {'fill_next': 12.0}, the_rest_of_the_entry_is_cancelled, a_strategy_sell),
    'a strategy SELL with the entry still working': ('8', dict(quantity=31), {'fill_next': 0}, nothing_more,
                                                     a_strategy_sell),
    'a time exit by max_hold_bars': ('8', dict(quantity=31, max_hold_bars=20), {}, nothing_more,
                                     a_time_exit_by_max_hold_bars),
    'an operator close through the executor': ('8', dict(quantity=31), {}, nothing_more, an_operator_close),
    'a management pass beside the working stop': ('8', dict(quantity=31), {}, nothing_more, a_management_pass),
    'a management pass after the stop is gone (stop repair)': ('8', dict(quantity=31), {}, nothing_more,
                                                              a_management_pass_after_the_stop_is_gone),
    'a SELL handed to the emergency path': ('8', dict(quantity=31), {}, nothing_more, an_emergency_close),
}
ENTRIES = {
    'an opening on a flat book': ('8', None, {}, nothing_more, an_opening_on_a_flat_book),
    'a pyramid add': ('8', dict(quantity=31, pyramid_max_adds=2), {}, nothing_more, a_pyramid_add),
}
ACTS = {**EXITS, **ENTRIES}


def what_reaches_the_broker(tmp_path, monkeypatch, act, state):
    """[the wire during the act, the wire of the management pass that follows at the same
    instant, what the strategy then holds, its working stops' sizes, the decision rows written]."""
    stop_pct, first, before_open, after_open, make = ACTS[act]
    sent, bar = STATES[state]
    trader = SnapshotTrader()
    ex, _path = build_executor(tmp_path, trader, monkeypatch, name=f'{abs(hash((act, state)))}',
                               protective_pct=stop_pct)
    ex._reconciled = True
    ex.cooldown_seconds = 0.0
    for name, value in before_open.items():
        setattr(trader, name, value)
    if first is not None:
        ex._process_signal(make_work(**first))                  # opened inside the session (the fixture's clock)
        assert trader.wire[:2] == [['propose', 'BUY', first['quantity']], ['approve']], trader.wire
    for name in before_open:
        setattr(trader, name, None)                             # the exit fills in full
    after_open(trader)
    del trader.wire[:]
    rows_before = ex.state.db.execute('SELECT count(*) FROM auto_exec_bar_log', fetch='one')[0]
    at = pd.Timestamp(sent, tz=UTC).to_pydatetime()
    ex._now_utc = lambda: at                                    # the instant the executor acts
    ex._snapshot_cache = None
    make(ex, trader, pd.Timestamp(bar, tz=UTC))
    during = list(trader.wire)
    del trader.wire[:]
    ex._snapshot_cache = None
    ex.manage_positions()
    held = ex.state.open_position(OWNER, CONID)
    rows = ex.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log ORDER BY created', fetch='all')[rows_before:]
    return [during, list(trader.wire), None if held is None else held['quantity'],
            sorted(stop['quantity'] for stop in trader.active_stops.values()),
            [list(row) if row[1] == 'refused' else list(row[:2]) for row in rows]]


def _key(act, state):
    return f'{act} | {state}'


def _dumped(act, state, now):
    dump = os.environ.get('MMR_D70_EXITS_DUMP')
    if dump:
        with open(dump, 'a', encoding='utf-8') as out:
            out.write(json.dumps([_key(act, state), now]) + '\n')
    return bool(dump)


@pytest.mark.parametrize('state', list(STATES))
@pytest.mark.parametrize('act', list(EXITS))
def test_an_exit_reaches_the_broker_as_it_did_before_the_rule(tmp_path, monkeypatch, act, state):
    now = json.loads(json.dumps(what_reaches_the_broker(tmp_path, monkeypatch, act, state)))
    if _dumped(act, state, now):
        return
    assert now == BEFORE[_key(act, state)], f'{act}, {state}: an exit differs from the tree before the rule'


@pytest.mark.parametrize('state', list(STATES))
@pytest.mark.parametrize('act', list(ENTRIES))
def test_an_entry_is_the_only_thing_that_differs_and_only_just_after_the_bell(tmp_path, monkeypatch, act, state):
    now = json.loads(json.dumps(what_reaches_the_broker(tmp_path, monkeypatch, act, state)))
    if _dumped(act, state, now):
        return
    before = BEFORE[_key(act, state)]
    quantity = 9 if act == 'an opening on a flat book' else 31
    if state not in REFUSED_NOW:
        assert now == before, f'{act}, {state}: an entry at an instant the rule does not newly refuse differs'
        if state == 'inside the session':
            assert ['propose', 'BUY', quantity] in now[0], 'the control is sent'
        else:
            assert now[0] == [] and now[4][0][:2] == ['BUY', 'refused'], 'refused by the bar-end rule, as before'
        return
    wire, later, held, stops, rows = now
    assert wire == [], 'nothing is proposed, approved, cancelled or placed for the refused entry'
    assert later == [], 'and nothing of it is remembered: the next pass sends nothing'
    assert rows == [['BUY', 'refused', REFUSED_NOW[state]]]
    # The stack and its stop are as the first lot left them (nothing, for the opening).
    assert (held, stops) == ((None, []) if act == 'an opening on a flat book' else (31, [31]))
    # Before the rule the same entry went out: this is the difference "opens only, failing closed" accepts.
    assert ['propose', 'BUY', quantity] in before[0]


def test_the_exits_are_not_vacuous():
    """The comparison would pass on empty records. At every instant each exit that sells,
    sells what the strategy holds in the pass that asked; the stop is repaired; the emergency
    close is sent; a pass beside a working stop touches nothing."""
    sells = {
        'a strategy SELL beside its working stop': 31, 'a strategy SELL with no stop (a plain close)': 31,
        'a strategy SELL of a partly filled entry (a partial close)': 12.0,
        'a time exit by max_hold_bars': 31, 'an operator close through the executor': 31,
    }
    for state in STATES:
        for act, quantity in sells.items():
            during, _later, held, _stops, _rows = BEFORE[_key(act, state)]
            assert ['propose', 'SELL', quantity] in during and ['approve'] in during and held is None, (act, state)
        assert ['emergency', 'SELL', 31] in BEFORE[_key('a SELL handed to the emergency path', state)][0]
        assert ['protective', 'SELL', 31] in BEFORE[
            _key('a management pass after the stop is gone (stop repair)', state)][0]
        assert BEFORE[_key('a strategy SELL with the entry still working', state)][0] == [['cancel', 'an order']]
        assert BEFORE[_key('a management pass beside the working stop', state)][:4] == [[], [], 31, [31]]


# ── through the real Trader, twenty seconds after the NASDAQ bell ────────────────────────────

NEW_YORK = 'America/New_York'
OPENED_BAR = pd.Timestamp('2026-07-06 15:00', tz=NEW_YORK)          # a Monday; the session is 09:30-16:00
LAST_BAR_INSIDE = pd.Timestamp('2026-07-06 15:58', tz=NEW_YORK)     # ends 15:59:00
AFTER_THE_BELL = pd.Timestamp('2026-07-06 16:00:20', tz=NEW_YORK)
NASDAQ_LATE = ('NASDAQ regular session closed at 16:00; a market order sent at 16:00 America/New_York is held '
               'until the next session')


def _listed_on_nasdaq(ctx):
    """The fixture's instrument is routed SMART and names no listing: the session rules do not
    apply to it. Listed, they do."""
    ctx.contract.primaryExchange = 'NASDAQ'


def _clock(ctx, monkeypatch, instant):
    monkeypatch.setattr(ctx.manager, '_now_utc', lambda: instant.tz_convert('UTC').to_pydatetime())


def _an_operators_order(ctx, action, quantity):
    proposal, _leverage, _snapshot = ctx.sdk.propose(
        symbol=ctx.contract.symbol, action=action, quantity=quantity, reasoning='by hand', source='manual',
        sec_type='STK', exchange=ctx.contract.exchange, currency=ctx.contract.currency)
    assert ctx.sdk.approve(proposal).is_success()


def test_through_the_real_trader_a_strategys_close_after_the_bell_cancels_its_stop_and_sells(
        native_protection_owner, monkeypatch):
    """4 bought inside the session beside the account's own 100, the stop working. Twenty
    seconds after the bell the strategy's SELL cancels the stop and sells the 4, as an exit -
    as before the unit."""
    ctx = native_protection_owner
    _listed_on_nasdaq(ctx)
    _clock(ctx, monkeypatch, OPENED_BAR + pd.Timedelta(seconds=70))
    ctx.manager._process_signal(ctx.work(quantity=4, bar_ts=OPENED_BAR))
    opening, = ctx.server.placed
    ctx.fill(opening)
    ctx.manager.manage_positions()
    assert reached_the_broker(ctx) == [('BUY', 'MKT', 4.0, 'opening'), ('SELL', 'STP', 4.0, 'exit')]

    _clock(ctx, monkeypatch, AFTER_THE_BELL)
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=LAST_BAR_INSIDE))
    ctx.manager._snapshot_cache = None
    ctx.manager.manage_positions()
    assert reached_the_broker(ctx) == [
        ('BUY', 'MKT', 4.0, 'opening'), ('SELL', 'STP', 4.0, 'exit'), ('SELL', 'MKT', 4.0, 'exit')]
    assert [trade.orderStatus.status for trade in ctx.server.placed] == ['Filled', 'Cancelled', 'Submitted']


@pytest.mark.parametrize('quantity, placed', [
    (40, [('SELL', 'MKT', 40.0, 'exit')]),                                  # a partial close
    (130, [('SELL', 'MKT', 100.0, 'exit'), ('SELL', 'MKT', 30.0, 'opening')]),  # crossing: the reduction, then the rest
], ids=['a partial close', 'a position-crossing order'])
def test_through_the_real_trader_an_operators_reduction_is_placed_with_the_executors_clock_after_the_bell(
        native_protection_owner, monkeypatch, quantity, placed):
    """The account holds 100. The executor is not on this path and its rule is not asked."""
    ctx = native_protection_owner
    _listed_on_nasdaq(ctx)
    _clock(ctx, monkeypatch, AFTER_THE_BELL)

    _an_operators_order(ctx, 'SELL', quantity)

    assert reached_the_broker(ctx) == placed
    assert decisions(ctx) == [] and ctx.manager.intents.all() == []


def test_through_the_real_trader_the_executors_entry_is_not_sent_after_the_bell(native_protection_owner, monkeypatch):
    """The other half, at the same instant: before the unit this BUY 4 went out and IB held it
    until the next open. Acted on inside the session, the same bar's entry is sent."""
    ctx = native_protection_owner
    _listed_on_nasdaq(ctx)
    _clock(ctx, monkeypatch, AFTER_THE_BELL)

    ctx.manager._process_signal(ctx.work(quantity=4, bar_ts=LAST_BAR_INSIDE))
    assert ctx.server.placed == [] and ctx.rpc_calls == [] and ctx.proposals.query(limit=10) == []
    assert ctx.manager.intents.all() == []
    assert decisions(ctx) == [('BUY', 'refused', NASDAQ_LATE)]

    _clock(ctx, monkeypatch, LAST_BAR_INSIDE + pd.Timedelta(seconds=75))
    ctx.manager._process_signal(ctx.work(quantity=4, bar_ts=LAST_BAR_INSIDE))
    assert reached_the_broker(ctx) == [('BUY', 'MKT', 4.0, 'opening')]


@pytest.mark.parametrize('sent, goes_out', [
    (LAST_BAR_INSIDE + pd.Timedelta(seconds=75), [('BUY', 'MKT', 4.0, 'exit')]),
    (AFTER_THE_BELL, []),
], ids=['inside the session', 'twenty seconds after the bell'])
def test_the_one_order_the_server_would_have_called_an_exit_is_an_entry_to_the_executor(
        native_protection_owner, monkeypatch, sent, goes_out):
    """N12 of the plan. The account goes short 10 after the executor's complete read showed
    it flat; the executor's BUY 4 then arrives at the Trader as a cover and is stamped
    exit-class. Inside the session it goes out, as before the unit. After the bell it is not
    sent: to the executor it is an entry, and before the unit it went out and IB held it
    until the next open (the bar-end rule has always refused it when the BAR ended late)."""
    ctx = native_protection_owner
    _listed_on_nasdaq(ctx)
    _the_short_appears_after_the_executors_read(ctx, monkeypatch, -10)
    _clock(ctx, monkeypatch, sent)

    ctx.manager._process_signal(ctx.work(quantity=4, bar_ts=LAST_BAR_INSIDE))

    assert reached_the_broker(ctx) == goes_out
    if not goes_out:
        assert ctx.rpc_calls == [] and ctx.manager.intents.all() == []
        assert decisions(ctx) == [('BUY', 'refused', NASDAQ_LATE)]


# What the scenarios above did in the tree before the unit (commit 9c6361d3), as dumped there.
BEFORE = {
    'a strategy SELL beside its working stop | inside the session':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL beside its working stop | at the bell, the bar ended inside':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL beside its working stop | twenty seconds after the bell, the bar ended inside':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL beside its working stop | the evening after the close':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL beside its working stop | the next morning before the open':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL beside its working stop | a Saturday':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL with no stop (a plain close) | inside the session':
        [[["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL with no stop (a plain close) | at the bell, the bar ended inside':
        [[["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL with no stop (a plain close) | twenty seconds after the bell, the bar ended inside':
        [[["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL with no stop (a plain close) | the evening after the close':
        [[["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL with no stop (a plain close) | the next morning before the open':
        [[["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL with no stop (a plain close) | a Saturday':
        [[["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL of a partly filled entry (a partial close) | inside the session':
        [[["cancel", "the stop"], ["propose", "SELL", 12.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL of a partly filled entry (a partial close) | at the bell, the bar ended inside':
        [[["cancel", "the stop"], ["propose", "SELL", 12.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL of a partly filled entry (a partial close) | twenty seconds after the bell, the bar ended inside':
        [[["cancel", "the stop"], ["propose", "SELL", 12.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL of a partly filled entry (a partial close) | the evening after the close':
        [[["cancel", "the stop"], ["propose", "SELL", 12.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL of a partly filled entry (a partial close) | the next morning before the open':
        [[["cancel", "the stop"], ["propose", "SELL", 12.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL of a partly filled entry (a partial close) | a Saturday':
        [[["cancel", "the stop"], ["propose", "SELL", 12.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a strategy SELL with the entry still working | inside the session':
        [[["cancel", "an order"]], [], None, [], []],
    'a strategy SELL with the entry still working | at the bell, the bar ended inside':
        [[["cancel", "an order"]], [], None, [], []],
    'a strategy SELL with the entry still working | twenty seconds after the bell, the bar ended inside':
        [[["cancel", "an order"]], [], None, [], []],
    'a strategy SELL with the entry still working | the evening after the close':
        [[["cancel", "an order"]], [], None, [], []],
    'a strategy SELL with the entry still working | the next morning before the open':
        [[["cancel", "an order"]], [], None, [], []],
    'a strategy SELL with the entry still working | a Saturday':
        [[["cancel", "an order"]], [], None, [], []],
    'a time exit by max_hold_bars | inside the session':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a time exit by max_hold_bars | at the bell, the bar ended inside':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a time exit by max_hold_bars | twenty seconds after the bell, the bar ended inside':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a time exit by max_hold_bars | the evening after the close':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a time exit by max_hold_bars | the next morning before the open':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a time exit by max_hold_bars | a Saturday':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'an operator close through the executor | inside the session':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'an operator close through the executor | at the bell, the bar ended inside':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'an operator close through the executor | twenty seconds after the bell, the bar ended inside':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'an operator close through the executor | the evening after the close':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'an operator close through the executor | the next morning before the open':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'an operator close through the executor | a Saturday':
        [[["cancel", "the stop"], ["propose", "SELL", 31.0], ["approve"]], [], None, [], [["SELL", "close"]]],
    'a management pass beside the working stop | inside the session':
        [[], [], 31.0, [31.0], []],
    'a management pass beside the working stop | at the bell, the bar ended inside':
        [[], [], 31.0, [31.0], []],
    'a management pass beside the working stop | twenty seconds after the bell, the bar ended inside':
        [[], [], 31.0, [31.0], []],
    'a management pass beside the working stop | the evening after the close':
        [[], [], 31.0, [31.0], []],
    'a management pass beside the working stop | the next morning before the open':
        [[], [], 31.0, [31.0], []],
    'a management pass beside the working stop | a Saturday':
        [[], [], 31.0, [31.0], []],
    'a management pass after the stop is gone (stop repair) | inside the session':
        [[["protective", "SELL", 31.0]], [], 31.0, [31.0], []],
    'a management pass after the stop is gone (stop repair) | at the bell, the bar ended inside':
        [[["protective", "SELL", 31.0]], [], 31.0, [31.0], []],
    'a management pass after the stop is gone (stop repair) | twenty seconds after the bell, the bar ended inside':
        [[["protective", "SELL", 31.0]], [], 31.0, [31.0], []],
    'a management pass after the stop is gone (stop repair) | the evening after the close':
        [[["protective", "SELL", 31.0]], [], 31.0, [31.0], []],
    'a management pass after the stop is gone (stop repair) | the next morning before the open':
        [[["protective", "SELL", 31.0]], [], 31.0, [31.0], []],
    'a management pass after the stop is gone (stop repair) | a Saturday':
        [[["protective", "SELL", 31.0]], [], 31.0, [31.0], []],
    'a SELL handed to the emergency path | inside the session':
        [[["emergency", "SELL", 31.0], ["cancel", "the stop"]], [], None, [], []],
    'a SELL handed to the emergency path | at the bell, the bar ended inside':
        [[["emergency", "SELL", 31.0], ["cancel", "the stop"]], [], None, [], []],
    'a SELL handed to the emergency path | twenty seconds after the bell, the bar ended inside':
        [[["emergency", "SELL", 31.0], ["cancel", "the stop"]], [], None, [], []],
    'a SELL handed to the emergency path | the evening after the close':
        [[["emergency", "SELL", 31.0], ["cancel", "the stop"]], [], None, [], []],
    'a SELL handed to the emergency path | the next morning before the open':
        [[["emergency", "SELL", 31.0], ["cancel", "the stop"]], [], None, [], []],
    'a SELL handed to the emergency path | a Saturday':
        [[["emergency", "SELL", 31.0], ["cancel", "the stop"]], [], None, [], []],
    'an opening on a flat book | inside the session':
        [[["propose", "BUY", 9], ["approve"], ["protective", "SELL", 9.0]], [], 9.0, [9.0], [["BUY", "open"]]],
    'an opening on a flat book | at the bell, the bar ended inside':
        [[["propose", "BUY", 9], ["approve"], ["protective", "SELL", 9.0]], [], 9.0, [9.0], [["BUY", "open"]]],
    'an opening on a flat book | twenty seconds after the bell, the bar ended inside':
        [[["propose", "BUY", 9], ["approve"], ["protective", "SELL", 9.0]], [], 9.0, [9.0], [["BUY", "open"]]],
    'an opening on a flat book | the evening after the close':
        [[], [], None, [], [["BUY", "refused", "LSE regular session closed at 16:30; a market order sent at 20:00 Europe/London is held until the next session"]]],
    'an opening on a flat book | the next morning before the open':
        [[], [], None, [], [["BUY", "refused", "LSE regular session has not opened (08:00); a market order sent at 07:30 Europe/London is held until it does"]]],
    'an opening on a flat book | a Saturday':
        [[], [], None, [], [["BUY", "refused", "LSE has no regular session on 2026-07-11: a market order sent now is held until the next one"]]],
    'a pyramid add | inside the session':
        [[["propose", "BUY", 31], ["approve"], ["cancel", "the stop"], ["protective", "SELL", 62.0]], [], 62.0, [62.0], [["BUY", "open"]]],
    'a pyramid add | at the bell, the bar ended inside':
        [[["propose", "BUY", 31], ["approve"], ["cancel", "the stop"], ["protective", "SELL", 62.0]], [], 62.0, [62.0], [["BUY", "open"]]],
    'a pyramid add | twenty seconds after the bell, the bar ended inside':
        [[["propose", "BUY", 31], ["approve"], ["cancel", "the stop"], ["protective", "SELL", 62.0]], [], 62.0, [62.0], [["BUY", "open"]]],
    'a pyramid add | the evening after the close':
        [[], [], 31.0, [31.0], [["BUY", "refused", "LSE regular session closed at 16:30; a market order sent at 20:00 Europe/London is held until the next session"]]],
    'a pyramid add | the next morning before the open':
        [[], [], 31.0, [31.0], [["BUY", "refused", "LSE regular session has not opened (08:00); a market order sent at 07:30 Europe/London is held until it does"]]],
    'a pyramid add | a Saturday':
        [[], [], 31.0, [31.0], [["BUY", "refused", "LSE has no regular session on 2026-07-11: a market order sent now is held until the next one"]]],
}
