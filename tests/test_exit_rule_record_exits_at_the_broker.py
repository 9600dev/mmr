"""What reaches the broker around a holding whose exit rule could not be kept (unit D71).

The differential of exits for decision 8 of 2026-12-13 ("no order refused; when the rule
cannot be stored at apply_fill store none and log an ERROR ... The holding loses its time
exit, keeps stop / strategy SELL / mmr close"). Run through the real stack of
``native_protection_owner`` - MMR's propose and approve, the RPC handlers, the Trader's
coordinator and placement sink over a fake broker transport, the real executor and its two
journals. The account holds 100 shares of its own; a strategy buys 4 beside them.

Every exit below is sent with the entry carrying each rule of ``RULES``, and what reaches
the broker is compared with a literal. The literals do not depend on the rule:

  * for a rule that CAN be stored (none, a whole number, text the column casts) this file
    passes on the tree before the unit as well - nothing about those exits changed;
  * for a bar count that cannot be stored (the tuple of a trailing comma, a mapping) it fails
    there: the fill was never applied, every management pass raised, no stop was placed, and
    the strategy's SELL and the operator's close through the executor raised too. Now such a
    holding is an ordinary holding without that time exit;
  * for a time of day that states a UTC offset the five exits reached the broker the same
    before (the holding was recorded; it was each time-exit CHECK that raised) - what is new
    there is the ERROR, and the checks of the last section.

Measured against the tree before the unit, scenario by scenario (35 = 5 exits x 7 rules): 25
identical; 10 differ, all for the two bar counts that could not be stored:

  the strategy's SELL, the operator's close    nothing reached the broker (ConversionException);
                                               now SELL STP 4 (cancelled), SELL MKT 4
  `mmr sell 40` of the account's own shares    SELL MKT 40 both times; the strategy's stop
                                               (SELL STP 4) is now working beside it
  `mmr sell 104`, `mmr sell 150`               were SELL MKT 104: nothing recorded the
                                               strategy's 4, so no stop reserved them. Now SELL
                                               MKT 100 - what the stop leaves free, as beside
                                               every strategy holding - and the 4 stay with the
                                               strategy under its stop ("keeps stop / strategy
                                               SELL / mmr close")

The one thing that is NOT the same for such a holding as for one whose rule was stored is in
the last section: the time exit of the field that could not be kept does not fire, and the
one beside it does.
"""
import asyncio
import datetime as dt
import logging
import threading

import pandas as pd
import pytest

from test_auto_executor import (  # noqa: F401  (fixtures: the real SDK, proposal store, RPC handlers and Trader)
    TS, native_protection_owner, native_submit_owner)
from trader.data.event_store import EventType
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor, BarWork

UTC = dt.timezone.utc

STORED_TODAY = {
    'no rule': dict(),
    'a whole number of bars': dict(max_hold_bars=20),
    'text the column casts': dict(max_hold_bars='20'),
    'a time of day': dict(close_by_time=dt.time(15, 45)),
}
NOT_KEPT = {
    'the tuple from a trailing comma': dict(max_hold_bars=(20,)),
    'a time that states a UTC offset': dict(close_by_time=dt.time(15, 45, tzinfo=UTC)),
    'neither field can be kept': dict(max_hold_bars={'bars': 20}, close_by_time=dt.time(15, 45, tzinfo=UTC)),
}
RULES = {**STORED_TODAY, **NOT_KEPT}


def _at(ctx, monkeypatch, bar_ts):
    monkeypatch.setattr(ctx.manager, '_now_utc',
                        lambda: (bar_ts.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())


def at_the_broker(ctx):
    """Every order handed to the broker: (id, action, type, quantity, what the server called
    it, its status now)."""
    exit_class = {int(event.order_id): bool((event.metadata or {}).get('exit_class'))
                  for event in ctx.server.event_store.query_all(limit=200)
                  if event.event_type == EventType.ORDER_SUBMITTED}
    return [(int(trade.order.orderId), trade.order.action, trade.order.orderType,
             float(trade.order.totalQuantity), 'exit' if exit_class[int(trade.order.orderId)] else 'opening',
             trade.orderStatus.status) for trade in ctx.server.placed]


def errors(caplog):
    return [record.getMessage() for record in caplog.records
            if record.levelno >= logging.ERROR and record.name == 'auto_executor']


def a_strategy_holding_with_its_stop(ctx, monkeypatch, rule, *, quantity=4):
    """The strategy's BUY fills beside the account's own 100 and three management passes run:
    the holding is recorded and its disaster stop is working."""
    _at(ctx, monkeypatch, TS)
    ctx.manager._process_signal(ctx.work(quantity=quantity, **rule))
    opening, = ctx.server.placed
    ctx.fill(opening)
    for _pass in range(3):
        ctx.manager.manage_positions()
    held = ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)
    assert held is not None and held['quantity'] == quantity
    assert at_the_broker(ctx) == [(1, 'BUY', 'MKT', float(quantity), 'opening', 'Filled'),
                                  (2, 'SELL', 'STP', float(quantity), 'exit', 'Submitted')]
    assert held['protective_order_id'] == 2
    return held


def _fill_the_last_order(ctx):
    ctx.fill(ctx.server.placed[-1])
    ctx.manager.manage_positions()


def _mmr_sell(ctx, quantity):
    """`mmr sell AUDIT --market --quantity N`: the call the command makes."""
    reply = asyncio.run(ctx.api.place_order_simple(
        contract=ctx.contract, action='SELL', equity_amount=None, quantity=quantity, limit_price=None,
        market_order=True))
    return reply.is_success()


# --- the exits ---------------------------------------------------------------------------------
# each: (what is asked, what has reached the broker afterwards, the account's shares afterwards,
#        whether the strategy still has its holding)

def the_strategys_sell(ctx, monkeypatch):
    later = TS + pd.Timedelta(minutes=2)
    _at(ctx, monkeypatch, later)
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=later))
    _fill_the_last_order(ctx)


def the_operators_close_through_the_executor(ctx, monkeypatch):
    """`mmr close` of a strategy's holding is handed to that strategy's executor."""
    ctx.manager._worker, ctx.manager._started = threading.current_thread(), True    # this thread is the worker
    assert ctx.manager.operator_close(ctx.owner, ctx.contract.conId, 'flatten')['status'] == 'SUBMITTED'
    _fill_the_last_order(ctx)


def a_partial_close_of_the_accounts_own_shares(ctx, monkeypatch):
    """`mmr sell --quantity 40` beside the strategy's working stop."""
    assert _mmr_sell(ctx, 40) is True
    _fill_the_last_order(ctx)


def a_close_of_all_the_account_holds_beside_the_stop(ctx, monkeypatch):
    """`mmr sell --quantity 104`: 100 of the account's own and the strategy's 4, whose stop is
    working. What goes out is the 100 that stop leaves free - as beside any strategy's stop."""
    assert _mmr_sell(ctx, 104) is True
    _fill_the_last_order(ctx)


def the_reduction_half_of_a_position_crossing_sell(ctx, monkeypatch):
    """`mmr sell --quantity 150` against 104 held, 4 of them under the strategy's stop: the
    reduction is what the stop leaves free, and the opening remainder faces the approval gate."""
    _mmr_sell(ctx, 150)
    _fill_the_last_order(ctx)


EXITS = {
    "the strategy's SELL": (the_strategys_sell, [
        (1, 'BUY', 'MKT', 4.0, 'opening', 'Filled'), (2, 'SELL', 'STP', 4.0, 'exit', 'Cancelled'),
        (3, 'SELL', 'MKT', 4.0, 'exit', 'Filled')], 100, False),
    "the operator's close through the executor": (the_operators_close_through_the_executor, [
        (1, 'BUY', 'MKT', 4.0, 'opening', 'Filled'), (2, 'SELL', 'STP', 4.0, 'exit', 'Cancelled'),
        (3, 'SELL', 'MKT', 4.0, 'exit', 'Filled')], 100, False),
    "a partial close of the account's own shares": (a_partial_close_of_the_accounts_own_shares, [
        (1, 'BUY', 'MKT', 4.0, 'opening', 'Filled'), (2, 'SELL', 'STP', 4.0, 'exit', 'Submitted'),
        (3, 'SELL', 'MKT', 40.0, 'exit', 'Filled')], 64, True),
    'a close of all the account holds, beside the stop': (a_close_of_all_the_account_holds_beside_the_stop, [
        (1, 'BUY', 'MKT', 4.0, 'opening', 'Filled'), (2, 'SELL', 'STP', 4.0, 'exit', 'Submitted'),
        (3, 'SELL', 'MKT', 100.0, 'exit', 'Filled')], 4, True),
    'the reduction half of a position-crossing SELL': (the_reduction_half_of_a_position_crossing_sell, [
        (1, 'BUY', 'MKT', 4.0, 'opening', 'Filled'), (2, 'SELL', 'STP', 4.0, 'exit', 'Submitted'),
        (3, 'SELL', 'MKT', 100.0, 'exit', 'Filled')], 4, True),
}


@pytest.mark.parametrize('rule', list(RULES))
@pytest.mark.parametrize('exit_', list(EXITS))
def test_an_exit_reaches_the_broker_the_same_whatever_rule_the_entry_carried(
        native_protection_owner, monkeypatch, caplog, exit_, rule):
    ctx = native_protection_owner
    send, reaches_the_broker, the_account_holds, the_strategy_still_holds = EXITS[exit_]
    with caplog.at_level(logging.ERROR, logger='auto_executor'):
        a_strategy_holding_with_its_stop(ctx, monkeypatch, RULES[rule])

        send(ctx, monkeypatch)

    assert at_the_broker(ctx) == reaches_the_broker
    assert ctx.server.inventory == the_account_holds
    assert (ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is not None) == the_strategy_still_holds
    # nothing is said for a rule that is stored; one ERROR, once, for one that is not
    assert len(errors(caplog)) == (1 if rule in NOT_KEPT else 0)


# ---------------------------------------------------------------------------
# After the fill: passes, a restart, another strategy
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('rule', list(NOT_KEPT))
def test_the_passes_a_restart_and_another_strategys_entry_run_behind_such_a_holding(
        native_protection_owner, monkeypatch, caplog, rule):
    """BUG-08 as registered: the OPEN intent stayed WORKING, every management pass and every
    restart raised, and every strategy's later BUY was dropped behind it."""
    ctx = native_protection_owner
    conid = ctx.contract.conId
    with caplog.at_level(logging.ERROR, logger='auto_executor'):
        a_strategy_holding_with_its_stop(ctx, monkeypatch, NOT_KEPT[rule])
        said, = errors(caplog)
        assert said.startswith(f'auto-executor: {ctx.owner} conId {conid} intent auto-')
        assert said.endswith("the holding is recorded WITHOUT that time exit; its stop, the strategy's SELL and "
                             "`mmr close` remain")
        opening, = ctx.manager.intents.all(strategy=ctx.owner, conid=conid, kind='OPEN')
        assert opening['status'] == 'FILLED'

        ctx.manager.intents.journal.close()                         # the service restarts
        ctx.manager = AutoExecutor(ctx.path, paper_trading=True, event_store=ctx.events,
                                   cooldown_seconds=0, sdk_factory=lambda: ctx.sdk)
        _at(ctx, monkeypatch, TS)
        for _pass in range(3):
            ctx.manager.manage_positions()
        assert ctx.manager.state.open_position(ctx.owner, conid)['protective_order_id'] == 2
        (snapshot,), _checkpoints = ctx.manager.state.ownership_snapshot([])
        assert (snapshot['close_by_time'], snapshot['max_hold_bars']) == (None, None)

        ctx.manager._process_signal(ctx.work(strategy_name='another_strategy', quantity=3))
        ctx.fill(ctx.server.placed[-1])
        for _pass in range(2):
            ctx.manager.manage_positions()
        assert ctx.manager.state.open_position('another_strategy', conid)['quantity'] == 3
        assert errors(caplog) == [said]

    assert [row[1:5] for row in at_the_broker(ctx)] == [
        ('BUY', 'MKT', 4.0, 'opening'), ('SELL', 'STP', 4.0, 'exit'),
        ('BUY', 'MKT', 3.0, 'opening'), ('SELL', 'STP', 3.0, 'exit')]
    assert ctx.server.inventory == 107


# ---------------------------------------------------------------------------
# The time exits: the field that could not be kept does not fire; the one beside it does
# ---------------------------------------------------------------------------

def _a_bar(ctx, minutes, bars_held):
    ctx.manager._process_bar(BarWork(ctx.owner, ctx.contract.conId, TS + pd.Timedelta(minutes=minutes), bars_held))


def test_a_bar_count_that_is_kept_closes_the_holding_when_it_runs_out(native_protection_owner, monkeypatch):
    """The control: unchanged by the unit."""
    ctx = native_protection_owner
    a_strategy_holding_with_its_stop(ctx, monkeypatch, dict(max_hold_bars='5'))
    _at(ctx, monkeypatch, TS + pd.Timedelta(minutes=6))
    _a_bar(ctx, 6, 6)
    assert [row[1:5] for row in at_the_broker(ctx)][2:] == [('SELL', 'MKT', 4.0, 'exit')]


def test_a_holding_recorded_without_its_bar_count_has_no_bar_count_exit_and_keeps_its_stop(
        native_protection_owner, monkeypatch):
    """R1: "The holding loses its time exit, keeps stop / strategy SELL / mmr close"."""
    ctx = native_protection_owner
    a_strategy_holding_with_its_stop(ctx, monkeypatch, dict(max_hold_bars=(5,)))
    _at(ctx, monkeypatch, TS + pd.Timedelta(minutes=30))
    _a_bar(ctx, 30, 30)
    ctx.manager.manage_positions()
    assert at_the_broker(ctx) == [(1, 'BUY', 'MKT', 4.0, 'opening', 'Filled'),
                                  (2, 'SELL', 'STP', 4.0, 'exit', 'Submitted')]


def test_the_time_of_day_beside_a_bar_count_that_could_not_be_kept_still_closes_the_holding(
        native_protection_owner, monkeypatch):
    """R3: a flatten at 10:45 that can be honoured is not discarded because the bar count
    beside it was a tuple."""
    ctx = native_protection_owner
    a_strategy_holding_with_its_stop(ctx, monkeypatch, dict(max_hold_bars=(20,), close_by_time=dt.time(10, 45)))
    _at(ctx, monkeypatch, TS + pd.Timedelta(minutes=3))
    _a_bar(ctx, 3, 3)                                   # 10:42
    assert len(ctx.server.placed) == 2
    _at(ctx, monkeypatch, TS + pd.Timedelta(minutes=6))
    _a_bar(ctx, 6, 6)                                   # 10:45
    assert [row[1:5] for row in at_the_broker(ctx)][2:] == [('SELL', 'MKT', 4.0, 'exit')]
    assert ctx.server.placed[1].orderStatus.status == 'Cancelled'


def test_the_bar_count_beside_a_time_of_day_that_could_not_be_kept_still_closes_the_holding(
        native_protection_owner, monkeypatch):
    ctx = native_protection_owner
    a_strategy_holding_with_its_stop(
        ctx, monkeypatch, dict(max_hold_bars=5, close_by_time=dt.time(10, 41, tzinfo=UTC)))
    _at(ctx, monkeypatch, TS + pd.Timedelta(minutes=3))
    _a_bar(ctx, 3, 3)                                   # 10:42, past the time of day that was not kept
    assert len(ctx.server.placed) == 2
    _at(ctx, monkeypatch, TS + pd.Timedelta(minutes=6))
    _a_bar(ctx, 6, 6)
    assert [row[1:5] for row in at_the_broker(ctx)][2:] == [('SELL', 'MKT', 4.0, 'exit')]
