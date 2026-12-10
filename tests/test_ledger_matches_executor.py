"""The PnL ledger and the AutoExecutor agree about what a strategy holds.

Register gap G63, S15 property 8: whenever no order of a strategy is working,
the ledger's open quantity for (strategy, conId) equals the quantity the
executor attributes to that strategy. Nothing compared the two: the ledger's
`open_lots` is read only by `mmr strategies pnl`, the executor's attribution
only by the executor. They are computed from different records of the same
fills - the ledger from the ORDER_FILLED rows the order tracker writes under
the order's owner tag, the executor from the execution snapshot of its own
intents - so a fill attributed to another owner, counted twice, or missed by
one of them would show as a difference here and nowhere else.

Driven on the native harness of tests/test_auto_executor.py: the real SDK
propose / approve path, the real TraderServiceApi and Trader over a fake broker
transport, the real OrderLifecycleTracker writing into a real EventStore, and
a real AutoExecutor. Only the broker's fill is simulated.
"""
import pandas as pd
import pytest

from test_auto_executor import TS, native_submit_owner  # noqa: F401  (the fixture)
from trader.data.event_store import EventStore
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module


@pytest.fixture(autouse=True)
def bar_clock(monkeypatch):
    """The executor judges a bar's age against the clock. Each signal here is
    decided ten seconds after its bar closed, whatever the wall clock says."""
    clock = {'now': (TS.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime()}
    monkeypatch.setattr(auto_executor_module.AutoExecutor, '_now_utc', lambda self: clock['now'])

    def at(bar_ts):
        clock['now'] = (bar_ts.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime()

    return at


def _ledger_quantity(ctx):
    """Open shares the ledger attributes to the strategy in the instrument."""
    report = EventStore(ctx.server.duckdb_path).realized_pnl_by_strategy()
    bucket = report['strategies'].get(ctx.owner, {'open_lots': []})
    return sum(lot['quantity'] for lot in bucket['open_lots'] if lot['conid'] == ctx.contract.conId), report


def _executor_quantity(ctx):
    position = ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)
    return 0.0 if position is None else position['quantity']


def _nothing_working(ctx):
    return all(trade.orderStatus.status in ('Filled', 'Cancelled') for trade in ctx.server.placed)


def _agree(ctx, expected):
    assert _nothing_working(ctx)
    ledger, report = _ledger_quantity(ctx)
    assert ledger == _executor_quantity(ctx) == expected
    return report


def _signal(ctx, bar_clock, minute, **work):
    bar_ts = TS + pd.Timedelta(minutes=minute)
    bar_clock(bar_ts)
    placed = len(ctx.server.placed)
    ctx.manager._process_signal(ctx.work(bar_ts=bar_ts, **work))
    assert len(ctx.server.placed) == placed + 1, 'the signal placed no order'
    return ctx.server.placed[-1]


def _open(ctx, bar_clock, quantity, minute):
    entry = _signal(ctx, bar_clock, minute, quantity=quantity)
    assert entry.order.action == 'BUY' and entry.order.totalQuantity == quantity
    return entry


def _close(ctx, bar_clock, minute):
    exit_trade = _signal(ctx, bar_clock, minute, action=Action.SELL)
    assert exit_trade.order.action == 'SELL'
    return exit_trade


def test_the_ledger_and_the_executor_agree_through_an_open_a_close_and_a_reopen(native_submit_owner, bar_clock):
    ctx = native_submit_owner
    _agree(ctx, 0.0)                                   # nothing traded: neither holds anything

    entry = _open(ctx, bar_clock, 4, 0)
    ctx.fill(entry)
    ctx.manager.manage_positions()
    report = _agree(ctx, 4.0)
    # The broker account held 100 shares before the strategy bought: the
    # ledger attributes the strategy its own 4, not the account's 104.
    assert ctx.server.inventory == 104
    assert set(report['strategies']) == {ctx.owner}
    assert report['unmatched_sells'] == 0

    exit_trade = _close(ctx, bar_clock, 1)
    assert exit_trade.order.totalQuantity == 4
    ctx.fill(exit_trade)
    ctx.manager.manage_positions()
    report = _agree(ctx, 0.0)
    assert ctx.server.inventory == 100
    bucket = report['strategies'][ctx.owner]
    assert bucket['closed_trades'] == 1 and bucket['open_lots'] == []
    assert bucket['realized_total'] == pytest.approx(0.0)          # bought and sold at 10
    assert report['unmatched_sells'] == 0

    again = _open(ctx, bar_clock, 3, 2)
    ctx.fill(again)
    ctx.manager.manage_positions()
    report = _agree(ctx, 3.0)
    assert report['strategies'][ctx.owner]['closed_trades'] == 1
    assert ctx.server.inventory == 103


def test_the_ledger_and_the_executor_agree_when_the_exit_fills_in_parts(native_submit_owner, bar_clock):
    ctx = native_submit_owner
    entry = _open(ctx, bar_clock, 4, 0)
    ctx.fill(entry, 1, status='Submitted')              # the entry itself arrives in two fills
    ctx.fill(entry)
    ctx.manager.manage_positions()
    _agree(ctx, 4.0)

    exit_trade = _close(ctx, bar_clock, 1)
    ctx.fill(exit_trade, 1, status='Submitted')
    ctx.fill(exit_trade, 3, status='Submitted')
    ctx.fill(exit_trade)
    ctx.manager.manage_positions()
    report = _agree(ctx, 0.0)
    # One exit order in three fills is one closed trade of four shares.
    trade, = report['closed_trades']
    assert (trade['strategy'], trade['conid'], trade['quantity'], trade['fills']) == (
        ctx.owner, ctx.contract.conId, 4.0, 3)
    assert report['unmatched_sells'] == 0 and ctx.server.inventory == 100
