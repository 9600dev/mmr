"""What reaches the broker around an entry whose close-by time is now REPORTED (unit C43).

The unit adds a line where an entry's ``close_by_time`` is read as no rule (``''``, ``0``,
``False`` - BUG-319) or loses the zone it named (BUG-321). It refuses nothing and changes no
record, and the one order path it touches is the entry's. This file is the differential for
that claim: five exits - the strategy's SELL, the operator's close through the executor, a
partial close of the account's own shares, a close of all the account holds beside the
strategy's working stop, and the reduction half of a position-crossing SELL - are sent
through the real stack of ``native_protection_owner`` (MMR's propose and approve, the RPC
handlers, the Trader's coordinator and placement sink over a fake broker transport, the real
executor and its journals) behind an entry in each state the unit newly reports, and what
has reached the broker is compared with a literal. So is the time exit itself: the rule that
lost its zone is stored and fires on the session clock exactly as before (what it SHOULD
mean is decision 175, the owner's), and a holding whose rule was read as none has none.

The one order the unit's own function sends that the server can call an exit is there too:
the executor's BUY over a short it did not see (the short appears after its read, or its read
comes back incomplete) passes the line this unit added on its way out, and the server stamps
it exit-class. It reaches the broker as it did: BUY MKT 4, an exit, and its fill is applied.

The literals are those of an entry with no rule at all (tests/
test_exit_rule_record_exits_at_the_broker.py, tests/test_executor_entry_over_unseen_short.py).
The file names nothing the unit added, on purpose: it runs unchanged on the tree before the
unit, and it was - 38 passed there and 38 pass here, the same assertions.
"""
import datetime as dt
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from test_auto_executor import (  # noqa: F401  (fixtures: the real SDK, proposal store, RPC handlers and Trader)
    AWARE_TS, TS, native_protection_owner, native_submit_owner)
from test_executor_entry_over_unseen_short import UNSEEN, decisions, reached_the_broker
from test_exit_rule_record_exits_at_the_broker import (
    EXITS, _a_bar, _at, a_strategy_holding_with_its_stop, at_the_broker)

NEW_YORK = ZoneInfo('America/New_York')
SYDNEY_BAR = AWARE_TS.tz_convert('Australia/Sydney')
NEW_YORK_BAR = AWARE_TS.tz_convert('America/New_York')

REPORTED = {
    "'' is read as no rule": dict(close_by_time=''),
    '0 is read as no rule': dict(close_by_time=0),
    'False is read as no rule': dict(close_by_time=False),
    'a named zone, read on a Sydney session clock':
        dict(close_by_time=dt.time(15, 45, tzinfo=NEW_YORK), bar_ts=SYDNEY_BAR),
    'a named zone, read on its own session clock':
        dict(close_by_time=dt.time(15, 45, tzinfo=NEW_YORK), bar_ts=NEW_YORK_BAR),
}
STORED = {
    "'' is read as no rule": None, '0 is read as no rule': None, 'False is read as no rule': None,
    'a named zone, read on a Sydney session clock': dt.time(15, 45),
    'a named zone, read on its own session clock': dt.time(15, 45),
}


@pytest.mark.parametrize('state', list(REPORTED))
@pytest.mark.parametrize('exit_', list(EXITS))
def test_an_exit_reaches_the_broker_the_same_behind_an_entry_whose_rule_is_now_reported(
        native_protection_owner, monkeypatch, exit_, state):
    ctx = native_protection_owner
    send, reaches_the_broker, the_account_holds, the_strategy_still_holds = EXITS[exit_]
    held = a_strategy_holding_with_its_stop(ctx, monkeypatch, REPORTED[state])
    assert held['close_by_time'] == STORED[state]

    send(ctx, monkeypatch)

    assert at_the_broker(ctx) == reaches_the_broker
    assert ctx.server.inventory == the_account_holds
    assert (ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is not None) == the_strategy_still_holds


@pytest.mark.parametrize('state', list(REPORTED))
@pytest.mark.parametrize('unseen', sorted(UNSEEN))
def test_the_executors_buy_over_a_short_it_did_not_see_is_sent_as_the_exit_the_server_calls_it(
        native_protection_owner, monkeypatch, unseen, state):
    """Short 50, BUY 4, through the very function the unit edits: the order reaches the broker,
    the Trader stamps it exit_class, its fill buys back 4 of the 50 and is applied."""
    ctx = native_protection_owner
    UNSEEN[unseen](ctx, monkeypatch, -50)
    _at(ctx, monkeypatch, TS)

    ctx.manager._process_signal(ctx.work(quantity=4, **REPORTED[state]))

    assert reached_the_broker(ctx) == [('BUY', 'MKT', 4.0, 'exit')]
    assert [(action, decision) for action, decision, _reason in decisions(ctx)] == [('BUY', 'open')]
    opening, = ctx.server.placed
    ctx.fill(opening)
    assert ctx.server.inventory == -46
    ctx.manager.manage_positions()
    held = ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)
    assert held['quantity'] == 4 and held['close_by_time'] == STORED[state]
    assert reached_the_broker(ctx) == [('BUY', 'MKT', 4.0, 'exit')]


@pytest.mark.parametrize('bar', [SYDNEY_BAR, NEW_YORK_BAR], ids=['a Sydney session', "the zone's own session"])
def test_the_time_exit_of_a_rule_that_lost_its_zone_fires_on_the_clock_of_its_bars_as_before(
        native_protection_owner, monkeypatch, bar):
    """10:45 "New York" is stored as 10:45 and closes the holding on the 10:45 bar it is handed."""
    ctx = native_protection_owner
    a_strategy_holding_with_its_stop(
        ctx, monkeypatch, dict(close_by_time=dt.time(10, 45, tzinfo=NEW_YORK), bar_ts=bar))
    _at(ctx, monkeypatch, TS + pd.Timedelta(minutes=3))
    _a_bar(ctx, 3, 3)                                   # 10:42
    assert len(ctx.server.placed) == 2
    _at(ctx, monkeypatch, TS + pd.Timedelta(minutes=6))
    _a_bar(ctx, 6, 6)                                   # 10:45
    assert [row[1:5] for row in at_the_broker(ctx)][2:] == [('SELL', 'MKT', 4.0, 'exit')]
    assert ctx.server.placed[1].orderStatus.status == 'Cancelled'


def test_a_holding_whose_rule_was_read_as_none_has_no_time_exit_and_keeps_its_stop(
        native_protection_owner, monkeypatch):
    ctx = native_protection_owner
    a_strategy_holding_with_its_stop(ctx, monkeypatch, dict(close_by_time=''))
    _at(ctx, monkeypatch, TS + pd.Timedelta(minutes=30))
    _a_bar(ctx, 30, 30)
    ctx.manager.manage_positions()
    assert at_the_broker(ctx) == [(1, 'BUY', 'MKT', 4.0, 'opening', 'Filled'),
                                  (2, 'SELL', 'STP', 4.0, 'exit', 'Submitted')]
