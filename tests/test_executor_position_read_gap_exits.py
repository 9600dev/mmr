"""The differential of exits for "no entry on a position read that says it is incomplete" (decision 59, unit D68).

The owner's answer has two halves: "Refuse the open (recommended); closes unaffected". This
file is the second half, and the acceptance test of the unit. The executor's exits are driven
through a real ``AutoExecutor`` (real DuckDB holdings, real SQLite intent journal) over a
holding it opened on a complete read, and each is then made IN THE STATES THE RULE NEWLY
REFUSES AN ENTRY IN: the trader's snapshot says its positions are incomplete (with the rows it
has, or with none), does not say, lists a row with no size beside the holding - and the same
through a positions frame that carries ``attrs['complete']``. Everything that reaches the
broker stand-in - every proposal, approval, cancel, protective order and emergency close, in
order - is written down twice: during the act, in the state, and during the next management
pass once the read is whole again; with what is then left of the holding and its stop.

``BEFORE`` is that record made by this file's scenarios in a tree of the commit before the
unit (de50d6e6; ``MMR_D68_EXITS_DUMP=/some/file`` writes it out, and the scenarios import
nothing the unit added). The test holds the tree to it:

* EVERY EXIT, in every state, reaches the broker exactly as it did: a strategy's SELL beside
  its working stop, the same with no stop (a plain close), a SELL of a partly filled entry (a
  partial close), a SELL while the entry is still working, a time exit, an operator's close
  through the executor, a management pass beside the working stop (nothing is cancelled),
  stop repair after the stop is gone, and a SELL handed to the emergency path and sent by it.
  What ``BEFORE`` shows of the code as it was: a close, a time exit, an operator's close, an
  emergency close and a stop's repair WAIT on a read that says it is incomplete (the executor
  sells what it holds clamped to what the broker shows, and cannot clamp to a read with a
  gap) and go out, whole, at the next pass on a whole read; the cancel of an entry that is
  still working does not wait. This unit moves none of that, in either direction.
* THE ENTRIES are the only rows that differ, and only in those states: an opening and a
  pyramid add went out (``BEFORE`` - and the stop of what they bought waited for the next
  whole read) and are now not sent (``REFUSED_NOW``) - "Refuse the open". A refused add
  leaves the stack and its stop as they were, and nothing of a refused entry is remembered.

THROUGH THE REAL TRADER (the last section: MMR's propose and approve, the RPC handlers, the
Trader's coordinator and placement sink over a fake broker transport), with the state made
the way production makes it - the Trader's positions request is not answered, so its own
snapshot says ``positions_complete: False`` and lists nothing: a strategy's close beside its
working stop waits and goes out whole when the request is answered; an operator's partial
close and the reduction half of an operator's position-crossing order are placed while it is
not (the executor is not on their path, and they are here so that the comparison says so);
and the executor's entry is not sent. Each passes unchanged in the tree before the unit,
except the entry.

The one order of the executor that the TRADER classifies as a reduction without the executor
meaning it - an entry over a short it did not see - is the state the question was put for,
and is held in tests/test_executor_entry_over_unseen_short.py: sent and exit-class after a
complete read (unchanged), not sent on a read that says it is incomplete (the difference the
answer accepts).

Every size, price and id in this file is invented.
"""
import json
import os
import threading

import pandas as pd
import pytest

from review.test_review_strategy_contract import FakeResult, LifecycleSDK
from test_auto_executor import TS as NATIVE_TS, native_protection_owner, native_submit_owner  # noqa: F401  (fixtures)
from test_executor_entry_over_unseen_short import _at, decisions, reached_the_broker
from test_intent_support import CONID, OWNER, SnapshotSDK, TS, build_executor, make_work
from trader.objects import Action
from trader.strategy.auto_executor import BarWork

OTHER = 2222
NAN = float('nan')
_ABSENT = 'absent'


class _Recording:
    """One ordered list of what reached the broker, and a position read that can be told what
    to say of itself and what to list beside the stand-in's own fills."""

    def _recording(self):
        self.wire = []
        self.says = True
        self.no_rows = False
        self.extra = {}

    def positions(self):
        merged = {} if self.no_rows else dict(self.broker)
        merged.update(self.extra)
        frame = pd.DataFrame([dict(conId=conid, position=size, avgCost=self.avg_cost)
                              for conid, size in merged.items() if size != 0])
        return self._stated(frame)

    def propose(self, **kwargs):
        self.wire.append(['propose', kwargs['action'], kwargs['quantity']])
        return super().propose(**kwargs)

    def approve(self, pid, **kwargs):
        self.wire.append(['approve', kwargs] if kwargs else ['approve'])
        return super().approve(pid, **kwargs)

    def cancel(self, oid):
        self.wire.append(['cancel', 'the stop' if oid in self.active_stops else 'an order'])
        return super().cancel(oid)

    def place_protective_order(self, **kwargs):
        self.wire.append(['protective', kwargs.get('action', 'SELL'), kwargs['quantity']])
        return super().place_protective_order(**kwargs)

    def emergency_close_position(self, con_id, quantity, strategy_name, client_intent_id):
        self.wire.append(['emergency', 'SELL', quantity])
        order_id = 5000 + len(self.accepted)
        self.broker[int(con_id)] = self.broker.get(int(con_id), 0.0) - quantity
        self.accepted.append(dict(orderId=order_id, orderRef=strategy_name, conId=int(con_id), status='Filled',
                                  action='SELL', orderType='MKT', totalQuantity=quantity, filled=quantity,
                                  avgFillPrice=self.avg_cost, clientIntentId=client_intent_id))
        return FakeResult(ok=True, obj=[order_id])


class SnapshotTrader(_Recording, SnapshotSDK):
    """The production adapter: the trader's execution_snapshot answer."""

    def __init__(self):
        super().__init__()
        self._recording()

    def _stated(self, frame):
        return frame

    def execution_snapshot(self, intent_id='', order_ids=None):
        snapshot = super().execution_snapshot(intent_id=intent_id, order_ids=order_ids)
        if self.says == _ABSENT:
            del snapshot['positions_complete']
        else:
            snapshot['positions_complete'] = self.says
        return snapshot


class FrameTrader(_Recording, LifecycleSDK):
    """The compatibility adapter: a positions frame that carries ``attrs['complete']``."""

    def __init__(self):
        super().__init__()
        self._recording()

    def _stated(self, frame):
        frame.attrs['complete'] = self.says
        return frame


# name: (adapter, what the read says of itself, lists no rows at all, rows beside the fills)
STATES = {
    'a complete read': (SnapshotTrader, True, False, {}),
    'the snapshot says incomplete': (SnapshotTrader, False, False, {}),
    'the snapshot says incomplete and lists no row': (SnapshotTrader, False, True, {}),
    'the snapshot does not say': (SnapshotTrader, _ABSENT, False, {}),
    'a row with no size beside the holding': (SnapshotTrader, True, False, {OTHER: NAN}),
    'a complete frame': (FrameTrader, True, False, {}),
    'the frame says incomplete': (FrameTrader, False, False, {}),
}
# The states in which an entry is newly refused, and what its decision row says.
REFUSED_NOW = {
    'the snapshot says incomplete': 'the position read is incomplete',
    'the snapshot says incomplete and lists no row': 'the position read is incomplete',
    'the snapshot does not say': 'the position read is incomplete',
    'a row with no size beside the holding': 'a position row has no size that can be read',
    'the frame says incomplete': 'the position read is incomplete',
}


# ── the exits (and, last, the two entries) ───────────────────────────────────────────────────
# Each takes (executor, trader) with the holding there and the state set, and makes ONE act.

def a_strategy_sell(ex, trader):
    ex._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))


def a_time_exit_by_max_hold_bars(ex, trader):
    ex._process_bar(BarWork(OWNER, CONID, TS + pd.Timedelta(minutes=20), 20))


def an_operator_close(ex, trader):
    ex._worker = threading.current_thread()         # the calling thread stands in for the worker
    ex._started = True
    ex.operator_close(OWNER, CONID, 'flatten before the weekend')


def a_management_pass(ex, trader):
    ex.manage_positions()


def a_management_pass_after_the_stop_is_gone(ex, trader):
    for oid in list(trader.active_stops):
        trader.cancelled_stops[oid] = trader.active_stops.pop(oid)
    ex._snapshot_cache = None
    ex.manage_positions()


def an_emergency_close(ex, trader):
    """The executor's own state cannot be read while a SELL is processed: the exit is handed to
    the emergency path, and the next pass sends it."""
    def unreadable(work):
        raise RuntimeError('local execution state unavailable')
    ex._process_signal_durable = unreadable
    ex._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    ex._snapshot_cache = None
    ex.manage_positions()


def an_opening_on_a_flat_book(ex, trader):
    ex._process_signal(make_work(quantity=9))


def a_pyramid_add(ex, trader):
    ex._process_signal(make_work(quantity=31, pyramid_max_adds=2, bar_ts=TS + pd.Timedelta(minutes=1)))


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
    """[the wire during the act, the wire of the next management pass once the read is whole
    again, what the strategy then holds, its working stops' sizes, the decision rows written]."""
    stop_pct, first, before_open, after_open, make = ACTS[act]
    adapter, says, no_rows, extra = STATES[state]
    trader = adapter()
    ex, _path = build_executor(tmp_path, trader, monkeypatch, name=f'{abs(hash((act, state)))}',
                               protective_pct=stop_pct)
    ex._reconciled = True
    ex.cooldown_seconds = 0.0
    for name, value in before_open.items():
        setattr(trader, name, value)
    if first is not None:
        ex._process_signal(make_work(**first))                  # opened on a complete read
        assert trader.wire[:2] == [['propose', 'BUY', first['quantity']], ['approve']], trader.wire
    for name in before_open:
        setattr(trader, name, None)                             # the exit fills in full
    after_open(trader)
    del trader.wire[:]
    rows_before = ex.state.db.execute('SELECT count(*) FROM auto_exec_bar_log', fetch='one')[0]
    trader.says, trader.no_rows, trader.extra = says, no_rows, dict(extra)
    ex._snapshot_cache = None
    make(ex, trader)
    during = list(trader.wire)
    del trader.wire[:]
    # The read is whole again: what a pass could not do on the gap is done by the next one.
    trader.says, trader.no_rows, trader.extra = True, False, {}
    ex._snapshot_cache = None
    ex.manage_positions()
    held = ex.state.open_position(OWNER, CONID)
    decisions = ex.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log ORDER BY created', fetch='all')[rows_before:]
    return [during, list(trader.wire), None if held is None else held['quantity'],
            sorted(stop['quantity'] for stop in trader.active_stops.values()),
            [list(row) if row[1] == 'refused' else list(row[:2]) for row in decisions]]


def _key(act, state):
    return f'{act} | {state}'


@pytest.mark.parametrize('state', list(STATES))
@pytest.mark.parametrize('act', list(EXITS))
def test_an_exit_reaches_the_broker_as_it_did_before_the_rule(tmp_path, monkeypatch, act, state):
    now = json.loads(json.dumps(what_reaches_the_broker(tmp_path, monkeypatch, act, state)))
    dump = os.environ.get('MMR_D68_EXITS_DUMP')
    if dump:
        with open(dump, 'a', encoding='utf-8') as out:
            out.write(json.dumps([_key(act, state), now]) + '\n')
        return
    assert now == BEFORE[_key(act, state)], f'{act}, {state}: an exit differs from the tree before the rule'


@pytest.mark.parametrize('state', list(STATES))
@pytest.mark.parametrize('act', list(ENTRIES))
def test_an_entry_is_the_only_thing_that_differs_and_only_where_the_read_has_a_gap(tmp_path, monkeypatch, act, state):
    now = json.loads(json.dumps(what_reaches_the_broker(tmp_path, monkeypatch, act, state)))
    dump = os.environ.get('MMR_D68_EXITS_DUMP')
    if dump:
        with open(dump, 'a', encoding='utf-8') as out:
            out.write(json.dumps([_key(act, state), now]) + '\n')
        return
    before = BEFORE[_key(act, state)]
    if state not in REFUSED_NOW:
        assert now == before, f'{act}, {state}: an entry on a read without a gap differs'
        assert ['propose', 'BUY', 9 if act == 'an opening on a flat book' else 31] in now[0], 'the control is sent'
        return
    wire, later, held, stops, decisions = now
    assert wire == [], 'nothing is proposed, approved, cancelled or placed for the refused entry'
    assert later == [], 'and nothing of it is remembered: the next pass on a whole read sends nothing'
    assert decisions == [['BUY', 'refused', f'{REFUSED_NOW[state]}: an automated entry is not sent on it']]
    # The stack and its stop are as the first lot left them (nothing, for the opening).
    assert (held, stops) == ((None, []) if act == 'an opening on a flat book' else (31, [31]))
    # Before the rule the same entry went out: this is the difference "Refuse the open" accepts.
    assert ['propose', 'BUY', 9 if act == 'an opening on a flat book' else 31] in before[0]


def test_the_exits_are_not_vacuous():
    """The comparison would pass on empty records. On a complete read each exit that sells,
    sells what the strategy holds in the pass that asked; in the states of the rule the same
    sale goes out at the next pass on a whole read - none is lost, and every one is compared."""
    sells = {
        'a strategy SELL beside its working stop': 31, 'a strategy SELL with no stop (a plain close)': 31,
        'a strategy SELL of a partly filled entry (a partial close)': 12.0,
        'a time exit by max_hold_bars': 31, 'an operator close through the executor': 31,
    }
    for act, quantity in sells.items():
        for state in ('a complete read', 'a complete frame'):
            wire = BEFORE[_key(act, state)][0]
            assert ['propose', 'SELL', quantity] in wire and ['approve'] in wire, (act, state, wire)
        for state in REFUSED_NOW:
            during, later, held, _stops, _decisions = BEFORE[_key(act, state)]
            assert during == [] and ['propose', 'SELL', quantity] in later and held is None, (act, state)
    assert ['emergency', 'SELL', 31] in BEFORE[_key('a SELL handed to the emergency path', 'a complete read')][0]
    assert ['protective', 'SELL', 31] in BEFORE[
        _key('a management pass after the stop is gone (stop repair)', 'a complete read')][0]
    for state in REFUSED_NOW:
        assert ['emergency', 'SELL', 31] in BEFORE[_key('a SELL handed to the emergency path', state)][1]
        assert BEFORE[_key('a strategy SELL with the entry still working', state)][0] == [['cancel', 'an order']]
        assert BEFORE[_key('a management pass beside the working stop', state)][:4] == [[], [], 31, [31]]


# ── through the real Trader, in the state as production makes it ─────────────────────────────

def _the_positions_request_is_not_answered(ctx, monkeypatch):
    """The Trader's own snapshot then says positions_complete False and lists no position."""
    async def unanswered():
        raise ConnectionError('positions request not answered')
    monkeypatch.setattr(ctx.server.client.ib, 'reqPositionsAsync', unanswered)
    snapshot = ctx.rpc.execution_snapshot()
    assert snapshot['positions_complete'] is False and list(snapshot['positions']) == []


def _an_operators_order(ctx, action, quantity):
    proposal, _leverage, _snapshot = ctx.sdk.propose(
        symbol=ctx.contract.symbol, action=action, quantity=quantity, reasoning='by hand', source='manual',
        sec_type='STK', exchange=ctx.contract.exchange, currency=ctx.contract.currency)
    assert ctx.sdk.approve(proposal).is_success()


def test_through_the_real_trader_a_strategys_close_waits_for_the_positions_and_goes_out_whole(
        native_protection_owner, monkeypatch):
    """4 bought beside the account's own 100, the stop working. As before the unit: the SELL is
    kept while the positions request is unanswered - nothing is cancelled, nothing is sold -
    and when it is answered the stop is cancelled and the 4 are sold as an exit."""
    ctx = native_protection_owner
    _at(ctx, monkeypatch, NATIVE_TS)
    ctx.manager._process_signal(ctx.work(quantity=4, max_hold_bars=20))
    opening, = ctx.server.placed
    ctx.fill(opening)
    ctx.manager.manage_positions()
    answered = ctx.server.client.ib.reqPositionsAsync
    _the_positions_request_is_not_answered(ctx, monkeypatch)

    later = NATIVE_TS + pd.Timedelta(minutes=2)
    _at(ctx, monkeypatch, later)
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=later))
    assert reached_the_broker(ctx) == [('BUY', 'MKT', 4.0, 'opening'), ('SELL', 'STP', 4.0, 'exit')]
    assert [trade.orderStatus.status for trade in ctx.server.placed] == ['Filled', 'Submitted']

    monkeypatch.setattr(ctx.server.client.ib, 'reqPositionsAsync', answered)
    ctx.manager._snapshot_cache = None
    ctx.manager.manage_positions()
    assert reached_the_broker(ctx) == [
        ('BUY', 'MKT', 4.0, 'opening'), ('SELL', 'STP', 4.0, 'exit'), ('SELL', 'MKT', 4.0, 'exit')]
    assert [trade.orderStatus.status for trade in ctx.server.placed] == ['Filled', 'Cancelled', 'Submitted']


@pytest.mark.parametrize('quantity, placed', [
    (40, [('SELL', 'MKT', 40.0, 'exit')]),                                  # a partial close
    (130, [('SELL', 'MKT', 100.0, 'exit'), ('SELL', 'MKT', 30.0, 'opening')]),  # crossing: the reduction, then the rest
], ids=['a partial close', 'a position-crossing order'])
def test_through_the_real_trader_an_operators_reduction_is_placed_while_the_positions_are_unanswered(
        native_protection_owner, monkeypatch, quantity, placed):
    """The account holds 100. The executor is not on this path and the rule is not asked."""
    ctx = native_protection_owner
    _at(ctx, monkeypatch, NATIVE_TS)
    _the_positions_request_is_not_answered(ctx, monkeypatch)

    _an_operators_order(ctx, 'SELL', quantity)

    assert reached_the_broker(ctx) == placed
    assert decisions(ctx) == [] and ctx.manager.intents.all() == []


def test_through_the_real_trader_the_executors_entry_is_not_sent_while_the_positions_are_unanswered(
        native_protection_owner, monkeypatch):
    """The other half, in the same state: before the unit this BUY 4 went out (an opening here,
    a cover over a short). Answered again, the same bar's entry is sent."""
    ctx = native_protection_owner
    _at(ctx, monkeypatch, NATIVE_TS)
    answered = ctx.server.client.ib.reqPositionsAsync
    _the_positions_request_is_not_answered(ctx, monkeypatch)

    ctx.manager._process_signal(ctx.work(quantity=4))
    assert ctx.server.placed == [] and ctx.rpc_calls == [] and ctx.proposals.query(limit=10) == []
    assert ctx.manager.intents.all() == []
    assert decisions(ctx) == [
        ('BUY', 'refused', 'the position read is incomplete: an automated entry is not sent on it')]

    monkeypatch.setattr(ctx.server.client.ib, 'reqPositionsAsync', answered)
    ctx.manager._process_signal(ctx.work(quantity=4))
    assert reached_the_broker(ctx) == [('BUY', 'MKT', 4.0, 'opening')]


# What the scenarios above did in the tree before the unit (commit de50d6e6), as dumped there.
BEFORE = {
    'a strategy SELL beside its working stop | a complete read':
        [[['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], [], None, [], [['SELL', 'close']]],
    'a strategy SELL beside its working stop | the snapshot says incomplete':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL beside its working stop | the snapshot says incomplete and lists no row':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL beside its working stop | the snapshot does not say':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL beside its working stop | a row with no size beside the holding':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL beside its working stop | a complete frame':
        [[['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], [], None, [], [['SELL', 'close']]],
    'a strategy SELL beside its working stop | the frame says incomplete':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL with no stop (a plain close) | a complete read':
        [[['propose', 'SELL', 31.0], ['approve']], [], None, [], [['SELL', 'close']]],
    'a strategy SELL with no stop (a plain close) | the snapshot says incomplete':
        [[], [['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL with no stop (a plain close) | the snapshot says incomplete and lists no row':
        [[], [['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL with no stop (a plain close) | the snapshot does not say':
        [[], [['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL with no stop (a plain close) | a row with no size beside the holding':
        [[], [['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL with no stop (a plain close) | a complete frame':
        [[['propose', 'SELL', 31.0], ['approve']], [], None, [], [['SELL', 'close']]],
    'a strategy SELL with no stop (a plain close) | the frame says incomplete':
        [[], [['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL of a partly filled entry (a partial close) | a complete read':
        [[['cancel', 'the stop'], ['propose', 'SELL', 12.0], ['approve']], [], None, [], [['SELL', 'close']]],
    'a strategy SELL of a partly filled entry (a partial close) | the snapshot says incomplete':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 12.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL of a partly filled entry (a partial close) | the snapshot says incomplete and lists no row':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 12.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL of a partly filled entry (a partial close) | the snapshot does not say':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 12.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL of a partly filled entry (a partial close) | a row with no size beside the holding':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 12.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL of a partly filled entry (a partial close) | a complete frame':
        [[['cancel', 'the stop'], ['propose', 'SELL', 12.0], ['approve']], [], None, [], [['SELL', 'close']]],
    'a strategy SELL of a partly filled entry (a partial close) | the frame says incomplete':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 12.0], ['approve']], None, [], [['SELL', 'close']]],
    'a strategy SELL with the entry still working | a complete read':
        [[['cancel', 'an order']], [], None, [], []],
    'a strategy SELL with the entry still working | the snapshot says incomplete':
        [[['cancel', 'an order']], [], None, [], []],
    'a strategy SELL with the entry still working | the snapshot says incomplete and lists no row':
        [[['cancel', 'an order']], [], None, [], []],
    'a strategy SELL with the entry still working | the snapshot does not say':
        [[['cancel', 'an order']], [], None, [], []],
    'a strategy SELL with the entry still working | a row with no size beside the holding':
        [[['cancel', 'an order']], [], None, [], []],
    'a strategy SELL with the entry still working | a complete frame':
        [[['cancel', 'an order']], [], None, [], []],
    'a strategy SELL with the entry still working | the frame says incomplete':
        [[['cancel', 'an order']], [], None, [], []],
    'a time exit by max_hold_bars | a complete read':
        [[['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], [], None, [], [['SELL', 'close']]],
    'a time exit by max_hold_bars | the snapshot says incomplete':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a time exit by max_hold_bars | the snapshot says incomplete and lists no row':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a time exit by max_hold_bars | the snapshot does not say':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a time exit by max_hold_bars | a row with no size beside the holding':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a time exit by max_hold_bars | a complete frame':
        [[['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], [], None, [], [['SELL', 'close']]],
    'a time exit by max_hold_bars | the frame says incomplete':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'an operator close through the executor | a complete read':
        [[['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], [], None, [], [['SELL', 'close']]],
    'an operator close through the executor | the snapshot says incomplete':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'an operator close through the executor | the snapshot says incomplete and lists no row':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'an operator close through the executor | the snapshot does not say':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'an operator close through the executor | a row with no size beside the holding':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'an operator close through the executor | a complete frame':
        [[['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], [], None, [], [['SELL', 'close']]],
    'an operator close through the executor | the frame says incomplete':
        [[], [['cancel', 'the stop'], ['propose', 'SELL', 31.0], ['approve']], None, [], [['SELL', 'close']]],
    'a management pass beside the working stop | a complete read':
        [[], [], 31.0, [31.0], []],
    'a management pass beside the working stop | the snapshot says incomplete':
        [[], [], 31.0, [31.0], []],
    'a management pass beside the working stop | the snapshot says incomplete and lists no row':
        [[], [], 31.0, [31.0], []],
    'a management pass beside the working stop | the snapshot does not say':
        [[], [], 31.0, [31.0], []],
    'a management pass beside the working stop | a row with no size beside the holding':
        [[], [], 31.0, [31.0], []],
    'a management pass beside the working stop | a complete frame':
        [[], [], 31.0, [31.0], []],
    'a management pass beside the working stop | the frame says incomplete':
        [[], [], 31.0, [31.0], []],
    'a management pass after the stop is gone (stop repair) | a complete read':
        [[['protective', 'SELL', 31.0]], [], 31.0, [31.0], []],
    'a management pass after the stop is gone (stop repair) | the snapshot says incomplete':
        [[], [['protective', 'SELL', 31.0]], 31.0, [31.0], []],
    'a management pass after the stop is gone (stop repair) | the snapshot says incomplete and lists no row':
        [[], [['protective', 'SELL', 31.0]], 31.0, [31.0], []],
    'a management pass after the stop is gone (stop repair) | the snapshot does not say':
        [[], [['protective', 'SELL', 31.0]], 31.0, [31.0], []],
    'a management pass after the stop is gone (stop repair) | a row with no size beside the holding':
        [[['protective', 'SELL', 31.0]], [], 31.0, [31.0], []],
    'a management pass after the stop is gone (stop repair) | a complete frame':
        [[['protective', 'SELL', 31.0]], [], 31.0, [31.0], []],
    'a management pass after the stop is gone (stop repair) | the frame says incomplete':
        [[], [['protective', 'SELL', 31.0]], 31.0, [31.0], []],
    'a SELL handed to the emergency path | a complete read':
        [[['emergency', 'SELL', 31.0], ['cancel', 'the stop']], [], None, [], []],
    'a SELL handed to the emergency path | the snapshot says incomplete':
        [[], [['emergency', 'SELL', 31.0], ['cancel', 'the stop']], None, [], []],
    'a SELL handed to the emergency path | the snapshot says incomplete and lists no row':
        [[], [['emergency', 'SELL', 31.0], ['cancel', 'the stop']], None, [], []],
    'a SELL handed to the emergency path | the snapshot does not say':
        [[], [['emergency', 'SELL', 31.0], ['cancel', 'the stop']], None, [], []],
    'a SELL handed to the emergency path | a row with no size beside the holding':
        [[], [['emergency', 'SELL', 31.0], ['cancel', 'the stop']], None, [], []],
    'a SELL handed to the emergency path | a complete frame':
        [[['emergency', 'SELL', 31.0], ['cancel', 'the stop']], [], None, [], []],
    'a SELL handed to the emergency path | the frame says incomplete':
        [[], [['emergency', 'SELL', 31.0], ['cancel', 'the stop']], None, [], []],
    'an opening on a flat book | a complete read':
        [[['propose', 'BUY', 9], ['approve'], ['protective', 'SELL', 9.0]], [], 9.0, [9.0], [['BUY', 'open']]],
    'an opening on a flat book | the snapshot says incomplete':
        [[['propose', 'BUY', 9], ['approve']], [['protective', 'SELL', 9.0]], 9.0, [9.0], [['BUY', 'open']]],
    'an opening on a flat book | the snapshot says incomplete and lists no row':
        [[['propose', 'BUY', 9], ['approve']], [['protective', 'SELL', 9.0]], 9.0, [9.0], [['BUY', 'open']]],
    'an opening on a flat book | the snapshot does not say':
        [[['propose', 'BUY', 9], ['approve']], [['protective', 'SELL', 9.0]], 9.0, [9.0], [['BUY', 'open']]],
    'an opening on a flat book | a row with no size beside the holding':
        [[['propose', 'BUY', 9], ['approve'], ['protective', 'SELL', 9.0]], [], 9.0, [9.0], [['BUY', 'open']]],
    'an opening on a flat book | a complete frame':
        [[['propose', 'BUY', 9], ['approve'], ['protective', 'SELL', 9.0]], [], 9.0, [9.0], [['BUY', 'open']]],
    'an opening on a flat book | the frame says incomplete':
        [[['propose', 'BUY', 9], ['approve']], [['protective', 'SELL', 9.0]], 9.0, [9.0], [['BUY', 'open']]],
    'a pyramid add | a complete read':
        [[['propose', 'BUY', 31], ['approve'], ['cancel', 'the stop'], ['protective', 'SELL', 62.0]], [], 62.0, [62.0], [['BUY', 'open']]],
    'a pyramid add | the snapshot says incomplete':
        [[['propose', 'BUY', 31], ['approve']], [['cancel', 'the stop'], ['protective', 'SELL', 62.0]], 62.0, [62.0], [['BUY', 'open']]],
    'a pyramid add | the snapshot says incomplete and lists no row':
        [[['propose', 'BUY', 31], ['approve']], [['cancel', 'the stop'], ['protective', 'SELL', 62.0]], 62.0, [62.0], [['BUY', 'open']]],
    'a pyramid add | the snapshot does not say':
        [[['propose', 'BUY', 31], ['approve']], [['cancel', 'the stop'], ['protective', 'SELL', 62.0]], 62.0, [62.0], [['BUY', 'open']]],
    'a pyramid add | a row with no size beside the holding':
        [[['propose', 'BUY', 31], ['approve'], ['cancel', 'the stop'], ['protective', 'SELL', 62.0]], [], 62.0, [62.0], [['BUY', 'open']]],
    'a pyramid add | a complete frame':
        [[['propose', 'BUY', 31], ['approve'], ['cancel', 'the stop'], ['protective', 'SELL', 62.0]], [], 62.0, [62.0], [['BUY', 'open']]],
    'a pyramid add | the frame says incomplete':
        [[['propose', 'BUY', 31], ['approve']], [['cancel', 'the stop'], ['protective', 'SELL', 62.0]], 62.0, [62.0], [['BUY', 'open']]],
}
