"""Exits reach the broker unchanged, whatever the trader states about itself (fix unit D23).

Since owner decision 14a (BUG-86) the executor asks the trader which account and mode an
OPENING would be placed under, and refuses the open when the answer is a live account it is
not armed for, or cannot be read. "Opens only ... never a close": this file is that half.

Every exit the executor makes is driven through the real ``AutoExecutor`` over a holding it
opened, with the trader stating, in turn: a paper identity, a live one, nothing at all, a
damaged answer, and a call that raises. For each exit, EVERYTHING that reaches the broker -
every proposal, approval, cancel and protective order, in order - is the same under all five,
and the trader is not asked once while the exit is made.

It runs unchanged on the tree before the unit (nothing there calls ``trading_identity``): with
``MMR_D23_EXITS_DUMP=/some/file`` the transcripts are written out, and the two trees' files
are compared byte for byte. That comparison was made when the unit was built; what is asserted
here is the part that stays checkable - the five statements against each other.
"""
import datetime as dt
import json
import os
import threading

import pandas as pd
import pytest

from test_intent_support import CONID, OWNER, SnapshotSDK, TS, build_executor, make_work
from trader.objects import Action
from trader.strategy.auto_executor import BarWork

PAPER = {'account': 'DUM000001', 'paper_account': True, 'mode': 'paper', 'boot_id': 'boot-1'}
LIVE = {'account': 'U11111111', 'paper_account': False, 'mode': 'live', 'boot_id': 'boot-2'}


class _Raises:
    """The trader does not answer: the call itself fails."""


STATEMENTS = {
    'a paper identity': PAPER,
    'a live identity': LIVE,
    'nothing': None,
    'a damaged answer': {'account': 'DUM000001', 'mode': 'paper'},
    'a call that raises': _Raises,
}


class RecordingTrader(SnapshotSDK):
    """The shared stand-in, keeping ONE ordered list of what reached the broker and counting
    how often it was asked for its identity."""

    def __init__(self):
        super().__init__()
        self.wire = []
        self.statement = PAPER
        self.identity_reads = 0

    def trading_identity(self, timeout=2.0):
        self.identity_reads += 1
        if self.statement is _Raises:
            raise TimeoutError('trader_service did not answer get_trading_identity')
        return None if self.statement is None else dict(self.statement)

    def propose(self, **kwargs):
        said = {key: value for key, value in kwargs.items() if key != 'metadata'}
        said['metadata'] = {key: value for key, value in kwargs.get('metadata', {}).items()
                            if key != 'client_intent_id'}                  # a fresh uuid per intent
        self.wire.append(('propose', said))
        return super().propose(**kwargs)

    def approve(self, pid, **kwargs):
        self.wire.append(('approve', pid, kwargs))
        return super().approve(pid, **kwargs)

    def cancel(self, oid):
        self.wire.append(('cancel', oid))
        return super().cancel(oid)

    def place_protective_order(self, **kwargs):
        self.wire.append(('protective', {key: value for key, value in kwargs.items()
                                         if key != 'client_intent_id'}))
        return super().place_protective_order(**kwargs)


# ── the exits ────────────────────────────────────────────────────────────────────────────────
# Each takes (executor, trader) with the holding already there and makes ONE exit.

def a_strategy_sell(ex, trader):
    ex._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))


def a_time_exit_by_max_hold_bars(ex, trader):
    ex._process_bar(BarWork(OWNER, CONID, TS + pd.Timedelta(minutes=20), 20))


def a_time_exit_by_close_by_time(ex, trader):
    ex._process_bar(BarWork(OWNER, CONID, pd.Timestamp('2026-07-06 15:45:00'), 11))


def an_operator_close(ex, trader):
    ex._worker = threading.current_thread()         # the calling thread stands in for the worker
    ex._started = True
    ex.operator_close(OWNER, CONID, 'flatten before the weekend')


def a_management_pass_beside_the_working_stop(ex, trader):
    ex.manage_positions()


def a_management_pass_after_the_stop_is_gone(ex, trader):
    """Stop repair: the stop the executor placed is no longer at the broker."""
    for oid in list(trader.active_stops):
        trader.cancelled_stops[oid] = trader.active_stops.pop(oid)
    ex._snapshot_cache = None
    ex.manage_positions()


def an_emergency_close(ex, trader):
    """The executor's own state cannot be read while a SELL is processed: the exit is handed
    to the emergency path, which closes from the broker's position."""
    def unreadable(work):
        raise RuntimeError('local execution state unavailable')
    ex._process_signal_durable = unreadable
    ex._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))


def the_rest_of_the_entry_is_cancelled(trader):
    trader.accepted[0]['status'] = 'Cancelled'


def nothing_more(trader):
    pass


EXITS = {
    # name: (what the open is made with, set on the trader before the open, what happens after it, the exit)
    'a strategy SELL beside its working stop': (dict(quantity=140), {}, nothing_more, a_strategy_sell),
    'a strategy SELL of a partly filled entry': (dict(quantity=140), {'fill_next': 40.0},
                                                 the_rest_of_the_entry_is_cancelled, a_strategy_sell),
    'a strategy SELL with the entry still working': (dict(quantity=140), {'fill_next': 0}, nothing_more, a_strategy_sell),
    'a time exit by max_hold_bars': (dict(quantity=140, max_hold_bars=20), {}, nothing_more,
                                     a_time_exit_by_max_hold_bars),
    'a time exit by close_by_time': (dict(quantity=140, close_by_time=dt.time(15, 45)), {}, nothing_more,
                                     a_time_exit_by_close_by_time),
    'an operator close through the executor': (dict(quantity=140), {}, nothing_more, an_operator_close),
    'a management pass beside the working stop': (dict(quantity=140), {}, nothing_more,
                                                  a_management_pass_beside_the_working_stop),
    'a management pass after the stop is gone (stop repair)': (dict(quantity=140), {}, nothing_more,
                                                              a_management_pass_after_the_stop_is_gone),
    # (the hand-over itself sends nothing in this pass - on either tree; what is compared is that it is the same nothing)
    'a SELL handed to the emergency path': (dict(quantity=140), {}, nothing_more, an_emergency_close),
}


def what_reaches_the_broker(tmp_path, monkeypatch, exit_name, statement_name):
    """(the wire during the open, the wire during the exit, identity reads during the exit)."""
    work, before_open, after_open, make_exit = EXITS[exit_name]
    trader = RecordingTrader()
    ex, _ = build_executor(tmp_path, trader, monkeypatch,
                           name=f'{abs(hash((exit_name, statement_name)))}')
    ex._reconciled = True
    for name, value in before_open.items():
        setattr(trader, name, value)
    ex._process_signal(make_work(**work))                       # opened under a paper identity
    opened = list(trader.wire)
    assert [entry[0] for entry in opened][:2] == ['propose', 'approve'], opened
    for name in before_open:
        setattr(trader, name, None)                             # the exit fills in full
    after_open(trader)
    del trader.wire[:]
    trader.statement = STATEMENTS[statement_name]
    reads_before = trader.identity_reads
    make_exit(ex, trader)
    return opened, list(trader.wire), trader.identity_reads - reads_before


def _as_text(wire) -> str:
    return json.dumps(wire, default=str, sort_keys=True, indent=1)


@pytest.mark.parametrize('exit_name', list(EXITS))
def test_an_exit_reaches_the_broker_the_same_whatever_the_trader_states(tmp_path, monkeypatch, exit_name):
    transcripts = {}
    for statement_name in STATEMENTS:
        opened, wire, reads = what_reaches_the_broker(tmp_path, monkeypatch, exit_name, statement_name)
        assert reads == 0, f'{exit_name}: the trader was asked for its identity {reads} time(s) under {statement_name}'
        transcripts[statement_name] = (_as_text(opened), _as_text(wire))
    reference = transcripts['a paper identity']
    for statement_name, transcript in transcripts.items():
        assert transcript == reference, f'{exit_name} differs under {statement_name}'
    dump = os.environ.get('MMR_D23_EXITS_DUMP')
    if dump:
        with open(dump, 'a', encoding='utf-8') as out:
            for statement_name, (opened, wire) in transcripts.items():
                out.write(f'=== {exit_name} | {statement_name}\n--- open\n{opened}\n--- exit\n{wire}\n')


@pytest.mark.parametrize('exit_name, sells', [
    ('a strategy SELL beside its working stop', [140]),
    ('a strategy SELL of a partly filled entry', [40.0]),
    ('a time exit by max_hold_bars', [140]),
    ('a time exit by close_by_time', [140]),
    ('an operator close through the executor', [140]),
])
@pytest.mark.parametrize('statement_name', ['a live identity', 'nothing', 'a call that raises'])
def test_the_exits_are_not_vacuous_a_sell_of_the_holding_goes_out(tmp_path, monkeypatch, exit_name, sells, statement_name):
    """The comparison above would pass on five empty transcripts. These exits each send a
    SELL for what the strategy holds, and approve it - beside a trader that states a live
    account, nothing, or does not answer."""
    _, wire, _ = what_reaches_the_broker(tmp_path, monkeypatch, exit_name, statement_name)
    proposed = [entry[1] for entry in wire if entry[0] == 'propose']
    assert [(said['action'], said['quantity']) for said in proposed] == [('SELL', quantity) for quantity in sells]
    assert sum(entry[0] == 'approve' for entry in wire) == len(sells)
