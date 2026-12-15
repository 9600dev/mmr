"""The executor sends no entry on a position read that says it is incomplete (owner decision 59, unit D68).

The executor is long-only. Before an entry it reads the account's positions and refuses a BUY
over a short ("long-only automated entry cannot overlap an existing broker short position").
That check read the rows it was given and nothing else: on a read that listed no row for the
instrument BECAUSE IT WAS INCOMPLETE the check passed, the BUY was proposed and approved, and
over a short the executor could not see the trader placed it as a cover of the size the
entry's sizing gave (tests/test_executor_entry_over_unseen_short.py). The owner's answer:
"Refuse the open (recommended); closes unaffected".

The rules, each held below:

  1. an entry - an OPEN or a pyramid add - is not sent when the read behind it STATES that it
     is incomplete, or lists a row whose size is not a finite number: nothing proposed, no
     intent, one ``refused`` decision row, and the reason said once per (strategy, conId)
     until an entry is judged on a read without the gap;
  2. a read that states nothing about completeness (the legacy positions frame, which answers
     an empty frame for a flat account) is read as it always was;
  3. a read that states it is complete and shows a short refuses as before; one that shows no
     short opens as before;
  4. no close reads any of it (tests/test_executor_position_read_gap_exits.py is the
     differential of exits; the structural half is at the end of this file).

Three position adapters reach ``AutoExecutor._position_snapshot`` and each is driven through
the real executor: the trader's ``execution_snapshot`` answer (``positions_complete``; an
ABSENT key is incomplete), a positions frame that carries ``attrs['complete']``, and the
legacy frame that carries nothing.

Every size, price and id in this file is invented.
"""
import ast
import inspect
import logging
import math

import pandas as pd
import pytest
from hypothesis import given, settings, strategies as st

from test_intent_support import CONID, OWNER, SnapshotSDK, TS, build_executor, make_work
from review.test_review_strategy_contract import LifecycleSDK
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy.auto_executor import AutoExecutor, PositionReadGap, position_read_gap

NO_SIZE = 'a position row has no size that can be read'
INCOMPLETE = 'the position read is incomplete'
NOT_SENT = ': an automated entry is not sent on it'
LONG_ONLY = 'long-only automated entry cannot overlap an existing broker short position'
OTHER = 2222                                   # another instrument of the account
NAN = float('nan')


# ── the pure rule ────────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('rows, stated, gap', [
    ({}, True, None),
    ({}, None, None),
    ({}, False, INCOMPLETE),
    ({CONID: 37.0}, True, None),
    ({CONID: 37.0}, None, None),
    ({CONID: 37.0}, False, INCOMPLETE),
    ({CONID: -12.0}, True, None),                                  # a short is the next check's business
    ({CONID: -12.0}, False, INCOMPLETE),
    ({CONID: 0.0}, True, None),
    ({CONID: NAN}, True, NO_SIZE),
    ({CONID: NAN}, None, NO_SIZE),
    ({CONID: NAN}, False, NO_SIZE),                                # the row is named first
    ({CONID: 37.0, OTHER: NAN}, True, NO_SIZE),                    # any row, not only the instrument's
    ({OTHER: float('inf')}, None, NO_SIZE),
    ({OTHER: float('-inf')}, True, NO_SIZE),
])
def test_the_gap_of_a_position_read_is_a_row_without_a_size_or_a_read_that_says_it_is_incomplete(rows, stated, gap):
    assert position_read_gap(rows, stated) == gap


@settings(max_examples=300, deadline=None)
@given(rows=st.dictionaries(st.integers(min_value=1, max_value=10 ** 9),
                            st.floats(allow_nan=True, allow_infinity=True), max_size=6),
       stated=st.sampled_from([True, False, None]))
def test_there_is_a_gap_exactly_when_a_size_is_not_finite_or_the_read_says_it_is_incomplete(rows, stated):
    gap = position_read_gap(rows, stated)
    unreadable = any(not math.isfinite(size) for size in rows.values())
    assert (gap is not None) == (unreadable or stated is False)
    assert gap == (NO_SIZE if unreadable else INCOMPLETE if stated is False else None)


def test_the_refusal_is_an_execution_refusal_like_the_others():
    """It reaches the handler that writes the ``refused`` row, and no handler that turns an
    exception into an emergency exit."""
    assert issubclass(PositionReadGap, auto_executor_module.AutoExecutionError)
    assert not issubclass(PositionReadGap, auto_executor_module.OutsideRegularSession)


# ── the three position adapters ──────────────────────────────────────────────────────────────

class _Rows:
    """What the account's position read lists, apart from what the stand-in's own fills made."""
    extra: dict

    def rows(self):
        merged = dict(self.broker)
        merged.update(self.extra)
        return pd.DataFrame([dict(conId=conid, position=size, avgCost=self.avg_cost)
                             for conid, size in merged.items() if size != 0])


_ABSENT = object()


class RpcSnapshot(_Rows, SnapshotSDK):
    """The trader's execution_snapshot answer: ``positions_complete`` True, False, or not there."""

    def __init__(self):
        super().__init__()
        self.extra, self.says = {}, True

    def positions(self):
        return self.rows()

    def execution_snapshot(self, intent_id='', order_ids=None):
        snapshot = super().execution_snapshot(intent_id=intent_id, order_ids=order_ids)
        if self.says is _ABSENT:
            del snapshot['positions_complete']
        else:
            snapshot['positions_complete'] = self.says
        return snapshot


class FrameThatSays(_Rows, LifecycleSDK):
    """A positions frame that carries ``attrs['complete']``."""

    def __init__(self):
        super().__init__()
        self.extra, self.says = {}, True

    def positions(self):
        frame = self.rows()
        frame.attrs['complete'] = self.says
        return frame


class LegacyFrame(_Rows, LifecycleSDK):
    """The legacy positions frame: it states nothing about completeness."""

    def __init__(self):
        super().__init__()
        self.extra, self.says = {}, None

    def positions(self):
        return self.rows()


# (adapter, what the read says of itself) -> what position_read_gap is handed.
READS = {
    'the snapshot says complete': (RpcSnapshot, True, True),
    'the snapshot says incomplete': (RpcSnapshot, False, False),
    'the snapshot does not say': (RpcSnapshot, _ABSENT, False),            # an absent key is incomplete
    'the frame says complete': (FrameThatSays, True, True),
    'the frame says incomplete': (FrameThatSays, False, False),
    'the legacy frame says nothing': (LegacyFrame, None, None),
}
# What the read lists for the instrument (None: no row) and beside it.
ROWS = {
    'no row': (None, {}),
    'a long': (37.0, {}),
    'a short': (-12.0, {}),
    'a row with no size': (NAN, {}),
    'a row with no size for another instrument': (37.0, {OTHER: NAN}),
}


def expected(stated, row, extra):
    sizes = [size for size in [row, *extra.values()] if size is not None]
    if any(not math.isfinite(size) for size in sizes):
        return 'refused', NO_SIZE + NOT_SENT
    if stated is False:
        return 'refused', INCOMPLETE + NOT_SENT
    if row is not None and row < 0:
        return 'refused', LONG_ONLY
    return 'sent', None


def the_read_lists(trader, row, extra):
    if row is None:
        trader.broker.pop(CONID, None)
    else:
        trader.broker[CONID] = row
    trader.extra = dict(extra)


def decision_rows(ex):
    return ex.state.db.execute('SELECT action, decision, reason FROM auto_exec_bar_log ORDER BY created', fetch='all')


def executor_over(tmp_path, monkeypatch, read):
    adapter, says, _stated = READS[read]
    trader = adapter()
    ex, _path = build_executor(tmp_path, trader, monkeypatch)
    ex._reconciled = True
    ex.cooldown_seconds = 0.0
    trader.says = says
    return ex, trader


@pytest.mark.parametrize('rows', list(ROWS))
@pytest.mark.parametrize('read', list(READS))
def test_an_opening_is_sent_or_refused_by_what_the_position_read_says(tmp_path, monkeypatch, read, rows):
    ex, trader = executor_over(tmp_path, monkeypatch, read)
    the_read_lists(trader, *ROWS[rows])

    ex._process_signal(make_work(quantity=5))

    outcome, reason = expected(READS[read][2], *ROWS[rows])
    buys = [call for call in trader.propose_calls if call['action'] == 'BUY']
    if outcome == 'sent':
        assert [call['quantity'] for call in buys] == [5] and trader.approve_calls == [100]
        assert [(action, decision) for action, decision, _reason in decision_rows(ex)] == [('BUY', 'open')]
    else:
        assert trader.propose_calls == [] and trader.approve_calls == [] and trader.protective_calls == []
        assert ex.intents.all() == [], 'no intent is created for an entry that is not sent'
        assert decision_rows(ex) == [('BUY', 'refused', reason)]
        assert ex.state.open_position(OWNER, CONID) is None


@pytest.mark.parametrize('rows', list(ROWS))
@pytest.mark.parametrize('read', list(READS))
def test_a_pyramid_add_is_sent_or_refused_by_what_the_position_read_says(tmp_path, monkeypatch, read, rows):
    """The first lot is bought on a complete read; the add's read is the one under test. A
    refused add leaves the stack, its stop and its exit rule as they were."""
    adapter, says, stated = READS[read]
    ex, trader = executor_over(tmp_path, monkeypatch, read)
    trader.says = True if adapter is not LegacyFrame else None
    ex._process_signal(make_work(quantity=5, pyramid_max_adds=2, max_hold_bars=9))
    held = ex.state.open_position(OWNER, CONID)
    assert held['quantity'] == 5 and held['protective_order_id'] is not None
    stops, intents = dict(trader.active_stops), len(ex.intents.all())
    trader.says = says
    the_read_lists(trader, *ROWS[rows])

    ex._process_signal(make_work(quantity=5, pyramid_max_adds=2, max_hold_bars=9, bar_ts=TS + pd.Timedelta(minutes=1)))

    outcome, reason = expected(stated, *ROWS[rows])
    buys = [call for call in trader.propose_calls if call['action'] == 'BUY']
    if outcome == 'sent':
        assert len(buys) == 2 and trader.approve_calls == [100, 101]
    else:
        assert len(trader.propose_calls) == 1 and trader.approve_calls == [100]
        assert len(ex.intents.all()) == intents, 'no intent is created for an add that is not sent'
        assert decision_rows(ex)[-1] == ('BUY', 'refused', reason)
        after = ex.state.open_position(OWNER, CONID)
        assert (after['quantity'], after['lots'], after['max_hold_bars'], after['protective_order_id']) == (
            held['quantity'], held['lots'], held['max_hold_bars'], held['protective_order_id'])
        assert trader.cancel_calls == [] and trader.active_stops == stops and len(trader.protective_calls) == 1


# ── rule 2 by name: the flat account of an adapter that states nothing ───────────────────────

def test_a_flat_account_read_through_the_legacy_frame_opens_as_it_always_did(tmp_path, monkeypatch):
    """The legacy frame answers an EMPTY frame for a flat account, and the executor's own
    completeness flag is False on the first such answer (an empty read is inconclusive for
    RECONCILIATION). That flag is not what an entry is refused on: the frame states nothing."""
    ex, trader = executor_over(tmp_path, monkeypatch, 'the legacy frame says nothing')
    assert trader.positions().empty and 'complete' not in trader.positions().attrs
    rows, complete = ex._position_snapshot()
    assert (rows, complete) == ({}, False) and ex._position_read_stated is None

    ex._process_signal(make_work(quantity=5))

    assert [call['action'] for call in trader.propose_calls] == ['BUY'] and trader.approve_calls == [100]


# ── rule 1: said once, and the refusal consumes nothing ──────────────────────────────────────

def _said(caplog):
    return [record for record in caplog.records
            if record.levelno >= logging.WARNING and 'position read' in record.getMessage()]


def test_the_refusal_is_said_once_until_an_entry_is_judged_on_a_read_without_the_gap(tmp_path, monkeypatch, caplog):
    ex, trader = executor_over(tmp_path, monkeypatch, 'the snapshot says incomplete')
    caplog.set_level(logging.INFO)

    for minute in range(3):
        ex._process_signal(make_work(quantity=5, bar_ts=TS + pd.Timedelta(minutes=minute)))
    line, = _said(caplog)
    assert line.levelno == logging.ERROR
    assert f'refused {OWNER} conId {CONID}: {INCOMPLETE}{NOT_SENT}' in line.getMessage()
    assert decision_rows(ex) == [('BUY', 'refused', INCOMPLETE + NOT_SENT)] * 3, 'every refused bar has its row'

    trader.says = True                                              # the read is whole again: the entry goes
    ex._process_signal(make_work(quantity=5, bar_ts=TS + pd.Timedelta(minutes=3)))
    assert [call['action'] for call in trader.propose_calls] == ['BUY'] and len(_said(caplog)) == 1

    # A new spell is said again (the holding is closed first, so that the next BUY is an entry).
    ex._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=4)))
    assert ex.state.open_position(OWNER, CONID) is None
    trader.says = False
    for minute in (5, 6):
        ex._process_signal(make_work(quantity=5, bar_ts=TS + pd.Timedelta(minutes=minute)))
    assert len(_said(caplog)) == 2


def test_the_refusal_is_said_for_each_strategy_and_instrument_of_its_own(tmp_path, monkeypatch, caplog):
    ex, trader = executor_over(tmp_path, monkeypatch, 'the snapshot says incomplete')
    caplog.set_level(logging.INFO)

    ex._process_signal(make_work(quantity=5))
    ex._process_signal(make_work(quantity=5, strategy_name='another_strategy'))
    ex._process_signal(make_work(quantity=5, strategy_name='another_strategy', bar_ts=TS + pd.Timedelta(minutes=1)))

    assert sorted(record.getMessage().split(' conId ')[0].split()[-1] for record in _said(caplog)) == [
        'another_strategy', OWNER]


def test_a_refused_entry_consumes_nothing_the_same_bar_is_sent_once_the_read_is_whole(tmp_path, monkeypatch):
    """No intent, no cooldown, no ``open`` row for the bar: with the cooldown at five minutes
    the SAME bar's entry is sent as soon as the read says it is complete."""
    ex, trader = executor_over(tmp_path, monkeypatch, 'the snapshot says incomplete')
    ex.cooldown_seconds = 300.0

    ex._process_signal(make_work(quantity=5))
    assert trader.propose_calls == [] and ex.intents.all() == []
    assert not ex.state.executed_for_bar(OWNER, CONID, TS) and ex._last_exec == {}

    trader.says = True
    ex._process_signal(make_work(quantity=5))

    assert [(call['action'], call['quantity']) for call in trader.propose_calls] == [('BUY', 5)]
    assert ex.state.open_position(OWNER, CONID)['quantity'] == 5
    assert [(action, decision) for action, decision, _reason in decision_rows(ex)] == [
        ('BUY', 'refused'), ('BUY', 'open')]


def test_what_an_earlier_read_said_does_not_refuse_an_entry_on_a_read_that_does_not_say(tmp_path, monkeypatch):
    """What the read said is asked for per entry. Several tests - and any adapter that is not
    this class's own reader - replace ``_position_snapshot``; such a read states nothing, and
    a False left behind by an earlier pass must not answer for it."""
    ex, trader = executor_over(tmp_path, monkeypatch, 'the snapshot says incomplete')
    ex._process_signal(make_work(quantity=5))
    assert trader.propose_calls == [] and ex._position_read_stated is False

    monkeypatch.setattr(ex, '_position_snapshot', lambda: ({}, True))
    ex._process_signal(make_work(quantity=5, bar_ts=TS + pd.Timedelta(minutes=1)))

    assert [(call['action'], call['quantity']) for call in trader.propose_calls] == [('BUY', 5)]


# ── rule 4, structurally: one reader, and it is the entry ────────────────────────────────────

def _methods_that(kind):
    tree = ast.parse(inspect.getsource(AutoExecutor))
    found = set()
    for method in ast.walk(tree):
        if not isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        for node in ast.walk(method):
            if kind(node):
                found.add(method.name)
    return found


def test_only_the_entry_reads_what_the_position_read_said():
    """``closes unaffected``: no close, time exit, emergency exit, operator close or stop repair
    reads the statement or asks for the gap. ``_position_snapshot`` writes it, for every caller
    alike; ``_execute_open`` is the one method that reads it and the one that calls the rule."""
    reads = _methods_that(lambda node: isinstance(node, ast.Attribute) and node.attr == '_position_read_stated'
                          and isinstance(node.ctx, ast.Load))
    asks = _methods_that(lambda node: isinstance(node, ast.Name) and node.id == 'position_read_gap')
    raises = _methods_that(lambda node: isinstance(node, ast.Raise) and isinstance(node.exc, ast.Call)
                           and getattr(node.exc.func, 'id', '') == 'PositionReadGap')
    assert reads == {'_execute_open'} and asks == {'_execute_open'} and raises == {'_execute_open'}
