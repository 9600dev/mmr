"""An order the executor takes over from the broker's record (BUG-325).

When approve's reply is lost, or its result cannot be recorded, the executor
finds the order at the broker and puts its number on the intent - inside the
same call, or on a later pass. Until BUG-325 was repaired that take-over wrote
nothing of what an acknowledged submission writes: no per-bar row, no cooldown
clock, no ``auto-executor: OPENING / CLOSING ... order(s)`` line. After a
close taken over this way a BUY signal seconds later opened the position
again (BUY 4, SELL 4, BUY 4 - ``tests/test_approve_exit_orders.py::
test_a_buy_signal_after_a_close_adopted_by_its_receipt_is_held``, which the
repair turned green).

This file holds what that repair may and may not write:

  * the line, once, for a taken-over CLOSE and for a taken-over OPENING;
  * the 'close' row with the intent's id, once, and no second one when the
    order is read again;
  * NO 'open' row for a taken-over OPENING - the per-bar rule stops every
    later signal of that bar, a SELL included, so that row would turn a
    same-bar SELL into a skip where today it closes;
  * a second SELL signal on the bar of a taken-over CLOSE sends no second
    order;
  * a bar record that cannot be written does not disturb the close;
  * an acknowledged submission writes its line and its row once, as before.

Everything runs for real except the broker (the fixture of
``tests/test_auto_executor.py``: the SDK, the proposal store, the API, the
coordinated Trader, the AutoExecutor with its intent store).
"""
from __future__ import annotations

import logging

import pandas as pd
import pytest

from test_approve_exit_orders import (
    _ADOPTED, EXECUTOR, _decisions, _manage_and_fill_the_close, _open_and_fill, _the_reply_is_lost, placed,
    record_the_wire,
)
from test_auto_executor import TS, _freeze_clock, native_submit_owner  # noqa: F401  (the fixtures)
from trader.objects import Action

TAKEN_OVER = "taken over from the broker's record"


def _lines(caplog, word) -> list:
    return [record.getMessage() for record in caplog.records
            if record.getMessage().startswith(f'auto-executor: {word} ')]


def _rows(ctx, decision) -> list:
    return [tuple(row) for row in ctx.manager.state.db.execute(
        'SELECT action, decision, reason, intent_id FROM auto_exec_bar_log WHERE strategy=? AND decision=? '
        'ORDER BY created', [ctx.owner, decision], fetch='all')]


def _an_opening_taken_over(ctx, monkeypatch) -> None:
    """The reply to the opening is lost; a later pass finds its order."""
    _the_reply_is_lost(ctx, monkeypatch)
    ctx.manager._process_signal(ctx.work())
    ctx.manager.manage_positions()
    opening, = ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='OPEN')
    assert opening['payload']['order_ids'] == [1] and not opening['payload'].get('receipt_observed_at'), (
        'the opening was not taken over from the broker: the scenario is not the one this file is about')


@pytest.mark.parametrize('how', list(_ADOPTED))
def test_a_close_taken_over_from_the_broker_says_closing_once_and_records_its_bar_once(
        native_submit_owner, monkeypatch, caplog, how):  # noqa: F811
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)
    _open_and_fill(ctx)
    _ADOPTED[how](ctx, monkeypatch)
    bar = TS + pd.Timedelta(minutes=1)

    with caplog.at_level(logging.INFO):
        ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=bar))
        _manage_and_fill_the_close(ctx)

    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)]
    closing, = ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='CLOSE')
    lines = _lines(caplog, 'CLOSING')
    assert len(lines) == 1, lines
    assert TAKEN_OVER in lines[0] and 'proposal #2, order(s) 2 ' in lines[0], lines[0]
    assert f'{ctx.owner} conId {ctx.contract.conId}' in lines[0]
    row, = _rows(ctx, 'close')
    assert row[0] == 'SELL' and TAKEN_OVER in row[2] and row[3] == closing['intent_id']
    assert ctx.manager.state.executed_for_bar(ctx.owner, ctx.contract.conId, bar)
    assert (ctx.owner, ctx.contract.conId) in ctx.manager._last_exec


def test_an_opening_taken_over_from_the_broker_says_opening_once_and_writes_no_open_row(
        native_submit_owner, monkeypatch, caplog):  # noqa: F811
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)

    with caplog.at_level(logging.INFO):
        _an_opening_taken_over(ctx, monkeypatch)
        for _pass in range(3):
            ctx.manager.manage_positions()

    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR)]
    lines = _lines(caplog, 'OPENING')
    assert len(lines) == 1, lines
    assert TAKEN_OVER in lines[0] and 'proposal #1, order(s) 1 ' in lines[0], lines[0]
    assert _rows(ctx, 'open') == [], "a taken-over opening writes no 'open' row: it would hold a same-bar SELL"
    assert not ctx.manager.state.executed_for_bar(ctx.owner, ctx.contract.conId, TS)


def test_a_sell_signal_on_the_bar_of_an_opening_taken_over_from_the_broker_still_closes(
        native_submit_owner, monkeypatch):  # noqa: F811
    """The exit this repair must not touch. The opening was taken over and
    has filled; a SELL signal on the SAME bar closes the holding, as it did
    before the repair."""
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)
    _an_opening_taken_over(ctx, monkeypatch)
    entry, = [trade for trade in ctx.server.placed if trade.order.action == 'BUY']
    ctx.fill(entry)
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4

    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS))
    _manage_and_fill_the_close(ctx)

    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)]
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None and ctx.server.inventory == 100


@pytest.mark.parametrize('how', list(_ADOPTED))
def test_a_second_sell_signal_on_the_bar_of_a_close_taken_over_sends_no_second_order(
        native_submit_owner, monkeypatch, how):  # noqa: F811
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)
    _open_and_fill(ctx)
    _ADOPTED[how](ctx, monkeypatch)
    bar = TS + pd.Timedelta(minutes=1)
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=bar))
    ctx.manager.manage_positions()

    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=bar))
    _manage_and_fill_the_close(ctx)

    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)]
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None and ctx.server.inventory == 100


def test_a_bar_record_that_cannot_be_written_does_not_disturb_the_close_taken_over(
        native_submit_owner, monkeypatch, caplog):  # noqa: F811
    """The take-over runs inside the reconciliation of an exit. A local store
    that cannot take the row is said at ERROR; the close is filed, filled and
    the holding retired as before, with one SELL at the broker - and the
    cooldown clock, which is not in that store, is running."""
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)
    _open_and_fill(ctx)
    _the_reply_is_lost(ctx, monkeypatch)
    write = ctx.manager.state.log_decision

    def the_close_row_cannot_be_written(strategy, conid, bar_ts, action, decision, reason, **kwargs):
        if decision == 'close':
            raise OSError('disk full')
        return write(strategy, conid, bar_ts, action, decision, reason, **kwargs)

    monkeypatch.setattr(ctx.manager.state, 'log_decision', the_close_row_cannot_be_written)

    with caplog.at_level(logging.INFO):
        ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        _manage_and_fill_the_close(ctx)

    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)]
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None and ctx.server.inventory == 100
    closing, = ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='CLOSE')
    assert closing['status'] == 'FILLED'
    said = [record for record in caplog.records
            if record.levelno == logging.ERROR and 'bar record of the close taken over' in record.getMessage()]
    assert len(said) == 1 and closing['intent_id'] in said[0].getMessage()
    assert (ctx.owner, ctx.contract.conId) in ctx.manager._last_exec
    assert len(_lines(caplog, 'CLOSING')) == 1


def test_an_acknowledged_open_and_close_write_their_line_and_their_row_once_as_before(
        native_submit_owner, caplog):  # noqa: F811
    """The control: with approve's reply received, nothing is 'taken over'."""
    ctx = native_submit_owner
    wire = record_the_wire(ctx.server)

    with caplog.at_level(logging.INFO):
        _open_and_fill(ctx)
        ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        _manage_and_fill_the_close(ctx)

    assert wire == [placed(1, 'BUY', 'MKT', 4, owner=EXECUTOR), placed(2, 'SELL', 'MKT', 4, owner=EXECUTOR)]
    opening, closing = _lines(caplog, 'OPENING'), _lines(caplog, 'CLOSING')
    assert len(opening) == 1 and len(closing) == 1
    assert TAKEN_OVER not in opening[0] and TAKEN_OVER not in closing[0]
    assert [row[:2] for row in _decisions(ctx)] == [('BUY', 'open'), ('SELL', 'close')]
