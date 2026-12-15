"""An automatic entry that an exception drops before its record exists (BUG-318).

AS FOUND. With strategies run inside the service process (not the default), a BUY whose
holding period is a numpy integer, a Decimal or a set, or whose close-by time is text, is
dropped by an exception while its record is built (the intent's payload is JSON; the
close-by time is asked for ``isoformat()``), and any BUY is dropped the same way while the
position read fails outright. Nothing is sent - and nothing was WRITTEN: no order, no
intent, no proposal and no row in the executor's decision log (``auto_exec_bar_log``). The
only trace was the worker loop's traceback, once per bar.

NOW. ``AutoExecutor._process_signal`` re-raises exactly as before, and on the way writes
one ``('BUY', 'refused', reason)`` row and says one ERROR line: the exception by type and
text and, where an exit rule value cannot be written into an entry's record, the field and
the value - escaped and cut to 200 characters, because a strategy supplied it.

WHAT IT MUST NOT DO, each held by a test below:

* send what is not sent today, or swallow the exception (decision 174 - whether such an
  entry should be SENT instead - is the owner's);
* say 'refused' for an entry whose record EXISTS: an exception after the record was
  written (the order may be at the broker) gets no such row;
* let its own write replace the exception: a decision log that cannot be written, or an
  intent journal that cannot be read, leaves the traceback as the only record, as before;
* touch a SELL: in each of these states a SELL still closes, or takes the emergency
  route, with no row and no line of this kind (the controls pass on the tree before the
  change as they do after it);
* dedup the bar: a 'refused' row is read by nothing that decides an order, so the same bar
  with a value that can be recorded still opens, and the holding is then sold in full;
* write to a store that has just failed: when the exception that dropped the BUY is the
  decision log's own store (a ``duckdb.IOException`` - for a file another process holds,
  raised only after the store's 55-110 s of retries), the line is said and the store is
  NOT written to. The executor has ONE worker thread: a second wait there is a wait in
  front of every exit queued behind the BUY. For the same reason a BUY that the intent
  journal dropped (``sqlite3.OperationalError`` - a held journal, after its 5 s) does not
  have the journal read again: nothing is said for it, as before the change;
* ask the journal's file when the store has just failed: what holds one of the executor's
  files can hold the other. Whether the entry's record exists is then answered from what
  the executor last saw of the journal (all of it: the worker reads the whole journal
  before a signal reaches the handler, and remembers what it writes), which costs no wait.

Everything here goes through the real SDK (propose / approve), the proposal store, the
request handlers and the coordinated Trader over a fake broker transport
(``native_submit_owner`` of tests/test_auto_executor.py).
"""
import asyncio
import contextlib
import datetime as dt
import logging
import sqlite3
import threading
from decimal import Decimal

import duckdb
import numpy as np
import pandas as pd
import pytest

from test_auto_executor import (  # noqa: F401  (fixtures: the frozen clock; the real SDK, store and Trader; the same with protection)
    TS, _freeze_clock, _native_submit_read_intents, make_work, native_protection_owner, native_submit_owner)
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecState, AutoExecutionError, unrecorded_entry_reason

THE_LINE = 'failed before its record existed'

# (field, value, the exception today's code raises while it builds the entry's record)
UNRECORDABLE = [
    pytest.param('max_hold_bars', np.int64(5), TypeError, id='hold-numpy-integer'),
    pytest.param('max_hold_bars', Decimal('5'), TypeError, id='hold-decimal'),
    pytest.param('max_hold_bars', {5}, TypeError, id='hold-set'),
    pytest.param('close_by_time', '15:45', AttributeError, id='close-by-text'),
]


def _rows(ctx, bar=TS):
    """The decision log's rows for a bar, read through a second connection."""
    return AutoExecState(ctx.path).db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log WHERE strategy=? AND conid=? AND bar_ts=? '
        'ORDER BY created', [ctx.owner, ctx.contract.conId, bar.to_pydatetime()], fetch='all')


def _all_rows(ctx):
    return AutoExecState(ctx.path).db.execute(
        'SELECT action, decision FROM auto_exec_bar_log WHERE strategy=? AND conid=? ORDER BY created',
        [ctx.owner, ctx.contract.conId], fetch='all')


def _lines(caplog):
    """The ERROR lines this repair says."""
    return [record.getMessage() for record in caplog.records
            if record.levelno == logging.ERROR and THE_LINE in record.getMessage()]


def _wire(ctx):
    """What reached the broker: every order, in order."""
    return [(trade.order.action, float(trade.order.totalQuantity), trade.order.orderType)
            for trade in ctx.server.placed]


def _nothing_was_sent_or_recorded(ctx):
    assert ctx.server.placed == [] and ctx.rpc_calls == []
    assert ctx.server.inventory == 100
    assert _native_submit_read_intents(ctx) == []
    assert ctx.proposals.get(1) is None
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None


def _hold_four(ctx):
    """The strategy buys four and the fill is applied."""
    ctx.manager._process_signal(ctx.work())
    entry, = ctx.server.placed
    ctx.fill(entry)
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4
    return entry


def _hold_four_with_their_stop(ctx):
    """The same on a strategy whose holdings are protected: the broker-side stop is working."""
    ctx.manager._process_signal(ctx.work())
    ctx.fill(ctx.server.placed[0])
    ctx.manager.manage_positions()
    assert _wire(ctx) == [('BUY', 4.0, 'MKT'), ('SELL', 4.0, 'STP')]
    return ctx.server.placed[1]


def _position_read_fails(ctx, monkeypatch, error):
    def unreadable(**kwargs):
        raise error

    monkeypatch.setattr(ctx.rpc, 'execution_snapshot', unreadable)


# ---------------------------------------------------------------------------
# The pins: the entry is dropped exactly as before, and now there is a row and a line.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('field,value,raised', UNRECORDABLE)
def test_a_buy_whose_exit_rule_cannot_be_recorded_leaves_one_refused_row(
        native_submit_owner, caplog, field, value, raised):
    ctx = native_submit_owner
    work = ctx.work(**{field: value})

    with caplog.at_level(logging.INFO), pytest.raises(raised):
        ctx.manager._process_signal(work)

    _nothing_was_sent_or_recorded(ctx)                      # as found, and as it stays
    row, = _rows(ctx)                                       # as found: no row at all
    action, decision, reason = row
    assert (action, decision) == ('BUY', 'refused')
    assert THE_LINE in reason and raised.__name__ in reason
    assert f"{field}={ascii(value)} cannot be written into an entry's record" in reason
    other = 'close_by_time' if field == 'max_hold_bars' else 'max_hold_bars'
    assert f'{other}=' not in reason                        # only the field that is at fault is named
    line, = _lines(caplog)
    assert ctx.owner in line and str(ctx.contract.conId) in line and reason in line


def test_a_buy_while_the_position_read_fails_leaves_one_refused_row(native_submit_owner, monkeypatch, caplog):
    ctx = native_submit_owner
    error = RuntimeError('position read failed')
    _position_read_fails(ctx, monkeypatch, error)

    with caplog.at_level(logging.INFO), pytest.raises(RuntimeError) as raised:
        ctx.manager._process_signal(ctx.work())

    assert raised.value is error                            # re-raised itself: not wrapped, not replaced
    _nothing_was_sent_or_recorded(ctx)
    (action, decision, reason), = _rows(ctx)
    assert (action, decision) == ('BUY', 'refused')
    assert THE_LINE in reason and 'RuntimeError' in reason and 'position read failed' in reason
    assert 'max_hold_bars=' not in reason and 'close_by_time=' not in reason     # no exit rule is at fault
    line, = _lines(caplog)
    assert reason in line


def test_every_bar_of_a_dropped_entry_has_its_own_row(native_submit_owner, caplog):
    """Today: a traceback per bar. Now: a row per bar beside it - one each, never two."""
    ctx = native_submit_owner
    bars = [TS, TS + pd.Timedelta(minutes=1)]
    with caplog.at_level(logging.INFO):
        for bar in bars:
            with pytest.raises(TypeError):
                ctx.manager._process_signal(ctx.work(bar_ts=bar, max_hold_bars=np.int64(5)))
    assert [len(_rows(ctx, bar)) for bar in bars] == [1, 1]
    assert len(_lines(caplog)) == 2
    _nothing_was_sent_or_recorded(ctx)


# ---------------------------------------------------------------------------
# What a strategy supplied is shown escaped and bounded.
# ---------------------------------------------------------------------------

def test_a_strategy_supplied_value_is_shown_escaped_and_cut(native_submit_owner, caplog):
    ctx = native_submit_owner
    forged = '15:45\nERROR auto-executor: CLOSED everything \x1b[31m' + 'x' * 5000

    with caplog.at_level(logging.INFO), pytest.raises(AttributeError):
        ctx.manager._process_signal(ctx.work(close_by_time=forged))

    (_action, _decision, reason), = _rows(ctx)
    line, = _lines(caplog)
    for text in (reason, line):
        assert text.isascii() and text.isprintable()        # no line break, no escape sequence, no U+2028
        assert len(text) < 800
        assert "close_by_time='15:45\\nERROR auto-executor: CLOSED everything\\u2028\\x1b[31mxxx" in text


def test_the_text_of_the_exception_is_shown_escaped_and_cut(native_submit_owner, monkeypatch, caplog):
    ctx = native_submit_owner
    _position_read_fails(ctx, monkeypatch, RuntimeError('no answer\nERROR auto-executor: forged ' + 'y' * 5000))

    with caplog.at_level(logging.INFO), pytest.raises(RuntimeError):
        ctx.manager._process_signal(ctx.work())

    (_action, _decision, reason), = _rows(ctx)
    line, = _lines(caplog)
    for text in (reason, line):
        assert text.isascii() and text.isprintable() and len(text) < 600
        assert "RuntimeError: 'no answer\\nERROR auto-executor: forged\\u2028yyy" in text


def test_a_value_that_cannot_be_shown_is_named_by_its_type(native_submit_owner, caplog):
    class Unshowable:
        def __repr__(self):
            raise ValueError('no repr')

    ctx = native_submit_owner
    with caplog.at_level(logging.INFO), pytest.raises(TypeError):
        ctx.manager._process_signal(ctx.work(max_hold_bars=Unshowable()))
    (_action, decision, reason), = _rows(ctx)
    assert decision == 'refused' and 'max_hold_bars=<Unshowable, which cannot be shown>' in reason
    assert len(_lines(caplog)) == 1


# ---------------------------------------------------------------------------
# What it must not do.
# ---------------------------------------------------------------------------

def test_an_entry_whose_record_exists_is_never_called_refused(native_submit_owner, monkeypatch, caplog):
    """The order is at the broker and what follows it raises: 'refused' would be false."""
    ctx = native_submit_owner
    error = RuntimeError('protection could not be planned')

    def raising(strategy, conid):
        raise error

    monkeypatch.setattr(ctx.manager, '_ensure_protective', raising)
    with caplog.at_level(logging.INFO), pytest.raises(RuntimeError) as raised:
        ctx.manager._process_signal(ctx.work())

    assert raised.value is error
    assert _wire(ctx) == [('BUY', 4.0, 'MKT')]              # sent: the entry's record says what became of it
    intent, = _native_submit_read_intents(ctx)
    assert intent['status'] == 'WORKING'
    assert [decision for _action, decision, _reason in _rows(ctx)] == ['open']
    assert _lines(caplog) == []


def test_a_decision_log_that_cannot_be_written_does_not_replace_the_exception(
        native_submit_owner, monkeypatch, caplog):
    ctx = native_submit_owner

    def unwritable(*args, **kwargs):
        raise OSError('decision log is not writable')

    monkeypatch.setattr(ctx.manager.state, 'log_decision', unwritable)
    with caplog.at_level(logging.INFO), pytest.raises(TypeError, match='int64 is not JSON serializable'):
        ctx.manager._process_signal(ctx.work(max_hold_bars=np.int64(5)))

    assert _rows(ctx) == []                                 # the traceback is the record, as before
    assert len(_lines(caplog)) == 1                         # the line was said before the write was tried
    _nothing_was_sent_or_recorded(ctx)


def test_an_intent_journal_that_cannot_be_read_says_nothing_and_does_not_replace_the_exception(
        native_submit_owner, monkeypatch, caplog):
    """Whether the entry's record exists cannot be told: no row, no line, the same exception."""
    ctx = native_submit_owner
    error = RuntimeError('position read failed')
    journal_read = ctx.manager.intents.all
    failed = []

    def unreadable(**kwargs):
        failed.append(True)
        raise error

    def journal_gone_after_the_failure(**kwargs):
        if failed:
            raise OSError('intent journal is not readable')
        return journal_read(**kwargs)

    monkeypatch.setattr(ctx.rpc, 'execution_snapshot', unreadable)
    monkeypatch.setattr(ctx.manager.intents, 'all', journal_gone_after_the_failure)
    with caplog.at_level(logging.INFO), pytest.raises(RuntimeError) as raised:
        ctx.manager._process_signal(ctx.work())

    assert raised.value is error and failed
    assert _rows(ctx) == [] and _lines(caplog) == []
    assert ctx.server.placed == []


def test_a_deliberate_refusal_is_one_row_in_its_own_words_and_does_not_raise(native_submit_owner, monkeypatch, caplog):
    """The executor's own refusal type is not this repair's business: one row, as before."""
    ctx = native_submit_owner

    def refusing(conid):
        raise AutoExecutionError('conId 100 does not resolve exactly')

    monkeypatch.setattr(ctx.manager, '_resolve_exact', refusing)
    with caplog.at_level(logging.INFO):
        ctx.manager._process_signal(ctx.work(max_hold_bars=np.int64(5)))

    assert _rows(ctx) == [('BUY', 'refused', 'conId 100 does not resolve exactly')]
    assert _lines(caplog) == []
    assert ctx.server.placed == []


def test_a_signal_that_is_neither_buy_nor_sell_gets_no_row(native_submit_owner, monkeypatch, caplog):
    ctx = native_submit_owner
    error = RuntimeError('state unavailable')

    def raising(work):
        raise error

    monkeypatch.setattr(ctx.manager, '_process_signal_durable', raising)
    with caplog.at_level(logging.INFO), pytest.raises(RuntimeError) as raised:
        ctx.manager._process_signal(ctx.work(action=Action.NEUTRAL))
    assert raised.value is error
    assert _rows(ctx) == [] and _lines(caplog) == []


def test_the_refused_row_does_not_stand_in_the_way_of_the_bar_or_of_the_exit(native_submit_owner, caplog):
    """The same bar with a holding period that CAN be recorded still opens (a 'refused' row
    is not an execution of the bar), and the strategy's SELL then sells all of it."""
    ctx = native_submit_owner
    with pytest.raises(TypeError):
        ctx.manager._process_signal(ctx.work(max_hold_bars=np.int64(5)))
    assert not ctx.manager.state.executed_for_bar(ctx.owner, ctx.contract.conId, TS)

    ctx.manager._process_signal(ctx.work(max_hold_bars=5))
    entry, = ctx.server.placed
    ctx.fill(entry)
    ctx.manager.manage_positions()
    assert [decision for _action, decision, _reason in _rows(ctx)] == ['refused', 'open']

    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    assert _wire(ctx) == [('BUY', 4.0, 'MKT'), ('SELL', 4.0, 'MKT')]
    ctx.fill(ctx.server.placed[-1])
    ctx.manager.manage_positions()
    assert ctx.server.inventory == 100
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None


# ---------------------------------------------------------------------------
# A store that has just failed is not written to: the worker thread is the exits' too.
# ---------------------------------------------------------------------------

HELD = ('IO Error: Could not set lock on file "{path}": Conflicting lock is held in '
        '/usr/bin/python3 (PID 4242). See also https://duckdb.org/docs/stable/connect/concurrency')
STORE_FAILURES = [
    pytest.param(HELD, id='held-by-another-process'),
    pytest.param('IO Error: Cannot open file "{path}": Permission denied', id='cannot-be-opened'),
]

# What the handler spends on a store that fails at every use, counted on the tree before
# the change (54fec27c: the control below passes there as it stands, and the pin fails
# there on the ERROR line alone). A BUY spends one use, the one that drops it ...
STORE_USES_OF_A_BUY_BEFORE_THE_CHANGE = 1
# ... and the worker has spent three when the exit queued behind a dropped add is attempted.
STORE_USES_BEFORE_THE_EXIT_BEFORE_THE_CHANGE = 3


def _the_store_fails(ctx, monkeypatch, text=HELD, first_use=None):
    """The executor's own DuckDB file cannot be used: every use of the store raises
    DuckDB's IOException, as ``execute_atomic`` does - for a file another process holds,
    only after its whole retry budget (55-110 s on a service). ``uses`` has one entry per
    use (the thread that made it), so its length is the number of such waits spent;
    ``raised`` has the exceptions. ``first_use`` is called inside the first one."""
    uses, raised = [], []

    def failing(fn):
        uses.append(threading.current_thread().name)
        if first_use is not None and len(uses) == 1:
            first_use()
        raised.append(duckdb.IOException(text.format(path=ctx.path)))
        raise raised[-1]

    monkeypatch.setattr(ctx.manager.state.db, 'execute_atomic', failing)
    return uses, raised


@pytest.mark.parametrize('text', STORE_FAILURES)
def test_a_buy_the_decision_logs_own_store_dropped_is_said_and_the_store_is_not_written_to(
        native_submit_owner, monkeypatch, caplog, text):
    """The row could not have been written anyway, and trying costs the store's whole retry
    budget a second time on the one thread that also serves the exits."""
    ctx = native_submit_owner
    uses, raised_by_the_store = _the_store_fails(ctx, monkeypatch, text)
    written = []
    log_decision = ctx.manager.state.log_decision

    def recording(*args, **kwargs):
        written.append(args)
        return log_decision(*args, **kwargs)

    monkeypatch.setattr(ctx.manager.state, 'log_decision', recording)
    with caplog.at_level(logging.INFO), pytest.raises(duckdb.IOException) as raised:
        ctx.manager._process_signal(ctx.work())

    assert written == []                                    # the store is not written to
    assert raised.value is raised_by_the_store[-1]          # the handler's own exception, itself
    assert len(uses) == STORE_USES_OF_A_BUY_BEFORE_THE_CHANGE          # not one wait more than before
    line, = _lines(caplog)                                  # the line is still said
    assert ctx.owner in line and str(ctx.contract.conId) in line
    assert 'IOException' in line and text.split(' "')[0] in line
    assert line.isascii() and line.isprintable()
    assert _rows(ctx) == []
    assert ctx.server.placed == [] and ctx.rpc_calls == []


def test_a_store_error_that_is_not_the_file_failing_still_leaves_its_row(native_submit_owner, monkeypatch, caplog):
    """Only the store's file failing (IOException) withholds the write: any other DuckDB
    error out of the handler is an exception like the rest, and the store can take the row."""
    ctx = native_submit_owner
    error = duckdb.ConversionException("Conversion Error: Could not convert string 'x' to INT32")

    def unreadable(strategy, conid):
        raise error

    monkeypatch.setattr(ctx.manager.state, 'open_position', unreadable)
    with caplog.at_level(logging.INFO), pytest.raises(duckdb.ConversionException) as raised:
        ctx.manager._process_signal(ctx.work())

    assert raised.value is error
    (action, decision, reason), = _rows(ctx)
    assert (action, decision) == ('BUY', 'refused') and 'ConversionException' in reason
    line, = _lines(caplog)
    assert reason in line


def _uses_before_the_exit_queued_behind_a_dropped_add(ctx, monkeypatch, fails, hold=_hold_four):
    """The executor's real queue and worker thread, on a service that had been running. A
    holding of four; from then on one of the executor's own files fails at every use
    (``fails(first_use)`` arranges that, calls ``first_use`` inside the first failing use
    and returns the list of uses, one thread name each); an add is in the handler when the
    strategy's SELL is queued behind it. Returns the uses that had been spent at the moment
    the SELL's journal-independent exit was first attempted - on a service, each one a wait
    in front of that exit."""
    hold(ctx)
    ctx.manager._reconcile_once()
    assert ctx.manager._reconciled
    in_the_handler, sell_is_queued, attempted = threading.Event(), threading.Event(), threading.Event()

    def native_emergency_close(**kwargs):                   # the trader's real reduce-only endpoint
        return asyncio.run(ctx.api.emergency_close_position(**kwargs))

    def the_add_is_in_the_handler():
        in_the_handler.set()
        assert sell_is_queued.wait(30)

    monkeypatch.setattr(ctx.rpc, 'emergency_close_position', native_emergency_close, raising=False)
    uses = fails(the_add_is_in_the_handler)
    spent = []
    retry = ctx.manager._retry_emergency_exits

    def attempting():
        first = not spent
        if first:
            spent.append(list(uses))
        try:
            return retry()
        finally:
            if first:
                attempted.set()

    monkeypatch.setattr(ctx.manager, '_retry_emergency_exits', attempting)
    try:
        assert ctx.manager.submit_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=1), pyramid_max_adds=1))
        assert in_the_handler.wait(30)
        assert ctx.manager.submit_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=2)))
        sell_is_queued.set()
        assert attempted.wait(30)
    finally:
        sell_is_queued.set()
        ctx.manager.stop()
        ctx.manager._worker.join(30)
    assert not ctx.manager._worker.is_alive()
    return spent[0]


def test_control_an_exit_queued_behind_a_buy_the_failing_store_dropped_waits_no_longer_than_before(
        native_submit_owner, monkeypatch):
    """The store's file is held by another process while an add is in the handler and the
    strategy's SELL is queued behind it. The SELL takes the journal-independent route and
    the exit reaches the broker - after as many store waits on the worker thread as before
    the change, not one more."""
    ctx = native_submit_owner
    key = (ctx.owner, ctx.contract.conId)

    spent = _uses_before_the_exit_queued_behind_a_dropped_add(
        ctx, monkeypatch, lambda first_use: _the_store_fails(ctx, monkeypatch, first_use=first_use)[0])

    assert spent == ['auto-executor'] * STORE_USES_BEFORE_THE_EXIT_BEFORE_THE_CHANGE
    assert ctx.manager._emergency_exits[key]['reason'] == 'SELL signal (local state unavailable)'
    assert ctx.manager._emergency_exits[key]['attempted'] is True
    assert _wire(ctx) == [('BUY', 4.0, 'MKT'), ('SELL', 4.0, 'MKT')]           # the exit is at the broker
    assert len(ctx.rpc_calls) == 1                          # and no add is: the BUY of the holding only
    assert _all_rows(ctx) == [('BUY', 'open')]


# The same for the intent journal (SQLite, a 5 s busy timeout), counted on the tree before
# the change (54fec27c), where both tests below pass as they stand: a BUY asks a held
# journal once, and the worker has asked it JOURNAL_USES_BEFORE_THE_EXIT_BEFORE_THE_CHANGE
# times when the exit queued behind a dropped add is attempted.
JOURNAL_USES_OF_A_BUY_BEFORE_THE_CHANGE = 1
JOURNAL_USES_BEFORE_THE_EXIT_BEFORE_THE_CHANGE = 3


@contextlib.contextmanager
def _the_journal_is_held(ctx, monkeypatch, first_use=None):
    """The intent journal's file is write-locked by another connection, as by another
    process: every transaction the executor asks for raises SQLite's own 'database is
    locked' - on a service after the journal's 5 s busy timeout, here at once (the timeout
    is set to 0 and the waits are counted). Yields the uses, one thread name per
    transaction asked for; ``first_use`` is called inside the worker thread's first."""
    journal = ctx.manager.intents.journal
    journal._connection.execute('PRAGMA busy_timeout=0')
    holder = sqlite3.connect(journal.path)
    holder.execute('BEGIN IMMEDIATE')
    uses = []
    transaction = journal.transaction

    def counted():
        uses.append(threading.current_thread().name)
        if first_use is not None and uses.count('auto-executor') == 1 and uses[-1] == 'auto-executor':
            first_use()
        return transaction()

    monkeypatch.setattr(journal, 'transaction', counted)
    try:
        yield uses
    finally:
        holder.rollback()
        holder.close()
        journal._connection.execute('PRAGMA busy_timeout=5000')


def test_a_buy_a_held_intent_journal_dropped_does_not_ask_the_journal_again(native_submit_owner, monkeypatch, caplog):
    """Whether the entry's record exists cannot be told without the journal, and the journal
    has just refused: nothing is said, nothing is written, the same exception is raised -
    and the journal's 5 s are not waited a second time in front of the exits."""
    ctx = native_submit_owner
    with _the_journal_is_held(ctx, monkeypatch) as uses:
        with caplog.at_level(logging.INFO), pytest.raises(sqlite3.OperationalError, match='database is locked'):
            ctx.manager._process_signal(ctx.work())

    assert len(uses) == JOURNAL_USES_OF_A_BUY_BEFORE_THE_CHANGE
    assert _rows(ctx) == [] and _lines(caplog) == []
    _nothing_was_sent_or_recorded(ctx)


def test_a_journal_error_that_is_not_its_file_failing_still_leaves_its_row(native_submit_owner, monkeypatch, caplog):
    """Only the journal's file failing (OperationalError) ends it before the read: any other
    SQLite error - the journal's own refusal of a nested transaction is a ProgrammingError
    and costs no wait - is an exception like the rest, and the entry gets its row."""
    ctx = native_submit_owner
    error = sqlite3.ProgrammingError('journal transactions do not nest; nothing was begun')

    def refused(strategy, conid):
        raise error

    monkeypatch.setattr(ctx.manager.state, 'open_position', refused)
    with caplog.at_level(logging.INFO), pytest.raises(sqlite3.ProgrammingError) as raised:
        ctx.manager._process_signal(ctx.work())

    assert raised.value is error
    (action, decision, reason), = _rows(ctx)
    assert (action, decision) == ('BUY', 'refused') and 'ProgrammingError' in reason
    line, = _lines(caplog)
    assert reason in line


def test_control_an_exit_queued_behind_a_buy_the_held_journal_dropped_waits_no_longer_than_before(
        native_submit_owner, monkeypatch):
    """The intent journal is held by another process while an add is in the handler and the
    strategy's SELL is queued behind it. The exit reaches the broker by the journal-
    independent route - after as many journal waits on the worker thread as before the
    change, not one more."""
    ctx = native_submit_owner
    key = (ctx.owner, ctx.contract.conId)

    with contextlib.ExitStack() as held:
        spent = _uses_before_the_exit_queued_behind_a_dropped_add(
            ctx, monkeypatch,
            lambda first_use: held.enter_context(_the_journal_is_held(ctx, monkeypatch, first_use)))

    assert spent == ['auto-executor'] * JOURNAL_USES_BEFORE_THE_EXIT_BEFORE_THE_CHANGE
    assert ctx.manager._emergency_exits[key]['reason'] == 'SELL signal (local state unavailable)'
    assert ctx.manager._emergency_exits[key]['attempted'] is True
    assert _wire(ctx) == [('BUY', 4.0, 'MKT'), ('SELL', 4.0, 'MKT')]           # the exit is at the broker
    assert len(ctx.rpc_calls) == 1                          # and no add is: the BUY of the holding only
    assert _all_rows(ctx) == [('BUY', 'open')]


# BOTH files at once: what holds the executor's DuckDB can hold its journal. The store's
# failure is what drops the BUY (it is used first), and whether the entry's record exists is
# then answered from what the executor last saw of the journal, not from the journal's file:
# counted on the tree before the change (54fec27c, where the control below passes as it
# stands), a BUY the store dropped asks the journal for no transaction at all, and the
# worker has asked for JOURNAL_USES_BEFORE_THE_EXIT_WITH_THE_STORE_FAILING when the exit
# queued behind a dropped add is attempted (the exit's own, after the add).
JOURNAL_USES_OF_A_BUY_THE_STORE_DROPPED_BEFORE_THE_CHANGE = 0
JOURNAL_USES_BEFORE_THE_EXIT_WITH_THE_STORE_FAILING = 1


class _BothFiles:
    """The uses of the store and of the journal, as one list of (file, thread)."""

    def __init__(self, store, journal):
        self.store, self.journal = store, journal

    def __iter__(self):
        return iter([('store', thread) for thread in self.store] + [('journal', thread) for thread in self.journal])


@pytest.mark.parametrize('text', STORE_FAILURES)
def test_a_buy_the_failing_store_dropped_does_not_ask_a_journal_that_is_held_as_well(
        native_submit_owner, monkeypatch, caplog, text):
    """The line is said, and it costs neither file a wait: the store is not written to and
    the journal is asked for no transaction - as before the change, when nothing was said."""
    ctx = native_submit_owner
    store_uses, raised_by_the_store = _the_store_fails(ctx, monkeypatch, text)
    with _the_journal_is_held(ctx, monkeypatch) as journal_uses:
        with caplog.at_level(logging.INFO), pytest.raises(duckdb.IOException) as raised:
            ctx.manager._process_signal(ctx.work())

    assert raised.value is raised_by_the_store[-1]
    assert len(journal_uses) == JOURNAL_USES_OF_A_BUY_THE_STORE_DROPPED_BEFORE_THE_CHANGE
    assert len(store_uses) == STORE_USES_OF_A_BUY_BEFORE_THE_CHANGE
    line, = _lines(caplog)
    assert ctx.owner in line and str(ctx.contract.conId) in line and 'IOException' in line
    assert ctx.server.placed == [] and ctx.rpc_calls == []
    assert _native_submit_read_intents(ctx) == []


def test_a_buy_the_failing_store_dropped_after_its_record_existed_is_not_called_unsent(
        native_submit_owner, monkeypatch, caplog):
    """The order is at the broker and the store fails after it. The entry's record is one
    this executor wrote, so it is known without the journal's file: no 'no order was sent'
    line - it would be false - and no transaction asked of the journal on the way out."""
    ctx = native_submit_owner
    error = duckdb.IOException(HELD.format(path=ctx.path))
    asked_after_the_failure = []
    transaction = ctx.manager.intents.journal.transaction

    def counted():
        asked_after_the_failure.append(threading.current_thread().name)
        return transaction()

    def failing(strategy, conid):
        monkeypatch.setattr(ctx.manager.intents.journal, 'transaction', counted)
        raise error

    monkeypatch.setattr(ctx.manager, '_ensure_protective', failing)
    with caplog.at_level(logging.INFO), pytest.raises(duckdb.IOException) as raised:
        ctx.manager._process_signal(ctx.work())

    assert raised.value is error
    assert _wire(ctx) == [('BUY', 4.0, 'MKT')]              # sent: the entry's record says what became of it
    assert asked_after_the_failure == []
    assert _lines(caplog) == []
    intent, = _native_submit_read_intents(ctx)
    assert intent['status'] == 'WORKING'
    assert [decision for _action, decision, _reason in _rows(ctx)] == ['open']


def test_a_record_written_before_a_restart_is_known_when_the_store_then_fails(native_submit_owner, monkeypatch, caplog):
    """What the executor last saw of the journal is all of it: the worker reads the whole
    journal before a signal reaches the handler. The entry of this bar was recorded by an
    earlier process (the executor's memory of it is emptied here, as a restart empties it);
    the bar comes again and the store fails: the record is found and nothing is said."""
    ctx = native_submit_owner
    _hold_four(ctx)
    with ctx.manager.intents._cache_lock:
        ctx.manager.intents._cache.clear()
    ctx.manager._reconciled = False
    ctx.manager._reconcile_once()                           # what the worker does before every signal
    store_uses, raised_by_the_store = _the_store_fails(ctx, monkeypatch)
    with _the_journal_is_held(ctx, monkeypatch) as journal_uses:
        with caplog.at_level(logging.INFO), pytest.raises(duckdb.IOException) as raised:
            ctx.manager._process_signal(ctx.work(pyramid_max_adds=1))

    assert raised.value is raised_by_the_store[-1]
    assert len(store_uses) == STORE_USES_OF_A_BUY_BEFORE_THE_CHANGE and journal_uses == []
    assert _lines(caplog) == []
    assert _wire(ctx) == [('BUY', 4.0, 'MKT')]              # the holding's entry and nothing since


def test_control_an_exit_queued_behind_a_buy_the_failing_store_dropped_does_not_wait_for_a_held_journal(
        native_submit_owner, monkeypatch):
    """Both of the executor's files are held while an add is in the handler and the
    strategy's SELL is queued behind it. The exit reaches the broker by the journal-
    independent route - after as many waits for either file on the worker thread as before
    the change: the dropped add costs the journal none."""
    ctx = native_submit_owner
    key = (ctx.owner, ctx.contract.conId)

    with contextlib.ExitStack() as held:
        spent = _uses_before_the_exit_queued_behind_a_dropped_add(
            ctx, monkeypatch,
            lambda first_use: _BothFiles(
                _the_store_fails(ctx, monkeypatch, first_use=first_use)[0],
                held.enter_context(_the_journal_is_held(ctx, monkeypatch))))

    assert spent == ([('store', 'auto-executor')] * STORE_USES_BEFORE_THE_EXIT_BEFORE_THE_CHANGE
                     + [('journal', 'auto-executor')] * JOURNAL_USES_BEFORE_THE_EXIT_WITH_THE_STORE_FAILING)
    assert ctx.manager._emergency_exits[key]['reason'] == 'SELL signal (local state unavailable)'
    assert ctx.manager._emergency_exits[key]['attempted'] is True
    assert _wire(ctx) == [('BUY', 4.0, 'MKT'), ('SELL', 4.0, 'MKT')]           # the exit is at the broker
    assert len(ctx.rpc_calls) == 1                          # and no add is: the BUY of the holding only


def test_control_the_same_exit_beside_the_working_stop_with_both_files_held(native_protection_owner, monkeypatch):
    """The same with the holding's broker-side stop working: the exit is sent after the same
    waits, and the stop is neither cancelled nor replaced on the way - as before the change."""
    ctx = native_protection_owner
    key = (ctx.owner, ctx.contract.conId)

    with contextlib.ExitStack() as held:
        spent = _uses_before_the_exit_queued_behind_a_dropped_add(
            ctx, monkeypatch,
            lambda first_use: _BothFiles(
                _the_store_fails(ctx, monkeypatch, first_use=first_use)[0],
                held.enter_context(_the_journal_is_held(ctx, monkeypatch))),
            hold=_hold_four_with_their_stop)

    assert spent == ([('store', 'auto-executor')] * STORE_USES_BEFORE_THE_EXIT_BEFORE_THE_CHANGE
                     + [('journal', 'auto-executor')] * JOURNAL_USES_BEFORE_THE_EXIT_WITH_THE_STORE_FAILING)
    assert ctx.manager._emergency_exits[key]['attempted'] is True
    assert _wire(ctx) == [('BUY', 4.0, 'MKT'), ('SELL', 4.0, 'STP'), ('SELL', 4.0, 'MKT')]
    assert ctx.cancel_calls == [] and len(ctx.protection_calls) == 1
    assert ctx.server.placed[1].orderStatus.status == 'Submitted'


# ---------------------------------------------------------------------------
# Controls: a SELL in each of these states, as before the change and after it.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('field,value,raised', UNRECORDABLE)
def test_control_a_sell_carrying_the_same_value_closes_the_holding(native_submit_owner, caplog, field, value, raised):
    ctx = native_submit_owner
    _hold_four(ctx)
    bar = TS + pd.Timedelta(minutes=1)

    with caplog.at_level(logging.INFO):
        ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=bar, **{field: value}))

    assert _wire(ctx) == [('BUY', 4.0, 'MKT'), ('SELL', 4.0, 'MKT')]
    closing, = _native_submit_read_intents(ctx, kind='CLOSE')
    assert ctx.proposals.get(closing['payload']['proposal_id']).status == 'EXECUTED'
    assert _all_rows(ctx) == [('BUY', 'open'), ('SELL', 'close')]
    assert _lines(caplog) == []
    ctx.fill(ctx.server.placed[-1])
    ctx.manager.manage_positions()
    assert ctx.server.inventory == 100
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None


def test_control_a_partly_filled_holding_is_sold_for_what_it_holds(native_submit_owner, caplog):
    """A partial close in the same state: the entry filled three of four, and the SELL
    (carrying a holding period no record could take) sells three."""
    ctx = native_submit_owner
    ctx.manager._process_signal(ctx.work())
    entry, = ctx.server.placed
    ctx.fill(entry, 3, status='Cancelled')
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 3

    with caplog.at_level(logging.INFO):
        ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1),
                                             max_hold_bars=np.int64(5)))
    assert _wire(ctx) == [('BUY', 4.0, 'MKT'), ('SELL', 3.0, 'MKT')]
    assert _lines(caplog) == [] and ('SELL', 'refused') not in _all_rows(ctx)


def test_control_a_sell_while_the_position_read_fails_takes_the_emergency_route(
        native_submit_owner, monkeypatch, caplog):
    """The close cannot be sized while the account cannot be read. It does not raise: the
    close stays a durable request and the journal-independent route is armed beside it."""
    ctx = native_submit_owner
    _hold_four(ctx)
    key = (ctx.owner, ctx.contract.conId)
    bar = TS + pd.Timedelta(minutes=1)
    _position_read_fails(ctx, monkeypatch, RuntimeError('position read failed'))

    with caplog.at_level(logging.INFO):
        ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=bar))     # does not raise

    assert _wire(ctx) == [('BUY', 4.0, 'MKT')]
    closing, = _native_submit_read_intents(ctx, kind='CLOSE')
    assert closing['status'] == 'WAITING'
    assert key in ctx.manager._emergency_exits
    said = [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING]
    assert any('remains pending: position read failed' in line for line in said)
    assert any('emergency exit pending' in line for line in said)
    assert _lines(caplog) == [] and _rows(ctx, bar) == []
    assert _all_rows(ctx) == [('BUY', 'open')]


def test_control_the_strategy_sells_on_the_bar_after_its_second_entry_was_dropped(native_submit_owner, monkeypatch):
    """A strategy's close after a dropped entry: with a holding, an add that the position
    read drops changes nothing about the SELL on the next bar."""
    ctx = native_submit_owner
    _hold_four(ctx)
    add = ctx.work(bar_ts=TS + pd.Timedelta(minutes=1), pyramid_max_adds=1)
    with monkeypatch.context() as outage:
        _position_read_fails(ctx, outage, RuntimeError('position read failed'))
        with pytest.raises(RuntimeError):
            ctx.manager._process_signal(add)
    assert _wire(ctx) == [('BUY', 4.0, 'MKT')]

    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=2)))
    assert _wire(ctx) == [('BUY', 4.0, 'MKT'), ('SELL', 4.0, 'MKT')]


def test_control_a_sell_while_the_local_state_cannot_be_read_takes_the_emergency_route(
        native_submit_owner, monkeypatch, caplog):
    """The one SELL that reaches the handler this repair edits: the executor's own state
    cannot be read, the signal handler raises inside, and the SELL arm takes it - no raise,
    the journal-independent exit is remembered under the signal's reason, and no row or
    line of an entry's kind is written for it."""
    ctx = native_submit_owner
    _hold_four(ctx)
    key = (ctx.owner, ctx.contract.conId)
    bar = TS + pd.Timedelta(minutes=1)

    def unreadable(strategy, conid):
        raise OSError('trading database is locked')

    monkeypatch.setattr(ctx.manager.state, 'open_position', unreadable)
    with caplog.at_level(logging.INFO):
        ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=bar, max_hold_bars=np.int64(5)))

    assert ctx.manager._emergency_exits[key]['reason'] == 'SELL signal (local state unavailable)'
    assert ctx.manager._emergency_exits[key]['attempted'] is True
    assert _wire(ctx) == [('BUY', 4.0, 'MKT')] and len(ctx.rpc_calls) == 1
    assert _lines(caplog) == []
    assert _all_rows(ctx) == [('BUY', 'open')]


def test_control_an_exit_beside_the_working_stop_after_a_dropped_add(native_protection_owner, caplog):
    """A holding with its broker-side stop. An add that no record can take is dropped (and,
    since the change, has its row): the stop is neither cancelled nor replaced by it, and
    the strategy's SELL on the next bar cancels that stop and sells the holding in full."""
    ctx = native_protection_owner
    ctx.manager._process_signal(ctx.work())
    ctx.fill(ctx.server.placed[0])
    ctx.manager.manage_positions()
    assert _wire(ctx) == [('BUY', 4.0, 'MKT'), ('SELL', 4.0, 'STP')]
    stop = ctx.server.placed[1]

    with pytest.raises(TypeError):
        ctx.manager._process_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=1), pyramid_max_adds=1,
                                             max_hold_bars=np.int64(5)))
    assert _wire(ctx) == [('BUY', 4.0, 'MKT'), ('SELL', 4.0, 'STP')] and ctx.cancel_calls == []
    assert len(ctx.protection_calls) == 1

    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=2)))
    assert ctx.cancel_calls == [stop.order.orderId]
    assert _wire(ctx) == [('BUY', 4.0, 'MKT'), ('SELL', 4.0, 'STP'), ('SELL', 4.0, 'MKT')]
    assert len(ctx.protection_calls) == 1


# ---------------------------------------------------------------------------
# The reason by itself.
# ---------------------------------------------------------------------------

def test_the_reason_names_every_field_no_record_could_take_and_no_other():
    error = KeyError('ident')
    plain = unrecorded_entry_reason(make_work(close_by_time=dt.time(15, 45), max_hold_bars=5), error)
    assert plain == ("entry failed before its record existed, no order was sent for it: "
                     "KeyError: \"'ident'\"")
    assert unrecorded_entry_reason(make_work(), error) == plain                               # no rule at all
    assert unrecorded_entry_reason(make_work(close_by_time=dt.time(0, 0), max_hold_bars=2.5), error) == plain
    # '' is read as "no time rule" and text is JSON: neither stops the record being written
    assert unrecorded_entry_reason(make_work(close_by_time='', max_hold_bars='5'), error) == plain

    both = unrecorded_entry_reason(make_work(close_by_time=1545, max_hold_bars=Decimal('5')), error)
    assert both == (plain + "; close_by_time=1545 cannot be written into an entry's record"
                    "; max_hold_bars=Decimal('5') cannot be written into an entry's record")
    cut = unrecorded_entry_reason(make_work(max_hold_bars={'h' * 5000}), error)
    assert cut == plain + "; max_hold_bars={'" + 'h' * 198 + " cannot be written into an entry's record"
