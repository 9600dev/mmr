"""An exit reaches the broker as it always did around a journal transaction that was asked for from inside one.

Every journal step of an order - the server's intent claim and reservation, the lifecycle
tracker's checkpoint, the strategy executor's intent - goes through
``ExecutionJournal.transaction``. The repair of BUG-133 changes what that routine does
with a transaction asked for by a thread that is already inside one: the request is
refused before anything is begun, and the outer transaction is no longer rolled back
behind its caller's back. It must change nothing that is SENT. The first rule of the
system is that an exit is never refusable.

Two things are held here, for every kind of exit the suite's harnesses send through the
real stack (the RPC handler, the Trader on the journal branch production takes, the
splitter, the executioner, the risk gate, the lifecycle tracker; and the real
``AutoExecutor`` through ``MMR.propose`` / ``approve``):

* NO EXIT MEETS THE REFUSAL. While the exit is sent, every transaction any journal of
  the stack is asked for is counted, with the thread that asked: there are some, and
  none is asked for by a thread that is already inside a transaction of that journal.
* AN EXIT IS THE SAME ORDER AFTER THE JOURNAL HAS BEEN THROUGH IT. Before the exit, each
  journal of the stack lives through what the repair's bookkeeping lives through - a
  transaction asked for from inside one (its refusal caught by the outer body, and not
  caught), a body that raised, a transaction that was refused the write lock - and the
  exit is then sent. The broker is handed the same order, field for field, stamped an
  exit, as on a stack whose journals saw none of that; the same working stop is
  cancelled; the caller is told it was placed. A journal that went on refusing after
  any of these would refuse the claim of every later order, exits included.

It names nothing the repair added and was written before it: every test passes
unchanged on the tree before the repair, where the inner request is refused by SQLite
instead. Passing on both trees is the differential.
"""
import contextlib
import sqlite3
import threading
import time
from types import SimpleNamespace

import pytest

from test_direct_exits_in_the_refusing_states import EXITS, _a_working_stop, _cancelled
from test_direct_gate_opening_authority import _at_the_broker, servers  # noqa: F401  (a fixture)
from test_exchange_rate_rows_exit_differential import _a_holding_of_four, _the_strategy_says_sell
from test_executor_close_identity import native  # noqa: F401  (a fixture)
from trader.data.execution_journal import ExecutionJournal


@pytest.fixture(autouse=True)
def journals(monkeypatch):
    """Every journal made from here on, every transaction asked of one, and every one
    asked for by a thread that was already inside a transaction of the same journal."""
    real = ExecutionJournal.transaction
    watch = SimpleNamespace(seen=[], asked=0, nested=[], depth={}, state=threading.Lock())

    @contextlib.contextmanager
    def watched(journal):
        key = (id(journal), threading.get_ident())
        with watch.state:
            if not any(known is journal for known in watch.seen):
                watch.seen.append(journal)
            watch.asked += 1
            if watch.depth.get(key):
                watch.nested.append(journal.path)
            watch.depth[key] = watch.depth.get(key, 0) + 1
        try:
            with real(journal) as conn:
                yield conn
        finally:
            with watch.state:
                watch.depth[key] -= 1

    monkeypatch.setattr(ExecutionJournal, 'transaction', watched)
    return watch


# --------------------------------------------------------------------------
# What a journal lives through before the exit
# --------------------------------------------------------------------------

def _nothing(journal):
    pass


def _a_nested_request_whose_refusal_is_caught(journal):
    with journal.transaction() as conn:
        conn.execute('SELECT count(*) FROM execution_intents').fetchone()
        with pytest.raises(sqlite3.Error):
            with journal.transaction():
                pytest.fail('a transaction was made from inside another')


def _a_nested_request_whose_refusal_is_not_caught(journal):
    with pytest.raises(sqlite3.Error):
        with journal.transaction() as conn:
            conn.execute('SELECT count(*) FROM execution_intents').fetchone()
            with journal.transaction():
                pytest.fail('a transaction was made from inside another')


def _a_body_that_raised(journal):
    with pytest.raises(KeyError):
        with journal.transaction() as conn:
            conn.execute('SELECT count(*) FROM execution_intents').fetchone()
            raise KeyError('decided against it')


def _a_refused_write_lock(journal):
    """The other service has the write lock for longer than the busy wait (shortened
    here, and put back, so the test does not spend five seconds on each journal)."""
    holder = sqlite3.connect(journal.path, timeout=0, isolation_level=None)
    try:
        with journal.transaction() as conn:
            conn.execute('PRAGMA busy_timeout=20')
        for _ in range(200):                       # a worker of the stack may be writing this instant
            try:
                holder.execute('BEGIN IMMEDIATE')
                break
            except sqlite3.OperationalError:
                time.sleep(0.01)
        else:
            pytest.fail('the write lock of the journal could not be taken')
        with pytest.raises(sqlite3.OperationalError, match='database is locked'):
            with journal.transaction():
                pytest.fail('the body ran without the write lock')
        holder.execute('ROLLBACK')
    finally:
        holder.close()
        with journal.transaction() as conn:
            conn.execute('PRAGMA busy_timeout=5000')


LIVED_THROUGH = {
    'nothing': _nothing,
    'a nested request whose refusal is caught': _a_nested_request_whose_refusal_is_caught,
    'a nested request whose refusal is not caught': _a_nested_request_whose_refusal_is_not_caught,
    'a body that raised': _a_body_that_raised,
    'a refused write lock': _a_refused_write_lock,
}


def _each_journal_lives_through(watch, journals_of_the_stack, state):
    """Returns the counters to zero afterwards: what is counted is the exit."""
    assert journals_of_the_stack, 'the stack has no journal: nothing here would be about the repair'
    for journal in journals_of_the_stack:
        LIVED_THROUGH[state](journal)
    with watch.state:
        watch.asked, watch.nested = 0, []


def _no_exit_met_a_nested_request(watch):
    assert watch.asked > 0, 'the exit went out without a journal step: nothing here is about the journal'
    assert watch.nested == [], (
        f'while an exit was sent, a transaction was asked for by a thread already inside one of the same journal: '
        f'{watch.nested}')


def test_the_count_does_see_a_transaction_asked_for_from_inside_one(tmp_path, journals):
    """Why "none was nested" above means something."""
    journal = ExecutionJournal(str(tmp_path / 'mmr.duckdb'))
    other = ExecutionJournal(str(tmp_path / 'other.duckdb'))
    try:
        with journal.transaction():
            with other.transaction():                   # another journal's: not nested
                pass
        assert journals.nested == []
        _a_nested_request_whose_refusal_is_caught(journal)
        assert journals.nested == [journal.path]
    finally:
        journal.close()
        other.close()


# --------------------------------------------------------------------------
# The exits the trader places
# --------------------------------------------------------------------------

async def _sent(servers, journals, exit_name, state):  # noqa: F811  (the fixture, handed on)
    held, stop, send, action, quantity, limit, _expected = EXITS[exit_name]
    before = len(journals.seen)
    server = servers(held, required=False)
    server.server_order_journal()                       # made now, so that it too lives through the state
    if stop:
        await _a_working_stop(server, stop, 'global')
    of_the_stack = journals.seen[before:]
    assert len(of_the_stack) >= 2, 'the server\'s order journal and the lifecycle tracker\'s are both journals'
    _each_journal_lives_through(journals, of_the_stack, state)
    reply = await send(server, action, quantity, limit)
    _no_exit_met_a_nested_request(journals)
    return server, reply


@pytest.mark.asyncio
@pytest.mark.parametrize('state', [name for name in LIVED_THROUGH if name != 'nothing'])
@pytest.mark.parametrize('exit_name', sorted(EXITS))
async def test_an_exit_is_the_same_order_after_its_journals_lived_through_the_state(
        servers, journals, exit_name, state):  # noqa: F811
    held, stop, _send, _action, quantity, _limit, expected = EXITS[exit_name]
    after, reply = await _sent(servers, journals, exit_name, state)
    plain, control = await _sent(servers, journals, exit_name, 'nothing')

    at_the_broker = _at_the_broker(after)
    crossing = quantity > abs(held)
    exits = [order for order in at_the_broker if order['orderType'] != 'STP'][:1 if crossing else None]
    assert exits and all(order['exit'] is True for order in exits), at_the_broker
    reductions = at_the_broker[:len(expected)]
    assert [(order['action'], order['quantity'], order['orderType']) for order in reductions] == expected
    if crossing:
        # No requirement and an open gate on both stacks: the half that opens is placed on both, as an opening.
        assert [(order['quantity'], order['exit']) for order in at_the_broker[len(expected):]] == [
            (quantity - abs(held), False)]
    assert at_the_broker == _at_the_broker(plain), 'what the journal lived through changed an exit'
    assert reply.is_success() and not reply.error, reply.error
    assert control.is_success() and not control.error, control.error
    assert _cancelled(after) == _cancelled(plain) == ([('STP', stop)] if stop else [])
    assert after.client.ib.cancelOrder.call_count == plain.client.ib.cancelOrder.call_count


# --------------------------------------------------------------------------
# A strategy's close: the real AutoExecutor, through propose / approve
# --------------------------------------------------------------------------

STRATEGY_CLOSE_SENDS = {
    False: [('SELL', 4.0, 'MKT', None, 'Submitted')],
    True: [('SELL', 4.0, 'STP', 9.2, 'Cancelled'), ('SELL', 4.0, 'MKT', None, 'Submitted')],
}


@pytest.mark.parametrize('state', list(LIVED_THROUGH))
@pytest.mark.parametrize('with_its_stop', [False, True], ids=['alone', 'beside-its-working-stop'])
def test_a_strategys_close_reaches_the_broker_after_its_journals_lived_through_the_state(
        native, journals, monkeypatch, with_its_stop, state):  # noqa: F811
    ctx = native
    _a_holding_of_four(ctx, monkeypatch, with_its_stop=with_its_stop)
    of_the_stack = [journal for journal in journals.seen
                    if journal in (ctx.manager.intents.journal, ctx.server.order_tracker._journal,
                                   ctx.server.server_order_journal().journal)]
    assert len(of_the_stack) == 3, 'the executor\'s intents, the tracker\'s checkpoints and the server\'s claims'
    cancels_before = ctx.server.client.ib.cancelOrder.call_count
    _each_journal_lives_through(journals, of_the_stack, state)

    sent = _the_strategy_says_sell(ctx)

    assert sent == STRATEGY_CLOSE_SENDS[with_its_stop]
    assert ctx.server.client.ib.cancelOrder.call_count - cancels_before == (1 if with_its_stop else 0)
    _no_exit_met_a_nested_request(journals)
