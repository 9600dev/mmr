"""A management pass reads each holding once, and what it writes it reads again.

The executor asked the trading database about eleven times per holding on
every pass, every second: 117 opens with ten holdings, more than a second of
each second in which no other process could open the file - and the risk gate
gives up on its order history after two, and refuses the opening. It also
decoded and copied every intent there ever was, several times a pass
(STRAT-2 and STRAT-5, review of 2026-12-22).

What must not change is what a pass decides, so what is held here is that a
shared answer is the answer a fresh read would give: dropped on every write,
kept to the thread that is making the pass, gone when the pass ends.
"""
import ast
import inspect
import textwrap
import threading

import pytest

from executor_model_broker import ALPHA, BRAVO, ExecutorHarness, Instrument
from test_intent_support import CONID, OWNER, SnapshotSDK, build_executor, inline_worker, open_owned
from trader.data.duckdb_store import DuckDBConnection
from trader.strategy import auto_executor
from trader.strategy.execution_intents import IntentStore

THIRD = Instrument(3333, 'RKT', 'LSE', 'GBP', 'STK', 12.5)


@pytest.fixture
def executor(tmp_path, monkeypatch):
    built, _path = build_executor(tmp_path, SnapshotSDK(), monkeypatch)
    inline_worker(built)
    open_owned(built)
    for _ in range(3):      # the stop is placed, seen working, and recorded
        built.manage_positions()
    return built


@pytest.fixture
def opens(monkeypatch):
    """How often the trading database has been opened."""
    count = [0]
    real = DuckDBConnection.execute_atomic

    def counted(self, *args, **kwargs):
        count[0] += 1
        return real(self, *args, **kwargs)
    monkeypatch.setattr(DuckDBConnection, 'execute_atomic', counted)
    return count


def _another_holding(executor, strategy, **columns):
    replaced = ', '.join(['? AS strategy'] + [f'? AS {name}' for name in columns])
    executor.state.db.execute(
        f'INSERT INTO auto_exec_positions SELECT * REPLACE ({replaced}) FROM auto_exec_positions '
        "WHERE strategy=? AND status='OPEN'", [strategy, *columns.values(), OWNER])


def test_a_pass_opens_the_database_as_often_for_three_holdings_as_for_one(opens):
    """117 opens with ten holdings, before."""
    with ExecutorHarness(quiet=True) as built:
        built.broker.instruments[THIRD.conid] = THIRD
        counted = []
        for strategy, conid in (('first', ALPHA.conid), ('second', BRAVO.conid), ('third', THIRD.conid)):
            built.buy(strategy, conid, 40)
            for _ in range(4):      # filled, the stop placed and seen working
                built.manage()
            opens[0] = 0
            built.manage()
            counted.append(opens[0])
        assert len(built.executor.state.all_open()) == 3
        assert counted[0] == counted[1] == counted[2] <= 6, counted


def test_a_shared_answer_is_the_answer_a_read_of_its_own_gives(executor):
    alone = executor.state.open_position(OWNER, CONID)
    with executor.state.one_pass():
        assert executor.state.open_position(OWNER, CONID) == alone
        assert executor.state.open_position('nobody', CONID) is None
        assert executor.state.open_position(OWNER, CONID + 1) is None
        executor.state.open_position(OWNER, CONID)['quantity'] = 1.0      # the caller's own copy
        assert executor.state.open_position(OWNER, CONID) == alone


def test_whatever_is_written_in_a_pass_is_read_again(executor):
    state = executor.state
    with state.one_pass():
        assert state.open_position(OWNER, CONID)['protective_order_id'] is not None
        state.set_protective(OWNER, CONID, None)
        assert state.open_position(OWNER, CONID)['protective_order_id'] is None
        state.record_add(OWNER, CONID, 10, state.open_position(OWNER, CONID)['entry_bar_ts'], 7, None, None)
        assert state.open_position(OWNER, CONID)['quantity'] == 150
        assert [row[2] for row in state.all_open()] == [150]
        state.record_close(OWNER, CONID, 'CLOSED', 'test')
        assert state.open_position(OWNER, CONID) is None
        assert state.all_open() == []


def test_a_write_that_failed_is_read_again_too(executor):
    def fails(_conn):
        raise RuntimeError('the store refused it')
    with executor.state.one_pass():
        executor.state.all_open()
        with pytest.raises(RuntimeError):
            executor.state._write(executor.state.db.execute_atomic, fails)
        assert not executor.state._pass_reads[1]


def test_the_stop_already_on_record_is_not_written_again(executor, monkeypatch):
    written = []
    real = executor.state._write
    monkeypatch.setattr(executor.state, '_write', lambda *a, **k: written.append(a) or real(*a, **k))
    executor.manage_positions()
    assert written == []
    executor.state.set_protective(OWNER, CONID, executor.state.open_position(OWNER, CONID)['protective_order_id'])
    assert len(written) == 1        # outside a pass it is written as it was asked


def test_another_thread_reads_the_file(executor, opens):
    with executor.state.one_pass():
        executor.state.all_open()
        opens[0] = 0
        other = threading.Thread(target=executor.state.all_open)
        other.start()
        other.join()
        assert opens[0] == 1


def test_nothing_is_shared_after_the_pass_or_when_it_raises(executor):
    with pytest.raises(RuntimeError):
        with executor.state.one_pass():
            executor.state.all_open()
            raise RuntimeError('a pass that ended early')
    assert executor.state._pass_reads is None


def test_a_holding_that_cannot_be_read_is_not_the_others_failure(executor):
    _another_holding(executor, 'broken', close_by_time='not a time')
    with executor.state.one_pass():
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 140
        for _ in range(2):
            with pytest.raises(ValueError):
                executor.state.open_position('broken', CONID)


def test_every_statement_that_changes_a_table_drops_what_was_read():
    """A writer added later has to go through ``_write``, or a pass would go
    on with what it read before."""
    tree = ast.parse(textwrap.dedent(inspect.getsource(auto_executor.AutoExecState)))
    methods = [node for node in tree.body[0].body if isinstance(node, ast.FunctionDef)]
    writers = []
    for method in methods:
        texts = [node.value for node in ast.walk(method) if isinstance(node, ast.Constant)
                 and isinstance(node.value, str)]
        if any(text.lstrip().upper().startswith(('INSERT', 'UPDATE', 'DELETE')) for text in texts):
            writers.append(method.name)
            calls = [node.func.attr for node in ast.walk(method) if isinstance(node, ast.Call)
                     and isinstance(node.func, ast.Attribute)]
            assert '_write' in calls or method.name == '_record_cost_evidence', method.name
    # _record_cost_evidence writes inside apply_fill's transaction.
    assert {'set_protective', 'record_add', 'record_close', 'apply_fill', 'record_exit_policy'} <= set(writers)


# -- the intents ------------------------------------------------------------------


@pytest.fixture
def intents(tmp_path):
    store = IntentStore(str(tmp_path / 'intents.duckdb'))
    for index in range(6):
        intent = store.create(f's{index % 2}', 1000 + index, 'CLOSE', dict(index=index))
        store.update(intent, status='FILLED' if index % 3 else 'WORKING')
    return store


def test_a_filtered_read_is_the_whole_read_with_the_filter_applied(intents):
    def odd(row):
        return row['payload']['index'] % 2 == 1
    assert intents.all(where=odd) == [row for row in intents.all() if odd(row)]
    assert intents.view() == intents.all()
    for scope in (dict(strategy='s1'), dict(conid=1002), dict(kind='OPEN'), dict(active=True)):
        assert ({row['intent_id'] for row in intents.cached(**scope)}
                == {row['intent_id'] for row in intents.all(**scope)})


def test_only_a_row_that_changed_is_decoded_again(intents, monkeypatch):
    intents.view()
    decoded = []
    real = IntentStore._decode
    monkeypatch.setattr(IntentStore, '_decode', staticmethod(lambda row: decoded.append(row[0]) or real(row)))
    intents.view()
    assert decoded == []
    # Another process writes the same sidecar: its change is seen, that row alone.
    other = IntentStore(intents.journal.path.removesuffix('.execution.sqlite3'))
    target = intents.view()[0]['intent_id']
    other.update(other.get(target), status='CANCELLED', error='elsewhere')
    decoded.clear()
    assert next(row for row in intents.view() if row['intent_id'] == target)['payload']['error'] == 'elsewhere'
    assert decoded == [target]
    assert intents.last_known(target)['status'] == 'CANCELLED'


def test_a_row_the_filter_cannot_judge_is_handed_over(intents):
    def judges(row):
        return row['payload']['index'] / 0 > 1 if row['payload']['index'] == 2 else False
    assert [row['payload']['index'] for row in intents.all(where=judges)] == [2]


def test_what_a_caller_does_to_its_copy_is_not_remembered(intents):
    for row in intents.all():
        row['payload']['index'] = 'changed'
    assert all(row['payload']['index'] != 'changed' for row in intents.view() + intents.cached())
