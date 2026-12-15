"""The executor's account gate, rule by rule (owner decision 2, BUG-63; fix unit D24).

``tests/test_executor_account_verdict.py`` holds the pure verdict,
``tests/test_executor_account_switch_machine.py`` the property under search,
``tests/test_executor_account_exits.py`` what reaches the brokers against the
tree before. This file holds what those do not: where the marker lives, when
the comparison is made, how a mismatch begins, is said and ends, and the two
ways a store with no marker is bound.

A real ``AutoExecutor`` on a real DuckDB and SQLite sidecar; the two accounts
are the recording fakes of ``stale_state_support``.
"""
import ast
import inspect
import logging

import pytest

from stale_state_support import LIVE, PAPER, WDS
from test_executor_account_exits import ALPHA, BUY_LOT, LOT, SELL_LOT, STOP_LOT, Stack
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy.auto_executor import AutoExecutor, ExecutorAccountMismatch


@pytest.fixture
def stack():
    stacks = []

    def build(*args, **kwargs):
        stacks.append(Stack(*args, **kwargs))
        return stacks[-1]

    yield build
    for built in stacks:
        built.close()


def _markers(s):
    return s.executor.state.account_marker(), s.executor.account_record.account_marker()


def _trader_moves_to(s, account):
    """trader_service is restarted on another account under a RUNNING strategy_service: the
    executor, its stores and its SDK object stay; what the SDK reaches is another account."""
    s.account = account
    s.executor._sdk = s.brokers[account]


# -- rule 1: the marker, in both stores ------------------------------------------

def test_both_stores_record_the_account_at_the_first_snapshot_silently(stack, caplog):
    s = stack('0')
    assert _markers(s) == (None, None)
    with caplog.at_level(logging.WARNING):
        s.buy()
    assert _markers(s) == (PAPER, PAPER)
    assert not [r for r in caplog.records if 'account' in r.getMessage() and 're-bound' in r.getMessage()]
    assert s.executor.status_metrics()['account'] == dict(state='bound', marker=PAPER, stated=PAPER, holdings=[])


@pytest.mark.parametrize('lost', ['the holdings database lost its marker', 'the sidecar lost its marker'])
def test_one_store_alone_is_enough_to_see_another_accounts_state(stack, lost):
    """A holding and its working stop, written on paper; one of the two stores then carries
    no marker (it was restored from an older copy). Started on live, the other store says
    whose they are: nothing is sent. (A marker kept in one store only misses one of these.)"""
    s = stack('8')
    s.buy()
    s.manage()
    assert s.wire()[PAPER] == [BUY_LOT, STOP_LOT]
    if lost.startswith('the holdings'):
        s.executor.state.db.execute('DELETE FROM auto_exec_account')
    else:
        with s.executor.intents.journal.transaction() as conn:
            conn.execute('DELETE FROM executor_account')
    s.start(LIVE)
    s.sell()
    assert s.wire() == {PAPER: [BUY_LOT, STOP_LOT], LIVE: []}
    assert s.executor._account_frozen()['marker'] == PAPER


# -- rule 3: compared at the head of every pass ------------------------------------

def test_a_trader_restarted_on_another_account_under_a_running_executor_is_seen_before_the_pass_acts(stack):
    """Not at start only, and not on the process's first read only: the SELL's own first
    snapshot is compared, so the switch is found BEFORE a close exists - no close intent, no
    emergency exit, no order."""
    s = stack('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    s.manage()
    assert s.executor._account_frozen() is None
    intents_before = len(s.executor.intents.all())
    _trader_moves_to(s, LIVE)
    s.sell()
    assert s.wire() == {PAPER: [BUY_LOT], LIVE: []}
    assert len(s.executor.intents.all()) == intents_before, 'no close was begun'
    assert s.executor._emergency_exits == {} and s.executor._exit_overflow == {}
    assert s.executor.state.open_position(ALPHA, WDS.conId)['quantity'] == LOT


def test_a_switch_found_inside_a_pass_ends_it_without_an_emergency_exit(stack):
    """The head of the pass saw the first account; the trader moved before the pass's next
    read. The mismatch is raised through the close - it is not swallowed, and it is not
    filed as a storage failure to be retried through the journal-independent endpoint."""
    s = stack('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    paper, live = s.brokers[PAPER], s.brokers[LIVE]
    reads = []

    class Moving:
        """PAPER answers the pass's first snapshot, LIVE everything after it."""
        def __getattr__(self, name):
            return getattr(live if reads else paper, name)

        def execution_snapshot(self, **kwargs):
            answer = (live if reads else paper).execution_snapshot(**kwargs)
            reads.append(kwargs)
            return answer

    s.executor._sdk = Moving()
    with pytest.raises(ExecutorAccountMismatch):
        s.sell()
    assert len(reads) >= 2, 'the head of the pass read once, the pass again'
    assert s.wire() == {PAPER: [BUY_LOT], LIVE: []}
    assert s.executor._emergency_exits == {}, 'an account switch is not a durability failure'
    s.manage()
    assert s.wire() == {PAPER: [BUY_LOT], LIVE: []}


def test_every_send_follows_a_comparison_made_in_the_same_pass(stack):
    """Whenever the executor proposes, approves, cancels, places a stop or sends an emergency
    close, the account was compared (``_note_trader_account`` ran on a snapshot) since that
    pass began. Counting SDK snapshot calls would pass on a read that was never compared."""
    s = stack('8')
    unchecked = []
    pass_began = {'compared': 0}

    def audited(name, method):
        def call(*args, **kwargs):
            compared = (s.executor.__dict__.get('_account_gate') or {}).get('compared', 0)
            if compared <= pass_began['compared']:
                unchecked.append(name)
            return method(*args, **kwargs)
        return call

    def begin():
        pass_began['compared'] = (s.executor.__dict__.get('_account_gate') or {}).get('compared', 0)

    def audit(broker):
        for name in ('propose', 'approve', 'cancel', 'place_protective_order', 'emergency_close_position'):
            setattr(broker, name, audited(name, getattr(broker, name)))

    audit(s.broker)
    sent = []
    for step in (s.buy, s.manage, lambda: s.bar(1), s.sell, s.manage, s.buy, s.manage, s.operator_close):
        begin()
        step()
        sent.append(len(s.broker.sent))
    s.start(PAPER, manage=False)                         # a new process on the same account
    audit(s.broker)
    for step in (s.buy, s.manage, s.sell):
        begin()
        step()
    assert unchecked == []
    kinds = [row[0] for row in s.wire()[PAPER]]
    assert kinds.count('order') >= 6 and 'stop' in kinds and 'cancel' in kinds, 'the passes did send'


# -- rules 4 to 7: how a mismatch begins, is said and ends -------------------------

def test_the_mismatch_is_said_once_and_again_after_half_an_hour_and_it_names_the_holdings(stack, caplog, monkeypatch):
    s = stack('0')
    s.buy()
    with caplog.at_level(logging.ERROR):
        s.start(LIVE)
        s.manage()
        s.manage()
    said = [r.getMessage() for r in caplog.records if 'NOT STARTED' in r.getMessage()]
    assert len(said) == 1
    assert PAPER in said[0] and LIVE in said[0] and f'{ALPHA}/{WDS.conId} 140' in said[0]
    monkeypatch.setattr(AutoExecutor, 'ACCOUNT_SAY_SECONDS', 0.0)
    with caplog.at_level(logging.ERROR):
        s.manage()
    assert len([r for r in caplog.records if 'NOT STARTED' in r.getMessage()]) == 2
    account = s.executor.status_metrics()['account']
    assert (account['state'], account['marker'], account['stated']) == ('frozen', PAPER, LIVE)
    assert account['holdings'] == [f'{ALPHA}/{WDS.conId} 140']


def test_the_pulse_and_the_verify_row_say_frozen_and_a_healthy_stack_says_nothing():
    from trader.mmr_cli import _executor_account_check
    from trader.strategy.strategy_runtime import format_pulse
    healthy = dict(strategies_running=1, strategies_total=1, auto_exec_open=1)
    line = format_pulse(healthy)
    bound = dict(healthy, executor_account=dict(state='bound', marker='DUM000001', stated='DUM000001', holdings=[]))
    assert format_pulse(bound) == line and _executor_account_check(bound) is None
    assert _executor_account_check(healthy) is None and _executor_account_check(None) is None
    frozen = dict(healthy, executor_account=dict(state='frozen', marker='DUM000001', stated='U11111111',
                                                 holdings=['alpha/1111 140']))
    assert format_pulse(frozen) == line + ' executor=frozen:DUM000001'
    status, detail = _executor_account_check(frozen)
    assert status == 'FAIL' and 'DUM000001' in detail and 'U11111111' in detail and 'alpha/1111 140' in detail


def test_the_mismatch_ends_when_the_trader_states_the_holdings_account_again(stack, monkeypatch):
    """Under one running executor: frozen while the trader is on live, and back on paper the
    holding is managed again and its exit goes out - for the whole lot."""
    monkeypatch.setattr(AutoExecutor, 'ACCOUNT_RECHECK_SECONDS', 0.0)
    s = stack('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    _trader_moves_to(s, LIVE)
    s.sell()
    s.manage()
    assert s.executor._account_frozen() is not None and s.executor.managed_positions() == []
    _trader_moves_to(s, PAPER)
    s.manage()
    assert s.executor._account_frozen() is None
    assert [row['strategy_name'] for row in s.executor.managed_positions()] == [ALPHA]
    s.sell()
    assert s.wire() == {PAPER: [BUY_LOT, SELL_LOT], LIVE: []}


def test_a_frozen_executor_asks_the_trader_again_at_most_every_thirty_seconds(stack):
    s = stack('0')
    s.buy()
    s.start(LIVE)
    live = s.brokers[LIVE]
    asked = len(live.snapshot_calls)
    for _ in range(5):
        s.manage()
        s.sell()
    assert len(live.snapshot_calls) == asked, 'frozen, and re-read only after ACCOUNT_RECHECK_SECONDS'


def test_markers_over_nothing_outstanding_are_rebound_with_a_warning_and_old_cancelled_intents_settled(
        stack, caplog):
    """Flatten on paper, start on live: the cancelled stop's record is not 'outstanding' (it
    is settled only after five minutes of reads on its own account), so the executor starts,
    says it re-bound, and never reads that record against the live account."""
    s = stack('8')
    s.buy()
    s.manage()
    s.sell()
    s.manage()
    left = [row for row in s.executor.intents.all() if row['status'] == 'CANCELLED']
    assert left and not any(row['payload'].get('reconciled_terminal') for row in left)
    with caplog.at_level(logging.WARNING):
        s.start(LIVE)
    assert _markers(s) == (LIVE, LIVE)
    assert len([r for r in caplog.records if 're-bound' in r.getMessage() and PAPER in r.getMessage()]) == 1
    assert all(row['payload'].get('reconciled_terminal') for row in s.executor.intents.all()
               if row['status'] == 'CANCELLED')
    assert s.executor._account_frozen() is None


def test_a_rebind_of_the_holdings_database_alone_settles_nothing_in_a_journal_of_the_stated_account(stack):
    """Only the holdings database names the other account (it was restored from a copy);
    the journal is this account's own, and its cancelled stop keeps its settling window."""
    s = stack('8')
    s.buy()
    s.manage()
    s.sell()
    s.manage()
    s.executor.state.bind_account(LIVE, 'a restored copy')
    s.start(PAPER)
    assert _markers(s) == (PAPER, PAPER)
    left = [row for row in s.executor.intents.all() if row['status'] == 'CANCELLED']
    assert left and not any(row['payload'].get('reconciled_terminal') for row in left)


# -- rules 7a and 7b: stores with no marker and something outstanding ---------------

def _journal_names(s, account):
    """The trader's own order journal, in the same sidecar, names ``account`` for the
    opening intent of the holding (as trading_runtime journals every order it sends)."""
    from trader.data.server_order_journal import ServerOrderJournal
    (holding,) = s.executor.state.outstanding()
    journal = ServerOrderJournal(str(s.path))
    for intent_id in holding['opened_by']:
        journal.claim(intent_id, 'fingerprint', account)
    journal.journal.close()
    return holding['opened_by']


def test_an_unmarked_store_is_bound_from_the_traders_journal_and_another_account_there_is_a_mismatch_at_once(
        stack):
    s = stack('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    assert _journal_names(s, PAPER)
    s.forget_markers()
    s.start(LIVE)                    # not bound to the first account seen: the record names another
    s.sell()
    assert s.wire() == {PAPER: [BUY_LOT], LIVE: []}
    assert s.executor._account_frozen()['marker'] == PAPER
    assert s.executor.state.account_marker() == PAPER, 'the marker is the account of the record'
    s.start(PAPER)
    s.sell()
    assert s.wire() == {PAPER: [BUY_LOT, SELL_LOT], LIVE: []}


def test_an_unmarked_store_whose_record_names_the_stated_account_is_bound_silently(stack, caplog):
    s = stack('0')
    s.buy()
    _journal_names(s, PAPER)
    s.forget_markers()
    with caplog.at_level(logging.WARNING):
        s.start(PAPER)
    assert _markers(s) == (PAPER, PAPER)
    assert not [r for r in caplog.records if 'marker' in r.getMessage()]


def test_outstanding_state_with_no_record_is_not_bound_and_is_said_once_per_start(stack, caplog):
    """Opened before the trader's journal could say under which account: no marker is
    written (a guessed one would stand), the executor acts as it did, and says so once."""
    s = stack('0')
    s.buy()
    s.forget_markers()
    with caplog.at_level(logging.WARNING):
        s.start(PAPER)
        s.manage()
        s.manage()
    said = [r.getMessage() for r in caplog.records if 'carry no account marker' in r.getMessage()]
    assert len(said) == 1 and f'{ALPHA}/{WDS.conId} 140' in said[0]
    assert _markers(s) == (None, None)
    assert s.executor.status_metrics()['account']['state'] == 'unbound'
    s.sell()
    assert s.wire()[PAPER] == [BUY_LOT, SELL_LOT]


# -- every worker entry point asks ---------------------------------------------------

def test_every_worker_entry_point_and_every_operator_act_asks_whose_holdings_these_are():
    """The gate is inside each method, so direct callers are covered; an operator act added
    later (anything handed to ``_run_on_worker``) fails here until it asks too."""
    tree = ast.parse(inspect.getsource(auto_executor_module))
    cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == 'AutoExecutor')
    methods = {node.name: node for node in cls.body if isinstance(node, ast.FunctionDef)}

    def asks(name):
        return any(isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                   and node.func.attr == '_account_refusal' for node in ast.walk(methods[name]))

    handed = set()
    for node in ast.walk(cls):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == '_run_on_worker' and node.args and isinstance(node.args[0], ast.Lambda)):
            body = node.args[0].body
            assert isinstance(body, ast.Call) and isinstance(body.func, ast.Attribute), ast.dump(body)
            handed.add(body.func.attr)
    assert handed == {'_adopt_legacy_holding_on_worker', '_operator_close_on_worker',
                      '_resolve_execution_intent_on_worker'}, handed
    entry_points = handed | {'_process_signal', '_reconcile_once', '_process_bar', 'manage_positions',
                             '_claim_overflow_exits', '_retry_emergency_exits'}
    assert [name for name in sorted(entry_points) if not asks(name)] == []


@pytest.mark.parametrize('act', ['adopt', 'resolve-intent'])
def test_the_operator_acts_on_a_frozen_executor_are_refused_with_the_reason(stack, act):
    s = stack('8')
    s.buy()
    s.manage()
    (stop,) = s.executor.intents.all(kind='PROTECTIVE', active=True)
    s.start(LIVE)
    with pytest.raises(ExecutorAccountMismatch) as refused:
        if act == 'adopt':
            s.executor.adopt_legacy_holding(ALPHA, WDS.conId)
        else:
            s.executor.resolve_execution_intent(stop['intent_id'], 'the stop is gone')
    assert PAPER in str(refused.value) and LIVE in str(refused.value)
    assert s.executor.intents.get(stop['intent_id'])['status'] == 'WORKING'
    assert s.wire()[LIVE] == []
