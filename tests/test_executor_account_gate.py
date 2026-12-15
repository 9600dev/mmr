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

from stale_state_support import AMD, LIVE, PAPER, WDS, signal
from test_executor_account_exits import (
    ALPHA, BUY_LOT, EMERGENCY_LOT, LOT, SELL_LOT, STOP_LOT, Stack, _holdings_store_down, _journal_down,
    journal_names, stale_intent_of, trader_moves_to)
from test_intent_support import age_opening_fills
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy.auto_executor import AutoExecutor, BarWork, ExecutorAccountMismatch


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


# ====================================================================================
# After the review of 2026-12-15
# ====================================================================================

def _stores(s):
    """Everything in the executor's two stores that a pass can change: the intents, the
    bars counted, the holdings and the decisions."""
    with s.executor.intents.journal.transaction() as conn:
        intents = [tuple(row) for row in conn.execute(
            'SELECT intent_id, strategy, conid, kind, status, payload FROM execution_intents ORDER BY intent_id')]
        bars = [tuple(row) for row in conn.execute(
            'SELECT * FROM execution_bar_progress ORDER BY strategy, conid, entry_bar_ts')]
    database = s.executor.state.db
    holdings = database.execute(
        'SELECT strategy, conid, quantity, status, closed_reason FROM auto_exec_positions ORDER BY 1, 2', fetch='all')
    decisions = database.execute(
        'SELECT strategy, conid, bar_ts, action, decision FROM auto_exec_bar_log ORDER BY 1, 2, 3, 4, 5', fetch='all')
    return intents, bars, holdings, decisions


class Switching:
    """The SDK of a trader that is restarted on the live account in the MIDDLE of a pass:
    the paper account answers until ``when(request)`` is true of a snapshot request, the
    live account that request and everything after it."""

    def __init__(self, stack, when):
        self._stack, self._when, self.moved = stack, when, False

    def _answering(self):
        return self._stack.brokers[LIVE if self.moved else PAPER]

    def __getattr__(self, name):
        return getattr(self._answering(), name)

    def execution_snapshot(self, **request):
        if not self.moved and self._when(request):
            self.moved = True
        return self._answering().execution_snapshot(**request)


# -- rules 7a and 7b over BOTH stores -------------------------------------------------

def test_unmarked_stores_the_journal_gives_to_two_accounts_are_not_bound_and_the_holding_is_exited(stack, caplog):
    """The first start after the upgrade. The trader journaled the holding's opening under
    the paper account and a stale unfinished intent of another strategy under the live
    one. Read store by store that was a MISMATCH on the holding's own account, with a
    different marker written into each store: frozen on paper, frozen on live, frozen on
    paper again, and `resolve-intent` of the stale intent refused - no release. The records
    name two accounts: nothing is bound, it is said once, and the executor acts as it did."""
    s = stack('0')
    s.buy()
    journal_names(s, PAPER)
    stale = stale_intent_of(s, LIVE)
    s.forget_markers()
    with caplog.at_level(logging.WARNING):
        s.start(PAPER)
        # decided at the first pass, on the records as the upgrade found them (no close exists yet)
        assert s.executor.status_metrics()['account']['state'] == 'unbound'
        assert s.executor._account_frozen() is None
        assert [row['strategy_name'] for row in s.executor.managed_positions()] == [ALPHA]
        said = [r.getMessage() for r in caplog.records if 'carry no account marker' in r.getMessage()]
        assert len(said) == 1 and stale['intent_id'] in said[0] and f'{ALPHA}/{WDS.conId} 140' in said[0]
        s.sell()
        s.manage()
    assert s.wire() == {PAPER: [BUY_LOT, SELL_LOT], LIVE: []}
    assert _markers(s) == (None, None), 'no marker: two markers naming two accounts have no release'
    assert s.executor.status_metrics()['account']['state'] == 'unbound'
    assert s.executor._account_frozen() is None
    assert len([r for r in caplog.records if 'carry no account marker' in r.getMessage()]) == 1, 'once per start'
    # ... and the stale intent can be resolved by the operator, as before
    s.executor.resolve_execution_intent(stale['intent_id'], 'an entry of the other era; nothing is working')
    assert s.executor.intents.get(stale['intent_id'])['status'] == 'RESOLVED'


def test_unmarked_stores_with_a_stop_working_are_given_no_marker_either_and_the_stop_is_placed(stack):
    s = stack('0')
    s.buy()
    journal_names(s, PAPER)
    stale_intent_of(s, LIVE)
    s.forget_markers()
    s.start(PAPER, protective_pct='8')
    assert s.wire() == {PAPER: [BUY_LOT, STOP_LOT], LIVE: []}
    assert [row['strategy_name'] for row in s.executor.managed_positions()] == [ALPHA]
    assert _markers(s) == (None, None)


def test_a_holding_with_no_record_is_not_frozen_by_a_stale_intent_the_journal_gives_to_another_account(stack):
    s = stack('0')
    s.buy()
    stale_intent_of(s, LIVE)
    s.forget_markers()
    s.start(PAPER)
    assert s.executor.status_metrics()['account']['state'] == 'unbound', 'at the first pass'
    s.sell()
    assert s.wire() == {PAPER: [BUY_LOT, SELL_LOT], LIVE: []}
    assert _markers(s) == (None, None) and s.executor.status_metrics()['account']['state'] == 'unbound'


def test_an_opening_record_with_no_account_in_it_is_no_record(stack):
    """Damaged or hand-edited data. It was read as 'exactly one other account': a mismatch
    that could write no marker, said 'written under account another account', and stood
    after a restart on the same account."""
    s = stack('0')
    s.buy()
    journal_names(s, '')
    s.forget_markers()
    s.start(PAPER)
    assert s.executor.status_metrics()['account']['state'] == 'unbound', 'at the first pass'
    s.sell()
    assert s.wire() == {PAPER: [BUY_LOT, SELL_LOT], LIVE: []}
    assert _markers(s) == (None, None) and s.executor.status_metrics()['account']['state'] == 'unbound'


def test_a_mismatch_writes_no_marker_that_would_leave_the_stores_naming_two_accounts(stack):
    """The holdings database is marked paper (and holds the lot); the sidecar lost its
    marker and its one unfinished intent is the live account's by the trader's journal.
    That is a mismatch on paper as the stores stand - but the sidecar is NOT marked 'live'
    from it: two markers naming two accounts are frozen on both for good."""
    s = stack('0')
    s.buy()
    stale_intent_of(s, LIVE)
    with s.executor.intents.journal.transaction() as conn:
        conn.execute('DELETE FROM executor_account')
    s.start(PAPER)
    assert s.executor._account_frozen()['marker'] == LIVE
    assert _markers(s) == (PAPER, None)


# -- rule 6: the mismatch ends when the trader states the holdings' account again -------

@pytest.mark.parametrize('down', ['the intent journal is locked', 'the holdings database cannot be read'])
def test_back_on_the_holdings_account_the_mismatch_ends_although_a_store_cannot_be_read(stack, monkeypatch, down):
    """Frozen while the trader was on live. It states paper again while a marker cannot be
    read: the latch ended only on a verdict, an unreadable marker gives none, and the SELL
    was refused and dropped where the tree before sent it through the journal-independent
    path. Nothing is written while frozen, so the account the holdings were found to
    belong to still stands."""
    monkeypatch.setattr(AutoExecutor, 'ACCOUNT_RECHECK_SECONDS', 0.0)
    s = stack('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    trader_moves_to(s, LIVE)
    s.manage()
    assert s.executor._account_frozen()['owners'] == [PAPER]
    trader_moves_to(s, PAPER)
    (_journal_down if down.startswith('the intent') else _holdings_store_down)(s)
    s.sell()
    assert s.executor._account_frozen() is None
    assert s.wire() == {PAPER: [BUY_LOT, EMERGENCY_LOT], LIVE: []}
    assert s.executor.status_metrics()['account']['state'] == 'unread', 'compared again when the store reads'


def test_a_mismatch_over_two_accounts_does_not_end_on_a_store_that_cannot_be_read(stack, monkeypatch):
    """The other side of the rule above: the outstanding state was found to belong to TWO
    accounts (each store marked with one). Stating one of them again with a store
    unreadable proves nothing about the other's - the executor stays as it was."""
    monkeypatch.setattr(AutoExecutor, 'ACCOUNT_RECHECK_SECONDS', 0.0)
    s = stack('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    stale_intent_of(s, LIVE)
    s.executor.account_record.bind_account(LIVE, 'a restored copy')
    trader_moves_to(s, LIVE)
    s.manage()
    assert s.executor._account_frozen()['owners'] == [PAPER, LIVE]
    trader_moves_to(s, PAPER)
    _journal_down(s)
    s.sell()
    assert s.executor._account_frozen() is not None
    assert s.wire() == {PAPER: [BUY_LOT], LIVE: []}


def test_when_the_mismatch_ends_the_executor_reads_and_reconciles_afresh(stack, monkeypatch):
    monkeypatch.setattr(AutoExecutor, 'ACCOUNT_RECHECK_SECONDS', 0.0)
    s = stack('0')
    s.buy()
    trader_moves_to(s, LIVE)
    s.manage()
    assert s.executor._account_frozen() is not None
    s.executor._snapshot_cache = {('', ()): {'account': LIVE}}     # anything read before
    s.executor._reconciled = True
    trader_moves_to(s, PAPER)
    assert s.executor._account_refusal() is None
    assert s.executor._snapshot_cache is None and s.executor._reconciled is False


# -- a switch found INSIDE a pass is raised, by every reader, and is no storage failure ---

def _partly_filled_entry(stack_factory):
    """A lot whose opening order is still working for its remainder: a close cancels that
    order first - asking the trader about it alone - inside ``_advance_close``'s own try."""
    s = stack_factory('0', manual={LIVE: {WDS.conId: 500.0}})
    s.broker.fill_next = 100.0
    s.buy()
    s.broker.fill_next = None
    (opening,) = s.executor.intents.all(kind='OPEN', active=True)
    (order_id,) = opening['payload']['order_ids']
    return s, order_id


def test_a_switch_first_seen_inside_a_close_is_raised_and_files_no_emergency_exit(stack, monkeypatch):
    """The head of the pass and everything before the close read the paper account; the
    close's own question about the entry order is answered by live. ``_advance_close``
    files every exception as a storage failure - "local durability is degraded" - and
    hands the exit to the journal-independent endpoint. Not this one: back on paper the
    close is the durable one."""
    monkeypatch.setattr(AutoExecutor, 'ACCOUNT_RECHECK_SECONDS', 0.0)
    s, order_id = _partly_filled_entry(stack)
    s.executor._sdk = moving = Switching(s, lambda request: request == dict(order_ids=[order_id]))
    with pytest.raises(ExecutorAccountMismatch):
        s.sell()
    assert moving.moved, 'the switch was first seen by the close'
    assert s.executor._emergency_exits == {}
    assert s.wire() == {PAPER: [BUY_LOT], LIVE: []}
    trader_moves_to(s, PAPER)
    s.manage()
    assert s.wire() == {PAPER: [BUY_LOT, ('cancel', order_id, 'known'), ('order', 'SELL', WDS.conId, 100.0)],
                        LIVE: []}, 'the durable close, not emergency_close_position'


def test_a_switch_first_seen_inside_an_overflow_exit_is_raised_and_files_no_emergency_exit(stack, monkeypatch):
    monkeypatch.setattr(AutoExecutor, 'ACCOUNT_RECHECK_SECONDS', 0.0)
    s, order_id = _partly_filled_entry(stack)
    key = (ALPHA, WDS.conId)
    s.executor._exit_overflow[key] = signal(ALPHA, WDS.conId, Action.SELL, s.clock.next_bar())
    s.executor._sdk = moving = Switching(s, lambda request: request == dict(order_ids=[order_id]))
    with pytest.raises(ExecutorAccountMismatch):
        s.executor._snapshot_cache = None
        s.executor._claim_overflow_exits()
    assert moving.moved
    assert s.executor._emergency_exits == {}
    assert key in s.executor._exit_overflow, 'the SELL is still waiting'
    assert s.wire() == {PAPER: [BUY_LOT], LIVE: []}
    trader_moves_to(s, PAPER)
    s.manage()
    s.manage()
    assert s.wire() == {PAPER: [BUY_LOT, ('cancel', order_id, 'known'), ('order', 'SELL', WDS.conId, 100.0)],
                        LIVE: []}


def test_reconcile_intent_raises_the_switch_it_finds_and_changes_nothing(stack):
    s = stack('8', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    s.manage()
    (stop,) = s.executor.intents.all(kind='PROTECTIVE', active=True)
    before = _stores(s)
    trader_moves_to(s, LIVE)
    s.executor._snapshot_cache = None
    with pytest.raises(ExecutorAccountMismatch):
        s.executor._reconcile_intent(stop)
    assert _stores(s) == before
    assert s.wire() == {PAPER: [BUY_LOT, STOP_LOT], LIVE: []}


def test_reconcile_once_raises_the_switch_its_position_read_finds_and_retires_nothing(stack):
    """The trader does not answer until the reconcile's own position read, and is on live
    then - an account that does not hold the instrument. Nothing is retired."""
    s = stack('0')
    s.buy()
    live, answers = s.brokers[LIVE], []

    class Late:
        def __getattr__(self, name):
            return getattr(live, name)

        def execution_snapshot(self, **request):
            if not answers:
                raise ConnectionError('the trader does not answer')
            return live.execution_snapshot(**request)

    position_read = s.executor._position_snapshot

    def from_here_the_trader_answers():
        answers.append(True)
        return position_read()

    s.executor._position_snapshot = from_here_the_trader_answers
    s.executor._sdk = Late()
    s.executor._snapshot_cache, s.executor._reconciled = None, False
    age_opening_fills(s.executor)
    before = _stores(s)
    with pytest.raises(ExecutorAccountMismatch):
        s.executor._reconcile_once()
    assert answers and _stores(s) == before
    assert s.executor.state.open_position(ALPHA, WDS.conId)['quantity'] == LOT


def test_the_question_a_cancel_asks_first_compares_the_account(stack):
    """``_cancel_order`` asks whether the order has ended and sends the cancel right after.
    That read went to the SDK directly: the answer of an account that does not know the
    order is 'not ended', and the cancel for the paper account's stop id went to live."""
    s = stack('8', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    s.manage()
    (order_id,) = s.broker.active_stops
    trader_moves_to(s, LIVE)
    with pytest.raises(ExecutorAccountMismatch):
        s.executor._cancel_order(order_id)
    assert s.wire() == {PAPER: [BUY_LOT, STOP_LOT], LIVE: []}


def test_the_proof_an_emergency_retry_asks_for_compares_the_account(stack):
    """An emergency SELL that was attempted and not answered is retried only on the
    trader's proof that nothing was sent. That question went to the SDK directly."""
    s = stack('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()

    def unanswered(**kwargs):
        raise ConnectionError('the trader does not answer')

    s.broker.emergency_close_position = unanswered
    s.executor._remember_emergency_exit(ALPHA, WDS.conId, s.clock.next_bar(), 'SELL signal (local state unavailable)')
    s.executor._snapshot_cache = None
    s.executor._retry_emergency_exits()
    del s.broker.emergency_close_position
    (emergency,) = s.executor._emergency_exits.values()
    assert emergency['attempted'] and s.wire() == {PAPER: [BUY_LOT], LIVE: []}
    s.executor._sdk = moving = Switching(s, lambda request: request == dict(intent_id=emergency['intent_id']))
    s.executor._snapshot_cache = None
    s.executor._retry_emergency_exits()
    assert moving.moved, 'the proof was asked of the live account'
    assert s.executor._account_frozen() is not None and s.executor._account_frozen()['marker'] == PAPER
    assert s.wire() == {PAPER: [BUY_LOT], LIVE: []}


def test_adopt_reads_the_trader_afresh_before_it_does_anything(stack):
    """An operator act is a pass of its own: its first read is this pass's, not a snapshot
    an earlier pass left behind (taken on the account the trader has since left)."""
    s = stack('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    s.executor._snapshot_cache = None
    assert s.executor._execution_snapshot()['account'] == PAPER      # left in the cache by the last pass
    trader_moves_to(s, LIVE)
    with pytest.raises(ExecutorAccountMismatch):
        s.executor.adopt_legacy_holding(ALPHA, WDS.conId)


# -- frozen: nothing through the SDK, nothing kept, nothing changed in the stores ---------

def test_nothing_is_read_or_sent_through_the_sdk_while_frozen_whatever_path_asks(stack):
    s = stack('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    s.start(LIVE)
    asked = []
    s.brokers[LIVE].positions = lambda *args, **kwargs: asked.append('positions')
    with pytest.raises(ExecutorAccountMismatch):
        s.executor._get_sdk()
    with pytest.raises(ExecutorAccountMismatch):
        s.executor._broker_positions()           # a read that compares nothing by itself
    assert asked == []


def test_a_sell_the_queue_refuses_is_kept_in_no_mailbox_while_frozen(stack):
    s = stack('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    key = (ALPHA, WDS.conId)
    s.executor._queue.admit = lambda work: 'the execution queue is full'
    # one account: the owned exit waits in the overflow mailbox, as it always did
    assert s.executor.submit_signal(signal(ALPHA, WDS.conId, Action.SELL, s.clock.next_bar())) is True
    assert key in s.executor._exit_overflow
    s.executor._exit_overflow.clear()
    trader_moves_to(s, LIVE)
    s.manage()
    assert s.executor._account_frozen() is not None
    assert s.executor.submit_signal(signal(ALPHA, WDS.conId, Action.SELL, s.clock.next_bar())) is False
    assert s.executor._exit_overflow == {} and s.executor._emergency_exits == {}


def test_a_frozen_bar_counts_no_bar_and_begins_no_close(stack):
    """State 7: 'no bar was counted'. A due time exit on the other account leaves no CLOSE
    request behind that the holding's own account would later find."""
    s = stack('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy(max_hold_bars=2)
    entry = s.executor.state.open_position(ALPHA, WDS.conId)['entry_bar_ts']
    s.start(LIVE)
    before = _stores(s)
    first, second = s.clock.next_bar(), s.clock.next_bar()
    s.executor._process_bar(BarWork(ALPHA, WDS.conId, second, 2, entry_bar_ts=entry,
                                    observed_bar_timestamps=[first, second]))
    s.bar(2)
    assert _stores(s) == before
    assert s.wire() == {PAPER: [BUY_LOT], LIVE: []}


def _frozen_over_a_stop_record_alone(stack):
    """Nothing held. The sidecar, marked paper, holds one unfinished stop record that names
    no holding - the kind reconciliation marks UNKNOWN and unresolved WITHOUT asking the
    trader anything. The trader is on live."""
    s = stack('0')
    record = s.executor.intents.create('beta', AMD.conId, 'PROTECTIVE', dict(
        bar_ts='2026-03-03T11:15:00', order_ids=[4242]), status='WORKING')
    s.executor.state.bind_account(PAPER, 'as written')
    s.executor.account_record.bind_account(PAPER, 'as written')
    s.start(LIVE)
    assert s.executor._account_frozen() is not None
    return s, record


def test_a_frozen_reconcile_changes_no_intent(stack):
    s, record = _frozen_over_a_stop_record_alone(stack)
    before = _stores(s)
    s.executor._reconciled = False
    s.executor._reconcile_once()
    assert _stores(s) == before
    assert s.executor.intents.get(record['intent_id'])['status'] == 'WORKING'
    assert s.executor._reconciled is False, 'nothing was reconciled'


def test_a_frozen_operator_close_changes_no_intent(stack):
    s, record = _frozen_over_a_stop_record_alone(stack)
    before = _stores(s)
    with pytest.raises(ExecutorAccountMismatch):
        s.executor.operator_close('beta', AMD.conId, 'requested by the operator')
    assert _stores(s) == before
    assert s.executor.intents.get(record['intent_id'])['status'] == 'WORKING'


def test_a_frozen_claim_of_the_overflow_mailbox_begins_no_close_and_keeps_the_exit(stack):
    s = stack('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    key = (ALPHA, WDS.conId)
    trader_moves_to(s, LIVE)
    s.manage()
    assert s.executor._account_frozen() is not None
    s.executor._exit_overflow[key] = signal(ALPHA, WDS.conId, Action.SELL, s.clock.next_bar())
    before = _stores(s)
    s.executor._claim_overflow_exits()
    assert _stores(s) == before and key in s.executor._exit_overflow
    assert s.executor._emergency_exits == {} and s.wire() == {PAPER: [BUY_LOT], LIVE: []}


def test_a_frozen_emergency_retry_does_nothing_and_says_nothing_about_durability(stack, caplog):
    s = stack('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    s.executor._remember_emergency_exit(ALPHA, WDS.conId, s.clock.next_bar(), 'SELL signal (local state unavailable)')
    trader_moves_to(s, LIVE)
    s.manage()
    assert s.executor._account_frozen() is not None
    pending = dict(s.executor._emergency_exits)
    with caplog.at_level(logging.WARNING):
        caplog.clear()
        s.executor._retry_emergency_exits()
    assert not [r for r in caplog.records if 'emergency reduction' in r.getMessage()]
    assert s.executor._emergency_exits == pending and not next(iter(pending.values()))['attempted']
    assert s.wire() == {PAPER: [BUY_LOT], LIVE: []}


# -- said by the service: runtime_status, the pulse, `mmr verify` -------------------------

def test_runtime_status_and_the_pulse_carry_the_frozen_executor(stack):
    from trader.strategy.strategy_runtime import StrategyRuntime, format_pulse
    s = stack('0')
    s.buy()
    runtime = StrategyRuntime.__new__(StrategyRuntime)
    runtime.streams, runtime._last_dispatched_bar, runtime._oos_bars = {}, {}, {}
    runtime.strategies, runtime.strategy_implementations = {}, []
    runtime._live_bar_buffers = {}
    runtime.auto_executor = s.executor
    status = runtime.runtime_status()
    assert status['executor_account']['state'] == 'bound' and 'executor=' not in format_pulse(status)
    s.start(LIVE)
    runtime.auto_executor = s.executor
    status = runtime.runtime_status()
    assert status['executor_account'] == dict(state='frozen', marker=PAPER, stated=LIVE,
                                              holdings=[f'{ALPHA}/{WDS.conId} 140'])
    assert status['auto_exec_open'] == 0
    assert format_pulse(status).endswith(f' executor=frozen:{PAPER}')


def test_verify_has_a_failing_row_while_the_executor_is_frozen(monkeypatch, tmp_path):
    import socket
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock

    from trader import mmr_cli, sdk
    from trader.container import Container
    from trader.messaging import clientserver

    trader_side = Mock()
    trader_side.connect.return_value = trader_side
    trader_side.get_service_status.return_value = {'ib_connected': True, 'ib_upstream_connected': True}
    trader_side.ping_ib.return_value = {'ok': True, 'ib_server_time': 'test time'}
    trader_side.market_hours.return_value = []
    monkeypatch.setattr(sdk, 'MMR', Mock(return_value=trader_side))
    monkeypatch.setattr(Container, 'instance', staticmethod(lambda: SimpleNamespace(config=lambda: {})))
    monkeypatch.setattr(mmr_cli, '_strategy_config_path', lambda: tmp_path / 'absent.yaml')
    monkeypatch.setattr(socket, 'create_connection', Mock(side_effect=ConnectionRefusedError('test only')))

    def rows(runtime_status):
        strategy_side = SimpleNamespace(
            connect=AsyncMock(), rpc=lambda **kwargs: SimpleNamespace(runtime_status=lambda: runtime_status))
        monkeypatch.setattr(clientserver, 'RPCClient', lambda **kwargs: strategy_side)
        return {row['check']: row for row in mmr_cli._collect_stack_checks()}

    assert 'executor_account' not in rows({})
    assert 'executor_account' not in rows(dict(executor_account=dict(
        state='bound', marker='DUM000001', stated='DUM000001', holdings=[])))
    row = rows(dict(executor_account=dict(
        state='frozen', marker='DUM000001', stated='U11111111', holdings=['alpha/1111 140'])))['executor_account']
    assert row['status'] == 'FAIL'
    assert 'DUM000001' in row['detail'] and 'U11111111' in row['detail'] and 'alpha/1111 140' in row['detail']
