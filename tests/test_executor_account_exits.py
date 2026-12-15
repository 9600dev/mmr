"""What "the executor's holdings belong to one account" changes for an EXIT (owner decision 2, BUG-63).

The executor now records the account its holdings and intents were written
under, compares it with the account the trader states at the head of every
pass, and does not act while they differ over something outstanding. That
gate sits in front of every exit the executor makes, and the system's first
rule is that an exit is never refusable. So this file sends the executor's
exits through a real ``AutoExecutor`` on a real DuckDB and SQLite sidecar
(``stale_state_support``: the brokers of the two accounts are fakes that
record everything they are asked to do), writes out what each account's
broker received, and compares it with the tree before the change.

``WIRE_BEFORE`` is what the two brokers received when this file's scenarios
were run in a tree of the commit before the change (22fbdbb6); ``WIRE`` is
what they receive now.

ON ONE ACCOUNT nothing differs, in any scenario: a plain close, a SELL after
a partial fill, an exit beside a working stop, a time exit by bars and one by
the clock, a stop's placement and its repair after it was cancelled, a
retirement after an external close, an operator's close through the executor,
an emergency close with the intent journal down, the same with either store
down before the process has compared anything, a SELL in a pass in which the
trader cannot be asked (remembered, and sent when it answers), a restart in
the middle, and
stores that carry no marker (the first start after the upgrade) - also when
the trader's own journal gives a stale unfinished intent of another strategy
to the OTHER account, has no record of the holding, or holds a record with no
account in it: such stores are nobody's to bind, and the holding's stop and
exit go out as they did. That is the
control: a frozen executor that does nothing fails every row of it.

ON TWO ACCOUNTS (the holding written under the first, the trader on the
second) seven scenarios differ, each as the owner's answer says - "on a mismatch
the executor does not start (no opens, strategy exits, stops, retirement),
leaves working orders alone, says whose holdings they are; `mmr close` stays":

* the strategy's SELL sold the second account's shares; now nothing is sent
  ("no ... strategy exits");
* its time exit likewise ("no ... strategy exits");
* a holding with no recorded stop was given a GTC stop in the second account,
  priced from the first account's entry; now none ("no ... stops");
* a holding with a recorded stop had a cancel for the first account's order
  id sent to the second; now none ("leaves working orders alone");
* in an account that does not hold the instrument the holding was retired and
  lost its owner, so that back on its own account the strategy's SELL sent
  nothing; now it is kept and the SELL sells the lot ("no ... retirement");
* an operator's close THROUGH THE EXECUTOR sold the second account's shares
  under the strategy's name; now the executor refuses it and lists no
  holdings, so `mmr close` closes the pinned account's own position directly
  through the trader ("`mmr close` stays");
* a SELL waiting in the overflow mailbox while the trader visits the second
  account was claimed there and sold that account's shares; now it waits, and
  is sent on the holding's own account when the trader is back ("no ...
  strategy exits").

Three two-account scenarios do not differ. Flatten on the first account, start
on the second and open there: a cancelled-stop record is not "outstanding",
or the ordinary way of changing the mode would freeze the executor for good.
And the trader back on the holding's own account while the intent journal, or
the holdings database, cannot be read: the SELL goes out through the
journal-independent path as it did - the executor is not kept frozen by a
store it cannot read.

Not in this file: the reduction half of a position-crossing order and every
other order an operator sends through the trader. The trader's order path is
not edited by this unit, and the executor is long-only and never crosses.
"""
import datetime as dt
import shutil
import sqlite3
import tempfile
from pathlib import Path

import pytest

from review.test_review_strategy_contract import FakeResult
from stale_state_support import (
    AMD, LIVE, PAPER, WDS, AccountBroker, Clock, executor_environment, signal, start_executor, stop_executor)
from test_intent_support import age_opening_fills, inline_worker
from trader.data.duckdb_store import DuckDBConnection
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutionError, AutoExecutor, BarWork

ALPHA = 'alpha'
LOT = 140.0


class Wire(AccountBroker):
    """An account's broker that also has the journal-independent reduce-only endpoint."""

    def emergency_close_position(self, con_id, quantity, strategy_name, client_intent_id):
        own_before = self.own(strategy_name, int(con_id))
        held = self.broker.get(int(con_id), 0.0)
        order_id = next(self._order_ids)
        self.broker[int(con_id)] = held - quantity
        self.accepted.append(dict(
            orderId=order_id, orderRef=strategy_name, conId=int(con_id), status='Filled', action='SELL',
            orderType='MKT', totalQuantity=quantity, filled=quantity, avgFillPrice=self.prices[int(con_id)],
            clientIntentId=client_intent_id))
        self.sent.append(dict(kind='emergency', action='SELL', conid=int(con_id), strategy=strategy_name,
                              quantity=quantity, order_id=order_id, held_before=held, own_before=own_before))
        self.executions.append(dict(strategy=strategy_name, conid=int(con_id), action='SELL',
                                    quantity=quantity, order_id=order_id, intent_id=client_intent_id))
        return FakeResult(ok=True, obj=[order_id])


class Stack:
    """One trading database, two accounts, and the stack started on either."""

    def __init__(self, protective_pct='0', manual=None):
        self.directory = Path(tempfile.mkdtemp(prefix='mmr-account-exits-'))
        self.path = self.directory / 'mmr.duckdb'
        self.patch = pytest.MonkeyPatch()
        self.clock = Clock()
        executor_environment(self.patch, self.clock, protective_pct)
        self.patch.setenv('MMR_AUTO_EXECUTE_LIVE', '1')
        self.brokers = {PAPER: Wire(PAPER), LIVE: Wire(LIVE, first_proposal_id=400, first_protective_id=7000)}
        for account, holdings in (manual or {}).items():
            for conid, quantity in holdings.items():
                self.brokers[account].manual_trade(conid, quantity)
        self.account = PAPER
        self.refusals: list = []
        self.executor = inline_worker(start_executor(self.path, self.brokers[PAPER], paper_trading=True))

    @property
    def broker(self):
        return self.brokers[self.account]

    def start(self, account, protective_pct=None, manage=True):
        stop_executor(self.executor)
        if protective_pct is not None:
            self.patch.setenv('MMR_PROTECTIVE_STOP_PCT', protective_pct)
        self.account = account
        self.executor = inline_worker(start_executor(self.path, self.brokers[account],
                                                     paper_trading=account == PAPER))
        age_opening_fills(self.executor)
        if manage:
            self.executor.manage_positions()

    def buy(self, conid=WDS.conId, **kwargs):
        kwargs.setdefault('quantity', LOT)
        self.executor._process_signal(signal(ALPHA, conid, Action.BUY, self.clock.next_bar(), **kwargs))

    def sell(self, conid=WDS.conId):
        self.executor._process_signal(signal(ALPHA, conid, Action.SELL, self.clock.next_bar()))

    def manage(self):
        self.executor.manage_positions()

    def bar(self, bars_held, conid=WDS.conId):
        self.executor._process_bar(BarWork(ALPHA, conid, self.clock.next_bar(), bars_held))

    def operator_close(self, conid=WDS.conId):
        try:
            self.executor.operator_close(ALPHA, conid, 'requested by the operator')
        except AutoExecutionError as refusal:
            self.refusals.append(str(refusal))

    def forget_markers(self):
        """Stores as they were before markers existed (a tree without the tables has nothing to forget)."""
        try:
            self.executor.state.db.execute('DELETE FROM auto_exec_account')
        except Exception:
            pass
        try:
            with self.executor.intents.journal.transaction() as conn:
                conn.execute('DELETE FROM executor_account')
        except Exception:
            pass

    def wire(self):
        return {account: [
            ('cancel', sent['order_id'], 'known' if sent['known'] else 'not an order of this account')
            if sent['kind'] == 'cancel' else (sent['kind'], sent['action'], sent['conid'], sent['quantity'])
            for sent in broker.sent] for account, broker in self.brokers.items()}

    def close(self):
        stop_executor(self.executor)
        self.patch.undo()
        DuckDBConnection._instances.clear()
        shutil.rmtree(self.directory, ignore_errors=True)


# -- one account ----------------------------------------------------------------

def plain_close(new):
    s = new('0')
    s.buy()
    s.sell()


def sell_after_a_partial_fill(new):
    s = new('0')
    s.broker.fill_next = 100.0
    s.buy()
    s.broker.fill_next = None
    s.sell()
    s.manage()


def exit_beside_a_working_stop(new):
    s = new('8')
    s.buy()
    s.manage()
    s.sell()


def time_exit_by_bars(new):
    s = new('0')
    s.buy(max_hold_bars=2)
    s.bar(1)
    s.bar(2)


def time_exit_by_the_clock(new):
    s = new('0')
    s.buy(close_by_time=dt.time(0, 1))
    s.bar(1)


def stop_placed_then_repaired_after_it_was_cancelled(new):
    s = new('8')
    s.buy()
    s.manage()
    (order_id, stop), = list(s.broker.active_stops.items())
    del s.broker.active_stops[order_id]
    s.broker.cancelled_stops[order_id] = stop       # cancelled at the broker, by hand
    s.manage()
    s.manage()


def retirement_after_an_external_close(new):
    s = new('0')
    s.buy()
    s.broker.manual_trade(WDS.conId, -LOT)          # sold elsewhere
    age_opening_fills(s.executor)
    s.manage()
    s.sell()


def operator_close_beside_a_stop(new):
    s = new('8')
    s.buy()
    s.manage()
    s.operator_close()


def _journal_down(stack):
    def down(*args, **kwargs):
        raise sqlite3.OperationalError('database is locked')
    stack.patch.setattr(stack.executor.intents.journal, 'transaction', down)


def _holdings_store_down(stack):
    def down(*args, **kwargs):
        raise RuntimeError('the trading database cannot be read')
    stack.patch.setattr(stack.executor.state.db, 'execute', down)
    stack.patch.setattr(stack.executor.state.db, 'execute_atomic', down)


def emergency_close_with_the_journal_down(new):
    s = new('0')
    s.buy()
    _journal_down(s)
    s.sell()


def journal_down_before_anything_was_compared(new):
    s = new('0')
    s.buy()
    s.start(PAPER, manage=False)                    # a new process: no snapshot read yet
    _journal_down(s)
    s.sell()


def holdings_store_down_before_anything_was_compared(new):
    s = new('0')
    s.buy()
    s.start(PAPER, manage=False)
    _holdings_store_down(s)
    s.sell()


def trader_cannot_be_asked_for_a_pass_then_answers(new):
    s = new('0')
    s.buy()

    def silent(**kwargs):
        raise ConnectionError('the trader does not answer')

    s.broker.execution_snapshot = silent
    try:
        s.sell()
    except Exception as failed:                     # what the pass says is the tree's own business
        s.refusals.append(f'{type(failed).__name__}: {failed}')
    del s.broker.execution_snapshot
    s.manage()
    s.sell()
    s.manage()


def restart_then_exit_beside_the_stop(new):
    s = new('8')
    s.buy()
    s.manage()
    s.start(PAPER)
    s.sell()


def stores_without_a_marker_exit_and_stop(new):
    s = new('8')
    s.buy()
    s.manage()
    s.forget_markers()
    s.start(PAPER)
    s.bar(1)
    s.sell()


def journal_names(stack, account, intent_ids=None):
    """The trader's own order journal, in the same sidecar, names ``account`` for these
    intent ids - by default the intents whose fills opened the OPEN holdings - as
    trading_runtime journals every order it sends."""
    from trader.data.server_order_journal import ServerOrderJournal
    if intent_ids is None:
        rows = stack.executor.state.db.execute(
            "SELECT DISTINCT e.intent_id FROM auto_exec_cost_events e JOIN auto_exec_positions p "
            "ON p.ownership_epoch = e.ownership_epoch WHERE p.status='OPEN' AND e.attributed_delta > 0",
            fetch='all')
        intent_ids = [row[0] for row in rows]
    assert intent_ids
    journal = ServerOrderJournal(str(stack.path))
    for intent_id in intent_ids:
        journal.claim(intent_id, 'fingerprint', account)
    journal.journal.close()
    return list(intent_ids)


def stale_intent_of(stack, account):
    """An unfinished intent of ANOTHER strategy and instrument that the trader journaled
    under ``account``: an entry whose outcome was never learned."""
    stale = stack.executor.intents.create('beta', AMD.conId, 'OPEN', dict(
        bar_ts='2026-03-03T11:15:00', quantity=25.0, proposal_id=6120), status='UNKNOWN')
    journal_names(stack, account, [stale['intent_id']])
    return stale


def unmarked_stores_and_a_stale_intent_of_the_other_account(new):
    s = new('0')
    s.buy()
    journal_names(s, PAPER)                         # the holding was opened under this account
    stale_intent_of(s, LIVE)
    s.forget_markers()
    s.start(PAPER)
    s.sell()
    s.manage()


def unmarked_stores_a_stale_intent_of_the_other_account_stop_then_exit(new):
    s = new('0')
    s.buy()
    journal_names(s, PAPER)
    stale_intent_of(s, LIVE)
    s.forget_markers()
    s.start(PAPER, protective_pct='8')              # stops are on: the holding is given its stop
    s.bar(1)
    s.sell()


def unmarked_stores_no_record_of_the_holding_and_a_stale_intent_of_the_other_account(new):
    s = new('0')
    s.buy()
    stale_intent_of(s, LIVE)
    s.forget_markers()
    s.start(PAPER)
    s.sell()
    s.manage()


def unmarked_stores_and_an_opening_record_with_no_account(new):
    s = new('0')
    s.buy()
    journal_names(s, '')                            # damaged data: no trader build writes it
    s.forget_markers()
    s.start(PAPER)
    s.sell()
    s.manage()


# -- two accounts -----------------------------------------------------------------

def trader_moves_to(stack, account):
    """trader_service is restarted on another account under a RUNNING strategy_service: the
    executor, its stores and its SDK object stay; what the SDK reaches is another account."""
    stack.account = account
    stack.executor._sdk = stack.brokers[account]


def _no_wait_between_questions(stack):
    """A frozen executor asks the trader again at most every 30 s; a scenario does not wait.
    (The tree before the change has no such figure.)"""
    stack.patch.setattr(AutoExecutor, 'ACCOUNT_RECHECK_SECONDS', 0.0, raising=False)


def back_on_its_own_account_with_the_journal_down(new):
    s = new('0', manual={LIVE: {WDS.conId: 500.0}})
    _no_wait_between_questions(s)
    s.buy()
    trader_moves_to(s, LIVE)
    s.manage()
    trader_moves_to(s, PAPER)
    _journal_down(s)
    s.sell()


def back_on_its_own_account_with_the_holdings_store_down(new):
    s = new('0', manual={LIVE: {WDS.conId: 500.0}})
    _no_wait_between_questions(s)
    s.buy()
    trader_moves_to(s, LIVE)
    s.manage()
    trader_moves_to(s, PAPER)
    _holdings_store_down(s)
    s.sell()


def exit_waiting_in_the_mailbox_through_a_visit(new):
    s = new('0', manual={LIVE: {WDS.conId: 500.0}})
    _no_wait_between_questions(s)
    s.buy()
    s.manage()
    # the queue was full when the strategy's SELL arrived: it waits in the overflow mailbox
    s.executor._exit_overflow[(ALPHA, WDS.conId)] = signal(ALPHA, WDS.conId, Action.SELL, s.clock.next_bar())
    trader_moves_to(s, LIVE)
    s.manage()
    trader_moves_to(s, PAPER)
    s.manage()
    s.manage()


def sell_on_the_other_account(new):
    s = new('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    s.start(LIVE)
    s.sell()


def time_exit_on_the_other_account(new):
    s = new('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy(max_hold_bars=2)
    s.start(LIVE)
    s.bar(2)


def stop_for_a_holding_of_the_other_account(new):
    s = new('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    s.start(LIVE, protective_pct='8')
    s.bar(1)


def cancel_of_the_other_accounts_stop(new):
    s = new('8', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    s.manage()
    s.start(LIVE)
    s.sell()


def visit_to_an_account_without_the_instrument_then_the_exit_at_home(new):
    s = new('0')
    s.buy()
    s.start(LIVE)
    s.start(PAPER)
    s.sell()


def operator_close_through_the_executor_on_the_other_account(new):
    s = new('0', manual={LIVE: {WDS.conId: 500.0}})
    s.buy()
    s.start(LIVE)
    s.operator_close()


def flatten_then_open_on_the_other_account(new):
    s = new('8')
    s.buy()
    s.manage()
    s.sell()
    s.manage()
    s.start(LIVE)
    s.buy(conid=AMD.conId, quantity=30.0)
    s.manage()


ONE_ACCOUNT = {
    'plain close': plain_close,
    'SELL after a partial fill': sell_after_a_partial_fill,
    'exit beside a working stop': exit_beside_a_working_stop,
    'time exit by bars': time_exit_by_bars,
    'time exit by the clock': time_exit_by_the_clock,
    'stop placed, then repaired after it was cancelled': stop_placed_then_repaired_after_it_was_cancelled,
    'retirement after an external close': retirement_after_an_external_close,
    'operator close beside a stop': operator_close_beside_a_stop,
    'emergency close with the journal down': emergency_close_with_the_journal_down,
    'journal down before anything was compared': journal_down_before_anything_was_compared,
    'holdings store down before anything was compared': holdings_store_down_before_anything_was_compared,
    'the trader cannot be asked for a pass, then answers': trader_cannot_be_asked_for_a_pass_then_answers,
    'restart, then exit beside the stop': restart_then_exit_beside_the_stop,
    'stores without a marker: stop and exit': stores_without_a_marker_exit_and_stop,
    'stores without a marker, a stale intent of the other account: exit':
        unmarked_stores_and_a_stale_intent_of_the_other_account,
    'stores without a marker, a stale intent of the other account: stop and exit':
        unmarked_stores_a_stale_intent_of_the_other_account_stop_then_exit,
    'stores without a marker, no record of the holding, a stale intent of the other account: exit':
        unmarked_stores_no_record_of_the_holding_and_a_stale_intent_of_the_other_account,
    'stores without a marker, an opening record with no account: exit':
        unmarked_stores_and_an_opening_record_with_no_account,
}
TWO_ACCOUNTS = {
    'strategy SELL on the other account': sell_on_the_other_account,
    'time exit on the other account': time_exit_on_the_other_account,
    'stop for a holding of the other account': stop_for_a_holding_of_the_other_account,
    "cancel of the other account's stop": cancel_of_the_other_accounts_stop,
    'visit to an account without the instrument, then the exit at home':
        visit_to_an_account_without_the_instrument_then_the_exit_at_home,
    'operator close through the executor on the other account':
        operator_close_through_the_executor_on_the_other_account,
    'flatten, then open on the other account': flatten_then_open_on_the_other_account,
    'back on its own account with the journal down': back_on_its_own_account_with_the_journal_down,
    'back on its own account with the holdings store down': back_on_its_own_account_with_the_holdings_store_down,
    'exit waiting in the mailbox through a visit': exit_waiting_in_the_mailbox_through_a_visit,
}
SCENARIOS = {**ONE_ACCOUNT, **TWO_ACCOUNTS}


def observe(name):
    """Run one scenario; what each account's broker was asked to do."""
    stacks = []

    def new(*args, **kwargs):
        stacks.append(Stack(*args, **kwargs))
        return stacks[-1]

    try:
        SCENARIOS[name](new)
        return stacks[-1].wire(), list(stacks[-1].refusals)
    finally:
        for stack in stacks:
            stack.close()


WDS_ID, AMD_ID = WDS.conId, AMD.conId
BUY_LOT = ('order', 'BUY', WDS_ID, 140.0)
SELL_LOT = ('order', 'SELL', WDS_ID, 140.0)
STOP_LOT = ('stop', 'SELL', WDS_ID, 140.0)
EMERGENCY_LOT = ('emergency', 'SELL', WDS_ID, 140.0)
CANCEL_STOP = ('cancel', 900, 'known')                  # the first account's first stop id
BESIDE_A_STOP = [BUY_LOT, STOP_LOT, CANCEL_STOP, SELL_LOT]

# What the brokers received in the tree BEFORE the change (22fbdbb6), scenario by scenario.
WIRE_BEFORE = {
    'plain close': {PAPER: [BUY_LOT, SELL_LOT], LIVE: []},
    'SELL after a partial fill': {
        PAPER: [BUY_LOT, ('cancel', 1000, 'known'), ('order', 'SELL', WDS_ID, 100.0)], LIVE: []},
    'exit beside a working stop': {PAPER: BESIDE_A_STOP, LIVE: []},
    'time exit by bars': {PAPER: [BUY_LOT, SELL_LOT], LIVE: []},
    'time exit by the clock': {PAPER: [BUY_LOT, SELL_LOT], LIVE: []},
    'stop placed, then repaired after it was cancelled': {PAPER: [BUY_LOT, STOP_LOT, STOP_LOT], LIVE: []},
    'retirement after an external close': {PAPER: [BUY_LOT], LIVE: []},
    'operator close beside a stop': {PAPER: BESIDE_A_STOP, LIVE: []},
    'emergency close with the journal down': {PAPER: [BUY_LOT, EMERGENCY_LOT], LIVE: []},
    'journal down before anything was compared': {PAPER: [BUY_LOT, EMERGENCY_LOT], LIVE: []},
    'holdings store down before anything was compared': {PAPER: [BUY_LOT, EMERGENCY_LOT], LIVE: []},
    'the trader cannot be asked for a pass, then answers': {PAPER: [BUY_LOT, EMERGENCY_LOT], LIVE: []},
    'restart, then exit beside the stop': {PAPER: BESIDE_A_STOP, LIVE: []},
    'stores without a marker: stop and exit': {PAPER: BESIDE_A_STOP, LIVE: []},
    'stores without a marker, a stale intent of the other account: exit': {PAPER: [BUY_LOT, SELL_LOT], LIVE: []},
    'stores without a marker, a stale intent of the other account: stop and exit': {PAPER: BESIDE_A_STOP, LIVE: []},
    'stores without a marker, no record of the holding, a stale intent of the other account: exit': {
        PAPER: [BUY_LOT, SELL_LOT], LIVE: []},
    'stores without a marker, an opening record with no account: exit': {PAPER: [BUY_LOT, SELL_LOT], LIVE: []},
    'strategy SELL on the other account': {PAPER: [BUY_LOT], LIVE: [SELL_LOT]},
    'time exit on the other account': {PAPER: [BUY_LOT], LIVE: [SELL_LOT]},
    'stop for a holding of the other account': {PAPER: [BUY_LOT], LIVE: [STOP_LOT]},
    "cancel of the other account's stop": {
        PAPER: [BUY_LOT, STOP_LOT], LIVE: [('cancel', 900, 'not an order of this account')]},
    'visit to an account without the instrument, then the exit at home': {PAPER: [BUY_LOT], LIVE: []},
    'operator close through the executor on the other account': {PAPER: [BUY_LOT], LIVE: [SELL_LOT]},
    'flatten, then open on the other account': {
        PAPER: BESIDE_A_STOP, LIVE: [('order', 'BUY', AMD_ID, 30.0), ('stop', 'SELL', AMD_ID, 30.0)]},
    'back on its own account with the journal down': {PAPER: [BUY_LOT, EMERGENCY_LOT], LIVE: []},
    'back on its own account with the holdings store down': {PAPER: [BUY_LOT, EMERGENCY_LOT], LIVE: []},
    'exit waiting in the mailbox through a visit': {PAPER: [BUY_LOT], LIVE: [SELL_LOT]},
}

# What they receive now: WIRE_BEFORE, except for the seven two-account scenarios the docstring lists.
WIRE = dict(WIRE_BEFORE)
WIRE.update({
    'strategy SELL on the other account': {PAPER: [BUY_LOT], LIVE: []},
    'time exit on the other account': {PAPER: [BUY_LOT], LIVE: []},
    'stop for a holding of the other account': {PAPER: [BUY_LOT], LIVE: []},
    "cancel of the other account's stop": {PAPER: [BUY_LOT, STOP_LOT], LIVE: []},
    'visit to an account without the instrument, then the exit at home': {PAPER: [BUY_LOT, SELL_LOT], LIVE: []},
    'operator close through the executor on the other account': {PAPER: [BUY_LOT], LIVE: []},
    'exit waiting in the mailbox through a visit': {PAPER: [BUY_LOT, SELL_LOT], LIVE: []},
})

DIFFERS = {
    'strategy SELL on the other account': 'no ... strategy exits',
    'time exit on the other account': 'no ... strategy exits',
    'stop for a holding of the other account': 'no ... stops',
    "cancel of the other account's stop": 'leaves working orders alone',
    'visit to an account without the instrument, then the exit at home': 'no ... retirement',
    'operator close through the executor on the other account': '`mmr close` stays',
    'exit waiting in the mailbox through a visit': 'no ... strategy exits',
}
# ... of which these end with the exit sent on the holding's OWN account, where before it was not.
SENT_AT_HOME = {'visit to an account without the instrument, then the exit at home',
                'exit waiting in the mailbox through a visit'}


@pytest.mark.parametrize('name', list(SCENARIOS))
def test_what_reaches_the_brokers(name):
    wire, _refusals = observe(name)
    assert wire == WIRE[name]


def test_on_one_account_no_exit_differs_from_the_tree_before():
    assert set(WIRE) == set(WIRE_BEFORE) == set(SCENARIOS)
    for name in ONE_ACCOUNT:
        assert WIRE[name] == WIRE_BEFORE[name], name
        assert WIRE[name][LIVE] == [], name
    # ... and the control is not empty-handed: every one-account scenario sent an exit or a stop
    # (but the retirement, whose point is that nothing is left to sell).
    for name in set(ONE_ACCOUNT) - {'retirement after an external close'}:
        assert any(row[0] in ('order', 'emergency', 'stop') and row[1] == 'SELL' for row in WIRE[name][PAPER]), name


def test_on_two_accounts_exactly_the_seven_stated_scenarios_differ():
    assert {name for name in SCENARIOS if WIRE[name] != WIRE_BEFORE[name]} == set(DIFFERS)
    assert WIRE['flatten, then open on the other account'] == WIRE_BEFORE['flatten, then open on the other account']
    for name in SENT_AT_HOME:
        assert WIRE[name] == {PAPER: [BUY_LOT, SELL_LOT], LIVE: []}, name
    for name in set(DIFFERS) - SENT_AT_HOME:
        # Nothing at all reaches the account the holding was never in, and nothing more reaches its own.
        assert WIRE[name][LIVE] == [], name
        assert WIRE[name][PAPER] == WIRE_BEFORE[name][PAPER], name
        assert WIRE_BEFORE[name][LIVE] != [], name


@pytest.mark.parametrize('store', ['journal', 'holdings store'])
def test_back_on_its_own_account_a_store_that_cannot_be_read_does_not_keep_the_exit_back(store):
    """States 7 and 9: frozen while the trader visited the other account, and back on the
    holding's own account a marker cannot be read. The SELL goes out through the
    journal-independent path, as in the tree before - it was refused and dropped."""
    name = f'back on its own account with the {store} down'
    assert WIRE[name] == WIRE_BEFORE[name] == {PAPER: [BUY_LOT, EMERGENCY_LOT], LIVE: []}


def test_back_on_its_own_account_the_holding_is_exited_in_full():
    """State 5 and 7: the visit retires nothing, and the SELL at home is for the whole lot."""
    name = 'visit to an account without the instrument, then the exit at home'
    assert WIRE_BEFORE[name] == {PAPER: [BUY_LOT], LIVE: []}, 'before: the strategy could not exit its own position'
    assert WIRE[name] == {PAPER: [BUY_LOT, SELL_LOT], LIVE: []}


def test_the_executors_half_of_an_operator_close_is_refused_and_no_holding_is_listed():
    """`mmr close` stays: it asks the executor which holdings it attributes, is told none, and closes the
    pinned account's own position directly through the trader."""
    stacks = []
    try:
        stacks.append(Stack('0', manual={LIVE: {WDS.conId: 500.0}}))
        s = stacks[0]
        s.buy()
        assert [row['strategy_name'] for row in s.executor.managed_positions()] == [ALPHA]
        s.start(LIVE)
        assert s.executor.managed_positions() == [], 'list_strategy_holdings reads this: nothing to hand over'
        assert s.executor.open_count() == 0 and s.executor.open_entry_bar(ALPHA, WDS.conId) is None
        s.operator_close()
        assert len(s.refusals) == 1 and PAPER in s.refusals[0] and LIVE in s.refusals[0]
        assert s.wire()[LIVE] == []
    finally:
        for stack in stacks:
            stack.close()
