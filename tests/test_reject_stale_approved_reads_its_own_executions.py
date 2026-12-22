"""``mmr reject N`` retires a stale APPROVED proposal that never became an order.

The trader's snapshot for an intent with no order on record lists EVERY
execution in its journal, whoever it belongs to (docs/STRATEGY_EXECUTION_CONTRACT.md:
"Without IDs it includes every receipt in the journal"). ``MMR.reject`` read a
list that was not empty as "this proposal was submitted", so once anything at
all had filled the command refused every claim it exists for, and told the
operator of an order that was never sent.

The real ``Trader.execution_snapshot`` over the real order journal and tracker,
the real ``MMR.reject`` over the real proposal store. Nothing here is on the way
to an order: ``reject`` reads, and writes one proposal row.
"""
import asyncio
import datetime as dt
import json
import os
import sqlite3
from types import SimpleNamespace

import pytest

from review.test_review_order_contract import _coordinated_trader
from trader.data.proposal_store import ProposalStore
from trader.sdk import MMR
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trader.trading.proposal import TradeProposal


class _Stack:
    def __init__(self, tmp_path):
        self.trader = _coordinated_trader(tmp_path)
        self.journal = self.trader.server_order_journal()
        self.store = ProposalStore(str(tmp_path / 'proposals.duckdb'))
        self.mmr = object.__new__(MMR)
        self.mmr._proposal_store = lambda: self.store
        self.mmr.execution_snapshot = lambda intent_id='', **_: asyncio.run(
            self.trader.execution_snapshot(intent_id=intent_id))
        self.mmr._client = SimpleNamespace(rpc=lambda **_: SimpleNamespace(get_trades=lambda: {}))

    def executed(self, order_id, exec_id='another-proposals-fill'):
        """The broker reported an execution of ``order_id`` some time ago; the tracker reads it back."""
        db = sqlite3.connect(os.path.realpath(self.trader.duckdb_path) + '.execution.sqlite3')
        db.execute('INSERT INTO broker_execution_receipts VALUES (?, ?)', (f'X:{exec_id}', json.dumps({
            'execId': exec_id, 'orderId': order_id, 'shares': 5, 'cumQty': 5, 'price': 9.0,
            'account': self.trader.ib_account, 'permId': 900 + order_id, 'time': None})))
        db.commit()
        db.close()
        self.trader.order_tracker.close()
        self.trader.order_tracker = OrderLifecycleTracker(
            SimpleNamespace(duckdb_path=self.trader.duckdb_path, append=lambda event: None))
        self.trader.order_tracker._replay_required = False

    def approved(self):
        number = self.store.add(TradeProposal(symbol='ABCD', action='BUY', quantity=5.0))
        assert self.store.try_transition(number, 'PENDING', 'APPROVED')
        self.store.db.execute('UPDATE trade_proposals SET updated_at = ? WHERE id = ?',
                              [dt.datetime.now() - dt.timedelta(days=100), number], fetch='none')
        return number

    def close(self):
        self.trader.order_tracker.close()


@pytest.fixture
def stack(tmp_path, monkeypatch):
    monkeypatch.setattr(MMR, '_rpc', property(lambda self: self._client))
    stack = _Stack(tmp_path)
    yield stack
    stack.close()


def test_another_proposals_execution_is_not_evidence_about_this_one(stack):
    stack.executed(order_id=555)
    number = stack.approved()
    snapshot = stack.mmr.execution_snapshot(intent_id=f'proposal:{number}')
    assert snapshot['orders'] == [] and len(snapshot['executions']) == 1, 'premise: the list is not this intent\'s'

    assert stack.mmr.reject(number) is True
    row = stack.store.get(number)
    assert row.status == 'FAILED' and 'no broker evidence' in row.rejection_reason


def test_a_claim_the_trader_refused_with_no_order_is_retired_beside_other_executions(stack):
    """The reply of a refusal was lost: the trader's claim ended REJECTED and no order was reserved."""
    stack.executed(order_id=555)
    number = stack.approved()
    assert stack.journal.claim(f'proposal:{number}', 'fingerprint', stack.trader.ib_account) is True
    stack.journal.finish(f'proposal:{number}', 'REJECTED', 'refused')
    assert stack.mmr.reject(number) is True
    assert stack.store.get(number).status == 'FAILED'


def test_an_execution_of_an_order_reserved_for_this_proposal_refuses(stack):
    """The trader reserved order 41 for it and the tracker holds no row of that
    order; the execution of order 41 is this proposal's."""
    stack.executed(order_id=41, exec_id='this-proposals-fill')
    number = stack.approved()
    intent = f'proposal:{number}'
    assert stack.journal.claim(intent, 'fingerprint', stack.trader.ib_account) is True
    stack.journal.reserve_order(intent, 41, 7)
    assert stack.mmr.execution_snapshot(intent_id=intent)['orders'] == [], 'premise: no order row'
    with pytest.raises(ValueError, match='broker evidence'):
        stack.mmr.reject(number)
    assert stack.store.get(number).status == 'APPROVED'


def test_a_journal_that_did_not_answer_leaves_the_claim_in_place(stack, monkeypatch):
    """What the trader holds under the intent is not known then: no answer is not "no order"."""
    stack.executed(order_id=555)
    number = stack.approved()

    def unreadable():
        raise sqlite3.OperationalError('database is locked')

    monkeypatch.setattr(stack.trader, 'server_order_journal', unreadable)
    with pytest.raises(ValueError, match='cannot verify'):
        stack.mmr.reject(number)
    assert stack.store.get(number).status == 'APPROVED'
