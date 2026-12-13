"""A proposal NUMBER is not an identity.

BUG-82 / gap G83 (X06-D51, X06 extra 2; X06 property 7). An executor intent
records the number of the proposal it created. Numbers come from a DuckDB
sequence in the trading database; the intent lives in the SQLite sidecar. When
the proposal store is OLDER than the intent journal - one snapshot's own skew
(gap G108), a restore, a hand-copied ``mmr.duckdb`` - the number names another
proposal: an operator's, an LLM's, another strategy's. As found, the executor
then acted on that proposal by number:

* a stuck OPEN from an earlier process REJECTS it ("never approved; resolved
  on restart"), or takes its status as proof about its own order (it still
  does);
* a retried CLOSE APPROVED it (``approve(N, resume=True)``) - and the trader's
  own check under ``require_proposal_approval`` compares the order with the
  stored proposal of that NUMBER, so it passed: an unreviewed BUY was placed.

THE PROPERTY: for ALL executor retries and resolutions, the proposal that is
approved, rejected or read as evidence is the one created for that intent
(its ``client_intent_id``). The retried CLOSE is fixed: before approving a
recorded number the executor reads the row, and one that was not created for
its intent is neither approved nor rejected - the close proposes afresh
(the test of the close path through both real services, below, was a strict
xfail until then; tests/test_executor_recorded_proposal_identity.py has the
rest). The stuck OPEN is not: strict xfails for each stored status that is
mishandled today, waiting for the owner's decision 13a.

PASSING TODAY: the one place where identity IS used - the lookup of a stuck
open's proposals by intent id - rejects only that intent's own proposal. With
the filter removed (X06 skeptic mutant D51-a) a single stuck open rejected
every PENDING proposal in the store, and no test noticed.

Real ``AutoExecutor``, real ``ProposalStore``; the open path with the
``AccountBroker`` fake (its proposals ARE rows of the real store, claimed by
its compare-and-swap), the close path with both real services on one database
(``stale_state_support.native_stack``: the real ``MMR.approve`` and the real
server-side proposal check).
"""
from __future__ import annotations

import pytest

from stale_state_support import (
    AMD, WDS, AccountBroker, Clock, executor_environment, native_stack, signal, start_executor,
    stop_executor)
from trader.data.db_backup import backup_database, backup_sqlite_database
from trader.data.proposal_store import ProposalStore
from trader.objects import Action
from trader.trading.proposal import ExecutionSpec, TradeProposal

INVENTORY, JOURNAL = 'mmr.duckdb', 'mmr.duckdb.execution.sqlite3'
BUG_82 = ('decision needed: 13a (BUG-82, the part that is not fixed) - a stuck OPEN rejects, or reads as evidence '
          'about its own order, the proposal that carries the NUMBER its intent recorded, without checking it was '
          'created for that intent. Leaving that proposal alone keeps the OPEN unresolved where today it is '
          'resolved (wrongly), and an unresolved OPEN makes an exit of that instrument wait: the owner\'s question '
          'about an entry with no broker evidence. The retried CLOSE of the same defect is fixed')


class _ProcessDies(BaseException):
    """The strategy_service process stops here (not an Exception: nothing in
    the executor may catch it and tidy up)."""


def _dies(*args, **kwargs):
    raise _ProcessDies()


# ---------------------------------------------------------------------------
# The other proposal that now carries the number.
# ---------------------------------------------------------------------------

def _manual(**metadata):
    return TradeProposal(symbol='AMD', action='BUY', quantity=5.0, source='manual',
                         reasoning='waiting for human review',
                         metadata=dict({'con_id': AMD.conId}, **metadata))


def _foreign_proposal(store, status):
    """Write a proposal that is NOT the executor's and drive it to ``status``
    through the store's own state machine."""
    number = store.add(_manual())
    if status in ('REJECTED', 'EXPIRED'):
        assert store.try_transition(number, 'PENDING', status, rejection_reason='the operator said no')
    elif status in ('APPROVED', 'EXECUTED', 'FAILED'):
        assert store.try_transition(number, 'PENDING', 'APPROVED')
        if status == 'EXECUTED':
            assert store.try_transition(number, 'APPROVED', 'EXECUTED', order_ids=[777])
        elif status == 'FAILED':
            assert store.try_transition(number, 'APPROVED', 'FAILED', rejection_reason='refused by the gate')
    return number


def _row(store, number):
    proposal = store.get(number)
    return (proposal.symbol, proposal.status, proposal.rejection_reason, list(proposal.order_ids),
            proposal.metadata.get('client_intent_id'))


@pytest.fixture
def clock(monkeypatch):
    clock = Clock()
    executor_environment(monkeypatch, clock, protective_pct='8')
    return clock


def _stuck_open_on_an_older_proposal_store(tmp_path, monkeypatch, clock, status):
    """An OPEN whose proposal number was recorded and whose process died
    before the approve reply; then the proposal store is the OLDER copy (taken
    before the proposal was written) beside the newer intent journal, and
    another proposal has received the number. strategy_service restarts."""
    live, pair = tmp_path / 'live', tmp_path / 'pair'
    live.mkdir()
    pair.mkdir()
    broker = AccountBroker()
    executor = start_executor(live / INVENTORY, broker)
    backup_database(str(live / INVENTORY), str(pair / INVENTORY))            # the older proposal store
    approve = broker.approve
    monkeypatch.setattr(broker, 'approve', _dies)
    with pytest.raises(_ProcessDies):
        executor._process_signal(signal('alpha', WDS.conId, Action.BUY, clock.next_bar(), quantity=140.0))
    monkeypatch.setattr(broker, 'approve', approve)
    stuck, = executor.intents.all(kind='OPEN')
    number = stuck['payload']['proposal_id']
    own = ProposalStore(str(live / INVENTORY)).get(number)
    assert own.metadata['client_intent_id'] == stuck['intent_id'] and own.status == 'PENDING'
    backup_sqlite_database(str(live / JOURNAL), str(pair / JOURNAL))         # the newer intent journal
    stop_executor(executor)

    store = ProposalStore(str(pair / INVENTORY))
    assert _foreign_proposal(store, status) == number, 'the rewound sequence hands the number out again'
    before = _row(store, number)
    restarted = start_executor(pair / INVENTORY, broker)
    restarted.manage_positions()
    restarted.manage_positions()
    intent = restarted.intents.get(stuck['intent_id'])
    stop_executor(restarted)
    return store, number, before, intent


@pytest.mark.xfail(strict=True, reason=BUG_82)
@pytest.mark.parametrize('status', ['PENDING', 'REJECTED', 'EXPIRED', 'EXECUTED'])
def test_a_stuck_open_leaves_alone_another_proposal_that_now_carries_its_number(
        tmp_path, monkeypatch, clock, status):
    store, number, before, intent = _stuck_open_on_an_older_proposal_store(tmp_path, monkeypatch, clock, status)
    after = _row(store, number)
    assert after == before, f'the other proposal was changed: {before} -> {after}'
    assert intent['status'] != 'RESOLVED', (
        f'the OPEN was released on the evidence of a proposal that is not its own: '
        f'{intent["payload"].get("never_submitted_proof")}')
    assert not intent['payload'].get('order_ids'), (
        f'the OPEN took another proposal\'s order ids for its own: {intent["payload"].get("order_ids")}')


@pytest.mark.parametrize('status', ['APPROVED', 'FAILED'])
def test_control_the_other_proposal_is_left_alone_when_its_status_proves_nothing(
        tmp_path, monkeypatch, clock, status):
    """For these two statuses today's code happens to do the right thing: the
    other proposal is untouched and the OPEN keeps reserving its instrument,
    explained once for the operator. Pinned so the fix for BUG-82 keeps it."""
    store, number, before, intent = _stuck_open_on_an_older_proposal_store(tmp_path, monkeypatch, clock, status)
    assert _row(store, number) == before
    assert intent['status'] == 'SUBMITTING' and not intent['payload'].get('order_ids')


# ---------------------------------------------------------------------------
# The one place identity is used today.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('own_proposal_written', [True, False],
                         ids=['died-after-its-proposal-was-written', 'died-before-any-proposal'])
def test_a_stuck_open_rejects_only_the_proposal_created_for_it(
        tmp_path, monkeypatch, clock, own_proposal_written):
    """An OPEN that died inside propose() - with or without its row written,
    never with its number recorded - is resolved on restart by looking its
    proposals up BY INTENT ID. Everything else that is PENDING in the store -
    the operator's proposal, another strategy's open, another intent's on the
    same instrument - stays PENDING."""
    broker = AccountBroker()
    executor = start_executor(tmp_path / INVENTORY, broker)
    store = ProposalStore(str(tmp_path / INVENTORY))
    bystanders = {
        'manual': store.add(_manual()),
        'another strategy': store.add(TradeProposal(
            symbol='AMD', action='BUY', quantity=30.0, source='strategy:beta',
            metadata={'con_id': AMD.conId, 'strategy': 'beta', 'client_intent_id': 'auto-of-beta'})),
        'same instrument': store.add(TradeProposal(
            symbol='WDS', action='BUY', quantity=140.0, source='strategy:alpha',
            metadata={'con_id': WDS.conId, 'strategy': 'alpha', 'client_intent_id': 'auto-an-older-open'})),
    }
    propose = broker.propose

    def propose_then_die(**kwargs):
        if own_proposal_written:
            propose(**kwargs)
        raise _ProcessDies()

    monkeypatch.setattr(broker, 'propose', propose_then_die)
    with pytest.raises(_ProcessDies):
        executor._process_signal(signal('alpha', WDS.conId, Action.BUY, clock.next_bar(), quantity=140.0))
    monkeypatch.setattr(broker, 'propose', propose)
    stuck, = executor.intents.all(kind='OPEN')
    assert stuck['status'] == 'SUBMITTING' and stuck['payload'].get('proposal_id') is None
    stop_executor(executor)

    restarted = start_executor(tmp_path / INVENTORY, broker)
    restarted.manage_positions()
    intent = restarted.intents.get(stuck['intent_id'])
    stop_executor(restarted)

    assert {name: store.get(number).status for name, number in bystanders.items()} == {
        'manual': 'PENDING', 'another strategy': 'PENDING', 'same instrument': 'PENDING'}
    assert intent['status'] == 'RESOLVED' and intent['payload']['never_submitted'] is True
    mine = [(row[0], row[1]) for row in store.db.execute(
        "SELECT id, status FROM trade_proposals "
        "WHERE json_extract_string(metadata, '$.client_intent_id') = ?", [stuck['intent_id']], fetch='all')]
    assert [status for _number, status in mine] == (['REJECTED'] if own_proposal_written else [])
    assert not broker.executions and not broker.sent, 'nothing was ever sent for it'


# ---------------------------------------------------------------------------
# The close path, through both real services.
# ---------------------------------------------------------------------------

def test_a_retried_close_does_not_approve_another_pending_proposal_that_carries_its_number(
        tmp_path, monkeypatch, clock):
    """The strategy holds 4 shares it bought through the real pipeline. An
    operator's BUY 9 waits for review. The executor's journal holds a close
    whose approve reply was lost, the number it recorded is the one the BUY
    now carries (a rewound proposal store), and the trader's claim for the
    close is RETRYABLE with no order. The retry must not turn into the BUY."""
    executor_environment(monkeypatch, clock, protective_pct='0')
    ctx = native_stack(tmp_path, monkeypatch, held=100)
    try:
        conid = ctx.contract.conId
        ctx.executor._process_signal(ctx.work())
        opening, = ctx.server.placed
        ctx.fill(opening)
        ctx.executor.manage_positions()
        position = ctx.executor.state.open_position(ctx.owner, conid)
        assert position['quantity'] == 4

        manual, _leverage, _snapshot = ctx.sdk.propose(
            symbol=ctx.contract.symbol, action='BUY', quantity=9,
            execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
            sec_type=ctx.contract.secType, exchange=ctx.contract.exchange, currency=ctx.contract.currency,
            source='manual', reasoning='not reviewed yet', metadata={'con_id': conid})
        assert ctx.proposals.get(manual).status == 'PENDING'
        assert 'client_intent_id' not in ctx.proposals.get(manual).metadata

        close = ctx.executor.intents.create(ctx.owner, conid, 'CLOSE', dict(
            bar_ts=str(position['entry_bar_ts']), quantity=4.0, reason='SELL signal',
            ident=ctx.executor._resolve_exact(conid), proposal_id=int(manual),
            ownership_epoch=position['ownership_epoch'],
            ownership_started_at=position.get('ownership_started_at')), status='UNKNOWN')
        journal = ctx.server.server_order_journal()
        assert journal.claim(close['intent_id'], 'fingerprint-of-the-lost-close', ctx.server.ib_account)
        journal.finish(close['intent_id'], 'RETRYABLE', 'transient refusal; nothing reserved')
        assert ctx.sdk.execution_snapshot(intent_id=close['intent_id'])['retry_safe'] is True

        before = len(ctx.server.placed)
        ctx.executor._advance_close(close)

        placed = [(trade.order.action, float(trade.order.totalQuantity), trade.order.orderRef)
                  for trade in ctx.server.placed[before:]]
        stored = ctx.proposals.get(manual)
    finally:
        ctx.stop()
    assert [order for order in placed if order[0] == 'BUY'] == [], f'an unreviewed proposal was executed: {placed}'
    assert stored.status == 'PENDING', f'the operator\'s proposal is now {stored.status}'
