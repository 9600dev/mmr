"""A restore rewinds the proposal store: what was executed is PENDING again.

BUG-83 / gap G83 (X06-D52, X06 extra 6; X06 property 7). A manual proposal is
executed once because its row leaves PENDING (``approve``'s compare-and-swap)
and the server claims ``proposal:<id>`` in its journal. Both live in the
stores a restore rewinds. Proposals approved and filled AFTER the snapshot are
PENDING again afterwards and their claims are gone; the sequence that numbers
proposals is rewound too. So after a real ``run_backup`` / ``restore_snapshot``:

* approving an exit-class proposal while the marker is present and
  unacknowledged places its order a second time, under the same reference
  (the marker gates opens only);
* a new proposal receives a number that was issued - and executed - after the
  snapshot, colliding with the ``proposal:<n>`` references on the broker's
  recent orders;
* after the acknowledgement an opening proposal that had already executed is
  approvable again. The acknowledgement's evidence lists the account,
  positions, orders and completeness flags - nothing about proposals.

Strict xfails naming BUG-83 for the first two (the statements the gap gives:
refused until acknowledged; numbers never decrease); the third needs the
owner's decision 17 (what becomes of proposals created before a restore) and
is a strict xfail 'decision needed'.

PASSING: on a CURRENT store each proposal executes exactly once - and
``approve``'s compare-and-swap is what decides a race between two approvers,
pinned here directly (X06 skeptic mutant D52-a; register correction 15: one
existing test pinned it, in the executor file). PINNED AS TODAY'S BEHAVIOUR:
an opening proposal approved while the marker is present ends FAILED and has
to be proposed again (X06 extra 6: no test said so either way).

Both real services on one trading database (``native_stack``): the real
``MMR.propose`` / ``approve``, ``ProposalStore``, ``TraderServiceApi``,
coordinated ``Trader``, server journal, restore-marker gate and its
acknowledgement, and the real backup and restore. Only the IB transport is
the review fake. The account holds 100 shares; nothing here is a strategy's.
"""
from __future__ import annotations

import asyncio

import pytest

from stale_state_support import Clock, executor_environment, native_stack
from trader.data.db_backup import RESTORE_MARKER, restore_snapshot, run_backup
from trader.trading.proposal import ExecutionSpec

BUG_83 = 'BUG-83: a restore rewinds the proposal store; '
DECISION_17 = ('decision needed: 17 - after the restore marker is acknowledged a proposal that already '
               'executed once is approvable again; the acknowledgement says nothing about proposals')


@pytest.fixture(autouse=True)
def _environment(monkeypatch):
    executor_environment(monkeypatch, Clock(), protective_pct='0')


def _propose(stack, action, quantity):
    number, _leverage, _snapshot = stack.sdk.propose(
        symbol=stack.contract.symbol, action=action, quantity=quantity,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
        sec_type=stack.contract.secType, exchange=stack.contract.exchange,
        currency=stack.contract.currency, source='manual',
        metadata={'con_id': stack.contract.conId})
    return number


def _orders(stack):
    return [(trade.order.action, float(trade.order.totalQuantity), trade.order.orderRef)
            for trade in stack.server.placed]


def _approve_and_fill(stack, number):
    result = stack.sdk.approve(number)
    assert result.is_success(), result.error
    stack.fill(stack.server.placed[-1])


class Restored:
    """Three proposals exist when the nightly snapshot is taken. All three are
    approved and filled after it, and a fourth is proposed and executed. Then
    the volume is lost, the snapshot is restored, and both services restart."""

    def __init__(self, tmp_path, monkeypatch):
        live, self.directory = tmp_path / 'live', tmp_path / 'restored'
        live.mkdir()
        before = native_stack(live, monkeypatch, held=100)
        self.sell = _propose(before, 'SELL', 10)        # exit-class: reduces the 100 held
        self.buy = _propose(before, 'BUY', 5)
        self.buy_two = _propose(before, 'BUY', 6)
        before.server.server_order_journal()            # the sidecar exists before the snapshot
        assert before.server.order_tracker.flush(timeout=2)
        summary = run_backup(live, tmp_path / 'backups', name='nightly')
        assert summary['complete'], summary

        for number in (self.sell, self.buy, self.buy_two):
            _approve_and_fill(before, number)
        self.later = _propose(before, 'BUY', 1)
        _approve_and_fill(before, self.later)
        self.executed_before = _orders(before)
        assert self.executed_before == [
            ('SELL', 10.0, f'proposal|mmr:proposal:{self.sell}'),
            ('BUY', 5.0, f'proposal|mmr:proposal:{self.buy}'),
            ('BUY', 6.0, f'proposal|mmr:proposal:{self.buy_two}'),
            ('BUY', 1.0, f'proposal|mmr:proposal:{self.later}')]
        assert [before.proposals.get(n).status for n in (self.sell, self.buy, self.buy_two, self.later)] == [
            'EXECUTED'] * 4
        assert before.server.inventory == 100 - 10 + 5 + 6 + 1
        inventory = before.server.inventory
        before.stop()

        restore_snapshot(summary['dir'], self.directory)
        self.stack = native_stack(self.directory, monkeypatch, held=inventory, first_order_id=101)
        # What the rewind did, stated once for every test below.
        proposals = self.stack.proposals
        assert [proposals.get(n).status for n in (self.sell, self.buy, self.buy_two)] == ['PENDING'] * 3
        assert proposals.get(self.later) is None
        journal = self.stack.server.server_order_journal()
        assert [journal.get(f'proposal:{n}') for n in (self.sell, self.buy, self.buy_two, self.later)] == [None] * 4
        assert (self.directory / RESTORE_MARKER).exists() and self.stack.server.opening_restore_error()

    def acknowledge(self):
        answer = asyncio.run(self.stack.api.acknowledge_restore_marker(
            'reviewed positions and orders against IB'))
        assert answer.get('acknowledged') is True, answer
        assert not self.stack.server.opening_restore_error()
        return answer


@pytest.fixture
def restored(tmp_path, monkeypatch):
    built = Restored(tmp_path, monkeypatch)
    yield built
    built.stack.stop()


# ---------------------------------------------------------------------------
# BUG-83.
# ---------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason=BUG_83 + 'an exit-class proposal executed after the snapshot is '
                   'placed again while the marker is unacknowledged')
def test_a_proposal_created_before_the_restore_is_refused_until_the_marker_is_acknowledged(restored):
    answer = restored.stack.sdk.approve(restored.sell)
    placed = _orders(restored.stack)
    assert placed == [], f'placed again, under the reference of an order the broker already filled: {placed}'
    assert not answer.is_success()


@pytest.mark.xfail(strict=True, reason=BUG_83 + 'the proposal sequence is rewound, so a new proposal reuses a '
                   'number that was issued and executed after the snapshot')
def test_proposal_numbers_never_decrease_across_a_restore(restored):
    restored.acknowledge()
    reused = _propose(restored.stack, 'BUY', 2)
    issued = max(restored.sell, restored.buy, restored.buy_two, restored.later)
    assert reused > issued, (
        f'the new proposal is #{reused}; #{issued} was issued before the restore and its order is at the '
        f'broker as {restored.executed_before[-1][2]!r}')


@pytest.mark.xfail(strict=True, reason=DECISION_17)
def test_a_proposal_that_executed_once_is_not_executed_again_after_the_acknowledgement(restored):
    restored.acknowledge()
    answer = restored.stack.sdk.approve(restored.buy_two)
    placed = _orders(restored.stack)
    assert placed == [], f'a second {placed[0][0]} {placed[0][1]:g} for a proposal that already executed'
    assert not answer.is_success()


# ---------------------------------------------------------------------------
# Today's behaviour, by name.
# ---------------------------------------------------------------------------

def test_today_an_opening_proposal_approved_behind_the_marker_ends_failed_and_must_be_proposed_again(restored):
    """The marker gate does its job - the open is refused and nothing is
    placed - and the proposal is spent by the attempt: PENDING -> APPROVED ->
    FAILED is terminal, so after the acknowledgement it cannot be approved;
    the operator has to propose it again."""
    stack = restored.stack
    refused = stack.sdk.approve(restored.buy)
    assert not refused.is_success() and refused.not_submitted is True
    assert 'broker reconciliation is required after database restore' in refused.error
    assert _orders(stack) == [] and stack.proposals.get(restored.buy).status == 'FAILED'

    restored.acknowledge()
    again = stack.sdk.approve(restored.buy)
    assert not again.is_success() and 'is FAILED, not PENDING' in again.error
    assert _orders(stack) == []

    replacement = _propose(stack, 'BUY', 5)
    assert stack.sdk.approve(replacement).is_success()
    assert [order[:2] for order in _orders(stack)] == [('BUY', 5.0)]


# ---------------------------------------------------------------------------
# On a current store: executed once.
# ---------------------------------------------------------------------------

@pytest.fixture
def current(tmp_path, monkeypatch):
    stack = native_stack(tmp_path, monkeypatch, held=100)
    yield stack
    stack.stop()


@pytest.mark.parametrize('action,quantity', [('SELL', 10), ('BUY', 5)], ids=['exit-class', 'opening'])
def test_control_on_a_current_store_a_proposal_executes_exactly_once(current, action, quantity):
    number = _propose(current, action, quantity)
    _approve_and_fill(current, number)
    again = current.sdk.approve(number)
    assert not again.is_success() and 'is EXECUTED, not PENDING' in again.error
    assert _orders(current) == [(action, float(quantity), f'proposal|mmr:proposal:{number}')]
    assert current.server.server_order_journal().get(f'proposal:{number}')['status'] == 'SUBMITTED'


@pytest.mark.parametrize('action,quantity', [('SELL', 10), ('BUY', 5)], ids=['exit-class', 'opening'])
def test_the_approver_that_loses_the_claim_places_nothing(current, monkeypatch, action, quantity):
    """Two approvers - the LLM loop and a human, two `approve --all` shells -
    read the same PENDING proposal. The claim is a compare-and-swap on the
    row; the loser stops there. Here the other approver wins between this
    one's read and its claim, and executes; this one must not send a second
    order for the same proposal."""
    number = _propose(current, action, quantity)
    store = current.proposals
    read = store.get
    won = []

    def read_then_the_other_approver_claims_it(proposal_id):
        row = read(proposal_id)
        if not won:
            won.append(store.try_transition(proposal_id, 'PENDING', 'APPROVED'))
        return row

    monkeypatch.setattr(store, 'get', read_then_the_other_approver_claims_it)
    answer = current.sdk.approve(number)
    monkeypatch.setattr(store, 'get', read)

    assert won == [True]
    assert not answer.is_success() and 'already claimed by another approver' in answer.error
    assert _orders(current) == [], 'the loser of the claim sent the order as well'
    assert store.get(number).status == 'APPROVED', 'the winner still owns its claim'
