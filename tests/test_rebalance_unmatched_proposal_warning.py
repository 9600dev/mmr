"""`plan`, `propose` and `status` name a submitted sleeve proposal that carries no broker order number (BUG-390).

The journal check that runs before a sleeve is planned finds the shares bought under the sleeve's
EXECUTED proposals through the proposals' broker order numbers. An EXECUTED proposal with no order
number recorded cannot be matched to anything, and only `reconcile` said so. Measured: proposal #1
BUY 25 AAPL, EXECUTED with no order number, the account holding those 25 shares - `plan` exited 0 with
BUY 25 AAPL and no warning, `status` printed no warning, `propose` created a PENDING BUY 25 AAPL.

Where the sleeve's state is read (`sleeve_state`, the one place `plan`, `propose` and `status` read it)
the warning `reconcile` prints is now added, with one sentence more: what it means for a plan.

It REFUSES NOTHING, and that is deliberate (decision 126: until an operator release exists a refusal
would hold the sleeve for good). The journal check's answer for such a sleeve is unchanged - the
broker is not even asked: tests/test_rebalance_fills.py::TestCheckJournalCurrent::
test_a_sleeve_that_never_executed_anything_is_not_checked_against_the_broker.
"""
from __future__ import annotations

import contextlib
import dataclasses
import io
import json

import pytest

from rebalance_fakes import (
    FakeGateway, evidence, executed, filled_order, journaled, write_targets,
)
from trader.rebalance.__main__ import main
from trader.rebalance.fills import check_journal_current, executed_order_ids, reconcile_sleeve
from trader.rebalance.plan import PositionLimits, sleeve_state

PRICES = {'AAPL': 200.0, 'MSFT': 400.0}
TODAY = ['--today', '2026-09-29']

RECONCILE_SAYS = 'EXECUTED proposals without broker order ids (cannot be matched): {ids}'
WHAT_IT_MEANS = ("If the order of one of them filled, its shares are not in the sleeve's journal and a plan "
                 'for this sleeve asks for them again')


def said(*ids: int) -> str:
    return RECONCILE_SAYS.format(ids=', '.join(f'#{i}' for i in ids)) + '. ' + WHAT_IT_MEANS


def run(argv, gateway):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stderr(err):
        code = main(argv, gateway_factory=lambda: gateway, limits=PositionLimits(), out=out)
    return code, out.getvalue(), err.getvalue()


def _the_measured_sleeve() -> FakeGateway:
    """Targets 25 AAPL and 7 MSFT of $10,000. Proposal #1 BUY 25 AAPL is EXECUTED with no broker order
    number, and the account holds those 25 shares; beside it proposal #2 BUY 7 MSFT (order 902) filled
    and is journaled."""
    msft, msft_receipt = filled_order(902, 'MSFT', 'BUY', 7, 400.0, exec_id='x2')
    return FakeGateway(
        proposals=[executed(1, 'AAPL', 'BUY', 25, order_ids=()), executed(2, 'MSFT', 'BUY', 7)],
        evidence=evidence([msft], [msft_receipt]),
        positions={'AAPL': 25, 'MSFT': 7}, prices=PRICES, rows=[journaled('x2', 'MSFT', 7)])


# ---------------------------------------------------------------------------
# The measured case: each of the three commands names "#1" in a WARN line, and exits 0
# ---------------------------------------------------------------------------

def test_plan_names_the_proposal_it_cannot_match_and_still_plans(tmp_path):
    gateway = _the_measured_sleeve()
    code, out, err = run(['plan', str(write_targets(tmp_path)), *TODAY], gateway)
    assert (code, err) == (0, '')
    assert f'  WARN: {said(1)}\n' in out
    assert 'BUY' in out and 'AAPL' in out                        # the plan is made: nothing is refused
    code, out, err = run(['plan', str(write_targets(tmp_path)), *TODAY, '--json'], gateway)
    plan = json.loads(out)
    assert (code, err) == (0, '') and plan['warnings'] == [said(1)]
    # ... and the plan itself is what it was: the 25 shares nobody can match are asked for again.
    assert [(o['action'], o['quantity'], o['symbol']) for o in plan['orders']] == [('BUY', 25, 'AAPL')]
    assert gateway.propose_calls == [] and gateway.recorded == [] and gateway.groups == {}


def test_propose_names_it_and_still_creates_the_batch(tmp_path):
    gateway = _the_measured_sleeve()
    code, out, err = run(['propose', str(write_targets(tmp_path)), *TODAY], gateway)
    assert (code, err) == (0, '')
    assert f'  WARN: {said(1)}\n' in out
    assert [(kw['action'], kw['quantity'], kw['symbol']) for kw in gateway.propose_calls] == [('BUY', 25, 'AAPL')]

    gateway = _the_measured_sleeve()
    code, out, err = run(['propose', str(write_targets(tmp_path)), *TODAY, '--json'], gateway)
    answer = json.loads(out)
    assert (code, err) == (0, '') and answer['warnings'] == [said(1)]
    assert answer['complete'] is True and len(answer['proposal_ids']) == 1


def test_status_names_it_and_exits_zero(tmp_path):
    write_targets(tmp_path, sleeve_dir=True)
    gateway = _the_measured_sleeve()
    code, out, err = run(['status', 's2p', '--targets-dir', str(tmp_path)], gateway)
    assert (code, err) == (0, '')
    assert f'  WARN: {said(1)}\n' in out
    assert out.startswith('SLEEVE STATUS  sleeve=s2p')           # no "NOT current" banner: the journal check passes
    code, out, err = run(['status', 's2p', '--targets-dir', str(tmp_path), '--json'], gateway)
    status = json.loads(out)
    assert (code, err) == (0, '') and status['warnings'] == [said(1)]
    assert status['journal'] == {'current': True, 'detail': ''}
    assert gateway.propose_calls == [] and gateway.recorded == [] and gateway.groups == {}


def test_reconcile_dry_run_names_the_same_proposals_in_the_same_words(tmp_path):
    """The sentence `reconcile` prints is the first sentence of the warning, word for word, so the
    operator who reads one and runs the other finds the same proposals."""
    gateway = _the_measured_sleeve()
    code, out, err = run(['reconcile', '--sleeve', 's2p', '--dry-run'], gateway)
    assert (code, err) == (0, '')
    assert f'  WARN: {RECONCILE_SAYS.format(ids="#1")}' in out.splitlines()
    report = reconcile_sleeve('s2p', gateway, dry_run=True)
    (of_reconcile,) = [w for w in report.warnings if 'cannot be matched' in w]
    (of_the_state,) = [w for w in sleeve_state('s2p', gateway).warnings if 'cannot be matched' in w]
    assert of_the_state == of_reconcile + '. ' + WHAT_IT_MEANS
    assert list(report.proposals_without_order_ids) == [1]


# ---------------------------------------------------------------------------
# Which proposals are named
# ---------------------------------------------------------------------------

def test_every_unmatched_proposal_of_the_sleeve_is_named_in_order_and_no_other():
    msft, msft_receipt = filled_order(902, 'MSFT', 'BUY', 7, 400.0, exec_id='x2')
    gateway = FakeGateway(
        proposals=[executed(9, 'TSLA', 'BUY', 3, order_ids=()),                         # named
                   executed(2, 'MSFT', 'BUY', 7),                                       # has its order number
                   executed(1, 'AAPL', 'BUY', 25, order_ids=()),                        # named
                   executed(4, 'AAPL', 'BUY', 5, status='PENDING'),                     # not submitted
                   executed(5, 'AAPL', 'BUY', 5, status='FAILED'),                      # not submitted
                   executed(6, 'AAPL', 'BUY', 5, status='REJECTED'),
                   executed(7, 'AAPL', 'BUY', 5, group='sleeve_beta', order_ids=())],   # another sleeve's
        evidence=evidence([msft], [msft_receipt]), positions={'MSFT': 7}, rows=[journaled('x2', 'MSFT', 7)])
    assert list(sleeve_state('s2p', gateway).warnings) == [said(1, 9)]
    assert list(sleeve_state('beta', gateway).warnings) == [said(7)]
    # The rule is spelt twice (plan.py does not import fills.py): they name the same proposals.
    for sleeve in ('s2p', 'beta'):
        _, unmatched = executed_order_ids(gateway.proposals_in_group(f'sleeve_{sleeve}'))
        assert list(sleeve_state(sleeve, gateway).warnings) == [said(*unmatched)]
        assert list(reconcile_sleeve(sleeve, gateway, dry_run=True).proposals_without_order_ids) == unmatched


@pytest.mark.parametrize('order_ids', [(), [], None])
def test_no_order_number_is_no_order_number_however_the_store_spells_it(order_ids):
    """`executed_order_ids` reads "carries none" as falsy; so does the warning."""
    record = dataclasses.replace(executed(1, 'AAPL', 'BUY', 25), order_ids=order_ids)
    gateway = FakeGateway(proposals=[record])
    assert executed_order_ids([record]) == ({}, [1])
    assert list(sleeve_state('s2p', gateway).warnings) == [said(1)]


def test_a_sleeve_whose_submitted_proposals_all_carry_an_order_number_is_told_nothing():
    msft, msft_receipt = filled_order(902, 'MSFT', 'BUY', 7, 400.0, exec_id='x2')
    gateway = FakeGateway(proposals=[executed(2, 'MSFT', 'BUY', 7), executed(4, 'AAPL', 'BUY', 5, status='PENDING')],
                          evidence=evidence([msft], [msft_receipt]), positions={'MSFT': 7},
                          rows=[journaled('x2', 'MSFT', 7)])
    assert list(sleeve_state('s2p', gateway).warnings) == []
    assert list(sleeve_state('s2p', FakeGateway()).warnings) == []


def test_it_comes_after_what_the_holdings_themselves_say():
    """The reconciliation warnings are about the holdings read; this one is about what may be missing
    from them. It is added after them and replaces none."""
    gateway = FakeGateway(proposals=[executed(1, 'AAPL', 'BUY', 25, order_ids=())],
                          fills={'s2p': {'MSFT': 7.0}}, positions={})
    assert list(sleeve_state('s2p', gateway).warnings) == [
        'MSFT: journal holds 7 but IB shows none — treated as flat', said(1)]


# ---------------------------------------------------------------------------
# It refuses nothing, and asks the broker nothing
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('command', ['plan', 'propose'])
def test_a_sleeve_whose_only_submitted_proposal_is_unmatched_is_warned_and_the_broker_is_not_asked(tmp_path, command):
    """The journal check's answer is a recorded choice and stays: with no order number there is nothing
    it could ask the broker about. The warning is read off the proposals already in hand."""
    gateway = FakeGateway(proposals=[executed(1, 'AAPL', 'BUY', 25, order_ids=())],
                          positions={'AAPL': 25}, prices=PRICES)
    assert check_journal_current('s2p', gateway) is None
    code, out, err = run([command, str(write_targets(tmp_path)), *TODAY], gateway)
    assert (code, err) == (0, '') and f'  WARN: {said(1)}\n' in out
    assert 'execution_evidence' not in gateway.method_names


def test_the_added_sentence_carries_none_of_the_words_a_reply_is_filed_by():
    lowered = said(1).lower()
    for word in ('unknown', 'deferred', 'partial', 'timeout', 'timed out', 'connection', 'reject', 'refus',
                 'risk gate', 'margin', 'leverage'):
        assert word not in lowered
