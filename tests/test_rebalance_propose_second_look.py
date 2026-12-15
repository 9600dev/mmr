"""`propose` looks at the sleeve's orders once more before it creates anything (BUG-391).

`propose` asks whether an order of the sleeve is still working (the journal check), then sizes the plan,
then asks whether a batch is still open. A proposal the operator approves in another terminal during
those seconds is PENDING at the first look - no order to ask about - and EXECUTED at the second - not
open any more - so neither sees it. Measured: an earlier-batch BUY 25 AAPL, pending at the first read
and submitted with its order resting at every later read: `propose` exited 0 and created a PENDING
BUY 25 AAPL (and BUY 7 MSFT) - the shares of the order that had just been sent.

After the open-batch check has passed and before anything is created, the journal check now runs a
second time. A proposal only moves forward (PENDING, APPROVED, EXECUTED): one still open at the batch
check is refused there, and one that was submitted by then is seen by the second look as working, or
as executions the journal does not hold.

The order in which refusals are printed is as it was (the journal first), which is why the two checks
are not simply swapped: tests/test_rebalance_orders_working.py::
test_the_refusals_follow_the_orders_through_their_life. `plan` is a dry run and looks once.
"""
from __future__ import annotations

import contextlib
import dataclasses
import io
import json

import pytest

from rebalance_fakes import (
    FakeGateway, evidence, executed, filled_order, journaled, observed, receipt, write_targets,
)
from trader.rebalance.__main__ import main
from trader.rebalance.plan import PositionLimits

PRICES = {'AAPL': 200.0, 'MSFT': 400.0}
TODAY = ['--today', '2026-09-29']

BEFORE = 'before `propose` was typed'
AFTER_THE_FIRST_CHECK = 'right after the journal check passed'
AFTER_THE_PLAN_WAS_SIZED = 'after the plan was sized'
AFTER_THE_SECOND_EVIDENCE_READ = "right after the broker's evidence was read a second time"
NEVER = 'never'


def run(argv, gateway):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stderr(err):
        code = main(argv, gateway_factory=lambda: gateway, limits=PositionLimits(), out=out)
    return code, out.getvalue(), err.getvalue()


class ApprovedElsewhere(FakeGateway):
    """A sleeve with an earlier-batch proposal #1 BUY 25 AAPL that another terminal approves at the moment
    ``lands``: PENDING until then, EXECUTED with order 901 from then on. What the broker says about order
    901 is ``order`` / ``receipts`` (only ever asked once the proposal carries the order number).

    ``beside`` adds proposal #2 BUY 7 MSFT (order 902), filled and journaled long ago - a sleeve whose
    journal check has something to ask the broker about at every look.
    """

    def __init__(self, lands: str, *, filled: float = 0.0, beside: bool = False):
        order = observed(901, 'AAPL', 'BUY', 'Filled' if filled >= 25 else 'PreSubmitted', filled=filled, total=25)
        receipts = [receipt('x1', 901, filled, 200.0)] if filled else []
        proposals, orders, rows, positions = [executed(1, 'AAPL', 'BUY', 25, status='PENDING')], [order], [], {}
        if filled:
            positions['AAPL'] = filled
        if beside:
            msft, msft_receipt = filled_order(902, 'MSFT', 'BUY', 7, 400.0, exec_id='x2')
            proposals.append(executed(2, 'MSFT', 'BUY', 7))
            orders.append(msft)
            receipts.append(msft_receipt)
            rows.append(journaled('x2', 'MSFT', 7))
            positions['MSFT'] = 7
        super().__init__(proposals=proposals, evidence=evidence(orders, receipts), positions=positions,
                         prices=PRICES, rows=rows)
        self.lands, self.beside = lands, beside
        self.approved_at: int | None = None                  # how many calls had been made when it landed
        if lands == BEFORE:
            self._approve()

    def _approve(self) -> None:
        if self.approved_at is None:
            self.approved_at = len(self.calls)
            self.proposals[0] = executed(1, 'AAPL', 'BUY', 25, order_ids=(901,))

    def _the_first_check_is_over(self) -> bool:
        """With an order number in the sleeve the journal check reads the proposals, then the broker;
        with none it is the one read of the proposals."""
        return ('execution_evidence' if self.beside else 'proposals_in_group') in self.method_names

    def proposals_in_group(self, group: str):
        if self.lands == AFTER_THE_FIRST_CHECK and self._the_first_check_is_over():
            self._approve()                                  # the first read after the journal check
        if self.lands == AFTER_THE_PLAN_WAS_SIZED and 'price' in self.method_names:
            self._approve()                                  # the first read after the prices were asked
        return super().proposals_in_group(group)

    def execution_evidence(self, order_ids):
        whole = super().execution_evidence(order_ids)
        looks = sum(1 for name, _ in self.calls if name == 'execution_evidence')
        if self.lands == AFTER_THE_SECOND_EVIDENCE_READ and looks == 2:
            self._approve()
        asked = set(order_ids)                               # the broker answers for the orders asked about
        return dataclasses.replace(whole, orders=tuple(o for o in whole.orders if o.order_id in asked),
                                   executions=tuple(e for e in whole.executions if e.order_id in asked))

    def created_nothing(self) -> bool:
        return self.propose_calls == [] and self.groups == {} and self.recorded == [] and len(self.proposals) <= 2

    def evidence_reads(self) -> list[list[int]]:
        return [kw['order_ids'] for name, kw in self.calls if name == 'execution_evidence']


WORKING = 'refused (ORDERS_WORKING): the broker has not reported 1 order(s) of sleeve s2p finished: ' \
          'order 901 (proposal #1, PreSubmitted, 0/25 filled). '


# ---------------------------------------------------------------------------
# The measured case and its variant: approved elsewhere while `propose` runs
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('lands', [AFTER_THE_FIRST_CHECK, AFTER_THE_PLAN_WAS_SIZED])
@pytest.mark.parametrize('beside', [False, True])
def test_a_proposal_approved_elsewhere_while_propose_runs_is_not_proposed_again(tmp_path, lands, beside):
    gateway = ApprovedElsewhere(lands, beside=beside)
    code, out, err = run(['propose', str(write_targets(tmp_path)), *TODAY], gateway)
    assert gateway.approved_at is not None                   # the approval did land in this run
    assert (code, out) == (1, '')
    assert err.startswith(WORKING)
    assert gateway.created_nothing() and gateway.closed
    assert 'price' in gateway.method_names                   # ... and it was the second look that saw it


@pytest.mark.parametrize('lands', [AFTER_THE_FIRST_CHECK, AFTER_THE_PLAN_WAS_SIZED])
def test_once_that_order_has_filled_the_answer_is_unreconciled_executions(tmp_path, lands):
    gateway = ApprovedElsewhere(lands, filled=25)
    code, out, err = run(['propose', str(write_targets(tmp_path)), *TODAY], gateway)
    assert (code, out) == (1, '')
    assert err.startswith('refused (UNRECONCILED_EXECUTIONS): broker executions of sleeve s2p are not in the '
                          'sleeve_fills journal for 1 ticker(s): AAPL +25. ')
    assert gateway.created_nothing()


# ---------------------------------------------------------------------------
# The two controls: nothing changes for a proposal that does not move during the run
# ---------------------------------------------------------------------------

def test_control_submitted_from_the_start_is_orders_working_at_the_first_look(tmp_path):
    gateway = ApprovedElsewhere(BEFORE)
    code, out, err = run(['propose', str(write_targets(tmp_path)), *TODAY], gateway)
    assert (code, out) == (1, '') and err.startswith(WORKING)
    assert gateway.created_nothing() and 'price' not in gateway.method_names        # nothing was sized
    assert gateway.evidence_reads() == [[901]]


def test_control_pending_throughout_is_sleeve_busy(tmp_path):
    gateway = ApprovedElsewhere(NEVER)
    code, out, err = run(['propose', str(write_targets(tmp_path)), *TODAY], gateway)
    assert (code, out) == (1, '')
    assert err == ('refused (SLEEVE_BUSY): sleeve s2p has open proposals from another batch: '
                   '#1 (rebalance:s2p:2026-08-31); resolve them before proposing a new batch\n')
    assert gateway.created_nothing() and gateway.evidence_reads() == []


# ---------------------------------------------------------------------------
# Where the second look stands: after the open-batch check, before anything is created
# ---------------------------------------------------------------------------

def test_the_second_look_comes_after_the_open_batch_check_not_before_it(tmp_path):
    """Placed BEFORE the open-batch check it would leave the same gap one step later: a proposal still
    pending at the second look and submitted at the batch check is seen by neither. Here the approval
    lands right after the broker's evidence is read a second time - which, with the look where it
    belongs, never happens: the batch check has already refused the proposal as open."""
    gateway = ApprovedElsewhere(AFTER_THE_SECOND_EVIDENCE_READ, beside=True)
    code, out, err = run(['propose', str(write_targets(tmp_path)), *TODAY], gateway)
    assert (code, out) == (1, '') and err.startswith('refused (SLEEVE_BUSY): ')
    assert gateway.created_nothing() and gateway.approved_at is None
    assert gateway.evidence_reads() == [[902]]


def test_a_sleeve_at_rest_is_proposed_as_before_after_one_more_read_only_look(tmp_path):
    """One terminal, nothing moving: the batch is created as it always was. The broker's evidence is
    read twice, the second time after the plan was priced and before the first thing is created."""
    msft, msft_receipt = filled_order(902, 'MSFT', 'BUY', 7, 400.0, exec_id='x2')
    gateway = FakeGateway(proposals=[executed(2, 'MSFT', 'BUY', 7)], evidence=evidence([msft], [msft_receipt]),
                          positions={'MSFT': 7}, prices=PRICES, rows=[journaled('x2', 'MSFT', 7)])
    code, out, err = run(['propose', str(write_targets(tmp_path)), *TODAY, '--json'], gateway)
    answer = json.loads(out)
    assert (code, err) == (0, '') and answer['complete'] is True
    assert [(kw['action'], kw['quantity'], kw['symbol']) for kw in gateway.propose_calls] == [('BUY', 25, 'AAPL')]
    names = [name for name, _ in gateway.calls]
    looks = [index for index, name in enumerate(names) if name == 'execution_evidence']
    assert len(looks) == 2
    last_price = max(index for index, name in enumerate(names) if name == 'price')
    assert looks[0] < names.index('price') and last_price < looks[1] < names.index('ensure_group')
    assert gateway.recorded == []                            # the look is a dry run: it journals nothing


def test_the_second_look_refuses_when_the_broker_cannot_be_read_the_second_time(tmp_path):
    """The look is the journal check itself, with every answer it has: evidence that cannot settle the
    question is JOURNAL_UNCONFIRMED there as at the first look, and nothing is created."""
    msft, msft_receipt = filled_order(902, 'MSFT', 'BUY', 7, 400.0, exec_id='x2')

    class DiesAfterTheFirstRead(FakeGateway):
        def execution_evidence(self, order_ids):
            self.fail_evidence = any(name == 'execution_evidence' for name, _ in self.calls)
            return super().execution_evidence(order_ids)

    gateway = DiesAfterTheFirstRead(proposals=[executed(2, 'MSFT', 'BUY', 7)],
                                    evidence=evidence([msft], [msft_receipt]), positions={'MSFT': 7},
                                    prices=PRICES, rows=[journaled('x2', 'MSFT', 7)])
    code, out, err = run(['propose', str(write_targets(tmp_path)), *TODAY], gateway)
    assert (code, out) == (1, '') and err.startswith('refused (JOURNAL_UNCONFIRMED): ')
    assert gateway.propose_calls == [] and gateway.groups == {} and 'price' in gateway.method_names


# ---------------------------------------------------------------------------
# What stays as it was
# ---------------------------------------------------------------------------

def test_the_journal_is_still_judged_before_the_open_batch(tmp_path):
    """A sleeve with an order working AND an open proposal of an earlier batch: the refusal printed is
    the orders', as it was, and nothing is priced. The two checks were not swapped."""
    gateway = ApprovedElsewhere(BEFORE)
    gateway.proposals.append(executed(3, 'MSFT', 'BUY', 7, status='PENDING'))
    code, out, err = run(['propose', str(write_targets(tmp_path)), *TODAY], gateway)
    assert (code, out) == (1, '') and err.startswith(WORKING) and 'SLEEVE_BUSY' not in err
    assert 'price' not in gateway.method_names and gateway.propose_calls == []


def test_plan_is_a_dry_run_and_looks_once(tmp_path):
    """`plan` creates nothing, so there is nothing for a second look to protect: a proposal approved
    while it runs is shown as in flight or not at all, and the plan is printed."""
    msft, msft_receipt = filled_order(902, 'MSFT', 'BUY', 7, 400.0, exec_id='x2')
    gateway = FakeGateway(proposals=[executed(2, 'MSFT', 'BUY', 7)], evidence=evidence([msft], [msft_receipt]),
                          positions={'MSFT': 7}, prices=PRICES, rows=[journaled('x2', 'MSFT', 7)])
    code, _, err = run(['plan', str(write_targets(tmp_path)), *TODAY], gateway)
    assert (code, err) == (0, '')
    assert sum(1 for name, _ in gateway.calls if name == 'execution_evidence') == 1
    moving = ApprovedElsewhere(AFTER_THE_PLAN_WAS_SIZED)
    code, out, err = run(['plan', str(write_targets(tmp_path)), *TODAY], moving)
    assert (code, err) == (0, '') and 'WARN in flight: proposal #1 BUY 25 AAPL [PENDING]' in out
