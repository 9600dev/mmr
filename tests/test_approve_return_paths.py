"""Every way ``MMR.approve`` returns, and what each one says about the broker.

``approve`` answers with a ``SuccessFail``. Two facts ride on a failure, and
callers act on both:

  * ``not_submitted`` - "provably nothing was sent". The AutoExecutor files a
    flagged failure REJECTED (the instrument is free again, a close is retried)
    and an unflagged one UNKNOWN (the key is reserved: no later open, and for a
    close no retry and no stop). Flagging a submission that may be live frees an
    instrument that has an order working; not flagging a refusal that sent
    nothing strands it.
  * the row's status - FAILED is terminal and reads "this never traded".

The rule both must obey (S09 property 3): the flag is True ONLY IF no order can
have been sent for the proposal by this or an earlier attempt, and it IS True
whenever that is provable.

This file enumerates the return paths as a table (``PATHS``): one scenario per
way of returning, each driven through the real ``MMR.propose`` / ``approve``
and a real ``ProposalStore``, against a recording RPC seam and a trader that
claims each intent once (``tests/approve_pipeline_fakes.py``). The table is
shown to be complete by execution: ``test_every_return_statement_of_approve_
is_in_the_table`` runs it under ``sys.monitoring`` and fails if a ``return``
statement of ``approve`` was reached by no scenario - so a new way of
returning cannot be added without stating what it means.

Rows that are false today are ``xfail(strict=True)``: BUG-51 (a refusal that
provably sent nothing is not flagged) and BUG-35 (a failed RESUME is filed
never-sent beside the order the first attempt placed).
"""
from __future__ import annotations

import ast
import dataclasses
import datetime as dt
import inspect
import sys
import textwrap
from types import SimpleNamespace
from typing import Callable, Optional, Union

import pytest

from approve_pipeline_fakes import (
    AAPL_CALL, AMD, BHP, BHP_ADR, ES_FUTURE, FX, NAN, NVDA, SHOP, Quote, RecordingRpc, backdate, make_sdk, sent,
)
from trader.common.reactivex import SuccessFail
from trader.sdk import MMR
from trader.trading.proposal import ExecutionSpec, TradeProposal

TTL_HOURS = 24
THREE_DAYS = dt.timedelta(days=3)


# --------------------------------------------------------------------------
# The table
# --------------------------------------------------------------------------

@dataclasses.dataclass
class Ctx:
    sdk: MMR
    rpc: RecordingRpc

    @property
    def store(self):
        return self.sdk._proposal_store()

    @property
    def trader(self):
        return self.rpc.trader

    def quantity_proposal(self, instrument=NVDA, side='SELL', quantity=7.0, **kwargs) -> int:
        proposal_id, _, _ = self.sdk.propose(instrument.symbol, side, quantity=quantity,
                                             **instrument.hints, **kwargs)
        return proposal_id

    def amount_proposal(self, instrument=AAPL_CALL, side='BUY', amount=250_000.0, **kwargs) -> int:
        proposal_id, _, _ = self.sdk.propose(instrument.symbol, side, amount=amount,
                                             **instrument.hints, **kwargs)
        return proposal_id


@dataclasses.dataclass
class Attempt:
    proposal_id: int
    reply: SuccessFail
    requests_before: int        # placement requests that had left the SDK before this attempt


@dataclasses.dataclass(frozen=True)
class Expect:
    success: bool
    flagged: Optional[bool]     # reply.not_submitted; None = this file takes no position
    status: Union[None, str, tuple]   # the row afterwards (any of a tuple); None = no such row
    requests: int               # placement requests that left the SDK in THIS attempt
    orders: Optional[int]       # orders at the fake broker for the proposal afterwards
    bug: Optional[str] = None   # the defect that makes the row false today
    # The row was changed by ANOTHER writer mid-approval: what it reads then is
    # that writer's doing, and the ledger checks below do not apply to it.
    foreign_writer: bool = False


PATHS: dict[str, tuple[Callable[[Ctx], Attempt], Expect]] = {}


def path(name: str, **expect):
    def register(scenario):
        assert name not in PATHS, name
        PATHS[name] = (scenario, Expect(**expect))
        return scenario
    return register


def _approve(ctx: Ctx, proposal_id: int, **kwargs) -> Attempt:
    before = len(sent(ctx.rpc))
    return Attempt(proposal_id, ctx.sdk.approve(proposal_id, **kwargs), before)


_NEVER_SENT = dict(success=False, flagged=True, status='FAILED', requests=0, orders=0)
_BUG_51 = 'BUG-51: a refusal of a proposal that provably never reached placement is not flagged not_submitted'
_BUG_35 = ('BUG-35: a RESUME that fails before placement, or is refused cleanly, is filed FAILED / '
           'never sent although the first attempt may have placed the order')
_BUG_36 = ('BUG-36: approve ignores the result of its final APPROVED -> EXECUTED transition and '
           'reports plain success for an order the ledger does not show')


# ---- A. refused before the claim ---------------------------------------------

@path('unknown id', success=False, flagged=True, status=None, requests=0, orders=0, bug=_BUG_51)
def _(ctx):
    ctx.quantity_proposal()
    return _approve(ctx, 40_404)


@path('pending past its ttl', success=False, flagged=True, status='EXPIRED', requests=0, orders=0, bug=_BUG_51)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    backdate(ctx.store, proposal_id, THREE_DAYS)
    return _approve(ctx, proposal_id)


@path('already expired', success=False, flagged=True, status='EXPIRED', requests=0, orders=0, bug=_BUG_51)
def _(ctx):
    proposal_id = ctx.quantity_proposal(BHP, 'BUY', 40.0)
    backdate(ctx.store, proposal_id, THREE_DAYS)
    assert [row['id'] for row in ctx.sdk.expire_stale_proposals()['expired']] == [proposal_id]
    return _approve(ctx, proposal_id)


@path('rejected while pending', success=False, flagged=None, status='REJECTED', requests=0, orders=0)
def _(ctx):
    # No position on the flag (owner decision). Every production writer reaches
    # REJECTED from PENDING, where nothing was ever claimed - so "never sent"
    # would be true here, and unflagged the executor files the refusal UNKNOWN.
    # But the store's transition table also allows APPROVED -> REJECTED, and a
    # row that got there that way may have an order: the status alone does not
    # PROVE that nothing was sent. BUG-51 as registered is the unknown id and
    # the expired proposal; this row is neither, and a strict xfail here would
    # outlive its fix.
    proposal_id = ctx.quantity_proposal()
    assert ctx.sdk.reject(proposal_id, 'changed thesis') is True
    return _approve(ctx, proposal_id)


@path('claimed by another approver', success=False, flagged=False, status='APPROVED', requests=0, orders=0)
def _(ctx):
    # Another process holds the claim; its order may be on the wire right now.
    proposal_id = ctx.quantity_proposal()
    assert ctx.store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    return _approve(ctx, proposal_id)


@path('lost the claim race', success=False, flagged=False, status='APPROVED', requests=0, orders=0)
def _(ctx):
    proposal_id = ctx.quantity_proposal(SHOP, 'BUY', 12.0)
    real = ctx.store.try_transition
    raced = []

    def the_other_approver_claims_first(id, from_status, to_status, **kwargs):
        if (from_status, to_status) == ('PENDING', 'APPROVED') and not raced:
            raced.append(real(id, from_status, to_status))
        return real(id, from_status, to_status, **kwargs)

    ctx.store.try_transition = the_other_approver_claims_first
    attempt = _approve(ctx, proposal_id)
    assert raced == [True]
    return attempt


@path('already executed', success=False, flagged=False, status='EXECUTED', requests=0, orders=1)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    assert ctx.sdk.approve(proposal_id).is_success()
    return _approve(ctx, proposal_id)


# ---- B. failed between the claim and the wire --------------------------------

@path('catalogue unreachable', **_NEVER_SENT)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    ctx.rpc.faults['resolve_symbol'] = ConnectionError('trader_service unreachable')
    return _approve(ctx, proposal_id)


@path('pinned listing no longer resolves', **_NEVER_SENT)
def _(ctx):
    proposal_id = ctx.quantity_proposal(BHP_ADR, 'SELL', 15.0)
    ctx.rpc.catalogue = tuple(i for i in ctx.rpc.catalogue if i is not BHP_ADR)
    return _approve(ctx, proposal_id)


@path('metadata names a listing on another venue', **_NEVER_SENT)
def _(ctx):
    # Reviewed as the Sydney line (ASX, AUD); a writer of the store then names
    # the New York ADR. The stated venue and currency are requirements on the
    # listing: that conId does not meet them, and the refusal sent nothing.
    proposal_id = ctx.quantity_proposal(BHP, 'BUY', 40.0)
    ctx.store.update_metadata(proposal_id, {'con_id': BHP_ADR.con_id})
    return _approve(ctx, proposal_id)


@path('no usable price for an amount', **_NEVER_SENT)
def _(ctx):
    proposal_id = ctx.amount_proposal()
    ctx.rpc.quote = Quote(last=NAN, ask=-1.0, bid=0.0)
    return _approve(ctx, proposal_id)


@path('quote unreadable', **_NEVER_SENT)
def _(ctx):
    proposal_id = ctx.amount_proposal(ES_FUTURE, 'SELL', 900_000.0)
    ctx.rpc.faults['get_snapshot'] = TimeoutError('get_snapshot timed out')
    return _approve(ctx, proposal_id)


@path('fx rate missing', **_NEVER_SENT)
def _(ctx):
    proposal_id = ctx.amount_proposal(BHP, 'BUY', 80_000.0)
    ctx.rpc.fx = {key: value for key, value in FX.items() if key != 'AUD'}
    return _approve(ctx, proposal_id)


@path('fx table unreadable', **_NEVER_SENT)
def _(ctx):
    proposal_id = ctx.amount_proposal(SHOP, 'BUY', 80_000.0)
    ctx.rpc.faults['get_fx_rates'] = ConnectionError('trader_service unreachable')
    return _approve(ctx, proposal_id)


@path('amount below one contract', **_NEVER_SENT)
def _(ctx):
    # One AAPL call costs 100.00 x 0.92 x 100 = 9,200 in the account's currency.
    proposal_id = ctx.amount_proposal(AAPL_CALL, 'BUY', 9_199.0)
    return _approve(ctx, proposal_id)


@path('no size at all', **_NEVER_SENT)
def _(ctx):
    # What a failed or blocked auto-sizing leaves behind (see test_propose_sizer_wiring).
    proposal_id = ctx.store.add(TradeProposal(symbol='AMD', action='BUY', execution=ExecutionSpec(),
                                              metadata={'con_id': AMD.con_id}))
    return _approve(ctx, proposal_id)


@path('non-positive quantity', **_NEVER_SENT)
def _(ctx):
    # propose refuses these; a row written by anything else must still not trade.
    proposal_id = ctx.store.add(TradeProposal(symbol='NVDA', action='SELL', quantity=-5.0,
                                              execution=ExecutionSpec(), metadata={'con_id': NVDA.con_id}))
    return _approve(ctx, proposal_id)


@path('zero quantity', **_NEVER_SENT)
def _(ctx):
    proposal_id = ctx.store.add(TradeProposal(symbol='NVDA', action='SELL', quantity=0.0,
                                              execution=ExecutionSpec(), metadata={'con_id': NVDA.con_id}))
    return _approve(ctx, proposal_id)


@path('payload cannot be persisted before transport', **_NEVER_SENT)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    real = ctx.store.update_metadata

    def disk_full(id, extra):
        if 'submission_quantity' in extra:
            raise OSError('No space left on device')
        return real(id, extra)

    ctx.store.update_metadata = disk_full
    return _approve(ctx, proposal_id)


# ---- C. the trader answered (or did not) --------------------------------------

@path('placed', success=True, flagged=False, status='EXECUTED', requests=1, orders=1)
def _(ctx):
    return _approve(ctx, ctx.quantity_proposal(BHP, 'BUY', 40.0))


_SPLIT = {'reduction': {'status': 'SUBMITTED', 'quantity': 2.0, 'order_ids': [71]},
          'opening': {'status': 'SUBMITTED', 'quantity': 5.0, 'order_ids': [72]}}


def _split_reply(**kwargs):
    reply = SuccessFail.success(obj=[SimpleNamespace(orderId=71), SimpleNamespace(orderId=72)])
    reply.execution_outcome = dict(_SPLIT)
    return reply


@path('placed as a reduction and an opening', success=True, flagged=False, status='EXECUTED', requests=1,
      orders=None)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    ctx.rpc.place = _split_reply
    return _approve(ctx, proposal_id)


@path('refused cleanly by the trader', success=False, flagged=True, status='FAILED', requests=1, orders=0)
def _(ctx):
    proposal_id = ctx.quantity_proposal(BHP_ADR, 'BUY', 300.0)
    ctx.trader.refusal = 'Risk gate: position size 27,600 exceeds max_position_size_pct'
    return _approve(ctx, proposal_id)


@path('answered UNKNOWN by the trader', success=False, flagged=False, status='APPROVED', requests=1,
      orders=None)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    ctx.rpc.place = lambda **kwargs: SuccessFail.fail(
        error=f"UNKNOWN: intent {kwargs['client_intent_id']}: placement outcome could not be confirmed")
    return _approve(ctx, proposal_id)


_PARTIAL = {'reduction': {'status': 'SUBMITTED', 'quantity': 2.0, 'order_ids': [91]},
            'opening': {'status': 'REJECTED', 'quantity': 5.0, 'error': 'Opening authorization refused'}}


def _partial_reply(**kwargs):
    reply = SuccessFail.fail(error='PARTIAL: flip split: reduction 2 submitted, opening remainder refused')
    reply.obj = dict(_PARTIAL)
    return reply


@path('opening half refused, reduction placed', success=False, flagged=False, status='FAILED', requests=1,
      orders=None)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    ctx.rpc.place = _partial_reply
    return _approve(ctx, proposal_id)


@path('reply lost after the trader placed', success=False, flagged=False, status='APPROVED', requests=1,
      orders=1)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    ctx.rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))
    return _approve(ctx, proposal_id)


@path('request timed out on the way', success=False, flagged=False, status='APPROVED', requests=1, orders=0)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    ctx.rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
    return _approve(ctx, proposal_id)


@path('connection dropped during placement', success=False, flagged=False, status='APPROVED', requests=1,
      orders=1)
def _(ctx):
    proposal_id = ctx.quantity_proposal(SHOP, 'BUY', 12.0)
    ctx.rpc.lose_replies.append(ConnectionError('connection reset while reading the reply'))
    return _approve(ctx, proposal_id)


@path('receipt could not be recorded', success=False, flagged=False, status='APPROVED', requests=1, orders=1)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    real = ctx.store.try_transition

    def status_write_fails(id, from_status, to_status, **kwargs):
        if to_status == 'EXECUTED':
            raise OSError('status write failed')
        return real(id, from_status, to_status, **kwargs)

    ctx.store.try_transition = status_write_fails
    return _approve(ctx, proposal_id)


@path('split outcome could not be recorded', success=False, flagged=False, status='APPROVED', requests=1,
      orders=None)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    ctx.rpc.place = _split_reply
    real = ctx.store.update_metadata

    def outcome_write_fails(id, extra):
        if 'submission_outcome' in extra:
            raise OSError('outcome write failed')
        return real(id, extra)

    ctx.store.update_metadata = outcome_write_fails
    return _approve(ctx, proposal_id)


@path('final transition lost to another writer', success=False, flagged=False, status='FAILED', requests=1,
      orders=1, bug=_BUG_36, foreign_writer=True)
def _(ctx):
    # The order is placed; before approve records it, another writer retires
    # the claim (BUG-36's reject-in-flight is one way to get here).
    proposal_id = ctx.quantity_proposal(ES_FUTURE, 'SELL', 3.0)
    real = ctx.store.try_transition

    def another_writer_wins(id, from_status, to_status, **kwargs):
        if to_status == 'EXECUTED':
            assert real(id, 'APPROVED', 'FAILED', rejection_reason='another writer')
        return real(id, from_status, to_status, **kwargs)

    ctx.store.try_transition = another_writer_wins
    return _approve(ctx, proposal_id)


# ---- D. resume -----------------------------------------------------------------

def _claimed_but_never_on_the_wire(ctx: Ctx, **kwargs) -> int:
    """APPROVED with no persisted payload: the claimer died before transport."""
    proposal_id = ctx.quantity_proposal(**kwargs)
    assert ctx.store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    assert 'submission_quantity' not in ctx.store.get(proposal_id).metadata
    return proposal_id


def _reply_lost_after_placement(ctx: Ctx, **kwargs) -> int:
    proposal_id = ctx.quantity_proposal(**kwargs)
    ctx.rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))
    first = ctx.sdk.approve(proposal_id)
    assert not first.is_success() and len(ctx.trader.orders_for(proposal_id)) == 1
    assert ctx.store.get(proposal_id).status == 'APPROVED'
    return proposal_id


@path('resume: the claimer never reached the wire', success=True, flagged=False, status='EXECUTED',
      requests=1, orders=1)
def _(ctx):
    return _approve(ctx, _claimed_but_never_on_the_wire(ctx), resume=True)


@path('resume: never on the wire, catalogue unreachable', success=False, flagged=None,
      status=('FAILED', 'APPROVED'), requests=0, orders=0)
def _(ctx):
    # Nothing was ever persisted for transport, so nothing can have been sent:
    # FAILED / never-sent (today) is sound, and so would be leaving the claim.
    proposal_id = _claimed_but_never_on_the_wire(ctx)
    ctx.rpc.faults['resolve_symbol'] = ConnectionError('trader_service unreachable')
    return _approve(ctx, proposal_id, resume=True)


@path('resume: the first request never arrived', success=True, flagged=False, status='EXECUTED',
      requests=1, orders=1)
def _(ctx):
    proposal_id = ctx.quantity_proposal(BHP, 'BUY', 40.0)
    ctx.rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
    assert not ctx.sdk.approve(proposal_id).is_success()
    ctx.rpc.faults.clear()
    # Days later (the trader's stale-APPROVED warning is what prompts a resume):
    # a resume is not subject to the PENDING expiry rule.
    backdate(ctx.store, proposal_id, THREE_DAYS)
    return _approve(ctx, proposal_id, resume=True)


@path('resume: the first reply was lost', success=False, flagged=False, status='APPROVED', requests=1,
      orders=1)
def _(ctx):
    return _approve(ctx, _reply_lost_after_placement(ctx), resume=True)


@path('resume: the request never arrived and the trader refuses it', success=False, flagged=True,
      status='FAILED', requests=1, orders=0)
def _(ctx):
    # The resumed request is the first the trader sees. Its refusal is the
    # trader's OWN statement that the intent reserved no order ("the trader
    # states when an intent sent nothing ... approve carries it through"), so
    # here - unlike a refusal that proves nothing about an earlier attempt -
    # FAILED / never sent is the truth.
    proposal_id = ctx.quantity_proposal(BHP_ADR, 'BUY', 300.0)
    ctx.rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
    assert not ctx.sdk.approve(proposal_id).is_success()
    ctx.rpc.faults.clear()
    ctx.trader.refusal = 'Risk gate: daily loss limit reached'
    return _approve(ctx, proposal_id, resume=True)


@path('resume: reply was lost, catalogue now unreachable', success=False, flagged=False, status='APPROVED',
      requests=0, orders=1, bug=_BUG_35)
def _(ctx):
    proposal_id = _reply_lost_after_placement(ctx)
    ctx.rpc.faults['resolve_symbol'] = ConnectionError('trader_service unreachable')
    return _approve(ctx, proposal_id, resume=True)


@path('resume: reply was lost, resume refused before the journal is read', success=False, flagged=False,
      status='APPROVED', requests=1, orders=1, bug=_BUG_35)
def _(ctx):
    # The server's proposal authorization answers before the trader's intent
    # journal is consulted (trader_service_api.py: an APPROVED row past the TTL).
    proposal_id = _reply_lost_after_placement(ctx)
    ctx.rpc.place = lambda **kwargs: SuccessFail.fail(
        error=f"Opening authorization refused: proposal #{kwargs['proposal_id']} is older than "
              f'proposal_ttl_hours (24h) - re-propose with current prices')
    return _approve(ctx, proposal_id, resume=True)


@path('resume flag on a pending row', success=True, flagged=False, status='EXECUTED', requests=1, orders=1)
def _(ctx):
    return _approve(ctx, ctx.quantity_proposal(), resume=True)


@path('resume flag on an executed row', success=False, flagged=False, status='EXECUTED', requests=0, orders=1)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    assert ctx.sdk.approve(proposal_id).is_success()
    return _approve(ctx, proposal_id, resume=True)


@path('resume flag on a rejected row', success=False, flagged=None, status='REJECTED', requests=0, orders=0)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    assert ctx.sdk.reject(proposal_id) is True
    return _approve(ctx, proposal_id, resume=True)


@path('resume flag on a failed row', success=False, flagged=None, status='FAILED', requests=0, orders=0)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    ctx.trader.refusal = 'Risk gate: daily loss limit reached'
    assert not ctx.sdk.approve(proposal_id).is_success()
    ctx.trader.refusal = None
    return _approve(ctx, proposal_id, resume=True)


@path('resume flag on an expired row', success=False, flagged=None, status='EXPIRED', requests=0, orders=0)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    backdate(ctx.store, proposal_id, THREE_DAYS)
    ctx.sdk.expire_stale_proposals()
    return _approve(ctx, proposal_id, resume=True)


# --------------------------------------------------------------------------
# The table, row by row
# --------------------------------------------------------------------------

def _run(name: str, duckdb_path: str) -> tuple[Ctx, Attempt]:
    rpc = RecordingRpc()
    ctx = Ctx(make_sdk(duckdb_path, rpc, proposal_ttl_hours=TTL_HOURS), rpc)
    scenario, _expect = PATHS[name]
    return ctx, scenario(ctx)


def _rows():
    for name, (_scenario, expect) in PATHS.items():
        marks = [pytest.mark.xfail(strict=True, reason=expect.bug)] if expect.bug else []
        yield pytest.param(name, id=name.replace(' ', '_'), marks=marks)


@pytest.mark.parametrize('name', list(_rows()))
def test_return_path(name, tmp_duckdb_path):
    ctx, attempt = _run(name, tmp_duckdb_path)
    expect = PATHS[name][1]
    reply = attempt.reply
    row = ctx.store.get(attempt.proposal_id)
    at_broker = ctx.trader.orders_for(attempt.proposal_id)
    requests = sent(ctx.rpc)[attempt.requests_before:]

    assert reply.is_success() is expect.success, reply.error
    assert len(requests) == expect.requests, 'placement requests that left the SDK in this attempt'
    allowed = expect.status if isinstance(expect.status, tuple) else (expect.status,)
    assert (row.status if row else None) in allowed
    if expect.orders is not None:
        assert len(at_broker) == expect.orders
    if expect.flagged is not None:
        assert reply.not_submitted is expect.flagged, reply.error

    # The exact-flag rule, checked against the fake broker rather than the table:
    # "never sent" is never said beside an order, and never by a success.
    if reply.not_submitted:
        assert not at_broker and not reply.is_success()
    if reply.is_success():
        assert row.status == 'EXECUTED' and row.order_ids == reply.obj and reply.obj
        if expect.orders is not None:
            assert reply.obj == [order['order_id'] for order in at_broker]
    # FAILED is terminal and reads "this never traded": approve never writes it
    # beside an order unless the row itself carries the order ids.
    if row is not None and row.status == 'FAILED' and not row.order_ids and not expect.foreign_writer:
        assert not at_broker, 'FAILED with no order ids beside an order at the broker'


def test_every_return_statement_of_approve_is_in_the_table(tmp_path):
    """The table is exhaustive: every ``return`` in ``MMR.approve`` is executed
    by at least one of its rows. A new return path fails this test until a row
    says what it means for the flag and the status."""
    code = MMR.approve.__code__
    source = textwrap.dedent(inspect.getsource(MMR.approve))
    return_lines = {code.co_firstlineno + node.lineno - 1
                    for node in ast.walk(ast.parse(source)) if isinstance(node, ast.Return)}
    assert len(return_lines) >= 15, 'approve had 15 return statements when this table was written'

    monitoring = sys.monitoring
    tool = next(tool_id for tool_id in range(6) if monitoring.get_tool(tool_id) is None)
    executed: set[int] = set()
    monitoring.use_tool_id(tool, 'approve-return-paths')
    try:
        monitoring.register_callback(tool, monitoring.events.LINE,
                                     lambda _code, line: executed.add(line))
        monitoring.set_local_events(tool, code, monitoring.events.LINE)
        for index, name in enumerate(PATHS):
            _run(name, str(tmp_path / f'path_{index}.duckdb'))
    finally:
        monitoring.set_local_events(tool, code, 0)
        monitoring.register_callback(tool, monitoring.events.LINE, None)
        monitoring.free_tool_id(tool)

    unreached = sorted(return_lines - executed)
    assert not unreached, f'trader/sdk.py: return statements of approve no scenario reaches: lines {unreached}'


# --------------------------------------------------------------------------
# What the ambiguous paths leave behind
# --------------------------------------------------------------------------

def test_a_lost_reply_is_reported_unknown_and_the_claim_is_kept(tmp_duckdb_path):
    """The documented ambiguous case: the reply times out after the trader
    placed. The reply says UNKNOWN, the row stays APPROVED (never FAILED), the
    sized payload is already durable, and a plain re-approve sends nothing."""
    ctx, attempt = _run('reply lost after the trader placed', tmp_duckdb_path)
    assert 'UNKNOWN' in str(attempt.reply.error) and isinstance(attempt.reply.exception, TimeoutError)
    row = ctx.store.get(attempt.proposal_id)
    assert row.status == 'APPROVED' and row.order_ids == []
    (request,) = sent(ctx.rpc)
    assert row.metadata['submission_quantity'] == request['quantity'] == 7.0
    assert row.metadata['con_id'] == request['contract'].conId == NVDA.con_id

    again = ctx.sdk.approve(attempt.proposal_id)

    assert not again.is_success() and again.not_submitted is False
    assert len(sent(ctx.rpc)) == 1, 'a plain approve of an APPROVED row must not re-send'


@pytest.mark.parametrize('instrument, size', [
    (NVDA, dict(quantity=7.0)), (BHP_ADR, dict(amount=120_000.0)), (AAPL_CALL, dict(amount=250_000.0))],
    ids=['quantity', 'amount-stock', 'amount-option'])
def test_the_payload_is_durable_before_the_request_leaves(tmp_duckdb_path, instrument, size):
    """At the instant the request is on the wire the row already records the
    quantity and the conId that are being sent - so a retry after ANY outcome
    of that request can repeat it exactly. (Persisting only after a reply would
    leave an ambiguous submission to be re-sized at the next price.)"""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, 'BUY', **size, **instrument.hints)
    on_the_wire = []

    def read_the_row(request):
        row = sdk._proposal_store().get(proposal_id)
        on_the_wire.append((row.status, row.metadata.get('submission_quantity'), row.metadata.get('con_id')))

    rpc.before_place = read_the_row
    assert sdk.approve(proposal_id).is_success()

    (request,) = sent(rpc)
    assert on_the_wire == [('APPROVED', request['quantity'], instrument.con_id)]
    assert request['quantity'] >= 1


def test_a_split_placement_records_every_order_id_and_the_outcome(tmp_duckdb_path):
    ctx, attempt = _run('placed as a reduction and an opening', tmp_duckdb_path)
    row = ctx.store.get(attempt.proposal_id)
    assert attempt.reply.obj == [71, 72] == row.order_ids
    assert attempt.reply.execution_outcome == _SPLIT == row.metadata['submission_outcome']


def test_a_partial_flip_keeps_the_reduction_on_the_books(tmp_duckdb_path):
    """The opening half was refused, the reduction IS at the broker: the row is
    FAILED but carries the reduction's order ids, and nothing says never-sent."""
    ctx, attempt = _run('opening half refused, reduction placed', tmp_duckdb_path)
    row = ctx.store.get(attempt.proposal_id)
    assert row.order_ids == [91] and row.metadata['submission_outcome'] == _PARTIAL
    assert attempt.reply.obj == _PARTIAL and 'PARTIAL' in str(attempt.reply.error)


@pytest.mark.parametrize('name', ['receipt could not be recorded', 'split outcome could not be recorded'])
def test_a_bookkeeping_failure_after_placement_keeps_the_receipt_in_the_reply(tmp_duckdb_path, name):
    """The order is at the broker and the store write failed: the reply is
    UNKNOWN, it still names the order ids the trader returned, and the row is
    not moved to FAILED."""
    ctx, attempt = _run(name, tmp_duckdb_path)
    reply = attempt.reply
    assert 'UNKNOWN' in str(reply.error) and isinstance(reply.exception, OSError)
    if name == 'receipt could not be recorded':
        assert reply.obj == [order['order_id'] for order in ctx.trader.orders_for(attempt.proposal_id)]
    else:
        assert reply.obj == [71, 72] and reply.execution_outcome == _SPLIT
    assert ctx.store.get(attempt.proposal_id).order_ids == []


def test_a_resume_does_not_apply_the_pending_expiry_rule(tmp_duckdb_path):
    """An APPROVED row three days old is resumed, not expired: only PENDING
    rows age out (an APPROVED one may already have an order at the broker)."""
    ctx, attempt = _run('resume: the first request never arrived', tmp_duckdb_path)
    first, resumed = sent(ctx.rpc)
    assert resumed == first, 'the retry is the request that was lost'
    assert ctx.store.get(attempt.proposal_id).order_ids == attempt.reply.obj


def test_a_store_failure_at_any_point_never_makes_a_sent_order_read_never_sent(tmp_path):
    """Exhaustive over the store operations of one approval, with and without
    a split outcome to record: fail the k-th one (for every k) and look at
    what the caller is told.

      * If the request had not left the SDK: nothing is at the broker, and the
        caller gets an exception or a failure - never a success.
      * If it had: the reply is not flagged never-sent, is never an exception
        (the caller would lose the receipt), still names the order ids, and
        the row is not FAILED.
    """
    operations = ('get', 'try_transition', 'update_metadata', 'update_status', 'expire_stale')
    seen = {'before the wire': 0, 'after the wire': 0, 'no fault left': 0}
    for variant, place in (('plain', None), ('split', _split_reply)):
        for k in range(1, 10):
            rpc = RecordingRpc()
            rpc.place = place
            sdk = make_sdk(str(tmp_path / f'{variant}_{k}.duckdb'), rpc)
            proposal_id, _, _ = sdk.propose('BHP', 'SELL', quantity=25.0, **BHP.hints)
            store = sdk._proposal_store()
            calls = []

            def faulty(name, real):
                def operation(*args, **kwargs):
                    calls.append(name)
                    if len(calls) == k:
                        raise OSError(f'disk failure at store operation {k} ({name})')
                    return real(*args, **kwargs)
                return operation

            for name in operations:
                setattr(store, name, faulty(name, getattr(store, name)))
            try:
                reply = sdk.approve(proposal_id)
            except OSError:
                reply = None
            for name in operations:                           # read the row with a healthy store
                delattr(store, name)
            row = store.get(proposal_id)
            where = f'{variant} approval, store operation {k} of {calls}'

            if len(calls) < k:                                # no k-th operation: nothing failed
                assert reply is not None and reply.is_success() and row.status == 'EXECUTED', where
                seen['no fault left'] += 1
                break
            if not sent(rpc):
                assert reply is None or not reply.is_success(), where
                assert row.status in ('PENDING', 'APPROVED', 'FAILED') and row.order_ids == [], where
                seen['before the wire'] += 1
            else:
                assert reply is not None, f'{where}: raised out of approve after the request left'
                assert not reply.is_success() and reply.not_submitted is False, where
                assert 'UNKNOWN' in str(reply.error) and reply.obj, where
                assert row.status != 'FAILED', where
                seen['after the wire'] += 1
    assert seen == {'before the wire': 6, 'after the wire': 3, 'no fault left': 2}, seen


# --------------------------------------------------------------------------
# Which price sizes an amount, and what counts as a quantity
# --------------------------------------------------------------------------

@pytest.mark.parametrize('quote, sized_at', [
    (Quote(last=10.0, ask=12.0, bid=9.0), 10.0),       # the last trade when there is one
    (Quote(last=NAN, ask=12.0, bid=9.0), 12.0),        # ib_async's unset
    (Quote(last=-1.0, ask=12.0, bid=9.0), 12.0),       # IB's "no last"
    (Quote(last=0.0, ask=12.0, bid=9.0), 12.0),
    (Quote(last=None, ask=12.0, bid=9.0), 12.0),
    (Quote(last=-1.0, ask=NAN, bid=9.0), 9.0),         # then the bid
    (Quote(last=NAN, ask=-1.0, bid=9.0), 9.0),
    (Quote(last=0, ask=0, bid=9.0), 9.0),
], ids=['last', 'nan-last', 'minus-one-last', 'zero-last', 'none-last', 'bid-after-nan-ask',
        'bid-after-minus-one-ask', 'bid-after-zeros'])
def test_an_amount_is_sized_at_the_first_usable_of_last_ask_bid(tmp_duckdb_path, quote, sized_at):
    """IB's -1 / 0 / NaN "no quote" on one side does not fail the proposal and
    is never used as a price: sizing falls back to the next side that has one.

    That the LAST trade comes first is today's behaviour, not a decided
    specification (owner decision: an amount is not a ceiling at the price the
    order can pay - last 10.00 / ask 12.00 sends 130 shares, 1,435 at the ask
    for a 1,200 budget)."""
    rpc = RecordingRpc()
    rpc.quote = quote
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', amount=1_200.0, **BHP_ADR.hints)

    reply = sdk.approve(proposal_id)

    assert reply.is_success(), reply.error
    (request,) = sent(rpc)
    assert request['quantity'] == 1_200.0 // (sized_at * FX['USD'])
    assert request['contract'].conId == BHP_ADR.con_id


def test_a_limit_amount_proposal_is_sized_at_the_last_trade_not_at_its_limit(tmp_duckdb_path):
    """Today's behaviour, pinned so that changing it is a decision: a LIMIT 15
    amount proposal on a 10.00 stock is sized at 10.00 (owner decision 7: the
    order may then spend 1,794 of a 1,200 budget if it fills at its limit)."""
    rpc = RecordingRpc()
    rpc.quote = Quote(last=10.0, ask=10.02, bid=9.98)
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', amount=1_200.0, **BHP_ADR.hints,
                                    execution=ExecutionSpec(order_type='LIMIT', limit_price=15.0))

    assert sdk.approve(proposal_id).is_success()

    (request,) = sent(rpc)
    assert request['quantity'] == 130.0 and request['execution_spec']['limit_price'] == 15.0


@pytest.mark.parametrize('quantity', [-5.0, -0.0, 0.0, None])
def test_a_missing_or_non_positive_quantity_never_reaches_the_trader(tmp_duckdb_path, quantity):
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id = sdk._proposal_store().add(TradeProposal(
        symbol='ES', action='SELL', quantity=quantity, sec_type='FUT', execution=ExecutionSpec(),
        metadata={'con_id': ES_FUTURE.con_id}))

    reply = sdk.approve(proposal_id)

    assert sent(rpc) == [] and not reply.is_success() and reply.not_submitted is True
    assert 'No valid quantity or amount' in str(reply.error)
    assert sdk._proposal_store().get(proposal_id).status == 'FAILED'
