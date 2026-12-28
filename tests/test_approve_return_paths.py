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
have been sent for the proposal by this or an earlier attempt, and - once
approve has CLAIMED the proposal - it IS True whenever that is provable. Its
refusals BEFORE the claim (an unknown id, a proposal that is not PENDING or
has expired, a lost claim) are not flagged, by the owner's decision 19: see
below.

This file enumerates the return paths as a table (``PATHS``): one scenario per
way of returning, each driven through the real ``MMR.propose`` / ``approve``
and a real ``ProposalStore``, against a recording RPC seam and a trader that
claims each intent once (``tests/approve_pipeline_fakes.py``). The table is
shown to be complete by execution, twice over:

  * ``test_every_return_statement_of_approve_is_in_the_table`` runs it under
    ``sys.monitoring`` and fails if a ``return`` statement of ``approve`` was
    reached by no scenario - so a new way of returning cannot be added without
    stating what it means;
  * ``test_every_return_after_the_claim_is_reached_by_a_first_attempt_and_by_
    a_resume`` asks the same of each return statement that follows the claim,
    separately for a first approval and for a RESUME of an unresolved claim.
    The same statement means different things in the two: a first attempt
    that fails before the wire has provably sent nothing; a resume that fails
    anywhere may be standing beside the order an earlier attempt placed. A
    condition written INSIDE one of those statements ("... if resuming else
    ...") adds no return statement, and only a row that reaches the statement
    as a resume can see it.

Every proposal the table makes is for an order that is NOT the default one -
a limit, a bracket around it, good till a date - and each row holds every
request that left for its proposal, as a first attempt or as a resume, to that
order. With the default spec a retry that had lost its exit legs, or a
strategy's limit order sent at the market, would be the same request.

Rows that are false today are ``xfail(strict=True)``: BUG-35 (a failed RESUME
is filed never-sent beside the order the first attempt placed) and BUG-36 (a
lost final transition is reported as success). What such a row states that the
defect does NOT falsify - no request left, the row expired, the order count -
is asserted by a second, passing test (``test_what_a_known_defect_leaves_true``):
under the xfail alone those statements could break unnoticed.

BUG-51 - an unknown id and an expired proposal are refused without the flag -
IS DECIDED, AND IS NOT REPAIRED. The owner's decision 19 (2026-12-13): "One
mechanism: drop BUG-51's inference from the proposal store; keep the U19 line
narrowed to the direct path; both cases resolved by decision 18's journal rule
on the executor's next pass. held/u05-with-bug51 not used". Its rows were
strict xfails that expected the flag; they are plain rows now, and what they
expect is what approve answers: failed, NOT flagged, nothing asked of the
trader. The flag is read by the AutoExecutor, which files a flagged refusal
REJECTED, and five reviews of the repair as built each measured one more thing
that follows from that beyond the flag - an opening that goes out where it is
refused today, another owner's exit deferred behind the stop the executor then
puts back, a second order where the store's word is false. So the executor
files such a refusal UNKNOWN (the last section of this file), and what resolves
an UNKNOWN intent is the TRADER's journal, not approve's reading of its own
store. What that does NOT repair, so that it is not read as repaired: in these
very states approve never asked the trader, the trader holds no claim for the
intent, and no claim proves nothing - a strategy's close whose own proposal is
gone or has expired when it is approved stays UNKNOWN in the running process,
with no retry and no stop. What approve and the executor do in those states
is ``tests/test_approve_refusal_flag.py`` and
``tests/test_approve_exit_orders.py``.

(Of BUG-36's lost final transition the LOG line was
repaired on 2026-12-11 and the reply was not: an UNKNOWN answer made the
AutoExecutor skip its bar record and cooldown for such a close, so the reply
is a decision for the owner and its row is still ``xfail`` - joined by a row
that reaches the same loss as a resume, and by two ordinary rows for the loss
on the PARTIAL branch, whose reply never was a success. What the log says
then is ``tests/test_approve_unrecorded_submission.py``.)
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
    AAPL_CALL, AMD, BHP, BHP_ADR, CATALOGUE, ES_FUTURE, FX, NAN, NVDA, SHOP, Quote, RecordingRpc, backdate,
    execution_specs_for, executor_proposal, make_sdk, quote_each_listing, sent,
)
from trader.common.reactivex import SuccessFail
from trader.sdk import MMR
from trader.trading.proposal import ExecutionSpec, TradeProposal
from trader.trading.submission_outcome import CLOSE, OPEN, REJECTED, UNKNOWN, classify_submission

TTL_HOURS = 24
THREE_DAYS = dt.timedelta(days=3)


# --------------------------------------------------------------------------
# The table
# --------------------------------------------------------------------------

@dataclasses.dataclass
class Ctx:
    sdk: MMR
    rpc: RecordingRpc
    # proposal id -> the execution spec it was proposed (and so reviewed) with
    reviewed: dict = dataclasses.field(default_factory=dict)

    @property
    def store(self):
        return self.sdk._proposal_store()

    @property
    def trader(self):
        return self.rpc.trader

    def _propose(self, instrument, side, **kwargs) -> int:
        # Not the default order (at the market, no exit legs, DAY): a limit, a
        # bracket around it, good till a date. A request that had lost its exit
        # legs, its limit or its time in force would be the SAME dict as the
        # default spec; with this one it is another, and `_check` holds every
        # request of every row - first attempts and resumes - to it.
        kwargs.setdefault('execution', execution_specs_for(side, Quote().last)[4])
        proposal_id, _, _ = self.sdk.propose(instrument.symbol, side, **instrument.hints, **kwargs)
        self.reviewed[proposal_id] = kwargs['execution'].to_dict()
        return proposal_id

    def quantity_proposal(self, instrument=NVDA, side='SELL', quantity=7.0, **kwargs) -> int:
        return self._propose(instrument, side, quantity=quantity, **kwargs)

    def amount_proposal(self, instrument=AAPL_CALL, side='BUY', amount=250_000.0, **kwargs) -> int:
        return self._propose(instrument, side, amount=amount, **kwargs)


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
    # Which of the statements above the defect falsifies ('success', 'flagged',
    # 'status'). Everything else on the row is true today and is asserted by
    # test_what_a_known_defect_leaves_true.
    false_today: tuple = ()
    # The row was changed by ANOTHER writer mid-approval: what it reads then is
    # that writer's doing, and the ledger checks below do not apply to it.
    foreign_writer: bool = False

    def __post_init__(self):
        assert bool(self.bug) == bool(self.false_today), 'a defect row names what the defect falsifies'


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
# The submission is ambiguous: an order may be at the broker, by this attempt or
# an earlier one. Never flagged, and the claim is kept for reconciliation.
_AMBIGUOUS = dict(success=False, flagged=False, status='APPROVED')
# Refused before the claim, for a proposal that is unknown or has expired:
# failed, NOT flagged, nothing sent. This was BUG-51, and six strict xfails
# that expected the flag; the owner's decision 19 is that it is not repaired
# (the module docstring), so these are plain rows of what approve answers.
_UNFLAGGED_BEFORE_THE_CLAIM = dict(success=False, flagged=False, requests=0, orders=0)
_BUG_35 = dict(bug='BUG-35: a RESUME that fails before placement, or is refused cleanly, is filed FAILED / '
                   'never sent although the first attempt may have placed the order',
               false_today=('flagged', 'status'))
_BUG_36 = dict(bug='BUG-36 A, the reply - decision needed: new (U05 review; decide with N5 and U29). approve '
                   'reports plain success for an order the ledger does not show (the loss is logged at ERROR '
                   'since 2026-12-11). Answering UNKNOWN moves an AutoExecutor close onto the return that adopts '
                   'an order by its receipt, which records neither the bar nor the cooldown '
                   '(tests/test_approve_exit_orders.py)', false_today=('success',))
_STRATEGY = {'strategy': 'orb_bhp', 'client_intent_id': 'orb_bhp:open:7c1'}


# ---- A. refused before the claim ---------------------------------------------

@path('unknown id', status=None, **_UNFLAGGED_BEFORE_THE_CLAIM)
def _(ctx):
    ctx.quantity_proposal()
    return _approve(ctx, 40_404)


@path('pending past its ttl', status='EXPIRED', **_UNFLAGGED_BEFORE_THE_CLAIM)
def _(ctx):
    proposal_id = ctx.quantity_proposal()
    backdate(ctx.store, proposal_id, THREE_DAYS)
    return _approve(ctx, proposal_id)


@path("pending past its ttl: a strategy's amount-sized BUY", status='EXPIRED', **_UNFLAGGED_BEFORE_THE_CLAIM)
def _(ctx):
    # The age rule does not depend on who wrote the proposal, on its side or
    # on how it is sized: the other kind of proposal than the row above.
    proposal_id = ctx.amount_proposal(BHP, 'BUY', 80_000.0, metadata=dict(_STRATEGY))
    backdate(ctx.store, proposal_id, THREE_DAYS)
    return _approve(ctx, proposal_id)


@path('already expired', status='EXPIRED', **_UNFLAGGED_BEFORE_THE_CLAIM)
def _(ctx):
    proposal_id = ctx.quantity_proposal(BHP, 'BUY', 40.0)
    backdate(ctx.store, proposal_id, THREE_DAYS)
    assert [row['id'] for row in ctx.sdk.expire_stale_proposals()['expired']] == [proposal_id]
    return _approve(ctx, proposal_id)


def _reads_as_undated(ctx: Ctx, proposal_id: int) -> None:
    """The store hands this proposal out with no creation time (a store
    double: the column may not be empty, so no row written through the store
    reads that way). Every read is affected - approve's and the store's own
    sweep alike."""
    real = ctx.store._rows_to_proposals

    def undated(rows):
        proposals = real(rows)
        for proposal in proposals:
            if proposal.id == proposal_id:
                proposal.created_at = None
        return proposals

    ctx.store._rows_to_proposals = undated


@path('pending with no creation time', success=False, flagged=None, status='EXPIRED', requests=0, orders=0)
def _(ctx):
    # BUG-347. A proposal that cannot be dated cannot be shown to be fresh:
    # the expiry rule treats it as expired whenever a limit is set. The
    # refusal printed the creation time, and with none to print it raised a
    # TypeError out of approve - after the row had been expired. It is the
    # refusal a dated stale proposal gets. (No position on the flag: that is
    # BUG-51's question for the dated rows above, and the same answer applies.)
    proposal_id = ctx.quantity_proposal(BHP, 'SELL', 40.0)
    _reads_as_undated(ctx, proposal_id)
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


def _the_quotes_arrived_six_hours_ago(rpc: RecordingRpc) -> None:
    """Every quote of this world was received six hours ago: it is read, it has prices,
    and the server does not call it usable for an opening (owner decision 7)."""
    rpc.received = rpc.received - dt.timedelta(hours=6)


@path('a price between two steps of the exchange', **_NEVER_SENT)
def _(ctx):
    ctx.rpc.price_steps = [[0.0, 0.07]]                  # no price of the bracket is one of these, and `propose` notes it
    return _approve(ctx, ctx.quantity_proposal(BHP, 'BUY', 40.0))


@path('resume: a price between two steps is the first attempt\'s, and goes to IBKR', success=True, flagged=False, status='EXECUTED', requests=1, orders=1)
def _(ctx):
    ctx.rpc.price_steps = [[0.0, 0.07]]
    return _approve(ctx, _claimed_but_never_on_the_wire(ctx), resume=True)


@path('no quote an opening may be sized on', **_NEVER_SENT)
def _(ctx):
    # An amount whose entry does not reduce a position is sized only on a quote the
    # SERVER calls usable (get_opening_quote): otherwise nothing is sent, FAILED.
    proposal_id = ctx.amount_proposal(NVDA, 'BUY', 7_400.0)
    _the_quotes_arrived_six_hours_ago(ctx.rpc)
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


# Two listings share the ticker BHP, and each trades at a price of its own: the
# Sydney line at 41.00 AUD, the New York ADR at 55.00 USD. A snapshot request
# that names neither is answered 4.10 - a quote that belongs to no listing.
_SYDNEY = Quote(last=41.0, ask=41.05, bid=40.95)
_NEW_YORK = Quote(last=55.0, ask=55.1, bid=54.9)
_NO_LISTING = Quote(last=4.10, ask=4.11, bid=4.09)


def _each_bhp_listing_at_its_own_price(rpc: RecordingRpc) -> None:
    rpc.quotes.update({BHP.con_id: _SYDNEY, BHP_ADR.con_id: _NEW_YORK})
    rpc.quote = _NO_LISTING


@path('placed: an amount of one of two listings that share a ticker', success=True, flagged=False,
      status='EXECUTED', requests=1, orders=1)
def _(ctx):
    proposal_id = ctx.amount_proposal(BHP, 'BUY', 100_000.0)
    _each_bhp_listing_at_its_own_price(ctx.rpc)
    return _approve(ctx, proposal_id)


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


# BUG-180: the trader states what it filed for the request (``journal_status``)
# and approve reads that before any word of the refusal.

def _filed_unknown_in_other_words(**kwargs):
    reply = SuccessFail.fail(
        error=f"intent {kwargs['client_intent_id']}: the outcome of the placement could not be confirmed")
    reply.journal_status = 'UNKNOWN'
    return reply


@path('filed UNKNOWN by the trader in a text without the word', success=False, flagged=False,
      status='APPROVED', requests=1, orders=None)
def _(ctx):
    """An order may be working: never FAILED / never sent against the
    trader's own status, however the reply is worded."""
    proposal_id = ctx.quantity_proposal()
    ctx.rpc.place = _filed_unknown_in_other_words
    return _approve(ctx, proposal_id)


_BOOK_UNREADABLE = ('Risk gate: concentration unevaluable — UNKNOWN: working orders unreadable: the quantity '
                    'of a working order on this side cannot be read')


def _partial_reply_whose_refusal_holds_the_word(**kwargs):
    reply = SuccessFail.fail(error='PARTIAL: flip split: reduction 2 submitted, but the opening remainder of 5 '
                                   f'was refused: {_BOOK_UNREADABLE}')
    reply.obj = {'reduction': dict(_PARTIAL['reduction']),
                 'opening': {'status': 'REJECTED', 'quantity': 5.0, 'error': _BOOK_UNREADABLE}}
    reply.journal_status = 'PARTIAL'
    return reply


@path('opening half refused in words that hold UNKNOWN:, filed PARTIAL by the trader', success=False,
      flagged=False, status='FAILED', requests=1, orders=None)
def _(ctx):
    """The closing part is at the broker and the opening part was cleanly
    refused: FAILED with the closing order's ids, as for any other refusal of
    the opening part (it stayed APPROVED with no ids)."""
    proposal_id = ctx.quantity_proposal()
    ctx.rpc.place = _partial_reply_whose_refusal_holds_the_word
    return _approve(ctx, proposal_id)


def _the_same_reply_from_a_trader_that_states_no_status(**kwargs):
    reply = _partial_reply_whose_refusal_holds_the_word(**kwargs)
    reply.journal_status = None
    return reply


@path('opening half refused in words that hold UNKNOWN:, no status stated', success=False, flagged=False,
      status='APPROVED', requests=1, orders=None)
def _(ctx):
    """The control: a reply that states no status is read by its words,
    exactly as before."""
    proposal_id = ctx.quantity_proposal()
    ctx.rpc.place = _the_same_reply_from_a_trader_that_states_no_status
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
      orders=1, foreign_writer=True, **_BUG_36)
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


def _another_writer_retires_the_claim_first(ctx: Ctx, proposal_id: int, final_status: str) -> None:
    """The order is placed; before approve records it (its last compare-and-
    swap, to ``final_status``), another writer retires the claim."""
    real = ctx.store.try_transition
    retired = []

    def another_writer_wins(id, from_status, to_status, **kwargs):
        if (from_status, to_status) == ('APPROVED', final_status) and not retired:
            retired.append(real(id, 'APPROVED', 'FAILED', rejection_reason='another writer'))
        return real(id, from_status, to_status, **kwargs)

    ctx.store.try_transition = another_writer_wins


@path('opening half refused, reduction placed, final transition lost to another writer', success=False,
      flagged=False, status='FAILED', requests=1, orders=None, foreign_writer=True)
def _(ctx):
    # The same loss on the PARTIAL branch: the reduction is at the broker and
    # the row another writer retired does not carry its order ids.
    proposal_id = ctx.quantity_proposal()
    ctx.rpc.place = _partial_reply
    _another_writer_retires_the_claim_first(ctx, proposal_id, 'FAILED')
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
      requests=0, orders=1, **_BUG_35)
def _(ctx):
    proposal_id = _reply_lost_after_placement(ctx)
    ctx.rpc.faults['resolve_symbol'] = ConnectionError('trader_service unreachable')
    return _approve(ctx, proposal_id, resume=True)


@path('resume: reply was lost, resume refused before the journal is read', success=False, flagged=False,
      status='APPROVED', requests=1, orders=1, **_BUG_35)
def _(ctx):
    # The server's proposal authorization answers before the trader's intent
    # journal is consulted (trader_service_api.py: an APPROVED row past the TTL).
    proposal_id = _reply_lost_after_placement(ctx)
    ctx.rpc.place = lambda **kwargs: SuccessFail.fail(
        error=f"Opening authorization refused: proposal #{kwargs['proposal_id']} is older than "
              f'proposal_ttl_hours (24h) - re-propose with current prices')
    return _approve(ctx, proposal_id, resume=True)


# A resume whose OWN outcome is ambiguous. An order may be at the broker by an
# earlier attempt (the first four rows) or by the resume itself (the next
# three); in the eighth there is none, which the client cannot know. Every one
# of them: nothing says "never sent", and the claim is kept.

def _request_never_arrived(ctx: Ctx, **kwargs) -> int:
    """APPROVED and the payload durable, but the trader never saw the request."""
    proposal_id = ctx.quantity_proposal(**kwargs)
    ctx.rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
    first = ctx.sdk.approve(proposal_id)
    ctx.rpc.faults.clear()
    assert not first.is_success() and ctx.trader.orders_for(proposal_id) == []
    assert ctx.store.get(proposal_id).status == 'APPROVED'
    return proposal_id


@path('resume: an order is at the broker and the reply to the resume is lost', requests=1, orders=1, **_AMBIGUOUS)
def _(ctx):
    proposal_id = _reply_lost_after_placement(ctx)
    ctx.rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))
    return _approve(ctx, proposal_id, resume=True)


@path('resume: an order is at the broker and the resumed request never arrives', requests=1, orders=1,
      **_AMBIGUOUS)
def _(ctx):
    proposal_id = _reply_lost_after_placement(ctx, instrument=BHP, side='BUY', quantity=40.0)
    ctx.rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
    return _approve(ctx, proposal_id, resume=True)


@path('resume: an order is at the broker and the connection drops during the resume', requests=1, orders=1,
      **_AMBIGUOUS)
def _(ctx):
    proposal_id = _reply_lost_after_placement(ctx, instrument=SHOP, side='BUY', quantity=12.0)
    ctx.rpc.lose_replies.append(ConnectionError('connection reset while reading the reply'))
    return _approve(ctx, proposal_id, resume=True)


@path('resume: an order is at the broker and the resumed request cannot be sent', requests=1, orders=1,
      **_AMBIGUOUS)
def _(ctx):
    proposal_id = _reply_lost_after_placement(ctx)
    ctx.rpc.faults['place_expressive_order'] = ConnectionError('trader_service unreachable')
    return _approve(ctx, proposal_id, resume=True)


@path('resume: the resumed request is placed and its reply is lost', requests=1, orders=1, **_AMBIGUOUS)
def _(ctx):
    proposal_id = _request_never_arrived(ctx, instrument=ES_FUTURE, side='SELL', quantity=3.0)
    ctx.rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))
    return _approve(ctx, proposal_id, resume=True)


@path('resume: the resumed request is placed and the connection drops', requests=1, orders=1, **_AMBIGUOUS)
def _(ctx):
    proposal_id = _request_never_arrived(ctx, instrument=BHP_ADR, side='SELL', quantity=15.0)
    ctx.rpc.lose_replies.append(ConnectionError('connection reset while reading the reply'))
    return _approve(ctx, proposal_id, resume=True)


@path('resume: the resumed request is placed and its receipt cannot be recorded', requests=1, orders=1,
      **_AMBIGUOUS)
def _(ctx):
    proposal_id = _request_never_arrived(ctx)
    real = ctx.store.try_transition

    def status_write_fails(id, from_status, to_status, **kwargs):
        if to_status == 'EXECUTED':
            raise OSError('status write failed')
        return real(id, from_status, to_status, **kwargs)

    ctx.store.try_transition = status_write_fails
    return _approve(ctx, proposal_id, resume=True)


@path('resume: the resumed request is placed, final transition lost to another writer', success=False,
      flagged=False, status='FAILED', requests=1, orders=1, foreign_writer=True, **_BUG_36)
def _(ctx):
    # As for a first attempt: being a retry changes nothing about an order
    # that IS at the broker and a row that does not show it.
    proposal_id = _request_never_arrived(ctx, instrument=SHOP, side='BUY', quantity=12.0)
    _another_writer_retires_the_claim_first(ctx, proposal_id, 'EXECUTED')
    return _approve(ctx, proposal_id, resume=True)


@path('resume: the opening half is refused, the reduction placed, final transition lost to another writer',
      success=False, flagged=False, status='FAILED', requests=1, orders=None, foreign_writer=True)
def _(ctx):
    proposal_id = _request_never_arrived(ctx)
    ctx.rpc.place = _partial_reply
    _another_writer_retires_the_claim_first(ctx, proposal_id, 'FAILED')
    return _approve(ctx, proposal_id, resume=True)


@path('resume: nothing was placed and the resumed request never arrives either', requests=1, orders=0,
      **_AMBIGUOUS)
def _(ctx):
    # No order exists - which the client cannot know: a request that timed out
    # may be executing on the trader. Not flagged, and the claim is kept.
    proposal_id = _request_never_arrived(ctx)
    ctx.rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
    return _approve(ctx, proposal_id, resume=True)


@path('resume: the opening half is refused, the reduction placed', success=False, flagged=False,
      status='FAILED', requests=1, orders=None)
def _(ctx):
    proposal_id = _request_never_arrived(ctx)
    ctx.rpc.place = _partial_reply
    return _approve(ctx, proposal_id, resume=True)


# A resume of a claim that never reached the wire, refused before the wire for
# its size. As for the unreachable catalogue above: nothing was ever persisted
# for transport, so FAILED / never sent (today) is sound - and so would be
# leaving the claim. What is stated is that no request leaves.
_NEVER_ON_THE_WIRE = dict(success=False, flagged=None, status=('FAILED', 'APPROVED'), requests=0, orders=0)


@path('resume: never on the wire, no usable price for the amount', **_NEVER_ON_THE_WIRE)
def _(ctx):
    proposal_id = ctx.amount_proposal()
    assert ctx.store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    ctx.rpc.quote = Quote(last=NAN, ask=-1.0, bid=0.0)
    return _approve(ctx, proposal_id, resume=True)


@path('resume: never on the wire, no quote an opening may be sized on', **_NEVER_ON_THE_WIRE)
def _(ctx):
    proposal_id = ctx.amount_proposal(NVDA, 'BUY', 7_400.0)
    assert ctx.store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    _the_quotes_arrived_six_hours_ago(ctx.rpc)
    return _approve(ctx, proposal_id, resume=True)


@path('resume: never on the wire, amount below one contract', **_NEVER_ON_THE_WIRE)
def _(ctx):
    proposal_id = ctx.amount_proposal(AAPL_CALL, 'BUY', 9_199.0)
    assert ctx.store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    return _approve(ctx, proposal_id, resume=True)


@path('resume: never on the wire, no size at all', **_NEVER_ON_THE_WIRE)
def _(ctx):
    proposal_id = ctx.store.add(TradeProposal(symbol='AMD', action='BUY', execution=ExecutionSpec(),
                                              metadata={'con_id': AMD.con_id}))
    assert ctx.store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    return _approve(ctx, proposal_id, resume=True)


@path('resume flag on a pending row', success=True, flagged=False, status='EXECUTED', requests=1, orders=1)
def _(ctx):
    return _approve(ctx, ctx.quantity_proposal(), resume=True)


@path('resume flag on a stale pending row', status='EXPIRED', **_UNFLAGGED_BEFORE_THE_CLAIM)
def _(ctx):
    # The flag does not make a resume: only an APPROVED row - a claim somebody
    # holds - is exempt from the age rule. A row nobody ever claimed, three
    # days old, is expired like every other stale PENDING proposal, whatever
    # the caller asked for; nothing is claimed and nothing is sent.
    proposal_id = ctx.quantity_proposal(BHP_ADR, 'BUY', 300.0)
    backdate(ctx.store, proposal_id, THREE_DAYS)
    return _approve(ctx, proposal_id, resume=True)


@path("resume flag on a stale pending row: the executor's own close", status='EXPIRED',
      **_UNFLAGGED_BEFORE_THE_CLAIM)
def _(ctx):
    # The caller that asks to resume in production is a strategy's executor,
    # for a proposal it wrote itself (auto_executor.py::AutoExecutor._submit_intent).
    # The row above is an operator's proposal; this one is written argument for
    # argument the way the executor writes its close - signed with the
    # strategy's name, marked auto-executed, the conId pinned, its own intent
    # id - and it is three days old all the same: the flag exempts the
    # executor's own no more than anybody else's.
    proposal_id, _, _ = ctx.sdk.propose(**executor_proposal(SHOP, 'SELL', quantity=12.0, reason='time exit'))
    ctx.reviewed[proposal_id] = ExecutionSpec().to_dict()         # the executor's orders are plain market orders
    backdate(ctx.store, proposal_id, THREE_DAYS)
    return _approve(ctx, proposal_id, resume=True)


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


def _check(name: str, duckdb_path: str, *, leave_out: tuple = ()) -> None:
    """Run one row and hold it to its ``Expect`` - all of it, or all of it but
    the statements named in ``leave_out`` (what a known defect falsifies)."""
    ctx, attempt = _run(name, duckdb_path)
    expect = PATHS[name][1]
    reply = attempt.reply
    row = ctx.store.get(attempt.proposal_id)
    at_broker = ctx.trader.orders_for(attempt.proposal_id)
    requests = sent(ctx.rpc)[attempt.requests_before:]

    if 'success' not in leave_out:
        assert reply.is_success() is expect.success, reply.error
    assert len(requests) == expect.requests, 'placement requests that left the SDK in this attempt'
    # Whatever the row says about the outcome: every request that left for the
    # proposal, in this attempt or in an earlier one of the scenario, is for
    # the order it was reviewed with - its limit, its exit legs, its time in
    # force. (A row written straight into the store was never proposed; none
    # of those sends anything.)
    for request in sent(ctx.rpc):
        if request['proposal_id'] == attempt.proposal_id:
            assert request['execution_spec'] == ctx.reviewed.get(attempt.proposal_id), (
                f'a request left for another order than the one reviewed: {request["execution_spec"]}')
    if 'status' not in leave_out:
        allowed = expect.status if isinstance(expect.status, tuple) else (expect.status,)
        assert (row.status if row else None) in allowed
    if expect.orders is not None:
        assert len(at_broker) == expect.orders
    if expect.flagged is not None and 'flagged' not in leave_out:
        assert reply.not_submitted is expect.flagged, reply.error

    # The exact-flag rule, checked against the fake broker rather than the table:
    # "never sent" is never said beside an order, and never by a success.
    if 'flagged' not in leave_out:
        if reply.not_submitted:
            assert not at_broker and not reply.is_success()
    if 'success' not in leave_out:
        if reply.is_success():
            assert row.status == 'EXECUTED' and row.order_ids == reply.obj and reply.obj
            if expect.orders is not None:
                assert reply.obj == [order['order_id'] for order in at_broker]
    # FAILED is terminal and reads "this never traded": approve never writes it
    # beside an order unless the row itself carries the order ids.
    if 'status' not in leave_out:
        if row is not None and row.status == 'FAILED' and not row.order_ids and not expect.foreign_writer:
            assert not at_broker, 'FAILED with no order ids beside an order at the broker'


@pytest.mark.parametrize('name', list(_rows()))
def test_return_path(name, tmp_duckdb_path):
    _check(name, tmp_duckdb_path)


_DEFECT_ROWS = [name for name, (_scenario, expect) in PATHS.items() if expect.bug]


@pytest.mark.parametrize('name', _DEFECT_ROWS, ids=[name.replace(' ', '_') for name in _DEFECT_ROWS])
def test_what_a_known_defect_leaves_true(name, tmp_duckdb_path):
    """A row that is ``xfail`` for a defect still states things the defect does
    not touch: that no request left for a stale or unknown proposal, that the
    row expired, how many orders are at the broker. Under the xfail alone
    those could break and nothing would fail - an expired SELL that is placed
    after all fails its row "as expected". Here every statement of the row is
    asserted except the ones its defect falsifies (``Expect.false_today``);
    this test passes today and keeps passing when the defect is fixed."""
    _check(name, tmp_duckdb_path, leave_out=PATHS[name][1].false_today)


def _defect(reason: str) -> str:
    """The defect a row is parked for: the first ``BUG-nn`` its reason names
    (a reason that waits for the owner starts with 'decision needed: ...')."""
    start = reason.index('BUG-')
    return reason[start:start + 6]


def test_the_defect_rows_are_the_ones_this_file_knows():
    """So that a row cannot be parked under ``xfail`` without a second look."""
    assert {name: _defect(PATHS[name][1].bug) for name in _DEFECT_ROWS} == {
        'final transition lost to another writer': 'BUG-36',
        'resume: the resumed request is placed, final transition lost to another writer': 'BUG-36',
        'resume: reply was lost, catalogue now unreachable': 'BUG-35',
        'resume: reply was lost, resume refused before the journal is read': 'BUG-35',
    }


def _a_first_attempts_alone() -> set:
    """The one ``return`` after the claim that no resume makes, by its words: a price between two steps of the exchange is refused
    before anything is sent, and a resume may stand beside an order that the first attempt has sent (``if not resuming and``)."""
    source, first = inspect.getsourcelines(MMR.approve)
    found = {first + number for number, line in enumerate(source) if 'nothing was sent. {refused}' in line}
    assert len(found) == 1 and any('if not resuming and (refused :=' in line for line in source)
    return found


def _return_statements_of_approve() -> tuple[set, set]:
    """Line numbers of every ``return`` in ``MMR.approve``, and of those that
    follow the claim (they are the ones inside its ``try`` statement: the
    claim is the last thing before it)."""
    code = MMR.approve.__code__
    tree = ast.parse(textwrap.dedent(inspect.getsource(MMR.approve)))
    offset = code.co_firstlineno - 1

    def returns_in(node) -> set:
        return {offset + inner.lineno for inner in ast.walk(node) if isinstance(inner, ast.Return)}

    function = tree.body[0]
    (after_the_claim,) = [node for node in function.body if isinstance(node, ast.Try)]
    return returns_in(function), returns_in(after_the_claim)


def _reached_by_the_table(tmp_path, monkeypatch) -> set:
    """Run every row; return the ``(line, resuming)`` pairs at which
    ``MMR.approve`` executed a ``return`` statement.

    ``resuming`` is decided from OUTSIDE approve, for each call, before it
    runs: the call asked to resume and the row was APPROVED - an unresolved
    claim. (A resume flag on a row in any other state is not a resume.)
    """
    code = MMR.approve.__code__
    return_lines, _ = _return_statements_of_approve()
    real_approve = MMR.approve
    calls: list[bool] = []
    reached: set = set()

    def approve(self, proposal_id, approver_key=None, resume=False):
        row = self._proposal_store().get(proposal_id)
        calls.append(bool(resume and row is not None and row.status == 'APPROVED'))
        try:
            return real_approve(self, proposal_id, approver_key=approver_key, resume=resume)
        finally:
            calls.pop()

    def on_line(_code, line):
        if line in return_lines:
            reached.add((line, calls[-1]))

    monkeypatch.setattr(MMR, 'approve', approve)
    monitoring = sys.monitoring
    tool = next(tool_id for tool_id in range(6) if monitoring.get_tool(tool_id) is None)
    monitoring.use_tool_id(tool, 'approve-return-paths')
    try:
        monitoring.register_callback(tool, monitoring.events.LINE, on_line)
        monitoring.set_local_events(tool, code, monitoring.events.LINE)
        for index, name in enumerate(PATHS):
            _run(name, str(tmp_path / f'path_{index}.duckdb'))
    finally:
        monitoring.set_local_events(tool, code, 0)
        monitoring.register_callback(tool, monitoring.events.LINE, None)
        monitoring.free_tool_id(tool)
    return reached


@pytest.fixture(scope='module')
def reached(tmp_path_factory):
    """The ``(line, resuming)`` pairs the table reaches - run once for the module."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        return _reached_by_the_table(tmp_path_factory.mktemp('reach'), monkeypatch)


def test_every_return_statement_of_approve_is_in_the_table(reached):
    """The table is exhaustive: every ``return`` in ``MMR.approve`` is executed
    by at least one of its rows. A new return path fails this test until a row
    says what it means for the flag and the status."""
    return_lines, _ = _return_statements_of_approve()
    assert len(return_lines) >= 15, 'approve had 15 return statements when this table was written'

    unreached = sorted(return_lines - {line for line, _resuming in reached})
    assert not unreached, f'trader/sdk.py: return statements of approve no scenario reaches: lines {unreached}'


def test_every_return_after_the_claim_is_reached_by_a_first_attempt_and_by_a_resume(reached):
    """Every ``return`` that follows the claim is reached twice by the table:
    by a first approval, and by a resume of an unresolved claim. The two mean
    different things for the flag and the status, and a statement that tells
    them apart inside one ``return`` ("... if resuming else ...") is seen only
    by a row that gets there as a resume.

    One of them is a first attempt's alone (``_a_first_attempts_alone``), and
    the four returns before the claim cannot be reached by a resume at all
    (an unknown id; a row that is not PENDING and not being resumed; an
    expired PENDING row; a lost claim race), and are not asked to be."""
    return_lines, after_the_claim = _return_statements_of_approve()
    assert len(after_the_claim) >= 11 and len(return_lines - after_the_claim) == 4, (
        'approve had 4 return statements before its try statement and 11 inside it when this was written')

    missing = sorted((line, 'as a resume' if resuming else 'as a first attempt')
                     for line in after_the_claim for resuming in (False, True)
                     if (line, resuming) not in reached and not (resuming and line in _a_first_attempts_alone()))
    assert not missing, f'trader/sdk.py: return statements of approve after the claim that no row reaches: {missing}'
    before_the_claim_as_a_resume = sorted(line for line, resuming in reached
                                          if resuming and line not in after_the_claim)
    assert not before_the_claim_as_a_resume, (
        f'a resume returned before the claim (lines {before_the_claim_as_a_resume}): say what that means here')


# --------------------------------------------------------------------------
# What the expiry refusal says
# --------------------------------------------------------------------------

def test_an_undated_proposal_is_refused_in_the_stores_own_words(tmp_duckdb_path):
    """BUG-347. With no creation time to print, the refusal says what the
    store's own sweep says of such a row - "PENDING with no created_at" - and
    is otherwise the refusal a dated stale proposal gets. It raised
    ``TypeError: unsupported format string passed to NoneType.__format__``
    out of approve, after the row had been expired."""
    ctx, attempt = _run('pending with no creation time', tmp_duckdb_path)

    assert str(attempt.reply.error) == (
        f'Proposal #{attempt.proposal_id} expired: PENDING with no created_at (proposal_ttl_hours 24h). '
        f'Re-propose with current prices.')
    assert not attempt.reply.is_success() and attempt.reply.exception is None
    row = ctx.store.get(attempt.proposal_id)
    assert (row.status, row.rejection_reason) == ('EXPIRED', 'expired: PENDING with no created_at (ttl 24h)')
    assert sent(ctx.rpc) == [] and ctx.trader.requests == []


def test_a_dated_stale_proposal_is_refused_in_the_words_it_always_was(tmp_duckdb_path):
    """The control: the refusal of a proposal that has a creation time."""
    ctx, attempt = _run('pending past its ttl', tmp_duckdb_path)
    row = ctx.store.get(attempt.proposal_id)

    assert str(attempt.reply.error) == (
        f'Proposal #{attempt.proposal_id} expired: created {row.created_at:%Y-%m-%d %H:%M}, older than '
        f'proposal_ttl_hours (24h). Re-propose with current prices.')
    assert row.status == 'EXPIRED' and sent(ctx.rpc) == []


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


@pytest.mark.parametrize('size', [dict(quantity=3.0), dict(amount=250_000.0)], ids=['quantity', 'amount'])
@pytest.mark.parametrize('instrument', CATALOGUE, ids=[
    f'{instrument.symbol}:{instrument.sec_type}:{instrument.hints["exchange"] or "SMART"}' for instrument in CATALOGUE])
def test_the_contract_that_leaves_describes_the_listing_its_multiplier_included(tmp_duckdb_path, instrument, size):
    """The trader values an order with what the request's contract states
    about itself - the multiplier among it; it does not look the listing up
    (BUG-27). So the contract that leaves the SDK has to describe the listing
    that was resolved: three ES futures stated without their multiplier of 50
    would meet the concentration gate at a fiftieth of their size."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, 'BUY', **size, **instrument.hints)

    assert sdk.approve(proposal_id).is_success()

    (request,) = sent(rpc)
    contract = request['contract']
    assert (contract.conId, contract.symbol, contract.secType, contract.currency, contract.multiplier) == (
        instrument.con_id, instrument.symbol, instrument.sec_type, instrument.currency, instrument.multiplier)
    assert request['quantity'] >= 1


def test_a_split_placement_records_every_order_id_and_the_outcome(tmp_duckdb_path):
    ctx, attempt = _run('placed as a reduction and an opening', tmp_duckdb_path)
    row = ctx.store.get(attempt.proposal_id)
    assert attempt.reply.obj == [71, 72] == row.order_ids
    assert attempt.reply.execution_outcome == _SPLIT == row.metadata['submission_outcome']


@pytest.mark.parametrize('name', ['opening half refused, reduction placed',
                                  'resume: the opening half is refused, the reduction placed'])
def test_a_partial_flip_keeps_the_reduction_on_the_books(tmp_duckdb_path, name):
    """The opening half was refused, the reduction IS at the broker: the row is
    FAILED but carries the reduction's order ids, and nothing says never-sent
    - on a first approval and on a resume alike."""
    ctx, attempt = _run(name, tmp_duckdb_path)
    row = ctx.store.get(attempt.proposal_id)
    assert row.order_ids == [91] and row.metadata['submission_outcome'] == _PARTIAL
    assert attempt.reply.obj == _PARTIAL and 'PARTIAL' in str(attempt.reply.error)
    assert attempt.reply.not_submitted is False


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


def test_a_resume_whose_receipt_cannot_be_recorded_still_names_the_order(tmp_duckdb_path):
    """The same on a RESUME: the first request never arrived, the resumed one
    was placed, and the status write failed. The caller is told UNKNOWN and
    which order exists; nothing calls it never-sent because it was a retry."""
    ctx, attempt = _run('resume: the resumed request is placed and its receipt cannot be recorded', tmp_duckdb_path)
    reply = attempt.reply
    assert 'UNKNOWN' in str(reply.error) and isinstance(reply.exception, OSError)
    assert reply.not_submitted is False
    assert reply.obj == [order['order_id'] for order in ctx.trader.orders_for(attempt.proposal_id)] != []
    assert ctx.store.get(attempt.proposal_id).order_ids == []


@pytest.mark.parametrize('name, lost', [
    ('resume: an order is at the broker and the reply to the resume is lost', TimeoutError),
    ('resume: an order is at the broker and the resumed request never arrives', TimeoutError),
    ('resume: an order is at the broker and the connection drops during the resume', ConnectionError),
    ('resume: an order is at the broker and the resumed request cannot be sent', ConnectionError),
    ('resume: the resumed request is placed and its reply is lost', TimeoutError),
    ('resume: the resumed request is placed and the connection drops', ConnectionError),
    ('resume: nothing was placed and the resumed request never arrives either', TimeoutError),
])
def test_a_resume_that_gets_no_answer_is_reported_unknown_and_the_claim_is_kept(tmp_duckdb_path, name, lost):
    """A resume is the retry of an ambiguous submission; when the retry itself
    gets no answer the submission is as ambiguous as before. The reply says
    UNKNOWN and carries the transport error, the row is still APPROVED with no
    order ids, and the request the resume sent is the one the first attempt
    sent."""
    ctx, attempt = _run(name, tmp_duckdb_path)
    reply = attempt.reply
    assert 'UNKNOWN' in str(reply.error) and type(reply.exception) is lost
    assert reply.not_submitted is False and not reply.is_success()
    row = ctx.store.get(attempt.proposal_id)
    assert row.status == 'APPROVED' and row.order_ids == []
    first, resumed = sent(ctx.rpc)
    assert resumed == first, 'the retry is the request that was first sent'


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


def test_a_store_failure_during_a_resume_never_makes_a_sent_order_read_never_sent(tmp_path):
    """The same sweep over a RESUME. The first request never arrived, so the
    resume is the attempt the trader places; fail its k-th store operation,
    for every k, with and without a split outcome to record.

      * Before the resumed request left the SDK: no order exists, and the
        caller gets an exception or a failure - never a success.
      * After it left: the order is at the broker. The reply is not flagged
        never-sent (being a retry proves nothing about what was sent), is not
        an exception, still names the order ids, and the row is not FAILED.
    """
    operations = ('get', 'try_transition', 'update_metadata', 'update_status', 'expire_stale')
    seen = {'before the wire': 0, 'after the wire': 0, 'no fault left': 0}
    for variant, place in (('plain', None), ('split', _split_reply)):
        for k in range(1, 10):
            rpc = RecordingRpc()
            sdk = make_sdk(str(tmp_path / f'{variant}_{k}.duckdb'), rpc)
            proposal_id, _, _ = sdk.propose('BHP', 'SELL', quantity=25.0, **BHP.hints)
            rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
            assert not sdk.approve(proposal_id).is_success()
            rpc.faults.clear()
            rpc.place = place
            store = sdk._proposal_store()
            assert store.get(proposal_id).status == 'APPROVED' and len(sent(rpc)) == 1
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
                reply = sdk.approve(proposal_id, resume=True)
            except OSError:
                reply = None
            for name in operations:                           # read the row with a healthy store
                delattr(store, name)
            row = store.get(proposal_id)
            at_broker = rpc.trader.orders_for(proposal_id)
            where = f'{variant} resume, store operation {k} of {calls}'

            if len(calls) < k:                                # no k-th operation: nothing failed
                assert reply is not None and reply.is_success() and row.status == 'EXECUTED', where
                seen['no fault left'] += 1
                break
            if len(sent(rpc)) == 1:                           # only the first attempt's request ever left
                assert reply is None or not reply.is_success(), where
                assert not at_broker and row.order_ids == [], where
                seen['before the wire'] += 1
            else:
                assert reply is not None, f'{where}: raised out of approve after the request left'
                assert not reply.is_success() and reply.not_submitted is False, where
                assert 'UNKNOWN' in str(reply.error) and reply.obj, where
                assert row.status != 'FAILED', where
                seen['after the wire'] += 1
    assert seen == {'before the wire': 4, 'after the wire': 3, 'no fault left': 2}, seen


# --------------------------------------------------------------------------
# Which price sizes an amount, and what counts as a quantity
# --------------------------------------------------------------------------

def test_an_amount_is_sized_at_the_quote_of_the_listing_that_is_traded(tmp_duckdb_path):
    """Two listings share the ticker BHP and each has a price of its own: the
    Sydney line 41.00 AUD, the New York ADR 55.00 USD. An amount of 100,000 in
    the account's currency is 3,998 Sydney shares (41.00 x 0.61 = 25.01 each)
    or 1,976 ADRs (55.00 x 0.92 = 50.60 each) - sized at the quote of the
    listing that is traded, in that listing's currency.

    Sized from the other listing's quote the order is thousands of shares
    off; sized from the answer to a request that names no listing (4.10) it is
    39,984 Sydney shares - a million for a budget of a hundred thousand."""
    ctx, attempt = _run('placed: an amount of one of two listings that share a ticker', tmp_duckdb_path)
    (sydney,) = sent(ctx.rpc)
    assert (sydney['contract'].conId, sydney['quantity']) == (BHP.con_id, 3_998.0)
    assert 3_998 * 41.0 * FX['AUD'] <= 100_000.0 < 3_999 * 41.0 * FX['AUD']

    adr = ctx.amount_proposal(BHP_ADR, 'SELL', 100_000.0)
    assert ctx.sdk.approve(adr).is_success()

    _, new_york = sent(ctx.rpc)
    assert (new_york['contract'].conId, new_york['quantity']) == (BHP_ADR.con_id, 1_976.0)
    assert 1_976 * 55.0 * FX['USD'] <= 100_000.0 < 1_977 * 55.0 * FX['USD']


@pytest.mark.parametrize('listing, shares', [(BHP, 3_998.0), (BHP_ADR, 1_976.0)], ids=['Sydney', 'New York'])
def test_an_amount_that_states_no_currency_is_sized_in_its_listings_own(tmp_duckdb_path, listing, shares):
    """A proposal may pin its listing by conId and state neither venue nor
    currency (the shape a strategy's proposal has). The amount is then
    converted at the rate of the currency the LISTING trades in - the Sydney
    line in AUD, the ADR in USD - never at a rate of one, and never refused
    for want of a currency the listing itself carries."""
    rpc = RecordingRpc()
    _each_bhp_listing_at_its_own_price(rpc)
    sdk = make_sdk(tmp_duckdb_path, rpc)
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', amount=100_000.0, sec_type='STK',
                                    metadata={'con_id': listing.con_id, 'strategy': 'orb_bhp'})
    assert sdk._proposal_store().get(proposal_id).currency in ('', None)

    reply = sdk.approve(proposal_id)

    assert reply.is_success(), reply.error
    (request,) = sent(rpc)
    assert (request['contract'].conId, request['contract'].currency, request['quantity']) == (
        listing.con_id, listing.currency, shares)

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
    for a 1,200 budget).

    The quote is the ADR's own: the other listings, and a request that names
    none, answer with other prices (``quote_each_listing``)."""
    rpc = RecordingRpc()
    quote_each_listing(rpc, BHP_ADR, quote)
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
    quote_each_listing(rpc, BHP_ADR, Quote(last=10.0, ask=10.02, bid=9.98))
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


# --------------------------------------------------------------------------
# Decision 19: how the executor files a refusal before the claim
# --------------------------------------------------------------------------

# The rows that were BUG-51's: the four the defect was registered with, and the
# same return reached with the resume flag set (the caller that sets it in
# production is the AutoExecutor).
_REFUSED_BEFORE_THE_CLAIM = (
    'unknown id',
    'pending past its ttl',
    "pending past its ttl: a strategy's amount-sized BUY",
    'already expired',
    'resume flag on a stale pending row',
    "resume flag on a stale pending row: the executor's own close",
)


@pytest.mark.parametrize('name', _REFUSED_BEFORE_THE_CLAIM,
                         ids=[name.replace(' ', '_') for name in _REFUSED_BEFORE_THE_CLAIM])
def test_the_executor_files_a_refusal_before_the_claim_unknown(name, tmp_duckdb_path):
    """What the owner's decision 19 keeps, as a table over the rows that were
    BUG-51's. approve refuses an unknown id and an expired proposal without
    asking the trader anything and WITHOUT the statement that nothing was
    sent; the AutoExecutor, which reads a failed reply by that statement and
    otherwise by its words (auto_executor.py::AutoExecutor._submit_intent,
    through submission_outcome.py::classify_submission), files the attempt
    UNKNOWN - an opening and a close alike. Neither refusal has a word of
    refusal in it ("not found", "expired"), so the flag is the one thing that
    would file it REJECTED: the control. That inference - "the proposal store
    shows no claim, so nothing was sent" - is the one the decision drops. An
    UNKNOWN intent is resolved by the trader's journal on the executor's next
    pass where the trader holds a claim for it; here it holds none (no RPC
    call was made), and the intent stays UNKNOWN in the running process.
    Through the real executor, stores and Trader: tests/test_approve_refusal_flag.py."""
    rpc = RecordingRpc()
    ctx = Ctx(make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours=TTL_HOURS), rpc)
    approve = ctx.sdk.approve
    asked_of_the_trader: list[list] = []

    def recorded(proposal_id, **kwargs):
        before = len(rpc.calls)
        try:
            return approve(proposal_id, **kwargs)
        finally:
            asked_of_the_trader.append(rpc.calls[before:])

    ctx.sdk.approve = recorded
    scenario, _expect = PATHS[name]
    reply = scenario(ctx).reply

    assert not reply.is_success() and reply.not_submitted is False, reply.error
    assert asked_of_the_trader[-1] == [], 'the refusal asked the trader something'
    words = str(reply.error)
    for kind in (OPEN, CLOSE):
        # The facts as _submit_intent hands them over: approval began, a reply
        # came back (nothing raised), its words, its flag, no order recovered.
        flag = reply.not_submitted is True
        assert classify_submission(kind, True, False, words, flag, False) == UNKNOWN, (kind, words)
        assert classify_submission(kind, True, False, words, True, False) == REJECTED, (
            f'{kind}: the flag is not what decides the filing of {words!r}')


# --------------------------------------------------------------------------
# The trader's own status is read before the words (BUG-180)
# --------------------------------------------------------------------------

def test_a_partial_flip_the_trader_filed_keeps_the_reduction_on_the_books_whatever_the_refusal_says(
        tmp_duckdb_path):
    """The refusal of the opening part holds 'UNKNOWN:' (the working orders
    could not be read). The trader filed the request PARTIAL: the row is
    FAILED and carries the closing order's id, as for any other refusal of
    the opening part. It stayed APPROVED with no order id."""
    ctx, attempt = _run('opening half refused in words that hold UNKNOWN:, filed PARTIAL by the trader',
                        tmp_duckdb_path)
    row = ctx.store.get(attempt.proposal_id)
    assert row.status == 'FAILED' and row.order_ids == [91]
    assert row.metadata['submission_outcome']['reduction'] == _PARTIAL['reduction']
    assert 'UNKNOWN:' in str(attempt.reply.error) and attempt.reply.not_submitted is False


def test_a_reply_the_trader_filed_unknown_is_never_answered_never_sent(tmp_duckdb_path):
    """Its text does not hold the word: the status decides. The proposal
    stays APPROVED for reconciliation and the reply is the trader's own."""
    ctx, attempt = _run('filed UNKNOWN by the trader in a text without the word', tmp_duckdb_path)
    assert ctx.store.get(attempt.proposal_id).status == 'APPROVED'
    assert 'UNKNOWN:' not in str(attempt.reply.error)
    assert attempt.reply.journal_status == 'UNKNOWN' and attempt.reply.not_submitted is False
