"""Which of approve's refusals before the claim say "nothing was sent": none.

``MMR.approve`` can refuse before it claims the row: the id is unknown, the row
is not PENDING, the row is PENDING and past its TTL, or another approver wins
the claim. A failure can carry ``not_submitted`` - "provably nothing was or
will be placed for this proposal" - and the AutoExecutor acts on it: a flagged
refusal is filed REJECTED (the instrument is free again; a close is retried and
its stop re-placed), an unflagged one UNKNOWN (the key stays reserved: no later
open, and for a close no retry and no stop).

None of the four is flagged, and that is BUG-51. An executor close whose
recorded proposal has expired or is gone stays UNKNOWN for good: no SELL, and -
because an active close blocks protective repair - no stop either. (Since the
owner's decisions 18 and 19 were built - fix unit D11 - that is so only while
the TRADER's journal holds no claim for the close. A close whose claim there
ended with no reserved order is filed as a refusal and attempted again, by
that journal and not by a flag: the first test of the last section.)

BUG-51 IS WITH THE OWNER. A repair was built on 2026-12-11 (the branch
``held/u05-with-bug51``), reviewed five times, and taken out of this tree. Its
rule: placement only ever follows the PENDING -> APPROVED claim on the row, so
the flag is set exactly where this store shows that no claim was ever made -

  * no such row;
  * the row is EXPIRED (reached from PENDING only), found so or expired by
    this very call - and then only if it READS as EXPIRED afterwards;

and nowhere else: a row that is APPROVED, EXECUTED, FAILED or REJECTED belongs
to another attempt or may have orders, and a lost claim race means another
approver may be placing under the same intent id at this moment
(``tests/test_auto_executor.py::test_native_competing_approval_remains_
pending_until_its_actual_receipt`` requires the unflagged answer there).

No review found that rule wrong. Each found one more thing that follows once
the executor files those two refusals REJECTED, as it files a refusal by the
trader: an opening goes out that is refused today, a protective order that is
kept today is cancelled, an exit of another owner that is sent today is
deferred behind the stop that is put back, and where the store's word is false
a second order is sent. That is more than a flag, and not this file's to
settle: ``tests/test_approve_exit_orders.py`` states each of those states as
it is TODAY and says what the repair as built makes of it.

This file is the same: what approve answers today, and what the executor then
does. Where the repair as built answers otherwise the test says so. Three
layers: the table of every row a refusal can meet at entry; two properties
(any unknown id; any proposal of any kind past any TTL); and what the missing
flag costs - the executor, against the real SDK, stores and Trader.
"""
from __future__ import annotations

import datetime as dt
import functools
import logging

import duckdb
import pandas as pd
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from approve_pipeline_fakes import (
    BHP, BHP_ADR, CATALOGUE, NVDA, SHOP, RecordingRpc, backdate, make_sdk, sent,
)
from test_auto_executor import TS, _freeze_clock, native_submit_owner  # noqa: F401  (fixtures)
from trader.common.reactivex import SuccessFail
from trader.objects import Action

TTL_HOURS = 24
THREE_DAYS = dt.timedelta(days=3)


# --------------------------------------------------------------------------
# The table: the row at entry x the flag
# --------------------------------------------------------------------------

def _pending(ctx, instrument=NVDA, side='SELL', quantity=7.0) -> int:
    proposal_id, _, _ = ctx.sdk.propose(instrument.symbol, side, quantity=quantity, **instrument.hints)
    return proposal_id


def _no_such_row(ctx):
    _pending(ctx)
    return 40_404


def _past_its_ttl(ctx):
    proposal_id = _pending(ctx)
    backdate(ctx.store, proposal_id, THREE_DAYS)
    return proposal_id


def _past_its_ttl_claimed_during_the_sweep(ctx):
    """An approver with another clock or TTL claims the row between this
    approval's read and its sweep; the sweep's compare-and-swap skips it."""
    proposal_id = _past_its_ttl(ctx)
    real = ctx.store.expire_stale

    def claimed_first(ttl, *args, **kwargs):
        assert ctx.store.try_transition(proposal_id, 'PENDING', 'APPROVED')
        return real(ttl, *args, **kwargs)

    ctx.store.expire_stale = claimed_first
    return proposal_id


def _past_its_ttl_deleted_during_the_sweep(ctx):
    proposal_id = _past_its_ttl(ctx)
    real = ctx.store.expire_stale

    def deleted_first(ttl, *args, **kwargs):
        assert ctx.store.delete(proposal_id)
        return real(ttl, *args, **kwargs)

    ctx.store.expire_stale = deleted_first
    return proposal_id


def _the_read_after_the_sweep_fails_once(store, error) -> list:
    """Arm ``store``: the first ``get`` after its next ``expire_stale`` raises
    ``error``; every other read answers. Returns the list that failure is
    recorded in (the id that was asked for)."""
    real_sweep, real_get = store.expire_stale, store.get
    swept, failed = [], []

    def sweep(ttl, *args, **kwargs):
        expired = real_sweep(ttl, *args, **kwargs)
        swept.append(True)
        return expired

    def get(proposal_id):
        if swept and not failed:
            failed.append(proposal_id)
            raise error
        return real_get(proposal_id)

    store.expire_stale, store.get = sweep, get
    return failed


def _past_its_ttl_and_unreadable_right_after_the_sweep(ctx):
    """The sweep expires the row, and the store cannot be read right after
    it: the next read fails. approve does not make that read - it answers the
    refusal as soon as it has swept - so ``ctx.unread`` stays empty. (The
    repair as built decides its flag by exactly that read.)"""
    proposal_id = _past_its_ttl(ctx)
    ctx.unread = _the_read_after_the_sweep_fails_once(ctx.store, OSError('database is locked'))
    return proposal_id


def _fresh_and_the_claim_is_lost(ctx):
    proposal_id = _pending(ctx, SHOP, 'BUY', 12.0)
    real = ctx.store.try_transition
    raced = []

    def the_other_approver_claims_first(id, from_status, to_status, **kwargs):
        if (from_status, to_status) == ('PENDING', 'APPROVED') and not raced:
            raced.append(real(id, from_status, to_status))
        return real(id, from_status, to_status, **kwargs)

    ctx.store.try_transition = the_other_approver_claims_first
    return proposal_id


def _approved_by_another(ctx):
    proposal_id = _pending(ctx)
    assert ctx.store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    return proposal_id


def _executed(ctx):
    proposal_id = _pending(ctx, BHP, 'BUY', 40.0)
    assert ctx.sdk.approve(proposal_id).is_success()
    return proposal_id


def _failed_by_a_clean_refusal(ctx):
    proposal_id = _pending(ctx, BHP_ADR, 'BUY', 300.0)
    ctx.rpc.trader.refusal = 'Risk gate: daily loss limit reached'
    assert ctx.sdk.approve(proposal_id).not_submitted is True
    ctx.rpc.trader.refusal = None
    return proposal_id


_PARTIAL = {'reduction': {'status': 'SUBMITTED', 'quantity': 2.0, 'order_ids': [91]},
            'opening': {'status': 'REJECTED', 'quantity': 5.0, 'error': 'Opening authorization refused'}}


def _failed_with_a_reduction_at_the_broker(ctx):
    """The opening half of a position-crossing order was refused; its
    reduction WAS placed. The row is FAILED and carries the reduction's ids."""
    proposal_id = _pending(ctx)

    def partial(**kwargs):
        reply = SuccessFail.fail(error='PARTIAL: flip split: reduction 2 submitted, opening remainder refused')
        reply.obj = dict(_PARTIAL)
        return reply

    ctx.rpc.place = partial
    assert not ctx.sdk.approve(proposal_id).is_success()
    ctx.rpc.place = None
    assert ctx.store.get(proposal_id).order_ids == [91]
    return proposal_id


def _rejected_while_pending(ctx):
    proposal_id = _pending(ctx)
    assert ctx.sdk.reject(proposal_id, 'changed thesis') is True
    return proposal_id


def _rejected_after_the_claim_beside_an_order(ctx):
    """The transition table allows APPROVED -> REJECTED. Here the claim's
    order is at the broker (its reply was lost) when another writer does it."""
    proposal_id = _pending(ctx)
    ctx.rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))
    assert not ctx.sdk.approve(proposal_id).is_success()
    assert len(ctx.rpc.trader.orders_for(proposal_id)) == 1
    ctx.store.update_status(proposal_id, 'REJECTED', rejection_reason='another writer')
    return proposal_id


def _expired(ctx):
    proposal_id = _past_its_ttl(ctx)
    assert [row['id'] for row in ctx.sdk.expire_stale_proposals()['expired']] == [proposal_id]
    return proposal_id


# name -> (the row at entry, flagged, the row afterwards, what the refusal says)
#
# No row is flagged today. For the three in NO_CLAIM_WAS_EVER_MADE this store
# itself shows that nothing was or will be placed, and they are the ones the
# repair as built flags (branch held/u05-with-bug51). The comment beside every
# other row says why not even that repair flags it; the rows marked TODAY'S
# ANSWER are refusals where nothing was sent in THIS scenario but the status
# alone does not show it (the row two lines down has the same status and an
# order). Unflagged is what approve answers, and it is stated for every row so
# that a change to it is a decision, not an accident.
ENTRY = {
    'no such row': (_no_such_row, False, None, 'not found'),                      # as built: True - nothing to claim
    'pending, past its ttl': (_past_its_ttl, False, 'EXPIRED', 'expired'),        # as built: True - swept by this call
    'pending, past its ttl, claimed by another approver during the sweep': (
        _past_its_ttl_claimed_during_the_sweep, False, 'APPROVED', 'expired'),    # that approver may place
    'pending, past its ttl, deleted during the sweep': (
        _past_its_ttl_deleted_during_the_sweep, False, None, 'expired'),          # does not read as EXPIRED
    'pending, past its ttl, the store unreadable right after the sweep': (
        _past_its_ttl_and_unreadable_right_after_the_sweep, False, 'EXPIRED', 'expired'),    # (no read is made)
    'pending, fresh, the claim lost to another approver': (
        _fresh_and_the_claim_is_lost, False, 'APPROVED', 'already claimed'),      # that approver may place
    'approved: another approver holds the claim': (
        _approved_by_another, False, 'APPROVED', 'is APPROVED, not PENDING'),     # its order may be in flight
    'executed': (_executed, False, 'EXECUTED', 'is EXECUTED, not PENDING'),       # an order exists
    'failed: refused cleanly by the trader': (
        _failed_by_a_clean_refusal, False, 'FAILED', 'is FAILED, not PENDING'),   # TODAY'S ANSWER
    'failed: the opening half refused, the reduction at the broker': (
        _failed_with_a_reduction_at_the_broker, False, 'FAILED', 'is FAILED, not PENDING'),    # an order exists
    'rejected while pending': (
        _rejected_while_pending, False, 'REJECTED', 'is REJECTED, not PENDING'),  # TODAY'S ANSWER
    'rejected after the claim, beside an order': (
        _rejected_after_the_claim_beside_an_order, False, 'REJECTED', 'is REJECTED, not PENDING'),    # an order exists
    'expired': (_expired, False, 'EXPIRED', 'is EXPIRED, not PENDING'),           # as built: True - from PENDING only
}
# The rows for which this store shows that no claim was ever made.
NO_CLAIM_WAS_EVER_MADE = ('no such row', 'pending, past its ttl', 'expired')
# With the resume flag set, an APPROVED row is not refused at all (it is a
# resume); every other row is refused exactly as without it.
_CASES = [(name, resume) for name in ENTRY for resume in (False, True)
          if not (resume and name == 'approved: another approver holds the claim')]


@pytest.mark.parametrize('name, resume', _CASES,
                         ids=[f"{name.replace(' ', '_')}{'-resume' if resume else ''}" for name, resume in _CASES])
def test_a_refusal_before_the_claim_sends_nothing_and_is_not_flagged(tmp_duckdb_path, name, resume):
    scenario, flagged, status_after, says = ENTRY[name]
    rpc = RecordingRpc()
    ctx = type('Ctx', (), {})()
    ctx.rpc, ctx.sdk = rpc, make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours=TTL_HOURS)
    ctx.store = ctx.sdk._proposal_store()
    proposal_id = scenario(ctx)
    requests_before, orders_before = len(sent(rpc)), list(rpc.trader.orders)
    seen_by_the_trader_before = len(rpc.trader.requests)

    reply = ctx.sdk.approve(proposal_id, resume=resume)

    assert not reply.is_success()
    assert reply.not_submitted is flagged, reply.error
    assert says in str(reply.error)
    unread = getattr(ctx, 'unread', None)
    if unread is not None:
        # approve made no read after its sweep: the one that was armed to fail
        # is still waiting, and it is this test's.
        assert unread == []
        with pytest.raises(OSError, match='database is locked'):
            ctx.store.get(proposal_id)
        assert unread == [proposal_id]
    row = ctx.store.get(proposal_id)
    assert (row.status if row else None) == status_after
    # A refusal before the claim sends nothing ...
    assert sent(rpc)[requests_before:] == [] and len(rpc.trader.requests) == seen_by_the_trader_before
    assert rpc.trader.orders == orders_before
    # ... and where the store shows that no claim was ever made, the trader
    # has never been asked to place the proposal: not by this attempt and not
    # by an earlier one. That much of "never sent" is true of those rows today.
    if name in NO_CLAIM_WAS_EVER_MADE:
        assert [request for request in rpc.trader.requests if request['proposal_id'] == proposal_id] == []
        assert rpc.trader.orders_for(proposal_id) == []


def test_no_refusal_before_the_claim_is_flagged_and_every_status_a_row_can_have_is_met():
    """The table above, read as the rule: no row is flagged. (BUG-51 is with
    the owner; with the repair as built - branch held/u05-with-bug51 - the
    flagged rows would be the three of NO_CLAIM_WAS_EVER_MADE, and no other.)"""
    assert {name for name, (_scenario, flagged, _status, _says) in ENTRY.items() if flagged} == set()
    assert set(NO_CLAIM_WAS_EVER_MADE) <= set(ENTRY)
    # Every status a row can have is met at entry, and a row that is no longer there.
    assert {status for _scenario, _flagged, status, _says in ENTRY.values()} == {
        None, 'APPROVED', 'EXECUTED', 'FAILED', 'REJECTED', 'EXPIRED'}


# --------------------------------------------------------------------------
# A stale row that another writer SETTLES while this approval sweeps
# --------------------------------------------------------------------------
#
# The table's "claimed during the sweep" row leaves the row APPROVED. The
# other writer can also be DONE by the time this approval has swept: an
# approver whose own TTL has not run out placed the order (EXECUTED) or was
# refused by the trader (FAILED), or an operator rejected the proposal
# (REJECTED). Unflagged today, like every refusal - and unflagged under the
# repair as built, whose rule is "flagged only if the row READS as EXPIRED"
# and not "unless it reads APPROVED", which says "never sent" beside the other
# approver's order. (The first review of that repair found the wrong rule
# passing every test here: tests/test_approve_return_paths.py and the table
# above leave such a row APPROVED, deleted or EXPIRED, never settled. Whatever
# is decided for BUG-51 meets these three cases first.)

_SETTLED = {     # how the other writer settles it -> what the row reads, the orders it left at the broker
    'another approver places the order': ('EXECUTED', 1),
    'another approver is refused by the trader': ('FAILED', 0),
    'an operator rejects it': ('REJECTED', 0),
}


@pytest.mark.parametrize('how', list(_SETTLED))
def test_a_stale_row_settled_by_another_writer_during_the_sweep_is_not_flagged(tmp_duckdb_path, how):
    status_after, orders_after = _SETTLED[how]
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours=TTL_HOURS)
    store = sdk._proposal_store()
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    backdate(store, proposal_id, THREE_DAYS)
    # The other writer: its own client on the same store and the same trader,
    # with a TTL under which the proposal is still fresh.
    other_rpc = RecordingRpc(trader=rpc.trader)
    other = make_sdk(tmp_duckdb_path, other_rpc, proposal_ttl_hours=24 * 365)
    real_sweep = store.expire_stale
    settled = []

    def settled_before_the_sweep(ttl, *args, **kwargs):
        if how == 'another approver places the order':
            settled.append(other.approve(proposal_id).is_success())
        elif how == 'another approver is refused by the trader':
            rpc.trader.refusal = 'Risk gate: daily loss limit reached'
            settled.append(other.approve(proposal_id).not_submitted)
            rpc.trader.refusal = None
        else:
            settled.append(other.reject(proposal_id, 'changed thesis'))
        return real_sweep(ttl, *args, **kwargs)

    store.expire_stale = settled_before_the_sweep

    reply = sdk.approve(proposal_id)

    assert settled == [True]
    assert not reply.is_success() and 'expired' in str(reply.error)
    assert reply.not_submitted is False, f'"never sent" said of a row that reads {status_after}'
    row = store.get(proposal_id)
    assert row.status == status_after and len(row.order_ids) == orders_after
    # This approval sent nothing; what is at the broker is the other approver's.
    assert sent(rpc) == []
    assert len(rpc.trader.orders_for(proposal_id)) == orders_after
    assert len(sent(other_rpc)) == (0 if how == 'an operator rejects it' else 1)


# --------------------------------------------------------------------------
# A stale row and a store that cannot be READ once the row has been swept
# --------------------------------------------------------------------------
#
# approve answers the expiry refusal as soon as it has swept: it does not read
# the row again. So a store that cannot be read at that moment (its lock-retry
# budget has run out, the file is unreachable) changes nothing - the same
# words, unflagged, no log line - and the read that would have failed is still
# waiting when approve has returned.
#
# It is stated because the repair as built (branch held/u05-with-bug51) decides
# its flag by exactly that second read. There the read is guarded: a row that
# cannot be read has not been shown to be EXPIRED, the refusal stays the plain,
# unflagged one, and a WARNING says what was swallowed. As first written it was
# not, and a store that failed at that moment turned the refusal into an
# exception out of approve: `mmr approve` crashed where it had printed
# "expired", and the AutoExecutor filed its close with the store's error and no
# close_failed record. Whatever is decided for BUG-51, these tests hold the
# refusal itself to being given whether or not that moment's store can be
# read. The same state end to end is in tests/test_approve_exit_orders.py;
# this is the reply itself.

_UNREADABLE = {
    'the database is locked': lambda: OSError('database is locked'),
    "the store's own error": lambda: duckdb.IOException('IO Error: Could not set lock on file "proposals.duckdb"'),
    'any other failure of the read': lambda: RuntimeError('connection closed'),
}


@pytest.mark.parametrize('resume', [False, True], ids=['first-approval', 'resume-flag'])
@pytest.mark.parametrize('why', list(_UNREADABLE))
def test_a_stale_row_is_refused_in_the_same_words_unflagged_when_the_store_cannot_be_read_after_the_sweep(
        tmp_duckdb_path, caplog, why, resume):
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours=TTL_HOURS)
    store = sdk._proposal_store()
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    backdate(store, proposal_id, THREE_DAYS)
    created = store.get(proposal_id).created_at
    calls_before = len(rpc.calls)
    error = _UNREADABLE[why]()
    failed = _the_read_after_the_sweep_fails_once(store, error)

    with caplog.at_level(logging.WARNING, logger='trader.sdk'):
        reply = sdk.approve(proposal_id, resume=resume)

    assert failed == [], 'approve read the row again after the sweep'
    # The refusal, word for word what it is when the store can be read ...
    assert not reply.is_success()
    assert str(reply.error) == (
        f'Proposal #{proposal_id} expired: created {created:%Y-%m-%d %H:%M}, older than proposal_ttl_hours (24h). '
        f'Re-propose with current prices.')
    assert reply.exception is None and reply.obj is None
    # ... unflagged, as every refusal before the claim is ...
    assert reply.not_submitted is False
    # ... and nothing is logged: there was nothing to swallow.
    assert [record for record in caplog.records if record.name == 'trader.sdk'] == []
    # Nothing was sent; the trader was not asked anything at all.
    assert rpc.calls[calls_before:] == [] and rpc.trader.requests == [] and rpc.trader.orders == []
    # The read that was armed to fail is still waiting: it is this test's.
    with pytest.raises(type(error)):
        store.get(proposal_id)
    assert failed == [proposal_id]
    # The sweep had done its work, as a store that answers again shows.
    row = store.get(proposal_id)
    assert row.status == 'EXPIRED' and row.order_ids == []

    # Asked again, the refusal names the row's status - and is unflagged too.
    # (BUG-51 is with the owner; with the repair as built - branch
    # held/u05-with-bug51 - this second refusal would carry the flag, and the
    # first one would not: its read after the sweep failed.)
    again = sdk.approve(proposal_id, resume=resume)

    assert not again.is_success() and again.not_submitted is False
    assert f'Proposal #{proposal_id} is EXPIRED, not PENDING' == str(again.error)
    assert rpc.calls[calls_before:] == []


class _NotAFailedRead(BaseException):
    """What is not an ``Exception``: an interrupt, an exit."""


def test_nothing_a_read_after_the_sweep_could_raise_ends_approve_because_there_is_no_such_read(tmp_duckdb_path):
    """The same store, with the read after the sweep armed to raise what is
    not an ``Exception`` - an interrupt, an exit. approve does not make the
    read, so it answers the refusal.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - that read is made and guarded for a read that
    FAILS only: this one would end approve, as it ends any call."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours=TTL_HOURS)
    store = sdk._proposal_store()
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    backdate(store, proposal_id, THREE_DAYS)
    failed = _the_read_after_the_sweep_fails_once(store, _NotAFailedRead())

    reply = sdk.approve(proposal_id)

    assert failed == [] and sent(rpc) == []
    assert not reply.is_success() and reply.not_submitted is False and 'expired' in str(reply.error)
    with pytest.raises(_NotAFailedRead):
        store.get(proposal_id)
    assert failed == [proposal_id]
    assert store.get(proposal_id).status == 'EXPIRED'


def test_a_stale_row_is_refused_in_those_words_unflagged_and_without_a_log_line(tmp_duckdb_path, caplog):
    """The control for the two tests above: the same approval with a store
    that answers throughout. The same words, unflagged, nothing logged.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - this refusal would carry the flag."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours=TTL_HOURS)
    store = sdk._proposal_store()
    proposal_id, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    backdate(store, proposal_id, THREE_DAYS)
    created = store.get(proposal_id).created_at

    with caplog.at_level(logging.WARNING, logger='trader.sdk'):
        reply = sdk.approve(proposal_id)

    assert not reply.is_success() and reply.not_submitted is False
    assert str(reply.error) == (
        f'Proposal #{proposal_id} expired: created {created:%Y-%m-%d %H:%M}, older than proposal_ttl_hours (24h). '
        f'Re-propose with current prices.')
    assert [record for record in caplog.records if record.name == 'trader.sdk'] == []


# --------------------------------------------------------------------------
# For all unknown ids; for all proposals past any TTL
# --------------------------------------------------------------------------

_SETTINGS = settings(max_examples=40, deadline=None,
                     suppress_health_check=[HealthCheck.too_slow])


@pytest.fixture(scope='module')
def store_path(tmp_path_factory):
    return str(tmp_path_factory.mktemp('refusal_flag') / 'proposals.duckdb')


@_SETTINGS
@given(proposal_id=st.integers(min_value=-10**6, max_value=10**9), resume=st.booleans())
def test_no_unknown_id_makes_one_rpc_call_and_its_refusal_is_not_flagged(store_path, proposal_id, resume):
    """For ALL ids the store does not hold: refused, and not one RPC call is
    made - there is nothing to resolve, size or place. The refusal is not
    flagged.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - it would be flagged, for every such id."""
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc, proposal_ttl_hours=TTL_HOURS)
    if sdk._proposal_store().get(proposal_id) is not None:
        return                                    # an id another example of this module created

    reply = sdk.approve(proposal_id, resume=resume)

    assert not reply.is_success() and reply.not_submitted is False
    assert f'#{proposal_id} not found' in str(reply.error)
    assert rpc.calls == []


@_SETTINGS
@given(instrument=st.sampled_from(CATALOGUE), side=st.sampled_from(['BUY', 'SELL']),
       size=st.one_of(st.integers(1, 900).map(lambda quantity: ('quantity', float(quantity))),
                      st.integers(150_000, 900_000).map(lambda amount: ('amount', float(amount)))),
       strategy=st.one_of(st.none(), st.sampled_from(['orb_bhp', 'rebalance:s2p'])),
       ttl_hours=st.sampled_from([0.5, 24, 24 * 30]),
       beyond=st.floats(min_value=0.02, max_value=24 * 365 * 3),      # hours past the TTL: a minute to three years
       resume=st.booleans())
def test_no_proposal_past_its_ttl_is_placed_and_neither_refusal_of_it_is_flagged(
        store_path, instrument, side, size, strategy, ttl_hours, beyond, resume):
    """For ALL proposals - any listing, side, sizing and writer - PENDING for
    longer than ANY configured TTL: approval expires the row and places
    nothing. Approving it again places nothing either. Neither refusal is
    flagged.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - both would be flagged."""
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc, proposal_ttl_hours=ttl_hours)
    metadata = {'strategy': strategy, 'client_intent_id': f'{strategy}:close:9'} if strategy else None
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, metadata=metadata, **dict([size]), **instrument.hints)
    store = sdk._proposal_store()
    backdate(store, proposal_id, dt.timedelta(hours=ttl_hours + beyond))

    first = sdk.approve(proposal_id, resume=resume)
    again = sdk.approve(proposal_id, resume=resume)

    for reply in (first, again):
        assert not reply.is_success() and reply.not_submitted is False, reply.error
    assert 'expired' in str(first.error) and 'is EXPIRED, not PENDING' in str(again.error)
    assert store.get(proposal_id).status == 'EXPIRED'
    assert sent(rpc) == [] and rpc.trader.requests == []


# --------------------------------------------------------------------------
# What the missing flag costs: the executor (real SDK, stores, Trader; fake
# broker)
# --------------------------------------------------------------------------

def _decisions(ctx) -> list:
    """The executor's decision rows: (action, decision, reason), oldest first."""
    return [tuple(row) for row in ctx.manager.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log WHERE strategy=? ORDER BY created',
        [ctx.owner], fetch='all')]


def _closes(ctx) -> list:
    return [(intent['status'], intent['payload'].get('proposal_id'), intent['payload'].get('order_ids'))
            for intent in ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='CLOSE')]


def _orders(ctx, action) -> list:
    return [trade for trade in ctx.server.placed if trade.order.action == action]


def _a_close_whose_first_attempt_provably_sent_nothing(ctx, monkeypatch):
    """Four shares owned; the close's first attempt is answered with a
    transient UNKNOWN from inside the trader (no order reserved). The executor
    keeps the proposal number and - once the trader affirms a retry is safe -
    resumes THAT proposal on its next pass."""
    ctx.manager._process_signal(ctx.work())
    entry, = ctx.server.placed
    ctx.fill(entry)
    ctx.manager.manage_positions()
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId)['quantity'] == 4
    real = ctx.server._place_expressive_order
    raised = []

    @functools.wraps(real)
    async def transient_once(*args, **kwargs):
        if not raised:
            raised.append(1)
            raise RuntimeError('UNKNOWN: cancellation coordination pending; no order submitted')
        return await real(*args, **kwargs)

    monkeypatch.setattr(ctx.server, '_place_expressive_order', transient_once)
    ctx.manager._process_signal(ctx.work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    closing, = ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='CLOSE')
    assert closing['status'] == 'UNKNOWN' and closing['payload']['proposal_id'] == 2
    assert ctx.proposals.get(2).status == 'APPROVED'
    assert ctx.sdk.execution_snapshot(intent_id=closing['intent_id'])['retry_safe'] is True
    assert _orders(ctx, 'SELL') == []
    return closing


@pytest.mark.parametrize('executor', ['the executor that sent it', 'a restarted executor'])
@pytest.mark.parametrize('how', ['gone', 'expired'])
def test_a_close_whose_recorded_proposal_is_gone_or_expired_is_filed_as_a_refusal_and_sold_once(
        native_submit_owner, monkeypatch, how, executor):  # noqa: F811
    """The state BUG-51 stranded: the proposal store no longer has the claimed
    row the close recorded (a store older than the executor's journal), or has
    it PENDING again and past its TTL (a store rewound to before the claim).

    Until owner decisions 18 and 19 were built (fix unit D11) every pass
    resumed the recorded proposal and was answered without the flag; the close
    was filed UNKNOWN again each time - one intent, one close_failed row a
    pass - and after five passes there was no SELL: the strategy still held
    its four shares (this test was ``..._stays_unknown_and_is_never_sent``).

    approve's answers are what they were: unflagged (decision 19, "drop
    BUG-51's inference from the proposal store"). What ends the state is the
    TRADER's journal: the close's first attempt reached it and its claim ended
    RETRYABLE with no reserved order ("open and close are resolved (the close
    retried) once the trader's journal shows the claim ended with no reserved
    order"). The resume is tried once, as before, and refused; on the next
    pass - in the process that sent the close, and after a restart - the
    attempt is filed REJECTED, the durable exit request moves to a new attempt
    under proposal 3, and exactly one SELL of the holding is sent.
    """
    ctx = native_submit_owner
    closing = _a_close_whose_first_attempt_provably_sent_nothing(ctx, monkeypatch)
    if how == 'gone':
        assert ctx.proposals.delete(2)
    else:
        long_ago = dt.datetime.now() - dt.timedelta(days=5)
        ctx.proposals.db.execute("UPDATE trade_proposals SET status = 'PENDING', created_at = ? WHERE id = 2",
                                 [long_ago], fetch='none')
    manager = ctx.manager
    if executor == 'a restarted executor':
        from trader.strategy.auto_executor import AutoExecutor
        manager = AutoExecutor(ctx.path, paper_trading=True, event_store=ctx.events,
                               cooldown_seconds=0, sdk_factory=lambda: ctx.sdk)
    try:
        manager.manage_positions()                  # the resume is tried, as it always was ...
        assert _orders(ctx, 'SELL') == []
        tried, = manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='CLOSE')
        assert (tried['intent_id'], tried['status']) == (closing['intent_id'], 'UNKNOWN')
        assert ('not found' if how == 'gone' else 'expired: created') in tried['payload']['error']
        for _pass in range(4):                      # ... and then the attempt is filed, and the close attempted again
            manager.manage_positions()

        sold, = _orders(ctx, 'SELL')
        assert float(sold.order.totalQuantity) == 4.0
        attempts = sorted(manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='CLOSE'),
                          key=lambda intent: intent['payload']['intent_created_at'])
        assert [(intent['status'], intent['payload'].get('proposal_id'), intent['payload'].get('order_ids'))
                for intent in attempts] == [('REJECTED', 2, None), ('WORKING', 3, [sold.order.orderId])]
        assert attempts[0]['intent_id'] == closing['intent_id']
        filed = attempts[0]['payload']['error']
        assert filed.startswith('nothing was sent for this close: proposal #2 is '
                                + ('no longer in the proposal store' if how == 'gone' else 'EXPIRED')
                                + " and cannot be resumed; the trader's journal shows its claim ended RETRYABLE "
                                  'with no reserved order')
        refusals = [reason for action, decision, reason in _decisions(ctx)
                    if (action, decision) == ('SELL', 'close_failed')]
        assert len(refusals) == 3, 'not one refusal for the first attempt, one for the resume and one for the filing'
        assert ('Proposal #2 not found' if how == 'gone' else 'Proposal #2 expired: created') in refusals[1]
        assert refusals[2] == filed
        assert [(p.id, p.status) for p in sorted(ctx.proposals.query(), key=lambda p: p.id)] == (
            [(1, 'EXECUTED'), (3, 'EXECUTED')] if how == 'gone'
            else [(1, 'EXECUTED'), (2, 'EXPIRED'), (3, 'EXECUTED')])

        ctx.fill(sold)
        manager.manage_positions()
        assert ctx.server.inventory == 100
        assert manager.state.open_position(ctx.owner, ctx.contract.conId) is None
    finally:
        if manager is not ctx.manager:
            manager.intents.journal.close()


@pytest.mark.parametrize('how', ['gone', 'expired'])
def test_an_opening_whose_proposal_is_gone_or_expired_keeps_its_key_and_no_later_signal_opens(
        native_submit_owner, monkeypatch, how):  # noqa: F811
    """The same refusal met by an OPENING: between the executor's propose and
    its approve the row is deleted, or is past its TTL by the store's clock.

    Unflagged, the opening is filed UNKNOWN although nothing was sent for it:
    the key stays reserved, and the next BUY signal is skipped ("unresolved
    execution intent reserves exposure"). Nothing reaches the trader or the
    broker for either signal.

    BUG-51 is with the owner; with the repair as built - branch
    held/u05-with-bug51 - the opening would be filed REJECTED and the next BUY
    signal would open the position, once (BUY 4, the account at 104).
    """
    ctx = native_submit_owner
    real_propose = ctx.sdk.propose
    proposed = []

    def propose_and_the_row_does_not_survive(**kwargs):
        result = real_propose(**kwargs)
        if not proposed:
            proposed.append(result[0])
            if how == 'gone':
                assert ctx.proposals.delete(result[0])
            else:
                backdate(ctx.proposals, result[0], THREE_DAYS)
        return result

    monkeypatch.setattr(ctx.sdk, 'propose', propose_and_the_row_does_not_survive, raising=False)
    ctx.manager._process_signal(ctx.work())

    opening, = ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='OPEN')
    assert opening['status'] == 'UNKNOWN' and opening['payload']['proposal_id'] == proposed[0]
    assert ctx.server.placed == [] and ctx.rpc_calls == [], 'nothing reached the trader for it'
    for _pass in range(3):
        ctx.manager.manage_positions()
    assert ctx.server.placed == []

    ctx.manager._process_signal(ctx.work(bar_ts=TS + pd.Timedelta(minutes=1)))
    for _pass in range(3):
        ctx.manager.manage_positions()

    assert ctx.server.placed == [] and ctx.rpc_calls == [], 'the second signal opened'
    assert _decisions(ctx)[-1] == ('BUY', 'skip', 'unresolved execution intent reserves exposure')
    assert [p.id for p in ctx.proposals.query()] == ([] if how == 'gone' else [1]), 'a second proposal was written'
    assert ctx.server.inventory == 100
    assert ctx.manager.state.open_position(ctx.owner, ctx.contract.conId) is None
    statuses = [intent['status'] for intent in
                ctx.manager.intents.all(strategy=ctx.owner, conid=ctx.contract.conId, kind='OPEN')]
    assert statuses == ['UNKNOWN']
