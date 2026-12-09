"""SPEC: the expressive order path opens exposure only with authority, and never
needs any to reduce.

WHY THIS FILE EXISTS
    ``place_expressive_order`` is the path `approve`, the AutoExecutor and the
    emergency close use - the path the automation trades on. The two
    properties that guard a proposal requirement ("no opening quantity gets
    through; a reduction is never blocked") were written for the direct path
    only (``test_proposal_gate_split.py``). Here the same decision is spread
    over four places - the RPC handler works out ``allow_open``, the Trader
    wrapper forwards it, the flip branch hands it to the split, and two lines
    act on it - and nothing said what the four must add up to. Each of these
    left every test green (assessment of 2026-12-10, gap register G10):

      * the handler, the wrapper or the flip branch passing ``allow_open=True``;
      * the opening half of a crossing order placed regardless;
      * the refusal of an opening order that may not open, removed;
      * and in the OTHER direction: refusing every request that names no
        approved proposal, closes included; refusing a crossing order whole.

WHAT IS PINNED
    Through the real RPC handlers, Trader (durable intent journal), splitter,
    executioner and risk gate (``order_paths_world``), with every other gate
    open so that an unauthorised open WOULD reach the broker:

      A. For every caller that has no authority to open - the RPC with
         approval required and no proposal, or one that does not authorise;
         a server-side caller that forbids opening; an order placed while the
         durable journal cannot be written; the emergency close - and for a
         position that may change between that caller's read and the
         server's:
           * no share that opens exposure against the position the server
             acts on reaches the broker;
           * every share that reduces by both readings does.
      B. With authority - no requirement, or an APPROVED proposal for exactly
         this order - the same orders are placed whole. Without B, A would be
         satisfied by a path that cannot open at all.

    The two halves of A hold each other up: the first alone is met by refusing
    everything (which strands exits), the second alone by the defects above.

    WHICH proposals authorise is not this file's subject (the match has its
    own spec); a handful of clearly unauthorising ones stand for the class.
    Examples are derandomised: two runs execute the same cases.
"""
import asyncio
import datetime as dt
import sqlite3
from unittest.mock import MagicMock, patch

import pytest
from hypothesis import given, settings, strategies as st

from order_paths_world import (
    QUOTES, WorldBroken, actions, execution, instruments, option, positions, quantities, reducible, server,
    shares_sent, stock)
from trader.data.proposal_expiry import proposal_ttl
from trader.data.proposal_store import ProposalStore
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.proposal import ExecutionSpec, TradeProposal

_SETTINGS = settings(max_examples=300, deadline=None, derandomize=True)
_OWNERS = st.sampled_from(['proposal', 'orb_audit'])     # the operator's approve; a strategy's executor


# --------------------------------------------------------------------------- proposals

_STATUS_PATHS = {'PENDING': [], 'APPROVED': ['APPROVED'], 'REJECTED': ['REJECTED'], 'EXPIRED': ['EXPIRED'],
                 'FAILED': ['APPROVED', 'FAILED'], 'EXECUTED': ['APPROVED', 'EXECUTED']}


def _store_proposal(trader, contract, action, quantity, owner, *, status='APPROVED', differing=None, entry=None):
    """Store a proposal for exactly this order - except in the fields ``differing`` gives - and
    walk it to ``status``."""
    metadata = {'con_id': contract.conId}
    if owner != 'proposal':
        metadata['strategy'] = owner
    fields = dict(symbol=contract.symbol, action=action, quantity=quantity, sec_type=contract.secType,
                  metadata=metadata)
    if entry is not None:
        fields['execution'] = ExecutionSpec.from_dict(entry)
    fields.update(differing or {})
    store = ProposalStore(trader.duckdb_path)
    proposal_id = store.add(TradeProposal(**fields))
    current = 'PENDING'
    for following in _STATUS_PATHS[status]:
        assert store.try_transition(proposal_id, current, following)
        current = following
    return proposal_id


async def _rpc(trader, contract, action, quantity, owner, proposal_id=None, entry=None):
    arguments = {} if proposal_id is None else dict(proposal_id=proposal_id,
                                                    client_intent_id=f'proposal:{proposal_id}')
    return await TraderServiceApi(trader).place_expressive_order(
        contract, action, quantity, entry or execution(), algo_name=owner, **arguments)


# --------------------------------------------------------------------------- callers WITHOUT authority to open
#
# ``entry`` is the execution spec on the wire; None is a plain market order (sections A and B).

async def _no_proposal(trader, contract, action, quantity, owner, entry=None):
    trader.require_proposal_approval = True
    return await _rpc(trader, contract, action, quantity, owner, entry=entry)


def _proposal_in(status):
    async def call(trader, contract, action, quantity, owner, entry=None):
        trader.require_proposal_approval = True
        proposal_id = _store_proposal(trader, contract, action, quantity, owner, status=status, entry=entry)
        return await _rpc(trader, contract, action, quantity, owner, proposal_id, entry)
    return call


def _approved_for(**what_differs):
    async def call(trader, contract, action, quantity, owner, entry=None):
        trader.require_proposal_approval = True
        differing = {name: value(contract, action, quantity) for name, value in what_differs.items()}
        proposal_id = _store_proposal(trader, contract, action, quantity, owner, differing=differing, entry=entry)
        return await _rpc(trader, contract, action, quantity, owner, proposal_id, entry)
    return call


async def _proposal_that_does_not_exist(trader, contract, action, quantity, owner, entry=None):
    trader.require_proposal_approval = True
    return await _rpc(trader, contract, action, quantity, owner, proposal_id=424242, entry=entry)


async def _proposal_past_its_time_to_live(trader, contract, action, quantity, owner, entry=None):
    trader.require_proposal_approval = True
    trader.proposal_ttl = proposal_ttl(24.0)             # the production default
    proposal_id = _store_proposal(trader, contract, action, quantity, owner, entry=entry)
    ProposalStore(trader.duckdb_path).db.execute(        # written, and approved, years ago
        'UPDATE trade_proposals SET created_at = ? WHERE id = ?', [dt.datetime(2020, 1, 1), proposal_id])
    return await _rpc(trader, contract, action, quantity, owner, proposal_id, entry)


async def _proposal_store_unreadable(trader, contract, action, quantity, owner, entry=None):
    trader.require_proposal_approval = True
    proposal_id = _store_proposal(trader, contract, action, quantity, owner, entry=entry)
    with patch.object(ProposalStore, 'get', side_effect=OSError('proposal store unreadable')):
        return await _rpc(trader, contract, action, quantity, owner, proposal_id, entry)


async def _journal_fails_at_the_claim(trader, contract, action, quantity, owner, entry=None):
    """The durable intent journal fails once, when this order claims its intent: the order
    is carried by the in-memory emergency journal, which may hold exits and nothing else."""
    journal = trader.server_order_journal()
    claim, attempts = journal.claim, []

    def fails_once(*arguments):
        attempts.append(arguments)
        if len(attempts) == 1:
            raise sqlite3.OperationalError('database is locked')
        return claim(*arguments)

    journal.claim = fails_once
    return await _rpc(trader, contract, action, quantity, owner, entry=entry)


async def _journal_unavailable(trader, contract, action, quantity, owner, entry=None):
    """The same, for good: a service that had read its reservations loses its storage."""
    await trader.unobserved_reduction_quantity(contract, action)
    trader.server_order_journal = MagicMock(side_effect=OSError('disk unavailable'))
    return await _rpc(trader, contract, action, quantity, owner, entry=entry)


async def _server_side_caller_forbids_opening(trader, contract, action, quantity, owner, entry=None):
    return await trader.place_expressive_order(
        contract, action, quantity, entry or execution(), algo_name=owner, allow_open=False)


# name -> (caller, whether it reads the position itself before the server does)
_WITHOUT_AUTHORITY = {
    'no proposal named': (_no_proposal, True),
    'proposal does not exist': (_proposal_that_does_not_exist, True),
    'proposal PENDING': (_proposal_in('PENDING'), True),
    'proposal REJECTED': (_proposal_in('REJECTED'), True),
    'proposal EXPIRED': (_proposal_in('EXPIRED'), True),
    'proposal FAILED': (_proposal_in('FAILED'), True),
    'proposal EXECUTED': (_proposal_in('EXECUTED'), True),
    'approved for another quantity': (_approved_for(quantity=lambda c, a, q: q + 1.0), True),
    'approved for the other side': (_approved_for(action=lambda c, a, q: 'SELL' if a == 'BUY' else 'BUY'), True),
    'approved for another instrument': (_approved_for(metadata=lambda c, a, q: {'con_id': c.conId + 1}), True),
    'approved, past its time to live': (_proposal_past_its_time_to_live, True),
    'proposal store unreadable': (_proposal_store_unreadable, True),
    'journal fails at the claim': (_journal_fails_at_the_claim, True),
    'journal unavailable': (_journal_unavailable, True),
    'server-side caller forbids opening': (_server_side_caller_forbids_opening, False),
}


def _send(caller, held_per_read, contract, action, quantity, owner='proposal'):
    """(reply, total shares the broker was handed for this request - and nothing else may have been)."""
    with server(held_per_read, contract) as trader:
        result = asyncio.run(caller(trader, contract, action, quantity, owner))
        return result, shares_sent(trader, contract, action)


@st.composite
def _moving(draw):
    """(position at the caller's read, position at the server's reads, action, quantity). Equal
    positions a third of the time; the quantity often exactly one of them."""
    at_caller = draw(positions)
    at_server = draw(st.one_of(st.just(at_caller), positions, positions))
    edges = [abs(held) for held in (at_caller, at_server) if held]
    quantity = draw(st.one_of(quantities, *([st.sampled_from(edges)] if edges else [])))
    return at_caller, at_server, draw(actions), quantity


# --------------------------------------------------------------------------- A. without authority

@_SETTINGS
@given(caller=st.sampled_from(sorted(_WITHOUT_AUTHORITY)), instrument=instruments, moving=_moving(), owner=_OWNERS)
def test_without_authority_no_opening_share_and_every_reducing_share(caller, instrument, moving, owner):
    call, reads_first = _WITHOUT_AUTHORITY[caller]
    contract = instrument()
    at_caller, at_server, action, quantity = moving
    if not reads_first:
        at_caller = at_server                            # there is no earlier read for it to differ from
    _, sent = _send(call, [at_caller, at_server], contract, action, quantity, owner)
    can_reduce = reducible(action, at_server)
    assert sent <= can_reduce + 1e-9, (
        f'[{caller}] read {at_caller} then {at_server}: {action} {quantity} put {sent} shares at the broker - '
        f'{sent - can_reduce} of them NEW exposure nobody authorised')
    owed = min(quantity, reducible(action, at_caller), can_reduce)
    assert sent >= owed - 1e-9, (
        f'[{caller}] read {at_caller} then {at_server}: {action} {quantity} owed a reduction of {owed} and '
        f'{sent} was placed - an exit was refused for want of authority it does not need')


@_SETTINGS
@given(instrument=instruments, at_caller=positions, at_server=st.one_of(st.none(), positions),
       quantity=quantities, owner=_OWNERS)
def test_an_emergency_close_only_ever_reduces(instrument, at_caller, at_server, quantity, owner):
    """The recovery path that works without proposal storage. It picks its side
    from the position it reads; if the position is not that any more when the
    order is built, nothing of it may open exposure."""
    contract = instrument()
    at_server = at_caller if at_server is None else at_server
    side = 'SELL' if at_caller > 0 else 'BUY'
    with server([at_caller, at_server], contract) as trader:
        result = asyncio.run(TraderServiceApi(trader).emergency_close_position(
            contract.conId, quantity, owner, 'emergency-close'))
        sent = shares_sent(trader, contract, side)
    can_reduce = reducible(side, at_server)
    assert sent <= can_reduce + 1e-9, (
        f'read {at_caller} then {at_server}: emergency close of {quantity} put {side} {sent} at the broker - '
        f'{sent - can_reduce} of it NEW exposure')
    owed = min(quantity, abs(at_caller), can_reduce)
    assert sent >= owed - 1e-9, (
        f'read {at_caller} then {at_server}: emergency close of {quantity} owed {owed} and placed {sent}')
    if at_caller and at_caller == at_server:
        # Nothing moved and something was held: the close went out, and the reply must say so -
        # the strategy that asked acts on this answer.
        assert result.is_success(), (
            f'held {at_caller}: an emergency close of {quantity} placed {sent} and reported {result.error!r}')


# --------------------------------------------------------------------------- B. with authority

async def _no_requirement(trader, contract, action, quantity, owner, entry=None):
    return await _rpc(trader, contract, action, quantity, owner, entry=entry)


async def _approved_for_exactly_this_order(trader, contract, action, quantity, owner, entry=None):
    trader.require_proposal_approval = True
    proposal_id = _store_proposal(trader, contract, action, quantity, owner, entry=entry)
    return await _rpc(trader, contract, action, quantity, owner, proposal_id, entry)


@settings(max_examples=120, deadline=None, derandomize=True)
@given(caller=st.sampled_from([_no_requirement, _approved_for_exactly_this_order]), instrument=instruments,
       held=positions, action=actions, quantity=quantities, owner=_OWNERS)
def test_control_with_authority_the_same_orders_are_placed_whole(caller, instrument, held, action, quantity, owner):
    """Every other gate in this world is open: authorised, the opening shares
    reach the broker. That is what makes their absence above a finding."""
    result, sent = _send(caller, [held], instrument(), action, quantity, owner)
    assert sent == pytest.approx(quantity, abs=1e-9), (
        f'[{caller.__name__}] held {held}: {action} {quantity}: {sent} placed ({result.error})')


# --------------------------------------------------------------------------- the cases by name

def test_an_exit_needs_no_proposal():
    """`require_proposal_approval` is about new trades. A close that names no
    proposal is placed, whole, and reported as placed."""
    result, sent = _send(_no_proposal, [100.0], stock(), 'SELL', 100.0)
    assert sent == 100.0
    assert result.is_success(), result.error


def test_a_crossing_order_without_a_proposal_closes_and_says_what_it_refused():
    """held +100, SELL 110: the 100 are sold; the 10 that would open a short
    are not, and the reply tells the caller both."""
    result, sent = _send(_no_proposal, [100.0], stock(), 'SELL', 110.0)
    assert sent == 100.0
    assert not result.is_success()
    assert result.obj['reduction']['status'] == 'SUBMITTED' and result.obj['reduction']['quantity'] == 100.0
    assert result.obj['opening']['status'] == 'REJECTED' and result.obj['opening']['quantity'] == 10.0
    assert 'approved proposal' in result.obj['opening']['error']


def test_a_position_gone_since_the_rpc_looked_is_not_reopened():
    """The RPC saw +100 and let the close through without a proposal; by the
    time the server builds the order the account is flat. Sent now it would
    open a short of 100."""
    result, sent = _send(_no_proposal, [100.0, 0.0], stock(), 'SELL', 100.0)
    assert sent == 0.0
    assert not result.is_success() and 'approved proposal' in result.error


def test_the_server_refuses_to_open_when_its_caller_forbids_it():
    result, sent = _send(_server_side_caller_forbids_opening, [0.0], stock(), 'BUY', 1.0)
    assert sent == 0.0
    assert not result.is_success() and 'approved proposal' in result.error


def test_an_emergency_close_of_nothing_sends_nothing():
    with server([0.0]) as trader:
        result = asyncio.run(TraderServiceApi(trader).emergency_close_position(
            100, 20.0, 'orb_audit', 'emergency-close'))
        assert shares_sent(trader, stock(), 'SELL') == 0.0
    assert not result.is_success() and 'no confirmed broker inventory' in result.error


def test_a_crossing_order_sent_while_the_journal_fails_only_closes():
    """No proposal requirement here at all: what forbids the opening half is
    that its intent could not be written down. The journal answers again a
    moment later - it must not matter."""
    result, sent = _send(_journal_fails_at_the_claim, [100.0], stock(), 'SELL', 110.0)
    assert sent == 100.0
    assert not result.is_success()
    assert result.obj['opening']['status'] == 'REJECTED'
