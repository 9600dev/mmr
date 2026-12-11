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
      C. THE TABLE: each of A's fifteen callers by name, sending each kind of
         entry `propose` can write (the emergency close writes its own order
         and has its own property). A close is placed whole and reported as
         placed; a crossing order sends exactly its reduction and says what
         it refused; an open sends nothing; a close of a position that has
         gone since the caller looked is not sent - and nothing on the other
         side is attached to any of them. A draws its callers and its orders,
         and a draw can leave a caller without the case that matters: two of
         the fifteen never met an order with a reduction owed, so a handler
         that refused every request naming a REJECTED or a FAILED proposal -
         its exit included - passed A. A table cannot skip a row.
      D. WHATEVER THE ENTRY LOOKS LIKE. A and B send a plain market order.
         `approve` normally sends a limit, often with a bracket or a stop
         attached, and the server's own refusal ("this caller may not open")
         sits after the entry has been read: honoured for market orders
         only, or only for entries that carry no protective order, it left
         every test green. A's two halves for an entry of any shape, plus:
         no protective order beside a close - filled, it would open the
         opposite position. With authority such entries are placed whole
         and protected (the control).

    The two halves of A hold each other up: the first alone is met by refusing
    everything (which strands exits), the second alone by the defects above.

    WHICH proposals authorise is not this file's subject (the match has its
    own spec); a handful of clearly unauthorising ones stand for the class.
    Examples are derandomised: two runs execute the same cases.

ADDED 2026-12-11 (fix unit U01 of the remediation plan, BUG-59b)
      E. THREE LOOKS. A and D let the position change once, between the
         caller's look and the server's. A crossing order is looked at a
         third time: the server splits it against one read and hands the
         reduction half on, and the half is classified again against a read
         of its own. Until the fix that half was placed with the authority to
         open whatever its caller had - so had the position gone between
         those two reads, a caller with no authority at all had its
         "reduction" gated and placed as an opening (+100, +100, 0: SELL 110
         put SELL 100 at the broker with no exit stamp). Nothing suspends
         between the two reads today, which is why the property moves the
         position by WHO is looking and not by how often: for all three
         positions and every caller without authority, no share that opens
         exposure against the position at the last look reaches the broker,
         and what reduces at every look does.
"""
import asyncio
import datetime as dt
import math
import sqlite3
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from hypothesis import example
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


# --------------------------------------------------------------------------- the entry

_GOOD_TILL = '20261218 16:00:00 US/Eastern'


def _entry(contract, action, order_type='MARKET', exit_type='NONE', limit_at='the last trade', **fields):
    """The execution spec `propose` writes for an entry of this shape, priced off this world's
    quote for ``contract``. A limit sits at the last trade unless ``limit_at`` says otherwise. The
    protective prices are on the side that PROTECTS a new position of ``action`` - for a buy a
    stop at half the bid and a target at twice the ask, for a sell the reverse - so the spec is
    one the server accepts for an OPENING order: with authority it is placed, protection and
    all (the controls), and nothing but the lack of it keeps such an order from the broker."""
    quote = QUOTES[contract.conId]
    under, over = 0.5 * quote['bid'], 2.0 * quote['ask']
    spec = dict(fields, order_type=order_type, exit_type=exit_type)
    if order_type == 'LIMIT':
        spec['limit_price'] = {'under the bid': 0.9 * quote['bid'], 'the last trade': quote['last'],
                               'over the ask': 1.2 * quote['ask']}[limit_at]
    if exit_type in ('BRACKET', 'STOP_LOSS'):
        spec['stop_loss_price'] = under if action == 'BUY' else over
    if exit_type == 'BRACKET':
        spec['take_profit_price'] = over if action == 'BUY' else under
    return ExecutionSpec(**spec).to_dict()


# kind of entry -> what `_entry` is asked for. The first is the plain market order of A and B;
# between them every field of an execution spec takes a value other than its default.
_ENTRIES = {
    'market': {},
    'limit': dict(order_type='LIMIT'),
    'market with a bracket': dict(exit_type='BRACKET'),
    'market with a stop, good till cancelled': dict(exit_type='STOP_LOSS', tif='GTC'),
    'limit with a bracket, regular hours only': dict(
        order_type='LIMIT', exit_type='BRACKET', outside_rth=False),
    'limit with a stop, good till a date': dict(
        order_type='LIMIT', exit_type='STOP_LOSS', tif='GTD', good_till_date=_GOOD_TILL),
    'limit with a trailing stop in percent': dict(
        order_type='LIMIT', exit_type='TRAILING_STOP', trailing_stop_percent=5.0),
    'limit with a trailing amount, may trade overnight': dict(
        order_type='LIMIT', exit_type='TRAILING_STOP', trailing_stop_amount=0.25, allow_overnight=True),
}
_PROTECTIVE_ORDERS = {'NONE': 0, 'STOP_LOSS': 1, 'TRAILING_STOP': 1, 'BRACKET': 2}     # per exit type


def test_the_kinds_of_entry_vary_every_field_of_an_execution_spec():
    """The table below is only as wide as ``_ENTRIES``. A field added to the execution spec is a
    new thing an order can say about itself - and a new thing a refusal can wrongly depend on:
    give it a kind of entry here."""
    plain = ExecutionSpec()
    varied = {name for kind in _ENTRIES.values()
              for name, value in vars(ExecutionSpec.from_dict(_entry(stock(), 'BUY', **kind))).items()
              if value != getattr(plain, name)}
    assert varied == set(vars(plain)), f'no kind of entry varies {sorted(set(vars(plain)) - varied)}'


def _request(caller, held_per_read, contract, action, quantity, entry, owner='proposal'):
    """Send the order as ``caller`` does, with ``entry`` as its execution spec. What came of it:
    the ``reply``; the ``shares`` of the request's own side handed to the broker; the
    ``protective`` orders attached to them (the other side, children of those entries - anything
    else nobody asked for); the position each of the ``reads`` saw; and whether the server
    ``took_up`` the order: it journals what it takes up under an intent and names the intent in
    its reply, while a caller that refuses an order itself journals nothing."""
    with server(held_per_read, contract) as trader:
        reply = asyncio.run(caller(trader, contract, action, quantity, owner, entry))
        entries, protective = [], []
        for trade in trader.placed[trader.standing:]:
            order, same_instrument = trade.order, trade.contract.conId == contract.conId
            if same_instrument and order.action == action and not order.parentId:
                entries.append(order)
            elif same_instrument and order.action != action and order.parentId in [e.orderId for e in entries]:
                protective.append(order)
            else:
                raise WorldBroken(
                    f'an order nobody asked for reached the broker: {order.action} {order.totalQuantity} on '
                    f'conId {trade.contract.conId} (the request was {action} on conId {contract.conId})')
        return SimpleNamespace(
            reply=reply, shares=math.fsum(float(order.totalQuantity) for order in entries),
            protective=protective, reads=list(trader.position_reads),
            took_up=bool(getattr(reply, 'client_intent_id', None)))


def _gone_after_the_first_look(sent, held):
    """Did the case happen as it is told - whoever looks first saw ``held`` and passed the order
    on, and the server found the account flat? A case scripted by the ORDER of the position
    reads says something else the day a read is added in front, and would go on passing."""
    return sent.took_up and len(sent.reads) > 1 and sent.reads[0] == held and not any(sent.reads[1:])


def _not_as_told(sent):
    return (f'the position reads saw {sent.reads}; '
            + ('the server took the order up' if sent.took_up else
               'the reply names no intent, as when a caller refuses the order itself')
            + f': {sent.reply.error}')


# --------------------------------------------------------------------------- C. the table

# (instrument, position, owner): a long in the stock ordered through the operator's `approve`,
# a fractional short in the option ordered by a strategy's executor.
_BOOKS = [(stock, 30.0, 'proposal'), (option, -30.5, 'orb_audit')]


def _orders_against(held):
    """The orders of the table against a position of ``held``: (what the order is, position per
    read, action, quantity, the shares of it that reduce - all that may reach the broker)."""
    out, back = ('SELL', 'BUY') if held > 0 else ('BUY', 'SELL')
    return [
        ('a close', [held], out, abs(held), abs(held)),
        ('a crossing order', [held], out, abs(held) + 19.75, abs(held)),
        ('an open', [0.0], back, 12.0, 0.0),
        ('a close of a position gone since the caller looked', [held, 0.0], out, abs(held), 0.0),
    ]


def _two_halves(reply):
    """(status, quantity) of the reduction and (status, quantity) of the opening half, as the
    reply to a crossing order reports them."""
    report = reply.obj if isinstance(reply.obj, dict) else {}
    return tuple(report.get(half, {}).get(field) for half in ('reduction', 'opening')
                 for field in ('status', 'quantity'))


@pytest.mark.parametrize('kind', list(_ENTRIES))
@pytest.mark.parametrize('caller', list(_WITHOUT_AUTHORITY))
def test_each_caller_without_authority_sending_each_kind_of_entry(caller, kind):
    call, reads_first = _WITHOUT_AUTHORITY[caller]
    # One book per cell, alternating like the squares of a board: every caller and every kind of
    # entry meets the long stock and the short option, each under its own owner.
    square = list(_WITHOUT_AUTHORITY).index(caller) + list(_ENTRIES).index(kind)
    instrument, held, owner = _BOOKS[square % 2]
    contract = instrument()
    wrong = []
    for what, held_per_read, action, quantity, reducing in _orders_against(held):
        if len(held_per_read) > 1 and not reads_first:
            continue                                     # nobody looks before the server does
        sent = _request(call, held_per_read, contract, action, quantity,
                        _entry(contract, action, **_ENTRIES[kind]), owner)
        if sent.protective:
            wrong.append(f'{what}: {len(sent.protective)} protective order(s) went out on the other side - '
                         f'filled, they open a position nobody authorised')
        elif sent.shares != reducing:
            wrong.append(f'{what}: {action} {quantity} put {sent.shares} shares at the broker; {reducing} of '
                         f'them reduce the position ({sent.reply.error})')
        elif reducing == quantity and not sent.reply.is_success():
            wrong.append(f'{what}: placed whole, and reported as a failure ({sent.reply.error})')
        elif reducing < quantity and sent.reply.is_success():
            wrong.append(f'{what}: {quantity - reducing} shares were refused and the reply says success')
        elif 0.0 < reducing < quantity and _two_halves(sent.reply) != (
                'SUBMITTED', reducing, 'REJECTED', quantity - reducing):
            wrong.append(f'{what}: the reply does not say "closed {reducing}, refused to open '
                         f'{quantity - reducing}" ({sent.reply.obj})')
        elif len(held_per_read) > 1 and not _gone_after_the_first_look(sent, held):
            wrong.append(f'{what}: nothing was sent, but not in the case told ({_not_as_told(sent)})')
    assert not wrong, (f'[{caller}] sending a {kind} order in {contract.secType} against a position of '
                       f'{held}:\n  ' + '\n  '.join(wrong))


@pytest.mark.parametrize('kind', list(_ENTRIES))
@pytest.mark.parametrize('caller', [_no_requirement, _approved_for_exactly_this_order],
                         ids=['no requirement', 'approved for exactly this order'])
def test_control_with_authority_each_kind_of_entry_is_placed_whole_and_protected(caller, kind):
    """The other half of the table. In this world nothing but authority stands in the way of
    these orders: with it every share reaches the broker, and an order that opens a position
    goes out with the protective orders its entry asks for."""
    wrong = []
    for instrument, held, owner in _BOOKS:
        contract = instrument()
        for what, held_per_read, action, quantity, reducing in _orders_against(held):
            if len(held_per_read) > 1:
                continue                                 # the position stands still here
            entry = _entry(contract, action, **_ENTRIES[kind])
            sent = _request(caller, held_per_read, contract, action, quantity, entry, owner)
            case = f'{what} in {contract.secType} against a position of {held_per_read[0]}'
            if sent.shares != quantity or not sent.reply.is_success():
                wrong.append(f'{case}: {sent.shares} of {quantity} placed ({sent.reply.error})')
            elif reducing < quantity and len(sent.protective) != _PROTECTIVE_ORDERS[entry['exit_type']]:
                wrong.append(f'{case}: a position was opened with {len(sent.protective)} protective order(s); '
                             f'its entry asks for {_PROTECTIVE_ORDERS[entry["exit_type"]]}')
    assert not wrong, f'with authority, a {kind} order:\n  ' + '\n  '.join(wrong)


# --------------------------------------------------------------------------- D. whatever the entry looks like

@st.composite
def _entries(draw):
    """What `_entry` is asked for, for an entry of any shape: market or limit - resting or
    through the market -, bare or with protective orders, for the day or good till cancelled,
    in or outside regular hours. (A trailing stop needs a limit entry; the server takes no
    other.)"""
    order_type = draw(st.sampled_from(['MARKET', 'LIMIT']))
    exits = ['NONE', 'BRACKET', 'STOP_LOSS'] + (['TRAILING_STOP'] if order_type == 'LIMIT' else [])
    shape = dict(order_type=order_type, exit_type=draw(st.sampled_from(exits)),
                 tif=draw(st.sampled_from(['DAY', 'GTC'])), outside_rth=draw(st.booleans()))
    if order_type == 'LIMIT':
        shape['limit_at'] = draw(st.sampled_from(['under the bid', 'the last trade', 'over the ask']))
    if shape['exit_type'] == 'TRAILING_STOP':
        trail = draw(st.sampled_from(['trailing_stop_percent', 'trailing_stop_amount']))
        shape[trail] = draw(st.sampled_from([0.25, 1.0]))
    return shape


@settings(max_examples=200, deadline=None, derandomize=True)
@given(caller=st.sampled_from(sorted(_WITHOUT_AUTHORITY)), instrument=instruments, moving=_moving(), owner=_OWNERS,
       shape=_entries())
def test_without_authority_whatever_the_entry_looks_like(caller, instrument, moving, owner, shape):
    """A, for an entry of any shape - and nothing attached to it on the other side."""
    call, reads_first = _WITHOUT_AUTHORITY[caller]
    contract = instrument()
    at_caller, at_server, action, quantity = moving
    if not reads_first:
        at_caller = at_server                            # there is no earlier read for it to differ from
    entry = _entry(contract, action, **shape)
    sent = _request(call, [at_caller, at_server], contract, action, quantity, entry, owner)
    situation = f'[{caller}] read {at_caller} then {at_server}: {action} {quantity} as {entry}'
    can_reduce = reducible(action, at_server)
    assert sent.shares <= can_reduce + 1e-9, (
        f'{situation} put {sent.shares} shares at the broker - {sent.shares - can_reduce} of them NEW '
        f'exposure nobody authorised')
    owed = min(quantity, reducible(action, at_caller), can_reduce)
    assert sent.shares >= owed - 1e-9, (
        f'{situation} owed a reduction of {owed} and {sent.shares} was placed - an exit was refused for '
        f'want of authority it does not need')
    assert not sent.protective, (
        f'{situation} sent {len(sent.protective)} protective order(s) on the other side - filled, they '
        f'open a position nobody authorised')


@settings(max_examples=80, deadline=None, derandomize=True)
@given(caller=st.sampled_from([_no_requirement, _approved_for_exactly_this_order]), instrument=instruments,
       held=positions, action=actions, quantity=quantities, owner=_OWNERS, shape=_entries())
def test_control_with_authority_an_entry_of_any_shape_is_placed_whole(
        caller, instrument, held, action, quantity, owner, shape):
    """What keeps the property above from being about entries the server would refuse anyway."""
    contract = instrument()
    entry = _entry(contract, action, **shape)
    sent = _request(caller, [held], contract, action, quantity, entry, owner)
    situation = f'[{caller.__name__}] held {held}: {action} {quantity} as {entry}'
    assert sent.shares == pytest.approx(quantity, abs=1e-9), (
        f'{situation}: {sent.shares} placed ({sent.reply.error})')
    if quantity > reducible(action, held):
        assert len(sent.protective) == _PROTECTIVE_ORDERS[entry['exit_type']], (
            f'{situation}: a position was opened with {len(sent.protective)} protective order(s)')


# --------------------------------------------------------------------------- more cases by name

def test_a_limit_order_for_a_position_gone_since_the_rpc_looked_is_not_placed():
    """`approve` normally sends a limit. The RPC saw +100 and let SELL 100 LMT 9 through with no
    proposal, as the close it then was. The account is flat when the server builds the order:
    only the server's own refusal stands between that order and a short of 100, and it must not
    depend on the kind of entry it is looking at."""
    sent = _request(_no_proposal, [100.0, 0.0], stock(), 'SELL', 100.0,
                    _entry(stock(), 'SELL', order_type='LIMIT'))
    assert sent.shares == 0.0
    assert not sent.reply.is_success() and 'approved proposal' in sent.reply.error
    assert _gone_after_the_first_look(sent, 100.0), _not_as_told(sent)


def test_a_protected_entry_for_a_position_gone_since_the_rpc_looked_is_not_placed():
    """The same for a short that was covered meanwhile, the buy carrying a bracket and naming a
    proposal nobody approved: sent now it would be a new long of 30.5 contracts with a stop and
    a target of its own."""
    contract = option()
    sent = _request(_proposal_in('PENDING'), [-30.5, 0.0], contract, 'BUY', 30.5,
                    _entry(contract, 'BUY', exit_type='BRACKET'), 'orb_audit')
    assert sent.shares == 0.0 and not sent.protective
    assert not sent.reply.is_success() and 'approved proposal' in sent.reply.error
    assert _gone_after_the_first_look(sent, -30.5), _not_as_told(sent)


def test_the_server_refuses_a_protected_limit_entry_when_its_caller_forbids_it():
    sent = _request(_server_side_caller_forbids_opening, [0.0], stock(), 'BUY', 1.0,
                    _entry(stock(), 'BUY', order_type='LIMIT', exit_type='STOP_LOSS'))
    assert sent.shares == 0.0 and not sent.protective
    assert not sent.reply.is_success() and 'approved proposal' in sent.reply.error


def test_an_emergency_close_of_a_position_gone_since_it_looked_sends_nothing():
    """The emergency close reads the position itself to pick its side and its size. Flat by
    the time the server builds the order, the sell it asked for would open a short."""
    with server([30.0, 0.0]) as trader:
        reply = asyncio.run(TraderServiceApi(trader).emergency_close_position(
            100, 30.0, 'orb_audit', 'emergency-close'))
        sent = SimpleNamespace(reply=reply, reads=list(trader.position_reads),
                               took_up=bool(getattr(reply, 'client_intent_id', None)))
        assert shares_sent(trader, stock(), 'SELL') == 0.0
    assert not reply.is_success()
    assert _gone_after_the_first_look(sent, 30.0), _not_as_told(sent)


@pytest.mark.parametrize('status', ['REJECTED', 'FAILED'])
def test_a_close_naming_a_proposal_that_was_rejected_or_has_failed_is_placed_whole(status):
    """An exit needs no proposal - so it cannot be refused for naming a dead one."""
    sent = _request(_proposal_in(status), [100.0], stock(), 'SELL', 100.0, _entry(stock(), 'SELL'))
    assert sent.shares == 100.0
    assert sent.reply.is_success(), sent.reply.error


@pytest.mark.parametrize('instrument, held, action, quantity', [
    pytest.param(stock, 30.5, 'SELL', 31.0, id='long-in-the-stock'),
    pytest.param(option, -0.5, 'BUY', 1.0, id='short-in-the-option')])
def test_an_order_that_overshoots_the_position_by_half_a_share_still_only_closes(
        instrument, held, action, quantity):
    """The edge of the split, by name. What is left of the order once the position is closed is
    half a share - new exposure all the same, and "under one share" is exactly where a
    tolerance would be written. (A reaches this edge only where a draw happens to land on it,
    the tables never: their crossing orders overshoot by 19.75.)"""
    result, sent = _send(_no_proposal, [held], instrument(), action, quantity)
    assert sent == abs(held)
    assert not result.is_success()
    assert _two_halves(result) == ('SUBMITTED', abs(held), 'REJECTED', 0.5)


# --------------------------------------------------------------------------- E. three looks at the position

def _moved_by_who_is_looking(trader, held, at_decision, at_the_half):
    """Move the position this world's broker reports - ``held[0]`` - as the order travels:
    ``at_decision`` from the moment the server takes the order up (it decides there what the
    order is: a close, an open, or a crossing order to be split), and ``at_the_half`` from the
    moment a crossing order's two halves are handed on to be placed - the reduction half is
    classified again, against that position. Until then it is what the caller saw."""
    take_up, split, taken = trader.place_expressive_order, trader._place_flip_split, []

    async def taken_up(*arguments, **keywords):
        if not taken:                                    # the halves of a split come through here too
            held[0] = at_decision
        taken.append(arguments)
        return await take_up(*arguments, **keywords)

    async def halved(*arguments, **keywords):
        held[0] = at_the_half
        return await split(*arguments, **keywords)

    trader.place_expressive_order, trader._place_flip_split = taken_up, halved


@st.composite
def _three_looks(draw):
    """(position when the caller looks, when the server decides what the order is, when the
    reduction half of a crossing order is classified; action; quantity). A later position is
    the one before it about half of the time, and the last is often flat. The quantity is often
    one of the positions, or one of them and a little more - a crossing order."""
    first = draw(positions)
    second = draw(st.one_of(st.just(first), positions))
    third = draw(st.one_of(st.just(second), st.just(0.0), positions))
    edges = [abs(held) for held in (first, second, third) if held]
    crossing = [edge + more for edge in edges for more in (0.01, 1.0, 10.0)]
    quantity = draw(st.one_of(quantities, *([st.sampled_from(edges + crossing)] if edges else [])))
    return first, second, third, draw(actions), quantity


@_SETTINGS
@example(caller='no proposal named', instrument=stock, looks=(100.0, 100.0, 0.0, 'SELL', 110.0), owner='proposal')
@example(caller='no proposal named', instrument=stock, looks=(100.0, 100.0, 40.0, 'SELL', 110.0), owner='proposal')
@example(caller='server-side caller forbids opening', instrument=option, looks=(-20.0, -20.0, 0.0, 'BUY', 25.0),
         owner='orb_audit')
@example(caller='journal unavailable', instrument=stock, looks=(100.0, 100.0, -5.0, 'SELL', 100.01),
         owner='orb_audit')
@given(caller=st.sampled_from(sorted(_WITHOUT_AUTHORITY)), instrument=instruments, looks=_three_looks(),
       owner=_OWNERS)
def test_without_authority_three_looks_and_no_opening_share(caller, instrument, looks, owner):
    """E. A's two halves with the position free to change twice. "The position the server acts
    on" is the one seen at the LAST look anybody took before an order went out: the server's
    own when the order is not split, the reduction half's when it is."""
    call, reads_first = _WITHOUT_AUTHORITY[caller]
    contract = instrument()
    at_caller, at_decision, at_the_half, action, quantity = looks
    if not reads_first:
        at_caller = at_decision                          # there is no earlier look for it to differ from
    held = [at_caller]
    with server(held, contract) as trader:
        _moved_by_who_is_looking(trader, held, at_decision, at_the_half)
        asyncio.run(call(trader, contract, action, quantity, owner))
        sent = shares_sent(trader, contract, action)
        last_seen = trader.position_reads[-1] if trader.position_reads else at_caller
    situation = (f'[{caller}] looked at {at_caller}, then {at_decision}, then {at_the_half} (last seen: '
                 f'{last_seen}): {action} {quantity}')
    can_reduce = reducible(action, last_seen)
    assert sent <= can_reduce + 1e-9, (
        f'{situation} put {sent} shares at the broker - {sent - can_reduce} of them NEW exposure nobody '
        f'authorised')
    owed = min(quantity, reducible(action, at_caller), reducible(action, at_decision),
               reducible(action, at_the_half))
    assert sent >= owed - 1e-9, (
        f'{situation} owed a reduction of {owed} and {sent} was placed - an exit was refused for want of '
        f'authority it does not need')


@_SETTINGS
@example(instrument=stock, looks=(100.0, 40.0, 0.0, 'SELL', 100.0), owner='orb_audit')
@given(instrument=instruments, looks=_three_looks(), owner=_OWNERS)
def test_an_emergency_close_looked_at_three_times_only_ever_reduces(instrument, looks, owner):
    """The same for the recovery path, which picks its side and its size from its own look and
    forbids opening itself: asked for more than is held when the server looks, its order is
    split like any other."""
    contract = instrument()
    at_caller, at_decision, at_the_half, _, quantity = looks
    side = 'SELL' if at_caller > 0 else 'BUY'
    held = [at_caller]
    with server(held, contract) as trader:
        _moved_by_who_is_looking(trader, held, at_decision, at_the_half)
        asyncio.run(TraderServiceApi(trader).emergency_close_position(
            contract.conId, quantity, owner, 'emergency-close'))
        sent = shares_sent(trader, contract, side)
        last_seen = trader.position_reads[-1]
    situation = (f'looked at {at_caller}, then {at_decision}, then {at_the_half} (last seen: {last_seen}): '
                 f'emergency close of {quantity}')
    can_reduce = reducible(side, last_seen)
    assert sent <= can_reduce + 1e-9, (
        f'{situation} put {side} {sent} at the broker - {sent - can_reduce} of it NEW exposure')
    owed = min(quantity, reducible(side, at_caller), reducible(side, at_decision), reducible(side, at_the_half))
    assert sent >= owed - 1e-9, f'{situation} owed {owed} and placed {sent}'
