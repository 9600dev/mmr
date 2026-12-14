"""One proposal, many actors: approve, a lost reply, resume, reject, the expiry
sweep, a restart.

``tests/invariants/test_proposal_machine.py`` proves the STORE's transition
table. This file sits one level up, where the store and the broker have to
agree: a real ``MMR`` (propose / approve / reject / expire) over a real
``ProposalStore`` on a temporary DuckDB file, against a trader that claims each
intent once and records every order it sends on (the fake broker,
``tests/approve_pipeline_fakes.py``). A Hypothesis ``RuleBasedStateMachine``
generates the interleavings; after every step it compares the proposal ledger
with the broker.

The harm (S09 property 2): **"never sent" recorded beside an order.** A
proposal that reads FAILED, REJECTED or EXPIRED with no order ids says "this
never traded"; if an order for it is at the broker, that order is invisible to
the ledger, to `mmr proposals`, and to anyone deciding whether to re-propose.
The second harm is the duplicate: more than one order set for one proposal.
The third is an order that is not the one reviewed: a retry that leaves
without its exit legs, a strategy's limit order sent at the market. Every
proposal here is for one of six orders - the default execution spec and five
that differ from it in every field - and every request that leaves, and every
order at the broker, is held to the one its proposal was reviewed with.

Three machines, one rule set apart:

  * ``ApprovalMachine`` - every rule a single well-behaved client can make,
    including lost replies, lost requests, a process killed mid-approval,
    restarts, price moves, time passing and the trader's gates refusing, for
    proposals written by hand and by a strategy. Its invariants hold today.
    Every run of it STARTS from one approval of each fate, resumed after the
    price has moved - under another fate, then delivered - and from two
    proposals that went stale (``_FromEveryFateOfAnApproval``): left to
    chance, about half of the runs never met the event the machine exists for.
  * ``+ a resume while the catalogue is unreachable`` - false today (BUG-35).
  * ``+ a reject that lands while an approval is in flight`` - false today
    (BUG-36).

What must not be left to sampling is enumerated beside the machine: every
PAIR of fates - of an approval and of its resume - with a written-out oracle
for the row, the broker and the flag after each step.

The two failing interleavings are also pinned as deterministic regressions
against the REAL server (the coordinated ``Trader`` and ``TraderServiceApi``
of the review harness, via the existing ``receipt_owner`` fixture), together
with the other half of each defect. Every one was ``xfail(strict=True)``.
One of BUG-36's was repaired on 2026-12-11 and is an ordinary test since: no
remedy names a flag the CLI does not have. What stays ``xfail`` of BUG-36 is
the reject that lands while an approval is in flight (decision N5) - through
``reject <id>`` and through ``reject --all`` alike: making the latter
pending-only was tried that day and taken back, because the retired claim is
what stops an opening the reject reaches before the trader does
(``tests/test_approve_exit_orders.py``) - and the REPLY for a lost final
transition: the loss is logged at ERROR since that day, but approve still
answers success - answering UNKNOWN made the AutoExecutor skip its bar record
and cooldown for such a close, so the reply is a decision too
(``tests/test_approve_unrecorded_submission.py``).

Last, ``reject`` of an APPROVED row: the evidence it must look at before
retiring a claim, as an exhaustive table - and, for the broker book, every
order status the installed ib_async can report.
"""
from __future__ import annotations

import argparse
import asyncio
import dataclasses
import datetime as dt
import inspect
import itertools
import os
import re
import shutil
import tempfile
from uuid import uuid4

import pytest
from hypothesis import HealthCheck, Phase, settings, strategies as st
from hypothesis.stateful import (
    Bundle, RuleBasedStateMachine, initialize, invariant, multiple, rule, run_state_machine_as_test,
)

from approve_pipeline_fakes import (
    AAPL_CALL, AMD, BHP, BHP_ADR, CATALOGUE, ES_FUTURE, NVDA, SHOP, FakeTrader, Quote, RecordingRpc, backdate,
    execution_specs_for, make_sdk, sent,
)
from test_sdk_submission_receipt_persistence import _receipt_proposal, receipt_owner  # noqa: F401  (fixture)
from trader.data.duckdb_store import DuckDBConnection
from trader.trading.proposal import ExecutionSpec

TTL_HOURS = 24
STALE = dt.timedelta(days=100)
TERMINAL_WITHOUT_AN_ORDER = ('FAILED', 'REJECTED', 'EXPIRED')


class _Killed(BaseException):
    """The approving process dies: nothing after this point runs."""


# What can become of the placement request of one approval.
EVERY_FATE = (
    'delivered',
    'the reply is lost',                              # the trader placed; the client times out
    'the request never arrives',                      # the client times out; the trader saw nothing
    'the connection drops after the trader acted',
    'the process is killed after the trader acted',
    'the process is killed before the wire',          # claimed, payload not yet durable
)
# The strategies that write proposals beside the operator. A strategy's proposal
# carries its name (the order's owner label) and the intent id the executor
# journals the submission under; a manual one is `proposal` / `proposal:<id>`.
STRATEGIES = ('orb_bhp', 'vwap_reclaim', 'rebalance:s2p')
# Which order a proposal is for: an index into ``execution_specs_for`` (the
# fakes). 0 is the default execution spec - at the market, no exit legs, DAY -
# and with that one alone a retry that dropped the exit legs, lost its limit or
# changed its time in force would be the SAME request: there is nothing to
# drop. The other five are a limit order, a stop, a bracket at the market and
# at a limit, and a trailing stop, GTC / GTD among them.
EVERY_ORDER = range(6)


# --------------------------------------------------------------------------
# The machine
# --------------------------------------------------------------------------

class ApprovalMachine(RuleBasedStateMachine):
    """A real SDK and proposal store against a trader that records its orders."""

    proposals = Bundle('proposals')

    def __init__(self):
        super().__init__()
        self._folder = tempfile.mkdtemp(prefix='mmr_approval_machine_')
        self._path = os.path.join(self._folder, f'proposals_{uuid4().hex[:8]}.duckdb')
        self.trader = FakeTrader()
        self.reviewed: dict[int, dict] = {}       # what each proposal was reviewed as
        self.age: dict[int, float] = {}           # hours since it was written
        self.all_requests: list[dict] = []        # every placement request any SDK instance sent
        self.stale_when_approved: set[int] = set()    # PENDING and past the TTL when approval was tried
        self._connect()

    def _connect(self):
        """A (re)started client process: nothing in memory survives."""
        quote = Quote()
        if getattr(self, 'rpc', None) is not None:
            self.all_requests.extend(sent(self.rpc))
            quote = self.rpc.quote                # the market does not reset when a client restarts
        DuckDBConnection._instances.pop(self._path, None)
        self.rpc = RecordingRpc(trader=self.trader)
        self.rpc.quote = quote
        self.sdk = make_sdk(self._path, self.rpc, proposal_ttl_hours=TTL_HOURS)

    def teardown(self):
        DuckDBConnection._instances.pop(self._path, None)
        shutil.rmtree(self._folder, ignore_errors=True)

    # -- helpers -------------------------------------------------------------

    def _requests_for(self, proposal_id: int) -> list[dict]:
        return [request for request in self.all_requests + sent(self.rpc)
                if request['proposal_id'] == proposal_id]

    def _the_order(self, side: str, order: int) -> ExecutionSpec:
        """The ``order``-th execution spec for ``side``, its prices placed
        around the market as it is NOW (the price moves in this machine, and a
        stop has to be on its own side of the entry when it is proposed).

        Below a price of one the cents of a leg can land on the entry; the
        proposal is then for the plain market order, as every proposal of this
        machine used to be."""
        market = self.rpc.quote.last
        spec = execution_specs_for(side, market)[order]
        return spec if spec.validate(action=side, reference_price=market) == [] else ExecutionSpec()

    def _every_request_is_for_the_order_that_was_reviewed(self, proposal_id: int) -> None:
        """Whatever attempt sent it - the first, a resume, a resume after a
        restart: the execution spec on the wire is the one the proposal was
        reviewed with. Its order type and limit, its exit legs, its time in
        force."""
        reviewed = self.reviewed[proposal_id]
        for number, request in enumerate(self._requests_for(proposal_id), start=1):
            assert request['execution_spec'] == reviewed['spec'], (
                f'proposal #{proposal_id} ({reviewed["side"]} {reviewed["size"]} written by {reviewed["owner"]}): '
                f'request {number} for it carries another order than the one reviewed - sent '
                f'{request["execution_spec"]}, reviewed {reviewed["spec"]}')

    def _attempt(self, proposal_id: int, delivery: str, *, resume: bool):
        """One approve / resume call under one fate of its placement request."""
        store = self.sdk._proposal_store()
        if delivery == 'the reply is lost':
            self.rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))
        elif delivery == 'the connection drops after the trader acted':
            self.rpc.lose_replies.append(ConnectionError('connection reset while reading the reply'))
        elif delivery == 'the request never arrives':
            self.rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
        elif delivery == 'the process is killed after the trader acted':
            self.rpc.lose_replies.append(_Killed())
        elif delivery == 'the process is killed before the wire':
            real = store.update_metadata

            def die(id, extra):
                if 'submission_quantity' in extra:
                    raise _Killed()
                return real(id, extra)

            store.update_metadata = die
        orders_before = len(self.trader.orders_for(proposal_id))
        # Ages are sums of 1, 30 and 100 hours and a run has at most fourteen
        # steps, so no age sits within hours of the 24-hour TTL.
        if store.get(proposal_id).status == 'PENDING' and self.age[proposal_id] > TTL_HOURS:
            self.stale_when_approved.add(proposal_id)
        try:
            reply = self.sdk.approve(proposal_id, resume=resume)
        except _Killed:
            self._connect()
            return None
        finally:
            self.rpc.lose_replies.clear()
            self.rpc.faults.pop('place_expressive_order', None)
            store.__dict__.pop('update_metadata', None)
        self._every_request_is_for_the_order_that_was_reviewed(proposal_id)
        row = self.sdk._proposal_store().get(proposal_id)
        placed_now = len(self.trader.orders_for(proposal_id)) - orders_before
        if reply.is_success():
            assert row.status == 'EXECUTED' and row.order_ids, 'a success must be recorded'
            assert row.order_ids == [order['order_id'] for order in self.trader.orders_for(proposal_id)]
        if reply.not_submitted:
            assert not self.trader.orders_for(proposal_id), (
                f'#{proposal_id}: approve said "never sent" and the broker has an order')
            assert placed_now == 0
        return reply

    # -- rules: one well-behaved client ----------------------------------------

    @rule(target=proposals, instrument=st.sampled_from(CATALOGUE), side=st.sampled_from(['BUY', 'SELL']),
          size=st.one_of(st.integers(1, 900).map(lambda q: ('quantity', float(q))),
                         st.integers(150_000, 900_000).map(lambda a: ('amount', float(a)))),
          strategy=st.one_of(st.none(), st.sampled_from(STRATEGIES)),
          order=st.sampled_from(EVERY_ORDER))
    def propose(self, instrument, side, size, strategy=None, order=0):
        metadata = None
        if strategy is not None:
            metadata = {'strategy': strategy, 'client_intent_id': f'{strategy}:open:{len(self.reviewed) + 1}'}
        execution = self._the_order(side, order)
        proposal_id, _, _ = self.sdk.propose(instrument.symbol, side, metadata=metadata, execution=execution,
                                             **dict([size]), **instrument.hints)
        self.reviewed[proposal_id] = dict(
            instrument=instrument, side=side, size=size, owner=strategy or 'proposal',
            intent=metadata['client_intent_id'] if metadata else f'proposal:{proposal_id}',
            spec=execution.to_dict())
        self.age[proposal_id] = 0.0
        return proposal_id

    _DELIVERIES = st.sampled_from(('delivered',) + EVERY_FATE)        # 'delivered' twice as likely

    @rule(proposal_id=proposals, delivery=_DELIVERIES)
    def approve(self, proposal_id, delivery):
        self._attempt(proposal_id, delivery, resume=False)

    @rule(proposal_id=proposals, delivery=_DELIVERIES)
    def resume(self, proposal_id, delivery):
        self._attempt(proposal_id, delivery, resume=True)

    @rule(proposal_id=proposals)
    def reject(self, proposal_id):
        try:
            self.sdk.reject(proposal_id, 'operator: changed thesis')
        except ValueError:
            pass                                  # refused: there is broker evidence

    @rule(proposal_id=proposals, hours=st.sampled_from([1.0, 30.0, 100.0]))
    def time_passes(self, proposal_id, hours):
        self.age[proposal_id] += hours
        backdate(self.sdk._proposal_store(), proposal_id, dt.timedelta(hours=self.age[proposal_id]))

    @rule()
    def sweep(self):
        self.sdk.expire_stale_proposals()

    @rule()
    def list_proposals(self):
        self.sdk.proposals()                      # a listing expires stale PENDING rows first

    @rule()
    def restart(self):
        self._connect()

    @rule(refuse=st.booleans())
    def the_gates_change_their_mind(self, refuse):
        self.trader.refusal = 'Risk gate: daily loss limit reached' if refuse else None

    @rule(factor=st.sampled_from([0.4, 0.8, 1.7, 3.0]))
    def the_price_moves(self, factor):
        last = round(self.rpc.quote.last * factor, 2)
        self.rpc.quote = Quote(last=last, ask=round(last * 1.01, 2), bid=round(last * 0.99, 2))

    # -- invariants --------------------------------------------------------------

    @invariant()
    def the_ledger_agrees_with_the_broker(self):
        rows = {row.id: row for row in self.sdk._proposal_store().query(limit=10_000)}
        assert set(rows) == set(self.reviewed)
        for proposal_id, reviewed in self.reviewed.items():
            row = rows[proposal_id]
            at_broker = self.trader.orders_for(proposal_id)
            where = f'proposal #{proposal_id} ({row.status}, order ids {row.order_ids})'

            assert len(at_broker) <= 1, f'{where}: {len(at_broker)} orders at the broker'
            if row.status in TERMINAL_WITHOUT_AN_ORDER and not row.order_ids:
                assert not at_broker, (
                    f'{where} reads "never traded" beside broker order {at_broker[0]["order_id"]}')
            if row.status == 'EXECUTED':
                assert row.order_ids == [order['order_id'] for order in at_broker], where
            if row.status == 'PENDING':
                assert not self._requests_for(proposal_id), f'{where}: a request left without a claim'
            # The age rule: a proposal that was PENDING and past its TTL when its
            # approval was tried was expired by that attempt and nothing was sent
            # for it - whoever wrote it, whichever side, however it is sized.
            if proposal_id in self.stale_when_approved:
                assert row.status == 'EXPIRED' and not self._requests_for(proposal_id) and not at_broker, (
                    f'{where}: {self.age[proposal_id]:g}h old against a {TTL_HOURS}h TTL when approval was tried '
                    f'({reviewed["side"]} {reviewed["size"]} written by {reviewed["owner"]})')
            for order in at_broker:
                instrument = reviewed['instrument']
                assert (order['con_id'], order['action']) == (instrument.con_id, reviewed['side']), where
                kind, value = reviewed['size']
                if kind == 'quantity':
                    assert order['quantity'] == value, where
                # The order is its writer's: a strategy's fills are attributed by
                # this label, and reject looks for evidence under this intent id.
                assert (order['owner'], order['intent_id']) == (reviewed['owner'], reviewed['intent']), where
                # ... and it is the order that was reviewed: at that limit or at
                # the market, with those exit legs, for that long.
                assert order['execution_spec'] == reviewed['spec'], (
                    f'{where}: the order at the broker is not the one reviewed - '
                    f'{order["execution_spec"]} against {reviewed["spec"]}')
            # Every request for one proposal is the SAME request (a retry never re-sizes).
            requests = self._requests_for(proposal_id)
            assert len({(r['contract'].conId, r['action'], r['quantity'], r['client_intent_id'], r['algo_name'])
                        for r in requests}) <= 1, f'{where}: retries differ: {requests}'
            # ... the same ORDER too, and that order is the reviewed one.
            self._every_request_is_for_the_order_that_was_reviewed(proposal_id)


class _FromEveryFateOfAnApproval(ApprovalMachine):
    """The same rules; every run starts where the machine earns its keep.

    Left to chance, a run of twenty examples often contained no ambiguous
    approval followed by a resume: three wrong implementations of exactly that
    path (a lost reply filed "never sent"; a retry that re-sizes; a payload
    that is never made durable) each survived five to eight runs in ten. So
    every example begins with one approval per fate of its placement request -
    amounts, so that a re-sizing shows, half of them written by a strategy,
    each for another order (a stop, two brackets, a trailing stop, the plain
    market order, a limit), so that a retry which is not the order reviewed
    shows as well -
    then the price moves and each one is resumed twice: first under the NEXT
    fate in the list, so that every fate is also the fate of a resume (a
    resume whose own request was lost, filed "never sent" beside the order,
    was otherwise met in six or seven runs out of ten), then delivered. An
    operator tries to reject each. Last, two proposals that went stale before
    anyone approved them, of the two opposite kinds. The rules take over from
    there. (Every PAIR of fates, in order, is ``test_no_approval_and_resume_
    whatever_becomes_of_each_...`` below: exhaustive, and not left to this
    machine.)
    """

    @initialize(target=ApprovalMachine.proposals)
    def one_approval_of_every_fate_resumed_after_the_price_moved(self):
        started = []
        for index, fate in enumerate(EVERY_FATE):
            # Each for another order - the fate's own number plus two, so that the
            # three approvals that stay ambiguous and are resumed twice (a lost
            # reply, a lost request, a dropped connection) carry exit legs: a
            # bracket at the market, a bracket at a limit, a trailing stop. A
            # resume that sent the entry without its legs, or a strategy's limit
            # order at the market, is then ANOTHER request than the first.
            proposal_id = self.propose(
                CATALOGUE[index % len(CATALOGUE)], 'BUY' if index % 2 == 0 else 'SELL',
                ('amount', 400_000.0 + 37_000.0 * index),
                STRATEGIES[index // 2] if index % 2 else None,
                order=(index + 2) % len(EVERY_ORDER))
            self._attempt(proposal_id, fate, resume=False)
            started.append(proposal_id)
        assert [(self.reviewed[proposal_id]['spec']['order_type'], self.reviewed[proposal_id]['spec']['exit_type'])
                for proposal_id in started] == [
            ('MARKET', 'STOP_LOSS'), ('MARKET', 'BRACKET'), ('LIMIT', 'BRACKET'), ('LIMIT', 'TRAILING_STOP'),
            ('MARKET', 'NONE'), ('LIMIT', 'NONE')], 'the six proposals are for six different orders'
        self.the_price_moves(0.4)                 # every amount now buys 2.5 times as many
        for index, proposal_id in enumerate(started):
            self._attempt(proposal_id, EVERY_FATE[(index + 1) % len(EVERY_FATE)], resume=True)
        for proposal_id in started:
            self._attempt(proposal_id, 'delivered', resume=True)
        for proposal_id in started:
            self.reject(proposal_id)
        # What that leaves - stated, so that a change to the fakes cannot quietly
        # empty the scenario. One order per proposal. Two are EXECUTED: the one
        # that was delivered, and the one whose approver died before the wire
        # and whose resume was delivered. The other four heard nothing from a
        # trader that had placed - at the first attempt, or (the request that
        # never arrived) at the resume whose connection dropped - and are still
        # claimed: every later resume was answered UNKNOWN.
        rows = {row.id: row for row in self.sdk._proposal_store().query(limit=10_000)}
        fate_of = dict(zip(started, EVERY_FATE))
        still_claimed = {fate_of[proposal_id] for proposal_id in started if rows[proposal_id].status == 'APPROVED'}
        assert still_claimed == {'the reply is lost', 'the request never arrives',
                                 'the connection drops after the trader acted',
                                 'the process is killed after the trader acted'}, still_claimed
        assert [len(self.trader.orders_for(proposal_id)) for proposal_id in started] == [1] * len(EVERY_FATE)
        assert [len(self._requests_for(proposal_id)) for proposal_id in started] == [1, 3, 3, 3, 2, 1]

        # Two proposals nobody approved in time: a strategy's amount-sized BUY
        # and an operator's SELL of a quantity. Approval expires each and sends
        # nothing (the invariant holds every such attempt to that).
        stale = [self.propose(BHP, 'BUY', ('amount', 300_000.0), STRATEGIES[0], order=4),
                 self.propose(NVDA, 'SELL', ('quantity', 7.0), order=2)]
        for proposal_id in stale:
            self.time_passes(proposal_id, 30.0)
            self._attempt(proposal_id, 'delivered', resume=False)
        assert self.stale_when_approved == set(stale)
        return multiple(*started, *stale)


class _WithAResumeWhileTheCatalogueIsDown(ApprovalMachine):
    """+ a resume attempted while trader_service cannot resolve contracts.

    Every run starts from the situation a resume exists for: one approval
    whose reply was lost after the trader placed the order.
    """

    @initialize(target=ApprovalMachine.proposals)
    def an_approval_whose_reply_was_lost(self):
        proposal_id = self.propose(BHP, 'BUY', ('quantity', 40.0))
        self._attempt(proposal_id, 'the reply is lost', resume=False)
        assert len(self.trader.orders_for(proposal_id)) == 1
        return proposal_id

    @rule(proposal_id=ApprovalMachine.proposals)
    def resume_while_the_catalogue_is_unreachable(self, proposal_id):
        self.rpc.faults['resolve_symbol'] = ConnectionError('trader_service unreachable')
        try:
            self._attempt(proposal_id, 'delivered', resume=True)
        finally:
            self.rpc.faults.pop('resolve_symbol', None)


class _WithARejectDuringAnApproval(ApprovalMachine):
    """+ another actor's `reject` lands between an approval's claim and the
    trader journalling the intent (the order-lock wait of the approval)."""

    @initialize(target=ApprovalMachine.proposals)
    def a_fresh_proposal(self):
        return self.propose(SHOP, 'BUY', ('quantity', 12.0))

    @rule(proposal_id=ApprovalMachine.proposals)
    def approve_while_another_actor_rejects(self, proposal_id):
        other = make_sdk(self._path, RecordingRpc(trader=self.trader), proposal_ttl_hours=TTL_HOURS)

        def reject_lands_first(_request):
            try:
                other.reject(proposal_id, 'operator: looks stale')
            except ValueError:
                pass

        self.rpc.before_place = reject_lands_first
        try:
            self._attempt(proposal_id, 'delivered', resume=False)
        finally:
            self.rpc.before_place = None


_MACHINE_SETTINGS = dict(deadline=None, stateful_step_count=14,
                         suppress_health_check=[HealthCheck.too_slow, HealthCheck.filter_too_much])
# The two machines that fail today: a fixed seed, so that the failure is found
# on every run, and no shrinking (the pinned regressions below ARE the minimal
# counterexamples; shrinking a stateful failure costs minutes of store I/O).
_KNOWN_TO_FAIL = dict(_MACHINE_SETTINGS, max_examples=25, derandomize=True, database=None,
                      phases=(Phase.generate,))


def test_no_interleaving_of_one_client_records_never_sent_beside_an_order():
    """approve / lose the reply / lose the request / die / resume / reject /
    sweep / restart, in any order: at most one order per proposal, and no
    proposal reads "never traded" beside it. Every example starts from one
    approval of each fate, resumed after the price has moved. Every request
    that leaves, on a first attempt or on a resume, is for the order the
    proposal was reviewed with - one of six, drawn with the proposal."""
    run_state_machine_as_test(_FromEveryFateOfAnApproval, settings=settings(max_examples=10, **_MACHINE_SETTINGS))


@pytest.mark.parametrize('market', [Quote().last, 41.37, 2.56], ids=['at 100.00', 'at 41.37', 'at 2.56'])
def test_the_six_orders_of_the_machine_differ_from_the_default_in_every_field_an_order_has(market):
    """What the order dimension of the machine and of the pair test rests on.
    If the six were the default spec six times - or differed from it only in
    their limit, say - a retry without its exit legs would again be the same
    request as the first, and nothing above would notice.

    At each of three prices: six different specs per side, the first the
    default; ``propose`` accepts every one for an opening entry at that price;
    and over the two sides EVERY field of an execution spec takes a value the
    default does not have."""
    default = dataclasses.asdict(ExecutionSpec())
    differs = set()
    for side in ('BUY', 'SELL'):
        specs = execution_specs_for(side, market)
        assert len(specs) == len(EVERY_ORDER) and specs[0] == ExecutionSpec()
        assert len({tuple(sorted(spec.to_dict().items())) for spec in specs}) == len(specs), 'six DIFFERENT orders'
        for spec in specs:
            assert spec.validate(action=side, reference_price=market) == [], (side, spec)
            differs |= {name for name, value in dataclasses.asdict(spec).items() if value != default[name]}
        assert [spec.exit_type for spec in specs] == ['NONE', 'NONE', 'STOP_LOSS', 'BRACKET', 'BRACKET',
                                                      'TRAILING_STOP']
        assert [spec.order_type for spec in specs] == ['MARKET', 'LIMIT', 'MARKET', 'MARKET', 'LIMIT', 'LIMIT']
    assert differs == set(default), f'no order differs from the default in {sorted(set(default) - differs)}'


def test_at_a_price_of_cents_the_machine_proposes_the_plain_market_order():
    """The price of the machine can fall to where a cent is no room for a
    stop (0.4 x, step after step). ``_the_order`` then falls back to the
    default spec instead of proposing a leg that sits on its entry; at an
    ordinary price it is the order asked for."""
    machine = ApprovalMachine()
    try:
        machine.rpc.quote = Quote(last=0.01, ask=0.02, bid=0.01)
        built = {side: [machine._the_order(side, order) for order in EVERY_ORDER] for side in ('BUY', 'SELL')}
        for side, specs in built.items():
            assert all(spec.validate(action=side, reference_price=0.01) == [] for spec in specs), side
            assert specs[2:5] == [ExecutionSpec()] * 3, 'a stop that rounds onto its entry is not proposed'
        machine.rpc.quote = Quote(last=41.37, ask=41.4, bid=41.3)
        assert [machine._the_order('SELL', order) for order in EVERY_ORDER] == list(execution_specs_for('SELL', 41.37))
    finally:
        machine.teardown()


@pytest.mark.xfail(strict=True, reason=(
    'BUG-35: approve(resume=True) files an unresolved submission FAILED / never sent when the '
    'resume itself fails before placement (the last branch of sdk.py::MMR.approve), beside the order the '
    'first attempt placed'))
def test_nor_does_a_resume_while_the_catalogue_is_unreachable():
    run_state_machine_as_test(_WithAResumeWhileTheCatalogueIsDown, settings=settings(**_KNOWN_TO_FAIL))


@pytest.mark.xfail(strict=True, reason=(
    'decision needed: N5 (BUG-36, the undecided part): reject retires an APPROVED row whose approval '
    'is in flight (no minimum age; the evidence is read before the trader journals the intent). The '
    'order is then placed and the row stays FAILED with no order ids. Since 2026-12-11 approve logs '
    'the loss at ERROR; that does not put the order on the ledger'))
def test_nor_does_a_reject_that_lands_during_an_approval():
    run_state_machine_as_test(_WithARejectDuringAnApproval, settings=settings(**_KNOWN_TO_FAIL))


# --------------------------------------------------------------------------
# An approval and its resume, whatever becomes of each: every pair of fates
# --------------------------------------------------------------------------

# The fates in which the trader acts on the request (and, the first time, places).
_REACHES_THE_TRADER = ('delivered', 'the reply is lost', 'the connection drops after the trader acted',
                       'the process is killed after the trader acted')
_THE_PROCESS_DIES = ('the process is killed after the trader acted', 'the process is killed before the wire')


@pytest.mark.parametrize('first', EVERY_FATE)
def test_no_approval_and_resume_whatever_becomes_of_each_records_never_sent_beside_an_order(first):
    """Exhaustive where the machine above samples: for EVERY fate of an
    approval's placement request and EVERY fate of its resume's (6 x 6 pairs,
    the price moving in between), then an operator's reject - at once, and
    again when the claim is a hundred days old - a third resume that is
    delivered, and the expiry sweep. Each of the six orders a proposal can be
    for meets each fate of an approval and each fate of a resume once.

    After every step the ledger is compared with the broker (the machine's
    invariant), and the step with what must have happened, written out here
    from first principles and not read from the SDK:

      * a request leaves the SDK unless the row is already terminal or the
        process dies before the wire - and it is for the order that was
        reviewed, whichever attempt sends it;
      * the broker has one order from the first request the trader sees, and
        never a second;
      * the row is EXECUTED only if that first request was answered and the
        answer arrived; otherwise the claim stays (APPROVED) - through every
        later attempt, each of which the trader answers UNKNOWN;
      * NO attempt, resume or not, is ever flagged "never sent": in each of
        them either a request left or the row was already settled;
      * reject never retires the claim once the trader has seen a request for
        it, however young or old the claim is; a claim that has gone STALE
        and of which the trader has seen nothing, it does retire.

    What reject does to a claim that is seconds old and of which the trader
    has seen nothing YET is not stated here. Today it retires that one too,
    which is BUG-36 (the request that timed out may still arrive: see the
    regressions below); this test holds with a minimum age and without one.

    The resume is where this bites: the ONLY difference between "the reply to
    the first attempt was lost" and "the reply to the resume was lost" is the
    word resume, and a resume is not evidence of anything.
    """
    for index, second in enumerate(EVERY_FATE):
        machine = ApprovalMachine()
        try:
            size = ('amount', 400_000.0 + 37_000.0 * index) if index % 3 else ('quantity', 40.0 + index)
            proposal_id = machine.propose(
                CATALOGUE[(EVERY_FATE.index(first) + index) % len(CATALOGUE)], 'BUY' if index % 2 == 0 else 'SELL',
                size, STRATEGIES[index % len(STRATEGIES)] if index % 2 else None,
                order=(EVERY_FATE.index(first) + index) % len(EVERY_ORDER))
            placed = False                        # has the trader seen a request for it?

            def status():
                return machine.sdk._proposal_store().get(proposal_id).status

            def attempt(fate, *, resume):
                nonlocal placed
                where = f'{first!r}, then a resume under {second!r}: at {fate!r} (resume={resume})'
                settled = status() in ('EXECUTED', 'FAILED')
                requests_before = len(machine._requests_for(proposal_id))
                reply = machine._attempt(proposal_id, fate, resume=resume)
                machine.the_ledger_agrees_with_the_broker()

                leaves = not settled and fate != 'the process is killed before the wire'
                assert len(machine._requests_for(proposal_id)) - requests_before == int(leaves), where
                answered_and_heard = leaves and fate == 'delivered' and not placed
                placed = placed or (leaves and fate in _REACHES_THE_TRADER)
                assert len(machine.trader.orders_for(proposal_id)) == int(placed), where
                if not settled:
                    assert status() == ('EXECUTED' if answered_and_heard else 'APPROVED'), where
                if not settled and fate in _THE_PROCESS_DIES:
                    assert reply is None, where                       # nobody is left to hear a reply
                else:
                    assert reply.not_submitted is False, f'{where}: flagged never sent ({reply.error})'
                    assert reply.is_success() is answered_and_heard, where

            attempt(first, resume=False)
            machine.the_price_moves(0.4)
            attempt(second, resume=True)

            # An operator rejects at once. If the trader has seen a request, or
            # the row is settled, nothing changes. If it has not, the claim is
            # seconds old and its request may still be on the way: whether it
            # may be retired at all is BUG-36, so both answers are taken here.
            before = status()
            machine.reject(proposal_id)
            machine.the_ledger_agrees_with_the_broker()
            if placed or before != 'APPROVED':
                assert status() == before, (first, second)
            else:
                assert status() in ('APPROVED', 'FAILED'), (first, second)

            # A hundred days on, the claim is stale and the operator rejects
            # again. Now the answer is one: retired if the trader has seen
            # nothing of it, left alone if it has.
            machine.time_passes(proposal_id, STALE / dt.timedelta(hours=1))
            machine.reject(proposal_id)
            machine.the_ledger_agrees_with_the_broker()
            retired = before == 'APPROVED' and not placed
            assert status() == ('FAILED' if retired else before), (first, second)

            attempt('delivered', resume=True)
            machine.sweep()
            machine.the_ledger_agrees_with_the_broker()
            assert len(machine.trader.orders_for(proposal_id)) == int(placed) == int(not retired), (first, second)
        finally:
            machine.teardown()


# --------------------------------------------------------------------------
# The same interleavings, pinned, against the fake trader
# --------------------------------------------------------------------------

def _client(path, trader=None):
    rpc = RecordingRpc(trader=trader)
    return make_sdk(path, rpc, proposal_ttl_hours=TTL_HOURS), rpc


def _never_traded(row) -> bool:
    return row.status in TERMINAL_WITHOUT_AN_ORDER and not row.order_ids


@pytest.mark.xfail(strict=True, reason=(
    'BUG-35: a resume whose contract resolution fails is filed FAILED / never sent although the '
    'first attempt placed the order (the last branch of sdk.py::MMR.approve)'))
def test_a_resume_that_fails_before_placement_does_not_disown_the_first_order(tmp_duckdb_path):
    sdk, rpc = _client(tmp_duckdb_path)
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', quantity=40.0, **BHP.hints)
    rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))
    assert 'UNKNOWN' in str(sdk.approve(proposal_id).error)
    assert len(rpc.trader.orders_for(proposal_id)) == 1

    rpc.faults['resolve_symbol'] = ConnectionError('trader_service unreachable')
    resumed = sdk.approve(proposal_id, resume=True)

    row = sdk._proposal_store().get(proposal_id)
    assert resumed.not_submitted is False, 'an order IS at the broker'
    assert not _never_traded(row), f'{row.status} with order ids {row.order_ids} beside a live order'


@pytest.mark.xfail(strict=True, reason=(
    'decision needed: N5 (BUG-36, the undecided part): reject retires a claim whose approval is in '
    'flight; the order is then placed and the row stays FAILED with no order ids (approve logs the '
    'loss at ERROR since 2026-12-11; a terminal row is not rewritten)'))
def test_a_reject_during_an_approval_does_not_leave_a_failed_row_beside_the_order(tmp_duckdb_path):
    sdk, rpc = _client(tmp_duckdb_path)
    operator, _ = _client(tmp_duckdb_path, rpc.trader)
    proposal_id, _, _ = sdk.propose('SHOP', 'BUY', quantity=12.0, **SHOP.hints)
    outcome = []

    def reject_lands_first(_request):
        try:
            outcome.append(operator.reject(proposal_id, 'operator: looks stale'))
        except ValueError as refusal:
            outcome.append(refusal)

    rpc.before_place = reject_lands_first
    sdk.approve(proposal_id)

    row = sdk._proposal_store().get(proposal_id)
    at_broker = rpc.trader.orders_for(proposal_id)
    assert len(outcome) == 1
    assert not (at_broker and _never_traded(row)), (
        f'reject answered {outcome[0]!r}; the row is {row.status} with order ids {row.order_ids} '
        f'and order {at_broker[0]["order_id"]} is at the broker')


def _a_request_that_timed_out_arrives_after_an_operators_reject(path):
    """The approver's placement request times out at the client. It was not
    lost: it waits behind the trader's order lock (the case approve's own
    comment names - "the request may already be executing on trader_service").
    Moments later an operator sees an APPROVED row and nothing at the broker,
    and rejects it. Then the trader gets to the request."""
    sdk, rpc = _client(path)
    operator, _ = _client(path, rpc.trader)
    reviewed = execution_specs_for('BUY', Quote().last)[3]
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', quantity=40.0, **BHP.hints, execution=reviewed)
    rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
    assert 'UNKNOWN' in str(sdk.approve(proposal_id).error)
    (request,) = sent(rpc)
    assert rpc.trader.orders_for(proposal_id) == [], 'nothing is at the broker yet'

    try:
        answer = operator.reject(proposal_id, 'operator: approved and nothing at the broker')
    except ValueError as refusal:
        answer = refusal
    late = rpc.trader.place_expressive_order(**request)          # the request arrives after all
    return answer, late, sdk._proposal_store().get(proposal_id), rpc.trader.orders_for(proposal_id), reviewed


def test_a_request_the_client_gave_up_on_is_still_a_request_when_it_arrives(tmp_duckdb_path):
    """The scenario of the regression below, as far as it is true today and
    stays true under any repair of it: the request the approver timed out on
    is placed when the trader gets to it, whatever an operator did meanwhile
    (with ``require_proposal_approval`` off - the code default - the trader
    consults no proposal), and the order is the one that was reviewed.

    What the operator's reject ANSWERED in between is not asked here: it is
    the subject of the regression below. Today reject retires the claim and
    answers True; a repair of BUG-36 refuses it - by raising, or by answering
    False as reject does for a row it cannot reject - and this test is to
    pass under each of those. (It asserted "True or a ValueError" for a
    while, and a minimum age that answered False then failed two PASSING
    tests beside the xfails it is meant to flip.)"""
    _answer, late, _row, at_broker, reviewed = _a_request_that_timed_out_arrives_after_an_operators_reject(
        tmp_duckdb_path)
    (order,) = at_broker
    assert late.is_success()
    assert (order['con_id'], order['action'], order['quantity']) == (BHP.con_id, 'BUY', 40.0)
    assert order['execution_spec'] == reviewed.to_dict() and order['execution_spec']['exit_type'] == 'BRACKET'


@pytest.mark.xfail(strict=True, reason=(
    'BUG-36: reject of an APPROVED row has no minimum age. A placement request that timed out at the '
    'client may still be on its way to the trader; a reject moments later finds no evidence YET, retires '
    'the claim to FAILED with no order ids, and the request then arrives and is placed (sdk.py::MMR.reject)'))
def test_a_reject_moments_after_a_request_timed_out_does_not_disown_the_order_it_becomes(tmp_duckdb_path):
    """That nothing can be found for a claim that is seconds old says nothing:
    its request is still travelling. A proposal for which an order "was or MAY
    HAVE BEEN submitted" must not read FAILED with no order ids (S09 property
    2). With a minimum age on the claim the reject is refused and this passes;
    the exhaustive pair test above takes either answer for this step."""
    answer, _late, row, at_broker, _reviewed = _a_request_that_timed_out_arrives_after_an_operators_reject(
        tmp_duckdb_path)
    assert not (at_broker and _never_traded(row)), (
        f'reject answered {answer!r} moments after the approval; the row is {row.status} with order ids '
        f'{row.order_ids} and order {at_broker[0]["order_id"]} is at the broker')


def _a_reject_during_the_approval_of_a_proposal_written_hours_ago(path):
    """The reject-during-an-approval interleaving, for a proposal that was
    reviewed for three hours before it was approved - the ordinary case: an
    operator approves what was proposed earlier in the day."""
    sdk, rpc = _client(path)
    operator, _ = _client(path, rpc.trader)
    reviewed = execution_specs_for('SELL', Quote().last)[4]
    proposal_id, _, _ = sdk.propose('SHOP', 'SELL', quantity=12.0, **SHOP.hints, execution=reviewed)
    backdate(sdk._proposal_store(), proposal_id, dt.timedelta(hours=3))       # well inside the 24-hour TTL
    outcome = []

    def reject_lands_first(_request):
        try:
            outcome.append(operator.reject(proposal_id, 'operator: looks stale'))
        except ValueError as refusal:
            outcome.append(refusal)

    rpc.before_place = reject_lands_first
    sdk.approve(proposal_id)
    return outcome, sdk._proposal_store().get(proposal_id), rpc.trader.orders_for(proposal_id), reviewed


def test_an_approval_of_a_proposal_written_hours_ago_places_its_order_whatever_a_reject_did(tmp_duckdb_path):
    """The scenario of the regression below, as far as it is true today and
    stays true under any repair: the reject lands once, between the claim and
    the trader, and the order that was reviewed is placed - a proposal three
    hours old is well inside its TTL.

    What the reject answered is, again, the regression's subject and not this
    test's: True today, a refusal - raised or returned - under a repair."""
    outcome, _row, at_broker, reviewed = _a_reject_during_the_approval_of_a_proposal_written_hours_ago(
        tmp_duckdb_path)
    assert len(outcome) == 1, 'the reject lands once: it came back with an answer or with a refusal'
    (order,) = at_broker
    assert (order['con_id'], order['action'], order['quantity']) == (SHOP.con_id, 'SELL', 12.0)
    assert order['execution_spec'] == reviewed.to_dict() and order['execution_spec']['tif'] == 'GTD'


@pytest.mark.xfail(strict=True, reason=(
    "BUG-36: the age reject does not look at is the CLAIM's, not the proposal's. A proposal written "
    'three hours ago and approved this instant has an approval in flight; reject retires it all the '
    'same, and the order is placed beside a FAILED row with no order ids (sdk.py::MMR.reject)'))
def test_how_long_ago_a_proposal_was_written_says_nothing_about_an_approval_in_flight(tmp_duckdb_path):
    """The regressions above use a proposal written an instant before its
    approval, where the age of the PROPOSAL and the age of the CLAIM are the
    same few milliseconds. They are not the same thing: a reject that refused
    only proposals younger than some minutes would pass those and leave this
    one exactly as it is today."""
    outcome, row, at_broker, _reviewed = _a_reject_during_the_approval_of_a_proposal_written_hours_ago(
        tmp_duckdb_path)
    assert not (at_broker and _never_traded(row)), (
        f'reject answered {outcome[0]!r} while the approval of a three-hour-old proposal was in flight; '
        f'the row is {row.status} with order ids {row.order_ids} and order {at_broker[0]["order_id"]} '
        f'is at the broker')


def _lost_final_transition(path):
    """The order is placed; another writer retires the claim before approve records it."""
    sdk, rpc = _client(path)
    proposal_id, _, _ = sdk.propose('ES', 'SELL', quantity=3.0, **ES_FUTURE.hints)
    store = sdk._proposal_store()
    real = store.try_transition

    def another_writer_wins(id, from_status, to_status, **kwargs):
        if to_status == 'EXECUTED':
            assert real(id, 'APPROVED', 'FAILED', rejection_reason='another writer')
        return real(id, from_status, to_status, **kwargs)

    store.try_transition = another_writer_wins
    reply = sdk.approve(proposal_id)
    store.try_transition = real
    (order,) = rpc.trader.orders_for(proposal_id)
    return reply, store.get(proposal_id), order


def test_a_lost_final_transition_still_hands_the_order_ids_to_the_caller(tmp_duckdb_path):
    """Whatever became of the row, the caller is told which broker orders exist."""
    reply, _row, order = _lost_final_transition(tmp_duckdb_path)
    assert reply.obj == [order['order_id']]
    assert reply.not_submitted is False


@pytest.mark.xfail(strict=True, reason=(
    'decision needed: new (U05 review; decide with N5 and with U29, which owns AutoExecutor._submit_intent) '
    '- BUG-36 A, the reply: approve reports plain success while the row records nothing (the loss is logged '
    'at ERROR since 2026-12-11). Answering UNKNOWN with the order ids moves an AutoExecutor close onto the '
    'return that adopts an order by its receipt, which records neither the bar nor the cooldown, so the next '
    'BUY signal re-opens inside the cooldown or on the bar of that close (tests/test_approve_exit_orders.py)'))
def test_a_lost_final_transition_is_not_reported_as_a_recorded_success(tmp_duckdb_path):
    reply, row, order = _lost_final_transition(tmp_duckdb_path)
    assert row.order_ids != [order['order_id']], 'the scenario: the ledger did not record the order'
    assert not reply.is_success(), 'success is reported for an order the ledger does not show'


@pytest.mark.xfail(strict=True, reason=(
    'decision needed: N5 (BUG-36, the undecided part): `mmr reject --all` lists PENDING rows and then rejects '
    'each id; a row an approver claimed in between is APPROVED by then and is retired to FAILED '
    '(mmr_cli.py::_handle_reject). Making the '
    'command pending-only (BUG-36 B) was tried on 2026-12-11 and taken back: with the approval requirement on, '
    'the retired claim is what stops an OPENING the reject reaches before the trader does, and leaving the '
    'claim alone sent it (tests/test_approve_exit_orders.py, the two `reject --all` sections)'))
def test_reject_all_leaves_a_row_that_was_claimed_meanwhile(tmp_duckdb_path):
    from trader import mmr_cli as cli
    sdk, rpc = _client(tmp_duckdb_path)
    proposal_id, _, _ = sdk.propose('AMD', 'BUY', quantity=9.0, **AMD.hints)
    store = sdk._proposal_store()
    real_query = store.query

    def an_approver_claims_after_the_listing(*args, **kwargs):
        rows = real_query(*args, **kwargs)
        assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
        return rows

    store.query = an_approver_claims_after_the_listing
    cli._handle_reject(sdk, argparse.Namespace(all=True, reason='cleanup', proposal_id=None))

    assert store.get(proposal_id).status == 'APPROVED', 'the approver holds the claim; its order may be in flight'


def test_every_approve_flag_a_remedy_names_is_one_the_cli_accepts():
    from trader import mmr_cli as cli
    from trader.data import proposal_expiry
    from trader.data.proposal_store import ProposalStore
    from trader.trading.trading_runtime import Trader
    remedies = '\n'.join([inspect.getsource(Trader.sweep_stale_proposals),
                          ProposalStore.stale_approved.__doc__ or '', proposal_expiry.__doc__ or ''])
    named = sorted(set(re.findall(r'approve (--[a-z][a-z-]*)', remedies)))
    parser = cli.build_parser()
    rejected = []
    for flag in named:
        try:
            parser.parse_args(['approve', '74', flag])
        except SystemExit:
            rejected.append(flag)
    assert not rejected, f'remedies name flags `mmr approve` does not have: {rejected}'


# --------------------------------------------------------------------------
# The same interleavings against the REAL server
# --------------------------------------------------------------------------

def _lose_the_first_reply(ctx, monkeypatch):
    rpc = ctx.sdk._client.rpc()
    real = rpc.place_expressive_order
    lost = []

    def place_then_lose_the_reply(**kwargs):
        result = real(**kwargs)
        if not lost:
            lost.append(True)
            raise TimeoutError('RPC reply lost after the server placed the order')
        return result

    monkeypatch.setattr(rpc, 'place_expressive_order', place_then_lose_the_reply)


def _first_attempt_placed_and_lost_its_reply(ctx, monkeypatch) -> int:
    proposal_id = _receipt_proposal(ctx)
    _lose_the_first_reply(ctx, monkeypatch)
    first = ctx.sdk.approve(proposal_id)
    assert not first.is_success() and 'UNKNOWN' in str(first.error) and first.not_submitted is False
    assert ctx.proposals.get(proposal_id).status == 'APPROVED'
    assert len(ctx.server.placed) == 1, 'the order IS at the (fake) broker'
    return proposal_id


def test_real_server_a_resume_after_a_lost_reply_places_nothing_more(receipt_owner, monkeypatch):
    """Control (true today): the server's intent journal answers the resume
    UNKNOWN, the claim is kept, and there is still exactly one order."""
    ctx = receipt_owner
    proposal_id = _first_attempt_placed_and_lost_its_reply(ctx, monkeypatch)

    resumed = ctx.sdk.approve(proposal_id, resume=True)

    assert not resumed.is_success() and 'UNKNOWN' in str(resumed.error)
    assert resumed.not_submitted is False
    assert ctx.proposals.get(proposal_id).status == 'APPROVED'
    assert len(ctx.server.placed) == 1
    first, retry = ctx.calls
    assert {name: retry[name] for name in ('action', 'quantity', 'client_intent_id', 'execution_spec')} == {
        name: first[name] for name in ('action', 'quantity', 'client_intent_id', 'execution_spec')}


def test_real_server_a_resume_the_trader_refuses_outright_is_failed_and_never_sent(receipt_owner, monkeypatch):
    """Control (true today), and the line a fix of BUG-35 has to keep: the
    first request never reached the server; the resume is the first the trader
    sees, its gates refuse it, and its reply says so itself (``not_submitted``).
    Nothing was placed by either attempt: FAILED / never sent is correct."""
    ctx = receipt_owner
    proposal_id = _receipt_proposal(ctx)
    rpc = ctx.sdk._client.rpc()
    real = rpc.place_expressive_order
    dropped = []

    def drop_the_first_request(**kwargs):
        if not dropped:
            dropped.append(True)
            raise TimeoutError('the request never arrived')
        return real(**kwargs)

    monkeypatch.setattr(rpc, 'place_expressive_order', drop_the_first_request)
    assert 'UNKNOWN' in str(ctx.sdk.approve(proposal_id).error)
    assert ctx.server.placed == [] and ctx.proposals.get(proposal_id).status == 'APPROVED'
    ctx.server.risk_gate = None                           # the gates now refuse every open

    resumed = ctx.sdk.approve(proposal_id, resume=True)

    assert ctx.receipts[-1].not_submitted is True, "the trader's own statement"
    assert not resumed.is_success() and resumed.not_submitted is True
    assert ctx.server.placed == []
    row = ctx.proposals.get(proposal_id)
    assert row.status == 'FAILED' and row.order_ids == []


@pytest.mark.xfail(strict=True, reason=(
    'BUG-35: with the catalogue unreachable a resume is filed FAILED / never sent beside the '
    'order the real server placed (the last branch of sdk.py::MMR.approve)'))
def test_real_server_a_resume_with_resolution_unavailable_keeps_the_claim(receipt_owner, monkeypatch):
    ctx = receipt_owner
    proposal_id = _first_attempt_placed_and_lost_its_reply(ctx, monkeypatch)

    def unavailable(*args, **kwargs):
        raise ConnectionError('trader_service unreachable')

    monkeypatch.setattr(ctx.sdk, 'resolve', unavailable)
    resumed = ctx.sdk.approve(proposal_id, resume=True)

    row = ctx.proposals.get(proposal_id)
    assert len(ctx.server.placed) == 1
    assert resumed.not_submitted is False
    assert not _never_traded(row), f'{row.status} with order ids {row.order_ids} beside a live order'


@pytest.mark.xfail(strict=True, reason=(
    'BUG-35: a resume past proposal_ttl_hours with approval required is refused by the server '
    '("Opening authorization refused", trader_service_api.py::TraderServiceApi.place_expressive_order) '
    'and the SDK files that refusal FAILED / never sent beside the order the first attempt placed '
    '(sdk.py::MMR.approve, where a clean refusal is answered)'))
def test_real_server_a_resume_refused_for_age_keeps_the_claim(receipt_owner, monkeypatch):
    ctx = receipt_owner
    ctx.server.proposal_ttl = dt.timedelta(hours=TTL_HOURS)
    proposal_id = _first_attempt_placed_and_lost_its_reply(ctx, monkeypatch)
    # A day and a bit later the trader's own WARNING tells the operator to resume.
    stale = dt.datetime.now() - dt.timedelta(hours=30)
    ctx.proposals.db.execute('UPDATE trade_proposals SET created_at = ?, updated_at = ? WHERE id = ?',
                             [stale, stale, proposal_id], fetch='none')
    assert ctx.server.sweep_stale_proposals()['stale_approved'] == [proposal_id]

    resumed = ctx.sdk.approve(proposal_id, resume=True)

    row = ctx.proposals.get(proposal_id)
    assert len(ctx.server.placed) == 1
    assert resumed.not_submitted is False
    assert not _never_traded(row), f'{row.status} with order ids {row.order_ids} beside a live order'


@pytest.mark.xfail(strict=True, reason=(
    'decision needed: N5 (BUG-36, the undecided part): reject of an APPROVED row reads its evidence '
    'before the real trader has journalled the intent; the order is then placed and the row stays '
    'FAILED with no order ids'))
def test_real_server_a_reject_during_an_approval_keeps_the_ledger_true(receipt_owner, monkeypatch):
    from trader.messaging.trader_service_api import TraderServiceApi
    ctx = receipt_owner
    ctx.server.require_proposal_approval = False          # the code default: the server reads no proposal
    proposal_id = _receipt_proposal(ctx)
    rpc = ctx.sdk._client.rpc()
    api = TraderServiceApi(ctx.server)
    real_place = rpc.place_expressive_order
    rpc.execution_snapshot = lambda **kwargs: asyncio.run(api.execution_snapshot(**kwargs))
    rpc.get_trades = lambda: {}
    outcome = []

    def reject_lands_first(**kwargs):
        try:
            outcome.append(ctx.sdk.reject(proposal_id, 'operator: looks stale'))
        except ValueError as refusal:
            outcome.append(refusal)
        return real_place(**kwargs)

    monkeypatch.setattr(rpc, 'place_expressive_order', reject_lands_first)
    ctx.sdk.approve(proposal_id)

    row = ctx.proposals.get(proposal_id)
    assert len(outcome) == 1
    assert not (ctx.server.placed and _never_traded(row)), (
        f'reject answered {outcome[0]!r}; the row is {row.status} with order ids {row.order_ids} '
        f'and {len(ctx.server.placed)} order(s) are at the broker')


def test_real_server_reject_refuses_once_the_trader_has_journalled_the_order(receipt_owner, monkeypatch):
    """Control (true today): AFTER the trader journalled the intent, reject
    finds the order under it in the durable journal and refuses - however old
    the claim has become."""
    from trader.messaging.trader_service_api import TraderServiceApi
    ctx = receipt_owner
    proposal_id = _first_attempt_placed_and_lost_its_reply(ctx, monkeypatch)
    backdate(ctx.proposals, proposal_id, STALE)
    rpc = ctx.sdk._client.rpc()
    api = TraderServiceApi(ctx.server)
    rpc.execution_snapshot = lambda **kwargs: asyncio.run(api.execution_snapshot(**kwargs))
    rpc.get_trades = lambda: {}                           # the in-memory book was lost in a restart

    with pytest.raises(ValueError, match='broker evidence'):
        ctx.sdk.reject(proposal_id)

    assert ctx.proposals.get(proposal_id).status == 'APPROVED'


# --------------------------------------------------------------------------
# reject of an APPROVED row: the evidence, exhaustively
# --------------------------------------------------------------------------

_INTENT = 'orb_bhp:open:7c1'
_OTHER_INTENT = 'orb_bhp:open:7c10'          # shares a prefix; must not be mistaken for it


def _book_order(order_id, intent, status, owner='orb_bhp'):
    from types import SimpleNamespace
    return SimpleNamespace(order=SimpleNamespace(orderId=order_id, orderRef=f'{owner}|mmr:{intent}'),
                           orderStatus=SimpleNamespace(status=status))


def _bare_reference_order(order_id, intent, status):
    from types import SimpleNamespace
    return SimpleNamespace(order=SimpleNamespace(orderId=order_id, orderRef=intent),
                           orderStatus=SimpleNamespace(status=status))


_UNREADABLE = ConnectionError('trader_service unreachable')

# name -> (what the row itself records, is it evidence that an order exists?)
_ROW = {'no order ids on the row': ([], False), 'order ids on the row': ([812], True)}
# name -> (what execution_snapshot answers or raises, verdict)   verdict: True evidence, None unreadable
_JOURNAL = {
    'journal empty': ({'orders': [], 'executions': []}, False),
    'journal holds an order': ({'orders': [{'orderId': 812, 'clientId': 7}], 'executions': []}, True),
    'journal holds an execution': ({'orders': [], 'executions': [{'execId': '0001.01', 'shares': 40}]}, True),
    'journal unreadable': (_UNREADABLE, None),
}
# name -> (what get_trades answers or raises, verdict)
_BOOK = {
    'book empty': ({}, False),
    'book: working order of this intent': ({812: [_book_order(812, _INTENT, 'Submitted')]}, True),
    'book: pre-submitted order of this intent': ({812: [_book_order(812, _INTENT, 'PreSubmitted')]}, True),
    'book: FILLED order of this intent': ({812: [_book_order(812, _INTENT, 'Filled')]}, True),
    'book: cancel pending on this intent': ({812: [_book_order(812, _INTENT, 'PendingCancel')]}, True),
    # An order that is IN FLIGHT is an order. PendingSubmit is what a trade
    # reads from the moment it is sent until the broker answers - the window in
    # which an operator's reject can meet an approval that is still running
    # (BUG-36). ApiPending is the same wait on the gateway's side. Disconnected
    # is what ib_async 3 shows for EVERY live order after a socket drop: a fact
    # about the transport, which says nothing about the order having ended.
    'book: just-sent order of this intent': ({812: [_book_order(812, _INTENT, 'PendingSubmit')]}, True),
    'book: order of this intent held at the gateway': ({812: [_book_order(812, _INTENT, 'ApiPending')]}, True),
    'book: order of this intent after a socket drop': ({812: [_book_order(812, _INTENT, 'Disconnected')]}, True),
    'book: cancelled order of this intent': ({812: [_book_order(812, _INTENT, 'Cancelled')]}, False),
    'book: api-cancelled order of this intent': ({812: [_book_order(812, _INTENT, 'ApiCancelled')]}, False),
    'book: inactive order of this intent': ({812: [_book_order(812, _INTENT, 'Inactive')]}, False),
    'book: working order of another intent': ({813: [_book_order(813, _OTHER_INTENT, 'Submitted')]}, False),
    # The reference of an order is `<owner>|mmr:<intent>`; one that IS the
    # intent id, with no owner in front, is this intent's as well. One that
    # merely starts with it is not.
    'book: working order whose reference is the bare intent id': (
        {812: [_bare_reference_order(812, _INTENT, 'Submitted')]}, True),
    'book: working order whose bare reference only starts with the intent id': (
        {813: [_bare_reference_order(813, _OTHER_INTENT, 'Submitted')]}, False),
    # The book is a mapping of LISTS of trades: the order of this intent need
    # not be the first of its list, and a list may be empty or missing.
    'book: order of this intent behind another in the same list': (
        {4815747: None, 4391: [],
         4036812: [_book_order(813, _OTHER_INTENT, 'Submitted'), _book_order(812, _INTENT, 'Submitted')]}, True),
    'book unreadable': (_UNREADABLE, None),
}


@pytest.mark.parametrize('row_case, journal_case, book_case',
                         list(itertools.product(_ROW, _JOURNAL, _BOOK)))
def test_reject_retires_an_approved_claim_only_when_every_source_shows_no_order(
        tmp_duckdb_path, row_case, journal_case, book_case):
    """``reject`` of a stale APPROVED row (a claim that never reached a terminal
    state; here 100 days old) marks it FAILED - "this never traded". It may do
    that only when the row has no order ids AND the trader's durable journal
    shows nothing under the intent AND the broker book shows no live or filled
    order of the intent, with BOTH sources readable. Any evidence, or any
    source it cannot read, refuses and leaves the claim in place.

    2 x 4 x 16 = 128 combinations; the oracle is the sentence above. (Which
    order STATUSES count as "live or filled" is the next test: every status
    there is.)
    """
    order_ids, row_evidence = _ROW[row_case]
    journal_answer, journal_evidence = _JOURNAL[journal_case]
    book_answer, book_evidence = _BOOK[book_case]
    sdk, rpc = _client(tmp_duckdb_path)
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', quantity=40.0, **BHP.hints,
                                    metadata={'strategy': 'orb_bhp', 'client_intent_id': _INTENT})
    store = sdk._proposal_store()
    assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    backdate(store, proposal_id, STALE)
    if order_ids:
        store.db.execute('UPDATE trade_proposals SET order_ids = ? WHERE id = ?',
                         [str(order_ids), proposal_id], fetch='none')

    def answer(value):
        def call(*args, **kwargs):
            if isinstance(value, BaseException):
                raise value
            return value
        return call

    rpc._rpc_execution_snapshot = answer(journal_answer)
    rpc._rpc_get_trades = answer(book_answer)

    may_retire = (not row_evidence and journal_evidence is False and book_evidence is False)
    if may_retire:
        assert sdk.reject(proposal_id) is True
        row = store.get(proposal_id)
        assert row.status == 'FAILED' and 'no broker evidence' in row.rejection_reason
    else:
        with pytest.raises(ValueError):
            sdk.reject(proposal_id)
        assert store.get(proposal_id).status == 'APPROVED'
    assert sent(rpc) == []


def _every_order_status_ib_async_has() -> list:
    """The status vocabulary of the installed ib_async, read from the library:
    its named statuses and every member of its status sets."""
    from ib_async.order import OrderStatus
    named = {value for name, value in vars(OrderStatus).items() if isinstance(value, str) and name == value}
    sets = [value for value in vars(OrderStatus).values() if isinstance(value, frozenset)]
    return sorted(named.union(*sets))


def _ended_without_a_trade() -> frozenset:
    """ib_async's own classification: the statuses in which an order is DONE,
    less the one in which it traded."""
    from ib_async.order import OrderStatus
    return OrderStatus.DoneStates - {'Filled'}


_NO_STATUS_YET = ''                           # a trade the broker has not reported on at all
_A_STATUS_NOBODY_KNOWS = 'SomethingNewInIb11'    # what an upgrade of the gateway or the library may bring


def test_the_status_vocabulary_is_the_one_the_table_below_was_written_for():
    """A status ib_async adds, or re-classifies as done, fails here first: say
    what it means for ``reject`` before the table goes on passing without it."""
    assert _every_order_status_ib_async_has() == [
        'ApiCancelled', 'ApiPending', 'ApiUpdate', 'Cancelled', 'Disconnected', 'Filled', 'Inactive',
        'PendingCancel', 'PendingSubmit', 'PreSubmitted', 'Submitted', 'ValidationError']
    assert _ended_without_a_trade() == {'Cancelled', 'ApiCancelled', 'Inactive'}


@pytest.mark.parametrize('status', _every_order_status_ib_async_has() + [_NO_STATUS_YET, _A_STATUS_NOBODY_KNOWS],
                         ids=lambda status: status or 'no status yet')
def test_an_order_of_the_intent_is_evidence_in_every_status_but_those_that_ended_without_a_trade(
        tmp_duckdb_path, status):
    """For EVERY order status ib_async 3 can report - read from the library,
    not listed here - and for a status that is blank or unknown: a book order
    of the proposal's intent stops ``reject`` from retiring the claim, unless
    the status is one in which the order ENDED WITHOUT TRADING (ib_async's
    done states less ``Filled``).

    The row has no order ids and the journal is empty, so the book alone
    decides; a working order of ANOTHER intent sits beside it and must not
    count. The harm of getting one wrong is a row that reads FAILED - "this
    never traded" - beside an order that is being sent (PendingSubmit,
    ApiPending), is working behind a dropped socket (Disconnected) or is
    working under a warning (ValidationError: what ib_async shows while IB's
    notice 2109 is on a market or stop order). Unknown is never "no order".
    """
    sdk, rpc = _client(tmp_duckdb_path)
    proposal_id, _, _ = sdk.propose('BHP', 'SELL', quantity=15.0, **BHP_ADR.hints,
                                    metadata={'strategy': 'orb_bhp', 'client_intent_id': _INTENT})
    store = sdk._proposal_store()
    assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    backdate(store, proposal_id, STALE)
    rpc._rpc_execution_snapshot = lambda **kwargs: {'orders': [], 'executions': []}
    rpc._rpc_get_trades = lambda: {813: [_book_order(813, _OTHER_INTENT, 'Submitted')],
                                   812: [_book_order(812, _INTENT, status)]}

    if status in _ended_without_a_trade():
        assert sdk.reject(proposal_id) is True
        assert store.get(proposal_id).status == 'FAILED'
    else:
        with pytest.raises(ValueError, match='broker order 812'):
            sdk.reject(proposal_id)
        assert store.get(proposal_id).status == 'APPROVED', f'the claim was retired beside a {status!r} order'
    assert sent(rpc) == []


def test_reject_reads_the_journal_under_the_proposals_own_intent_id(tmp_duckdb_path):
    """A strategy proposal is journalled under the executor's intent id, a
    manual one under ``proposal:<id>``: the evidence is asked for by that id."""
    sdk, rpc = _client(tmp_duckdb_path)
    manual, _, _ = sdk.propose('NVDA', 'SELL', quantity=7.0, **NVDA.hints)
    strategy, _, _ = sdk.propose('BHP', 'BUY', quantity=40.0, **BHP_ADR.hints,
                                 metadata={'strategy': 'orb_bhp', 'client_intent_id': _INTENT})
    store = sdk._proposal_store()
    for proposal_id in (manual, strategy):
        assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
        backdate(store, proposal_id, STALE)
        assert sdk.reject(proposal_id) is True
    asked = [kwargs['intent_id'] for name, _args, kwargs in rpc.calls if name == 'execution_snapshot']
    assert asked == [f'proposal:{manual}', _INTENT]


@pytest.mark.parametrize('metadata, owner, intent', [
    (None, 'proposal', 'proposal:{id}'),
    ({'strategy': 'orb_bhp', 'client_intent_id': _INTENT}, 'orb_bhp', _INTENT),
    ({'strategy': 'llm'}, 'llm', 'proposal:{id}'),        # a named writer that journals nothing of its own
], ids=['manual', 'a strategy with its own intent id', 'a named writer without one'])
def test_the_order_carries_its_writers_name_and_intent_id(tmp_duckdb_path, metadata, owner, intent):
    """The owner label is what attributes the fill (`mmr strategies pnl`); the
    intent id is the key the trader journals the submission under - and the
    key ``reject`` and the executor's reconciliation look it up by."""
    sdk, rpc = _client(tmp_duckdb_path)
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', quantity=40.0, **BHP.hints, metadata=metadata)

    assert sdk.approve(proposal_id).is_success()

    (request,) = sent(rpc)
    assert (request['algo_name'], request['client_intent_id']) == (owner, intent.format(id=proposal_id))
    (order,) = rpc.trader.orders_for(proposal_id)
    assert (order['owner'], order['intent_id']) == (owner, intent.format(id=proposal_id))


def test_a_strategy_proposal_whose_reply_was_lost_cannot_be_rejected(tmp_duckdb_path):
    """A strategy's proposal is journalled by the trader under the executor's
    intent id, not under ``proposal:<id>``. After a lost reply its order is at
    the broker under THAT id; ``reject`` asks for evidence under the same id,
    finds the order and refuses. (Were approval to submit under any other id,
    reject would look in the wrong place and file the proposal FAILED - "never
    traded" - beside the live order.)"""
    sdk, rpc = _client(tmp_duckdb_path)
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', quantity=40.0, **BHP.hints,
                                    metadata={'strategy': 'orb_bhp', 'client_intent_id': _INTENT})
    rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))
    assert 'UNKNOWN' in str(sdk.approve(proposal_id).error)
    (order,) = rpc.trader.orders_for(proposal_id)
    assert (order['owner'], order['intent_id']) == ('orb_bhp', _INTENT)
    backdate(sdk._proposal_store(), proposal_id, STALE)

    with pytest.raises(ValueError, match='broker evidence'):
        sdk.reject(proposal_id, 'operator: looks stale')

    row = sdk._proposal_store().get(proposal_id)
    assert row.status == 'APPROVED' and not _never_traded(row), 'the claim stands: its order is at the broker'
    assert [name for name, _args, kwargs in rpc.calls
            if name == 'execution_snapshot' and kwargs['intent_id'] == _INTENT], 'evidence was asked for by that id'


def test_reject_of_a_pending_row_needs_no_trader(tmp_duckdb_path):
    sdk, rpc = _client(tmp_duckdb_path)
    proposal_id, _, _ = sdk.propose('AAPL', 'BUY', quantity=2.0, **AAPL_CALL.hints)
    sdk._client = None                                   # trader_service is down
    assert sdk.reject(proposal_id, 'changed thesis') is True
    row = sdk._proposal_store().get(proposal_id)
    assert (row.status, row.rejection_reason) == ('REJECTED', 'changed thesis')
