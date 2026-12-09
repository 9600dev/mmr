"""An approved proposal authorises its own order and no other - through the real handler.

With ``require_proposal_approval`` on, ``TraderServiceApi.place_expressive_order``
reads the stored proposal and compares the wire request with it before any
opening share may be placed. Until now four of its conditions were pinned
(no proposal id, a changed quantity, the amount budget, the age); the other
ten could each be replaced by ``True`` - and the whole match by
``bool(proposal)`` - with every test green (gap register G25).

Everything here drives the REAL path: ``TraderServiceApi`` over the review
harness (the real ``Trader``, splitter, risk gate, intent journal and
placement chokepoint; a fake broker that records what it is sent) and the real
``ProposalStore`` on a temporary database. The fixtures are deliberately not
unit: the approved order is a 7-share LIMIT owned by a strategy, with currency
and venue hints, quoted at bid != ask != last; the amount cases use an option
(multiplier 100) on a CAD-base account with USD at 1.40; a second account's
rows sit beside the pinned account's.

The file has five parts:

1. the exact order is placed, and one refusal per condition of the match -
   for the owner and the idempotency key also the NEAR MISSES of the approved
   text (another case, padding, a cut, a longer one): a comparison that
   forgives any of them hands the approval to another owner or spends it twice;
2. the same statement quantified: ANY non-empty set of perturbations is
   refused, and under one approval ANY sequence of requests places at most the
   one exact order;
3. a differential check of the handler against a transcription of the
   authorization block as it stood at a46ee8a - the evidence that moving the
   decision into ``trader.trading.proposal_authorization`` changed no verdict;
4. the defects of this block, pinned as strict xfails: BUG-56, BUG-59, and
   two the gap register does not hold ('WP-04 finding 1': one approval is
   spent once per spelling of its id; 'WP-04 finding 3': a request that
   matches and cannot be placed spends the approval);
5. the pure module itself: which flag each difference turns off.

No outcome here depends on the wall clock: every stored row is dated from
``NOW``, and wherever a time to live is set the age is judged at ``NOW``
(``_clock``).
"""

import asyncio
import contextlib
import copy
import datetime as dt
import math
import tempfile

from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, NamedTuple, Optional
from unittest import mock

import numpy as np
import pytest

from hypothesis import event, example, given, HealthCheck, settings, strategies as st
from ib_async import Contract, Forex, Option, Position
from review.test_review_order_contract import _coordinated_trader, _stock, _trader
from trader.common.reactivex import SuccessFail
from trader.data.proposal_store import ProposalStore
from trader.messaging import clientserver, trader_service_api
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import TradeLogSimple
from trader.trading import proposal_authorization as authorization
from trader.trading.order_split import SplitPlan
from trader.trading.proposal import ExecutionSpec, TradeProposal
from trader.trading.risk_gate import RiskGate, RiskInputs, RiskLimits


MISMATCH = ('Opening authorization refused: proposal is not APPROVED or does not match '
            'the exact submitted contract, quantity and execution')
DAY = dt.timedelta(hours=24)
# Every stored row is dated from this instant, and wherever a time to live is
# set the age is judged at it (``_clock``): no outcome depends on the wall clock.
NOW = dt.datetime(2026, 12, 8, 15, 0, 0)
FRESH = dt.timedelta(hours=1)


# --------------------------------------------------------------------------- harness

def _close(trader) -> None:
    """Stop the lifecycle worker and close the journals the harness opened."""
    tracker = getattr(trader, 'order_tracker', None)
    if tracker is None:
        return
    try:
        tracker.close(timeout=1)
    finally:
        if getattr(tracker, '_journal', None) is not None:
            tracker._journal.close()
        journal = getattr(trader, '_server_order_journal', None)
        if journal is not None:
            journal.journal.close()
        if getattr(tracker, '_temporary', None) is not None:
            tracker._temporary.cleanup()


def _audit(**over) -> Contract:
    """The approved instrument as ``sdk.approve`` resolves it: SMART-routed, NASDAQ-listed."""
    fields = dict(secType='STK', symbol='AUDIT', exchange='SMART', currency='USD', conId=100,
                  primaryExchange='NASDAQ')
    fields.update(over)
    return Contract(**fields)


def _approval_trader(directory, *, held=0, quoted: Optional[Contract] = None,
                     last=10.00, ask=10.05, bid=9.95,
                     base='USD', nav=1_000_000.0, rates: Optional[Dict[str, float]] = None):
    """The review harness with approval required, a real risk gate and a real quote.

    ``rates`` are IB ExchangeRate rows of the pinned account (currency -> base
    per unit). A second account's rows are always present and always wrong.
    """
    trader = _coordinated_trader(Path(directory), held=held)
    trader.require_proposal_approval = True
    trader.risk_gate = RiskGate(RiskLimits(), trader.event_store)
    ticker = SimpleNamespace(contract=quoted if quoted is not None else _stock(),
                             last=last, close=last * 0.98, ask=ask, bid=bid)
    trader.client.get_snapshot.return_value = ticker
    trader.client.ib.tickers = lambda: [ticker]
    rows = [SimpleNamespace(account=trader.ib_account, tag='NetLiquidation', currency=base, value=str(nav)),
            SimpleNamespace(account='DU_SOMEONE_ELSE', tag='NetLiquidation', currency=base, value='7')]
    for currency, rate in (rates or {}).items():
        rows.append(SimpleNamespace(account=trader.ib_account, tag='ExchangeRate',
                                    currency=currency, value=str(rate)))
        rows.append(SimpleNamespace(account='DU_SOMEONE_ELSE', tag='ExchangeRate',
                                    currency=currency, value='99'))
    trader.client.ib.accountValues = lambda: rows
    trader.gather_risk_inputs = lambda: RiskInputs(
        open_order_count=0, daily_pnl=0, daily_pnl_evaluable=True,
        portfolio_value=nav, portfolio_value_evaluable=True)
    trader.check_order_margin.return_value = {'initMarginAfter': 100, 'equityWithLoanAfter': nav}
    return trader


def _proposal(action='BUY', **over) -> TradeProposal:
    """A strategy's 7-share GTC limit order with currency and venue hints."""
    fields: Dict[str, Any] = dict(
        symbol='AUDIT', action=action, quantity=7.0, sec_type='STK',
        currency='USD', exchange='NASDAQ',
        execution=ExecutionSpec(order_type='LIMIT', limit_price=10.5, tif='GTC'),
        metadata={'con_id': 100, 'strategy': 'orb_audit'})
    fields.update(over)
    return TradeProposal(**fields)


_WALK = {   # how production reaches each status (proposal_transitions)
    'PENDING': (),
    'APPROVED': ('APPROVED',),
    'EXECUTED': ('APPROVED', 'EXECUTED'),
    'FAILED': ('APPROVED', 'FAILED'),
    'REJECTED': ('REJECTED',),
    'EXPIRED': ('EXPIRED',),
}


def _store(trader, proposal: TradeProposal, status='APPROVED',
           age: Optional[dt.timedelta] = None) -> int:
    """Persist the proposal and walk the real state machine to ``status``.

    The row is dated ``age`` (an hour, unless given) before ``NOW``, the
    instant ``_clock`` pins: how old a proposal is never depends on when the
    test runs.
    """
    store = ProposalStore(trader.duckdb_path)
    pid = store.add(proposal)
    current = 'PENDING'
    for following in _WALK[status]:
        assert store.try_transition(pid, current, following)
        current = following
    store.db.execute('UPDATE trade_proposals SET created_at = ? WHERE id = ?',
                     [NOW - (FRESH if age is None else age), pid], fetch='none')
    assert store.get(pid).status == status
    return pid


@contextlib.contextmanager
def _clock(now: dt.datetime):
    """Pin the instant the handler judges a proposal's age at."""
    shim = SimpleNamespace(datetime=SimpleNamespace(now=lambda: now), timedelta=dt.timedelta)
    with mock.patch.object(trader_service_api, 'dt', shim):
        yield


def _near_misses(text: str) -> List[str]:
    """Spellings a careless comparison takes for ``text``: another case, padding, a cut, a longer one.

    None of them IS ``text``. An owner or an idempotency key compared without
    regard to case or surrounding whitespace, or by its beginning, accepts
    one of them.
    """
    variants = [text.upper(), text.lower(), text.title(), text.swapcase(), text.capitalize(),
                ' ' + text, text + ' ', f' {text} ', text + '\n', text + '\t', '\t' + text,
                text + '\u00a0', text + '\u200b', text.strip(), text.lstrip(), text.rstrip(),
                text[:-1], text[1:], text + text[-1], text + ':2']
    return sorted({variant for variant in variants if variant != text})


_APPROVED_CONTRACT: Any = object()


def _wire(pid, proposal: TradeProposal, contract: Any = _APPROVED_CONTRACT, **over) -> Dict[str, Any]:
    """The request exactly as ``sdk.approve`` sends it (trader/sdk.py)."""
    request = dict(
        contract=_audit() if contract is _APPROVED_CONTRACT else contract,
        action=proposal.action,
        quantity=7.0 if proposal.quantity is None else float(proposal.quantity),
        execution_spec=proposal.execution.to_dict(),
        algo_name=str(proposal.metadata.get('strategy') or 'proposal'),
        client_intent_id=str(proposal.metadata.get('client_intent_id') or f'proposal:{pid}'),
        proposal_id=pid)
    request.update(over)
    return request


def _sent(trader):
    """What reached the broker: (conId, side, quantity, order type) per order."""
    return [(t.contract.conId, t.order.action, float(t.order.totalQuantity), t.order.orderType)
            for t in trader.placed]


def _nothing_reached_the_broker(trader) -> bool:
    return trader.placed == [] and trader.client.subscribe_place_order.await_count == 0


@pytest.fixture
def trader(tmp_path):
    harness = _approval_trader(tmp_path, rates={'AUD': 0.65})
    yield harness
    _close(harness)


# --------------------------------------------------------------------------- 1. examples

@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
async def test_the_exact_approved_order_is_placed_once(trader, action):
    """The control for every refusal below: an opening long, and an opening short."""
    proposal = _proposal(action)
    pid = _store(trader, proposal)
    result = await TraderServiceApi(trader).place_expressive_order(**_wire(pid, proposal))
    assert result.is_success(), result.error
    assert _sent(trader) == [(100, action, 7.0, 'LMT')]
    order = trader.placed[0].order
    assert (float(order.lmtPrice), order.tif) == (10.5, 'GTC')
    assert order.orderRef.startswith('orb_audit')
    assert trader.placed[0].contract.exchange == 'SMART'


class Perturbation(NamedTuple):
    """One way a request can fail to be the approved order."""
    status: Optional[str] = None                      # the stored row is in this status
    proposal: Dict[str, Any] = {}                     # fields of the row as it was written
    drop_metadata: tuple = ()                         # metadata keys the row never had
    age: Optional[dt.timedelta] = None                # the row is this old (TTL is one day)
    contract: Dict[str, Any] = {}                     # fields of the submitted contract
    spec: Dict[str, Any] = {}                         # entries of the submitted execution spec
    drop_spec: tuple = ()                             # entries removed from it
    request: Dict[str, Any] = {}                      # other arguments of the RPC
    flip_side: bool = False
    respell: Dict[str, Callable[[str], str]] = {}     # a text argument of the RPC, spelled another way


def _upper(text: str) -> str:
    return text.upper()


def _then_a_space(text: str) -> str:
    return text + ' '


def _after_a_space(text: str) -> str:
    return ' ' + text


def _then_a_newline(text: str) -> str:
    return text + '\n'


def _cut_short(text: str) -> str:
    return text.strip()[:-1]


# Each entry differs from the approved order in ONE condition of the match.
#
# The respellings compose: in any combination, and whatever else has been done
# to the argument, the result is never the approved text again (an upper-cased
# letter stays one, padding only lengthens, and the cut is taken from the
# text without its padding).
PERTURBATIONS: Dict[str, Perturbation] = {
    # 1. status
    'the proposal is still PENDING': Perturbation(status='PENDING'),
    'the proposal was REJECTED': Perturbation(status='REJECTED'),
    'the proposal was already EXECUTED': Perturbation(status='EXECUTED'),
    'the proposal EXPIRED': Perturbation(status='EXPIRED'),
    'the proposal FAILED': Perturbation(status='FAILED'),
    # 2. side
    'the other side': Perturbation(flip_side=True),
    'the side in lower case': Perturbation(request={'action': 'buy'}),
    # 3. symbol text, 4. security type, 5. conId - each alone
    'another symbol on the same conId': Perturbation(contract={'symbol': 'AUDIX'}),
    'another security type on the same conId': Perturbation(contract={'secType': 'CFD'}),
    'the same symbol on another conId': Perturbation(contract={'conId': 101}),
    'no conId at all': Perturbation(contract={'conId': 0}),
    'the conId as text': Perturbation(contract={'conId': '100'}),
    'a proposal that recorded no conId': Perturbation(drop_metadata=('con_id',)),
    # 6. execution spec
    'the limit moved': Perturbation(spec={'limit_price': 99.0}),
    'a market order instead of the limit': Perturbation(spec={'order_type': 'MARKET'}),
    'another time in force': Perturbation(spec={'tif': 'DAY'}),
    'an exit leg added': Perturbation(spec={'exit_type': 'STOP_LOSS', 'stop_loss_price': 9.0}),
    'the overnight session asked for': Perturbation(spec={'allow_overnight': True}),
    'regular hours only': Perturbation(spec={'outside_rth': False}),
    'an entry of the spec left out': Perturbation(drop_spec=('tif',)),
    # 7. currency and 8. venue the proposal names
    'another currency than the proposal names': Perturbation(contract={'currency': 'AUD'}),
    'a contract that states no currency': Perturbation(contract={'currency': ''}),
    'another venue than the proposal names': Perturbation(
        contract={'exchange': 'ASX', 'primaryExchange': 'ASX'}),
    # 9. owner - another one, and the approved one spelled almost the same
    'the operator instead of the owning strategy': Perturbation(request={'algo_name': 'proposal'}),
    'another strategy': Perturbation(request={'algo_name': 'orb_other'}),
    'the owning strategy in upper case': Perturbation(respell={'algo_name': _upper}),
    'the owning strategy followed by a space': Perturbation(respell={'algo_name': _then_a_space}),
    'the owning strategy after a space': Perturbation(respell={'algo_name': _after_a_space}),
    # 10. idempotency key - another one, and the approved one spelled almost the same
    'the key of another proposal': Perturbation(request={'client_intent_id': 'proposal:999999'}),
    'no idempotency key': Perturbation(request={'client_intent_id': ''}),
    'the key in upper case': Perturbation(respell={'client_intent_id': _upper}),
    'the key followed by a space': Perturbation(respell={'client_intent_id': _then_a_space}),
    'the key followed by a newline': Perturbation(respell={'client_intent_id': _then_a_newline}),
    'the key cut short': Perturbation(respell={'client_intent_id': _cut_short}),
    # 11. quantity is a finite positive number; then the size
    'one share more': Perturbation(request={'quantity': 8.0}),
    'a fraction less': Perturbation(request={'quantity': 6.999}),
    'a NaN quantity': Perturbation(request={'quantity': float('nan')}),
    'an infinite quantity': Perturbation(request={'quantity': float('inf')}),
    'a zero quantity': Perturbation(request={'quantity': 0.0}),
    'a negative quantity': Perturbation(request={'quantity': -7.0}),
    'a proposal with neither quantity nor amount': Perturbation(proposal={'quantity': None}),
    # the row itself
    'a proposal id that does not exist': Perturbation(request={'proposal_id': 424242}),
    'no proposal id': Perturbation(request={'proposal_id': None}),
    'a proposal older than its time to live': Perturbation(age=dt.timedelta(hours=30)),
}


def _perturbed(trader, labels, action='BUY'):
    """Store the (perturbed) row and build the (perturbed) request."""
    chosen = [PERTURBATIONS[label] for label in labels]
    fields: Dict[str, Any] = {}
    status, age = 'APPROVED', None
    dropped_metadata: set = set()
    for item in chosen:
        fields.update(item.proposal)
        status = item.status or status
        age = item.age or age
        dropped_metadata.update(item.drop_metadata)
    proposal = _proposal(action, **fields)
    exact = _wire(None, proposal)             # what the UNPERTURBED approval would send
    for key in dropped_metadata:
        proposal.metadata.pop(key)
    pid = _store(trader, proposal, status=status, age=age)
    request = dict(exact, client_intent_id=f'proposal:{pid}', proposal_id=pid)
    contract_fields: Dict[str, Any] = {}
    spec = dict(request['execution_spec'])
    for item in chosen:
        contract_fields.update(item.contract)
        spec.update(item.spec)
        for key in item.drop_spec:
            spec.pop(key, None)
        request.update(item.request)
        if item.flip_side:
            request['action'] = 'SELL' if action == 'BUY' else 'BUY'
    _respell(request, chosen)
    request['contract'] = _audit(**contract_fields)
    request['execution_spec'] = spec
    return pid, request


def _respell(request: Dict[str, Any], chosen) -> None:
    """Apply the respellings last, to whatever the argument has become."""
    for item in chosen:
        for argument, spell in item.respell.items():
            request[argument] = spell(request[argument])


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
@pytest.mark.parametrize('label', sorted(PERTURBATIONS))
async def test_a_request_that_differs_in_one_condition_opens_nothing(trader, label, action):
    """One row per condition: refused at the RPC, and the broker is sent nothing."""
    trader.proposal_ttl = DAY
    pid, request = _perturbed(trader, [label], action)
    with _clock(NOW):
        result = await TraderServiceApi(trader).place_expressive_order(**request)
    assert not result.is_success(), (label, _sent(trader))
    assert _nothing_reached_the_broker(trader), (label, _sent(trader))
    assert str(result.error).startswith('Opening authorization refused: '), result.error
    # The refusal is the server's alone: the stored row is not rewritten by it.
    stored = ProposalStore(trader.duckdb_path).get(pid)
    assert stored.order_ids == []


@pytest.mark.asyncio
async def test_the_refusal_says_which_rule_refused(trader):
    """The three refusal texts an operator sees (the SDK files the proposal FAILED with them)."""
    trader.proposal_ttl = DAY
    api = TraderServiceApi(trader)

    with _clock(NOW):
        pid, request = _perturbed(trader, ['one share more'])
        assert (await api.place_expressive_order(**request)).error == MISMATCH

        pid, request = _perturbed(trader, ['no proposal id'])
        assert (await api.place_expressive_order(**request)).error == (
            'Opening authorization refused: an approved proposal ID is required')

        pid, request = _perturbed(trader, ['a proposal older than its time to live'])
        error = (await api.place_expressive_order(**request)).error
    assert error == (
        f'Opening authorization refused: proposal #{pid} is older than proposal_ttl_hours '
        f'(24h; created 2026-12-07 09:00:00) — re-propose with current prices')
    assert _nothing_reached_the_broker(trader)


@pytest.mark.asyncio
async def test_a_proposal_that_cannot_be_read_authorises_nothing(trader, monkeypatch):
    """Exceptions BEFORE the match is known fail closed (the other half is BUG-59a)."""
    proposal = _proposal()
    pid = _store(trader, proposal)

    def unreadable(self, proposal_id):
        raise RuntimeError('proposal store unavailable')

    monkeypatch.setattr(ProposalStore, 'get', unreadable)
    result = await TraderServiceApi(trader).place_expressive_order(**_wire(pid, proposal))
    assert not result.is_success() and _nothing_reached_the_broker(trader)
    assert result.error == ('Opening authorization refused: approved proposal could not be '
                            'verified: proposal store unavailable')


@pytest.mark.asyncio
@pytest.mark.parametrize('quantity', [None, 'seven', [7.0], {'shares': 7}])
async def test_a_quantity_that_is_not_a_number_authorises_nothing(trader, quantity):
    """What a raw RPC peer can send in place of the quantity."""
    proposal = _proposal()
    pid = _store(trader, proposal)
    try:
        result = await TraderServiceApi(trader).place_expressive_order(
            **_wire(pid, proposal, quantity=quantity))
    except Exception:
        result = None       # the request died before any authorization: nothing placed either
    assert result is None or not result.is_success()
    assert _nothing_reached_the_broker(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('contract', [None, 'AUDIT', 100, {'symbol': 'AUDIT', 'conId': 100}])
async def test_a_contract_that_is_not_a_contract_authorises_nothing(trader, contract):
    proposal = _proposal()
    pid = _store(trader, proposal)
    try:
        result = await TraderServiceApi(trader).place_expressive_order(
            **_wire(pid, proposal, contract=contract))
    except Exception:
        result = None
    assert result is None or not result.is_success()
    assert _nothing_reached_the_broker(trader)


# -- what the wire delivers in place of a readable request ---------------------------------
# Two values, each of which an earlier form of the match got wrong. Both cross
# the real RPC codec (the restricted unpickler admits decimal.Decimal built
# from text, and trader.objects.TradeLogSimple) and are sent as the wire
# returned them.

def _over_the_wire(request: Dict[str, Any]) -> Dict[str, Any]:
    """The request as the RPC server unpacks it."""
    message = {'method': 'place_expressive_order', 'args': [], 'kwargs': request, 'req_id': 'r'}
    return clientserver.unpack(clientserver.pack(message))['kwargs']


_SIGNALLING_NAN_REQUESTS = [
    # (what is sent, the stored row, the arguments, the contract, the execution spec)
    ('a PENDING row, a signalling NaN conId', dict(status='PENDING'), {}, dict(conId=Decimal('sNaN')), {}),
    ('the other side, a signalling NaN conId', {}, dict(action='SELL'), dict(conId=Decimal('sNaN')), {}),
    ('another symbol, a signalling NaN conId', {}, {}, dict(symbol='AUDIX', conId=Decimal('sNaN')), {}),
    ('a PENDING row, a signalling NaN limit', dict(status='PENDING'), {}, {}, dict(limit_price=Decimal('sNaN'))),
    ('another security type, a signalling NaN flag', {}, {}, dict(secType='CFD'),
     dict(outside_rth=Decimal('sNaN'))),
    # ... and with nothing else wrong: the block raised on these, and said "could not be verified"
    ('only a signalling NaN conId', {}, {}, dict(conId=Decimal('sNaN')), {}),
    ('only a signalling NaN limit', {}, {}, {}, dict(limit_price=Decimal('sNaN'))),
    ('only a signalling NaN quantity', {}, dict(quantity=Decimal('sNaN')), {}, {}),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('label,row_over,request_over,contract_over,spec_over', _SIGNALLING_NAN_REQUESTS,
                         ids=[case[0] for case in _SIGNALLING_NAN_REQUESTS])
async def test_a_signalling_nan_from_the_wire_is_refused_as_a_mismatch(
        trader, label, row_over, request_over, contract_over, spec_over):
    """``Decimal('sNaN')`` raises ArithmeticError when it is compared with a number.

    The first five were refused by the inline block WITHOUT raising - an
    earlier condition was already false - and the answer must be the block's,
    word for word. The first form of the extraction compared everything,
    swallowed TypeError / ValueError only, and answered them "could not be
    verified: [<class 'decimal.InvalidOperation'>]".
    """
    proposal = _proposal()
    pid = _store(trader, proposal, status=row_over.get('status', 'APPROVED'))
    request = _wire(pid, proposal, contract=_audit(**contract_over), **request_over)
    request['execution_spec'] = {**request['execution_spec'], **spec_over}
    delivered = _over_the_wire(request)
    snan = [value for value in (delivered['contract'].conId, delivered['quantity'],
                                *delivered['execution_spec'].values())
            if isinstance(value, Decimal) and value.is_snan()]
    assert snan, 'the signalling NaN did not survive the wire: this test has lost its point'
    result = await TraderServiceApi(trader).place_expressive_order(**delivered)
    assert result.error == MISMATCH, label
    assert _nothing_reached_the_broker(trader), label


@pytest.mark.asyncio
async def test_a_trade_log_row_sent_as_the_contract_opens_nothing_and_spends_nothing(trader):
    """``trader.objects.TradeLogSimple`` has a symbol, a security type, a conId, a currency and
    an exchange - and no listing exchange. It is not a contract, and the wire delivers it.

    The inline block read both venue fields and refused. The first form of
    the extraction let the one field the object has speak for the one it
    lacks: the request passed the match, the placement path failed on a
    missing attribute and filed the approval's intent REJECTED - terminal for
    that key - so the approved order itself could no longer be placed.
    """
    proposal = _proposal(metadata={'con_id': 100})              # names the venue NASDAQ
    pid = _store(trader, proposal)
    delivered = _over_the_wire(_wire(pid, proposal, contract=_trade_log_row()))
    assert type(delivered['contract']) is TradeLogSimple
    assert delivered['contract'].exchange == proposal.exchange == 'NASDAQ'
    assert not hasattr(delivered['contract'], 'primaryExchange')
    api = TraderServiceApi(trader)

    refused = await api.place_expressive_order(**delivered)
    assert refused.error == MISMATCH
    assert _nothing_reached_the_broker(trader)

    # the approval is still there to be spent, once, on its own order
    placed = await api.place_expressive_order(**_wire(pid, proposal))
    assert placed.is_success(), placed.error
    assert _sent(trader) == [(100, 'BUY', 7.0, 'LMT')]


# -- the conditions that are deliberately lenient ------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('label,proposal_over,contract_over', [
    ('no currency named: any currency', dict(currency=''), dict(currency='AUD')),
    ('no venue named: any venue', dict(exchange=''), dict(exchange='ASX', primaryExchange='ASX')),
    ('the venue named is the ROUTE', dict(exchange='SMART'), dict(primaryExchange='ARCA')),
    ('the venue named is the LISTING exchange', dict(exchange='NASDAQ'), dict()),
    ('the conId was recorded under the older key', dict(metadata={'conId': 100, 'strategy': 'orb_audit'}), dict()),
])
async def test_what_a_proposal_does_not_name_is_not_compared(trader, label, proposal_over, contract_over):
    """The hints are hints: absent, they constrain nothing; present, either venue field satisfies one."""
    proposal = _proposal(**proposal_over)
    pid = _store(trader, proposal)
    result = await TraderServiceApi(trader).place_expressive_order(
        **_wire(pid, proposal, contract=_audit(**contract_over)))
    assert result.is_success(), (label, result.error)
    assert _sent(trader) == [(100, 'BUY', 7.0, 'LMT')]


@pytest.mark.asyncio
async def test_a_manual_proposal_is_owned_by_the_operator_and_keyed_by_its_id(trader):
    """No strategy in the metadata: the owner is 'proposal'; no key: 'proposal:<id>'."""
    proposal = _proposal(metadata={'con_id': 100})
    pid = _store(trader, proposal)
    api = TraderServiceApi(trader)
    for wrong in (dict(algo_name='orb_audit'), dict(client_intent_id='proposal')):
        refused = await api.place_expressive_order(**_wire(pid, proposal, **wrong))
        assert refused.error == MISMATCH
    result = await api.place_expressive_order(
        **_wire(pid, proposal, algo_name='proposal', client_intent_id=f'proposal:{pid}'))
    assert result.is_success(), result.error
    assert trader.placed[0].order.orderRef.startswith('proposal')


@pytest.mark.asyncio
async def test_a_proposal_with_its_own_idempotency_key_is_spent_under_that_key(trader):
    proposal = _proposal(metadata={'con_id': 100, 'strategy': 'orb_audit', 'client_intent_id': 'orb_audit:100:open:17'})
    pid = _store(trader, proposal)
    api = TraderServiceApi(trader)
    refused = await api.place_expressive_order(**_wire(pid, proposal, client_intent_id=f'proposal:{pid}'))
    assert refused.error == MISMATCH and _nothing_reached_the_broker(trader)
    result = await api.place_expressive_order(**_wire(pid, proposal))
    assert result.is_success(), result.error
    assert result.client_intent_id == 'orb_audit:100:open:17'


# -- an approval is spent once --------------------------------------------------------

@pytest.mark.asyncio
async def test_an_approval_places_its_order_once(trader):
    """The same request again finds the intent claimed; under another key it is not the approved order."""
    proposal = _proposal()
    pid = _store(trader, proposal)
    api = TraderServiceApi(trader)
    first = await api.place_expressive_order(**_wire(pid, proposal))
    again = await api.place_expressive_order(**_wire(pid, proposal))
    rekeyed = await api.place_expressive_order(**_wire(pid, proposal, client_intent_id=f'proposal:{pid}:2'))
    assert first.is_success(), first.error
    assert not again.is_success() and 'UNKNOWN' in again.error and 'already claimed' in again.error
    assert rekeyed.error == MISMATCH
    assert _sent(trader) == [(100, 'BUY', 7.0, 'LMT')]


# -- ... for one owner, under one key: the near misses ---------------------------------
# The owner decides whose order this is (its orderRef, whose working exits it
# may displace, whose turnover it counts against) and the key decides whether
# it is a SECOND order. Both are text an RPC peer chooses. A comparison that
# forgives case or surrounding whitespace accepts 'ORB_AUDIT' for 'orb_audit'
# and 'proposal:1 ' for 'proposal:1' - and the intent journal, which keys by
# the exact text, then sees a fresh key: one approval, two orders.

_OWNERS_AND_KEYS = [
    ('orb_audit', None), ('orb_audit', 'orb_audit:100:open:17'), (None, None), (None, 'manual-2026-12-08-a'),
]
_OWNER_AND_KEY_IDS = ['a strategy, the key derived from the id', 'a strategy, a key of its own',
                      'the operator, the key derived from the id', 'the operator, a key of its own']


def _owned(owner: Optional[str], own_key: Optional[str]) -> TradeProposal:
    metadata: Dict[str, Any] = {'con_id': 100}
    if owner is not None:
        metadata['strategy'] = owner
    if own_key is not None:
        metadata['client_intent_id'] = own_key
    return _proposal(metadata=metadata)


def test_the_near_misses_are_near_and_are_misses():
    """Guard the guard: each family has another case, padding on either side, a cut and a longer one."""
    for text in ('orb_audit', 'proposal', 'proposal:1', 'orb_audit:100:open:17', 'manual-2026-12-08-a'):
        near = _near_misses(text)
        assert text not in near and len(near) >= 12
        assert text.upper() in near and f'{text} ' in near and f' {text}' in near
        assert text[:-1] in near and any(variant.startswith(text) and variant.strip() != text for variant in near)
        assert {variant.strip().lower() for variant in near} >= {text}


@pytest.mark.asyncio
@pytest.mark.parametrize('owner,own_key', _OWNERS_AND_KEYS, ids=_OWNER_AND_KEY_IDS)
async def test_a_near_miss_of_the_owner_or_of_the_key_opens_nothing(trader, owner, own_key):
    """Each near miss alone, as the first and only request under the approval."""
    proposal = _owned(owner, own_key)
    pid = _store(trader, proposal)
    api = TraderServiceApi(trader)
    exact = _wire(pid, proposal)
    assert exact['algo_name'] == (owner or 'proposal')
    assert exact['client_intent_id'] == (own_key or f'proposal:{pid}')
    for argument in ('algo_name', 'client_intent_id'):
        for near in _near_misses(exact[argument]):
            refused = await api.place_expressive_order(**dict(exact, **{argument: near}))
            assert refused.error == MISMATCH, (argument, near, _sent(trader))
            assert _nothing_reached_the_broker(trader), (argument, near, _sent(trader))


@pytest.mark.asyncio
@pytest.mark.parametrize('owner,own_key', _OWNERS_AND_KEYS, ids=_OWNER_AND_KEY_IDS)
async def test_one_approval_is_one_order_of_one_owner_whatever_is_tried_around_it(trader, owner, own_key):
    """The sequence: every near miss, the approved order, every near miss again.

    Exactly one order reaches the broker, it carries the approved owner's
    name, and it was claimed under the approved key.
    """
    proposal = _owned(owner, own_key)
    pid = _store(trader, proposal)
    api = TraderServiceApi(trader)
    exact = _wire(pid, proposal)
    around = [dict(exact, **{argument: near})
              for argument in ('algo_name', 'client_intent_id') for near in _near_misses(exact[argument])]

    for request in around:
        assert (await api.place_expressive_order(**request)).error == MISMATCH
    assert _nothing_reached_the_broker(trader)

    placed = await api.place_expressive_order(**exact)
    assert placed.is_success(), placed.error
    assert placed.client_intent_id == exact['client_intent_id']

    for request in around:
        again = await api.place_expressive_order(**request)
        assert again.error == MISMATCH, (request['algo_name'], request['client_intent_id'])

    assert _sent(trader) == [(100, 'BUY', 7.0, 'LMT')]
    owner_of_the_order, _, reference = trader.placed[0].order.orderRef.partition('|')
    assert owner_of_the_order == exact['algo_name']
    assert reference == f'mmr:{exact["client_intent_id"]}'


# -- the amount budget, at a non-unit FX rate and with a multiplier -----------------------

def _option() -> Contract:
    return Option('AUDIT', '20270115', 100.0, 'C', 'SMART', multiplier='100', currency='USD', conId=300)


def _budget_trader(directory):
    """CAD-base account, USD at 1.40; the option trades 1.95 / 2.10, last 2.00."""
    return _approval_trader(directory, quoted=_option(), last=2.00, ask=2.10, bid=1.95,
                            base='CAD', rates={'USD': 1.40})


def _budget_proposal(amount=28_000.0, **over) -> TradeProposal:
    return TradeProposal('AUDIT', 'BUY', amount=amount, sec_type='OPT',
                         metadata={'con_id': 300}, **over)


@pytest.mark.asyncio
@pytest.mark.parametrize('contracts,authorised', [
    (100.0, True),      # 100 x 2.00 x 100 = 20,000 USD = 28,000 CAD: the budget exactly
    (99.0, True),       # under it
    (102.0, False),     # 28,560 CAD: over the budget and over its one percent of slack
    (140.0, False),     # 28,000 USD - within the budget only if the FX conversion is skipped
    (10_000.0, False),  # 28,000 CAD only if the multiplier is dropped
])
async def test_an_amount_proposal_admits_what_its_budget_buys_at_the_servers_price(
        tmp_path, contracts, authorised):
    """Budget in account base (CAD); value = quantity x last x multiplier x FX."""
    trader = _budget_trader(tmp_path)
    try:
        proposal = _budget_proposal()
        pid = _store(trader, proposal)
        result = await TraderServiceApi(trader).place_expressive_order(
            **_wire(pid, proposal, contract=_option(), quantity=contracts))
        if authorised:
            assert result.is_success(), result.error
            assert _sent(trader) == [(300, 'BUY', contracts, 'MKT')]
        else:
            assert result.error == MISMATCH
            assert _nothing_reached_the_broker(trader)
    finally:
        _close(trader)


@pytest.mark.asyncio
async def test_the_budget_is_valued_at_the_last_trade_not_at_the_ask(tmp_path):
    """At the ask (2.10) the exact budget quantity would be 29,400 CAD and refused."""
    trader = _budget_trader(tmp_path)
    try:
        proposal = _budget_proposal()
        pid = _store(trader, proposal)
        result = await TraderServiceApi(trader).place_expressive_order(
            **_wire(pid, proposal, contract=_option(), quantity=100.0))
        assert result.is_success(), result.error
    finally:
        _close(trader)


@pytest.mark.asyncio
async def test_a_limit_above_the_last_trade_does_not_use_up_the_budget(tmp_path):
    """The approver sized the quantity at the last trade (2.00); the limit is the most the
    order may pay, not what was budgeted at. Valued at the limit (2.20) the exact budget
    quantity would be 30,800 CAD and the approved order refused."""
    trader = _budget_trader(tmp_path)
    try:
        proposal = _budget_proposal(execution=ExecutionSpec(order_type='LIMIT', limit_price=2.20))
        pid = _store(trader, proposal)
        result = await TraderServiceApi(trader).place_expressive_order(
            **_wire(pid, proposal, contract=_option(), quantity=100.0))
        assert result.is_success(), result.error
        assert _sent(trader) == [(300, 'BUY', 100.0, 'LMT')]
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('why', ['no price', 'no FX rate'])
async def test_an_amount_proposal_the_server_cannot_value_authorises_nothing(tmp_path, why):
    trader = _budget_trader(tmp_path)
    try:
        if why == 'no price':
            nan = float('nan')
            trader.client.get_snapshot.return_value = SimpleNamespace(
                contract=_option(), last=nan, close=nan, ask=nan, bid=nan)
        else:
            rows = [row for row in trader.client.ib.accountValues()
                    if not (row.tag == 'ExchangeRate' and row.account == trader.ib_account)]
            trader.client.ib.accountValues = lambda: rows
        proposal = _budget_proposal()
        pid = _store(trader, proposal)
        result = await TraderServiceApi(trader).place_expressive_order(
            **_wire(pid, proposal, contract=_option(), quantity=100.0))
        assert result.error == MISMATCH
        assert _nothing_reached_the_broker(trader)
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('evaluable,authorised', [
    ('yes', True), (1, True), (np.bool_(True), True), ('', False), (0, False), (None, False),
], ids=["'yes'", '1', 'numpy True', "''", '0', 'None'])
async def test_the_valuation_is_read_for_its_truth_as_it_was_inline(tmp_path, evaluable, authorised):
    """Inline it was ``evaluable and ...``: any truthy value a yes, any falsy one a no.

    ``Trader._tier_notional`` answers True or False today, so this is about
    the extraction, not about a caller. Its contract returned the operand
    unconverted, and deal reads a validator that returns a str as a FAILURE:
    on a yes that was text the handler answered "could not be verified"
    where the block authorised.
    """
    trader = _budget_trader(tmp_path)
    try:
        proposal = _budget_proposal()
        pid = _store(trader, proposal)
        request = _wire(pid, proposal, contract=_option(), quantity=100.0)
        real = type(trader)._tier_notional
        asked = []

        async def valuation(self, *args, **kwargs):
            if kwargs.get('anchor') == 'last':          # the budget match's question, and only that one
                asked.append(kwargs)
                return 28_000.0, evaluable
            return await real(self, *args, **kwargs)

        with mock.patch.object(type(trader), '_tier_notional', valuation):
            result = await TraderServiceApi(trader).place_expressive_order(**request)
        assert asked == [dict(target_currency='BASE', anchor='last', limit_pushes_up=False)]
        if authorised:
            assert result.is_success(), result.error
            assert _sent(trader) == [(300, 'BUY', 100.0, 'MKT')]
        else:
            assert result.error == MISMATCH
            assert _nothing_reached_the_broker(trader)
    finally:
        _close(trader)


@pytest.mark.asyncio
async def test_a_quantity_proposal_never_asks_for_a_price(trader):
    """The valuation is the handler's only I/O beyond the row; it happens for amount proposals only."""
    proposal = _proposal()
    pid = _store(trader, proposal)
    tier = mock.AsyncMock(side_effect=AssertionError('a quantity proposal was valued'))
    with mock.patch.object(type(trader), '_tier_notional', tier):
        result = await TraderServiceApi(trader).place_expressive_order(**_wire(pid, proposal))
    assert result.is_success(), result.error
    tier.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_mismatched_amount_proposal_never_asks_for_a_price(tmp_path):
    trader = _budget_trader(tmp_path)
    try:
        proposal = _budget_proposal()
        pid = _store(trader, proposal)
        tier = mock.AsyncMock(side_effect=AssertionError('a mismatched request was valued'))
        with mock.patch.object(type(trader), '_tier_notional', tier):
            result = await TraderServiceApi(trader).place_expressive_order(
                **_wire(pid, proposal, contract=_option(), quantity=100.0, action='SELL'))
        assert result.error == MISMATCH
        tier.assert_not_awaited()
    finally:
        _close(trader)


# -- the age rule, at its boundary, on a pinned clock -------------------------------------

def _dated(trader, proposal, created_at) -> int:
    pid = _store(trader, proposal)
    ProposalStore(trader.duckdb_path).db.execute(
        'UPDATE trade_proposals SET created_at = ? WHERE id = ?', [created_at, pid], fetch='none')
    return pid


@pytest.mark.asyncio
@pytest.mark.parametrize('age,ttl,authorised', [
    (dt.timedelta(hours=24), DAY, True),                             # exactly its time to live: not older
    (dt.timedelta(hours=24, microseconds=1), DAY, False),            # one microsecond older
    (dt.timedelta(hours=23, minutes=59), DAY, True),
    (dt.timedelta(days=35), DAY, False),                             # the 2026-11-05 incident: five weeks
    (dt.timedelta(days=35), None, True),                             # proposal_ttl_hours: 0 switches the rule off
    (dt.timedelta(minutes=1), dt.timedelta(seconds=59), False),
])
async def test_a_proposal_opens_only_within_its_time_to_live(trader, age, ttl, authorised):
    trader.proposal_ttl = ttl
    proposal = _proposal()
    pid = _dated(trader, proposal, NOW - age)
    with _clock(NOW):
        result = await TraderServiceApi(trader).place_expressive_order(**_wire(pid, proposal))
    assert result.is_success() is authorised, result.error
    assert bool(trader.placed) is authorised


# -- reductions need no proposal ---------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('proposal_id', [None, 424242])
async def test_an_exit_is_placed_whatever_the_proposal_says(tmp_path, proposal_id):
    """A close is never held behind an approval - not a missing one, not a mismatching one."""
    trader = _approval_trader(tmp_path, held=100)
    try:
        result = await TraderServiceApi(trader).place_expressive_order(
            _stock(), 'SELL', 60.0, {'order_type': 'MARKET'}, proposal_id=proposal_id)
        assert result.is_success(), result.error
        assert _sent(trader) == [(100, 'SELL', 60.0, 'MKT')]
    finally:
        _close(trader)


@pytest.mark.asyncio
async def test_a_flip_without_an_approval_places_only_its_reduction(tmp_path):
    trader = _approval_trader(tmp_path, held=100)
    try:
        result = await TraderServiceApi(trader).place_expressive_order(
            _stock(), 'SELL', 250.0, {'order_type': 'MARKET'})
        assert not result.is_success() and str(result.error).startswith('PARTIAL')
        assert _sent(trader) == [(100, 'SELL', 100.0, 'MKT')]
    finally:
        _close(trader)


@pytest.mark.asyncio
async def test_without_the_requirement_no_proposal_is_read(tmp_path, monkeypatch):
    """require_proposal_approval off: the default configuration is untouched by all of this."""
    trader = _approval_trader(tmp_path)
    trader.require_proposal_approval = False
    monkeypatch.setattr(ProposalStore, 'get', mock.Mock(side_effect=AssertionError('row read')))
    try:
        result = await TraderServiceApi(trader).place_expressive_order(
            _audit(), 'BUY', 7.0, {'order_type': 'MARKET'}, proposal_id=424242)
        assert result.is_success(), result.error
        assert _sent(trader) == [(100, 'BUY', 7.0, 'MKT')]
    finally:
        _close(trader)


# --------------------------------------------------------------------------- 2. properties

_HARNESS = settings(max_examples=40, deadline=None,
                    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])

_REQUEST_SIDE = sorted(label for label, item in PERTURBATIONS.items()
                       if item.status is None and not item.proposal and not item.drop_metadata
                       and item.age is None)


@given(labels=st.sets(st.sampled_from(sorted(PERTURBATIONS)), min_size=1, max_size=6),
       action=st.sampled_from(['BUY', 'SELL']))
@_HARNESS
def test_any_set_of_perturbations_opens_nothing(labels, action):
    """For ALL non-empty sets of differences from the approved order: nothing reaches the broker."""
    with tempfile.TemporaryDirectory(prefix='wp04-match-') as directory:
        trader = _approval_trader(directory, rates={'AUD': 0.65})
        trader.proposal_ttl = DAY
        try:
            pid, request = _perturbed(trader, sorted(labels), action)
            with _clock(NOW):
                result = asyncio.run(TraderServiceApi(trader).place_expressive_order(**request))
            assert not result.is_success(), (sorted(labels), _sent(trader))
            assert _nothing_reached_the_broker(trader), (sorted(labels), _sent(trader))
        finally:
            _close(trader)


@given(sequence=st.lists(st.sets(st.sampled_from(_REQUEST_SIDE), max_size=2), min_size=1, max_size=6),
       action=st.sampled_from(['BUY', 'SELL']))
@_HARNESS
def test_under_one_approval_any_sequence_of_requests_places_at_most_the_exact_order(sequence, action):
    """For ALL sequences of submissions under ONE approved proposal, each of them the
    approved order or the approved order with any of the request-side differences above.

    The broker is sent the approved order if and only if some submission is
    exactly it - and then once, however often it is repeated and whatever is
    tried around it. (One thing is NOT in these sequences and breaks the
    claim: the proposal id spelled another way. See
    ``test_an_approval_is_spent_once_however_its_id_is_spelled``, a strict
    xfail.)
    """
    with tempfile.TemporaryDirectory(prefix='wp04-sequence-') as directory:
        trader = _approval_trader(directory, rates={'AUD': 0.65})
        try:
            proposal = _proposal(action)
            pid = _store(trader, proposal)
            api = TraderServiceApi(trader)

            async def submit_all():
                outcomes = []
                for labels in sequence:
                    request = _wire(pid, proposal)
                    contract_fields: Dict[str, Any] = {}
                    spec = dict(request['execution_spec'])
                    for label in sorted(labels):
                        item = PERTURBATIONS[label]
                        contract_fields.update(item.contract)
                        spec.update(item.spec)
                        for key in item.drop_spec:
                            spec.pop(key, None)
                        request.update(item.request)
                        if item.flip_side:
                            request['action'] = 'SELL' if action == 'BUY' else 'BUY'
                    _respell(request, [PERTURBATIONS[label] for label in sorted(labels)])
                    request['contract'] = _audit(**contract_fields)
                    request['execution_spec'] = spec
                    outcomes.append((await api.place_expressive_order(**request)).is_success())
                return outcomes

            outcomes = asyncio.run(submit_all())
            exact = [not labels for labels in sequence]
            expected = [(100, action, 7.0, 'LMT')] if any(exact) else []
            assert _sent(trader) == expected, (sequence, outcomes)
            # only the FIRST exact submission succeeds; nothing else does
            first = exact.index(True) if any(exact) else None
            assert outcomes == [index == first for index in range(len(sequence))], (sequence, outcomes)
        finally:
            _close(trader)


# --------------------------------------------------------------------------- 3. differential

async def _authorization_block_at_a46ee8a(trader, read_row, contract, action, quantity,
                                          execution_spec, algo_name, client_intent_id,
                                          proposal_id, now):
    """``trader_service_api.py`` lines 526-582 as they stood at a46ee8a, transcribed.

    Three substitutions, none of them a decision: the row is read through
    ``read_row`` (the store is I/O), ``dt.datetime.now()`` is ``now``, and the
    verdict is returned - with WHERE an exception was swallowed - instead of
    being acted on. ``stage`` says which statement was running: reading the
    row, the ``and`` chain of conditions, the size, or (``allow_open =
    matches``, line 569, done) the age.
    """
    _BUDGET_MATCH_TOLERANCE = 0.01
    swallowed = None
    stage = READING_THE_ROW
    allow_open = True
    reason = None
    if getattr(trader, 'require_proposal_approval', False):
        allow_open = False
        reason = 'an approved proposal ID is required'
        if proposal_id is not None:
            try:
                proposal = read_row(proposal_id)
                expected_intent = str(proposal.metadata.get('client_intent_id') or f'proposal:{proposal_id}') if proposal else ''
                stage = IN_THE_CONDITIONS
                matches = bool(proposal and proposal.status == 'APPROVED'
                               and proposal.action == action
                               and proposal.symbol == contract.symbol
                               and proposal.sec_type == contract.secType
                               and proposal.metadata.get('con_id', proposal.metadata.get('conId')) == contract.conId
                               and proposal.execution.to_dict() == execution_spec
                               and (not proposal.currency or proposal.currency == contract.currency)
                               and (not proposal.exchange or proposal.exchange in {contract.exchange, contract.primaryExchange})
                               and str(proposal.metadata.get('strategy') or 'proposal') == algo_name
                               and client_intent_id == expected_intent
                               and math.isfinite(quantity) and quantity > 0)
                stage = SIZING
                if matches and proposal is not None:
                    if proposal.quantity is not None:
                        matches = float(proposal.quantity) == quantity
                    elif proposal.amount is not None:
                        base, evaluable = await trader._tier_notional(
                            contract, action, quantity, proposal.execution.order_type,
                            proposal.execution.limit_price, target_currency='BASE',
                            anchor='last', limit_pushes_up=False)
                        matches = (evaluable and math.isfinite(proposal.amount)
                                   and base <= proposal.amount * (1.0 + _BUDGET_MATCH_TOLERANCE))
                    else:
                        matches = False
                allow_open = matches
                stage = AFTER_THE_MATCH_WAS_ASSIGNED
                reason = 'proposal is not APPROVED or does not match the exact submitted contract, quantity and execution'
                if matches and proposal is not None:
                    from trader.data.proposal_expiry import describe_ttl, is_expired
                    ttl = getattr(trader, 'proposal_ttl', None)
                    if is_expired(proposal.created_at, now, ttl):
                        allow_open = False
                        reason = (f'proposal #{proposal_id} is older than proposal_ttl_hours '
                                  f'({describe_ttl(ttl)}; created {proposal.created_at}) — '
                                  f're-propose with current prices')
            except Exception as ex:
                reason = f'approved proposal could not be verified: {ex}'
                swallowed = stage
    return allow_open, reason, swallowed


# Where the block as it stood was when it swallowed an exception.
READING_THE_ROW = 'while reading the row'
IN_THE_CONDITIONS = 'in the conditions'
SIZING = 'while judging the size'
AFTER_THE_MATCH_WAS_ASSIGNED = 'after the match was assigned'


class _GateOnlyTrader:
    """Everything the authorization block touches on the trader, and nothing that places.

    The differential runs thousands of requests, most of them malformed; the
    full harness is used by every other test in this file.
    """

    def __init__(self, required, ttl, valuation, reducible):
        self.require_proposal_approval = required
        self.duckdb_path = ':unused:'
        self.proposal_ttl = ttl
        self._valuation = valuation
        self._reducible = reducible
        self.valuations = 0
        self.forwarded: list = []

    async def _tier_notional(self, contract, action, quantity, order_type, limit_price, **kwargs):
        assert kwargs == dict(target_currency='BASE', anchor='last', limit_pushes_up=False)
        self.valuations += 1
        if isinstance(self._valuation, Exception):
            raise self._valuation
        return self._valuation

    def split_for_order(self, contract, action, quantity):
        return SplitPlan(self._reducible, 1.0)

    async def place_expressive_order(self, **kwargs):
        self.forwarded.append(kwargs)
        return SuccessFail.success(obj=[])

    @staticmethod
    def routable_contract(contract):
        return contract


_STATUSES = st.sampled_from(['APPROVED', 'APPROVED', 'APPROVED', 'PENDING', 'EXECUTED', 'REJECTED',
                             'EXPIRED', 'FAILED', 'approved', ''])
_SIDES = st.sampled_from(['BUY', 'BUY', 'SELL', 'buy'])
_SYMBOLS = st.sampled_from(['AUDIT', 'AUDIT', 'AUDIT', 'audit', 'OTHER'])
_SEC_TYPES = st.sampled_from(['STK', 'STK', 'STK', 'OPT', 'CASH'])
_CURRENCIES = st.sampled_from(['', '', 'USD', 'AUD'])
_VENUES = st.sampled_from(['', '', 'SMART', 'NASDAQ', 'ASX'])
_SPECS = st.sampled_from([
    ExecutionSpec(),
    ExecutionSpec(order_type='LIMIT', limit_price=10.5, tif='GTC'),
    ExecutionSpec(order_type='LIMIT', limit_price=10.5, exit_type='STOP_LOSS', stop_loss_price=9.0),
])
_FLOATS = st.sampled_from([7.0, 7.0, 7.0, 8.0, 1e-9, 1e12, 0.0, -7.0,
                           float('nan'), float('inf'), float('-inf')])
_CREATED = st.sampled_from([
    NOW - dt.timedelta(hours=1), NOW - dt.timedelta(hours=1), NOW - dt.timedelta(hours=24),
    NOW - dt.timedelta(hours=24, microseconds=1), NOW - dt.timedelta(days=35),
    NOW + dt.timedelta(hours=1), None,
    (NOW - dt.timedelta(hours=1)).replace(tzinfo=dt.timezone.utc),
])
# What trader.proposal_ttl holds: validated values, and the malformed ones BUG-59a needs.
_TTLS = st.sampled_from([None, DAY, DAY, dt.timedelta(0), dt.timedelta(seconds=1), 24, '24h'])


class _Unreadable:
    """A value that answers nothing: compared, hashed, converted or asked whether it is true, it raises."""

    def __init__(self, error: type):
        self.error = error

    def _refuse(self, *args: Any, **kwargs: Any):
        raise self.error('this value cannot be read')

    __eq__ = __ne__ = __lt__ = __le__ = __gt__ = __ge__ = _refuse                          # type: ignore[assignment]
    __hash__ = __bool__ = __float__ = __int__ = __index__ = __len__ = __iter__ = _refuse   # type: ignore[assignment]

    def __repr__(self) -> str:
        return f'<unreadable: raises {self.error.__name__}>'


class _UnreadableListing:
    """A contract whose listing exchange cannot be READ (the attribute itself raises)."""
    symbol, secType, conId, currency, exchange = 'AUDIT', 'STK', 100, 'USD', 'SMART'

    @property
    def primaryExchange(self):
        raise RuntimeError('unreadable listing venue')


def _trade_log_row(**over) -> TradeLogSimple:
    """What the RPC wire delivers that is NOT a contract but has most of one's fields:
    symbol, secType, conId, currency and exchange - and no primaryExchange."""
    fields: Dict[str, Any] = dict(time=NOW, conId=100, secType='STK', symbol='AUDIT', exchange='NASDAQ',
                                  currency='USD')
    fields.update(over)
    return TradeLogSimple(**fields)


# What can stand where the contract belongs. The first four are not contracts at all; the next
# four have SOME of a contract's fields - the trade-log row is the one the wire delivers.
_NOT_CONTRACTS = [
    lambda: None, lambda: 'AUDIT', lambda: 100, lambda: {'conId': 100},
    _trade_log_row,
    lambda: SimpleNamespace(symbol='AUDIT', secType='STK', conId=100, currency='USD', primaryExchange='NASDAQ'),
    lambda: SimpleNamespace(symbol='AUDIT', secType='STK', conId=100, currency='USD', exchange='NASDAQ'),
    lambda: SimpleNamespace(symbol='AUDIT', secType='STK', conId=100),
    _UnreadableListing,
]
# Ways reading a VALUE can fail: Decimal('sNaN') is the one the wire delivers (ArithmeticError when
# it is compared with a number); the objects stand for any other kind.
_SNAN = Decimal('sNaN')
_UNREADABLE_VALUES = [lambda: _SNAN, lambda: _Unreadable(KeyError), lambda: _Unreadable(RuntimeError),
                      lambda: _Unreadable(ArithmeticError)]


@st.composite
def _rows(draw, missing=True):
    """A stored row as ProposalStore.get returns one (or None: no such row)."""
    if missing and draw(st.integers(0, 11)) == 0:
        return None
    metadata: Dict[str, Any] = {}
    key = draw(st.sampled_from(['con_id', 'con_id', 'con_id', 'conId', None]))
    if key:
        metadata[key] = draw(st.sampled_from([100, 100, 100, 101, 100.0, '100', None]))
    if draw(st.booleans()):
        metadata['strategy'] = draw(st.sampled_from(['orb_audit', 'orb_audit', '', 0, 'proposal']))
    if draw(st.integers(0, 3)) == 0:
        metadata['client_intent_id'] = draw(st.sampled_from(['custom-key', '', 0]))
    sized = draw(st.sampled_from(['quantity', 'quantity', 'amount', 'amount', 'both', 'neither']))
    return TradeProposal(
        symbol=draw(_SYMBOLS), action=draw(_SIDES),
        quantity=draw(_FLOATS) if sized in ('quantity', 'both') else None,
        amount=draw(st.sampled_from([1000.0, 1000.0, 0.0, -5.0, float('nan'), float('inf')]))
        if sized in ('amount', 'both') else None,
        # a row without an execution spec is not one the store returns; the block must be
        # the same on it all the same
        execution=None if draw(st.integers(0, 19)) == 0 else draw(_SPECS),
        metadata=metadata, status=draw(_STATUSES),
        created_at=draw(_CREATED), sec_type=draw(_SEC_TYPES),
        exchange=draw(_VENUES), currency=draw(_CURRENCIES), id=7)


_GARBAGE = st.sampled_from([None, 'seven', [7.0], {'a': 1}, True, 10 ** 400, Decimal('7'), b'7', 7])


def _spec_of(row: TradeProposal) -> Dict[str, Any]:
    return (row.execution if row.execution is not None else ExecutionSpec()).to_dict()


@st.composite
def _requests(draw, row):
    """Mostly the row's own order with a few fields changed; sometimes nonsense."""
    proposal_id = draw(st.sampled_from([7, 7, 7, 7, 7.0, '7', True, None]))
    if row is None:
        row = draw(_rows(missing=False))      # a request written for some other row
    unreadable = st.sampled_from(_UNREADABLE_VALUES)
    request = dict(
        contract=Contract(
            symbol=row.symbol, secType=row.sec_type or 'STK',
            conId=row.metadata.get('con_id', row.metadata.get('conId')),
            currency=row.currency or 'USD', exchange=row.exchange or 'SMART', primaryExchange='NASDAQ'),
        action=row.action,
        quantity=row.quantity if row.quantity is not None else 7.0,
        execution_spec=_spec_of(row),
        algo_name=str(row.metadata.get('strategy') or 'proposal'),
        client_intent_id=str(row.metadata.get('client_intent_id') or f'proposal:{proposal_id}'),
        proposal_id=proposal_id)
    for field in sorted(draw(st.sets(st.sampled_from(
            ['symbol', 'secType', 'conId', 'currency', 'exchange', 'primaryExchange', 'contract',
             'action', 'quantity', 'execution_spec', 'algo_name', 'client_intent_id']),
            max_size=3))):
        if field == 'contract':
            request['contract'] = draw(st.sampled_from(_NOT_CONTRACTS))()
        elif field in ('symbol', 'secType', 'conId', 'currency', 'exchange', 'primaryExchange'):
            if isinstance(request['contract'], Contract):
                # _routed runs before the block and reads the route, the listing exchange and the
                # security type as text: what it cannot read never reaches the block. So the route
                # stays text, and the other two get the values _routed can turn into text.
                if field == 'exchange':
                    value = draw(st.sampled_from(['SMART', 'NASDAQ', 'ASX', '', None]))
                elif field == 'primaryExchange':
                    value = draw(st.sampled_from(['SMART', 'NASDAQ', 'ASX', '', None, [1], _SNAN]))
                elif field == 'secType':
                    value = draw(st.sampled_from(['STK', 'OPT', 'AUDIT', 100, '', None, _SNAN]))
                elif draw(st.integers(0, 4)) == 0:
                    value = draw(unreadable)()
                else:
                    value = draw(st.sampled_from(
                        ['AUDIT', 'OTHER', 'STK', 'OPT', 100, 101, 0, 'USD', 'AUD', '', None, [100], '100']))
                setattr(request['contract'], field, value)
        elif field == 'quantity':
            request['quantity'] = draw(st.one_of(_FLOATS, _GARBAGE, unreadable.map(lambda make: make())))
        elif field == 'execution_spec':
            spec = request['execution_spec']
            request['execution_spec'] = draw(st.sampled_from([
                lambda: ExecutionSpec().to_dict(), lambda: {**spec, 'limit_price': 99.0},
                lambda: {}, lambda: None, lambda: 'MARKET', lambda: [1],
                lambda: {**spec, 'limit_price': _SNAN}, lambda: {**spec, 'outside_rth': _SNAN},
                lambda: {**spec, 'tif': _Unreadable(KeyError)}, lambda: _Unreadable(RuntimeError),
            ]))()
        elif field == 'action':
            request['action'] = draw(st.sampled_from(
                [lambda: 'BUY', lambda: 'SELL', lambda: 'buy', lambda: None, lambda: 1, lambda: _SNAN,
                 lambda: _Unreadable(RuntimeError)]))()
        else:
            request[field] = draw(st.sampled_from(
                [lambda: 'proposal', lambda: 'orb_audit', lambda: 'custom-key', lambda: 'proposal:7',
                 lambda: '', lambda: None, lambda: 0, lambda: 'PROPOSAL', lambda: 'proposal:7 ',
                 lambda: _Unreadable(KeyError)]))()
    return request


_VALUATIONS = st.sampled_from([
    (1000.0, True), (1010.0, True), (1010.0000001, True), (999.0, True), (0.0, True), (0.0, False),
    (1000.0, False), (float('nan'), True), (float('inf'), True), RuntimeError('no snapshot'),
    # `evaluable` is read for its truth, as it was inline: a yes that is not True, a no that is not False
    (1000.0, 'yes'), (1000.0, 1), (np.float64(1000.0), np.bool_(True)), (1000.0, ''), (1000.0, 0),
    (1000.0, None),
])


@st.composite
def _cases(draw):
    row = draw(_rows())
    return row, draw(_requests(row))


def _exact_case(**row_fields):
    """A stored row and exactly its own order."""
    fields: Dict[str, Any] = dict(
        symbol='AUDIT', action='BUY', quantity=7.0, execution=ExecutionSpec(),
        metadata={'con_id': 100}, status='APPROVED', created_at=NOW - dt.timedelta(hours=1), id=7)
    fields.update(row_fields)
    row = TradeProposal(**fields)
    return row, dict(
        contract=Contract(symbol='AUDIT', secType='STK', conId=100, currency='USD',
                          exchange='SMART', primaryExchange='NASDAQ'),
        action='BUY', quantity=7.0, execution_spec=_spec_of(row),
        algo_name='proposal', client_intent_id='proposal:7', proposal_id=7)


def _with(case, **request_fields):
    row, request = case
    return row, dict(request, **request_fields)


def _with_contract(case, **contract_fields):
    row, request = case
    contract = copy.copy(request['contract'])
    for name, value in contract_fields.items():
        setattr(contract, name, value)
    return row, dict(request, contract=contract)


def _with_spec(case, **entries):
    row, request = case
    return row, dict(request, execution_spec={**request['execution_spec'], **entries})


_LIMIT = ExecutionSpec(order_type='LIMIT', limit_price=10.5, tif='GTC')
_AS_REVIEWED: Dict[str, Any] = dict(required=True, ttl=DAY, valuation=(0.0, False), reducible=0.0)


@given(case=_cases(), required=st.sampled_from([True, True, True, False]), ttl=_TTLS,
       valuation=_VALUATIONS, reducible=st.sampled_from([0.0, 0.0, 5.0]))
# the four shapes the property distinguishes, so none of them rests on luck:
@example(case=_exact_case(), required=True, ttl=DAY, valuation=(0.0, False), reducible=0.0)
@example(case=_exact_case(quantity=None, amount=1000.0), required=True, ttl=DAY,
         valuation=(1010.0, True), reducible=0.0)
@example(case=_with(_exact_case(), quantity=None), required=True, ttl=DAY,
         valuation=(0.0, False), reducible=0.0)
@example(case=_exact_case(), required=True, ttl=24, valuation=(0.0, False), reducible=0.0)
@example(case=_exact_case(created_at=NOW - dt.timedelta(days=35)), required=True, ttl=DAY,
         valuation=(0.0, False), reducible=5.0)
# The counterexamples of record: what the first form of the extraction answered differently
# from the block. A signalling NaN where a number belongs - beside an earlier difference (the
# block never reached it: "does not match") and alone (the block raised on it) ...
@example(case=_with_contract(_exact_case(status='PENDING'), conId=_SNAN), **_AS_REVIEWED)
@example(case=_with_contract(_with(_exact_case(), action='SELL'), conId=_SNAN), **_AS_REVIEWED)
@example(case=_with_contract(_exact_case(symbol='OTHER'), conId=_SNAN), **_AS_REVIEWED)
@example(case=_with_contract(_exact_case(), conId=_SNAN), **_AS_REVIEWED)
@example(case=_with_spec(_exact_case(status='PENDING', execution=_LIMIT), limit_price=_SNAN), **_AS_REVIEWED)
@example(case=_with_spec(_exact_case(execution=_LIMIT), limit_price=_SNAN), **_AS_REVIEWED)
@example(case=_with_spec(_exact_case(), outside_rth=_SNAN), **_AS_REVIEWED)
@example(case=_with(_exact_case(), quantity=_SNAN), **_AS_REVIEWED)
# ... a value whose comparison raises something else again ...
@example(case=_with_contract(_exact_case(status='PENDING'), conId=_Unreadable(KeyError)), **_AS_REVIEWED)
@example(case=_with_contract(_exact_case(), symbol=_Unreadable(RuntimeError)), **_AS_REVIEWED)
# ... an object that has only some of a contract's fields: the block refused it, the first form
# of the extraction let the one venue field it has speak for the one it lacks ...
@example(case=_with(_exact_case(exchange='NASDAQ'), contract=_trade_log_row()), **_AS_REVIEWED)
@example(case=_with(_exact_case(exchange='NASDAQ'), contract=SimpleNamespace(
    symbol='AUDIT', secType='STK', conId=100, currency='USD', primaryExchange='NASDAQ')), **_AS_REVIEWED)
@example(case=_with(_exact_case(exchange='NASDAQ'), contract=_UnreadableListing()), **_AS_REVIEWED)
@example(case=_with(_exact_case(exchange='NASDAQ', status='PENDING'), contract=_UnreadableListing()),
         **_AS_REVIEWED)
@example(case=_with(_exact_case(), contract=_trade_log_row()), **_AS_REVIEWED)      # no venue named: passes
# ... a row without an execution spec, and a valuation that says yes without saying True.
@example(case=_exact_case(execution=None), **_AS_REVIEWED)
@example(case=_exact_case(execution=None, status='PENDING'), **_AS_REVIEWED)
@example(case=_exact_case(quantity=None, amount=1000.0), required=True, ttl=DAY,
         valuation=(1000.0, 'yes'), reducible=0.0)
@example(case=_exact_case(quantity=None, amount=1000.0), required=True, ttl=DAY,
         valuation=(np.float64(1000.0), np.bool_(True)), reducible=0.0)
@settings(max_examples=3000, deadline=None,
          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
def test_the_handler_gives_the_verdicts_of_the_block_as_it_stood_at_a46ee8a(
        case, required, ttl, valuation, reducible):
    """For ALL stored rows and ALL requests, well-formed or not, readable or not.

    Evidence for one change - moving the decision out of the handler - and
    nothing more: when the match is changed on purpose (BUG-56, say), the
    transcription has done its work and goes with the change.

    * where the block swallowed no exception: the same verdict, the same
      refusal text, the same valuation I/O;
    * where it swallowed one IN THE CONDITIONS - the request agreed in
      everything before a condition that could not be evaluated - the
      handler refuses as the block did, and says "does not match" where the
      block said "could not be verified". That is the one difference the
      extraction makes, and it goes one way only: the line above covers
      every request the block refused WITHOUT raising;
    * where it swallowed one while reading the row or judging the size
      (a valuation that raised): the same refusal, the same text;
    * where it swallowed one after ``allow_open`` was assigned - the BUG-59a
      shape - the handler authorises no more than the block did. That it
      still authorises as MUCH is the defect, and is pinned where a defect
      belongs: by the strict xfail at the end of this file, which would turn
      red had moving the decision closed it.
    """
    row, request = case
    reference_trader = _GateOnlyTrader(required, ttl, valuation, reducible)
    allow_open, reason, swallowed = asyncio.run(_authorization_block_at_a46ee8a(
        reference_trader, lambda proposal_id: copy.deepcopy(row), now=NOW,
        **copy.deepcopy(request)))

    trader = _GateOnlyTrader(required, ttl, valuation, reducible)
    with mock.patch.object(ProposalStore, '__init__', lambda self, path: None), \
            mock.patch.object(ProposalStore, 'get', lambda self, proposal_id: copy.deepcopy(row)), \
            _clock(NOW):
        result = asyncio.run(TraderServiceApi(trader).place_expressive_order(**copy.deepcopy(request)))

    event('reference: ' + ('authorised' if allow_open else 'refused')
          + (f', exception swallowed {swallowed}' if swallowed else ''))
    if reference_trader.valuations:
        event('reference: the order was valued by the server')
    handler_allows = bool(trader.forwarded) and bool(trader.forwarded[0]['allow_open'])
    if swallowed == AFTER_THE_MATCH_WAS_ASSIGNED:
        assert handler_allows <= bool(allow_open), (row, request)
    else:
        assert handler_allows is bool(allow_open), (row, request, swallowed, result.error)
    if not handler_allows:
        if reducible <= 0:          # nothing to reduce: the request is refused at the RPC
            assert not trader.forwarded and not result.is_success()
            if swallowed == IN_THE_CONDITIONS:
                assert result.error == MISMATCH, (row, request, reason)
            elif swallowed != AFTER_THE_MATCH_WAS_ASSIGNED:
                assert result.error == f'Opening authorization refused: {reason}', (row, request, swallowed)
            else:
                assert str(result.error).startswith('Opening authorization refused: ')
        else:                       # the reduction goes on, with nothing allowed to open
            forwarded, = trader.forwarded
            assert not forwarded['allow_open']
    assert trader.valuations == reference_trader.valuations, (row, request, swallowed)


# --------------------------------------------------------------------------- 4. defects

@pytest.mark.xfail(strict=True, reason=(
    'BUG-56: the match compares the proposal\'s symbol TEXT with IB\'s contract symbol, so a '
    'proposal stored under another spelling of its own instrument is refused at approval'))
@pytest.mark.asyncio
@pytest.mark.parametrize('typed,contract,quantity,sec_type', [
    ('audit', _audit(), 7.0, 'STK'),                                  # as typed, lower case
    ('EURUSD', Forex('EURUSD', conId=12087792), 20_000.0, 'CASH'),    # a pair; IB names it by its base, EUR
])
async def test_a_proposal_is_authorised_for_its_own_instrument_however_its_symbol_was_typed(
        trader, typed, contract, quantity, sec_type):
    """The instrument is the conId the proposal recorded; the text is how the operator typed it."""
    proposal = TradeProposal(typed, 'BUY', quantity=quantity, sec_type=sec_type,
                             metadata={'con_id': contract.conId})
    pid = _store(trader, proposal)
    result = await TraderServiceApi(trader).place_expressive_order(
        **_wire(pid, proposal, contract=contract))
    assert result.is_success(), result.error
    assert [(conid, side, shares) for conid, side, shares, _ in _sent(trader)] == [
        (contract.conId, 'BUY', quantity)]


@pytest.mark.xfail(strict=True, reason=(
    'BUG-59a: allow_open is assigned from the match BEFORE the age rule is judged and the '
    'except only rewrites the reason, so a proposal whose age cannot be judged still opens'))
@pytest.mark.asyncio
@pytest.mark.parametrize('ttl', [24, 24.0, '24h'])
async def test_a_proposal_whose_age_cannot_be_judged_opens_nothing(trader, ttl):
    """A verification that fails for ANY reason must not leave opening authorised.

    Latent: ``Trader`` validates ``proposal_ttl_hours`` at start-up, so the
    age rule only raises on a value assigned some other way - hours as a
    number instead of a timedelta is all it takes.
    """
    trader.proposal_ttl = ttl
    proposal = _proposal()
    pid = _store(trader, proposal)
    result = await TraderServiceApi(trader).place_expressive_order(**_wire(pid, proposal))
    assert not result.is_success(), _sent(trader)
    assert _nothing_reached_the_broker(trader)


@pytest.mark.xfail(strict=True, reason=(
    'BUG-59b: the reduction half of an expressive flip is placed without the caller\'s '
    'allow_open=False, so if the position is gone by its own classification it goes out as an '
    'opening although the request carried no approved proposal'))
@pytest.mark.asyncio
async def test_the_reduction_of_an_unapproved_flip_never_becomes_an_opening():
    """Read sequence +100 (RPC gate), +100 (flip decision), 0 (the reduction's own read).

    Latent: no await separates the last two reads today.
    """
    trader = _trader(held=100)
    trader.require_proposal_approval = True
    reads = iter([100, 100])

    def positions():
        held = next(reads, 0)
        return [Position(trader.ib_account, _stock(), held, 10)] if held else []

    trader.get_positions = positions
    try:
        await TraderServiceApi(trader).place_expressive_order(
            _stock(), 'SELL', 110.0, {'order_type': 'MARKET'})
        # Flat by the time anything is sent: every share placed would open a short.
        assert trader.placed == [], _sent(trader)
    finally:
        trader.order_tracker.close(timeout=1)


@pytest.mark.xfail(strict=True, reason=(
    'WP-04 finding 1 (not in the gap register): the idempotency key an approval is spent '
    'under is derived from the proposal id AS THE REQUEST SPELLS IT, and the store reads row '
    '#1 for 1, 1.0, True, " 1 " alike - each spelling is a fresh key, so one approved manual '
    'proposal places one order per spelling'))
@pytest.mark.asyncio
async def test_an_approval_is_spent_once_however_its_id_is_spelled(trader):
    """One approval, one order.

    A manual proposal (no key of its own) is keyed ``proposal:<id>``. The
    exact request is placed; then the same request names the same row as
    ``1.0``, ``' 1 '`` and ``True`` with the matching key each time.
    """
    proposal = _proposal(metadata={'con_id': 100})
    pid = _store(trader, proposal)
    assert pid == 1
    api = TraderServiceApi(trader)
    first = await api.place_expressive_order(**_wire(pid, proposal))
    assert first.is_success(), first.error
    for spelling in (1.0, ' 1 ', True):
        await api.place_expressive_order(**_wire(
            pid, proposal, proposal_id=spelling, client_intent_id=f'proposal:{spelling}'))
    assert _sent(trader) == [(100, 'BUY', 7.0, 'LMT')], _sent(trader)


@pytest.mark.xfail(strict=True, reason=(
    'WP-04 finding 3 (not in the gap register): a request that passes the match and then cannot '
    'be placed - a trade-log row sent as the contract of a proposal that names no venue, the '
    'approved quantity sent as a Decimal - fails inside the placement path, which files the '
    'approval\'s intent REJECTED; the approved order itself is then refused under that key'))
@pytest.mark.asyncio
@pytest.mark.parametrize('proposal_over,first', [
    (dict(exchange=''), lambda: dict(contract=_trade_log_row())),
    ({}, lambda: dict(quantity=Decimal('7'))),
], ids=['a trade-log row as the contract, no venue named', 'the approved quantity as a Decimal'])
async def test_a_request_that_cannot_be_placed_does_not_spend_the_approval(trader, proposal_over, first):
    """One approval, one order - and a request that produced none has not used it up.

    Both requests agree with the approved proposal in every condition of the
    match (a trade-log row has a symbol, a security type, a conId and a
    currency; ``Decimal('7') == 7.0``), so the handler forwards them with
    opening allowed. Neither can be placed. Whichever way it is fixed - the
    match asks for a contract and a float, or a failure before any broker
    interaction leaves the key usable - the approved order must still go out,
    once.
    """
    proposal = _proposal(metadata={'con_id': 100}, **proposal_over)
    pid = _store(trader, proposal)
    api = TraderServiceApi(trader)
    try:
        await api.place_expressive_order(**_wire(pid, proposal, **first()))
    except Exception:
        pass                    # a request that died on the way has placed nothing either
    await api.place_expressive_order(**_wire(pid, proposal))
    assert _sent(trader) == [(100, 'BUY', 7.0, 'LMT')], _sent(trader)


# --------------------------------------------------------------------------- 5. the pure module
# What the handler asks of trader.trading.proposal_authorization, checked where
# the wire cannot reach: which flag each difference turns off, and that a
# comparison which cannot be made answers "no" instead of raising.

def _compared(row=None, proposal_id=7, **request_over):
    row = _exact_case()[0] if row is None else row
    request = dict(_exact_case()[1], **request_over)
    request.pop('proposal_id')
    return authorization.compare(row, proposal_id, **request)


def _off(agreement) -> list:
    return [name for name, value in agreement._asdict().items() if not value]


def test_the_exact_order_agrees_in_every_respect():
    compared = _compared()
    assert _off(compared.agreement) == []
    assert all(value is True for value in compared.agreement)
    assert (compared.approved_quantity, compared.approved_amount, compared.quantity) == (7.0, None, 7.0)


def _contract(**fields) -> Contract:
    values = dict(symbol='AUDIT', secType='STK', conId=100, currency='USD', exchange='SMART',
                  primaryExchange='NASDAQ')
    values.update(fields)
    return Contract(**values)


_ONE_FLAG = {
    # what differs                              -> the one flag it turns off
    'the row is PENDING': (dict(status='PENDING'), {}, 'approved'),
    'the other side': ({}, dict(action='SELL'), 'side'),
    'the symbol text': ({}, dict(contract=_contract(symbol='AUDIX')), 'symbol'),
    'the security type': ({}, dict(contract=_contract(secType='CFD')), 'sec_type'),
    'the conId': ({}, dict(contract=_contract(conId=101)), 'con_id'),
    'the execution spec': ({}, dict(execution_spec={**ExecutionSpec().to_dict(), 'tif': 'GTC'}), 'execution'),
    'the conId as text': ({}, dict(contract=_contract(conId='100')), 'con_id'),
    'the currency the row names': (dict(currency='AUD'), {}, 'currency'),
    'a contract that states no currency': (dict(currency='USD'), dict(contract=_contract(currency='')), 'currency'),
    'a contract whose currency is None': (dict(currency='USD'), dict(contract=_contract(currency=None)), 'currency'),
    'the venue the row names': (dict(exchange='ASX'), {}, 'exchange'),
    'a contract that names no venue': (
        dict(exchange='NASDAQ'), dict(contract=_contract(exchange='', primaryExchange='')), 'exchange'),
    'a contract whose venues are None': (
        dict(exchange='NASDAQ'), dict(contract=_contract(exchange=None, primaryExchange=None)), 'exchange'),
    'the owner': ({}, dict(algo_name='orb_audit'), 'owner'),
    'the owner in another case': ({}, dict(algo_name='PROPOSAL'), 'owner'),
    'the owner followed by a space': ({}, dict(algo_name='proposal '), 'owner'),
    'the idempotency key': ({}, dict(client_intent_id='proposal:8'), 'intent'),
    'the idempotency key in another case': ({}, dict(client_intent_id='PROPOSAL:7'), 'intent'),
    'the idempotency key followed by a space': ({}, dict(client_intent_id='proposal:7 '), 'intent'),
    'a quantity that is not a number': ({}, dict(quantity=float('nan')), 'quantity_valid'),
}


@pytest.mark.parametrize('label', sorted(_ONE_FLAG))
def test_each_difference_turns_off_exactly_its_own_flag(label):
    """No flag answers for another field: a swapped comparison would turn off two, or the wrong one."""
    row_fields, request_fields, flag = _ONE_FLAG[label]
    compared = _compared(_exact_case(**row_fields)[0], **request_fields)
    assert _off(compared.agreement) == [flag]


def test_every_flag_has_a_difference_that_turns_it_off():
    assert {flag for _, _, flag in _ONE_FLAG.values()} == set(authorization.Agreement._fields)


def test_the_expected_key_is_the_rows_own_or_derived_from_the_id_the_request_names():
    """How the key is derived TODAY - which is the mechanism of 'WP-04 finding 1'.

    The last two lines pin that the derived key follows the proposal id AS
    THE REQUEST SPELLS IT (row #7 named as 8 expects 'proposal:8'). That is
    what lets one approval be spent once per spelling of its id
    (``test_an_approval_is_spent_once_however_its_id_is_spelled``, a strict
    xfail). A fix that derives the key from the row's own id makes that xfail
    pass and THIS test fail on those two lines: change them with the fix.
    """
    own = _exact_case(metadata={'con_id': 100, 'client_intent_id': 'orb:100:open:3'})[0]
    assert _off(_compared(own, client_intent_id='orb:100:open:3').agreement) == []
    assert _off(_compared(own, client_intent_id='proposal:7').agreement) == ['intent']
    assert _off(_compared(proposal_id=8, client_intent_id='proposal:8').agreement) == []
    assert _off(_compared(proposal_id=8).agreement) == ['intent']


def test_the_owner_is_the_rows_strategy_or_the_operator():
    owned = _exact_case(metadata={'con_id': 100, 'strategy': 'orb_audit'})[0]
    assert _off(_compared(owned, algo_name='orb_audit').agreement) == []
    assert _off(_compared(owned).agreement) == ['owner']
    blank = _exact_case(metadata={'con_id': 100, 'strategy': ''})[0]
    assert _off(_compared(blank).agreement) == []            # an empty owner is the operator


@pytest.mark.parametrize('owner', ['orb_audit', 'ORB_Audit', ' orb audit ', None],
                         ids=['a strategy', 'in mixed case', 'stored with padding', 'the operator'])
def test_a_near_miss_of_the_owner_turns_off_the_owner_flag_and_no_other(owner):
    """The owner is compared as the exact text: no case folding, no trimming, no prefix."""
    metadata: Dict[str, Any] = {'con_id': 100}
    if owner is not None:
        metadata['strategy'] = owner
    row = _exact_case(metadata=metadata)[0]
    approved = owner or 'proposal'
    assert _off(_compared(row, algo_name=approved).agreement) == []
    for near in _near_misses(approved):
        assert _off(_compared(row, algo_name=near).agreement) == ['owner'], near


@pytest.mark.parametrize('own_key', ['orb:100:open:3', ' Padded Key ', None],
                         ids=['a key of its own', 'stored with padding', 'derived from the id'])
def test_a_near_miss_of_the_key_turns_off_the_intent_flag_and_no_other(own_key):
    """So is the idempotency key: a key that differs by a space is another key, and another order."""
    metadata: Dict[str, Any] = {'con_id': 100}
    if own_key is not None:
        metadata['client_intent_id'] = own_key
    row = _exact_case(metadata=metadata)[0]
    approved = own_key or 'proposal:7'
    assert _off(_compared(row, client_intent_id=approved).agreement) == []
    for near in _near_misses(approved):
        assert _off(_compared(row, client_intent_id=near).agreement) == ['intent'], near


def test_a_venue_hint_is_satisfied_by_the_route_or_by_the_listing_exchange():
    row = _exact_case(exchange='NASDAQ')[0]
    assert _off(_compared(row).agreement) == []                                          # the listing
    assert _off(_compared(row, contract=_contract(exchange='NASDAQ', primaryExchange='')).agreement) == []
    assert _off(_compared(row, contract=_contract(exchange='ARCA', primaryExchange='NYSE')).agreement) == ['exchange']


def test_no_row_agrees_with_nothing():
    request = {key: value for key, value in _exact_case()[1].items() if key != 'proposal_id'}
    compared = authorization.compare(None, 7, **request)
    assert _off(compared.agreement) == list(authorization.Agreement._fields)
    assert (compared.approved_quantity, compared.approved_amount, compared.quantity) == (None, None, 7.0)


@pytest.mark.parametrize('row_fields,lacking,flag', [
    (dict(symbol=None), 'symbol', 'symbol'),
    (dict(sec_type=None), 'secType', 'sec_type'),
    (dict(metadata={}), 'conId', 'con_id'),
], ids=['symbol', 'security type', 'conId'])
def test_a_blank_in_the_row_is_not_matched_by_what_the_contract_cannot_say(row_fields, lacking, flag):
    """Nothing recorded on one side and nothing sent on the other are not 'the same'."""
    whole = _contract()
    partial = type('PartialContract', (), {
        name: getattr(whole, name)
        for name in ('symbol', 'secType', 'conId', 'currency', 'exchange', 'primaryExchange')
        if name != lacking})()
    compared = _compared(_exact_case(**row_fields)[0], contract=partial)
    assert _off(compared.agreement) == [flag]


@pytest.mark.parametrize('request_fields,flag', [
    (dict(contract=_contract(symbol=np.array(['AUDIT', 'AUDIT']))), 'symbol'),
    (dict(contract=_contract(conId=np.array([100, 100]))), 'con_id'),
    (dict(action=np.array(['BUY', 'BUY'])), 'side'),
    (dict(execution_spec=np.array([1, 2])), 'execution'),
    (dict(algo_name=np.array(['proposal', 'proposal'])), 'owner'),
    (dict(client_intent_id=np.array(['proposal:7', 'proposal:7'])), 'intent'),
    (dict(quantity=np.array([7.0, 7.0])), 'quantity_valid'),
    (dict(quantity=10 ** 400), 'quantity_valid'),
    (dict(quantity='7'), 'quantity_valid'),
    (dict(quantity=None), 'quantity_valid'),
    (dict(quantity=[7.0]), 'quantity_valid'),
    # Decimal('sNaN'): InvalidOperation (an ArithmeticError) from ==, ValueError from math.isfinite
    (dict(contract=_contract(conId=Decimal('sNaN'))), 'con_id'),
    (dict(execution_spec={**ExecutionSpec().to_dict(), 'outside_rth': Decimal('sNaN')}), 'execution'),
    (dict(quantity=Decimal('sNaN')), 'quantity_valid'),
    # ... and whatever else a comparison, a conversion or a truth test may raise
    (dict(contract=_contract(symbol=_Unreadable(KeyError))), 'symbol'),
    (dict(contract=_contract(secType=_Unreadable(RuntimeError))), 'sec_type'),
    (dict(contract=_contract(conId=_Unreadable(ZeroDivisionError))), 'con_id'),
    (dict(action=_Unreadable(OSError)), 'side'),
    (dict(execution_spec=_Unreadable(LookupError)), 'execution'),
    (dict(execution_spec={**ExecutionSpec().to_dict(), 'tif': _Unreadable(AssertionError)}), 'execution'),
    (dict(algo_name=_Unreadable(RecursionError)), 'owner'),
    (dict(client_intent_id=_Unreadable(NotImplementedError)), 'intent'),
    (dict(quantity=_Unreadable(ArithmeticError)), 'quantity_valid'),
    (dict(quantity=_Unreadable(Exception)), 'quantity_valid'),
], ids=['array symbol', 'array conId', 'array side', 'array spec', 'array owner', 'array key',
        'array quantity', 'an integer too large for a float', 'text quantity', 'no quantity',
        'a list quantity', 'signalling NaN conId', 'signalling NaN in the spec', 'signalling NaN quantity',
        'unreadable symbol', 'unreadable security type', 'unreadable conId', 'unreadable side',
        'unreadable spec', 'unreadable entry of the spec', 'unreadable owner', 'unreadable key',
        'unreadable quantity (ArithmeticError)', 'unreadable quantity (Exception)'])
def test_a_comparison_that_cannot_be_made_is_not_an_agreement(request_fields, flag):
    """``==`` on an array has no truth value, ``math.isfinite`` refuses text, a signalling NaN
    raises an ArithmeticError: none is a yes, none raises - whatever the kind of the exception."""
    compared = _compared(**request_fields)
    assert _off(compared.agreement) == [flag]
    assert not authorization.sized_as_approved(compared, None)
    assert not authorization.proposal_authorizes(compared.agreement, False, False)


def test_a_signalling_nan_turns_off_its_own_flag_with_or_without_an_earlier_difference():
    """The conId, and a NUMERIC entry of the spec (a limit price): compared with a number, each
    raises an ArithmeticError. Its flag is off, no other flag moves, and nothing raises - whether
    or not something before it already disagreed (the inline chain reached it only when nothing did)."""
    snan = Decimal('sNaN')
    row = _exact_case(execution=_LIMIT)[0]
    pending = _exact_case(execution=_LIMIT, status='PENDING')[0]
    spec = {**row.execution.to_dict(), 'limit_price': snan}
    assert row.execution.to_dict()['limit_price'] == 10.5

    assert _off(_compared(row, execution_spec=row.execution.to_dict()).agreement) == []
    assert _off(_compared(row, execution_spec=spec).agreement) == ['execution']
    assert _off(_compared(row, execution_spec=spec, action='SELL').agreement) == ['side', 'execution']
    assert _off(_compared(pending, execution_spec=spec).agreement) == ['approved', 'execution']

    with_the_conid = dict(contract=_contract(conId=snan), execution_spec=row.execution.to_dict())
    assert _off(_compared(row, **with_the_conid).agreement) == ['con_id']
    assert _off(_compared(row, action='SELL', **with_the_conid).agreement) == ['side', 'con_id']
    assert _off(_compared(pending, **with_the_conid).agreement) == ['approved', 'con_id']


@pytest.mark.parametrize('field,row_fields', [
    ('currency', dict(currency='USD')),
    ('exchange', dict(exchange='NASDAQ')),          # the route, beside a listing exchange that IS the venue
], ids=['the currency', 'the route'])
def test_a_hint_field_that_cannot_be_read_does_not_satisfy_the_hint(field, row_fields):
    contract = _contract(**{field: _Unreadable(KeyError)})
    assert _off(_compared(_exact_case(**row_fields)[0], contract=contract).agreement) == [field]
    # ... and is not looked at when the row names no such hint
    assert _off(_compared(contract=contract).agreement) == []


def _lacking(*names: str, **fields: Any):
    """An object with a contract's identifying fields but for ``names``."""
    whole = _contract(**fields)
    return type('PartialContract', (), {
        name: getattr(whole, name)
        for name in ('symbol', 'secType', 'conId', 'currency', 'exchange', 'primaryExchange')
        if name not in names})()


@pytest.mark.parametrize('venue,contract', [
    ('NASDAQ', _lacking('primaryExchange', exchange='NASDAQ')),        # the one field it has names the venue
    ('NASDAQ', _lacking('exchange', primaryExchange='NASDAQ')),
    ('NASDAQ', _lacking('exchange', 'primaryExchange')),
    ('NASDAQ', _trade_log_row()),                                      # what the wire delivers
    ('SMART', _UnreadableListing()),                                   # the field is there and cannot be read
], ids=['no listing exchange', 'no route', 'neither', 'a trade-log row', 'a listing that raises'])
def test_an_object_that_lacks_a_venue_field_is_not_at_the_venue_the_row_names(venue, contract):
    """Inline, the condition read both venue fields; one that could not be read was a refusal.

    The first form of the extraction stood a missing field in as a value
    equal to nothing, and the other field then satisfied the hint.
    """
    compared = _compared(_exact_case(exchange=venue)[0], contract=contract)
    assert _off(compared.agreement) == ['exchange']
    assert not authorization.sized_as_approved(compared, None)


def test_with_no_venue_named_a_venue_field_may_be_missing():
    """The condition is not evaluated: the row asks for no venue (as inline).

    That is the rule TODAY, and it is how something that is not a contract can
    pass the match: a trade-log row has every field a proposal without hints
    asks for. The placement path then fails on it and the approval's intent is
    filed REJECTED, so the approved order can no longer be placed ('WP-04
    finding 3', a strict xfail:
    ``test_a_request_that_cannot_be_placed_does_not_spend_the_approval``).
    A fix that makes the match ask for an ``ib_async`` contract changes the
    three lines below with it.
    """
    assert _off(_compared(contract=_lacking('exchange', 'primaryExchange')).agreement) == []
    assert _off(_compared(contract=_trade_log_row()).agreement) == []
    assert _off(_compared(contract=_UnreadableListing()).agreement) == []


def test_a_row_without_an_execution_spec_agrees_with_no_request():
    """Not a row the store returns; the condition cannot be evaluated, and that is a no."""
    row = _exact_case()[0]
    row.execution = None
    assert _off(_compared(row).agreement) == ['execution']
    assert _off(_compared(row, action='SELL').agreement) == ['side', 'execution']


@pytest.mark.parametrize('evaluable', ['yes', 1, np.bool_(True)], ids=["'yes'", '1', 'numpy True'])
def test_a_yes_that_is_not_true_is_a_yes_to_the_function_and_to_its_contract(evaluable):
    """deal reads a postcondition that returns a str as a failure carrying that text."""
    assert authorization.size_approved(None, 1000.0, 7.0, authorization.BaseValue(1000.0, evaluable))
    everything = authorization.Agreement(*([True] * len(authorization.Agreement._fields)))
    assert authorization.proposal_authorizes(everything, evaluable, False)
    assert not authorization.proposal_authorizes(everything, True, evaluable)       # "expired": a yes too
    assert not authorization.proposal_authorizes(everything._replace(owner=''), evaluable, False)


def test_an_unhashable_route_names_no_venue():
    """The inline code built ``{exchange, primaryExchange}``; a list in either raised TypeError."""
    row = _exact_case(exchange='NASDAQ')[0]
    compared = _compared(row, contract=_contract(exchange=['NASDAQ'], primaryExchange='NASDAQ'))
    assert _off(compared.agreement) == ['exchange']
    # with no venue named the route is not looked at
    assert _off(_compared(contract=_contract(exchange=['NASDAQ'])).agreement) == []


def test_the_size_of_some_other_order_is_not_judged():
    """A request that disagrees elsewhere is not sized - so a quantity that cannot be
    compared with a number (an array) is never compared with one."""
    compared = _compared(action='SELL', quantity=np.array([7.0, 7.0]))
    assert authorization.sized_as_approved(compared, None) is False
    assert authorization.sized_as_approved(_compared(), None) is True
    assert authorization.sized_as_approved(_compared(quantity=8.0), None) is False


@pytest.mark.parametrize('quantity', [1.0, 0.5, 1e-9])
def test_one_share_and_a_fraction_of_one_are_quantities(quantity):
    """Positive is the rule, not "more than one": fractional shares are approved and placed."""
    compared = _compared(_exact_case(quantity=quantity)[0], quantity=quantity)
    assert _off(compared.agreement) == []
    assert authorization.sized_as_approved(compared, None) is True


@pytest.mark.parametrize('quantity', [0.0, -0.0, -7.0, float('inf'), float('-inf'), float('nan')])
def test_a_quantity_that_is_not_positive_and_finite_is_not_one_even_when_the_row_says_the_same(quantity):
    compared = _compared(_exact_case(quantity=quantity)[0], quantity=quantity)
    assert _off(compared.agreement) == ['quantity_valid']
    assert authorization.sized_as_approved(compared, None) is False


def test_a_decimal_quantity_equal_to_the_approved_one_is_the_approved_quantity():
    compared = _compared(quantity=Decimal('7'))
    assert _off(compared.agreement) == []
    assert authorization.sized_as_approved(compared, None)


def test_a_decision_that_broke_its_contract_raises_instead_of_answering():
    """The postconditions are live in production, not only under test."""
    import deal
    everything_but_the_side = authorization.Agreement(
        True, False, True, True, True, True, True, True, True, True, True)
    with mock.patch.object(authorization, 'identity_agrees', lambda agreement: True):
        with pytest.raises(deal.PostContractError, match='other side'):
            authorization.proposal_authorizes(everything_but_the_side, True, False)
