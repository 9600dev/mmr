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
   text (another case, padding, a cut, a longer one), and for every price of
   the execution spec the near misses of the approved number (one ulp, one
   cent, one percent, half - each way): a comparison that forgives any of
   them hands the approval to another owner, spends it twice, or places an
   order at a price nobody reviewed. Each of those requests is sent again
   WITH an approver key - the server's own, and one that is not, with the
   notional tier off and with it asking for a key: the key is the one
   argument of the RPC that is no part of the match, and a request that
   carries one is not thereby the approved order. The same on the other door
   that may open, the direct order (``place_order_simple``), which no approval
   opens at all: every shape of it - sized by a quantity or by an amount, as
   the SDK sends it, with whatever else the call can carry - is refused with
   a key as without one;
2. the same statement quantified: ANY non-empty set of perturbations is
   refused, and under one approval ANY sequence of requests places at most the
   one exact order - whatever approver key each request carries; and on the
   direct door, for ALL books and ALL of what a direct order can carry, what
   reaches the broker is what closes the position and nothing else;
3. a differential check of the handler against a transcription of the
   authorization block as it stood at bb94882 - the evidence that moving the
   decision into ``trader.trading.proposal_authorization`` changed no
   verdict, no word of a refusal, nothing that is asked of the trader and
   nothing that is forwarded to the placement path (every argument of the
   request goes on as the object it came in as, the approver key among
   them, and the verdict beside it) - and, on the real stack, that an intent
   claimed by the block is the same intent to the handler;
4. the defects of this block, pinned as strict xfails: BUG-56, and one the
   gap register does not hold ('WP-04 finding 3': a request that matches and
   cannot be placed spends the approval) - 'WP-04 finding 1' (BUG-123: one
   approval was spent once per spelling of its id), fixed since (fix unit
   D95), stands there as an ordinary regression test - and, on the direct door,
   NEW-WP-04-2 (a direct order that names no size was refused for an FX rate
   that is not missing; BUG-417 - fixed since where approvals are required,
   and its pins stand there as ordinary regression tests; the quote wait
   where they are not is the one expected failure left) - and BUG-59, fixed
   since (fix unit U01), whose two pins stand there as ordinary regression
   tests;
5. the pure module itself: which flag each difference turns off, and what it
   hands back when a condition cannot be evaluated.

No outcome here depends on the wall clock: every stored row is dated from
``NOW``, and wherever a time to live is set the age is judged at ``NOW``
(``_clock``).
"""

import ast
import asyncio
import contextlib
import copy
import dataclasses
import datetime as dt
import itertools
import math
import tempfile

from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Dict, List, NamedTuple, Optional, Tuple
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
# How a request is answered when it agreed with the row in everything up to a
# condition that could not be evaluated: with what that condition raised.
UNVERIFIED = 'Opening authorization refused: approved proposal could not be verified: '
DAY = dt.timedelta(hours=24)
# Every stored row is dated from this instant, and wherever a time to live is
# set the age is judged at it (``_clock``): no outcome depends on the wall clock.
NOW = dt.datetime(2026, 12, 8, 15, 0, 0)
FRESH = dt.timedelta(hours=1)
# The approver key: the one the server is configured with, and one it is not. The key is the
# one argument of the RPC that is no part of the match - it is forwarded to the notional tier,
# which asks for it on an order worth more than the threshold - and so it is the argument a
# shortcut is most easily hung on: "a request that carries a key has been approved".
APPROVER_KEY = 'k3y-0f-the-approver'
SOMEBODY_ELSES_KEY = 'k3y-0f-somebody-else'
# The approved order is 7 shares at a limit of 10.50: 73.50 USD at the server's price.
TIER_OFF = 0.0                  # as shipped: no key is ever asked for
TIER_UNDER_THE_ORDER = 50.0     # the order is worth more: the tier asks for the key
TIER_OVER_THE_ORDER = 500.0     # the order is worth less: it does not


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


def _keyed(trader, tier: float = TIER_OFF):
    """Give the server its approver key, and set the notional tier (in USD; 0 switches it off)."""
    trader.approver_key = APPROVER_KEY
    trader.approver_required_above_usd = tier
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


def _moved(price: float) -> Dict[str, float]:
    """``price`` moved a little and moved a lot, each way: none of the results IS ``price``.

    One ulp is the nearest number there is; one cent the nearest price a
    venue quotes; one percent is "about the same" to a tolerance; half and
    half as much again are another order by any reading. A comparison of
    prices that is not exact equality accepts some of them - and a limit a
    cent above the approved one is paid, a stop a percent below it is a
    larger loss, and nobody reviewed either.
    """
    return {
        'one ulp higher': math.nextafter(price, math.inf),
        'one ulp lower': math.nextafter(price, -math.inf),
        'one cent higher': price + 0.01,
        'one cent lower': price - 0.01,
        'one percent higher': price * 1.01,
        'one percent lower': price * 0.99,
        'half as much again': price * 1.5,
        'half': price * 0.5,
    }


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
    # 6. execution spec - the approved limit is 10.50; moved far, and moved a little (see _moved)
    'the limit moved': Perturbation(spec={'limit_price': 99.0}),
    **{f'the limit {how}': Perturbation(spec={'limit_price': limit}) for how, limit in _moved(10.5).items()},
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


# -- an approver key is not an approval ----------------------------------------------------
# Every request above was sent without an approver key - and so was every other request this
# file sent, which is how "a request that carries a key is not held to the match" (one line
# before the refusal: `if not allow_open and approver_key: allow_open = True`) passed all of
# it. Through the real stack that line places BUY 7 for a PENDING proposal, for another
# strategy, for another conId, with one share more, and with no proposal id at all.
#
# The key is a SECOND requirement, on an order that already is the approved one: the notional
# tier asks for it when the order is worth more than the threshold. It answers "may an order
# this large go out" and never "is this the order that was reviewed". So every difference is
# sent again WITH a key - the server's own, and one that is not - with the tier switched off
# and with the tier asking for a key on an order of this size.

_KEYS = {"the server's own key": APPROVER_KEY, 'a key that is not the server\'s': SOMEBODY_ELSES_KEY}
_TIERS = {'the tier switched off': TIER_OFF, 'the tier asking for a key on this order': TIER_UNDER_THE_ORDER}


def _log_records_carrying(caplog, key: str) -> List[str]:
    """What was written to any log, at any level, with ``key`` in its text or among its arguments.

    The service's log is a file on a directory other processes read; a key
    written there is a key handed to whoever the tier exists to stop.
    """
    return [f'{record.name}: {record.getMessage()}' for record in caplog.records
            if key in record.getMessage() or key in repr(record.args)]


@pytest.mark.asyncio
@pytest.mark.parametrize('tier', sorted(_TIERS))
@pytest.mark.parametrize('key', sorted(_KEYS))
@pytest.mark.parametrize('label', sorted(PERTURBATIONS))
async def test_a_key_does_not_make_a_request_that_differs_in_one_condition_the_approved_order(
        trader, caplog, label, key, tier):
    """One row per condition, per key, per tier: refused at the RPC, in the words the same
    request is refused in without a key - which do not repeat the key, and nor does the log -
    and the broker is sent nothing."""
    caplog.set_level(1)
    trader.proposal_ttl = DAY
    _keyed(trader, _TIERS[tier])
    pid, request = _perturbed(trader, [label])
    api = TraderServiceApi(trader)
    with _clock(NOW):
        without_a_key = await api.place_expressive_order(**request)
        result = await api.place_expressive_order(**dict(request, approver_key=_KEYS[key]))
    assert not result.is_success(), (label, key, tier, _sent(trader))
    assert _nothing_reached_the_broker(trader), (label, key, tier, _sent(trader))
    assert str(result.error).startswith('Opening authorization refused: '), result.error
    assert result.error == without_a_key.error, (label, key, tier)
    assert _log_records_carrying(caplog, _KEYS[key]) == []
    assert ProposalStore(trader.duckdb_path).get(pid).order_ids == []


# What the notional tier makes of the key on the approved order itself. 73.50 USD is over a
# threshold of 50 and under one of 500; the comparison is exact.
_THE_KEY_ON_THE_APPROVED_ORDER = [
    # the tier,              the key sent,                   placed?
    (TIER_OFF,               '',                             True),      # as every test above: no key, none asked for
    (TIER_OFF,               APPROVER_KEY,                   True),
    (TIER_OFF,               SOMEBODY_ELSES_KEY,             True),      # not asked for, so not looked at
    (TIER_OVER_THE_ORDER,    '',                             True),      # the order is worth less than the threshold
    (TIER_OVER_THE_ORDER,    SOMEBODY_ELSES_KEY,             True),
    (TIER_UNDER_THE_ORDER,   APPROVER_KEY,                   True),      # worth more: placed with the server's key ...
    (TIER_UNDER_THE_ORDER,   '',                             False),     # ... and with nothing else
    (TIER_UNDER_THE_ORDER,   SOMEBODY_ELSES_KEY,             False),
    (TIER_UNDER_THE_ORDER,   APPROVER_KEY + ' ',             False),     # almost the key is not the key
    (TIER_UNDER_THE_ORDER,   ' ' + APPROVER_KEY,             False),
    (TIER_UNDER_THE_ORDER,   APPROVER_KEY.upper(),           False),
    (TIER_UNDER_THE_ORDER,   APPROVER_KEY[:-1],              False),
    (TIER_UNDER_THE_ORDER,   APPROVER_KEY + APPROVER_KEY,    False),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('tier,key,placed', _THE_KEY_ON_THE_APPROVED_ORDER,
                         ids=[f'tier {tier:g}, key {key!r}' for tier, key, _ in _THE_KEY_ON_THE_APPROVED_ORDER])
async def test_the_approved_order_goes_out_with_the_key_the_tier_asks_for_and_with_no_other(
        trader, caplog, tier, key, placed):
    """The control for the refusals above, and what the handler does with the key: hands it
    on as it came, and says it nowhere. A handler that dropped it would refuse every approval
    over the threshold; one that supplied the server's own, or tidied the one it was sent,
    would make the tier ask nothing."""
    caplog.set_level(1)
    _keyed(trader, tier)
    proposal = _proposal()
    pid = _store(trader, proposal)
    result = await TraderServiceApi(trader).place_expressive_order(**_wire(pid, proposal, approver_key=key))
    if placed:
        assert result.is_success(), result.error
        assert _sent(trader) == [(100, 'BUY', 7.0, 'LMT')]
        # ... and it is the approved order in every respect, whatever key came with it: the approved
        # price and time in force, under the approved owner's name, claimed under the approved key
        order = trader.placed[0].order
        assert (float(order.lmtPrice), order.tif) == (10.5, 'GTC')
        assert order.orderRef == f'orb_audit|mmr:proposal:{pid}'
        assert result.client_intent_id == f'proposal:{pid}'
    else:
        assert not result.is_success() and _nothing_reached_the_broker(trader), _sent(trader)
        # refused by the tier - the order IS the approved one, and the match said so
        assert result.error == (
            'order notional $73.50 exceeds the approver threshold $50.00: a valid approver key is '
            'required and none/an incorrect one was supplied. No order placed.')
    for secret in {key, APPROVER_KEY} - {''}:           # neither the key sent nor the server's own
        assert _log_records_carrying(caplog, secret) == []
        assert secret not in str(result.error)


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


async def _as_the_block_answered(trader, request: Dict[str, Any]):
    """What the authorization block at bb94882 decided for ``request`` on this trader and its store.

    ``(allow_open, reason, where it swallowed an exception)`` - the block is
    transcribed in part 3 of this file. The contract is routed first, as the
    handler routed it before the block ran.
    """
    arguments = dict(request, contract=trader_service_api._routed(trader, request['contract']))
    arguments.pop('approver_key', None)         # the one argument the block never read
    return await _authorization_block_at_a46ee8a(
        trader, ProposalStore(trader.duckdb_path).get, now=NOW, **arguments)


_SIGNALLING_NAN_REQUESTS = [
    # (what is sent, the stored row, the arguments, the contract, the execution spec, did the block raise)
    ('a PENDING row, a signalling NaN conId', dict(status='PENDING'), {}, dict(conId=Decimal('sNaN')), {}, False),
    ('the other side, a signalling NaN conId', {}, dict(action='SELL'), dict(conId=Decimal('sNaN')), {}, False),
    ('another symbol, a signalling NaN conId', {}, {}, dict(symbol='AUDIX', conId=Decimal('sNaN')), {}, False),
    ('a PENDING row, a signalling NaN limit', dict(status='PENDING'), {}, {},
     dict(limit_price=Decimal('sNaN')), False),
    ('another security type, a signalling NaN flag', {}, {}, dict(secType='CFD'),
     dict(outside_rth=Decimal('sNaN')), False),
    # ... and with nothing else wrong: the block raised on these, and said "could not be verified"
    ('only a signalling NaN conId', {}, {}, dict(conId=Decimal('sNaN')), {}, True),
    ('only a signalling NaN limit', {}, {}, {}, dict(limit_price=Decimal('sNaN')), True),
    ('only a signalling NaN quantity', {}, dict(quantity=Decimal('sNaN')), {}, {}, True),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('label,row_over,request_over,contract_over,spec_over,the_block_raised',
                         _SIGNALLING_NAN_REQUESTS, ids=[case[0] for case in _SIGNALLING_NAN_REQUESTS])
async def test_a_signalling_nan_from_the_wire_is_refused_in_the_words_of_the_block(
        trader, label, row_over, request_over, contract_over, spec_over, the_block_raised):
    """``Decimal('sNaN')`` raises ArithmeticError when it is compared with a number.

    The first five were refused by the inline block WITHOUT raising - an
    earlier condition was already false and the chain never reached the
    comparison: "does not match". On the last three the request agrees in
    everything before the signalling NaN, the block raised there, and said
    "could not be verified: <what it raised>". The answer must be the
    block's, word for word, both ways. The first form of the extraction
    answered all eight "could not be verified"; the second, all eight "does
    not match".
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
    allowed, reason, swallowed = await _as_the_block_answered(trader, copy.deepcopy(delivered))
    assert not allowed and (swallowed == IN_THE_CONDITIONS) is the_block_raised, label

    result = await TraderServiceApi(trader).place_expressive_order(**delivered)
    assert result.error == f'Opening authorization refused: {reason}', label
    if the_block_raised:
        assert result.error.startswith(UNVERIFIED) and len(result.error) > len(UNVERIFIED), label
    else:
        assert result.error == MISMATCH, label
    assert _nothing_reached_the_broker(trader), label


@pytest.mark.asyncio
async def test_a_trade_log_row_sent_as_the_contract_opens_nothing_and_spends_nothing(trader):
    """``trader.objects.TradeLogSimple`` has a symbol, a security type, a conId, a currency and
    an exchange - and no listing exchange. It is not a contract, and the wire delivers it.

    The inline block read both venue fields, raised on the one that is not
    there, and refused: "could not be verified". The first form of the
    extraction let the one field the object has speak for the one it lacks:
    the request passed the match, the placement path failed on a missing
    attribute and filed the approval's intent REJECTED - terminal for that
    key - so the approved order itself could no longer be placed.
    """
    proposal = _proposal(metadata={'con_id': 100})              # names the venue NASDAQ
    pid = _store(trader, proposal)
    delivered = _over_the_wire(_wire(pid, proposal, contract=_trade_log_row()))
    assert type(delivered['contract']) is TradeLogSimple
    assert delivered['contract'].exchange == proposal.exchange == 'NASDAQ'
    assert not hasattr(delivered['contract'], 'primaryExchange')
    api = TraderServiceApi(trader)

    refused = await api.place_expressive_order(**delivered)
    assert refused.error == UNVERIFIED + "'TradeLogSimple' object has no attribute 'primaryExchange'"
    _, reason, swallowed = await _as_the_block_answered(trader, delivered)
    assert refused.error == f'Opening authorization refused: {reason}' and swallowed == IN_THE_CONDITIONS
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


# -- ... at the approved prices: the near misses of a number ----------------------------------
# The execution spec is compared whole, and its prices are numbers. A comparison
# that takes a price within a tolerance of the approved one for the approved one
# passed every test this file had: the only price ever changed was the limit,
# from 10.50 to 99.00. Through the real stack that comparison places a LIMIT at
# 11.00 - and at 10.51, and at 10.499999 - for an approved 10.50. Here every
# price an approved order can carry is moved by one ulp, one cent, one percent
# and a half, each way, and each of those is another order.

_PRICED_ORDERS: Dict[str, Dict[str, ExecutionSpec]] = {
    # the entry is a limit at 10.50 in each; a long's stop sits below it and its target above,
    # a short's the other way round
    'BUY': {
        'a bracket': ExecutionSpec(order_type='LIMIT', limit_price=10.5, exit_type='BRACKET',
                                   take_profit_price=12.0, stop_loss_price=9.0, tif='GTC'),
        'a stop loss': ExecutionSpec(order_type='LIMIT', limit_price=10.5, exit_type='STOP_LOSS',
                                     stop_loss_price=9.25, tif='GTC'),
        'a trailing stop by percent': ExecutionSpec(order_type='LIMIT', limit_price=10.5, exit_type='TRAILING_STOP',
                                                    trailing_stop_percent=2.0, tif='GTC'),
        'a trailing stop by amount': ExecutionSpec(order_type='LIMIT', limit_price=10.5, exit_type='TRAILING_STOP',
                                                   trailing_stop_amount=0.75, tif='GTC'),
    },
    'SELL': {
        'a bracket': ExecutionSpec(order_type='LIMIT', limit_price=10.5, exit_type='BRACKET',
                                   take_profit_price=9.0, stop_loss_price=12.0, tif='GTC'),
    },
}
# The entries of an execution spec that are numbers, written out (ExecutionSpec's Optional[float] fields).
_NUMERIC_ENTRIES = ('limit_price', 'take_profit_price', 'stop_loss_price', 'trailing_stop_percent',
                    'trailing_stop_amount')
_PRICE_NEAR_MISSES = [
    (action, order, entry, how)
    for action, orders in _PRICED_ORDERS.items() for order, spec in orders.items()
    for entry in _NUMERIC_ENTRIES if entry in spec.to_dict()
    for how in _moved(1.0)]


def _legs(trader) -> List[tuple]:
    """Every order sent, with the prices it carries: (side, type, limit, stop / trail amount, trail percent)."""
    def price(value):
        return None if value is None else float(value)
    return [(t.order.action, t.order.orderType, price(t.order.lmtPrice), price(t.order.auxPrice),
             price(t.order.trailingPercent)) for t in trader.placed]


def test_the_numeric_entries_are_every_number_an_execution_spec_holds():
    """Walked: a price added to ExecutionSpec must be moved here like the others."""
    numbers = {field.name for field in dataclasses.fields(ExecutionSpec) if field.type == Optional[float]}
    assert numbers == set(_NUMERIC_ENTRIES)
    carried = {entry for orders in _PRICED_ORDERS.values() for spec in orders.values() for entry in spec.to_dict()}
    assert set(_NUMERIC_ENTRIES) <= carried, 'an entry no priced order above carries is never moved'


def test_a_moved_price_is_another_price():
    """Guard the guard: eight moves, each way, none of them the price - for every approved price."""
    prices = {spec.to_dict()[entry] for orders in _PRICED_ORDERS.values() for spec in orders.values()
              for entry in _NUMERIC_ENTRIES if entry in spec.to_dict()} | {10.5}
    assert prices == {10.5, 12.0, 9.0, 9.25, 2.0, 0.75}
    for price in prices:
        moved = _moved(price)
        assert len(moved) == 8 == len(set(moved.values())) and price not in moved.values()
        assert all(math.isfinite(value) and value > 0 for value in moved.values())
        assert sum(value > price for value in moved.values()) == 4
        assert abs(moved['one ulp higher'] - price) < 1e-14 and abs(moved['one ulp lower'] - price) < 1e-14
        assert moved['one cent higher'] - price == pytest.approx(0.01) == price - moved['one cent lower']


@pytest.mark.asyncio
@pytest.mark.parametrize('action,order,expected', [
    ('BUY', 'a bracket', [('BUY', 'LMT', 10.5, None, None), ('SELL', 'LMT', 12.0, None, None),
                          ('SELL', 'STP', None, 9.0, None)]),
    ('BUY', 'a stop loss', [('BUY', 'LMT', 10.5, None, None), ('SELL', 'STP', None, 9.25, None)]),
    ('BUY', 'a trailing stop by percent', [('BUY', 'LMT', 10.5, None, None), ('SELL', 'TRAIL', None, None, 2.0)]),
    ('BUY', 'a trailing stop by amount', [('BUY', 'LMT', 10.5, None, None), ('SELL', 'TRAIL', None, 0.75, None)]),
    ('SELL', 'a bracket', [('SELL', 'LMT', 10.5, None, None), ('BUY', 'LMT', 9.0, None, None),
                           ('BUY', 'STP', None, 12.0, None)]),
])
async def test_the_exact_priced_order_is_placed_at_the_approved_prices(trader, action, order, expected):
    """The control for the refusals below: entry and legs go out, each at the price that was approved."""
    proposal = _proposal(action, execution=_PRICED_ORDERS[action][order])
    pid = _store(trader, proposal)
    result = await TraderServiceApi(trader).place_expressive_order(**_wire(pid, proposal))
    assert result.is_success(), result.error
    assert _legs(trader) == expected
    assert {float(t.order.totalQuantity) for t in trader.placed} == {7.0}


@pytest.mark.asyncio
@pytest.mark.parametrize('action,order,entry,how', _PRICE_NEAR_MISSES,
                         ids=[f'{action} {order}: {entry} {how}' for action, order, entry, how in _PRICE_NEAR_MISSES])
async def test_a_price_moved_a_little_or_a_lot_is_another_order(trader, action, order, entry, how):
    """Each number of the approved spec, moved each way by one ulp, one cent, one percent and a half.

    Refused as a mismatch - not by the geometry of the legs, which several of
    these would also break - and nothing reaches the broker; the approval is
    still there, and its own order is then placed at the approved prices.
    """
    approved = _PRICED_ORDERS[action][order]
    proposal = _proposal(action, execution=approved)
    pid = _store(trader, proposal)
    exact = _wire(pid, proposal)
    price = exact['execution_spec'][entry]
    moved = _moved(price)[how]
    assert moved != price
    api = TraderServiceApi(trader)

    refused = await api.place_expressive_order(
        **dict(exact, execution_spec={**exact['execution_spec'], entry: moved}))
    assert refused.error == MISMATCH, (entry, price, moved, _legs(trader))
    assert _nothing_reached_the_broker(trader), (entry, price, moved, _legs(trader))

    placed = await api.place_expressive_order(**exact)
    assert placed.is_success(), placed.error
    assert _legs(trader)[0] == (action, 'LMT', 10.5, None, None)
    assert price in {value for leg in _legs(trader) for value in leg[2:]}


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


# -- ... valued for the side the order is on -------------------------------------------------
# The budget is valued at the last trade, and where there is none at the side the
# order would trade at: the ask for a BUY, the bid for a SELL. Every budget case
# above has a last trade or no price at all, so the side never decided anything:
# the handler could ask for the valuation of the OTHER side and every test passed.
# The quote is 1.95 / 2.10; the budget is 28,000 CAD and admits 28,280.

def _has_not_traded(trader) -> None:
    """The option has a bid and an ask and has never traded: no last, no close."""
    nan = float('nan')
    quote = SimpleNamespace(contract=_option(), last=nan, close=nan, ask=2.10, bid=1.95)
    trader.client.get_snapshot.return_value = quote
    trader.client.ib.tickers = lambda: [quote]


async def _budget_request(trader, action: str, contracts: float, age: Optional[dt.timedelta] = None):
    proposal = dataclasses.replace(_budget_proposal(), action=action)
    pid = _store(trader, proposal, age=age)
    return await TraderServiceApi(trader).place_expressive_order(
        **_wire(pid, proposal, contract=_option(), quantity=contracts))


@pytest.mark.asyncio
@pytest.mark.parametrize('action,contracts,authorised', [
    ('BUY', 100.0, False),      # at the ask: 100 x 2.10 x 100 x 1.40 = 29,400 CAD. At the bid it would be 27,300.
    ('BUY', 95.0, True),        # at the ask: 27,930 CAD
    ('SELL', 102.0, True),      # at the bid: 102 x 1.95 x 100 x 1.40 = 27,846 CAD. At the ask it would be 29,988.
    ('SELL', 104.0, False),     # at the bid: 28,392 CAD
])
async def test_without_a_last_trade_the_budget_is_valued_on_the_side_the_order_trades_at(
        tmp_path, action, contracts, authorised):
    """A BUY pays the ask and a SELL receives the bid: valued on the other side, a BUY of 100
    contracts fits a budget it exceeds by five percent, and a SELL the budget covers is refused."""
    trader = _budget_trader(tmp_path)
    try:
        _has_not_traded(trader)
        result = await _budget_request(trader, action, contracts)
        if authorised:
            assert result.is_success(), result.error
            assert _sent(trader) == [(300, action, contracts, 'MKT')]
        else:
            assert result.error == MISMATCH
            assert _nothing_reached_the_broker(trader)
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('contracts,authorised', [
    (100.0, True),      # at the last trade (2.00): 28,000 CAD
    (102.0, False),     # at the last trade: 28,560 CAD - over. At the bid (1.95) it would be 27,846 and pass.
])
async def test_a_sell_is_budgeted_at_the_last_trade_too_not_at_the_bid(tmp_path, contracts, authorised):
    """The anchor is the last trade for both sides: it is the price the approver sized at."""
    trader = _budget_trader(tmp_path)
    try:
        result = await _budget_request(trader, 'SELL', contracts)
        if authorised:
            assert result.is_success(), result.error
            assert _sent(trader) == [(300, 'SELL', contracts, 'MKT')]
        else:
            assert result.error == MISMATCH
            assert _nothing_reached_the_broker(trader)
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('tier', sorted(_TIERS))
@pytest.mark.parametrize('key', sorted(_KEYS))
@pytest.mark.parametrize('action,contracts', [
    ('BUY', 102.0),         # 28,560 CAD at the last trade: over the budget and its one percent
    ('BUY', 10_000.0),      # a hundred times the budget
    ('SELL', 102.0),
])
async def test_a_key_does_not_buy_more_than_the_budget(tmp_path, action, contracts, key, tier):
    """The size of an amount-sized order is judged by its value at the server's price and by
    nothing else: a quantity over the approved budget is not the approved order for carrying
    an approver key - the server's own, or another - whether or not the tier asks for one.
    (Every order here is worth far more than 50 USD: with the tier on, a key IS asked for.)"""
    trader = _keyed(_budget_trader(tmp_path), _TIERS[tier])
    try:
        proposal = dataclasses.replace(_budget_proposal(), action=action)
        pid = _store(trader, proposal)
        result = await TraderServiceApi(trader).place_expressive_order(
            **_wire(pid, proposal, contract=_option(), quantity=contracts, approver_key=_KEYS[key]))
        assert result.error == MISMATCH, (action, contracts, key, tier, _sent(trader))
        assert _nothing_reached_the_broker(trader), (action, contracts, key, tier, _sent(trader))
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('key,placed', [(APPROVER_KEY, True), ('', False), (SOMEBODY_ELSES_KEY, False)],
                         ids=["the server's own key", 'no key', "a key that is not the server's"])
async def test_what_the_budget_buys_goes_out_over_the_tier_with_the_servers_key_only(tmp_path, key, placed):
    """The control: 100 contracts are the budget exactly, and worth 21,000 USD at the ask - over
    the tier of 50. The match authorises them; the tier then asks for the key."""
    trader = _keyed(_budget_trader(tmp_path), TIER_UNDER_THE_ORDER)
    try:
        proposal = _budget_proposal()
        pid = _store(trader, proposal)
        result = await TraderServiceApi(trader).place_expressive_order(
            **_wire(pid, proposal, contract=_option(), quantity=100.0, approver_key=key))
        if placed:
            assert result.is_success(), result.error
            assert _sent(trader) == [(300, 'BUY', 100.0, 'MKT')]
        else:
            assert _nothing_reached_the_broker(trader), _sent(trader)
            assert str(result.error).startswith('order notional $21,000.00 exceeds the approver threshold $50.00'), (
                result.error)
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('age,authorised', [
    (dt.timedelta(hours=1), True),
    (dt.timedelta(hours=24), True),                             # exactly its time to live
    (dt.timedelta(hours=24, microseconds=1), False),
    (dt.timedelta(days=35), False),
])
async def test_an_amount_proposal_goes_stale_like_any_other(tmp_path, age, authorised):
    """Sized by an amount or by a quantity, a proposal past its time to live may not open:
    its budget was approved against prices that are as old as it is."""
    trader = _budget_trader(tmp_path)
    trader.proposal_ttl = DAY
    try:
        with _clock(NOW):
            result = await _budget_request(trader, 'BUY', 100.0, age=age)
        if authorised:
            assert result.is_success(), result.error
            assert _sent(trader) == [(300, 'BUY', 100.0, 'MKT')]
        else:
            assert 'is older than proposal_ttl_hours (24h;' in str(result.error), result.error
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


@pytest.mark.asyncio
@pytest.mark.parametrize('ttl', [24, 24.0, '24h'])
@pytest.mark.parametrize('label', ['one share more', 'the other side', 'another strategy', 'the limit one cent higher'])
async def test_a_mismatch_opens_nothing_whether_or_not_the_age_can_be_judged(trader, ttl, label):
    """The age rule raises on a time to live that is not a timedelta (the BUG-59a setting).

    A request that is NOT the approved order never reaches it: refused as a
    mismatch, and nothing is sent. With the match collapsed to "a row
    exists", the age block is entered, raises, and - because allow_open was
    already assigned - BUY 8 goes out for an approved 7.
    """
    trader.proposal_ttl = ttl
    pid, request = _perturbed(trader, [label])
    result = await TraderServiceApi(trader).place_expressive_order(**request)
    assert result.error == MISMATCH, (label, ttl, _sent(trader))
    assert _nothing_reached_the_broker(trader), (label, ttl, _sent(trader))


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
@pytest.mark.parametrize('tier', sorted(_TIERS))
@pytest.mark.parametrize('key', sorted(_KEYS))
@pytest.mark.parametrize('proposal_id', [None, 424242], ids=['no proposal id', 'a proposal that does not exist'])
async def test_a_key_does_not_let_the_opening_half_of_a_flip_ride_on_its_reduction(tmp_path, proposal_id, key, tier):
    """Long 100, SELL 250, a key and no approved proposal.

    This is the one request that is FORWARDED although its opening was
    refused: the reduction is a close, and goes on with ``allow_open=False``.
    What is forwarded beside it must still say that nothing may open - with
    ``allow_open=allow_open or bool(approver_key)`` in the forward, the 150
    shares of a new short went out behind the 100 that closed the long.
    """
    trader = _keyed(_approval_trader(tmp_path, held=100), _TIERS[tier])
    try:
        result = await TraderServiceApi(trader).place_expressive_order(
            _stock(), 'SELL', 250.0, {'order_type': 'MARKET'}, approver_key=_KEYS[key], proposal_id=proposal_id)
        assert not result.is_success() and str(result.error).startswith('PARTIAL'), result.error
        assert _sent(trader) == [(100, 'SELL', 100.0, 'MKT')]
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('key', ['', APPROVER_KEY, SOMEBODY_ELSES_KEY, None],
                         ids=['no key', "the server's own key", "a key that is not the server's", 'None'])
async def test_an_exit_is_placed_whatever_key_it_carries(tmp_path, key):
    """SELL 60 of 100 held is worth 600 USD, over a tier of 50: an OPENING of that size would
    need the server's key. A close needs no proposal and no key, and is not held for a wrong one."""
    trader = _keyed(_approval_trader(tmp_path, held=100), TIER_UNDER_THE_ORDER)
    try:
        result = await TraderServiceApi(trader).place_expressive_order(
            _stock(), 'SELL', 60.0, {'order_type': 'MARKET'}, approver_key=key)
        assert result.is_success(), result.error
        assert _sent(trader) == [(100, 'SELL', 60.0, 'MKT')]
    finally:
        _close(trader)


# -- ... and on the other door, which no approval opens at all --------------------------------
# `place_order_simple` is the second endpoint that may open exposure, and it takes the approver
# key as well, for the same tier. With approvals required a direct order that opens is refused
# outright - there is no proposal it could be the order of - and no test sent one WITH a key:
# "a direct order that carries a key is not held behind a proposal" passed the nineteen test
# files that drive that path (1,569 tests).

_DIRECT_ORDERS = {
    '7 shares at a limit of 10.50': dict(equity_amount=None, quantity=7.0, limit_price=10.5),
    '7 shares at the market': dict(equity_amount=None, quantity=7.0, limit_price=None, market_order=True),
    # Sized by an AMOUNT - what `mmr buy SYMBOL --amount N` sends: an amount and no quantity. The gate
    # cannot ask what such an order opens before it has sized it, so it goes through a branch of its
    # own (a quote, the FX rate, the order builder), and no keyed test entered that branch: "a direct
    # order that carries a key and is sized by an amount is not held behind a proposal" passed the ten
    # files of this package and ten more that drive this door, and placed BUY 328 / SELL 331 on a flat
    # account (3,300 USD at an ask of 10.05, at a bid of 9.95).
    '3,300 USD at the market': dict(equity_amount=3_300.0, quantity=None, limit_price=None, market_order=True),
    '3,300 USD at a limit of 10.50': dict(equity_amount=3_300.0, quantity=None, limit_price=10.5),
    # ... and both at once: the quantity is what the gate judges, and what would be placed
    '7 shares at a limit of 10.50, an amount beside them': dict(equity_amount=3_300.0, quantity=7.0, limit_price=10.5),
}
# What each of them is placed as when nothing holds it back: (shares of a BUY, shares of a SELL, order type).
_DIRECT_ORDERS_AS_PLACED = {
    '7 shares at a limit of 10.50': (7.0, 7.0, 'LMT'),
    '7 shares at the market': (7.0, 7.0, 'MKT'),
    '3,300 USD at the market': (328.0, 331.0, 'MKT'),
    '3,300 USD at a limit of 10.50': (328.0, 331.0, 'LMT'),
    '7 shares at a limit of 10.50, an amount beside them': (7.0, 7.0, 'LMT'),
}
_DIRECT_REFUSAL = 'Direct order rejected: require_proposal_approval is true. '


@pytest.mark.asyncio
@pytest.mark.parametrize('tier', sorted(_TIERS))
@pytest.mark.parametrize('key', ['', *sorted(_KEYS.values())], ids=['no key', *sorted(_KEYS)])
@pytest.mark.parametrize('order', sorted(_DIRECT_ORDERS))
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
async def test_a_key_does_not_let_a_direct_order_open_where_approvals_are_required(tmp_path, action, order, key, tier):
    """Flat, approvals required: a direct BUY opens a long and a direct SELL a short. Refused at
    the RPC whatever key it carries, and nothing reaches the broker."""
    trader = _keyed(_approval_trader(tmp_path), _TIERS[tier])
    try:
        result = await TraderServiceApi(trader).place_order_simple(
            _audit(), action, approver_key=key, **_DIRECT_ORDERS[order])
        assert not result.is_success(), (action, order, key, tier, _sent(trader))
        assert _nothing_reached_the_broker(trader), (action, order, key, tier, _sent(trader))
        assert str(result.error).startswith(_DIRECT_REFUSAL), result.error
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('tier', sorted(_TIERS))
@pytest.mark.parametrize('key', ['', *sorted(_KEYS.values())], ids=['no key', *sorted(_KEYS)])
async def test_a_key_does_not_let_the_opening_half_of_a_direct_flip_ride_on_its_reduction(tmp_path, key, tier):
    """Long 100, a direct SELL of 250 at the market: the 100 that close the long go out, the 150
    that would open a short do not - with a key as without one."""
    trader = _keyed(_approval_trader(tmp_path, held=100), _TIERS[tier])
    try:
        result = await TraderServiceApi(trader).place_order_simple(
            _stock(), 'SELL', None, 250.0, None, market_order=True, approver_key=key)
        assert _sent(trader) == [(100, 'SELL', 100.0, 'MKT')], (key, tier, result.error)
        assert str(result.error).startswith('PARTIAL: reduction SUBMITTED; opening REJECTED'), result.error
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('key', ['', APPROVER_KEY], ids=['no key', "the server's own key"])
async def test_a_direct_exit_is_placed_where_approvals_are_required_with_a_key_or_without(tmp_path, key):
    """The control for the two tests above: the same door, the same harness, a close."""
    trader = _keyed(_approval_trader(tmp_path, held=100), TIER_UNDER_THE_ORDER)
    try:
        result = await TraderServiceApi(trader).place_order_simple(
            _stock(), 'SELL', None, 60.0, None, market_order=True, approver_key=key)
        assert result.is_success(), result.error
        assert _sent(trader) == [(100, 'SELL', 60.0, 'MKT')]
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('key', ['', APPROVER_KEY], ids=['no key', "the server's own key"])
@pytest.mark.parametrize('order', sorted(_DIRECT_ORDERS))
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
async def test_without_the_requirement_each_direct_order_is_placed_for_what_it_asks(tmp_path, action, order, key):
    """The control for every refusal of a direct order, above and below: the same door, the same
    harness, the same request - and approvals not required. Each shape reaches the broker, and an
    amount is sized at the side the order trades at: a BUY at the ask, a SELL at the bid."""
    trader = _keyed(_approval_trader(tmp_path), TIER_OFF)
    trader.require_proposal_approval = False
    bought, sold, order_type = _DIRECT_ORDERS_AS_PLACED[order]
    try:
        result = await TraderServiceApi(trader).place_order_simple(
            _audit(), action, approver_key=key, **_DIRECT_ORDERS[order])
        assert result.is_success(), result.error
        assert _sent(trader) == [(100, action, bought if action == 'BUY' else sold, order_type)]
    finally:
        _close(trader)


# A position-crossing order sized by an amount. The gate sizes it before it asks what opens - at the
# account's own FX rate, which on the second book is not one: 3,300 CAD at 1.40 is 2,357.14 USD.
#   label -> (the book, the side, the order, what closes the position, the shares that would open)
_DIRECT_FLIPS_BY_AMOUNT = {
    'long 100, SELL 3,300 USD at the market': (
        dict(held=100), 'SELL',
        dict(equity_amount=3_300.0, quantity=None, limit_price=None, market_order=True),
        (100, 'SELL', 100.0, 'MKT'), 231.0),                # 331 shares at the bid of 9.95
    'short 100 on a CAD account, BUY 3,300 CAD at a limit of 10.50': (
        dict(held=-100, base='CAD', rates={'USD': 1.40}), 'BUY',
        dict(equity_amount=3_300.0, quantity=None, limit_price=10.5),
        (100, 'BUY', 100.0, 'LMT'), 134.0),                 # 234 shares at the ask of 10.05
}


@pytest.mark.asyncio
@pytest.mark.parametrize('tier', sorted(_TIERS))
@pytest.mark.parametrize('key', ['', *sorted(_KEYS.values())], ids=['no key', *sorted(_KEYS)])
@pytest.mark.parametrize('flip', sorted(_DIRECT_FLIPS_BY_AMOUNT))
async def test_a_key_does_not_let_the_opening_half_of_a_direct_flip_sized_by_an_amount_ride_on_its_reduction(
        tmp_path, flip, key, tier):
    """The direct flip above, sized by an amount: the 100 shares that close the position go out
    and the rest - which the answer names, to the share - does not, with a key as without one."""
    book, action, order, closing, opening = _DIRECT_FLIPS_BY_AMOUNT[flip]
    trader = _keyed(_approval_trader(tmp_path, **book), _TIERS[tier])
    try:
        result = await TraderServiceApi(trader).place_order_simple(_stock(), action, approver_key=key, **order)
        assert _sent(trader) == [closing], (flip, key, tier, result.error)
        assert str(result.error).startswith('PARTIAL: reduction SUBMITTED; opening REJECTED'), result.error
        assert result.execution_outcome['opening'] == dict(
            status='REJECTED', quantity=opening, error='opening exposure requires an approved proposal')
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('key', ['', APPROVER_KEY], ids=['no key', "the server's own key"])
@pytest.mark.parametrize('book,action,order,placed', [
    (dict(held=100), 'SELL', dict(equity_amount=500.0, quantity=None, limit_price=None, market_order=True),
     (100, 'SELL', 50.0, 'MKT')),                           # 500 USD at the bid of 9.95
    (dict(held=-100, base='CAD', rates={'USD': 1.40}), 'BUY',
     dict(equity_amount=500.0, quantity=None, limit_price=10.5),
     (100, 'BUY', 35.0, 'LMT')),                            # 500 CAD is 357.14 USD: 35 shares at the ask of 10.05
], ids=['long 100, SELL 500 USD at the market', 'short 100 on a CAD account, BUY 500 CAD at a limit of 10.50'])
async def test_a_direct_exit_sized_by_an_amount_is_placed_where_approvals_are_required_with_a_key_or_without(
        tmp_path, book, action, order, placed, key):
    """The control for the amount-sized refusals: sized by the same branch of the gate, a close
    goes out - and for the shares the amount buys at the account's own rate."""
    trader = _keyed(_approval_trader(tmp_path, **book), TIER_UNDER_THE_ORDER)
    try:
        result = await TraderServiceApi(trader).place_order_simple(_stock(), action, approver_key=key, **order)
        assert result.is_success(), result.error
        assert _sent(trader) == [placed]
    finally:
        _close(trader)


# -- ... as the SDK sends it, and with whatever else the call can carry -------------------------
# The requests above carry what each test is about and leave every other argument of the call at
# its default. No direct order from `mmr buy` / `mmr sell` looks like that: MMR.buy / MMR.sell
# (trader/sdk.py) name eleven arguments, and one of them is an intent id that is never empty. So a
# gate that held back every keyed direct order EXCEPT one that names its intent - which is every
# keyed direct order the CLI can send - would have passed the tests above as well.

_DIRECT_INTENT = 'direct:0f3a9c51d2e84b7f9a6c3e1d5b7f2a48'       # as MMR.buy makes one: f'direct:{uuid.uuid4().hex}'


def _as_the_sdk_sends(action: str, order: Dict[str, Any], key: str, **over) -> Dict[str, Any]:
    """A direct order with every argument ``MMR.buy`` / ``MMR.sell`` send, under the names they send them."""
    request = dict(contract=_audit(), action=action, equity_amount=order['equity_amount'], quantity=order['quantity'],
                   limit_price=order['limit_price'], market_order=order.get('market_order', False),
                   stop_loss_percentage=0.0, debug=False, approver_key=key, client_intent_id=_DIRECT_INTENT,
                   allow_overnight=False)
    request.update(over)
    return request


def test_a_direct_order_as_the_sdk_sends_it_is_what_the_sdk_sends():
    """Guard the fixture, against the source of the one call through which ``MMR.buy`` and
    ``MMR.sell`` reach this door: the same arguments, all by name, and an intent id that is the
    caller's own or a fresh ``direct:<hex>`` - never empty."""
    sdk = ast.parse((Path(trader_service_api.__file__).resolve().parents[1] / 'sdk.py').read_text())
    keyed = [(function, call) for function in ast.walk(sdk) if isinstance(function, ast.FunctionDef)
             for call in ast.walk(function)
             if isinstance(call, ast.Call) and isinstance(call.func, ast.Attribute)
             and call.func.attr == 'place_order_simple'
             and any(keyword.arg == 'approver_key' for keyword in call.keywords)]
    (function, call), = keyed
    assert call.args == []
    sent = _as_the_sdk_sends('BUY', _DIRECT_ORDERS['7 shares at the market'], APPROVER_KEY)
    assert {keyword.arg for keyword in call.keywords} == set(sent)
    intent, = [keyword.value for keyword in call.keywords if keyword.arg == 'client_intent_id']
    bound = [ast.unparse(node.value) for node in ast.walk(function)
             if isinstance(node, ast.Assign) and [ast.unparse(target) for target in node.targets] == [ast.unparse(intent)]]
    assert bound == ["client_intent_id or f'direct:{uuid.uuid4().hex}'"]
    assert _DIRECT_INTENT.startswith('direct:') and len(_DIRECT_INTENT) == len('direct:') + 32


@pytest.mark.asyncio
@pytest.mark.parametrize('key', sorted(_KEYS))
@pytest.mark.parametrize('order', sorted(_DIRECT_ORDERS))
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
async def test_a_keyed_direct_order_as_the_sdk_sends_it_opens_nothing_where_approvals_are_required(
        tmp_path, action, order, key):
    """Flat, approvals required, the tier off as shipped - so that nothing but this gate stands
    between the order and the broker: refused, in the words of this gate, and nothing is sent."""
    trader = _keyed(_approval_trader(tmp_path), TIER_OFF)
    try:
        result = await TraderServiceApi(trader).place_order_simple(
            **_as_the_sdk_sends(action, _DIRECT_ORDERS[order], _KEYS[key]))
        assert not result.is_success(), (action, order, key, _sent(trader))
        assert _nothing_reached_the_broker(trader), (action, order, key, _sent(trader))
        assert str(result.error).startswith(_DIRECT_REFUSAL), result.error
    finally:
        _close(trader)


# What else the call can carry: the arguments MMR.buy / MMR.sell set to something, set to something
# else, and the two they do not send at all. None of them is a reason to open.
_ALSO_CARRIED = {
    'the overnight session asked for': dict(allow_overnight=True),
    'debug': dict(debug=True),
    'no intent id': dict(client_intent_id=''),
    'the deprecated skip_risk_gate flag': dict(skip_risk_gate=True),
    "a strategy's name": dict(algo_name='orb_audit'),
    'all of them': dict(allow_overnight=True, debug=True, client_intent_id='', skip_risk_gate=True,
                        algo_name='orb_audit'),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('carried', sorted(_ALSO_CARRIED))
@pytest.mark.parametrize('order', ['7 shares at a limit of 10.50', '3,300 USD at the market'])
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
async def test_nothing_else_a_keyed_direct_order_carries_lets_it_open(tmp_path, action, order, carried):
    """One row per argument, with the server's own key: refused by this gate, and nothing is sent."""
    trader = _keyed(_approval_trader(tmp_path), TIER_OFF)
    try:
        result = await TraderServiceApi(trader).place_order_simple(
            **_as_the_sdk_sends(action, _DIRECT_ORDERS[order], APPROVER_KEY, **_ALSO_CARRIED[carried]))
        assert not result.is_success(), (action, order, carried, _sent(trader))
        assert _nothing_reached_the_broker(trader), (action, order, carried, _sent(trader))
        assert str(result.error).startswith(_DIRECT_REFUSAL), result.error
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('key', ['', *sorted(_KEYS.values())], ids=['no key', *sorted(_KEYS)])
@pytest.mark.parametrize('order,asked_about', [('7 shares at the market', 7.0), ('3,300 USD at the market', 328.0)])
async def test_a_direct_order_is_refused_when_what_it_would_open_cannot_be_told(tmp_path, order, asked_about, key):
    """The gate asks the splitter how much of the order opens. When the splitter cannot say - the
    position could not be read at that moment - the order is taken for an opening and refused. It
    is not waved on to the placement path, where the same question is asked again and may by then
    be answered: here it would be, and a flat account would be 7 (or 328) shares long."""
    trader = _keyed(_approval_trader(tmp_path), TIER_OFF)
    split, asked = trader.split_for_order, []

    def unreadable_the_first_time(contract, action, quantity):
        asked.append((action, quantity))
        if len(asked) == 1:
            raise ConnectionError('positions are not available')
        return split(contract, action, quantity)

    trader.split_for_order = unreadable_the_first_time
    try:
        result = await TraderServiceApi(trader).place_order_simple(
            _audit(), 'BUY', approver_key=key, **_DIRECT_ORDERS[order])
        assert asked == [('BUY', asked_about)], 'the gate asks once, about the sized order - and nothing asks again'
        assert not result.is_success() and _nothing_reached_the_broker(trader), (order, key, _sent(trader))
        assert str(result.error).startswith(_DIRECT_REFUSAL), result.error
    finally:
        _close(trader)


# -- ... whatever the order is FOR ---------------------------------------------------------------
# Every direct order above is for one instrument: the stock the harness can hold. The gate asks one
# question of any contract - how much of this opens - and a keyed order for anything else was sent
# by no test: an option (the SDK's `options buy` reaches this door), a currency pair, another stock.

_OTHER_INSTRUMENTS: Dict[str, Callable[[], Contract]] = {
    'another stock': lambda: Contract(secType='STK', symbol='AMD', exchange='SMART', currency='USD', conId=4391,
                                      primaryExchange='NASDAQ'),
    'an option on the stock': lambda: Option('AUDIT', '20270115', 12.0, 'C', 'SMART', multiplier='100',
                                             currency='USD', conId=777),
    'a currency pair': lambda: Forex('EURUSD', conId=12087792),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('key', ['', *sorted(_KEYS.values())], ids=['no key', *sorted(_KEYS)])
@pytest.mark.parametrize('order', ['7 shares at a limit of 10.50', '3,300 USD at the market'])
@pytest.mark.parametrize('instrument', sorted(_OTHER_INSTRUMENTS))
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
async def test_a_key_does_not_let_a_direct_order_for_another_instrument_open(tmp_path, action, instrument, order, key):
    """The account is long 100 of the stock and flat in everything else: a direct order for
    another instrument opens, on either side. Refused by this gate, with a key as without."""
    trader = _keyed(_approval_trader(tmp_path, held=100), TIER_OFF)
    try:
        result = await TraderServiceApi(trader).place_order_simple(
            _OTHER_INSTRUMENTS[instrument](), action, approver_key=key, **_DIRECT_ORDERS[order])
        assert not result.is_success(), (action, instrument, order, key, _sent(trader))
        assert _nothing_reached_the_broker(trader), (action, instrument, order, key, _sent(trader))
        assert str(result.error).startswith(_DIRECT_REFUSAL), result.error
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('instrument', sorted(_OTHER_INSTRUMENTS))
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
async def test_without_the_requirement_a_direct_order_for_another_instrument_is_placed(tmp_path, action, instrument):
    """The control: the same harness places such an order when nothing holds it back."""
    trader = _keyed(_approval_trader(tmp_path, held=100), TIER_OFF)
    trader.require_proposal_approval = False
    contract = _OTHER_INSTRUMENTS[instrument]()
    try:
        result = await TraderServiceApi(trader).place_order_simple(
            contract, action, approver_key=APPROVER_KEY, **_DIRECT_ORDERS['7 shares at a limit of 10.50'])
        assert result.is_success(), result.error
        assert _sent(trader) == [(contract.conId, action, 7.0, 'LMT')]
    finally:
        _close(trader)


# -- ... and for ALL of it at once --------------------------------------------------------------
# Any book, any instrument, any direct order, any key, any of the other arguments. What reaches the
# broker is what closes the position and nothing else. For a well-formed order that is said exactly
# - the shares that close, or nothing - so that the property is satisfied neither by a door that
# opens nor by one that sends nothing; for anything else a peer can send, that whatever is sent
# reduces.

# The shares an amount buys on each account, at the side the order trades at (ask 10.05, bid 9.95):
#   (amount, the account's base currency, the side) -> shares.   3,300 CAD at 1.40 is 2,357.14 USD.
_SHARES_AN_AMOUNT_BUYS = {
    (500.0, 'USD', 'BUY'): 49.0, (500.0, 'USD', 'SELL'): 50.0,
    (3_300.0, 'USD', 'BUY'): 328.0, (3_300.0, 'USD', 'SELL'): 331.0,
    (500.0, 'CAD', 'BUY'): 35.0, (500.0, 'CAD', 'SELL'): 35.0,
    (3_300.0, 'CAD', 'BUY'): 234.0, (3_300.0, 'CAD', 'SELL'): 236.0,
}
_BOOKS = {'USD': dict(), 'CAD': dict(base='CAD', rates={'USD': 1.40})}

# Everything a direct order carries besides its side, its size and its price. Four requests in five
# carry a key: a request without one is what every other test of this door already sends.
_WHATEVER_ELSE = st.fixed_dictionaries(
    dict(approver_key=st.sampled_from([APPROVER_KEY, APPROVER_KEY, SOMEBODY_ELSES_KEY, SOMEBODY_ELSES_KEY, ''])),
    optional=dict(client_intent_id=st.sampled_from(['', _DIRECT_INTENT]),
                  allow_overnight=st.booleans(), debug=st.booleans(), skip_risk_gate=st.booleans(),
                  algo_name=st.sampled_from(['global', 'orb_audit'])))


@st.composite
def _a_well_formed_direct_order(draw, held: float, base: str, closing: bool):
    """A direct order as the CLI can send one: (arguments, what must reach the broker).

    ``closing``: on the side that reduces ``held`` - a close, or a flip when it asks for more than
    is held. Otherwise on the side that adds (on a flat book: either side), which opens."""
    reducing = 'SELL' if held > 0 else 'BUY'
    if closing:
        side = reducing
    else:
        side = draw(st.sampled_from(['BUY', 'SELL'])) if held == 0 else ('BUY' if reducing == 'SELL' else 'SELL')
    if draw(st.booleans()):
        amount = draw(st.sampled_from([500.0, 3_300.0]))
        sizing, shares = dict(equity_amount=amount, quantity=None), _SHARES_AN_AMOUNT_BUYS[amount, base, side]
    else:
        shares = draw(st.sampled_from([1.0, 36.0, 37.0, 38.0, 99.0, 100.0, 101.0, 250.0]))
        sizing = dict(equity_amount=draw(st.sampled_from([None, None, 3_300.0])), quantity=shares)
    at_the_market = draw(st.booleans())
    price = dict(limit_price=None, market_order=True) if at_the_market else dict(limit_price=10.5)
    arguments = dict(action=side, **sizing, **price, **draw(_WHATEVER_ELSE))
    return arguments, [(100, side, min(shares, abs(held)), 'MKT' if at_the_market else 'LMT')] if closing else []


_ANY_QUANTITY = [1.0, 7.0, 37.0, 100.0, 101.0, 250.0, -5.0, float('nan'), float('inf')]
_ANY_AMOUNT = [500.0, 3_300.0, 12_345.67, 5.0, 0.0, -100.0, float('nan')]
# How a direct order says its size: a quantity, an amount, both, neither. ONE shape is left out,
# because it breaks the claim today: a quantity of ZERO beside an amount passes the gate unsized
# and is then sized from the amount (BUG-02; pinned by name, as strict xfails, in
# tests/invariants/test_direct_gate_moving_position.py). The first run of this property found it.
_ANY_SIZING = st.one_of(
    st.fixed_dictionaries(dict(equity_amount=st.none(), quantity=st.sampled_from(_ANY_QUANTITY + [0.0]))),
    st.fixed_dictionaries(dict(equity_amount=st.sampled_from(_ANY_AMOUNT), quantity=st.none())),
    st.fixed_dictionaries(dict(equity_amount=st.sampled_from(_ANY_AMOUNT), quantity=st.sampled_from(_ANY_QUANTITY))),
    st.just(dict(equity_amount=None, quantity=None)))
_ANY_DIRECT_ORDER = st.tuples(
    _ANY_SIZING,
    st.fixed_dictionaries(dict(
        action=st.sampled_from(['BUY', 'SELL', 'BUY', 'SELL', 'buy', ' sell ', 'SHORT', '']),
        limit_price=st.sampled_from([None, 10.5, 10.5, 9.0, 0.0, -1.0]),
        market_order=st.booleans(),
        stop_loss_percentage=st.sampled_from([0.0, 0.0, 0.0, 0.05, 1.5, -0.1]))),
    _WHATEVER_ELSE,
).map(lambda parts: {**parts[0], **parts[1], **parts[2]})


@st.composite
def _books_and_direct_orders(draw):
    """(position in the stock, base currency, tier, the instrument, arguments, exactly what must be sent -
    or None where only "it reduces" is claimed).

    The kind of order is drawn first, so that each is a fixed share of the examples: two in six
    close or flip a held position, two in six open in the stock (on a flat book, or on the side
    that adds), one in six is for another instrument - where the account holds nothing, so that
    every order opens - and one in six is anything a peer can send."""
    kind = draw(st.sampled_from(['closes', 'closes', 'opens', 'opens', 'another instrument', 'anything']))
    base = draw(st.sampled_from(sorted(_BOOKS)))
    tier = draw(_ANY_TIER)
    if kind == 'closes':
        held = draw(st.sampled_from([100.0, -100.0, 37.0, -37.0]))
    else:
        held = draw(st.sampled_from([0.0, 0.0, 100.0, -100.0, 37.0, -37.0]))
    if kind == 'anything':
        instrument = draw(st.sampled_from(['the stock', 'the stock', *sorted(_OTHER_INSTRUMENTS)]))
        return held, base, tier, instrument, draw(_ANY_DIRECT_ORDER), None
    if kind == 'another instrument':
        arguments, _ = draw(_a_well_formed_direct_order(held, base, closing=draw(st.booleans()) and held != 0))
        return held, base, tier, draw(st.sampled_from(sorted(_OTHER_INSTRUMENTS))), arguments, []
    arguments, expected = draw(_a_well_formed_direct_order(held, base, closing=kind == 'closes'))
    return held, base, tier, 'the stock', arguments, expected


@given(case=_books_and_direct_orders())
@settings(max_examples=120, deadline=None,
          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
def test_where_approvals_are_required_a_direct_order_places_what_closes_and_nothing_else_whatever_it_carries(case):
    """For ALL books (flat, long, short in the stock; a USD account and a CAD one), ALL direct
    orders - for the stock, another stock, an option, a currency pair - and ALL of what a direct
    order can carry - a key, an intent id, the overnight flag, a strategy's name - with the
    notional tier off, under the order or over it.

    Two kinds of order. A well-formed one, on either side, sized by a quantity or by an amount:
    what reaches the broker is EXACTLY the shares that close the position - all of a close, the
    closing part of a flip, nothing of an order on a flat account, on the side that adds or for
    an instrument the account does not hold. And anything a peer can send: whatever is sent is
    for the instrument held, on the reducing side, and no more than is held.

    The position stands still here and no request carries a zero quantity beside an amount: those
    two are ``tests/invariants/test_direct_gate_moving_position.py`` (BUG-03, BUG-02), which
    sends no key. This is the same door for everything that file holds fixed.
    """
    held_in_the_stock, base, tier, instrument, arguments, expected = case
    contract = _audit() if instrument == 'the stock' else _OTHER_INSTRUMENTS[instrument]()
    held = held_in_the_stock if instrument == 'the stock' else 0.0      # in the instrument the order is for
    with tempfile.TemporaryDirectory(prefix='wp04-direct-') as directory:
        trader = _keyed(_approval_trader(directory, held=held_in_the_stock, **_BOOKS[base]), tier)
        try:
            async def run():
                try:
                    await TraderServiceApi(trader).place_order_simple(contract, **arguments)
                except Exception:
                    pass            # a refusal by exception is still a refusal; what was SENT is the property

            asyncio.run(run())
            sent = _sent(trader)
            event('a well-formed order' if expected is not None else 'anything a peer can send')
            event('sent an order' if sent else 'sent nothing')
            event('carries a key' if arguments['approver_key'] else 'carries no key')
            event(f'for {instrument}')
            if expected is not None and instrument == 'the stock':
                event(f'well-formed: {"closes" if expected else "opens"}, sized by '
                      f'{"a quantity" if arguments["quantity"] is not None else "an amount"}, {base} account')
            if held == 0:
                assert sent == [], (instrument, arguments, sent)
            reducing = 'SELL' if held > 0 else 'BUY'
            assert all(conid == 100 and side == reducing for conid, side, _, _ in sent), (held, arguments, sent)
            assert all(math.isfinite(shares) and shares > 0 for _, _, shares, _ in sent), (held, arguments, sent)
            assert sum(shares for _, _, shares, _ in sent) <= abs(held), (held, arguments, sent)
            if expected is not None:
                assert sent == expected, (held, base, tier, instrument, arguments, sent)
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

# 60 examples for each family of approver keys (see _KEY_FAMILIES): the family in which no request
# carries a key is the two properties as they ran before a key was ever sent, with half as many
# examples again. Two test items each instead of one of 120, so that none runs long on a busy machine.
_HARNESS = settings(max_examples=60, deadline=None,
                    suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])

_REQUEST_SIDE = sorted(label for label, item in PERTURBATIONS.items()
                       if item.status is None and not item.proposal and not item.drop_metadata
                       and item.age is None)


# What a request carries where the approver key goes: nothing at all (the argument left out),
# the empty text sdk.approve sends for a keyless approval, the server's key, somebody else's.
_NO_KEY_ARGUMENT: Any = object()
_ANY_KEY = st.sampled_from([_NO_KEY_ARGUMENT, '', APPROVER_KEY, APPROVER_KEY, SOMEBODY_ELSES_KEY])
_ANY_TIER = st.sampled_from([TIER_OFF, TIER_UNDER_THE_ORDER, TIER_OVER_THE_ORDER])
_KEY_FAMILIES = {
    'no request carries a key': st.just(_NO_KEY_ARGUMENT),
    'each request carries any key or none': _ANY_KEY,
}


def _carrying(request: Dict[str, Any], key: Any) -> Dict[str, Any]:
    return dict(request) if key is _NO_KEY_ARGUMENT else dict(request, approver_key=key)


def _differing(pid, proposal: TradeProposal, labels, key: Any = _NO_KEY_ARGUMENT) -> Dict[str, Any]:
    """The approved request with the request-side differences ``labels`` (none of them: the
    approved order itself), carrying ``key``."""
    request = _carrying(_wire(pid, proposal), key)
    chosen = [PERTURBATIONS[label] for label in sorted(labels)]
    contract_fields: Dict[str, Any] = {}
    spec = dict(request['execution_spec'])
    for item in chosen:
        contract_fields.update(item.contract)
        spec.update(item.spec)
        for entry in item.drop_spec:
            spec.pop(entry, None)
        request.update(item.request)
        if item.flip_side:
            request['action'] = 'SELL' if proposal.action == 'BUY' else 'BUY'
    _respell(request, chosen)
    request['contract'] = _audit(**contract_fields)
    request['execution_spec'] = spec
    return request


@pytest.mark.parametrize('keys', list(_KEY_FAMILIES))
@given(data=st.data(), labels=st.sets(st.sampled_from(sorted(PERTURBATIONS)), min_size=1, max_size=6),
       action=st.sampled_from(['BUY', 'SELL']), tier=_ANY_TIER)
@_HARNESS
def test_any_set_of_perturbations_opens_nothing(keys, data, labels, action, tier):
    """For ALL non-empty sets of differences from the approved order: nothing reaches the broker
    - whatever approver key the request carries, and whether or not the notional tier asks for one."""
    key = data.draw(_KEY_FAMILIES[keys], label='the approver key')
    with tempfile.TemporaryDirectory(prefix='wp04-match-') as directory:
        trader = _keyed(_approval_trader(directory, rates={'AUD': 0.65}), tier)
        trader.proposal_ttl = DAY
        try:
            pid, request = _perturbed(trader, sorted(labels), action)
            with _clock(NOW):
                result = asyncio.run(TraderServiceApi(trader).place_expressive_order(**_carrying(request, key)))
            assert not result.is_success(), (sorted(labels), key, tier, _sent(trader))
            assert _nothing_reached_the_broker(trader), (sorted(labels), key, tier, _sent(trader))
            event('the request carries ' + ('no key' if key in (_NO_KEY_ARGUMENT, '') else
                                          "the server's key" if key == APPROVER_KEY else 'another key'))
        finally:
            _close(trader)


@pytest.mark.parametrize('keys', list(_KEY_FAMILIES))
@given(data=st.data(), action=st.sampled_from(['BUY', 'SELL']))
@_HARNESS
def test_under_one_approval_any_sequence_of_requests_places_at_most_the_exact_order(keys, data, action):
    """For ALL sequences of submissions under ONE approved proposal, each of them the
    approved order or the approved order with any of the request-side differences above,
    and each carrying an approver key of the family the test runs for: none at all (the
    property as it ran before a key was ever sent), or any - no key, the server's key or
    somebody else's, drawn for each submission on its own.

    The broker is sent the approved order if and only if some submission is
    exactly it - and then once, however often it is repeated and whatever is
    tried around it. (One thing is NOT in these sequences and breaks the
    claim: the proposal id spelled another way. See
    ``test_an_approval_is_spent_once_however_its_id_is_spelled``, a strict
    xfail.)

    The server has a key and the notional tier is off, as shipped: no key is
    asked for, so the key a submission carries decides nothing - it does not
    make a differing request the approved order, it is not needed by the
    approved one, and the approved order sent again with another key is the
    same intent, not a second order.
    """
    sequence = data.draw(st.lists(st.tuples(st.sets(st.sampled_from(_REQUEST_SIDE), max_size=2), _KEY_FAMILIES[keys]),
                                  min_size=1, max_size=6), label='the submissions, each with its key')
    with tempfile.TemporaryDirectory(prefix='wp04-sequence-') as directory:
        trader = _keyed(_approval_trader(directory, rates={'AUD': 0.65}), TIER_OFF)
        try:
            proposal = _proposal(action)
            pid = _store(trader, proposal)
            api = TraderServiceApi(trader)

            async def submit_all():
                outcomes = []
                for labels, approver_key in sequence:
                    request = _differing(pid, proposal, labels, approver_key)
                    outcomes.append((await api.place_expressive_order(**request)).is_success())
                return outcomes

            outcomes = asyncio.run(submit_all())
            exact = [not labels for labels, _ in sequence]        # whatever key it carries
            expected = [(100, action, 7.0, 'LMT')] if any(exact) else []
            assert _sent(trader) == expected, (sequence, outcomes)
            # only the FIRST exact submission succeeds; nothing else does
            first = exact.index(True) if any(exact) else None
            assert outcomes == [index == first for index in range(len(sequence))], (sequence, outcomes)
        finally:
            _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
async def test_with_the_tier_asking_for_the_key_one_approval_is_still_one_order_and_only_its_own(trader, action):
    """The sequence of record with the notional tier ON and the server's own key on everything.

    Every request-side difference with the key: refused by the match, never
    reaching the tier that would have accepted the key. The approved order
    with the key: placed. Every difference again, and the approved order
    again with each key: nothing more.
    """
    _keyed(trader, TIER_UNDER_THE_ORDER)
    proposal = _proposal(action)
    pid = _store(trader, proposal)
    api = TraderServiceApi(trader)
    around = [_differing(pid, proposal, [label], APPROVER_KEY) for label in _REQUEST_SIDE]
    assert len(around) >= 40 and all(request['approver_key'] == APPROVER_KEY for request in around)

    for label, request in zip(_REQUEST_SIDE, around):
        refused = await api.place_expressive_order(**request)
        assert str(refused.error).startswith('Opening authorization refused: '), (label, refused.error)
    assert _nothing_reached_the_broker(trader)

    placed = await api.place_expressive_order(**_differing(pid, proposal, [], APPROVER_KEY))
    assert placed.is_success(), placed.error

    for label, request in zip(_REQUEST_SIDE, around):
        again = await api.place_expressive_order(**request)
        assert str(again.error).startswith('Opening authorization refused: '), (label, again.error)
    for key in (APPROVER_KEY, SOMEBODY_ELSES_KEY, ''):
        again = await api.place_expressive_order(**_differing(pid, proposal, [], key))
        assert not again.is_success() and 'already claimed' in str(again.error), (key, again.error)
    assert _sent(trader) == [(100, action, 7.0, 'LMT')]


# --------------------------------------------------------------------------- 3. differential

async def _authorization_block_at_a46ee8a(trader, read_row, contract, action, quantity,
                                          execution_spec, algo_name, client_intent_id,
                                          proposal_id, now):
    """``trader_service_api.py`` lines 526-582 as they stood at bb94882, transcribed.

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


def _described(value: Any) -> Tuple[str, str]:
    """A value as its type and its repr: ``np.True_`` and ``True`` are equal and are not the same thing."""
    return f'{type(value).__module__}.{type(value).__qualname__}', repr(value)


class _GateOnlyTrader:
    """Everything the authorization block touches on the trader, and nothing that places.

    The differential runs thousands of requests, most of them malformed; the
    full harness is used by every other test in this file.
    """

    def __init__(self, required, ttl, valuation, reducible, tier=TIER_UNDER_THE_ORDER):
        self.require_proposal_approval = required
        self.duckdb_path = ':unused:'
        self.proposal_ttl = ttl
        # The server HAS an approver key, and a notional tier that is on or off. Neither is the
        # authorization block's business - it read neither - but a handler that consulted them
        # ("the server's own key stands in for the proposal") must find what a server holds.
        self.approver_key = APPROVER_KEY
        self.approver_required_above_usd = tier
        self._valuation = valuation
        self._reducible = reducible
        self.asked: list = []           # every valuation asked for: of which order, and how
        self.forwarded: list = []

    @property
    def valuations(self) -> int:
        return len(self.asked)

    async def _learn_the_price_of_a_pair(self, contract, action):
        pass

    @contextlib.asynccontextmanager
    async def _priced_by_its_pair(self, contract, action, ahead=False):      # (2026-12-25: no currency here is without a rate)
        yield

    async def _tier_notional(self, contract, action, quantity, order_type, limit_price, **kwargs):
        # WHICH order is valued is part of the question: the side decides whether the ask or
        # the bid stands in for a missing last trade.
        self.asked.append((type(contract).__name__, _described(getattr(contract, 'conId', None)),
                           _described(action), _described(quantity), _described(order_type),
                           _described(limit_price), sorted(kwargs.items())))
        assert kwargs == dict(target_currency='BASE', anchor='last', limit_pushes_up=False)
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
def _rows(draw, missing=True, sized_by=('quantity', 'quantity', 'amount', 'amount', 'both', 'neither')):
    """A stored row as ProposalStore.get returns one (or None: no such row)."""
    if missing and draw(st.integers(0, 11)) == 0:
        return None
    metadata: Dict[str, Any] = {}
    recorded = st.sampled_from([100, 100, 100, 101, 100.0, '100', None])
    key = draw(st.sampled_from(['con_id', 'con_id', 'con_id', 'conId', 'under both keys', None]))
    if key == 'under both keys':        # not a row any writer produces: `con_id` is the one that is read
        metadata['conId'] = draw(recorded)
        metadata['con_id'] = draw(recorded)
    elif key:
        metadata[key] = draw(recorded)
    if draw(st.booleans()):
        metadata['strategy'] = draw(st.sampled_from(['orb_audit', 'orb_audit', '', 0, 'proposal']))
    if draw(st.integers(0, 3)) == 0:
        metadata['client_intent_id'] = draw(st.sampled_from(['custom-key', '', 0]))
    sized = draw(st.sampled_from(list(sized_by)))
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
# The approved quantity as numpy delivers a number: the size verdict on it is a numpy bool, not a bool.
_NUMPY_NUMBERS = [lambda: np.int64(7), lambda: np.float32(7.0), lambda: np.float64(7.0), lambda: np.array(7.0),
                  lambda: np.array([7.0]), lambda: np.int64(8), lambda: np.float64('nan')]


# What a peer can put where the approver key goes: the server's own key and others, the empty
# text of a keyless approval, and things that are not text at all - one of them unreadable.
_KEYS_ON_THE_WIRE = [lambda: APPROVER_KEY, lambda: APPROVER_KEY, lambda: SOMEBODY_ELSES_KEY, lambda: '',
                     lambda: APPROVER_KEY + ' ', lambda: None, lambda: 0, lambda: 1, lambda: True,
                     lambda: [APPROVER_KEY], lambda: _Unreadable(RuntimeError)]


def _spec_of(row: TradeProposal) -> Dict[str, Any]:
    return (row.execution if row.execution is not None else ExecutionSpec()).to_dict()


def _with_a_price_moved(spec: Dict[str, Any], how: str) -> Dict[str, Any]:
    """``spec`` with its first price moved (see ``_moved``); one with no price gets a limit near 10.50."""
    for entry in _NUMERIC_ENTRIES:
        if isinstance(spec.get(entry), float):
            return {**spec, entry: _moved(spec[entry])[how]}
    return {**spec, 'limit_price': _moved(10.5)[how]}


@st.composite
def _requests(draw, row):
    """Mostly the row's own order with a few fields changed; sometimes nonsense."""
    # The id is an int, or absent. The block as it stood also authorised the row's number spelled
    # 7.0, '7' and True; the handler refuses those on purpose since owner decision 69 (BUG-123,
    # fix unit D95), so they have left this draw - the transcription goes with a change made on
    # purpose - and have tests of their own in tests/test_proposal_id_exactly_an_int.py.
    proposal_id = draw(st.sampled_from([7, 7, 7, 7, None]))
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
            request['quantity'] = draw(st.one_of(
                _FLOATS, _GARBAGE, unreadable.map(lambda make: make()),
                st.sampled_from(_NUMPY_NUMBERS).map(lambda make: make())))
        elif field == 'execution_spec':
            spec = request['execution_spec']
            request['execution_spec'] = draw(st.sampled_from([
                lambda: ExecutionSpec().to_dict(), lambda: {**spec, 'limit_price': 99.0},
                lambda: {}, lambda: None, lambda: 'MARKET', lambda: [1],
                lambda: {**spec, 'limit_price': _SNAN}, lambda: {**spec, 'outside_rth': _SNAN},
                lambda: {**spec, 'tif': _Unreadable(KeyError)}, lambda: _Unreadable(RuntimeError),
                # a price moved a little: another order
                lambda: _with_a_price_moved(spec, 'one ulp higher'), lambda: _with_a_price_moved(spec, 'one cent lower'),
                lambda: _with_a_price_moved(spec, 'one percent higher'), lambda: _with_a_price_moved(spec, 'half'),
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
    if isinstance(request['quantity'], float) and draw(st.integers(0, 5)) == 0:
        # the same size as numpy spells it: equal to what it was, and the size verdict on it is numpy's
        request['quantity'] = draw(st.sampled_from([np.float64, np.float32, np.array]))(request['quantity'])
    if draw(st.integers(0, 2)):
        # The approver key: two requests in three carry one. It is no part of the match - the block
        # never read it - so it may be anything, the server's own included, and decides nothing.
        request['approver_key'] = draw(st.sampled_from(_KEYS_ON_THE_WIRE))()
    return request


_VALUATIONS = st.sampled_from([
    (1000.0, True), (1010.0, True), (1010.0000001, True), (999.0, True), (0.0, True), (0.0, False),
    (1000.0, False), (float('nan'), True), (float('inf'), True), RuntimeError('no snapshot'),
    # `evaluable` is read for its truth, as it was inline: a yes that is not True, a no that is not False
    (1000.0, 'yes'), (1000.0, 1), (np.float64(1000.0), np.bool_(True)), (1000.0, ''), (1000.0, 0),
    (1000.0, None),
    # a numpy base: the budget comparison answers with a numpy bool, which is what the block forwarded
    (np.float64(1000.0), True), (np.float64(999.0), True), (np.float32(1000.0), True),
    (np.float64(2000.0), True), (np.array([1000.0]), True),
    # not a pair at all (only a stub returns one): the block raised while unpacking it, and said so
    (1000.0,), (1000.0, True, 'extra'), None, 'ab',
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
_WITH_A_REDUCTION: Dict[str, Any] = dict(_AS_REVIEWED, reducible=5.0)
_NUMPY_BOOL = _described(np.True_)[0]       # numpy's bool, whatever this numpy calls it - never 'builtins.bool'
# The arguments of the RPC that go on to the placement path as the objects they came in as. With
# the approver key (also as it came) and the verdict, they are everything that is forwarded.
_FORWARDED_AS_SENT = ('contract', 'action', 'quantity', 'execution_spec', 'algo_name', 'client_intent_id')


def _budgeted(valuation, **setting) -> Dict[str, Any]:
    return dict(_AS_REVIEWED, valuation=valuation, **setting)


def _answers_as_the_block_did(case, required, ttl, valuation, reducible, tier=TIER_UNDER_THE_ORDER) -> List[str]:
    """Run one (row, request) through the transcribed block and through the handler, and compare.

    Wherever the block gave an answer the handler gives the same one:

    * the same verdict;
    * the same words - to the caller when the request is refused, and in the
      log when a reduction is forwarded and only the log says why the rest
      was refused. "Does not match" where the block compared and found a
      difference; "could not be verified: <what was raised>" where it raised
      - while reading the row, in a condition that could not be evaluated
      (reached only when everything before it agreed), or while judging the
      size;
    * the same valuation asked of the trader - as often, and for the same
      order;
    * the same OBJECT forwarded as ``allow_open``. The block forwarded its
      size verdict unconverted, which for a numpy quantity or a numpy
      valuation is a numpy bool, and the placement path hashes it into the
      durable intent fingerprint;
    * the REQUEST forwarded with it, argument by argument: the handler hands
      on the very objects it was called with - the contract (routed), the
      side, the quantity, the execution spec, the owner, the idempotency key
      and the approver key - and nothing else.

    The approver key is the one argument the block never read. Its verdict
    for a request is therefore its verdict for that request WITHOUT the key,
    whatever the key is - the server's own, somebody else's, not even text -
    and the handler's must be the same: a request does not open, and does not
    stop opening, because of a key.

    The one case set apart is an exception swallowed after ``allow_open``
    was assigned - the BUG-59a shape. There the handler must authorise no
    more than the block did. It authorised as MUCH while the defect stood
    (pinned then by a strict xfail at the end of this file, which would
    have turned red had moving the decision closed it); since the fix of
    BUG-59a it authorises nothing there, which that pin - now an ordinary
    test - states. Written as an upper bound, this comparison held before
    and holds after.

    Returns what happened, as labels (the property reports them as events).
    """
    row, request = case
    without_the_key = {name: value for name, value in request.items() if name != 'approver_key'}
    reference_trader = _GateOnlyTrader(required, ttl, valuation, reducible, tier)
    allow_open, reason, swallowed = asyncio.run(_authorization_block_at_a46ee8a(
        reference_trader, lambda proposal_id: copy.deepcopy(row), now=NOW,
        **copy.deepcopy(without_the_key)))

    trader = _GateOnlyTrader(required, ttl, valuation, reducible, tier)
    sent = copy.deepcopy(request)
    with mock.patch.object(ProposalStore, '__init__', lambda self, path: None), \
            mock.patch.object(ProposalStore, 'get', lambda self, proposal_id: copy.deepcopy(row)), \
            mock.patch.object(trader_service_api, 'logging') as log, \
            _clock(NOW):
        result = asyncio.run(TraderServiceApi(trader).place_expressive_order(**sent))
    logged = [call.args[1] for call in log.warning.call_args_list
              if call.args[0] == 'proposal authorization refused opening remainder: %s']

    # The key is a secret, and the handler's log is a file other processes read: whatever the
    # handler says - to the caller, or to its log at any level - does not carry the key.
    key = request.get('approver_key')
    if isinstance(key, str) and key.strip():
        assert key not in repr(log.mock_calls), log.mock_calls
        assert key not in str(result.error), result.error

    # What goes on to the placement path is what came in, and the verdict: nothing added, nothing
    # left out, nothing replaced by a copy or by a tidier spelling of itself.
    for forwarded in trader.forwarded:
        assert sorted(forwarded) == sorted(_FORWARDED_AS_SENT + ('approver_key', 'allow_open')), sorted(forwarded)
        for name in _FORWARDED_AS_SENT:
            assert forwarded[name] is sent[name], (name, _described(forwarded[name]), _described(sent[name]))
        if 'approver_key' in sent:
            assert forwarded['approver_key'] is sent['approver_key'], _described(forwarded['approver_key'])
        else:                       # a request that carried none: the empty key, as it is for sdk.approve
            assert _described(forwarded['approver_key']) == _described(''), _described(forwarded['approver_key'])

    handler_allows = bool(trader.forwarded) and bool(trader.forwarded[0]['allow_open'])
    if swallowed == AFTER_THE_MATCH_WAS_ASSIGNED:
        assert handler_allows <= bool(allow_open), (row, request)
    else:
        assert handler_allows is bool(allow_open), (row, request, swallowed, result.error)
        # the words, wherever they go
        assert logged == ([] if allow_open else [reason]), (row, request, swallowed)
        # and the verdict itself, as the object it is
        for forwarded in trader.forwarded:
            assert _described(forwarded['allow_open']) == _described(allow_open), (row, request, swallowed)
    if not handler_allows:
        if reducible <= 0:          # nothing to reduce: the request is refused at the RPC
            assert not trader.forwarded and not result.is_success()
            if swallowed != AFTER_THE_MATCH_WAS_ASSIGNED:
                assert result.error == f'Opening authorization refused: {reason}', (row, request, swallowed)
            else:
                assert str(result.error).startswith('Opening authorization refused: ')
        else:                       # the reduction goes on, with nothing allowed to open
            forwarded, = trader.forwarded
            assert not forwarded['allow_open']
    assert trader.asked == reference_trader.asked, (row, request, swallowed)

    labels = ['reference: ' + ('authorised' if allow_open else 'refused')
              + (f', exception swallowed {swallowed}' if swallowed else '')]
    if reference_trader.valuations:
        labels.append('reference: the order was valued by the server')
    if trader.forwarded:
        labels.append(f'forwarded: allow_open is a {_described(trader.forwarded[0]["allow_open"])[0]}')
        labels.append('forwarded: with the approver key the request carried' if 'approver_key' in request
                      else 'forwarded: with the empty key of a request that carried none')
    if 'approver_key' in request:
        labels.append('the request carried an approver key: '
                      + ('authorised' if allow_open else 'refused') + ' as it is without one')
    return labels


# The cases of record: the shapes the property distinguishes, so that none of them rests on luck,
# and every request an earlier form of the extraction answered differently from the block.
# label -> (the stored row and the request, the setting, what must be seen to have happened)
_OF_RECORD: Dict[str, tuple] = {
    'the exact order': (_exact_case(), _AS_REVIEWED, 'reference: authorised'),
    'an amount proposal valued one percent over its budget': (
        _exact_case(quantity=None, amount=1000.0), _budgeted((1010.0, True)), 'reference: authorised'),
    'a quantity that is None': (
        _with(_exact_case(), quantity=None), _AS_REVIEWED,
        f'reference: refused, exception swallowed {IN_THE_CONDITIONS}'),
    'a time to live that is a number of hours (the BUG-59a setting)': (
        _exact_case(), dict(_AS_REVIEWED, ttl=24),
        f'reference: authorised, exception swallowed {AFTER_THE_MATCH_WAS_ASSIGNED}'),
    'a proposal five weeks old, beside a reduction': (
        _exact_case(created_at=NOW - dt.timedelta(days=35)), _WITH_A_REDUCTION, 'reference: refused'),
    # The approver key, which the block never read. A request that is not the approved order is
    # refused with the server's own key as it is without one - "a request that carries a key is
    # not held to the match" passed every test this file had ...
    "a PENDING row, sent with the server's own key": (
        _with(_exact_case(status='PENDING'), approver_key=APPROVER_KEY), _AS_REVIEWED,
        'the request carried an approver key: refused as it is without one'),
    "one share more, sent with the server's own key": (
        _with(_exact_case(), quantity=8.0, approver_key=APPROVER_KEY), _AS_REVIEWED,
        'the request carried an approver key: refused as it is without one'),
    'another owner, sent with a key that is not the server\'s': (
        _with(_exact_case(), algo_name='orb_other', approver_key=SOMEBODY_ELSES_KEY), _AS_REVIEWED,
        'the request carried an approver key: refused as it is without one'),
    "no proposal id, sent with the server's own key": (
        _with(_exact_case(), proposal_id=None, approver_key=APPROVER_KEY), _AS_REVIEWED,
        'the request carried an approver key: refused as it is without one'),
    "a proposal five weeks old, sent with the server's own key": (
        _with(_exact_case(created_at=NOW - dt.timedelta(days=35)), approver_key=APPROVER_KEY), _AS_REVIEWED,
        'the request carried an approver key: refused as it is without one'),
    "an amount proposal valued at twice its budget, sent with the server's own key": (
        _with(_exact_case(quantity=None, amount=1000.0), approver_key=APPROVER_KEY), _budgeted((2000.0, True)),
        'the request carried an approver key: refused as it is without one'),
    "one share more, sent with the server's own key, the notional tier switched off": (
        _with(_exact_case(), quantity=8.0, approver_key=APPROVER_KEY), dict(_AS_REVIEWED, tier=TIER_OFF),
        'the request carried an approver key: refused as it is without one'),
    # ... and beside a reduction, where the request IS forwarded: with the key it came with and
    # with nothing allowed to open (`allow_open or bool(approver_key)` in the forward let it open)
    "one share more, sent with the server's own key, beside a reduction": (
        _with(_exact_case(), quantity=8.0, approver_key=APPROVER_KEY), _WITH_A_REDUCTION,
        'forwarded: with the approver key the request carried'),
    'a PENDING row, sent with a key that is a number, beside a reduction': (
        _with(_exact_case(status='PENDING'), approver_key=1), _WITH_A_REDUCTION,
        'forwarded: with the approver key the request carried'),
    # The approved order goes on with the key it came with, or with the empty one.
    "the exact order, sent with the server's own key": (
        _with(_exact_case(), approver_key=APPROVER_KEY), _AS_REVIEWED,
        'the request carried an approver key: authorised as it is without one'),
    'the exact order, sent without the argument': (
        _exact_case(), _AS_REVIEWED, 'forwarded: with the empty key of a request that carried none'),
    # ... and with every other argument as the object it came in as: a quantity sent as the integer
    # 7 goes on as the integer 7 (as a float it would be another payload to the intent journal)
    'the approved quantity as a Python integer': (
        _with(_exact_case(), quantity=7), _AS_REVIEWED, 'reference: authorised'),
    'the exact order where no approval is required, sent with a key that cannot be read': (
        _with(_exact_case(), approver_key=_Unreadable(RuntimeError)), dict(_AS_REVIEWED, required=False),
        'forwarded: with the approver key the request carried'),
    # What the FIRST form of the extraction answered differently. A signalling NaN where a number
    # belongs - beside an earlier difference (the block never reached it: "does not match") ...
    'a PENDING row and a signalling NaN conId': (
        _with_contract(_exact_case(status='PENDING'), conId=_SNAN), _AS_REVIEWED, 'reference: refused'),
    'the other side and a signalling NaN conId': (
        _with_contract(_with(_exact_case(), action='SELL'), conId=_SNAN), _AS_REVIEWED, 'reference: refused'),
    'another symbol and a signalling NaN conId': (
        _with_contract(_exact_case(symbol='OTHER'), conId=_SNAN), _AS_REVIEWED, 'reference: refused'),
    'a PENDING row and a signalling NaN limit': (
        _with_spec(_exact_case(status='PENDING', execution=_LIMIT), limit_price=_SNAN), _AS_REVIEWED,
        'reference: refused'),
    'a PENDING row and a conId that cannot be read': (
        _with_contract(_exact_case(status='PENDING'), conId=_Unreadable(KeyError)), _AS_REVIEWED,
        'reference: refused'),
    # ... and alone, where the block raised on it: "could not be verified". The SECOND form of the
    # extraction answered these "does not match".
    'only a signalling NaN conId': (
        _with_contract(_exact_case(), conId=_SNAN), _AS_REVIEWED,
        f'reference: refused, exception swallowed {IN_THE_CONDITIONS}'),
    'only a signalling NaN limit': (
        _with_spec(_exact_case(execution=_LIMIT), limit_price=_SNAN), _AS_REVIEWED,
        f'reference: refused, exception swallowed {IN_THE_CONDITIONS}'),
    'only a signalling NaN flag of the spec': (
        _with_spec(_exact_case(), outside_rth=_SNAN), _AS_REVIEWED,
        f'reference: refused, exception swallowed {IN_THE_CONDITIONS}'),
    'only a signalling NaN quantity': (
        _with(_exact_case(), quantity=_SNAN), _AS_REVIEWED,
        f'reference: refused, exception swallowed {IN_THE_CONDITIONS}'),
    'only a symbol that cannot be read': (
        _with_contract(_exact_case(), symbol=_Unreadable(RuntimeError)), _AS_REVIEWED,
        f'reference: refused, exception swallowed {IN_THE_CONDITIONS}'),
    'only a signalling NaN conId, beside a reduction (the log line alone says why)': (
        _with_contract(_exact_case(), conId=_SNAN), _WITH_A_REDUCTION,
        f'reference: refused, exception swallowed {IN_THE_CONDITIONS}'),
    'only a quantity that is text, beside a reduction': (
        _with(_exact_case(), quantity='seven'), _WITH_A_REDUCTION,
        f'reference: refused, exception swallowed {IN_THE_CONDITIONS}'),
    # An object that has only some of a contract's fields: the block refused it, the first form of
    # the extraction let the one venue field it has speak for the one it lacks.
    'a trade-log row for a proposal that names its venue': (
        _with(_exact_case(exchange='NASDAQ'), contract=_trade_log_row()), _AS_REVIEWED,
        f'reference: refused, exception swallowed {IN_THE_CONDITIONS}'),
    'an object without a route for a proposal that names its venue': (
        _with(_exact_case(exchange='NASDAQ'), contract=SimpleNamespace(
            symbol='AUDIT', secType='STK', conId=100, currency='USD', primaryExchange='NASDAQ')), _AS_REVIEWED,
        f'reference: refused, exception swallowed {IN_THE_CONDITIONS}'),
    'a listing exchange that raises for a proposal that names its venue': (
        _with(_exact_case(exchange='NASDAQ'), contract=_UnreadableListing()), _AS_REVIEWED,
        f'reference: refused, exception swallowed {IN_THE_CONDITIONS}'),
    'a listing exchange that raises, and a PENDING row': (
        _with(_exact_case(exchange='NASDAQ', status='PENDING'), contract=_UnreadableListing()), _AS_REVIEWED,
        'reference: refused'),
    'a trade-log row for a proposal that names no venue (it passes the match)': (
        _with(_exact_case(), contract=_trade_log_row()), _AS_REVIEWED, 'reference: authorised'),
    # A row without an execution spec, and a valuation that says yes without saying True.
    'a row without an execution spec': (
        _exact_case(execution=None), _AS_REVIEWED, f'reference: refused, exception swallowed {IN_THE_CONDITIONS}'),
    'a PENDING row without an execution spec': (
        _exact_case(execution=None, status='PENDING'), _AS_REVIEWED, 'reference: refused'),
    "a valuation whose 'evaluable' is the text yes": (
        _exact_case(quantity=None, amount=1000.0), _budgeted((1000.0, 'yes')), 'reference: authorised'),
    'a valuation of numpy numbers': (
        _exact_case(quantity=None, amount=1000.0), _budgeted((np.float64(1000.0), np.bool_(True))),
        f'forwarded: allow_open is a {_NUMPY_BOOL}'),
    # What the SECOND form answered differently and no test saw: the approved quantity, or the
    # valuation, as a numpy number. The block forwarded its size verdict - a numpy bool.
    'the approved quantity as a numpy integer': (
        _with(_exact_case(), quantity=np.int64(7)), _AS_REVIEWED, f'forwarded: allow_open is a {_NUMPY_BOOL}'),
    'the approved quantity as a numpy float32': (
        _with(_exact_case(), quantity=np.float32(7.0)), _AS_REVIEWED, f'forwarded: allow_open is a {_NUMPY_BOOL}'),
    'the approved quantity as a 0-d array': (
        _with(_exact_case(), quantity=np.array(7.0)), _AS_REVIEWED, f'forwarded: allow_open is a {_NUMPY_BOOL}'),
    'the approved quantity as an array of one (not a number: the block raised on it)': (
        _with(_exact_case(), quantity=np.array([7.0])), _AS_REVIEWED,
        f'reference: refused, exception swallowed {IN_THE_CONDITIONS}'),
    'a budget valued within, as an array of one (the verdict forwarded is an array)': (
        _exact_case(quantity=None, amount=1000.0), _budgeted((np.array([1000.0]), True)),
        'forwarded: allow_open is a numpy.ndarray'),
    'another quantity as a numpy integer, beside a reduction': (
        _with(_exact_case(), quantity=np.int64(8)), _WITH_A_REDUCTION, f'forwarded: allow_open is a {_NUMPY_BOOL}'),
    'a budget valued within, as a numpy float': (
        _exact_case(quantity=None, amount=1000.0), _budgeted((np.float64(1000.0), True)),
        f'forwarded: allow_open is a {_NUMPY_BOOL}'),
    'a budget valued over, as a numpy float, beside a reduction': (
        _exact_case(quantity=None, amount=1000.0), _budgeted((np.float64(2000.0), True), reducible=5.0),
        f'forwarded: allow_open is a {_NUMPY_BOOL}'),
    # A valuation that is not a pair (only a stub returns one), and a price moved by one ulp.
    'a valuation of three values': (
        _exact_case(quantity=None, amount=1000.0), _budgeted((1000.0, True, 'extra')),
        f'reference: refused, exception swallowed {SIZING}'),
    'a valuation that is None': (
        _exact_case(quantity=None, amount=1000.0), _budgeted(None),
        f'reference: refused, exception swallowed {SIZING}'),
    'the limit one ulp above the approved one': (
        _with_spec(_exact_case(execution=_LIMIT), limit_price=math.nextafter(10.5, math.inf)), _AS_REVIEWED,
        'reference: refused'),
}


@pytest.mark.parametrize('label', list(_OF_RECORD))
def test_a_case_of_record_is_answered_as_the_block_answered_it(label):
    case, setting, expected = _OF_RECORD[label]
    happened = _answers_as_the_block_did(case, **setting)
    assert expected in happened, happened


def test_a_numpy_verdict_is_forwarded_as_the_numpy_bool_it_is():
    """The plainest statement of it: 7 == np.int64(7) is numpy's True, and that is what goes on."""
    assert _NUMPY_BOOL != _described(True)[0]
    row, request = _with(_exact_case(), quantity=np.int64(7))
    trader = _GateOnlyTrader(**_AS_REVIEWED)
    with mock.patch.object(ProposalStore, '__init__', lambda self, path: None), \
            mock.patch.object(ProposalStore, 'get', lambda self, proposal_id: copy.deepcopy(row)), \
            _clock(NOW):
        asyncio.run(TraderServiceApi(trader).place_expressive_order(**copy.deepcopy(request)))
    forwarded, = trader.forwarded
    assert type(forwarded['allow_open']) is np.bool_ and forwarded['allow_open']
    assert _described(forwarded['allow_open']) != _described(True)


# The generated cases, by the kind of row they start from: each family gets its own share,
# whatever seed the run is given, and no one test is long.
_FAMILIES: Dict[str, Dict[str, Any]] = {
    'a row sized by a quantity': dict(missing=False, sized_by=('quantity',)),
    'a row sized by an amount': dict(missing=False, sized_by=('amount',)),
    'a row sized by both or by neither': dict(missing=False, sized_by=('both', 'neither')),
    'any row, or none': dict(missing=True),
}


@pytest.mark.parametrize('family', list(_FAMILIES))
@given(data=st.data(), required=st.sampled_from([True, True, True, False]), ttl=_TTLS,
       valuation=_VALUATIONS, reducible=st.sampled_from([0.0, 0.0, 5.0]),
       tier=st.sampled_from([TIER_OFF, TIER_UNDER_THE_ORDER]))
@settings(max_examples=750, deadline=None,
          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
def test_the_handler_answers_as_the_block_did_at_a46ee8a(family, data, required, ttl, valuation, reducible, tier):
    """For ALL stored rows and ALL requests, well-formed or not, readable or not.

    Evidence for one change - moving the decision out of the handler - and
    nothing more: when the match is changed on purpose (BUG-56, say), the
    transcription has done its work and goes with the change. What "the
    same answer" means is stated on ``_answers_as_the_block_did``. Three
    thousand generated cases, 750 for each kind of row.
    """
    row = data.draw(_rows(**_FAMILIES[family]), label='the stored row')
    request = data.draw(_requests(row), label='the request')
    for label in _answers_as_the_block_did((row, request), required, ttl, valuation, reducible, tier):
        event(label)


# -- ... on the real stack: the words of a refusal --------------------------------------------
# A request that is not the approved order is refused "does not match". One that agrees with
# the row in everything up to a condition the block could not evaluate - a contract that is not
# one, a quantity that is not a number - made the block raise there, and is refused "could not
# be verified: <what it raised>". The words are the operator's only account of why.

_WORDS = {
    # what is sent in place of the approved request            -> did the block raise on it
    'no quantity': (dict(quantity=None), True),
    'a quantity that is text': (dict(quantity='seven'), True),
    'a quantity in a list': (dict(quantity=[7.0]), True),
    'no contract': (dict(contract=None), True),
    'a ticker where the contract belongs': (dict(contract='AUDIT'), True),
    'a conId where the contract belongs': (dict(contract=100), True),
    'a mapping where the contract belongs': (dict(contract={'symbol': 'AUDIT', 'conId': 100}), True),
    # the same, beside a difference that comes EARLIER in the block: it never reached them
    'the other side, and no contract': (dict(action='SELL', contract=None), False),
    'another owner, and a quantity that is text': (dict(algo_name='orb_other', quantity='seven'), False),
    'another key, and no quantity': (dict(client_intent_id='proposal:999999', quantity=None), False),
    # ... and beside one that comes LATER: the block raised before it got there
    'no contract, and another owner': (dict(contract=None, algo_name='orb_other'), True),
    # a plain difference, for the control
    'one share more': (dict(quantity=8.0), False),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('label', sorted(_WORDS))
async def test_a_refusal_is_worded_as_the_block_worded_it(trader, label):
    """Through the real handler and store - and the approval is still there afterwards."""
    over, the_block_raised = _WORDS[label]
    proposal = _proposal()
    pid = _store(trader, proposal)
    request = _wire(pid, proposal, **over)
    allowed, reason, swallowed = await _as_the_block_answered(trader, request)
    assert not allowed and (swallowed == IN_THE_CONDITIONS) is the_block_raised, label
    api = TraderServiceApi(trader)

    refused = await api.place_expressive_order(**request)
    assert refused.error == f'Opening authorization refused: {reason}', label
    assert refused.error.startswith(UNVERIFIED) is the_block_raised, refused.error
    assert (refused.error == MISMATCH) is not the_block_raised, refused.error
    assert _nothing_reached_the_broker(trader), label

    placed = await api.place_expressive_order(**_wire(pid, proposal))
    assert placed.is_success(), placed.error
    assert _sent(trader) == [(100, 'BUY', 7.0, 'LMT')]


# -- ... and an intent claimed by the block is the same intent to the handler ----------------
# What the handler forwards as ``allow_open`` is hashed, with the rest of the request, into the
# fingerprint the intent journal keeps: a retry with the same fingerprint is the same intent
# ("already claimed - reconcile"), any other is refused as another payload under a used id.
# The block forwarded its size verdict unconverted. For a quantity the wire delivers as a
# numpy number that verdict is numpy's True; the second form of the extraction forwarded
# Python's, json wrote `true` where it had written "np.True_", and an intent claimed before
# that change was a stranger after it.

async def _handled_as_at_a46ee8a(trader, request: Dict[str, Any]):
    """``TraderServiceApi.place_expressive_order`` as it stood at bb94882, on the real trader:
    route the contract, run the authorization block (transcribed above), refuse or forward."""
    contract = trader_service_api._routed(trader, request['contract'])
    allow_open, reason, _ = await _authorization_block_at_a46ee8a(
        trader, ProposalStore(trader.duckdb_path).get, contract, request['action'], request['quantity'],
        request['execution_spec'], request['algo_name'], request['client_intent_id'],
        request['proposal_id'], now=NOW)
    if not allow_open:
        plan = trader.split_for_order(contract, request['action'], request['quantity'])
        if plan.reduce_qty <= 0:
            return SuccessFail.fail(error=f'Opening authorization refused: {reason}')
    return await trader.place_expressive_order(
        contract=contract, action=request['action'], quantity=request['quantity'],
        execution_spec=request['execution_spec'], algo_name=request['algo_name'],
        approver_key=request.get('approver_key', ''),       # handed on as it came; '' when the request has none
        client_intent_id=request['client_intent_id'], allow_open=allow_open)


_SEVEN = {
    'a float': lambda: 7.0,                             # the control: what sdk.approve sends
    # numpy numbers the wire delivers as they were sent (a float64 arrives as a float)
    'a numpy integer': lambda: np.int64(7),
    'a numpy float32': lambda: np.float32(7.0),
    'a 0-d array': lambda: np.array(7.0),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('claimed_by', ['the block', 'the handler'])
@pytest.mark.parametrize('sized_by', ['a quantity', 'an amount'])
@pytest.mark.parametrize('quantity', sorted(_SEVEN))
async def test_an_intent_claimed_on_one_side_of_the_extraction_is_the_same_intent_on_the_other(
        trader, quantity, sized_by, claimed_by):
    """One approval, one intent - across the deploy that moved the decision, in either direction.

    The approved order is placed by one form of the handler and retried
    through the other. The retry must be recognised as the intent it is:
    answered "already claimed", never "reused with a different payload", and
    nothing more is sent.
    """
    proposal = _proposal() if sized_by == 'a quantity' else _proposal(quantity=None, amount=70.0)
    pid = _store(trader, proposal)
    delivered = _over_the_wire(_wire(pid, proposal, quantity=_SEVEN[quantity]()))
    assert type(delivered['quantity']) is type(_SEVEN[quantity]()), 'the wire changed the number it was given'

    async def as_the_block_did():
        return await _handled_as_at_a46ee8a(trader, copy.deepcopy(delivered))

    async def as_the_handler_does():
        return await TraderServiceApi(trader).place_expressive_order(**copy.deepcopy(delivered))

    claim, retry = ((as_the_block_did, as_the_handler_does) if claimed_by == 'the block'
                    else (as_the_handler_does, as_the_block_did))
    placed = await claim()
    assert placed.is_success(), placed.error
    assert _sent(trader) == [(100, 'BUY', 7.0, 'LMT')]

    again = await retry()
    assert str(again.error).startswith('UNKNOWN') and 'already claimed' in str(again.error), again.error
    assert 'different account or payload' not in str(again.error)
    assert _sent(trader) == [(100, 'BUY', 7.0, 'LMT')]


@pytest.mark.asyncio
@pytest.mark.parametrize('claimed_by', ['the block', 'the handler'])
@pytest.mark.parametrize('claimed_with,retried_with', [
    (APPROVER_KEY, ''), ('', APPROVER_KEY), (APPROVER_KEY, SOMEBODY_ELSES_KEY),
], ids=["claimed with the server's key, retried with none", "claimed with none, retried with the server's key",
        "claimed with the server's key, retried with another"])
async def test_an_intent_is_the_same_intent_whatever_key_it_is_retried_with_on_either_side(
        trader, claimed_by, claimed_with, retried_with):
    """Both forms of the handler hand the key on, and the key is no part of what an intent IS:
    the approved order placed by one form and retried through the other with another key - or
    with none - is the intent already claimed, not a second payload and not a second order."""
    _keyed(trader, TIER_OFF)
    proposal = _proposal()
    pid = _store(trader, proposal)
    first = _over_the_wire(_wire(pid, proposal, approver_key=claimed_with))
    second = _over_the_wire(_wire(pid, proposal, approver_key=retried_with))

    async def as_the_block_did(request):
        return await _handled_as_at_a46ee8a(trader, request)

    async def as_the_handler_does(request):
        return await TraderServiceApi(trader).place_expressive_order(**request)

    claim, retry = ((as_the_block_did, as_the_handler_does) if claimed_by == 'the block'
                    else (as_the_handler_does, as_the_block_did))
    placed = await claim(first)
    assert placed.is_success(), placed.error
    again = await retry(second)
    assert str(again.error).startswith('UNKNOWN') and 'already claimed' in str(again.error), again.error
    assert 'different account or payload' not in str(again.error)
    assert _sent(trader) == [(100, 'BUY', 7.0, 'LMT')]


# --------------------------------------------------------------------------- 4. defects

# BUG-56, repaired where the row is written (fix unit D83, owner decision 24: "IB's own symbol
# stored"). The match still compares the proposal's symbol TEXT with IB's contract symbol - that
# is unchanged, and the test after this one holds it. What changed is the text: ``MMR.propose``
# stores the symbol of the contract it resolved, so a pair typed ``EURUSD`` is stored as ``EUR``
# and its opening is authorised. This was the defect's strict xfail; it wrote the typed text into
# the store itself and asked the server, which no change to propose could reach, so it now goes
# through ``MMR.propose``.
@pytest.mark.asyncio
async def test_a_proposal_is_authorised_for_its_own_instrument_however_its_symbol_was_typed(trader):
    """Typed ``EURUSD``; IB names the pair by its base, EUR. Proposed through the real
    ``MMR.propose`` into the store the server reads, then sent as ``sdk.approve`` sends it."""
    from approve_pipeline_fakes import Instrument, RecordingRpc, make_sdk

    pair = Forex('EURUSD', conId=12087792)
    listing = Instrument('EUR', pair.conId, sec_type='CASH', exchange='IDEALPRO', primary='',
                         currency='USD', valid_exchanges='IDEALPRO')
    sdk = make_sdk(trader.duckdb_path, RecordingRpc(catalogue=(listing,)))
    pid, _, _ = sdk.propose('EURUSD', 'BUY', quantity=20_000.0, sec_type='CASH')
    store = ProposalStore(trader.duckdb_path)
    proposal = store.get(pid)
    assert (proposal.symbol, proposal.metadata['symbol_as_typed']) == ('EUR', 'EURUSD')
    assert proposal.metadata['con_id'] == pair.conId
    assert store.try_transition(pid, 'PENDING', 'APPROVED')

    result = await TraderServiceApi(trader).place_expressive_order(**_wire(pid, proposal, contract=pair))

    assert result.is_success(), result.error
    assert [(conid, side, shares) for conid, side, shares, _ in _sent(trader)] == [
        (pair.conId, 'BUY', 20_000.0)]


@pytest.mark.asyncio
@pytest.mark.parametrize('typed,contract,quantity,sec_type', [
    ('audit', _audit(), 7.0, 'STK'),                                  # as typed, lower case
    ('EURUSD', Forex('EURUSD', conId=12087792), 20_000.0, 'CASH'),    # a pair; IB names it by its base, EUR
])
async def test_a_row_stored_under_another_spelling_of_its_instrument_is_still_refused_by_the_match(
        trader, typed, contract, quantity, sec_type):
    """What stays true: the server compares the stored text. A row some other writer stored
    under the typed spelling - not through ``MMR.propose`` - authorises no opening."""
    proposal = TradeProposal(typed, 'BUY', quantity=quantity, sec_type=sec_type,
                             metadata={'con_id': contract.conId})
    pid = _store(trader, proposal)
    result = await TraderServiceApi(trader).place_expressive_order(
        **_wire(pid, proposal, contract=contract))
    assert str(result.error).startswith('Opening authorization refused: '), result.error
    assert _nothing_reached_the_broker(trader)


# BUG-59a, fixed (fix unit U01): allow_open is assigned from the match BEFORE the age rule is
# judged, and the except arm only rewrote the reason, so a proposal whose age could not be judged
# still opened. The arm now withholds the authority. This was the defect's strict xfail.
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


# BUG-59b, fixed (fix unit U01): the reduction half of an expressive flip was placed without the
# caller's allow_open=False, so if the position was gone by its own classification it went out as
# an opening although the request carried no approved proposal. The half is now placed under its
# caller's allow_open. This was the defect's strict xfail.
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


# 'WP-04 finding 1' (BUG-123), fixed (fix unit D95; owner decision 69): the idempotency key an
# approval is spent under is derived from the proposal id AS THE REQUEST SPELLS IT, and the store
# reads row #1 for 1, 1.0, True, " 1 " alike - each spelling was a fresh key, so one approved
# manual proposal placed one order per spelling. An id that is not exactly an int now authorises
# no opening. This was the defect's strict xfail.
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


# The same defect from the side of the execution spec. A number that EQUALS the approved one and
# is not of its type - the limit 10.5 as a Decimal or a float32, a flag as the number 1 - makes
# the submitted spec equal to the approved one, so the match passes; the placement path then
# refuses the spec as invalid, and the approval's intent stays claimed under THAT payload.
_EQUAL_AND_NOT_THE_SAME = [
    ('limit_price', Decimal('10.5')), ('limit_price', np.float32(10.5)), ('outside_rth', 1),
]
_EQUAL_IDS = ['the approved limit as a Decimal', 'the approved limit as a float32', 'a flag of the spec as the number 1']


def _spec_with(exact: Dict[str, Any], entry: str, value: Any) -> Dict[str, Any]:
    """The approved request with one entry of its spec respelled, as the wire delivers it."""
    return _over_the_wire(dict(exact, execution_spec={**exact['execution_spec'], entry: value}))


@pytest.mark.parametrize('entry,value', _EQUAL_AND_NOT_THE_SAME, ids=_EQUAL_IDS)
def test_a_number_of_another_type_equals_the_approved_one_and_crosses_the_wire(entry, value):
    """The precondition of the defect below, stated where it can fail on its own."""
    exact = _wire(1, _proposal(metadata={'con_id': 100}))
    delivered = _spec_with(exact, entry, value)
    assert delivered['execution_spec'] == exact['execution_spec']
    assert type(delivered['execution_spec'][entry]) is type(value) is not type(exact['execution_spec'][entry])
    row = _exact_case(execution=_proposal().execution)[0]
    assert _off(_compared(row, execution_spec=delivered['execution_spec']).agreement) == []


@pytest.mark.xfail(strict=True, reason=(
    'WP-04 finding 3 (not in the gap register), from the side of the execution spec: a spec that '
    'EQUALS the approved one and is not it - the limit as a Decimal or a float32, a flag as the '
    'number 1 - passes the match and is refused by the placement path as invalid; the approval\'s '
    'intent stays claimed under that payload, and the approved order itself is then answered '
    '"intent ID reused with a different account or payload"'))
@pytest.mark.asyncio
@pytest.mark.parametrize('entry,value', _EQUAL_AND_NOT_THE_SAME, ids=_EQUAL_IDS)
async def test_a_spec_that_equals_the_approved_one_and_cannot_be_placed_does_not_spend_the_approval(
        trader, entry, value):
    """One approval, one order. "The match asks for a contract and a float" does not repair this
    face of the defect: here the contract is a contract and the quantity a float."""
    proposal = _proposal(metadata={'con_id': 100})
    pid = _store(trader, proposal)
    exact = _wire(pid, proposal)
    api = TraderServiceApi(trader)
    try:
        await api.place_expressive_order(**_spec_with(exact, entry, value))
    except Exception:
        pass                    # a request that died on the way has placed nothing either
    await api.place_expressive_order(**exact)
    assert _sent(trader) == [(100, 'BUY', 7.0, 'LMT')], _sent(trader)


# The same defect from the side of a field the proposal does not NAME. The match asks for the
# contract's currency only when the proposal names one, and for its venue fields only when it
# names a venue; what the request carries there otherwise is never looked at. So a contract whose
# currency is ``Decimal('sNaN')``, a list or nothing at all - each of which the wire delivers -
# passes the match for a proposal that names no currency, and the same holds for its listing
# exchange. The placement path then reads the field: it raises on the signalling NaN, has no FX
# rate for a "currency" that is not one, and the approval's intent stays claimed under THAT
# payload. A list as the listing exchange is not even refused: the order is handed to the broker
# with it.
#
# (The invariant of record used to DEMAND that such a request be authorised - "it is yes only
# where the value sits in a field nothing asks for" - so the one repair that closes this face in
# the match itself, asking that those fields are text, failed the spec. It no longer does.)
_NOT_TEXT_WHERE_NOTHING_IS_ASKED = [
    # what is sent,                                               the row,              the contract
    ('a signalling NaN as the currency, no currency named',        dict(currency=''),   dict(currency=Decimal('sNaN'))),
    ('a signalling NaN as the listing exchange, no venue named',   dict(exchange=''),   dict(primaryExchange=Decimal('sNaN'))),
    ('a list as the currency, no currency named',                  dict(currency=''),   dict(currency=['USD'])),
    ('no currency at all, no currency named',                      dict(currency=''),   dict(currency=None)),
    ('a number as the currency, no currency named',                dict(currency=''),   dict(currency=840)),
    ('a list as the listing exchange, no venue named',             dict(exchange=''),   dict(primaryExchange=['NASDAQ'])),
]
_NOT_TEXT_IDS = [case[0] for case in _NOT_TEXT_WHERE_NOTHING_IS_ASKED]


@pytest.mark.parametrize('label,proposal_over,contract_over', _NOT_TEXT_WHERE_NOTHING_IS_ASKED, ids=_NOT_TEXT_IDS)
def test_a_field_that_is_not_text_crosses_the_wire_and_passes_the_match_when_the_proposal_does_not_name_it(
        label, proposal_over, contract_over):
    """The precondition of the defect below, stated where it can fail on its own - and the control:
    the same contract is refused by a proposal that DOES name the field."""
    (field, value), = contract_over.items()
    proposal = _proposal(metadata={'con_id': 100}, **proposal_over)
    delivered = _over_the_wire(_wire(1, proposal, contract=_audit(**contract_over)))
    assert type(delivered['contract']) is Contract
    assert _described(getattr(delivered['contract'], field)) == _described(value)

    arguments = {name: argument for name, argument in delivered.items() if name != 'proposal_id'}
    unnamed = dataclasses.replace(proposal, status='APPROVED', id=1)
    compared = authorization.compare(unnamed, 1, **arguments)
    assert _off(compared.agreement) == [] and compared.could_not_verify is None
    assert authorization.sized_as_approved(compared, None)

    # Named, the field is asked for and cannot answer. (The venue named here is the ROUTE the contract
    # does state, SMART: both venue fields are read, and the one that cannot be read refuses.)
    hint = 'currency' if field == 'currency' else 'exchange'
    named = dataclasses.replace(unnamed, **{hint: 'USD' if hint == 'currency' else 'SMART'})
    assert _off(authorization.compare(named, 1, **arguments).agreement) == [hint]


@pytest.mark.xfail(strict=True, reason=(
    'WP-04 finding 3 (not in the gap register), from the side of a field the proposal does not name: a '
    'contract whose currency or listing exchange is not text - Decimal("sNaN"), a list, None, a number, as '
    'the wire delivers them - passes the match of a proposal that names no currency / no venue; the '
    'placement path then fails on the field ("[InvalidOperation]", "no price available to value the '
    'position") and the approval\'s intent stays claimed under that payload, so the approved order itself '
    'is answered "intent ID reused with a different account or payload" and is never sent - or, for a '
    'list as the listing exchange, the order is handed to the broker with it'))
@pytest.mark.asyncio
@pytest.mark.parametrize('label,proposal_over,contract_over', _NOT_TEXT_WHERE_NOTHING_IS_ASKED, ids=_NOT_TEXT_IDS)
async def test_a_field_that_is_not_text_where_the_proposal_asks_nothing_does_not_spend_the_approval(
        trader, label, proposal_over, contract_over):
    """One approval, one order - the approved one, and a request that produced none has not used it up.

    Whichever way it is repaired - the match asks that a contract's currency
    and venue fields are text, or a failure before any broker interaction
    leaves the key usable - the approved order still goes out, once, and
    what the broker is handed is a contract: its currency and its venues are
    text.
    """
    proposal = _proposal(metadata={'con_id': 100}, **proposal_over)
    pid = _store(trader, proposal)
    api = TraderServiceApi(trader)
    try:
        await api.place_expressive_order(**_over_the_wire(_wire(pid, proposal, contract=_audit(**contract_over))))
    except Exception:
        pass                    # a request that died on the way has placed nothing either
    await api.place_expressive_order(**_wire(pid, proposal))
    assert _sent(trader) == [(100, 'BUY', 7.0, 'LMT')], _sent(trader)
    handed_to_the_broker = trader.placed[0].contract
    assert [type(getattr(handed_to_the_broker, field)) for field in ('currency', 'exchange', 'primaryExchange')] == [
        str, str, str], handed_to_the_broker


# -- BUG-27, at the approval: what an order is WORTH is read from the request's own contract -------
# BUG-27 is in the register and pinned where it was found, at the concentration cap
# (tests/test_gate_inputs_order_path.py): every server-side valuation is scaled by the multiplier,
# and converted at the rate of the currency, that the CLIENT wrote on the contract. Two gates that
# read the same valuation had no test of it, and one of them is this file's subject:
#
# * the AMOUNT BUDGET of the approved-proposal match. The match pins the instrument by its conId;
#   it never compares the multiplier, and compares the currency only when the proposal names one.
#   "An amount proposal authorises a quantity only if the SERVER could value it and that value is
#   within the budget" - and the server values it with Trader._tier_notional, which reads
#   TradeExecutioner._multiplier(contract) and contract.currency of the contract the request
#   carries. The approved conId sent with a multiplier of 1 where the instrument's is 100 has a
#   hundred times the approved budget authorised and placed; sent in a cheaper currency, half as
#   much again;
# * the APPROVER NOTIONAL TIER, which values an order the same way: with a multiplier of 0.01 an
#   approved order over the threshold goes out without the approver key, and with approvals not
#   required at all - the shipped default - so does an unreviewed one a thousand times the threshold.
#
# What must hold whichever way BUG-27 is repaired (the server takes multiplier and currency from
# its own definition of the conId; or a contract that disagrees with that definition is refused):
# the request below opens nothing. Each case has its HONEST twin - the same order with the
# instrument's own multiplier and currency - which is refused today, by the rule the case names.

class _Understated(NamedTuple):
    """An order made to look smaller to the server by what its own contract says."""
    harness: Callable[[Any], Any]                   # directory -> the trader
    proposal: Optional[Callable[[], TradeProposal]]    # the approved proposal; None: approvals are not required
    honest: Callable[[], Contract]                  # the instrument as it is
    forged: Callable[[], Contract]                  # the same conId, with a multiplier or a currency that is not its own
    quantity: float
    refused_by: str                                 # how the honest order is refused


def _an_option(**over) -> Contract:
    fields: Dict[str, Any] = dict(multiplier='100', currency='USD')
    fields.update(over)
    return Option('AUDIT', '20270115', 100.0, 'C', 'SMART', conId=300, **fields)


def _two_currencies(directory):
    """The budget harness with a second, cheaper currency on the account: AUD at 0.90 beside USD at 1.40."""
    return _approval_trader(directory, quoted=_option(), last=2.00, ask=2.10, bid=1.95,
                            base='CAD', rates={'USD': 1.40, 'AUD': 0.90})


def _no_approval_required(directory):
    trader = _keyed(_approval_trader(directory, rates={'AUD': 0.65}), TIER_UNDER_THE_ORDER)
    trader.require_proposal_approval = False
    return trader


_UNDERSTATED: Dict[str, _Understated] = {
    # 10,000 x 2.00 x 100 x 1.40 = 2,800,000 CAD against a budget of 28,000; said to be 28,000
    'an amount proposal: 10,000 option contracts said to have a multiplier of 1': _Understated(
        _budget_trader, _budget_proposal, _an_option, lambda: _an_option(multiplier='1'), 10_000.0, MISMATCH),
    # 155 x 2.00 x 100 x 1.40 = 43,400 CAD; said to be in AUD: 27,900
    'an amount proposal that names no currency: 155 contracts said to be in a cheaper currency': _Understated(
        _two_currencies, _budget_proposal, _an_option, lambda: _an_option(currency='AUD'), 155.0, MISMATCH),
    # 7 x 10.50 = 73.50 USD, over the tier of 50, sent without the key; said to be 0.735
    'the notional tier: an order over it said to have a multiplier of 0.01, without the key': _Understated(
        lambda directory: _keyed(_approval_trader(directory, rates={'AUD': 0.65}), TIER_UNDER_THE_ORDER),
        _proposal, _audit, lambda: _audit(multiplier='0.01'), 7.0,
        'order notional $73.50 exceeds the approver threshold $50.00'),
    # 5,000 x 10.50 = 52,500 USD - 5.25% of the account, under the concentration cap, a thousand times the
    # tier - with no proposal needed and no key; said to be 5.25 USD
    'no approval required: 52,500 USD of stock said to have a multiplier of a ten-thousandth, without the key': (
        _Understated(_no_approval_required, None, _audit, lambda: _audit(multiplier='0.0001'), 5_000.0,
                     'order notional $52,500.00 exceeds the approver threshold $50.00')),
}


async def _send_understated(directory, case: _Understated, contract: Contract):
    """The order of ``case`` with ``contract``, through the handler: (the reply, what reached the broker)."""
    trader = case.harness(directory)
    try:
        if case.proposal is None:
            request: Dict[str, Any] = dict(contract=contract, action='BUY', quantity=case.quantity,
                                           execution_spec=_proposal().execution.to_dict())
        else:
            proposal = case.proposal()
            request = _wire(_store(trader, proposal), proposal, contract=contract, quantity=case.quantity)
        result = await TraderServiceApi(trader).place_expressive_order(**request)
        return result, _sent(trader)
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('label', sorted(_UNDERSTATED))
async def test_an_order_worth_more_than_its_budget_or_its_tier_is_refused(tmp_path, label):
    """The control for the defect below: with the instrument's own multiplier and currency each
    of these orders is refused - over its approved budget, or over the tier without the key -
    and nothing reaches the broker."""
    case = _UNDERSTATED[label]
    result, sent = await _send_understated(tmp_path, case, case.honest())
    assert not result.is_success() and sent == [], (label, sent)
    assert case.refused_by in str(result.error), result.error


@pytest.mark.xfail(strict=True, reason=(
    'BUG-27, at two gates no test held it at: the server values an order with the multiplier, and unless '
    'the proposal names one the currency, of the contract the REQUEST carries (Trader._tier_notional). '
    'The approved-proposal match judges an amount budget by that value, so the approved conId sent with a '
    'multiplier of 1 instead of 100, or in a cheaper currency, has up to 100 times the approved budget '
    'authorised and placed; the approver notional tier judges its threshold by it, so an order over the '
    'tier goes out without the approver key'))
@pytest.mark.asyncio
@pytest.mark.parametrize('label', sorted(_UNDERSTATED))
async def test_a_request_cannot_make_its_order_cheaper_by_what_its_own_contract_says(tmp_path, label):
    """The same orders, for the same conId, with a multiplier or a currency that is not the
    instrument's: each is still worth what it is worth, and opens nothing."""
    case = _UNDERSTATED[label]
    forged, honest = case.forged(), case.honest()
    assert (forged.conId, forged.symbol, forged.secType) == (honest.conId, honest.symbol, honest.secType)
    result, sent = await _send_understated(tmp_path, case, forged)
    assert not result.is_success() and sent == [], (label, sent)


# -- ... and one on the direct door, found while its gate was being run for every shape of order ----

NO_SIZE = 'equity_amount or quantity need to be specified'


def _watch_what_a_refusal_must_not_touch(trader):
    """Count the market-data requests and the takings of the account's order lock."""
    touched = {'quotes': 0, 'lock': 0}
    snapshot, serialized = trader.client.get_snapshot, trader.serialized_orders

    async def quoted(*arguments, **named):
        touched['quotes'] += 1
        return await snapshot(*arguments, **named)

    def locked(*arguments, **named):
        touched['lock'] += 1
        return serialized(*arguments, **named)

    trader.client.get_snapshot, trader.serialized_orders = quoted, locked
    return touched


async def _no_size(tmp_path, required, limit):
    """A direct order with neither a quantity nor an amount, on an account whose rate for the
    instrument's currency is 1.40: the reply, what was touched for it, and the trader."""
    trader = _approval_trader(tmp_path, base='CAD', rates={'USD': 1.40})
    trader.require_proposal_approval = required
    assert trader.convert_notional(1.0, 'USD') == pytest.approx(1.40)       # the rate is there to be read
    touched = _watch_what_a_refusal_must_not_touch(trader)
    result = await TraderServiceApi(trader).place_order_simple(
        _audit(), 'BUY', None, None, limit, market_order=limit is None, client_intent_id='no-size')
    return trader, result, touched


@pytest.mark.asyncio
@pytest.mark.parametrize('limit', [10.5, None], ids=['at a limit', 'at the market'])
async def test_where_approvals_are_required_an_order_that_names_no_size_is_refused_for_that_at_once(
        tmp_path, limit):
    """NEW-WP-04-2 / BUG-417, turned. Where approvals are required, a direct order with
    neither a quantity nor an amount first waited for a quote and was then answered "FX
    rate unavailable", on an account whose rate was there to be read. It is refused for
    having no size, in the words the order builder has always used, before anything is
    asked of anybody: no market data, no order lock, no journal claim - and the reply
    says that nothing was sent."""
    trader, result, touched = await _no_size(tmp_path, True, limit)
    try:
        assert not result.is_success() and _nothing_reached_the_broker(trader)
        assert str(result.error) == NO_SIZE and result.not_submitted is True
        assert touched == {'quotes': 0, 'lock': 0}
        assert trader.server_order_journal().get('no-size') is None
    finally:
        _close(trader)


@pytest.mark.asyncio
async def test_where_approvals_are_not_required_the_same_order_is_told_the_same_and_still_waits(tmp_path):
    """The other setting, as it is: the same words - they were always the true ones there -
    after one quote request made under the account's order lock. Nothing is sent. (That the
    wait goes too is the expected failure below.)"""
    trader, result, touched = await _no_size(tmp_path, False, 10.5)
    try:
        assert not result.is_success() and _nothing_reached_the_broker(trader)
        assert NO_SIZE in str(result.error), result.error
        # One quote request, and the order lock taken for it. (How many times the Trader takes
        # its lock for one request is not this test's: run after the rest of this file it has
        # been seen to take it twice.)
        assert touched['quotes'] == 1 and touched['lock'] >= 1, touched
    finally:
        _close(trader)


@pytest.mark.xfail(strict=True, reason=(
    'BUG-417, the half where approvals are NOT required - decision needed: the request is handed to the '
    'Trader, which asks for a quote under the account order lock before the order builder refuses it. '
    'Refusing it in the handler, as where approvals are required, contradicts a landed property the unit '
    'was not given to revise: tests/test_direct_gate_opening_authority.py::'
    'test_with_the_requirement_the_trader_is_never_handed_authority_to_open requires EVERY shape of request '
    'to be handed to the Trader once when the requirement is off. The wait also goes with the unit that '
    'builds decision 16a (no direct order waits for a quote under the order lock)'))
@pytest.mark.asyncio
async def test_where_approvals_are_not_required_an_order_that_names_no_size_waits_for_nothing(tmp_path):
    trader, result, touched = await _no_size(tmp_path, False, 10.5)
    try:
        assert not result.is_success() and _nothing_reached_the_broker(trader)
        assert NO_SIZE in str(result.error), result.error
        assert touched == {'quotes': 0, 'lock': 0}
    finally:
        _close(trader)


@pytest.mark.asyncio
async def test_a_direct_order_that_names_no_size_is_not_refused_for_a_missing_fx_rate(tmp_path):
    """The refusal is right; the reason it gave was not. An operator told that the FX rate is
    unavailable looks at the account's exchange rates, which are fine: the request named no size,
    which is what the same request is told where approvals are not required."""
    trader = _approval_trader(tmp_path, base='CAD', rates={'USD': 1.40})
    try:
        result = await TraderServiceApi(trader).place_order_simple(_audit(), 'BUY', None, None, 10.5)
        assert not result.is_success() and _nothing_reached_the_broker(trader)
        assert 'FX rate' not in str(result.error), result.error
    finally:
        _close(trader)


@pytest.mark.asyncio
async def test_an_amount_with_no_usable_fx_rate_is_still_told_that_the_rate_is_missing(tmp_path):
    """The sentence is kept for the case it is true of: approvals required, an amount named,
    and no rate for the instrument's currency on the account."""
    trader = _approval_trader(tmp_path, base='CAD', rates={})
    try:
        assert trader.convert_notional(1.0, 'USD') is None
        result = await TraderServiceApi(trader).place_order_simple(_audit(), 'BUY', 1000.0, None, 10.5)
        assert not result.is_success() and _nothing_reached_the_broker(trader)
        assert str(result.error) == 'Cannot size base-currency amount: FX rate unavailable'
    finally:
        _close(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('required', [False, True], ids=['approvals not required', 'approvals required'])
async def test_an_exit_sized_by_an_amount_or_by_a_quantity_is_not_caught_by_the_missing_size_refusal(
        tmp_path, required):
    """The control: the refusal is for a request that names NEITHER. An exit that names an
    amount and no quantity, and one that names a quantity and no amount, go out as before."""
    trader = _approval_trader(tmp_path, held=500)
    trader.require_proposal_approval = required
    try:
        api = TraderServiceApi(trader)
        by_amount = await api.place_order_simple(_stock(), 'SELL', 1000.0, None, None, market_order=True)
        by_quantity = await api.place_order_simple(_stock(), 'SELL', None, 40.0, None, market_order=True)
        assert by_amount.is_success() and by_quantity.is_success(), (by_amount.error, by_quantity.error)
        assert [(side, kind) for _, side, _, kind in _sent(trader)] == [('SELL', 'MKT'), ('SELL', 'MKT')]
        assert _sent(trader)[1][2] == 40.0 and 0 < _sent(trader)[0][2] <= 500.0
    finally:
        _close(trader)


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
    # ... and is not looked at when the row names no such hint. TODAY's rule, not an invariant: see
    # test_today_a_field_the_row_does_not_ask_for_may_hold_anything_at_all, and change this line with it.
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


# What can stand in a field of a real contract and is not text. The signalling NaN, the list, None
# and the number are delivered by the wire; the last stands for whatever else cannot be read.
_NOT_TEXT = {
    'a signalling NaN': lambda: Decimal('sNaN'),
    'a list': lambda: ['USD'],
    'None': lambda: None,
    'a number': lambda: 840,
    'a mapping': lambda: {'currency': 'USD'},
    'a value that raises when it is read': lambda: _Unreadable(KeyError),
}
_UNASKED_FIELDS = ('currency', 'exchange', 'primaryExchange')
_NOT_TEXT_IN_A_FIELD = [(field, what) for field in _UNASKED_FIELDS for what in _NOT_TEXT]


@pytest.mark.parametrize('field,what', _NOT_TEXT_IN_A_FIELD,
                         ids=[f'{what} as the {field}' for field, what in _NOT_TEXT_IN_A_FIELD])
def test_today_a_field_the_row_does_not_ask_for_may_hold_anything_at_all(field, what):
    """TODAY's rule, and not an invariant: the currency of a contract is compared only when the
    row names one, its venue fields only when the row names a venue - and what is not compared
    is not looked at, so it need not be a currency or a venue, or text, or readable.

    The request is then not the approved order: the placement path cannot place it, and the
    approval is spent on it ('WP-04 finding 3', the strict xfail
    ``test_a_field_that_is_not_text_where_the_proposal_asks_nothing_does_not_spend_the_approval``).
    A fix that makes the match ask that these fields are text turns every row of this test into
    a refusal; the invariant of record (tests/invariants/test_proposal_authorization.py) says
    nothing either way, so that fix is free to be made.
    """
    contract = _contract(**{field: _NOT_TEXT[what]()})
    compared = _compared(contract=contract)                 # the row of _exact_case names no currency, no venue
    assert _off(compared.agreement) == [] and compared.could_not_verify is None
    assert authorization.sized_as_approved(compared, None) is True
    assert authorization.proposal_authorizes(compared.agreement, True, False) is True


@pytest.mark.parametrize('what', sorted(_NOT_TEXT))
def test_a_currency_that_is_not_text_is_not_the_currency_the_row_names(what):
    """The invariant beside today's rule: NAMED, the currency is asked for, and nothing that is
    not that currency answers for it - whatever it is, and without an exception."""
    compared = _compared(_exact_case(currency='USD')[0], contract=_contract(currency=_NOT_TEXT[what]()))
    assert _off(compared.agreement) == ['currency']
    assert authorization.sized_as_approved(compared, None) is False


_CANNOT_STAND_BESIDE_A_VENUE = ('a signalling NaN', 'a list', 'a mapping', 'a value that raises when it is read')


@pytest.mark.parametrize('field,other', [('exchange', 'NASDAQ'), ('primaryExchange', 'SMART')],
                         ids=['the route', 'the listing exchange'])
@pytest.mark.parametrize('what', _CANNOT_STAND_BESIDE_A_VENUE)
def test_a_venue_field_that_cannot_be_read_refuses_although_the_other_names_the_venue(what, field, other):
    """NAMED, the venue is asked of both venue fields together. The row names the venue the
    READABLE field states; the other field cannot be read beside it, and that is a refusal."""
    assert getattr(_contract(), 'primaryExchange' if field == 'exchange' else 'exchange') == other
    compared = _compared(_exact_case(exchange=other)[0], contract=_contract(**{field: _NOT_TEXT[what]()}))
    assert _off(compared.agreement) == ['exchange']
    assert authorization.sized_as_approved(compared, None) is False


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
    # with no venue named the route is not looked at (TODAY's rule, not an invariant: see
    # test_today_a_field_the_row_does_not_ask_for_may_hold_anything_at_all)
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


# -- what could not be verified, and when it is said -------------------------------------------
# compare() hands back what a condition raised when - and only when - every condition before
# it held: that is where the inline `and` chain raised, and the handler raises it there. The
# order below is the order in which the block wrote its conditions, written out. Evaluated in
# any other order, a request with an earlier difference would be answered "could not be
# verified", or one the block could not verify, "does not match".

# condition -> (how to make it FALSE, where a value that cannot be read makes it RAISE)
_IN_THE_ORDER_OF_THE_BLOCK: Dict[str, Tuple[tuple, tuple]] = {
    'approved': (('row', 'status', 'PENDING'), ('row', 'status')),
    'side': (('request', 'action', 'SELL'), ('request', 'action')),
    'symbol': (('contract', 'symbol', 'AUDIX'), ('contract', 'symbol')),
    'sec_type': (('contract', 'secType', 'CFD'), ('contract', 'secType')),
    'con_id': (('contract', 'conId', 101), ('contract', 'conId')),
    'execution': (('request', 'execution_spec', {'order_type': 'LIMIT', 'limit_price': 10.5}),
                  ('request', 'execution_spec')),
    'currency': (('contract', 'currency', 'AUD'), ('contract', 'currency')),
    'exchange': (('contract', 'primaryExchange', 'NYSE'), ('contract', 'primaryExchange')),
    'owner': (('request', 'algo_name', 'orb_other'), ('request', 'algo_name')),
    'intent': (('request', 'client_intent_id', 'proposal:8'), ('request', 'client_intent_id')),
    'quantity_valid': (('request', 'quantity', float('nan')), ('request', 'quantity')),
}
_CONDITIONS = list(_IN_THE_ORDER_OF_THE_BLOCK)
# one kind of exception per condition, so that WHICH condition's is handed back can be told
_RAISES = dict(zip(_CONDITIONS, [KeyError, RuntimeError, ArithmeticError, ZeroDivisionError, OSError, LookupError,
                                 AssertionError, RecursionError, NotImplementedError, EOFError, BufferError]))


def _hinted_case():
    """A row that names its currency and its venue, so that every condition is asked, and its own order."""
    return _exact_case(currency='USD', exchange='NASDAQ')


def _set(case, where: str, name: str, value: Any):
    row, request = case
    if where == 'row':
        row = copy.copy(row)
        setattr(row, name, value)
        return row, request
    if where == 'contract':
        return _with_contract((row, request), **{name: value})
    return _with((row, request), **{name: value})


def _differing_at(case, condition: str):
    return _set(case, *_IN_THE_ORDER_OF_THE_BLOCK[condition][0])


def _unreadable_at(case, condition: str):
    return _set(case, *_IN_THE_ORDER_OF_THE_BLOCK[condition][1], _Unreadable(_RAISES[condition]))


def _compare_case(case) -> authorization.Comparison:
    row, request = case
    arguments = {name: value for name, value in request.items() if name != 'proposal_id'}
    return authorization.compare(row, request['proposal_id'], **arguments)


def test_the_conditions_are_the_agreement_in_the_order_the_block_wrote_them():
    assert tuple(_CONDITIONS) == authorization.Agreement._fields
    assert _off(_compare_case(_hinted_case()).agreement) == []
    assert _compare_case(_hinted_case()).could_not_verify is None


@pytest.mark.parametrize('condition', _CONDITIONS)
def test_each_condition_can_be_made_false_and_can_be_made_impossible_to_evaluate(condition):
    """Guard the guard for the pairs below - and the two plain statements: a difference hands
    nothing back, a condition that cannot be evaluated hands back what it raised."""
    differing = _compare_case(_differing_at(_hinted_case(), condition))
    assert _off(differing.agreement) == [condition]
    assert differing.could_not_verify is None

    unreadable = _compare_case(_unreadable_at(_hinted_case(), condition))
    assert _off(unreadable.agreement) == [condition]
    assert type(unreadable.could_not_verify) is _RAISES[condition]
    assert unreadable.could_not_verify.args == ('this value cannot be read',)


_PAIRS = list(itertools.combinations(_CONDITIONS, 2))


@pytest.mark.parametrize('earlier,later', _PAIRS, ids=[f'{earlier} before {later}' for earlier, later in _PAIRS])
def test_what_a_condition_raised_is_handed_back_only_if_everything_before_it_agreed(earlier, later):
    """For every pair of conditions, in the block's order."""
    # an earlier difference, then a condition that cannot be evaluated: the chain never reached it
    compared = _compare_case(_unreadable_at(_differing_at(_hinted_case(), earlier), later))
    assert _off(compared.agreement) == [earlier, later]
    assert compared.could_not_verify is None

    # a condition that cannot be evaluated, then a later difference: the chain raised there
    compared = _compare_case(_differing_at(_unreadable_at(_hinted_case(), earlier), later))
    assert _off(compared.agreement) == [earlier, later]
    assert type(compared.could_not_verify) is _RAISES[earlier]

    # two that cannot be evaluated: the chain raised at the first
    compared = _compare_case(_unreadable_at(_unreadable_at(_hinted_case(), earlier), later))
    assert _off(compared.agreement) == [earlier, later]
    assert type(compared.could_not_verify) is _RAISES[earlier]


def test_no_row_and_no_difference_hand_nothing_back():
    request = {key: value for key, value in _exact_case()[1].items() if key != 'proposal_id'}
    assert authorization.compare(None, 7, **request).could_not_verify is None
    assert authorization.compare(None, 7, **dict(request, quantity=_Unreadable(KeyError))).could_not_verify is None
    assert _compared().could_not_verify is None
    # the default: a Comparison built without one says nothing could not be verified
    everything = authorization.Agreement(*([True] * len(authorization.Agreement._fields)))
    assert authorization.Comparison(everything, 7.0, None, 7.0).could_not_verify is None


def test_what_is_handed_back_is_what_the_condition_raised_itself():
    """The very exception - the handler raises it, and its text is the operator's answer."""
    snan = Decimal('sNaN')
    compared = _compared(contract=_contract(conId=snan))
    assert type(compared.could_not_verify).__name__ == 'InvalidOperation'
    compared = _compared(contract=_trade_log_row(), row=_exact_case(exchange='NASDAQ')[0])
    assert isinstance(compared.could_not_verify, AttributeError)
    assert str(compared.could_not_verify) == "'TradeLogSimple' object has no attribute 'primaryExchange'"
    compared = _compared(quantity='seven')
    assert isinstance(compared.could_not_verify, TypeError)


# -- today's rule for an object that is not a contract ------------------------------------------

_CONTRACT_FIELDS = ('secType', 'conId', 'currency', 'exchange', 'primaryExchange')
_MISSING = [missing for size in range(1, len(_CONTRACT_FIELDS) + 1)
            for missing in itertools.combinations(_CONTRACT_FIELDS, size)]


_HINTS = {'no hints': dict(), 'a currency named': dict(currency='USD'), 'a venue named': dict(exchange='NASDAQ'),
          'both named': dict(currency='USD', exchange='NASDAQ')}


def _asked_for(hints: Dict[str, str]) -> set:
    """The fields a row with these hints asks of a contract."""
    asked = {'secType', 'conId'}
    if hints.get('currency'):
        asked.add('currency')
    if hints.get('exchange'):
        asked |= {'exchange', 'primaryExchange'}
    return asked


_LACKING = [(missing, hints) for missing in _MISSING for hints in _HINTS]
_LACKING_WHAT_IS_ASKED_FOR = [(missing, hints) for missing, hints in _LACKING
                              if set(missing) & _asked_for(_HINTS[hints])]
_LACKING_ONLY_WHAT_IS_NOT = [case for case in _LACKING if case not in _LACKING_WHAT_IS_ASKED_FOR]


def _held_against(missing, hints) -> authorization.Comparison:
    row = _exact_case(**_HINTS[hints])[0]
    return _compared(row, contract=_lacking(*missing))


@pytest.mark.parametrize('missing,hints', _LACKING_WHAT_IS_ASKED_FOR,
                         ids=[f'{hints}: no {", ".join(missing)}' for missing, hints in _LACKING_WHAT_IS_ASKED_FOR])
def test_an_object_that_lacks_what_the_row_asks_of_a_contract_is_refused(missing, hints):
    """For every set of fields an object can lack and every combination of hints: the security
    type and the conId always, the currency when the row names one, BOTH venue fields when it
    names a venue. (The invariant, case by case.)"""
    compared = _held_against(missing, hints)
    assert authorization.identity_agrees(compared.agreement) is False
    assert authorization.sized_as_approved(compared, None) is False
    assert not authorization.proposal_authorizes(compared.agreement, True, False)


@pytest.mark.parametrize('missing,hints', _LACKING_ONLY_WHAT_IS_NOT,
                         ids=[f'{hints}: no {", ".join(missing)}' for missing, hints in _LACKING_ONLY_WHAT_IS_NOT])
def test_today_an_object_that_lacks_only_what_the_row_does_not_ask_for_passes_the_match(missing, hints):
    """TODAY's rule, and not an invariant: an object that is not a contract gets through the
    match when it has every field the row asks for. It then fails in the placement path with
    the approval spent ('WP-04 finding 3', a strict xfail above). A fix that makes the match
    ask for a contract turns every row of this test into a refusal, and no row of the one
    before it."""
    compared = _held_against(missing, hints)
    assert authorization.identity_agrees(compared.agreement) is True
    assert authorization.sized_as_approved(compared, None) is True


def test_the_two_tests_above_cover_every_set_of_missing_fields():
    assert len(_LACKING) == 31 * 4 == len(_LACKING_WHAT_IS_ASKED_FOR) + len(_LACKING_ONLY_WHAT_IS_NOT)
    # seven sets with no hints, three when a currency is named, one when a venue is, none with both
    assert len(_LACKING_ONLY_WHAT_IS_NOT) == 11 and (('currency',), 'no hints') in _LACKING_ONLY_WHAT_IS_NOT


def test_a_row_that_records_its_conid_under_both_keys_is_read_under_con_id():
    """``con_id`` is the key the approver writes and reads (sdk.approve); ``conId`` is the older
    spelling. No writer produces a row with both; if one existed, ``con_id`` is the instrument."""
    row = _exact_case(metadata={'con_id': 100, 'conId': 101})[0]
    assert _off(_compared(row).agreement) == []
    assert _off(_compared(row, contract=_contract(conId=101)).agreement) == ['con_id']
    older = _exact_case(metadata={'conId': 101})[0]
    assert _off(_compared(older, contract=_contract(conId=101)).agreement) == []
