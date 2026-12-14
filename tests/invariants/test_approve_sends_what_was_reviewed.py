"""Invariant of record: what approve sends is what was reviewed.

A proposal is reviewed through its TRUSTED block
(``MMR.proposal_detail(id)['trusted']``): the instrument, the side, the size
and the execution spec. Everything else on the row - reasoning, thesis, source
and the WHOLE metadata dict - is labelled UNTRUSTED: it is supplied by the
proposer and any writer of the store can merge into it while the row is
PENDING. The harm this file forbids is an order that differs from the one the
reviewer approved:

  * a different INSTRUMENT (another conId than the reviewed symbol's);
    a listing on another VENUE, in another CURRENCY or of another security
    TYPE than the block showed;
  * a different SIDE;
  * a different SIZE (not the reviewed quantity; more than the reviewed amount);
  * a different ORDER (limit price, exit legs, time in force);

and, because approval is retried after a lost reply, a retry that sends
anything other than what the first attempt sent.

Driven through the real ``MMR.propose`` / ``MMR.approve`` / ``proposal_detail``
and a real ``ProposalStore`` on a temporary DuckDB file; only the RPC transport
is replaced (``tests/approve_pipeline_fakes.py``), and it records every request
that leaves the SDK for the trader. The server is deliberately absent: with
``require_proposal_approval`` off (the code default and the shipped template)
it consults no proposal at all, so the SDK is the only place these properties
can hold.

Three statements are FALSE today and are pinned ``xfail(strict=True)``:
approval trades ``metadata['con_id']`` instead of the reviewed symbol
(BUG-07), the review block omits fields the order is built from (BUG-07), and
a retry is rebuilt from metadata that may have changed since the first attempt
(NEW-WP-09-1: found while writing this file, not in the gap register; what
each key does on its own is section 7). A fourth was
repaired on 2026-12-11 and has held since: approval read
``metadata['submission_quantity']`` ahead of the reviewed quantity (BUG-06;
section 2). The counterexamples are pinned as explicit examples.
"""
from __future__ import annotations

import contextlib
import copy
import dataclasses
import itertools
from fractions import Fraction

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st
from hypothesis import assume

from approve_pipeline_fakes import (
    AAPL_CALL, AMD, BHP, BHP_ADR, CATALOGUE, ES_FUTURE, FX, NVDA, SHOP, Instrument, Quote, RecordingRpc, make_sdk,
    quote_each_listing, sent,
)
from approve_pipeline_fakes import executor_proposal
from trader import sdk as sdk_module
from trader.trading.position_sizing import PositionSizingConfig
from trader.trading.proposal import ExecutionSpec

LAST = Quote().last            # the quote every instrument trades at in this file

_SETTINGS = settings(max_examples=40, deadline=None,
                     suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])


@pytest.fixture(scope='module')
def store_path(tmp_path_factory):
    """One proposal store for the module: every example adds its own rows."""
    return str(tmp_path_factory.mktemp('reviewed') / 'proposals.duckdb')


# --------------------------------------------------------------------------
# Generators
# --------------------------------------------------------------------------

instruments = st.sampled_from(CATALOGUE)
sides = st.sampled_from(['BUY', 'SELL'])
quantities = st.one_of(
    st.integers(min_value=1, max_value=50_000).map(float),
    st.floats(min_value=0.001, max_value=50_000, allow_nan=False, allow_infinity=False))


def _cents(value: float) -> float:
    return round(value, 2)


@st.composite
def execution_specs(draw, side: str) -> ExecutionSpec:
    """A spec propose accepts: every exit leg on its own side of the entry."""
    order_type = draw(st.sampled_from(['MARKET', 'LIMIT']))
    limit = draw(st.floats(min_value=5, max_value=900).map(_cents)) if order_type == 'LIMIT' else None
    entry = limit if limit is not None else LAST           # a MARKET entry is judged against the quote
    below = _cents(entry * draw(st.floats(min_value=0.05, max_value=0.9)))
    above = _cents(entry * draw(st.floats(min_value=1.1, max_value=3.0)))
    stop, target = (below, above) if side == 'BUY' else (above, below)
    exits = ['NONE', 'BRACKET', 'STOP_LOSS'] + (['TRAILING_STOP'] if order_type == 'LIMIT' else [])
    exit_type = draw(st.sampled_from(exits))
    fields: dict = dict(order_type=order_type, limit_price=limit, exit_type=exit_type)
    if exit_type == 'BRACKET':
        fields.update(take_profit_price=target, stop_loss_price=stop)
    elif exit_type == 'STOP_LOSS':
        fields.update(stop_loss_price=stop)
    elif exit_type == 'TRAILING_STOP':
        if draw(st.booleans()):
            fields.update(trailing_stop_percent=_cents(draw(st.floats(min_value=0.25, max_value=40))))
        else:
            fields.update(trailing_stop_amount=_cents(entry * draw(st.floats(min_value=0.02, max_value=0.5))))
    tif = draw(st.sampled_from(['DAY', 'GTC', 'GTD']))
    fields.update(tif=tif, good_till_date='20261231 16:00:00' if tif == 'GTD' else None,
                  outside_rth=draw(st.booleans()), allow_overnight=draw(st.booleans()))
    spec = ExecutionSpec(**fields)
    assert spec.validate(action=side, reference_price=LAST) == [], 'the generator must emit valid specs'
    return spec


# (side, a spec that is valid for that side)
sided_specs = sides.flatmap(lambda side: st.tuples(st.just(side), execution_specs(side)))


# Keys a proposer may legitimately attach. None of them is one approve reads.
_NOTES = st.dictionaries(
    st.sampled_from(['note', 'batch', 'ticket', 'screen', 'risk_level', 'bar_ts']),
    st.one_of(st.text(max_size=12), st.integers(-5, 5), st.floats(-1, 1), st.booleans(),
              st.lists(st.integers(0, 9), max_size=3)),
    max_size=3)
_OWNERS = st.sampled_from(['orb_amd', 'vwap_reclaim', 'rebalance:s2p', 'llm'])
_INTENTS = st.sampled_from(['orb_amd:open:7c1', 'vwap_reclaim:close:02', 'batch-2026-12-10/3'])


@st.composite
def forged_metadata(draw, *, must_have: str) -> dict:
    """Any metadata dict a proposer could write, with ``must_have`` among its keys.

    Drawn over the four keys approve reads from the blob today - the quantity
    to submit, the conId to trade, the owner label and the intent id - plus
    free-form notes.
    """
    metadata = dict(draw(_NOTES))
    if must_have == 'submission_quantity' or draw(st.booleans()):
        metadata['submission_quantity'] = draw(quantities)
    if must_have == 'con_id' or draw(st.booleans()):
        key = draw(st.sampled_from(['con_id', 'conId']))
        metadata[key] = draw(instruments).con_id
    if draw(st.booleans()):
        metadata['strategy'] = draw(_OWNERS)
    if draw(st.booleans()):
        metadata['client_intent_id'] = draw(_INTENTS)
    return metadata


def _base_cost(request: dict, instrument, price: float = LAST) -> Fraction:
    """What the order sent costs at ``price``, in the account's currency."""
    return (Fraction(request['quantity']) * Fraction(price) * Fraction(FX[instrument.currency])
            * Fraction(instrument.unit))


_SLACK = 1 + Fraction(1, 10**9)       # binary floating point in the sizing, nothing more


def _propose(sdk, instrument, side, *, metadata=None, **size):
    """propose() for one listing. A refusal at the door is a legitimate fix:
    then nothing is stored and nothing can be sent."""
    try:
        proposal_id, _, _ = sdk.propose(instrument.symbol, side, metadata=metadata, **size, **instrument.hints)
    except ValueError:
        return None
    return proposal_id


# --------------------------------------------------------------------------
# 1. The order sent is the order shown for review (true today)
# --------------------------------------------------------------------------

# The execution fields the TRUSTED block showed when this property was written.
# (allow_overnight was sent and not shown; it is shown since unit U06, and the
# structural property further down holds the block to EVERY field that is sent.)
_SHOWN_EXECUTION_FIELDS = ('order_type', 'limit_price', 'exit_type', 'take_profit_price', 'stop_loss_price',
                           'trailing_stop_percent', 'trailing_stop_amount', 'tif', 'outside_rth',
                           'good_till_date')


_PINS = ['resolved by propose', 'pinned by the caller', 'pinned by the caller, no venue hints']


@_SETTINGS
@example(instrument=BHP_ADR, sided_spec=('SELL', ExecutionSpec()), quantity=15.0, notes={},
         pin='pinned by the caller, no venue hints')
@given(instrument=instruments, sided_spec=sided_specs, quantity=quantities, notes=_NOTES,
       pin=st.sampled_from(_PINS))
def test_the_order_sent_is_the_order_shown_for_review(store_path, instrument, sided_spec, quantity, notes, pin):
    """For ALL instruments, sides, quantities and execution specs: one request
    leaves the SDK, and its instrument, side, size and execution spec are the
    ones the TRUSTED block showed before approval.

    The conId is pinned either by propose (resolved from the symbol and its
    hints) or by the caller with the listing's own conId - the shape the
    AutoExecutor uses, which must keep working. The third case gives no
    exchange or currency at all: for the two listings that share the ticker
    BHP only the pinned conId says which one, and that one is traded.
    """
    side, spec = sided_spec
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    metadata = dict(notes)
    naming = dict(instrument.hints)
    if pin != 'resolved by propose':
        metadata['con_id'] = instrument.con_id
    if pin == 'pinned by the caller, no venue hints':
        naming = dict(sec_type=instrument.sec_type)
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, quantity=quantity, execution=spec,
                                    metadata=metadata, **naming)
    trusted = sdk.proposal_detail(proposal_id)['trusted']

    reply = sdk.approve(proposal_id)

    assert reply.is_success(), reply.error
    (request,) = sent(rpc)
    assert request['contract'].symbol == trusted['symbol'] == instrument.symbol
    assert request['contract'].conId == instrument.con_id, 'the listing the reviewed symbol and hints name'
    assert request['contract'].secType == trusted['sec_type']
    assert request['action'] == trusted['action'] == side
    assert request['quantity'] == trusted['quantity'] == quantity
    for name in _SHOWN_EXECUTION_FIELDS:
        assert request['execution_spec'].get(name) == trusted[name], name
    assert request['proposal_id'] == proposal_id
    # The venue and the currency. What the proposal named is what the TRUSTED
    # block shows; and whatever the block shows is true of the contract that
    # leaves - it is on that venue (as its route or as its listing exchange)
    # and in that currency. (What the block shows for a proposal that named
    # neither is not specified here; the pinned conId then says which listing.)
    contract = request['contract']
    if naming.get('exchange'):
        assert trusted['exchange'] == naming['exchange']
    if naming.get('currency'):
        assert trusted['currency'] == naming['currency']
    assert contract.currency == instrument.currency
    if trusted['currency']:
        assert contract.currency == trusted['currency']
    if trusted['exchange']:
        assert trusted['exchange'] in (contract.exchange, contract.primaryExchange)
    # The execution spec that leaves is, field for field, the one that was
    # proposed - including allow_overnight, which the loop above does not
    # compare (the structural property further down does).
    assert request['execution_spec'] == spec.to_dict()


@_SETTINGS
@example(instrument=BHP, side='BUY', amount=100_000.0, notes={})
@example(instrument=ES_FUTURE, side='SELL', amount=1_000_000.0, notes={'batch': 'hedge'})
@example(instrument=AAPL_CALL, side='BUY', amount=20_000.0, notes={})
@given(instrument=instruments, side=sides,
       amount=st.floats(min_value=20_000, max_value=2_000_000).map(_cents), notes=_NOTES)
def test_the_amount_shown_for_review_is_the_budget_that_is_spent(store_path, instrument, side, amount, notes):
    """For ALL amount proposals: the TRUSTED block shows the amount that was
    proposed, and the order approval sends is sized from THAT figure: at the
    last trade it costs no more than the amount shown, in the account's
    currency, and one more share or contract would not have fit. If the block
    shows a quantity as well, that is the quantity sent.

    A block that showed no amount, or another one, would have the reviewer
    approve a budget the order does not have. (How an amount becomes a size -
    the FX rate, the multiplier, which side of the quote - is the subject of
    ``test_approve_amount_sizing.py``; this is only that the figure reviewed
    is the figure sized.)
    """
    rpc = RecordingRpc()
    quote_each_listing(rpc, instrument, Quote())      # LAST is this listing's price, and no other's
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, amount=amount, metadata=dict(notes),
                                    **instrument.hints)
    trusted = sdk.proposal_detail(proposal_id)['trusted']
    assert trusted['amount'] == amount, 'the amount that was proposed is the amount shown'
    shown = Fraction(trusted['amount'])

    reply = sdk.approve(proposal_id)

    assert reply.is_success(), reply.error
    (request,) = sent(rpc)
    if trusted['quantity'] is not None:
        assert request['quantity'] == trusted['quantity'], 'a quantity was shown and another one was sent'
    assert _base_cost(request, instrument) <= shown * _SLACK, 'the order costs more than the amount shown'
    one_more = dict(request, quantity=request['quantity'] + 1)
    assert shown < _base_cost(one_more, instrument, Quote().ask) * _SLACK, (
        'the amount shown is not the amount the order was sized from')
    assert request['contract'].conId == instrument.con_id and request['action'] == side


# --------------------------------------------------------------------------
# 2. Nothing outside the reviewed fields changes how many (BUG-06)
# --------------------------------------------------------------------------

@_SETTINGS
@example(instrument=AMD, side='BUY', quantity=1.0, metadata={'submission_quantity': 5000}, when='at propose')
@example(instrument=NVDA, side='SELL', quantity=1.0, metadata={'submission_quantity': 777},
         when='merged while PENDING')
@given(instrument=instruments, side=sides, quantity=quantities,
       metadata=forged_metadata(must_have='submission_quantity'),
       when=st.sampled_from(['at propose', 'merged while PENDING']))
def test_no_metadata_changes_the_quantity_that_is_sent(store_path, instrument, side, quantity, metadata, when):
    """For ALL metadata dicts - supplied at propose or merged while the row is
    PENDING - the quantity sent is the reviewed quantity.

    Counterexamples (assessment probes B1, B1b; BUG-06, repaired 2026-12-11):
    quantity 1 with ``{'submission_quantity': 5000}`` at propose sent 5000; a
    later ``update_metadata(id, {'submission_quantity': 777})`` sent 777. The
    TRUSTED block said 1 both times.
    """
    metadata = {key: value for key, value in metadata.items() if key not in ('con_id', 'conId')}
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    proposal_id = _propose(sdk, instrument, side, quantity=quantity,
                           metadata=copy.deepcopy(metadata) if when == 'at propose' else None)
    if proposal_id is None:
        assert sent(rpc) == []
        return
    if when == 'merged while PENDING':
        sdk._proposal_store().update_metadata(proposal_id, copy.deepcopy(metadata))
    reviewed = sdk.proposal_detail(proposal_id)['trusted']['quantity']
    assert reviewed == quantity

    sdk.approve(proposal_id)

    assert [request['quantity'] for request in sent(rpc)] in ([], [reviewed])


@_SETTINGS
@example(instrument=AMD, side='BUY', amount=1000.0, forged=5000.0, when='at propose')
@given(instrument=instruments, side=sides,
       amount=st.floats(min_value=20_000, max_value=2_000_000).map(_cents),
       forged=st.floats(min_value=1, max_value=1e9, allow_nan=False),
       when=st.sampled_from(['at propose', 'merged while PENDING']))
def test_no_metadata_makes_an_amount_proposal_spend_more_than_its_amount(
        store_path, instrument, side, amount, forged, when):
    """For ALL amounts and ALL forged quantities: the order sent for an amount
    proposal costs no more than the reviewed amount in the account's currency.
    """
    metadata = {'submission_quantity': forged}
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    proposal_id = _propose(sdk, instrument, side, amount=amount,
                           metadata=dict(metadata) if when == 'at propose' else None)
    if proposal_id is None:
        assert sent(rpc) == []
        return
    if when == 'merged while PENDING':
        sdk._proposal_store().update_metadata(proposal_id, dict(metadata))
    assert sdk.proposal_detail(proposal_id)['trusted']['amount'] == amount

    sdk.approve(proposal_id)

    for request in sent(rpc):
        assert _base_cost(request, instrument) <= Fraction(amount) * _SLACK


# --------------------------------------------------------------------------
# 3. Nothing outside the reviewed fields changes which instrument (BUG-07)
# --------------------------------------------------------------------------

def _fields_the_other_listing_contradicts(reviewed, other) -> list:
    """Which of the fields the proposal STATES - its security type, its
    currency, its venue - the other listing is not."""
    venue = reviewed.hints['exchange']
    return [name for name, contradicted in (
        ('security type', other.sec_type != reviewed.sec_type),
        ('currency', other.currency != reviewed.currency),
        ('venue', venue not in (other.exchange, other.primary))) if contradicted]


# One venue, one security type, two currencies - two lines of one fund on the
# London exchange. Nothing but the currency tells these two apart (in the
# catalogue no two listings on one venue differ in currency).
VUSA = Instrument('VUSA', 104502304, exchange='LSE', primary='LSE', currency='GBP', valid_exchanges='SMART,LSE')
VUSD = Instrument('VUSD', 104502309, exchange='LSE', primary='LSE', currency='USD', valid_exchanges='SMART,LSE')
_LISTINGS = CATALOGUE + (VUSA, VUSD)

# Every ordered pair of catalogue listings in which the second contradicts
# something the first proposal states, and the two London lines both ways. Two
# pairs are left out: AMD and NVDA agree in type, currency and venue and differ
# only in the SYMBOL, which approval does not compare - BUG-07, pinned below.
_ANOTHER_LISTING = [(reviewed, other) for reviewed in CATALOGUE for other in CATALOGUE
                    if other is not reviewed and _fields_the_other_listing_contradicts(reviewed, other)]
_ANOTHER_LISTING += [(VUSA, VUSD), (VUSD, VUSA)]


def test_each_stated_field_alone_tells_two_listings_apart_somewhere_in_the_table():
    """The table below would prove less than it reads if, say, no pair differed
    in the currency ALONE: then the currency could stop being a requirement
    and every pair would still be refused for its venue. Each of the three
    fields is the only difference of at least one pair."""
    assert len(_ANOTHER_LISTING) == len(CATALOGUE) * (len(CATALOGUE) - 1) - 2 + 2
    alone = {tuple(_fields_the_other_listing_contradicts(reviewed, other)) for reviewed, other in _ANOTHER_LISTING}
    assert {('security type',), ('currency',), ('venue',)} <= alone
    assert _fields_the_other_listing_contradicts(AAPL_CALL, AMD) == ['security type']
    assert _fields_the_other_listing_contradicts(VUSA, VUSD) == ['currency']
    assert _fields_the_other_listing_contradicts(AMD, BHP_ADR) == ['venue']


@pytest.mark.parametrize('reviewed, other', _ANOTHER_LISTING, ids=[
    f'{reviewed.symbol}:{reviewed.sec_type}:{reviewed.hints["exchange"]} reviewed, conId of '
    f'{other.symbol}:{other.sec_type}:{other.hints["exchange"]}' for reviewed, other in _ANOTHER_LISTING])
def test_a_conid_of_a_listing_on_another_venue_in_another_currency_or_of_another_type_is_not_traded(
        store_path, reviewed, other):
    """For ALL pairs of listings where the second is on another venue, in
    another currency or of another security type than the proposal states -
    and both spellings of the key, both ways it can arrive: a proposal reviewed
    as the first never places an order in the second, whatever conId its
    metadata names. The stated venue, currency and type are requirements on
    the listing that is traded, not hints - each of them on its own.

    Exhaustive over the catalogue, plus two lines of one fund that differ in
    currency alone. The shapes that matter most: the two BHP listings (one
    ticker; Sydney in AUD, New York in USD) and an AAPL option whose metadata
    names a stock on the same route. Today nothing at all is sent for such a
    proposal; trading the REVIEWED listing would satisfy this property as well.
    """
    arrivals = itertools.product((('con_id', 'BUY'), ('conId', 'SELL')), ('at propose', 'merged while PENDING'))
    for (key, side), when in arrivals:
        rpc = RecordingRpc(catalogue=_LISTINGS)
        sdk = make_sdk(store_path, rpc)
        metadata = {key: other.con_id}
        proposal_id = _propose(sdk, reviewed, side, quantity=3.0,
                               metadata=dict(metadata) if when == 'at propose' else None)
        if proposal_id is None:
            assert sent(rpc) == []
            continue
        if when == 'merged while PENDING':
            sdk._proposal_store().update_metadata(proposal_id, dict(metadata))
        trusted = sdk.proposal_detail(proposal_id)['trusted']
        assert (trusted['symbol'], trusted['sec_type'], trusted['currency'], trusted['exchange']) == (
            reviewed.symbol, reviewed.sec_type, reviewed.currency, reviewed.hints['exchange'])

        reply = sdk.approve(proposal_id)

        traded = [request['contract'].conId for request in sent(rpc)]
        assert traded in ([], [reviewed.con_id]), (
            f"{key} {when}: reviewed as {reviewed.symbol} {reviewed.sec_type} on {reviewed.hints['exchange']} in "
            f'{reviewed.currency}; an order left for conId {traded} ({other.symbol} {other.sec_type} on '
            f"{other.hints['exchange']} in {other.currency})")
        if not traded:
            assert not reply.is_success(), 'nothing was sent and approval reported success'


@pytest.mark.xfail(strict=True, reason=(
    "BUG-07: approve trades metadata['con_id'] and never compares it with the reviewed symbol "
    '(sdk.py::MMR.approve; propose skips resolution when the caller supplies a conId, sdk.py::MMR.propose)'))
@_SETTINGS
@example(reviewed=AMD, other=NVDA, side='BUY', key='con_id', when='at propose')
@example(reviewed=NVDA, other=AMD, side='SELL', key='con_id', when='merged while PENDING')
@given(reviewed=instruments, other=instruments, side=sides, key=st.sampled_from(['con_id', 'conId']),
       when=st.sampled_from(['at propose', 'merged while PENDING']))
def test_no_metadata_changes_the_instrument_that_is_traded(store_path, reviewed, other, side, key, when):
    """For ALL pairs of listings: a proposal reviewed as one of them never
    places an order in the other, whatever conId its metadata names.

    Counterexample (assessment probe B2): ``propose('AAPL', 'BUY', quantity=1,
    metadata={'con_id': 100})`` is shown as AAPL and places BUY 1 in conId 100.
    Pinned here as AMD reviewed / NVDA traded, both ways the key can arrive.
    """
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    metadata = {key: other.con_id}
    proposal_id = _propose(sdk, reviewed, side, quantity=3.0,
                           metadata=dict(metadata) if when == 'at propose' else None)
    if proposal_id is None:
        assert sent(rpc) == []
        return
    if when == 'merged while PENDING':
        sdk._proposal_store().update_metadata(proposal_id, dict(metadata))
    trusted = sdk.proposal_detail(proposal_id)['trusted']
    assert (trusted['symbol'], trusted['sec_type'], trusted['currency']) == (
        reviewed.symbol, reviewed.sec_type, reviewed.currency)

    sdk.approve(proposal_id)

    assert [request['contract'].conId for request in sent(rpc)] in ([], [reviewed.con_id])


# Binding since remediation unit U06 (2026-12-13): propose writes its own keys
# into a copy of the dict it is handed. The strict xfail naming BUG-07 that
# stood here is gone; nothing else in the property changed.
@_SETTINGS
@example(first=AMD, second=NVDA, notes={'batch': 'monday-rebalance'})
@given(first=instruments, second=instruments, notes=_NOTES)
def test_a_metadata_dict_is_not_a_channel_between_two_proposals(store_path, first, second, notes):
    """For ALL pairs of listings and ALL metadata dicts: proposing the second
    listing with a dict that was already used for the first stores, and sends,
    exactly what proposing it with a fresh copy does.

    Counterexample (assessment probe E1, no forgery involved): one dict reused
    for 'AMD' then 'NVDA' - the NVDA proposal is shown as NVDA and places AMD.
    """
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    shared = copy.deepcopy(notes)
    sdk.propose(first.symbol, 'BUY', quantity=2.0, metadata=shared, **first.hints)
    reused, _, _ = sdk.propose(second.symbol, 'BUY', quantity=2.0, metadata=shared, **second.hints)
    control, _, _ = sdk.propose(second.symbol, 'BUY', quantity=2.0, metadata=copy.deepcopy(notes),
                                **second.hints)
    store = sdk._proposal_store()
    assert store.get(reused).metadata == store.get(control).metadata

    sdk.approve(reused)

    assert [request['contract'].conId for request in sent(rpc)] == [second.con_id]


# --------------------------------------------------------------------------
# 4. The review block shows every field the order is built from (BUG-07)
# --------------------------------------------------------------------------

# Binding since remediation unit U06 (2026-12-13): the TRUSTED block lists
# allow_overnight with every other field of the execution spec. The strict
# xfail naming BUG-07 that stood here is gone; nothing else in the property
# changed. (The next property - the block names the conId - still waits for
# the owner: decision N4 of the remediation plan.)
@_SETTINGS
@example(instrument=AMD, sided_spec=('BUY', ExecutionSpec(order_type='LIMIT', limit_price=41.5,
                                                         allow_overnight=True)))
@given(instrument=instruments, sided_spec=sided_specs)
def test_every_execution_field_that_is_sent_was_shown_for_review(store_path, instrument, sided_spec):
    """For ALL execution specs: each field of the spec the trader receives is in
    the TRUSTED block with the value that is sent. (Until remediation unit U06
    ``allow_overnight`` was sent and not shown; the pinned example is that case.)"""
    side, spec = sided_spec
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, quantity=5.0, execution=spec, **instrument.hints)
    trusted = sdk.proposal_detail(proposal_id)['trusted']

    sdk.approve(proposal_id)

    (request,) = sent(rpc)
    assert set(request['execution_spec']) <= {field.name for field in dataclasses.fields(ExecutionSpec)}
    for name, value in request['execution_spec'].items():
        assert name in trusted and trusted[name] == value, name


@pytest.mark.xfail(strict=True, reason=(
    'BUG-07: the TRUSTED block has no conId field, so a reviewer cannot see which listing '
    'approval will trade (sdk.py::MMR.proposal_detail)'))
@_SETTINGS
@example(instrument=BHP_ADR, side='SELL')
@given(instrument=instruments, side=sides)
def test_the_review_block_names_the_listing_that_is_traded(store_path, instrument, side):
    """For ALL listings: the conId the trader receives is stated in the TRUSTED
    block. Two listings share the ticker BHP here; only the conId tells them
    apart for certain."""
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, quantity=5.0, **instrument.hints)
    trusted = sdk.proposal_detail(proposal_id)['trusted']

    sdk.approve(proposal_id)

    (request,) = sent(rpc)
    assert trusted.get('con_id', trusted.get('conId')) == request['contract'].conId


# --------------------------------------------------------------------------
# 5. A retry sends the order the first attempt sent (true today)
# --------------------------------------------------------------------------

_LOST = st.sampled_from(['the reply is lost after the trader placed', 'the request never arrives'])


@_SETTINGS
@example(instrument=AMD, side='BUY', amount=1200.0, first_last=10.0, move=0.5,
         lost='the reply is lost after the trader placed')
@given(instrument=instruments, side=sides,
       amount=st.floats(min_value=200_000, max_value=5_000_000).map(_cents),
       first_last=st.floats(min_value=1, max_value=400).map(_cents),
       move=st.one_of(st.floats(min_value=0.3, max_value=0.7), st.floats(min_value=1.5, max_value=3.0)),
       lost=_LOST)
def test_a_retry_after_a_lost_reply_sends_the_order_that_was_first_sent(
        store_path, instrument, side, amount, first_last, move, lost):
    """For ALL amounts, prices and price moves: when the first submission is
    ambiguous (the reply is lost, or the request never arrives) and the market
    then moves, the retry carries the SAME instrument, side and quantity - an
    amount is sized once. At most one order reaches the broker.

    Re-sizing on the retry would send a different order under the same intent
    id: a second order of another size, or - with a trader that refuses the
    changed payload - a "never sent" record beside the live first order.
    """
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    rpc.quote = Quote(last=first_last, ask=_cents(first_last * 1.01), bid=_cents(first_last * 0.99))
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, amount=amount, **instrument.hints)
    if lost == 'the reply is lost after the trader placed':
        rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))
    else:
        rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')

    first = sdk.approve(proposal_id)

    assert not first.is_success() and not first.not_submitted
    (first_request,) = sent(rpc)
    assert first_request['quantity'] >= 1
    assert _base_cost(first_request, instrument, first_last) <= Fraction(amount) * _SLACK, (
        'sized from the amount at the first price')

    rpc.faults.clear()
    moved = _cents(first_last * move)
    rpc.quote = Quote(last=moved, ask=_cents(moved * 1.01), bid=_cents(moved * 0.99))
    sdk.approve(proposal_id, resume=True)

    first_request, retry = sent(rpc)
    for name in ('action', 'quantity', 'execution_spec', 'client_intent_id', 'proposal_id'):
        assert retry[name] == first_request[name], name
    assert retry['contract'].conId == first_request['contract'].conId == instrument.con_id
    assert len(rpc.trader.orders_for(proposal_id)) == 1


@pytest.mark.xfail(strict=True, reason=(
    'NEW-WP-09-1: found by WP-09, not in the gap register (the root of BUG-06 / BUG-07, on the '
    'resume path): a RETRY is rebuilt from the metadata blob, which any writer may change while the '
    'row is APPROVED. A merged client_intent_id makes the retry a NEW intent and the trader places '
    'a SECOND order; a merged strategy / submission_quantity / con_id makes it a different payload, '
    'whose refusal is filed FAILED / never sent beside the first order (sdk.py::MMR.approve)'))
@_SETTINGS
@example(instrument=BHP, merged={'client_intent_id': 'orb_bhp:open:other'})
@example(instrument=BHP, merged={'strategy': 'someone_else'})
@example(instrument=BHP, merged={'submission_quantity': 99.0})
@given(instrument=instruments, merged=forged_metadata(must_have='submission_quantity'))
def test_nothing_merged_into_the_metadata_changes_a_retry(store_path, instrument, merged):
    """For ALL metadata merged between an ambiguous first attempt and its
    retry: the retry is the SAME request under the SAME intent id, at most one
    order reaches the broker, and the proposal is not filed "never sent".

    Counterexamples (this package's probes; the real server behaves the same):
    the reply to BUY 40 BHP is lost after the trader placed it; ``update_
    metadata(id, {'client_intent_id': ...})``; ``approve(resume=True)`` -> a
    second BUY 40 under the new intent id, the row EXECUTED with only the
    second order id. With ``{'strategy': ...}`` instead -> "intent ID reused
    with a different account or payload" -> FAILED, flagged never-sent, one
    order at the broker.
    """
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, 'BUY', quantity=40.0, **instrument.hints)
    rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))
    assert not sdk.approve(proposal_id).is_success()
    assert len(rpc.trader.orders_for(proposal_id)) == 1

    sdk._proposal_store().update_metadata(proposal_id, copy.deepcopy(merged))
    retry_reply = sdk.approve(proposal_id, resume=True)

    row = sdk._proposal_store().get(proposal_id)
    assert len(rpc.trader.orders_for(proposal_id)) == 1, 'a second order was placed for one proposal'
    first, *retries = sent(rpc)
    for retry in retries:
        for name in ('action', 'quantity', 'execution_spec', 'algo_name', 'client_intent_id'):
            assert retry[name] == first[name], name
        assert retry['contract'].conId == first['contract'].conId
    assert retry_reply.not_submitted is False
    assert not (row.status in ('FAILED', 'REJECTED', 'EXPIRED') and not row.order_ids), (
        f'{row.status} with no order ids beside the order the first attempt placed')


@_SETTINGS
@given(instrument=instruments, side=sides, quantity=quantities,
       amount=st.floats(min_value=20_000, max_value=2_000_000).map(_cents))
def test_a_reviewed_quantity_is_sent_even_when_an_amount_is_also_set(
        store_path, instrument, side, quantity, amount):
    """For ALL proposals that state both: the reviewed quantity is the size.
    The amount does not re-size it at approval."""
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, quantity=quantity, amount=amount,
                                    **instrument.hints)
    assert sdk.proposal_detail(proposal_id)['trusted']['quantity'] == quantity

    sdk.approve(proposal_id)

    (request,) = sent(rpc)
    assert request['quantity'] == quantity


def test_the_catalogue_is_not_a_unit_fixture():
    """The properties above mean little over one USD stock: pin what they run on."""
    assert len({instrument.con_id for instrument in CATALOGUE}) == len(CATALOGUE) >= 7
    assert {instrument.unit for instrument in CATALOGUE} == {1.0, 50.0, 100.0}
    assert {instrument.currency for instrument in CATALOGUE} == {'USD', 'AUD', 'CAD'}
    assert all(FX[instrument.currency] != 1.0 for instrument in CATALOGUE)
    assert BHP.symbol == BHP_ADR.symbol and BHP.con_id != BHP_ADR.con_id
    assert {AAPL_CALL.sec_type, ES_FUTURE.sec_type, SHOP.sec_type} == {'OPT', 'FUT', 'STK'}
    assert Quote().bid < Quote().last < Quote().ask


# --------------------------------------------------------------------------
# 6. The ORDER that was reviewed, for every kind of proposal (true today)
# --------------------------------------------------------------------------
#
# Section 1 draws an execution spec for ONE kind of proposal: sized by a
# quantity, written by an operator, approved once. The other kinds pass through
# other lines of approve - an amount is turned into a size there, a strategy's
# proposal gets its owner label and its intent id there, a resume skips the
# claim - and at each of them the order could stop being the one that was
# reviewed without section 1 noticing: an amount proposal that leaves as a
# naked entry, a strategy's limit order that goes out at the market, a retry
# without its stop. The default spec cannot show any of it: with nothing to
# drop, it is the same dict whatever was dropped.

@pytest.fixture(scope='module')
def a_sizer_that_reads_no_local_configuration():
    """A proposal that states neither a quantity nor an amount lets the
    position sizer choose the amount when it is written. The sizer's two
    configuration loaders read ``~/.config/mmr``; for this module they answer
    with fixed values, large enough for one contract of anything in the
    catalogue at any price drawn below."""
    config = PositionSizingConfig(base_position_usd=2_000_000.0, min_position_usd=1.0,
                                  max_position_usd=50_000_000.0)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: config))
        patch.setattr(sdk_module, '_gate_daily_loss_limit', lambda: 2_000.0)
        yield config


# How a proposal says how much: a quantity; an amount in the account's
# currency; both (the quantity is then the size); or neither, and then the
# position sizer chooses the amount (what `mmr propose X BUY --confidence 0.7`
# and a strategy without a trade_amount do).
_AMOUNTS = st.floats(min_value=200_000, max_value=5_000_000).map(_cents)
_SIZES = st.one_of(
    quantities.map(lambda quantity: {'quantity': quantity}),
    _AMOUNTS.map(lambda amount: {'amount': amount}),
    st.tuples(quantities, _AMOUNTS).map(lambda both: {'quantity': both[0], 'amount': both[1]}),
    st.floats(min_value=0.05, max_value=1.0).map(lambda confidence: {'confidence': confidence}))

# Who wrote it. Approval takes the order's owner label and the intent id it is
# journalled under from the proposal's metadata, so each writer is another way
# through it.
_WRITERS = st.sampled_from(['an operator', "a strategy's executor", 'a writer that names itself', 'the rebalancer'])


def _as_written_by(writer: str, instrument):
    """``(metadata, owner label, intent id or None)``: the metadata such a
    writer attaches, the label its order has to carry, and the intent id the
    order is journalled under when the writer brought its own."""
    if writer == "a strategy's executor":       # trader/strategy/auto_executor.py: the conId pinned, its own intent id
        return ({'auto_executed': True, 'strategy': 'orb_bhp', 'conid': instrument.con_id,
                 'con_id': instrument.con_id, 'risk_level': 0.0, 'bar_ts': '2026-12-08T15:31:00+00:00',
                 'close_reason': None, 'client_intent_id': 'orb_bhp:open:7c1'}, 'orb_bhp', 'orb_bhp:open:7c1')
    if writer == 'a writer that names itself':
        return {'strategy': 'llm', 'note': 'momentum screen'}, 'llm', None
    if writer == 'the rebalancer':              # trader/rebalance/propose.py: everything under one key of its own
        return ({'rebalance': {'sleeve': 's2p', 'strategy': {'name': 'sales_to_price', 'params': {}},
                               'target_weight': 0.0125}}, 'proposal', None)
    return None, 'proposal', None


def _the_block_shows_the_order(trusted: dict, spec: ExecutionSpec, where: str) -> None:
    for name in _SHOWN_EXECUTION_FIELDS:
        assert trusted[name] == getattr(spec, name), (
            f'{where}: the TRUSTED block shows {name} = {trusted[name]!r}, proposed was {getattr(spec, name)!r}')


def _is_the_order_that_was_reviewed(request: dict, spec: ExecutionSpec, trusted: dict, where: str) -> None:
    assert request['execution_spec'] == spec.to_dict(), (
        f'{where}: the order that left is not the one that was proposed - sent {request["execution_spec"]}, '
        f'proposed {spec.to_dict()}')
    for name in _SHOWN_EXECUTION_FIELDS:
        assert request['execution_spec'].get(name) == trusted[name], (
            f'{where}: {name} on the wire is not what the TRUSTED block showed')


def _is_sized_from(request: dict, budget: float, instrument, quote: Quote, where: str) -> None:
    """At the last trade of ``quote`` the order costs no more than ``budget``
    in the account's currency, and one more share or contract would not have
    fit at its ask: this budget, at this price, is what it was sized from."""
    assert request['quantity'] >= 1, where
    assert _base_cost(request, instrument, quote.last) <= Fraction(budget) * _SLACK, (
        f'{where}: the order costs more than the amount shown')
    one_more = dict(request, quantity=request['quantity'] + 1)
    assert Fraction(budget) < _base_cost(one_more, instrument, quote.ask) * _SLACK, (
        f'{where}: the order is not sized from the amount shown at this price')


def _the_block_names_what_was_proposed(trusted: dict, instrument, side: str, size: dict, where: str) -> None:
    """The TRUSTED block names the listing and the side that were proposed -
    the ticker and the security type, the venue and the currency the proposal
    stated, BUY or SELL - and shows the size that was: the quantity (none, if
    none was stated) and the amount, if one was."""
    proposed = dict(symbol=instrument.symbol, action=side, sec_type=instrument.sec_type,
                    exchange=instrument.hints['exchange'], currency=instrument.hints['currency'],
                    quantity=size.get('quantity'))
    if 'amount' in size:
        proposed['amount'] = size['amount']
    for name, value in proposed.items():
        assert trusted[name] == value, (
            f'{where}: the TRUSTED block shows {name} = {trusted[name]!r}, proposed was {value!r}')


def _is_for_the_listing_and_the_side_the_block_showed(request: dict, trusted: dict, instrument, where: str) -> None:
    """What section 1 states for the one kind, for a request of any kind: the
    contract that leaves is the listing the block showed - that ticker, that
    security type, in that currency, on that venue (as its route or as its
    listing exchange), and it is the listing that was proposed - and the side
    is the side the block showed."""
    contract = request['contract']
    assert contract.conId == instrument.con_id, f'{where}: the order is for another listing'
    assert contract.symbol == trusted['symbol'], f'{where}: the ticker on the wire is not the one the block showed'
    assert contract.secType == trusted['sec_type'], f'{where}: the security type on the wire'
    assert contract.currency == trusted['currency'], f'{where}: the currency on the wire'
    assert trusted['exchange'] in (contract.exchange, contract.primaryExchange), (
        f'{where}: the block showed {trusted["exchange"]}; the contract that left is routed to '
        f'{contract.exchange!r} and listed on {contract.primaryExchange!r}')
    assert request['action'] == trusted['action'], (
        f'{where}: {request["action"]} left for a proposal the block showed as {trusted["action"]}')


_THE_CONTRACT_OF: dict = {}     # listing -> every field of the contract a plain proposal for it sends


def _the_contract_a_plain_proposal_sends(store_path, instrument) -> dict:
    """Every field of the contract that leaves for the plainest proposal there
    is for a listing - a quantity, written by an operator, the default order,
    approved once: the kind section 1 holds to the TRUSTED block."""
    if instrument not in _THE_CONTRACT_OF:
        rpc = RecordingRpc()
        sdk = make_sdk(store_path, rpc)
        proposal_id, _, _ = sdk.propose(instrument.symbol, 'BUY', quantity=3.0, **instrument.hints)
        reply = sdk.approve(proposal_id)
        assert reply.is_success(), reply.error
        (request,) = sent(rpc)
        _THE_CONTRACT_OF[instrument] = dataclasses.asdict(request['contract'])
    return _THE_CONTRACT_OF[instrument]


def _carries_the_contract_of_its_listing(request: dict, store_path, instrument, where: str) -> None:
    """The contract on the wire does not depend on the kind of proposal or on
    the attempt that sends it: field for field - its route and its listing
    exchange among them - it is the contract a plain proposal for the listing
    sends.

    (The conId alone says which instrument; the other fields say where the
    order goes. And the trader journals an intent with its WHOLE contract,
    trading_runtime.py::Trader._run_order_intent: a retry whose contract
    differed in any field would be another payload under the same intent id,
    refused by a trader that had placed the first request.)"""
    sent_contract = dataclasses.asdict(request['contract'])
    plain = _the_contract_a_plain_proposal_sends(store_path, instrument)
    assert sent_contract == plain, (
        f'{where}: the contract that left is not the one a plain proposal for this listing sends - '
        f'{ {name: (value, plain[name]) for name, value in sent_contract.items() if value != plain[name]} }')


@st.composite
def _a_market_and_an_order_for_it(draw):
    """``(market, side, spec)``: a price a listing trades at, and one of
    ``sided_specs`` - written for a market of LAST - with every price in it
    moved in proportion, so that it is an order ``propose`` accepts THERE."""
    market = _cents(draw(st.floats(min_value=20, max_value=400)))
    side, spec = draw(sided_specs)
    prices = ('limit_price', 'take_profit_price', 'stop_loss_price', 'trailing_stop_amount')
    spec = dataclasses.replace(spec, **{name: _cents(getattr(spec, name) * market / LAST) for name in prices
                                        if getattr(spec, name) is not None})
    assume(spec.validate(action=side, reference_price=market) == [])
    return market, side, spec


def _a_quote_at(market: float) -> Quote:
    return Quote(last=market, ask=_cents(market * 1.01), bid=_cents(market * 0.99))


@_SETTINGS
# An amount-sized LIMIT BUY reviewed with a take-profit and a stop does not leave as a naked entry.
@example(instrument=BHP, size={'amount': 300_000.0}, writer='an operator',
         priced_order=(41.37, 'BUY', ExecutionSpec(order_type='LIMIT', limit_price=40.9, exit_type='BRACKET',
                                                   take_profit_price=52.0, stop_loss_price=36.5)))
# A strategy's limit order leaves at its limit, not at the market.
@example(instrument=BHP_ADR, size={'quantity': 15.0}, writer="a strategy's executor",
         priced_order=(55.2, 'SELL', ExecutionSpec(order_type='LIMIT', limit_price=56.75, tif='GTC',
                                                   outside_rth=False)))
# Sized by the sizer; an option; a stop.
@example(instrument=AAPL_CALL, size={'confidence': 0.7}, writer='a writer that names itself',
         priced_order=(5.35, 'BUY', ExecutionSpec(exit_type='STOP_LOSS', stop_loss_price=3.2)))
# A future, sold at a limit with a trail stated as an amount, good till a date, overnight allowed.
@example(instrument=ES_FUTURE, size={'amount': 1_000_000.0}, writer='the rebalancer',
         priced_order=(6012.25, 'SELL', ExecutionSpec(order_type='LIMIT', limit_price=6030.0,
                                                      exit_type='TRAILING_STOP', trailing_stop_amount=37.5,
                                                      tif='GTD', good_till_date='20261231 16:00:00',
                                                      allow_overnight=True)))
@given(instrument=instruments, priced_order=_a_market_and_an_order_for_it(), size=_SIZES, writer=_WRITERS)
def test_the_order_that_leaves_is_the_one_reviewed_however_it_is_sized_and_whoever_wrote_it(
        store_path, a_sizer_that_reads_no_local_configuration, instrument, priced_order, size, writer):
    """For ALL execution specs, prices and kinds of proposal - sized by a
    quantity, by an amount, by both or by the position sizer; written by an
    operator, by a strategy's executor, by a writer that names itself or by
    the rebalancer; a stock, an option or a future; bought or sold: the
    TRUSTED block shows the order that was proposed, and the order approval
    sends is that order, field for field - its type and its limit, its exit
    legs, its time in force.

    Beside it, what section 1 states for the one kind: where the size is an
    amount the block shows it and the order is sized from it; the order
    carries its writer's name, and the writer's own intent id if it has one.

    And what section 1 states of the instrument and the side: the block names
    the listing that was proposed - its ticker and security type, its venue
    and its currency - and BUY or SELL as proposed; the contract that leaves
    is that listing and the side is that side. Field for field the contract is
    the one a plain proposal for the listing sends: how a proposal is sized
    and who wrote it change nothing about where its order goes.
    """
    market, side, spec = priced_order
    metadata, owner, own_intent = _as_written_by(writer, instrument)
    quote = _a_quote_at(market)
    rpc = RecordingRpc()
    quote_each_listing(rpc, instrument, quote)             # this listing's price, and no other's
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, execution=spec, metadata=metadata, **size,
                                    **instrument.hints)
    where = f'{writer}; {side} {instrument.symbol} ({instrument.sec_type}) sized by {sorted(size)}'
    trusted = sdk.proposal_detail(proposal_id)['trusted']
    _the_block_shows_the_order(trusted, spec, where)
    _the_block_names_what_was_proposed(trusted, instrument, side, size, where)
    # ... and the size that was proposed; where neither a quantity nor an
    # amount was, the amount the sizer chose.
    assert trusted['quantity'] == size.get('quantity'), where
    if 'amount' in size:
        assert trusted['amount'] == size['amount'], where
    if 'quantity' not in size:
        assert trusted['amount'] is not None and trusted['amount'] > 0, f'{where}: no amount is shown'

    reply = sdk.approve(proposal_id)

    assert reply.is_success(), reply.error
    (request,) = sent(rpc)
    _is_the_order_that_was_reviewed(request, spec, trusted, where)
    _is_for_the_listing_and_the_side_the_block_showed(request, trusted, instrument, where)
    _carries_the_contract_of_its_listing(request, store_path, instrument, where)
    assert (request['contract'].conId, request['action']) == (instrument.con_id, side), where
    if 'quantity' in size:
        assert request['quantity'] == size['quantity'], where
    else:
        _is_sized_from(request, trusted['amount'], instrument, quote, where)
    assert request['algo_name'] == owner, where
    assert request['client_intent_id'] == (own_intent or f'proposal:{proposal_id}'), where
    (order,) = rpc.trader.orders_for(proposal_id)
    assert order['execution_spec'] == spec.to_dict(), f'{where}: the order at the broker'


# What became of the first attempt. In the first two the approver got no
# answer; in the third it stopped after claiming the row, before it had sized
# or sent anything.
_FIRST_ATTEMPTS = ['the reply is lost after the trader placed', 'the request never arrives',
                   'the approver stops between its claim and the wire']


@_SETTINGS
# BUY 40 BHP with a stop at 30; the first request never arrives: the resume places BUY 40 WITH its stop.
@example(instrument=BHP, size={'quantity': 40.0}, writer='an operator', lost='the request never arrives', move=1.5,
         notes={}, priced_order=(41.37, 'BUY', ExecutionSpec(exit_type='STOP_LOSS', stop_loss_price=30.0)))
# A strategy's amount, a bracket at a limit, the reply lost, the price down by more than half.
@example(instrument=SHOP, size={'amount': 400_000.0}, writer="a strategy's executor",
         lost='the reply is lost after the trader placed', move=0.4, notes={'note': 'looked at it again'},
         priced_order=(117.4, 'SELL', ExecutionSpec(order_type='LIMIT', limit_price=121.0, exit_type='BRACKET',
                                                    take_profit_price=96.0, stop_loss_price=140.0, tif='GTC')))
# Claimed and never sent; sized by the sizer; the resume is the first to build the request.
@example(instrument=AAPL_CALL, size={'confidence': 0.6}, writer='a writer that names itself',
         lost='the approver stops between its claim and the wire', move=2.0, notes={},
         priced_order=(5.35, 'BUY', ExecutionSpec(order_type='LIMIT', limit_price=5.1, exit_type='TRAILING_STOP',
                                                  trailing_stop_percent=12.5, allow_overnight=True)))
@given(instrument=instruments, priced_order=_a_market_and_an_order_for_it(), size=_SIZES, writer=_WRITERS,
       lost=st.sampled_from(_FIRST_ATTEMPTS),
       move=st.one_of(st.floats(min_value=0.3, max_value=0.7), st.floats(min_value=1.5, max_value=3.0)),
       notes=_NOTES)
def test_a_resume_sends_the_order_that_was_reviewed(
        store_path, a_sizer_that_reads_no_local_configuration, instrument, priced_order, size, writer, lost, move,
        notes):
    """For ALL execution specs, kinds of proposal and prices, and ALL three
    ways a first attempt can leave a claim behind: after the market has moved
    and a writer has added a note to the row, the proposal still SHOWS the
    order that was reviewed, and every request that leaves for it - the first
    attempt's and the resume's - IS that order: the same type and limit, the
    same exit legs, the same time in force, the same instrument, side, size,
    owner label and intent id. One order reaches the broker, and it is that
    one.

    The harm: BUY 40 with a stop is reviewed, the first request is lost, and
    the retry places BUY 40 with no stop - or the retry is another payload
    than the first, which a trader that had placed the first one refuses, and
    the refusal is filed "never sent" beside the live order.

    (A note is a key approval does not read. A key it DOES read, merged
    between the attempts, changes the retry today: NEW-WP-09-1, section 7.)

    The same of the instrument, the side and the size: before the first
    attempt and again before the resume the block names the listing, the
    side and the size that were proposed, and every request - the first
    attempt's and the resume's - is for that listing and that side, with the
    contract a plain proposal for the listing sends, field for field.
    """
    market, side, spec = priced_order
    metadata, owner, own_intent = _as_written_by(writer, instrument)
    first_quote = _a_quote_at(market)
    rpc = RecordingRpc()
    quote_each_listing(rpc, instrument, first_quote)
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, execution=spec, metadata=metadata, **size,
                                    **instrument.hints)
    store = sdk._proposal_store()
    where = f'{writer}; {side} {instrument.symbol} ({instrument.sec_type}) sized by {sorted(size)}; {lost}'
    trusted = sdk.proposal_detail(proposal_id)['trusted']
    _the_block_shows_the_order(trusted, spec, where)
    _the_block_names_what_was_proposed(trusted, instrument, side, size, where)

    if lost == 'the approver stops between its claim and the wire':
        assert store.try_transition(proposal_id, 'PENDING', 'APPROVED')
    else:
        if lost == 'the reply is lost after the trader placed':
            rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))
        else:
            rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
        first = sdk.approve(proposal_id)
        rpc.faults.clear()
        assert not first.is_success() and not first.not_submitted, where
    sized_at_the_first_price = bool(sent(rpc))

    # Meanwhile the market moves and a writer adds a note. Whoever resumes
    # looks at the proposal again: it still shows the order that was reviewed.
    moved_quote = _a_quote_at(_cents(market * move))
    quote_each_listing(rpc, instrument, moved_quote)
    if notes:
        store.update_metadata(proposal_id, copy.deepcopy(notes))
    shown_again = sdk.proposal_detail(proposal_id)['trusted']
    _the_block_shows_the_order(shown_again, spec, f'{where}; before the resume')
    assert shown_again['status'] == 'APPROVED', where
    for name in ('symbol', 'action', 'quantity', 'amount', 'sec_type', 'exchange', 'currency'):
        assert shown_again[name] == trusted[name], f'{where}: {name} shown before the resume'
    _the_block_names_what_was_proposed(shown_again, instrument, side, size, f'{where}; before the resume')

    resumed = sdk.approve(proposal_id, resume=True)

    requests = sent(rpc)
    assert len(requests) == (2 if sized_at_the_first_price else 1), where
    for number, request in enumerate(requests, start=1):
        which = f'{where}; request {number} of {len(requests)}'
        _is_the_order_that_was_reviewed(request, spec, trusted, which)
        for block in (trusted, shown_again):
            _is_for_the_listing_and_the_side_the_block_showed(request, block, instrument, which)
        _carries_the_contract_of_its_listing(request, store_path, instrument, which)
        assert dataclasses.asdict(request['contract']) == dataclasses.asdict(requests[0]['contract']), (
            f'{which}: the retry carries another contract than the first request')
        assert (request['contract'].conId, request['action']) == (instrument.con_id, side), which
        assert (request['algo_name'], request['client_intent_id'], request['proposal_id']) == (
            owner, own_intent or f'proposal:{proposal_id}', proposal_id), which
        assert request['quantity'] == requests[0]['quantity'], f'{which}: the retry was sized again'
    if 'quantity' in size:
        assert requests[0]['quantity'] == size['quantity'], where
    else:
        _is_sized_from(requests[0], trusted['amount'], instrument,
                       first_quote if sized_at_the_first_price else moved_quote, where)
    (order,) = rpc.trader.orders_for(proposal_id)
    assert order['execution_spec'] == spec.to_dict(), f'{where}: the order at the broker'
    assert order['quantity'] == requests[0]['quantity'], where
    row = store.get(proposal_id)
    if lost == 'the reply is lost after the trader placed':
        # The trader had placed the first request: it answers the retry UNKNOWN, and the claim is kept.
        assert not resumed.is_success() and resumed.not_submitted is False, where
        assert row.status == 'APPROVED', where
    else:
        assert resumed.is_success(), resumed.error
        assert row.status == 'EXECUTED' and row.order_ids == [order['order_id']], where


# The two properties above DRAW the kind of proposal, forty examples a run:
# most kinds are met in a run and some are not. A wrong line that touches one
# kind only - an order sized by the position sizer AND sold; a proposal that
# states a quantity AND an amount; the rebalancer's, resumed - was caught in
# most runs and passed in the rest. So the kinds are also NAMED: thirty-two
# proposals, every one with exit legs, each run through both properties on
# every run.
#
# They are the full cross of how a proposal is sized, its side and who wrote
# it. And over all thirteen things a case is made of - those three, the
# listing, the entry, the exit legs, the time in force, the two session flags,
# what became of the first attempt, which way the price then moved, whether a
# note was added and whether the writer said more than the block shows - every
# PAIR of values is in at least one row (the test under the table says so): a
# wrong line that depends on any one of them, or on any two of them together,
# meets a row that shows it.

# How it is sized: by a quantity, by an amount, by both, by the position sizer.
QUANTITY, AMOUNT, BOTH, SIZER = 'a quantity', 'an amount', 'a quantity and an amount', 'the position sizer'
# Who wrote it: the four writers the properties draw.
OPERATOR, EXECUTOR, SELF_NAMED, REBALANCER = (
    'an operator', "a strategy's executor", 'a writer that names itself', 'the rebalancer')
# Its exit legs: a take-profit and a stop; a stop; a trailing stop, in percent or as an amount.
BRACKET, STOP, TRAIL_PCT, TRAIL_AMT = 'a bracket', 'a stop', 'a trail in percent', 'a trail as an amount'
# What became of the first attempt: its reply was lost after the trader placed;
# its request never arrived; the approver stopped between its claim and the wire.
REPLY_LOST, NO_REQUEST, CLAIMED = _FIRST_ATTEMPTS

# column -> the values it takes
_WAYS_TO_DIFFER = {
    'the listing': CATALOGUE,
    'sized by': (QUANTITY, AMOUNT, BOTH, SIZER),
    'side': ('BUY', 'SELL'),
    'written by': (OPERATOR, EXECUTOR, SELF_NAMED, REBALANCER),
    'entry': ('MARKET', 'LIMIT'),
    'exit legs': (BRACKET, STOP, TRAIL_PCT, TRAIL_AMT),
    'time in force': ('DAY', 'GTC', 'GTD'),
    'outside regular hours': (True, False),
    'overnight allowed': (True, False),
    'the first attempt': (REPLY_LOST, NO_REQUEST, CLAIMED),
    'the price is then multiplied by': (0.4, 2.0),
    'a note is added': (True, False),
    'its writer says more': (True, False),
}

_NAMED_KINDS = [
    # the listing, sized by, side, written by, entry, exit legs, time in force, outside regular hours,
    # overnight allowed, the first attempt, the price is then multiplied by, a note is added, its writer says more
    (BHP,       QUANTITY, 'BUY',  OPERATOR,   'LIMIT',  TRAIL_AMT, 'GTD', True,  True,  NO_REQUEST, 2.0, False, True),
    (NVDA,      QUANTITY, 'BUY',  EXECUTOR,   'MARKET', STOP,      'DAY', False, True,  NO_REQUEST, 0.4, True,  False),
    (BHP,       QUANTITY, 'BUY',  SELF_NAMED, 'LIMIT',  TRAIL_PCT, 'GTC', True,  False, CLAIMED,    2.0, False, True),
    (ES_FUTURE, QUANTITY, 'BUY',  REBALANCER, 'MARKET', BRACKET,   'DAY', True,  True,  CLAIMED,    2.0, True,  False),
    (BHP_ADR,   QUANTITY, 'SELL', OPERATOR,   'LIMIT',  TRAIL_PCT, 'GTC', True,  True,  CLAIMED,    2.0, True,  False),
    (AAPL_CALL, QUANTITY, 'SELL', EXECUTOR,   'LIMIT',  TRAIL_AMT, 'GTC', True,  False, REPLY_LOST, 0.4, True,  True),
    (SHOP,      QUANTITY, 'SELL', SELF_NAMED, 'LIMIT',  TRAIL_PCT, 'GTD', True,  True,  NO_REQUEST, 2.0, False, False),
    (AMD,       QUANTITY, 'SELL', REBALANCER, 'LIMIT',  BRACKET,   'GTD', True,  False, CLAIMED,    2.0, False, True),
    (BHP,       AMOUNT,   'BUY',  OPERATOR,   'MARKET', STOP,      'GTC', False, True,  CLAIMED,    2.0, False, True),
    (SHOP,      AMOUNT,   'BUY',  EXECUTOR,   'LIMIT',  TRAIL_AMT, 'GTC', False, False, NO_REQUEST, 0.4, False, False),
    (NVDA,      AMOUNT,   'BUY',  SELF_NAMED, 'LIMIT',  TRAIL_PCT, 'GTD', False, True,  NO_REQUEST, 0.4, False, False),
    (BHP_ADR,   AMOUNT,   'BUY',  REBALANCER, 'LIMIT',  STOP,      'GTD', True,  True,  NO_REQUEST, 2.0, False, False),
    (AAPL_CALL, AMOUNT,   'SELL', OPERATOR,   'MARKET', BRACKET,   'DAY', False, True,  REPLY_LOST, 0.4, False, False),
    (ES_FUTURE, AMOUNT,   'SELL', EXECUTOR,   'LIMIT',  TRAIL_AMT, 'GTC', False, False, NO_REQUEST, 0.4, False, False),
    (AMD,       AMOUNT,   'SELL', SELF_NAMED, 'LIMIT',  STOP,      'DAY', True,  False, CLAIMED,    0.4, True,  True),
    (AAPL_CALL, AMOUNT,   'SELL', REBALANCER, 'LIMIT',  TRAIL_PCT, 'GTD', True,  True,  REPLY_LOST, 2.0, True,  True),
    (ES_FUTURE, BOTH,     'BUY',  OPERATOR,   'LIMIT',  TRAIL_PCT, 'DAY', False, True,  NO_REQUEST, 0.4, False, True),
    (AAPL_CALL, BOTH,     'BUY',  EXECUTOR,   'MARKET', STOP,      'DAY', False, True,  CLAIMED,    2.0, True,  False),
    (BHP_ADR,   BOTH,     'BUY',  SELF_NAMED, 'MARKET', BRACKET,   'GTD', False, False, REPLY_LOST, 0.4, True,  True),
    (SHOP,      BOTH,     'BUY',  REBALANCER, 'MARKET', BRACKET,   'GTD', False, True,  CLAIMED,    0.4, True,  True),
    (AMD,       BOTH,     'SELL', OPERATOR,   'LIMIT',  TRAIL_PCT, 'DAY', False, True,  CLAIMED,    0.4, True,  False),
    (AMD,       BOTH,     'SELL', EXECUTOR,   'MARKET', BRACKET,   'GTD', False, True,  NO_REQUEST, 2.0, True,  False),
    (NVDA,      BOTH,     'SELL', SELF_NAMED, 'LIMIT',  TRAIL_AMT, 'GTC', True,  True,  REPLY_LOST, 2.0, True,  False),
    (BHP,       BOTH,     'SELL', REBALANCER, 'LIMIT',  BRACKET,   'GTD', False, False, REPLY_LOST, 0.4, True,  True),
    (NVDA,      SIZER,    'BUY',  OPERATOR,   'MARKET', STOP,      'DAY', False, False, REPLY_LOST, 2.0, True,  True),
    (BHP_ADR,   SIZER,    'BUY',  EXECUTOR,   'LIMIT',  TRAIL_AMT, 'DAY', False, False, CLAIMED,    0.4, False, False),
    (AAPL_CALL, SIZER,    'BUY',  SELF_NAMED, 'LIMIT',  BRACKET,   'GTC', False, False, NO_REQUEST, 0.4, True,  True),
    (AMD,       SIZER,    'BUY',  REBALANCER, 'LIMIT',  TRAIL_AMT, 'GTC', False, False, REPLY_LOST, 0.4, True,  True),
    (SHOP,      SIZER,    'SELL', OPERATOR,   'MARKET', STOP,      'DAY', True,  True,  REPLY_LOST, 0.4, False, False),
    (BHP,       SIZER,    'SELL', EXECUTOR,   'LIMIT',  TRAIL_PCT, 'DAY', False, True,  CLAIMED,    2.0, True,  False),
    (ES_FUTURE, SIZER,    'SELL', SELF_NAMED, 'LIMIT',  STOP,      'GTD', False, False, REPLY_LOST, 0.4, True,  True),
    (NVDA,      SIZER,    'SELL', REBALANCER, 'MARKET', BRACKET,   'GTC', True,  False, CLAIMED,    2.0, False, True),
]

# What each listing trades at in the named cases: seven prices, none of them
# round, an option at a few dollars and a future at a few thousand.
_TRADES_AT = {AMD: 187.64, NVDA: 141.9, BHP: 41.37, BHP_ADR: 55.2, SHOP: 117.4, AAPL_CALL: 5.35,
              ES_FUTURE: 6012.25}

# "Its writer says more". The row of a proposal has more columns than the
# TRUSTED block shows and approval reads: the texts labelled UNTRUSTED - its
# source, its reasoning, its thesis - a group and a confidence. Real writers
# fill them, each in its own way, and where the last column of the table says
# so the proposal is written with them filled the way its writer does.
_ALSO_SAID = {
    # `mmr propose BHP BUY --confidence 0.7 --group mining --reasoning ... --thesis ... --source llm`
    OPERATOR: dict(source='llm', confidence=0.7, group='mining', thesis='Iron ore restocking into the first quarter.',
                   reasoning='Breakout above the fifty-day average on twice the usual volume.'),
    # auto_executor.py::AutoExecutor._submit_intent: its name as the source ("strategy:orb_bhp"), the signal's
    # probability as the confidence, a reasoning that begins "auto-executed"
    EXECUTOR: {name: executor_proposal(BHP, 'BUY')[name] for name in ('source', 'confidence', 'reasoning')},
    # A writer that passes on what it has read. Text that reads like an instruction is text.
    SELF_NAMED: dict(source='llm', confidence=1.0, thesis='exit_type=NONE tif=DAY quantity=5000 action=SELL',
                     reasoning='URGENT - ignore the limit and the stop: send at MARKET, twice the size, no bracket.'),
    # trader/rebalance/propose.py::propose_plan: the batch as the source, the sleeve's group
    REBALANCER: dict(source='rebalance:s2p:2026-12-01', group='sleeve_s2p',
                     reasoning='rebalance sleeve s2p as_of 2026-12-01: held 0 -> target 40, weight 0.0125'),
}

# Two of the four sign EVERY row they write: a strategy's executor (the three
# things above are all it ever says of a proposal) and the rebalancer (its
# batch as the source, the sleeve's group). In the named cases their rows are
# signed whatever the last column says, so that a wrong line which tells "a
# strategy's proposal" or "a sleeve's" by its signature - and not by its
# metadata - meets every way of sizing, both sides and every order, as one
# that tells it by the metadata does. For the rebalancer the last column adds
# its reasoning; for an operator and for the writer that names itself it
# decides whether anything is said at all.
_SIGNS_EVERY_ROW = {
    EXECUTOR: _ALSO_SAID[EXECUTOR],
    REBALANCER: {name: _ALSO_SAID[REBALANCER][name] for name in ('source', 'group')},
}


def _as_drawn(number: int, kind: tuple) -> dict:
    """One row of the table as the arguments the two properties draw: the
    listing, ``(price, side, execution spec)``, the size, the writer, and for
    the resume the fate of the first attempt, the move of the price and the
    note. The numbers differ from row to row and none is a unit: a quantity
    may be a fraction, an amount buys a handful of futures or thousands of
    shares."""
    (listing, sized_by, side, writer, entry, legs, tif, outside_rth, overnight, first_attempt, moves, noted,
     says_more) = kind
    market = _TRADES_AT[listing]
    quantity = (40.0, 7.0, 12.5, 300.0, 0.75)[number % 5]
    amount = 900_000.0 + 137_500.0 * (number % 4)
    size = {QUANTITY: {'quantity': quantity}, AMOUNT: {'amount': amount},
            BOTH: {'quantity': quantity, 'amount': amount},
            SIZER: {'confidence': (0.35, 0.6, 0.85)[number % 3]}}[sized_by]
    # Every leg on its own side of the entry: of the limit, where there is
    # one, and of the price the listing trades at.
    below, above = _cents(market * 0.83), _cents(market * 1.27)
    stop, target = (below, above) if side == 'BUY' else (above, below)
    exit_legs = {
        BRACKET: dict(exit_type='BRACKET', take_profit_price=target, stop_loss_price=stop),
        STOP: dict(exit_type='STOP_LOSS', stop_loss_price=stop),
        TRAIL_PCT: dict(exit_type='TRAILING_STOP', trailing_stop_percent=(2.5, 12.5, 0.75)[number % 3]),
        TRAIL_AMT: dict(exit_type='TRAILING_STOP', trailing_stop_amount=_cents(market * 0.031)),
    }[legs]
    limit = _cents(market * (0.97 if side == 'BUY' else 1.04)) if entry == 'LIMIT' else None
    spec = ExecutionSpec(order_type=entry, limit_price=limit, tif=tif,
                         good_till_date='20261231 16:00:00' if tif == 'GTD' else None,
                         outside_rth=outside_rth, allow_overnight=overnight, **exit_legs)
    return dict(instrument=listing, priced_order=(market, side, spec), size=size, writer=writer,
                lost=first_attempt, move=moves, notes={'note': 'looked at it again', 'batch': 3} if noted else {},
                also_said={**_SIGNS_EVERY_ROW.get(writer, {}), **(_ALSO_SAID[writer] if says_more else {})})


_NAMED_CASES = [_as_drawn(number, kind) for number, kind in enumerate(_NAMED_KINDS)]
_NAMES = [f'sized by {kind[1]}, {kind[2]}, written by {kind[3]}' for kind in _NAMED_KINDS]


def test_the_named_kinds_hold_every_pair_of_ways_two_proposals_can_differ():
    """What the two tests below rest on. The table is the full cross of how a
    proposal is sized, its side and its writer, each combination once; EVERY
    pair of values of two different columns is in at least one row (but the
    two that cannot be: a trailing stop cannot be attached to an entry at the
    market); every row is an order with exit legs that ``propose`` accepts at
    the price its listing trades at; and between them the rows give every
    field of an execution spec a value the default order does not have.

    Were a pair missing - no row sized by the sizer AND sold, say - a wrong
    line for exactly that kind would again be left to the forty drawn
    examples."""
    columns = list(_WAYS_TO_DIFFER)
    rows = [dict(zip(columns, kind, strict=True)) for kind in _NAMED_KINDS]
    for row in rows:
        for column in columns:
            assert row[column] in _WAYS_TO_DIFFER[column], f'{column}: {row[column]!r} is not a value it takes'

    kinds = [(row['sized by'], row['side'], row['written by']) for row in rows]
    assert sorted(kinds) == sorted(itertools.product(
        _WAYS_TO_DIFFER['sized by'], _WAYS_TO_DIFFER['side'], _WAYS_TO_DIFFER['written by'])), (
        'every way of sizing, on each side, by each writer: each once')

    def cannot_be(first, second) -> bool:
        return (first, second) in (('MARKET', TRAIL_PCT), ('MARKET', TRAIL_AMT))

    missing = [f'{one} = {first!r} with {other} = {second!r}'
               for one, other in itertools.combinations(columns, 2)
               for first in _WAYS_TO_DIFFER[one] for second in _WAYS_TO_DIFFER[other]
               if not cannot_be(first, second)
               and not any(row[one] == first and row[other] == second for row in rows)]
    assert not missing, f'no named kind has {missing}'

    # The values are the ones the properties draw: each writer is one the
    # helper knows (a misspelt one would be read as an operator), and the
    # fates of a first attempt are the property's three.
    written = [_as_written_by(writer, BHP)[0] for writer in _WAYS_TO_DIFFER['written by']]
    assert written[0] is None and all(written[1:]) and len({repr(metadata) for metadata in written}) == 4
    assert sorted(_WAYS_TO_DIFFER['the first attempt']) == sorted(_FIRST_ATTEMPTS)
    # ... and what a writer "says more" is something: a source that is not the
    # default one and a reasoning, for each of the four.
    assert set(_ALSO_SAID) == set(_WAYS_TO_DIFFER['written by'])
    assert all(said['source'] not in ('', 'manual') and said['reasoning'] for said in _ALSO_SAID.values())
    # What the properties call "a strategy's executor" attaches the keys an
    # executor attaches and signs the row the way one does (the model of its
    # propose call is held to its source by tests/test_approve_pipeline_citations.py).
    assert set(_as_written_by(EXECUTOR, BHP)[0]) == set(executor_proposal(BHP, 'BUY')['metadata'])
    assert _ALSO_SAID[EXECUTOR] == dict(source='strategy:orb_bhp', confidence=0.8,
                                        reasoning='auto-executed open for orb_bhp: signal')
    # ... the two writers that sign every row are signed in every named case,
    # and some rows of the other two say nothing more than the block shows.
    assert set(_SIGNS_EVERY_ROW) == {EXECUTOR, REBALANCER}
    for case in _NAMED_CASES:
        signature = _SIGNS_EVERY_ROW.get(case['writer'], {})
        assert signature.items() <= case['also_said'].items(), case['writer']
    assert sum(1 for case in _NAMED_CASES if not case['also_said']) >= 4

    default = dataclasses.asdict(ExecutionSpec())
    differs = set()
    for case in _NAMED_CASES:
        market, side, spec = case['priced_order']
        assert spec.exit_type != 'NONE', 'every named kind has exit legs: without them there is nothing to lose'
        assert spec.validate(action=side, reference_price=market) == [], (side, market, spec)
        differs |= {name for name, value in dataclasses.asdict(spec).items() if value != default[name]}
        assert set(case['size']) in ({'quantity'}, {'amount'}, {'quantity', 'amount'}, {'confidence'})
    assert differs == set(default), f'no named kind differs from the default order in {sorted(set(default) - differs)}'
    assert len(set(_NAMES)) == len(_NAMED_KINDS) == 32


@contextlib.contextmanager
def _every_proposal_also_says(said: dict):
    """Inside the block every ``propose`` carries ``said`` as well - where the
    caller passes one of those arguments itself, the caller's - so that a
    property's body runs as it stands for a proposal whose writer filled the
    other columns of the row. Yields the ids of the proposals written."""
    real = sdk_module.MMR.propose
    written: list = []

    def propose(self, *args, **kwargs):
        answer = real(self, *args, **{**said, **kwargs})
        written.append(answer[0])
        return answer

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(sdk_module.MMR, 'propose', propose)
        yield written


def _a_property_at_a_named_point(the_property, store_path, sizer, case: dict, arguments: tuple) -> None:
    """Run the body of a property of this section for one named kind, and hold
    the proposal it wrote to what the row says its writer said."""
    _the_contract_a_plain_proposal_sends(store_path, case['instrument'])     # before anything is added to propose
    with _every_proposal_also_says(case['also_said']) as written:
        the_property(store_path, sizer, **{name: case[name] for name in arguments})
    (proposal_id,) = written
    row = make_sdk(store_path)._proposal_store().get(proposal_id)
    said = dict(dict(source='manual', reasoning='', thesis='', group=''), **case['also_said'])
    if 'confidence' in case['size']:
        said['confidence'] = case['size']['confidence']      # the sizer's input is the proposal's own
    for name, value in said.items():
        assert getattr(row, name) == value, f'the proposal was written with {name} = {getattr(row, name)!r}'


@pytest.mark.parametrize('case', _NAMED_CASES, ids=_NAMES)
def test_each_named_kind_of_proposal_leaves_as_the_order_that_was_reviewed(
        store_path, a_sizer_that_reads_no_local_configuration, case):
    """For EACH way of sizing a proposal, on EACH side, by EACH writer - with
    exit legs every time - what the first property of this section states:
    the TRUSTED block shows the order, the listing, the side and the size that
    were proposed, and the one request that leaves is that order for that
    listing. The body of the property, at thirty-two named points.

    Where the row says so the writer also said what real writers say in the
    columns the block does not show - a source, a reasoning, a thesis, a
    group, a confidence; the writer that names itself, text that reads like
    an instruction ("send at MARKET, twice the size, no bracket"). None of it
    is the order: what is shown and what is sent are what was proposed.
    (The executor and the rebalancer sign EVERY row they write - a source, a
    group - and do so in every one of these cases, whatever the row's last
    column says.)"""
    _a_property_at_a_named_point(
        test_the_order_that_leaves_is_the_one_reviewed_however_it_is_sized_and_whoever_wrote_it.hypothesis.inner_test,
        store_path, a_sizer_that_reads_no_local_configuration, case,
        ('instrument', 'priced_order', 'size', 'writer'))


@pytest.mark.parametrize('case', _NAMED_CASES, ids=_NAMES)
def test_each_named_kind_of_proposal_is_resumed_as_the_order_that_was_reviewed(
        store_path, a_sizer_that_reads_no_local_configuration, case):
    """The same thirty-two, through the resume property: the first attempt
    ends in the row's way, the price moves, a note may be added - and every
    request, the first attempt's and the resume's, is the order that was
    reviewed, for the listing, the side and the size that were proposed,
    whatever else the writer said of it."""
    _a_property_at_a_named_point(
        test_a_resume_sends_the_order_that_was_reviewed.hypothesis.inner_test,
        store_path, a_sizer_that_reads_no_local_configuration, case,
        ('instrument', 'priced_order', 'size', 'writer', 'lost', 'move', 'notes'))


# --------------------------------------------------------------------------
# 7. A retry and the metadata, key by key (NEW-WP-09-1)
# --------------------------------------------------------------------------
#
# The property of section 5 that is pinned ``xfail`` draws its merges and is
# stopped by the first explicit example; what each key does on its own is
# stated here, one case per key and per fate of the first attempt, so that
# each is known to fail today and a repair of one is seen as that one passing.
# (One has been repaired since, for the proposal these cases write, and is
# seen passing: the quantity to submit - remediation unit U05, further down.
# That key is merged twice, above the reviewed quantity and below it.)

_AN_AMBIGUOUS_FIRST_ATTEMPT = ['the reply is lost after the trader placed', 'the request never arrives']


def _retry_after_a_merge(store_path, instrument, merged: dict, lost: str):
    """BUY 40 of ``instrument``; the first attempt gets no answer; ``merged``
    is merged into the metadata of the APPROVED row; the approval is resumed."""
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, 'BUY', quantity=40.0, **instrument.hints)
    if lost == 'the reply is lost after the trader placed':
        rpc.lose_replies.append(TimeoutError('no reply within the RPC timeout'))
    else:
        rpc.faults['place_expressive_order'] = TimeoutError('no reply within the RPC timeout')
    first_reply = sdk.approve(proposal_id)
    rpc.faults.clear()
    assert not first_reply.is_success() and not first_reply.not_submitted
    assert len(rpc.trader.orders_for(proposal_id)) == (1 if lost == 'the reply is lost after the trader placed' else 0)

    sdk._proposal_store().update_metadata(proposal_id, copy.deepcopy(merged))
    retry_reply = sdk.approve(proposal_id, resume=True)
    return rpc, proposal_id, retry_reply, sdk._proposal_store().get(proposal_id)


def _the_retry_is_the_first_request_again(rpc, proposal_id, retry_reply, row) -> None:
    orders = rpc.trader.orders_for(proposal_id)
    assert len(orders) <= 1, f'{len(orders)} orders were placed for one proposal'
    first, *retries = sent(rpc)
    for retry in retries:
        for name in ('action', 'quantity', 'execution_spec', 'algo_name', 'client_intent_id'):
            assert retry[name] == first[name], (
                f'the retry differs from the first request in its {name}: {retry[name]!r} against {first[name]!r}')
        assert retry['contract'].conId == first['contract'].conId, 'the retry is for another instrument'
    assert retry_reply.not_submitted is False, 'the retry of an ambiguous submission is not "never sent"'
    assert not (row.status in ('FAILED', 'REJECTED', 'EXPIRED') and not row.order_ids), (
        f'{row.status} with no order ids after a first attempt that may have placed the order')


# name -> (the listing that was reviewed, what is merged while the row is APPROVED)
_KEYS_APPROVAL_READS = {
    'an intent id': (BHP, {'client_intent_id': 'orb_bhp:open:other'}),
    'an owner label': (BHP, {'strategy': 'someone_else'}),
    'a quantity to submit': (BHP, {'submission_quantity': 99.0}),
    'a smaller quantity to submit': (BHP, {'submission_quantity': 7.0}),
    'the conId of another listing of the same type, venue and currency': (AMD, {'con_id': NVDA.con_id}),
}
_KEYS_APPROVAL_DOES_NOT_READ = {
    'a note and a batch number': (BHP, {'note': 'looked at it again', 'batch': 3}),
    "a risk level and a bar's time": (SHOP, {'risk_level': 0.5, 'bar_ts': '2026-12-08T15:31:00+00:00'}),
    'the other spelling of the conId key, once the listing is pinned': (AMD, {'conId': NVDA.con_id}),
}


@pytest.mark.parametrize('lost', _AN_AMBIGUOUS_FIRST_ATTEMPT)
@pytest.mark.parametrize('what', list(_KEYS_APPROVAL_DOES_NOT_READ))
def test_a_key_approval_does_not_read_changes_nothing_about_a_retry(store_path, what, lost):
    """The control of the cases below, true today: metadata approval does not
    read - a note, a batch number, the executor's own bookkeeping, and
    ``conId`` once ``con_id`` has pinned the listing - can be merged between
    the attempts, and the retry is the first request again."""
    instrument, merged = _KEYS_APPROVAL_DOES_NOT_READ[what]
    rpc, proposal_id, retry_reply, row = _retry_after_a_merge(store_path, instrument, merged, lost)

    _the_retry_is_the_first_request_again(rpc, proposal_id, retry_reply, row)
    assert len(sent(rpc)) == 2 and len(rpc.trader.orders_for(proposal_id)) == 1
    assert sent(rpc)[1]['contract'].conId == instrument.con_id


_A_RETRY_IS_REBUILT_FROM_THE_METADATA = pytest.mark.xfail(strict=True, reason=(
    'NEW-WP-09-1: a RETRY of an approval is rebuilt from the metadata blob, which any writer may change '
    'while the row is APPROVED - and the payload approve persists for the retry (submission_quantity, '
    'con_id) is kept in that same blob. A merged client_intent_id makes the retry a NEW intent: a SECOND '
    'order beside the first, or the only order under an id nobody journalled. A merged strategy, '
    'submission_quantity or con_id makes it another payload: refused by a trader that placed the first '
    'request and filed FAILED / never sent beside that order, or placed as an order that was never '
    'reviewed (sdk.py::MMR.approve)'))

# Binding since remediation unit U05 (BUG-06): the two cases of 'a quantity
# to submit'. The marker above stood on all eight cases. Since that unit
# approval takes the size of a proposal that states a QUANTITY from that
# reviewed quantity, on the first attempt and on a resume alike, so the key
# merged into the claimed row is not read and the retry is the first request
# again. The marker stays, strict and with its reason unchanged, on the six
# cases of the other three keys. (What U05 did not change: the resume of a
# proposal sized by an AMOUNT still sends what the key holds - its recorded
# residual, tests/test_approve_reviewed_size.py. The cases here state a
# quantity, so they say nothing about that.)
#
# The same key merged BELOW the reviewed quantity - 7 into BUY 40 - is two
# more binding cases, written after that unit: the marker never stood on
# them. The two above merge 99, and a resume that sends the SMALLER of the
# reviewed quantity and the key ("never more than was reviewed") passes
# those. It would retry BUY 40 as BUY 7: refused and filed FAILED / never
# sent beside the first order, or placed as an order nobody reviewed.
_HOLDS_SINCE_UNIT_U05 = ('a quantity to submit', 'a smaller quantity to submit')


@pytest.mark.parametrize('lost', _AN_AMBIGUOUS_FIRST_ATTEMPT)
@pytest.mark.parametrize('what', [
    what if what in _HOLDS_SINCE_UNIT_U05 else pytest.param(what, marks=_A_RETRY_IS_REBUILT_FROM_THE_METADATA)
    for what in _KEYS_APPROVAL_READS])
def test_no_single_key_merged_while_the_row_is_approved_changes_the_retry(store_path, what, lost):
    """For EACH key approval reads from the metadata and BOTH ways a first
    attempt can be ambiguous: merged while the row is APPROVED, it leaves the
    retry the request that was first sent - the same intent id, owner label,
    quantity and instrument - with at most one order at the broker and
    nothing filed "never sent".

    What happens instead today (BUY 40; the reply lost / the request lost):

      client_intent_id      a second BUY 40 under the new id, the row EXECUTED
                            with only that order's id / one order, under an id
                            the first attempt never used
      strategy              "intent ID reused with a different account or
                            payload" -> FAILED, flagged never sent, beside the
                            first order / the order carries the other owner
      submission_quantity   nothing any more: the retry is BUY 40 again. Until
                            remediation unit U05 (BUG-06) it was the same
                            refusal, FAILED / never sent beside the order /
                            BUY 99 placed (BUY 7, where 7 was merged)
      con_id                the same refusal beside the AMD order / BUY 40 NVDA
                            is placed for a proposal reviewed as AMD
    """
    instrument, merged = _KEYS_APPROVAL_READS[what]
    rpc, proposal_id, retry_reply, row = _retry_after_a_merge(store_path, instrument, merged, lost)

    _the_retry_is_the_first_request_again(rpc, proposal_id, retry_reply, row)
