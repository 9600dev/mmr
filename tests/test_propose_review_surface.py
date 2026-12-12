"""What ``propose`` leaves alone, and what the review block shows.

The part of BUG-07 that needed no decision (remediation unit U06):

* ``MMR.propose`` used to write its own keys - the conId it resolved, the
  sizing result, ``unresolved_at_propose`` - into the dict the CALLER handed
  it. A dict reused for a second proposal then carried the first proposal's
  pin, ``propose`` skipped resolution for it, and approval traded the first
  instrument under the second one's name (no forgery involved: 'AMD' then
  'NVDA' with one dict placed AMD). It writes into a copy now.
* ``proposal_detail()['trusted']`` - the block a reviewer approves from -
  listed every field of the execution spec but ``allow_overnight``, which
  approval sends. It lists them all, and the flat keys beside it do too.

What stays with the owner (decision N4) is pinned elsewhere and not touched
here: whether the pinned conId belongs in the TRUSTED block, and what refuses
a proposal whose pinned conId is not a listing of the reviewed symbol
(``tests/invariants/test_approve_sends_what_was_reviewed.py``).

Real ``MMR.propose`` / ``approve`` / ``proposal_detail`` and a real
``ProposalStore`` on a temporary DuckDB file; the RPC seam is the recording
fake of ``tests/approve_pipeline_fakes.py``.
"""
from __future__ import annotations

import copy
import dataclasses

import pytest
from hypothesis import HealthCheck, example, given, settings, strategies as st

from approve_pipeline_fakes import AMD, BHP, BHP_ADR, CATALOGUE, NVDA, RecordingRpc, make_sdk, sent
from trader import sdk as sdk_module
from trader.trading.position_sizing import PositionSizingConfig
from trader.trading.proposal import ExecutionSpec, TradeProposal

_SETTINGS = settings(max_examples=60, deadline=None,
                     suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large,
                                            HealthCheck.function_scoped_fixture])


@pytest.fixture(scope='module')
def store_path(tmp_path_factory):
    """One proposal store for the module: every example adds its own rows."""
    return str(tmp_path_factory.mktemp('review_surface') / 'proposals.duckdb')


@pytest.fixture(autouse=True)
def _no_user_configuration(monkeypatch):
    """The two loaders that would read ``~/.config/mmr`` when propose sizes an
    order itself: a fixed sizing config and a fixed daily-loss limit."""
    config = PositionSizingConfig(base_position_usd=10_000.0, min_position_usd=1.0, max_position_usd=1_000_000.0,
                                  volatility_adjustment=False)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: config))
    monkeypatch.setattr(sdk_module, '_gate_daily_loss_limit', lambda: 2_000.0)


# --------------------------------------------------------------------------
# 1. propose never modifies the dict it was handed
# --------------------------------------------------------------------------

# Every key propose itself writes, or approve later reads, is among the keys a
# caller's dict may already hold: a copy that skipped "its own" keys, or wrote
# through for one of them, is caught.
_KEYS = ['con_id', 'conId', 'unresolved_at_propose', 'auto_sized', 'sizing_blocked', 'sizing_result',
         'snapshot', 'leverage_estimate', 'group_warning', 'submission_quantity', 'strategy',
         'client_intent_id', 'auto_executed', 'note', 'batch']
_LEAVES = st.one_of(st.none(), st.booleans(), st.integers(-5, 5), st.floats(-1, 1), st.text(max_size=8))
_VALUES = st.recursive(
    _LEAVES,
    lambda children: st.one_of(st.lists(children, max_size=3),
                               st.dictionaries(st.text(max_size=4), children, max_size=3)),
    max_leaves=6)
_ANY_METADATA = st.dictionaries(st.sampled_from(_KEYS), _VALUES, max_size=6)

# How propose comes to write a key of its own, and the key it writes then.
_WAYS = {
    'propose resolves the symbol and pins its conId': 'con_id',
    'the trader service cannot be reached': 'unresolved_at_propose',
    'the resolution fails in transport': 'unresolved_at_propose',
    'propose sizes the order itself': 'auto_sized',
    'the sizer refuses to size it': 'sizing_blocked',
}


def _desk(store_path, way: str):
    rpc = RecordingRpc()
    if way == 'the trader service cannot be reached':
        rpc.is_setup = False
    elif way == 'the resolution fails in transport':
        rpc.faults['resolve_symbol'] = TimeoutError('no reply within the RPC timeout')
    elif way == 'the sizer refuses to size it':
        rpc.account_values = {'NetLiquidation': {'value': '0', 'currency': 'EUR'}}
    # (The sizer looks for daily bars; it is given a history file of its own
    # rather than the proposal store's.)
    return rpc, make_sdk(store_path, rpc, history_duckdb_path=store_path + '.history')


# Keys propose may write for a proposal made in each way - into the STORED
# row. Every other key of the caller's dict must be stored exactly as given.
_SIZING = {'propose sizes the order itself', 'the sizer refuses to size it'}
_UNRESOLVED = {'the trader service cannot be reached', 'the resolution fails in transport'}


def _written_by_propose(way: str, pinned_by_the_caller: bool) -> set:
    written = {'snapshot', 'leverage_estimate'}             # the best-effort record after the row is stored
    if not pinned_by_the_caller:
        written.add('unresolved_at_propose' if way in _UNRESOLVED else 'con_id')
    if way in _SIZING:
        written |= {'auto_sized', 'sizing_blocked', 'sizing_result'}
    return written


def _size(way: str) -> dict:
    return {} if way in ('propose sizes the order itself', 'the sizer refuses to size it') else {'quantity': 3.0}


@_SETTINGS
@example(instrument=AMD, way='propose resolves the symbol and pins its conId', handed={'batch': 'monday'})
@example(instrument=NVDA, way='propose sizes the order itself', handed={})
@example(instrument=BHP, way='the sizer refuses to size it', handed={'note': ['a', {'b': 1}]})
@example(instrument=BHP_ADR, way='the trader service cannot be reached', handed={'strategy': 'orb_bhp'})
@given(instrument=st.sampled_from(CATALOGUE), way=st.sampled_from(sorted(_WAYS)), handed=_ANY_METADATA)
def test_propose_never_modifies_the_dict_it_was_handed(store_path, instrument, way, handed):
    """For ALL listings, ALL metadata dicts and every way propose comes to
    write a key of its own: afterwards the caller's dict equals a deep copy
    taken before the call - no key added, none replaced, no nested value
    changed - and the key propose wrote is in the STORED row.

    (A dict that already names a conId is its caller's pin: propose resolves
    nothing for it and writes no pin, so the key it would have written is only
    looked for when the dict held none.)
    """
    rpc, sdk = _desk(store_path, way)
    before = copy.deepcopy(handed)
    pinned_by_the_caller = bool(handed.get('con_id') or handed.get('conId'))

    proposal_id, _, _ = sdk.propose(instrument.symbol, 'BUY', metadata=handed, **_size(way), **instrument.hints)

    assert handed == before, 'propose changed the dict it was handed'
    stored = sdk._proposal_store().get(proposal_id).metadata
    wrote = _WAYS[way]
    if wrote in ('auto_sized', 'sizing_blocked'):
        assert stored[wrote] is True and 'sizing_result' in stored, 'the control: the sizing was stored'
    elif not pinned_by_the_caller:
        assert stored[wrote] == (instrument.con_id if wrote == 'con_id' else True), (
            'the control: what propose wrote is in the stored row')
    for key in set(before) - _written_by_propose(way, pinned_by_the_caller):
        assert stored[key] == before[key], f"the caller's {key!r} was not stored as given"


@pytest.mark.parametrize('first, second', [(first, second) for first in CATALOGUE for second in CATALOGUE
                                           if first is not second],
                         ids=lambda instrument: f'{instrument.symbol}:{instrument.con_id}')
def test_two_proposals_made_with_one_dict_pin_two_conids(store_path, first, second):
    """For ALL ordered pairs of distinct listings: one dict handed to both
    proposals. Each stored row is pinned to ITS OWN listing, the dict still
    holds exactly what the caller put in it, and approving the second sends
    the second listing.

    The counterexample was AMD then NVDA: the NVDA row carried AMD's conId
    and approval placed AMD. The two BHP listings (one ticker, two conIds)
    and the non-stocks are in the table.
    """
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    shared = {'batch': 'monday-rebalance', 'tags': ['a', 'b']}

    one, _, _ = sdk.propose(first.symbol, 'BUY', quantity=2.0, metadata=shared, **first.hints)
    two, _, _ = sdk.propose(second.symbol, 'BUY', quantity=2.0, metadata=shared, **second.hints)

    store = sdk._proposal_store()
    assert store.get(one).metadata['con_id'] == first.con_id
    assert store.get(two).metadata['con_id'] == second.con_id
    assert shared == {'batch': 'monday-rebalance', 'tags': ['a', 'b']}

    assert sdk.approve(two).is_success()
    (request,) = sent(rpc)
    assert request['contract'].conId == second.con_id and request['contract'].symbol == second.symbol


def test_a_pin_the_caller_wrote_is_still_honoured_and_still_the_caller_s(store_path):
    """The other half of "never modifies": the copy is of the caller's dict,
    not instead of it. A conId the caller pinned (the AutoExecutor's shape,
    and the only identity of an option) is stored and traded, under either
    spelling of the key - and it is the caller's dict that says so afterwards.
    """
    for key, instrument in (('con_id', BHP_ADR), ('conId', BHP)):
        rpc = RecordingRpc()
        sdk = make_sdk(store_path, rpc)
        handed = {key: instrument.con_id, 'strategy': 'orb_bhp'}
        # No venue hints: for the ticker BHP only the pin says which listing.
        proposal_id, _, _ = sdk.propose('BHP', 'SELL', quantity=7.0, metadata=handed)
        assert handed == {key: instrument.con_id, 'strategy': 'orb_bhp'}
        stored = sdk._proposal_store().get(proposal_id).metadata
        assert stored[key] == instrument.con_id and stored['strategy'] == 'orb_bhp'
        assert sdk.approve(proposal_id).is_success()
        (request,) = sent(rpc)
        assert request['contract'].conId == instrument.con_id


def test_propose_with_no_metadata_at_all_stores_its_pin(store_path):
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    for metadata in (None, {}):
        proposal_id, _, _ = sdk.propose(AMD.symbol, 'BUY', quantity=1.0, metadata=metadata, **AMD.hints)
        assert sdk._proposal_store().get(proposal_id).metadata['con_id'] == AMD.con_id


# --------------------------------------------------------------------------
# 2. The review block shows every field of the execution spec
# --------------------------------------------------------------------------

_SPEC_FIELDS = [field.name for field in dataclasses.fields(ExecutionSpec)]

# A spec in which NO field has its default value and no two fields share a
# value: a block that showed a constant, or one field's value under another's
# name, differs from it somewhere.
_NOTHING_DEFAULT = ExecutionSpec(
    order_type='LIMIT', limit_price=41.5, exit_type='BRACKET', take_profit_price=55.25, stop_loss_price=33.75,
    trailing_stop_percent=2.5, trailing_stop_amount=1.75, tif='GTD', outside_rth=False,
    good_till_date='20261231 16:00:00', allow_overnight=True)


def test_the_spec_used_below_leaves_no_field_at_its_default():
    default = ExecutionSpec()
    values = [getattr(_NOTHING_DEFAULT, name) for name in _SPEC_FIELDS]
    assert all(getattr(_NOTHING_DEFAULT, name) != getattr(default, name) for name in _SPEC_FIELDS)
    assert len({repr(value) for value in values}) == len(values)


def _detail_of(store_path, spec) -> dict:
    """The review of a stored row carrying ``spec``. The row is written by the
    store itself: the store keeps any spec, valid as an order or not, and what
    is under test is what the review shows of it."""
    sdk = make_sdk(store_path)
    proposal_id = sdk._proposal_store().add(TradeProposal(
        symbol='AMD', action='BUY', quantity=5.0, execution=spec, metadata={'con_id': AMD.con_id}))
    return sdk.proposal_detail(proposal_id)


@pytest.mark.parametrize('spec', [_NOTHING_DEFAULT, ExecutionSpec()], ids=['nothing-default', 'all-default'])
def test_every_field_of_the_execution_spec_is_in_the_trusted_block_with_its_value(store_path, spec):
    """Structural, so that the next field cannot be forgotten the way
    ``allow_overnight`` was: every ``dataclasses.fields(ExecutionSpec)`` name
    is a key of the TRUSTED block - and of the flat block beside it - and the
    value shown is the stored spec's own."""
    detail = _detail_of(store_path, spec)
    trusted = detail['trusted']
    assert set(_SPEC_FIELDS) <= set(trusted), sorted(set(_SPEC_FIELDS) - set(trusted))
    assert set(_SPEC_FIELDS) <= set(detail), sorted(set(_SPEC_FIELDS) - set(detail))
    for name in _SPEC_FIELDS:
        assert trusted[name] == getattr(spec, name), name
        assert detail[name] == getattr(spec, name), name
        assert type(trusted[name]) is type(getattr(spec, name)), name


@pytest.mark.parametrize('allow_overnight', [True, False])
def test_the_review_shows_whether_an_opening_limit_may_trade_overnight(store_path, allow_overnight):
    """The field that was missing, through the real store: what the reviewer
    is shown is what approval sends."""
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    spec = ExecutionSpec(order_type='LIMIT', limit_price=41.5, allow_overnight=allow_overnight)
    proposal_id, _, _ = sdk.propose(AMD.symbol, 'BUY', quantity=5.0, execution=spec, **AMD.hints)
    detail = sdk.proposal_detail(proposal_id)
    assert detail['trusted']['allow_overnight'] is allow_overnight
    assert detail['allow_overnight'] is allow_overnight

    assert sdk.approve(proposal_id).is_success()
    (request,) = sent(rpc)
    assert request['execution_spec']['allow_overnight'] is allow_overnight
