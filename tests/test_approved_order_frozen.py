"""The ``ApprovedOrder`` token: all five fields frozen, no deletion, mint-only.

``tests/invariants/test_approved_order.py`` is the invariant of record. It
parametrises four of the token's five slots for rebinding, never deletes an
attribute, and is outside the mutation oracle (it shells out to ``ty``), so
``trader/trading/approved_order.py`` could be weakened without a failing test:

  * ``exit_reason`` made re-bindable after minting (it is the field the sink
    reads to decide whether an exit is coordinated against working orders);
  * ``__delattr__`` allowed (an attribute removed from a spent token);
  * the constructor's sentinel check, the refusal to pickle or copy, and the
    ``repr`` the chokepoint writes into every ``placement refused`` log line.

This file pins those on the real module with real ib_async contracts and
orders. Nothing here is a new rule: every test passes on the code as it stood
at a46ee8a.

Not asserted, on purpose: that ``object.__setattr__`` or ``object.__new__``
cannot forge or alter a token. The module documents reflection as a residual
(approved_order.py, "Threat model"), and whether the sink should check a
minted identity is the owner's decision (stated as a strict xfail in
``tests/invariants/test_gate_evidence.py``).
"""
import copy
import pickle

import pytest
from ib_async import Option, Stock

from trader.common.ib_compat import new_limit_order, new_stop_order
from trader.trading import approved_order
from trader.trading.approved_order import ApprovedOrder, ExitReason, mint_approved_order

FIELDS = ('contract', 'order', 'is_exit', 'checks', 'exit_reason')
FROZEN = 'ApprovedOrder is frozen'
MINT_ONLY = ('ApprovedOrder is mint-only — construct it via the gate '
             '(trader.trading.approved_order.mint_approved_order)')
NOT_SERIALIZABLE = 'ApprovedOrder is not serializable (mint-only capability token)'


def _stock():
    return Stock('AUDIT', 'SMART', 'USD', conId=100)


def _option():
    return Option('AUDIT', '20271217', 12.5, 'C', 'SMART', multiplier='100', currency='USD', conId=200)


def _open_token(reason=None):
    order = new_limit_order('BUY', 7, 9.5, account='DU_REVIEW_FAKE', tif='DAY', orderRef='orb_review')
    record = {'concentration': 'pass', 'leverage': 'skipped:forex-cash'}
    return mint_approved_order(_option(), order, is_exit=False, checks=record, exit_reason=reason), order, record


def _open_token_as_the_order_paths_mint_it():
    """Both order paths mint every OPENING entry with is_exit=False AND
    exit_reason=POSITION_CLASSIFIED (pinned at the real sink in
    tests/test_chokepoint_sink_evidence.py, section 6): the opening token that
    exists in production states a reason."""
    return _open_token(ExitReason.POSITION_CLASSIFIED)[0]


_KINDS = [lambda: _open_token()[0], _open_token_as_the_order_paths_mint_it, lambda: _exit_token()[0]]
_KIND_IDS = ['open', 'open-as-the-order-paths-mint-it', 'exit']


def _exit_token(reason=ExitReason.VALIDATED_STANDALONE):
    order = new_stop_order('SELL', 37.5, 8.25, account='DU_REVIEW_FAKE', tif='GTC', orderRef='global')
    return mint_approved_order(_stock(), order, is_exit=True, exit_reason=reason), order


def _snapshot(token):
    return {name: getattr(token, name) for name in FIELDS}


# ---------------------------------------------------------------------------
# What a minted token carries
# ---------------------------------------------------------------------------

def test_the_token_has_exactly_five_fields_and_no_instance_dict():
    assert ApprovedOrder.__slots__ == FIELDS
    token, _order, _record = _open_token()
    assert not hasattr(token, '__dict__'), 'an instance dict would accept attributes the slots do not declare'


def test_mint_carries_the_contract_the_order_and_the_decision():
    token, order, record = _open_token()
    assert token.contract.conId == 200 and token.contract.multiplier == '100'
    assert token.order is order
    assert token.is_exit is False
    assert token.checks == {'concentration': 'pass', 'leverage': 'skipped:forex-cash'} == record
    assert token.exit_reason is None

    exit_token, exit_order = _exit_token(ExitReason.PROTECTIVE_CHILD)
    assert exit_token.contract.conId == 100
    assert exit_token.order is exit_order
    assert exit_token.is_exit is True
    assert exit_token.checks == {}
    assert exit_token.exit_reason is ExitReason.PROTECTIVE_CHILD


@pytest.mark.parametrize('reason', list(ExitReason))
def test_every_exit_reason_survives_minting(reason):
    token, _order = _exit_token(reason)
    assert token.exit_reason is reason


@pytest.mark.parametrize('reason', [*ExitReason, None], ids=lambda r: r.value if r else 'no-reason')
def test_an_opening_token_carries_the_reason_it_was_minted_with_and_stays_an_opening(reason):
    """A reason does not make a token an exit, and an opening token does not
    lose its reason: mint records exactly the decision it was handed."""
    token, _order, _record = _open_token(reason)
    assert token.is_exit is False
    assert token.exit_reason is reason


def test_exit_reasons_are_the_three_documented_rules():
    assert {reason.name: reason.value for reason in ExitReason} == {
        'POSITION_CLASSIFIED': 'position_classified',
        'PROTECTIVE_CHILD': 'protective_child',
        'VALIDATED_STANDALONE': 'validated_standalone',
    }


def test_a_token_minted_without_a_record_gets_its_own_empty_one():
    first, _ = _exit_token()
    second, _ = _exit_token()
    assert first.checks == {} and second.checks == {}
    assert first.checks is not second.checks, 'one shared default record would leak between tokens'
    explicit = mint_approved_order(_stock(), new_limit_order('BUY', 1, 2.0), is_exit=False, checks=None)
    assert explicit.checks == {} and explicit.checks is not first.checks


# ---------------------------------------------------------------------------
# Frozen: all five fields, against rebinding AND deletion
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('field', FIELDS)
@pytest.mark.parametrize('make', _KINDS, ids=_KIND_IDS)
def test_no_field_can_be_rebound_after_minting(make, field):
    token = make()
    before = _snapshot(token)
    for value in (object(), None, True, ExitReason.PROTECTIVE_CHILD, {}):
        with pytest.raises(AttributeError) as refused:
            setattr(token, field, value)
        assert str(refused.value) == FROZEN
    after = _snapshot(token)
    assert all(after[name] is before[name] for name in FIELDS)


def test_an_exit_claim_cannot_be_relabelled_after_minting():
    """The fifth field. ``exit_reason`` decides at the sink whether an exit is
    coordinated against the working orders (PROTECTIVE_CHILD is not), so
    re-labelling a minted exit is not cosmetic."""
    token, _order = _exit_token(ExitReason.POSITION_CLASSIFIED)
    with pytest.raises(AttributeError):
        token.exit_reason = ExitReason.PROTECTIVE_CHILD
    assert token.exit_reason is ExitReason.POSITION_CLASSIFIED
    opening, _order, _record = _open_token()
    with pytest.raises(AttributeError):
        opening.exit_reason = ExitReason.VALIDATED_STANDALONE
    with pytest.raises(AttributeError):
        opening.is_exit = True
    assert opening.exit_reason is None and opening.is_exit is False


@pytest.mark.parametrize('field', FIELDS)
@pytest.mark.parametrize('make', _KINDS, ids=_KIND_IDS)
def test_no_field_can_be_deleted_after_minting(make, field):
    token = make()
    before = _snapshot(token)
    with pytest.raises(AttributeError) as refused:
        delattr(token, field)
    assert str(refused.value) == FROZEN
    after = _snapshot(token)        # every field is still readable ...
    assert all(after[name] is before[name] for name in FIELDS)     # ... and unchanged


@pytest.mark.parametrize('name', ['approved', 'gate_result', 'account', '_key', '__dict__'])
def test_no_new_attribute_can_be_added_or_deleted(name):
    token, _order, _record = _open_token()
    with pytest.raises(AttributeError) as refused:
        setattr(token, name, 'x')
    assert str(refused.value) == FROZEN
    with pytest.raises(AttributeError) as refused:
        delattr(token, name)
    assert str(refused.value) == FROZEN


# ---------------------------------------------------------------------------
# Mint-only: the constructor, copies and pickles
# ---------------------------------------------------------------------------

def test_construction_without_the_mint_key_is_refused():
    order = new_limit_order('BUY', 7, 9.5)
    with pytest.raises(RuntimeError) as refused:
        ApprovedOrder(contract=_stock(), order=order)
    assert str(refused.value) == MINT_ONLY
    for wrong_key in (object(), None, True, 'mint', approved_order.mint_approved_order):
        with pytest.raises(RuntimeError) as refused:
            ApprovedOrder(wrong_key, contract=_stock(), order=order, is_exit=True)
        assert str(refused.value) == MINT_ONLY


def test_a_token_built_with_nothing_but_its_payload_is_the_gated_kind():
    """The constructor's own defaults (mint always states them): NOT an exit,
    an empty record, no exit reason — i.e. the kind the sink refuses unless it
    carries passing evidence. A default of ``is_exit=True`` would turn every
    omission into an ungated order."""
    order = new_limit_order('BUY', 7, 9.5)
    token = ApprovedOrder(approved_order._MINT_KEY, contract=_stock(), order=order)
    assert token.is_exit is False
    assert token.checks == {}
    assert token.exit_reason is None
    assert token.order is order and token.contract.conId == 100
    assert repr(token) == 'ApprovedOrder(BUY 7 AUDIT, open)'


def test_the_key_is_positional_only_and_the_payload_keyword_only():
    order = new_limit_order('BUY', 7, 9.5)
    with pytest.raises(TypeError):
        ApprovedOrder(_key=approved_order._MINT_KEY, contract=_stock(), order=order)   # key by name
    with pytest.raises(TypeError):
        ApprovedOrder(approved_order._MINT_KEY, _stock(), order)                      # payload by position
    with pytest.raises(TypeError):
        mint_approved_order(_stock(), order, True)                                    # is_exit by position
    with pytest.raises(TypeError):
        mint_approved_order(_stock(), order)                                          # is_exit must be stated


def test_a_token_cannot_be_copied_or_pickled():
    for token in (_open_token()[0], _exit_token()[0]):
        for clone in (copy.copy, copy.deepcopy, pickle.dumps,
                      lambda t: t.__reduce__(), lambda t: t.__reduce_ex__(pickle.HIGHEST_PROTOCOL)):
            with pytest.raises(TypeError) as refused:
                clone(token)
            assert str(refused.value) == NOT_SERIALIZABLE


# ---------------------------------------------------------------------------
# The repr: what a `placement refused` log line says about the order
# ---------------------------------------------------------------------------

def test_repr_names_the_side_the_quantity_the_instrument_and_the_claim():
    opening, _order, _record = _open_token()
    assert repr(opening) == 'ApprovedOrder(BUY 7 AUDIT, open)'
    for reason, label in ((ExitReason.POSITION_CLASSIFIED, 'exit:position_classified'),
                          (ExitReason.PROTECTIVE_CHILD, 'exit:protective_child'),
                          (ExitReason.VALIDATED_STANDALONE, 'exit:validated_standalone'),
                          (None, 'exit:UNATTRIBUTED')):
        token, _order = _exit_token(reason)
        assert repr(token) == f'ApprovedOrder(SELL 37.5 AUDIT, {label})'


def test_repr_of_an_opening_token_ignores_the_exit_reason_it_states():
    """`open` is decided by is_exit alone. Every opening entry the order paths
    mint states POSITION_CLASSIFIED, so this is the repr in the `placement
    refused` line of every refused opening order: a stated reason must not
    make it read like an exit."""
    for reason in ExitReason:
        order = new_limit_order('BUY', 7, 9.5)
        token = mint_approved_order(_stock(), order, is_exit=False, checks={'concentration': 'pass'},
                                    exit_reason=reason)
        assert repr(token) == 'ApprovedOrder(BUY 7 AUDIT, open)'


def test_repr_survives_a_payload_with_no_symbol_action_or_quantity():
    token = mint_approved_order(object(), object(), is_exit=False)      # type: ignore[arg-type]
    assert repr(token) == 'ApprovedOrder(? ? ?, open)'
