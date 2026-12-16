"""What reaches the broker for an EXIT whose proposal was typed in another
spelling of its instrument's symbol (unit D83, owner decision 24).

Unit D83 changes what ``MMR.propose`` STORES: the row holds the symbol of the
contract propose resolved (``AUDIT``), not the text the caller typed
(``audit``, ``AUDIT `` with a space), and the typed text is kept in the
metadata. ``propose`` -> ``approve`` is an exit path - every operator close of
a proposal goes through it - and the server compares the stored symbol with
the contract that is sent before it authorises an OPENING. So this file sends
exits through the real stack in exactly the state the unit touches - a
proposal typed in another spelling, resolved by propose itself - and pins,
order by order and cancel by cancel, what the broker receives.

It was written as a DIFFERENTIAL: every scenario was run on the tree before
the unit (fc65ecbc) and on the tree with it.

  * UNCHANGED - eleven exits: a plain close, a partial close, an exit beside
    a working stop, the cover of a short, a strategy's close and an
    executor's close (its conId pinned by the caller), each in two spellings
    where a spelling applies. The orders and cancels the broker received, in
    order, were identical on the two trees; the expected values below are the
    ones recorded BEFORE. A reduction was always forwarded whatever the
    server's match says about the proposal, so the spelling of the stored
    symbol never decided an exit.

  * CHANGED - the opening half of a position-crossing order, and a plain
    opening (the control). Before, the server refused the opening for its
    spelling (BUG-56: the stored text ``audit`` is not IB's ``AUDIT``) and
    sent only the reduction; now the row holds ``AUDIT`` and the approved
    proposal authorises its own opening. The reduction half is sent exactly
    as before, first, and in full. This is the unit's stated repair ("a
    proposal typed in another spelling of its instrument's symbol is
    authorised at approval"); each test says what the older tree sent.

Everything runs for real except the broker (``tests/test_approve_exit_
orders.py``: the SDK, the proposal store, ``TraderServiceApi`` and the
coordinated ``Trader`` with the approval requirement ON, the deployed
setting). Only the wire is asserted, so that the same file runs on both
trees.
"""
from __future__ import annotations

import pytest

from test_approve_exit_orders import Stack, cancelled, placed, stack  # noqa: F401  (stack: the fixture)
from trader.trading.proposal import ExecutionSpec

SPELLINGS = ['audit', 'AUDIT ']
STRATEGY = {'strategy': 'orb_audit', 'client_intent_id': 'orb_audit:close:1'}
STRATEGY_OWNER = 'orb_audit|mmr:orb_audit:close:1'


def _typed(s: Stack, typed: str, action: str, quantity: float, *, metadata=None):
    """Propose under ``typed`` - a spelling the catalogue answers for, as the
    trader's does - with no conId of the caller's, and approve it."""
    contract = s.contract
    s.sdk.resolve = lambda symbol, **kwargs: (
        [contract] if symbol in (contract.conId, contract.symbol, typed) else [])
    proposal_id, _, _ = s.sdk.propose(
        symbol=typed, action=action, quantity=quantity,
        execution=ExecutionSpec(order_type='MARKET', exit_type='NONE'),
        sec_type=contract.secType, exchange=contract.exchange, currency=contract.currency,
        metadata=metadata)
    s.sdk.approve(proposal_id)
    return proposal_id


# --------------------------------------------------------------------------
# UNCHANGED: the exits
# --------------------------------------------------------------------------

@pytest.mark.parametrize('typed', SPELLINGS)
def test_a_plain_close_typed_in_another_spelling(stack, typed):
    s = stack(held=100)
    _typed(s, typed, 'SELL', 100)
    assert s.wire == [placed(1, 'SELL', 'MKT', 100)]


@pytest.mark.parametrize('typed', SPELLINGS)
def test_a_partial_close_typed_in_another_spelling(stack, typed):
    s = stack(held=100)
    _typed(s, typed, 'SELL', 40)
    assert s.wire == [placed(1, 'SELL', 'MKT', 40)]


@pytest.mark.parametrize('typed', SPELLINGS)
def test_an_exit_beside_a_working_stop_typed_in_another_spelling(stack, typed):
    """The operator's stop covers the whole holding; the close replaces it."""
    s = stack(held=100)
    stop = s.working_stop(100)
    del s.wire[:]
    _typed(s, typed, 'SELL', 100)
    assert s.wire == [cancelled(stop), placed(stop + 1, 'SELL', 'MKT', 100)]


@pytest.mark.parametrize('typed', SPELLINGS)
def test_the_cover_of_a_short_typed_in_another_spelling(stack, typed):
    s = stack(held=-50)
    _typed(s, typed, 'BUY', 50)
    assert s.wire == [placed(1, 'BUY', 'MKT', 50)]


@pytest.mark.parametrize('typed', SPELLINGS)
def test_a_strategys_close_typed_in_another_spelling(stack, typed):
    s = stack(held=100)
    _typed(s, typed, 'SELL', 100, metadata=dict(STRATEGY))
    assert s.wire == [placed(1, 'SELL', 'MKT', 100, owner=STRATEGY_OWNER)]


def test_an_executors_close_with_the_conid_it_pins(stack):
    """The executor pins the conId itself: propose resolves nothing for it,
    and its row and its order are what they were."""
    s = stack(held=100)
    proposal_id = s.propose('SELL', quantity=100, metadata=dict(STRATEGY))
    s.sdk.approve(proposal_id)
    assert s.wire == [placed(1, 'SELL', 'MKT', 100, owner=STRATEGY_OWNER)]
    assert s.proposals.get(proposal_id).symbol == s.contract.symbol


# --------------------------------------------------------------------------
# CHANGED: the opening the spelling used to refuse
# --------------------------------------------------------------------------

@pytest.mark.parametrize('typed', SPELLINGS)
def test_the_reduction_half_of_a_position_crossing_order_typed_in_another_spelling(stack, typed):
    """SELL 150 against 100 long. The reduction - SELL 100 - goes out first
    and whole, as it always did. BEFORE: the wire ended there; the opening
    remainder was refused for the spelling of the stored symbol. NOW the
    approved proposal authorises its own remainder, SELL 50."""
    s = stack(held=100)
    _typed(s, typed, 'SELL', 150)
    assert s.wire[:1] == [placed(1, 'SELL', 'MKT', 100)], 'the reduction: unchanged'
    assert s.wire[1:] == [placed(2, 'SELL', 'MKT', 50)]


@pytest.mark.parametrize('typed', SPELLINGS)
def test_an_opening_typed_in_another_spelling_is_authorised_by_its_own_proposal(stack, typed):
    """The control beside the exits, not an exit. BEFORE: nothing was sent
    ("Opening authorization refused"). NOW: the order that was approved."""
    s = stack(held=0)
    _typed(s, typed, 'BUY', 5)
    assert s.wire == [placed(1, 'BUY', 'MKT', 5)]
