"""A multiplier that is not a positive finite number values nothing.

Owner decision 26, the interim refusal (fix unit D84, BUG-27): "read a
multiplier that is not a positive finite number as NaN, which leaves that
opening not evaluable. Only a raw RPC peer can send one."

``TradeExecutioner._multiplier`` is the one reader every server-side valuation
of an opening goes through (the expressive path's concentration value, the
direct path's, the limit backfill inside ``TradeExecutioner.place_order`` and
the approver tier). Until this unit it returned what the text spelled: '0'
valued an opening of half the account at nothing (concentration
``skipped:zero-notional``) and it was placed under a 10% cap.

The exits in these states are ``tests/test_exits_when_the_contract_states_little.py``.
What a POSITIVE multiplier the caller made up does ('0.001') is not this
unit's: the server reads it from the instrument once it resolves the conId
(D85; the pin is in ``tests/test_gate_inputs_order_path.py``).
"""

from __future__ import annotations

import math

import pytest
from ib_async import Contract

from gate_harness import PATHS, audit, gate_trader, place, placed, shut_down, submissions
from trader.trading.executioner import TradeExecutioner

NAN = float('nan')
DERIVATIVES = ('OPT', 'FUT', 'FOP')
EVERY_TYPE = ('STK', 'CASH', 'WAR', '') + DERIVATIVES
NOT_A_SIZE = ('0', '0.0', '-1', '-0.5', 'inf', '-inf', 'nan', 'abc', '1e999', -1, -0.001, float('inf'), NAN)


def _read(multiplier, sec_type='STK') -> float:
    return TradeExecutioner._multiplier(Contract(conId=100, secType=sec_type, multiplier=multiplier))


# ------------------------------------------------------------------------------- the reader

@pytest.mark.parametrize('sec_type', EVERY_TYPE)
@pytest.mark.parametrize('multiplier', NOT_A_SIZE, ids=repr)
def test_a_stated_multiplier_that_is_not_a_positive_finite_number_is_not_known(multiplier, sec_type):
    assert math.isnan(_read(multiplier, sec_type))


@pytest.mark.parametrize('sec_type', EVERY_TYPE)
@pytest.mark.parametrize(('multiplier', 'value'), [
    ('100', 100.0), (100, 100.0), ('50', 50.0), (0.001, 0.001), ('0.001', 0.001), ('1', 1.0),
    (' 100 ', 100.0), ('5e-324', 5e-324), (1.7976931348623157e308, 1.7976931348623157e308)], ids=repr)
def test_a_positive_finite_multiplier_is_read_as_it_is_stated(multiplier, value, sec_type):
    assert _read(multiplier, sec_type) == value


@pytest.mark.parametrize('blank', ['', None, 0, 0.0, False], ids=repr)
def test_a_blank_multiplier_keeps_its_reading(blank):
    """One for anything but a derivative, whose size is then not known. (A
    number that is zero is blank here, as it always was: the text '0' is the
    stated multiplier.)"""
    for sec_type in ('STK', 'CASH', 'WAR', ''):
        assert _read(blank, sec_type) == 1.0
    for sec_type in DERIVATIVES:
        assert math.isnan(_read(blank, sec_type))


def test_an_integer_too_large_for_a_float_still_raises():
    """Not covered by the answer: today's handling stays (the direct path
    reads the multiplier inside a guard for exactly this)."""
    with pytest.raises(OverflowError):
        _read(10 ** 400)


# --------------------------------------------------------------------------- the order paths

def _stated(multiplier):
    contract = audit()
    contract.multiplier = multiplier
    return contract


UNUSABLE = ('0', '-1', 'inf', 'nan', 'abc')


def _not_evaluable(trader, result) -> None:
    assert not result.is_success(), 'an opening that cannot be valued was reported placed'
    assert placed(trader) == []
    assert submissions(trader.event_store.events) == []
    text = (result.error or '').lower()
    assert 'concentration' in text or 'position value' in text, result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('multiplier', UNUSABLE)
async def test_an_opening_whose_contract_states_an_unusable_multiplier_is_not_evaluable(path, multiplier):
    """BUY 10 at 10.00 is 142 CAD in a 250,000 CAD account - an order every
    gate admits when its contract states no multiplier. Stated as one that is
    no size, it has no value, and the gate refuses what it cannot value."""
    control, _ = gate_trader()
    admitted = await place(control, path, audit(), 'BUY', 10, limit=10.0)
    shut_down(control)
    assert admitted.is_success(), admitted.error
    assert placed(control) == [(100, 'BUY', 10.0, 'LMT', 10.0)]

    trader, _ = gate_trader()
    result = await place(trader, path, _stated(multiplier), 'BUY', 10, limit=10.0)
    shut_down(trader)
    _not_evaluable(trader, result)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize(('action', 'limit'), [('BUY', None), ('SELL', None), ('SELL', 9.98)],
                         ids=['market-buy', 'market-short', 'limit-short'])
async def test_an_opening_valued_off_the_quote_is_not_evaluable_either(path, action, limit):
    """The valuations that read the live price, not the order's limit: a
    market order, and a SELL that opens a short."""
    trader, _ = gate_trader()
    result = await place(trader, path, _stated('0'), action, 10, limit=limit)
    shut_down(trader)
    _not_evaluable(trader, result)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_half_the_account_stated_with_a_multiplier_of_zero_is_refused(path):
    """The register's case: BUY 8,800 at 10.00 USD is 49.98% of the account
    against a 10% cap; with multiplier '0' it was valued at nothing and placed."""
    trader, _ = gate_trader()
    result = await place(trader, path, _stated('0'), 'BUY', 8_800, limit=10.0)
    shut_down(trader)
    _not_evaluable(trader, result)


@pytest.mark.asyncio
@pytest.mark.parametrize('multiplier', UNUSABLE)
async def test_the_approver_tier_cannot_value_it(multiplier):
    """The third opening valuation reads the same reader: not evaluable, and
    with the tier on that is a refusal (it was already for '0': the tier's
    arithmetic is ``order_notional``, which never took a multiplier of 0)."""
    trader, _ = gate_trader()
    try:
        assert await trader._tier_notional(_stated(multiplier), 'BUY', 10, 'LIMIT', 10.0) == (0.0, False)
        valued, evaluable = await trader._tier_notional(audit(), 'BUY', 10, 'LIMIT', 10.0)
        assert evaluable is True and valued > 0
    finally:
        shut_down(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('multiplier', UNUSABLE)
async def test_an_order_through_zero_places_its_reduction_and_not_the_opening_it_cannot_value(path, multiplier):
    """Held 10, SELL 15: the close of 10 goes out, the new short of 5 has no
    value and does not."""
    trader, books = gate_trader()
    books.hold(audit(), 10)
    result = await place(trader, path, _stated(multiplier), 'SELL', 15, limit=10.02)
    shut_down(trader)
    assert placed(trader) == [(100, 'SELL', 10.0, 'LMT', 10.02)], result.error


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('multiplier', UNUSABLE)
async def test_a_close_is_placed_whatever_multiplier_its_contract_states(path, multiplier):
    trader, books = gate_trader()
    books.hold(audit(), 100)
    result = await place(trader, path, _stated(multiplier), 'SELL', 100)
    shut_down(trader)
    assert result.is_success(), result.error
    assert placed(trader) == [(100, 'SELL', 100.0, 'MKT', None)]
    row, = submissions(trader.event_store.events)
    # the audit row of an exit said "not evaluable" for such a multiplier before as well
    assert (row.metadata['exit_class'], row.metadata['notional'], row.metadata['notional_evaluable']) == (
        True, 0.0, False)
