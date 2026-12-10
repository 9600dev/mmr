"""Invariant of record: an amount is a budget in the ACCOUNT's currency.

``mmr propose X BUY --amount N`` (and a strategy's ``trade_amount``) states a
notional in the account's base currency. Approval turns it into whole shares -
or contracts - of an instrument that may be quoted in another currency and may
control 50 or 100 units each. The harms this file forbids:

  * OVERSPENDING: an order whose cost in the account's currency exceeds the
    amount (a dropped or inverted FX conversion, an ignored multiplier, a
    round-up);
  * a size that is not the amount's at all: an order far smaller than the
    budget buys (the same errors in the other direction);
  * sizing on a number that is not a price: IB's ``-1`` / ``0`` / NaN "no
    quote", an FX rate that is missing, zero, negative or not finite. In every
    such case NOTHING is sent, and the refusal says that nothing was sent.

Driven through the real ``MMR.propose`` / ``MMR.approve``, ``MMR._to_base``,
the ``order_math`` kernel and a real ``ProposalStore``; the quote and the FX
table come from a recording RPC seam (``tests/approve_pipeline_fakes.py``).
The oracle is exact rational arithmetic over the generated inputs, with a
relative slack of one part in a billion for the binary floating point inside
the sizing - nine orders of magnitude tighter than any defect above.

WHICH price an amount is sized at is an open owner decision and this file is
deliberately silent about it beyond what is documented today: the SDK sizes
at the LAST trade (``tests/test_proposal_budget_match.py`` records that as
intended), so the ceiling is asserted at the last trade and "one more share
would not fit" at the highest side of the quote. Both stay true if sizing
moves to a higher side; neither claims the amount is a ceiling at the price
the order can actually pay.
"""
from __future__ import annotations

import math
from fractions import Fraction

import pytest
from hypothesis import HealthCheck, event, example, given, settings, strategies as st

from approve_pipeline_fakes import (
    AAPL_CALL, AMD, BHP, CATALOGUE, ES_FUTURE, INF, NAN, SHOP, Quote, RecordingRpc, make_sdk, sent,
)

_SETTINGS = settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.too_slow])
_SLACK = 1 + Fraction(1, 10**9)


@pytest.fixture(scope='module')
def store_path(tmp_path_factory):
    return str(tmp_path_factory.mktemp('sizing') / 'proposals.duckdb')


instruments = st.sampled_from(CATALOGUE)
sides = st.sampled_from(['BUY', 'SELL'])
amounts = st.floats(min_value=50, max_value=5_000_000, allow_nan=False).map(lambda value: round(value, 2))
prices = st.floats(min_value=0.05, max_value=20_000, allow_nan=False)
# Base-currency units per unit of the instrument's currency: from a yen-like
# 0.005 to a rate of 200 (a JPY account holding a USD name is about 150).
rates = st.floats(min_value=0.005, max_value=200, allow_nan=False)
spreads = st.floats(min_value=0.0001, max_value=0.02)


def _approve_amount(store_path, instrument, side, amount, *, quote, fx):
    rpc = RecordingRpc(fx=fx)
    rpc.quote = quote
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, amount=amount, **instrument.hints)
    reply = sdk.approve(proposal_id)
    return rpc, reply, sdk._proposal_store().get(proposal_id)


def _assert_nothing_was_sent(rpc, reply, row):
    assert sent(rpc) == [], 'no request may leave the SDK'
    assert not reply.is_success()
    assert reply.not_submitted is True, 'the refusal must say that nothing was sent'
    assert row.status == 'FAILED' and row.order_ids == []


# --------------------------------------------------------------------------
# 1. The budget, in the account's currency
# --------------------------------------------------------------------------

@_SETTINGS
# The live incident shape (2026-11-16): a base amount divided by a foreign price.
@example(instrument=AMD, side='BUY', amount=1400.0, last=10.0, spread=0.001, rate=1.4)
# An option at a 5.00 premium costs 500 per contract, not 5.
@example(instrument=AAPL_CALL, side='BUY', amount=500.0, last=5.0, spread=0.01, rate=1.0)
@example(instrument=AAPL_CALL, side='BUY', amount=499.99, last=5.0, spread=0.01, rate=1.0)
@example(instrument=ES_FUTURE, side='SELL', amount=1_000_000.0, last=6000.0, spread=0.0005, rate=0.92)
@example(instrument=BHP, side='BUY', amount=100_000.0, last=40.0, spread=0.002, rate=0.61)
@example(instrument=SHOP, side='BUY', amount=250_000.0, last=120.0, spread=0.002, rate=147.3)
@given(instrument=instruments, side=sides, amount=amounts, last=prices, spread=spreads, rate=rates)
def test_an_amount_is_never_overspent_and_is_used_to_within_one_share(
        store_path, instrument, side, amount, last, spread, rate):
    """For ALL (amount, quote, FX rate, multiplier in {1, 50, 100}):

      * if an order is sent it is a whole number q >= 1 of shares or contracts,
        ``q x last x rate x multiplier <= amount`` (never overspent in the
        account's currency), and one more would not fit at the highest side of
        the quote (the amount is used, not a fraction of it);
      * if nothing is sent, not even one share fits - and the refusal is
        filed as never sent.
    """
    quote = Quote(last=last, ask=last * (1 + spread), bid=last * (1 - spread))
    assert quote.bid < quote.last < quote.ask
    rpc, reply, row = _approve_amount(store_path, instrument, side, amount,
                                      quote=quote, fx={instrument.currency: rate, 'EUR': 1.0})
    per_share_at_last = Fraction(last) * Fraction(rate) * Fraction(instrument.unit)
    per_share_at_high = Fraction(quote.ask) * Fraction(rate) * Fraction(instrument.unit)

    event('an order is sent' if sent(rpc) else 'not one share fits')
    if sent(rpc):
        (request,) = sent(rpc)
        quantity = request['quantity']
        assert quantity >= 1 and quantity == math.floor(quantity), 'whole shares only'
        assert Fraction(quantity) * per_share_at_last <= Fraction(amount) * _SLACK, 'overspent'
        assert Fraction(amount) < Fraction(quantity + 1) * per_share_at_high * _SLACK, 'budget left unused'
        assert request['contract'].conId == instrument.con_id and request['action'] == side
        assert reply.is_success() and row.status == 'EXECUTED'
    else:
        assert Fraction(amount) < per_share_at_last * _SLACK, 'an affordable order was not sent'
        _assert_nothing_was_sent(rpc, reply, row)


# --------------------------------------------------------------------------
# 2. No FX rate, no order
# --------------------------------------------------------------------------

_BAD_RATES = st.one_of(
    st.sampled_from([0, 0.0, -0.0, NAN, INF, -INF, None, 'not-a-rate']),
    st.floats(max_value=0, allow_nan=False, allow_infinity=False))


@_SETTINGS
@example(instrument=AMD, side='BUY', amount=1400.0, last=10.0, fx={'EUR': 1.0})
@example(instrument=AMD, side='BUY', amount=1400.0, last=10.0, fx={'EUR': 1.0, 'USD': 0.0})
@example(instrument=AMD, side='BUY', amount=1400.0, last=10.0, fx={'EUR': 1.0, 'USD': -1.4})
@example(instrument=AMD, side='BUY', amount=1400.0, last=10.0, fx={'EUR': 1.0, 'USD': NAN})
@example(instrument=AMD, side='BUY', amount=1400.0, last=10.0, fx={'EUR': 1.0, 'USD': INF})
@example(instrument=AMD, side='BUY', amount=1400.0, last=10.0, fx={})
@given(instrument=instruments, side=sides, amount=amounts, last=prices,
       fx=st.one_of(
           st.just({'EUR': 1.0}),                                   # the instrument's currency is absent
           st.just({}),
           _BAD_RATES.map(lambda rate: {'EUR': 1.0, 'USD': rate, 'AUD': rate, 'CAD': rate})))
def test_without_a_usable_fx_rate_nothing_is_sent(store_path, instrument, side, amount, last, fx):
    """For ALL amounts and quotes: when the account's FX table has no rate for
    the instrument's currency - or a rate that is zero, negative or not a
    finite number - no order is sent. A missing rate is never a rate of one."""
    rpc, reply, row = _approve_amount(store_path, instrument, side, amount,
                                      quote=Quote(last=last, ask=last * 1.01, bid=last * 0.99), fx=fx)
    _assert_nothing_was_sent(rpc, reply, row)


@_SETTINGS
@given(instrument=instruments, side=sides, amount=amounts,
       failure=st.sampled_from([ConnectionError('trader_service unreachable'),
                                TimeoutError('get_fx_rates timed out'), RuntimeError('account not synced')]))
def test_an_unreadable_fx_table_sends_nothing(store_path, instrument, side, amount, failure):
    """For ALL ways the FX read can fail: no order is sent."""
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, amount=amount, **instrument.hints)
    rpc.faults['get_fx_rates'] = failure

    reply = sdk.approve(proposal_id)

    _assert_nothing_was_sent(rpc, reply, sdk._proposal_store().get(proposal_id))


# --------------------------------------------------------------------------
# 3. No price, no order
# --------------------------------------------------------------------------

# Everything a snapshot side can hold that is not a finite positive price:
# IB's -1 / 0 for "none", NaN (ib_async's unset), infinity, a missing field.
_NO_PRICE = st.one_of(
    st.sampled_from([NAN, 0, 0.0, -0.0, -1, -1.0, None, INF, -INF]),
    st.floats(max_value=0, allow_nan=False, allow_infinity=False))


@_SETTINGS
@example(instrument=AMD, side='BUY', amount=1200.0, last=NAN, ask=-1.0, bid=0.0)
@example(instrument=AMD, side='BUY', amount=1200.0, last=-1, ask=-1, bid=-1)
@example(instrument=AMD, side='BUY', amount=1200.0, last=None, ask=None, bid=None)
@given(instrument=instruments, side=sides, amount=amounts, last=_NO_PRICE, ask=_NO_PRICE, bid=_NO_PRICE)
def test_without_a_usable_price_nothing_is_sent(store_path, instrument, side, amount, last, ask, bid):
    """For ALL quotes with no finite positive side: no order is sent. An amount
    is never sized at a made-up price."""
    rpc, reply, row = _approve_amount(
        store_path, instrument, side, amount, quote=Quote(last=last, ask=ask, bid=bid),
        fx={instrument.currency: 0.92, 'EUR': 1.0})
    _assert_nothing_was_sent(rpc, reply, row)


@_SETTINGS
@given(instrument=instruments, side=sides, amount=amounts,
       failure=st.sampled_from([ConnectionError('trader_service unreachable'),
                                TimeoutError('get_snapshot timed out'), ValueError('no market data permissions')]))
def test_an_unreadable_quote_sends_nothing(store_path, instrument, side, amount, failure):
    """For ALL ways the quote read can fail: no order is sent."""
    rpc = RecordingRpc()
    sdk = make_sdk(store_path, rpc)
    proposal_id, _, _ = sdk.propose(instrument.symbol, side, amount=amount, **instrument.hints)
    rpc.faults['get_snapshot'] = failure

    reply = sdk.approve(proposal_id)

    _assert_nothing_was_sent(rpc, reply, sdk._proposal_store().get(proposal_id))
