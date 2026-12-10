"""The margin-preview check and the filter hand-off of the risk gate, exactly.

``tests/invariants/test_gate_decision.py`` states WHEN the leverage check
approves, for all previews. These examples pin the rest of what it returns —
the reason an operator reads and the tri-state record the placement chokepoint
re-reads — for each of its six outcomes, and the two small readers beside it.
They are whole-value comparisons on purpose: ``approved=None`` is not
``approved=False`` to a caller that tests identity, and a record with one key
missing is a different record.

All of this is behaviour of risk_gate.py as it was before the gate's decision
was extracted; every test here passes on the unmodified code.
"""

from __future__ import annotations

import math
import sys
from decimal import Decimal

import pytest

from trader.trading.risk_gate import RiskGate, RiskGateResult, RiskLimits, _margin_number
from trader.trading.trading_filter import TradingFilter

NAN = float('nan')
INF = float('inf')
SENTINEL = sys.float_info.max

NO_NET_LIQ = RiskGateResult(
    approved=False,
    reason='NetLiquidation could not be read (or is not positive) — refusing to open new exposure '
           'without the leverage check (fail-closed; exits are exempt)',
    checks={'leverage': 'unevaluable:net-liq', 'margin_cushion': 'unevaluable:net-liq'})
NO_INIT_MARGIN = RiskGateResult(
    approved=False,
    reason='margin impact carried no initMarginAfter — refusing to open new exposure without the '
           'leverage check (fail-closed; exits are exempt)',
    checks={'leverage': 'unevaluable:margin-data', 'margin_cushion': 'unevaluable:margin-data'})
NO_EQUITY = RiskGateResult(
    approved=False,
    reason='margin impact carried no equityWithLoanAfter — refusing to open new exposure without '
           'the margin-cushion check (fail-closed; exits are exempt)',
    checks={'leverage': 'pass', 'margin_cushion': 'unevaluable:equity-data'})
APPROVED = RiskGateResult(approved=True, reason='', checks={'leverage': 'pass', 'margin_cushion': 'pass'})


class _NoEvents:
    def query_since(self, since, event_type=None):
        return []


def _leverage(preview, net_liquidation=100_000.0, **limits):
    return RiskGate(RiskLimits(**limits), _NoEvents()).check_leverage(preview, net_liquidation)


@pytest.mark.parametrize('net_liquidation', [0.0, -0.0, -1.0, -100_000.0, NAN, INF, -INF])
def test_no_usable_net_liquidation_is_one_refusal_whatever_the_preview_says(net_liquidation):
    assert _leverage({'initMarginAfter': 1_000.0, 'equityWithLoanAfter': 90_000.0}, net_liquidation) == NO_NET_LIQ
    assert _leverage({}, net_liquidation) == NO_NET_LIQ


@pytest.mark.parametrize('init_margin', [None, NAN, INF, -INF, SENTINEL, 1e300, 0.0, -0.0, -5.0, 'n/a', [5]])
def test_no_usable_initial_margin_is_one_refusal(init_margin):
    assert _leverage({'initMarginAfter': init_margin, 'equityWithLoanAfter': 90_000.0}) == NO_INIT_MARGIN
    assert _leverage({'equityWithLoanAfter': 90_000.0}) == NO_INIT_MARGIN


@pytest.mark.parametrize('equity', [None, NAN, INF, -INF, SENTINEL, 1e300, 0.0, -5.0, 'n/a'])
def test_no_usable_equity_is_one_refusal_and_the_leverage_check_it_passed_stays_on_record(equity):
    assert _leverage({'initMarginAfter': 1_000.0, 'equityWithLoanAfter': equity}) == NO_EQUITY
    assert _leverage({'initMarginAfter': 1_000.0}) == NO_EQUITY


def test_a_leverage_breach_and_a_cushion_breach_each_say_the_figure_and_the_limit():
    assert _leverage({'initMarginAfter': 250_000.0, 'equityWithLoanAfter': 400_000.0}) == RiskGateResult(
        approved=False, reason='post-trade leverage 2.50x exceeds limit 1.00x', checks={'leverage': 'fail'})
    assert _leverage({'initMarginAfter': 250_000.0, 'equityWithLoanAfter': 400_000.0},
                     max_leverage=2.0) == RiskGateResult(
        approved=False, reason='post-trade leverage 2.50x exceeds limit 2.00x', checks={'leverage': 'fail'})
    assert _leverage({'initMarginAfter': 96_000.0, 'equityWithLoanAfter': 100_000.0}) == RiskGateResult(
        approved=False, reason='margin cushion 4.00% below minimum 10.00%',
        checks={'leverage': 'pass', 'margin_cushion': 'fail'})
    assert _leverage({'initMarginAfter': 50_000.0, 'equityWithLoanAfter': 40_000.0},
                     min_margin_cushion=0.0) == RiskGateResult(
        approved=False, reason='margin cushion -10.00% below minimum 0.00%',
        checks={'leverage': 'pass', 'margin_cushion': 'fail'})


@pytest.mark.parametrize('preview, net_liquidation, limits', [
    ({'initMarginAfter': 1_000.0, 'equityWithLoanAfter': 90_000.0}, 100_000.0, {}),
    # exactly at both limits
    ({'initMarginAfter': 100_000.0, 'equityWithLoanAfter': 110_000.0}, 100_000.0, {}),
    ({'initMarginAfter': 200_000.0, 'equityWithLoanAfter': 200_000.0}, 100_000.0,
     {'max_leverage': 2.0, 'min_margin_cushion': 0.0}),
    # figures as text or Decimal, and extra keys, are read as numbers
    ({'initMarginAfter': '1000', 'equityWithLoanAfter': Decimal('90000'), 'warningText': 'x'}, 100_000.0, {}),
    # a NetLiquidation below one unit is still a NetLiquidation
    ({'initMarginAfter': 0.25, 'equityWithLoanAfter': 0.4}, 0.5, {}),
])
def test_a_preview_within_both_limits_is_approved_with_both_checks_on_record(preview, net_liquidation, limits):
    assert _leverage(preview, net_liquidation, **limits) == APPROVED


@pytest.mark.parametrize('value, expected', [
    (2_500.0, 2_500.0), (2_500, 2_500.0), ('2500.5', 2_500.5), (Decimal('12.5'), 12.5), (True, 1.0),
    (0.0, 0.0), (-3.0, -3.0), (9.99e299, 9.99e299), (-9.99e299, -9.99e299),
])
def test_a_margin_figure_that_is_a_number_is_read_as_that_number(value, expected):
    read = _margin_number({'initMarginAfter': value}, 'initMarginAfter')
    assert read == expected and type(read) is float


@pytest.mark.parametrize('value', [None, NAN, INF, -INF, SENTINEL, -SENTINEL, 1e300, -1e300, 'n/a', '', [1], {}])
def test_a_margin_figure_that_is_absent_unset_or_not_a_number_reads_as_nan(value):
    assert math.isnan(_margin_number({'initMarginAfter': value}, 'initMarginAfter'))
    assert math.isnan(_margin_number({'other': 5.0}, 'initMarginAfter'))
    assert math.isnan(_margin_number({}, 'initMarginAfter'))


def test_the_filter_hand_off_returns_exactly_the_filters_answer():
    gate = RiskGate(RiskLimits(), _NoEvents())
    # a new gate has no filter until the runtime installs one, and the empty
    # slot is None (what its annotation says), not some other falsy value
    assert gate.trading_filter is None
    assert gate.check_instrument('NKLA', 'SMART', 'STK', 'NASDAQ') == RiskGateResult(approved=True)
    gate.trading_filter = TradingFilter()                      # installed, and empty
    assert gate.check_instrument('NKLA') == RiskGateResult(approved=True)
    gate.trading_filter = TradingFilter(denylist=['NKLA'], deny_exchanges=['ASX'])
    assert gate.check_instrument('NKLA', 'SMART', 'STK', 'NASDAQ') == RiskGateResult(
        approved=False, reason='trading filter: NKLA is on the denylist')
    assert gate.check_instrument(symbol='BHP', exchange='SMART', sec_type='STK',
                                 primary_exchange='ASX') == RiskGateResult(
        approved=False, reason='trading filter: exchange ASX is denied')
    assert gate.check_instrument('BHP', 'ASX') == RiskGateResult(
        approved=False, reason='trading filter: exchange ASX is denied')
    assert gate.check_instrument('AAPL', 'SMART', 'STK', 'NASDAQ') == RiskGateResult(approved=True)
    # a rule on the security type reaches the filter too
    gate.trading_filter = TradingFilter(deny_sec_types=['WAR'])
    assert gate.check_instrument('XYZ', 'SMART', 'WAR').reason == 'trading filter: sec_type WAR is denied'
    assert gate.check_instrument('XYZ', 'SMART').approved is True
