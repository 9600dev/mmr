"""The extracted gate decision, example by example.

``tests/invariants/test_gate_decision.py`` states what an approval means for
all inputs; ``tests/test_gate_decision_characterization.py`` holds
``RiskGate.evaluate`` to its behaviour before the extraction. These examples
pin what is new with the extraction and what neither of those reaches:

  * the two refusals that did not exist before ("history not read"), which
    ``RiskGate.evaluate`` uses as its request to read the event store;
  * that the contracts are LIVE: a decision that disagrees with its
    postcondition raises instead of returning;
  * the five checks the decision is made of, each on its own: what it returns
    for each way it can end, the fact it is held to in both directions, and
    that the decision is the first of them that refuses;
  * ``RiskLimits`` is still the same record after its fields moved to
    ``GateLimits`` (names, order, defaults, repr, equality), and its loader's
    two branches no test executed (``TRADER_CONFIG``, an unreadable YAML).

Nothing here reads ``~/.config/mmr``: the default config path is redirected.
"""

from __future__ import annotations

import dataclasses
import logging
import sys

import deal
import pytest

from trader.trading import gate_decision as gate_decision_module
from trader.trading import risk_gate as risk_gate_module
from trader.trading.gate_decision import (GateInputs, GateLimits, RiskGateResult, TurnoverHistory,
                                          approval_is_justified, check_refuses, coerce_limit,
                                          concentration_check, concentration_holds, daily_loss_check,
                                          daily_loss_holds, gate_decision, is_forex, open_orders_check,
                                          open_orders_hold, order_rate_check, order_rate_holds,
                                          record_refuses, turnover_caps, turnover_check, turnover_holds)
from trader.trading.gate_decision import account_order_rate_check
from trader.trading.risk_gate import RiskLimits

NAN = float('nan')

CLEAN = dict(open_order_count=0, daily_pnl=0.0, daily_pnl_evaluable=True,
             portfolio_value=1_000_000.0, portfolio_value_evaluable=True,
             position_value=1_000.0, position_value_evaluable=True, sec_type='STK',
             aggregate_position_value=None, recent_order_count=0,
             turnover=TurnoverHistory('orb_googl', 0.0, 0.0, 0))
CAPPED = RiskLimits(max_daily_open_notional=5_000.0)


def _inputs(**changes):
    return GateInputs(**{**CLEAN, **changes})


# --------------------------------------------------------------------------
# A history that was not read
# --------------------------------------------------------------------------

def test_an_order_count_that_was_not_read_refuses_at_the_order_rate_and_says_so():
    result = gate_decision(RiskLimits(), _inputs(recent_order_count=None))
    assert result == RiskGateResult(
        approved=False,
        reason="the last hour's order submissions were not read — refusing to open "
               'new exposure without the order-rate check (fail-closed)',
        checks={'max_open_orders': 'pass', 'daily_loss': 'pass', 'concentration': 'pass',
                'order_rate': 'unevaluable:order-history-not-read'})


def test_a_turnover_history_that_was_not_read_refuses_at_the_cap_and_says_so():
    result = gate_decision(CAPPED, _inputs(turnover=None))
    assert result == RiskGateResult(
        approved=False,
        reason="today's opening submissions were not read — refusing to open while a "
               'turnover cap is active (fail-closed)',
        checks={'max_open_orders': 'pass', 'daily_loss': 'pass', 'concentration': 'pass',
                'order_rate': 'pass', 'daily_turnover': 'unevaluable:turnover-history-not-read'})


def test_an_earlier_refusal_never_asks_for_a_history():
    """What keeps ``RiskGate.evaluate`` off the event store for an order an
    account input already refuses: the record stops before the check that
    would need it."""
    nothing_read = dict(recent_order_count=None, turnover=None)
    for change, last in [({'open_order_count': 99}, 'max_open_orders'),
                         ({'daily_pnl_evaluable': False}, 'daily_loss'),
                         ({'daily_pnl': -5_000.0}, 'daily_loss'),
                         ({'portfolio_value': NAN}, 'concentration'),
                         ({'position_value': 500_000.0}, 'concentration')]:
        result = gate_decision(CAPPED, _inputs(**change, **nothing_read))
        assert list(result.checks)[-1] == last
        assert 'order_rate' not in result.checks and 'daily_turnover' not in result.checks
    # ... and the order rate is asked for before the day's turnover is
    stopped_at_the_rate = gate_decision(CAPPED, _inputs(**nothing_read))
    assert list(stopped_at_the_rate.checks)[-1] == 'order_rate'
    refused_on_the_rate = gate_decision(
        RiskLimits(max_signals_per_hour=1, max_daily_open_notional=5_000.0),
        _inputs(recent_order_count=1, turnover=None))
    assert refused_on_the_rate.checks['order_rate'] == 'fail'
    assert 'daily_turnover' not in refused_on_the_rate.checks


def test_the_day_is_not_asked_for_when_no_cap_is_on_or_the_order_is_forex():
    for limits, change in [(RiskLimits(), {}), (CAPPED, {'sec_type': 'CASH'}), (CAPPED, {'sec_type': 'cash'})]:
        result = gate_decision(limits, _inputs(turnover=None, **change))
        assert result.approved is True
        assert 'daily_turnover' not in result.checks


# --------------------------------------------------------------------------
# The pieces
# --------------------------------------------------------------------------

@pytest.mark.parametrize('sec_type, forex', [
    ('CASH', True), ('cash', True), ('Cash', True), ('STK', False), ('', False), ('CASHX', False),
    (' CASH', False), (None, False),
])
def test_forex_is_the_security_type_cash_in_any_case(sec_type, forex):
    assert is_forex(sec_type) is forex


@pytest.mark.parametrize('account, owner, expected', [
    (0.0, 0.0, (0.0, 0.0)), (5_000, 1_500, (5_000.0, 1_500.0)), (None, None, (0.0, 0.0)),
    (0.01, -3.0, (0.01, -3.0)), ('250', 0, (250.0, 0.0)),
])
def test_the_two_turnover_caps_are_read_as_floats_and_absent_is_off(account, owner, expected):
    caps = turnover_caps(RiskLimits(max_daily_open_notional=account,
                                    max_daily_open_notional_per_strategy=owner))
    assert caps == expected
    assert [type(cap) for cap in caps] == [float, float]


@pytest.mark.parametrize('checks, refuses', [
    ({}, False),
    ({'a': 'pass'}, False),
    ({'a': 'pass', 'b': 'skipped:forex-cash'}, False),
    ({'a': 'pass', 'b': 'fail'}, True),
    ({'a': 'unevaluable:daily-pnl'}, True),
    ({'a': 'pass', 'b': 'unevaluable:'}, True),
    ({'a': 'failed'}, False),
    # BUG-407: the state is the text before the first colon, as the last check
    # before the send reads it (gate_evidence.disqualifies). A bare
    # 'unevaluable' and 'fail:<detail>' were not refusing here and were there.
    ({'a': 'unevaluable'}, True),
    ({'a': 'pass', 'b': 'fail:cap exceeded'}, True),
    ({'a': 'FAIL'}, False),
    ({'a': 'skipped:fail'}, False),
])
def test_a_record_refuses_on_a_failed_or_an_unevaluable_check_and_on_nothing_else(checks, refuses):
    assert record_refuses(checks) is refuses


@pytest.mark.parametrize('change, justified', [
    ({}, True),
    ({'open_order_count': 15}, False),
    ({'open_order_count': 14}, True),
    ({'daily_pnl_evaluable': False}, False),
    ({'daily_pnl': NAN}, False),
    ({'daily_pnl': -1_000.0}, True),
    ({'daily_pnl': -1_000.01}, False),
    ({'portfolio_value_evaluable': False}, False),
    ({'portfolio_value': float('inf')}, False),
    ({'position_value_evaluable': False}, False),
    ({'position_value': float('-inf')}, False),
    ({'position_value': 100_000.0}, True),
    ({'position_value': 100_000.01}, False),
    ({'position_value': 5.0, 'portfolio_value': 0.0}, False),
    # an order worth less than one unit is still an order worth something
    ({'position_value': 0.5, 'portfolio_value': 0.0}, False),
    ({'position_value': 1.0, 'portfolio_value': 4.0}, False),
    ({'position_value': 0.4, 'portfolio_value': 4.0}, True),
    ({'position_value': 0.0, 'portfolio_value': 0.0}, True),
    ({'position_value': -5.0, 'portfolio_value': -1.0}, True),
    ({'aggregate_position_value': 100_000.01}, False),
    ({'aggregate_position_value': NAN}, False),
    ({'aggregate_position_value': -0.01}, False),
    ({'aggregate_position_value': 0.0}, True),
    ({'position_value': 0.0, 'aggregate_position_value': NAN}, True),
    ({'recent_order_count': None}, False),
    ({'recent_order_count': 20}, False),
    ({'recent_order_count': 19}, True),
    ({'sec_type': 'CASH', 'portfolio_value': NAN, 'position_value': NAN}, True),
    ({'sec_type': 'CASH', 'daily_pnl': NAN}, False),
])
def test_the_postcondition_fact_by_fact_under_the_default_limits(change, justified):
    assert approval_is_justified(RiskLimits(), _inputs(**change)) is justified
    # ... and the decision agrees with it, row by row
    assert gate_decision(RiskLimits(), _inputs(**change)).approved is justified


@pytest.mark.parametrize('limits, turnover, position, sec_type, justified', [
    (CAPPED, None, 1_000.0, 'STK', False),
    (CAPPED, TurnoverHistory('x', 0.0, 0.0, 1), 1_000.0, 'STK', False),
    (CAPPED, TurnoverHistory('x', 0.0, 0.0, 0), 1_000.0, 'STK', True),
    (CAPPED, TurnoverHistory('x', 4_000.0, 0.0, 0), 1_000.0, 'STK', True),
    (CAPPED, TurnoverHistory('x', 4_000.01, 0.0, 0), 1_000.0, 'STK', False),
    (CAPPED, TurnoverHistory('x', 5_000.0, 0.0, 0), 0.0, 'STK', True),
    (CAPPED, TurnoverHistory('x', 5_000.0, 0.0, 0), -50.0, 'STK', True),
    (CAPPED, TurnoverHistory('x', 9e9, 9e9, 3), 1_000.0, 'CASH', True),
    (RiskLimits(max_daily_open_notional_per_strategy=1_500.0),
     TurnoverHistory('x', 9e9, 500.0, 0), 1_000.0, 'STK', True),
    (RiskLimits(max_daily_open_notional_per_strategy=1_500.0),
     TurnoverHistory('x', 0.0, 500.01, 0), 1_000.0, 'STK', False),
    (RiskLimits(max_daily_open_notional=5_000.0, max_daily_open_notional_per_strategy=1_500.0),
     TurnoverHistory('x', 4_500.0, 0.0, 0), 1_000.0, 'STK', False),
    (RiskLimits(), None, 1_000.0, 'STK', True),
    (RiskLimits(), TurnoverHistory('x', 9e9, 9e9, 5), 1_000.0, 'STK', True),
    # a cap below one unit is still a cap that is on, for either of the two
    (RiskLimits(max_daily_open_notional=0.5), TurnoverHistory('x', 0.0, 0.0, 0), 1_000.0, 'STK', False),
    (RiskLimits(max_daily_open_notional_per_strategy=0.5),
     TurnoverHistory('x', 0.0, 0.0, 0), 1_000.0, 'STK', False),
    (RiskLimits(max_daily_open_notional=0.5), None, 1_000.0, 'STK', False),
    (RiskLimits(max_daily_open_notional_per_strategy=0.5), None, 1_000.0, 'STK', False),
    (RiskLimits(max_daily_open_notional=0.5), TurnoverHistory('x', 0.0, 0.0, 0), 0.0, 'STK', True),
    # ... and an order worth less than one unit still counts toward the day
    (CAPPED, TurnoverHistory('x', 4_999.5, 0.0, 0), 1.0, 'STK', False),
    (CAPPED, TurnoverHistory('x', 4_999.5, 0.0, 0), 0.5, 'STK', True),
    (RiskLimits(max_daily_open_notional_per_strategy=1_500.0),
     TurnoverHistory('x', 0.0, 1_499.5, 0), 1.0, 'STK', False),
])
def test_the_postcondition_for_the_turnover_caps(limits, turnover, position, sec_type, justified):
    inputs = _inputs(turnover=turnover, position_value=position, sec_type=sec_type)
    assert approval_is_justified(limits, inputs) is justified
    assert gate_decision(limits, inputs).approved is justified


def test_an_order_worth_nothing_adds_nothing_to_the_day_and_is_reported_as_zero():
    """An order with no notional reaches the turnover cap (concentration lets
    it through as ``skipped:zero-notional``). A day already over its cap
    refuses it, and the refusal reports the order as $0 whichever zero, or
    negative figure, it was valued at."""
    over = TurnoverHistory('orb_googl', 6_000.0, 0.0, 0)
    for nothing in (0.0, -0.0, -250.0):
        result = gate_decision(CAPPED, _inputs(position_value=nothing, turnover=over))
        assert result == RiskGateResult(
            approved=False,
            reason='daily account turnover cap: $6,000 opened today + $0 this order > $5,000',
            checks={'max_open_orders': 'pass', 'daily_loss': 'pass',
                    'concentration': 'skipped:zero-notional', 'order_rate': 'pass',
                    'daily_turnover': 'fail'})
    mine = gate_decision(RiskLimits(max_daily_open_notional_per_strategy=1_500.0),
                         _inputs(position_value=-0.0, turnover=TurnoverHistory('orb_googl', 0.0, 1_600.0, 0)))
    assert mine.reason == 'daily turnover cap for orb_googl: $1,600 opened today + $0 this order > $1,500'


def test_the_inputs_have_no_defaults_and_cannot_be_changed_in_place():
    """A call site that forgets a field must fail to build the record, not get
    an approving default for it."""
    for missing in CLEAN:
        with pytest.raises(TypeError):
            GateInputs(**{key: value for key, value in CLEAN.items() if key != missing})
    with pytest.raises(TypeError):
        TurnoverHistory('orb_googl', 0.0, 0.0)
    with pytest.raises(dataclasses.FrozenInstanceError):
        _inputs().daily_pnl = 5.0
    with pytest.raises(dataclasses.FrozenInstanceError):
        CLEAN['turnover'].spent = 5.0
    # The eleven fields above have no default. The twelfth and last, added with the account's
    # order ceiling (decision 27 (4)), defaults to None = NOT READ: it approves nothing, and is
    # asked for only while that ceiling is on (tests/test_account_order_ceiling.py).
    assert [field.name for field in dataclasses.fields(GateInputs)] == list(CLEAN) + [
        'recent_account_order_count']
    assert [field.name for field in dataclasses.fields(GateInputs)
            if field.default is not dataclasses.MISSING
            or field.default_factory is not dataclasses.MISSING] == ['recent_account_order_count']
    assert _inputs().recent_account_order_count is None


# --------------------------------------------------------------------------
# The contracts are live
# --------------------------------------------------------------------------

def test_an_approval_the_postcondition_rejects_is_raised_not_returned(monkeypatch):
    """The decision and its postcondition are two statements of the same rule.
    If they ever disagree about an approval, the order is not approved."""
    monkeypatch.setattr(gate_decision_module, 'approval_is_justified', lambda limits, inputs: False)
    with pytest.raises(deal.PostContractError) as violated:
        gate_decision(RiskLimits(), _inputs())
    assert 'approved an open that breaches a limit' in str(violated.value)
    # a refusal is never subject to it
    assert gate_decision(RiskLimits(), _inputs(open_order_count=99)).approved is False


def test_a_verdict_that_contradicts_its_record_is_raised_not_returned(monkeypatch):
    monkeypatch.setattr(gate_decision_module, 'record_refuses', lambda checks: True)
    with pytest.raises(deal.PostContractError) as violated:
        gate_decision(RiskLimits(), _inputs())
    assert 'a verdict and its record must agree' in str(violated.value)


def test_coerce_limit_reports_an_undeclared_exception_as_a_contract_violation():
    """ValueError, TypeError and OverflowError are how a limit is refused;
    anything else coming out is a defect, and says so."""
    class _Explodes:
        def __float__(self):
            raise RuntimeError('not a number at all')

    with pytest.raises(deal.RaisesContractError):
        coerce_limit('max_daily_loss', _Explodes())
    with pytest.raises(OverflowError):
        coerce_limit('max_daily_loss', 10 ** 400)
    with pytest.raises(TypeError):
        coerce_limit('max_daily_loss', None)
    with pytest.raises(TypeError):
        coerce_limit(['max_daily_loss'], 1.0)
    with pytest.raises(ValueError, match="unknown risk limit 'max_dialy_loss'; known: "):
        coerce_limit('max_dialy_loss', 1.0)


@pytest.mark.parametrize('key, value, coerced, kind', [
    ('max_open_orders', 3.0, 3, int), ('max_open_orders', '15', 15, int),
    ('max_signals_per_hour', 0, 0, int), ('max_signals_per_hour', 1e3, 1000, int),
    ('max_daily_loss', 500, 500.0, float), ('max_daily_loss', '750.5', 750.5, float),
    ('max_position_size_pct', 1, 1.0, float), ('min_margin_cushion', 0, 0.0, float),
    ('max_leverage', 2.5, 2.5, float), ('max_daily_open_notional', 0, 0.0, float),
    ('max_daily_open_notional_per_strategy', sys.float_info.max, sys.float_info.max, float),
])
def test_a_coerced_limit_has_its_fields_type_and_the_value_it_was_given(key, value, coerced, kind):
    result = coerce_limit(key, value)
    assert result == coerced and type(result) is kind


@pytest.mark.parametrize('key, value, message', [
    ('max_open_orders', 2.5, 'max_open_orders must be a whole number, got 2.5'),
    ('max_position_size_pct', 1.01,
     'max_position_size_pct is a fraction of the account (0.1 = 10%), got 1.01'),
    ('min_margin_cushion', 50, 'min_margin_cushion is a fraction of the account (0.1 = 10%), got 50'),
    ('max_daily_loss', -0.01, 'max_daily_loss must not be negative, got -0.01'),
    ('max_leverage', float('inf'), 'max_leverage must be finite, got inf'),
    ('max_leverage', 'nan', "max_leverage must be finite, got 'nan'"),
    ('max_daily_loss', True, 'max_daily_loss must be a number, got True'),
    ('max_open_orders', False, 'max_open_orders must be a number, got False'),
])
def test_each_refusal_of_a_limit_names_the_key_and_the_value(key, value, message):
    with pytest.raises(ValueError) as refused:
        coerce_limit(key, value)
    assert str(refused.value) == message


def test_only_the_two_fractions_are_capped_at_one():
    for key in ('max_position_size_pct', 'min_margin_cushion'):
        assert coerce_limit(key, 1.0) == 1.0
        with pytest.raises(ValueError):
            coerce_limit(key, 1.0000001)
    for key in ('max_daily_loss', 'max_leverage', 'max_daily_open_notional',
                'max_daily_open_notional_per_strategy', 'max_open_orders', 'max_signals_per_hour'):
        assert coerce_limit(key, 2) == 2


# --------------------------------------------------------------------------
# The five checks the decision is made of
# --------------------------------------------------------------------------
#
# Each check is a function of its own so that its contract can be searched
# symbolically within a budget (scripts/crosshair_check.py). These pin what a
# check returns — ``(record, reason)``, the reason empty exactly when the order
# is let through — and that ``gate_decision`` is the first refusal among them.

NOTHING = ''

LIMITS = RiskLimits(max_daily_open_notional=5_000.0, max_daily_open_notional_per_strategy=1_500.0)
DAY = TurnoverHistory('orb_googl', spent=3_000.0, spent_by_source=400.0, unvaluable=0)


def test_the_decision_is_these_five_checks_in_this_order():
    assert [(name, check.__name__) for name, check in gate_decision_module._CHECKS] == [
        ('max_open_orders', 'open_orders_check'), ('daily_loss', 'daily_loss_check'),
        ('concentration', 'concentration_check'), ('order_rate', 'order_rate_check'),
        # the sixth, since decision 27 (4): it records nothing while its limit is 0, the default
        ('account_order_rate', 'account_order_rate_check'),
        ('daily_turnover', 'turnover_check')]
    assert [check for _, check in gate_decision_module._CHECKS] == [
        open_orders_check, daily_loss_check, concentration_check, order_rate_check,
        account_order_rate_check, turnover_check]
    assert [fact.__name__ for fact in FACTS] == [
        'open_orders_hold', 'daily_loss_holds', 'concentration_holds', 'order_rate_holds', 'turnover_holds']


@pytest.mark.parametrize('check, change, expected', [
    (open_orders_check, {}, ('pass', NOTHING)),
    (open_orders_check, {'open_order_count': 14}, ('pass', NOTHING)),
    (open_orders_check, {'open_order_count': 15}, ('fail', 'max open orders exceeded: 15 >= 15')),
    (open_orders_check, {'open_order_count': 400}, ('fail', 'max open orders exceeded: 400 >= 15')),

    (daily_loss_check, {}, ('pass', NOTHING)),
    (daily_loss_check, {'daily_pnl': -1_000.0}, ('pass', NOTHING)),
    (daily_loss_check, {'daily_pnl': -1_000.01}, ('fail', 'daily loss limit exceeded: -1000.01 < -1000.0')),
    (daily_loss_check, {'daily_pnl_evaluable': False}, (
        'unevaluable:daily-pnl',
        'daily PnL could not be read — refusing to open new exposure without the daily-loss check (fail-closed)')),
    (daily_loss_check, {'daily_pnl': NAN}, (
        'unevaluable:daily-pnl',
        'daily PnL could not be read — refusing to open new exposure without the daily-loss check (fail-closed)')),

    (concentration_check, {}, ('pass', NOTHING)),
    (concentration_check, {'sec_type': 'CASH', 'portfolio_value': NAN}, ('skipped:forex-cash', NOTHING)),
    (concentration_check, {'position_value': 0.0}, ('skipped:zero-notional', NOTHING)),
    (concentration_check, {'position_value': -50.0}, ('skipped:zero-notional', NOTHING)),
    (concentration_check, {'portfolio_value_evaluable': False}, (
        'unevaluable:portfolio-value',
        'portfolio value (NetLiquidation) could not be read — refusing to open new exposure without '
        'the concentration check (fail-closed)')),
    (concentration_check, {'position_value': float('inf')}, (
        'unevaluable:position-value',
        'no price available to value the position — refusing to open new exposure without the '
        'concentration check (fail-closed)')),
    (concentration_check, {'portfolio_value': 0.0}, (
        'fail', 'position concentration too high: position value 1000.00 against portfolio value 0.00')),
    (concentration_check, {'portfolio_value': -5.0}, (
        'fail', 'position concentration too high: position value 1000.00 against portfolio value -5.00')),
    (concentration_check, {'aggregate_position_value': -0.01}, (
        'unevaluable:aggregate-position', 'aggregate position could not be valued')),
    (concentration_check, {'aggregate_position_value': NAN}, (
        'unevaluable:aggregate-position', 'aggregate position could not be valued')),
    (concentration_check, {'position_value': 100_000.0}, ('pass', NOTHING)),
    (concentration_check, {'position_value': 100_000.01}, (
        'fail', 'position concentration too high: 10.00% > 10.00%')),
    (concentration_check, {'aggregate_position_value': 250_000.0}, (
        'fail', 'position concentration too high: 25.00% > 10.00%')),

    (order_rate_check, {}, ('pass', NOTHING)),
    (order_rate_check, {'recent_order_count': 19}, ('pass', NOTHING)),
    (order_rate_check, {'recent_order_count': 20}, ('fail', 'order rate limit exceeded: 20 >= 20/hour')),
    (order_rate_check, {'recent_order_count': None}, (
        'unevaluable:order-history-not-read',
        "the last hour's order submissions were not read — refusing to open new exposure without the "
        'order-rate check (fail-closed)')),

    (turnover_check, {'turnover': DAY}, ('pass', NOTHING)),
    (turnover_check, {'turnover': DAY, 'sec_type': 'cash'}, (NOTHING, NOTHING)),
    (turnover_check, {'turnover': None}, (
        'unevaluable:turnover-history-not-read',
        "today's opening submissions were not read — refusing to open while a turnover cap is active "
        '(fail-closed)')),
    (turnover_check, {'turnover': dataclasses.replace(DAY, unvaluable=2)}, (
        'unevaluable:turnover-history',
        "2 of today's opening submissions could not be valued by this build, so today's turnover "
        '(>= $3,000) is only a lower bound — refusing to open while a turnover cap is active '
        '(fail-closed). This is a live valuation failure, not old history: check that market data is '
        'flowing for the symbols being traded.')),
    (turnover_check, {'turnover': dataclasses.replace(DAY, spent_by_source=500.0)}, ('pass', NOTHING)),
    (turnover_check, {'turnover': dataclasses.replace(DAY, spent_by_source=500.01)}, (
        'fail', 'daily turnover cap for orb_googl: $500 opened today + $1,000 this order > $1,500')),
    (turnover_check, {'turnover': dataclasses.replace(DAY, spent=4_000.0)}, ('pass', NOTHING)),
    (turnover_check, {'turnover': dataclasses.replace(DAY, spent=4_000.01)}, (
        'fail', 'daily account turnover cap: $4,000 opened today + $1,000 this order > $5,000')),
    # both caps breached: the owner's is the one named
    (turnover_check, {'turnover': dataclasses.replace(DAY, spent=9_000.0, spent_by_source=9_000.0)}, (
        'fail', 'daily turnover cap for orb_googl: $9,000 opened today + $1,000 this order > $1,500')),
    # an order worth nothing adds nothing, even to a day that is exactly full
    (turnover_check, {'turnover': dataclasses.replace(DAY, spent=5_000.0), 'position_value': -50.0},
     ('pass', NOTHING)),
])
def test_each_check_returns_its_record_and_says_why_only_when_it_refuses(check, change, expected):
    outcome = check(LIMITS, _inputs(**change))
    assert outcome == expected
    assert type(outcome) is tuple and [type(part) for part in outcome] == [str, str]


def test_no_turnover_record_at_all_when_both_caps_are_off():
    """Nothing is recorded about a feature that is switched off — not even for
    a day that was never read, or could not be valued."""
    for turnover in (None, DAY, dataclasses.replace(DAY, unvaluable=3, spent=9e9)):
        assert turnover_check(RiskLimits(), _inputs(turnover=turnover)) == (NOTHING, NOTHING)
    negative = RiskLimits(max_daily_open_notional=-1.0, max_daily_open_notional_per_strategy=-0.5)
    assert turnover_check(negative, _inputs(turnover=None)) == (NOTHING, NOTHING)


FACTS = [open_orders_hold, daily_loss_holds, concentration_holds, order_rate_holds, turnover_holds]
CHECKS = [open_orders_check, daily_loss_check, concentration_check, order_rate_check, turnover_check]

# One input per way a check can end, for the two properties below.
EVERY_WAY_A_CHECK_CAN_END = [
    {}, {'open_order_count': 15}, {'daily_pnl': -1_000.01}, {'daily_pnl_evaluable': False},
    {'daily_pnl': NAN}, {'sec_type': 'CASH'}, {'position_value': 0.0}, {'portfolio_value': NAN},
    {'portfolio_value_evaluable': False}, {'position_value': NAN}, {'position_value_evaluable': False},
    {'portfolio_value': -1.0}, {'aggregate_position_value': -1.0}, {'aggregate_position_value': 9e9},
    {'recent_order_count': None}, {'recent_order_count': 20}, {'turnover': None},
    {'turnover': dataclasses.replace(DAY, unvaluable=1)},
    {'turnover': dataclasses.replace(DAY, spent_by_source=1_400.0)},
    {'turnover': dataclasses.replace(DAY, spent=4_900.0)},
    {'sec_type': 'CASH', 'turnover': None},
]


@pytest.mark.parametrize('limits', [RiskLimits(), LIMITS], ids=['caps-off', 'capped'])
@pytest.mark.parametrize('change', EVERY_WAY_A_CHECK_CAN_END, ids=str)
def test_a_check_refuses_exactly_when_its_fact_does_not_hold(limits, change):
    """The contract of every check, on one input per way it can end: refused
    exactly when the fact is false, and a reason exactly when refused."""
    inputs = _inputs(**{'turnover': DAY, **change})
    for check, fact in zip(CHECKS, FACTS):
        record, reason = check(limits, inputs)
        assert check_refuses(record) is (not fact(limits, inputs)), (check.__name__, record)
        assert bool(reason) is check_refuses(record), (check.__name__, record, reason)


@pytest.mark.parametrize('limits', [RiskLimits(), LIMITS], ids=['caps-off', 'capped'])
@pytest.mark.parametrize('change', EVERY_WAY_A_CHECK_CAN_END, ids=str)
def test_the_decision_is_the_first_check_that_refuses(limits, change):
    """The record holds every check up to and including the first refusal and
    nothing after it; the reason is that check's; an approval is all five
    facts, and carries a turnover entry only when a cap applied."""
    inputs = _inputs(**{'turnover': DAY, **change})
    result = gate_decision(limits, inputs)
    expected, refusal = {}, NOTHING
    for name, check in gate_decision_module._CHECKS:
        record, reason = check(limits, inputs)
        if record:
            expected[name] = record
        if reason:
            refusal = reason
            break
    assert result == RiskGateResult(approved=not refusal, reason=refusal, checks=expected)
    assert list(result.checks) == list(expected)
    assert result.approved is all(fact(limits, inputs) for fact in FACTS)
    assert result.approved is approval_is_justified(limits, inputs)


@pytest.mark.parametrize('record, refuses', [
    ('pass', False), ('', False), ('skipped:forex-cash', False), ('skipped:zero-notional', False),
    ('fail', True), ('unevaluable:daily-pnl', True), ('unevaluable:', True),
    ('failed', False), ('FAIL', False), ('skipped:fail', False), (None, False),
    # BUG-407: one reading with gate_evidence.disqualifies - the state is the
    # text before the first colon. These two were not refusing here.
    ('unevaluable', True), ('fail:cap exceeded', True),
])
def test_one_checks_record_refuses_on_fail_or_unevaluable_and_on_nothing_else(record, refuses):
    assert check_refuses(record) is refuses
    assert record_refuses({'a': 'pass', 'b': record}) is refuses


@pytest.mark.parametrize('fact, change, holds', [
    (open_orders_hold, {'open_order_count': 14}, True),
    (open_orders_hold, {'open_order_count': 15}, False),
    (daily_loss_holds, {'daily_pnl': -1_000.0}, True),
    (daily_loss_holds, {'daily_pnl': -1_000.01}, False),
    (daily_loss_holds, {'daily_pnl': float('inf')}, False),
    (daily_loss_holds, {'daily_pnl_evaluable': False}, False),
    (concentration_holds, {'sec_type': 'CASH', 'portfolio_value_evaluable': False}, True),
    (concentration_holds, {'position_value': 100_000.0}, True),
    (concentration_holds, {'position_value': 100_000.01}, False),
    (concentration_holds, {'position_value': 0.0, 'portfolio_value': -1.0}, True),
    (concentration_holds, {'portfolio_value': 0.0}, False),
    (concentration_holds, {'aggregate_position_value': 100_000.0}, True),
    (concentration_holds, {'aggregate_position_value': -0.01}, False),
    (concentration_holds, {'aggregate_position_value': float('inf')}, False),
    (order_rate_holds, {'recent_order_count': 19}, True),
    (order_rate_holds, {'recent_order_count': 20}, False),
    (order_rate_holds, {'recent_order_count': None}, False),
])
def test_each_fact_alone_at_its_boundary_under_the_default_limits(fact, change, holds):
    assert fact(RiskLimits(), _inputs(**change)) is holds


NAN_CAP = RiskLimits(max_daily_open_notional=NAN)
NAN_EVERYWHERE = RiskLimits(max_position_size_pct=NAN, max_daily_loss=NAN, max_open_orders=NAN,
                            max_signals_per_hour=NAN, max_daily_open_notional=NAN,
                            max_daily_open_notional_per_strategy=NAN)


@pytest.mark.parametrize('limits', [NAN_CAP, NAN_EVERYWHERE,
                                    RiskLimits(max_daily_open_notional=-1.0,
                                               max_daily_open_notional_per_strategy=NAN)],
                         ids=['nan-account-cap', 'nan-everywhere', 'nan-beside-negative'])
@pytest.mark.parametrize('turnover, sec_type, holds', [
    (None, 'STK', False),                                         # the day is asked for: the cap is ON
    (dataclasses.replace(DAY, unvaluable=1), 'STK', False),
    (dataclasses.replace(DAY, spent=9e12, spent_by_source=9e12), 'STK', True),   # and binds nothing
    (None, 'CASH', True),
])
def test_under_a_cap_that_is_not_a_number_the_fact_says_what_the_decision_does(
        limits, turnover, sec_type, holds):
    """``coerce_limit`` refuses NaN; a RiskLimits assigned in code can hold it.
    "The caps are off" is ``both <= 0``, which NaN is not: the cap is on, the
    day must have been read and valued, and nothing ever exceeds it. The fact
    and the check agree on that — it is the same statement — so the contract
    holds for every limit the gate can be handed, not only the ones it should
    be."""
    inputs = _inputs(turnover=turnover, sec_type=sec_type)
    assert turnover_holds(limits, inputs) is holds
    record, reason = turnover_check(limits, inputs)
    assert check_refuses(record) is (not holds) and bool(reason) is (not holds)
    assert gate_decision(limits, inputs).approved is holds
    assert approval_is_justified(limits, inputs) is holds


@pytest.mark.parametrize('check, fact, message', [
    (open_orders_check, 'open_orders_hold',
     'the open-order check must refuse exactly when the cap is reached'),
    (daily_loss_check, 'daily_loss_holds',
     'the daily-loss check must refuse exactly when the loss is past the limit or the daily PnL was not read'),
    (concentration_check, 'concentration_holds',
     'the concentration check must refuse exactly when the cap is breached or a figure was not read'),
    (order_rate_check, 'order_rate_holds',
     'the order-rate check must refuse exactly when the limit is reached or the count was not read'),
    (turnover_check, 'turnover_holds',
     'the turnover check must refuse exactly when a cap is breached or the day was not read or not valued'),
])
def test_a_check_that_disagrees_with_its_fact_is_raised_not_returned(monkeypatch, check, fact, message):
    """Each check's contract is live, in BOTH directions: a check that lets
    through what its fact forbids raises, and so does one that refuses what
    its fact allows. Nothing is returned either way — not from the check, and
    not from the decision that called it."""
    inputs = _inputs(turnover=DAY)
    assert check(LIMITS, inputs)[1] == NOTHING                    # as written: lets the order through
    monkeypatch.setattr(gate_decision_module, fact, lambda limits, inputs: False)
    with pytest.raises(deal.PostContractError) as violated:
        check(LIMITS, inputs)
    assert message in str(violated.value)
    with pytest.raises(deal.PostContractError):
        gate_decision(LIMITS, inputs)

    monkeypatch.setattr(gate_decision_module, fact, lambda limits, inputs: True)
    refused = {open_orders_check: {'open_order_count': 99}, daily_loss_check: {'daily_pnl': NAN},
               concentration_check: {'portfolio_value': NAN}, order_rate_check: {'recent_order_count': None},
               turnover_check: {'turnover': None}}[check]
    with pytest.raises(deal.PostContractError) as violated:
        check(LIMITS, _inputs(**{'turnover': DAY, **refused}))
    assert message in str(violated.value)


def test_a_refusal_without_a_reason_or_a_reason_without_a_refusal_is_raised_not_returned(monkeypatch):
    """The second contract of every check: ``gate_decision`` stops on the
    reason, so a refusing record that came with none would be walked past."""
    monkeypatch.setattr(gate_decision_module, 'check_refuses', lambda record: True)
    monkeypatch.setattr(gate_decision_module, 'open_orders_hold', lambda limits, inputs: False)
    with pytest.raises(deal.PostContractError) as violated:
        open_orders_check(LIMITS, _inputs())
    assert 'a check that refuses must say why, and one that does not must give no reason' in str(violated.value)


def test_a_check_walked_past_without_a_reason_cannot_become_an_approval(monkeypatch):
    """... and if a check ever did return a refusing record with no reason, the
    decision's own contract still stands: the verdict must agree with its
    record."""
    monkeypatch.setattr(gate_decision_module, '_CHECKS', (
        ('max_open_orders', lambda limits, inputs: ('fail', '')),))
    with pytest.raises(deal.PostContractError) as violated:
        gate_decision(RiskLimits(), _inputs())
    assert 'a verdict and its record must agree' in str(violated.value)
    monkeypatch.setattr(gate_decision_module, '_CHECKS', (
        ('max_open_orders', lambda limits, inputs: ('pass', 'said something')),))
    with pytest.raises(deal.PostContractError) as violated:
        gate_decision(RiskLimits(), _inputs())
    assert 'a verdict and its record must agree' in str(violated.value)
    monkeypatch.setattr(gate_decision_module, '_CHECKS', ())
    with pytest.raises(deal.PostContractError):
        gate_decision(RiskLimits(), _inputs())              # no check at all is not an approval


# --------------------------------------------------------------------------
# RiskLimits after its fields moved
# --------------------------------------------------------------------------

def test_risk_limits_is_the_same_record_it_was():
    assert RiskLimits.__name__ == 'RiskLimits' and RiskLimits.__module__ == 'trader.trading.risk_gate'
    assert issubclass(RiskLimits, GateLimits)
    assert [(field.name, field.type, field.default) for field in dataclasses.fields(RiskLimits)] == [
        ('max_position_size_pct', float, 0.10), ('max_daily_loss', float, 1000.0),
        ('max_open_orders', int, 15), ('max_signals_per_hour', int, 20),
        ('max_leverage', float, 1.0), ('min_margin_cushion', float, 0.10),
        ('max_daily_open_notional', float, 0.0), ('max_daily_open_notional_per_strategy', float, 0.0),
        # appended by decision 27 (4): the account's ceiling on opening orders per hour, 0 = off
        ('max_opening_orders_per_hour', int, 0)]
    assert repr(RiskLimits(max_open_orders=3)) == (
        'RiskLimits(max_position_size_pct=0.1, max_daily_loss=1000.0, max_open_orders=3, '
        'max_signals_per_hour=20, max_leverage=1.0, min_margin_cushion=0.1, '
        'max_daily_open_notional=0.0, max_daily_open_notional_per_strategy=0.0, '
        'max_opening_orders_per_hour=0)')
    assert RiskLimits() == RiskLimits() and RiskLimits() != RiskLimits(max_open_orders=3)
    assert RiskLimits(0.2, 500.0, 3, 4, 2.0, 0.05, 1e4, 1e3) == RiskLimits(
        max_position_size_pct=0.2, max_daily_loss=500.0, max_open_orders=3, max_signals_per_hour=4,
        max_leverage=2.0, min_margin_cushion=0.05, max_daily_open_notional=1e4,
        max_daily_open_notional_per_strategy=1e3)
    # the new field is LAST, so every positional construction that existed means what it meant
    assert RiskLimits(0.2, 500.0, 3, 4, 2.0, 0.05, 1e4, 1e3).max_opening_orders_per_hour == 0
    assert RiskLimits(0.2, 500.0, 3, 4, 2.0, 0.05, 1e4, 1e3, 9).max_opening_orders_per_hour == 9
    assert dataclasses.asdict(RiskLimits())['max_open_orders'] == 15
    limits = RiskLimits()
    limits.max_open_orders = 4                        # set_risk_limits assigns in place
    assert limits.max_open_orders == 4 and RiskLimits().max_open_orders == 15
    # the names every caller imports from risk_gate are still there, and are these
    assert risk_gate_module.coerce_limit is coerce_limit
    assert risk_gate_module.RiskGateResult is RiskGateResult
    assert RiskGateResult(True) == RiskGateResult(approved=True, reason='', checks={})


@pytest.fixture
def default_config(tmp_path, monkeypatch):
    """The default trader.yaml, redirected: never the operator's config."""
    import trader.container
    path = tmp_path / 'trader.yaml'
    monkeypatch.setattr(trader.container, 'default_config_path', lambda: str(path))
    monkeypatch.delenv('TRADER_CONFIG', raising=False)
    return path


def test_limits_load_from_the_path_given_then_trader_config_then_the_default_config(
        tmp_path, monkeypatch, default_config):
    default_config.write_text('risk_limits:\n  max_open_orders: 3\n')
    from_env = tmp_path / 'from_env.yaml'
    from_env.write_text('risk_limits:\n  max_open_orders: 5\n')
    explicit = tmp_path / 'explicit.yaml'
    explicit.write_text('risk_limits:\n  max_open_orders: 7\n  max_daily_loss: "250"\n')

    assert RiskLimits.load().max_open_orders == 3
    monkeypatch.setenv('TRADER_CONFIG', str(from_env))
    assert RiskLimits.load().max_open_orders == 5
    assert RiskLimits.load('').max_open_orders == 5
    loaded = RiskLimits.load(str(explicit))
    assert (loaded.max_open_orders, loaded.max_daily_loss) == (7, 250.0)
    assert type(loaded) is RiskLimits
    monkeypatch.setenv('TRADER_CONFIG', str(tmp_path / 'absent.yaml'))
    assert RiskLimits.load() == RiskLimits()


def test_a_config_that_cannot_be_read_falls_back_to_the_defaults_and_says_which_file(
        default_config, caplog):
    default_config.write_text('risk_limits: [unclosed\n')
    with caplog.at_level(logging.ERROR):
        assert RiskLimits.load() == RiskLimits()
    messages = [record.getMessage() for record in caplog.records if record.levelname == 'ERROR']
    assert len(messages) == 1
    assert messages[0].startswith(f'{default_config}: could not read risk_limits — using default limits: ')


def test_each_way_a_limits_section_can_be_wrong_is_logged_with_its_file_and_key(default_config, caplog):
    default_config.write_text(
        'risk_limits:\n  max_open_orders: 4\n  max_dialy_loss: 5\n  max_leverage: .nan\n'
        '  min_margin_cushion: 3\n')
    with caplog.at_level(logging.ERROR):
        loaded = RiskLimits.load()
    assert loaded == RiskLimits(max_open_orders=4)
    messages = [record.getMessage() for record in caplog.records if record.levelname == 'ERROR']
    assert messages[0].startswith(
        f"{default_config}: unknown risk_limits key 'max_dialy_loss' (ignored; using defaults for it); "
        f"known keys: ['max_daily_loss', ")
    assert messages[1] == (
        f'{default_config}: risk_limits.max_leverage has malformed value nan '
        f'(max_leverage must be finite, got nan) — using default 1.0')
    assert messages[2] == (
        f'{default_config}: risk_limits.min_margin_cushion has malformed value 3 '
        f'(min_margin_cushion is a fraction of the account (0.1 = 10%), got 3) — using default 0.1')
    assert len(messages) == 3

    caplog.clear()
    default_config.write_text('risk_limits: [1, 2]\n')
    with caplog.at_level(logging.ERROR):
        assert RiskLimits.load() == RiskLimits()
    assert [record.getMessage() for record in caplog.records if record.levelname == 'ERROR'] == [
        f'{default_config}: risk_limits must be a mapping, got list — using default limits']

    for text in ('', 'other: 1\n', 'risk_limits:\n'):
        default_config.write_text(text)
        assert RiskLimits.load() == RiskLimits()
