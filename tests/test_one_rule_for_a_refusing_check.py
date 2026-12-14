"""One rule for "this recorded check refuses" (BUG-407, fix unit C23).

Two functions answer the same question about one entry of a gate record:

``gate_decision.check_refuses``   the risk gate's own reading: the contracts
                                  of its five checks and of its decision say
                                  "refuses" through it;
``gate_evidence.disqualifies``    the last check before the send (the
                                  placement chokepoint, through
                                  ``record_refusal``), and the reading the
                                  owner's specification pins
                                  (tests/invariants/test_gate_evidence.py):
                                  the state is the text before the FIRST
                                  colon, and ``fail`` and ``unevaluable``
                                  refuse.

They were written twice and disagreed on two texts: ``fail:<detail>`` and a
bare ``unevaluable`` did not refuse in the gate and refused one step later.
No check writes either text today, so no order was judged differently; a
check that started to write one would have been answered by a contract error
in the gate instead of its own refusal.

The property is the whole rule: for ANY text the two agree. The tables below
it say what the rule is, so that two functions that agree on a wrong reading
(a prefix match, a case-blind match, the text after the colon) fail here.
"""

from __future__ import annotations

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from trader.trading.gate_decision import (GateInputs, GateLimits, TurnoverHistory, check_refuses,
                                          concentration_check, daily_loss_check, gate_decision,
                                          open_orders_check, order_rate_check, record_refuses,
                                          turnover_check)
from trader.trading.gate_evidence import disqualifies, record_refusal

# The vocabulary a record is written in, and its near misses: what a search
# over plain text almost never builds by itself.
_WORDS = st.sampled_from([
    'pass', 'fail', 'unevaluable', 'skipped', 'failed', 'FAIL', 'Fail', 'unevaluables',
    'UNEVALUABLE', 'fai', 'error', '', ' fail', 'fail ', 'None'])
_DETAILS = st.sampled_from([
    '', 'x', 'cap exceeded', 'daily-pnl', 'fail', 'unevaluable', 'forex-cash', 'a:b', ':'])
_COMPOSED = st.builds(lambda word, colons, detail: word + ':' * colons + detail,
                      _WORDS, st.integers(min_value=0, max_value=2), _DETAILS)
_TEXTS = st.one_of(_COMPOSED, st.text(max_size=24),
                   st.text(alphabet='failunevb: ', max_size=16))
# A record holds whatever was put there; both rules read it through str().
_VALUES = st.one_of(_TEXTS, st.none(), st.booleans(), st.integers(), st.binary(max_size=8))


@settings(max_examples=600, deadline=None)
@given(_VALUES)
@example('fail:x')
@example('fail:cap exceeded')
@example('unevaluable')
@example('fail:')
@example('unevaluable:daily-pnl')
@example('skipped:fail')
@example('failed')
@example(None)
def test_the_gate_and_the_last_check_read_one_recorded_check_alike(value):
    assert check_refuses(value) is disqualifies(value), repr(value)


@settings(max_examples=300, deadline=None)
@given(st.dictionaries(st.sampled_from(['max_open_orders', 'daily_loss', 'concentration',
                                        'order_rate', 'daily_turnover', 'leverage']),
                       _VALUES, min_size=1, max_size=4))
@example({'max_open_orders': 'pass', 'daily_loss': 'fail:x'})
@example({'concentration': 'unevaluable'})
def test_a_record_the_gate_calls_refusing_is_one_the_last_check_refuses(checks):
    """A record with an entry in it: the gate's "this record refuses" is the
    last check's "this record does not authorise an opening". (An EMPTY record
    is the one place they differ, by design: it holds no refusing check, and
    it authorises nothing.)"""
    assert record_refuses(checks) is (record_refusal(checks) is not None), checks


def test_an_empty_record_holds_no_refusing_check_and_still_authorises_nothing():
    assert record_refuses({}) is False
    assert record_refusal({}) == 'no gate record (checks was empty)'


# --------------------------------------------------------------------------
# What the one rule is. Agreement alone would be satisfied by two functions
# that are wrong together.
# --------------------------------------------------------------------------

@pytest.mark.parametrize('record, refuses', [
    # the two texts the readings disagreed on (BUG-407): both refuse
    ('fail:x', True), ('fail:cap exceeded', True), ('unevaluable', True),
    ('fail:', True), ('fail:a:b', True), ('unevaluable:a:b', True),
    # every text a check writes today: unchanged
    ('pass', False), ('fail', True), ('skipped:forex-cash', False), ('skipped:zero-notional', False),
    ('unevaluable:daily-pnl', True), ('unevaluable:portfolio-value', True),
    ('unevaluable:order-history', True), ('unevaluable:', True), ('', False),
    # the state is the text BEFORE THE FIRST colon, compared exactly:
    # not a prefix, not case-blind, not the detail, not trimmed
    ('failed', False), ('failure:x', False), ('unevaluables', False), ('unevaluable-ish:x', False),
    ('FAIL', False), ('Fail:x', False), ('UNEVALUABLE:x', False),
    ('skipped:fail', False), ('skipped:unevaluable', False), ('pass:fail', False),
    ('skipped:x:fail', False), (' fail', False), ('fail ', False), (':fail', False),
    (None, False),
])
def test_the_state_is_the_text_before_the_first_colon_and_fail_and_unevaluable_refuse(record, refuses):
    assert check_refuses(record) is refuses
    assert disqualifies(record) is refuses
    assert record_refuses({'a': 'pass', 'b': record}) is refuses


# --------------------------------------------------------------------------
# Nothing a check writes today is read differently.
# --------------------------------------------------------------------------

_LIMITS = GateLimits(max_daily_open_notional=5_000.0)
_CLEAN = dict(open_order_count=0, daily_pnl=0.0, daily_pnl_evaluable=True,
              portfolio_value=1_000_000.0, portfolio_value_evaluable=True,
              position_value=1_000.0, position_value_evaluable=True, sec_type='STK',
              aggregate_position_value=None, recent_order_count=0,
              turnover=TurnoverHistory('orb_googl', 0.0, 0.0, 0))
_NAN = float('nan')


def _old_reading(record) -> bool:
    """``check_refuses`` as it was before the unit."""
    return str(record) == 'fail' or str(record).startswith('unevaluable:')


@pytest.mark.parametrize('check, change', [
    (open_orders_check, {}), (open_orders_check, {'open_order_count': 99}),
    (daily_loss_check, {}), (daily_loss_check, {'daily_pnl': -5_000.0}),
    (daily_loss_check, {'daily_pnl_evaluable': False}), (daily_loss_check, {'daily_pnl': _NAN}),
    (concentration_check, {}), (concentration_check, {'sec_type': 'CASH'}),
    (concentration_check, {'position_value': 0.0}),
    (concentration_check, {'position_value': 900_000.0}),
    (concentration_check, {'portfolio_value_evaluable': False}),
    (concentration_check, {'position_value_evaluable': False}),
    (concentration_check, {'aggregate_position_value': _NAN}),
    (concentration_check, {'aggregate_position_value': 900_000.0}),
    (order_rate_check, {}), (order_rate_check, {'recent_order_count': 99}),
    (order_rate_check, {'recent_order_count': None}),
    (turnover_check, {}), (turnover_check, {'turnover': None}),
    (turnover_check, {'turnover': TurnoverHistory('orb_googl', 4_900.0, 0.0, 0)}),
    (turnover_check, {'turnover': TurnoverHistory('orb_googl', 0.0, 0.0, 3)}),
])
def test_every_record_a_check_writes_today_is_read_as_it_was(check, change):
    record, reason = check(_LIMITS, GateInputs(**{**_CLEAN, **change}))
    assert record.split(':', 1)[0] in ('pass', 'fail', 'skipped', 'unevaluable', ''), record
    assert not record.startswith('fail:') and record != 'unevaluable', record
    assert check_refuses(record) is _old_reading(record) is bool(reason), (record, reason)


def test_a_check_that_wrote_a_detail_after_fail_is_the_gates_own_refusal(monkeypatch):
    """What the disagreement would have cost. A check that writes
    ``fail:<detail>`` (none does today) with its reason: the decision stops on
    it, and its record now says what its verdict says. Before the unit the
    gate's own contract contradicted the verdict (``a verdict and its record
    must agree``) and the order was answered by a contract error."""
    from trader.trading import gate_decision as module

    def a_check_with_a_detail(limits, inputs):
        return ('fail:cap exceeded', 'max open orders exceeded: 99 >= 15')

    monkeypatch.setattr(module, '_CHECKS', (('max_open_orders', a_check_with_a_detail),) + module._CHECKS[1:])
    result = gate_decision(_LIMITS, GateInputs(**_CLEAN))
    assert result.approved is False
    assert result.reason == 'max open orders exceeded: 99 >= 15'
    assert result.checks == {'max_open_orders': 'fail:cap exceeded'}
    # ... and the last check before the send reads that record the same way.
    assert record_refusal(result.checks) == "failed or unevaluable checks ['max_open_orders']"


def test_a_bare_unevaluable_is_the_gates_own_refusal(monkeypatch):
    from trader.trading import gate_decision as module

    def a_check_that_names_nothing(limits, inputs):
        return ('unevaluable', 'daily PnL could not be read')

    monkeypatch.setattr(module, '_CHECKS', module._CHECKS[:1] + (('daily_loss', a_check_that_names_nothing),)
                        + module._CHECKS[2:])
    result = gate_decision(_LIMITS, GateInputs(**_CLEAN))
    assert result.approved is False
    assert result.reason == 'daily PnL could not be read'
    assert result.checks == {'max_open_orders': 'pass', 'daily_loss': 'unevaluable'}
    assert record_refusal(result.checks) == "failed or unevaluable checks ['daily_loss']"
