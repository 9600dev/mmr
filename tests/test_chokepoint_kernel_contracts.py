"""The contracts on the chokepoint kernel are live, and they have teeth.

``trader/trading/gate_evidence.py`` and ``trader/trading/reduction_capacity.py``
carry ``deal`` postconditions that state each rule in a form sharing no
expression with the body. CrossHair searches them symbolically; they are also
enforced at runtime on every call. A contract is only worth that if a WRONG
answer violates it, so this file "verifies the verifier" directly:

  * each wrong implementation from the assessment's catalogues (and its
    siblings) is written out as a function, and for each one there is an input
    on which the REAL function's contract rejects the wrong answer;
  * the real functions satisfy their own contracts over generated inputs —
    including doubles on which a contract written for real numbers would be
    false (Python 3.12's built-in ``sum`` is compensated: ``sum([0.1, 0.2,
    0.3]) == 0.6`` while the running total the body computes is
    ``0.6000000000000001``; an exact clause phrased with ``sum`` would raise in
    production on three fractional working orders);
  * the contracts declare no ``deal.has`` marker. At runtime ``deal.has()`` and
    ``deal.pure`` swap ``sys.stdout``, ``sys.stderr`` and ``socket.socket``
    PROCESS-WIDE for the duration of the call; these functions run on the
    placement path of a multi-threaded service.

It also holds the direct examples of the pure functions that the sink-level
tests cannot reach (shapes no mint site or broker report produces).
"""
import math
import sys

import deal
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from trader.trading.gate_evidence import disqualifies, record_refusal
from trader.trading.reduction_capacity import is_blocking, reserved_capacity, working_quantity

UNSET = sys.float_info.max
CONTRACTED = [disqualifies, record_refusal, is_blocking, working_quantity, reserved_capacity]


def _rejections(function, arguments, answer):
    """Messages of the postconditions of ``function`` that reject ``answer``
    for ``arguments``. Uses the contract objects deal attached to the real
    function — nothing is re-stated here."""
    rejected = []
    for contract in deal.introspection.get_contracts(function):
        if not isinstance(contract, deal.introspection.Ensure):
            continue
        try:
            contract.validate(*arguments, result=answer)
        except contract.exception_type as violation:
            rejected.append(contract.message or str(violation))
    return rejected


# ---------------------------------------------------------------------------
# The contracts exist, are enforced, and patch nothing process-wide
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('function', CONTRACTED, ids=lambda f: f.__name__)
def test_every_kernel_function_carries_postconditions(function):
    contracts = list(deal.introspection.get_contracts(function))
    assert any(isinstance(c, deal.introspection.Ensure) for c in contracts)
    assert all(c.message for c in contracts if isinstance(c, deal.introspection.Ensure)), (
        'every postcondition says, in words, what a violation means')


@pytest.mark.parametrize('function', CONTRACTED, ids=lambda f: f.__name__)
def test_no_kernel_contract_patches_stdout_stderr_or_sockets(function):
    """``deal.has()`` / ``deal.pure`` are deliberately absent (see the module
    docstrings). Adding one back puts a process-wide swap of sys.stdout,
    sys.stderr and socket.socket on the order-placement path."""
    assert not any(isinstance(c, deal.introspection.Has)
                   for c in deal.introspection.get_contracts(function))


def _with_body(monkeypatch, function, wrong):
    """Swap the BODY behind the production name for ``wrong``, leaving the
    contract deal attached to it in place — what a bad edit (or a mutant) is."""
    monkeypatch.setattr(getattr(function, '__deal_contract'), 'func', wrong)


@pytest.mark.parametrize('function, wrong, arguments, rule', [
    (disqualifies, lambda value: str(value).split(':', 1)[0] in ('fail',), ('unevaluable:margin-data',),
     'disqualifies exactly when its state is fail or unevaluable'),
    (record_refusal, lambda checks: None, ({'leverage': 'unevaluable:margin-data'},),
     'holds a failed or unevaluable check'),
    (record_refusal, lambda checks: None, ({},), 'carries no gate record'),
    (is_blocking, lambda group, oca_type: bool(group and oca_type in (1, 2, 3)), ('bracket-7', 3),
     'must never be treated as blocking'),
    (working_quantity, lambda total, filled, remaining: max(0.0, total - filled), (60.0, 0.0, 100.0),
     'less than the broker reports as remaining'),
    (working_quantity, lambda total, filled, remaining: 0.0, (100.0, UNSET, 0.0),
     'cannot be believed'),
    (reserved_capacity, lambda orders: max((q for q, _g, _t in orders), default=0.0),
     ([(60.0, '', 0), (40.0, '', 0)],), 'must reserve exactly the sum of its orders'),
], ids=['unevaluable-dropped', 'evidence-check-off', 'empty-record-authorised', 'type-3-blocks',
        'remainder-dropped', 'sentinel-believed', 'sum-to-max'])
def test_a_wrong_body_behind_the_production_name_raises_at_the_call(monkeypatch, function, wrong, arguments, rule):
    """The runtime half of the contract: deal is enabled, and a call through
    the production name whose body answers wrongly is a PostContractError that
    names the rule — not a wrong number handed to the chokepoint."""
    _with_body(monkeypatch, function, wrong)
    with pytest.raises(deal.PostContractError) as violation:
        function(*arguments)
    assert rule in str(violation.value)


@pytest.mark.parametrize('function, arguments', [
    (disqualifies, ('unevaluable:margin-data',)),
    (record_refusal, ({'leverage': 'unevaluable:margin-data'},)),
    (record_refusal, ({},)),
    (is_blocking, ('bracket-7', 3)),
    (working_quantity, (60.0, 0.0, 100.0)),
    (reserved_capacity, ([(60.0, '', 0), (40.0, '', 0)],)),
], ids=lambda value: getattr(value, '__name__', None))
def test_the_real_body_answers_the_same_calls_without_a_violation(function, arguments):
    """The control for the test above: the same calls, the real bodies."""
    function(*arguments)


def test_the_only_declared_exception_is_the_unknown_refusal():
    raises = [c for c in deal.introspection.get_contracts(working_quantity)
              if isinstance(c, deal.introspection.Raises)]
    assert [c.exceptions for c in raises] == [(RuntimeError,)]
    for function in (disqualifies, record_refusal, is_blocking, reserved_capacity):
        assert not any(isinstance(c, deal.introspection.Raises)
                       for c in deal.introspection.get_contracts(function)), (
            f'{function.__name__} declares no exception: a malformed input raises what it always raised')


# ---------------------------------------------------------------------------
# Wrong implementations of the evidence rule, and the input that convicts each
# ---------------------------------------------------------------------------

def _state_m01(value):                       # S01:M01 / S03:M2 — 'unevaluable' dropped
    return str(value).split(':', 1)[0] in ('fail',)


def _state_m01c(value):                      # S01:M01c — 'fail' dropped
    return str(value).split(':', 1)[0] in ('unevaluable',)


def _state_m2b(value):                       # S03:M2b — the detail is never split off
    return str(value) in ('fail', 'unevaluable')


def _state_last_colon(value):                # split at the LAST colon
    return str(value).rsplit(':', 1)[0] in ('fail', 'unevaluable')


def _state_prefix(value):                    # a prefix match: 'failed', 'unevaluableX'
    return str(value).startswith(('fail', 'unevaluable'))


def _state_caseless(value):
    return str(value).lower().split(':', 1)[0] in ('fail', 'unevaluable')


def _state_never(value):
    return False


def _state_always(value):
    return True


@pytest.mark.parametrize('wrong, convicting', [
    (_state_m01, 'unevaluable:margin-data'),
    (_state_m01, 'unevaluable'),
    (_state_m01c, 'fail'),
    (_state_m2b, 'fail:limit breached'),
    (_state_m2b, 'unevaluable:position-value'),
    (_state_last_colon, 'fail:cap:per-strategy'),
    (_state_prefix, 'failed'),
    (_state_prefix, 'unevaluableX'),
    (_state_caseless, 'FAIL'),
    (_state_never, 'fail'),
    (_state_always, 'pass'),
    (_state_always, 'skipped:fail'),
], ids=lambda value: getattr(value, '__name__', repr(value)))
def test_the_vocabulary_contract_rejects_a_wrong_classification(wrong, convicting):
    assert wrong(convicting) != disqualifies(convicting), 'the example does not separate the two'
    assert _rejections(disqualifies, (convicting,), wrong(convicting))
    assert not _rejections(disqualifies, (convicting,), disqualifies(convicting))


def _refusal_from(state_rule):
    def refusal(checks):
        recorded = checks or {}
        failed = sorted(k for k, v in recorded.items() if state_rule(v))
        if not recorded or failed:
            return (f'failed or unevaluable checks {failed}' if failed else 'no gate record (checks was empty)')
        return None
    return refusal


def _empty_record_authorised(checks):        # S01:M01b — `if failed:`
    recorded = checks or {}
    failed = sorted(k for k, v in recorded.items() if disqualifies(v))
    return f'failed or unevaluable checks {failed}' if failed else None


def _check_switched_off(checks):             # S01:M01d
    return None


def _refuse_everything(checks):
    return 'refused'


def _names_only_the_first(checks):
    recorded = checks or {}
    failed = sorted(k for k, v in recorded.items() if disqualifies(v))
    if not recorded or failed:
        return f'failed or unevaluable checks {failed[:1]}' if failed else 'no gate record (checks was empty)'
    return None


def _empty_reason(checks):
    return '' if record_refusal(checks) is not None else None


_RECORD = {'max_open_orders': 'pass', 'daily_loss': 'pass', 'concentration': 'pass', 'order_rate': 'pass'}


@pytest.mark.parametrize('wrong, convicting', [
    (_refusal_from(_state_m01), {**_RECORD, 'leverage': 'unevaluable:margin-data'}),
    (_refusal_from(_state_m2b), {**_RECORD, 'daily_loss': 'fail:limit breached'}),
    (_refusal_from(_state_m01c), {**_RECORD, 'concentration': 'fail'}),
    (_refusal_from(_state_prefix), {**_RECORD, 'note': 'failed'}),
    (_refusal_from(_state_always), dict(_RECORD)),
    (_empty_record_authorised, {}),
    (_empty_record_authorised, None),
    (_check_switched_off, {}),
    (_check_switched_off, {'daily_loss': 'fail'}),
    (_refuse_everything, dict(_RECORD)),
    (_refuse_everything, {'leverage': 'skipped:forex-cash'}),
    (_names_only_the_first, {'order_rate': 'fail', 'daily_loss': 'unevaluable:pnl'}),
    (_empty_reason, {}),
    (_empty_reason, {'daily_loss': 'fail'}),
], ids=lambda value: getattr(value, '__name__', repr(value)[:50]))
def test_the_evidence_contract_rejects_a_wrong_verdict(wrong, convicting):
    assert wrong(convicting) != record_refusal(convicting), 'the example does not separate the two'
    assert _rejections(record_refusal, (convicting,), wrong(convicting))
    assert not _rejections(record_refusal, (convicting,), record_refusal(convicting))


# ---------------------------------------------------------------------------
# Wrong implementations of the capacity rule
# ---------------------------------------------------------------------------

def _guard(total, filled, remaining, sentinel=True, negative=True, finite=True):
    for value in (total, filled, remaining):
        if finite and not math.isfinite(value):
            raise RuntimeError('UNKNOWN')
        if negative and value < 0:
            raise RuntimeError('UNKNOWN')
        if sentinel and value >= UNSET:
            raise RuntimeError('UNKNOWN')


def _quantity_drops_remaining(total, filled, remaining):       # S06:M13 / S12:D27-M7a
    _guard(total, filled, remaining)
    return max(0.0, total - filled)


def _quantity_believes_the_sentinel(total, filled, remaining):  # S06:M14 / S12:D27-M64
    _guard(total, filled, remaining, sentinel=False)
    return max(0.0, total - filled, remaining)


def _quantity_believes_a_negative(total, filled, remaining):    # S12:D27-M7c
    _guard(total, filled, remaining, negative=False)
    return max(0.0, total - filled, remaining)


def _quantity_ignores_fills(total, filled, remaining):          # S12:D27-M7e
    _guard(total, filled, remaining)
    return max(0.0, total, remaining)


def _quantity_takes_the_smaller(total, filled, remaining):      # S12:D27-M7f
    _guard(total, filled, remaining)
    return max(0.0, min(total - filled, remaining))


def _quantity_unreadable_is_zero(total, filled, remaining):     # S06 D03_unreadable_is_zero
    try:
        _guard(total, filled, remaining)
    except RuntimeError:
        return 0.0
    return max(0.0, total - filled, remaining)


def _quantity_can_go_negative(total, filled, remaining):
    _guard(total, filled, remaining)
    return total - filled if remaining == 0 else max(0.0, total - filled, remaining)


@pytest.mark.parametrize('wrong, report', [
    (_quantity_drops_remaining, (60.0, 0.0, 100.0)),
    (_quantity_believes_the_sentinel, (100.0, UNSET, 0.0)),
    (_quantity_believes_the_sentinel, (100.0, 0.0, UNSET)),
    (_quantity_believes_a_negative, (100.0, -40.0, 60.0)),
    (_quantity_believes_a_negative, (100.0, 0.0, -1.0)),
    (_quantity_ignores_fills, (100.0, 40.0, 60.0)),
    (_quantity_takes_the_smaller, (100.0, 30.0, 20.0)),
    (_quantity_unreadable_is_zero, (float('nan'), 0.0, 0.0)),
    (_quantity_unreadable_is_zero, (100.0, float('inf'), 0.0)),
    (_quantity_can_go_negative, (10.0, 30.0, 0.0)),
], ids=lambda value: getattr(value, '__name__', repr(value)))
def test_the_quantity_contract_rejects_a_wrong_reservation(wrong, report):
    assert _rejections(working_quantity, report, wrong(*report)), (
        f'{wrong.__name__}{report} = {wrong(*report)} satisfies the contract')
    try:
        right = working_quantity(*report)
    except RuntimeError:
        return                                  # the real function refuses: there is no answer to accept
    assert not _rejections(working_quantity, report, right)


def _capacity(independent_rule, group_rule, blocking=lambda g, t: bool(g and t in (1, 2))):
    def capacity(orders):
        groups, independent = {}, 0.0
        for quantity, group, oca_type in orders:
            if blocking(group, oca_type):
                groups[group] = group_rule(groups.get(group, 0.0), quantity)
            else:
                independent = independent_rule(independent, quantity)
        return independent + sum(groups.values())
    return capacity


_ADD = lambda total, quantity: total + quantity                         # noqa: E731
_CAPACITY_SUM_TO_MAX = _capacity(max, max)                              # S06:M12
_CAPACITY_ONLY_LAST = _capacity(lambda total, quantity: quantity, max)  # S06 'only the last order counts'
_CAPACITY_TYPE_3_BLOCKS = _capacity(_ADD, max, lambda g, t: bool(g and t in (1, 2, 3)))
_CAPACITY_ANY_GROUP_BLOCKS = _capacity(_ADD, max, lambda g, t: bool(g))
_CAPACITY_NOTHING_BLOCKS = _capacity(_ADD, max, lambda g, t: False)
_CAPACITY_GROUP_SUMS = _capacity(_ADD, _ADD)
_CAPACITY_GROUP_RESERVES_NOTHING = _capacity(_ADD, lambda best, quantity: 0.0)
_CAPACITY_GROUP_TAKES_SMALLEST = _capacity(_ADD, lambda best, quantity: quantity if not best else min(best, quantity))
_CAPACITY_COUNTS_TWICE = _capacity(lambda total, quantity: total + 2 * quantity, max)
_CAPACITY_COMPENSATED_SUM = lambda orders: sum(q for q, _g, _t in orders)  # noqa: E731

_WRONG_CAPACITIES = [
    (_CAPACITY_SUM_TO_MAX, 'sum-to-max', [(60.0, '', 0), (40.0, '', 0)]),
    (_CAPACITY_ONLY_LAST, 'only-last', [(60.0, '', 0), (40.0, '', 0)]),
    (_CAPACITY_TYPE_3_BLOCKS, 'type-3-blocks', [(60.0, 'g', 3), (40.0, 'g', 3)]),
    (_CAPACITY_ANY_GROUP_BLOCKS, 'any-group-blocks', [(60.0, 'g', 0), (40.0, 'g', 0)]),
    (_CAPACITY_NOTHING_BLOCKS, 'nothing-blocks', [(60.0, 'g', 1), (40.0, 'g', 2)]),
    (_CAPACITY_GROUP_SUMS, 'group-sums', [(60.0, 'g', 1), (40.0, 'g', 1)]),
    (_CAPACITY_GROUP_RESERVES_NOTHING, 'group-reserves-nothing', [(60.0, 'g', 2)]),
    (_CAPACITY_GROUP_TAKES_SMALLEST, 'group-takes-smallest', [(60.0, 'g', 1), (40.0, 'g', 1)]),
    (_CAPACITY_COUNTS_TWICE, 'counts-twice', [(60.0, '', 0), (40.0, 'g', 1)]),
    # Exact in real numbers, false in doubles: the last place differs.
    (_CAPACITY_COMPENSATED_SUM, 'compensated-sum', [(0.1, '', 0), (0.2, '', 0), (0.3, '', 0)]),
]


@pytest.mark.parametrize('wrong, _name, book', _WRONG_CAPACITIES, ids=[name for _w, name, _b in _WRONG_CAPACITIES])
def test_the_capacity_contract_rejects_a_wrong_reservation(wrong, _name, book):
    assert wrong(book) != reserved_capacity(book), 'the example does not separate the two'
    assert _rejections(reserved_capacity, (book,), wrong(book))
    assert not _rejections(reserved_capacity, (book,), reserved_capacity(book))


@pytest.mark.parametrize('wrong, group, oca_type', [
    (lambda g, t: bool(g and t in (1, 2, 3)), 'bracket-7', 3),      # S06 'ocaType 3 treated as blocking'
    (lambda g, t: bool(g), 'bracket-7', 0),
    (lambda g, t: t in (1, 2), '', 1),
    (lambda g, t: bool(g and t == 1), 'bracket-7', 2),
    (lambda g, t: False, 'bracket-7', 1),
    (lambda g, t: bool(g and t), 'bracket-7', 3),
])
def test_the_classification_contract_rejects_a_wrong_answer(wrong, group, oca_type):
    assert wrong(group, oca_type) != is_blocking(group, oca_type)
    assert _rejections(is_blocking, (group, oca_type), wrong(group, oca_type))
    assert not _rejections(is_blocking, (group, oca_type), is_blocking(group, oca_type))


# ---------------------------------------------------------------------------
# The real functions satisfy their contracts — on doubles, not only on reals
# ---------------------------------------------------------------------------

_DOUBLES = st.one_of(
    st.floats(min_value=0, allow_nan=False, allow_infinity=False),
    st.floats(min_value=0, max_value=1000, allow_nan=False).map(lambda x: round(x, 3)),
    st.sampled_from([0.0, -0.0, 5e-324, 0.1, 0.2, 0.3, 1 / 3, 33.3, 2.0 ** 53, 1e300, 1.7976931348623155e308]))


@settings(max_examples=2000, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(book=st.lists(st.tuples(_DOUBLES, st.sampled_from(['', 'g', 'g', 'h']), st.sampled_from([0, 1, 1, 2, 3])),
                     max_size=12))
def test_the_capacity_contract_is_true_of_doubles(book):
    """No PostContractError for any book of finite non-negative doubles:
    subnormals, values near overflow, quantities whose sum rounds. A contract
    false of doubles would refuse an exit in production."""
    reserved = reserved_capacity(book)          # the contract runs inside this call
    assert _rejections(reserved_capacity, (book,), reserved) == []


@pytest.mark.parametrize('book', [
    [(0.1, '', 0), (0.2, '', 0), (0.3, '', 0)],                 # running sum 0.6000000000000001, exact sum 0.6
    [(0.1, 'g', 1), (0.2, '', 0), (0.3, '', 3)],
    [(1e308, '', 0), (1e308, '', 0)],                           # the sum overflows to inf
    [(1e308, 'g', 1), (1e308, 'h', 2), (1e308, '', 0)],
    [(5e-324, '', 0)] * 7,                                      # subnormals: sums are exact
    [(2.0 ** 53, '', 0), (1.0, '', 0), (1.0, '', 0)],           # absorbed addends
    [(-0.0, '', 0), (0.0, 'g', 1)],
    [(33.3, 'g', 1)] * 5 + [(33.3, '', 0)] * 5,
])
def test_the_capacity_contract_holds_at_the_edges_of_float_arithmetic(book):
    reserved = reserved_capacity(book)
    assert reserved >= max(q for q, _g, _t in book)


@settings(max_examples=2000, deadline=None)
@given(total=st.floats(), filled=st.floats(), remaining=st.floats())
def test_the_quantity_contract_is_true_of_every_double(total, filled, remaining):
    """Any three doubles at all — NaN, infinities, negatives, the sentinel:
    either the UNKNOWN refusal, or an answer the contract accepts."""
    try:
        reserved = working_quantity(total, filled, remaining)
    except RuntimeError as unknown:
        assert str(unknown) == 'UNKNOWN: competing reduction quantity is unreadable'
        assert any(not math.isfinite(v) or v < 0 or v >= UNSET for v in (total, filled, remaining))
    else:
        assert _rejections(working_quantity, (total, filled, remaining), reserved) == []


@settings(max_examples=1000, deadline=None)
@given(value=st.one_of(st.text(max_size=20), st.sampled_from(['fail', 'unevaluable', 'pass', 'skipped']).flatmap(
    lambda state: st.text(max_size=8).map(lambda rest: state + rest)), st.none(), st.integers(), st.booleans()))
def test_the_vocabulary_contract_is_true_of_any_value(value):
    assert _rejections(disqualifies, (value,), disqualifies(value)) == []


# ---------------------------------------------------------------------------
# Shapes the sink never sees
# ---------------------------------------------------------------------------

def test_a_record_may_be_any_mapping_and_names_are_reported_as_they_are():
    from collections import OrderedDict
    from types import MappingProxyType
    for record in (OrderedDict(b='fail', a='unevaluable:x'), MappingProxyType({'b': 'fail', 'a': 'unevaluable:x'})):
        assert record_refusal(record) == "failed or unevaluable checks ['a', 'b']"
    assert record_refusal(MappingProxyType({'a': 'pass'})) is None
    assert record_refusal({7: 'fail', 3: 'fail:x'}) == 'failed or unevaluable checks [3, 7]'


def test_a_state_is_read_through_str():
    """As the inline rule did: a non-string is judged by its text."""
    class Verdict:
        def __init__(self, text):
            self.text = text

        def __str__(self):
            return self.text

    assert disqualifies(Verdict('fail')) and disqualifies(Verdict('unevaluable:x'))
    assert not disqualifies(Verdict('pass')) and not disqualifies(None) and not disqualifies(0)
    assert record_refusal({'a': Verdict('fail:why')}) == "failed or unevaluable checks ['a']"


def test_a_book_may_be_any_sequence_of_triples_and_group_names_are_compared_exactly():
    assert reserved_capacity(((60, 'g', 1), (40, 'g', 2), (5, 'G', 1))) == 65.0
    assert reserved_capacity([(60, 'g', 1), (40, 'g ', 1)]) == 100.0          # two different names
    assert type(reserved_capacity([])) is float and type(reserved_capacity([(3, '', 0)])) is float


def test_a_blocking_group_of_fractional_orders_reserves_its_largest_member_not_a_whole_share():
    """Below one share: the group's running maximum starts from nothing, not from 1."""
    assert reserved_capacity([(0.5, 'g', 1), (0.25, 'g', 2)]) == 0.5
    assert reserved_capacity([(0.125, 'g', 2)]) == 0.125
    assert reserved_capacity([(0.25, 'g', 1), (0.5, 'g', 1), (0.125, '', 0)]) == 0.625


def test_nothing_left_to_execute_is_plain_zero():
    """An over-filled order whose reported remainder is negative zero (it
    passes the "not negative" test: -0.0 < 0 is False) reserves 0.0, as it did
    inline — the floor of zero is part of the rule, not an accident of the
    inputs."""
    reserved = working_quantity(10.0, 30.0, -0.0)
    assert reserved == 0.0 and math.copysign(1.0, reserved) == 1.0
    assert type(working_quantity(100, 100, 0)) is float
