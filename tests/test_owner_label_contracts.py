"""The contracts on the owner an opening is counted under (``order_reference``).

Fix unit D87 (owner decision 27, BUG-26) made both gate sites count an opening under
the owner its ``ORDER_SUBMITTED`` row will be stamped with: ``order_owner`` of the
reference ``Trader.reserve_broker_order`` builds, which CUTS a label too long for the
broker's 255 bytes. Its contracts were written and taken out again, because the
reservation builds the reference of every order, an exit included, and whether a
self-check may sit there was the owner's to say. The answer of 2026-12-16 ("guarded and
counted") brings them back on two forms of their own - ``checked_broker_reference`` and
``checked_stamped_owner`` - asked in one guarded place (``Trader.stamped_owner``; held
by tests/test_self_checks_guarded_and_counted.py). The plain ``broker_reference`` and
``stamped_owner`` carry no contract and are what every other caller reaches.

What is stated here, with no order placed:

  * the contracted forms answer what the plain ones answer, for everything they can be
    handed, and their contracts hold there;
  * no reference is asked for what none can be built from (the precondition), and the
    owner is then ``order_owner`` of the label, as it always was;
  * every clause refuses a body that breaks it: the label cut by bytes and never
    through a character, keeping all the id leaves room for; the broker's 255 bytes; the
    id of its request at the end; a label that names a request sent as written; a name
    that is never empty, unpadded and without the delimiter; the owner of what the
    reservation will build.

Every number here is invented for the test.
"""

from __future__ import annotations

import ast
from pathlib import Path

import deal
import pytest
from hypothesis import example, given, settings, strategies as st

from trader.trading import order_reference, trading_runtime
from trader.trading.order_reference import (
    REFERENCE_BYTES, broker_reference, can_be_built, checked_broker_reference, checked_stamped_owner,
    order_owner, stamped_owner,
)

ROOT = Path(__file__).resolve().parent.parent

_LABEL_TEXT = st.text(alphabet=st.sampled_from(list('abL \t|mr:') + ['é', 'ß', '€', '漢', '😀']), max_size=300)
_LABELS = st.one_of(
    _LABEL_TEXT,
    st.builds(lambda head, tail: f'{head}|mmr:{tail}', _LABEL_TEXT, st.text(alphabet='abc-:', max_size=12)),
    st.builds(lambda head: f'{head}|mmr:', _LABEL_TEXT))
_INTENTS = st.text(alphabet=st.sampled_from(list('abc:-_0123456789|mr') + ['é', '漢']), max_size=210)
_ANYTHING = st.one_of(_LABELS, st.none(), st.integers(), st.booleans(), st.binary(max_size=4),
                      st.just('strat\ud800'), st.just(['strat']))


@settings(max_examples=600, deadline=None)
@example(label='L' * 208, intent='expressive:' + '0' * 32)
@example(label='é' * 104, intent='expressive:' + '0' * 32)      # the cut may not split the 104th
@example(label='strat|mmr:', intent='client-0')                # the bare delimiter (BUG-191)
@example(label='L' * 300 + '|mmr:client-0', intent='client-0')  # names its request: sent as written
@example(label='L' * 300, intent='c' * 196)                     # an id whose suffix is 201 bytes
@example(label='L' * 300, intent='c\ud800')
@example(label='strat\ud800|mmr:x', intent='client-0')
@given(label=_ANYTHING, intent=st.one_of(_INTENTS, st.none(), st.integers()))
def test_the_contracted_owner_answers_what_the_plain_one_answers_and_its_contract_holds(label, intent):
    """For everything a gate site can hand over - text or not, a request or none - the
    contracted form answers (its contract holds: no ``ContractError``) and the answer
    is the plain form's."""
    assert checked_stamped_owner(label, intent) == stamped_owner(label, intent)


@settings(max_examples=600, deadline=None)
@example(label='é' * 122, intent='client-0')
@example(label='L' + 'é' * 121, intent='client-0')
@example(label='漢' * 81, intent='client-0')
@example(label=' ' * 300, intent='client-0')
@given(label=_LABELS, intent=_INTENTS)
def test_the_contracted_reference_is_the_plain_one_wherever_one_can_be_built(label, intent):
    if not can_be_built(label, intent):
        with pytest.raises(deal.PreContractError):
            checked_broker_reference(label, intent)
        return
    reference = checked_broker_reference(label, intent)
    assert reference == broker_reference(label, intent)
    assert len(reference.encode()) <= REFERENCE_BYTES or reference == label


@pytest.mark.parametrize(('label', 'intent'), [
    (7, 'client-0'), (None, 'client-0'), ('strat', None), ('strat', 7), ('strat\ud800', 'client-0'),
    ('strat', 'c\ud800'), ('strat', 'c' * 196),
], ids=repr)
def test_no_reference_is_asked_for_what_none_can_be_built_from(label, intent):
    assert can_be_built(label, intent) is False
    with pytest.raises(deal.PreContractError):
        checked_broker_reference(label, intent)
    assert checked_stamped_owner(label, intent) == order_owner(label)


def _with_body(monkeypatch, contracted, wrong):
    monkeypatch.setattr(getattr(contracted, '__deal_contract'), 'func', wrong)


# name -> (the contracted function, a body that breaks one clause, the arguments, the clause)
WRONG_BODIES = {
    'the cut goes through a character': (
        checked_broker_reference,
        lambda order_ref, intent_id: order_ref.encode()[:239].decode(errors='replace') + f'|mmr:{intent_id}',
        ('é' * 130, 'client-0'), 'a label is cut by bytes, never through a character'),
    'the cut keeps less than the id leaves room for': (
        checked_broker_reference, lambda order_ref, intent_id: order_ref[:100] + f'|mmr:{intent_id}',
        ('L' * 260, 'client-0'), 'keeps all the id leaves room for'),
    'the label is not its own beginning': (
        checked_broker_reference, lambda order_ref, intent_id: order_ref[1:] + f'|mmr:{intent_id}',
        ('strat', 'client-0'), 'a label is cut by bytes'),
    'the reference is longer than the broker keeps': (
        checked_broker_reference, lambda order_ref, intent_id: order_ref + f'|mmr:{intent_id}',
        ('L' * 260, 'client-0'), "fits the broker's 255 bytes"),
    'the reference names another request': (
        checked_broker_reference, lambda order_ref, intent_id: order_ref + '|mmr:another',
        ('strat', 'client-0'), 'ends with the id of its request'),
    'a label that names its request is rewritten': (
        checked_broker_reference, lambda order_ref, intent_id: order_ref.split('|mmr:')[0] + f'|mmr:{intent_id}',
        ('strat|mmr:elsewhere', 'client-0'), 'a label that names a request is sent as written'),
    'the reference raises': (
        checked_broker_reference, lambda order_ref, intent_id: 1 / 0, ('strat', 'client-0'), ''),
    'the owner is empty': (
        checked_stamped_owner, lambda order_ref, intent_id: '', (' ', 'client-0'), 'never empty'),
    'the owner is padded': (
        checked_stamped_owner, lambda order_ref, intent_id: ' strat', ('strat', 'client-0'), 'no padding'),
    'the owner carries the delimiter': (
        checked_stamped_owner, lambda order_ref, intent_id: order_ref,
        ('strat|mmr:client-0', 'client-0'), 'no delimiter'),
    'the owner is the label whole when the reservation will cut it': (
        checked_stamped_owner, lambda order_ref, intent_id: order_owner(order_ref),
        ('L' * 260, 'client-0'), 'the owner of the reference the reservation will build'),
    'the owner is cut when there is no request': (
        checked_stamped_owner, lambda order_ref, intent_id: order_owner(order_ref)[:242],
        ('L' * 260, None), 'the owner of the reference the reservation will build'),
}


@pytest.mark.parametrize('name', sorted(WRONG_BODIES))
def test_each_clause_of_the_owner_contracts_refuses_a_body_that_breaks_it(monkeypatch, name):
    contracted, wrong, arguments, clause = WRONG_BODIES[name]
    assert contracted(*arguments) is not None                      # the real body satisfies its contract
    _with_body(monkeypatch, contracted, wrong)
    with pytest.raises(deal.ContractError) as raised:
        contracted(*arguments)
    assert clause in str(getattr(raised.value, 'message', '') or '')
    assert trading_runtime.failed_self_check(raised.value) is raised.value


def test_the_contracts_of_this_module_are_of_the_kind_a_service_may_run():
    """``deal.pre`` / ``deal.ensure`` / ``deal.safe`` and nothing else: ``deal.has`` and
    ``deal.pure`` replace ``sys.stdout``, ``sys.stderr`` and ``socket.socket`` for the
    whole process around every call."""
    module = ast.parse((ROOT / 'trader/trading/order_reference.py').read_text())
    kinds = {function.name: sorted({ast.unparse(decorator.func if isinstance(decorator, ast.Call) else decorator)
                                    for decorator in function.decorator_list})
             for function in module.body if isinstance(function, ast.FunctionDef) and function.decorator_list}
    assert kinds == {'checked_broker_reference': ['deal.ensure', 'deal.pre', 'deal.safe'],
                     'checked_stamped_owner': ['deal.ensure', 'deal.safe']}
    assert order_reference.SUFFIX_BYTES == 200 and REFERENCE_BYTES == 255
