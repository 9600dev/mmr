"""Guarded and counted: the one form in which a self-check may sit where an exit passes.

The owner's answer C of 2026-12-16 ("decision 94": may a runtime self-check sit on the
path of an exit?): "Yes, guarded and counted" - allowed only where a failing check
cannot stop the exit: caught, logged at ERROR, counted in the self-check report and
shown by `mmr status`, and the exit proceeds.

What is stated here, each with the contracted function made to FAIL at its site (its
body answers something its own contract refuses) on the real stack - RPC handlers,
``Trader``, executioner, the real gate and event store, the durable journal; only the
broker is a recording fake:

  1. the three contracts a direct order is judged by (``direct_order_request``; fix
     unit D79) - the exit goes out as it does with the contract answering, and the
     failure is COUNTED: one ``SELF-CHECK FAILED`` line that says the order was not
     stopped, the pulse count, the ``status()`` block (marked ``went_on``), once per
     placement;
  2. the two contracts on the owner an OPENING is counted under (``order_reference``:
     ``checked_broker_reference``, ``checked_stamped_owner``; fix unit D87's, back in
     this form) - the opening is counted under the name the plain function answers and
     sent as without the contract, and the failure is counted once;
  3. the gate sites are asked for openings only: no exit asks for that owner at all;
  4. ``Trader._asked_guarded`` itself, and what `mmr status` prints for a guarded check.

What the two owner contracts state, clause by clause, is tests/test_owner_label_contracts.py.
What reaches the broker, base against tip, for every exit and each failing check is
tests/test_guarded_self_checks_exit_differential.py. Every number is invented.
"""

from __future__ import annotations

import ast
import datetime as dt
import logging
from pathlib import Path

import deal
import pytest

import staged_broker
import test_guarded_self_checks_exit_differential as differential
from gate_harness import PATHS, submissions
from staged_broker import staged_stack
from test_failed_self_checks import _pulse, _said, _status
from trader import mmr_cli
from trader.trading import trading_runtime
from trader.trading.order_reference import broker_reference, stamped_owner
from trader.trading.trading_runtime import Trader

ROOT = Path(__file__).resolve().parent.parent
NOT_STOPPED = 'This check is guarded: it did NOT stop the order'
JUDGED = 'whether a direct order contradicts itself'
COUNTED_UNDER = 'the owner an opening is counted under'


def _sent(stack, since=0) -> list:
    return [(sent.action, sent.quantity, sent.order_type, sent.limit_price) for sent in stack.broker.sent[since:]]


def _rows(stack) -> list:
    return submissions(stack.trader.event_store.query_since(dt.datetime(2000, 1, 1)))


def _counted_once(stack, caplog, check, rule, where, intent):
    """One SELF-CHECK FAILED line that says the order went on, a pulse count of one and
    one ``status()`` entry marked ``went_on``."""
    said = _said(caplog)
    assert len(said) == 1, said
    assert check in said[0] and rule in said[0] and NOT_STOPPED in said[0]
    assert 'answered exactly as it was' not in said[0]            # the sentence of a check that stops its order
    assert f'({where}, intent {intent})' in said[0]
    assert _pulse(stack, caplog).endswith(' failed_self_checks=1')
    block = _status(stack)['failed_self_checks']
    assert block['count'] == 1 and len(block['checks']) == 1
    entry = block['checks'][0]
    assert (entry['check'], entry['count'], entry['went_on']) == (check, 1, True)
    assert (entry['last_where'], entry['last_intent']) == (where, intent) and rule in entry['rule']
    lines = mmr_cli.failed_self_check_lines(block)
    assert len(lines) == 1 and 'guarded: the order went on' in lines[0] and 'stopped no order' in lines[0]
    assert 'answered as a failure' not in lines[0]


# ---------------------------------------------------------------------------
# 1. The three contracts a direct order is judged by: the exit goes out, the failure is counted
# ---------------------------------------------------------------------------

JUDGEMENT = {
    # broken -> (held, the SELL that says market and states a limit, the exit sent, the clause)
    'contradictions': (1500, 1500, ('SELL', 1500.0, 'MKT', None), 'only the two contradictions are named'),
    'reading_notes': (1500, 1500, ('SELL', 1500.0, 'MKT', None), 'one note for each contradiction named'),
    # the words an opening is not sent with are asked only for an order that opens: through zero
    'refusal_text': (5, 8, ('SELL', 5.0, 'MKT', None), 'each contradiction named is told'),
    'contradictions-through-zero': (5, 8, ('SELL', 5.0, 'MKT', None), 'only the two contradictions are named'),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('case', sorted(JUDGEMENT))
async def test_a_failing_judgement_of_a_direct_order_is_counted_and_the_exit_goes_out(
        tmp_path, monkeypatch, caplog, case):
    held, quantity, the_exit, rule = JUDGEMENT[case]
    broken = case.split('-')[0]
    stack = staged_stack(tmp_path, held=held, other_held=50, gate=True)
    try:
        stack.trader._positions_synced_ib = stack.trader.client.ib
        caplog.set_level(logging.INFO)
        assert 'failed_self_checks' not in _status(stack)
        assert differential._break(monkeypatch, broken)
        reply = await stack.api.place_order_simple(
            staged_broker.audit(), 'SELL', equity_amount=None, quantity=quantity, limit_price=7.25,
            market_order=True, algo_name='manual', client_intent_id='the-exit')

        assert _sent(stack)[0] == the_exit and stack.broker.cancels == []
        assert _rows(stack)[0].metadata.get('exit_class') is True
        if held == quantity:
            assert reply.is_success(), reply.error
            assert _sent(stack) == [the_exit]
        _counted_once(stack, caplog, f'trader.trading.direct_order_request.{broken}', rule, JUDGED, 'the-exit')
    finally:
        stack.close()


MARKET_NOTE = 'placed as a MARKET order; the limit price 7.25 was not used'


@pytest.mark.asyncio
@pytest.mark.parametrize(('broken', 'opening_sent', 'notes'), [
    (None, False, [MARKET_NOTE]),                 # judged: the opening part is not sent, the closing part says how
    ('contradictions', True, []),                 # nothing found: the whole order as before decision 6, no note
    ('refusal_text', True, [MARKET_NOTE]),        # not refused - and what is placed still says which reading it got
    ('reading_notes', False, []),                 # the decision already made stands; the notes are missing
], ids=lambda value: value if isinstance(value, str) else None)
async def test_what_an_order_through_zero_that_contradicts_itself_goes_on_with_when_a_judgement_fails(
        tmp_path, monkeypatch, broken, opening_sent, notes):
    """Held 5, SELL 8 saying market and stating a limit: the 5 that close go out first in
    every row. What the order goes on with when one of the three contracts fails is what
    it had before decision 6 for that question - nothing found, no opening refused, no
    note - and the other two questions are still asked."""
    stack = staged_stack(tmp_path, held=5, other_held=50, gate=True)
    try:
        stack.trader._positions_synced_ib = stack.trader.client.ib
        if broken:
            assert differential._break(monkeypatch, broken)
        reply = await stack.api.place_order_simple(
            staged_broker.audit(), 'SELL', equity_amount=None, quantity=8, limit_price=7.25,
            market_order=True, algo_name='manual', client_intent_id='the-exit')
        assert _sent(stack)[0] == ('SELL', 5.0, 'MKT', None)
        assert _sent(stack)[1:] == ([('SELL', 3.0, 'MKT', None)] if opening_sent else [])
        assert list(getattr(reply, 'notes', None) or []) == notes
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_a_judgement_that_answers_is_not_counted_and_says_nothing(tmp_path, caplog):
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        stack.trader._positions_synced_ib = stack.trader.client.ib
        caplog.set_level(logging.INFO)
        reply = await stack.api.place_order_simple(
            staged_broker.audit(), 'SELL', equity_amount=None, quantity=1500, limit_price=7.25,
            market_order=True, algo_name='manual', client_intent_id='the-exit')
        assert reply.is_success(), reply.error
        assert _said(caplog) == [] and 'failed_self_checks' not in _status(stack)
        assert 'failed_self_checks' not in _pulse(stack, caplog)
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 2. The two owner contracts at the two gate sites: the opening is counted and sent as without them
# ---------------------------------------------------------------------------

LONG = 'L' * 260                    # too long for the broker reference: cut when it is reserved
OWNER_RULES = {
    'checked_broker_reference': 'ends with the id of its request',
    'checked_stamped_owner': 'never empty',
}


async def _opening(stack, path, label, intent):
    """BUY 3 OTHER at a limit through ``path``; returns the reply and the buckets the
    risk gate was asked to count it in."""
    buckets = []
    evaluate = stack.trader.risk_gate.evaluate

    def recording(signal, *args, **kwargs):
        buckets.append(signal.source_name)
        return evaluate(signal, *args, **kwargs)

    stack.trader.risk_gate.evaluate = recording
    try:
        if path == 'expressive':
            reply = await stack.api.place_expressive_order(
                staged_broker.other(), 'BUY', 3, {'order_type': 'LIMIT', 'limit_price': 20.0},
                algo_name=label, client_intent_id=intent)
        else:
            reply = await stack.api.place_order_simple(
                staged_broker.other(), 'BUY', equity_amount=None, quantity=3, limit_price=20.0,
                market_order=False, algo_name=label, client_intent_id=intent)
    finally:
        stack.trader.risk_gate.evaluate = evaluate
    return reply, buckets


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('label', ['opener', LONG], ids=['a short label', 'an over-long label'])
@pytest.mark.parametrize('broken', sorted(OWNER_RULES))
async def test_a_failing_owner_contract_is_counted_and_the_opening_is_counted_and_sent_as_without_it(
        tmp_path, monkeypatch, caplog, path, label, broken):
    answering = staged_stack(tmp_path / 'answering', held=0, other_held=0, gate=True)
    failing = staged_stack(tmp_path / 'failing', held=0, other_held=0, gate=True)
    try:
        reply, buckets = await _opening(answering, path, label, 'client-0')
        assert reply.is_success(), reply.error
        owner = stamped_owner(label, 'client-0')
        assert buckets == [owner] and owner == ('opener' if label == 'opener' else 'L' * 242)

        caplog.set_level(logging.INFO)
        caplog.clear()
        assert differential._break(monkeypatch, broken)
        again, counted_in = await _opening(failing, path, label, 'client-0')

        assert again.is_success(), again.error
        assert counted_in == buckets                               # the bucket the plain rule names
        assert [(sent.action, sent.quantity, sent.order_type, sent.limit_price, sent.order_ref)
                for sent in failing.broker.sent] == [
            (sent.action, sent.quantity, sent.order_type, sent.limit_price, sent.order_ref)
            for sent in answering.broker.sent] == [('BUY', 3.0, 'LMT', 20.0, broker_reference(label, 'client-0'))]
        assert [row.strategy_name for row in _rows(failing)] == [owner]     # ... and the row is stamped with it
        _counted_once(failing, caplog, f'trader.trading.order_reference.{broken}', OWNER_RULES[broken],
                      COUNTED_UNDER, 'client-0')
        assert 'failed_self_checks' not in _status(answering)
    finally:
        answering.close()
        failing.close()


# ---------------------------------------------------------------------------
# 3. The gate sites are asked for openings only: no exit asks for the owner it is counted under
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('cell', differential.CELLS, ids=[f'{name} / {path}' for name, path in differential.CELLS])
async def test_no_exit_asks_for_the_owner_an_opening_is_counted_under(tmp_path, monkeypatch, cell):
    """Every exit of the differential, with ``Trader.stamped_owner`` - the one place the
    two owner contracts are asked - recording its calls: none for an order that only
    reduces, and exactly one for the OPENING part of an order through zero that is
    sent (its closing part is placed first, and does not ask)."""
    asked = []
    answer = Trader.stamped_owner

    def recording(self, label):
        asked.append(label)
        return answer(self, label)

    monkeypatch.setattr(Trader, 'stamped_owner', recording)
    recorded = await differential.frame(tmp_path, *cell)
    openings = [line for line in recorded['sent'] if line.endswith('[open]')]
    assert asked == ['manual'] * len(openings)
    assert len(openings) == (1 if cell[0] == 'the reducing part of an order through zero' else 0)


def _calls_of(tree, name):
    return [node for node in ast.walk(tree) if isinstance(node, ast.Call)
            and ((isinstance(node.func, ast.Name) and node.func.id == name)
                 or (isinstance(node.func, ast.Attribute) and node.func.attr == name))]


def test_the_owner_contracts_are_asked_in_one_place_and_the_reservation_keeps_the_plain_rule():
    """Read from the source: under ``trader/`` the contracted owner rule is asked by
    ``Trader.stamped_owner`` and nothing else, and ``reserve_broker_order`` - which
    every order passes, an exit included - builds its reference with the plain
    ``broker_reference``."""
    asked = {}
    for path in sorted((ROOT / 'trader').rglob('*.py')):
        if path.name == 'order_reference.py':
            continue
        tree = ast.parse(path.read_text())
        for function in ast.walk(tree):
            if not isinstance(function, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for name in ('checked_stamped_owner', 'checked_broker_reference'):
                if _calls_of(function, name):
                    asked.setdefault(name, []).append(f'{path.relative_to(ROOT)}:{function.name}')
    assert asked == {'checked_stamped_owner': ['trader/trading/trading_runtime.py:stamped_owner']}
    # ... and inside the module only the contracted owner asks the contracted reference.
    module = ast.parse((ROOT / 'trader/trading/order_reference.py').read_text())
    callers = [function.name for function in module.body if isinstance(function, ast.FunctionDef)
               and _calls_of(function, 'checked_broker_reference')]
    assert callers == ['checked_stamped_owner']
    plain = {function.name: [ast.unparse(decorator) for decorator in function.decorator_list]
             for function in module.body if isinstance(function, ast.FunctionDef)
             and function.name in ('broker_reference', 'stamped_owner', 'order_owner', 'split_order_reference')}
    assert plain == {'broker_reference': [], 'stamped_owner': [], 'order_owner': [], 'split_order_reference': []}


# ---------------------------------------------------------------------------
# 4. The helper, and what `mmr status` prints
# ---------------------------------------------------------------------------

@deal.ensure(lambda _: _.result > 0, message='the answer is above zero')
@deal.safe
def _positive(value: float) -> float:
    return value


def _bare_trader():
    return object.__new__(Trader)


def test_asked_guarded_answers_what_the_checked_form_answers_and_asks_nothing_else(caplog):
    trader = _bare_trader()
    caplog.set_level(logging.INFO)
    assert trader._asked_guarded('a test', lambda: _positive(2.0), lambda: pytest.fail('asked')) == 2.0
    assert caplog.records == [] and trading_runtime._failed_self_checks_stated(trader) is None


def test_asked_guarded_counts_a_failed_contract_and_answers_what_the_unchecked_form_answers(caplog):
    trader = _bare_trader()
    caplog.set_level(logging.INFO)
    assert trader._asked_guarded('a test', lambda: _positive(-1.0), lambda: -1.0) == -1.0
    assert trader._asked_guarded('a test', lambda: _positive(-2.0), lambda: -2.0) == -2.0
    said = _said(caplog)
    assert len(said) == 2 and all(NOT_STOPPED in line and 'the answer is above zero' in line for line in said)
    block = trading_runtime._failed_self_checks_stated(trader)
    assert block['count'] == 2 and [entry['went_on'] for entry in block['checks']] == [True]


def test_asked_guarded_catches_what_is_no_contract_says_it_and_counts_nothing(caplog):
    trader = _bare_trader()
    caplog.set_level(logging.INFO)

    def raises():
        raise RuntimeError('the check itself is broken')

    assert trader._asked_guarded('a test', raises, lambda: 'as before') == 'as before'
    errors = [record.getMessage() for record in caplog.records if record.levelno == logging.ERROR]
    assert len(errors) == 1 and 'a guarded self-check could not be asked' in errors[0]
    assert 'RuntimeError: the check itself is broken' in errors[0] and 'the order goes on without it' in errors[0]
    assert trading_runtime._failed_self_checks_stated(trader) is None


def test_asked_guarded_hands_on_what_the_unchecked_form_raises():
    """What the order had before the contract is the caller's, as it was."""
    def refuses():
        raise ValueError('as it always did')

    with pytest.raises(ValueError, match='as it always did'):
        _bare_trader()._asked_guarded('a test', lambda: _positive(-1.0), refuses)


def test_a_check_that_stops_its_order_is_said_and_shown_as_it_was(caplog):
    """The report of every other failed self-check is unchanged: no ``went_on`` key,
    the sentence that the placement is answered as a failure."""
    trader = _bare_trader()
    caplog.set_level(logging.INFO)
    try:
        _positive(-1.0)
    except deal.ContractError as ex:
        trader._note_failed_self_check(ex, 'a test')
    said, = _said(caplog)
    assert NOT_STOPPED not in said and 'the placement is answered exactly as it was' in said
    block = trading_runtime._failed_self_checks_stated(trader)
    assert 'went_on' not in block['checks'][0]
    line, = mmr_cli.failed_self_check_lines(block)
    assert 'The order that met one was answered as a failure, an exit included' in line
    assert 'guarded:' not in line and 'stopped no order' not in line


def test_mmr_status_says_which_failures_stopped_an_order_and_which_did_not():
    stopped = {'check': 'm.split', 'rule': 'r', 'kind': 'k', 'count': 2, 'last_at': 't', 'last_where': 'w',
               'last_intent': ''}
    guarded = dict(stopped, check='m.owner', count=1, went_on=True)
    both, = mmr_cli.failed_self_check_lines({'count': 3, 'checks': [guarded, stopped]})
    assert 'm.owner - r (x1, last t, w; guarded: the order went on)' in both
    assert 'm.split - r (x2, last t, w)' in both
    assert 'One marked "guarded" stopped no order' in both
    assert 'Of the others: the order that met one was answered as a failure, an exit included' in both
    only, = mmr_cli.failed_self_check_lines({'count': 1, 'checks': [guarded]})
    assert 'It stopped no order: the check is guarded' in only and 'answered as a failure' not in only
    # a service that sends anything but True for the mark has not said that the order went on
    unsaid, = mmr_cli.failed_self_check_lines({'count': 1, 'checks': [dict(guarded, went_on='yes')]})
    assert 'guarded' not in unsaid and 'answered as a failure' in unsaid
