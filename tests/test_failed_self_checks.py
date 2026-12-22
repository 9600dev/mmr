"""A failed self-check on the placement path is logged by name, counted and shown
(fix unit C98: the go-ahead part of owner decision 94, BUG-250).

The small decisions an order passes through carry runtime contracts ("self-checks").
One that fails while an order is being placed refuses the placement - an exit as well
as an opening - and until this unit nothing said so: the caller got the contract's
sentence inside a refusal, the trader log an ordinary placement error, and nobody could
tell how often it happened. Whether an exit should go out all the same is the owner's
(decision 94) and is NOT changed here: every test below that sends an order also states
what the order's reply and the broker looked like before the unit, and they are the same.

What is new, and pinned here:

  * one ERROR ``SELF-CHECK FAILED`` naming the contracted function and the clause;
  * `` failed_self_checks=N`` on the trader pulse (absent while there is none);
  * a ``failed_self_checks`` block in ``Trader.status()``, which `mmr status` prints.

The real stack runs: the RPC handler, the Trader, the executioner, the durable intent
journal; the broker is a recording fake. A contract is made to fail the way a bad edit
would make it fail: the BODY behind the production name is swapped, the contract stays.
"""

from __future__ import annotations

import json
import logging
from unittest.mock import Mock

import deal
import pytest

import staged_broker
from staged_broker import staged_stack
from trader import mmr_cli
from trader.common.exceptions import TraderException
from trader.trading import order_split, order_structure, reduction_capacity
from trader.trading import trading_runtime

SAID = 'SELF-CHECK FAILED'

# name -> (the contracted function, a wrong body, the check as it is named, a piece of the clause)
BROKEN = {
    'split': (order_split.split_order,
              lambda action, held, quantity: order_split.SplitPlan(quantity + 1.0, 0.0),
              'trader.trading.order_split.split_order', 'the split lost or invented shares'),
    'structure': (order_structure.structural_rejection,
                  lambda action, quantity, order_type, limit_price, stop_price, trailing_percent=None: '',
                  'trader.trading.order_structure.structural_rejection',
                  'a rejection reason must never be the empty string'),
    'capacity': (reduction_capacity.reserved_capacity, lambda orders: 0.0,
                 'trader.trading.reduction_capacity.reserved_capacity',
                 'must reserve exactly the sum of its orders'),
}

# The three order paths, and on each the contracts an exit of 100 AUDIT passes through.
# (A standalone order is not split: order_split is not on that path.)
CASES = [(path, broken) for path in ('expressive', 'direct', 'standalone') for broken in BROKEN
         if (path, broken) != ('standalone', 'split')]


def _break(monkeypatch, name):
    function, wrong, _check, _rule = BROKEN[name]
    monkeypatch.setattr(getattr(function, '__deal_contract'), 'func', wrong)


async def _exit(stack, path, *, quantity=100, intent='the-exit'):
    contract = staged_broker.audit()
    if path == 'expressive':
        return await stack.api.place_expressive_order(
            contract, 'SELL', quantity, {'order_type': 'MARKET'}, algo_name='manual', client_intent_id=intent)
    if path == 'direct':
        return await stack.api.place_order_simple(
            contract, 'SELL', equity_amount=None, quantity=quantity, limit_price=None, market_order=True,
            algo_name='manual', client_intent_id=intent)
    return await stack.api.place_standalone_order(
        contract, 'SELL', quantity, 'STP', aux_price=8.25, order_ref='manual')


async def _beside_a_working_stop(stack):
    """Another owner's stop on the whole holding: an exit placed beside it asks the
    reduction arithmetic (reduction_capacity) how much is spoken for."""
    stop = await stack.api.place_standalone_order(
        staged_broker.audit(), 'SELL', 1500, 'STP', aux_price=8.0, order_ref='other')
    assert stop.is_success(), stop.error


def _said(caplog) -> list:
    return [record.getMessage() for record in caplog.records
            if record.levelno == logging.ERROR and SAID in record.getMessage()]


def _connected(stack) -> None:
    """What ``connect()`` leaves on a Trader and the staged stack (built without it) does
    not: the upstream flags and the store handle the pulse and ``status()`` read. The live
    probe the pulse starts is not part of this (it needs a gateway)."""
    trader = stack.trader
    trader._ib_upstream_connected, trader._ib_upstream_error = True, None
    trader.data = getattr(trader, 'data', None)
    trader._probe_link = lambda: None


def _pulse(stack, caplog) -> str:
    _connected(stack)
    before = len(caplog.records)
    stack.trader._log_pulse()
    lines = [record.getMessage() for record in caplog.records[before:]
             if record.getMessage().startswith('pulse ib_connected=')]
    assert len(lines) == 1, [record.getMessage() for record in caplog.records[before:]]
    return lines[0]


def _status(stack) -> dict:
    _connected(stack)
    return stack.trader.status()


def _sent(stack) -> list:
    return [(sent.action, sent.quantity, sent.order_type) for sent in stack.broker.sent]


# ---------------------------------------------------------------------------
# The pins: each of the three order paths, each contract an exit meets on it
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path, broken', CASES, ids=[f'{path}-{broken}' for path, broken in CASES])
async def test_a_failed_self_check_is_said_once_counted_and_shown(tmp_path, monkeypatch, caplog, path, broken):
    _function, _wrong, check, rule = BROKEN[broken]
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        if broken == 'capacity':
            await _beside_a_working_stop(stack)
        at_the_broker = _sent(stack)
        caplog.set_level(logging.INFO)
        assert 'failed_self_checks' not in _pulse(stack, caplog)
        assert 'failed_self_checks' not in _status(stack)

        _break(monkeypatch, broken)
        reply = await _exit(stack, path)

        # The order is treated exactly as before the unit: a failure that says nothing
        # was sent, nothing new at the broker, nothing cancelled.
        assert not reply.is_success() and reply.not_submitted is True
        assert _sent(stack) == at_the_broker and stack.broker.cancels == []

        # One ERROR, naming the contracted function and the clause that failed.
        said = _said(caplog)
        assert len(said) == 1, said
        assert check in said[0] and rule in said[0] and 'PostContractError' in said[0]
        # The pulse count rises by one.
        assert _pulse(stack, caplog).endswith(' failed_self_checks=1')
        # ... and status() shows which check, within the second its cache lasts.
        block = _status(stack)['failed_self_checks']
        assert block['count'] == 1 and len(block['checks']) == 1
        entry = block['checks'][0]
        assert (entry['check'], entry['count'], entry['kind']) == (check, 1, "the function's own result")
        assert rule in entry['rule'] and entry['last_at']
        json.dumps(block)                                   # plain values: it crosses RPC as it is
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path, broken', CASES, ids=[f'{path}-{broken}' for path, broken in CASES])
async def test_the_reply_is_the_one_the_placement_gave_before_the_report_existed(
        tmp_path, monkeypatch, path, broken):
    """A control (it passes without the unit): the words of each reply, as measured on
    the tree before it. A report that rewrote, wrapped or re-filed a reply fails here."""
    rule = BROKEN[broken][3]
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        if broken == 'capacity':
            await _beside_a_working_stop(stack)
        _break(monkeypatch, broken)
        reply = await _exit(stack, path)
        error = reply.error
        if path == 'standalone' and broken == 'structure':
            # Integration, batch 24 (fix unit C29, BUG-223: "the handler at the end ... always
            # words the failure as `<error type>: <text>`"; "the exception stays in its field
            # where it was"). Measured before C29 this reply had NO words - `error is None`,
            # which `protect` printed as "Failed to place protective order: None"; since C29
            # they are the exception's own type and text. Everything else is as measured: the
            # exception is in its field, and (the test above) nothing was sent.
            assert isinstance(reply.exception, deal.PostContractError)
            assert error == f'PostContractError: {reply.exception}' and rule in error
        elif broken == 'capacity' and path != 'direct':
            assert error.startswith('place_order()\n') and "<class 'deal.PostContractError'>: " in error
        elif broken == 'capacity':
            assert error.startswith('REJECTED: intent the-exit: place_order()\n') and rule in error
        else:
            assert error.startswith(f'REJECTED: intent the-exit: {rule}')
        if path != 'standalone':
            assert stack.journal('the-exit')['status'] == 'REJECTED'
            assert stack.journal('the-exit')['orders'] == []
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# With `require_proposal_approval` on: the split is asked BEFORE the order request
# ---------------------------------------------------------------------------
#
# The operator's own trader.yaml has the requirement on (the template has it off, and
# every test above runs with it off). With it on, the RPC handler asks the split resolver
# (Trader.split_for_order) itself, before the trader is asked for anything: on the direct
# path it catches what the resolver raises and answers the front-door refusal; on the
# approve path with no verified proposal the failed contract leaves the handler as it is.
# Neither reaches the place where the order request ends, so the failure is said where the
# resolver raises.

GATED = ('direct', 'expressive')


async def _gated_exit_beside_a_stop(tmp_path, monkeypatch):
    """Held 1,500 AUDIT, another owner's stop of 700 working, proposals required, the
    split contract made wrong: the stack, and what the broker had seen before the exit."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    stop = await stack.api.place_standalone_order(
        staged_broker.audit(), 'SELL', 700, 'STP', aux_price=8.25, order_ref='elsewhere')
    assert stop.is_success(), stop.error
    stack.trader.require_proposal_approval = True
    _break(monkeypatch, 'split')
    return stack, _sent(stack)


async def _answer(stack, path, *, quantity=800):
    """The reply of the exit, or the exception the handler let out."""
    try:
        return await _exit(stack, path, quantity=quantity)
    except Exception as raised:     # noqa: BLE001 - what the caller of the RPC handler gets
        return raised


@pytest.mark.asyncio
@pytest.mark.parametrize('path', GATED)
async def test_a_failed_split_is_said_where_the_handler_asks_it_with_proposals_required(
        tmp_path, monkeypatch, caplog, path):
    _function, _wrong, check, rule = BROKEN['split']
    stack, _at_the_broker = await _gated_exit_beside_a_stop(tmp_path, monkeypatch)
    try:
        caplog.set_level(logging.INFO)
        assert 'failed_self_checks' not in _status(stack)

        await _answer(stack, path)

        said = _said(caplog)
        assert len(said) == 1, said
        assert check in said[0] and rule in said[0] and 'PostContractError' in said[0]
        assert _pulse(stack, caplog).endswith(' failed_self_checks=1')
        block = _status(stack)['failed_self_checks']
        assert block['count'] == 1 and len(block['checks']) == 1
        entry = block['checks'][0]
        assert (entry['check'], entry['count'], entry['kind']) == (check, 1, "the function's own result")
        assert rule in entry['rule'] and entry['last_where'] == 'the split resolver'
        json.dumps(block)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', GATED)
async def test_with_proposals_required_the_exit_is_answered_as_it_was_before_the_report(
        tmp_path, monkeypatch, path):
    """A control (it passes without the report): the direct path answers the front-door
    refusal as a failure that sent nothing, the approve path lets the failed contract out
    of the handler; nothing is sent, nothing cancelled, the stop beside it stays working
    and no intent is claimed. A report that swallowed the failure - and so handed the
    handler a plan to place by - or re-raised something else fails here."""
    rule = BROKEN['split'][3]
    stack, at_the_broker = await _gated_exit_beside_a_stop(tmp_path, monkeypatch)
    try:
        answer = await _answer(stack, path)
        if path == 'direct':
            assert not isinstance(answer, BaseException), answer
            assert not answer.is_success() and answer.not_submitted is True
            assert answer.error.startswith('Direct order rejected: require_proposal_approval is true. ')
            assert rule not in answer.error
        else:
            assert type(answer) is deal.PostContractError and rule in str(answer)
            assert answer.origin is order_split.split_order
        assert _sent(stack) == at_the_broker and stack.broker.cancels == []
        assert [(sent.order_type, sent.quantity) for sent in stack.broker.working(staged_broker.audit())] == [
            ('STP', 700.0)]
        assert stack.journal('the-exit') is None
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_resolver_says_a_failed_split_once_wherever_it_is_met_again(tmp_path, monkeypatch, caplog):
    """With the requirement off the order request meets the same exception the resolver
    has already said: it is one failure, and it still names the intent it refused."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        _break(monkeypatch, 'split')
        caplog.set_level(logging.INFO)
        for number, path in enumerate(GATED):
            reply = await _exit(stack, path, intent=f'exit-{number}')
            assert reply.error.startswith(f'REJECTED: intent exit-{number}: the split lost or invented shares')
        assert len(_said(caplog)) == 2
        block = _status(stack)['failed_self_checks']
        assert block['count'] == 2 and block['checks'][0]['last_intent'] == 'exit-1'
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_resolver_reports_only_a_failed_contract_and_hands_every_answer_on(tmp_path, monkeypatch, caplog):
    """The resolver's own answers are what they were: a plan when the split answers, the
    fail-closed plans when the action or the quantity is no order (no report), an
    exception that is no failed contract exactly as it was raised (no report), and the
    failed contract itself - the same exception, after it has been said."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        caplog.set_level(logging.INFO)
        split = stack.trader.split_for_order
        assert split(staged_broker.audit(), 'SELL', 800) == order_split.SplitPlan(800.0, 0.0)
        assert split(staged_broker.audit(), 'SELL', 2000) == order_split.SplitPlan(1500.0, 500.0)
        assert split(staged_broker.audit(), 'HOLD', 5) == order_split.SplitPlan(0.0, 5.0)
        assert split(staged_broker.audit(), 'SELL', 0) == order_split.SplitPlan(0.0, 0.0)

        class NotAContract(RuntimeError):
            pass

        def _raises(conid):
            raise NotAContract('the position read raised')

        with monkeypatch.context() as patch:
            patch.setattr(stack.trader, '_signed_position', _raises)
            with pytest.raises(NotAContract):
                split(staged_broker.audit(), 'SELL', 800)
        assert _said(caplog) == [] and 'failed_self_checks' not in _status(stack)

        with monkeypatch.context() as patch:
            _break(patch, 'split')
            with pytest.raises(deal.PostContractError) as raised:
                split(staged_broker.audit(), 'SELL', 800)
        assert raised.value.origin is order_split.split_order
        assert trading_runtime.failed_self_check(raised.value) is raised.value     # itself, not a wrapper
        assert raised.value.__cause__ is None and raised.value.__context__ is None
        assert len(_said(caplog)) == 1 and _status(stack)['failed_self_checks']['count'] == 1
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# What is counted, and what is not
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_failure_caught_in_two_places_is_one_failure(tmp_path, monkeypatch, caplog):
    """On the direct path the chokepoint catches the failed contract, wraps it in the
    placement exception and hands it back as a throwing stream - which the order request
    then meets a second time. It is one failure: said once, counted once."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        await _beside_a_working_stop(stack)
        _break(monkeypatch, 'capacity')
        caplog.set_level(logging.INFO)
        await _exit(stack, 'direct')
        assert len(_said(caplog)) == 1
        assert 'the placement chokepoint' in _said(caplog)[0]
        assert _status(stack)['failed_self_checks']['count'] == 1
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_same_check_twice_is_one_entry_of_two_and_another_check_is_another_entry(
        tmp_path, monkeypatch, caplog):
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        caplog.set_level(logging.INFO)
        with monkeypatch.context() as patch:
            _break(patch, 'split')
            await _exit(stack, 'expressive', intent='first')
            await _exit(stack, 'direct', intent='second')
        with monkeypatch.context() as patch:
            _break(patch, 'structure')
            await _exit(stack, 'expressive', intent='third')
        block = _status(stack)['failed_self_checks']
        assert block['count'] == 3
        assert [(entry['check'].rsplit('.', 1)[1], entry['count'], entry['last_intent'])
                for entry in sorted(block['checks'], key=lambda entry: entry['check'])] == [
            ('split_order', 2, 'second'), ('structural_rejection', 1, 'third')]
        assert len(_said(caplog)) == 3
        assert _pulse(stack, caplog).endswith(' failed_self_checks=3')
        # The real bodies are back: the same exit goes out, and nothing more is counted.
        sent = await _exit(stack, 'expressive', intent='fourth')
        assert sent.is_success(), sent.error
        assert _status(stack)['failed_self_checks']['count'] == 3
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'direct', 'standalone'])
async def test_an_ordinary_refusal_is_not_a_failed_self_check(tmp_path, caplog, path):
    """A refusal the code MEANT to give - here a quantity that is not an order - is not
    reported: the report is for a contract that failed, not for every failed placement."""
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        caplog.set_level(logging.INFO)
        reply = await _exit(stack, path, quantity=0)
        assert not reply.is_success()
        assert _said(caplog) == []
        assert 'failed_self_checks' not in _status(stack)
        assert 'failed_self_checks' not in _pulse(stack, caplog)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_exits_that_meet_no_failed_check_go_out_and_nothing_is_said(tmp_path, caplog):
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        caplog.set_level(logging.INFO)
        for number, path in enumerate(('expressive', 'direct', 'standalone')):
            reply = await _exit(stack, path, intent=f'exit-{number}')
            assert reply.is_success(), reply.error
        assert _said(caplog) == []
        assert 'failed_self_checks' not in _status(stack)
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# Finding the failed contract, and a report that cannot fail
# ---------------------------------------------------------------------------

@deal.pre(lambda value: value > 0, message='the value is positive')
@deal.ensure(lambda _: _.result > _.value, message='the result is larger than the value')
def _checked(value: float) -> float:
    return value - 1.0


def _violation(argument: float) -> deal.ContractError:
    with pytest.raises(deal.ContractError) as raised:
        _checked(argument)
    return raised.value


def _raised_from(cause: BaseException) -> BaseException:
    try:
        raise RuntimeError('wrapped') from cause
    except RuntimeError as wrapped:
        return wrapped


def _raised_while_handling(first: BaseException) -> BaseException:
    try:
        try:
            raise first
        except deal.ContractError:
            raise ValueError('raised while handling it')
    except ValueError as second:
        return second


def test_the_failed_contract_is_found_behind_what_the_placement_hands_on():
    violation = _violation(1.0)
    wrapped = TraderException('place_order()', True, True, None, None, violation, [])
    assert trading_runtime.failed_self_check(violation) is violation
    assert trading_runtime.failed_self_check(wrapped) is violation
    assert trading_runtime.failed_self_check(_raised_from(wrapped)) is violation
    assert trading_runtime.failed_self_check(_raised_while_handling(violation)) is violation
    for nothing in (None, 'PostContractError: in words only', 7, RuntimeError('UNKNOWN: no receipt'),
                    ValueError('Risk gate: refused'), _raised_from(ValueError('ordinary'))):
        assert trading_runtime.failed_self_check(nothing) is None
    endless = RuntimeError('a chain that never ends')
    endless.__cause__ = endless
    assert trading_runtime.failed_self_check(endless) is None


@pytest.mark.asyncio
async def test_a_precondition_is_named_as_what_the_function_was_given(tmp_path, caplog):
    stack = staged_stack(tmp_path, held=1500)
    try:
        caplog.set_level(logging.INFO)
        stack.trader._note_failed_self_check(_violation(-1.0), 'a test')
        entry = _status(stack)['failed_self_checks']['checks'][0]
        assert entry['kind'] == 'what the function was given' and entry['rule'] == 'the value is positive'
        assert entry['check'].endswith('._checked') and entry['last_where'] == 'a test'
        assert 'PreContractError' in _said(caplog)[0]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_the_report_never_raises_and_says_nothing_for_what_is_no_failed_contract(tmp_path, caplog):
    stack = staged_stack(tmp_path, held=1500)
    try:
        caplog.set_level(logging.INFO)
        for nothing in (None, 'text', object(), RuntimeError('DEFERRED: not placed'), ValueError('refused')):
            assert stack.trader._note_failed_self_check(nothing, 'a test') is None
        assert _said(caplog) == [] and 'failed_self_checks' not in _status(stack)

        class Nameless(deal.PostContractError):
            """A failed contract that names neither its function nor its clause."""
            origin = None
            message = None

            def __str__(self):
                raise RuntimeError('cannot even be printed')

        assert stack.trader._note_failed_self_check(Nameless(), 'a test') is None
        entry = _status(stack)['failed_self_checks']['checks'][0]
        assert entry['check'] == 'a contract that names no function' and entry['count'] == 1
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# `mmr status`
# ---------------------------------------------------------------------------

BLOCK = {'count': 3, 'checks': [
    {'check': 'trader.trading.order_split.split_order', 'rule': 'the split lost or invented shares',
     'kind': "the function's own result", 'count': 2, 'last_at': '2026-12-15T10:00:00',
     'last_where': 'expressive', 'last_intent': 'close-7'},
    {'check': 'trader.trading.reduction_capacity.reserved_capacity', 'rule': 'reserved less than one order',
     'kind': "the function's own result", 'count': 1, 'last_at': '2026-12-15T09:00:00',
     'last_where': 'the placement chokepoint', 'last_intent': ''}]}


def _mmr_status(monkeypatch, capsys, service_status, argv=('status',)) -> str:
    monkeypatch.delenv('MMR_ROLE', raising=False)
    monkeypatch.setattr(mmr_cli, '_json_mode', mmr_cli._json_mode)      # dispatch leaves --json behind
    mmr = Mock()
    mmr.status.return_value = {'connected': True, 'account': 'DUM000001', 'positions': 0}
    mmr.link_status.return_value = service_status
    capsys.readouterr()
    assert mmr_cli.dispatch(mmr, mmr_cli.build_parser().parse_args(list(argv))) is True
    return ' '.join(capsys.readouterr().out.split())


def test_mmr_status_prints_which_self_checks_failed_and_how_often(monkeypatch, capsys):
    printed = _mmr_status(monkeypatch, capsys, {'ib_connected': True, 'failed_self_checks': BLOCK})
    assert 'Self-checks: 3 self-check failure(s) on the order path' in printed
    assert 'trader.trading.order_split.split_order - the split lost or invented shares (x2' in printed
    assert 'intent close-7' in printed and 'trader.trading.reduction_capacity.reserved_capacity' in printed


def test_mmr_status_json_carries_the_block_as_the_service_sent_it(monkeypatch, capsys):
    document = json.loads(_mmr_status(monkeypatch, capsys, {'failed_self_checks': BLOCK}, ('--json', 'status')))
    data = document.get('data') if isinstance(document.get('data'), dict) else document
    assert data['failed_self_checks'] == BLOCK


@pytest.mark.parametrize('service_status', [
    {'ib_connected': True}, {'failed_self_checks': None}, {'failed_self_checks': {'count': 0, 'checks': []}},
    {'failed_self_checks': 'three'}, None, 'not a status'])
def test_mmr_status_says_nothing_when_the_service_states_none(monkeypatch, capsys, service_status):
    printed = _mmr_status(monkeypatch, capsys, service_status)
    assert 'Self-checks' not in printed and 'self-check' not in printed
    assert mmr_cli.failed_self_checks_in(service_status) == {}
    assert mmr_cli.failed_self_check_lines(None) == []


@pytest.mark.asyncio
async def test_what_the_trader_states_is_what_mmr_status_prints(tmp_path, monkeypatch, capsys):
    stack = staged_stack(tmp_path, held=1500, other_held=50, gate=True)
    try:
        _break(monkeypatch, 'split')
        await _exit(stack, 'expressive')
        printed = _mmr_status(monkeypatch, capsys, _status(stack))
        assert 'Self-checks: 1 self-check failure(s)' in printed
        assert 'trader.trading.order_split.split_order' in printed and 'intent the-exit' in printed
    finally:
        stack.close()
