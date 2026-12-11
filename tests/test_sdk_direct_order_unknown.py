"""A direct order whose placement RPC does not answer is UNKNOWN. (G112, X08-D10)

``MMR.buy`` / ``MMR.sell`` send ``place_order_simple`` and wait. When that call
raises - the client's RPC timeout, a dropped socket - the request may already be
with the server, and the server places what it received whether or not the client
is still listening (measured: 1.5 s after the client was killed). So the SDK does
not say "failed": it answers

    UNKNOWN: direct order intent direct:<id>: <what happened>; reconcile before retrying

and hands the intent id back, which is the only handle a caller has to find the
order again. That verdict was asserted nowhere: replaced by "order was not placed"
it passed every test - and "not placed" is the sentence that makes a caller send
the order a second time.

The SDK here is the real ``trader.sdk.MMR``; the fake is the RPC client under it.
"""
from __future__ import annotations

import json

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from ib_async import Contract

from agent_surface_harness import (RecordingRpc, no_role_from_the_shell, nothing_leaves_the_process,  # noqa: F401
                                   run_mmr, sdk_over)
from trader.common.reactivex import SuccessFail


def _sdk(place):
    rpc = RecordingRpc(place_order_simple=place)
    sdk = sdk_over(rpc)
    sdk._resolve_contract = lambda symbol, sec_type='STK', exchange='', currency='': Contract(
        conId=4036812, symbol=str(symbol), secType=sec_type, exchange=exchange or 'SMART',
        primaryExchange='ASX', currency=currency or 'AUD')
    return sdk, rpc


def _never_answers(error):
    def place(**order):
        raise error
    return place


def _says_nothing_was_sent(text: str) -> bool:
    lowered = text.lower()
    return any(phrase in lowered for phrase in ('not placed', 'not sent', 'nothing was sent', 'safe to retry',
                                                'was not submitted', 'never sent'))


TRANSPORT_FAILURES = [
    TimeoutError('RPC place_order_simple timed out after 30s'),
    ConnectionError('trader_service closed the connection'),
    RuntimeError('reply could not be decoded'),
    OSError(54, 'Connection reset by peer'),
]


@pytest.mark.parametrize('error', TRANSPORT_FAILURES, ids=lambda error: type(error).__name__)
@pytest.mark.parametrize('side,action', [('buy', 'BUY'), ('sell', 'SELL')])
def test_an_order_whose_rpc_raises_is_unknown_and_names_its_intent(side, action, error):
    sdk, rpc = _sdk(_never_answers(error))
    result = getattr(sdk, side)('BHP', quantity=300, limit_price=41.5, exchange='ASX', currency='AUD')
    (sent,) = rpc.made('place_order_simple')                       # one attempt: the SDK does not retry by itself
    intent = sent.kwargs['client_intent_id']
    assert sent.kwargs['action'] == action and intent.startswith('direct:') and len(intent) > len('direct:') + 16

    assert not result.is_success()
    assert result.error.startswith('UNKNOWN')
    assert intent in result.error and str(error) in result.error
    assert 'reconcile before retrying' in result.error
    assert not _says_nothing_was_sent(result.error)
    assert result.client_intent_id == intent                       # the handle to find the order by
    assert result.exception is error
    assert result.not_submitted is False                           # "provably sent nothing" is exactly what it is not


@settings(max_examples=120, deadline=None)
@given(side=st.sampled_from(['buy', 'sell']),
       size=st.one_of(st.fixed_dictionaries({'quantity': st.floats(min_value=0.01, max_value=1e6)}),
                      st.fixed_dictionaries({'amount': st.floats(min_value=1.0, max_value=1e7)})),
       price=st.one_of(st.just({'market': True}),
                       st.fixed_dictionaries({'limit_price': st.floats(min_value=0.01, max_value=1e5)})),
       failure=st.sampled_from([TimeoutError, ConnectionError, RuntimeError, ValueError, KeyError, OSError]),
       message=st.text(max_size=60))
def test_whatever_the_order_and_whatever_was_raised_the_verdict_is_unknown(side, size, price, failure, message):
    """For every direct order and every exception the transport can raise, with any
    text in it - including text that itself says the order was refused: UNKNOWN, the
    intent that was sent, one attempt, and never the 'provably not sent' flag."""
    sdk, rpc = _sdk(_never_answers(failure(message)))
    result = getattr(sdk, side)('BHP', **size, **price)
    (sent,) = rpc.made('place_order_simple')
    assert not result.is_success() and result.error.startswith('UNKNOWN: direct order intent ')
    assert sent.kwargs['client_intent_id'] in result.error and result.error.endswith('reconcile before retrying')
    assert result.client_intent_id == sent.kwargs['client_intent_id']
    assert result.not_submitted is False and isinstance(result.exception, failure)


def test_an_answer_from_the_server_is_passed_on_as_it_is():
    """The contrast: when the server DID answer, its verdict stands - a refusal is not
    turned into an UNKNOWN, and the intent id still comes back."""
    sdk, _ = _sdk(lambda **order: SuccessFail.never_sent(error='refused: position concentration'))
    refused = sdk.buy('BHP', quantity=300, market=True)
    assert refused.error == 'refused: position concentration' and refused.not_submitted is True
    assert refused.client_intent_id.startswith('direct:')
    sdk, _ = _sdk(lambda **order: SuccessFail.success())
    assert sdk.sell('BHP', quantity=300, market=True).is_success()


@pytest.mark.parametrize('request_', [dict(quantity=300), dict(market=True), dict(limit_price=41.5), {}],
                         ids=['no price type', 'no size (market)', 'no size (limit)', 'nothing'])
def test_an_order_that_is_refused_before_the_rpc_is_not_unknown(request_):
    """Half an order never reaches the wire: that is a plain error, not an UNKNOWN."""
    sdk, rpc = _sdk(_never_answers(AssertionError('reached the RPC')))
    with pytest.raises(ValueError):
        sdk.buy('BHP', **request_)
    assert rpc.calls == []


# --------------------------------------------------------------------------- intents and retries

def test_today_every_call_is_a_new_intent():
    """TODAY: two identical orders are two intents. The server deduplicates by intent
    id, so a caller that repeats an order after an UNKNOWN - through MMR.buy with no
    id of its own - places it twice."""
    sdk, rpc = _sdk(lambda **order: SuccessFail.success())
    first = sdk.buy('BHP', quantity=300, market=True)
    second = sdk.buy('BHP', quantity=300, market=True)
    sent = [call.kwargs['client_intent_id'] for call in rpc.made('place_order_simple')]
    assert sent[0] != sent[1] and [first.client_intent_id, second.client_intent_id] == sent


def test_an_intent_the_caller_names_is_the_one_on_the_wire_every_time():
    """The SDK's half of an idempotent retry exists: the same id goes out again, and
    the UNKNOWN names it."""
    sdk, rpc = _sdk(_never_answers(TimeoutError('RPC place_order_simple timed out after 30s')))
    first = sdk.sell('BHP', quantity=300, limit_price=44.0, client_intent_id='rebalance:2026-12-10:BHP')
    second = sdk.sell('BHP', quantity=300, limit_price=44.0, client_intent_id='rebalance:2026-12-10:BHP')
    assert [call.kwargs['client_intent_id'] for call in rpc.made('place_order_simple')] == [
        'rebalance:2026-12-10:BHP'] * 2
    assert first.client_intent_id == second.client_intent_id == 'rebalance:2026-12-10:BHP'
    assert 'rebalance:2026-12-10:BHP' in first.error


# --------------------------------------------------------------------------- what the CLI makes of it

@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_the_cli_prints_the_unknown_verdict_and_exits_non_zero(side):
    sdk, rpc = _sdk(_never_answers(TimeoutError('RPC place_order_simple timed out after 30s')))
    result = run_mmr([side, 'BHP', '--limit', '41.5', '--quantity', '300', '--exchange', 'ASX', '--currency', 'AUD'], sdk)
    (sent,) = rpc.made('place_order_simple')                       # one attempt: the CLI does not try again either
    intent = sent.kwargs['client_intent_id']
    assert f'{side.upper()} BHP: failed' in result.flat
    assert f'UNKNOWN: direct order intent {intent}' in result.flat and 'reconcile before retrying' in result.flat
    assert not _says_nothing_was_sent(result.flat)
    assert result.returncode == 1


def test_in_json_mode_the_verdict_is_in_the_error_field():
    sdk, rpc = _sdk(_never_answers(ConnectionError('trader_service closed the connection')))
    result = run_mmr(['--json', 'buy', 'BHP', '--market', '--amount', '5000'], sdk)
    document = json.loads(result.stdout)
    (sent,) = rpc.made('place_order_simple')
    intent = sent.kwargs['client_intent_id']
    assert document['success'] is False and document['action'] == 'BUY' and document['symbol'] == 'BHP'
    assert document['error'] == (f'UNKNOWN: direct order intent {intent}: trader_service closed the connection; '
                                 f'reconcile before retrying')
    assert result.returncode == 1


def _partial():
    """The server's answer to a position-crossing order whose opening half it refused."""
    result = SuccessFail.fail(error='PARTIAL: reduction of 300 submitted (order 1090); the opening remainder of 200 '
                                    'was refused: require_proposal_approval')
    result.execution_outcome = {'reduction': {'status': 'SUBMITTED', 'order_ids': [1090], 'quantity': 300.0},
                                'opening': {'status': 'REFUSED', 'quantity': 200.0}}
    return result


ANSWERS = {
    'placed': lambda: SuccessFail.success(),
    'refused, nothing sent': lambda: SuccessFail.never_sent(error='refused: position concentration 14.2% exceeds 10%'),
    'the reduction placed, the opening refused': _partial,
    'unknown: the server said so': lambda: SuccessFail.fail(error='UNKNOWN: the broker receipt was not recorded'),
    'failed for no stated reason': lambda: SuccessFail.fail(),
}


@pytest.mark.parametrize('answer', ANSWERS)
@pytest.mark.parametrize('json_mode', [False, True], ids=['text', 'json'])
@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_whatever_the_answer_the_cli_sends_the_order_once(side, json_mode, answer):
    """Every answer the server can give a direct order - and the one it cannot give
    (the RPC raises): the CLI hands the order to the order entry ONCE. A command
    that tries again after "failed" has sent a second order whenever the first
    failure was an UNKNOWN or a PARTIAL."""
    sdk, rpc = _sdk(lambda **order: ANSWERS[answer]())
    argv = [side, 'BHP', '--limit', '41.5', '--quantity', '300', '--exchange', 'ASX', '--currency', 'AUD']
    result = run_mmr((['--json'] if json_mode else []) + argv, sdk)
    assert len(rpc.made('place_order_simple')) == 1
    assert result.returncode == (0 if answer == 'placed' else 1)
