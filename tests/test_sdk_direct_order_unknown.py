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

``MMR.close_position`` - what `close` and every row of `close-all-positions`
call - sends through the same order entry and has no such envelope: an RPC that
raises leaves it as the exception (BUG-76 names those lines), and the CLI prints
it. What is stated for a close in the last section is the half that must hold
whatever is done about that: ONE order went to the order entry - the position's
own, on the reducing side, for the size asked - nothing else was asked for, the
caller was not told that it was submitted, and what the transport said (for the
client's own timeout that includes "outcome UNKNOWN") reached the caller. A
``close_position`` that sent the order again after a timeout passed every test
before it: the second market close, once the first has filled, opens the
opposite position.

The SDK here is the real ``trader.sdk.MMR``; the fake is the RPC client under it.
"""
from __future__ import annotations

import json

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from ib_async import Contract

from agent_surface_harness import (TRADER_READS, AccountRpc, Holding, RecordingRpc, SentOrder,  # noqa: F401
                                   no_role_from_the_shell, nothing_leaves_the_process, run_mmr, sdk_over)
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


# --------------------------------------------------------------------------- a close is a direct order too

# A long, a short in Sydney with its ADR under the same ticker, a fractional holding.
BOOK = (Holding('F', 9599491, 100.0, primary='NYSE', price=11.37, daily_pnl=14.0),
        Holding('BHP', 4036812, -340.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6, daily_pnl=-9.0),
        Holding('BHP', 14094, 55.0, exchange='NYSE', primary='NYSE', price=57.3, daily_pnl=3.0),
        Holding('WDS', 500001, 7.5, currency='AUD', exchange='ASX', primary='ASX', price=24.1, daily_pnl=-20.0))

# The ways the command names a position, each with the ONE order that closes what it named.
CLOSES = {
    'a long by its symbol': (['close', 'F', '--yes'], SentOrder(9599491, 'F', 'SELL', 100.0, True, None)),
    'a short by its conId, where two listings share the ticker': (
        ['close', 'BHP', '--conid', '4036812', '--yes'], SentOrder(4036812, 'BHP', 'BUY', 340.0, True, None)),
    'part of a fractional holding': (
        ['close', 'WDS', '--quantity', '3', '--yes'], SentOrder(500001, 'WDS', 'SELL', 3.0, True, None)),
    'in json mode': (['--json', 'close', 'F', '--yes'], SentOrder(9599491, 'F', 'SELL', 100.0, True, None)),
    'by the alias': (['c', 'WDS', '--yes'], SentOrder(500001, 'WDS', 'SELL', 7.5, True, None)),
}

# What the order's RPC ends in when it is not answered: the client's own verdict
# once the request has left (its two wordings), and what a broken connection or a
# failure on the far side comes back as.
CLOSE_NOT_ANSWERED = {
    "the client's timeout": TimeoutError('RPC place_order_simple timed out after 30s; outcome UNKNOWN'),
    'the reply was lost after the request left': TimeoutError(
        'RPC place_order_simple: reply unavailable after submission; outcome UNKNOWN'),
    'the connection closed': ConnectionError('trader_service closed the connection'),
    'the connection was reset': ConnectionResetError('Connection reset by peer'),
    'a reply that cannot be read': RuntimeError('reply could not be decoded'),
    'the socket is gone': OSError('Bad file descriptor'),
}


@pytest.mark.parametrize('answer', ANSWERS)
@pytest.mark.parametrize('named', CLOSES)
def test_whatever_the_answer_a_close_is_sent_once(named, answer):
    """`close`, for every answer the server can give its order: ONE order reached the
    order entry - the position's own conId, the reducing side, the size asked - and
    nothing else was asked of trader_service: no second attempt after "failed" (an
    UNKNOWN, a PARTIAL), no cancel, no other order entry."""
    argv, closing_order = CLOSES[named]
    rpc = AccountRpc(BOOK, place_order_simple=lambda **order: ANSWERS[answer]())
    result = run_mmr(argv, sdk_over(rpc))
    assert rpc.orders == [closing_order]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == (0 if answer == 'placed' else 1)


@pytest.mark.parametrize('ending', CLOSE_NOT_ANSWERED)
@pytest.mark.parametrize('named', CLOSES)
def test_a_close_that_is_not_answered_is_sent_once_and_the_caller_hears_what_the_transport_said(named, ending):
    """`close X --yes` whose order is not answered, in every way a call can end
    without an answer. The order may be working: it went to the order entry ONCE
    (sent again, the second market close opens the opposite position as soon as the
    first has filled), nothing else was asked for, the command failed, it did not
    say "submitted" or that nothing was sent - and the transport's own words, which
    for the client's timeout are "outcome UNKNOWN", reached the caller."""
    argv, closing_order = CLOSES[named]
    error = CLOSE_NOT_ANSWERED[ending]
    rpc = AccountRpc(BOOK, place_order_simple=_never_answers(error))
    result = run_mmr(argv, sdk_over(rpc))
    assert rpc.orders == [closing_order]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1
    assert str(error) in result.flat
    assert 'submitted' not in result.flat and not _says_nothing_was_sent(result.flat)


@pytest.mark.parametrize('ending', CLOSE_NOT_ANSWERED)
def test_closing_everything_does_not_report_an_unanswered_close_as_done_or_as_never_sent(ending):
    """`close-all-positions --yes` on the same book, the first close (F) not
    answered. What the liquidation SENDS then is the spec's
    (tests/invariants/test_close_all_liquidation.py, statement 4); here, what its
    caller reads: the transport's own words, no line that says F was submitted,
    nothing that says nothing was sent, and a failed exit status. Whatever is done
    about BUG-76, the one sentence that makes a caller close F again - "it did not
    go out" - must not appear, and neither may "submitted"."""
    error = CLOSE_NOT_ANSWERED[ending]
    rpc = AccountRpc(BOOK, raises={9599491: error})
    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))
    assert rpc.orders.count(SentOrder(9599491, 'F', 'SELL', 100.0, True, None)) == 1
    assert str(error) in result.flat
    assert 'Close F: submitted' not in result.flat and not _says_nothing_was_sent(result.flat)
    assert result.returncode == 1


_held = st.one_of(st.integers(min_value=1, max_value=250_000).map(float),
                  st.floats(min_value=1e-4, max_value=5e4, allow_nan=False, allow_infinity=False))


@settings(max_examples=120, deadline=None)
@given(size=_held, short=st.booleans(),
       failure=st.sampled_from([TimeoutError, ConnectionError, RuntimeError, ValueError, KeyError, OSError]),
       message=st.text(max_size=60))
def test_whatever_was_raised_the_sdk_makes_one_attempt_at_a_close(size, short, failure, message):
    """``MMR.close_position`` itself, for a long or a short of any size and every
    exception the transport can raise, with any text in it - text that says it
    timed out, text that says the order was refused: ONE attempt, on the reducing
    side, for the size held, nothing through any other entry, and never a success.
    (Today the exception reaches the caller as it is; an SDK that answered UNKNOWN
    instead, as it does for buy and sell, satisfies this as well.)"""
    held = -size if short else size
    rpc = AccountRpc([Holding('BHP', 4036812, held, currency='AUD', exchange='ASX', primary='ASX', price=41.6)],
                     place_order_simple=_never_answers(failure(message)))
    try:
        outcome = sdk_over(rpc).close_position('BHP', con_id=4036812)
    except Exception as raised:
        outcome = raised
    assert rpc.orders == [SentOrder(4036812, 'BHP', 'BUY' if short else 'SELL', size, True, None)]
    assert rpc.more_than_reads == ['place_order_simple']
    assert isinstance(outcome, failure) or not outcome.is_success()


def test_nothing_else_was_asked_for_counts_every_call_that_is_not_a_read():
    """The reader the statements above (and statement 4 of
    tests/invariants/test_close_all_liquidation.py) rely on: the account's reads are
    left out; an order through ANY entry of the service, a cancel and a call nobody
    has heard of are counted, in the order they were made - also the one that was
    not answered."""
    rpc = AccountRpc(BOOK, place_standalone_order=_never_answers(CLOSE_NOT_ANSWERED["the client's timeout"]))
    rpc.get_status()
    rpc.get_portfolio_summary()
    rpc.cancel_all()
    rpc.list_strategy_holdings(500001)
    with pytest.raises(TimeoutError):
        rpc.place_standalone_order(contract=None, action='SELL', quantity=7.5, order_type='MKT')
    rpc.close_strategy_holding('orb_wds', 500001, 'mmr close')
    rpc.an_endpoint_added_tomorrow()
    assert rpc.more_than_reads == ['cancel_all', 'place_standalone_order', 'close_strategy_holding',
                                   'an_endpoint_added_tomorrow']
    assert rpc.orders == []                              # none of it went through the direct order entry


def test_what_the_harness_leaves_out_as_a_read_is_a_read_of_the_real_service():
    """Each endpoint ``more_than_reads`` leaves out is one the service itself classes
    READ - in the table of tests/test_rpc_surface_classification.py, which is held
    to the real @rpcmethod set. Nothing that can send, cancel or change anything
    is on the list, and none can be put there without failing here."""
    from test_rpc_surface_classification import READ, TRADER_ENDPOINTS
    assert TRADER_READS, 'nothing is listed as a read'
    classed = {name: TRADER_ENDPOINTS.get(name, ('not an endpoint of trader_service',))[0] for name in TRADER_READS}
    assert classed == dict.fromkeys(TRADER_READS, READ)
    assert not {'cancel_all', 'place_order_simple'} & TRADER_READS
