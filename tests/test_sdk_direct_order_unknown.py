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

"Raises" is what the client under the SDK raises, and that is not written down
here: every way the real client ends a call without an answer is MADE by that
client, over a scripted wire (``UNANSWERED`` in the harness) - its own verdicts
before the request has left and after, each of the nineteen classes it rebuilds
by name from a failure on the far side, and its ``RPCError`` for one it does not
know. The lists this file began with were written by hand - four exceptions for
buy / sell, six endings for a close, six classes for the properties - and none
of them was the client's RPCError: an order sent a second time after one (or
after an AttributeError, a TypeError ...) passed every test, by
``close_position`` and by ``buy`` / ``sell`` alike. The last section holds
``UNANSWERED`` to the client's own source, and its far side to the real server.
"""
from __future__ import annotations

import ast
import asyncio
import inspect
import json
import textwrap
from types import SimpleNamespace

import pytest
import zmq
from hypothesis import given, settings
from hypothesis import strategies as st
from ib_async import Contract

from agent_surface_harness import (ANSWERS, REBUILT_BY_NAME, TRADER_READS, UNANSWERED, AccountRpc,  # noqa: F401
                                   Holding, RecordingRpc, SentOrder, Unanswered, far_side, no_role_from_the_shell,
                                   nothing_leaves_the_process, run_mmr, sdk_over)
from trader.common.reactivex import SuccessFail
from trader.messaging import clientserver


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

# Those four were written by hand. Beside them, every way the REAL client ends a
# call without an answer - each made by that client (UNANSWERED, in the harness).
# (In five of them the request never left, and the client's sentence says so. The
# SDK does not tell those apart - a failure on the far side can be of the same
# class - and answers UNKNOWN for them as for the rest: that is its contract, at
# the top of this file, and what is asserted.)
EVERY_WAY_THE_RPC_RAISES = [pytest.param(error, id=type(error).__name__) for error in TRANSPORT_FAILURES] + [
    pytest.param(ending.of('place_order_simple'), id=ending.how) for ending in UNANSWERED]

# For the properties: what a call ends in. A class with any text in it (as these
# tests began); any ending of the real client; and a failure of the far side
# under ANY type name with any words - what the client makes of that is the
# client's business (a class it rebuilds by that name, or its RPCError), and a
# second attempt keyed on the name the wire carried is as wrong as one keyed on
# a class. (Three kinds where there was one: the two properties that draw from
# this run three times the examples they did, so the first kind keeps its share.)
_TYPE_NAME = st.one_of(
    st.sampled_from(REBUILT_BY_NAME),
    st.sampled_from(['IOException', 'TransactionException', 'InvalidProposalTransition', 'TraderException',
                     'ZMQError', 'BrokenPipeError', 'ConnectionResetError', 'CancelledError', 'Exception']),
    st.from_regex(r'[A-Z][A-Za-z]{2,20}(Error|Exception)', fullmatch=True))
_RAISED = st.one_of(
    st.builds(lambda failure, message: failure(message),
              st.sampled_from([TimeoutError, ConnectionError, RuntimeError, ValueError, KeyError, OSError]),
              st.text(max_size=60)),
    st.sampled_from(UNANSWERED).map(lambda ending: ending.of('place_order_simple')),
    st.builds(far_side, _TYPE_NAME, st.text(max_size=60)).map(lambda ending: ending.of('place_order_simple')))


@pytest.mark.parametrize('error', EVERY_WAY_THE_RPC_RAISES)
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


@settings(max_examples=360, deadline=None)
@given(side=st.sampled_from(['buy', 'sell']),
       size=st.one_of(st.fixed_dictionaries({'quantity': st.floats(min_value=0.01, max_value=1e6)}),
                      st.fixed_dictionaries({'amount': st.floats(min_value=1.0, max_value=1e7)})),
       price=st.one_of(st.just({'market': True}),
                       st.fixed_dictionaries({'limit_price': st.floats(min_value=0.01, max_value=1e5)})),
       error=_RAISED)
def test_whatever_the_order_and_whatever_was_raised_the_verdict_is_unknown(side, size, price, error):
    """For every direct order and every exception the transport can raise - each way
    the real client ends a call, a far-side failure under any type name with any
    words, and (as before) six classes with any text in them, including text that
    itself says the order was refused: UNKNOWN, the intent that was sent, one
    attempt, and never the 'provably not sent' flag."""
    sdk, rpc = _sdk(_never_answers(error))
    result = getattr(sdk, side)('BHP', **size, **price)
    (sent,) = rpc.made('place_order_simple')
    assert not result.is_success() and result.error.startswith('UNKNOWN: direct order intent ')
    assert sent.kwargs['client_intent_id'] in result.error and result.error.endswith('reconcile before retrying')
    assert result.client_intent_id == sent.kwargs['client_intent_id']
    assert result.not_submitted is False and result.exception is error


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


# ANSWERS - the five kinds of answer the server has for an order (placed; refused,
# nothing sent; the reduction placed and the opening refused; UNKNOWN in its own
# words; failed for no stated reason) - is the harness's: the liquidation spec
# states "sent once, whatever came back" over the same five.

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
    assert result.returncode == (0 if ANSWERS[answer]().is_success() else 1)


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

# Six endings of an order's RPC that is not answered, WRITTEN BY HAND: the
# client's two verdicts once the request has left, in its words, and four guesses
# at what a broken connection or a failure on the far side comes back as. They
# are examples, not the client's vocabulary - none is the client's RPCError, and
# of the classes it rebuilds by name they have three. Every way the real client
# ends a call is UNANSWERED (the harness): the tests further down walk it.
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
    assert result.returncode == (0 if ANSWERS[answer]().is_success() else 1)


# What a failure is answered WITH is the server's to choose, and a second attempt
# keyed on its words - on "REJECTED", on a failure that is none of the kinds
# anybody listed - is the same duplicate as one keyed on a kind. So, beside the
# five: a failure with any words, under each prefix the server uses or none, said
# to have sent nothing or not. (No "[" in the words: what the console makes of
# brackets in them is NEW-WP-29-1, below.)
_WORDS = st.text(alphabet=st.characters(codec='utf-8', exclude_characters='['), max_size=50)
_SAID = st.one_of(st.none(), _WORDS, st.builds(
    lambda prefix, words: prefix + words,
    st.sampled_from(['UNKNOWN: ', 'DEFERRED: ', 'PARTIAL: ', 'REJECTED: ', 'refused: ', 'Order rejected - reason: ']),
    _WORDS))


@settings(max_examples=150, deadline=None)
@given(named=st.sampled_from(sorted(CLOSES)), said=_SAID, never_sent=st.booleans())
def test_whatever_the_words_of_a_failure_a_close_is_sent_once(named, said, never_sent):
    """`close`, its order answered with a failure in any words the console prints as
    they are (no "[" in them): ONE order reached the order entry, nothing else was
    asked of trader_service, and the command failed."""
    argv, closing_order = CLOSES[named]
    failure = SuccessFail.never_sent if never_sent else SuccessFail.fail
    rpc = AccountRpc(BOOK, place_order_simple=lambda **order: failure(error=said))
    result = run_mmr(argv, sdk_over(rpc))
    assert rpc.orders == [closing_order]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1


@pytest.mark.parametrize('named', CLOSES)
def test_a_close_that_was_answered_with_the_trade_is_sent_once(named):
    """The fake's own success carries nothing; the server's carries the trade. A
    command that "confirms" a success by sending again has sent a second order."""
    argv, closing_order = CLOSES[named]
    trade = SimpleNamespace(order=SimpleNamespace(orderId=1090), orderStatus=SimpleNamespace(status='Submitted'), log=[])
    rpc = AccountRpc(BOOK, place_order_simple=lambda **order: SuccessFail.success(obj=trade))
    result = run_mmr(argv, sdk_over(rpc))
    assert rpc.orders == [closing_order]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 0 and '1090' in result.flat             # ... and its order id reached the caller


@settings(max_examples=150, deadline=None)
@given(side=st.sampled_from(['buy', 'sell']), said=_SAID, never_sent=st.booleans())
def test_whatever_the_words_of_a_failure_the_cli_sends_a_direct_order_once(side, said, never_sent):
    """`buy` / `sell` likewise: "every answer the server can give" (above) was five
    kinds of answer. A failure in any words the console prints as they are - the
    order was handed to the order entry ONCE, and the command failed."""
    failure = SuccessFail.never_sent if never_sent else SuccessFail.fail
    sdk, rpc = _sdk(lambda **order: failure(error=said))
    result = run_mmr([side, 'BHP', '--limit', '41.5', '--quantity', '300', '--exchange', 'ASX', '--currency', 'AUD'], sdk)
    assert len(rpc.made('place_order_simple')) == 1
    assert result.returncode == 1


@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_a_direct_order_that_was_answered_with_the_trade_is_sent_once(side):
    trade = SimpleNamespace(order=SimpleNamespace(orderId=1090), orderStatus=SimpleNamespace(status='Submitted'), log=[])
    sdk, rpc = _sdk(lambda **order: SuccessFail.success(obj=trade))
    result = run_mmr([side, 'BHP', '--limit', '41.5', '--quantity', '300', '--exchange', 'ASX', '--currency', 'AUD'], sdk)
    assert len(rpc.made('place_order_simple')) == 1
    assert result.returncode == 0 and '1090' in result.flat


# Every position of BOOK with the ONE order that closes it.
EVERY_CLOSE = [SentOrder(9599491, 'F', 'SELL', 100.0, True, None), SentOrder(4036812, 'BHP', 'BUY', 340.0, True, None),
               SentOrder(14094, 'BHP', 'SELL', 55.0, True, None), SentOrder(500001, 'WDS', 'SELL', 7.5, True, None)]


@pytest.mark.parametrize('answer', ANSWERS)
def test_whatever_the_answer_closing_everything_sends_each_close_once(answer):
    """`close-all-positions --yes` on the same book, every close answered alike, for
    each of the five answers: each position's own closing order reached the order
    entry exactly ONCE, and besides them trader_service was asked for the one
    cancel-all, first - no second attempt after an UNKNOWN or a PARTIAL (the order
    may be working), no second cancel. For every book, every mix of answers and
    any words, it is the spec's (tests/invariants/test_close_all_liquidation.py,
    statement 5)."""
    rpc = AccountRpc(BOOK, place_order_simple=lambda **order: ANSWERS[answer]())
    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))
    assert sorted(rpc.orders, key=lambda order: order.con_id) == sorted(EVERY_CLOSE, key=lambda order: order.con_id)
    assert rpc.more_than_reads == ['cancel_all'] + ['place_order_simple'] * len(BOOK)
    assert result.returncode == (0 if ANSWERS[answer]().is_success() else 1)


# Found while writing the tests above that draw the words of a failure: the CLI
# prints the far side's words between console tags and does not escape them
# (`print_status`, the report of a failed buy / sell; elsewhere - the gauntlet's
# warnings - it does). What the liquidation loses by it is pinned in
# tests/invariants/test_close_all_liquidation.py; here, a single order.
NEW_WP_29_1 = pytest.mark.xfail(strict=True, reason=(
    "NEW-WP-29-1: the CLI prints the far side's words between console tags without escaping them (print_status, "
    "_print_trade_result), so words that contain a closing tag ('[/stop 1090]', a path in brackets) raise "
    "MarkupError out of the command - a traceback where the reason should be - and words in [lower-case brackets] "
    "are dropped from what the caller reads"))

IN_BRACKETS = {
    'a closing tag: the stop that holds the shares': (
        'DEFERRED: SELL 100 of conId 9599491 not placed: all held are reserved by working reductions [/stop 1090]'),
    'a closing tag: a path': (
        'REJECTED: the order journal is not writable - see [/home/trader/.local/share/mmr/logs/trader_service.log]'),
    'a style: the orders that hold the shares': (
        'DEFERRED: SELL 100 of conId 9599491 not placed: all held are reserved by working reductions '
        '[stop 1090, trail 1091]'),
}


@NEW_WP_29_1
@pytest.mark.parametrize('words', IN_BRACKETS.values(), ids=list(IN_BRACKETS))
def test_a_refused_close_tells_its_caller_why_whatever_is_in_brackets_in_the_reason(words):
    rpc = AccountRpc(BOOK, place_order_simple=lambda **order: SuccessFail.fail(error=words))
    result = run_mmr(['close', 'F', '--yes'], sdk_over(rpc))
    assert rpc.orders == [SentOrder(9599491, 'F', 'SELL', 100.0, True, None)]
    assert result.returncode == 1 and words in result.flat


@NEW_WP_29_1
@pytest.mark.parametrize('words', IN_BRACKETS.values(), ids=list(IN_BRACKETS))
def test_a_refused_buy_tells_its_caller_why_whatever_is_in_brackets_in_the_reason(words):
    sdk, rpc = _sdk(lambda **order: SuccessFail.fail(error=words))
    result = run_mmr(['buy', 'BHP', '--limit', '41.5', '--quantity', '300'], sdk)
    assert len(rpc.made('place_order_simple')) == 1
    assert result.returncode == 1 and words in result.flat


@NEW_WP_29_1
@pytest.mark.parametrize('words', IN_BRACKETS.values(), ids=list(IN_BRACKETS))
def test_an_unanswered_close_tells_its_caller_what_the_client_said_whatever_is_in_brackets_in_it(words):
    """The words arrive in an exception here - a failure on the far side whose message
    has them - and are printed by the same function."""
    error = far_side('IOException', words).of('place_order_simple')
    rpc = AccountRpc(BOOK, place_order_simple=_never_answers(error))
    result = run_mmr(['close', 'F', '--yes'], sdk_over(rpc))
    assert rpc.orders == [SentOrder(9599491, 'F', 'SELL', 100.0, True, None)]
    assert result.returncode == 1 and str(error) in result.flat


@pytest.mark.parametrize('ending', CLOSE_NOT_ANSWERED)
@pytest.mark.parametrize('named', CLOSES)
def test_a_close_that_is_not_answered_is_sent_once_and_the_caller_hears_what_the_transport_said(named, ending):
    """`close X --yes` whose order is not answered, in each of the six ways written
    down above (every way the real client has is the next test). The order may be
    working: it went to the order entry ONCE (sent again, the second market close
    opens the opposite position as soon as the first has filled), nothing else
    was asked for, the command failed, it did not say "submitted" or that nothing
    was sent - and the transport's own words, which for the client's timeout are
    "outcome UNKNOWN", reached the caller."""
    argv, closing_order = CLOSES[named]
    error = CLOSE_NOT_ANSWERED[ending]
    rpc = AccountRpc(BOOK, place_order_simple=_never_answers(error))
    result = run_mmr(argv, sdk_over(rpc))
    assert rpc.orders == [closing_order]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1
    assert str(error) in result.flat
    assert 'submitted' not in result.flat and not _says_nothing_was_sent(result.flat)


@pytest.mark.parametrize('ending', UNANSWERED, ids=lambda ending: ending.how)
@pytest.mark.parametrize('named', CLOSES)
def test_a_close_is_sent_once_however_the_real_client_ended_the_call(named, ending):
    """`close X --yes`, for EVERY way the real client ends a call without an answer -
    before the request left (no socket, a busy client, no route, a send that
    failed, a socket that broke), after it (no reply, an unreadable one, an answer
    it cannot read), and a failure on the far side, as each class the client
    rebuilds by name and as its RPCError. Whatever it was: ONE order reached the
    order entry - the position's own, the reducing side, the size asked - nothing
    else was asked of trader_service, the command failed and did not say
    "submitted", and what the client said reached the caller. Where the request
    had left - the order may be working - nothing says that it was not sent."""
    argv, closing_order = CLOSES[named]
    error = ending.of('place_order_simple')
    rpc = AccountRpc(BOOK, place_order_simple=_never_answers(error))
    result = run_mmr(argv, sdk_over(rpc))
    assert rpc.orders == [closing_order]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1
    assert str(error) in result.flat and 'submitted' not in result.flat
    assert not (ending.left and _says_nothing_was_sent(result.flat))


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


@pytest.mark.parametrize('ending', UNANSWERED, ids=lambda ending: ending.how)
def test_closing_everything_reports_a_close_the_real_client_gave_up_on_as_neither_done_nor_never_sent(ending):
    """The same, for every way the real client ends a call: F's close went out once,
    what the client said reached the caller, no line says F was submitted, and the
    exit status says the liquidation failed. Where the request had left, nothing
    says that it was not sent."""
    error = ending.of('place_order_simple')
    rpc = AccountRpc(BOOK, raises={9599491: error})
    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))
    assert rpc.orders.count(SentOrder(9599491, 'F', 'SELL', 100.0, True, None)) == 1
    assert str(error) in result.flat and 'Close F: submitted' not in result.flat
    assert not (ending.left and _says_nothing_was_sent(result.flat))
    assert result.returncode == 1


_held = st.one_of(st.integers(min_value=1, max_value=250_000).map(float),
                  st.floats(min_value=1e-4, max_value=5e4, allow_nan=False, allow_infinity=False))


def _one_attempt_at_the_close(held: float, error) -> None:
    """``MMR.close_position`` on a position of ``held`` (signed) whose order ends in
    ``error``: ONE attempt, on the reducing side, for the size held, nothing
    through any other entry of the service, and never a success."""
    rpc = AccountRpc([Holding('BHP', 4036812, held, currency='AUD', exchange='ASX', primary='ASX', price=41.6)],
                     place_order_simple=_never_answers(error))
    try:
        outcome = sdk_over(rpc).close_position('BHP', con_id=4036812)
    except Exception as raised:
        outcome = raised
    assert rpc.orders == [SentOrder(4036812, 'BHP', 'SELL' if held > 0 else 'BUY', abs(held), True, None)]
    assert rpc.more_than_reads == ['place_order_simple']
    assert isinstance(outcome, type(error)) or not outcome.is_success()


@settings(max_examples=360, deadline=None)
@given(size=_held, short=st.booleans(), error=_RAISED)
def test_whatever_was_raised_the_sdk_makes_one_attempt_at_a_close(size, short, error):
    """``MMR.close_position`` itself, for a long or a short of any size and every
    exception the transport can raise - each way the real client ends a call, a
    far-side failure under any type name with any words, and (as before) six
    classes with any text in them: text that says it timed out, text that says
    the order was refused. ONE attempt, on the reducing side, for the size held,
    nothing through any other entry, and never a success. (Today the exception
    reaches the caller as it is; an SDK that answered UNKNOWN instead, as it does
    for buy and sell, satisfies this as well.)"""
    _one_attempt_at_the_close(-size if short else size, error)


@pytest.mark.parametrize('ending', UNANSWERED, ids=lambda ending: ending.how)
@pytest.mark.parametrize('held', [7.5, -340.0], ids=['a fractional long', 'a short'])
def test_however_the_real_client_ended_the_call_the_sdk_makes_one_attempt_at_a_close(held, ending):
    """The property above draws its endings; this walks them - EVERY way the real
    client ends a call, for a long and for a short - so that none of the classes
    it can raise is left to the luck of a draw."""
    _one_attempt_at_the_close(held, ending.of('place_order_simple'))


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


# --------------------------------------------------------------------------- UNANSWERED is the client's own

def _raises_of(function) -> list:
    """Every ``raise`` in the source of ``function`` as (what is raised, the words it
    is given): the class that is named and the literal pieces of its message; or
    ('raise', ()) for a bare re-raise; or (the function called, ()) where what is
    raised is made by another function."""
    sites = []
    for node in ast.walk(ast.parse(textwrap.dedent(inspect.getsource(function)))):
        if not isinstance(node, ast.Raise):
            continue
        if node.exc is None:
            sites.append(('raise', ()))
            continue
        made = node.exc
        words = made.args[0] if isinstance(made, ast.Call) and made.args else None
        pieces = ((words.value,) if isinstance(words, ast.Constant) else
                  tuple(part.value for part in words.values if isinstance(part, ast.Constant))
                  if isinstance(words, ast.JoinedStr) else ())
        sites.append((ast.unparse(made.func if isinstance(made, ast.Call) else made), pieces))
    return sites


def test_the_ways_a_call_goes_unanswered_are_the_ways_the_real_client_ends_one():
    """UNANSWERED is made by the client, so each of its entries IS something the
    client raises. This is the other direction: nothing the client raises is
    missing from it. Read from the source of a call - ``RPCClient.rpc``,
    ``_require_socket`` and ``_SyncMethodCall.__call__`` - every ``raise`` is one
    of three things, and each is the ending of some entry:

    * a class with a sentence: some entry ends in that class with those words.
      All but two, which refuse a call that is WRITTEN wrongly - no method name,
      a timeout that is not a positive number - and cannot come out of a named
      call made with the client's own timeout;
    * a bare ``raise``, which lets out what was raised before the request had
      left and is not a sentence of the client's own - by the socket, or by the
      packing of the request: one entry ends in the socket's own error, the
      class the socket raised;
    * what ``_reconstruct_rpc_exception`` makes of a failure on the far side:
      every class its table rebuilds by name is the exact class of some entry,
      and so is its fallback, RPCError.

    (Reading an answer as the type the caller asked for has no ``raise`` of the
    client's own; one entry ends there too.) A new ``raise`` in that call - a new
    way for an order to go unanswered - fails here until an entry ends in it."""
    endings = {ending.how: ending.of('place_order_simple') for ending in UNANSWERED}
    assert len(endings) == len(UNANSWERED)               # each is told apart by what it is called
    said = [(type(error).__name__, str(error)) for error in endings.values()]
    never_from_a_named_call, made_by_another_function = [], set()
    for function in (clientserver.RPCClient.rpc, clientserver.RPCClient._require_socket,
                     clientserver._SyncMethodCall.__call__):
        for raised, pieces in _raises_of(function):
            if raised == 'raise':
                continue
            if not pieces:
                made_by_another_function.add(raised)
            elif not any(name == raised and all(piece in sentence for piece in pieces) for name, sentence in said):
                never_from_a_named_call.append((raised, ''.join(pieces)))
    assert sorted(never_from_a_named_call) == [('ValueError', 'RPC method name is empty'),
                                               ('ValueError', 'RPC timeout must be finite and positive')]
    assert made_by_another_function == {'_reconstruct_rpc_exception'}
    assert type(endings['the socket failed before the request left']) is zmq.ZMQError         # the bare raise
    assert type(endings['an answer that is not what was asked for']) is TypeError             # the reading
    exact = {type(error) for error in endings.values()}
    assert exact >= set(clientserver._STDLIB_EXCEPTIONS.values()) | {clientserver.RPCError}
    assert len(clientserver._STDLIB_EXCEPTIONS) == 19    # "the nineteen classes", wherever this package says so
    # ... and what the tests above take from an entry besides its exception: had the request left?
    assert [ending.how for ending in UNANSWERED if not ending.left] == [
        'there is no socket', 'the client was busy until the deadline', 'no route before the deadline',
        'the request could not be sent', 'the socket failed before the request left']


@pytest.mark.parametrize('name', REBUILT_BY_NAME)
def test_a_far_side_failure_is_rebuilt_by_the_real_client_whatever_its_words(name):
    """``far_side`` is the reply of a handler that raised, read by the real client:
    for a type name the client knows, the class of that name - whatever the
    arguments were (two of them, none) - and for a name it does not know, its
    RPCError, which keeps the name and the arguments."""
    known = clientserver._STDLIB_EXCEPTIONS[name]
    assert isinstance(far_side(name, 'the event store is locked', 7).of('cancel_all'), known)
    assert isinstance(far_side(name).of('cancel_all'), known)
    unknown = far_side(f'Wrapped{name}', 'the event store is locked', 7).of('cancel_all')
    assert type(unknown) is clientserver.RPCError
    assert unknown.exc_type == f'Wrapped{name}' and unknown.exc_args == ('the event store is locked', 7)


class _JournalIsLocked(Exception):
    """A type the client has never heard of, raised by a handler."""


@pytest.mark.parametrize('failure', [PermissionError(13, 'Permission denied'), KeyError('conId'),
                                     _JournalIsLocked('the order journal is locked', 5)],
                         ids=lambda failure: type(failure).__name__)
def test_the_scripted_far_side_says_what_the_real_server_says_when_its_handler_raises(failure):
    """``far_side(name, *arguments)`` scripts the reply of a handler that raised. That
    reply is the real server's: its ``RPCServer._handle_request``, handed the
    request as the real client packed it, with an endpoint that raises, sends the
    same reply - the type's name and the exception's arguments, nothing else - and
    the real client makes the same exception of both."""
    @clientserver.rpcmethod
    def place_order_simple(**order):
        raise failure

    sent: list = []

    class Outbound:
        async def send_multipart(self, frames):
            sent.append(frames)

    server = clientserver.RPCServer.__new__(clientserver.RPCServer)      # no ZeroMQ context, nothing bound
    server.instance, server.socket = SimpleNamespace(place_order_simple=place_order_simple), Outbound()
    scripted = far_side(type(failure).__name__, *failure.args)

    def through_the_real_server(request):
        asyncio.run(server._handle_request(b'the client', request))
        (_, _, reply), = sent
        return [reply]

    wire = scripted.wire()
    wire.reply, by_the_script = through_the_real_server, wire.reply
    by_the_real_server = Unanswered(scripted.how, lambda: wire).of('place_order_simple')
    (request,) = wire.left                               # what the real client sent, as the real server read it
    assert clientserver.unpack(sent[0][-1]) == clientserver.unpack(by_the_script(request)[-1])
    made_of_the_script = scripted.of('place_order_simple')
    assert type(by_the_real_server) is type(made_of_the_script)
    assert by_the_real_server.args == made_of_the_script.args
