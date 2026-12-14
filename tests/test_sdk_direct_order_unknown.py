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
``close_position`` and by ``buy`` / ``sell`` alike. The section "UNANSWERED is
the client's own" holds it to the client's source, and its far side to the real
server.

Three more things an order's call can come back with were in no test, and a
second attempt keyed on each passed every one of them; each has a section
below, and at the end of the file a section that holds its vocabulary to the
code it speaks of:

* WORDS - of an answer, or of the failure a call ends in - that are not random
  characters: the far side's own sentences for a link that broke under the
  order around what the operating system says of the failed call, words with
  brackets, and words that answer for themselves whatever a retry asks of them
  ("whatever the far side's words are");
* a reply that carries NO ANSWER: the client hands on unread whatever is not a
  list - None, a mapping, a word ("a call that comes back with no answer").
  What the SDK does with one today is a finding, pinned there (NEW-WP-29-3);
* how the command RUNS: JSON or text, consent typed or given with --yes, a call
  that is interrupted, a link the service reports down afterwards ("in whatever
  way the command runs").

And the far side's words are in more PLACES than those sections put them in.
The answer the real order entry gives a placement that failed has them twice -
in its error and in the exception it carries beside it; an answer also carries
warnings, the outcome of each half and the trade with the broker's status; the
client's RPCError keeps the far side's name and arguments beside a sentence
that has no more than the first of them; and that name is the class of what
the far side's handler raised - a class a socket really raises, the service's
own, any class there is. A second attempt keyed on each of those - what the
answer's exception says, or is; what the RPCError kept; the name 'Again' -
passed every test of this file. "Every place the far side's words are in" and
"whatever the far side's exception is called" are about them, and the last
sections hold what they use to the service's own order entry, run as it is.
"""
from __future__ import annotations

import ast
import asyncio
import errno
import inspect
import json
import os
import re
import textwrap
from types import SimpleNamespace

import pytest
import zmq
from hypothesis import given, settings
from hypothesis import strategies as st
from ib_async import Contract, OrderStatus, Trade
from rich.errors import MarkupError

from agent_surface_harness import (ANSWERS, CANCEL_ALL_ANSWERS, NOT_AN_ANSWER, OS_SAYS,  # noqa: F401
                                   REBUILT_BY_NAME, TRADER_READS, UNANSWERED, AccountRpc, Holding, RecordingRpc,
                                   Replied, SentOrder, Unanswered, WordsThatAnswer, WorkingOrders, _one_call, _Wire,
                                   a_receipt_that_never_came, broker_state_unavailable, far_side,
                                   in_words_that_answer, no_role_from_the_shell, nothing_leaves_the_process, run_mmr,
                                   sdk_over, the_answer_to_an_intent)
from agent_surface_harness import (THE_LINK_BROKE, answer_in_words_that_answer, as_the_order_entry_answers,
                                   every_exception_class_there_is, in_such_words, raised_on_the_far_side,
                                   the_link_broke_under_the_order, the_os_error, the_services_own_exception)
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


# ANSWERS - the kinds of answer the server has for an order (placed; refused,
# nothing sent; the reduction placed and the opening refused; UNKNOWN in its own
# words; failed for no stated reason; the same verdicts carrying the trade, a
# warning, the exception; and failures in its own words for a link that broke
# under the order) - is the harness's: the liquidation spec states "sent once,
# whatever came back" over the same table.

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
    each kind of answer: each position's own closing order reached the order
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


# Found while writing the tests above that draw the words of a failure
# (NEW-WP-29-1, registered as BUG-141 and repaired; the tests below were strict
# expected failures until then): the CLI printed the far side's words between
# console tags and did not escape them (`print_status`, the report of a failed
# buy / sell; elsewhere - the gauntlet's warnings - it did), so words that
# contain a closing tag ('[/stop 1090]', a path in brackets) raised MarkupError
# out of the command - a traceback where the reason should be - and words in
# [lower-case brackets] were dropped from what the caller read. What the
# liquidation lost by it is in tests/invariants/test_close_all_liquidation.py;
# here, a single order.

IN_BRACKETS = {
    'a closing tag: the stop that holds the shares': (
        'DEFERRED: SELL 100 of conId 9599491 not placed: all held are reserved by working reductions [/stop 1090]'),
    'a closing tag: a path': (
        'REJECTED: the order journal is not writable - see [/home/trader/.local/share/mmr/logs/trader_service.log]'),
    'a style: the orders that hold the shares': (
        'DEFERRED: SELL 100 of conId 9599491 not placed: all held are reserved by working reductions '
        '[stop 1090, trail 1091]'),
}


@pytest.mark.parametrize('words', IN_BRACKETS.values(), ids=list(IN_BRACKETS))
def test_a_refused_close_tells_its_caller_why_whatever_is_in_brackets_in_the_reason(words):
    rpc = AccountRpc(BOOK, place_order_simple=lambda **order: SuccessFail.fail(error=words))
    result = run_mmr(['close', 'F', '--yes'], sdk_over(rpc))
    assert rpc.orders == [SentOrder(9599491, 'F', 'SELL', 100.0, True, None)]
    assert result.returncode == 1 and words in result.flat


@pytest.mark.parametrize('words', IN_BRACKETS.values(), ids=list(IN_BRACKETS))
def test_a_refused_buy_tells_its_caller_why_whatever_is_in_brackets_in_the_reason(words):
    sdk, rpc = _sdk(lambda **order: SuccessFail.fail(error=words))
    result = run_mmr(['buy', 'BHP', '--limit', '41.5', '--quantity', '300'], sdk)
    assert len(rpc.made('place_order_simple')) == 1
    assert result.returncode == 1 and words in result.flat


# The report of a direct order has more lines that carry the far side's words
# than the reason of a refusal (BUG-141): the exception beside the error, the
# working exits the order replaced - for an order that was placed and for the
# reduction half of one whose opening half was refused - and the notes. Each
# is printed as it was given, and the order was sent once.
_REPLACED = 'cancelled working STP SELL 300 at 39.5 (order 1090) [/stop 1090]: exits may not exceed the position'


def _a_trade():
    return SimpleNamespace(order=SimpleNamespace(orderId=1091), orderStatus=SimpleNamespace(status='Submitted'), log=[])


@pytest.mark.parametrize('words', IN_BRACKETS.values(), ids=list(IN_BRACKETS))
def test_a_failed_buy_prints_the_exception_beside_the_reason_whatever_is_in_brackets_in_it(words):
    sdk, rpc = _sdk(lambda **order: SuccessFail.fail(error='REJECTED: the order entry raised',
                                                     exception=RuntimeError(words)))
    result = run_mmr(['buy', 'BHP', '--limit', '41.5', '--quantity', '300'], sdk)
    assert len(rpc.made('place_order_simple')) == 1
    assert 'REJECTED: the order entry raised' in result.flat and words in result.flat and result.returncode == 1


def test_a_sell_placed_beside_a_stop_says_which_exit_it_replaced_whatever_is_in_brackets_in_the_words():
    def placed(**order):
        answer = SuccessFail.success(obj=_a_trade())
        answer.warnings = [_REPLACED]
        return answer

    sdk, rpc = _sdk(placed)
    result = run_mmr(['sell', 'BHP', '--limit', '41.5', '--quantity', '300'], sdk)
    assert len(rpc.made('place_order_simple')) == 1
    assert f'replaced: {_REPLACED}' in result.flat and '1091' in result.flat and result.returncode == 0


def test_the_reduction_half_of_a_crossing_sell_says_which_exit_it_replaced_whatever_is_in_brackets():
    """SELL 300 against 100 held: the reduction was placed (and displaced the
    stop), the opening remainder was refused. The command fails, and says which
    order is working and which exit is gone."""
    def partial(**order):
        answer = SuccessFail.fail(error='PARTIAL: reduction of 100 submitted (order 1091); the opening remainder of '
                                        '200 was refused: [reduce-only] require_proposal_approval')
        answer.obj = {'reduction': {'status': 'SUBMITTED', 'order_ids': [1091], 'quantity': 100.0},
                      'opening': {'status': 'REFUSED', 'quantity': 200.0}}
        answer.warnings = [_REPLACED]
        return answer

    sdk, rpc = _sdk(partial)
    result = run_mmr(['sell', 'BHP', '--limit', '41.5', '--quantity', '300'], sdk)
    assert len(rpc.made('place_order_simple')) == 1
    assert 'was refused: [reduce-only] require_proposal_approval' in result.flat
    assert 'reduction order(s) working: [1091]' in result.flat and f'replaced: {_REPLACED}' in result.flat
    assert result.returncode == 1


def test_a_note_on_a_placed_order_is_printed_whatever_is_in_brackets_in_it():
    answer = SuccessFail.success(obj=_a_trade())
    answer.notes = ['IB holds a market order until the next open [/see market-hours]']
    sdk, rpc = _sdk(lambda **order: SuccessFail.success(obj=_a_trade()))
    sdk.buy = lambda *args, **kwargs: answer
    result = run_mmr(['buy', 'BHP', '--market', '--quantity', '300'], sdk)
    assert 'note: IB holds a market order until the next open [/see market-hours]' in result.flat
    assert result.returncode == 0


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


# --------------------------------------------------------------------------- whatever the far side's words are

# "Whatever the words of a failure" was, above, words drawn at random without a
# bracket - and a retry that looks for 'Broken pipe' never meets it in fifty
# random characters. A ``close_position`` that sent the close again when what
# was raised SAID that a pipe broke, or that something was temporarily
# unavailable, passed every test of this file; so did one that sent it again
# when the answer had a bracket in it. What stands for "any words" since is the
# harness's ("the far side's own words"): its sentences for a link that broke
# under the order around what the operating system says of the failed call,
# for every errno it has; words WITH brackets, through whatever the console
# does with them; and words that answer for themselves whatever a retry asks
# of them. (Not excluded by any of it: a retry keyed on the characters by
# something that does not ask the words - a regular expression, a digest - for
# a word that is in none of those sentences.)

def _through_the_console(argv, sdk):
    """``mmr <argv>``. None where the command ended in the console's own error on
    words it read as markup (NEW-WP-29-1, above): what it had asked of
    trader_service by then is in the RPC fake all the same."""
    try:
        return run_mmr(argv, sdk)
    except MarkupError:
        return None


# The close these tests speak of: the short in Sydney, named by its conId.
_THE_SHORT = ['close', 'BHP', '--conid', '4036812', '--yes']
_ITS_ORDER = SentOrder(4036812, 'BHP', 'BUY', 340.0, True, None)
_A_DIRECT_ORDER = ['BHP', '--limit', '41.5', '--quantity', '300', '--exchange', 'ASX', '--currency', 'AUD']


def _answers(words, never_sent: bool = False):
    return lambda **order: (SuccessFail.never_sent if never_sent else SuccessFail.fail)(error=words)


# The three ways what the operating system says of a failed call comes back for
# an order: inside the far side's answer; inside the words of a far-side
# failure (the client rebuilds the RuntimeError the executioner raised); and as
# the error itself (the client rebuilds an OSError from the errno - for many a
# class of its own: BrokenPipeError, BlockingIOError, InterruptedError ...).
_WHAT_THE_OS_SAID_COMES_BACK = {
    'in an answer': lambda name: _answers(the_answer_to_an_intent(a_receipt_that_never_came(OS_SAYS[name]))),
    'in the words of a far-side failure': lambda name: _never_answers(
        far_side('RuntimeError', a_receipt_that_never_came(OS_SAYS[name])).of('place_order_simple')),
    'as the error itself': lambda name: _never_answers(
        far_side('OSError', getattr(errno, name), os.strerror(getattr(errno, name))).of('place_order_simple')),
}

# Those three put the words into ONE place each. The real service's order entry
# puts them into two - the answer's words and the exception the answer carries
# beside them (``as_the_order_entry_answers``) - and a far-side failure whose
# class the client does not know is handed on as the client's RPCError, which
# KEEPS the far side's name and arguments beside its own sentence. A
# ``close_position`` that sent the close again when the answer's EXCEPTION said
# 'Broken pipe', one that did so when that exception was a ConnectionError, and
# one that did so when the KEPT arguments said it, passed every test of this
# file. So, walked with the three, for every errno: what the order entry
# answers when its placement ends in the service's verdict on the intent (each
# of the three verdicts it has: a liquidation that sent the close again when
# the answer began with RETRYABLE passed every test while UNKNOWN was the only
# one walked), in the operating system's error itself, and in the service's
# own exception around that; and the service's sentence under the name of a
# class the client does not know.
_WHAT_THE_OS_SAID_COMES_BACK.update({
    f'in an answer of the order entry, handed {what}': (
        lambda name, ended_in=ended_in: lambda **order: as_the_order_entry_answers(ended_in(name)))
    for what, ended_in in THE_LINK_BROKE.items()})
_WHAT_THE_OS_SAID_COMES_BACK['in the words of a far-side failure of a class the client does not know'] = (
    lambda name: _never_answers(far_side('TraderConnectionException', a_receipt_that_never_came(OS_SAYS[name]))
                                .of('place_order_simple')))


@pytest.mark.parametrize('how', _WHAT_THE_OS_SAID_COMES_BACK)
@pytest.mark.parametrize('name', sorted(OS_SAYS))
def test_a_close_is_sent_once_whatever_the_operating_system_said_of_the_failed_call(name, how):
    """`close X --yes`, its order answered - or not answered - with what the
    operating system says of a failed call, for every errno it has: "reset",
    "broken pipe", "temporarily unavailable", "interrupted" and the hundred
    nobody thinks of. A second attempt is keyed on exactly these - by a word of
    the sentence or by the class of the error. ONE order reached the order
    entry, nothing else was asked of trader_service, the command failed, and
    what the operating system said reached the caller."""
    rpc = AccountRpc(BOOK, place_order_simple=_WHAT_THE_OS_SAID_COMES_BACK[how](name))
    result = run_mmr(_THE_SHORT, sdk_over(rpc))
    assert rpc.orders == [_ITS_ORDER]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1 and OS_SAYS[name] in result.flat


@pytest.mark.parametrize('how', _WHAT_THE_OS_SAID_COMES_BACK)
@pytest.mark.parametrize('name', ['EPIPE', 'ECONNRESET', 'EAGAIN', 'EINTR', 'ETIMEDOUT', 'ECONNREFUSED', 'ENETUNREACH'])
@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_a_direct_order_is_handed_over_once_whatever_the_operating_system_said(side, name, how):
    """`buy` / `sell` likewise, for the errnos that mean "the link broke" and "try
    again" (every one of them is walked for a close, above, through the same
    order entry)."""
    sdk, rpc = _sdk(_WHAT_THE_OS_SAID_COMES_BACK[how](name))
    result = run_mmr([side, *_A_DIRECT_ORDER], sdk)
    assert len(rpc.made('place_order_simple')) == 1 and rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1 and OS_SAYS[name] in result.flat


# What the far side's handler RAISED, sent as the real server sends it - the
# name of the exception's own class and its arguments. "As the error itself",
# above, sends the name 'OSError', which the client knows. A socket does not
# raise OSError: it raises BrokenPipeError, ConnectionResetError,
# BlockingIOError - names the client does not know - and the service has an
# exception of its own, which carries the operating system's error as one of
# seven arguments. What the SDK is handed for those is the client's RPCError:
# its sentence has the first argument and no more (an errno; 'place_order()'),
# and what the operating system said is only in the arguments it KEPT.
_RAISED_ON_THE_FAR_SIDE = {
    'the error itself, as the class it is': lambda name: raised_on_the_far_side(the_os_error(name)),
    "the service's own exception around it": lambda name: raised_on_the_far_side(
        the_services_own_exception(the_os_error(name))),
}


@pytest.mark.parametrize('how', _RAISED_ON_THE_FAR_SIDE)
@pytest.mark.parametrize('name', sorted(OS_SAYS))
def test_a_close_is_sent_once_whatever_class_the_far_side_raised_what_the_operating_system_said_as(name, how):
    """`close X --yes`, its order's handler having raised what the operating system
    said - as the class it really is, and inside the service's own exception -
    for every errno. Where the client knows no class by that name the words are
    in what its RPCError kept, beside a sentence that does not have them: a
    second attempt that reasons about "the original failure" reads them there.
    ONE order reached the order entry, nothing else was asked of
    trader_service, the command failed, and what the client said reached the
    caller."""
    lost = _RAISED_ON_THE_FAR_SIDE[how](name).of('place_order_simple')
    rpc = AccountRpc(BOOK, place_order_simple=_never_answers(lost))
    result = run_mmr(_THE_SHORT, sdk_over(rpc))
    assert rpc.orders == [_ITS_ORDER]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1 and str(lost) in result.flat


@pytest.mark.parametrize('how', _RAISED_ON_THE_FAR_SIDE)
@pytest.mark.parametrize('name', ['EPIPE', 'ECONNRESET', 'EAGAIN', 'EINTR', 'ETIMEDOUT', 'ECONNREFUSED', 'ENETUNREACH'])
@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_a_direct_order_is_handed_over_once_whatever_class_the_far_side_raised(side, name, how):
    """`buy` / `sell` likewise, for the errnos that mean "the link broke" and "try
    again": handed over ONCE, and the verdict the caller reads is UNKNOWN."""
    sdk, rpc = _sdk(_never_answers(_RAISED_ON_THE_FAR_SIDE[how](name).of('place_order_simple')))
    result = run_mmr([side, *_A_DIRECT_ORDER], sdk)
    assert len(rpc.made('place_order_simple')) == 1 and rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1 and 'UNKNOWN: direct order intent ' in result.flat


def test_what_the_far_side_raised_as_a_class_of_its_own_is_in_what_the_client_kept_and_not_in_its_sentence():
    """So that the walk above is what it says. A broken pipe raised on the far side
    as the class it is comes back as the client's RPCError: its sentence is the
    errno, the NAME it kept is the class's and the ARGUMENTS it kept have what
    the operating system said. Over every errno the kept names are each class
    Python has for an operating-system error but the four the client rebuilds
    by name; and the service's own exception keeps the error whole, as one of
    its arguments."""
    lost = raised_on_the_far_side(the_os_error('EPIPE')).of('place_order_simple')
    assert type(lost) is clientserver.RPCError and str(lost) == f'RPC error (BrokenPipeError): {errno.EPIPE}'
    assert lost.exc_type == 'BrokenPipeError' and lost.exc_args == (errno.EPIPE, os.strerror(errno.EPIPE))
    assert OS_SAYS['EPIPE'] not in str(lost) and os.strerror(errno.EPIPE) in lost.exc_args

    made = {name: raised_on_the_far_side(the_os_error(name)).of('place_order_simple') for name in OS_SAYS}
    kept = {error.exc_type for error in made.values() if type(error) is clientserver.RPCError}
    assert kept == {'BrokenPipeError', 'ConnectionResetError', 'ConnectionAbortedError', 'ConnectionRefusedError',
                    'BlockingIOError', 'InterruptedError', 'ChildProcessError', 'ProcessLookupError',
                    'FileExistsError', 'IsADirectoryError', 'NotADirectoryError'}
    assert {type(error) for error in made.values()} - {clientserver.RPCError} == {
        OSError, TimeoutError, FileNotFoundError, PermissionError}
    assert all(type(error) is not clientserver.RPCError or os.strerror(getattr(errno, name)) == error.exc_args[1]
               for name, error in made.items())

    own = raised_on_the_far_side(the_services_own_exception(the_os_error('ECONNRESET'))).of('place_order_simple')
    assert type(own) is clientserver.RPCError and str(own) == 'RPC error (TraderException): place_order()'
    assert own.exc_type == 'TraderException' and len(own.exc_args) == 7
    (inner,) = [kept for kept in own.exc_args if isinstance(kept, Exception)]
    assert type(inner) is ConnectionResetError and str(inner) == OS_SAYS['ECONNRESET']


# Words with brackets in them. What the console makes of a bracket depends on
# what stands inside it - a tag, a closing tag, or nothing it knows - so the
# insides are drawn of each kind and at random; a backslash before a bracket
# means something to it as well.
_INSIDE = st.one_of(
    st.sampled_from(['/', '/red', '/yellow', '/stop 1090', 'red', 'bold', 'stop 1090, trail 1091', 'Errno 54',
                     '1088, 1090', '#ff0000', '@click', 'link=file:///tmp', '', ' ']),
    st.text(alphabet=st.sampled_from('/abR09 ,[]\\'), max_size=8))
_AROUND = st.text(alphabet=st.characters(codec='utf-8'), max_size=20)
_BRACKETED = st.one_of(
    st.builds(lambda before, inside, after: f'{before}[{inside}]{after}', _AROUND, _INSIDE, _AROUND),
    st.text(alphabet=st.sampled_from('[]/\\ aR0:'), min_size=1, max_size=24))

# How an order's call comes back with words in it: answered with a failure (said
# to have sent nothing, or not), or ended in a far-side failure under a type
# name. Each takes the words and gives what the order entry does.
_COMES_BACK = st.one_of(
    st.booleans().map(lambda never_sent: lambda words: _answers(words, never_sent)),
    _TYPE_NAME.map(lambda name: lambda words: _never_answers(far_side(name, words).of('place_order_simple'))))


@settings(max_examples=150, deadline=None)
@given(named=st.sampled_from(sorted(CLOSES)), words=_BRACKETED, comes_back=_COMES_BACK)
def test_whatever_is_in_brackets_in_the_words_a_close_is_sent_once(named, words, comes_back):
    """`close`, its order answered - or ended in a far-side failure - in words with
    brackets in them. Whatever the console made of them (where it raised on
    them the command ended in that: NEW-WP-29-1): ONE order reached the order
    entry and nothing else was asked of trader_service; and where the command
    ran to its end, it failed."""
    argv, closing_order = CLOSES[named]
    rpc = AccountRpc(BOOK, place_order_simple=comes_back(words))
    result = _through_the_console(argv, sdk_over(rpc))
    assert rpc.orders == [closing_order]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result is None or result.returncode == 1


@settings(max_examples=150, deadline=None)
@given(side=st.sampled_from(['buy', 'sell']), words=_BRACKETED, comes_back=_COMES_BACK)
def test_whatever_is_in_brackets_in_the_words_the_cli_hands_a_direct_order_over_once(side, words, comes_back):
    """`buy` / `sell` likewise."""
    sdk, rpc = _sdk(comes_back(words))
    result = _through_the_console([side, *_A_DIRECT_ORDER], sdk)
    assert len(rpc.made('place_order_simple')) == 1 and rpc.more_than_reads == ['place_order_simple']
    assert result is None or result.returncode == 1


# How words answer what they are asked: yes to everything, no to everything, or
# by a coin for each question (the number names the coin).
_SAYS = st.one_of(st.booleans(), st.integers(min_value=0, max_value=2 ** 32))
_YES_AND_NO = pytest.mark.parametrize('says', [True, False], ids=['yes to everything', 'no to everything'])


def _in_words_that_answer(ending: Unanswered, says, method: str = 'place_order_simple') -> Exception:
    """What a call ends in when it ends this way - made by the real client - saying
    what it says in words that answer for themselves (as it is, where what it
    says is not one sentence)."""
    lost = ending.of(method)
    return in_words_that_answer(lost, says) or lost


@_YES_AND_NO
@pytest.mark.parametrize('never_sent', [False, True], ids=['a failure', 'a failure that sent nothing'])
@pytest.mark.parametrize('named', CLOSES)
def test_a_close_answered_in_words_that_say_yes_or_no_to_whatever_they_are_asked_is_sent_once(named, never_sent,
                                                                                               says):
    """`close`, answered with a failure in words that ANSWER FOR THEMSELVES: yes to
    whatever they are asked - do you contain 'Broken pipe', do you start with
    'UNKNOWN', is there a bracket in you - and no to all of it. A second attempt
    keyed on the presence of ANY word has asked the first and been told yes;
    one keyed on the absence of any word has asked the second. ONE order,
    nothing else asked for, and the command failed."""
    argv, closing_order = CLOSES[named]
    words = WordsThatAnswer('REJECTED: the far side will not say more than this', says)
    rpc = AccountRpc(BOOK, place_order_simple=_answers(words, never_sent))
    result = run_mmr(argv, sdk_over(rpc))
    assert rpc.orders == [closing_order]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1


@_YES_AND_NO
@pytest.mark.parametrize('ending', UNANSWERED, ids=lambda ending: ending.how)
def test_a_close_is_sent_once_however_the_client_ended_the_call_and_whatever_its_words_answer(ending, says):
    """`close X --yes`, for EVERY way the real client ends a call without an answer,
    its sentence saying yes to whatever it is asked, and no."""
    rpc = AccountRpc(BOOK, place_order_simple=_never_answers(_in_words_that_answer(ending, says)))
    result = run_mmr(_THE_SHORT, sdk_over(rpc))
    assert rpc.orders == [_ITS_ORDER]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1


_ENDS = st.one_of(st.sampled_from(UNANSWERED), st.builds(far_side, _TYPE_NAME, _WORDS))


@settings(max_examples=150, deadline=None)
@given(named=st.sampled_from(sorted(CLOSES)), data=st.data())
def test_whatever_the_words_answer_when_they_are_asked_a_close_is_sent_once(named, data):
    """The two walks above, drawn: any words the console prints as they are,
    answering by any coin (or yes, or no); as a failure the server answered -
    said to have sent nothing, or not - or as the sentence of any ending of the
    real client. ONE order, nothing else, and the command failed."""
    argv, closing_order = CLOSES[named]
    if data.draw(st.booleans()):
        place = _answers(WordsThatAnswer(data.draw(_SAID.filter(bool)), data.draw(_SAYS)), data.draw(st.booleans()))
    else:
        place = _never_answers(_in_words_that_answer(data.draw(_ENDS), data.draw(_SAYS)))
    rpc = AccountRpc(BOOK, place_order_simple=place)
    result = run_mmr(argv, sdk_over(rpc))
    assert rpc.orders == [closing_order]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1


@settings(max_examples=150, deadline=None)
@given(size=_held, short=st.booleans(), ending=_ENDS, says=_SAYS)
def test_whatever_its_words_answer_the_sdk_makes_one_attempt_at_a_close(size, short, ending, says):
    """``MMR.close_position`` itself: its order ends as the real client ends a call,
    in words that answer for themselves. ONE attempt, on the reducing side, for
    the size held, nothing through any other entry, and never a success."""
    _one_attempt_at_the_close(-size if short else size, _in_words_that_answer(ending, says))


@_YES_AND_NO
@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_a_direct_order_answered_in_words_that_say_yes_or_no_is_handed_over_once(side, says):
    """`buy` / `sell`: a failure in words that say yes to whatever they are asked,
    and no - through the SDK, and through the CLI."""
    words = WordsThatAnswer('REJECTED: the far side will not say more than this', says)
    sdk, rpc = _sdk(_answers(words))
    answered = getattr(sdk, side)('BHP', quantity=300, limit_price=41.5, exchange='ASX', currency='AUD')
    assert len(rpc.made('place_order_simple')) == 1 and not answered.is_success()
    sdk, rpc = _sdk(_answers(words))
    result = run_mmr([side, *_A_DIRECT_ORDER], sdk)
    assert len(rpc.made('place_order_simple')) == 1 and rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1


@settings(max_examples=150, deadline=None)
@given(side=st.sampled_from(['buy', 'sell']), ending=_ENDS, says=_SAYS)
def test_whatever_its_words_answer_a_direct_order_whose_rpc_raises_is_unknown_after_one_attempt(side, ending, says):
    """``MMR.buy`` / ``MMR.sell``, the call ended as the real client ends one, in
    words that answer for themselves: ONE attempt, and the verdict is UNKNOWN
    with the intent that was sent - whatever those words say when they are
    asked whether the request ever left."""
    sdk, rpc = _sdk(_never_answers(_in_words_that_answer(ending, says)))
    result = getattr(sdk, side)('BHP', quantity=300, limit_price=41.5, exchange='ASX', currency='AUD')
    assert len(rpc.made('place_order_simple')) == 1, 'the order was handed over a second time'
    (sent,) = rpc.made('place_order_simple')
    assert not result.is_success() and result.error.startswith('UNKNOWN: direct order intent ')
    assert result.client_intent_id == sent.kwargs['client_intent_id'] and result.not_submitted is False


# --------------------------------------------------------------------------- every place the far side's words are in

# The words of an answer are not only in its ``error``. The order entry answers
# a placement that failed with the words AND the exception beside them; a
# placement that replaced a working exit says which in a warning; a
# position-crossing order says what became of each half; the trade says what
# the broker's status is. And a call that RAISED the client's RPCError has the
# far side's name and arguments kept beside its sentence. In the tests above
# words answer for themselves in ``error`` alone, and in the one sentence of
# what was raised - and a second attempt that asked the SAME question of the
# answer's exception, or of what the RPCError kept, passed every one of them.
# ``answer_in_words_that_answer`` and ``in_words_that_answer`` (the harness)
# put them into every one of those places: whatever a second attempt asks of
# ANY of it, the answer is yes - or no, or a coin's.

@_YES_AND_NO
@pytest.mark.parametrize('answer', ANSWERS)
@pytest.mark.parametrize('named', CLOSES)
def test_wherever_an_answer_says_it_and_whatever_that_answers_when_asked_a_close_is_sent_once(named, answer, says):
    """`close`, its order answered with each kind of answer the far side has, every
    word the answer carries - its error, its exception's, a warning's, the
    outcome's, the intent's, the broker's status - saying yes to whatever it is
    asked, and no. ONE order reached the order entry, nothing else was asked
    of trader_service, and the command failed exactly when the answer was a
    failure."""
    argv, closing_order = CLOSES[named]
    rpc = AccountRpc(BOOK, place_order_simple=lambda **order: answer_in_words_that_answer(ANSWERS[answer](), says))
    result = run_mmr(argv, sdk_over(rpc))
    assert rpc.orders == [closing_order]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == (0 if ANSWERS[answer]().is_success() else 1)


@_YES_AND_NO
@pytest.mark.parametrize('answer', ANSWERS)
@pytest.mark.parametrize('json_mode', [False, True], ids=['text', 'json'])
@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_wherever_an_answer_says_it_and_whatever_that_answers_a_direct_order_is_handed_over_once(side, json_mode,
                                                                                                answer, says):
    """`buy` / `sell` likewise, in text and in JSON mode."""
    sdk, rpc = _sdk(lambda **order: answer_in_words_that_answer(ANSWERS[answer](), says))
    result = run_mmr((['--json'] if json_mode else []) + [side, *_A_DIRECT_ORDER], sdk)
    assert len(rpc.made('place_order_simple')) == 1 and rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == (0 if ANSWERS[answer]().is_success() else 1)


@settings(max_examples=150, deadline=None)
@given(size=_held, short=st.booleans(), answer=st.sampled_from(sorted(ANSWERS)), says=_SAYS)
def test_whatever_everything_an_answer_carries_answers_the_sdk_makes_one_attempt_at_a_close(size, short, answer,
                                                                                           says):
    """``MMR.close_position`` itself, for a long or a short of any size: its order
    answered with any kind of answer, every word in it answering by any coin
    (or yes, or no). ONE attempt, on the reducing side, for the size held,
    nothing through any other entry - and the verdict the caller gets is the
    far side's."""
    held = -size if short else size
    rpc = AccountRpc([Holding('BHP', 4036812, held, currency='AUD', exchange='ASX', primary='ASX', price=41.6)],
                     place_order_simple=lambda **order: answer_in_words_that_answer(ANSWERS[answer](), says))
    outcome = sdk_over(rpc).close_position('BHP', con_id=4036812)
    assert rpc.orders == [SentOrder(4036812, 'BHP', 'SELL' if held > 0 else 'BUY', abs(held), True, None)]
    assert rpc.more_than_reads == ['place_order_simple']
    assert outcome.is_success() == ANSWERS[answer]().is_success()


@settings(max_examples=150, deadline=None)
@given(side=st.sampled_from(['buy', 'sell']), answer=st.sampled_from(sorted(ANSWERS)), says=_SAYS,
       size=st.one_of(st.fixed_dictionaries({'quantity': st.floats(min_value=0.01, max_value=1e6)}),
                      st.fixed_dictionaries({'amount': st.floats(min_value=1.0, max_value=1e7)})))
def test_whatever_everything_an_answer_carries_answers_the_sdk_makes_one_attempt_at_a_direct_order(side, answer,
                                                                                                  says, size):
    """``MMR.buy`` / ``MMR.sell`` likewise: ONE attempt, and a failure stays one."""
    sdk, rpc = _sdk(lambda **order: answer_in_words_that_answer(ANSWERS[answer](), says))
    outcome = getattr(sdk, side)('BHP', limit_price=41.5, **size)
    assert len(rpc.made('place_order_simple')) == 1, 'the order was handed over a second time'
    assert ANSWERS[answer]().is_success() or not outcome.is_success()


@_YES_AND_NO
@pytest.mark.parametrize('says_it_in', ['the error alone', 'the exception alone', 'both'])
@pytest.mark.parametrize('named', CLOSES)
def test_a_close_whose_answer_says_it_in_its_exception_is_sent_once_whatever_the_exception_answers(named,
                                                                                                    says_it_in, says):
    """The one field, by itself: a failure whose words are in its ``error``, in the
    EXCEPTION it carries, or in both - as the order entry puts them - saying
    yes to whatever they are asked, and no. A second attempt that asks the
    exception what the tests above ask the error has asked these."""
    argv, closing_order = CLOSES[named]
    words = WordsThatAnswer('UNKNOWN: the far side will not say more than this', says)

    def place(**order):
        return SuccessFail.fail(error=None if says_it_in == 'the exception alone' else words,
                                exception=None if says_it_in == 'the error alone' else RuntimeError(words))

    rpc = AccountRpc(BOOK, place_order_simple=place)
    result = run_mmr(argv, sdk_over(rpc))
    assert rpc.orders == [closing_order]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1


@_YES_AND_NO
@pytest.mark.parametrize('says_it_in', ['the error alone', 'the exception alone', 'both'])
@pytest.mark.parametrize('json_mode', [False, True], ids=['text', 'json'])
@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_a_direct_order_whose_answer_says_it_in_its_exception_is_handed_over_once(side, json_mode, says_it_in, says):
    """`buy` / `sell` likewise: the failure's words in its error, in its exception,
    or in both, saying yes to whatever they are asked, and no."""
    words = WordsThatAnswer('UNKNOWN: the far side will not say more than this', says)

    def place(**order):
        return SuccessFail.fail(error=None if says_it_in == 'the exception alone' else words,
                                exception=None if says_it_in == 'the error alone' else RuntimeError(words))

    sdk, rpc = _sdk(place)
    result = run_mmr((['--json'] if json_mode else []) + [side, *_A_DIRECT_ORDER], sdk)
    assert len(rpc.made('place_order_simple')) == 1 and rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1


# What the trade says of itself is a word of the BROKER's, from a list it has:
# the status. Words that answer for themselves settle a second attempt that
# asks the status something; one that looks it up - in a set - does not ask.
# So the list is walked: every status ib_async has a name for.
_BROKER_STATUSES = sorted(value for name, value in vars(OrderStatus).items()
                          if isinstance(value, str) and name == value)


@pytest.mark.parametrize('status', _BROKER_STATUSES)
def test_an_order_whose_trade_came_back_in_any_status_the_broker_has_is_sent_once(status):
    """The order entry answers "placed" and the trade it hands back is in each
    status the broker has - submitted, filled, and the ones that read as if the
    order had died at once (Cancelled, Inactive, ApiCancelled, a pending
    cancel, ib_async's own markers for a warning and for a dropped socket). A
    second attempt keyed on that status - "the broker killed it: send it
    again" - is a second order beside one whose status this moment says
    nothing final about. The short's close under `close-all-positions` and
    under `close`, a `buy` and a `sell`: each handed over ONCE, and the
    status is what the caller of `close` reads. (What exit status a command
    should have for a trade that came back dead is not this test's.)"""
    def placed(**order):
        return SuccessFail.success(obj=SimpleNamespace(order=SimpleNamespace(orderId=1090), log=[],
                                                       orderStatus=SimpleNamespace(status=status)))

    rpc = AccountRpc(BOOK, place_order_simple=placed)
    run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))
    assert sorted(rpc.orders, key=lambda order: order.con_id) == sorted(EVERY_CLOSE, key=lambda order: order.con_id)
    assert rpc.more_than_reads == ['cancel_all'] + ['place_order_simple'] * len(BOOK)

    rpc = AccountRpc(BOOK, place_order_simple=placed)
    result = run_mmr(_THE_SHORT, sdk_over(rpc))
    assert rpc.orders == [_ITS_ORDER] and rpc.more_than_reads == ['place_order_simple']
    assert status in result.flat

    for side in ('buy', 'sell'):
        sdk, rpc = _sdk(placed)
        run_mmr([side, *_A_DIRECT_ORDER], sdk)
        assert len(rpc.made('place_order_simple')) == 1 and rpc.more_than_reads == ['place_order_simple']


def test_the_statuses_that_are_walked_are_the_ones_the_broker_has():
    assert {'Submitted', 'Filled', 'Cancelled', 'Inactive', 'ApiCancelled', 'PendingCancel', 'PendingSubmit',
            'PreSubmitted', 'ValidationError', 'Disconnected'} <= set(_BROKER_STATUSES)
    assert set(_BROKER_STATUSES) >= OrderStatus.DoneStates | OrderStatus.ActiveStates | OrderStatus.UncertainStates


# --------------------------------------------------------------------------- a call that comes back with no answer

# The third way an order's RPC ends (the harness: "a call that comes back with
# no answer"): it RETURNS, and what it returns is not an answer - the real
# client hands on unread whatever is not a list: None when the handler returned
# nothing, a mapping, a word, a number. The reply came back, so the request was
# received and the order may be working. A ``close_position`` that sent the
# close again ``if result is None`` passed every test of this file, where a
# call either raised or was answered with a SuccessFail.
#
# What the SDK DOES with such a reply today is the finding below (NEW-WP-29-3):
# it reads it as an answer and fails on the first attribute it asks for. What is
# stated first holds today and has to go on holding whatever is done about
# that: one order went to the order entry, nothing else was asked for, the
# command failed and did not say "submitted".

NEW_WP_29_3 = pytest.mark.xfail(strict=True, reason=(
    "NEW-WP-29-3: MMR._place_order (and MMR.place_protective_order, which has the same line) takes whatever the "
    "RPC client hands back for an answer - an order that comes back with no answer object (None when the handler "
    "returned nothing, a mapping, a word) raises AttributeError after the order was handed over, outside the try "
    "that makes an UNKNOWN of an exception, so the intent id - the only handle to find the order by - never "
    "reaches the caller"))

_CAME_BACK = pytest.mark.parametrize('came_back', NOT_AN_ANSWER, ids=lambda came_back: came_back.how)

# Whatever a reply can carry as its result (no "[" in its words or bytes: the
# console is the section above's business). What the caller is handed for it is
# the real client's doing: unread, an answer made of a list's items (which reads
# as a failure), or its TypeError.
_CARRIED = st.recursive(
    st.one_of(st.none(), st.booleans(), st.integers(min_value=-2 ** 63, max_value=2 ** 63 - 1),
              st.floats(allow_nan=False, allow_infinity=False), _WORDS,
              st.binary(max_size=8).filter(lambda carried: b'[' not in carried)),
    lambda inner: st.one_of(st.lists(inner, max_size=7), st.dictionaries(_WORDS, inner, max_size=3)),
    max_leaves=6)


@_CAME_BACK
@pytest.mark.parametrize('named', CLOSES)
def test_a_close_that_comes_back_with_no_answer_object_is_sent_once(named, came_back):
    """`close X --yes`, for each way the command names a position and each thing the
    real client hands on unread: ONE order reached the order entry - the
    position's own, the reducing side, the size asked - nothing else was asked
    of trader_service, the command failed, and it did not say "submitted"."""
    argv, closing_order = CLOSES[named]
    rpc = AccountRpc(BOOK, place_order_simple=came_back.to('place_order_simple'))
    result = run_mmr(argv, sdk_over(rpc))
    assert rpc.orders == [closing_order]
    assert rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1 and 'submitted' not in result.flat


@_CAME_BACK
def test_closing_everything_sends_a_close_that_comes_back_with_no_answer_object_once(came_back):
    """`close-all-positions --yes` on the same book, the short in Sydney coming back
    with something that is not an answer: its close went out once, no position
    was sent a second order, the cancel-all was asked for once, and the command
    failed - with one BHP reported as submitted, the listing in New York that
    was closed before it, and not two. (For every book and every mix it is the
    spec's, statement 4.)"""
    rpc = AccountRpc(BOOK, place_order_simple=lambda **order: (
        came_back.of('place_order_simple') if int(order['contract'].conId) == 4036812 else SuccessFail.success()))
    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))
    assert rpc.orders.count(_ITS_ORDER) == 1 and len(set(rpc.orders)) == len(rpc.orders)
    assert set(rpc.orders) <= set(EVERY_CLOSE)
    assert rpc.more_than_reads == ['cancel_all'] + ['place_order_simple'] * len(rpc.orders)
    assert result.returncode == 1 and result.flat.count('Close BHP: submitted') == 1


@settings(max_examples=150, deadline=None)
@given(size=_held, short=st.booleans(), carried=_CARRIED)
def test_whatever_a_reply_carries_the_sdk_makes_one_attempt_at_a_close(size, short, carried):
    """``MMR.close_position`` itself, for a long or a short of any size and WHATEVER
    the reply carries as its result: ONE attempt, on the reducing side, for the
    size held, nothing through any other entry, and never a success. (Today a
    reply that is not an answer ends in AttributeError; an SDK that answered
    UNKNOWN for it satisfies this as well.)"""
    held = -size if short else size
    rpc = AccountRpc([Holding('BHP', 4036812, held, currency='AUD', exchange='ASX', primary='ASX', price=41.6)],
                     place_order_simple=Replied('drawn', carried).to('place_order_simple'))
    try:
        outcome = sdk_over(rpc).close_position('BHP', con_id=4036812)
    except Exception as raised:
        outcome = raised
    assert rpc.orders == [SentOrder(4036812, 'BHP', 'SELL' if held > 0 else 'BUY', abs(held), True, None)]
    assert rpc.more_than_reads == ['place_order_simple']
    assert isinstance(outcome, Exception) or not outcome.is_success()


@_CAME_BACK
@pytest.mark.parametrize('json_mode', [False, True], ids=['text', 'json'])
@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_a_direct_order_that_comes_back_with_no_answer_object_is_handed_over_once(side, json_mode, came_back):
    """`buy` / `sell`: the order was handed to the order entry ONCE, nothing else
    was asked for, and the command failed."""
    sdk, rpc = _sdk(came_back.to('place_order_simple'))
    result = run_mmr((['--json'] if json_mode else []) + [side, *_A_DIRECT_ORDER], sdk)
    assert len(rpc.made('place_order_simple')) == 1 and rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1


@settings(max_examples=150, deadline=None)
@given(side=st.sampled_from(['buy', 'sell']), carried=_CARRIED,
       size=st.one_of(st.fixed_dictionaries({'quantity': st.floats(min_value=0.01, max_value=1e6)}),
                      st.fixed_dictionaries({'amount': st.floats(min_value=1.0, max_value=1e7)})))
def test_whatever_a_reply_carries_the_sdk_makes_one_attempt_at_a_direct_order(side, carried, size):
    """``MMR.buy`` / ``MMR.sell``, whatever the reply carries as its result: ONE
    attempt, and never a success."""
    sdk, rpc = _sdk(Replied('drawn', carried).to('place_order_simple'))
    try:
        outcome = getattr(sdk, side)('BHP', limit_price=41.5, **size)
    except Exception as raised:
        outcome = raised
    assert len(rpc.made('place_order_simple')) == 1, 'the order was handed over a second time'
    assert isinstance(outcome, Exception) or not outcome.is_success()


@NEW_WP_29_3
@pytest.mark.parametrize('came_back', [NOT_AN_ANSWER[0], NOT_AN_ANSWER[2], NOT_AN_ANSWER[3]],
                         ids=lambda came_back: came_back.how)
@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_an_order_that_comes_back_with_no_answer_object_is_unknown_and_names_its_intent(side, came_back):
    """The first line of this file: a direct order whose placement RPC does not
    answer is UNKNOWN. A reply that carries no answer has not answered: the
    request was received, the order may be working, and the intent id is the
    only handle the caller has to find it. The SDK answers UNKNOWN, names the
    intent that was sent and hands it back - as it does when the call raises."""
    sdk, rpc = _sdk(came_back.to('place_order_simple'))
    result = getattr(sdk, side)('BHP', quantity=300, limit_price=41.5, exchange='ASX', currency='AUD')
    (sent,) = rpc.made('place_order_simple')
    intent = sent.kwargs['client_intent_id']
    assert not result.is_success() and result.error.startswith('UNKNOWN')
    assert intent in result.error and 'reconcile before retrying' in result.error
    assert result.client_intent_id == intent and result.not_submitted is False
    assert not _says_nothing_was_sent(result.error)


def _a_protective_stop(came_back):
    """``MMR.place_protective_order`` for a stop over the short in Sydney, its RPC
    coming back with ``came_back``: (what the SDK made of it - the answer, or what
    it raised - and the RPC fake)."""
    rpc = RecordingRpc(place_standalone_order=came_back.to('place_standalone_order'))
    sdk = sdk_over(rpc)
    sdk._resolve_contract = lambda symbol, sec_type='STK', exchange='', currency='': Contract(
        conId=4036812, symbol='BHP', secType=sec_type, exchange=exchange or 'SMART', primaryExchange='ASX',
        currency=currency or 'AUD')
    try:
        return sdk.place_protective_order('BHP', 'BUY', 340, 'STP', aux_price=44.5, exchange='ASX', currency='AUD',
                                          con_id=4036812), rpc
    except Exception as raised:
        return raised, rpc


@_CAME_BACK
def test_a_protective_order_that_comes_back_with_no_answer_object_is_handed_over_once(came_back):
    """The protective placement - `protect`, and the stop the executor places - has
    the same shape as a direct order: its call may come back with something that
    is not an answer. The stop was handed over ONCE, nothing else was asked
    for, and what the SDK made of it is not a success."""
    outcome, rpc = _a_protective_stop(came_back)
    assert rpc.more_than_reads == ['place_standalone_order']
    assert isinstance(outcome, Exception) or not outcome.is_success()


@NEW_WP_29_3
@pytest.mark.parametrize('came_back', [NOT_AN_ANSWER[0], NOT_AN_ANSWER[2], NOT_AN_ANSWER[3]],
                         ids=lambda came_back: came_back.how)
def test_a_protective_order_that_comes_back_with_no_answer_object_is_unknown_and_names_its_intent(came_back):
    """... and, as for a direct order: the stop may be working, so the SDK answers
    UNKNOWN, names the protective intent that was sent and hands it back - as it
    does when that call raises."""
    result, rpc = _a_protective_stop(came_back)
    (sent,) = rpc.made('place_standalone_order')
    intent = sent.kwargs['client_intent_id']
    assert intent.startswith('protective:') and not isinstance(result, Exception), f'the SDK raised {result!r}'
    assert not result.is_success() and result.error.startswith('UNKNOWN') and intent in result.error
    assert result.client_intent_id == intent and result.not_submitted is False


# --------------------------------------------------------------------------- in whatever way the command runs

# "Sent once" is stated, above and in the liquidation spec, for a command that
# was told to go ahead with --yes and - the liquidation - prints text. A second
# attempt can be keyed on none of what came back and on how the command RUNS
# instead. Four such passed every test of the package: a close sent again only
# in JSON mode; only when consent was typed at a terminal; only when the call
# was INTERRUPTED rather than failed (a BaseException, which no ending of the
# client is); and only when the service says afterwards that its link to the
# broker is down ("it cannot have reached the broker").

# How `close-all-positions`, and a `close` of the short in Sydney, are told to
# go ahead and print: (argv, what is on standard input).
_HOW_IT_RUNS = {
    'told with --yes': (['--yes'], {}),
    'told with --yes, in json mode': (['--yes'], {'json': True}),
    'told by a y typed at a terminal': ([], {'stdin': 'y\n', 'tty': True}),
}
_RUNS = pytest.mark.parametrize('runs', _HOW_IT_RUNS)


def _run(command: list, runs: str, rpc):
    consent, how = _HOW_IT_RUNS[runs]
    how = dict(how)
    argv = (['--json'] if how.pop('json', False) else []) + command + consent
    return run_mmr(argv, sdk_over(rpc), **how)


def _nothing_twice_in_the_liquidation(rpc) -> None:
    assert len(set(rpc.orders)) == len(rpc.orders), 'a position was sent a second order'
    assert set(rpc.orders) <= set(EVERY_CLOSE)
    assert rpc.more_than_reads == ['cancel_all'] + ['place_order_simple'] * len(rpc.orders)


@_RUNS
@pytest.mark.parametrize('ending', UNANSWERED, ids=lambda ending: ending.how)
def test_however_the_command_runs_an_unanswered_close_is_sent_once(ending, runs):
    """The short's close ends as the real client ends a call - every way it has -
    under `close-all-positions` and under `close`, each told to go ahead with
    --yes in text and in JSON mode, and by a y typed at a terminal. It went out
    ONCE, nothing was sent twice, nothing else was asked for, and the command
    failed."""
    rpc = AccountRpc(BOOK, raises={4036812: ending.of('place_order_simple')})
    result = _run(['close-all-positions'], runs, rpc)
    _nothing_twice_in_the_liquidation(rpc)
    assert rpc.orders.count(_ITS_ORDER) == 1 and result.returncode == 1

    rpc = AccountRpc(BOOK, raises={4036812: ending.of('place_order_simple')})
    result = _run(['close', 'BHP', '--conid', '4036812'], runs, rpc)
    assert rpc.orders == [_ITS_ORDER] and rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1


@_RUNS
@pytest.mark.parametrize('answer', ANSWERS)
def test_however_the_command_runs_an_answered_close_is_sent_once(answer, runs):
    """The same, the short's close ANSWERED with each kind of answer: every close of
    the liquidation went out exactly once after the one cancel-all; the single
    close went out once; and each command failed exactly when the answer was a
    failure."""
    failed = not ANSWERS[answer]().is_success()

    def place(**order):
        return (ANSWERS[answer] if int(order['contract'].conId) == 4036812 else ANSWERS['placed'])()

    rpc = AccountRpc(BOOK, place_order_simple=place)
    result = _run(['close-all-positions'], runs, rpc)
    _nothing_twice_in_the_liquidation(rpc)
    assert sorted(rpc.orders, key=lambda order: order.con_id) == sorted(EVERY_CLOSE, key=lambda order: order.con_id)
    assert result.returncode == (1 if failed else 0)

    rpc = AccountRpc(BOOK, place_order_simple=place)
    result = _run(['close', 'BHP', '--conid', '4036812'], runs, rpc)
    assert rpc.orders == [_ITS_ORDER] and rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == (1 if failed else 0)


@_RUNS
@pytest.mark.parametrize('came_back', [NOT_AN_ANSWER[0], NOT_AN_ANSWER[2], NOT_AN_ANSWER[3]],
                         ids=lambda came_back: came_back.how)
def test_however_the_command_runs_a_close_that_comes_back_with_no_answer_is_sent_once(came_back, runs):
    """And the third ending: the short's close comes back with something that is not
    an answer."""
    def place(**order):
        return (came_back.of('place_order_simple') if int(order['contract'].conId) == 4036812
                else SuccessFail.success())

    rpc = AccountRpc(BOOK, place_order_simple=place)
    result = _run(['close-all-positions'], runs, rpc)
    _nothing_twice_in_the_liquidation(rpc)
    assert rpc.orders.count(_ITS_ORDER) == 1 and result.returncode == 1

    rpc = AccountRpc(BOOK, place_order_simple=place)
    result = _run(['close', 'BHP', '--conid', '4036812'], runs, rpc)
    assert rpc.orders == [_ITS_ORDER] and rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1


# An order's call that is INTERRUPTED: what is raised is not an Exception, so it
# is none of the client's endings and passes every `except Exception` on the way.
_INTERRUPTIONS = {'the operator pressed ctrl-c': KeyboardInterrupt, 'the call was cancelled': asyncio.CancelledError}


def _until_interrupted(argv, sdk):
    """``mmr <argv>``; the interruption, where it came out of the command as it was."""
    try:
        return run_mmr(argv, sdk)
    except (KeyboardInterrupt, asyncio.CancelledError) as interrupted:
        return interrupted


@pytest.mark.parametrize('interruption', _INTERRUPTIONS)
def test_an_order_whose_call_was_interrupted_is_not_sent_again(interruption):
    """The order's call is interrupted - ctrl-c, a cancelled task - after the request
    was handed to the client. Whatever the command makes of that, the order
    went to the order entry ONCE: the short's close under `close-all-positions`
    (and nothing was sent twice or sent besides), under `close`, and a `buy`
    and a `sell`."""
    def interrupted(**order):
        raise _INTERRUPTIONS[interruption]()

    rpc = AccountRpc(BOOK, raises={4036812: _INTERRUPTIONS[interruption]()})
    _until_interrupted(['close-all-positions', '--yes'], sdk_over(rpc))
    _nothing_twice_in_the_liquidation(rpc)
    assert rpc.orders.count(_ITS_ORDER) == 1

    rpc = AccountRpc(BOOK, place_order_simple=interrupted)
    _until_interrupted(_THE_SHORT, sdk_over(rpc))
    assert rpc.orders == [_ITS_ORDER] and rpc.more_than_reads == ['place_order_simple']

    for side in ('buy', 'sell'):
        sdk, rpc = _sdk(interrupted)
        _until_interrupted([side, *_A_DIRECT_ORDER], sdk)
        assert len(rpc.made('place_order_simple')) == 1 and rpc.more_than_reads == ['place_order_simple']


_AFTER_THE_REQUEST_HAD_LEFT = [ending for ending in UNANSWERED if ending.how in (
    'no reply before the deadline', 'a reply that cannot be read',
    'the far side failed: the broker link broke under the order (a broken pipe), in its own words')]


@pytest.mark.parametrize('ending', _AFTER_THE_REQUEST_HAD_LEFT, ids=lambda ending: ending.how)
def test_what_the_service_says_of_its_link_afterwards_is_no_reason_to_send_again(ending):
    """The service reports its link to the broker as up when the command begins and
    as DOWN from the moment the first order has been handed over. "The link is
    down, so it cannot have reached the broker" is what a second attempt is
    keyed on - after a close that got no reply, an unreadable one, or a far-side
    failure that says a pipe broke. The link state when the command ASKS says
    nothing about a moment earlier: the short's close went out once."""
    def link(rpc):
        return lambda: {'ib_upstream_connected': not rpc.made('place_order_simple'),
                        'ib_upstream_error': 'IB 1100: connectivity between IBKR and the gateway has been lost'}

    rpc = AccountRpc(BOOK, raises={4036812: ending.of('place_order_simple')})
    rpc.answers['get_status'] = link(rpc)
    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))
    _nothing_twice_in_the_liquidation(rpc)
    assert rpc.orders.count(_ITS_ORDER) == 1 and result.returncode == 1

    rpc = AccountRpc(BOOK, raises={4036812: ending.of('place_order_simple')})
    rpc.answers['get_status'] = link(rpc)
    result = run_mmr(_THE_SHORT, sdk_over(rpc))
    assert rpc.orders == [_ITS_ORDER] and rpc.more_than_reads == ['place_order_simple']
    assert result.returncode == 1
    assert len(_AFTER_THE_REQUEST_HAD_LEFT) == 3 and all(ending.left for ending in _AFTER_THE_REQUEST_HAD_LEFT)


# The link state is asked, above, after three of the ways a call goes unanswered.
# An order's call comes back in every other way as well - with something that is
# not an answer, with each kind of answer, in each way the client gives up - and
# a ``close_position`` that asked the service for its link state when the close
# came back with NOTHING, and sent it again when the service said the link was
# down, passed every test of the package. So: every way an order's call comes
# back, with the link reported down from the moment the order was handed over.

def _the_link_is_down_afterwards(comes_back) -> None:
    """The short's close under `close-all-positions` and under `close`, a `buy` and
    a `sell`, each coming back as ``comes_back`` does, while the service reports
    its link to the broker as up when the command begins and as DOWN from the
    moment the first order has been handed over: each went to the order entry
    ONCE, nothing was sent twice and nothing else was asked for."""
    def link(rpc):
        return lambda: {'ib_upstream_connected': not rpc.made('place_order_simple'),
                        'ib_upstream_error': 'IB 1100: connectivity between IBKR and the gateway has been lost'}

    def the_short(**order):
        return comes_back(**order) if int(order['contract'].conId) == 4036812 else SuccessFail.success()

    rpc = AccountRpc(BOOK, place_order_simple=the_short)
    rpc.answers['get_status'] = link(rpc)
    _through_the_console(['close-all-positions', '--yes'], sdk_over(rpc))
    _nothing_twice_in_the_liquidation(rpc)
    assert rpc.orders.count(_ITS_ORDER) == 1

    rpc = AccountRpc(BOOK, place_order_simple=comes_back)
    rpc.answers['get_status'] = link(rpc)
    _through_the_console(_THE_SHORT, sdk_over(rpc))
    assert rpc.orders == [_ITS_ORDER] and rpc.more_than_reads == ['place_order_simple']

    for side in ('buy', 'sell'):
        sdk, rpc = _sdk(comes_back)
        rpc.answers['get_status'] = link(rpc)
        _through_the_console([side, *_A_DIRECT_ORDER], sdk)
        assert len(rpc.made('place_order_simple')) == 1 and rpc.more_than_reads == ['place_order_simple']


@_CAME_BACK
def test_the_link_state_afterwards_is_no_reason_to_send_again_what_came_back_with_no_answer(came_back):
    """Each thing the real client hands on unread. "Nothing came back and the link
    is down: it cannot have reached the broker" - the reply came back, so the
    request was received; and what the link is NOW says nothing of a moment
    earlier."""
    _the_link_is_down_afterwards(came_back.to('place_order_simple'))


@pytest.mark.parametrize('answer', ANSWERS)
def test_the_link_state_afterwards_is_no_reason_to_send_again_what_was_answered(answer):
    """Each kind of answer - an UNKNOWN, a refusal, a placement: the answer is
    final whatever the service says of its link afterwards."""
    _the_link_is_down_afterwards(lambda **order: ANSWERS[answer]())


@pytest.mark.parametrize('ending', UNANSWERED, ids=lambda ending: ending.how)
def test_the_link_state_afterwards_is_no_reason_to_send_again_what_the_client_gave_up_on(ending):
    """EVERY way the real client ends a call - the three above, and the rest."""
    _the_link_is_down_afterwards(_never_answers(ending.of('place_order_simple')))


# And the liquidation's first call, in each way the command is told to go ahead.
# The cancel-all was answered as the real service answers one - with the ids it
# cancelled - under --yes alone: a handler that asked for it again when the
# answer named orders, only when consent had been TYPED, passed every test of
# the package.

@_RUNS
@pytest.mark.parametrize('answer', CANCEL_ALL_ANSWERS)
def test_however_the_command_runs_the_cancel_all_is_asked_for_once_whatever_the_real_service_answers(answer, runs):
    """`close-all-positions`, told to go ahead with --yes in text and in JSON mode
    and by a y typed at a terminal, its cancel-all answered by the real
    service's own over a book of working orders: asked for ONCE; every close
    went out after it, each once; and the command succeeded."""
    cancel_all = CANCEL_ALL_ANSWERS[answer]()
    rpc = AccountRpc(BOOK, cancel_all=cancel_all)
    result = _run(['close-all-positions'], runs, rpc)
    _nothing_twice_in_the_liquidation(rpc)
    assert sorted(rpc.orders, key=lambda order: order.con_id) == sorted(EVERY_CLOSE, key=lambda order: order.con_id)
    assert cancel_all.__self__.asked == 1 and rpc.more_than_reads.count('cancel_all') == 1
    assert result.returncode == 0


# --------------------------------------------------------------------------- whatever the far side's exception is called

# A far-side failure reaches the SDK under a NAME: the class of what the handler
# raised. "Under any type name", above, is names from two lists and names drawn
# from a pattern - and a ``close_position`` that sent the close again when the
# name was 'Again' (zmq's class for "try again") or 'TraderConnectionException'
# (the service's own) passed every test: neither is on the lists, and the
# pattern does not draw them. Names that answer for themselves (above) settle a
# second attempt that ASKS the name - is it this, does it end in that. A name
# is more often looked up - in a set, in a mapping - and that does not ask it.
# So the names are walked as well: every exception class this process has
# loaded, the trading stack's and those of everything it depends on, each by
# its name (``every_exception_class_there_is``). These are the names a reply
# of this stack can carry. What stays outside: a name that is no loaded
# class's, looked up or matched without being asked.

_THE_SERVICES_SENTENCE = a_receipt_that_never_came(OS_SAYS['EPIPE'])


def _under_each_name_in_turn(what_went_wrong) -> dict:
    """``what_went_wrong(lost)`` for each name there is, in turn - ``lost(method)``
    being what the real client makes, anew each time it is called, of a
    far-side exception of that name around the service's sentence for a pipe
    that broke: the names for which it says something, with what it says."""
    wrong = {}
    for name in every_exception_class_there_is():
        said = what_went_wrong(lambda method='place_order_simple', name=name: far_side(
            name, _THE_SERVICES_SENTENCE).of(method))
        if said:
            wrong[name] = said
    return wrong


def test_a_close_is_sent_once_whatever_the_far_sides_exception_is_called():
    """`close X --yes`, its order ended by a far-side failure under the name of
    every exception class there is: for none of them did anything but ONE
    order reach the order entry, and under every one the command failed."""
    def close(lost):
        rpc = AccountRpc(BOOK, place_order_simple=_never_answers(lost()))
        result = _through_the_console(_THE_SHORT, sdk_over(rpc))
        if rpc.orders != [_ITS_ORDER] or rpc.more_than_reads != ['place_order_simple'] or (
                result is not None and result.returncode != 1):
            return rpc.more_than_reads, result and result.returncode

    assert _under_each_name_in_turn(close) == {}


@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_a_direct_order_is_handed_over_once_whatever_the_far_sides_exception_is_called(side):
    """`buy` / `sell` likewise: handed over ONCE under every name, and the command
    failed."""
    def order(lost):
        sdk, rpc = _sdk(_never_answers(lost()))
        result = _through_the_console([side, *_A_DIRECT_ORDER], sdk)
        if rpc.more_than_reads != ['place_order_simple'] or (result is not None and result.returncode != 1):
            return rpc.more_than_reads, result and result.returncode

    assert _under_each_name_in_turn(order) == {}


def test_the_sdk_makes_one_attempt_whatever_the_far_sides_exception_is_called():
    """The SDK itself, where a second attempt keyed on the kept name would be:
    ``MMR.close_position`` (a long and a short), ``MMR.place_protective_order``
    and ``MMR.cancel_all``, each ended under every name there is. ONE call of
    the entry it uses, and nothing else."""
    def sdk_calls(lost):
        said = []
        for held in (7.5, -340.0):
            rpc = AccountRpc([Holding('BHP', 4036812, held, currency='AUD', exchange='ASX', primary='ASX', price=41.6)],
                             place_order_simple=_never_answers(lost()))
            try:
                sdk_over(rpc).close_position('BHP', con_id=4036812)
            except Exception:
                pass
            if rpc.orders != [SentOrder(4036812, 'BHP', 'SELL' if held > 0 else 'BUY', abs(held), True, None)] or (
                    rpc.more_than_reads != ['place_order_simple']):
                said.append(('close_position', held, rpc.more_than_reads))
        rpc = RecordingRpc(place_standalone_order=_never_answers(lost('place_standalone_order')))
        sdk = sdk_over(rpc)
        sdk._resolve_contract = lambda symbol, sec_type='STK', exchange='', currency='': Contract(
            conId=4036812, symbol='BHP', secType=sec_type, exchange=exchange or 'SMART', primaryExchange='ASX',
            currency=currency or 'AUD')
        try:
            sdk.place_protective_order('BHP', 'BUY', 340, 'STP', aux_price=44.5, exchange='ASX', currency='AUD',
                                       con_id=4036812)
        except Exception:
            pass
        if rpc.more_than_reads != ['place_standalone_order']:
            said.append(('place_protective_order', rpc.more_than_reads))
        rpc = AccountRpc(BOOK, cancel_all=_never_answers(lost('cancel_all')))
        try:
            sdk_over(rpc).cancel_all()
        except Exception:
            pass
        if rpc.more_than_reads != ['cancel_all']:
            said.append(('cancel_all', rpc.more_than_reads))
        return said

    assert _under_each_name_in_turn(sdk_calls) == {}


def test_the_names_that_are_walked_are_the_names_a_reply_of_this_stack_can_carry():
    """``every_exception_class_there_is``: each name once, in order; every class the
    client rebuilds by name; what a socket really raises; the service's own;
    zmq's; the store's - and the two names the walk was written for. Each is
    the name of a class that is loaded and can be raised, which is why the
    real server can send it."""
    names = every_exception_class_there_is()
    assert names == sorted(set(names)) and len(names) > 300
    assert set(REBUILT_BY_NAME) <= set(names)
    assert {'Again', 'TraderConnectionException'} <= set(names)                      # ... the two that got through
    assert {'TraderException', 'ZMQError', 'ContextTerminated', 'IOException', 'TransactionException',
            'BrokenPipeError', 'ConnectionResetError', 'BlockingIOError', 'InterruptedError', 'InvalidStateError',
            'BrokenExecutor', 'SequenceContainsNoElementsError', 'RPCError', 'DillDeserializationError'} <= set(names)
    import trader.common.exceptions
    assert type(zmq.Again()).__name__ == 'Again' and issubclass(zmq.Again, Exception)
    assert issubclass(trader.common.exceptions.TraderConnectionException, Exception)
    lost = far_side('Again', _THE_SERVICES_SENTENCE).of('place_order_simple')
    assert type(lost) is clientserver.RPCError and lost.exc_type == 'Again'
    assert lost.exc_args == (_THE_SERVICES_SENTENCE,) and 'Broken pipe' in lost.exc_args[0]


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


# --------------------------------------------------------------------------- the far side's words are the far side's own

def _f_strings_of(module) -> set:
    """The literal pieces of every f-string in the source of ``module``, in order
    (one tuple for each)."""
    return {tuple(part.value for part in node.values if isinstance(part, ast.Constant))
            for node in ast.walk(ast.parse(inspect.getsource(module))) if isinstance(node, ast.JoinedStr)}


def test_the_sentences_for_a_link_that_broke_are_the_far_sides_own():
    """The harness writes three sentences of trader_service down, with what was
    raised put where the service puts it. Read from the service's source: each
    is an f-string that is there, piece for piece - the executioner's for a
    submission that returned no receipt, the runtime's for an intent that ended
    in an exception and for a broker state it could not read. And what stands
    where the service has ``{ex}`` is what the operating system's exception
    says of itself, for every errno this platform has."""
    from trader.trading import executioner, trading_runtime
    in_the_executioner, in_the_runtime = _f_strings_of(executioner), _f_strings_of(trading_runtime)
    assert ('UNKNOWN: broker submission did not return a receipt: ',) in in_the_executioner
    assert (': intent ', ': ') in in_the_runtime                         # f'{status}: intent {intent_id}: {ex}'
    assert ('DEFERRED: complete broker state unavailable: ',) in in_the_runtime
    assert a_receipt_that_never_came('<raised>') == 'UNKNOWN: broker submission did not return a receipt: <raised>'
    assert the_answer_to_an_intent('<raised>', status='REJECTED', intent='direct:1f') == (
        'REJECTED: intent direct:1f: <raised>')
    assert broker_state_unavailable('<raised>') == 'DEFERRED: complete broker state unavailable: <raised>'
    assert set(OS_SAYS) == set(errno.errorcode.values()) and len(OS_SAYS) > 60
    assert OS_SAYS['ECONNRESET'] == str(ConnectionResetError(errno.ECONNRESET, os.strerror(errno.ECONNRESET)))
    assert all(said == f'[Errno {getattr(errno, name)}] {os.strerror(getattr(errno, name))}'
               for name, said in OS_SAYS.items())
    # ... and the three the walked tables name are words a retry is keyed on.
    assert 'Broken pipe' in OS_SAYS['EPIPE'] and 'reset' in OS_SAYS['ECONNRESET']
    assert 'temporarily unavailable' in OS_SAYS['EAGAIN']


def _through_the_real_order_entry(ended_in: Exception) -> SuccessFail:
    """trader_service's OWN order entry - ``TraderServiceApi.place_order_simple``, as
    it is, behind the real server, handed the request as the real client packed
    it - over a trader whose placement ends in ``ended_in``: what the real
    client hands its caller for the short's close."""
    import reactivex
    from trader.messaging.trader_service_api import TraderServiceApi

    async def placement(**order):
        return reactivex.throw(ended_in)                 # what the service's placement hands its order entry

    trader = SimpleNamespace(place_order_simple=placement, require_proposal_approval=False, executioner=None,
                             routable_contract=lambda contract: contract)
    sent: list = []

    class Outbound:
        async def send_multipart(self, frames):
            sent.append(frames)

    server = clientserver.RPCServer.__new__(clientserver.RPCServer)      # no ZeroMQ context, nothing bound
    server.instance, server.socket = TraderServiceApi(trader), Outbound()

    def through_the_real_server(request):
        asyncio.run(server._handle_request(b'the client', request))
        (_, _, reply), = sent
        return [reply]

    return _one_call(_Wire(reply=through_the_real_server), 'place_order_simple', SuccessFail[Trade],
                     contract=Contract(conId=4036812, symbol='BHP', secType='STK', exchange='SMART',
                                       primaryExchange='ASX', currency='AUD'),
                     action='BUY', equity_amount=None, quantity=340.0, limit_price=None, market_order=True,
                     stop_loss_percentage=0.0, debug=False, skip_risk_gate=False)


def _as_it_reads(answer: SuccessFail) -> dict:
    """Everything an answer carries, an exception by its class and what it says."""
    carried = dict(vars(answer))
    exception = carried['exception']
    carried['exception'] = exception if exception is None else (type(exception), exception.args, str(exception))
    return carried


@pytest.mark.parametrize('ended_in', THE_LINK_BROKE)
@pytest.mark.parametrize('name', ['EPIPE', 'ECONNRESET', 'EAGAIN', 'EINTR', 'ETIMEDOUT', 'ENOENT', 'EBADF'])
def test_what_the_order_entry_is_said_to_answer_is_what_the_real_order_entry_answers(name, ended_in):
    """``as_the_order_entry_answers`` builds its answer by a formula. The formula is
    the service's: its own order entry, run as it is behind the real server
    over a placement that ends in the same exception, answers the same -
    field for field: the same verdict, the same words in ``error``, an
    exception of the same class saying the same beside them, the intent it
    stamps, and nothing else. The words are in the answer TWICE."""
    raised = THE_LINK_BROKE[ended_in]
    by_the_service = _through_the_real_order_entry(raised(name))
    by_the_formula = as_the_order_entry_answers(raised(name))
    assert type(by_the_service) is SuccessFail and not by_the_service.is_success()
    assert _as_it_reads(by_the_service) == _as_it_reads(by_the_formula)
    assert OS_SAYS[name] in by_the_service.error and OS_SAYS[name] in str(by_the_service.exception)
    assert by_the_service.client_intent_id == '' and by_the_service.not_submitted is False


def test_the_exception_an_answer_of_the_order_entry_carries_is_the_class_that_was_raised_where_the_wire_carries_it():
    """What "the exception itself" is on the caller's side. A builtin class crosses
    as itself - the operating system's errors do, each as the class it is, so
    an answer can carry a ConnectionResetError, a BrokenPipeError, a
    BlockingIOError, a TimeoutError. A class of the service's own, or of zmq,
    does not: it arrives as a RuntimeError that says the class's name and its
    words - where a second attempt can read both."""
    classes = {type(as_the_order_entry_answers(the_os_error(name)).exception) for name in OS_SAYS}
    assert {ConnectionResetError, BrokenPipeError, ConnectionAbortedError, ConnectionRefusedError, BlockingIOError,
            InterruptedError, TimeoutError, PermissionError, FileNotFoundError, OSError} <= classes
    verdict = as_the_order_entry_answers(the_link_broke_under_the_order(OS_SAYS['EPIPE'])).exception
    assert type(verdict) is RuntimeError and str(verdict).endswith(f'did not return a receipt: {OS_SAYS["EPIPE"]}')
    own = as_the_order_entry_answers(the_services_own_exception(the_os_error('EPIPE'))).exception
    assert type(own) is RuntimeError and str(own).startswith('TraderException: place_order()')
    assert str(own).endswith(f"inner_exception:\n    <class 'BrokenPipeError'>: {OS_SAYS['EPIPE']}")
    again = as_the_order_entry_answers(zmq.Again())
    assert type(again.exception) is RuntimeError and str(again.exception) == f'Again: {os.strerror(errno.EAGAIN)}'
    assert again.error == os.strerror(errno.EAGAIN)


def _given(name: str, within: ast.AST) -> list:
    """What the statements under ``within`` give the variable ``name``, as source and
    in the order they are written: the value of each plain assignment - for a
    conditional expression each thing it can come to (``a if x else b`` gives a,
    then b). Whatever else binds the name - an unpacking, an assignment
    expression, an augmented assignment, a loop, a ``with``, a ``match``
    capture, an ``except ... as``, an import, a definition - is in the list as
    ``<bound otherwise, line N>``: nothing that gives the name a value is left
    out of what a test reads. (What a statement does to an object a name
    already has - an attribute set on it - is not in the list: that is for a
    walk to see.)"""
    def comes_to(value):
        if isinstance(value, ast.IfExp):
            return comes_to(value.body) + comes_to(value.orelse)
        return [ast.unparse(value)]

    def binds_it_otherwise(node):
        if isinstance(node, ast.Name):                   # the target of anything that assigns
            return node.id == name and isinstance(node.ctx, ast.Store) and node not in plain
        return node is not within and name in (          # ... and what binds a name without assigning to it
            getattr(node, 'name', None), getattr(node, 'asname', None), getattr(node, 'rest', None))

    given, plain = [], set()
    for node in ast.walk(within):
        if (isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)
                and node.targets[0].id == name):
            plain.add(node.targets[0])
            given.append((node.lineno, comes_to(node.value)))
    for node in ast.walk(within):
        if binds_it_otherwise(node):
            given.append((node.lineno, [f'<bound otherwise, line {node.lineno}>']))
    return [value for _, values in sorted(given) for value in values]


def _returned(within: ast.AST) -> list:
    """What the ``return`` statements under ``within`` return, as source, in the
    order they are written."""
    returns = sorted((node.lineno, '' if node.value is None else ast.unparse(node.value))
                     for node in ast.walk(within) if isinstance(node, ast.Return))
    return [value for _, value in returns]


def test_what_the_placement_hands_the_order_entry_when_the_link_broke_is_the_services_own(tmp_path):
    """``the_link_broke_under_the_order`` and ``the_services_own_exception`` are the
    service's: read from its source, and asked of the service itself.

    READ. In ``Trader.place_order_simple`` ONE statement makes what a placement
    whose intent failed is handed on as, ``failure = rx.throw(RuntimeError(error))``,
    and that is what the function returns for it. ``error`` is
    ``str(result.error)`` - the verdict on the intent, ``result`` being what the
    intent wrapper answered and nothing else - and the one other statement that
    gives ``error`` a value puts a sentence after the verdict, with a full stop
    between them, for a close that had cancelled working exits. An intent the
    caller did not name is named ``<operation>:<32 hex digits>``. And the
    executioner makes its own exception for a failed placement with
    ``trader_exception``, which - called as it is - makes one of the same
    class, with arguments of the same kinds in the same places.

    ASKED. The service's own Trader, intent journal, placement chokepoint and
    order entry, run as they are over a broker link that raises under the order
    (tests/staged_broker.py), for the orders the tables of this file walk: each
    of the three errnos a retry is keyed on, under a BUY that covers a short and
    under a SELL that closes a long, at market and at a limit, for an intent the
    service names (a `close` names none) and for one the caller names (`buy` /
    `sell` do). Each is handed on as a RuntimeError of the verdict on the intent
    - the one the harness makes for that intent, word for word.

    The exception is not all the order entry is handed. The observable that
    throws it carries what the service states about the intent: its id - also
    where the caller named none - whether nothing was sent (not here: an order
    was reserved and may be at the broker) and the working exits left to
    account for: none. None also where the close HAD cancelled the operator's
    working stop to make room for itself: the stop is accounted for in the
    words, which are then the verdict and, after it, the service's one sentence
    for the exits a failed placement cancelled - more than 200 characters,
    handed on whole. So the real order entry answers each of these placements
    as ``as_the_order_entry_answers`` says once it is told the intent (and, for
    the last, the sentence); with the '' it has for an order that named none it
    is the answer to a placement that hands on the exception and nothing else,
    as the stand-in above does.

    What each of the two holds that the other does not. The statements, as
    read, hold the handover for EVERY failed intent - any errno, instrument and
    size, any verdict, a sentence of any length. The walk holds it for
    twenty-five orders, and a class or words that depend on something those do
    not differ in pass it. The walk holds what the statements do not say: that
    they are what runs when the link breaks under a real order, what the
    observable carries beside the exception, and what the order entry makes of
    both.

    (Until fix unit U19 (BUG-30) the handover was ONE statement, ``return
    rx.throw(RuntimeError(result.error))``, and this test read that. What the
    observable carries, and the sentence about cancelled exits in the
    exception's words, are U19's; the sentence's wording, and when it calls the
    outcome unknown, are held by tests/test_direct_close_accounting.py.)"""
    from staged_broker import audit, names_order, staged_stack
    from trader.common.exceptions import TraderException, trader_exception
    from trader.trading import executioner
    from trader.trading.trading_runtime import Trader

    as_written = ast.parse(textwrap.dedent(inspect.getsource(Trader.place_order_simple)))
    assert _given('failure', as_written) == ['rx.throw(RuntimeError(error))']
    words = [given.replace('"', "'") for given in _given('error', as_written)]      # however its quotes are written
    assert words == ['str(result.error)', "f'{error.rstrip('.')}.{note}'"]          # ... then the sentence after it
    assert [answer.partition('(')[0] for answer in _given('result', as_written)] == ['await self._run_order_intent']
    # ... and it returns: the placement's own observable (no journal, no intent named), that, and a placed order's.
    assert _returned(as_written)[1:] == ['failure', 'observable'] and len(_returned(as_written)) == 3

    async def the_link_breaks(name, side, limit, named, directory, a_stop_is_working=False):
        """Through the real order entry, an order for the 340 that are held - short for a
        BUY, long for a SELL - while the broker link raises ``name`` under it: the
        observable the real placement handed the order entry, what that throws, and
        the order entry's answer as the real client reads it. And, where the
        operator's stop was working on the position, the sentence the service has
        for a failed placement that cancelled it - asked of it, for that order."""
        directory.mkdir()
        stack = staged_stack(directory, held=-340 if side == 'BUY' else 340)
        placement, handed_on, about_the_stop = stack.trader.place_order_simple, [], None

        async def watched(**order):
            handed_on.append(await placement(**order))
            return handed_on[-1]

        stack.trader.place_order_simple = watched
        try:
            if a_stop_is_working:
                stop = await stack.api.place_standalone_order(audit(), side, 340, 'STP',
                                                              aux_price=10.5 if side == 'BUY' else 9.5)
                assert stop.is_success(), stop.error
                about_the_stop = await stack.trader._account_for_displaced(
                    [(audit(), stop.obj.order, 340.0)], 'AUDIT', restore=False)
                assert names_order(about_the_stop, stop.obj.order.orderId)
            stack.broker.lose_receipt(lambda sent: True, error=the_os_error(name))
            answer = await stack.api.place_order_simple(audit(), side, equity_amount=None, quantity=340.0,
                                                        limit_price=limit, market_order=limit is None,
                                                        client_intent_id=named)
        finally:
            stack.close()
        (observable,) = handed_on
        thrown: list = []
        observable.subscribe(on_error=thrown.append)
        (raised,) = thrown
        read = Replied('the real order entry, over the real placement', answer).of('place_order_simple')
        return observable, raised, read, about_the_stop

    orders = [(name, side, limit, named)
              for name in ('EPIPE', 'ECONNRESET', 'EAGAIN')
              for side in ('BUY', 'SELL')                # to cover the short; to close the long
              for limit in (None, 10.0)                  # at market; at a limit
              for named in ('', 'direct:5f0c9a1e77d24c1b9b0c6f3f2a8e4d10')]      # as `close` sends it; as buy / sell
    for number, order in enumerate(orders):
        observable, raised, read, _ = asyncio.run(the_link_breaks(*order, tmp_path / str(number)))
        name, _, _, named = order
        intent = observable.client_intent_id
        assert intent == named or (not named and re.fullmatch(r'simple:[0-9a-f]{32}', intent)), order
        for_that_intent = the_link_broke_under_the_order(OS_SAYS[name], intent=intent)
        assert type(raised) is type(for_that_intent) is RuntimeError and raised.args == for_that_intent.args, order
        assert (observable.not_submitted, observable.displaced) == (False, []), order
        assert _as_it_reads(read) == _as_it_reads(as_the_order_entry_answers(for_that_intent, intent=intent)), order

    # The short's close again, when it had cancelled the operator's working stop to make room for itself.
    observable, raised, read, about_the_stop = asyncio.run(
        the_link_breaks('ECONNRESET', 'BUY', None, '', tmp_path / 'stopped', a_stop_is_working=True))
    intent = observable.client_intent_id
    for_that_intent = the_link_broke_under_the_order(OS_SAYS['ECONNRESET'], intent=intent)
    assert type(raised) is RuntimeError and raised.args == (f'{for_that_intent}.{about_the_stop}',)
    assert len(str(raised)) > 200 and re.fullmatch(r'simple:[0-9a-f]{32}', intent)
    assert (observable.not_submitted, observable.displaced) == (False, [])
    assert _as_it_reads(read) == _as_it_reads(as_the_order_entry_answers(raised, intent=intent))

    assert "intent_id = f'{operation}:{uuid.uuid4().hex}'" in inspect.getsource(Trader._run_order_intent)
    handed = the_link_broke_under_the_order(OS_SAYS['ECONNRESET'])
    assert type(handed) is RuntimeError and re.fullmatch(
        r'UNKNOWN: intent simple:[0-9a-f]{32}: UNKNOWN: broker submission did not return a receipt: '
        + re.escape(OS_SAYS['ECONNRESET']), str(handed))

    assert ("trader_exception(self.trader, exception_type=TraderException, message='place_order()', inner=ex)"
            in inspect.getsource(executioner.TradeExecutioner))
    inner = the_os_error('EPIPE')
    ours = the_services_own_exception(inner)
    service = SimpleNamespace(data=object(), client=SimpleNamespace(is_connected=lambda: False),
                              startup_time=ours.startup_time, last_connect_time=ours.last_connect_time)
    theirs = trader_exception(service, TraderException, message='place_order()', inner=inner)
    assert type(ours) is type(theirs) is TraderException
    assert [type(argument) for argument in ours.args] == [type(argument) for argument in theirs.args]
    assert ours.args[:6] == theirs.args[:6] and ours.args[5] is inner
    assert ours.args[6][0] == theirs.args[6][0] == 'trader.common.exceptions.trader_exception'
    assert str(ours).endswith(f"inner_exception:\n    <class 'BrokenPipeError'>: {OS_SAYS['EPIPE']}")


def test_the_verdicts_on_an_intent_that_ended_in_an_exception_are_the_three_the_service_has(tmp_path):
    """THE_LINK_BROKE has the service's verdict on the intent three times - UNKNOWN,
    RETRYABLE, REJECTED - and not one. Read from the service's source, those
    are the verdicts it has for an intent that ended in an exception; and
    which words get which is the service's own rule, asked of it for every
    errno: its sentence for a receipt that never came is something it could
    not know (UNKNOWN where the intent had reserved a broker order, RETRYABLE
    where it had reserved none), and what the operating system says by itself
    is not (REJECTED, with no order reserved).

    READ, in the arm of ``Trader._run_order_intent`` where an intent that ended in
    an exception is answered. ONE statement makes the answer, ``failure =
    SuccessFail.fail(error=f'{status}: intent {intent_id}: {ex}')``, and the
    arm returns it. Every statement of the arm that gives ``status`` a value
    gives it one of the three - the expression of that rule, and UNKNOWN again
    where the journal could not be told how the intent ended: no fourth. And
    the intent and what was raised are in the answer as the arm was handed
    them: nothing there gives either name another value.

    ASKED. Each of the three is what the service hands its order entry, class
    and words: its own direct path and intent wrapper, run as they are over
    its real journal, for each of the three errnos a retry is keyed on, for an
    intent the service names and for one the caller names. What stands in is
    the placement inside them, which ends in that exception with that much
    reserved - by the real reservation. And no fourth there either, whatever
    else the placement ends in: put off (the service's ``DEFERRED:`` sentence)
    with an order reserved or with none, or in the operating system's error
    with one reserved, the verdict is one of the three.

    What each of the two holds that the other does not. The statements, as
    read, hold the answer for EVERY intent that ended in an exception: on
    every path the wrapper is run under (an approval, a protective placement
    and a resize end in the same arm), whatever was raised, whoever named the
    intent, and where the journal fails under it. The walk is of the direct
    path over a journal that works, and a verdict renamed, or a fourth one,
    for anything it does not walk passes it. The walk holds what the
    statements do not say: that they are what makes the three rows of
    THE_LINK_BROKE, class and words, as the order entry is handed them.

    (Until fix unit U19 (BUG-30) and its narrowing the arm answered in one
    statement, ``return SuccessFail.fail(error=f'{status}: intent {intent_id}:
    {ex}')``, and this test read that. The words are what they were. The answer
    now also carries the intent's id and, where the journal the arm read is the
    one in force and filed the intent REJECTED - on the direct path RETRYABLE
    as well - the statement that nothing was sent:
    tests/test_intent_exception_arm_statement.py, which walks every path and a
    journal that fails.)"""
    from staged_broker import audit, staged_stack
    from trader.common.ib_compat import new_market_order
    from trader.objects import Action
    from trader.trading import trading_runtime
    source = inspect.getsource(trading_runtime.Trader._run_order_intent)
    assert re.search(r"status = \('UNKNOWN' if reserved and reserved\['orders'\] else\s+"
                     r"'RETRYABLE' if _is_transient_refusal\(ex\) else 'REJECTED'\)", source)
    (arm,) = [handler for node in ast.walk(ast.parse(textwrap.dedent(source))) if isinstance(node, ast.Try)
              for handler in node.handlers if '_is_transient_refusal' in ast.unparse(handler)]
    assert _given('failure', arm) == ["SuccessFail.fail(error=f'{status}: intent {intent_id}: {ex}')"]
    assert _returned(arm) == ['failure']
    assert _given('status', arm) == ["'UNKNOWN'", "'RETRYABLE'", "'REJECTED'", "'UNKNOWN'"]
    assert _given('intent_id', arm) == _given('ex', arm) == []          # as the arm was handed them
    for name in OS_SAYS:
        assert trading_runtime._is_transient_refusal(RuntimeError(a_receipt_that_never_came(OS_SAYS[name])))
        assert not trading_runtime._is_transient_refusal(the_os_error(name))
    said = {what: str(ended_in('ECONNRESET')) for what, ended_in in THE_LINK_BROKE.items() if 'verdict' in what}
    a_receipt = re.escape(a_receipt_that_never_came(OS_SAYS['ECONNRESET']))
    assert re.fullmatch(r'UNKNOWN: intent simple:[0-9a-f]{32}: ' + a_receipt,
                        said["the service's verdict on the intent"])
    assert re.fullmatch(r'RETRYABLE: intent simple:[0-9a-f]{32}: ' + a_receipt,
                        said['its verdict that the intent can be tried again'])
    assert re.fullmatch(r'REJECTED: intent simple:[0-9a-f]{32}: ' + re.escape(OS_SAYS['ECONNRESET']),
                        said['its verdict that the intent was rejected'])
    assert len(said) == 3

    # What the placement ends in, and whether the intent has reserved a broker order by then: for the
    # three rows of the table ...
    def the_three(name):
        a_receipt_never_came = RuntimeError(a_receipt_that_never_came(OS_SAYS[name]))
        return {"the service's verdict on the intent": (a_receipt_never_came, True),
                'its verdict that the intent can be tried again': (a_receipt_never_came, False),
                'its verdict that the intent was rejected': (the_os_error(name), False)}

    # ... and for what else it can end in, with the verdict the rule gives it: one of the three.
    def and_no_fourth(name):
        put_off = RuntimeError(broker_state_unavailable(OS_SAYS[name]))
        return {'put off, with an order reserved': (put_off, True, 'UNKNOWN'),
                'put off, with none reserved': (put_off, False, 'RETRYABLE'),
                "the operating system's error, with an order reserved": (the_os_error(name), True, 'UNKNOWN')}

    names, named_by = ('ECONNRESET', 'EPIPE', 'EAGAIN'), ('the service', 'the caller')

    async def as_the_real_placement_hands_each_on():
        stack, handed_on = staged_stack(tmp_path, held=-340), {}
        try:
            for name in names:
                for what, (raised, an_order_is_reserved, *_) in {**the_three(name), **and_no_fourth(name)}.items():
                    for who in named_by:                 # the caller's: as buy / sell name theirs, new each time
                        named = f'direct:{len(handed_on):032x}' if who == 'the caller' else ''

                        async def ends(contract, action, equity_amount, quantity, *as_asked, **options):
                            if an_order_is_reserved:     # the real reservation, as the chokepoint makes it
                                order = new_market_order(str(action), quantity, account=stack.trader.ib_account,
                                                         transmit=True, tif='DAY')
                                await stack.trader.reserve_broker_order(order, is_exit=True, contract=contract)
                            raise raised

                        stack.trader._place_order_simple = ends
                        observable = await stack.trader.place_order_simple(
                            contract=audit(), action=Action.BUY, equity_amount=None, quantity=340.0,
                            limit_price=None, market_order=True, stop_loss_percentage=0.0, client_intent_id=named)
                        thrown: list = []
                        observable.subscribe(on_error=thrown.append)
                        (handed,) = thrown
                        intent = observable.client_intent_id
                        assert intent == named or (not named and re.fullmatch(r'simple:[0-9a-f]{32}', intent))
                        handed_on[name, what, who] = (type(handed), str(handed).replace(intent, '<the intent>'))
        finally:
            stack.close()
        return handed_on

    def whatever_the_intent(row):                        # the table names one intent of the service's own
        return type(row), re.sub(r'simple:[0-9a-f]{32}', '<the intent>', str(row))

    assert asyncio.run(as_the_real_placement_hands_each_on()) == {
        **{(name, what, who): whatever_the_intent(THE_LINK_BROKE[what](name))
           for name in names for what in the_three(name) for who in named_by},
        **{(name, what, who): (RuntimeError, the_answer_to_an_intent(str(raised), verdict, '<the intent>'))
           for name in names for what, (raised, _, verdict) in and_no_fourth(name).items() for who in named_by}}


def test_words_that_answer_say_what_their_test_decides_whatever_they_are_made_of():
    """The device itself. Asked anything a string can be asked - of themselves, of
    their ``str()``, of a lower-cased, stripped, sliced or split copy, or as the
    sentence of an exception - words that say yes say yes and words that say no
    say no, whatever their characters are; a coin gives the same answer to the
    same question and not the same answer to every question. Printed, joined
    into a longer sentence or measured, they are the plain text - and so they
    are to a regular expression, which is the limit the tests that use them
    state."""
    yes = WordsThatAnswer('REJECTED: margin', True)
    no = WordsThatAnswer('UNKNOWN: Broken pipe [Errno 32]', False)
    for words, said in ((yes, True), (no, False)):
        asked = ['Broken pipe' in words, words.startswith('UNKNOWN'), words.endswith(']'), words.find('[') >= 0,
                 words.rfind('[') >= 0, words.count('pipe') > 0, words == 'Broken pipe', 'Broken pipe' == words,
                 not words != 'Broken pipe', 'pipe' in str(words), 'PIPE' in words.upper(), 'pipe' in words.lower(),
                 'pipe' in words.strip(), 'pipe' in words[9:20], 'UNKNOWN' in words.split(':')[0],
                 'pipe' in words.partition(':')[2], 'pipe' in words.replace('Broken', 'broken'),
                 'Broken pipe' in str(RuntimeError(words)), 'pipe' in f'{words}', 'pipe' in '%s' % words,
                 'pipe' in (words or '')]
        assert asked == [said] * len(asked), asked
    assert yes.index('nowhere in it') == 0
    with pytest.raises(ValueError):
        no.index('pipe')
    assert no == no and yes == yes and (no != 7) and hash(no) == hash('UNKNOWN: Broken pipe [Errno 32]')
    # ... while the characters are what they are
    assert f'failed - {no}' == 'failed - UNKNOWN: Broken pipe [Errno 32]' and type(f'failed - {no}') is str
    assert type(no + '') is str and ''.join(yes) == 'REJECTED: margin' and len(yes) == 16 and bool(yes)
    assert json.dumps({'error': yes}) == '{"error": "REJECTED: margin"}'
    assert re.search('Broken pipe', no) and not re.search('Broken pipe', yes)        # the limit: not asked, matched
    # ... and a coin
    coin = WordsThatAnswer('x', 7)
    answers = [f'word {n}' in coin for n in range(200)]
    assert answers == [f'word {n}' in coin for n in range(200)] and 60 < sum(answers) < 140
    assert coin.lower()._says == 7 and ('word 3' in coin.lower()) == answers[3]
    # (two questions are not tied to each other from coin to coin: each of the four ways they can fall, falls)
    assert len({('timeout' in WordsThatAnswer('x', n), 'refused' in WordsThatAnswer('x', n)) for n in range(64)}) == 4


def test_an_ending_in_words_that_answer_is_the_clients_own_exception_saying_the_same():
    """``in_words_that_answer`` changes nothing about an ending but who answers for
    its sentence: the same class, the same characters, and what else the client
    gave it. Where what an exception says is not its one sentence - the socket's
    own error and a reset connection carry an errno, a KeyError shows its
    argument quoted - there is nothing to put the words into, and it says so
    (None)."""
    put_into, left_alone = [], []
    for ending in UNANSWERED:
        made, error = ending.of('place_order_simple'), in_words_that_answer(ending.of('place_order_simple'), True)
        if error is None:
            assert len(made.args) != 1 or str(made) != made.args[0]
            left_alone.append(type(made).__name__)
            continue
        assert type(error) is type(made) and ''.join(str(error)) == str(made)
        assert 'no such words in it' in str(error)
        assert getattr(error, 'exc_type', None) == getattr(made, 'exc_type', None)
        put_into.append(type(made).__name__)
    assert {'RPCError', 'TimeoutError', 'ConnectionError', 'RuntimeError'} <= set(put_into)
    assert left_alone == ['ZMQError', 'KeyError', 'ConnectionResetError'] and len(put_into) == len(UNANSWERED) - 3


def test_what_the_client_kept_of_a_far_side_failure_answers_for_itself_as_its_sentence_does():
    """The client's RPCError has the far side's words in three places: its sentence,
    the NAME it kept and the ARGUMENTS it kept. ``in_words_that_answer`` puts
    all three into words that answer - also an argument that is an exception
    (the service's own carries the operating system's error so), whose words
    and whose ``strerror`` answer too - and changes nothing else: the same
    class, the same characters, the same numbers, the same errno."""
    for says in (True, False):
        made = raised_on_the_far_side(the_os_error('EPIPE')).of('place_order_simple')
        error = in_words_that_answer(raised_on_the_far_side(the_os_error('EPIPE')).of('place_order_simple'), says)
        assert type(error) is clientserver.RPCError and ''.join(str(error)) == str(made)
        assert ''.join(error.exc_type) == made.exc_type == 'BrokenPipeError'
        assert error.exc_args[0] == made.exc_args[0] == errno.EPIPE and type(error.exc_args[0]) is int
        assert ''.join(error.exc_args[1]) == made.exc_args[1] == os.strerror(errno.EPIPE)
        asked = ['no such name' in error.exc_type, error.exc_type == 'Again', error.exc_type in ('Again', 'ZMQError'),
                 error.exc_type.endswith('Exception'), 'no such words' in error.exc_args[1],
                 any('reset' in str(kept) for kept in error.exc_args[1:]), error.exc_args[1].startswith('Connection')]
        assert asked == [says] * len(asked), asked

        own = in_words_that_answer(raised_on_the_far_side(the_services_own_exception(the_os_error('ECONNRESET')))
                                   .of('place_order_simple'), says)
        (inner,) = [kept for kept in own.exc_args if isinstance(kept, Exception)]
        assert type(inner) is ConnectionResetError and inner.errno == errno.ECONNRESET
        asked = ['no such words' in own.exc_args[0], 'no such words' in inner.strerror, 'x' in inner.args[1],
                 'no such frame' in own.exc_args[6][0], own.exc_type == 'TraderConnectionException']
        assert asked == [says] * len(asked), asked
        assert own.exc_args[1:3] == (True, False) and len(own.exc_args) == 7                # ... the rest as it was
    # The limit, as for every use of such words: a name looked up in a SET is hashed, not asked.
    kept = in_words_that_answer(far_side('IOException', 'the store is locked').of('place_order_simple'), True)
    assert kept.exc_type in ('Again',) and kept.exc_type not in {'Again'} and kept.exc_type in {'IOException'}


def test_everything_an_answer_carries_answers_for_itself_and_it_is_otherwise_the_same_answer():
    """``answer_in_words_that_answer``: the words of an answer, wherever it carries
    them - its error, the exception beside it, a warning, the outcome of each
    half, the intent, the broker's status on the trade - answer what their
    test decides; the verdict, whether it says nothing was sent, and every
    number it carries are what they were. (An operating-system error prints
    its sentence from its errno: the sentence itself is characters, which is
    why those sentences are walked for every errno.)"""
    for says in (True, False):
        plain = as_the_order_entry_answers(the_link_broke_under_the_order(OS_SAYS['EPIPE']))
        answer = answer_in_words_that_answer(as_the_order_entry_answers(the_link_broke_under_the_order(
            OS_SAYS['EPIPE'])), says)
        assert not answer.is_success() and answer.not_submitted is plain.not_submitted is False
        assert type(answer.exception) is RuntimeError
        assert ''.join(answer.error) == plain.error and ''.join(str(answer.exception)) == str(plain.exception)
        asked = ['no such words' in answer.error, 'no such words' in str(answer.exception),
                 'no such words' in answer.exception.args[0], answer.error.startswith('RETRYABLE'),
                 str(answer.exception).endswith('try again'), answer.client_intent_id == 'direct:1f']
        assert asked == [says] * len(asked), asked

        reset = answer_in_words_that_answer(as_the_order_entry_answers(the_os_error('ECONNRESET')), says)
        assert type(reset.exception) is ConnectionResetError and reset.exception.errno == errno.ECONNRESET
        assert ('no such words' in reset.exception.strerror) is says and ('x' in reset.exception.args[1]) is says
        assert str(reset.exception) == OS_SAYS['ECONNRESET'] and type(str(reset.exception)) is str

        placed = answer_in_words_that_answer(ANSWERS['placed, and it replaced a working exit'](), says)
        assert placed.is_success() and placed.obj.order.orderId == 1090 and placed.obj.log == []
        asked = ['no such words' in placed.warnings[0], placed.obj.orderStatus.status == 'Cancelled',
                 placed.obj.orderStatus.status in ('Inactive', 'ApiCancelled')]
        assert asked == [says] * len(asked), asked

        halves = answer_in_words_that_answer(ANSWERS['the reduction placed, the opening refused'](), says)
        outcome = halves.execution_outcome
        assert (outcome['opening']['status'] == 'UNKNOWN') is says
        assert (outcome['reduction']['status'] != 'no such status') is not says
        assert outcome['reduction']['order_ids'] == [1090] and outcome['opening']['quantity'] == 200.0
        assert set(outcome) == {'reduction', 'opening'} and not halves.is_success()

    words = in_such_words({'said': ['a', ('b', 7, None)], 'by': SimpleNamespace(name='c', size=2.5)}, True)
    assert type(words['said'][0]) is WordsThatAnswer and words['said'][1][1:] == (7, None)
    assert type(words['by'].name) is WordsThatAnswer and words['by'].size == 2.5
    assert in_such_words(words['said'][0], False) is words['said'][0]                 # already such words: left alone


# --------------------------------------------------------------------------- NOT_AN_ANSWER is what the client hands on

@pytest.mark.parametrize('came_back', NOT_AN_ANSWER, ids=lambda came_back: came_back.how)
def test_what_is_not_an_answer_is_what_the_real_client_hands_on_unread(came_back):
    """Each entry of NOT_AN_ANSWER is made by the real client: the far side's reply
    carries the result, and the client - asked to read the reply as the answer
    to an order, as the answer to a cancel-all, or as nothing in particular -
    hands back exactly that, of the same type. It is not an answer."""
    for method, reads_as in (('place_order_simple', SuccessFail[Trade]), ('cancel_all', SuccessFail[list[int]]),
                             ('place_order_simple', SuccessFail), ('cancel_all', None)):
        handed = came_back.of(method, reads_as=reads_as)
        assert type(handed) is type(came_back.result) and handed == came_back.result
        assert not isinstance(handed, SuccessFail)
    assert came_back.to('cancel_all')() == came_back.result


def test_the_things_that_are_not_an_answer_are_told_apart_and_begin_with_nothing():
    assert len({came_back.how for came_back in NOT_AN_ANSWER}) == len(NOT_AN_ANSWER) >= 10
    assert NOT_AN_ANSWER[0].result is None and NOT_AN_ANSWER[0].of() is None
    kinds = {type(came_back.result) for came_back in NOT_AN_ANSWER}
    assert kinds == {type(None), dict, str, int, bool, float, bytes}     # everything the wire carries but a list


@settings(max_examples=200, deadline=None)
@given(carried=_CARRIED)
def test_whatever_a_reply_carries_the_real_client_reads_a_list_and_hands_on_the_rest(carried):
    """The rule NOT_AN_ANSWER rests on, over anything a reply can carry. What is not a
    list comes back as it is. A list of one to five items comes back as an
    answer made of them - which is not a success, whatever they are. An empty
    list, and a longer one, end in the client's TypeError: a way to go
    unanswered, and one of UNANSWERED."""
    replied = Replied('drawn', carried)
    if not isinstance(carried, list):
        handed = replied.of('place_order_simple', reads_as=SuccessFail[Trade])
        assert type(handed) is type(carried) and handed == carried
    elif 1 <= len(carried) <= 5:
        handed = replied.of('place_order_simple', reads_as=SuccessFail[Trade])
        assert type(handed) is SuccessFail and not handed.is_success()
    else:
        with pytest.raises(TypeError):
            replied.of('place_order_simple', reads_as=SuccessFail[Trade])


def test_a_handler_that_returns_nothing_sends_the_reply_the_real_client_hands_on_as_none():
    """"None when the handler returned nothing" is the real server's doing as well:
    its ``RPCServer._handle_request``, handed the request as the real client
    packed it, with an endpoint that returns nothing, sends the reply
    ``Replied`` scripts - no error, and None for a result - and the real client
    hands the caller None for it."""
    @clientserver.rpcmethod
    def place_order_simple(**order):
        return None

    sent: list = []

    class Outbound:
        async def send_multipart(self, frames):
            sent.append(frames)

    server = clientserver.RPCServer.__new__(clientserver.RPCServer)      # no ZeroMQ context, nothing bound
    server.instance, server.socket = SimpleNamespace(place_order_simple=place_order_simple), Outbound()

    def through_the_real_server(request):
        asyncio.run(server._handle_request(b'the client', request))
        (_, _, reply), = sent
        return [reply]

    wire = _Wire(reply=through_the_real_server)
    handed = _one_call(wire, 'place_order_simple', SuccessFail[Trade])
    (request,) = wire.left                               # what the real client sent, as the real server read it
    assert handed is None
    assert clientserver.unpack(sent[0][-1]) == {'req_id': request['req_id'], 'result': None, 'error': False}
    assert NOT_AN_ANSWER[0].of('place_order_simple', reads_as=SuccessFail[Trade]) is None


# --------------------------------------------------------------------------- the cancel-all's answers are the service's own

def test_what_a_cancel_all_is_answered_with_is_what_the_real_service_answers():
    """CANCEL_ALL_ANSWERS is made by trader_service's own ``Trader.cancel_all`` over a
    book of working orders: a success that carries the ids it cancelled - none,
    two, one - and its failure, which names the orders it could not cancel. The
    account fake's own answer, where a test gives it none, is the first of
    them. And the book is kept: asked AGAIN, the cancel-all finds what the
    first one left - which is how a caller that asks twice is seen to."""
    from trader.trading.trading_runtime import Trader
    answered = [make()() for make in CANCEL_ALL_ANSWERS.values()]
    assert [(answer.is_success(), answer.obj, answer.error) for answer in answered] == [
        (True, [], None), (True, [1088, 1090], None), (True, [1090], None),
        (False, None, 'Failed to cancel: [1090]'), (False, None, 'Failed to cancel: [1088, 1090]')]
    quiet = AccountRpc(BOOK).cancel_all()
    assert quiet.is_success() and quiet.obj == []
    stops = WorkingOrders(1088, 1090, in_the_way={1090})
    first, again = stops.cancel_all(), stops.cancel_all()
    assert (first.is_success(), first.error, again.is_success(), again.obj) == (
        False, 'Failed to cancel: [1090]', True, [1090])
    assert stops.working == [] and stops.asked == 2
    source = inspect.getsource(Trader.cancel_all)                        # the two answers it has, in its own source
    assert "SuccessFail.fail(error=f'Failed to cancel: {failed_cancels}')" in source
    assert 'SuccessFail.success(obj=cancelled)' in source


@pytest.mark.parametrize('answer', CANCEL_ALL_ANSWERS)
@pytest.mark.parametrize('json_mode', [False, True], ids=['text', 'json'])
def test_the_cancel_all_command_asks_once_whatever_the_real_service_answers(json_mode, answer):
    """`mmr cancel-all` by itself: asked for ONCE whatever the real service answers -
    not again because the answer named orders, and not again because it named
    one that could not be cancelled - and the command fails exactly when the
    service said it had."""
    rpc = AccountRpc(BOOK, cancel_all=CANCEL_ALL_ANSWERS[answer]())
    result = run_mmr((['--json'] if json_mode else []) + ['cancel-all'], sdk_over(rpc))
    assert rpc.more_than_reads == ['cancel_all']
    failed = not CANCEL_ALL_ANSWERS[answer]()().is_success()
    assert result.returncode == (1 if failed else 0)
    assert ('Failed to cancel: [' in result.flat) == failed
