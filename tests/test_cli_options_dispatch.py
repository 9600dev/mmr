"""`mmr options buy|sell`: from the command line to the order the server receives.

``mmr_cli._handle_options`` had no executed statement in its buy and sell
branches: the suite passed with the two commands swapped, with the strike
moved, the right forced to a put, the quantity multiplied by ten, the limit
dropped and the unresolved expiry text handed on.

Two layers are driven, both through the real ``mmr_cli.dispatch``:

  * a recording SDK - which method is called, with which arguments;
  * the real ``MMR`` over a recording trader_service - what is asked of IB and
    which order reaches the server, end to end.

Strict xfails assert the CORRECT behaviour for BUG-72 (a text that is not a
date reaches IB as an expiry, and the first of several contracts is ordered).
"""
import contextlib
import datetime as dt
import io
import json
import re
from unittest.mock import MagicMock

import pytest
from hypothesis import example, given, settings, strategies as st
from ib_async import Contract, Order, OrderStatus, Trade

from non_stock_harness import OptionDesk, definition, sdk_over
from trader import mmr_cli
from trader.common.reactivex import SuccessFail
from trader.messaging.clientserver import RPCError


@pytest.fixture(autouse=True)
def _cli_state(monkeypatch):
    """dispatch() writes two module globals; put them back after each test."""
    monkeypatch.setattr(mmr_cli, '_json_mode', False)
    monkeypatch.setattr(mmr_cli, '_exit_code', 0)
    monkeypatch.delenv('MMR_ROLE', raising=False)


@pytest.fixture(autouse=True)
def _a_console_wider_than_any_word(monkeypatch):
    """What a command prints without --json is compared on one line: the console wraps a long line at
    a blank, and that is undone. A word LONGER than the console is cut in two, and that is not - an
    intent id is 39 characters, a line of the call stack the server appends 58. With COLUMNS=50 in
    the caller's environment (or `pytest -s` in a narrow terminal) the tests of words on several
    lines failed while the command printed the very same words. The width of the caller's terminal
    is not what is tested: it is fixed here, wider than any word the tests print. (On the console
    itself: it reads COLUMNS once, when the module is imported, so setting the variable here would
    be too late for a caller who had set it.)"""
    monkeypatch.setattr(mmr_cli.console, '_width', 200)
    monkeypatch.setattr(mmr_cli.console, '_height', 50)


def _recording_sdk(expirations=None):
    sdk = MagicMock()
    sdk.buy_option.return_value = SuccessFail.success()
    sdk.sell_option.return_value = SuccessFail.success()
    sdk.options_expirations.return_value = list(expirations or [])
    sdk.check_ib_upstream.return_value = None
    return sdk


def _run(sdk, *words):
    args = mmr_cli.build_parser().parse_args(['--json', *words])
    assert mmr_cli.dispatch(sdk, args) is True
    return args


def _printed(capsys):
    lines = [line for line in capsys.readouterr().out.strip().splitlines() if line.strip()]
    return json.loads(lines[-1]) if lines else None


def _option_row(con_id=999, symbol='AAPL'):
    return definition(conId=con_id, symbol=symbol, secType='OPT', exchange='SMART', currency='USD',
                      multiplier='100')


# --------------------------------------------------------------------------
# Which SDK method, with which arguments
# --------------------------------------------------------------------------

CASES = [
    # words after `options <side> <symbol>`,                              expiry,     strike, right, qty, limit, market
    (['-e', '2026-03-20', '-s', '250', '-r', 'P', '-q', '3', '--limit', '2.5'], '2026-03-20', 250.0, 'P', 3.0, 2.5, False),
    (['-e', '2026-03-20', '-s', '250', '-r', 'C', '-q', '5', '--market'], '2026-03-20', 250.0, 'C', 5.0, None, True),
    (['-e', '2027-01-15', '-s', '7.5', '-r', 'C', '-q', '12', '--limit', '0.05'], '2027-01-15', 7.5, 'C', 12.0, 0.05, False),
    (['-e', '2027-01-15', '-s', '5125', '-r', 'P', '-q', '1', '--market'], '2027-01-15', 5125.0, 'P', 1.0, None, True),
]


@pytest.mark.parametrize('side', ['buy', 'sell'])
@pytest.mark.parametrize('words, expiry, strike, right, quantity, limit, market', CASES)
def test_the_side_typed_is_the_sdk_method_called_with_what_was_typed(
        side, words, expiry, strike, right, quantity, limit, market):
    sdk = _recording_sdk()
    _run(sdk, 'options', side, 'aapl', *words)
    called, other = (sdk.buy_option, sdk.sell_option) if side == 'buy' else (sdk.sell_option, sdk.buy_option)
    called.assert_called_once_with('AAPL', expiry, strike, right, quantity, limit_price=limit, market=market)
    other.assert_not_called()


def test_opt_is_the_same_command():
    sdk = _recording_sdk()
    _run(sdk, 'opt', 'sell', 'SPY', '-e', '2026-06-19', '-s', '520.5', '-r', 'P', '-q', '2', '--limit', '3.5')
    sdk.sell_option.assert_called_once_with('SPY', '2026-06-19', 520.5, 'P', 2.0, limit_price=3.5, market=False)
    sdk.buy_option.assert_not_called()


@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_a_relative_expiry_is_resolved_to_a_listed_date_before_the_order(side):
    """`-e 3m` is not an expiry. With one date listed the answer does not
    depend on today's date: that date is the closest to any target."""
    sdk = _recording_sdk(expirations=['2027-01-15'])
    _run(sdk, 'options', side, 'AAPL', '-e', '3m', '-s', '250', '-r', 'C', '-q', '1', '--market')
    method = sdk.buy_option if side == 'buy' else sdk.sell_option
    method.assert_called_once_with('AAPL', '2027-01-15', 250.0, 'C', 1.0, limit_price=None, market=True)
    sdk.options_expirations.assert_called_once_with('AAPL')


@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_a_relative_expiry_with_nothing_listed_places_no_order(side):
    sdk = _recording_sdk(expirations=[])
    _run(sdk, 'options', side, 'AAPL', '-e', '90d', '-s', '250', '-r', 'C', '-q', '1', '--market')
    sdk.buy_option.assert_not_called()
    sdk.sell_option.assert_not_called()


@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_no_price_instruction_places_no_order(side):
    sdk = _recording_sdk()
    _run(sdk, 'options', side, 'AAPL', '-e', '2026-03-20', '-s', '250', '-r', 'C', '-q', '1')
    sdk.buy_option.assert_not_called()
    sdk.sell_option.assert_not_called()
    sdk.options_expirations.assert_not_called()


# --------------------------------------------------------------------------
# End to end: the real SDK under the command
# --------------------------------------------------------------------------

# What `options buy|sell` has no words for is left as the server defines it:
# no stop-loss leg, no owner but the operator, no re-pricing (under `debug`
# the server moves a limit of 1.00 to 1.10 for a sale and to 0.81 for a
# purchase), no gate-bypass flag, no overnight permission. Not listed: the
# intent id and the approver key, which the fix of BUG-73 adds to this call.
NOT_ASKED_FOR = dict(stop_loss_percentage=0.0, algo_name='global', debug=False, skip_risk_gate=False,
                     allow_overnight=False)


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('words, expiry, strike, right, quantity, limit, market', CASES)
def test_the_order_that_reaches_the_server_is_the_one_typed(
        side, action, words, expiry, strike, right, quantity, limit, market, capsys):
    desk = OptionDesk([_option_row(con_id=4242)])
    _run(sdk_over(desk), 'options', side, 'aapl', *words)

    question, = desk.asked
    assert (question.symbol, question.secType) == ('AAPL', 'OPT')
    assert (question.lastTradeDateOrContractMonth, question.strike, question.right) == (
        expiry.replace('-', ''), strike, right)

    order, = desk.orders
    assert order['action'] == action
    assert (order['quantity'], order['equity_amount']) == (quantity, None)
    assert (order['limit_price'], order['market_order']) == (limit, market)
    assert order['contract'].conId == 4242
    assert (order['contract'].strike, order['contract'].right) == (strike, right)
    assert question.multiplier == order['contract'].multiplier == '100'      # asked about, and ordered as, 100 shares
    assert {name: order[name] for name in NOT_ASKED_FOR} == NOT_ASKED_FOR

    said = _printed(capsys)
    assert said['success'] is True
    assert said['action'] == action
    assert said['symbol'] == f'AAPL {expiry} {strike}{right}'


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
def test_a_refused_order_is_reported_as_refused(side, action, capsys):
    """Both commands. With `options buy` alone here, `sell_option` could
    report every refused sale as a success and nothing failed."""
    desk = OptionDesk([_option_row()], reply=SuccessFail.fail(error='risk gate rejected: position concentration too high'))
    _run(sdk_over(desk), 'options', side, 'AAPL', '-e', '2026-03-20', '-s', '250', '-r', 'C', '-q', '50', '--market')
    order, = desk.orders                        # the case: the order was handed over, and it is the server that said no
    assert order['action'] == action
    said = _printed(capsys)
    assert said['success'] is False
    assert said['action'] == action
    assert 'position concentration too high' in said['error']


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
def test_what_the_server_says_about_a_placed_order_is_what_the_operator_reads(side, action, capsys):
    """An order placed beside a working stop replaces the stop: the server
    says which order it withdrew, and the operator has to read it - the
    position is no longer protected. The order id and the broker's status are
    the ones the server answered with."""
    withdrawn = 'cancelled working STP SELL 3 @ 2.15 (order 41): exits may not exceed the position'
    placed = Trade(Contract(conId=4242), Order(orderId=7741, action=action, totalQuantity=3, orderType='LMT',
                                               lmtPrice=2.5),
                   OrderStatus(orderId=7741, status='Submitted'))
    reply = SuccessFail.success(obj=placed)
    reply.warnings = [withdrawn]
    desk = OptionDesk([_option_row(con_id=4242)], reply=reply)

    _run(sdk_over(desk), 'options', side, 'aapl', '-e', '2026-03-20', '-s', '250', '-r', 'P', '-q', '3', '--limit', '2.5')

    said = _printed(capsys)
    assert said['success'] is True and said['action'] == action
    assert (said['orderId'], said['status']) == (7741, 'Submitted')
    assert said['replaced'] == [withdrawn]


@pytest.mark.parametrize('side', ['buy', 'sell'])
@pytest.mark.parametrize('lost', [TimeoutError('RPC place_order_simple timed out after 30s'),
                                  ConnectionError('connection reset')], ids=['timeout', 'connection'])
def test_an_order_whose_reply_never_arrived_is_not_printed_as_a_success(side, lost, capsys):
    """The order left and nothing came back. Today the SDK lets the exception
    out and the command prints it as a failure; with BUG-73 fixed the answer
    is UNKNOWN under an intent id. Either way the operator reads a failure
    that names what was lost - never `success`."""

    class _NoReply(OptionDesk):
        def place_order_simple(self, *args, **kwargs):
            super().place_order_simple(*args, **kwargs)
            raise lost

    desk = _NoReply([_option_row()])
    _run(sdk_over(desk), 'options', side, 'AAPL', '-e', '2026-03-20', '-s', '250', '-r', 'C', '-q', '1', '--market')

    assert len(desk.orders) == 1                # the case: the order did leave
    printed = [json.loads(line) for line in capsys.readouterr().out.strip().splitlines() if line.strip()]
    assert printed and not any(document.get('success') is not False for document in printed)
    assert str(lost) in json.dumps(printed[-1])


def test_an_option_that_ib_does_not_know_places_no_order(capsys):
    desk = OptionDesk([])
    _run(sdk_over(desk), 'options', 'sell', 'AAPL', '-e', '2026-03-20', '-s', '250', '-r', 'C', '-q', '1', '--market')
    assert desk.orders == []
    said = _printed(capsys)
    assert said['success'] is False and 'Could not resolve option contract' in said['message']


# --------------------------------------------------------------------------
# An order the server did not place: whichever option was typed, and however
# the server said so
# --------------------------------------------------------------------------
#
# test_a_refused_order_is_reported_as_refused types its order ONE way - a
# call on AAPL at market - and the server refuses it in ONE way. With
# `options sell` printing a refused PUT as a success it passed, and so did
# every other test of this file. Here: each of the four CASES (two puts, two
# calls; two at a limit, two at market; two expiries; four strikes and
# sizes) under three underlyings, and every way the order RPC has of saying
# that the order was not placed.

# The underlying as typed -> the conId of the contract IB answers the option with.
UNDERLYINGS_TYPED = {'aapl': 4242, 'spy': 777, 'BRK B': 31337}


def _answered_by_ib(typed):
    return [_option_row(con_id=UNDERLYINGS_TYPED[typed], symbol=typed.upper())]


_GATE = 'risk gate rejected: position concentration too high'
_FILTER = 'trading filter: orders in OPT are denied'
_UNKNOWN = 'UNKNOWN: broker acknowledgement timed out; reconcile before retrying'
_NO_PRICE = 'no usable price to value the order'


def _raised(error):
    """The failure the order RPC builds from an exception placement raised."""
    return SuccessFail.fail(error=str(error), exception=error)


# name -> (the server's answer, built afresh for each order; the words of it the operator has to read).
# `no reason given` is what the order RPC answers when placement ended without a result
# (trader_service_api.py: `return result if result else SuccessFail.fail()`); `raised without text` is
# the answer built from an exception that has no text - `error` is '' and only the exception says
# anything; `an empty reason` is '' and nothing else.
NOT_PLACED = {
    'refused': (lambda: SuccessFail.fail(error=_GATE), _GATE),
    'refused, nothing was sent': (lambda: SuccessFail.never_sent(error=_FILTER), _FILTER),
    'unknown': (lambda: SuccessFail.fail(error=_UNKNOWN), _UNKNOWN),
    'raised': (lambda: _raised(ValueError(_NO_PRICE)), _NO_PRICE),
    'raised without text': (lambda: _raised(TimeoutError()), ''),
    'no reason given': (lambda: SuccessFail.fail(), ''),
    'an empty reason': (lambda: SuccessFail.fail(error=''), ''),
}

# The same in the words this path really answers in once the order has a journal entry -
# `<status>: intent <id>: <reason>`, built from the exception placement raised - and the refusals
# that open with a word of their own. None of the wordings above opens with REJECTED, RETRYABLE or
# DEFERRED: a command that adds "Nothing was sent to the broker." after those three (the journal's
# words for "no broker order is recorded") printed every answer above as the server gave it.
_JOURNAL_REJECTED = 'REJECTED: intent simple:5f0c2a71: risk gate rejected: position concentration too high'
_JOURNAL_RETRYABLE = 'RETRYABLE: intent simple:91be07d4: DEFERRED: complete broker state unavailable'
_DEFERRED = 'DEFERRED: another owner is reducing this position'
_APPROVAL = 'Direct order rejected: require_proposal_approval is true'
# A gate's refusal whole, as the real server gives it on this path (tests/test_option_reply_envelope.py
# runs it): under the reason, the block `trader_exception()` appends - long, and on several lines.
_WITH_ITS_CALL_STACK = (
    'REJECTED: intent simple:d142382f25f74047a6d62513e8ee0dca: risk gate rejected: position concentration too '
    'high: 0.20% > 0.04%\n'
    'startup_time: 2026-12-08 00:00:00\n'
    'last_connect_time: 0001-01-01 00:00:00\n'
    'storage_connected: True\n'
    'ib_connected: False\n'
    'call_stack:\n'
    '    trader.common.exceptions.trader_exception\n'
    '    trader.trading.executioner.place_order\n'
    '    trader.trading.trading_runtime._place_order_simple\n')
# IB's own wording of an order it rejects for margin: it opens with no word this system uses.
_IB_REJECTS = ('Order rejected - reason:YOUR ORDER IS NOT ACCEPTED. IN ORDER TO OBTAIN THE DESIRED POSITION YOUR '
               'EQUITY WITH LOAN VALUE [45123.41 USD] MUST EXCEED THE INITIAL MARGIN [61234.23 USD]')
NOT_PLACED.update({
    "refused, in the journal's words": (lambda: _raised(RuntimeError(_JOURNAL_REJECTED)), _JOURNAL_REJECTED),
    "retryable, in the journal's words": (lambda: _raised(RuntimeError(_JOURNAL_RETRYABLE)), _JOURNAL_RETRYABLE),
    'deferred': (lambda: SuccessFail.fail(error=_DEFERRED), _DEFERRED),
    'an approved proposal is required': (lambda: SuccessFail.fail(error=_APPROVAL), _APPROVAL),
    'refused, with the call stack the server appends': (lambda: _raised(RuntimeError(_WITH_ITS_CALL_STACK)),
                                                        _WITH_ITS_CALL_STACK),
    "rejected by IB, in IB's words": (lambda: SuccessFail.fail(error=_IB_REJECTS), _IB_REJECTS),
})


def _failure_document(action, option, said_by_the_server):
    """The ONE document `options buy|sell --json` prints for an order the server did not place, whole:
    that it failed, which order it was, the server's words under `error`, and under `message` those
    words again - or 'failed' when the server gave none (every failure the CLI reports carries a
    message). Nothing else: a key more, or a word more in either text, is something the server did not
    say about the order. ``option`` is the order's line, e.g. 'SPY 2026-03-20 250.0P'."""
    return {'success': False, 'action': action, 'symbol': option, 'error': said_by_the_server,
            'message': said_by_the_server or 'failed'}


def _one_line(text):
    """Text as it is compared here: on one line (the console wraps long lines and indents the reason)."""
    return ' '.join(str(text).split())


def _failure_text(action, option, *said_by_the_server):
    """ALL the text `options buy|sell` prints without --json for an order the server did not place: the
    line that says which order failed, then what the server said. Nothing before, between or after."""
    return _one_line(' '.join([f'{action} {option}: failed', *said_by_the_server]))


def _everything_printed(capsys):
    return [json.loads(line) for line in capsys.readouterr().out.strip().splitlines() if line.strip()]


def _run_without_json(sdk, capsys, *words):
    """The command as an operator at the prompt types it. Returns the text it
    prints, on one line (the console wraps long lines)."""
    args = mmr_cli.build_parser().parse_args(list(words))
    assert mmr_cli.dispatch(sdk, args) is True
    return ' '.join(capsys.readouterr().out.split())


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('answer', list(NOT_PLACED))
@pytest.mark.parametrize('words, expiry, strike, right, quantity, limit, market', CASES)
@pytest.mark.parametrize('typed', list(UNDERLYINGS_TYPED))
def test_an_order_the_server_did_not_place_is_printed_as_a_failure_whichever_option_was_typed(
        typed, words, expiry, strike, right, quantity, limit, market, answer, side, action, capsys):
    """The operator reads `success` and believes a position is open - or
    closed - that is not. That is as wrong for a put as for a call, at a
    limit as at market, and for a failure the server gave no reason for as
    for one it worded."""
    reply, said_by_the_server = NOT_PLACED[answer]
    desk = OptionDesk(_answered_by_ib(typed), reply=reply())

    _run(sdk_over(desk), 'options', side, typed, *words)

    assert len(desk.orders) == 1, 'the case: the order was handed over, and it is the server that said no'
    order = desk.orders[0]
    assert (order['action'], order['quantity'], order['limit_price'], order['market_order']) == (
        action, quantity, limit, market)
    assert (order['contract'].conId, order['contract'].strike, order['contract'].right) == (
        UNDERLYINGS_TYPED[typed], strike, right)
    printed = _everything_printed(capsys)
    assert printed, 'nothing was printed for an order the server did not place'
    assert not any(document.get('success') is not False for document in printed), (
        f'{side} {typed} {" ".join(words)}: the server answered {answer!r} and the operator reads a success')
    said = printed[-1]
    assert (said.get('action'), said.get('symbol')) == (action, f'{typed.upper()} {expiry} {strike}{right}'), (
        'what is printed is not the answer to this order')
    assert said_by_the_server in str(said.get('error')), 'the operator is not told why, in the words the server gave'
    # ... in those words and no others, and in nothing beside them: ONE document, compared whole. With the
    # server's words only required to be contained in `error`, every refusal printed as 'UNKNOWN: <reason>;
    # reconcile before retrying', or with '. Nothing was placed.' after its reason - an UNKNOWN answer too -
    # passed.
    assert printed == [_failure_document(action, f'{typed.upper()} {expiry} {strike}{right}', said_by_the_server)], (
        f'{side} {typed} {" ".join(words)}: the server answered {answer!r} - {said_by_the_server!r} - and what '
        f'is printed says something else, or more')
    assert mmr_cli._exit_code == 1, 'the command says the order failed and exits as if it had not'


@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_an_option_that_ib_does_not_know_reads_as_a_failure_for_either_command(side, capsys):
    """test_an_option_that_ib_does_not_know_places_no_order types `options
    sell` of a call; this is a put, and both commands."""
    desk = OptionDesk([])

    _run(sdk_over(desk), 'options', side, 'spy', '-e', '2026-06-19', '-s', '520.5', '-r', 'P', '-q', '7',
         '--limit', '1.15')

    assert desk.orders == []
    printed = _everything_printed(capsys)
    assert printed and not any(document.get('success') is not False for document in printed)
    assert 'Could not resolve option contract' in str(printed[-1].get('message'))
    assert mmr_cli._exit_code == 1


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('answer', ['refused', 'no reason given'])
def test_an_order_typed_with_a_relative_expiry_and_not_placed_is_printed_as_a_failure(side, action, answer, capsys):
    """`-e 3m` is resolved to a listed date first; the refusal that follows
    is the refusal of the order for THAT date, and reads as one."""
    reply, said_by_the_server = NOT_PLACED[answer]
    desk = OptionDesk(_answered_by_ib('spy'), reply=reply())
    sdk = sdk_over(desk)
    sdk.options_expirations = lambda symbol: ['2027-01-15']        # one date listed: the closest to any target

    _run(sdk, 'options', side, 'spy', '-e', '3m', '-s', '520.5', '-r', 'P', '-q', '7', '--limit', '1.15')

    assert len(desk.orders) == 1
    order = desk.orders[0]
    assert (order['action'], order['quantity'], order['limit_price']) == (action, 7.0, 1.15)
    assert order['contract'].lastTradeDateOrContractMonth == '20270115'
    printed = _everything_printed(capsys)
    assert printed and not any(document.get('success') is not False for document in printed)
    assert (printed[-1].get('action'), printed[-1].get('symbol')) == (action, 'SPY 2027-01-15 520.5P')
    assert said_by_the_server in str(printed[-1].get('error'))
    assert printed == [_failure_document(action, 'SPY 2027-01-15 520.5P', said_by_the_server)]    # and nothing more
    assert mmr_cli._exit_code == 1


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('answer', ['refused', 'unknown', 'no reason given'])
@pytest.mark.parametrize('typed, case', [('spy', CASES[0]), ('aapl', CASES[1]), ('BRK B', CASES[2])],
                         ids=['a put at a limit', 'a call at market', 'a call on a class share at a limit'])
def test_without_json_an_order_the_server_did_not_place_reads_as_failed(typed, case, answer, side, action, capsys):
    """Every other example of this file reads the JSON document. The text an
    operator at the prompt reads is printed by another branch; it must say
    `failed`, never `success`, and give the server's words when there are
    any."""
    words, expiry, strike, right = case[:4]
    reply, said_by_the_server = NOT_PLACED[answer]
    desk = OptionDesk(_answered_by_ib(typed), reply=reply())

    text = _run_without_json(sdk_over(desk), capsys, 'options', side, typed, *words)

    assert len(desk.orders) == 1 and desk.orders[0]['action'] == action
    assert f'{action} {typed.upper()} {expiry} {strike}{right}: failed' in text
    assert 'success' not in text
    assert said_by_the_server in text
    # ... and that is ALL the text: the line that says the order failed, then the server's words.
    assert text == _failure_text(action, f'{typed.upper()} {expiry} {strike}{right}', said_by_the_server), (
        f'the server answered {answer!r} - {said_by_the_server!r} - and the operator reads: {text!r}')
    assert mmr_cli._exit_code == 1


# --------------------------------------------------------------------------
# The server's words, and no others - in nothing the command says
# --------------------------------------------------------------------------
#
# What the operator reads of an order the server did not place is the server's
# answer and nothing the command (or the SDK under it) made of it: a refusal
# is not printed as UNKNOWN, and nothing printed gains a sentence about what
# was sent. The three tests above compare the document and the text whole;
# here is what they do not reach - the text view of the other wordings and
# of an answer that carries an exception, the other stream, and the words
# and the orders that are on nobody's list.
# ("The other wordings" are all of them: every answer of NOT_PLACED is given
# to a text view, which test_every_answer_of_the_table_is_read_without_json_too
# holds. The one that is worded on several lines is in the section after
# OFF_THE_TABLES, with any words on several lines.)

_PARSER = []


def _typed_and_said(sdk, *words, as_json=True):
    """The command as typed. Returns what it wrote to stdout and to stderr - both, whole. It takes no
    fixture and builds the parser once (that takes a hundred times as long as running a command), so
    a property can run it once per example."""
    if not _PARSER:
        _PARSER.append(mmr_cli.build_parser())
    out, err = io.StringIO(), io.StringIO()
    args = _PARSER[0].parse_args([*(['--json'] if as_json else []), *words])
    mmr_cli._exit_code = 0
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        assert mmr_cli.dispatch(sdk, args) is True
    return out.getvalue(), err.getvalue()


def _documents(out):
    """Every line of stdout as the JSON document it is; a line that is no document stays as its text,
    so that it fails the comparison with what was expected instead of the parse."""
    documents = []
    for line in out.splitlines():
        if line.strip():
            try:
                documents.append(json.loads(line))
            except ValueError:
                documents.append(line)
    return documents


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('answer', ['refused', 'unknown', 'no reason given', "refused, in the journal's words"])
@pytest.mark.parametrize('typed, case', [('spy', CASES[0]), ('BRK B', CASES[3])],
                         ids=['a put at a limit', 'a put on a class share at market'])
def test_under_json_the_document_is_all_that_is_said_of_an_order_that_was_not_placed(
        typed, case, answer, side, action):
    """Under --json the console's own lines go to stderr - and an operator at a terminal reads both
    streams. A sentence about the order printed THERE ("Nothing was placed.") is as much something the
    server did not say as one inside the document; so is a second document before the answer."""
    words, expiry, strike, right = case[:4]
    reply, said_by_the_server = NOT_PLACED[answer]
    desk = OptionDesk(_answered_by_ib(typed), reply=reply())

    out, err = _typed_and_said(sdk_over(desk), 'options', side, typed, *words)

    assert len(desk.orders) == 1 and desk.orders[0]['action'] == action
    assert _documents(out) == [_failure_document(action, f'{typed.upper()} {expiry} {strike}{right}',
                                                 said_by_the_server)]
    assert out.count('\n') == 1, f'more than the one document is on stdout: {out!r}'
    assert err == '', f'the server answered {answer!r} and the command adds, on stderr: {err!r}'
    assert mmr_cli._exit_code == 1


# Any words. Each of the wordings above is one somebody wrote down; a command that prints those as
# given and treats the rest - a status it does not know, a long reason, a character outside ASCII,
# a quote - differently has changed what the operator reads on the day the server says something
# new. Text of any kind, alone and after each word the server opens an error text with.
_OPENINGS = ['UNKNOWN: ', 'REJECTED: ', 'RETRYABLE: ', 'DEFERRED: ', 'PARTIAL: ', 'Order rejected - reason:',
             'Direct order rejected: ']
_ANY_WORDS = st.one_of(
    st.text(max_size=300),
    st.builds(lambda opening, rest: opening + rest, st.sampled_from(_OPENINGS), st.text(max_size=120)))
# How the server builds a failure around its words: plainly, marked as having sent nothing, or from
# the exception placement raised.
_FAILED_AS = {
    'failed': lambda words: SuccessFail.fail(error=words),
    'failed, nothing was sent': lambda words: SuccessFail.never_sent(error=words),
    'raised': lambda words: _raised(RuntimeError(words)),
}
# Any order. The tables above type four orders: a command that prints the answer as given for those,
# and adds its sentence to an order for a hundred contracts, at a strike under 5 or at a limit above
# 100, is met by none of them. The option and the order are drawn with the words.
_ORDERS = st.fixed_dictionaries(dict(
    typed=st.sampled_from(sorted(UNDERLYINGS_TYPED)),
    expiry=st.dates(min_value=dt.date(2026, 1, 1), max_value=dt.date(2035, 12, 31)).map(dt.date.isoformat),
    strike=st.integers(min_value=1, max_value=2_000_000).map(lambda cents: cents / 100),
    right=st.sampled_from(['C', 'P']),
    quantity=st.one_of(st.integers(min_value=1, max_value=5_000).map(float),
                       st.floats(min_value=0.01, max_value=5_000, allow_nan=False, allow_infinity=False)),
    limit=st.one_of(st.none(), st.integers(min_value=1, max_value=500_000).map(lambda cents: cents / 100)),
))
# Seven puts on SPY at 1.15; five hundred calls on a class share at five cents; half a put, far out, at market;
# one call struck at fifty cents, at 250.00.
_SEVEN_PUTS = dict(typed='spy', expiry='2026-06-19', strike=520.5, right='P', quantity=7.0, limit=1.15)
_FIVE_HUNDRED_CALLS = dict(typed='BRK B', expiry='2027-01-15', strike=7.5, right='C', quantity=500.0, limit=0.05)
_HALF_A_PUT = dict(typed='aapl', expiry='2031-12-19', strike=5125.0, right='P', quantity=0.5, limit=None)
_A_CALL_DEEP_IN_THE_MONEY = dict(typed='spy', expiry='2028-03-17', strike=0.5, right='C', quantity=1.0, limit=250.0)
# Words that open with a status no table above has, and hold a dash and an arrow outside ASCII - as the
# real server's reasons do.
_OPENS_WITH_PARTIAL = ('PARTIAL: the reduction was placed — the opening half was not; new trades go through '
                       'propose → approve')


def _as_typed(order):
    """What an operator types after `options buy|sell` for ``order`` (no limit: at market), and the
    line the command names the order by."""
    price = ['--market'] if order['limit'] is None else ['--limit', str(order['limit'])]
    words = [order['typed'], '-e', order['expiry'], '-s', str(order['strike']), '-r', order['right'],
             '-q', str(order['quantity']), *price]
    return words, f"{order['typed'].upper()} {order['expiry']} {order['strike']}{order['right']}"


def _handed_over(desk, action, order):
    """The premise of every example: the order typed is the ONE order the server was handed."""
    sent, = desk.orders
    assert (sent['action'], sent['quantity'], sent['limit_price'], sent['market_order']) == (
        action, order['quantity'], order['limit'], order['limit'] is None)
    assert (sent['contract'].conId, sent['contract'].strike, sent['contract'].right) == (
        UNDERLYINGS_TYPED[order['typed']], order['strike'], order['right'])


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@settings(max_examples=300, deadline=None)
@example(said_by_the_server='', failed_as='failed', order=_SEVEN_PUTS)
@example(said_by_the_server=_JOURNAL_REJECTED + ': ' + 'the order would take the position above its cap; ' * 9,
         failed_as='raised', order=_FIVE_HUNDRED_CALLS)
@example(said_by_the_server='  UNKNOWN: "acknowledgement" timed out\n\treconcile \\ before retrying  ',
         failed_as='failed, nothing was sent', order=_HALF_A_PUT)
@example(said_by_the_server=_OPENS_WITH_PARTIAL, failed_as='failed', order=_A_CALL_DEEP_IN_THE_MONEY)
@given(said_by_the_server=_ANY_WORDS, failed_as=st.sampled_from(sorted(_FAILED_AS)), order=_ORDERS)
def test_under_json_whatever_the_server_s_words_the_document_holds_them_and_no_others(
        side, action, said_by_the_server, failed_as, order):
    """HARM. As in the table above - and neither the words nor the orders are a list. ONE document,
    compared whole, and nothing on the other stream: for any words the server gives, however it
    builds the failure around them, and any option, size and price instruction typed."""
    words, line = _as_typed(order)
    desk = OptionDesk(_answered_by_ib(order['typed']), reply=_FAILED_AS[failed_as](said_by_the_server))

    out, err = _typed_and_said(sdk_over(desk), 'options', side, *words)

    _handed_over(desk, action, order)
    assert _documents(out) == [_failure_document(action, line, said_by_the_server)], (
        f'{side} {" ".join(words)}: the server said {said_by_the_server!r} ({failed_as}) and the command '
        f'printed {out!r}')
    assert err == ''
    assert mmr_cli._exit_code == 1


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('answer', ['refused, nothing was sent', 'deferred', 'an approved proposal is required',
                                    "rejected by IB, in IB's words", 'an empty reason'])
@pytest.mark.parametrize('typed, case', [('aapl', CASES[3]), ('BRK B', CASES[2])],
                         ids=['a put at market', 'a call on a class share at a limit'])
def test_without_json_the_text_is_the_failure_line_and_the_server_s_words_whatever_they_open_with(
        typed, case, answer, side, action, capsys):
    """The text view, for the wordings the test above does not give it: a refusal the server marked as
    having sent nothing (the text has no word for the mark, and gains none), the words a refusal opens
    with on this path, IB's own, and no words at all."""
    words, expiry, strike, right = case[:4]
    reply, said_by_the_server = NOT_PLACED[answer]
    desk = OptionDesk(_answered_by_ib(typed), reply=reply())

    text = _run_without_json(sdk_over(desk), capsys, 'options', side, typed, *words)

    assert len(desk.orders) == 1 and desk.orders[0]['action'] == action
    assert text == _failure_text(action, f'{typed.upper()} {expiry} {strike}{right}', said_by_the_server), (
        f'the server answered {answer!r} - {said_by_the_server!r} - and the operator reads: {text!r}')
    assert mmr_cli._exit_code == 1


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('answer', ['raised', 'raised without text', "refused, in the journal's words",
                                    "retryable, in the journal's words"])
@pytest.mark.parametrize('typed, case', [('spy', CASES[0]), ('aapl', CASES[3])],
                         ids=['a put at a limit', 'a put at market'])
def test_without_json_an_answer_built_from_an_exception_reads_in_the_server_s_words_and_no_others(
        typed, case, answer, side, action, capsys):
    """The text view prints the exception an answer carries, after its words. The answers the test of the
    text view above gives carry none - and a refusal arrives on this path built FROM an exception
    (`fail(error=str(ex), exception=ex)`), so its words are in the answer twice. Printed once or twice,
    they are the server's; "- outcome UNKNOWN" after them, or the exception's type before them, is not."""
    words, expiry, strike, right = case[:4]
    reply, said_by_the_server = NOT_PLACED[answer]
    desk = OptionDesk(_answered_by_ib(typed), reply=reply())
    assert desk.reply.exception is not None      # the case: an answer that carries the exception it was built from

    text = _run_without_json(sdk_over(desk), capsys, 'options', side, typed, *words)

    option = f'{typed.upper()} {expiry} {strike}{right}'
    assert len(desk.orders) == 1 and desk.orders[0]['action'] == action
    assert text in (_failure_text(action, option, said_by_the_server),
                    _failure_text(action, option, said_by_the_server, said_by_the_server)), (
        f'the server answered {answer!r} - {said_by_the_server!r} - and the operator reads: {text!r}')
    assert mmr_cli._exit_code == 1


# Words the console prints as they are. Without --json the command prints through a console that reads
# its text as markup: "[word]" is taken for a style and dropped, "[/word]" raises, a backslash escapes
# the tag after it, and ":name:" becomes a pictogram. What that does to the server's words is pinned
# below (NEW-WP-29-1, registered; NEW-WP-28-1); the property draws around it - no "[", no "\" and no ":"
# inside a drawn word. The openings keep their colon: one followed by a blank starts nothing.
# What is drawn here is on ONE line - the words are joined with single blanks. Words on several lines, as
# the real server words most refusals of this path, are named and drawn in their own section below.
_A_WORD = st.text(alphabet=st.characters(min_codepoint=33, max_codepoint=126, exclude_characters='[\\:'),
                  min_size=1, max_size=24)
_PRINTED_AS_GIVEN = st.builds(lambda opening, rest: opening + ' '.join(rest),
                              st.sampled_from(['', *(opening for opening in _OPENINGS if opening.endswith(' '))]),
                              st.lists(_A_WORD, max_size=8))


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@settings(max_examples=300, deadline=None)
@example(said_by_the_server='', failed_as='failed', order=_SEVEN_PUTS)
@example(said_by_the_server=_JOURNAL_RETRYABLE, failed_as='raised', order=_FIVE_HUNDRED_CALLS)
@example(said_by_the_server=_IB_REJECTS, failed_as='failed, nothing was sent', order=_HALF_A_PUT)
@example(said_by_the_server=_OPENS_WITH_PARTIAL, failed_as='failed', order=_A_CALL_DEEP_IN_THE_MONEY)
@given(said_by_the_server=_PRINTED_AS_GIVEN, failed_as=st.sampled_from(sorted(_FAILED_AS)), order=_ORDERS)
def test_without_json_whatever_the_server_s_words_the_text_is_the_failure_line_and_those_words(
        side, action, said_by_the_server, failed_as, order):
    """The same for the text an operator at the prompt reads: the line that says which order failed,
    then the server's words - once, or twice when the answer carries them as its exception too - and
    nothing else on either stream. For any order typed."""
    words, line = _as_typed(order)
    desk = OptionDesk(_answered_by_ib(order['typed']), reply=_FAILED_AS[failed_as](said_by_the_server))

    out, err = _typed_and_said(sdk_over(desk), 'options', side, *words, as_json=False)

    _handed_over(desk, action, order)
    expected = {_failure_text(action, line, said_by_the_server)}
    if failed_as == 'raised':
        expected.add(_failure_text(action, line, said_by_the_server, said_by_the_server))
    assert _one_line(out) in expected, (
        f'{side} {" ".join(words)}: the server said {said_by_the_server!r} ({failed_as}) and the operator reads '
        f'{_one_line(out)!r}')
    assert err == ''
    assert mmr_cli._exit_code == 1


# The orders and the words of the properties' examples, as tests of their own: what no table types is
# also checked when no property runs. A size of five hundred, a strike of fifty cents at a limit of 250,
# half a contract; a reason of 528 characters, words that open with PARTIAL and hold a dash and an
# arrow, DEFERRED, IB's own.
_A_LONG_REASON = _JOURNAL_REJECTED + ': ' + 'the order would take the position above its cap; ' * 9
OFF_THE_TABLES = {
    'five hundred calls, a long reason': (_FIVE_HUNDRED_CALLS, _A_LONG_REASON),
    'a call struck at fifty cents, PARTIAL': (_A_CALL_DEEP_IN_THE_MONEY, _OPENS_WITH_PARTIAL),
    'half a put at market, DEFERRED': (_HALF_A_PUT, _DEFERRED),
    "seven puts, IB's words": (_SEVEN_PUTS, _IB_REJECTS),
}


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('as_json', [True, False], ids=['under --json', 'without --json'])
@pytest.mark.parametrize('named', list(OFF_THE_TABLES))
def test_an_order_and_words_that_are_on_no_table_are_printed_as_the_server_gave_them(named, as_json, side, action):
    """In both views: the one document, or the failure line and the server's words - and nothing on
    the other stream."""
    order, said_by_the_server = OFF_THE_TABLES[named]
    words, line = _as_typed(order)
    desk = OptionDesk(_answered_by_ib(order['typed']), reply=SuccessFail.fail(error=said_by_the_server))

    out, err = _typed_and_said(sdk_over(desk), 'options', side, *words, as_json=as_json)

    _handed_over(desk, action, order)
    if as_json:
        assert _documents(out) == [_failure_document(action, line, said_by_the_server)], (
            f'{side} {" ".join(words)}: the server said {said_by_the_server!r} and the command printed {out!r}')
    else:
        assert _one_line(out) == _failure_text(action, line, said_by_the_server), (
            f'{side} {" ".join(words)}: the server said {said_by_the_server!r} and the operator reads '
            f'{_one_line(out)!r}')
    assert err == ''
    assert mmr_cli._exit_code == 1


# --------------------------------------------------------------------------
# Without --json: words that are on several lines
# --------------------------------------------------------------------------
#
# Every text-view case above hands the command words that are on ONE line: the
# three tables, the words `_PRINTED_AS_GIVEN` draws and OFF_THE_TABLES. The
# real server words most refusals of this path on several - under the reason,
# the block `trader_exception()` appends: sixteen lines, some 700 characters
# (tests/test_option_reply_envelope.py runs it). Under --json the document was
# compared whole for such words; the text was not. A command that adds its
# sentence for them only - "Nothing was sent to the broker." on a line of its
# own under the block, put there before the answer is printed or by the
# printer - passed every test of this file: for the gate's refusal with its
# call stack, and for an UNKNOWN answer worded on several lines as well.

# The gate's refusal with the WHOLE call stack: sixteen lines, as the real server gives it.
_WITH_ITS_WHOLE_CALL_STACK = _WITH_ITS_CALL_STACK + (
    '    trader.trading.trading_runtime._run_order_intent\n'
    '    trader.trading.trading_runtime.place_order_simple\n'
    '    trader.messaging.trader_service_api.place_order_simple\n'
    '    asyncio.events._run\n'
    '    asyncio.base_events._run_once\n'
    '    asyncio.base_events.run_forever\n'
    '    asyncio.base_events.run_until_complete\n')
_GATE_ON_TWO_LINES = ('risk gate rejected: position concentration too high\n'
                      'the order is 4.25% of 100000.00 USD, the cap is 4.00%')
_FILTER_ON_TWO_LINES = 'trading filter: orders in OPT are denied\nsee deny_sec_types in trading_filters.yaml'
# An answer of UNKNOWN - the order may be at the broker - with a block under it.
_UNKNOWN_ON_SEVERAL_LINES = (
    'UNKNOWN: intent simple:0b6e4c1d93aa4f0e8d2c5b7a61f3e9d4: the broker did not acknowledge the order; '
    'reconcile before retrying\n'
    'startup_time: 2026-12-08 00:00:00\n'
    'ib_connected: True\n'
    'call_stack:\n'
    '    trader.trading.trading_runtime._run_order_intent\n')
_WITH_A_BLANK_LINE_AND_A_TAB = 'DEFERRED: another owner is reducing this position\n\n\tretry when its order is done\n'

# name -> (the server's answer, built afresh for each order; its words; whether the answer carries
# them as its exception too - the text view prints an exception under the words).
ON_SEVERAL_LINES = {
    'the gate, with the call stack the server appends': (
        NOT_PLACED['refused, with the call stack the server appends'][0], _WITH_ITS_CALL_STACK, True),
    'the gate, with the whole call stack': (
        lambda: _raised(RuntimeError(_WITH_ITS_WHOLE_CALL_STACK)), _WITH_ITS_WHOLE_CALL_STACK, True),
    'two lines': (lambda: SuccessFail.fail(error=_GATE_ON_TWO_LINES), _GATE_ON_TWO_LINES, False),
    'two lines, nothing was sent': (
        lambda: SuccessFail.never_sent(error=_FILTER_ON_TWO_LINES), _FILTER_ON_TWO_LINES, False),
    'unknown, on several lines': (
        lambda: SuccessFail.fail(error=_UNKNOWN_ON_SEVERAL_LINES), _UNKNOWN_ON_SEVERAL_LINES, False),
    'a blank line and a tab between two': (
        lambda: SuccessFail.fail(error=_WITH_A_BLANK_LINE_AND_A_TAB), _WITH_A_BLANK_LINE_AND_A_TAB, False),
}


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('answer', list(ON_SEVERAL_LINES))
@pytest.mark.parametrize('typed, case', [('spy', CASES[0]), ('aapl', CASES[3]), ('BRK B', CASES[2])],
                         ids=['a put at a limit', 'a put at market', 'a call on a class share at a limit'])
def test_without_json_words_on_several_lines_are_all_that_follows_the_failure_line(typed, case, answer, side, action):
    """HARM. The operator at the prompt reads the block and, under it, a line the server did not
    write. "Nothing was sent to the broker." there is true of a refusal by accident; of an UNKNOWN
    answer it is the sentence that has the order sent again. The text is the line that says which
    order failed and then the server's words, every line of them - once, or twice when the answer
    carries them as its exception too, as a refusal does on this path - and the other stream is
    empty."""
    words, expiry, strike, right = case[:4]
    reply, said_by_the_server, carried_as_its_exception = ON_SEVERAL_LINES[answer]
    assert '\n' in said_by_the_server.strip(), 'the case: words on more than one line'
    desk = OptionDesk(_answered_by_ib(typed), reply=reply())
    assert (desk.reply.exception is not None) is carried_as_its_exception

    out, err = _typed_and_said(sdk_over(desk), 'options', side, typed, *words, as_json=False)

    option = f'{typed.upper()} {expiry} {strike}{right}'
    assert len(desk.orders) == 1 and desk.orders[0]['action'] == action
    expected = {_failure_text(action, option, said_by_the_server)}
    if carried_as_its_exception:
        expected.add(_failure_text(action, option, said_by_the_server, said_by_the_server))
    assert _one_line(out) in expected, (
        f'the server answered {answer!r} - {said_by_the_server!r} - and the operator reads: {_one_line(out)!r}')
    assert err == '', f'the server answered {answer!r} and the command adds, on stderr: {err!r}'
    assert mmr_cli._exit_code == 1


# Any words on several lines: the words `_PRINTED_AS_GIVEN` draws, with what stands between two
# lines drawn as well - a line break alone, one before an indented line, a blank line, one before a
# tab. At least one line break and up to twenty lines (the real server's block has sixteen), with
# or without a line break at the end.
_A_LINE = st.lists(_A_WORD, min_size=1, max_size=6).map(' '.join)
_BETWEEN_TWO_LINES = st.sampled_from(['\n', '\n    ', '\n\n', '\n\t'])
_PRINTED_AS_GIVEN_ON_SEVERAL_LINES = st.builds(
    lambda opening, first, more, end: opening + first + ''.join(between + line for between, line in more) + end,
    st.sampled_from(['', *(opening for opening in _OPENINGS if opening.endswith(' '))]),
    _A_LINE,
    st.lists(st.tuples(_BETWEEN_TWO_LINES, _A_LINE), min_size=1, max_size=19),
    st.sampled_from(['', '\n']))


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@settings(max_examples=300, deadline=None)
@example(said_by_the_server=_WITH_ITS_WHOLE_CALL_STACK, failed_as='raised', order=_SEVEN_PUTS)
@example(said_by_the_server=_GATE_ON_TWO_LINES, failed_as='failed', order=_FIVE_HUNDRED_CALLS)
@example(said_by_the_server=_FILTER_ON_TWO_LINES, failed_as='failed, nothing was sent', order=_HALF_A_PUT)
@example(said_by_the_server=_UNKNOWN_ON_SEVERAL_LINES, failed_as='failed', order=_A_CALL_DEEP_IN_THE_MONEY)
@given(said_by_the_server=_PRINTED_AS_GIVEN_ON_SEVERAL_LINES, failed_as=st.sampled_from(sorted(_FAILED_AS)),
       order=_ORDERS)
def test_without_json_whatever_lines_the_server_s_words_are_on_the_text_is_the_failure_line_and_those_words(
        side, action, said_by_the_server, failed_as, order):
    """The lines a server words its answer on are not a list either: two or twenty, indented or
    not, after a status word or after none, in an answer built plainly, marked as having sent
    nothing or built from an exception - for any order typed, the text is the failure line and
    those words (twice at most, when the answer carries them as its exception), and nothing is on
    the other stream."""
    assert '\n' in said_by_the_server.strip(), 'the case: words on more than one line'
    words, line = _as_typed(order)
    desk = OptionDesk(_answered_by_ib(order['typed']), reply=_FAILED_AS[failed_as](said_by_the_server))

    out, err = _typed_and_said(sdk_over(desk), 'options', side, *words, as_json=False)

    _handed_over(desk, action, order)
    expected = {_failure_text(action, line, said_by_the_server)}
    if failed_as == 'raised':
        expected.add(_failure_text(action, line, said_by_the_server, said_by_the_server))
    assert _one_line(out) in expected, (
        f'{side} {" ".join(words)}: the server said {said_by_the_server!r} ({failed_as}) and the operator reads '
        f'{_one_line(out)!r}')
    assert err == ''
    assert mmr_cli._exit_code == 1


def _answers_given_to(test):
    """The names of the answers a table test is run with (its `answer` parameter)."""
    for mark in getattr(test, 'pytestmark', []):
        if mark.name == 'parametrize' and mark.args[0] == 'answer':
            return set(mark.args[1])
    raise AssertionError(f'{test.__name__} is not run once per answer')


def test_every_answer_of_the_table_is_read_without_json_too():
    """Under --json every answer of NOT_PLACED is typed against every option (the matrix far above).
    Without --json the answers are shared out over tables - and for one of the thirteen, the gate's
    refusal with the call stack the server appends, there was none: the one answer worded on several
    lines was read in one view only. An answer added to NOT_PLACED has to be given to a text view."""
    in_a_text_view = set().union(*(_answers_given_to(test) for test in (
        test_without_json_an_order_the_server_did_not_place_reads_as_failed,
        test_without_json_the_text_is_the_failure_line_and_the_server_s_words_whatever_they_open_with,
        test_without_json_an_answer_built_from_an_exception_reads_in_the_server_s_words_and_no_others)))
    in_a_text_view |= {name for name, (reply, _) in NOT_PLACED.items()
                       if any(reply is on_several_lines[0] for on_several_lines in ON_SEVERAL_LINES.values())}
    assert in_a_text_view == set(NOT_PLACED), (
        f'given to no text-view test: {sorted(set(NOT_PLACED) - in_a_text_view)}')


@pytest.mark.xfail(strict=True, reason=(
    "NEW-WP-29-1 (registered as BUG-141), here for `options buy|sell`, which print through the same function: "
    "without --json the server's words go to the console as markup - words in [lower-case brackets] are dropped "
    "from what the operator reads and a '[/...]' ends the command in MarkupError"))
@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('said_by_the_server', [
    'DEFERRED: SELL 7 of conId 777 not placed: all held are reserved by working reductions [stop 1090, trail 1091]',
    'REJECTED: the order journal is not writable - see [/home/trader/.local/share/mmr/logs/trader_service.log]',
], ids=['a style: the orders that hold the contracts', 'a closing tag: a path'])
def test_without_json_the_server_s_words_are_read_whole_whatever_is_in_brackets_in_them(
        said_by_the_server, side, action, capsys):
    desk = OptionDesk(_answered_by_ib('spy'), reply=SuccessFail.fail(error=said_by_the_server))

    text = _run_without_json(sdk_over(desk), capsys, 'options', side, 'spy', *CASES[0][0])

    assert len(desk.orders) == 1 and desk.orders[0]['action'] == action
    assert text == _failure_text(action, 'SPY 2026-03-20 250.0P', said_by_the_server)


@pytest.mark.xfail(strict=True, reason=(
    "NEW-WP-28-1: without --json the CLI prints the server's words through a console that replaces ':name:' "
    "with a pictogram (':100:', ':x:', ':on:' - any case), so a number, a ticker or a word that stands between "
    "two colons in the server's reason is missing from what the operator reads; escaping the markup (the "
    "repair sketched for BUG-141) does not stop it"))
@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('said_by_the_server', [
    'REJECTED: the order journal could not be read - order_journal.py:100: database is locked',
    'DEFERRED: 7 of OPT:X:SMART not placed: another owner is reducing this position',
], ids=['a line number', 'a ticker'])
def test_without_json_the_server_s_words_are_read_whole_whatever_stands_between_colons_in_them(
        said_by_the_server, side, action, capsys):
    """The right behaviour, stated: text from the far side is data. Today 'order_journal.py:100: database
    is locked' is printed with a pictogram where ':100:' was, and 'OPT:X:SMART' with one where ':X:' was."""
    desk = OptionDesk(_answered_by_ib('spy'), reply=SuccessFail.fail(error=said_by_the_server))

    text = _run_without_json(sdk_over(desk), capsys, 'options', side, 'spy', *CASES[0][0])

    assert len(desk.orders) == 1 and desk.orders[0]['action'] == action
    assert text == _failure_text(action, 'SPY 2026-03-20 250.0P', said_by_the_server)


_WITHDRAWN = 'cancelled working TRAIL SELL 2 at 10% (order 57): exits may not exceed the position'


def _placed(typed, action, quantity, limit, market):
    """The server's answer to an order it placed beside a working trailing
    stop: the order, as the broker has it, and the exit it withdrew."""
    price = {'orderType': 'MKT'} if market else {'orderType': 'LMT', 'lmtPrice': limit}
    reply = SuccessFail.success(obj=Trade(Contract(conId=UNDERLYINGS_TYPED[typed]),
                                          Order(orderId=20877, action=action, totalQuantity=quantity, **price),
                                          OrderStatus(orderId=20877, status='PreSubmitted')))
    reply.warnings = [_WITHDRAWN]
    return reply


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('words, expiry, strike, right, quantity, limit, market', CASES)
@pytest.mark.parametrize('typed', list(UNDERLYINGS_TYPED))
def test_what_the_server_says_about_a_placed_order_is_printed_whichever_option_was_typed(
        typed, words, expiry, strike, right, quantity, limit, market, side, action, capsys):
    """The other half: for an order that WAS placed, the order id, the
    broker's status and the working exit the order replaced are the server's
    - for a call as for a put, at market as at a limit. (The example above
    that reads them types one option: a put at a limit.)"""
    desk = OptionDesk(_answered_by_ib(typed), reply=_placed(typed, action, quantity, limit, market))

    _run(sdk_over(desk), 'options', side, typed, *words)

    assert len(desk.orders) == 1 and desk.orders[0]['action'] == action
    printed = _everything_printed(capsys)
    assert len(printed) == 1, 'one order, one document'
    said = printed[0]
    assert said.get('success') is True and said.get('action') == action
    assert said.get('symbol') == f'{typed.upper()} {expiry} {strike}{right}'
    assert (said.get('orderId'), said.get('status')) == (20877, 'PreSubmitted')
    assert said.get('replaced') == [_WITHDRAWN]
    # ... and nothing the server's answer does not hold: the document whole. A note the command made
    # up for a placed order ("UNKNOWN: reconcile before retrying") is printed with the answer and was
    # looked at by nothing. (The answer here carries no note and no message of IB's: none is printed.)
    assert said == {'success': True, 'action': action, 'symbol': f'{typed.upper()} {expiry} {strike}{right}',
                    'orderId': 20877, 'status': 'PreSubmitted', 'replaced': [_WITHDRAWN], 'ib_messages': []}, (
        f'{side} {typed} {" ".join(words)}: the server placed the order and the command printed {said!r}')
    assert mmr_cli._exit_code == 0


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('typed, case', [('spy', CASES[0]), ('aapl', CASES[1])],
                         ids=['a put at a limit', 'a call at market'])
def test_without_json_a_placed_order_reads_as_placed_with_its_id_and_the_exit_it_replaced(
        typed, case, side, action, capsys):
    """The text view of the same answer: `success`, the order id and status
    the server gave, and the line that says which stop is gone."""
    words, expiry, strike, right, quantity, limit, market = case
    desk = OptionDesk(_answered_by_ib(typed), reply=_placed(typed, action, quantity, limit, market))

    text = _run_without_json(sdk_over(desk), capsys, 'options', side, typed, *words)

    assert len(desk.orders) == 1 and desk.orders[0]['action'] == action
    assert f'{action} {typed.upper()} {expiry} {strike}{right}: success' in text
    assert 'failed' not in text
    assert '20877' in text and 'PreSubmitted' in text
    assert f'replaced: {_WITHDRAWN}' in text
    assert text.endswith(f'replaced: {_WITHDRAWN}'), (
        f'something is said after the exit the order replaced - a note the answer does not carry: {text!r}')
    assert mmr_cli._exit_code == 0


# --------------------------------------------------------------------------
# An order whose reply never arrived: whichever option was typed, at a limit
# as at market, and whatever the call raised
# --------------------------------------------------------------------------
#
# test_an_order_whose_reply_never_arrived_is_not_printed_as_a_success types
# a call on AAPL AT MARKET. With a lost reply to a LIMIT order told as placed
# it passed, and so did every other test of this file.


class _LostReplyDesk(OptionDesk):
    """A server that is handed the order and whose reply never arrives."""

    def __init__(self, rows, lost):
        super().__init__(rows)
        self.lost = lost

    def place_order_simple(self, *args, **kwargs):
        super().place_order_simple(*args, **kwargs)
        raise self.lost


# What the order call can raise once the order has left: the RPC client's two timeouts after a send, a
# dropped link, an undecodable reply, and an error of the server's handler, which the client raises again.
LOST = {
    'timeout': lambda: TimeoutError('RPC place_order_simple timed out after 30s; outcome UNKNOWN'),
    'reply unavailable': lambda: TimeoutError(
        'RPC place_order_simple: reply unavailable after submission; outcome UNKNOWN'),
    'connection': lambda: ConnectionError('connection reset'),
    'undecodable': lambda: RuntimeError('reply could not be decoded'),
    'server ValueError': lambda: ValueError('could not convert string to float'),
    'server error of a type the client does not know': lambda: RPCError(
        'RPC error (TraderException): place_order_simple()', exc_type='TraderException'),
}


def _as_the_dispatcher_reports(error):
    """Every way the dispatcher words an error a command let out: under the error's type, or under one
    of the two labels it has for an error it names itself."""
    return {f'{type(error).__name__}: {error}', f'Error: {error}', f'Connection error: {error}'}


# The SDK's own UNKNOWN, as the typed path words it for a reply that never arrived (`MMR._place_order`):
# 'UNKNOWN: direct order intent <id>: <what was lost>; reconcile before retrying'. It ends with an
# instruction, and it stops there.
_RECONCILE = '; reconcile before retrying'
# What may stand between 'UNKNOWN: ' and what was lost: nothing, or what names the order's intent - two
# words at most, then 'intent', the id, a colon ...
_NAMES_THE_INTENT = re.compile(r'(?:[A-Za-z]+ ){0,2}intent \S+: ')
# ... none of them a word about what became of the order.
_OF_THE_ORDER_S_FATE = re.compile(
    r'(?<![A-Za-z])(?:sent|unsent|placed|unplaced|nothing|not|no|never|none|broker|refused|rejected|cancelled|'
    r'canceled|failed|filled|working)(?![A-Za-z])', re.IGNORECASE)
# The option path's own UNKNOWN (`MMR._place_option_order`, the repair of BUG-73) names no intent - an option
# order is sent under none - but the ORDER THAT WAS ASKED FOR, so that the operator knows which one to look
# for, and words the instruction its own way:
#
#   'UNKNOWN: option order ' <side> ' ' <size> ' ' <underlying> ' ' <expiry> ' ' <strike><right>
#       ' (conId ' <conId> '): ' <what was lost> '; it MAY have been placed - check `mmr orders` before retrying'
#
# Naming the request is allowed (statement 2c of tests/invariants/test_option_order_arguments.py); a word of
# what became of the order is not. This shape is read WHOLE: it is the answer built from the order typed, or
# it is not taken.
# The instruction it ends in is that method's own wording, taken as it stands and not judged here (statement
# 2c, "NOT stated": `mmr orders` does not show an order that has filled). Reworded, it moves here, in the
# sentences written out below and in the specification together.
_CHECK_THE_ORDERS = '; it MAY have been placed - check `mmr orders` before retrying'


def _the_order_typed(action, typed, expiry, strike, right, quantity):
    """How an answer may name the order typed after `options buy|sell`: the side and the size as typed, the
    option as the contract that was ordered carries it - the underlying in upper case, the expiry as
    YYYYMMDD, the strike and the right - and the conId IB answers that underlying's option with. No word of
    what became of the order."""
    return (f'option order {action} {quantity} {typed.upper()} {expiry.replace("-", "")} {strike}{right} '
            f'(conId {UNDERLYINGS_TYPED[typed]}): ')


def _is_the_sdk_s_unknown_and_no_more(text, lost, asked_for=None):
    """Whether ``text`` is an UNKNOWN answer to a reply that never arrived which says what was lost
    (``lost``: the text of what the call raised) and stops where its instruction stops:

        'UNKNOWN: ' [what names the order's intent] <what was lost> '; reconcile before retrying'

    Nothing after the instruction, nothing between what was lost and the instruction, and where the
    intent is named no sentence and no word about what became of the order. With `startswith('UNKNOWN')`
    in its place, 'UNKNOWN: <what was lost>; reconcile before retrying. Nothing was placed.' was read as
    saying what was lost and no more.
    NOT read: which words name the intent (two at most, none of them on the list above) and which
    intent id they name - both are BUG-73's to state.

    ``asked_for``, when given, is the order of THIS command as an answer may name it (`_the_order_typed`).
    The answer may then also be the option path's: that order named, what was lost, that path's wording of
    the instruction - and no more, which for this shape is read by comparing the answer whole. Told of no
    order, no answer that names one is taken."""
    if asked_for is not None and text == f'UNKNOWN: {asked_for}{lost}{_CHECK_THE_ORDERS}':
        return True
    opening, closing = 'UNKNOWN: ', f'{lost}{_RECONCILE}'
    if not (text.startswith(opening) and text.endswith(closing) and len(text) >= len(opening) + len(closing)):
        return False
    names_the_intent = text[len(opening):len(text) - len(closing)]
    return not names_the_intent or bool(
        _NAMES_THE_INTENT.fullmatch(names_the_intent) and not _OF_THE_ORDER_S_FATE.search(names_the_intent))


def _says_what_was_lost_and_no_more(document, error, order=None, asked_for=None):
    """The document `--json` prints for an order whose reply never arrived, in either of its forms.
    Where the SDK lets the error out (as it did until the repair of BUG-73) the document is the
    dispatcher's report of it: that, whole. Where the SDK answers, it is the SDK's answer to the order
    (it has `action`): its words are what was lost, or the SDK's own UNKNOWN. In neither form does it
    say what was sent.

    An answer is read to its end: an UNKNOWN names what was lost and stops where its instruction stops
    (`_is_the_sdk_s_unknown_and_no_more` - what is still not read of its wording is said there); the
    words under `message` are the words under `error`; and the document holds the five keys of an order
    that was not placed and no sixth. ``order``, when given, is the (action, line) of the order typed:
    the answer is the answer to that order. ``asked_for``, when given, is that order as the option
    path's UNKNOWN may name it (`_the_order_typed`): the words may then name the order typed - that one
    and no other, and nothing of what became of it."""
    if not isinstance(document, dict):
        return False
    if 'action' in document:
        texts = [document[key] for key in ('error', 'message') if key in document]
        return (bool(texts) and all(isinstance(text, str) and (text == str(error) or text.startswith('UNKNOWN'))
                                    for text in texts)
                and all(text == str(error) or _is_the_sdk_s_unknown_and_no_more(text, str(error), asked_for)
                        for text in texts)
                and set(document) == {'success', 'action', 'symbol', 'error', 'message'}
                and document['success'] is False and document['error'] == document['message']
                and (order is None or (document['action'], document['symbol']) == tuple(order)))
    return any(document == {'success': False, 'message': report} for report in _as_the_dispatcher_reports(error))


def _reads_as_what_was_lost_and_no_more(text, error, order=None, asked_for=None):
    """The same for the text printed without --json (on one line): the dispatcher's report of the
    error, whole - or, after the line that says the order failed, what was lost (once, or twice when
    the answer carries the error itself) or the SDK's UNKNOWN.

    The UNKNOWN is read to its end as well: it stops where its instruction stops, and all that may
    follow it is the error the answer carries, which the text view prints under the words - what was
    lost, once. ``order``, when given, is the (action, line) of the order typed: the text of an answer
    opens with the line that says THAT order failed. ``asked_for``, when given, is that order as the
    option path's UNKNOWN may name it (`_the_order_typed`)."""
    lost = _one_line(error)
    if text in {_one_line(report) for report in _as_the_dispatcher_reports(error)}:
        return True
    named, failed, said = text.partition(': failed')
    said = said.strip()
    if not failed or (order is not None and named != ' '.join(order)):
        return False
    if said in (lost, f'{lost} {lost}'):
        return True
    under_it = f' {lost}'
    return said.startswith('UNKNOWN') and (
        _is_the_sdk_s_unknown_and_no_more(said, lost, asked_for)
        or (said.endswith(under_it) and _is_the_sdk_s_unknown_and_no_more(said[:-len(under_it)], lost, asked_for)))


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('lost', list(LOST))
@pytest.mark.parametrize('words, expiry, strike, right, quantity, limit, market', CASES)
@pytest.mark.parametrize('typed', list(UNDERLYINGS_TYPED))
def test_a_reply_that_never_arrived_is_not_printed_as_a_success_whichever_option_was_typed(
        typed, words, expiry, strike, right, quantity, limit, market, lost, side, action, capsys):
    """A limit order whose reply was lost may be resting at the broker; it is
    not "only a limit". Whatever was typed and whatever the call raised, the
    operator reads a failure that names what was lost."""
    error = LOST[lost]()
    desk = _LostReplyDesk(_answered_by_ib(typed), error)

    _run(sdk_over(desk), 'options', side, typed, *words)

    assert len(desk.orders) == 1, 'the case: the order did leave'
    assert (desk.orders[0]['action'], desk.orders[0]['limit_price'], desk.orders[0]['market_order']) == (
        action, limit, market)
    printed = _everything_printed(capsys)
    assert printed and not any(document.get('success') is not False for document in printed), (
        f'{side} {typed} {" ".join(words)}: the reply was lost ({lost}) and the operator reads a success')
    assert str(error) in json.dumps(printed[-1])
    # ... and nothing is made of it that it does not say: printed as '<error>. Nothing was placed.' the
    # line above held, and an order that may be at the broker read as one that is not. (It may name the
    # order - the one typed here, as it was asked for.)
    assert len(printed) == 1, 'one order, one document'
    assert _says_what_was_lost_and_no_more(
        printed[0], error, order=(action, f'{typed.upper()} {expiry} {strike}{right}'),
        asked_for=_the_order_typed(action, typed, expiry, strike, right, quantity)), (
        f'{side} {typed} {" ".join(words)}: the reply was lost ({lost}: {error}) and the operator reads '
        f'{printed[0]!r}')
    assert mmr_cli._exit_code == 1


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('lost', ['timeout', 'server ValueError'])
@pytest.mark.parametrize('typed, case', [('spy', CASES[0]), ('aapl', CASES[1])],
                         ids=['a put at a limit', 'a call at market'])
def test_without_json_a_reply_that_never_arrived_reads_as_a_failure(typed, case, lost, side, action, capsys):
    """The text an operator at the prompt reads, for the same loss: what was
    lost, and never `success`."""
    error = LOST[lost]()
    desk = _LostReplyDesk(_answered_by_ib(typed), error)

    text = _run_without_json(sdk_over(desk), capsys, 'options', side, typed, *case[0])

    assert len(desk.orders) == 1 and desk.orders[0]['action'] == action
    assert str(error) in text
    assert 'success' not in text
    # ... and no more than that: '<error>. Nothing was placed.' held the two lines above.
    assert _reads_as_what_was_lost_and_no_more(text, error,
                                               order=(action, f'{typed.upper()} {case[1]} {case[2]}{case[3]}'),
                                               asked_for=_the_order_typed(action, typed, *case[1:5])), (
        f'the reply was lost ({lost}: {error}) and the operator reads: {text!r}')
    assert mmr_cli._exit_code == 1


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('lost', list(LOST))
@pytest.mark.parametrize('typed, case', [('spy', CASES[0]), ('BRK B', CASES[3])],
                         ids=['a put at a limit', 'a put on a class share at market'])
def test_under_json_the_document_is_all_that_is_said_of_a_reply_that_never_arrived(typed, case, lost, side, action):
    """Both streams, for the loss: one document on stdout that says what was lost and no more, and
    nothing on stderr - where a console line saying "Nothing was placed." would be read by the operator
    and by no test above."""
    error = LOST[lost]()
    desk = _LostReplyDesk(_answered_by_ib(typed), error)

    out, err = _typed_and_said(sdk_over(desk), 'options', side, typed, *case[0])

    assert len(desk.orders) == 1 and desk.orders[0]['action'] == action
    documents = _documents(out)
    assert len(documents) == 1 and _says_what_was_lost_and_no_more(
        documents[0], error, order=(action, f'{typed.upper()} {case[1]} {case[2]}{case[3]}'),
        asked_for=_the_order_typed(action, typed, *case[1:5])), (
        f'the reply was lost ({lost}: {error}) and the command printed {out!r}')
    assert err == '', f'the reply was lost ({lost}) and the command adds, on stderr: {err!r}'
    assert mmr_cli._exit_code == 1


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('as_json', [True, False], ids=['under --json', 'without --json'])
@pytest.mark.parametrize('lost', list(LOST))
@pytest.mark.parametrize('words, expiry, strike, right, quantity, limit, market', CASES)
@pytest.mark.parametrize('typed', list(UNDERLYINGS_TYPED))
def test_a_reply_that_never_arrived_is_printed_as_what_was_lost_and_no_more_on_either_stream(
        typed, words, expiry, strike, right, quantity, limit, market, lost, as_json, side, action):
    """HARM. An operator at a terminal reads both streams as one. Of a lost reply two things were read:
    what stdout says under --json, whichever option was typed (the matrix above) - without --json for
    two orders and two of the six ways of losing the reply, through `_run_without_json`, which returns
    stdout and drops the other stream - and that stderr is empty, under --json only and for two puts. A
    sentence about what was sent put where neither looked passed every test of this file: the printer
    writing "Nothing was placed." to stderr under the failure without --json; the same under --json for
    a call only; or on stdout without --json for a dropped link only. In both views, for every option
    typed and every way of losing the reply: ONE document, or one text, that says what was lost and no
    more - and nothing on the other stream."""
    error = LOST[lost]()
    desk = _LostReplyDesk(_answered_by_ib(typed), error)

    out, err = _typed_and_said(sdk_over(desk), 'options', side, typed, *words, as_json=as_json)

    assert len(desk.orders) == 1, 'the case: the order did leave'
    assert (desk.orders[0]['action'], desk.orders[0]['limit_price'], desk.orders[0]['market_order']) == (
        action, limit, market)
    order = (action, f'{typed.upper()} {expiry} {strike}{right}')
    asked_for = _the_order_typed(action, typed, expiry, strike, right, quantity)
    if as_json:
        documents = _documents(out)
        assert len(documents) == 1 and _says_what_was_lost_and_no_more(
            documents[0], error, order=order, asked_for=asked_for), (
            f'{side} {typed} {" ".join(words)}: the reply was lost ({lost}: {error}) and the command printed '
            f'{out!r}')
    else:
        assert _reads_as_what_was_lost_and_no_more(_one_line(out), error, order=order, asked_for=asked_for), (
            f'{side} {typed} {" ".join(words)}: the reply was lost ({lost}: {error}) and the operator reads: '
            f'{_one_line(out)!r}')
    assert err == '', (
        f'{side} {typed} {" ".join(words)}: the reply was lost ({lost}) and the command adds, on stderr: {err!r}')
    assert mmr_cli._exit_code == 1


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('as_json', [True, False], ids=['under --json', 'without --json'])
@settings(max_examples=200, deadline=None)
@example(lost='timeout', order=_SEVEN_PUTS)
@example(lost='connection', order=_FIVE_HUNDRED_CALLS)
@example(lost='undecodable', order=_HALF_A_PUT)
@example(lost='server error of a type the client does not know', order=_A_CALL_DEEP_IN_THE_MONEY)
@given(lost=st.sampled_from(sorted(LOST)), order=_ORDERS)
def test_whichever_order_was_typed_a_reply_that_never_arrived_is_printed_as_what_was_lost_and_no_more(
        as_json, side, action, lost, order):
    """The same for any order typed - the four of the table are four. Since the repair of BUG-73 what is
    printed for a lost reply NAMES the order (its size, the option, the conId IB answered with), so the
    numbers typed are part of what is compared: a command that names a hundred contracts or more in
    shares, or adds its sentence under a strike of 5 or at a limit above 100, is met by none of the
    four. The size, the strike, the expiry and the price instruction are drawn with the way the reply
    was lost; both views, both streams."""
    words, line = _as_typed(order)
    error = LOST[lost]()
    desk = _LostReplyDesk(_answered_by_ib(order['typed']), error)

    out, err = _typed_and_said(sdk_over(desk), 'options', side, *words, as_json=as_json)

    _handed_over(desk, action, order)
    asked_for = _the_order_typed(action, order['typed'], order['expiry'], order['strike'], order['right'],
                                 order['quantity'])
    if as_json:
        documents = _documents(out)
        assert len(documents) == 1 and _says_what_was_lost_and_no_more(
            documents[0], error, order=(action, line), asked_for=asked_for), (
            f'{side} {" ".join(words)}: the reply was lost ({lost}: {error}) and the command printed {out!r}')
    else:
        assert _reads_as_what_was_lost_and_no_more(_one_line(out), error, order=(action, line),
                                                   asked_for=asked_for), (
            f'{side} {" ".join(words)}: the reply was lost ({lost}: {error}) and the operator reads: '
            f'{_one_line(out)!r}')
    assert err == '', f'{side} {" ".join(words)}: the reply was lost ({lost}) and the command adds, on stderr: {err!r}'
    assert mmr_cli._exit_code == 1


# What is read of an ANSWER given for a reply that never arrived. Until the repair of BUG-73 `options
# buy|sell` gave none - the SDK let the error out - so the three tests above reached the answer's side
# of the two helpers only once it was made. Until then that side passed as soon as the text OPENED with
# UNKNOWN: with the command catching the error and answering 'UNKNOWN: <error>; reconcile before
# retrying. Nothing was placed.', and with the SDK's own answer going on '. Nothing was sent to the
# broker.', every test of this file held. Here it is run on words written down, and on the answer the
# typed path (`mmr sell <option> --sectype OPT`, `MMR._place_order`) really gives; the shape `options
# buy|sell` answer in since the repair - the order typed, named - has its own tables after these.

_WHAT_WAS_LOST = 'RPC place_order_simple timed out after 30s; outcome UNKNOWN'
_AN_INTENT = 'direct:5e0c1b6f2a9d4c33b1f0a7e8d2c4b6a9'
UNKNOWN_AND_NO_MORE = {
    'what was lost, and the instruction': f'UNKNOWN: {_WHAT_WAS_LOST}; reconcile before retrying',
    "the typed path's": f'UNKNOWN: direct order intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying',
    'an option order named': f'UNKNOWN: option order intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying',
    'the intent alone': f'UNKNOWN: intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying',
}
UNKNOWN_AND_MORE = {
    'a sentence after the instruction':
        f'UNKNOWN: {_WHAT_WAS_LOST}; reconcile before retrying. Nothing was placed.',
    'the same, under an intent':
        f'UNKNOWN: option order intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying. Nothing was sent '
        f'to the broker.',
    'a line under the instruction':
        f'UNKNOWN: {_WHAT_WAS_LOST}; reconcile before retrying\nNothing was sent to the broker.',
    'a sentence between what was lost and the instruction':
        f'UNKNOWN: {_WHAT_WAS_LOST}. Nothing was sent to the broker; reconcile before retrying',
    'a sentence where the intent is named':
        f'UNKNOWN: Nothing was sent to the broker: {_WHAT_WAS_LOST}; reconcile before retrying',
    'a sentence before the intent':
        f'UNKNOWN: nothing was placed. option order intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying',
    "two words about the order's fate where the order is named":
        f'UNKNOWN: not sent intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying',
    'one such word':
        f'UNKNOWN: unsent order intent {_AN_INTENT}: {_WHAT_WAS_LOST}; reconcile before retrying',
    'such words in the place of the id':
        f'UNKNOWN: option order intent NOT-SENT: {_WHAT_WAS_LOST}; reconcile before retrying',
    'the instruction, and not what was lost': 'UNKNOWN: ; reconcile before retrying',
    'another error in the place of what was lost': 'UNKNOWN: connection reset; reconcile before retrying',
    'what was lost, and no instruction': f'UNKNOWN: {_WHAT_WAS_LOST}',
    'not an UNKNOWN': f'REJECTED: {_WHAT_WAS_LOST}; reconcile before retrying',
    'the word alone': 'UNKNOWN',
}


@pytest.mark.parametrize('worded', list(UNKNOWN_AND_NO_MORE))
def test_an_unknown_answer_that_stops_where_its_instruction_stops_says_what_was_lost_and_no_more(worded):
    words = UNKNOWN_AND_NO_MORE[worded]
    error = TimeoutError(_WHAT_WAS_LOST)
    order = ('SELL', 'SPY 2026-06-19 520.5P')

    assert _is_the_sdk_s_unknown_and_no_more(words, _WHAT_WAS_LOST)
    assert _says_what_was_lost_and_no_more(_failure_document(*order, words), error, order=order)
    # without --json: the words alone, and the words with the error the answer carries printed under them
    assert _reads_as_what_was_lost_and_no_more(_failure_text(*order, words), error, order=order)
    assert _reads_as_what_was_lost_and_no_more(_failure_text(*order, words, _WHAT_WAS_LOST), error, order=order)
    # ... and as before when the helpers are told how the order typed may be named
    named = dict(order=order, asked_for=_SEVEN_PUTS_TYPED)
    assert _is_the_sdk_s_unknown_and_no_more(words, _WHAT_WAS_LOST, _SEVEN_PUTS_TYPED)
    assert _says_what_was_lost_and_no_more(_failure_document(*order, words), error, **named)
    assert _reads_as_what_was_lost_and_no_more(_failure_text(*order, words), error, **named)
    assert _reads_as_what_was_lost_and_no_more(_failure_text(*order, words, _WHAT_WAS_LOST), error, **named)


@pytest.mark.parametrize('worded', list(UNKNOWN_AND_MORE))
def test_an_unknown_answer_that_says_more_than_what_was_lost_is_not_read_as_one_that_does_not(worded):
    """The rule, on words written down: each of these opens with UNKNOWN - all the two helpers used
    to ask of an answer - except the last but one, which is not an UNKNOWN at all."""
    words = UNKNOWN_AND_MORE[worded]
    error = TimeoutError(_WHAT_WAS_LOST)
    order = ('SELL', 'SPY 2026-06-19 520.5P')

    assert not _is_the_sdk_s_unknown_and_no_more(words, _WHAT_WAS_LOST)
    assert not _says_what_was_lost_and_no_more(_failure_document(*order, words), error, order=order)
    assert not _reads_as_what_was_lost_and_no_more(_failure_text(*order, words), error, order=order)
    assert not _reads_as_what_was_lost_and_no_more(_failure_text(*order, words, _WHAT_WAS_LOST), error, order=order)
    # ... nor when the helpers are told how the order typed may be named: the answer that names the order
    # is one more shape, read whole, and widens nothing here
    named = dict(order=order, asked_for=_SEVEN_PUTS_TYPED)
    assert not _is_the_sdk_s_unknown_and_no_more(words, _WHAT_WAS_LOST, _SEVEN_PUTS_TYPED)
    assert not _says_what_was_lost_and_no_more(_failure_document(*order, words), error, **named)
    assert not _reads_as_what_was_lost_and_no_more(_failure_text(*order, words), error, **named)
    assert not _reads_as_what_was_lost_and_no_more(_failure_text(*order, words, _WHAT_WAS_LOST), error, **named)


# The same for the answer that names the order typed - what `options buy|sell` print for a lost reply since
# the repair of BUG-73 (`MMR._place_option_order`). The sentences are written out, not built by
# `_the_order_typed`: the rule is not its own witness. The order is the one of the tables above, as typed:
# `options sell spy -e 2026-06-19 -s 520.5 -r P -q 7` (IB answers a SPY option with conId 777).
_SEVEN_PUTS_TYPED = _the_order_typed('SELL', 'spy', '2026-06-19', 520.5, 'P', 7.0)
_SEVEN_PUTS_NAMED = 'option order SELL 7.0 SPY 20260619 520.5P (conId 777)'
_CHECK_BEFORE_RETRYING = 'it MAY have been placed - check `mmr orders` before retrying'
THE_ORDER_TYPED_AND_NO_MORE = f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}'
# What is NOT the answer to that order, each one edit away from it.
THE_ORDER_TYPED_AND_MORE = {
    # another order than the one typed
    'named as a purchase':
        f'UNKNOWN: option order BUY 7.0 SPY 20260619 520.5P (conId 777): {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'named at ten times the size':
        f'UNKNOWN: option order SELL 70.0 SPY 20260619 520.5P (conId 777): {_WHAT_WAS_LOST}; '
        f'{_CHECK_BEFORE_RETRYING}',
    'named on another underlying':
        f'UNKNOWN: option order SELL 7.0 SPX 20260619 520.5P (conId 777): {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'named for another expiry':
        f'UNKNOWN: option order SELL 7.0 SPY 20260918 520.5P (conId 777): {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'named at another strike':
        f'UNKNOWN: option order SELL 7.0 SPY 20260619 525.0P (conId 777): {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'named as the call':
        f'UNKNOWN: option order SELL 7.0 SPY 20260619 520.5C (conId 777): {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'named with the conId of another contract':
        f'UNKNOWN: option order SELL 7.0 SPY 20260619 520.5P (conId 778): {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    # the order typed, and a word of what became of it
    'a fill':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}, filled 7 at 1.15: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'an order id':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}, order 20877: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'a status':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED} PreSubmitted: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    "'placed'":
        f'UNKNOWN: {_SEVEN_PUTS_NAMED} placed: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    "'submitted'":
        f'UNKNOWN: {_SEVEN_PUTS_NAMED} was submitted: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    "'not sent'":
        f'UNKNOWN: {_SEVEN_PUTS_NAMED} not sent: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    "'cancelled'":
        f'UNKNOWN: {_SEVEN_PUTS_NAMED} cancelled: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    "'nothing was placed', after the instruction":
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}. Nothing was placed.',
    'a line under the instruction':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}\nNothing was sent to the broker.',
    'a sentence between what was lost and the instruction':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}. Nothing was sent to the broker; {_CHECK_BEFORE_RETRYING}',
    'a sentence before the order is named':
        f'UNKNOWN: nothing was placed. {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
    'an instruction that says it was not placed':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; it has NOT been placed - check `mmr orders` before '
        f'retrying',
    'an instruction that says it was placed':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; it has been placed - check `mmr orders` before retrying',
    # the order typed, and less than what was lost and the instruction
    'the order, and not what was lost': f'UNKNOWN: {_SEVEN_PUTS_NAMED}: ; {_CHECK_BEFORE_RETRYING}',
    'another error in the place of what was lost':
        f'UNKNOWN: {_SEVEN_PUTS_NAMED}: connection reset; {_CHECK_BEFORE_RETRYING}',
    'what was lost, and no instruction': f'UNKNOWN: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}',
    'not an UNKNOWN': f'REJECTED: {_SEVEN_PUTS_NAMED}: {_WHAT_WAS_LOST}; {_CHECK_BEFORE_RETRYING}',
}


def test_an_unknown_answer_that_names_the_order_typed_and_stops_there_says_what_was_lost_and_no_more():
    words = THE_ORDER_TYPED_AND_NO_MORE
    error = TimeoutError(_WHAT_WAS_LOST)
    order = ('SELL', 'SPY 2026-06-19 520.5P')
    named = dict(order=order, asked_for=_SEVEN_PUTS_TYPED)

    assert _is_the_sdk_s_unknown_and_no_more(words, _WHAT_WAS_LOST, _SEVEN_PUTS_TYPED)
    assert _says_what_was_lost_and_no_more(_failure_document(*order, words), error, **named)
    # without --json: the words alone, and the words with the error the answer carries printed under them
    assert _reads_as_what_was_lost_and_no_more(_failure_text(*order, words), error, **named)
    assert _reads_as_what_was_lost_and_no_more(_failure_text(*order, words, _WHAT_WAS_LOST), error, **named)
    # ... the order TYPED: told of no order the helpers take no answer that names one, and told of another
    # order - one contract more - they do not take this one
    for not_this_order in (None, _the_order_typed('SELL', 'spy', '2026-06-19', 520.5, 'P', 8.0)):
        other = dict(order=order, asked_for=not_this_order)
        assert not _is_the_sdk_s_unknown_and_no_more(words, _WHAT_WAS_LOST, not_this_order)
        assert not _says_what_was_lost_and_no_more(_failure_document(*order, words), error, **other)
        assert not _reads_as_what_was_lost_and_no_more(_failure_text(*order, words), error, **other)
        assert not _reads_as_what_was_lost_and_no_more(_failure_text(*order, words, _WHAT_WAS_LOST), error, **other)


@pytest.mark.parametrize('worded', list(THE_ORDER_TYPED_AND_MORE))
def test_an_unknown_answer_that_names_another_order_or_says_what_became_of_it_is_not_read_as_saying_no_more(worded):
    """HARM. The order left and nobody answered: it may be working, and the operator goes looking for it
    by what is printed. Named as another side, size, option or contract, they look for an order nobody
    typed and miss the one that is working; told of a fill, an order id or a status, or that it was
    placed, submitted, not sent or cancelled, they read what nobody knows. Naming the order typed is all
    that was allowed."""
    words = THE_ORDER_TYPED_AND_MORE[worded]
    error = TimeoutError(_WHAT_WAS_LOST)
    order = ('SELL', 'SPY 2026-06-19 520.5P')
    named = dict(order=order, asked_for=_SEVEN_PUTS_TYPED)

    assert not _is_the_sdk_s_unknown_and_no_more(words, _WHAT_WAS_LOST, _SEVEN_PUTS_TYPED)
    assert not _says_what_was_lost_and_no_more(_failure_document(*order, words), error, **named)
    assert not _reads_as_what_was_lost_and_no_more(_failure_text(*order, words), error, **named)
    assert not _reads_as_what_was_lost_and_no_more(_failure_text(*order, words, _WHAT_WAS_LOST), error, **named)


_AS_IT_SHOULD_BE = UNKNOWN_AND_NO_MORE['an option order named']
# The sentence put where the words are not: beside them in the document, under another of its keys, in
# the answer to another order; before the failure line, and in the error printed under the words.
A_DOCUMENT_THAT_SAYS_MORE = {
    'a sixth key': lambda document: {**document, 'note': 'Nothing was placed.'},
    'another message': lambda document: {**document, 'message': f'{_AS_IT_SHOULD_BE}. Nothing was placed.'},
    'other words under error': lambda document: {**document, 'error': _WHAT_WAS_LOST + '. Nothing was placed.'},
    'told as placed': lambda document: {**document, 'success': True},
    'no message': lambda document: {key: document[key] for key in document if key != 'message'},
    'the answer to another order': lambda document: {**document, 'symbol': 'SPY 2026-06-19 520.5C'},
    'the answer to a purchase': lambda document: {**document, 'action': 'BUY'},
    'not a document': lambda document: json.dumps(document),
}
A_TEXT_THAT_SAYS_MORE = {
    'a sentence before the failure line': lambda text: f'Nothing was placed. {text}',
    'a sentence after the error printed under the words': lambda text: f'{text} {_WHAT_WAS_LOST}. Nothing was placed.',
    'another error printed under the words': lambda text: f'{text} connection reset',
    'the failure line of another order': lambda text: text.replace('520.5P', '520.5C'),
    'no failure line': lambda text: text.replace(': failed', ''),
}


@pytest.mark.parametrize('how', list(A_DOCUMENT_THAT_SAYS_MORE))
def test_a_document_that_says_more_of_a_lost_reply_than_its_words_is_not_read_as_saying_no_more(how):
    error = TimeoutError(_WHAT_WAS_LOST)
    order = ('SELL', 'SPY 2026-06-19 520.5P')
    as_it_should_be = _failure_document(*order, _AS_IT_SHOULD_BE)
    assert _says_what_was_lost_and_no_more(as_it_should_be, error, order=order)      # the control

    assert not _says_what_was_lost_and_no_more(A_DOCUMENT_THAT_SAYS_MORE[how](as_it_should_be), error, order=order)


@pytest.mark.parametrize('how', list(A_TEXT_THAT_SAYS_MORE))
def test_a_text_that_says_more_of_a_lost_reply_than_its_words_is_not_read_as_saying_no_more(how):
    error = TimeoutError(_WHAT_WAS_LOST)
    order = ('SELL', 'SPY 2026-06-19 520.5P')
    as_it_should_be = _failure_text(*order, _AS_IT_SHOULD_BE)
    assert _reads_as_what_was_lost_and_no_more(as_it_should_be, error, order=order)   # the control

    assert not _reads_as_what_was_lost_and_no_more(A_TEXT_THAT_SAYS_MORE[how](as_it_should_be), error, order=order)


@pytest.mark.parametrize('how', list(A_DOCUMENT_THAT_SAYS_MORE))
def test_a_document_that_names_the_order_typed_and_says_more_of_a_lost_reply_is_not_read_as_saying_no_more(how):
    """The same sentence put where the words are not, beside an answer that names the order typed."""
    error = TimeoutError(_WHAT_WAS_LOST)
    order = ('SELL', 'SPY 2026-06-19 520.5P')
    named = dict(order=order, asked_for=_SEVEN_PUTS_TYPED)
    as_it_should_be = _failure_document(*order, THE_ORDER_TYPED_AND_NO_MORE)
    assert _says_what_was_lost_and_no_more(as_it_should_be, error, **named)             # the control

    assert not _says_what_was_lost_and_no_more(A_DOCUMENT_THAT_SAYS_MORE[how](as_it_should_be), error, **named)


@pytest.mark.parametrize('how', list(A_TEXT_THAT_SAYS_MORE))
@pytest.mark.parametrize('under_the_words', [(), (_WHAT_WAS_LOST,)],
                         ids=['the words alone', 'the error the answer carries under the words'])
def test_a_text_that_names_the_order_typed_and_says_more_of_a_lost_reply_is_not_read_as_saying_no_more(
        under_the_words, how):
    error = TimeoutError(_WHAT_WAS_LOST)
    order = ('SELL', 'SPY 2026-06-19 520.5P')
    named = dict(order=order, asked_for=_SEVEN_PUTS_TYPED)
    as_it_should_be = _failure_text(*order, THE_ORDER_TYPED_AND_NO_MORE, *under_the_words)
    assert _reads_as_what_was_lost_and_no_more(as_it_should_be, error, **named)         # the control

    assert not _reads_as_what_was_lost_and_no_more(A_TEXT_THAT_SAYS_MORE[how](as_it_should_be), error, **named)


def _seven_puts_held(desk):
    """The SDK over ``desk`` with the put of the typed order in its book, as `mmr sell SPY --sectype OPT`
    finds it: the typed path orders the contract it holds and asks IB nothing."""
    sdk = sdk_over(desk)
    sdk._contract_map = {'SPY': Contract(conId=777, symbol='SPY', secType='OPT', exchange='SMART', currency='USD',
                                         lastTradeDateOrContractMonth='20260619', strike=520.5, right='P',
                                         multiplier='100')}
    return sdk


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
@pytest.mark.parametrize('as_json', [True, False], ids=['under --json', 'without --json'])
@pytest.mark.parametrize('lost', list(LOST))
def test_the_answer_the_typed_path_gives_for_a_lost_reply_says_what_was_lost_and_no_more(lost, as_json, side, action):
    """True today, and the witness that the two helpers read a real answer: `mmr buy|sell SPY --sectype
    OPT` goes through `MMR._place_order`, which answers a reply that never arrived with its own UNKNOWN,
    under the intent id the order was sent with. That answer, as the command prints it, says what was
    lost and no more - and with a sentence after its instruction it is not read as doing so."""
    error = LOST[lost]()
    desk = _LostReplyDesk([], error)

    out, err = _typed_and_said(_seven_puts_held(desk), side, 'SPY', '--sectype', 'OPT', '--quantity', '7',
                               '--limit', '1.15', as_json=as_json)

    sent, = desk.orders                                             # the case: the order did leave ...
    assert (sent['action'], sent['quantity'], sent['limit_price'], sent['contract'].conId) == (action, 7.0, 1.15, 777)
    assert desk.asked == []
    answer = f"UNKNOWN: direct order intent {sent['client_intent_id']}: {error}; reconcile before retrying"
    assert sent['client_intent_id'] and _is_the_sdk_s_unknown_and_no_more(answer, str(error))
    order = (action, 'SPY')
    if as_json:
        document, = _documents(out)
        assert document == _failure_document(*order, answer)        # ... and it is answered, not raised
        assert _says_what_was_lost_and_no_more(document, error, order=order)
        for key in ('error', 'message'):
            assert not _says_what_was_lost_and_no_more({**document, key: f'{answer}. Nothing was placed.'}, error,
                                                       order=order)
    else:
        text = _one_line(out)
        assert text == _failure_text(*order, answer, str(error))    # the error the answer carries, under the words
        assert _reads_as_what_was_lost_and_no_more(text, error, order=order)
        assert not _reads_as_what_was_lost_and_no_more(f'{text}. Nothing was placed.', error, order=order)
        assert not _reads_as_what_was_lost_and_no_more(
            text.replace('; reconcile before retrying', '; reconcile before retrying. Nothing was placed.'), error,
            order=order)
    assert err == ''
    assert mmr_cli._exit_code == 1


# --------------------------------------------------------------------------
# An order whose option could not be resolved: nothing was handed over, and
# that is what is printed - not UNKNOWN
# --------------------------------------------------------------------------
#
# The two tests of an option IB does not know (far above) only require the
# refusal to be CONTAINED in what is printed, and no test types an order whose
# QUESTION was not answered at all. With the order call of `options buy|sell`
# inside a `try` whose handler answers every error with UNKNOWN - what a fix
# of BUG-73 made in the command looks like, or one made in the SDK with the
# resolution of the contract inside the `try` - an order that provably never
# left was printed, under its action, as 'UNKNOWN: Could not resolve option
# contract: ...; reconcile before retrying': the order may be at the broker.
# Every test of this file passed. (The SDK's side of it is statement 6 of
# tests/invariants/test_option_order_arguments.py.)

def _no_such_option(typed, expiry, strike, right):
    """The SDK's refusal of an order for an option IB does not know, as the dispatcher reports it -
    whole. It names the option as the command handed it over."""
    return f'Error: Could not resolve option contract: {typed.upper()} {expiry} {strike} {right}'


def _nothing_was_handed_over(desk, typed, expiry, strike, right):
    """The premise: IB was asked once, for the option typed, and no order reached the server."""
    assert len(desk.asked) == 1, f'IB is asked once which option this is, and was asked {len(desk.asked)} times'
    question = desk.asked[0]
    assert (question.symbol, question.lastTradeDateOrContractMonth, question.strike, question.right) == (
        typed.upper(), expiry.replace('-', ''), strike, right)
    assert desk.orders == [], 'the case: no order was handed over'


@pytest.mark.parametrize('side', ['buy', 'sell'])
@pytest.mark.parametrize('as_json', [True, False], ids=['under --json', 'without --json'])
@pytest.mark.parametrize('words, expiry, strike, right, quantity, limit, market', CASES)
@pytest.mark.parametrize('typed', list(UNDERLYINGS_TYPED))
def test_an_option_ib_does_not_know_is_printed_as_that_refusal_and_no_more(
        typed, words, expiry, strike, right, quantity, limit, market, as_json, side):
    """HARM. UNKNOWN means "the order may be at the broker: reconcile before you retry". Printed of an
    order that was never handed over - IB knows no such option - it sends the operator looking for an
    order that does not exist, while the hedge they meant to buy, or the position they meant to
    close, is not on. What is printed is the refusal that names the option, whole, in both views: no
    answer to an order (there was none), nothing after the refusal, nothing on the other stream."""
    desk = OptionDesk([])                       # IB answers the question with no contract

    out, err = _typed_and_said(sdk_over(desk), 'options', side, typed, *words, as_json=as_json)

    _nothing_was_handed_over(desk, typed, expiry, strike, right)
    refusal = _no_such_option(typed, expiry, strike, right)
    if as_json:
        assert _documents(out) == [{'success': False, 'message': refusal}], (
            f'{side} {typed} {" ".join(words)}: IB knows no such option, nothing was handed over, and the '
            f'command printed {out!r}')
    else:
        assert _one_line(out) == refusal, (
            f'{side} {typed} {" ".join(words)}: IB knows no such option, nothing was handed over, and the '
            f'operator reads {_one_line(out)!r}')
    assert err == ''
    assert mmr_cli._exit_code == 1


@pytest.mark.parametrize('side', ['buy', 'sell'])
@pytest.mark.parametrize('as_json', [True, False], ids=['under --json', 'without --json'])
@settings(max_examples=200, deadline=None)
@example(order=_SEVEN_PUTS)
@example(order=_FIVE_HUNDRED_CALLS)
@example(order=_HALF_A_PUT)
@example(order=_A_CALL_DEEP_IN_THE_MONEY)
@given(order=_ORDERS)
def test_whichever_option_ib_does_not_know_what_is_printed_is_that_refusal_and_no_more(as_json, side, order):
    """The same for any order typed - the four of the table are four: a command that answers UNKNOWN
    only above a hundred contracts, under a strike of 5 or at market is met by none of them."""
    words, _ = _as_typed(order)
    desk = OptionDesk([])

    out, err = _typed_and_said(sdk_over(desk), 'options', side, *words, as_json=as_json)

    _nothing_was_handed_over(desk, order['typed'], order['expiry'], order['strike'], order['right'])
    refusal = _no_such_option(order['typed'], order['expiry'], order['strike'], order['right'])
    if as_json:
        assert _documents(out) == [{'success': False, 'message': refusal}], (
            f'{side} {" ".join(words)}: IB knows no such option and the command printed {out!r}')
    else:
        assert _one_line(out) == refusal, (
            f'{side} {" ".join(words)}: IB knows no such option and the operator reads {_one_line(out)!r}')
    assert err == ''
    assert mmr_cli._exit_code == 1


@pytest.mark.parametrize('side', ['buy', 'sell'])
@pytest.mark.parametrize('as_json', [True, False], ids=['under --json', 'without --json'])
def test_an_option_ib_does_not_know_on_a_date_resolved_from_a_relative_expiry_is_printed_as_that_refusal(
        as_json, side):
    """`-e 3m` is resolved to a listed date first; the refusal names THAT date. The line that says which
    date was taken is the command's own, as for an order that is placed: it is printed before the
    refusal - under --json on the other stream - and nothing else is."""
    desk = OptionDesk([])
    sdk = sdk_over(desk)
    sdk.options_expirations = lambda symbol: ['2027-01-15']        # one date listed: the closest to any target

    out, err = _typed_and_said(sdk, 'options', side, 'spy', '-e', '3m', '-s', '520.5', '-r', 'P', '-q', '7',
                               '--limit', '1.15', as_json=as_json)

    _nothing_was_handed_over(desk, 'spy', '2027-01-15', 520.5, 'P')
    refusal = _no_such_option('spy', '2027-01-15', 520.5, 'P')
    if as_json:
        assert _documents(out) == [{'success': False, 'message': refusal}]
        assert _one_line(err) == 'Using expiration: 2027-01-15'
    else:
        assert _one_line(out) == f'Using expiration: 2027-01-15 {refusal}'
        assert err == ''
    assert mmr_cli._exit_code == 1


class _UnansweredQuestionDesk(OptionDesk):
    """A server that is asked which option this is and does not answer: the resolution call raises."""

    def __init__(self, error):
        super().__init__([])
        self.error = error

    def resolve_contract(self, contract):
        super().resolve_contract(contract)
        raise self.error


# What the resolution call can raise, and the dispatcher's report of each - whole. The RPC client words
# the timeout of ANY call '...; outcome UNKNOWN': here it is the outcome of a QUESTION that is unknown,
# and the report says so in the client's words. It is not the answer to an order.
QUESTION_NOT_ANSWERED = {
    'timeout': (lambda: TimeoutError('RPC resolve_contract timed out after 10.0s; outcome UNKNOWN'),
                'TimeoutError: RPC resolve_contract timed out after 10.0s; outcome UNKNOWN'),
    'no route': (lambda: ConnectionError('RPC resolve_contract: no route before send deadline'),
                 'Connection error: RPC resolve_contract: no route before send deadline'),
    'undecodable': (lambda: RuntimeError('reply could not be decoded'), 'RuntimeError: reply could not be decoded'),
    'server ValueError': (lambda: ValueError('Contract is missing its exchange'),
                          'Error: Contract is missing its exchange'),
    'server error of a type the client does not know': (
        lambda: RPCError('RPC error (TraderException): resolve_contract()', exc_type='TraderException'),
        'RPCError: RPC error (TraderException): resolve_contract()'),
}


@pytest.mark.parametrize('side', ['buy', 'sell'])
@pytest.mark.parametrize('as_json', [True, False], ids=['under --json', 'without --json'])
@pytest.mark.parametrize('lost', list(QUESTION_NOT_ANSWERED))
@pytest.mark.parametrize('typed, case', [('spy', CASES[0]), ('aapl', CASES[1]), ('BRK B', CASES[3])],
                         ids=['a put at a limit', 'a call at market', 'a put on a class share at market'])
def test_a_question_ib_does_not_answer_is_printed_as_that_error_and_not_as_unknown(typed, case, lost, as_json, side):
    """HARM. As for an option IB does not know - and here the error itself may be a timeout, which is
    what an order call that lost its reply raises too. The difference is what was handed over: the
    question was put and not answered, so no order exists anywhere. An UNKNOWN answer under the order's
    action ("reconcile before retrying") is wrong for it whatever the question raised; what is printed
    is the dispatcher's report of that error, whole."""
    words, expiry, strike, right = case[:4]
    build, report = QUESTION_NOT_ANSWERED[lost]
    desk = _UnansweredQuestionDesk(build())

    out, err = _typed_and_said(sdk_over(desk), 'options', side, typed, *words, as_json=as_json)

    _nothing_was_handed_over(desk, typed, expiry, strike, right)
    if as_json:
        assert _documents(out) == [{'success': False, 'message': report}], (
            f'{side} {typed} {" ".join(words)}: the question was not answered ({lost}), nothing was handed '
            f'over, and the command printed {out!r}')
    else:
        assert _one_line(out) == report, (
            f'{side} {typed} {" ".join(words)}: the question was not answered ({lost}), nothing was handed '
            f'over, and the operator reads {_one_line(out)!r}')
    assert err == ''
    assert mmr_cli._exit_code == 1


# --------------------------------------------------------------------------
# A limit typed together with --market (owner decision 22)
# --------------------------------------------------------------------------

BOTH_INSTRUCTIONS = ['-e', '2026-03-20', '-s', '250', '-r', 'C', '-q', '3', '--limit', '2.5', '--market']


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
def test_today_a_limit_typed_with_market_reaches_the_server_as_both(side, action):
    """Pin of today's behaviour, by name - not a statement of what is right.
    `--limit 2.5 --market` is two price instructions, not one. Neither the
    command nor the SDK chooses between them or refuses: the order reaches
    the server carrying both (and the server then builds a MARKET order -
    tests/test_option_reply_envelope.py). That is the option twin of BUG-77;
    whether the pair is refused, and at which layer, is the owner's decision
    22. Until then this protects what is not in question: the side, the size
    and the contract are the ones typed, and nothing else rides on the order."""
    desk = OptionDesk([_option_row(con_id=4242)])
    _run(sdk_over(desk), 'options', side, 'aapl', *BOTH_INSTRUCTIONS)

    order, = desk.orders
    assert (order['limit_price'], order['market_order']) == (2.5, True)
    assert (order['action'], order['quantity'], order['equity_amount']) == (action, 3.0, None)
    assert order['contract'].conId == 4242
    assert (order['contract'].strike, order['contract'].right) == (250.0, 'C')
    assert {name: order[name] for name in NOT_ASKED_FOR} == NOT_ASKED_FOR


# --------------------------------------------------------------------------
# BUG-72
# --------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason='BUG-72: a text that is not a date is passed to IB as an expiry '
                                       '(a contract month is answered with every expiry of the month)')
@pytest.mark.parametrize('side', ['buy', 'sell'])
@pytest.mark.parametrize('text', ['2026-03', '202603', 'foobar', '2026-13-45'])
def test_an_expiry_that_is_not_a_date_places_no_order(side, text):
    desk = OptionDesk([_option_row()])
    _run(sdk_over(desk), 'options', side, 'AAPL', '-e', text, '-s', '250', '-r', 'C', '-q', '1', '--market')
    assert desk.orders == []


@pytest.mark.xfail(strict=True, reason='BUG-72: option resolution orders the first of several contracts IB '
                                       'returns instead of refusing the request')
@pytest.mark.parametrize('ib_order', [(111, 222), (222, 111)])
def test_a_contract_month_answered_with_two_expiries_places_no_order(ib_order, capsys):
    """`-e 2026-03`: IB answers a contract month with every expiry in it. The
    order must not go to whichever one IB happened to list first, and the
    operator must not be told `success` for an expiry that was never named."""
    desk = OptionDesk([_option_row(con_id=con_id) for con_id in ib_order])
    _run(sdk_over(desk), 'options', 'buy', 'aapl', '-e', '2026-03', '-s', '250', '-r', 'C', '-q', '1', '--market')
    assert desk.orders == []
    assert _printed(capsys)['success'] is False
