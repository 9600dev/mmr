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
import json
from unittest.mock import MagicMock

import pytest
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
