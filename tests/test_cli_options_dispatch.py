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
