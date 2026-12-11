"""`mmr buy / sell / propose --sectype --exchange --currency`: the instrument typed
is the instrument asked for.

The documented forex and futures commands (`mmr buy EUR --sectype CASH ...`,
`mmr sell EUR --sectype CASH ...`) had never run in a test: the buy and sell
branches of the dispatcher and all of ``_handle_propose`` were unexecuted, and
the suite passed with the three identity hints replaced by ``'STK', '', ''``,
with ``buy`` calling ``mmr.sell``, ``sell`` calling ``mmr.buy``, amount and
quantity swapped, and the proposed side flipped.

The register's WP-10 owns side and size for STOCK buy / sell / close; this
file is about the identity hints and non-stock contracts, so every example is
a currency pair, a future or an option.

Two layers, both through the real ``mmr_cli.dispatch``: a recording SDK (which
method, which arguments) and the real ``MMR`` over a recording trader_service
(which contract and which order reach the server).
"""
import json
from unittest.mock import MagicMock

import pytest

from non_stock_harness import ListingDesk, definition, sdk_over
from trader import mmr_cli
from trader.common.reactivex import SuccessFail


@pytest.fixture(autouse=True)
def _cli_state(monkeypatch):
    monkeypatch.setattr(mmr_cli, '_json_mode', False)
    monkeypatch.setattr(mmr_cli, '_exit_code', 0)
    monkeypatch.delenv('MMR_ROLE', raising=False)
    monkeypatch.delenv('MMR_APPROVER_KEY', raising=False)


def _recording_sdk():
    sdk = MagicMock()
    sdk.buy.return_value = SuccessFail.success()
    sdk.sell.return_value = SuccessFail.success()
    sdk.propose.return_value = (7, None, None)
    sdk.proposal_detail.return_value = {}
    sdk.check_ib_upstream.return_value = None
    return sdk


def _run(sdk, *words):
    assert mmr_cli.dispatch(sdk, mmr_cli.build_parser().parse_args(['--json', *words])) is True


def _printed(capsys):
    lines = [line for line in capsys.readouterr().out.strip().splitlines() if line.strip()]
    return json.loads(lines[-1]) if lines else None


# symbol, hints typed, (sec_type, exchange, currency) the SDK must be handed
TYPED = [
    ('EUR', ['--sectype', 'CASH', '--currency', 'GBP'], ('CASH', '', 'GBP')),
    ('EUR', ['--sectype', 'CASH'], ('CASH', '', '')),
    ('ES', ['--sectype', 'FUT', '--exchange', 'CME'], ('FUT', 'CME', '')),
    ('ES', ['--sectype', 'FOP', '--exchange', 'CME', '--currency', 'USD'], ('FOP', 'CME', 'USD')),
    ('AAPL', ['--sectype', 'OPT'], ('OPT', '', '')),
    ('BHP', ['--exchange', 'ASX', '--currency', 'AUD'], ('STK', 'ASX', 'AUD')),     # no --sectype: a stock
]
# size and price typed, (amount, quantity, limit_price, market) the SDK must be handed
SIZED = [
    (['--quantity', '20000', '--market'], (None, 20000.0, None, True)),
    (['--amount', '5000', '--limit', '10.5'], (5000.0, None, 10.5, False)),
    (['--quantity', '3', '--limit', '5001.25'], (None, 3.0, 5001.25, False)),
]


# --------------------------------------------------------------------------
# buy / sell
# --------------------------------------------------------------------------

@pytest.mark.parametrize('side', ['buy', 'sell'])
@pytest.mark.parametrize('symbol, hints, identity', TYPED)
@pytest.mark.parametrize('sizing, size', SIZED)
def test_buy_and_sell_hand_over_the_instrument_the_side_and_the_size_typed(
        side, symbol, hints, identity, sizing, size):
    sdk = _recording_sdk()
    _run(sdk, side, symbol, *hints, *sizing)

    called, other = (sdk.buy, sdk.sell) if side == 'buy' else (sdk.sell, sdk.buy)
    other.assert_not_called()
    call, = called.call_args_list
    assert call.args == (symbol,)
    assert (call.kwargs['sec_type'], call.kwargs['exchange'], call.kwargs['currency']) == identity
    assert (call.kwargs['amount'], call.kwargs['quantity'],
            call.kwargs['limit_price'], call.kwargs['market']) == size
    # nothing the command line has no words for: no stop-loss leg, no re-pricing
    assert not call.kwargs.get('stop_loss_percentage') and not call.kwargs.get('debug')


@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_the_overnight_flag_is_handed_over_only_when_typed(side):
    sdk = _recording_sdk()
    _run(sdk, side, 'EUR', '--sectype', 'CASH', '--quantity', '1000', '--limit', '1.08')
    _run(sdk, side, 'EUR', '--sectype', 'CASH', '--quantity', '1000', '--limit', '1.08', '--overnight')
    method = sdk.buy if side == 'buy' else sdk.sell
    assert [call.kwargs['allow_overnight'] for call in method.call_args_list] == [False, True]


# --------------------------------------------------------------------------
# propose
# --------------------------------------------------------------------------

@pytest.mark.parametrize('action', ['BUY', 'SELL'])
@pytest.mark.parametrize('symbol, hints, identity', TYPED)
def test_propose_hands_over_the_instrument_and_the_side_typed(action, symbol, hints, identity):
    sdk = _recording_sdk()
    _run(sdk, 'propose', symbol, action, '--market', '--quantity', '20000', *hints)
    call, = sdk.propose.call_args_list
    assert call.kwargs['symbol'] == symbol
    assert call.kwargs['action'] == action
    assert (call.kwargs['quantity'], call.kwargs['amount']) == (20000.0, None)
    assert (call.kwargs['sec_type'], call.kwargs['exchange'], call.kwargs['currency']) == identity
    sdk.buy.assert_not_called()
    sdk.sell.assert_not_called()


def test_propose_hands_over_the_size_the_price_and_the_exit_legs_typed():
    sdk = _recording_sdk()
    _run(sdk, 'propose', 'ES', 'SELL', '--limit', '5001.25', '--amount', '7500', '--sectype', 'FUT',
         '--exchange', 'CME', '--bracket', '4900', '5100', '--tif', 'GTC', '--group', 'index')
    call, = sdk.propose.call_args_list
    assert (call.kwargs['quantity'], call.kwargs['amount'], call.kwargs['group']) == (None, 7500.0, 'index')
    spec = call.kwargs['execution']
    assert (spec.order_type, spec.limit_price, spec.tif) == ('LIMIT', 5001.25, 'GTC')
    assert (spec.exit_type, spec.take_profit_price, spec.stop_loss_price) == ('BRACKET', 4900.0, 5100.0)


def test_propose_reports_the_side_and_the_symbol_it_proposed(capsys):
    sdk = _recording_sdk()
    _run(sdk, 'propose', 'EUR', 'SELL', '--market', '--quantity', '20000', '--sectype', 'CASH', '--currency', 'GBP')
    said = _printed(capsys)['data']
    assert (said['proposal_id'], said['symbol'], said['action'], said['quantity']) == (7, 'EUR', 'SELL', 20000.0)
    assert said['currency'] == 'GBP'


# --------------------------------------------------------------------------
# End to end: what the server receives
# --------------------------------------------------------------------------

EURUSD = dict(conId=12087792, symbol='EUR', secType='CASH', exchange='IDEALPRO', currency='USD')
EURGBP = dict(conId=12087797, symbol='EUR', secType='CASH', exchange='IDEALPRO', currency='GBP')
ES_DEC = dict(conId=495512563, symbol='ES', secType='FUT', exchange='CME', currency='USD', multiplier='50')
AAPL = dict(conId=265598, symbol='AAPL', secType='STK', exchange='SMART', primaryExchange='NASDAQ', currency='USD')


def _ib():
    return [definition(**fields) for fields in (EURUSD, EURGBP, ES_DEC, AAPL)]


# What `buy` / `sell` were not told is left as the server defines it: no
# stop-loss leg, no owner but the operator, no re-pricing (under `debug` the
# server moves a limit price by ten percent or more), no gate-bypass flag, and
# no overnight permission unless `--overnight` was typed.
NOT_ASKED_FOR = dict(stop_loss_percentage=0.0, algo_name='global', debug=False, skip_risk_gate=False,
                     allow_overnight=False)


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
def test_a_pair_named_with_its_quote_currency_is_the_pair_ordered(side, action, capsys):
    desk = ListingDesk(ib=_ib())
    _run(sdk_over(desk), side, 'EUR', '--sectype', 'CASH', '--currency', 'GBP', '--quantity', '20000', '--market')
    order, = desk.orders
    contract = order['contract']
    assert (contract.conId, contract.symbol, contract.currency, contract.secType) == (12087797, 'EUR', 'GBP', 'CASH')
    assert contract.exchange == 'IDEALPRO'                   # a pair is never routed through SMART
    assert (order['action'], order['quantity'], order['equity_amount']) == (action, 20000.0, None)
    assert (order['market_order'], order['limit_price']) == (True, None)
    assert {name: order[name] for name in NOT_ASKED_FOR} == NOT_ASKED_FOR
    assert _printed(capsys)['success'] is True


@pytest.mark.parametrize('side, action', [('buy', 'BUY'), ('sell', 'SELL')])
def test_a_future_named_with_its_exchange_is_the_contract_ordered_with_its_multiplier(side, action):
    desk = ListingDesk(ib=_ib())
    _run(sdk_over(desk), side, 'ES', '--sectype', 'FUT', '--exchange', 'CME', '--quantity', '2', '--limit', '5001.25')
    order, = desk.orders
    contract = order['contract']
    assert (contract.conId, contract.secType, contract.exchange, contract.multiplier) == (495512563, 'FUT', 'CME', '50')
    assert (order['action'], order['quantity'], order['equity_amount']) == (action, 2.0, None)
    assert (order['limit_price'], order['market_order']) == (5001.25, False)
    assert {name: order[name] for name in NOT_ASKED_FOR} == NOT_ASKED_FOR


def test_the_overnight_permission_reaches_the_server_only_when_typed():
    desk = ListingDesk(ib=_ib())
    words = ('buy', 'EUR', '--sectype', 'CASH', '--currency', 'GBP', '--quantity', '1000', '--limit', '0.86')
    _run(sdk_over(desk), *words)
    _run(sdk_over(desk), *words, '--overnight')
    assert [order['allow_overnight'] for order in desk.orders] == [False, True]


def test_without_a_security_type_the_symbol_is_asked_for_as_a_stock():
    """`--sectype` defaults to STK: `mmr sell EUR --quantity 20000 --market`
    is a question about a share called EUR, never about the currency."""
    desk = ListingDesk(ib=_ib())
    _run(sdk_over(desk), 'sell', 'EUR', '--quantity', '20000', '--market')
    assert desk.orders == []
    assert {question.secType for question in desk.asked_ib} == {'STK'}


def test_the_security_type_typed_is_the_one_ib_is_asked_about():
    desk = ListingDesk(ib=_ib())
    _run(sdk_over(desk), 'buy', 'AAPL', '--sectype', 'FUT', '--quantity', '1', '--market')
    assert desk.orders == []                                 # AAPL is not a future
    assert {question.secType for question in desk.asked_ib} == {'FUT'}
    assert all(sec_type == 'FUT' for _symbol, _exchange, _universe, sec_type in desk.asked_local)
