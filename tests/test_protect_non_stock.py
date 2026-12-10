"""`mmr protect` on a position that is not a stock.

``mmr protect`` is the operator's command for putting a stop under a position.
For an option, a future or a currency pair it places nothing (BUG-98): the
handler passes no security type, ``MMR.place_protective_order`` assumes
``STK``, rejects the contract ``portfolio()`` cached for that very position
because its type is not ``STK``, tries to resolve the conId as a stock, and
gives up. It fails closed, and nothing says so until a stop is needed.

Before this file ``_handle_protect`` had no executed statement, and the suite
was green with the defect, with its fix, and with the position's conId
ignored. Here:

  * today's refusal is pinned by name (it is what an operator sees);
  * "the stop reaches place_standalone_order on the position's own contract"
    is a strict xfail naming BUG-98;
  * the parts of the path that do work for a non-stock are pinned: the
    wrong-side check, the conId handed over by the CLI, and the SDK itself
    when it IS told the type (which is how the strategy executor calls it).

The register's WP-06 covers the handler for stocks; the one stock row here is
the control that shows the harness can place a stop at all.
"""
import json
from unittest.mock import MagicMock

import pandas as pd
import pytest
from ib_async import Contract

from non_stock_harness import definition, sdk_over
from trader import mmr_cli
from trader.common.reactivex import SuccessFail
from trader.data.data_access import PortfolioSummary
from trader.messaging.clientserver import pack, unpack

STOCK = Contract(secType='STK', conId=265598, symbol='AAPL', exchange='NASDAQ', currency='USD', localSymbol='AAPL')
LONG_CALL = Contract(secType='OPT', conId=999, symbol='AAPL', lastTradeDateOrContractMonth='20260320',
                     strike=250.0, right='C', multiplier='100', exchange='CBOE', currency='USD',
                     localSymbol='AAPL  260320C00250000')
SHORT_PUT = Contract(secType='OPT', conId=998, symbol='AAPL', lastTradeDateOrContractMonth='20260320',
                     strike=200.0, right='P', multiplier='100', exchange='CBOE', currency='USD',
                     localSymbol='AAPL  260320P00200000')
FUTURE = Contract(secType='FUT', conId=495512563, symbol='ES', lastTradeDateOrContractMonth='20261218',
                  multiplier='50', exchange='CME', currency='USD', localSymbol='ESZ6')
PAIR = Contract(secType='CASH', conId=12087797, symbol='EUR', exchange='IDEALPRO', currency='GBP',
                localSymbol='EUR.GBP')

# name typed, contract, position, mark, a stop on the protective side of the mark, the side that protects
POSITIONS = {
    'stock': ('AAPL', STOCK, 100.0, 250.0, 230.0, 'SELL'),
    'long call': ('AAPL  260320C00250000', LONG_CALL, 3.0, 5.10, 2.0, 'SELL'),
    'short put': ('AAPL  260320P00200000', SHORT_PUT, -2.0, 1.20, 3.0, 'BUY'),
    'future': ('ESZ6', FUTURE, 1.0, 5001.25, 4900.0, 'SELL'),
    'pair': ('EUR.GBP', PAIR, 20_000.0, 0.86, 0.84, 'SELL'),
}
NON_STOCK = ['long call', 'short put', 'future', 'pair']


@pytest.fixture(autouse=True)
def _cli_state(monkeypatch):
    monkeypatch.setattr(mmr_cli, '_json_mode', False)
    monkeypatch.setattr(mmr_cli, '_exit_code', 0)
    monkeypatch.delenv('MMR_ROLE', raising=False)


class _Service:
    """trader_service: the book above, a catalogue that knows only the stock
    as a stock, and an IB that knows every contract as what it is."""

    def __init__(self):
        self.stops: list = []
        self.asked: list = []

    def get_portfolio_summary(self):
        return unpack(pack([
            PortfolioSummary(contract, position, mark, position * mark * float(contract.multiplier or 1),
                             mark, 0.0, 0.0, 'DU_BOOK', 0.0)
            for _name, contract, position, mark, _stop, _side in POSITIONS.values()]))

    def resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
        self.asked.append(('local', symbol, sec_type))
        return []

    def resolve_contract(self, contract):
        self.asked.append(('ib', contract.conId or contract.symbol))
        return [definition(conId=known.conId, symbol=known.symbol, secType=known.secType, exchange=known.exchange,
                           currency=known.currency, multiplier=known.multiplier)
                for _name, known, *_ in POSITIONS.values()
                if (contract.conId and known.conId == contract.conId)
                or (not contract.conId and known.symbol == contract.symbol and known.secType == contract.secType)]

    def place_standalone_order(self, **kwargs):
        self.stops.append(kwargs)
        return SuccessFail.success()


def _protect(service, *words):
    args = mmr_cli.build_parser().parse_args(['--json', 'protect', *words])
    assert mmr_cli.dispatch(sdk_over(service), args) is True


def _printed(capsys):
    return json.loads(capsys.readouterr().out.strip().splitlines()[-1])


# --------------------------------------------------------------------------
# The control: a stock
# --------------------------------------------------------------------------

def test_a_stop_under_a_stock_position_reaches_the_server_on_that_position_s_contract(capsys):
    name, contract, position, _mark, stop, side = POSITIONS['stock']
    service = _Service()
    _protect(service, name, '--stop', str(stop))
    placed, = service.stops
    assert placed['contract'].conId == contract.conId
    assert (placed['action'], placed['quantity'], placed['order_type'], placed['aux_price']) == (
        side, abs(position), 'STP', stop)
    assert _printed(capsys)['success'] is True


# --------------------------------------------------------------------------
# A position that is not a stock
# --------------------------------------------------------------------------

@pytest.mark.parametrize('which', NON_STOCK)
def test_today_protect_refuses_a_position_that_is_not_a_stock_and_places_nothing(which, capsys):
    """Pin of what the operator sees today (BUG-98). The position's own
    contract was in the cache with the right conId; only its type disqualified
    it, and the conId is then looked for as a stock."""
    name, contract, _position, _mark, stop, side = POSITIONS[which]
    service = _Service()
    _protect(service, name, '--stop', str(stop), '--action', side)

    assert service.stops == []
    said = _printed(capsys)
    assert said['success'] is False and said['order_id'] is None
    assert f'Could not resolve symbol {name}' in said['message']
    assert f"No exact contract for {contract.conId} with sec_type='STK'" in said['message']
    assert mmr_cli._exit_code == 1


@pytest.mark.xfail(strict=True, reason='BUG-98: `mmr protect` cannot place a stop on an option, future or forex '
                                       'position - the cached contract is rejected for not being a stock')
@pytest.mark.parametrize('which', NON_STOCK)
def test_a_stop_for_a_non_stock_position_reaches_the_server_on_that_position_s_contract(which, capsys):
    name, contract, position, _mark, stop, side = POSITIONS[which]
    service = _Service()
    _protect(service, name, '--stop', str(stop), '--action', side)

    placed, = service.stops
    sent = placed['contract']
    assert (sent.conId, sent.secType, sent.currency, sent.multiplier) == (
        contract.conId, contract.secType, contract.currency, contract.multiplier)
    assert (placed['action'], placed['quantity'], placed['order_type'], placed['aux_price']) == (
        side, abs(position), 'STP', stop)
    assert _printed(capsys)['success'] is True


@pytest.mark.parametrize('which', NON_STOCK)
def test_a_stop_on_the_wrong_side_of_a_non_stock_s_mark_is_refused_before_anything_is_asked(which, capsys):
    """The first half of the handler does work for every instrument: the
    position's own mark decides whether a trigger would fire at once."""
    name, _contract, _position, mark, _stop, side = POSITIONS[which]
    wrong = mark * 1.5 if side == 'SELL' else mark * 0.5
    service = _Service()
    _protect(service, name, '--stop', str(wrong), '--action', side)
    assert service.stops == [] and service.asked == []
    said = _printed(capsys)
    assert said['success'] is False and 'refused' in said['message'] and 'it would trigger immediately' in said['message']


def test_a_name_that_is_no_position_places_nothing(capsys):
    service = _Service()
    _protect(service, 'EUR', '--stop', '0.84')          # the pair's row is EUR.GBP; `EUR` names nothing held
    assert service.stops == []
    assert 'no open position found' in _printed(capsys)['message']


# --------------------------------------------------------------------------
# What the CLI hands the SDK
# --------------------------------------------------------------------------

@pytest.mark.parametrize('which', sorted(POSITIONS))
def test_the_cli_hands_over_the_position_s_conid_size_and_currency(which):
    name, contract, position, mark, stop, side = POSITIONS[which]
    sdk = MagicMock()
    sdk.check_ib_upstream.return_value = None
    sdk.portfolio.return_value = pd.DataFrame([
        dict(symbol=row_name, conId=row_contract.conId, position=row_position, mktPrice=row_mark,
             currency=row_contract.currency)
        for row_name, row_contract, row_position, row_mark, _stop, _side in POSITIONS.values()])
    sdk.place_protective_order.return_value = SuccessFail.success()

    args = mmr_cli.build_parser().parse_args(['--json', 'protect', name, '--stop', str(stop), '--action', side])
    mmr_cli.dispatch(sdk, args)

    sdk.place_protective_order.assert_called_once_with(
        symbol=name, action=side, quantity=abs(position), order_type='STP', aux_price=stop, limit_price=0.0,
        trailing_percent=0.0, tif='GTC', exchange='', currency=contract.currency, con_id=contract.conId)


# --------------------------------------------------------------------------
# The SDK, when it is told the type
# --------------------------------------------------------------------------

@pytest.mark.parametrize('which', NON_STOCK)
def test_told_the_type_the_sdk_places_the_stop_on_the_cached_contract_without_resolving(which):
    """How the strategy executor calls it: security type, venue and currency
    from the catalogue row, and the conId."""
    name, contract, position, _mark, stop, side = POSITIONS[which]
    service = _Service()
    sdk = sdk_over(service)
    sdk.portfolio()

    result = sdk.place_protective_order(symbol=name, action=side, quantity=abs(position), order_type='STP',
                                        aux_price=stop, sec_type=contract.secType, currency=contract.currency,
                                        con_id=contract.conId, order_ref='orb_test')

    assert result.is_success(), result.error
    placed, = service.stops
    assert (placed['contract'].conId, placed['contract'].secType, placed['contract'].multiplier) == (
        contract.conId, contract.secType, contract.multiplier)
    assert (placed['action'], placed['quantity'], placed['aux_price'], placed['order_ref']) == (
        side, abs(position), stop, 'orb_test')
    assert service.asked == []


def test_with_no_cached_contract_the_position_s_conid_is_resolved_not_its_symbol():
    """Two contract months of one future share a symbol. The stop is for the
    month whose conId was given - never for whichever month the symbol
    happens to resolve to."""
    held = dict(conId=501, symbol='ES', secType='FUT', exchange='CME', currency='USD', multiplier='50')
    other = dict(conId=500, symbol='ES', secType='FUT', exchange='CME', currency='USD', multiplier='50')

    class _TwoMonths(_Service):
        def resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
            self.asked.append(('local', symbol, sec_type))
            if symbol == 501:
                return [definition(**held)]
            if symbol == 'ES':
                return [definition(**other)]            # the one local row for the ticker: the other month
            return []

    service = _TwoMonths()
    result = sdk_over(service).place_protective_order(
        symbol='ES', action='SELL', quantity=1, order_type='STP', aux_price=4900.0, sec_type='FUT', con_id=501)

    assert result.is_success(), result.error
    placed, = service.stops
    assert placed['contract'].conId == 501
    assert ('local', 'ES', 'FUT') not in service.asked
