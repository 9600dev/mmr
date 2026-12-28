"""`mmr fees`, the preview beside a proposal, and what a trader answers (2026-12-27: the desks knew what IBKR charges only from a list)."""
import asyncio
import datetime as dt
import json
from decimal import Decimal
from types import SimpleNamespace

import pytest
from ib_async import CommissionReport, Contract, Execution, Fill

from trader import mmr_cli as cli
from trader.sdk import MMR
from trader.trading.trading_runtime import Trader

ME, NOW = 'DUX0000001', dt.datetime.now(dt.timezone.utc)


def _trader(tmp_path, fills):
    trader = Trader.__new__(Trader)
    trader.duckdb_path, trader.ib_account, trader.trading_runtime_ib_client_id = str(tmp_path / 'mmr.duckdb'), ME, 5
    trader.client = SimpleNamespace(ib=SimpleNamespace(fills=lambda: fills))
    return trader


def _fill(order_id=10940, fee='2.8684', currency='CAD', number='a.1.01'):
    return Fill(Contract(conId=14433401), Execution(execId=number, orderId=order_id, clientId=5, acctNumber=ME, shares=Decimal(20_000), time=NOW),
                CommissionReport(execId=number, commissionAndFees=Decimal(fee), currency=currency), NOW)


def test_the_trader_answers_from_the_fills_that_it_has(tmp_path):
    trader = _trader(tmp_path, [_fill()])
    assert asyncio.run(trader.fees_of_orders([10940, 1])) == {10940: {'quantity': 20_000.0, 'fees': {'CAD': 2.8684}, 'con_id': 14433401}}


@pytest.mark.parametrize('broken', [lambda trader: setattr(trader, 'client', None), lambda trader: delattr(trader, 'duckdb_path')])
def test_a_pulse_never_stumbles_over_a_fee(tmp_path, broken):
    trader = _trader(tmp_path, [_fill()])
    broken(trader)
    trader._keep_order_fees()


class _Service:
    def __init__(self, margin=None):
        self.margin, self.asked = margin, []

    def check_order_margin(self, contract, order):
        self.exchange = contract.exchange
        self.asked.append((contract.conId, contract.secType, order.action, float(order.totalQuantity), order.orderType, order.account))
        if isinstance(self.margin, Exception):
            raise self.margin
        return self.margin

    def get_ib_account(self):
        return ME

    def resolve_contract(self, contract):
        return [SimpleNamespace(conId=7, exchange='NYMEX'), SimpleNamespace(conId=contract.conId, exchange='COMEX')]

    def get_order_fees(self, numbers):
        return {number: {'quantity': 1.0, 'fees': {'USD': 0.66}, 'con_id': 9} for number in numbers if number == 10916}


@pytest.fixture
def mmr():
    def made(margin=None, **proposal):
        service, mmr = _Service(margin), MMR.__new__(MMR)
        mmr._client = SimpleNamespace(is_setup=True, rpc=lambda **options: service)
        stated = SimpleNamespace(**{'metadata': {'con_id': 14433401}, 'quantity': 20_000.0, 'sec_type': 'CASH', 'symbol': 'AUD', 'currency': 'USD', 'exchange': '', 'action': 'SELL', **proposal})
        mmr._proposal_store = lambda **_: SimpleNamespace(get=lambda number: stated if number == 119 else None)
        mmr.service = service
        return mmr
    return made


def test_a_preview_is_of_the_instrument_and_the_size_of_the_proposal(mmr):
    asked = mmr({'commission': 2.87, 'commissionCurrency': 'CAD', 'initMarginAfter': 1.0})
    assert asked.fee_preview_of(119) == {'fee': 2.87, 'currency': 'CAD'} and asked.service.asked == [(14433401, 'CASH', 'SELL', 20_000.0, 'MKT', ME)]


def test_a_future_names_its_exchange(mmr):
    """IBKR refused the preview of gold: 321, "Missing order exchange" (paper, 2026-12-27)."""
    asked = mmr({'commission': 0.66, 'commissionCurrency': 'USD'}, sec_type='FUT', symbol='1OZ', quantity=1.0)
    assert asked.fee_preview_of(119)['fee'] == 0.66 and asked.service.exchange == 'COMEX'
    asked = mmr({'commission': 0.66, 'commissionCurrency': 'USD'})
    assert asked.fee_preview_of(119)['fee'] == 0.66 and asked.service.exchange == ''      # a pair and a share are sent where the trader sends them


@pytest.mark.parametrize('margin, proposal, why', [
    (TimeoutError('whatIfOrder gave no margin reply within 10s'), {}, 'gave no margin reply'), ({'commission': None}, {}, 'IBKR stated none'), ({'commission': float('nan'), 'commissionCurrency': 'CAD'}, {}, 'IBKR stated none'),
    ({'commission': 1.0, 'commissionCurrency': ''}, {}, 'IBKR stated none'), ({}, {'quantity': None}, 'no quantity'), ({}, {'metadata': {}}, 'not known by its number')])
def test_a_fee_that_is_not_known_says_why_and_is_never_a_nought(mmr, margin, proposal, why):
    said = mmr(margin, **proposal).fee_preview_of(119)
    assert 'fee' not in said and why in said['why']


def test_the_command(mmr, monkeypatch, capsys):
    asked = mmr({'commission': 0.66, 'commissionCurrency': 'USD'})
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_fees(asked, SimpleNamespace(order_ids=[10916, 7, 10916], proposal=None))
    assert json.loads(capsys.readouterr().out)['data'] == [{'order_id': 10916, 'quantity': 1.0, 'fees': {'USD': 0.66}, 'con_id': 9}, {'order_id': 7, 'quantity': 0.0, 'fees': {}, 'con_id': None}]
    monkeypatch.setattr(cli, '_json_mode', False)
    cli._handle_fees(asked, SimpleNamespace(order_ids=[10916, 7], proposal=None))
    said = ' '.join(capsys.readouterr().out.split())
    assert '#10916: 0.6600 USD for 1' in said and '#7: nothing that IBKR has said' in said
    cli._handle_fees(asked, SimpleNamespace(order_ids=[], proposal=119))
    assert 'IBKR would charge 0.66 USD for the entry' in ' '.join(capsys.readouterr().out.split())
