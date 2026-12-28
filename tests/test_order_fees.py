"""What IBKR charged is kept (trader/data/order_fees.py). The figures are those of the paper account on 2026-12-27."""
import datetime as dt
import sqlite3
import time
from decimal import Decimal
from types import SimpleNamespace

import pytest
from ib_async import CommissionReport, Contract, Execution, Fill

from trader.data import order_fees
from trader.data.order_fees import OrderFees, fee_of

ME, CLIENT = 'DUX0000001', 5
NOW = dt.datetime.now(dt.timezone.utc)


def _fill(order_id=10916, fee='0.66', currency='USD', number='0000e1a7.6b31cb79.01.01', shares=1, account=ME, client=CLIENT, reported=True, con_id=765079312, at=NOW):
    report = CommissionReport(execId=number, commissionAndFees=None if fee is None else Decimal(fee), currency=currency) if reported else CommissionReport()
    return Fill(Contract(conId=con_id), Execution(execId=number, orderId=order_id, clientId=client, acctNumber=account, shares=Decimal(shares), permId=7, time=at), report, at)


@pytest.fixture
def fees(tmp_path):
    return OrderFees(str(tmp_path / 'mmr.duckdb'))


def _kept(fees, *fills):
    fees.sweep(fills)
    until = time.monotonic() + 5
    while fees.lock.locked() or not all(fee_of(fill) is None or fee_of(fill).execution in fees.written for fill in fills):
        assert time.monotonic() < until
        time.sleep(0.01)


def test_the_fee_of_an_order_is_in_the_currency_that_it_was_charged_in(fees):
    _kept(fees, _fill(), _fill(10940, '2.8684', 'CAD', '0000e215.6b3190e0.01.01', 20_000))
    again = OrderFees(fees.path.removesuffix('.fees.sqlite3'))                       # after a restart
    assert again.of([10916, 10940, 7], ME, CLIENT) == {10916: {'quantity': 1.0, 'fees': {'USD': 0.66}, 'con_id': 765079312}, 10940: {'quantity': 20_000.0, 'fees': {'CAD': 2.8684}, 'con_id': 765079312}}


def test_an_order_that_was_filled_in_parts_has_the_sum(fees):
    _kept(fees, _fill(number='a.1.01', shares=30, fee='0.35'), _fill(number='a.2.01', shares=70, fee='0.65'))
    assert fees.of([10916], ME, CLIENT)[10916] == {'quantity': 100.0, 'fees': {'USD': 1.0}, 'con_id': 765079312}


def test_what_ibkr_has_not_said_yet_is_not_nothing(fees):
    """The report is there from the start, and empty: an order was free until it came."""
    assert fee_of(_fill(reported=False)) is None and fee_of(_fill(fee=None)) is None and fee_of(_fill(currency='')) is None
    assert fees.sweep([_fill(reported=False)]) == [] and fees.of([10916], ME, CLIENT) == {}
    assert fee_of(_fill(fee='0')).fee == 0.0                                        # and nothing is nothing where it says so


def test_a_correction_takes_the_place_of_what_it_corrects(fees):
    _kept(fees, _fill(number='a.1.01', fee='0.66'))
    _kept(fees, _fill(number='a.1.02', fee='0.70'))
    _kept(fees, _fill(number='a.1.01', fee='0.66'))
    assert OrderFees(fees.path.removesuffix('.fees.sqlite3')).of([10916], ME, CLIENT)[10916]['fees'] == {'USD': 0.7}


def test_a_number_of_another_program_or_account_is_not_this_order(fees):
    _kept(fees, _fill(number='a.1.01', client=771), _fill(number='b.1.01', account='DUX0000002'))
    assert fees.of([10916], ME, CLIENT) == {}


def test_what_was_just_found_is_told_before_it_is_in_the_file(fees, monkeypatch):
    monkeypatch.setattr(fees, '_write', lambda rows: None)
    assert fees.of([10916], ME, CLIENT, fees.sweep([_fill()]))[10916]['fees'] == {'USD': 0.66}


def test_a_file_that_is_just_being_made_is_waited_for(tmp_path):
    """The first answer came while the first fee was being written: `database is locked`."""
    for number in range(40):
        fees = OrderFees(str(tmp_path / f'{number}.duckdb'))
        assert fees.of([10916], ME, CLIENT, fees.sweep([_fill()]))[10916]['fees'] == {'USD': 0.66}


def test_a_disk_that_is_full_is_said_once_and_tried_again(fees, monkeypatch, caplog):
    monkeypatch.setattr(fees, '_open', lambda: (_ for _ in ()).throw(sqlite3.OperationalError('database or disk is full')))
    for _ in range(3):
        fees._write([fee_of(_fill())])
    assert len([line for line in caplog.records if 'cannot be written down' in line.message]) == 1 and fees.written == {}
    monkeypatch.undo()
    _kept(fees, _fill())
    assert fees.of([10916], ME, CLIENT)


def test_a_fill_that_cannot_be_read_keeps_no_other_out(fees):
    broken = SimpleNamespace(execution=SimpleNamespace(execId='x.01', shares='many'), commissionReport=SimpleNamespace(execId='x.01', currency='USD', commissionAndFees='much'))
    assert [row.order_id for row in fees.sweep([broken, None, _fill()])] == [10916]


def test_nothing_is_written_twice_and_what_is_very_old_goes(fees, monkeypatch):
    _kept(fees, _fill(), _fill(1, number='old.1.01', at=NOW - dt.timedelta(days=order_fees.KEPT_DAYS + 1)))
    assert fees.of([1], ME, CLIENT) == {}
    started = []
    monkeypatch.setattr(order_fees.threading, 'Thread', lambda **how: started.append(how) or SimpleNamespace(start=lambda: None))
    fees.sweep([_fill()])
    assert started == []
