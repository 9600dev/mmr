"""`portfolio-snapshot` says what it does not know. (CLIENT-6, review of 2026-12-22)

After a trader restart or a reconnect a position's day P&L is NaN until its subscription
answers. The snapshot read that as 0 - and a market value of NaN likewise - so the block
the trading loop reads at every cycle said "P&L 0.0, nothing moved" for a book nobody had
valued, with no warning.
"""
import math
from datetime import datetime

import pytest

import trader.mmr_cli as cli
from test_sdk import FakeContract, FakePortfolioSummary, _make_mmr_with_mock, _make_mock_rpc

NAN = float('nan')


def _snapshot(*rows, fx=None):
    """rows: (symbol, size, market value, day P&L), all in USD on a USD account."""
    client = _make_mock_rpc()
    rpc = client.rpc.return_value
    rpc.get_portfolio_summary.return_value = [
        FakePortfolioSummary(contract=FakeContract(conId=i + 1, symbol=s, localSymbol=s, currency='USD'),
                             position=size, marketPrice=1.0, marketValue=value, averageCost=1.0, unrealizedPNL=0.0,
                             realizedPNL=0.0, account='DUM000001', dailyPNL=pnl)
        for i, (s, size, value, pnl) in enumerate(rows)]
    rpc.get_account_values.return_value = {'NetLiquidation': {'value': 100_000.0, 'currency': 'USD'}}
    rpc.get_fx_rates.return_value = {'USD': 1.0} if fx is None else fx
    snapshot = _make_mmr_with_mock(client).portfolio_snapshot()
    return snapshot, {mover['symbol']: mover for mover in snapshot['movers']}


def test_a_position_without_a_day_pnl_leaves_the_sum_out_and_is_named():
    snapshot, movers = _snapshot(('AAA', 10, 1000.0, -50.0), ('BBB', 5, 2000.0, NAN))
    assert snapshot['daily_pnl'] is None
    assert any('BBB' in warning and 'daily_pnl' in warning for warning in snapshot['warnings'])
    assert (movers['BBB']['daily_pnl'], movers['BBB']['change_pct'], movers['BBB']['value']) == (None, None, 2000.0)
    assert movers['AAA']['daily_pnl'] == -50.0                              # what is known is as it was
    assert (snapshot['total_value'], snapshot['exposure_pct']) == (3000.0, 0.03)
    assert snapshot['movers'][-1]['symbol'] == 'BBB'                        # not the top mover of anything


def test_a_position_without_a_value_leaves_the_exposure_out_and_is_named():
    snapshot, movers = _snapshot(('AAA', 10, 1000.0, -50.0), ('BBB', 5, NAN, -10.0))
    assert snapshot['total_value'] is None and snapshot['exposure_pct'] is None
    assert any('BBB' in warning and 'total_value' in warning for warning in snapshot['warnings'])
    assert (movers['BBB']['value'], movers['BBB']['change_pct'], movers['BBB']['daily_pnl']) == (None, None, -10.0)
    assert snapshot['daily_pnl'] == -60.0


def test_a_closed_name_does_not_take_the_figure_away():
    """A row of size zero is worth nothing, and its missing P&L is said beside the sum: with
    the sum left out for it, one closed name would hide the book's P&L for the whole day."""
    snapshot, movers = _snapshot(('AAA', 10, 1000.0, -50.0), ('GONE', 0, NAN, NAN), ('SOLD', 0, 0.0, -2500.0))
    assert (snapshot['daily_pnl'], snapshot['total_value']) == (-2550.0, 1000.0)
    assert any('GONE' in warning for warning in snapshot['warnings'])
    assert not any('SOLD' in warning for warning in snapshot['warnings'])
    assert (movers['SOLD']['daily_pnl'], movers['SOLD']['change_pct']) == (-2500.0, None)     # it read -100%


def test_a_book_that_is_all_known_has_no_warning():
    snapshot, movers = _snapshot(('AAA', 10, 1000.0, -50.0), ('BBB', -5, -2000.0, 0.0))
    assert 'warnings' not in snapshot
    assert (snapshot['daily_pnl'], snapshot['total_value']) == (-50.0, 3000.0)
    assert movers['AAA']['change_pct'] == round(-50 / 1050, 4) and movers['BBB']['change_pct'] == 0.0


def test_many_unknown_rows_are_counted_and_not_all_listed():
    snapshot, _ = _snapshot(*[(f'N{i:02d}', 1, 10.0, NAN) for i in range(30)])
    (warning,) = snapshot['warnings']
    assert '30 position(s)' in warning and len(warning) < 200


@pytest.mark.parametrize('json_mode', [True, False])
def test_the_command_prints_it(monkeypatch, capsys, json_mode):
    snapshot, _ = _snapshot(('AAA', 10, 1000.0, NAN))
    assert all(not isinstance(v, float) or math.isfinite(v) for v in snapshot.values())
    monkeypatch.setattr(cli, '_json_mode', json_mode)
    cli.print_dict(snapshot, title='Portfolio Snapshot')
    assert 'daily_pnl' in capsys.readouterr().out


def test_the_unit_of_its_percentages_and_the_zone_of_its_time_are_stated():
    """-0.0274 stood beside the -2.74 of every other command, and a time without a zone was the container's (2026-12-29)."""
    snapshot, movers = _snapshot(('AAA', 10, 1000.0, -50.0))
    assert movers['AAA']['change_pct'] == round(-50 / 1050, 4) and snapshot['pct_unit'].startswith('fractions')
    assert datetime.fromisoformat(snapshot['timestamp']).utcoffset() is not None
