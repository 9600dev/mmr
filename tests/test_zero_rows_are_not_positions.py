"""A name that was closed is not a position. (CLIENT-1, review of 2026-12-22)

When the account is flat the portfolio summary answers from trader_service's memory, which
keeps a row of size zero for every name closed since it started. The session state and
`portfolio-snapshot` counted those rows: a flat account that had traded twenty names read as
"at position limit", and nothing could be auto-sized until the trader was restarted.

A row whose size cannot be read still counts: it may be a position.
"""
import math

import pytest

from test_sdk import (FakeContract, FakePortfolioSummary, _make_mmr_with_mock, _make_mock_rpc,
                      _stub_proposal_store)


def _account(sizes, daily=0.0):
    client = _make_mock_rpc()
    rpc = client.rpc.return_value
    rpc.get_portfolio_summary.return_value = [
        FakePortfolioSummary(contract=FakeContract(conId=i + 1, symbol=f'N{i}', localSymbol=f'N{i}', currency='USD'),
                             position=size, marketPrice=10.0, marketValue=0.0, averageCost=10.0, unrealizedPNL=0.0,
                             realizedPNL=0.0, account='DUM000001', dailyPNL=daily)
        for i, size in enumerate(sizes)]
    rpc.get_account_values.return_value = {
        name: {'value': value, 'currency': 'USD'} for name, value in
        (('NetLiquidation', 100_000.0), ('GrossPositionValue', 0.0), ('AvailableFunds', 100_000.0))}
    rpc.get_fx_rates.return_value = {'USD': 1.0}
    mmr = _make_mmr_with_mock(client)
    _stub_proposal_store(mmr)
    return mmr


@pytest.fixture
def twenty_positions_at_most(monkeypatch):
    from trader.trading.position_sizing import PositionSizingConfig
    config = PositionSizingConfig(max_positions=20)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: config))


@pytest.mark.parametrize(('sizes', 'count'), [
    ([0.0] * 21, 0),
    ([0.0] * 21 + [100.0, -34.0], 2),
    ([0.0, math.nan], 1),                       # a size that cannot be read may be a position
    ([5.0], 1),
    ([], 0),
], ids=['flat after 21 names', 'two held', 'a size that cannot be read', 'one held', 'no rows'])
def test_only_rows_with_a_size_are_counted(sizes, count, twenty_positions_at_most):
    mmr = _account(sizes)
    assert mmr._get_portfolio_state().position_count == count
    assert mmr.portfolio_snapshot()['position_count'] == count
    assert mmr.session_status()['capacity']['remaining_positions'] == 20 - count


def test_the_days_loss_of_a_closed_name_is_still_counted():
    """The zero row is how the sizer learns what a name closed today lost: it is not a
    position, and its P&L is not dropped with it."""
    state = _account([0.0], daily=-2500.0)._get_portfolio_state()
    assert (state.position_count, state.daily_pnl) == (0, -2500.0)
