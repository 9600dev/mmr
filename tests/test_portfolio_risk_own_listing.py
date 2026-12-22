"""Correlation clusters are computed on the history of the instrument held. (CLIENT-12, review
of 2026-12-22)

The history was looked up by ticker in the first universe that has it, although every position
carries its own conId: a BHP bought in Sydney was correlated on the New York ADR's prices when
a US universe came first, so a real cluster was missed or a false one shown.
"""
import numpy as np
import pytest

from test_portfolio_risk_correlation_io import _bars, _daily_index, _sd
from trader.data.duckdb_store import DuckDBDataStore
from trader.data.universe import Universe, UniverseAccessor
from trader.trading.portfolio_risk import PortfolioRiskAnalyzer

BHP_ASX, BHP_NYSE, RIO, CALL = 4036812, 4036818, 5000, 700100


@pytest.fixture
def stores(tmp_path):
    """BHP on the ASX moves with RIO; the listing the first universe names does not."""
    trading, history = str(tmp_path / 'trading.duckdb'), str(tmp_path / 'history.duckdb')
    universes = UniverseAccessor(trading, '')
    universes.update(Universe('a_us', [_sd('BHP', BHP_NYSE)]))
    universes.update(Universe('b_asx', [_sd('BHP', BHP_ASX), _sd('RIO', RIO)]))
    rng, days = np.random.default_rng(1), _daily_index()
    moves = rng.normal(0, 0.02, len(days))
    bars = DuckDBDataStore(history)
    bars.write(str(BHP_ASX), _bars(50 * np.cumprod(1 + moves), days))
    bars.write(str(RIO), _bars(90 * np.cumprod(1 + moves + rng.normal(0, 0.003, len(days))), days))
    bars.write(str(BHP_NYSE), _bars(60 * np.cumprod(1 + rng.normal(0, 0.02, len(days))), days))
    return trading, history


def _clusters(stores, *positions):
    rows = [{'symbol': symbol, 'conId': con_id, 'marketValue': value, 'secType': sec_type}
            for symbol, con_id, value, sec_type in positions]
    report = PortfolioRiskAnalyzer(*stores).analyze(rows, 100_000.0)
    assert report.unavailable == []
    return [(cluster['symbols'], cluster['combined_weight_pct']) for cluster in report.correlation_clusters]


RIO_HELD = ('RIO', RIO, 14_000.0, 'STK')


def test_the_listing_held_is_the_one_correlated(stores):
    assert _clusters(stores, ('BHP', BHP_ASX, 14_000.0, 'STK'), RIO_HELD) == [(['BHP', 'RIO'], 0.28)]
    assert _clusters(stores, ('BHP', BHP_NYSE, 14_000.0, 'STK'), RIO_HELD) == []


def test_two_listings_of_one_ticker_are_two_entries(stores):
    assert _clusters(stores, ('BHP', BHP_NYSE, 9_000.0, 'STK'), ('BHP', BHP_ASX, 14_000.0, 'STK'), RIO_HELD) == [
        ([f'BHP (conId {BHP_ASX})', 'RIO'], 0.28)]


def test_an_option_is_weighed_with_the_stock_of_its_symbol(stores):
    assert _clusters(stores, ('BHP', CALL, 1_000.0, 'OPT'), ('BHP', BHP_ASX, 14_000.0, 'STK'), RIO_HELD) == [
        (['BHP', 'RIO'], 0.29)]


def test_the_universes_are_read_only_for_a_position_without_a_conid(stores, monkeypatch):
    reads = []
    real = UniverseAccessor.get_all
    monkeypatch.setattr(UniverseAccessor, 'get_all', lambda self: reads.append(1) or real(self))
    _clusters(stores, ('BHP', BHP_ASX, 14_000.0, 'STK'), RIO_HELD)
    assert reads == []
    assert _clusters(stores, ('BHP', BHP_ASX, 14_000.0, 'STK'), ('RIO', None, 14_000.0, 'STK')) == [
        (['BHP', 'RIO'], 0.28)]
    assert reads == [1]
