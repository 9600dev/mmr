"""The portfolio risk report says which of its checks were not made. (RECENT-1, review of
2026-12-22)

The report reads the position groups and the price history from DuckDB and gives a busy
database up after 3 s. Both failures were logged and swallowed: a group over its budget was
then missing from the report exactly as in a book with no groups, and the summary could end
"No risk issues detected.". The report is what an operator or an agent reads before
approving a trade.
"""
from types import SimpleNamespace

import pandas as pd
import pytest

from trader import mmr_cli as cli
from trader import report_worker as worker
from trader.data.duckdb_store import DatabaseBusyError, DuckDBDataStore
from trader.data.position_groups import PositionGroupStore
from trader.sdk import MMR
from trader.trading.portfolio_risk import PortfolioRiskAnalyzer

BOOK = [{'symbol': 'BHP', 'conId': 1, 'marketValue': 9_000.0}, {'symbol': 'RIO', 'conId': 2, 'marketValue': 1_000.0}]


def _daily_prices(path, *con_ids):
    days = pd.bdate_range(end=pd.Timestamp.now().normalize(), periods=40, tz='America/New_York')
    for con_id in con_ids:
        close = pd.Series([100.0 + (day * (con_id + 3)) % 7 for day in range(len(days))], index=days)
        DuckDBDataStore(path).write(str(con_id), pd.DataFrame({
            'open': close, 'high': close, 'low': close, 'close': close, 'volume': 1000.0, 'bar_size': '1 day'}).rename_axis('date'))


def _busy(*args, **kwargs):
    raise DatabaseBusyError('database busy with another local transaction')


@pytest.fixture
def groups(tmp_path):
    path = str(tmp_path / 'trading.duckdb')
    store = PositionGroupStore(path)
    store.create_group('mining', max_allocation_pct=0.05)
    store.add_member('mining', 'BHP')
    _daily_prices(path, 1, 2)
    return SimpleNamespace(path=path, store=PositionGroupStore(path, report=True))


def _analyze(groups, **kwargs):
    kwargs.setdefault('group_store', groups.store)
    return PortfolioRiskAnalyzer(groups.path).analyze(BOOK, 100_000.0, **kwargs)


def test_with_the_database_free_everything_is_checked(groups):
    report = _analyze(groups)
    assert report.unavailable == []
    assert any('"mining" at 9.0% exceeds budget 5.0%' in w['message'] for w in report.warnings)


@pytest.mark.parametrize('stored, missing', [((), '2 of 2'), ((1,), '1 of 2')])
def test_holdings_without_prices_are_not_a_book_without_clusters(tmp_path, stored, missing):
    """No daily bar stored for any holding: "No risk issues detected" (paper, 2026-12-23)."""
    path = str(tmp_path / 'other.duckdb')
    PositionGroupStore(path)
    _daily_prices(path, *stored)
    report = PortfolioRiskAnalyzer(path).analyze(BOOK, 1_000_000.0)
    (said,) = report.unavailable
    assert f'{missing} holdings have no stored daily prices' in said and 'mmr data download' in said
    assert f'NOT CHECKED - {said}' in [w['message'] for w in report.warnings] and report.data_coverage == len(stored)
    assert 'Not checked: correlated clusters.' in report.summary and 'No risk issues' not in report.summary
    alone = PortfolioRiskAnalyzer(path).analyze(BOOK[:1], 1_000_000.0)       # one holding: nothing to correlate
    assert alone.unavailable == []


def test_groups_that_could_not_be_read_are_not_a_book_without_groups(groups, monkeypatch):
    monkeypatch.setattr(PositionGroupStore, 'list_groups', _busy)
    report = _analyze(groups)
    (said,) = report.unavailable
    assert said.startswith('group budgets: ') and 'database busy' in said
    assert f'NOT CHECKED - {said}' in [w['message'] for w in report.warnings]
    assert 'Not checked: group budgets.' in report.summary and 'No risk issues' not in report.summary


def test_history_that_could_not_be_read_is_not_a_book_without_clusters(groups, monkeypatch):
    monkeypatch.setattr(DuckDBDataStore, 'read_many', _busy)
    report = _analyze(groups, group_store=None)
    (said,) = report.unavailable
    assert said.startswith('correlated clusters: ') and 'database busy' in said
    assert 'Not checked: correlated clusters.' in report.summary and 'No risk issues' not in report.summary


def test_the_command_and_the_sdk_say_it(groups, monkeypatch, capsys):
    """Also when the group store cannot even be opened: the SDK read that as "no groups"."""
    import pandas as pd
    client = SimpleNamespace(get_account_values=lambda: {'NetLiquidation': {'value': 100_000.0, 'currency': 'USD'}},
                             get_fx_rates=lambda: {'USD': 1.0})
    mmr = MMR.__new__(MMR)
    mmr._client = SimpleNamespace(is_setup=True, rpc=lambda **options: client)
    mmr._container = SimpleNamespace(config=lambda: {'duckdb_path': groups.path})
    mmr.portfolio = lambda: pd.DataFrame([{**row, 'currency': 'USD'} for row in BOOK])
    monkeypatch.setattr(PositionGroupStore, '__init__', _busy)
    report = mmr.risk_report()
    assert report['unavailable'] and report['unavailable'][0].startswith('group budgets: ')
    monkeypatch.setattr(cli, '_json_mode', False)
    cli._handle_portfolio_risk(mmr, None)
    assert 'NOT CHECKED - group budgets: ' in ' '.join(capsys.readouterr().out.split())


@pytest.mark.parametrize(('unavailable', 'answered'), [
    ([], True), (['group budgets: busy'], False),
    (['correlated clusters: 2 of 2 holdings have no stored daily prices (...)'], True),   # reading again would not store them
    (['correlated clusters: 2 of 2 holdings have no stored daily prices (...)', 'group budgets: busy'], False)])
def test_the_report_worker_hands_an_incomplete_report_to_the_command(unavailable, answered):
    """As it does with a partial session: the ordinary command then makes the read itself."""
    rpc = SimpleNamespace(rpc=lambda **options: SimpleNamespace(get_status=lambda: {'ib_upstream_connected': True}))
    view = SimpleNamespace(_rpc=rpc, risk_report=lambda: {'summary': 'x', 'unavailable': unavailable})
    assert (worker.render('risk', lambda: view) is not None) is answered
