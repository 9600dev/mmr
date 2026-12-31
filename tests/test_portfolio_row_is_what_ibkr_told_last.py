"""A row of the portfolio says what IBKR told last of the holding (2026-12-31).

IBKR marks the row every three minutes and tells the result of the position every second. A desk that asked how its trade stood was
told -0.04 USD while 32 TSLA had lost 16; the result of the day, in the next column, had it."""
import datetime as dt
from decimal import Decimal
from types import SimpleNamespace

import pytest
from ib_async import Contract, PnLSingle, PortfolioItem

from trader.common.dataclass_cache import DataClassCache
from trader.trading.portfolio import as_last_told, Portfolio
from trader.trading.trading_runtime import Trader

TSLA = Contract(conId=76792991, symbol='TSLA', secType='STK', currency='USD')
CALL = Contract(conId=949627165, symbol='TSLA', secType='OPT', currency='USD', multiplier='100')
ACCOUNT = 'DU0000000'


def _row(contract=TSLA, size=32, price=389.47, value=12463.04, unrealized=-0.04, cost=389.471253):
    return PortfolioItem(contract, Decimal(str(size)), price, value, cost, unrealized, 0.0, ACCOUNT)


def _live(contract=TSLA, size=32, value=12446.6796, unrealized=-16.4004, daily=-16.36):
    return PnLSingle(ACCOUNT, '', contract.conId, daily, unrealized, 0.0, None if size is None else Decimal(str(size)), value)


@pytest.mark.parametrize('row, live, said', [
    (_row(), _live(), (388.958737, 12446.68, -16.4)),
    (_row(size=-32, value=-12463.04, unrealized=0.04), _live(size=-32, value=-12446.6796, unrealized=16.4004), (388.958737, -12446.68, 16.4)),              # sold short
    (_row(CALL, 2, 13.0, 2600.0, 10.0, 1295.0), _live(CALL, 2, 2660.0, 70.0), (13.3, 2660.0, 70.0))])
def test_what_came_later_is_said_whatever_it_is_a_holding_of(row, live, said):
    assert as_last_told(row, live, True) == said
    assert as_last_told(row, live, False) == (row.marketPrice, row.marketValue, row.unrealizedPNL)


@pytest.mark.parametrize('row, live', [
    (_row(), None), (_row(), _live(size=20)), (_row(), _live(size=None)), (_row(), _live(value=None)), (_row(), _live(unrealized=None)),
    (_row(), _live(value=float('nan'))), (_row(), _live(unrealized=float('inf'))), (_row(), _live(value=0.0)),
    (_row(), _live(value=-12446.68)),                                       # of a long holding: a price under nothing
    (_row(price=38947.0), _live()),                                         # its price is in cents, and its value is not
    (_row(size=0, value=0.0, unrealized=0.0), _live(size=0, value=0.0)), (_row(Contract(conId=1, multiplier='x')), _live())])
def test_where_the_two_do_not_belong_together_the_row_stays_as_it_is(row, live):
    assert as_last_told(row, live, True) == (row.marketPrice, row.marketValue, row.unrealizedPNL)


@pytest.fixture
def trader(monkeypatch):
    trader = object.__new__(Trader)
    trader.ib_account = ACCOUNT
    trader.portfolio = Portfolio(ACCOUNT)
    trader.pnl = DataClassCache(lambda pnl: str((pnl.account, pnl.conId)))
    trader.client = SimpleNamespace(ib=SimpleNamespace(portfolio=lambda account='': trader.portfolio.get_portfolio_items()))
    clock = SimpleNamespace(now=dt.datetime(2026, 12, 31, 10, 26, 35))

    class Clock(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            clock.now += dt.timedelta(seconds=1)
            return clock.now
    monkeypatch.setattr('trader.trading.portfolio.dt', SimpleNamespace(datetime=Clock))
    monkeypatch.setattr('trader.common.dataclass_cache.dt', SimpleNamespace(datetime=Clock))
    return trader


def _said(trader):
    (row,) = trader._get_portfolio_summary_sync()
    return row.marketPrice, row.marketValue, row.unrealizedPNL, row.dailyPNL, row.position, row.averageCost


def test_the_portfolio_of_the_service_goes_by_the_later_of_the_two(trader):
    trader.portfolio.add_portfolio_item(_row())
    assert _said(trader)[:3] == (389.47, 12463.04, -0.04)                   # nothing of the other yet
    trader.pnl.update(_live())
    assert _said(trader) == (388.958737, 12446.68, -16.4, -16.36, 32.0, 389.471253)
    trader.portfolio.add_portfolio_item(_row(price=388.4, value=12428.8, unrealized=-34.28))
    assert _said(trader)[:3] == (388.4, 12428.8, -34.28)                    # and the live one, should it have died, holds nothing up
    trader.pnl.post_all()                                                   # said once more to who listens: it did not come anew
    assert _said(trader)[:3] == (388.4, 12428.8, -34.28)


def test_a_row_that_never_came_through_the_service_is_said_as_it_is(trader):
    trader.pnl.update(_live())
    trader.client.ib.portfolio = lambda account='': [_row()]
    assert _said(trader)[:3] == (389.47, 12463.04, -0.04)


@pytest.mark.parametrize('broken', ['told_at', 'cache_last_updated', 'position'])
def test_an_exit_has_its_row_whatever_is_wrong_with_the_other(trader, broken):
    """`mmr close` reads the holding here."""
    trader.portfolio.add_portfolio_item(_row())
    trader.pnl.update(_live())
    if broken == 'position':
        trader.pnl.cache = {key: SimpleNamespace(dailyPnL=-16.36, position=object(), value=1.0, unrealizedPnL=1.0) for key in trader.pnl.cache}
    else:
        delattr(trader.portfolio if broken == 'told_at' else trader.pnl, broken)
    assert _said(trader) == (389.47, 12463.04, -0.04, -16.36, 32.0, 389.471253)
