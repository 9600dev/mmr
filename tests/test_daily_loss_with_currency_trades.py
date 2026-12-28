"""The daily-loss check of the real Trader when a currency was traded: IBKR's messages in, the gate's decision out.

The rule itself is in tests/test_currency_day.py. The figures are those of the paper account on 2026-12-27."""
import datetime as dt
import inspect
import logging
from decimal import Decimal
from types import SimpleNamespace

import pytest
from ib_async import CommissionReport, Contract, Execution, Fill, Order, PnL, Trade

from tests.test_account_pnl_contract import ACCOUNT, account_trader, assert_pnl_unknown, opening_decision, prepare_order_path, subscribe  # noqa: F401 - a fixture
from trader import mmr_cli as cli
from trader.trading import currency_day
from trader.trading.proposal import ExecutionSpec
from trader.trading.trading_runtime import Trader

AUDUSD = Contract(secType='CASH', symbol='AUD', currency='USD', exchange='IDEALPRO', conId=14433401)
USD = 1.4350865                                          # in CAD


@pytest.fixture
def trader(account_trader, monkeypatch):                 # noqa: F811
    """An account in CAD that is worth 90,000 and holds USD; its clock is ours."""
    account_trader.clock, account_trader.worth, account_trader.usd = 100.0, 90_000.0, USD
    account_trader.client.ib.accountValues = lambda: [
        SimpleNamespace(account='DU_ANOTHER', tag='NetLiquidation', currency='CAD', value='7'), SimpleNamespace(account=ACCOUNT, tag='NetLiquidation', currency='BASE', value='8'),
        SimpleNamespace(account=ACCOUNT, tag='NetLiquidation', currency='CAD', value=str(account_trader.worth)),
        *([SimpleNamespace(account=ACCOUNT, tag='ExchangeRate', currency='USD', value=str(account_trader.usd))] if account_trader.usd else [])]
    monkeypatch.setattr(account_trader, '_picture_clock', lambda: account_trader.clock, raising=False)
    ib, item = subscribe(account_trader)
    account_trader.tell = lambda daily, realized=0.0, unrealized=0.0, worth=None, after=1.0: _tell(account_trader, ib, item, daily, realized, unrealized, worth, after)
    return account_trader


def _tell(trader, ib, item, daily, realized, unrealized, worth, after):
    trader.clock += after
    trader.worth = trader.worth if worth is None else worth
    item.realizedPnL, item.unrealizedPnL = realized, unrealized
    ib.emit(item, daily)


def filled(side, quantity, price, contract=AUDUSD, account=ACCOUNT):
    execution = Execution(execId='0001.01.01', orderId=9, clientId=5, acctNumber=account, side=side, shares=Decimal(quantity), price=price)
    return Trade(contract=contract, order=Order(orderId=9)), Fill(contract, execution, CommissionReport(), dt.datetime.now(dt.timezone.utc))


def judged(trader):
    inputs = trader.gather_risk_inputs()
    assert inputs.daily_pnl_evaluable
    return inputs.daily_pnl


def test_a_purchase_refuses_no_opening(trader):
    trader.tell(-91.0)
    trader._currency_trade_filled(*filled('BOT', 49_000, 0.64935))
    amount = -49_000 * 0.64935 * USD
    trader.tell(-91.0 + amount - 2.87, worth=89_997.13)
    assert judged(trader) == pytest.approx(-93.87, abs=0.01) and opening_decision(trader).approved
    assert trader._daily_loss_refusing_openings() is None
    assert trader._daily_figure_and_result() == {'ibkr': round(-91.0 + amount - 2.87, 2), 'judged': -93.87}


def test_a_sale_hides_no_loss(trader):
    """The dangerous one: IBKR's figure says +17,150 while 1,500 are lost."""
    trader.tell(0.0)
    trader._currency_trade_filled(*filled('SLD', 20_000, 0.65))
    trader.tell(18_653.2, worth=89_997.1)
    trader.tell(17_153.2, unrealized=-1_500.0, worth=88_497.1)
    decision = opening_decision(trader)
    assert judged(trader) == pytest.approx(-1_502.9, abs=0.01) and not decision.approved and decision.checks['daily_loss'] == 'fail'
    assert trader._daily_loss_refusing_openings() == {'daily_pnl': pytest.approx(-1_502.9, abs=0.01), 'max_daily_loss': 1000.0}


def test_what_a_pair_loses_counts_when_the_account_is_worth_less_and_no_new_figure_came(trader):
    trader.tell(0.0)
    trader._currency_trade_filled(*filled('SLD', 20_000, 0.65))
    trader.tell(18_653.2, worth=89_997.1)
    trader.tell(0.0, worth=89_997.1, after=500.0)
    trader.worth = 88_894.7
    assert judged(trader) == pytest.approx(-1_105.3, abs=0.01) and not opening_decision(trader).approved


@pytest.mark.parametrize('trade', [
    ('SLD', 20_000, 0.65, AUDUSD, 'DU_ANOTHER'), ('SLD', 20_000, 0.65, Contract(secType='STK', symbol='AUD', currency='USD', conId=1), ACCOUNT)])
def test_a_share_and_another_account_are_no_currency_trade_of_this_one(trader, trade):
    trader.tell(0.0)
    trader._currency_trade_filled(*filled(*trade))
    trader.tell(18_653.2)
    assert judged(trader) == 18_653.2 and trader._currency_day.since is None


@pytest.mark.parametrize('usd, contract, price, amount', [
    (USD, AUDUSD, 0.65, 13_000 * USD), (USD, Contract(secType='CASH', symbol='USD', currency='JPY'), 157.0, 20_000 * USD), (USD, Contract(secType='CASH', symbol='USD', currency='CAD'), 1.4351, 28_702.0),
    (None, AUDUSD, 0.65, 20_000 * 90_000.0)])
def test_the_amount_of_a_trade_in_the_currency_of_the_account(trader, usd, contract, price, amount):
    """By the rate of either currency; with neither known it is no more than the account is worth, and the day is measured by that as well."""
    trader.usd = usd
    trader.tell(0.0)
    trader._currency_trade_filled(*filled('SLD', 20_000, price, contract))
    if usd is None:
        amount = 90_000.0
    assert trader._currency_day.awaited[0].amount == pytest.approx(amount) and trader._currency_day.since is not None


def test_a_day_without_a_currency_trade_reads_nothing_of_the_worth(trader):
    trader.tell(-250.5, realized=-3.0, unrealized=9.0)
    trader._account_worth = lambda: pytest.fail('asked')
    assert judged(trader) == -250.5 and trader._daily_figure_and_result() is None


def test_the_figure_that_comes_with_the_request_counts_too(account_trader, monkeypatch):      # noqa: F811
    trader, seen = account_trader, []
    trader.client.ib.on_request = lambda item: (setattr(item, 'realizedPnL', -5.0), setattr(item, 'unrealizedPnL', 0.0), trader.client.ib.emit(item, -5.0))
    monkeypatch.setattr(trader, '_note_the_day', lambda pnl, value: seen.append(value), raising=False)
    subscribe(trader)
    assert seen == [-5.0]


@pytest.mark.parametrize('broken', ['after_figures', 'judged', 'after_trade'])
def test_whatever_fails_leaves_ibkrs_figure(trader, monkeypatch, caplog, broken):
    monkeypatch.setattr(currency_day, broken, lambda *_: (_ for _ in ()).throw(RuntimeError('no')))
    trader.tell(0.0)
    trader._currency_trade_filled(*filled('BOT', 49_000, 0.64935))
    trader.tell(-45_664.0)
    assert judged(trader) == -45_664.0
    assert any('RuntimeError' in line.getMessage() and line.levelno == logging.WARNING for line in caplog.records)


def test_a_worth_that_cannot_be_read_takes_no_purchase_out(trader):
    trader.tell(0.0)
    trader._currency_trade_filled(*filled('BOT', 49_000, 0.64935))
    trader.tell(-45_664.0, worth='2147483647')           # IBKR's marker for "no value"
    assert trader._read_account_daily_pnl() == (-45_664.0, True)


def test_a_lost_connection_leaves_nothing_to_be_judged_until_ibkr_tells_it_again(trader):
    trader.tell(0.0)
    trader._currency_trade_filled(*filled('SLD', 20_000, 0.65))
    trader.tell(18_653.2, worth=89_997.1)
    trader._invalidate_account_pnl()
    assert_pnl_unknown(trader)
    ib, item = subscribe(trader)
    _tell(trader, ib, item, 18_553.2, 0.0, -100.0, 89_897.1, 60.0)
    assert judged(trader) == pytest.approx(-102.9, abs=0.01)


@pytest.mark.asyncio
async def test_an_exit_goes_out_whatever_the_day_says(trader):
    """As before: it is not asked."""
    trader.tell(0.0)
    trader._currency_trade_filled(*filled('SLD', 20_000, 0.65))
    trader.tell(3_653.2, unrealized=-15_000.0, worth=74_997.1)
    contract = prepare_order_path(trader)
    trader.get_positions = lambda: [SimpleNamespace(account=ACCOUNT, contract=contract, position=1.0, avgCost=100.0)]
    trader._daily_result = lambda figure: pytest.fail('an exit asked for the result of the day')
    spec = ExecutionSpec(order_type='LIMIT', limit_price=100.0, exit_type='NONE').to_dict()
    result = await trader.place_expressive_order(contract, 'SELL', 1.0, spec)
    assert result.is_success(), result.error
    assert trader.executioner.placed[0].is_exit is True


@pytest.mark.asyncio
async def test_and_an_opening_is_refused_by_the_loss_that_ibkr_does_not_show(trader):
    trader.tell(0.0)
    trader._currency_trade_filled(*filled('SLD', 20_000, 0.65))
    trader.tell(3_653.2, unrealized=-15_000.0, worth=74_997.1)
    contract = prepare_order_path(trader)
    result = await trader.place_expressive_order(contract, 'BUY', 1.0, ExecutionSpec(order_type='LIMIT', limit_price=100.0, exit_type='NONE').to_dict())
    assert not result.is_success() and 'daily loss limit exceeded' in result.error and trader.executioner.placed == []


# ── the service is started again while the amount of a trade is in IBKR's figure ──

def beside(trader, database):
    """The database of a trader that the fixture made without one."""
    trader.duckdb_path = str(database)
    trader.__dict__.pop('_currency_day_file', None)


def started_again(account_trader, trader):                # noqa: F811
    """Another process on the same database: nothing of the first is left but the file."""
    again = object.__new__(Trader)
    again.__dict__.update({name: value for name, value in account_trader.__dict__.items() if not name.startswith(('_currency_day', '_day_', '_account_pnl'))})
    again.clock = 7.0                                    # another clock
    again._picture_clock = lambda: again.clock
    again.client = SimpleNamespace(ib=type(trader.client.ib)())
    again.client.ib.accountValues = lambda: [SimpleNamespace(account=ACCOUNT, tag='NetLiquidation', currency='CAD', value=str(again.worth))]
    ib, item = subscribe(again)
    again.tell = lambda daily, realized=0.0, unrealized=0.0, worth=None, after=1.0: _tell(again, ib, item, daily, realized, unrealized, worth, after)
    return again


def test_a_restart_forgets_no_purchase(trader, account_trader, tmp_path):                   # noqa: F811
    beside(trader, tmp_path / 'mmr.duckdb')
    trader.tell(-91.0)
    trader._currency_trade_filled(*filled('BOT', 49_000, 0.64935))
    amount = -49_000 * 0.64935 * USD
    trader.tell(-91.0 + amount - 2.87, worth=89_997.13)
    again = started_again(account_trader, trader)
    again.tell(-120.0 + amount, worth=89_990.0)                                             # by another rate, and told once: it stands
    assert judged(again) == pytest.approx(-117.13, abs=0.01) and opening_decision(again).approved
    again.tell(-120.0 + amount, worth=89_990.0)
    assert judged(again) == pytest.approx(-101.0)
    again.tell(-101.0, unrealized=-10.0, worth=89_990.0, after=900.0)                                         # IBKR took it out
    assert again._currency_day.standing == () and judged(again) == pytest.approx(-101.0)    # ... and what the account is worth bears it out


def test_a_restart_forgets_no_sale(trader, account_trader, tmp_path):                       # noqa: F811
    """The other side of it: 1,500 were lost since, and IBKR's figure still has the gain."""
    beside(trader, tmp_path / 'mmr.duckdb')
    trader.tell(0.0)
    trader._currency_trade_filled(*filled('SLD', 20_000, 0.65))
    trader.tell(18_653.2, worth=89_997.1)
    again = started_again(account_trader, trader)
    again.tell(17_153.2, unrealized=-1_500.0, worth=88_497.1)
    assert judged(again) == pytest.approx(-1_502.9, abs=0.01) and not opening_decision(again).approved


def test_a_trade_that_comes_before_the_first_figures_does_not_overwrite_what_was_known(trader, account_trader, tmp_path):       # noqa: F811
    beside(trader, tmp_path / 'mmr.duckdb')
    trader.tell(0.0)
    trader._currency_trade_filled(*filled('SLD', 20_000, 0.65))
    trader.tell(18_653.2, worth=89_997.1)
    again = object.__new__(Trader)
    again.__dict__.update({name: value for name, value in trader.__dict__.items() if not name.startswith(('_currency_day', '_day_'))})
    again._currency_trade_filled(*filled('BOT', 20_000, 0.65))
    assert len(again._currency_day.standing) == 1 and len(again._currency_day.awaited) == 2 and again._currency_day.since is not None


def test_a_file_that_cannot_be_read_or_written_costs_nothing_but_itself(trader, tmp_path, caplog):
    beside(trader, tmp_path / 'nowhere' / 'mmr.duckdb')
    trader.tell(0.0)
    trader._currency_trade_filled(*filled('SLD', 20_000, 0.65))
    trader.tell(18_653.2, worth=89_997.1)
    assert judged(trader) == pytest.approx(-2.9, abs=0.01) and 'cannot be written down' in caplog.text
    trader.duckdb_path = 5                               # whatever is wrong with it
    trader.__dict__.pop('_currency_day_file')
    trader.tell(18_600.0, unrealized=-53.2, worth=89_943.9)
    assert judged(trader) == pytest.approx(-56.1, abs=0.1)


def test_an_amount_is_said_when_it_comes_and_when_it_goes_and_not_when_the_rate_moves_it(trader, caplog):
    caplog.set_level(logging.INFO)
    trader.tell(0.0)
    trader._currency_trade_filled(*filled('SLD', 20_000, 0.65))
    trader.tell(18_653.2, worth=89_997.1)
    for step in range(1, 6):
        trader.tell(18_653.2 + 3.0 * step, worth=89_997.1, after=180.0)
    trader.tell(0.0, worth=89_997.1, after=180.0)
    said = [line.getMessage().partition(', holds ')[2].partition(' for currency trades')[0] for line in caplog.records if ', holds ' in line.getMessage()]
    assert said == ['18653.20', '0.00']


def test_what_the_status_says():
    figure = {'daily_figure': {'ibkr': 18_653.2, 'judged': -2.9}}
    assert "at -2.90, and not at IB's 18,653.20" in cli.daily_figure_line(figure)
    refused = cli.daily_loss_line({'daily_loss_refuses_openings': {'daily_pnl': -1_502.9, 'max_daily_loss': 1000.0}, 'daily_figure': {'ibkr': 17_153.2, 'judged': -1_502.9}})
    assert '-1,502.90 for the day' in refused and '17,153.20' in refused and 'bought elsewhere' not in refused
    assert 'bought elsewhere' in cli.daily_loss_line({'daily_loss_refuses_openings': {'daily_pnl': -1_502.9, 'max_daily_loss': 1000.0}})
    for nothing in ({}, None, {'daily_figure': None}, {'daily_figure': {'ibkr': 'x', 'judged': 1}}):
        assert cli.daily_figure_line(nothing) is None


def test_the_day_of_the_whole_account_is_stated(trader):
    """A stopped-out trade was in no figure that `mmr status` or a called LLM read: they add up what is held (2026-12-28)."""
    trader.data = None

    def status():
        trader._status_cache_ts = 0.0                     # built, and not the answer of the last second
        return trader.status()
    assert trader._account_day() is None and 'account_day' not in status()                # nothing was told yet
    trader.tell(-149.004, realized=-78.92, unrealized=-180.8)
    assert status()['account_day'] == {'judged': -149.0, 'ibkr': -149.0, 'realized': -78.92, 'unrealized': -180.8}
    trader._currency_trade_filled(*filled('BOT', 49_000, 0.64935))
    amount = -49_000 * 0.64935 * USD
    trader.tell(-149.0 + amount, realized=-78.92, unrealized=-180.8, worth=89_950.0)
    day = status()['account_day']
    assert day['ibkr'] == round(-149.0 + amount, 2) and day['judged'] == pytest.approx(-199.0, abs=0.01) == pytest.approx(judged(trader), abs=0.01)
    assert status()['daily_figure'] == {'ibkr': day['ibkr'], 'judged': day['judged']}


def test_a_part_that_is_not_told_is_not_nothing(trader):
    trader.tell(-5.0, realized=None, unrealized=None)
    assert trader._account_day() == {'judged': -5.0, 'ibkr': -5.0, 'realized': None, 'unrealized': None}
    trader._read_account_daily_pnl = lambda: 1 / 0
    assert trader._account_day() is None and trader._daily_figure_and_result() is None


def test_the_trader_listens_to_its_fills():
    assert PnL().realizedPnL is None                      # what IBKR leaves out
    assert '(exec_event, self._currency_trade_filled)' in inspect.getsource(Trader.setup_subscriptions)
