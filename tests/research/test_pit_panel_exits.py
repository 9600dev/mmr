"""A name that leaves the point-in-time universe can still be sold.

``scripts/pit_panel.load_pit_panel`` used to return a name's prices only for
the days it was a member. ``run_panel`` cannot fill what has no price, so the
sale a book ordered when a name left the top 500 never happened: the position
stayed for good, marked at its last member day. On the stored universe a 12-1
momentum book ended with 237 such holdings, worth more than its equity.

The store of ``research_env`` has three names; CCC's rank falls out of the
top 500 at session 250 while its prices go on being stored.
"""
import importlib
import sys
from pathlib import Path

import duckdb
import pandas as pd
import pytest

from trader.objects import Action
from trader.research.lowfreq import config as _cfg

SCRIPTS = str(Path(__file__).resolve().parents[2] / 'scripts')
LEFT = pd.Timestamp('2017-08-01')          # CCC's first month outside the universe


@pytest.fixture
def scripts(research_env, monkeypatch):
    monkeypatch.syspath_prepend(SCRIPTS)
    with _cfg.bound_container(), _cfg.read_only_duckdb_store():
        yield importlib.import_module


def _book_of(runner, monkeypatch, run):
    """The trades of the last ``run_panel`` that ``run`` made."""
    results = []
    real = runner.bt.run_panel
    monkeypatch.setattr(runner.bt, 'run_panel',
                        lambda *a, **kw: results.append(real(*a, **kw)) or results[-1])
    run()
    return results[-1].trades


def _held(trades, ticker):
    return sum(t.quantity if t.action == Action.BUY else -t.quantity
               for t in trades if t.conid == ticker)


def _runs(runner):
    whole = (runner.panel_start, runner.panel_end + pd.Timedelta(days=1), runner.panel_start)
    runner.xs_cls.MIN_NAMES = 2
    runner.xs_cls.LONG_PCT = 1.0            # hold every ranked name: CCC is certainly bought
    return {'equal weight': lambda: runner.run_ew(*whole),
            'momentum': lambda: runner.run_cell({'LOOKBACK': 40, 'REBALANCE_EVERY': 5}, *whole)}


@pytest.mark.parametrize('book', ['equal weight', 'momentum'])
def test_a_holding_that_leaves_the_universe_is_sold(scripts, monkeypatch, book):
    runner = scripts('momentum_wf_pbo').Runner()
    trades = _book_of(runner, monkeypatch, _runs(runner)[book])
    ccc = [t for t in trades if t.conid == 'CCC']
    assert ccc and ccc[0].action == Action.BUY
    assert _held(trades, 'CCC') == 0, 'the exit never filled'
    assert LEFT < ccc[-1].timestamp < LEFT + pd.Timedelta(days=40)
    assert not [t for t in ccc if t.action == Action.BUY and t.timestamp > LEFT + pd.Timedelta(days=1)]
    assert _held(trades, 'AAA') > 0


@pytest.mark.parametrize('book', ['equal weight', 'momentum'])
def test_a_holding_that_stops_trading_is_sold_at_its_last_print(research_env, request, monkeypatch, book):
    stopped = pd.Timestamp('2017-05-10')
    con = duckdb.connect(str(research_env['hist']))
    con.execute("DELETE FROM pit_daily_bars WHERE ticker = 'BBB' AND day > ?", [stopped.date()])
    con.close()
    runner = request.getfixturevalue('scripts')('momentum_wf_pbo').Runner()      # opens the store read-only
    trades = _book_of(runner, monkeypatch, _runs(runner)[book])
    assert _held(trades, 'BBB') == 0
    assert [t for t in trades if t.conid == 'BBB'][-1].timestamp == stopped


def test_prices_go_on_and_membership_says_who_may_be_held(scripts):
    close, opens, member = scripts('pit_panel').load_pit_panel(500, verbose=False)
    assert close.shape == opens.shape == member.shape
    assert close.index[0] == pd.Timestamp('2016-09-01')          # the first month with a prior rank
    assert member[['AAA', 'BBB']].all().all()
    assert member['CCC'].loc[:'2017-07-31'].all() and not member['CCC'].loc[LEFT:].any()
    assert close['CCC'].notna().all() and opens['CCC'].notna().all()


def test_a_signal_is_scored_on_what_a_name_did_after_it_left(scripts):
    """Fundamental signals exist on member days only; the price panel beside
    them goes on, so the last month's forward returns are not thrown away."""
    prices, signals = scripts('fundamental_signals').build(0, pit=True)
    s2p = signals['sales_to_price']['CCC']
    assert s2p.loc['2017-07-03':'2017-07-31'].notna().all()
    assert s2p.loc[LEFT:].isna().all()
    ahead = (prices.shift(-21) / prices - 1.0)['CCC']
    assert ahead.loc['2017-07-03':'2017-07-31'].notna().all()


def test_an_event_is_a_member_day_and_its_outcome_may_come_later(scripts):
    study = scripts('event_study').study
    close, opens, member = scripts('pit_panel').load_pit_panel(500, verbose=False)
    everyone = study(close, opens, 0.005, 5, 'drop')[0]
    members = study(close, opens, 0.005, 5, 'drop', member=member)[0]
    masked = study(close.where(member), opens.where(member), 0.005, 5, 'drop')[0]
    assert masked < members < everyone
