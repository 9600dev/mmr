#!/usr/bin/env python3
"""Load a point-in-time panel: membership decided with past information only.

MEMBERSHIP RULE
    A name is in the universe for month M if it was in the top N by dollar
    volume at the END of month M-1. Monthly rather than daily because daily
    re-ranking makes a name hovering at rank 500 flicker in and out, generating
    membership churn that is an artefact of the boundary rather than of the
    market. Lagged by a month so the rule uses only what was known.

PRICES GO ON AFTER A NAME LEAVES
    Membership says who may be HELD, not whose price is known. The panel is
    therefore three frames: close and open for every name that was ever a
    member, for as long as the store has them, and the membership mask. Until
    2026-12-22 the prices themselves were blanked outside membership, and a
    book could not sell what had left: 237 holdings of a 12-1 momentum book
    stood at their last member price at the end of the sample, worth more than
    its equity. Whoever ranks or trades on this panel must apply the mask -
    ``MembersOnly`` does it for a panel strategy.

THE RESIDUAL BIAS THAT REMAINS, AND WHY IT IS REPORTED NOT FIXED
    When a name stops trading its price series simply ends. A forward return
    spanning that point has no second endpoint, so it comes out NaN and the
    observation drops - which means a company that went to zero contributes no
    loss. That is survivorship again, one level down: fixed at the membership
    level, still present at the return level.

    Fixing it properly needs to distinguish "delisted at ~zero" (return should
    be about -100%) from "acquired at a premium" (return should be the deal
    price), and that needs corporate-action data this loader does not take.
    So instead it COUNTS how often a name vanishes mid-window and prints it,
    because a bias you can size is one you can argue about, and a bias you have
    silently dropped is not.
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import numpy as np      # noqa: E402
import pandas as pd     # noqa: E402


def load_pit_panel(top_n: int = 500, start: str = '2016-08-01',
                   verbose: bool = True):
    """Returns ``(close, opens, member)``: stored prices of every name that was
    ever a member, and on which days it was one (True / False)."""
    from trader.container import Container
    from trader.data.duckdb_store import DuckDBConnection

    cfg = Container.instance().config()
    db = DuckDBConnection(cfg.get('history_duckdb_path', ''))
    df = db.execute(
        """SELECT day, ticker, open, close, dv_rank FROM pit_daily_bars
           WHERE day >= ? ORDER BY day""", [start], fetch='df')
    if df is None or len(df) == 0:
        return None, None, None
    # NASDAQ/NYSE publish TEST tickers in the consolidated tape - ZWZZT closed
    # at 199,999.00 in this store. They are not securities and would dominate
    # any cross-sectional ranking they touched.
    # Belt and braces: the WRITER refuses these now, but rows predating that
    # change are still in the table. One shared definition, so the two cannot
    # drift apart.
    from trader.data.bar_quality import EXCHANGE_TEST_TICKERS
    before = df['ticker'].nunique()
    df = df[~df['ticker'].isin(EXCHANGE_TEST_TICKERS)]
    df = df[(df['close'] > 0.01) & (df['close'] < 100_000)]
    dropped = before - df['ticker'].nunique()

    df['day'] = pd.to_datetime(df['day'])
    df['month'] = df['day'].dt.to_period('M')

    # Rank at each month end -> membership for the FOLLOWING month.
    month_end = (df.sort_values('day').groupby(['month', 'ticker'])
                 .agg(rank=('dv_rank', 'last')).reset_index())
    member = month_end[month_end['rank'] <= top_n].copy()
    member['effective'] = member['month'] + 1        # lagged: known in advance
    allowed = set(zip(member['effective'].astype(str), member['ticker']))

    df['key'] = list(zip(df['month'].astype(str), df['ticker']))
    df['in_universe'] = [k in allowed for k in df['key']]
    live = df[df['in_universe']]

    member = live.pivot_table(index='day', columns='ticker', values='close',
                              aggfunc='last').sort_index().notna()
    close, opens = (
        df.pivot_table(index='day', columns='ticker', values=field, aggfunc='last')
        .reindex(index=member.index, columns=member.columns)
        for field in ('close', 'open'))

    if verbose:
        n_names = close.shape[1]
        per_day = member.sum(axis=1)
        print(f'point-in-time panel: {n_names} distinct names, '
              f'{close.shape[0]} sessions, {per_day.median():.0f} live per day')
        if dropped:
            print(f'  filtered {dropped} exchange TEST ticker(s) / absurd prices')
        # The honest residual bias. An earlier version of this counted every
        # name whose series ends mid-sample and called it delisted, which came
        # out 3x too high: most had simply fallen out of the liquid set, and a
        # name you would have stopped holding is correctly excluded rather than
        # lost. Only a name that stops while STILL a member is a genuine gap.
        last_rank = (live.sort_values('day').groupby('ticker')['dv_rank']
                     .last())
        last_day = live.groupby('ticker')['day'].max()
        cutoff = close.index[-1] - pd.Timedelta(days=45)
        stopped = last_day < cutoff
        genuine = int((stopped & (last_rank <= top_n)).sum())
        left_first = int((stopped & (last_rank > top_n)).sum())
        print(f'  stopped while still a member : {genuine}  <- genuine gap, '
              f'terminal return unobservable')
        print(f'  stopped after leaving the set: {left_first}  <- correctly '
              f'excluded, not lost')
    return close, opens, member


class MembersOnly:
    """A panel strategy that holds members and nothing else.

    What ``strategy`` precomputes is blanked outside ``member``, so it ranks
    the names in the universe that day; and at every rebalance each name it
    does not mention is told to be flat, so a holding that left is sold. (A
    name a panel strategy leaves out keeps its position.)
    """

    def __init__(self, strategy, member: pd.DataFrame):
        self.strategy = strategy
        self.member = member

    def precompute_panel(self, panel):
        names = panel['close'].columns
        member = self.member.reindex(index=panel.index, columns=names, fill_value=False)
        return {key: value.where(member) if isinstance(value, pd.DataFrame) else value
                for key, value in self.strategy.precompute_panel(panel).items()}

    def on_panel(self, panel, state, index):
        weights = self.strategy.on_panel(panel, state, index)
        if weights is None:
            return None                     # no instruction != flatten
        return {**dict.fromkeys(panel['close'].columns, 0.0), **weights}


def last_prints(close: pd.DataFrame, opens: pd.DataFrame) -> dict:
    """``BacktestConfig.panel_terminal_prints`` for this panel: a name that
    stops trading while held leaves at its last stored print."""
    from trader.research.lowfreq.engine import terminal_prints
    from trader.research.lowfreq.loaders import PricePanel
    return terminal_prints(PricePanel(open=opens, close=close))


if __name__ == '__main__':
    c, o, m = load_pit_panel()
    print(f'\nclose panel {c.shape}, opens {o.shape}')
    print('sample of names absent from the current liquid list:')
    for t in ('SIVB', 'FRC', 'TWTR', 'ATVI', 'VMW', 'XLNX', 'ZNGA'):
        if t in c.columns:
            s = c[t].where(m[t]).dropna()
            print(f'   {t:<6} {len(s):>5} sessions, {s.index[0].date()} -> '
                  f'{s.index[-1].date()}, last close {s.iloc[-1]:.2f}')
