#!/usr/bin/env python3
"""Give stored one-minute bars that carry the day's running total their own
minute's volume back.

TwelveData writes the volume of the whole day so far into single one-minute
bars. Since 2026-12-23 the download worker takes it out
(``trader/data/running_total.py``); this does the same, by the same rule, for
the bars stored before. Only ``volume`` changes, and only of vendor bars (IB's
carry a trade count and do not have the fault). What a changed bar held is kept
in the table ``repaired_running_totals``, from which it can be put back. The bars
are read one instrument at a time, so the file is free for others in between;
the repair is one short transaction, and it is undone when a bar has changed
since it was read.

Dry run by default. Run it where the live DuckDB files are (inside the
container), with no market open.

    python scripts/repair_running_totals.py            # count them
    python scripts/repair_running_totals.py --apply    # repair them
"""

from __future__ import annotations

import argparse
import os
import sys

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

VENDOR = "bar_size = '1 min' AND close IS NOT NULL AND coalesce(bar_count, 0) = 0"


def find(db, since: str) -> pd.DataFrame:
    """``symbol, date, reported, own`` of every stored bar that is a total."""
    from trader.listeners.twelvedata_history import own_minute_volumes
    first = pd.Timestamp(since, tz='America/New_York')
    symbols = [row[0] for row in db.execute(
        f'SELECT DISTINCT symbol FROM tick_data WHERE {VENDOR} ORDER BY symbol', fetch='all')]
    found = [pd.DataFrame({'symbol': pd.Series(dtype=str), 'date': pd.Series(dtype='datetime64[us, UTC]'),
                           'reported': pd.Series(dtype=float), 'own': pd.Series(dtype=float)})]
    for symbol in symbols:
        bars = db.execute(f'SELECT date, volume FROM tick_data WHERE {VENDOR} AND symbol = ? AND date >= ? '
                          'ORDER BY date', [symbol, first], fetch='df')
        if bars.empty:
            continue
        volume = bars.set_index(pd.to_datetime(bars['date'], utc=True))['volume']
        own = own_minute_volumes(volume)
        if len(own):
            found.append(pd.DataFrame({'symbol': symbol, 'date': own.index, 'reported': volume.loc[own.index].to_numpy(),
                                       'own': own.to_numpy()}))
    return pd.concat([frame for frame in found if len(frame)] or found, ignore_index=True)


def repair(conn, totals: pd.DataFrame) -> int:
    """Write them, keeping what was there. Raises, so that the transaction is
    undone, unless exactly these bars changed."""
    conn.execute('CREATE TABLE IF NOT EXISTS repaired_running_totals '
                 '(symbol VARCHAR, date TIMESTAMPTZ, reported DOUBLE, own DOUBLE, repaired_at TIMESTAMPTZ)')
    if totals.empty:
        return 0
    conn.register('totals', totals)
    try:
        conn.execute('INSERT INTO repaired_running_totals SELECT symbol, date, reported, own, now() FROM totals')
        changed = conn.execute(f'UPDATE tick_data SET volume = totals.own FROM totals WHERE {VENDOR} '
                               'AND tick_data.symbol = totals.symbol AND tick_data.date = totals.date '
                               'AND tick_data.volume = totals.reported').fetchall()[0][0]
    finally:
        conn.unregister('totals')
    if changed != len(totals):
        raise RuntimeError(f'{len(totals)} bar(s) to repair and {changed} changed: nothing was written')
    return changed


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--apply', action='store_true', help='write the repair (default: count only)')
    parser.add_argument('--since', default='2000-01-01', help='only bars from this New York day on (YYYY-MM-DD)')
    args = parser.parse_args(argv)

    from trader.container import Container
    from trader.data.duckdb_store import DuckDBConnection
    config = Container.instance().config()
    db = DuckDBConnection(config.get('history_duckdb_path', '') or config.get('duckdb_path', ''))

    totals = find(db, args.since)
    if args.apply:
        db.execute_atomic(lambda conn: repair(conn, totals))
    by_month = totals.assign(month=totals['date'].dt.strftime('%Y-%m')).groupby('month')
    for month, bars in by_month:
        print(f'{month}  {len(bars):>7,} bar(s) of {bars.symbol.nunique():>4} instrument(s)')
    print(f'{len(totals):,} bar(s) with a running total '
          + ('repaired; what they held is in repaired_running_totals' if args.apply
             else '(dry run: nothing changed; --apply repairs them)'))
    return 0


if __name__ == '__main__':
    sys.exit(main())
