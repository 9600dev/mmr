from trader.common.logging_helper import setup_logging
from trader.data.adjustment_seams import IncompleteHistoryError
from trader.data.listing_guard import vendor_ticker
from trader.data.running_total import own_volumes
from trader.data.split_morning import divided_twice, opens_apart
from trader.objects import BarSize, WhatToShow
from twelvedata import TDClient
from typing import Dict, List, Tuple

import datetime as dt
import math
import pandas as pd
import pytz
import time


logging = setup_logging(module_name='twelvedata_history')


# TwelveData caps a single time_series response at 5000 bars. Requesting a
# wider window silently truncates to the most recent 5000 bars, so we chunk
# the date range. Values below are calendar days per chunk, chosen to stay
# safely under the 5000-bar cap assuming a liquid US equity session WITH
# pre/post-market coverage enabled (780 bars/day rather than 390).
_CHUNK_DAYS_FOR_BAR_SIZE = {
    BarSize.Mins1: 5,      # ~3900 bars / 5d (premarket+regular+postmarket)
    BarSize.Mins5: 30,     # ~4680 bars / 30d
    BarSize.Mins15: 80,    # ~4160 bars / 80d
    BarSize.Mins30: 160,   # ~4160 bars / 160d
    BarSize.Hours1: 400,   # regular-only for 1h+; ~2800 bars / 400d
    BarSize.Hours2: 400,
    BarSize.Hours4: 400,
    # Daily/weekly/monthly: no need to chunk — 5000 daily bars is ~20y.
    BarSize.Days1: None,
    BarSize.Weeks1: None,
    BarSize.Months1: None,
}

# TwelveData's extended-hours (pre-market + post-market) parameter is only
# supported on these intraday intervals for US equities. Passing prepost=true
# for daily+ bars is a no-op upstream but we gate it to keep requests clean.
# Docs: https://support.twelvedata.com/en/articles/5195429-pre-post-market-data
_PREPOST_SUPPORTED_BAR_SIZES = frozenset({
    BarSize.Mins1, BarSize.Mins5, BarSize.Mins15, BarSize.Mins30,
})

# Small per-chunk pacing so paginated downloads don't burst past pro-plan
# rate limits (typical pro plans allow ~55-610 req/min; 10 req/s is a safe
# middle ground).
_CHUNK_PACING_SECS = 0.1


# The US regular session, in minutes of the New York day.
_OPEN, _CLOSE = 9 * 60 + 30, 16 * 60


def _is_benign_no_data(ex: Exception) -> bool:
    """Classify a time_series exception as a known "chunk has no bars" signal
    vs. a real failure. TwelveData surfaces empty spans as
    "No data is available on the specified dates" — those are expected for
    holiday-only weeks or very recent intraday edge cases, not a plan-limit
    or outage."""
    msg = str(ex).lower()
    return 'no data is available' in msg or 'not found in our database' in msg


def own_minute_volumes(volume: pd.Series) -> pd.Series:
    """The bars of an instrument's one-minute volumes that carry the day's
    running total, with the minute's own volume."""
    new_york = volume.index.tz_convert('America/New_York')
    minute = (new_york.hour * 60 + new_york.minute).to_numpy()
    reported = volume.to_numpy(dtype='float64')
    own = {}
    for rows in pd.Series(range(len(volume))).groupby(new_york.normalize().to_numpy()).indices.values():
        found = own_volumes(minute[rows].tolist(), reported[rows].tolist())
        own.update({rows[position]: value for position, value in found.items()})
    return pd.Series(list(own.values()), index=volume.index[list(own)], dtype='float64')


class TwelveDataHistoryWorker:
    def __init__(
        self,
        twelvedata_api_key: str,
        include_extended_hours: bool = True,
    ):
        if not twelvedata_api_key:
            raise ValueError('twelvedata_api_key is required')
        self.client = TDClient(apikey=twelvedata_api_key)
        # When True, intraday requests (1/5/15/30min) ask TwelveData for
        # pre-market (from 07:00 ET) and post-market (to 20:00 ET) bars in
        # addition to the regular session. Requires a TwelveData Pro plan
        # or higher for US equities; on lower plans the flag is ignored
        # upstream and only regular-session bars come back.
        self.include_extended_hours = include_extended_hours

    def get_history(
        self,
        ticker: str,
        bar_size: BarSize,
        start_date: dt.datetime,
        end_date: dt.datetime,
        timezone: str = 'US/Eastern',
    ) -> pd.DataFrame:
        interval = BarSize.to_twelvedata_interval(bar_size)
        chunk_days = _CHUNK_DAYS_FOR_BAR_SIZE.get(bar_size)
        # Callers hand over IB's symbol ('BRK B'); TwelveData spells it
        # 'BRK.B'. Done here, before the chunk loop, so a symbol that cannot be
        # spelled is the caller's failure and not one more skipped chunk.
        ticker = vendor_ticker(ticker)

        if chunk_days is None:
            # Daily or coarser — single call is always enough.
            return self._fetch_one(ticker, bar_size, interval, start_date, end_date, timezone)

        logging.info('get_history {} {} {} {} to {} (chunked @ {}d)'.format(
            ticker, bar_size, interval,
            start_date.strftime('%Y-%m-%d'), end_date.strftime('%Y-%m-%d'),
            chunk_days,
        ))

        frames = []
        chunk_start = start_date
        chunk_idx = 0
        skipped = 0
        failed = []
        while chunk_start < end_date:
            chunk_end = min(chunk_start + dt.timedelta(days=chunk_days), end_date)
            try:
                df_chunk = self._fetch_one(
                    ticker, bar_size, interval, chunk_start, chunk_end, timezone,
                    log_prefix='  chunk {}: '.format(chunk_idx),
                )
                if df_chunk is not None and not df_chunk.empty:
                    frames.append(df_chunk)
            except Exception as ex:
                # A single bad chunk must NOT abort the whole symbol — log and
                # keep going. One with no data (a weekend-only span, a holiday
                # week) is skipped; one that could not be read (a 429, an
                # outage, a refused key) is raised below with the bars of the
                # others: a symbol nobody answered for used to look like one
                # the vendor had nothing for.
                skipped += 1
                if _is_benign_no_data(ex):
                    logging.warning('  chunk {}: no data ({} {} to {}): {}'.format(
                        chunk_idx, ticker,
                        chunk_start.strftime('%Y-%m-%d'), chunk_end.strftime('%Y-%m-%d'),
                        ex,
                    ))
                else:
                    logging.error('  chunk {}: {} {} to {} failed: {}'.format(
                        chunk_idx, ticker,
                        chunk_start.strftime('%Y-%m-%d'), chunk_end.strftime('%Y-%m-%d'),
                        ex,
                    ))
                    failed.append((chunk_start, chunk_end, ex))
            chunk_start = chunk_end
            chunk_idx += 1
            if chunk_start < end_date:
                time.sleep(_CHUNK_PACING_SECS)

        if not frames and not failed:
            logging.info('no data returned for {} over full window ({} chunks, {} skipped)'.format(
                ticker, chunk_idx, skipped))
            return pd.DataFrame()

        df = pd.concat(frames) if frames else pd.DataFrame()
        df = df[~df.index.duplicated(keep='first')]
        df.sort_index(ascending=True, inplace=True)
        logging.info('get_history returned {} total rows for {} ({} chunks, {} skipped)'.format(
            len(df), ticker, chunk_idx, skipped
        ))
        problems = []
        if failed:
            problems.append('{} of {} requests for {} failed ({}): {}'.format(
                len(failed), chunk_idx, ticker,
                ', '.join('{:%Y-%m-%d} to {:%Y-%m-%d}'.format(start, end) for start, end, _ in failed),
                failed[0][2]))
        if bar_size == BarSize.Mins1 and len(df):
            df = self._with_running_totals_taken_out(ticker, df)
        if self.include_extended_hours and bar_size in _PREPOST_SUPPORTED_BAR_SIZES and len(df):
            df, unread = self._with_split_mornings_put_back(ticker, df)
            if unread:
                logging.error(unread)
                problems.append(unread)
        if problems:
            raise IncompleteHistoryError('; '.join(problems), df)
        return df

    def _with_running_totals_taken_out(self, ticker: str, df: pd.DataFrame) -> pd.DataFrame:
        """The bars whose volume is the day's so far, with the minute's own
        (``trader/data/running_total.py``)."""
        if 'volume' not in df.columns:                      # a currency pair has none
            return df
        own = own_minute_volumes(df['volume'])
        if own.empty:
            return df
        logging.info('{}: {} one-minute bar(s) had the volume of the whole day so far; the volume of the '
                     'minutes before them was taken out'.format(ticker, len(own)))
        volume = df['volume'].astype('float64')
        volume.loc[own.index] = own
        return df.assign(volume=volume)

    def _with_split_mornings_put_back(self, ticker: str, df: pd.DataFrame) -> Tuple[pd.DataFrame, str]:
        """``(bars, problem)``: the bars before 09:30 of a split day as they
        were traded (``trader/data/split_morning.py``).

        The vendor's split list is asked once, and only when a day opened far
        from its pre-market. When it cannot be read those days are left out
        whole and named in ``problem``: a day that is missing is asked for
        again by the next refresh, a wrong morning that was stored is not.
        """
        new_york = df.index.tz_convert('America/New_York')
        minute = new_york.hour * 60 + new_york.minute
        day = new_york.normalize()
        morning, session = minute < _OPEN, (minute >= _OPEN) & (minute < _CLOSE)
        closes, opens = df['close'].where(df['close'] > 0), df['open'].where(df['open'] > 0)
        ends = pd.DataFrame({
            'last': closes[morning].groupby(day[morning]).last(),       # the last and the first that ARE prices
            'first': opens[session].groupby(day[session]).first(),
        }).dropna()
        apart = [(date, float(last), float(first)) for date, last, first in ends.itertuples()
                 if opens_apart(float(last), float(first))]
        if not apart:
            return df, ''
        prices = ['open', 'high', 'low', 'close']
        volume = [column for column in ('volume',) if column in df.columns]  # a currency pair has none
        df = df.astype({column: 'float64' for column in prices + volume})    # whole numbers arrive as integers
        try:
            factors = self._splits(ticker, apart[0][0].date(), apart[-1][0].date())
        except Exception as ex:
            return df[~day.isin([date for date, _, _ in apart])], (
                'the splits of {} could not be read, so the days that opened far from their pre-market '
                'are left out ({}): {}'.format(ticker, ', '.join(str(date.date()) for date, _, _ in apart), ex))
        for date, last, first in apart:
            factor = factors.get(date.date())
            if factor is None:
                continue
            if not divided_twice(last, first, factor):
                logging.warning('{} {}: a split of {:g} is listed for this day and the open ({:g}) is not that far '
                                'from the last bar before it ({:g}): kept as returned'.format(
                                    ticker, date.date(), factor, first, last))
                continue
            bars = morning & (day == date)
            df.loc[bars, prices] *= factor
            df.loc[bars, volume] /= factor
            logging.info('{} {}: {} bars before 09:30 were divided by the split of {:g} twice; put back '
                         '({:g} at the last one, the open is {:g})'.format(
                             ticker, date.date(), int(bars.sum()), factor, last * factor, first))
        return df, ''

    def _splits(self, ticker: str, first: dt.date, last: dt.date) -> Dict[dt.date, float]:
        """The vendor's splits from ``first`` to ``last``, both included: new
        shares per old one, by day. Raises when the answer is not a list of splits."""
        rows: List[dict] = self.client.get_splits(
            symbol=ticker, start_date=str(first),
            end_date=str(last + dt.timedelta(days=1)),       # the vendor's end is exclusive
        ).as_json()
        if not isinstance(rows, (list, tuple)):
            raise ValueError('not a list of splits: {!r}'.format(rows))
        factors: Dict[dt.date, float] = {}
        for row in rows:
            factor = float(row['from_factor']) / float(row['to_factor'])
            if not (math.isfinite(factor) and factor > 0):
                raise ValueError('not a split: {!r}'.format(row))
            factors[dt.date.fromisoformat(row['date'])] = factor
        return factors

    def _fetch_one(
        self,
        ticker: str,
        bar_size: BarSize,
        interval: str,
        start_date: dt.datetime,
        end_date: dt.datetime,
        timezone: str,
        log_prefix: str = '',
    ) -> pd.DataFrame:
        if bar_size in (BarSize.Days1, BarSize.Weeks1, BarSize.Months1):
            # TwelveData's end_date is EXCLUSIVE for a bare date: asking for
            # 11-12..11-13 returns the 11-12 bar only, and 11-13..11-13 is a
            # 400 "no data" (verified against the API 2026-11-14). Callers pass
            # the last day they WANT, so send the day after. A still-forming
            # session this lets through is refused at the write chokepoint
            # (session_guard), which is where that rule lives.
            from_ = start_date.strftime('%Y-%m-%d')
            to = (end_date + dt.timedelta(days=1)).strftime('%Y-%m-%d')
        else:
            from_ = start_date.strftime('%Y-%m-%d %H:%M:%S')
            to = end_date.strftime('%Y-%m-%d %H:%M:%S')

        use_prepost = self.include_extended_hours and bar_size in _PREPOST_SUPPORTED_BAR_SIZES
        prepost_arg = 'true' if use_prepost else 'false'

        logging.info('{}fetch {} {} {} to {}{}'.format(
            log_prefix, ticker, interval, from_, to,
            '  (prepost)' if use_prepost else '',
        ))

        ts = self.client.time_series(
            symbol=ticker,
            interval=interval,
            start_date=from_,
            end_date=to,
            outputsize=5000,
            timezone=timezone,
            prepost=prepost_arg,
        )

        try:
            df = ts.as_pandas()
        except Exception as ex:
            logging.error('twelvedata time_series failed for {} [{} to {}]: {}'.format(
                ticker, from_, to, ex))
            raise

        if df is None or len(df) == 0:
            logging.info('{}no data returned for {}'.format(log_prefix, ticker))
            return pd.DataFrame()

        df = df.copy()
        df.index.name = 'date'

        idx = pd.to_datetime(df.index)
        if idx.tz is None:
            idx = idx.tz_localize(pytz.timezone(timezone))
        else:
            idx = idx.tz_convert(pytz.timezone(timezone))
        df.index = idx

        for col in ('open', 'high', 'low', 'close', 'volume'):
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')

        df['average'] = float('nan')
        df['bar_count'] = 0
        df['bar_size'] = str(bar_size)
        df['what_to_show'] = int(WhatToShow.TRADES)

        keep = ['open', 'high', 'low', 'close', 'volume', 'average', 'bar_count', 'bar_size', 'what_to_show']
        df = df[[c for c in keep if c in df.columns]]

        df.sort_index(ascending=True, inplace=True)
        logging.info('{}returned {} rows for {}'.format(log_prefix, len(df), ticker))
        return df
