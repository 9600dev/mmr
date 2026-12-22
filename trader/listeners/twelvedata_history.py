from trader.common.logging_helper import setup_logging
from trader.data.adjustment_seams import IncompleteHistoryError
from trader.data.listing_guard import vendor_ticker
from trader.objects import BarSize, WhatToShow
from twelvedata import TDClient

import datetime as dt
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


def _is_benign_no_data(ex: Exception) -> bool:
    """Classify a time_series exception as a known "chunk has no bars" signal
    vs. a real failure. TwelveData surfaces empty spans as
    "No data is available on the specified dates" — those are expected for
    holiday-only weeks or very recent intraday edge cases, not a plan-limit
    or outage."""
    msg = str(ex).lower()
    return 'no data is available' in msg or 'not found in our database' in msg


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
        if failed:
            raise IncompleteHistoryError('{} of {} requests for {} failed ({}): {}'.format(
                len(failed), chunk_idx, ticker,
                ', '.join('{:%Y-%m-%d} to {:%Y-%m-%d}'.format(start, end) for start, end, _ in failed),
                failed[0][2]), df)
        return df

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
