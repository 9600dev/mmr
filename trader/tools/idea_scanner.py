"""Trading ideas scanner — discover, enrich, filter, score, and rank day-trading candidates.

Uses Massive.com REST API for snapshots and server-side technical indicators.
No trader_service needed — only requires massive_api_key.

When ``--location`` is provided, ``IBIdeaScanner`` uses IB's scanner API +
``get_snapshot()`` + ``reqHistoricalData`` for international markets.
"""

import json
import logging
import math
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Dict, List, Optional, Tuple

import pandas as pd

logger = logging.getLogger(__name__)


class IdeaScannerError(RuntimeError):
    """Raised when the idea scanner cannot complete a scan (IB/scanner API
    failure, no symbols resolve, every history fetch fails). Surfaces to the
    CLI with a descriptive message instead of silently returning an empty
    DataFrame, per the project's "fail loudly" principle."""


# ------------------------------------------------------------------
# ETP filter plumbing (see trader.tools.instrument_filters for the rules)
# ------------------------------------------------------------------

def data_route(valid_exchanges: Any, listing: str) -> str:
    """The exchange to ask a stock's quote and history on: SMART, or the
    listing's own exchange when IB's definition of the listing names its
    routes and SMART is not one of them. Hong Kong's do not take SMART: every
    name of a scan there was answered with error 200 and no price (2026-12-22).

    ``valid_exchanges`` is IB's comma-separated list. Not stated (an older
    trader_service's scanner rows, a failed details lookup): SMART, as before.
    """
    stated = valid_exchanges if isinstance(valid_exchanges, str) else ''
    routes = {route.strip().upper() for route in stated.split(',') if route.strip()}
    if not routes or 'SMART' in routes or not listing:
        return 'SMART'
    return listing


ANSWERS_ALONE = 'it has a price now, asked for by itself: look again'


def why_no_quote(rpc: Any, contract: Any, delayed: bool) -> str:
    """IB's reason for giving no quote for ``contract``, or '' when it has none
    to give. The batch of quotes leaves a refused name out and says nothing
    about it, so one name is asked for again by itself."""
    from trader.listeners.ib_informational import refusal_in_words
    from trader.messaging.clientserver import consume
    try:
        quote = consume(rpc.rpc(return_type=Any).get_snapshot(contract, delayed))
    except Exception as ex:
        return refusal_in_words(ex) or ''
    if any(_is_price(getattr(quote, name, None)) for name in ('last', 'bid', 'ask')):
        return ANSWERS_ALONE
    return ''


def _with_etp_summary(df: pd.DataFrame, summary: Optional[Dict[str, Any]]) -> pd.DataFrame:
    """Attach the ETP-filter summary to a result frame (``df.attrs``) so the
    CLI can say how many ETPs were excluded and why."""
    if summary is not None:
        df.attrs['etp_filter'] = summary
    return df


# ------------------------------------------------------------------
# Which members of a universe a scan can look at. A universe holds
# instruments (conIds); a scan asks its source for TICKERS, and the same
# ticker is another company on another exchange.
# ------------------------------------------------------------------

def _listing(definition) -> str:
    venue = getattr(definition, 'primaryExchange', '') or getattr(definition, 'exchange', '')
    return (f'{venue or "?"}/{getattr(definition, "currency", "") or "?"} listing '
            f'(conId {getattr(definition, "conId", "?")})')


def _left_out(definition, reason: str) -> Dict[str, str]:
    return {'ticker': str(getattr(definition, 'symbol', '')), 'reason': reason}


def universe_tickers_for_vendor(definitions, source: str) -> tuple:
    """``(tickers, left_out)``: what TwelveData / Massive can be asked for.
    They answer a ticker with the US listing (``trader/data/listing_guard.py``),
    so a member listed anywhere else is left out, by name."""
    from trader.data.listing_guard import is_us_listing, vendor_ticker
    tickers: List[str] = []
    left_out: List[Dict[str, str]] = []
    for d in definitions:
        sec_type = str(getattr(d, 'secType', '') or 'STK').upper()
        if sec_type != 'STK':
            left_out.append(_left_out(d, f'not scored: {sec_type}, not a stock'))
        elif not is_us_listing(d):
            venues = {getattr(d, 'primaryExchange', ''), getattr(d, 'exchange', '')}
            location = next((name for name, (_, _, primaries) in _LOCATION_EXCHANGE.items()
                             if venues & primaries), '')
            left_out.append(_left_out(
                d, f'not scored: {_listing(d)}; {source} answers this ticker with the US listing. '
                   f'Scan it on the IB path: --location{" " + location if location else ""}'))
        else:
            try:
                tickers.append(vendor_ticker(d.symbol))
            except ValueError as ex:
                left_out.append(_left_out(d, f'not scored: {ex}'))
    return tickers, left_out


def universe_tickers_at(definitions, location: str) -> tuple:
    """``(tickers, left_out)`` for the IB path, which looks each ticker up on
    ``location``'s exchange. A location that is not in the map has no rule to
    judge by and takes every member, as before."""
    mapping = _LOCATION_EXCHANGE.get((location or '').upper())
    if mapping is None:
        return [d.symbol for d in definitions], []
    _, currency, primaries = mapping
    tickers: List[str] = []
    left_out: List[Dict[str, str]] = []
    for d in definitions:
        venues = {getattr(d, 'primaryExchange', ''), getattr(d, 'exchange', '')}
        if (str(getattr(d, 'secType', '') or 'STK').upper() == 'STK'
                and getattr(d, 'currency', '') == currency and venues & primaries):
            tickers.append(d.symbol)
        else:
            left_out.append(_left_out(d, f'not scored: {_listing(d)}, not at {location}'))
    return tickers, left_out


def refuse_if_none_left(universe: str, tickers: List[str], left_out: List[Dict[str, str]]) -> None:
    if not tickers and left_out:
        raise IdeaScannerError(
            f'no member of universe {universe!r} can be scanned this way: '
            + '; '.join(f'{row["ticker"]} {row["reason"]}' for row in left_out[:10])
            + (f'; and {len(left_out) - 10} more' if len(left_out) > 10 else ''))


def _refusal(ex: Any) -> str:
    """Why a vendor request failed, in the vendor's words: the message of its
    JSON error, and never the key (a connection error quotes the request URL)."""
    text = str(ex)
    try:
        text = str(json.loads(text)['message'])
    except (ValueError, KeyError, TypeError):
        pass
    return re.sub(r'(?i)(api_?key=)[^&\s]+', r'\1***', text)[:300]


def _names_not_answered(asked: Optional[List[str]], candidates: List[Dict[str, Any]],
                        incomplete: List[Dict[str, str]], who: str) -> None:
    """Add to ``incomplete`` every name that was asked for and that no
    candidate came back for; when that is all of them, raise: a scan that
    looked at nothing must not read as one that found nothing."""
    if not asked:
        return
    answered = {c['ticker'].upper() for c in candidates}
    said = {row['ticker'] for row in incomplete}
    incomplete += [
        {'ticker': name, 'reason': f'not scored: {who} gave no usable quote for it '
                                   f'(no price, or a warrant, unit, right or preferred share)'}
        for name in dict.fromkeys(asked) if name.upper() not in answered and name not in said]
    if not candidates:
        names = [row['ticker'] for row in incomplete]
        by_reason: Dict[str, List[str]] = {}
        for row in incomplete:
            by_reason.setdefault(row['reason'], []).append(row['ticker'])
        why = [reason if len(by_reason) == 1 else f'{", ".join(of[:10])}{", ..." if len(of) > 10 else ""}: {reason}' for reason, of in by_reason.items()]
        raise IdeaScannerError(
            f'none of the {len(names)} name(s) asked for could be looked at '
            f'({", ".join(names[:10])}{", ..." if len(names) > 10 else ""}): {"; ".join(why[:5])}')


def _best_by_score(candidates: List[Dict[str, Any]], score_fn: Callable[[Dict], tuple],
                   limit: int, what: str) -> tuple:
    """``(kept, incomplete)``: the ``limit`` best candidates by the preset's own
    score on what is known so far, and the rest by name. ``what`` is what is
    only fetched for the best."""
    if len(candidates) <= limit:
        return candidates, []
    ranked = sorted(candidates, key=lambda c: score_fn(c)[0], reverse=True)
    reason = (f'not among the best {limit} of {len(candidates)} on the quote alone; '
              f'{what} was fetched for those {limit} only')
    return ranked[:limit], [{'ticker': c['ticker'], 'reason': reason} for c in ranked[limit:]]


def _filter_etps(candidates: List[Dict[str, Any]], etp_mode: str,
                 metadata_fn: Callable[[List[str]], tuple],
                 source: str) -> tuple:
    """Run the ETP filter over ``candidates`` with metadata from
    ``metadata_fn(tickers) -> (meta_by_ticker, error_or_None)``. Mode
    'none' skips the metadata fetch entirely."""
    from trader.tools.instrument_filters import apply_etp_filter
    if etp_mode == 'none' or not candidates:
        return apply_etp_filter(candidates, {}, etp_mode, source=source)
    meta, err = metadata_fn([c['ticker'] for c in candidates])
    return apply_etp_filter(candidates, meta, etp_mode, source=source, metadata_error=err)


# TwelveData US ETF list: one call returning ~11.5k rows. It is cached per
# process (long-lived SDK users, repeated scans in one session) and, when a
# caller asks for it (the CLI does), on disk: every `mmr ideas` run is a new
# process, the request took 2 to 25 s on 2026-12-09 (it WAS the whole of a
# 24 s `ideas` run seen in a load test), and the list changes about weekly.
_TD_ETP_TTL_S = 6 * 3600.0
_TD_ETP_DISK_TTL_S = 24 * 3600.0
# A copy older than this is not used even when the vendor cannot be asked: the
# filter then reports the list unavailable, as before.
_TD_ETP_DISK_STALE_S = 30 * 86400.0
# How long after the last tick of a session TwelveData's day volume may still be
# one venue's, or a first total that is too high.
_VOLUME_COMPLETE_AFTER_S = 5400.0
_td_etp_cache: Dict[str, Any] = {'at': 0.0, 'index': None}
_td_etp_disk_path: Optional[str] = None


def use_etp_disk_cache(path: Optional[str]) -> None:
    """Keep the TwelveData ETF list in ``path`` between processes (None
    switches it off, which is the default: a library user or a test gets the
    list its own client returns)."""
    global _td_etp_disk_path
    _td_etp_disk_path = str(path) if path else None


class etp_disk_cache:
    """``with etp_disk_cache(path): scan()`` - the stored list is used for the
    scans inside and nowhere else in the process."""

    def __init__(self, path: Optional[str]):
        self._path = path
        self._before: Optional[str] = None

    def __enter__(self) -> 'etp_disk_cache':
        self._before = _td_etp_disk_path
        use_etp_disk_cache(self._path)
        return self

    def __exit__(self, *exc) -> None:
        use_etp_disk_cache(self._before)


def default_etp_cache_path() -> str:
    import os
    root = os.environ.get('MMR_CACHE_DIR') or os.path.join(os.path.expanduser('~'), '.cache', 'mmr')
    return os.path.join(root, 'twelvedata_us_etps.json')


def _read_etp_disk_cache(max_age_s: float) -> Optional[Dict[str, str]]:
    """The list stored on disk, if there is one no older than ``max_age_s``
    and it reads as ``{symbol: name}``. Anything else is no cache."""
    import json
    import time as _time
    if not _td_etp_disk_path:
        return None
    try:
        with open(_td_etp_disk_path, 'r', encoding='utf-8') as handle:
            stored = json.load(handle)
        fetched_at = float(stored['fetched_at'])
        index = stored['index']
    except Exception:
        return None
    age = _time.time() - fetched_at
    if not (0 <= age <= max_age_s) or not isinstance(index, dict) or not index:
        return None
    if not all(isinstance(key, str) and isinstance(value, str) for key, value in index.items()):
        return None
    return index


def _write_etp_disk_cache(index: Dict[str, str]) -> None:
    import json
    import os
    import time as _time
    if not _td_etp_disk_path:
        return
    try:
        os.makedirs(os.path.dirname(_td_etp_disk_path), exist_ok=True)
        partial = f'{_td_etp_disk_path}.{os.getpid()}.tmp'
        with open(partial, 'w', encoding='utf-8') as handle:
            json.dump({'fetched_at': _time.time(), 'index': index}, handle)
        os.replace(partial, _td_etp_disk_path)
    except Exception as ex:
        # The scan has its answer; only the next process pays for this.
        logger.warning('could not store the ETF list in %s: %s', _td_etp_disk_path, ex)


def _td_us_etp_index(td_client) -> Dict[str, str]:
    """``{symbol: name}`` of every US-listed ETP TwelveData knows
    (GET /etfs?country=United States — includes ETNs and ETVs). Raises on
    API failure when there is no stored copy to fall back on; the caller
    reports it."""
    import time as _time
    now = _time.monotonic()
    cached = _td_etp_cache.get('index')
    if cached is not None and now - float(_td_etp_cache.get('at') or 0.0) < _TD_ETP_TTL_S:
        return cached
    stored = _read_etp_disk_cache(_TD_ETP_DISK_TTL_S)
    if stored is not None:
        _td_etp_cache.update({'at': now, 'index': stored})
        return stored
    try:
        payload = td_client.get_etf_list(country='United States').as_json()
        rows = payload if isinstance(payload, (list, tuple)) else (payload or {}).get('data', [])
        index: Dict[str, str] = {}
        for row in rows or []:
            sym = (row or {}).get('symbol')
            if sym:
                # Several venue rows per symbol (CBOE, IEX); keep every distinct
                # name so a mislabelled duplicate cannot hide a leveraged one.
                name = str(row.get('name') or '')
                prev = index.get(sym)
                index[sym] = name if not prev or name in prev else f'{prev} | {name}'
        if not index:
            raise IdeaScannerError('TwelveData /etfs returned no US ETPs')
    except Exception as ex:
        # An older stored list is better than none: without it only the
        # curated tickers are recognised as leveraged or inverse.
        older = _read_etp_disk_cache(_TD_ETP_DISK_STALE_S)
        if older is None:
            raise
        logger.warning('TwelveData ETF list could not be fetched (%s: %s); using the stored copy',
                       type(ex).__name__, ex)
        return older
    _td_etp_cache.update({'at': now, 'index': index})
    _write_etp_disk_cache(index)
    return index


# ------------------------------------------------------------------
# Dataclasses
# ------------------------------------------------------------------

@dataclass
class ScanFilter:
    min_price: float = 1.0
    max_price: float = 10000.0
    min_volume: int = 100_000
    min_change_pct: Optional[float] = None
    max_change_pct: Optional[float] = None
    min_relative_volume: float = 0.0
    max_spread_pct: float = 5.0  # filter out illiquid instruments


@dataclass
class ScanPreset:
    name: str
    description: str
    filters: ScanFilter
    indicators: List[str]
    score_fn: str  # function name in _SCORE_FUNCTIONS
    use_market_scan: bool = False  # True = scan full market via snapshot_all


# ------------------------------------------------------------------
# Preset definitions
# ------------------------------------------------------------------

PRESETS: Dict[str, ScanPreset] = {
    'momentum': ScanPreset(
        name='momentum',
        description='High momentum stocks with strong volume and price action',
        filters=ScanFilter(min_price=5.0, min_volume=500_000, min_change_pct=2.0),
        indicators=['rsi', 'ema_9'],
        score_fn='_score_momentum',
    ),
    'gap-up': ScanPreset(
        name='gap-up',
        description='Stocks gapping up significantly at open',
        filters=ScanFilter(min_price=5.0, min_volume=300_000, min_change_pct=3.0),
        indicators=['rsi'],
        score_fn='_score_gap_up',
    ),
    'gap-down': ScanPreset(
        name='gap-down',
        description='Stocks gapping down — potential reversal or short candidates',
        filters=ScanFilter(min_price=5.0, min_volume=300_000, max_change_pct=-3.0),
        indicators=['rsi', 'sma_20'],
        score_fn='_score_gap_down',
        use_market_scan=True,
    ),
    'mean-reversion': ScanPreset(
        name='mean-reversion',
        description='Oversold stocks near support — bounce candidates',
        filters=ScanFilter(min_price=5.0, min_volume=200_000, max_change_pct=0.0),
        indicators=['rsi', 'sma_20', 'sma_50'],
        score_fn='_score_mean_reversion',
        use_market_scan=True,
    ),
    'breakout': ScanPreset(
        name='breakout',
        description='Stocks breaking above key moving averages with volume',
        filters=ScanFilter(min_price=5.0, min_volume=500_000, min_change_pct=1.0),
        indicators=['ema_9', 'sma_20'],
        score_fn='_score_breakout',
    ),
    'volatile': ScanPreset(
        name='volatile',
        description='High intraday range and volume — scalping candidates',
        filters=ScanFilter(min_price=2.0, min_volume=300_000),
        indicators=['rsi'],
        score_fn='_score_volatile',
        use_market_scan=True,
    ),
}

# Preset → IB scanner scan-code mapping
PRESET_SCAN_CODES: Dict[str, str] = {
    'momentum': 'TOP_PERC_GAIN',
    'gap-up': 'HIGH_OPEN_GAP',
    'gap-down': 'LOW_OPEN_GAP',
    'mean-reversion': 'TOP_PERC_LOSE',
    'breakout': 'TOP_PERC_GAIN',
    'volatile': 'HIGH_VS_13W_HL',
}


# Location code → (resolution_exchange, expected_currency, {valid primaryExchanges}).
# resolution_exchange is what to put on the resolution Contract: SMART for US
# (smart-routed; primary tells NYSE/NASDAQ apart) and the specific foreign
# exchange otherwise, so IB returns the LOCAL listing rather than a US ADR.
# expected_currency + valid primaries are used to VALIDATE the resolved contract
# and reject a wrong-exchange/ADR match (the precision principle). Blindly using
# the last dotted token got this wrong: STK.US.MAJOR → 'MAJOR' (not an exchange),
# STK.JP.TSE → 'TSE' (Tokyo is 'TSEJ' at IB, not Toronto's 'TSE').
_US_PRIMARIES = {'NYSE', 'NASDAQ', 'ARCA', 'AMEX', 'BATS', 'ISLAND', 'PINK', 'NYSENAT', 'IEX'}
_LOCATION_EXCHANGE: Dict[str, tuple] = {
    'STK.US': ('SMART', 'USD', _US_PRIMARIES),
    'STK.US.MAJOR': ('SMART', 'USD', _US_PRIMARIES),
    'STK.US.NYSE': ('NYSE', 'USD', {'NYSE'}),
    'STK.US.NASDAQ': ('NASDAQ', 'USD', {'NASDAQ', 'ISLAND'}),
    'STK.AU.ASX': ('ASX', 'AUD', {'ASX'}),
    'STK.CA': ('SMART', 'CAD', {'TSE', 'VENTURE'}),  # Canada, smart-routed
    'STK.CA.TSE': ('TSE', 'CAD', {'TSE'}),          # Toronto
    'STK.JP.TSE': ('TSEJ', 'JPY', {'TSEJ'}),         # Tokyo — IB code is TSEJ, not TSE
    'STK.HK.SEHK': ('SEHK', 'HKD', {'SEHK'}),
    'STK.EU.LSE': ('LSE', 'GBP', {'LSE', 'LSEETF'}),
    'STK.EU.IBIS': ('IBIS', 'EUR', {'IBIS', 'IBIS2'}),
}

# What the scanner of IB calls these markets, and what kind of instrument it wants beside them. Read from its own
# document (reqScannerParameters) and tried, 2026-12-23: STK.AU.ASX is none of its codes (error 162, and it was
# believed here that Australia cannot be scanned), STK.HK.ASX with STOCK.HK answers; with the STK of the US it
# refuses every market outside.
_AT_THE_SCANNER = {'STK.AU.ASX': 'STK.HK.ASX', 'STK.JP.TSE': 'STK.HK.TSE_JPN', 'STK.CA': 'STK.NA.CANADA', 'STK.CA.TSE': 'STK.NA.TSE'}
_LOCATION_EXCHANGE.update({theirs: _LOCATION_EXCHANGE[ours] for ours, theirs in _AT_THE_SCANNER.items()})
_SCANNED_AS = {'STK.HK': 'STOCK.HK', 'STK.EU': 'STOCK.EU', 'STK.NA': 'STOCK.NA', 'STK.ME': 'STOCK.ME', 'ETF.EQ': 'ETF.EQ.US', 'ETF.FI': 'ETF.FI.US'}


def scanned_as(location: str, instrument: str = 'STK') -> Tuple[str, str]:
    """``(location, instrument)`` in the words of IB's scanner. An instrument other than the default is the caller's own."""
    code = (location or '').strip().upper()
    code = _AT_THE_SCANNER.get(code, code)
    return code, (_SCANNED_AS.get('.'.join(code.split('.')[:2]), instrument) if instrument in ('', 'STK') else instrument)


def locations_in_words(location: str) -> str:
    """The codes of the whole markets, for who typed one that is none of them (``STK.JP.TSEJ``); '' for one that is."""
    if (location or '').strip().upper() in _LOCATION_EXCHANGE:
        return ''
    return f'Whole markets: {", ".join(code for code in _LOCATION_EXCHANGE if code not in _AT_THE_SCANNER.values())}'


def location_refused(trading_filter: Any, location: str) -> str:
    """Why the trading filter does not let this market be scanned, '' if it does. A market is denied under each of its
    two names, and allowed under each."""
    code = (location or '').strip().upper()
    names = [code, *(theirs if ours == code else ours for ours, theirs in _AT_THE_SCANNER.items() if code in (ours, theirs))]
    refused = {name: why for name in names for allowed, why in [trading_filter.is_allowed('', location=name)] if not allowed}
    denied = [why for name, why in refused.items() if name in {each.upper() for each in trading_filter.deny_locations}]
    return denied[0] if denied else next(iter(refused.values())) if len(refused) == len(names) else ''


def list_presets() -> pd.DataFrame:
    """Return a DataFrame describing all available presets."""
    rows = []
    for p in PRESETS.values():
        f = p.filters
        filter_parts = []
        if f.min_price > 1.0:
            filter_parts.append(f'price>={f.min_price}')
        if f.min_volume > 0:
            filter_parts.append(f'vol>={f.min_volume:,}')
        if f.min_change_pct is not None:
            filter_parts.append(f'chg>={f.min_change_pct}%')
        if f.max_change_pct is not None:
            filter_parts.append(f'chg<={f.max_change_pct}%')
        rows.append({
            'preset': p.name,
            'description': p.description,
            'filters': ', '.join(filter_parts),
            'indicators': ', '.join(p.indicators),
        })
    return pd.DataFrame(rows)


# ------------------------------------------------------------------
# Module-level scoring functions (shared by IdeaScanner & IBIdeaScanner)
# ------------------------------------------------------------------
#
# Direction. Every preset but `volatile` has one, and it is the sign of the
# preset's own change filter: momentum / gap-up / breakout want an UP day
# (min_change_pct > 0), gap-down a DOWN day (max_change_pct < 0),
# mean-reversion a day that is not up (max_change_pct = 0). These functions
# used to take abs() of the change and of the gap, which is only harmless
# while that filter runs first. It does not always: IBIdeaScanner drops the
# change filter when the symbols are given explicitly (--tickers / --universe),
# and any path drops it when the caller overrides it. There a -8% day on heavy
# volume earned what a +8% day earns and came back as a momentum BUY.
#
# So direction is part of the score, not of whichever filter happened to run:
# a move against the preset earns nothing, and the preset's actionable signal
# (BUY, or SELL for gap-down) requires the day to have gone the preset's way.
# For a row the preset's change filter would have kept, the change points and
# the signal are what they were. One thing does differ for such a row: a GAP
# against the preset (a gap down on a day that ended up, under gap-up; a gap
# up on a day that ended down, under gap-down) no longer earns gap points.

def _up(pct) -> float:
    """How far a signed percentage went up; 0 for a fall, zero or unknown."""
    return max(pct or 0.0, 0.0)


def _down(pct) -> float:
    """How far a signed percentage went down, as a positive number."""
    return max(-(pct or 0.0), 0.0)


def _score_momentum(c: Dict) -> tuple:
    """Score based on change%, relative volume, RSI headroom, and EMA position."""
    score = 0.0
    change = c.get('change_pct', 0)
    # Change contribution (0-30 points)
    score += min(_up(change), 15) * 2
    # Relative volume (0-25 points)
    score += min((c.get('rel_vol') or 0), 5) * 5
    # RSI headroom: higher RSI = less room but shows momentum
    rsi = c.get('rsi')
    if rsi is not None:
        if 50 < rsi < 80:
            score += (rsi - 50) * 0.5  # 0-15 points
        elif rsi >= 80:
            score += 10  # extended, still momentum
    # Price above EMA9
    ema_9 = c.get('ema_9')
    if ema_9 is not None and ema_9 > 0 and c['price'] > ema_9:
        score += 10

    signal = 'BUY' if score >= 40 and _up(change) > 0 else 'WATCH'
    return (min(score, 100), signal)


def _score_gap_up(c: Dict) -> tuple:
    """Score based on gap size and relative volume."""
    score = 0.0
    change = c.get('change_pct', 0)
    # Gap contribution (0-40 points) — a gap UP; a gap down is not one.
    score += min(_up(c.get('gap_pct')), 20) * 2
    # Relative volume (0-30 points)
    score += min((c.get('rel_vol') or 0), 6) * 5
    # Change contribution (0-20 points)
    score += min(_up(change), 10) * 2
    # RSI — not too overbought
    rsi = c.get('rsi')
    if rsi is not None and rsi < 70:
        score += 10

    signal = 'BUY' if score >= 40 and _up(change) > 0 else 'WATCH'
    return (min(score, 100), signal)


def _score_gap_down(c: Dict) -> tuple:
    """Score based on gap size, RSI oversold level, and SMA distance."""
    score = 0.0
    # Gap size (0-40 points) — a gap DOWN; a gap up is not one.
    score += min(_down(c.get('gap_pct')), 20) * 2
    # RSI oversold bonus (0-30 points)
    rsi = c.get('rsi')
    if rsi is not None and rsi < 40:
        score += (40 - rsi) * 0.75
    # Price below SMA20
    sma_20 = c.get('sma_20')
    if sma_20 is not None and sma_20 > 0 and c['price'] < sma_20:
        distance_pct = ((sma_20 - c['price']) / sma_20) * 100
        score += min(distance_pct, 10) * 2
    # Relative volume
    score += min((c.get('rel_vol') or 0), 4) * 2.5

    signal = 'SELL' if score >= 40 and _down(c.get('change_pct', 0)) > 0 else 'WATCH'
    return (min(score, 100), signal)


def _score_mean_reversion(c: Dict) -> tuple:
    """Score based on RSI oversold level and distance below moving averages."""
    score = 0.0
    # RSI oversold (0-30 points)
    rsi = c.get('rsi')
    if rsi is not None:
        if rsi < 30:
            score += (30 - rsi) * 1.0
        elif rsi < 40:
            score += (40 - rsi) * 0.5

    # Distance below SMA20 (0-25 points)
    sma_20 = c.get('sma_20')
    if sma_20 is not None and sma_20 > 0 and c['price'] < sma_20:
        distance_pct = ((sma_20 - c['price']) / sma_20) * 100
        score += min(distance_pct, 10) * 2.5

    # Distance below SMA50 (0-25 points)
    sma_50 = c.get('sma_50')
    if sma_50 is not None and sma_50 > 0 and c['price'] < sma_50:
        distance_pct = ((sma_50 - c['price']) / sma_50) * 100
        score += min(distance_pct, 10) * 2.5

    # Relative volume (0-20 points)
    score += min((c.get('rel_vol') or 0), 4) * 5

    # A bounce candidate has not bounced yet: the preset's own filter is
    # max_change_pct = 0.0, so BUY means the day is not up.
    signal = 'BUY' if score >= 35 and _up(c.get('change_pct', 0)) == 0 else 'WATCH'
    return (min(score, 100), signal)


def _score_breakout(c: Dict) -> tuple:
    """Score based on price vs VWAP, EMA/SMA alignment, and volume."""
    score = 0.0
    price = c['price']

    # Price above VWAP (0-15 points)
    vwap = (c.get('vwap') or 0)
    if vwap > 0 and price > vwap:
        score += 15

    # Price > EMA9 > SMA20 alignment (0-30 points)
    ema_9 = c.get('ema_9')
    sma_20 = c.get('sma_20')
    if ema_9 is not None and sma_20 is not None:
        if price > ema_9 > sma_20:
            score += 30
        elif price > ema_9:
            score += 15
        elif price > sma_20:
            score += 10

    # Relative volume (0-30 points)
    score += min((c.get('rel_vol') or 0), 6) * 5

    # Change contribution (0-15 points)
    change = c.get('change_pct', 0)
    score += min(_up(change), 5) * 3

    signal = 'BUY' if score >= 45 and _up(change) > 0 else 'WATCH'
    return (min(score, 100), signal)


def _score_volatile(c: Dict) -> tuple:
    """Score based on intraday range, relative volume, and absolute change."""
    score = 0.0
    # Range % (0-40 points)
    score += min((c.get('range_pct') or 0), 20) * 2
    # Relative volume (0-25 points)
    score += min((c.get('rel_vol') or 0), 5) * 5
    # Absolute change % (0-25 points). Unsigned on purpose: the size of the
    # move is this preset's subject, and its signal below reads the sign.
    change = c.get('change_pct') or 0
    score += min(abs(change), 10) * 2.5
    # RSI extremes bonus
    rsi = c.get('rsi')
    if rsi is not None and (rsi > 70 or rsi < 30):
        score += 10

    signal = 'BUY' if change < -3 else ('SELL' if change > 3 else 'WATCH')
    return (min(score, 100), signal)


# Lookup dict for scoring functions by name
_SCORE_FUNCTIONS: Dict[str, Callable] = {
    '_score_momentum': _score_momentum,
    '_score_gap_up': _score_gap_up,
    '_score_gap_down': _score_gap_down,
    '_score_mean_reversion': _score_mean_reversion,
    '_score_breakout': _score_breakout,
    '_score_volatile': _score_volatile,
}


# ------------------------------------------------------------------
# Module-level filtering and formatting (shared by both scanners)
# ------------------------------------------------------------------

def traded_before_the_open(snap) -> Optional[tuple]:
    """``(price, volume)`` of the pre-market so far, from a Massive stock
    snapshot; None once the regular session has begun, and for a name that
    has no price at all.

    Until 09:30 New York the snapshot's bar of the day is all zeros. Read as
    a price it made every name of the market "price below 5" (12,443 of them
    on 2026-12-23), so no scan of this source ever found anything before the
    open. What has traded is in the last trade, which is also what the
    vendor's own change is counted from, and in the last minute's bar, whose
    accumulated volume starts at 04:00.
    """
    if getattr(getattr(snap, 'day', None), 'close', None):
        return None
    minute = getattr(snap, 'min', None)
    price = getattr(getattr(snap, 'last_trade', None), 'price', None) or getattr(minute, 'close', None)
    return (price, getattr(minute, 'accumulated_volume', None) or 0) if price else None


def _why_filtered(c: Dict, filters: ScanFilter, trading_filter=None) -> Optional[str]:
    """The first criterion ``c`` fails, in words; None for one that passes."""
    # Trading filter check (denylist, allowlist, etc.)
    if trading_filter:
        allowed, _ = trading_filter.is_allowed(c['ticker'], price=c.get('price', 0))
        if not allowed:
            return 'not allowed by the trading filter'
    if c['price'] < filters.min_price:
        return f'price below {filters.min_price:g}'
    if c['price'] > filters.max_price:
        return f'price above {filters.max_price:g}'
    # A zero-volume instrument is the MOST illiquid — it must be filtered by
    # a min_volume liquidity gate, not exempted. The old `volume > 0` guard
    # let zero/unknown-volume names slip straight through the filter.
    # Where the day's volume is not all there yet (``volume_partial``) the
    # average day answers for it.
    volume = c['volume']
    if c.get('volume_partial'):
        volume = max(volume, c.get('avg_volume') or 0)
    if filters.min_volume > 0 and volume < filters.min_volume:
        return f'volume below {filters.min_volume:,}'
    # An unknown (None) change cannot be shown to be inside a bound.
    change = c['change_pct']
    if change is None and (filters.min_change_pct is not None or filters.max_change_pct is not None):
        return 'change not known'
    if filters.min_change_pct is not None and (change is None or change < filters.min_change_pct):
        return f'change below {filters.min_change_pct:g}%'
    if filters.max_change_pct is not None and (change is None or change > filters.max_change_pct):
        return f'change above {filters.max_change_pct:g}%'
    # Unknown (None) rel_vol fails a positive minimum, as 0.0 did before;
    # unknown spread can't be shown to exceed the cap, so it passes.
    if (c.get('rel_vol') or 0) < filters.min_relative_volume:
        return f'relative volume below {filters.min_relative_volume:g}'
    if (c.get('spread_pct') or 0) > filters.max_spread_pct > 0:
        return f'spread above {filters.max_spread_pct:g}%'
    return None


def apply_filters(candidates: List[Dict], filters: ScanFilter, trading_filter=None,
                  removed: Optional[Dict[str, int]] = None) -> List[Dict]:
    """Apply ScanFilter criteria to candidate list.

    Parameters
    ----------
    trading_filter : TradingFilter, optional
        If provided, also apply denylist/allowlist/exchange/sec_type checks.
    removed : dict, optional
        Gets the number of names each criterion took out: a scan that finds
        nothing can say what became of what it looked at.
    """
    result = []
    for c in candidates:
        why = _why_filtered(c, filters, trading_filter)
        if why is None:
            result.append(c)
        elif removed is not None:
            removed[why] = removed.get(why, 0) + 1
    return result


def to_dataframe(candidates: List[Dict], fundamentals: bool = False, news: bool = False) -> pd.DataFrame:
    """Convert scored candidates to a DataFrame with consistent column order."""
    if not candidates:
        return pd.DataFrame()

    # Base columns always present
    base_cols = ['ticker', 'name', 'exchange', 'currency', 'price', 'change_pct', 'volume', 'avg_volume', 'gap_pct',
                 'rel_vol', 'range_pct', 'score', 'signal']
    # Indicator columns that may be present
    indicator_cols = ['rsi', 'ema_9', 'sma_20', 'sma_50']
    # Fundamental columns (in display order)
    fundamental_cols = ['pe_ratio', 'pb_ratio', 'ps_ratio', 'debt_equity',
                       'roe', 'roa', 'div_yield', 'ev_ebitda',
                       'mkt_cap', 'eps', 'fcf']
    # News columns
    news_cols = ['sentiment', 'headline', 'catalyst', 'news_date']

    df = pd.DataFrame(candidates)

    # Order columns: base first, then indicators, then fundamentals, then news, then extras
    ordered = [c for c in base_cols if c in df.columns]
    ordered += [c for c in indicator_cols if c in df.columns]
    if fundamentals:
        ordered += [c for c in fundamental_cols if c in df.columns]
    if news:
        ordered += [c for c in news_cols if c in df.columns]
    ordered += [c for c in df.columns if c not in ordered]

    df = df[ordered]

    # Round indicator columns
    for col in indicator_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce').round(2)

    return df.reset_index(drop=True)


def merge_filters(scan_preset: ScanPreset, custom_filters: Optional[Dict[str, Any]] = None) -> ScanFilter:
    """Create a ScanFilter from a preset, optionally overriding with custom values."""
    filters = ScanFilter(
        min_price=scan_preset.filters.min_price,
        max_price=scan_preset.filters.max_price,
        min_volume=scan_preset.filters.min_volume,
        min_change_pct=scan_preset.filters.min_change_pct,
        max_change_pct=scan_preset.filters.max_change_pct,
        min_relative_volume=scan_preset.filters.min_relative_volume,
    )
    if custom_filters:
        for k, v in custom_filters.items():
            if hasattr(filters, k) and v is not None:
                setattr(filters, k, v)
    return filters


# ------------------------------------------------------------------
# Local indicator computation (pure pandas, no API)
# ------------------------------------------------------------------

def since_the_last_jump(closes: List[float]) -> Tuple[List[float], Optional[str]]:
    """The closes that belong together, and what lies before them. A price that more than halves (to under 0.4 of it) or grows
    beyond 2.5 times from one session to the next is mostly another thing at the same name: a payout, a merger, a split that
    the vendor has not put into the closes before it. SLTE paid out 108 dollars a share on 2026-12-15 and went from 116.10 to
    10.40; an RSI of 7 and an average of 57 made it the first of the names to buy two weeks later."""
    for at in range(len(closes) - 1, 0, -1):
        if closes[at - 1] > 0 and not 0.4 <= closes[at] / closes[at - 1] <= 2.5:
            return closes[at:], (f'its close went from {closes[at - 1]:.6g} to {closes[at]:.6g} in one session, {len(closes) - at} '
                                 f'session(s) ago (a payout, a merger, a split or a crash), and what is before that says nothing of it now')
    return closes, None


def compute_rsi(closes: List[float], period: int = 14) -> Optional[float]:
    """Wilder's RSI of the last close, from closing prices in time order.

    The standard definition (Wilder, 1978), which is what a vendor's RSI
    endpoint returns and therefore what the preset thresholds (``rsi < 30``,
    ``50 < rsi < 80``) are written against: the first average gain and
    average loss are the plain means of the first ``period`` changes, and
    each later change is smoothed in,

        avg = (previous_avg * (period - 1) + this_change) / period

    Until 2026-11-15 this was Cutler's variant — the plain mean of the LAST
    ``period`` gains and losses — so the IB path and the TwelveData scanner
    (which compute RSI here) read the same thresholds differently from the
    Massive path (which asks the vendor). The two agree only when there are
    exactly ``period + 1`` closes.

    Wilder's average never fully forgets the start of the series. Over the
    42 to 60 daily closes the scanners fetch, the seed average still carries
    (13/14)**27 = 13.5% down to (13/14)**45 = 3.6% of the weight, so this can
    differ somewhat from a vendor's figure computed over a longer history.
    Fetching more bars narrows that; the definition is the same.

    Closes that are None or not finite are skipped, as the callers already
    skip them. ``None`` when there are fewer than ``period + 1`` usable
    closes, or when the price never moved (0/0 is unknown, not 50 or 100).
    """
    values = [float(c) for c in closes if c is not None]
    values = [v for v in values if math.isfinite(v)]
    if period < 1 or len(values) < period + 1:
        return None
    changes = [later - earlier for earlier, later in zip(values, values[1:])]
    avg_gain = sum(max(change, 0.0) for change in changes[:period]) / period
    avg_loss = sum(max(-change, 0.0) for change in changes[:period]) / period
    for change in changes[period:]:
        avg_gain = (avg_gain * (period - 1) + max(change, 0.0)) / period
        avg_loss = (avg_loss * (period - 1) + max(-change, 0.0)) / period
    if avg_loss == 0.0:
        return None if avg_gain == 0.0 else 100.0
    return round(100.0 - 100.0 / (1.0 + avg_gain / avg_loss), 2)


def compute_ema(closes: List[float], window: int) -> Optional[float]:
    """Compute EMA from a list of closing prices."""
    if len(closes) < window:
        return None
    val = pd.Series(closes).ewm(span=window, adjust=False).mean().iloc[-1]
    if pd.isna(val):
        return None
    return round(float(val), 2)


def compute_sma(closes: List[float], window: int) -> Optional[float]:
    """Compute SMA from a list of closing prices."""
    if len(closes) < window:
        return None
    val = pd.Series(closes).rolling(window).mean().iloc[-1]
    if pd.isna(val):
        return None
    return round(float(val), 2)


def indicators_of(closes: List[float], needed: List[str]) -> Tuple[Dict[str, Optional[float]], Optional[str]]:
    """The indicators of a preset from daily closes in time order, and why some are missing where a jump is the reason."""
    of_it, jump = since_the_last_jump(closes)
    compute: Dict[str, Callable[[], Optional[float]]] = {
        'rsi': lambda: compute_rsi(of_it), 'ema_9': lambda: compute_ema(of_it, 9),
        'sma_20': lambda: compute_sma(of_it, 20), 'sma_50': lambda: compute_sma(of_it, 50)}
    values = {name: compute[name]() for name in needed if name in compute}
    without = [name for name, value in values.items() if value is None]
    return values, f'scored without {", ".join(without)}: {jump}' if jump and without else None


# ------------------------------------------------------------------
# IdeaScanner (Massive.com-backed, US markets)
# ------------------------------------------------------------------

class IdeaScanner:
    """Discover → Enrich → Filter → Score → Rank pipeline for trading ideas."""

    def __init__(self, massive_client):
        self._client = massive_client
        self.incomplete: List[Dict[str, str]] = []

    def scan(
        self,
        preset: str = 'momentum',
        source: str = 'movers',
        tickers: Optional[List[str]] = None,
        universe_symbols: Optional[List[str]] = None,
        top_n: int = 15,
        custom_filters: Optional[Dict[str, Any]] = None,
        fundamentals: bool = False,
        news: bool = False,
        names: bool = False,
        etp_mode: str = 'leveraged',
    ) -> pd.DataFrame:
        """Run the full scan pipeline.

        Parameters
        ----------
        preset : str
            Preset name (momentum, gap-up, gap-down, mean-reversion, breakout, volatile).
        source : str
            'movers' (default), 'tickers', or 'universe'.
        tickers : list of str, optional
            Explicit ticker list (when source='tickers').
        universe_symbols : list of str, optional
            Symbol list from a universe (when source='universe').
        top_n : int
            Max results to return.
        custom_filters : dict, optional
            Override preset filter values (e.g. {'min_price': 10}).
        fundamentals : bool
            If True, enrich results with financial ratios (PE, D/E, ROE, etc.).
        news : bool
            If True, enrich results with latest news headline and sentiment.
        etp_mode : str
            'leveraged' (default) drops leveraged/inverse ETPs, 'all' drops
            every ETP, 'none' keeps them. ETP-ness from Massive ticker
            details ``type`` (ETF/ETN/ETV/ETS); see
            :mod:`trader.tools.instrument_filters`.

        Returns
        -------
        pd.DataFrame
            Ranked ideas with columns: ticker, price, change_pct, volume,
            gap_pct, rel_vol, range_pct, score, signal, plus indicator columns.
            ``df.attrs['etp_filter']`` says which ETPs were excluded and why.
        """
        scan_preset = PRESETS.get(preset)
        if not scan_preset:
            raise ValueError(f'Unknown preset: {preset}. Available: {", ".join(PRESETS.keys())}')

        # Merge custom filters with preset defaults
        filters = merge_filters(scan_preset, custom_filters)
        # What this scan could not look at in full: {'ticker', 'reason'} each.
        self.incomplete = []
        self.looked_at, self.removed = 0, {}

        # 1. Discover candidates
        # For market-scan presets using movers source, upgrade to full market scan
        effective_source = source
        if source == 'movers' and scan_preset.use_market_scan:
            effective_source = 'market'
        snapshots = self._discover(effective_source, tickers, universe_symbols)
        if effective_source == 'movers' and snapshots and not any(
                getattr(getattr(snap, 'day', None), 'close', None) for snap in snapshots):
            # Before the open the vendor's movers are warrants and shells (1
            # of 34 names passed the price floor on 2026-12-23): the whole
            # market is one request as well.
            snapshots = self._discover('market', None, None)

        # 2. Build candidate dicts from snapshots
        candidates = self._build_candidates(snapshots)
        _names_not_answered({'tickers': tickers, 'universe': universe_symbols}.get(source),
                            candidates, self.incomplete, 'massive')
        self.looked_at = len(candidates)
        if not candidates:
            return pd.DataFrame()

        # 3. Filter
        candidates = self._apply_filters(candidates, filters)
        if not candidates:
            return pd.DataFrame()

        # 4. Pre-score without indicators to rank candidates locally.
        #    This lets us cap indicator API calls for market-wide scans.
        score_fn = _SCORE_FUNCTIONS[scan_preset.score_fn]

        # Cap indicator fetching: take the best candidates by pre-score,
        # up to 3x top_n (or all if pool is small), to limit API calls.
        candidates, cut = _best_by_score(
            candidates, score_fn, max(top_n * 3, 30), 'indicators')
        if source in ('tickers', 'universe'):       # names somebody asked for
            self.incomplete += cut

        # 4b. ETP filter on the capped pool (one ticker-details call per
        # survivor, so after the cap rather than over a 10k-name market scan).
        candidates, etp_summary = _filter_etps(
            candidates, etp_mode, self._etp_metadata, 'massive ticker details')
        if not candidates:
            return _with_etp_summary(pd.DataFrame(), etp_summary)

        # 5. Fetch indicators for survivors
        ticker_list = [c['ticker'] for c in candidates]
        indicators = self._fetch_indicators(ticker_list, scan_preset.indicators)

        # Merge indicators into candidates
        for c in candidates:
            t = c['ticker']
            if t in indicators:
                c.update(indicators[t])

        # 6. Re-score with indicator data
        for c in candidates:
            score, signal = score_fn(c)
            c['score'] = round(score, 1)
            c['signal'] = signal

        # 7. Sort + top_n
        candidates.sort(key=lambda c: c['score'], reverse=True)
        candidates = candidates[:top_n]

        # 8. Optionally fetch company names
        if names and candidates:
            name_data = self._fetch_names([c['ticker'] for c in candidates])
            for c in candidates:
                c['name'] = name_data.get(c['ticker'], '')

        # 9. Optionally enrich with financial ratios
        if fundamentals and candidates:
            fund_data = self._fetch_fundamentals([c['ticker'] for c in candidates])
            for c in candidates:
                if c['ticker'] in fund_data:
                    c.update(fund_data[c['ticker']])

        # 10. Optionally enrich with news
        if news and candidates:
            news_data = self._fetch_news([c['ticker'] for c in candidates])
            for c in candidates:
                if c['ticker'] in news_data:
                    c.update(news_data[c['ticker']])

        return _with_etp_summary(
            self._to_dataframe(candidates, fundamentals=fundamentals, news=news), etp_summary)

    def _etp_metadata(self, tickers: List[str]) -> tuple:
        """``({ticker: meta}, error)`` from Massive ticker details (``type``
        + ``name``), fetched in parallel. A ticker whose lookup fails is
        omitted (unknown); if EVERY lookup fails the error is returned."""
        from trader.tools.instrument_filters import MASSIVE_ETP_TYPES
        meta: Dict[str, Dict[str, Any]] = {}
        errors: List[str] = []

        def fetch_one(ticker: str) -> tuple:
            try:
                d = self._client.get_ticker_details(ticker)
                return ticker, getattr(d, 'type', None), getattr(d, 'name', None), None
            except Exception as ex:
                return ticker, None, None, f'{type(ex).__name__}: {ex}'

        with ThreadPoolExecutor(max_workers=8) as pool:
            for ticker, typ, name, err in pool.map(fetch_one, tickers):
                if err is not None or not typ:
                    errors.append(f'{ticker}: {err or "no type"}')
                    continue
                meta[ticker] = {'is_etp': str(typ).upper() in MASSIVE_ETP_TYPES,
                                'type': str(typ), 'name': name, 'source': 'massive'}
        if tickers and not meta:
            return {}, f'Massive ticker details unavailable ({errors[0]})'
        if errors:
            logger.warning('massive ticker details missing for %d ticker(s): %s',
                           len(errors), '; '.join(errors[:5]))
        return meta, None

    # ------------------------------------------------------------------
    # Discovery
    # ------------------------------------------------------------------

    def _discover(
        self,
        source: str,
        tickers: Optional[List[str]],
        universe_symbols: Optional[List[str]],
    ) -> list:
        """Fetch raw snapshots from Massive.com."""
        if source == 'tickers' and tickers:
            return list(self._client.get_snapshot_all(
                market_type='stocks', tickers=tickers,
            ))
        elif source == 'universe' and universe_symbols:
            return list(self._client.get_snapshot_all(
                market_type='stocks', tickers=universe_symbols,
            ))
        elif source == 'market':
            # Full market scan — returns 10K+ snapshots. Filtering happens
            # in _build_candidates and _apply_filters before any indicator
            # API calls, so this is efficient (1 API call, local filtering).
            return list(self._client.get_snapshot_all(
                market_type='stocks',
            ))
        else:
            # Movers: fetch both gainers and losers for a broader pool
            gainers = list(self._client.get_snapshot_direction(
                market_type='stocks', direction='gainers',
            ))
            losers = list(self._client.get_snapshot_direction(
                market_type='stocks', direction='losers',
            ))
            return gainers + losers

    # ------------------------------------------------------------------
    # Candidate building
    # ------------------------------------------------------------------

    def _build_candidates(self, snapshots: list) -> List[Dict[str, Any]]:
        """Extract structured data from TickerSnapshot objects.

        Before the regular session the gap is the one so far: where the name
        trades now against the last close.
        """
        candidates = []
        seen = set()
        for snap in snapshots:
            ticker = snap.ticker or ''
            if not ticker or ticker in seen:
                continue
            # Skip warrants, units, rights, preferred stocks
            # (e.g. AEVAW, SRTAW, KKRpD, ACHR.U). A bare trailing 'W' only counts
            # as a warrant on a 5-char ticker (base+W) — otherwise legitimate
            # names like SNOW, DOW, LOW, GEO were being silently dropped.
            if ticker.endswith(('.WS', '.WT', '.U', '.R')) or (len(ticker) >= 5 and ticker.endswith(('W', 'WS'))):
                continue
            if 'p' in ticker and ticker != ticker.upper():
                # Preferred stock: contains lowercase 'p' (e.g. KKRpD)
                continue
            seen.add(ticker)

            day = snap.day
            prev_day = snap.prev_day
            if not day:
                continue

            before_open = traded_before_the_open(snap)
            price, volume = (before_open if before_open else
                             (getattr(day, 'close', None) or 0.0, getattr(day, 'volume', None) or 0))
            day_open = price if before_open else (getattr(day, 'open', None) or 0.0)
            day_high = getattr(day, 'high', None) or 0.0
            day_low = getattr(day, 'low', None) or 0.0
            vwap = getattr(day, 'vwap', None) or 0.0

            change_pct = snap.todays_change_percent or 0.0

            # Gap: (open - prev_close) / prev_close
            prev_close = 0.0
            prev_volume = 0
            if prev_day:
                prev_close = getattr(prev_day, 'close', None) or 0.0
                prev_volume = getattr(prev_day, 'volume', None) or 0

            gap_pct = 0.0
            if prev_close > 0:
                gap_pct = ((day_open - prev_close) / prev_close) * 100.0

            # Relative volume
            rel_vol = 0.0
            if prev_volume > 0 and not before_open:
                rel_vol = volume / prev_volume

            # Intraday range %
            range_pct = 0.0
            if day_low > 0:
                range_pct = ((day_high - day_low) / day_low) * 100.0

            # Spread — Massive API uses bid_price/ask_price fields
            spread_pct = 0.0
            if snap.last_quote and price > 0:
                bid = (getattr(snap.last_quote, 'bid_price', None)
                       or getattr(snap.last_quote, 'bid', None) or 0.0)
                ask = (getattr(snap.last_quote, 'ask_price', None)
                       or getattr(snap.last_quote, 'ask', None) or 0.0)
                if bid > 0 and ask > 0:
                    spread_pct = ((ask - bid) / price) * 100.0

            candidates.append({
                'ticker': ticker,
                # Massive's stock snapshot is the US market, in dollars.
                'exchange': 'US',
                'currency': 'USD',
                'price': round(price, 2),
                'change_pct': round(change_pct, 2),
                'volume': int(volume),
                'gap_pct': round(gap_pct, 2),
                # A pre-market against a whole day says nothing; the volume
                # floor is asked of the day before (`_why_filtered`).
                'rel_vol': None if before_open else round(rel_vol, 2),
                'range_pct': None if before_open else round(range_pct, 2),
                'spread_pct': round(spread_pct, 3),
                'vwap': None if before_open else round(vwap, 2),
                **({'before_open': True, 'volume_partial': True, 'avg_volume': int(prev_volume) or None}
                   if before_open else {}),
            })

        return candidates

    # ------------------------------------------------------------------
    # Filtering (delegates to module-level)
    # ------------------------------------------------------------------

    def _apply_filters(self, candidates: List[Dict], filters: ScanFilter) -> List[Dict]:
        from trader.trading.trading_filter import TradingFilter
        tf = TradingFilter.load()
        return apply_filters(candidates, filters, trading_filter=tf if not tf.is_empty() else None,
                             removed=getattr(self, 'removed', None))

    # ------------------------------------------------------------------
    # Indicator fetching (parallel)
    # ------------------------------------------------------------------

    def _fetch_indicators(
        self,
        tickers: List[str],
        needed: List[str],
    ) -> Dict[str, Dict[str, Optional[float]]]:
        """Fetch technical indicators in parallel via ThreadPoolExecutor."""
        if not needed or not tickers:
            return {}

        results: Dict[str, Dict[str, Optional[float]]] = {t: {} for t in tickers}
        failed: Dict[str, str] = {}

        def fetch_one(ticker: str, indicator: str) -> tuple:
            """Returns (ticker, indicator_name, value)."""
            try:
                if indicator == 'rsi':
                    res = self._client.get_rsi(
                        ticker, timespan='day', window=14, limit=1,
                    )
                    vals = list(res.values) if hasattr(res, 'values') else []
                    return (ticker, 'rsi', vals[0].value if vals else None)
                elif indicator == 'ema_9':
                    res = self._client.get_ema(
                        ticker, timespan='day', window=9, limit=1,
                    )
                    vals = list(res.values) if hasattr(res, 'values') else []
                    return (ticker, 'ema_9', vals[0].value if vals else None)
                elif indicator == 'sma_20':
                    res = self._client.get_sma(
                        ticker, timespan='day', window=20, limit=1,
                    )
                    vals = list(res.values) if hasattr(res, 'values') else []
                    return (ticker, 'sma_20', vals[0].value if vals else None)
                elif indicator == 'sma_50':
                    res = self._client.get_sma(
                        ticker, timespan='day', window=50, limit=1,
                    )
                    vals = list(res.values) if hasattr(res, 'values') else []
                    return (ticker, 'sma_50', vals[0].value if vals else None)
                else:
                    return (ticker, indicator, None)
            except Exception as e:
                logger.debug('indicator fetch failed: %s %s: %s', ticker, indicator, e)
                failed[ticker] = _refusal(e)
                return (ticker, indicator, None)

        tasks = [(t, ind) for t in tickers for ind in needed]
        with ThreadPoolExecutor(max_workers=5) as pool:
            futures = {pool.submit(fetch_one, t, ind): (t, ind) for t, ind in tasks}
            for future in as_completed(futures):
                ticker, indicator, value = future.result()
                results[ticker][indicator] = value

        self.incomplete += [{'ticker': t, 'reason': f'scored without indicators: {why}'}
                            for t, why in failed.items()]
        return results

    # ------------------------------------------------------------------
    # Fundamentals fetching (parallel)
    # ------------------------------------------------------------------

    # Fields to extract from FinancialRatio objects
    _FUNDAMENTAL_FIELDS = [
        ('price_to_earnings', 'pe_ratio'),
        ('price_to_book', 'pb_ratio'),
        ('price_to_sales', 'ps_ratio'),
        ('debt_to_equity', 'debt_equity'),
        ('return_on_equity', 'roe'),
        ('return_on_assets', 'roa'),
        ('dividend_yield', 'div_yield'),
        ('ev_to_ebitda', 'ev_ebitda'),
        ('market_cap', 'mkt_cap'),
        ('earnings_per_share', 'eps'),
        ('free_cash_flow', 'fcf'),
    ]

    def _fetch_names(
        self,
        tickers: List[str],
    ) -> Dict[str, str]:
        """Fetch company names in parallel via get_ticker_details."""
        if not tickers:
            return {}

        results: Dict[str, str] = {}

        def fetch_one(ticker: str) -> tuple:
            try:
                d = self._client.get_ticker_details(ticker)
                return (ticker, d.name or '')
            except Exception:
                return (ticker, '')

        with ThreadPoolExecutor(max_workers=5) as pool:
            futures = {pool.submit(fetch_one, t): t for t in tickers}
            for future in as_completed(futures):
                ticker, name = future.result()
                if name:
                    results[ticker] = name

        return results

    def _fetch_fundamentals(
        self,
        tickers: List[str],
    ) -> Dict[str, Dict[str, Optional[float]]]:
        """Fetch financial ratios (TTM) in parallel for each ticker."""
        if not tickers:
            return {}

        results: Dict[str, Dict[str, Optional[float]]] = {}

        def fetch_one(ticker: str) -> tuple:
            try:
                ratios = list(self._client.list_financials_ratios(
                    ticker=ticker, limit=1,
                ))
                if not ratios:
                    return (ticker, {})
                r = ratios[0]
                data = {}
                for api_field, col_name in self._FUNDAMENTAL_FIELDS:
                    val = getattr(r, api_field, None)
                    if val is not None:
                        data[col_name] = round(float(val), 2) if col_name not in ('mkt_cap', 'fcf') else val
                    else:
                        data[col_name] = None
                return (ticker, data)
            except Exception as e:
                logger.debug('fundamentals fetch failed: %s: %s', ticker, e)
                return (ticker, {})

        with ThreadPoolExecutor(max_workers=5) as pool:
            futures = {pool.submit(fetch_one, t): t for t in tickers}
            for future in as_completed(futures):
                ticker, data = future.result()
                if data:
                    results[ticker] = data

        return results

    # ------------------------------------------------------------------
    # News fetching (parallel)
    # ------------------------------------------------------------------

    def _fetch_news(
        self,
        tickers: List[str],
    ) -> Dict[str, Dict[str, Optional[str]]]:
        """Fetch latest news headline + sentiment in parallel for each ticker."""
        if not tickers:
            return {}

        results: Dict[str, Dict[str, Optional[str]]] = {}

        def fetch_one(ticker: str) -> tuple:
            try:
                articles = list(self._client.list_ticker_news(
                    ticker=ticker, limit=1,
                ))
                if not articles:
                    return (ticker, {})
                a = articles[0]
                # Extract sentiment for this specific ticker from insights
                sentiment = ''
                sentiment_reason = ''
                if a.insights:
                    for i in a.insights:
                        if getattr(i, 'ticker', '') == ticker:
                            sentiment = getattr(i, 'sentiment', '') or ''
                            sentiment_reason = getattr(i, 'sentiment_reasoning', '') or ''
                            break
                    # Deliberately NO fallback to a.insights[0]: that would attribute
                    # ANOTHER ticker's sentiment (a co-mentioned symbol in the same
                    # article) to this one — confidently-wrong data. If there's no
                    # insight for this ticker, sentiment stays empty (unknown).
                title = a.title or ''
                # Truncate long titles
                if len(title) > 120:
                    title = title[:117] + '...'
                # Truncate long sentiment reasons
                if len(sentiment_reason) > 200:
                    sentiment_reason = sentiment_reason[:197] + '...'
                published = (getattr(a, 'published_utc', '') or '')[:10]
                return (ticker, {
                    'headline': title,
                    'news_date': published,
                    'sentiment': sentiment,
                    'catalyst': sentiment_reason,
                })
            except Exception as e:
                logger.debug('news fetch failed: %s: %s', ticker, e)
                return (ticker, {})

        with ThreadPoolExecutor(max_workers=5) as pool:
            futures = {pool.submit(fetch_one, t): t for t in tickers}
            for future in as_completed(futures):
                ticker, data = future.result()
                if data:
                    results[ticker] = data

        return results

    # ------------------------------------------------------------------
    # Scoring (delegates to module-level functions)
    # ------------------------------------------------------------------

    def _score_momentum(self, c: Dict) -> tuple:
        return _score_momentum(c)

    def _score_gap_up(self, c: Dict) -> tuple:
        return _score_gap_up(c)

    def _score_gap_down(self, c: Dict) -> tuple:
        return _score_gap_down(c)

    def _score_mean_reversion(self, c: Dict) -> tuple:
        return _score_mean_reversion(c)

    def _score_breakout(self, c: Dict) -> tuple:
        return _score_breakout(c)

    def _score_volatile(self, c: Dict) -> tuple:
        return _score_volatile(c)

    # ------------------------------------------------------------------
    # Output formatting (delegates to module-level)
    # ------------------------------------------------------------------

    def _to_dataframe(self, candidates: List[Dict], fundamentals: bool = False, news: bool = False) -> pd.DataFrame:
        return to_dataframe(candidates, fundamentals=fundamentals, news=news)


# ------------------------------------------------------------------
# IBIdeaScanner (IB-backed, international markets)
# ------------------------------------------------------------------

def parse_report_snapshot(xml_str: str) -> Dict[str, Any]:
    """Parse IB ReportSnapshot XML into a flat dict of financial ratios.

    Returns keys matching the Massive path: pe_ratio, pb_ratio, debt_equity,
    roe, roa, div_yield, mkt_cap, eps, etc.
    """
    import xml.etree.ElementTree as ET

    data: Dict[str, Any] = {}
    if not xml_str:
        return data

    try:
        root = ET.fromstring(xml_str)
    except ET.ParseError:
        return data

    # IB ReportSnapshot uses <Ratio FieldName="...">value</Ratio> inside
    # <Group ID="..."> under <Ratios>.
    field_map = {
        'APENORM': 'pe_ratio',
        'TTMPRFCFPS': 'ps_ratio',
        'PRICE2BK': 'pb_ratio',
        'QTOTD2EQ': 'debt_equity',
        'TTMROEPCT': 'roe',
        'TTMROAPCT': 'roa',
        'YIELD': 'div_yield',
        'EV2EBITDA': 'ev_ebitda',
        'MKTCAP': 'mkt_cap',
        'TTMEPSXCLX': 'eps',
        'AFETEFCFPS': 'fcf',
    }

    for ratio in root.iter('Ratio'):
        field_name = ratio.get('FieldName', '')
        if field_name in field_map and ratio.text:
            try:
                val = float(ratio.text)
                col = field_map[field_name]
                if col in ('mkt_cap', 'fcf'):
                    data[col] = val
                else:
                    data[col] = round(val, 2)
            except (ValueError, TypeError):
                pass

    return data


def _is_price(value: Any) -> bool:
    """IB's words for a value that it does not have are NaN and -1, and both are true."""
    return isinstance(value, (int, float)) and math.isfinite(value) and value > 0


def _the_one_session(rows: List[Dict[str, Any]], name: str) -> Optional[str]:
    """The day that all of these are told of; None where some are of today, or of another day."""
    days = {row.get(name) for row in rows}
    return days.pop() if len(days) == 1 else None


def _as_the_last_session(snap: Dict[str, Any], bars: List[Dict[str, Any]]) -> Dict[str, Any]:
    """The snapshot of a name without a volume as it was at the end of its last session (``of_session``: which); as it is where there are no two
    daily bars to tell it from, or where it has one."""
    if _is_price(snap.get('volume')) or len(bars) < 2 or not (_is_price(bars[-1].get('close')) and _is_price(bars[-1].get('volume')) and _is_price(bars[-2].get('close'))):
        return snap
    last = bars[-1]
    return {**snap, 'last': last['close'], 'bid': None, 'ask': None, 'of_session': str(last.get('date'))[:10],
            **{name: last.get(name) for name in ('open', 'high', 'low', 'volume')}}


def _bar_of_the_day_before(bars: List[Dict[str, Any]], ib_close: Any, exchange: str,
                           now: Optional[pd.Timestamp] = None) -> Dict[str, Any]:
    """The daily bar that a quote's change is measured from: the last or the one before.

    The last bar is today's only once today has one. Before the open it is
    yesterday's, and the bar before it was two days old: at 02:18 in New York AMD
    read -6.46% where the quote said -0.70%. On a day without a session the
    quote is still the last session's, and so is the last bar.
    """
    from trader.data.market_session import _calendar, listing_calendar, session_window
    last, before = bars[-1], bars[-2]
    calendar = listing_calendar(exchange)
    if calendar is not None:
        try:
            today = (now or pd.Timestamp.now('UTC')).tz_convert(getattr(_calendar(calendar), 'tz')).date()
            session = session_window(calendar, today)
            if session.evaluable:
                return last if session.window and str(last.get('date'))[:10] < today.isoformat() else before
        except Exception as ex:
            logger.warning('ideas: today on %s could not be told (%s); IB\'s own close decides', exchange, ex)
    try:   # no calendar: the bar whose close is nearer to the previous close IB states
        stated = float(ib_close)
        if stated > 0 and abs(float(last['close']) - stated) < abs(float(before['close']) - stated):
            return last
    except (KeyError, TypeError, ValueError):
        pass
    return before


def _close_of(bar: Dict[str, Any], ib_close: Any, beside: Dict[str, Any]) -> float:
    """The close of that day: IB's own previous close when it is that day's.

    A daily bar ends with the regular session, before the closing auction of the
    ASX or of Xetra: BHP's ended at 57.74 and the day closed at 57.55, which is
    what the quote's change is measured from. A close nearer to the bar ``beside``
    it is that day's (IB's on a Saturday is Friday's), one more than 5% away is on
    another side of a split: the bar's own stands.
    """
    close = float(bar.get('close', 0.0) or 0.0)
    try:
        stated = float(ib_close)
    except (TypeError, ValueError):
        return close
    apart = abs(stated - close)
    if not (stated > 0 and apart <= 0.05 * close and apart <= abs(stated - float(beside.get('close') or 0.0))):
        return close
    return stated


class IBIdeaScanner:
    """IB-backed idea scanner for international markets.

    Uses IB's scanner API for discovery, ``get_snapshot()`` for price data,
    and ``reqHistoricalData`` for indicator computation (RSI/EMA/SMA).
    News via ``reqHistoricalNews``. Fundamentals are NOT available here: IBKR
    removed them from the TWS API (``scan(fundamentals=True)`` raises).

    When explicit tickers or a universe is provided, symbol resolution via IB
    is used instead of the scanner API (which may not support all locations).

    The scoring/filtering/formatting logic is shared with :class:`IdeaScanner`.
    """

    # Names one scan fetches daily history for, at least: IB paces historical
    # requests (60 in ten minutes is its published bound for small bars).
    HISTORY_FETCHES = 60

    def __init__(self, rpc_client):
        self._rpc = rpc_client
        self.incomplete: List[Dict[str, str]] = []

    def scan(
        self,
        preset: str = 'momentum',
        location: str = 'STK.AU.ASX',
        top_n: int = 15,
        custom_filters: Optional[Dict[str, Any]] = None,
        fundamentals: bool = False,
        news: bool = False,
        tickers: Optional[List[str]] = None,
        universe_symbols: Optional[List[str]] = None,
        etp_mode: str = 'leveraged',
    ) -> pd.DataFrame:
        """Run the IB-backed scan pipeline.

        Parameters
        ----------
        preset : str
            Scoring preset name.
        location : str
            IB market location code (e.g. STK.AU.ASX, STK.CA, STK.HK.SEHK).
        top_n : int
            Max results to return.
        custom_filters : dict, optional
            Override preset filter values.
        fundamentals : bool
            Not available on this path: IBKR removed fundamental data from the
            TWS API. True raises ``IdeaScannerError``.
        news : bool
            If True, enrich with news headlines via IB reqHistoricalNews.
        tickers : list of str, optional
            Explicit ticker list. Resolved via IB (bypasses scanner).
        universe_symbols : list of str, optional
            Symbol list from a universe. Resolved via IB (bypasses scanner).
        etp_mode : str
            'leveraged' (default) / 'all' / 'none' — ETP filter driven by IB
            ContractDetails.stockType (+ longName for leverage); summary in
            ``df.attrs['etp_filter']``.
        """
        if fundamentals:
            # IBKR stopped serving fundamental data through the TWS API (its
            # protobuf protocol has no message for it; ib_async 3 removed the
            # request). Say so before doing any work: returning the scan with
            # the fundamentals columns silently missing reads as "none of
            # these companies has fundamentals".
            raise IdeaScannerError(
                'fundamentals are not available on the IB path: IBKR removed fundamental '
                'data from the TWS API. Run the scan without --fundamentals, or use the '
                'default (Massive / TwelveData) path for US symbols.')

        # symbol -> {'is_etp', 'type', 'name', 'source'} from IB stockType.
        self._instrument_meta: Dict[str, Dict[str, Any]] = {}
        # What this scan could not look at in full: {'ticker', 'reason'} each.
        self.incomplete = []
        self.session, self.scanned_for = None, {}
        # Check location against trading filters before doing any work
        from trader.trading.trading_filter import TradingFilter
        tf = TradingFilter.load()
        if not tf.is_empty():
            if reason := location_refused(tf, location):
                logger.warning('Trading filter blocked location %s: %s', location, reason)
                return pd.DataFrame()

        from ib_async.contract import Contract
        from trader.messaging.clientserver import consume

        scan_preset = PRESETS.get(preset)
        if not scan_preset:
            raise ValueError(f'Unknown preset: {preset}. Available: {", ".join(PRESETS.keys())}')

        filters = merge_filters(scan_preset, custom_filters)
        score_fn = _SCORE_FUNCTIONS[scan_preset.score_fn]

        # 1. Discover candidates
        symbols_to_resolve = tickers or universe_symbols
        if symbols_to_resolve:
            # When user provides explicit symbols, don't filter on change_pct
            # (the preset's min_change_pct is for scanner-based discovery)
            if custom_filters is None or 'min_change_pct' not in custom_filters:
                filters.min_change_pct = None
            if custom_filters is None or 'max_change_pct' not in custom_filters:
                filters.max_change_pct = None
        if symbols_to_resolve:
            # Resolve explicit symbols via IB (bypasses scanner API). Failure
            # here is an error — the user asked for *these* symbols and got
            # back nothing, which almost always means bad tickers or IB being
            # unhealthy. "Fail loudly" per project policy.
            contracts, conid_map = self._resolve_symbols(
                symbols_to_resolve, location, consume,
            )
            if not contracts:
                raise IdeaScannerError(
                    f'No symbols resolved via IB for {symbols_to_resolve!r} '
                    f'at location {location!r}. Check ticker spellings and '
                    f'that trader_service can reach IB Gateway.'
                )
        else:
            # Use IB scanner for discovery
            scan_code = PRESET_SCAN_CODES.get(preset, 'TOP_PERC_GAIN')
            try:
                at_the_scanner, instrument = scanned_as(location)
                # Ten minutes before Tokyo opened one name in fifty had the volume of the preset: said beside what was found.
                self.scanned_for = {'price_from': filters.min_price or 0.0, 'volume_today_from': int(filters.min_volume or 0)}
                scanner_results = consume(
                    self._rpc.rpc(return_type=list[dict]).scanner_data(
                        scan_code=scan_code,
                        instrument=instrument,
                        location_code=at_the_scanner,
                        num_rows=50,        # the most that IB gives, whatever is shown in the end: they are ranked
                        # The gainers of Sydney are shares of two cents: what the preset leaves out anyway takes no place.
                        above_price=filters.min_price or 0.0,
                        above_volume=int(filters.min_volume or 0),
                    )
                )
            except RuntimeError as ex:
                # IB's own refusal of the scan (trader_service raises it with
                # IB's words since 2026-12-21; it used to answer an empty
                # list, and the reason below was a guess).
                if 'IB refused the market scan' not in str(ex):
                    raise
                raise IdeaScannerError(
                    f'{ex}. {locations_in_words(location) or "Try --tickers or --universe to specify symbols explicitly"}.') from ex
            if not scanner_results:
                # Distinguish "API failed" from "no matches". The previous
                # return-empty-DataFrame path made these indistinguishable.
                raise IdeaScannerError(
                    f'IB scanner returned no results for location={location!r} '
                    f'scan_code={scan_code!r}. This usually means the scanner '
                    f'does not support this location, or your IB account lacks '
                    f'market data subscriptions for it. It was asked for shares at '
                    f'{self.scanned_for["price_from"]:g} or more, {self.scanned_for["volume_today_from"]:,} or more of them '
                    f'traded today: before and early in a session few have that. Try --tickers or '
                    f'--universe to specify symbols explicitly.'
                )

            # Build Contract objects from scanner results
            # exchange_hint from the location code (e.g. STK.AU.ASX → ASX); it is
            # referenced below but was only defined in _resolve_tickers, so the
            # IB scanner-discovery path raised NameError. Derive it here too.
            exchange_hint = ''
            _loc_parts = (location or '').split('.')
            if (location or '').upper() in _LOCATION_EXCHANGE:
                exchange_hint = _LOCATION_EXCHANGE[(location or '').upper()][0]      # Tokyo is TSEJ, TSE is Toronto
            elif len(_loc_parts) >= 3:
                exchange_hint = _loc_parts[2]
            contracts = []
            conid_map: Dict[str, int] = {}  # symbol → conId for news lookup
            if said := [r['ib_says'] for r in scanner_results if r.get('ib_says')]:
                self.scanned_for['ib_says'] = said[0]
            for r in scanner_results:
                raw_exchange = r.get('exchange', '') or exchange_hint or 'SMART'
                primary = raw_exchange if raw_exchange != 'SMART' else ''
                c = Contract(
                    conId=r['conId'],
                    symbol=r['symbol'],
                    secType=r.get('secType', 'STK'),
                    exchange=data_route(r.get('validExchanges'), primary),
                    primaryExchange=primary,
                    currency=r.get('currency', ''),
                )
                contracts.append(c)
                conid_map[r['symbol']] = r['conId']
                self._record_ib_meta(r['symbol'], r.get('stockType'), r.get('longName'))

        # 3. Get snapshots via RPC → IB
        snapshots = consume(
            self._rpc.rpc(return_type=list[dict]).get_snapshots_batch(contracts, True)
        )

        history_map: Dict[str, list[dict]] = {}
        history_failures: list = []

        def _fetch_one(contract):
            try:
                bars = consume(
                    self._rpc.rpc(return_type=list[dict]).get_history_bars(contract, '60 D', '1 day')
                )
                return (contract.symbol, bars, None)
            except Exception as ex:
                return (contract.symbol, None, ex)

        def _fetch_history(wanted: list) -> None:
            if not wanted:
                return
            with ThreadPoolExecutor(max_workers=8) as pool:
                for fut in as_completed([pool.submit(_fetch_one, c) for c in wanted]):
                    sym, bars, ex = fut.result()
                    if ex is not None:
                        history_failures.append((sym, str(ex)))
                        logger.warning('history fetch failed for %s: %s', sym, ex)
                    elif bars:
                        history_map[sym] = bars
                    else:
                        history_failures.append((sym, 'no bars returned'))

        # 3a. A name without a volume (before the open, on a holiday, and in the night after
        #     a session, when IB has cleared it) fell to the volume floor, as every other
        #     name of its market did. It is told as its last session was, from the daily bar.
        quiet = {str(snap.get('symbol')) for snap in snapshots if not _is_price(snap.get('volume'))}
        if quiet:
            asked = [c for c in contracts if c.symbol in quiet][:self.HISTORY_FETCHES]
            _fetch_history(asked)
            snapshots = [_as_the_last_session(snap, history_map.get(str(snap.get('symbol')), [])) for snap in snapshots]
            # Without a volume and without its last session a name would fall to the volume floor: that is said.
            quiet -= {str(snap.get('symbol')) for snap in snapshots if snap.get('of_session')}
            why_not = {c.symbol: 'its daily history has ' + ('no price or no volume for one of its last two sessions' if len(history_map.get(c.symbol, [])) > 1 else 'fewer than two sessions') for c in asked} | {sym: f'its daily history could not be read: {why}' for sym, why in history_failures}
            self.incomplete += [{'ticker': c.symbol, 'reason': 'not scored: IB has no volume of today for it, and '
                                 + why_not.get(c.symbol, f'the history of the last session is asked for {self.HISTORY_FETCHES} names at most: name fewer')}
                                for c in contracts if c.symbol in quiet]
            contracts = [c for c in contracts if c.symbol not in quiet]
            snapshots = [snap for snap in snapshots if str(snap.get('symbol')) not in quiet]
            self.session = _the_one_session(snapshots, 'of_session')

        # 3b. Rank EVERY name on its snapshot (IB's close there is the previous
        #    one) and keep the best that history can be fetched for. The
        #    change and relative-volume bounds wait for the history.
        from trader.trading.trading_filter import TradingFilter
        tf = TradingFilter.load()
        ranked = self._build_candidates(snapshots, history_map)            # of the quiet ones alone, so far
        priced = {c['ticker'] for c in ranked}
        unpriced = [c for c in contracts if c.symbol not in priced]
        why = why_no_quote(self._rpc, unpriced[0], True) if unpriced else ''
        again = why == ANSWERS_ALONE                         # that is of the one that was asked for again
        self.incomplete += [{'ticker': c.symbol, 'reason': 'not scored: IB gave no price for it in the list'
                             + (f' - {why}' if again and c is unpriced[0] else f' - of {unpriced[0].symbol} it says: {why}' if why and not again else '')}
                            for c in unpriced]
        _names_not_answered([c.symbol for c in contracts] or [row['ticker'] for row in self.incomplete], ranked, self.incomplete, 'IB')
        self.looked_at, self.removed = len(ranked), {}
        self.delayed = sorted(str(snap.get('symbol')) for snap in snapshots if snap.get('market_data'))
        ranked = apply_filters(
            ranked, replace(filters, min_change_pct=None, max_change_pct=None, min_relative_volume=0.0),
            trading_filter=tf if not tf.is_empty() else None, removed=self.removed)
        fetched = [c for c in ranked if c['ticker'] in history_map]                 # those cost nothing more
        ranked, cut = _best_by_score(
            [c for c in ranked if c['ticker'] not in history_map], score_fn, max(top_n * 3, self.HISTORY_FETCHES), 'price history')
        self.incomplete += cut
        chosen = {c['ticker'] for c in (*fetched, *ranked)}
        contracts = [c for c in contracts if c.symbol in chosen]
        snapshots = [snap for snap in snapshots if snap.get('symbol') in chosen]

        # 4. Get history for prev_close/prev_volume + local indicator computation
        #    in parallel. If EVERY fetch fails, raise so we don't silently
        #    score on missing indicators.
        #
        #    Was sequential: 30 fetches × ~0.5s = 15s of pure wait, the
        #    main reason a 50-symbol scan took ~20s end-to-end. With an
        #    8-way pool it drops to ~3-4s.
        failed = {sym for sym, _why in history_failures}
        _fetch_history([c for c in contracts if c.symbol not in history_map and c.symbol not in failed])
        history_failures = [(sym, why) for sym, why in history_failures if sym in chosen]

        # When every history fetch fails, indicators will be None and scoring
        # becomes meaningless — better to fail than return nonsense rankings.
        if contracts and len(history_failures) == len(contracts):
            raise IdeaScannerError(
                f'All {len(contracts)} history fetches failed — cannot compute '
                f'indicators. First failure: {history_failures[0][0]}: '
                f'{history_failures[0][1]}'
            )
        self.incomplete += [
            {'ticker': sym, 'reason': f'scored without indicators or relative volume: {why}'}
            for sym, why in history_failures]

        # 5. Build candidates (same dict format as Massive path)
        candidates = self._build_candidates(snapshots, history_map)
        if not candidates:
            return pd.DataFrame()

        # 6. Filter
        candidates = apply_filters(candidates, filters, removed=self.removed,
                                   trading_filter=tf if not tf.is_empty() else None)
        if not candidates:
            return pd.DataFrame()

        # 6b. ETP filter (IB stockType gathered during discovery/resolution).
        candidates, etp_summary = _filter_etps(
            candidates, etp_mode, self._etp_metadata, 'ib stockType')
        if not candidates:
            return _with_etp_summary(pd.DataFrame(), etp_summary)

        # 7. Compute indicators locally from history bars
        for c in candidates:
            symbol = c['ticker']
            bars = history_map.get(symbol, [])
            if bars:
                values, why = indicators_of([b['close'] for b in bars if b.get('close') is not None], scan_preset.indicators)
                c.update(values)
                if why:
                    self.incomplete.append({'ticker': symbol, 'reason': why})

        # 8. Score
        for c in candidates:
            score, signal = score_fn(c)
            c['score'] = round(score, 1)
            c['signal'] = signal

        # 9. Sort + top_n
        candidates.sort(key=lambda c: c['score'], reverse=True)
        candidates = candidates[:top_n]
        self.session = _the_one_session(candidates, 'session')

        # 11. Optionally enrich with news (IB reqHistoricalNews)
        if news and candidates:
            news_data = self._fetch_news(
                candidates, conid_map, consume,
            )
            for c in candidates:
                if c['ticker'] in news_data:
                    c.update(news_data[c['ticker']])

        return _with_etp_summary(
            to_dataframe(candidates, fundamentals=fundamentals, news=news), etp_summary)

    def _record_ib_meta(self, symbol: str, stock_type, long_name) -> None:
        """Remember IB's instrument class for ``symbol`` (no-op without a
        stockType — an older trader_service's scanner rows lack it)."""
        from trader.tools.instrument_filters import IB_ETP_STOCK_TYPES
        if not hasattr(self, '_instrument_meta'):
            self._instrument_meta = {}
        st = str(stock_type or '').strip().upper()
        if symbol and st:
            self._instrument_meta[symbol] = {
                'is_etp': st in IB_ETP_STOCK_TYPES, 'type': st,
                'name': long_name or None, 'source': 'ib'}

    def _etp_metadata(self, tickers: List[str]) -> tuple:
        meta = {t: m for t, m in getattr(self, '_instrument_meta', {}).items() if t in tickers}
        if tickers and not meta:
            return {}, ('IB stockType unavailable for every candidate (trader_service '
                        'predates scanner stockType, or contract details failed)')
        return meta, None

    # ------------------------------------------------------------------
    # Symbol resolution (alternative to scanner discovery)
    # ------------------------------------------------------------------

    def _resolve_symbols(
        self,
        symbols: List[str],
        location: str,
        consume,
    ) -> tuple:
        """Resolve explicit symbol names to IB Contracts via resolve_contract RPC.

        Builds a partial Contract with the exchange extracted from the location
        code (e.g. STK.AU.ASX → exchange=ASX) and uses IB's reqContractDetails
        to get the full contract. This avoids the SMART exchange fallback that
        would return US ADRs instead of local listings.

        Returns (contracts, conid_map) tuple.
        """
        from ib_async.contract import Contract

        loc = (location or '').upper()
        mapping = _LOCATION_EXCHANGE.get(loc)
        if mapping:
            resolution_exchange, expected_currency, valid_primaries = mapping
        else:
            # Unknown location: a 3-part STK.XX.<EXCH> uses the explicit exchange;
            # a 2-part STK.XX (country only) has no exchange to force, so fall back
            # to SMART. No currency validation (target currency unknown).
            parts = loc.split('.')
            resolution_exchange = parts[2] if len(parts) >= 3 else 'SMART'
            expected_currency, valid_primaries = '', set()
            logger.warning('location %r not in exchange map — resolving on %r without '
                           'currency validation', location, resolution_exchange)

        def _mismatch(currency: str, primary: str) -> str:
            """Return a reason string if the resolved contract is NOT the intended
            local listing, else ''."""
            cur = (currency or '').upper()
            pri = (primary or '').upper()
            if expected_currency and cur and cur != expected_currency:
                return f'currency {cur} != expected {expected_currency}'
            if valid_primaries and pri and pri not in valid_primaries:
                return f'primaryExchange {pri} not in {sorted(valid_primaries)}'
            return ''

        def unresolved(symbol: str, why: str) -> None:
            self.incomplete.append(
                {'ticker': symbol, 'reason': f'not scored: not resolved at {location} ({why})'})

        contracts = []
        conid_map: Dict[str, int] = {}
        for sym in symbols:
            try:
                partial = Contract(symbol=sym, secType='STK', exchange=resolution_exchange)
                defs = consume(
                    self._rpc.rpc(return_type=list).resolve_contract(partial)
                )
                if not defs:
                    logger.warning('Could not resolve %s on %s (location=%s)',
                                   sym, resolution_exchange, location)
                    unresolved(sym, 'IB knows no such ticker there')
                    continue

                # Pick the FIRST definition that passes the currency/exchange
                # validation — not blindly defs[0], which can be a US ADR when a
                # foreign local listing was requested.
                chosen = None
                routes = None
                for d in defs:
                    if hasattr(d, 'conId'):
                        cur, pri, conid, dsym = d.currency, d.primaryExchange, d.conId, d.symbol
                    else:
                        cur = d.get('currency', ''); pri = d.get('primaryExchange', '')
                        conid = d.get('conId', 0); dsym = d.get('symbol', sym)
                    reason = _mismatch(cur or '', pri or '')
                    if not reason:
                        chosen = (conid, dsym, pri or resolution_exchange, cur or expected_currency)
                        if hasattr(d, 'conId'):
                            st, ln = getattr(d, 'stockType', None), getattr(d, 'longName', None)
                            routes = getattr(d, 'validExchanges', None)
                        else:
                            st, ln = d.get('stockType'), d.get('longName')
                            routes = d.get('validExchanges')
                        self._record_ib_meta(dsym, st, ln)
                        break
                if chosen is None:
                    # Every candidate failed validation — refuse rather than feed
                    # the scanner a wrong-market instrument (precision principle).
                    d0 = defs[0]
                    c0 = getattr(d0, 'currency', None) or (d0.get('currency', '') if isinstance(d0, dict) else '')
                    p0 = getattr(d0, 'primaryExchange', None) or (d0.get('primaryExchange', '') if isinstance(d0, dict) else '')
                    logger.warning('rejecting %s for location %s: no candidate on the intended '
                                   'market (%s); first was currency=%s primary=%s',
                                   sym, location, _mismatch(c0 or '', p0 or '') or 'mismatch', c0, p0)
                    unresolved(sym, _mismatch(c0 or '', p0 or '') or 'mismatch')
                    continue

                conid, dsym, primary, currency = chosen
                contracts.append(Contract(
                    conId=conid, symbol=dsym, secType='STK',
                    exchange=data_route(routes, primary), primaryExchange=primary, currency=currency,
                ))
                conid_map[dsym] = conid
            except Exception as ex:
                # WARNING, not DEBUG — a requested ticker silently vanishing from
                # the scan (invisible at default log level) is exactly the kind of
                # "confidently-wrong" gap the scanner should surface.
                logger.warning('Failed to resolve symbol %s: %s', sym, ex)
                unresolved(sym, f'{type(ex).__name__}: {ex}')
        return contracts, conid_map

    @staticmethod
    def _build_candidates(
        snapshots: list[dict],
        history_map: Dict[str, list[dict]],
    ) -> List[Dict[str, Any]]:
        """Build candidate dicts from IB snapshot data + history bars."""
        candidates = []
        seen = set()
        for snap in snapshots:
            symbol = snap.get('symbol', '')
            if not symbol or symbol in seen:
                continue
            seen.add(symbol)

            # IB's words for "no price" are NaN and -1, and both are true: on a day without
            # trading every name of Sydney was taken out as "price below 5" (2026-12-25 there).
            # Its close is of the session before, and says nothing of today: a name with that alone is one without a price.
            price = next(filter(_is_price, map(snap.get, ('last', 'bid', 'ask'))), None)
            if price is None:
                continue

            volume = snap.get('volume') or 0
            day_open = snap.get('open') or 0.0
            day_high = snap.get('high') or 0.0
            day_low = snap.get('low') or 0.0

            # Derive prev_close and prev_volume from history bars. Without
            # history the snapshot's own close is the previous one, and the
            # previous volume is unknown.
            bars = history_map.get(symbol, [])
            prev_close = snap.get('close') or 0.0
            prev_volume = 0
            if len(bars) >= 2:
                prev_bar = bars[-2] if snap.get('of_session') else _bar_of_the_day_before(bars, snap.get('close'), snap.get('exchange', ''))
                prev_close = _close_of(prev_bar, snap.get('close'), beside=bars[-1 if prev_bar is bars[-2] else -2])
                prev_volume = prev_bar.get('volume', 0) or 0

            # Unavailable inputs are None (null), not 0.0: a name that did not
            # move is scored and one nothing is known about must not look like it.
            change_pct: Optional[float] = None
            if prev_close > 0:
                change_pct = ((price - prev_close) / prev_close) * 100.0

            gap_pct: Optional[float] = None
            if prev_close > 0 and day_open > 0:
                gap_pct = ((day_open - prev_close) / prev_close) * 100.0

            rel_vol: Optional[float] = None
            if prev_volume > 0 and volume > 0:
                rel_vol = volume / prev_volume

            # intraday range %
            range_pct = 0.0
            if day_low > 0 and day_high > 0:
                range_pct = ((day_high - day_low) / day_low) * 100.0

            # spread
            spread_pct: Optional[float] = None               # of now, and unknown where the market is closed
            bid = snap.get('bid') or 0.0
            ask = snap.get('ask') or 0.0
            if bid > 0 and ask > 0 and price > 0:
                spread_pct = ((ask - bid) / price) * 100.0

            candidates.append({
                'ticker': symbol,
                **({'session': snap['of_session']} if snap.get('of_session') else {}),
                'price': round(float(price), 2),
                'change_pct': round(change_pct, 2) if change_pct is not None else None,
                'volume': int(volume) if volume and volume == volume else 0,
                'gap_pct': round(gap_pct, 2) if gap_pct is not None else None,
                'rel_vol': round(rel_vol, 2) if rel_vol is not None else None,
                'range_pct': round(range_pct, 2),
                'spread_pct': round(spread_pct, 3) if spread_pct is not None else None,
                'vwap': None,        # not in the snapshot
                'exchange': snap.get('exchange', ''),
                'currency': snap.get('currency', ''),
            })

        return candidates

    # ------------------------------------------------------------------
    # Fundamentals (IB ReportSnapshot)
    # ------------------------------------------------------------------

    # ------------------------------------------------------------------
    # News (IB reqHistoricalNews)
    # ------------------------------------------------------------------

    def _fetch_news(
        self,
        candidates: List[Dict],
        conid_map: Dict[str, int],
        consume,
    ) -> Dict[str, Dict[str, Optional[str]]]:
        """Fetch latest news headlines via IB reqHistoricalNews for each candidate."""
        results: Dict[str, Dict[str, Optional[str]]] = {}
        for cand in candidates:
            symbol = cand['ticker']
            conId = conid_map.get(symbol)
            if not conId:
                continue
            try:
                headlines = consume(
                    self._rpc.rpc(return_type=list[dict]).get_news_headlines(conId, '', 1)
                )
                if headlines:
                    h = headlines[0]
                    title = h.get('headline', '')
                    # IB headlines include metadata prefix like
                    # {A:800015:L:en}Actual headline text
                    # Strip it to get clean headline
                    if title.startswith('{') and '}' in title:
                        title = title[title.index('}') + 1:]
                    title = title.strip()
                    if len(title) > 120:
                        title = title[:117] + '...'
                    news_date = h.get('time', '')[:10]
                    results[symbol] = {
                        'headline': title,
                        'news_date': news_date,
                    }
            except Exception:
                logger.debug('News fetch failed for %s', symbol)

        return results


def twelvedata_statistics(payload) -> dict:
    """The statistics sections of a TwelveData ``/statistics`` answer, or
    ``{}`` when it holds none.

    The REST answer is ``{"meta": ..., "statistics": {"valuations_metrics":
    ..., "financials": ..., ...}}``; the client's ``as_json()`` hands over the
    INNER mapping - the sections themselves. Both readers of the endpoint
    looked for the ``statistics`` key in what ``as_json()`` returned, found
    none and read "no data": `mmr financials ratios AAPL` answered ``No data``
    on the default source and `mmr ideas --fundamentals` carried no
    fundamentals at all (found 2026-12-21; the tests fed the wrapped shape).
    Either shape is read: the wrapped one by its key, the bare one by its
    sections. Anything else - not a mapping, an error document - is nothing.
    """
    if not isinstance(payload, dict):
        return {}
    wrapped = payload.get('statistics')
    if isinstance(wrapped, dict):
        return wrapped
    if any(isinstance(payload.get(section), dict) for section in _TD_STATISTICS_SECTIONS):
        return payload
    return {}


_TD_STATISTICS_SECTIONS = ('valuations_metrics', 'financials', 'stock_statistics',
                           'stock_price_summary', 'dividends_and_splits')


class TwelveDataIdeaScanner:
    """TwelveData-backed idea scanner for US equities.

    Pipeline mirrors :class:`IdeaScanner` but uses TwelveData endpoints:

    - Discovery: ``get_market_movers`` (movers preset) or batch ``quote``
      (explicit tickers / universe).
    - Snapshot: each ``quote`` dict carries open/high/low/close/volume,
      previous_close for gap, and average_volume for relative volume.
    - Indicators: ``time_series`` (50 daily bars) with local RSI/EMA/SMA
      computation via the shared :func:`compute_rsi` / :func:`compute_ema`
      / :func:`compute_sma` helpers. One API call per survivor ticker
      regardless of how many indicators are needed.
    - Fundamentals: ``get_statistics`` flattened and remapped to the
      scanner's canonical field names (pe_ratio, pb_ratio, ... matching the
      Massive path output).
    - News: not supported by TwelveData's Python client — columns stay empty
      and the ``news=True`` flag is accepted but has no effect. The CLI
      prints a one-line notice so callers know.

    Full-market scans ("use_market_scan" presets) require tickers or a
    universe here — TwelveData doesn't expose a bulk snapshot endpoint.
    """

    session: Optional[str] = None       # the day the vendor's prices are of, YYYY-MM-DD

    # TwelveData statistics → scanner canonical field-name map.
    # Source path (flattened from get_statistics) → destination column.
    # NOTE: TwelveData's top-level group is "valuations_metrics" (with the
    # 's'). Getting this wrong silently nulls every valuation column — we
    # caught that in testing and it's worth calling out here so a refactor
    # doesn't re-break it.
    _TD_FUNDAMENTAL_FIELDS: List[tuple] = [
        ('valuations_metrics.trailing_pe', 'pe_ratio'),
        ('valuations_metrics.price_to_book_mrq', 'pb_ratio'),
        ('valuations_metrics.price_to_sales_ttm', 'ps_ratio'),
        ('valuations_metrics.enterprise_to_ebitda', 'ev_ebitda'),
        ('valuations_metrics.market_capitalization', 'mkt_cap'),
        ('financials.return_on_equity_ttm', 'roe'),
        ('financials.return_on_assets_ttm', 'roa'),
        ('financials.income_statement.diluted_eps_ttm', 'eps'),
        ('financials.cash_flow.levered_free_cash_flow_ttm', 'fcf'),
        ('financials.balance_sheet.total_debt_to_equity_mrq', 'debt_equity'),
        ('dividends_and_splits.forward_annual_dividend_yield', 'div_yield'),
    ]

    def __init__(self, td_client):
        self._client = td_client
        self.incomplete: List[Dict[str, str]] = []

    def scan(
        self,
        preset: str = 'momentum',
        source: str = 'movers',
        tickers: Optional[List[str]] = None,
        universe_symbols: Optional[List[str]] = None,
        top_n: int = 15,
        custom_filters: Optional[Dict[str, Any]] = None,
        fundamentals: bool = False,
        news: bool = False,
        names: bool = False,
        etp_mode: str = 'leveraged',
    ) -> pd.DataFrame:
        """See :meth:`IdeaScanner.scan`. ``etp_mode`` ('leveraged' default,
        'all', 'none') filters ETPs using TwelveData's US ETF list; the
        summary is in ``df.attrs['etp_filter']``."""
        scan_preset = PRESETS.get(preset)
        if not scan_preset:
            raise ValueError(f'Unknown preset: {preset}. Available: {", ".join(PRESETS.keys())}')
        filters = merge_filters(scan_preset, custom_filters)
        # What this scan could not look at in full: {'ticker', 'reason'} each.
        self.incomplete = []
        self.looked_at, self.removed = 0, {}
        self.session = None
        from trader.trading.trading_filter import TradingFilter
        tf = TradingFilter.load()
        policy = tf if not tf.is_empty() else None

        # 1. Discover.
        quotes = self._discover(source, tickers, universe_symbols, scan_preset, filters)

        # 2. Build candidates from TD quote payloads.
        candidates = self._build_candidates(quotes)
        _names_not_answered({'tickers': tickers, 'universe': universe_symbols}.get(source),
                            candidates, self.incomplete, 'twelvedata')
        self.looked_at = len(candidates)
        if source == 'movers':
            candidates = self._quoted(candidates, filters, policy)
        if not candidates:
            return pd.DataFrame()

        # 3. Filter.
        candidates = apply_filters(candidates, filters, trading_filter=policy, removed=self.removed)
        if not candidates:
            return pd.DataFrame()

        # 3b. ETP filter — before the indicator cap (the lookup is one cached
        # list call), so excluded products don't eat result slots.
        candidates, etp_summary = _filter_etps(
            candidates, etp_mode, self._etp_metadata, 'twelvedata /etfs')
        if not candidates:
            return _with_etp_summary(pd.DataFrame(), etp_summary)

        # 4. Pre-score to cap the indicator fetch.
        score_fn = _SCORE_FUNCTIONS[scan_preset.score_fn]
        candidates, cut = _best_by_score(
            candidates, score_fn, max(top_n * 3, 30), 'price history')
        if source in ('tickers', 'universe'):       # names somebody asked for
            self.incomplete += cut

        # 5. Fetch indicators for survivors.
        ticker_list = [c['ticker'] for c in candidates]
        indicators = self._fetch_indicators(ticker_list, scan_preset.indicators)
        for c in candidates:
            if c['ticker'] in indicators:
                c.update(indicators[c['ticker']])

        # 6. Re-score.
        for c in candidates:
            score, signal = score_fn(c)
            c['score'] = round(score, 1)
            c['signal'] = signal

        # 7. Sort + truncate.
        candidates.sort(key=lambda c: c['score'], reverse=True)
        candidates = candidates[:top_n]

        # 8. Names already carried through from quote response — nothing extra.

        # 9. Fundamentals.
        if fundamentals and candidates:
            fund_data = self._fetch_fundamentals([c['ticker'] for c in candidates])
            for c in candidates:
                if c['ticker'] in fund_data:
                    c.update(fund_data[c['ticker']])

        # 10. News is a known gap on TwelveData — silently skip even if
        # requested. The caller's --news flag still controls column output.
        return _with_etp_summary(
            to_dataframe(candidates, fundamentals=fundamentals, news=news), etp_summary)

    def _etp_metadata(self, tickers: List[str]) -> tuple:
        """``({ticker: meta}, error)`` from TwelveData's US ETF list. On API
        failure every ticker is unknown and the error is returned for the
        caller to surface (the curated list still applies)."""
        try:
            index = _td_us_etp_index(self._client)
        except Exception as ex:
            logger.warning('td ETF list fetch failed: %s', ex)
            return {}, f'TwelveData ETF list unavailable ({type(ex).__name__}: {ex})'
        meta = {}
        for t in tickers:
            if t in index:
                meta[t] = {'is_etp': True, 'type': 'ETF list', 'name': index[t],
                           'source': 'twelvedata'}
            else:
                meta[t] = {'is_etp': False, 'source': 'twelvedata'}
        return meta, None

    # ------------------------------------------------------------------
    # Discovery
    # ------------------------------------------------------------------

    def _discover(
        self,
        source: str,
        tickers: Optional[List[str]],
        universe_symbols: Optional[List[str]],
        scan_preset: 'ScanPreset',
        filters: Optional[ScanFilter] = None,
    ) -> List[Dict[str, Any]]:
        """Return a list of TwelveData quote dicts for candidate discovery."""
        filters = filters or getattr(scan_preset, 'filters', None) or ScanFilter()
        if source in ('tickers', 'universe'):
            syms = tickers if source == 'tickers' else universe_symbols
            if not syms:
                return []
            return self._batch_quote(syms)

        # Default: movers. TwelveData's get_market_movers returns a compact
        # record that matches a quote for scanner purposes — we normalize it
        # into the same shape. Per MMR's "fail loudly" principle, we tolerate
        # *one* direction failing (unlikely but plausible — rate-limit on the
        # exact moment of one of two calls) but raise if BOTH fail so the
        # caller sees an auth/rate-limit/outage issue rather than an empty
        # result that looks like "no movers today."
        #
        # A direction the change filter would throw away is not asked for (100
        # of the plan's 610 credits a minute each), and the price floor goes
        # with the request: without it 22 of the 25 gainers returned on
        # 2026-12-22 were below the presets' 5 dollars. 50 is the most it gives.
        directions = ['gainers', 'losers']
        if filters.min_change_pct is not None and filters.min_change_pct >= 0:
            directions = ['gainers']
        elif filters.max_change_pct is not None and filters.max_change_pct <= 0:
            directions = ['losers']
        combined: List[Dict[str, Any]] = []
        errors: List[Exception] = []
        for direction in directions:
            try:
                payload = self._client.get_market_movers(
                    market='stocks', direction=direction, outputsize=50,
                    price_greater_than=str(filters.min_price),
                ).as_json()
            except Exception as ex:
                logger.warning('td movers %s fetch failed: %s', direction, _refusal(ex))
                errors.append(ex)
                self.incomplete.append({'ticker': f'({direction} list)',
                                        'reason': f'not looked at: {_refusal(ex)}'})
                continue
            entries = payload if isinstance(payload, list) else (payload or {}).get('values', [])
            for e in entries:
                combined.append({
                    'symbol': e.get('symbol'),
                    'name': e.get('name'),
                    'exchange': e.get('exchange'),
                    'currency': e.get('currency'),
                    'close': e.get('last'),
                    'high': e.get('high'),
                    'low': e.get('low'),
                    'open': e.get('open'),
                    'previous_close': e.get('previous_close'),
                    'volume': e.get('volume'),
                    'average_volume': e.get('average_volume'),
                    'change': e.get('change'),
                    'percent_change': e.get('percent_change'),
                })
        if errors and not combined:
            raise IdeaScannerError(
                f'TwelveData movers discovery failed for all directions: '
                f'{_refusal(errors[0])}'
            ) from errors[0]
        return combined

    def _quoted(self, movers: List[Dict[str, Any]], filters: ScanFilter, policy) -> List[Dict[str, Any]]:
        """The movers that pass on price and change, built again from their
        quotes. A mover's record has no open, no previous close and no average
        volume, so its gap and its liquidity are not known from it."""
        wanted = apply_filters(movers, replace(filters, min_volume=0, min_relative_volume=0.0),
                               trading_filter=policy, removed=self.removed)
        quoted = self._build_candidates(self._batch_quote([c['ticker'] for c in wanted]))
        if wanted and not quoted:
            why = next((row['reason'] for row in self.incomplete if row['ticker'] == wanted[0]['ticker']),
                       'no usable quote')
            raise IdeaScannerError(f'none of the {len(wanted)} movers could be quoted: {why}')
        return quoted

    def _batch_quote(self, symbols: List[str]) -> List[Dict[str, Any]]:
        """Fetch a batch of quotes. TwelveData supports comma-joined symbols
        on /quote and returns a dict keyed by symbol. We re-shape to a list."""
        # Dedupe while preserving order
        seen = set()
        unique = []
        for s in symbols:
            if s and s not in seen:
                unique.append(s); seen.add(s)
        if not unique:
            return []

        # TwelveData /quote accepts up to 120 symbols per call on most plans.
        # Chunk to be safe.
        out: List[Dict[str, Any]] = []
        CHUNK = 100
        for i in range(0, len(unique), CHUNK):
            batch = unique[i:i + CHUNK]
            try:
                payload = self._client.quote(symbol=','.join(batch)).as_json()
                if isinstance(payload, dict) and payload.get('status') == 'error':
                    # A batch request is refused with a document, not an error.
                    raise IdeaScannerError(payload.get('message') or payload)
            except Exception as ex:
                logger.warning('td batch quote failed (%s...): %s', batch[:3], _refusal(ex))
                self.incomplete += [{'ticker': s, 'reason': f'not scored: twelvedata refused the '
                                                            f'quote request ({_refusal(ex)})'}
                                    for s in batch]
                continue
            if isinstance(payload, dict) and 'symbol' in payload:
                # Single-symbol response
                out.append(payload)
            elif isinstance(payload, dict):
                for sym, item in payload.items():
                    if isinstance(item, dict):
                        # {"code":..., "message":...} for a symbol it does not
                        # know: named, so the rest of the batch still lands.
                        if 'symbol' in item or 'close' in item:
                            out.append(item)
                        else:
                            self.incomplete.append({
                                'ticker': sym, 'reason': f'not scored: twelvedata: '
                                                         f'{_refusal(item.get("message") or item)}'})
            elif isinstance(payload, list):
                out.extend(payload)
        return out

    # ------------------------------------------------------------------
    # Candidate building
    # ------------------------------------------------------------------

    def _build_candidates(self, quotes: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        candidates = []
        seen = set()
        for q in quotes:
            ticker = q.get('symbol', '') or ''
            if not ticker or ticker in seen:
                continue
            # Skip warrants, units, rights, preferred stocks — mirror the
            # Massive/IB scanners so a `--source` switch doesn't change
            # which tickers get surfaced (e.g. KKRpD is preferred stock;
            # 'p' lowercase inside an otherwise-uppercase ticker is the
            # convention across data providers).
            # A bare trailing 'W' is only a warrant on a 5+ character ticker
            # (base + W). The unconditional test dropped NOW, PANW, SNOW, LOW,
            # SCHW, ITW, GLW, TROW, CDW, EW... from every TwelveData scan —
            # the default source — including explicit `--tickers NOW`.
            if ticker.endswith(('.WS', '.WT', '.U', '.R')) or (len(ticker) >= 5 and ticker.endswith(('W', 'WS'))):
                continue
            if 'p' in ticker and ticker != ticker.upper():
                continue
            seen.add(ticker)

            def _f(key, default=0.0):
                v = q.get(key)
                try:
                    return float(v) if v not in (None, '') else default
                except (TypeError, ValueError):
                    return default

            def _i(key, default=0):
                v = q.get(key)
                try:
                    return int(float(v)) if v not in (None, '') else default
                except (TypeError, ValueError):
                    return default

            price = _f('close')
            if price <= 0:
                continue
            volume = _i('volume')
            day_open = _f('open')
            day_high = _f('high')
            day_low = _f('low')
            prev_close = _f('previous_close')
            avg_volume = _i('average_volume')
            self.session = max(self.session or '', str(q.get('datetime') or '')[:10]) or None

            change_pct = _f('percent_change')
            # Unavailable inputs are None (null), not 0.0 — a zero gap or zero
            # relative volume is a real (and scorable) value, unknown is not.
            gap_pct: Optional[float] = None
            if prev_close > 0 and day_open > 0:
                gap_pct = ((day_open - prev_close) / prev_close) * 100.0
            # While the market is open the volume is one venue's: 1.7% to 6% of
            # the market's on 2026-12-22 (AMD 414,847 where IB had 14.96
            # million), against an average that is the whole market's. The
            # ratio of the two says nothing, and the presets' volume floors
            # took out all but a handful of names. After the session the vendor
            # replaces it, name by name (CAT's by 16:30, AMD's by 16:54), with a
            # total up to half too high (AMD 36.5 million), and by 17:10 with
            # the market's (24.7 million, as Massive has it).
            partial = (q.get('is_market_open') is True
                       or time.time() - _f('last_quote_at') < _VOLUME_COMPLETE_AFTER_S)
            rel_vol: Optional[float] = None
            if avg_volume > 0 and volume > 0 and not partial:
                rel_vol = volume / avg_volume
            range_pct = 0.0
            if day_low > 0 and day_high > day_low:
                range_pct = ((day_high - day_low) / day_low) * 100.0

            candidates.append({
                'ticker': ticker,
                'name': q.get('name', '') or '',
                'exchange': q.get('exchange'),       # the listing the vendor answered with
                'currency': q.get('currency'),       # None on a movers row: not stated
                'price': round(price, 2),
                'change_pct': round(change_pct, 2),
                'volume': volume,
                'avg_volume': avg_volume or None,
                'volume_partial': partial,
                'gap_pct': round(gap_pct, 2) if gap_pct is not None else None,
                'rel_vol': round(rel_vol, 2) if rel_vol is not None else None,
                'range_pct': round(range_pct, 2),
                'spread_pct': None,  # not in TD quote
                'vwap': None,        # not in TD quote
            })
        return candidates

    # ------------------------------------------------------------------
    # Indicators — local compute from one time_series call per ticker
    # ------------------------------------------------------------------

    def _fetch_indicators(
        self,
        tickers: List[str],
        needed: List[str],
    ) -> Dict[str, Dict[str, Optional[float]]]:
        """Fetch 50 daily bars per ticker in parallel and compute indicators
        locally. Cheaper than one call per (ticker, indicator)."""
        if not needed or not tickers:
            return {}

        results: Dict[str, Dict[str, Optional[float]]] = {t: {} for t in tickers}
        failed: Dict[str, str] = {}
        jumped: Dict[str, str] = {}

        def fetch_one(ticker: str):
            try:
                ts = self._client.time_series(
                    symbol=ticker, interval='1day', outputsize=60,
                )
                df = ts.as_pandas()
                if df is None or df.empty:
                    return ticker, {}
                # TwelveData returns newest-first by default. RSI/EMA/SMA
                # are position-sensitive — they assume chronological order,
                # so sort by index (timestamp) ascending before extracting
                # closes. Sorting closes by value would silently produce
                # wrong indicator values.
                df = df.sort_index(ascending=True)
                closes = list(pd.to_numeric(df['close'], errors='coerce').dropna())
                vals, why = indicators_of(closes, needed)
                if why:
                    jumped[ticker] = why
                return ticker, vals
            except Exception as ex:
                logger.debug('td indicator fetch failed for %s: %s', ticker, _refusal(ex))
                failed[ticker] = _refusal(ex)
                return ticker, {}

        with ThreadPoolExecutor(max_workers=5) as pool:
            futures = {pool.submit(fetch_one, t): t for t in tickers}
            for fut in as_completed(futures):
                ticker, vals = fut.result()
                results[ticker].update(vals)
        self.incomplete += [{'ticker': t, 'reason': f'scored without indicators: {why}'}
                            for t, why in failed.items()] + [{'ticker': t, 'reason': why} for t, why in jumped.items()]
        return results

    # ------------------------------------------------------------------
    # Fundamentals — get_statistics → canonical fields
    # ------------------------------------------------------------------

    def _fetch_fundamentals(
        self,
        tickers: List[str],
    ) -> Dict[str, Dict[str, Optional[float]]]:
        # TwelveData's get_statistics call is ~100 credits each. On a Grow
        # plan (610 credits/min) that means a burst of 6-7 tickers exhausts
        # the budget for the current minute. We:
        #   1) Keep max_workers low (2) to spread requests out
        #   2) Short-circuit the remaining fetches once we see a rate-limit
        #      signal — so the scan completes with whatever fundamentals
        #      landed rather than raising mid-flight
        #   3) Warn once when rate-limiting happens so the user knows their
        #      fundamentals coverage is partial
        if not tickers:
            return {}

        import threading
        rate_limit_hit = threading.Event()
        results: Dict[str, Dict[str, Optional[float]]] = {}

        def fetch_one(ticker: str):
            if rate_limit_hit.is_set():
                return ticker, {}
            try:
                payload = self._client.get_statistics(symbol=ticker).as_json()
                stats = twelvedata_statistics(payload)
                flat = _flatten(stats)
                out: Dict[str, Optional[float]] = {}
                for td_path, col in TwelveDataIdeaScanner._TD_FUNDAMENTAL_FIELDS:
                    v = flat.get(td_path)
                    if v is None:
                        out[col] = None
                        continue
                    try:
                        out[col] = round(float(v), 4) if col not in ('mkt_cap', 'fcf') else float(v)
                    except (TypeError, ValueError):
                        out[col] = None
                return ticker, out
            except Exception as ex:
                msg = str(ex).lower()
                if 'api credits' in msg or 'rate limit' in msg or 'too many requests' in msg:
                    if not rate_limit_hit.is_set():
                        logger.warning(
                            'td fundamentals hit rate limit on %s — remaining tickers '
                            'in this scan will skip fundamentals. Wait ~60s and retry, '
                            'or upgrade TwelveData plan credits/min.', ticker)
                        rate_limit_hit.set()
                else:
                    logger.debug('td fundamentals fetch failed for %s: %s', ticker, ex)
                return ticker, {}

        # max_workers intentionally small — each get_statistics is ~100
        # credits; bursting 5 in parallel is 500 credits in a fraction of a
        # second, which crowds the 610/min Grow-plan budget.
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = {pool.submit(fetch_one, t): t for t in tickers}
            for fut in as_completed(futures):
                ticker, data = fut.result()
                if data:
                    results[ticker] = data
        return results


def _flatten(d: Dict[str, Any], prefix: str = '', sep: str = '.') -> Dict[str, Any]:
    """Module-private flatten helper — keeps ``TwelveDataIdeaScanner``
    self-contained without an SDK import. Same semantics as
    :meth:`trader.sdk.MMR._flatten_td_dict`."""
    out: Dict[str, Any] = {}
    for k, v in d.items():
        full = f'{prefix}{sep}{k}' if prefix else k
        if isinstance(v, dict):
            out.update(_flatten(v, full, sep))
        else:
            out[full] = v
    return out
