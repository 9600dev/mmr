"""Portfolio risk analysis — concentration, correlation, group budgets, and warnings."""

from dataclasses import asdict, dataclass, field
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Tuple, TypedDict  # noqa: F401

import logging
import math
import threading
import time

if TYPE_CHECKING:
    import pandas as pd


# A pair of positions is correlated over the sessions BOTH traded, and only if
# those sessions give at least this many returns. Below it the pair has no
# correlation (it is never clustered) rather than a number computed from a
# handful of points. Ten is the bar the clustering has always used; it used to
# be applied once, to a frame of the sessions EVERY position traded.
MIN_CORRELATION_RETURNS = 10

# Daily bars are keyed at the exchange's LOCAL midnight, stored in UTC: a US
# session is 04:00/05:00 UTC that day, an ASX session 13:00/14:00 UTC the day
# BEFORE. Adding this and flooring to the day recovers the session's calendar
# date for any venue whose UTC offset is in (-11h, +13h], which is every
# exchange (Honolulu -10 ... Auckland +13 in summer), and leaves a legacy
# UTC-midnight stamp on its own date.
_SESSION_DATE_SHIFT_HOURS = 13


def session_dates(index: 'pd.DatetimeIndex') -> 'pd.DatetimeIndex':
    """Calendar date of the session each daily-bar timestamp belongs to.

    ``index`` holds daily bars stamped at exchange-local midnight (tz-aware,
    or naive UTC). Returns naive midnights, comparable across venues: the US
    and the ASX bar of 2026-11-05 are 16 hours apart as instants and equal
    here. See ``_SESSION_DATE_SHIFT_HOURS`` for the range it is exact over.
    """
    import pandas as pd
    stamps = pd.DatetimeIndex(index)
    if stamps.tz is not None:
        stamps = stamps.tz_convert('UTC').tz_localize(None)
    return (stamps + pd.Timedelta(hours=_SESSION_DATE_SHIFT_HOURS)).floor('D')


def pairwise_return_correlation(closes: 'pd.DataFrame', min_returns: int) -> 'pd.DataFrame':
    """Correlation of returns for every pair of columns, over common sessions.

    ``closes`` is one column of closes per symbol indexed by session date,
    NaN where that symbol had no session. For each pair the rows where BOTH
    have a close are taken and returns are computed between consecutive such
    rows, so across one side's holiday both returns span the same interval.
    Fewer than ``min_returns`` usable returns, or a side that did not move,
    gives NaN. With identical calendars this equals
    ``closes.pct_change().dropna().corr()``.
    """
    import numpy as np
    import pandas as pd
    values = closes.to_numpy(dtype=float)
    present = np.isfinite(values)
    n = values.shape[1]
    out = np.full((n, n), np.nan)
    for i in range(n):
        for j in range(i + 1, n):
            both = present[:, i] & present[:, j]
            if int(both.sum()) < min_returns + 1:
                continue
            a, b = values[both, i], values[both, j]
            with np.errstate(divide='ignore', invalid='ignore'):
                ra, rb = a[1:] / a[:-1] - 1.0, b[1:] / b[:-1] - 1.0
            usable = np.isfinite(ra) & np.isfinite(rb)
            if int(usable.sum()) < min_returns:
                continue
            ra, rb = ra[usable], rb[usable]
            if float(ra.std()) == 0.0 or float(rb.std()) == 0.0:
                continue
            out[i, j] = out[j, i] = float(np.corrcoef(ra, rb)[0, 1])
    return pd.DataFrame(out, index=closes.columns, columns=closes.columns)


# Contracts that move with an underlying and are weighed with its symbol.
_WEIGHED_WITH_THEIR_SYMBOL = ('OPT', 'FOP', 'WAR')


class _PosRecord(TypedDict):
    """Normalized per-position record used throughout ``analyze``."""
    symbol: str
    value: float
    signed_value: float
    is_short: bool
    con_id: Optional[int]
    sec_type: Optional[str]


# What these are worth is money of nobody: only their gain is paid in their currency.
_NO_MONEY_OF_THEIR_CURRENCY = ('FUT', 'CFD', 'CASH')

# A currency is named from a thousandth of the account, and warned of from a quarter of it:
# a pair moves about a third as far in a day as a share does, and a share is warned of at 10%.
CURRENCY_SHOWN_FROM, CURRENCY_WARNED_FROM = 0.001, 0.25


def _finite(value: object) -> Optional[float]:
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) else None


def currency_exposure(positions: List[dict], cash: Any, net_liquidation: float) -> Tuple[List[dict], List[str]]:
    """What is held and owed in each currency but the account's own, the largest first, and why one is not told.

    IBKR lists no position for a currency pair (2026-12-27): a sale of AUDUSD is less AUD and more
    USD, and the cash balances are the only place that has it. Beside them stands what the holdings
    in that currency are worth, because a loan in USD under US shares is no bet against the dollar.

    ``positions``: ``marketValue`` in the account's currency. ``cash``: as ``MMR.account_cash`` has it.
    """
    balances = cash.get('currencies') if isinstance(cash, dict) else None
    if not isinstance(balances, dict):
        return [], ['the cash balances could not be read']
    base, rows, unknown = str(cash.get('base_currency') or ''), [], []
    holdings: Dict[str, float] = {}
    for p in positions:
        if p.get('secType') not in _NO_MONEY_OF_THEIR_CURRENCY:
            name = str(p.get('currency') or '')
            holdings[name] = holdings.get(name, 0.0) + float(p.get('marketValue', p.get('mktValue', 0)) or 0)
    for name in sorted({*balances, *holdings} - {base, ''}):
        said = balances.get(name) or {'cash': 0.0, 'base_value': 0.0}
        amount, value = _finite(said.get('cash')), _finite(said.get('base_value'))
        if amount is None or value is None:
            unknown.append(f'what {name} is worth, or how much of it there is, is not known')
            continue
        held = holdings.get(name, 0.0)
        if max(abs(value), abs(held)) >= CURRENCY_SHOWN_FROM * net_liquidation:
            rows.append({'currency': name, 'cash': round(amount, 2), 'cash_value': round(value, 2), 'holdings_value': round(held, 2),
                         'net_value': round(value + held, 2), 'net_pct': round((value + held) / net_liquidation, 4)})
    return sorted(rows, key=lambda row: -abs(row['net_value'])), unknown


def currency_warnings(rows: List[dict], net_liquidation: float) -> List[dict]:
    """Of the currencies that are bet on or against with money: shares in one are weighed as shares."""
    warnings = []
    for row in rows:
        same_way = row['cash_value'] * row['net_value'] > 0
        by_money = min(abs(row['cash_value']), abs(row['net_value'])) / net_liquidation if same_way else 0.0
        if by_money > CURRENCY_WARNED_FROM:
            warnings.append({'level': 'warning', 'symbols': [row['currency']], 'message': (
                f'{row["currency"]}: {"short" if row["net_value"] < 0 else "long"} {abs(row["net_pct"]):.1%} of the account in currency '
                f'(cash {row["cash"]:,.2f} {row["currency"]})')})
    return warnings


# A check that reading again would not make: there is nothing stored to read.
NO_STORED_PRICES = 'holdings have no stored daily prices'


@dataclass
class RiskReport:
    total_positions: int = 0
    net_liquidation: float = 0.0
    gross_exposure_pct: float = 0.0
    # Signed net exposure as a fraction of net liquidation. Negative means the
    # book is net short. For a fully hedged book |net_exposure_pct| ≈ 0 while
    # gross_exposure_pct may be large.
    net_exposure_pct: float = 0.0
    long_exposure_pct: float = 0.0
    short_exposure_pct: float = 0.0
    top_positions: List[dict] = field(default_factory=list)
    hhi: float = 0.0
    group_allocations: List[dict] = field(default_factory=list)
    ungrouped_symbols: List[str] = field(default_factory=list)
    correlation_clusters: List[dict] = field(default_factory=list)
    data_coverage: int = 0
    # Every currency but the account's own, with its cash and the holdings in it: a currency
    # pair is no position at IBKR, and in none of the figures above.
    currency_exposure: List[dict] = field(default_factory=list)
    warnings: List[dict] = field(default_factory=list)
    # The checks that could NOT be made and why ("group budgets: <reason>"):
    # an empty group or cluster list beside one of these is not a clean one.
    unavailable: List[str] = field(default_factory=list)
    summary: str = ''

    def to_dict(self) -> dict:
        return asdict(self)


class CorrelationHistoryCache:
    """Opt-in TTL cache for the slow-changing inputs of correlation clustering.

    Correlation clusters are computed from ~60 DAILY closes per position plus
    the universe symbol → conId map. Both change at most a few times a day,
    yet a long-lived caller (the web dashboard refreshes every 15s) re-read
    them from DuckDB on every request. This caches exactly those two inputs
    for ``ttl_seconds``; everything derived from live positions (weights,
    exposure, cluster weights, warnings) is still recomputed per call.

    Entries are per history-DB key, so a portfolio that gains a position only
    reads the new symbol. A symbol with no history is cached as "no data" for
    the same TTL. Thread-safe; loads happen under the lock, so concurrent
    requests do not stampede the database. Not used unless passed explicitly
    to :class:`PortfolioRiskAnalyzer` — the CLI/SDK default stays uncached.
    """

    def __init__(self, ttl_seconds: float = 300.0, clock: Optional[Callable[[], float]] = None):
        if not (ttl_seconds >= 0 and math.isfinite(ttl_seconds)):
            raise ValueError(f'ttl_seconds must be a finite number >= 0, got {ttl_seconds!r}')
        self.ttl_seconds = float(ttl_seconds)
        self._clock: Callable[[], float] = clock or time.monotonic
        self._lock = threading.Lock()
        self._conid_maps: Dict[str, Tuple[float, Dict[str, int]]] = {}
        self._closes: Dict[Tuple[str, str], Tuple[float, Any]] = {}

    def _fresh(self, loaded_at: float, now: float) -> bool:
        return (now - loaded_at) < self.ttl_seconds

    def symbol_to_conid(self, duckdb_path: str, loader: Callable[[], Dict[str, int]]) -> Dict[str, int]:
        with self._lock:
            now = self._clock()
            hit = self._conid_maps.get(duckdb_path)
            if hit is not None and self._fresh(hit[0], now):
                return hit[1]
            mapping = loader()
            self._conid_maps[duckdb_path] = (now, mapping)
            return mapping

    def closes(
        self,
        history_path: str,
        keys: List[str],
        loader: Callable[[List[str]], Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Close series (or None = no data) per key, loading only stale/missing keys."""
        with self._lock:
            now = self._clock()
            out: Dict[str, Any] = {}
            missing: List[str] = []
            for k in keys:
                hit = self._closes.get((history_path, k))
                if hit is not None and self._fresh(hit[0], now):
                    out[k] = hit[1]
                else:
                    missing.append(k)
            if missing:
                loaded = loader(missing)
                for k in missing:
                    value = loaded.get(k)
                    self._closes[(history_path, k)] = (now, value)
                    out[k] = value
            return out

    def clear(self) -> None:
        with self._lock:
            self._conid_maps.clear()
            self._closes.clear()


class PortfolioRiskAnalyzer:
    """Analyzes portfolio risk: concentration, correlation, group budgets."""

    def __init__(
        self,
        duckdb_path: str = '',
        history_duckdb_path: str = '',
        history_cache: Optional['CorrelationHistoryCache'] = None,
    ):
        # duckdb_path holds universes (symbol → conId); OHLCV bars live in a
        # SEPARATE history DB. Reading correlation history from the trading DB
        # returned nothing. Default history to the trading DB for back-compat.
        self._duckdb_path = duckdb_path
        self._history_duckdb_path = history_duckdb_path or duckdb_path
        # Opt-in (None = read fresh every call, the default): long-lived
        # callers such as the web dashboard pass a shared cache so the
        # daily-close history is not re-read on every page refresh.
        self._history_cache = history_cache

    def analyze(
        self,
        positions: List[dict],
        net_liquidation: float,
        group_store=None,
        *,
        groups_unavailable: str = '',
        cash: Any = None,
        cash_unavailable: str = '',
    ) -> RiskReport:
        """Build a risk report from live portfolio positions.

        Parameters
        ----------
        positions : list of dict
            Each dict has at least 'symbol', 'marketValue' (or 'mktValue').
        net_liquidation : float
            Total account net liquidation value.
        group_store : PositionGroupStore, optional
            For group allocation analysis.
        groups_unavailable : str, optional
            Why the caller has no group store to pass although one was meant.
        cash : dict, optional
            The balances of the account by currency (``MMR.account_cash``), for ``currency_exposure``.
        cash_unavailable : str, optional
            Why the caller has none to pass although they were meant.
        """
        report = RiskReport(
            total_positions=len(positions),
            net_liquidation=net_liquidation,
        )

        warnings: List[dict] = []
        unknown_currencies = [cash_unavailable] if cash_unavailable else []
        if cash is not None and net_liquidation > 0:
            report.currency_exposure, unknown_currencies = currency_exposure(positions, cash, net_liquidation)
            warnings.extend(currency_warnings(report.currency_exposure, net_liquidation))

        if not positions or net_liquidation <= 0:
            report.unavailable.extend(f'currencies: {each}' for each in unknown_currencies)
            report.warnings = warnings + [{'level': 'warning', 'message': f'NOT CHECKED - {said}', 'symbols': []} for said in report.unavailable]
            report.summary = 'No positions or account data available.' if not report.currency_exposure else f'No positions. {self._currencies_in_words(report)}'
            return report

        # Normalize position data. We preserve the *signed* market value (shorts
        # are negative) so hedged books are correctly identified, and track the
        # absolute value separately for concentration/HHI (which are gross
        # exposure measures).
        pos_data: List[_PosRecord] = []
        for p in positions:
            symbol = p.get('symbol', '')
            signed = float(p.get('marketValue', p.get('mktValue', 0)) or 0)
            pos_data.append({
                'symbol': symbol,
                'value': abs(signed),
                'signed_value': signed,
                'con_id': p.get('conId'),
                'sec_type': p.get('secType'),
                'is_short': signed < 0,
            })

        total_value = sum(p['value'] for p in pos_data)
        long_value = sum(p['value'] for p in pos_data if not p['is_short'])
        short_value = sum(p['value'] for p in pos_data if p['is_short'])
        net_signed = sum(p['signed_value'] for p in pos_data)

        if net_liquidation > 0:
            report.gross_exposure_pct = round(total_value / net_liquidation, 4)
            report.net_exposure_pct = round(net_signed / net_liquidation, 4)
            report.long_exposure_pct = round(long_value / net_liquidation, 4)
            report.short_exposure_pct = round(short_value / net_liquidation, 4)

        # Per-symbol weights. We report signed weights in top_positions so the
        # direction (long/short) is visible to the LLM, but drive concentration
        # warnings off absolute gross weight.
        weights: Dict[str, float] = {}
        signed_weights: Dict[str, float] = {}
        for p in pos_data:
            abs_pct = p['value'] / net_liquidation if net_liquidation > 0 else 0.0
            signed_pct = p['signed_value'] / net_liquidation if net_liquidation > 0 else 0.0
            weights[p['symbol']] = weights.get(p['symbol'], 0.0) + abs_pct
            signed_weights[p['symbol']] = signed_weights.get(p['symbol'], 0.0) + signed_pct

        sorted_positions = sorted(pos_data, key=lambda x: x['value'], reverse=True)
        report.top_positions = [
            {
                'symbol': p['symbol'],
                **({'conId': p['con_id']} if p['con_id'] is not None else {}),
                **({'secType': p['sec_type']} if p['sec_type'] else {}),
                'pct': round(p['value'] / net_liquidation, 4),
                'signed_pct': round(p['signed_value'] / net_liquidation, 4),
                'value': round(p['value'], 2),
                'is_short': p['is_short'],
            }
            for p in sorted_positions[:10]
        ]

        # HHI (Herfindahl-Hirschman Index) — a gross-exposure concentration
        # metric. HHI on signed weights would understate concentration for
        # hedged pairs, which is the wrong risk framing.
        if total_value > 0:
            portfolio_weights = [p['value'] / total_value for p in pos_data]
            report.hhi = round(sum(w ** 2 for w in portfolio_weights), 4)

        # Concentration warnings
        for sym, pct in weights.items():
            if pct > 0.15:
                warnings.append({
                    'level': 'critical',
                    'message': f'{sym} is {pct:.1%} of portfolio (>15%)',
                    'symbols': [sym],
                })
            elif pct > 0.10:
                warnings.append({
                    'level': 'warning',
                    'message': f'{sym} is {pct:.1%} of portfolio (>10%)',
                    'symbols': [sym],
                })

        # HHI warning
        if report.hhi > 0.15:
            warnings.append({
                'level': 'warning',
                'message': f'Portfolio concentration (HHI={report.hhi:.3f}) is high — consider diversifying',
                'symbols': [],
            })

        # Group allocations
        if groups_unavailable:
            report.unavailable.append(f'group budgets: {groups_unavailable}')
        if group_store:
            try:
                groups = group_store.list_groups()
                grouped_symbols = set()
                for group in groups:
                    group_value = sum(
                        p['value'] for p in pos_data if p['symbol'] in group.members
                    )
                    group_pct = group_value / net_liquidation if net_liquidation > 0 else 0.0
                    over_budget = (
                        group.max_allocation_pct > 0 and group_pct > group.max_allocation_pct
                    )
                    report.group_allocations.append({
                        'name': group.name,
                        'symbols': group.members,
                        'value': round(group_value, 2),
                        'pct': round(group_pct, 4),
                        'budget_pct': group.max_allocation_pct,
                        'over_budget': over_budget,
                    })
                    if over_budget:
                        warnings.append({
                            'level': 'warning',
                            'message': (
                                f'Group "{group.name}" at {group_pct:.1%} '
                                f'exceeds budget {group.max_allocation_pct:.1%}'
                            ),
                            'symbols': group.members,
                        })
                    grouped_symbols.update(group.members)

                all_symbols = {p['symbol'] for p in pos_data}
                report.ungrouped_symbols = sorted(all_symbols - grouped_symbols)
            except Exception as ex:
                # Don't silently drop over-budget warnings — a group breach is a
                # risk signal the operator needs to see.
                logging.warning('group-budget analysis failed: %s', ex, exc_info=True)
                report.unavailable.append(f'group budgets: {type(ex).__name__}: {ex}')

        # Correlation analysis.
        # We pass signed_weights through so clusters can report combined NET
        # exposure. A long AAPL + short MSFT pair may be highly correlated, but
        # it hedges risk rather than concentrating it — warn only on net.
        #
        # The history read for a position is that of the instrument HELD, by its
        # conId: the ticker can be another venue's listing. A ticker held as
        # several listings is one entry for each.
        listings: Dict[str, List[int]] = {}
        for p in pos_data:
            con_id, known = p['con_id'], listings.setdefault(p['symbol'], [])
            if con_id and con_id not in known and p['sec_type'] not in _WEIGHED_WITH_THEIR_SYMBOL:
                known.append(con_id)
        held: Dict[str, float] = {}
        held_signed: Dict[str, float] = {}
        con_ids: Dict[str, int] = {}
        for p in pos_data:
            name, con_id, own = p['symbol'], p['con_id'], listings[p['symbol']]
            if len(own) > 1 and con_id in own:
                name, own = f'{name} (conId {con_id})', [con_id]
            if len(own) == 1:
                con_ids[name] = own[0]
            held[name] = held.get(name, 0.0) + p['value'] / net_liquidation
            held_signed[name] = held_signed.get(name, 0.0) + p['signed_value'] / net_liquidation
        try:
            correlation_clusters, data_coverage = self._compute_correlations(
                list(held), held, held_signed, net_liquidation, **({'con_ids': con_ids} if con_ids else {})
            )
        except Exception as ex:
            # Clustering is advisory: the report is made without it, and says so.
            correlation_clusters, data_coverage = [], 0
            report.unavailable.append(f'correlated clusters: {type(ex).__name__}: {ex}')
        else:
            # A holding without prices is in no cluster, and no cluster read as
            # "no risk issues" with none of the holdings looked at (2026-12-23).
            if self._duckdb_path and len(held) > 1 and data_coverage < len(held):
                report.unavailable.append(
                    f'correlated clusters: {len(held) - data_coverage} of {len(held)} {NO_STORED_PRICES} '
                    f'(`mmr data download SYMBOL ... --bar-size "1 day" --days 90` stores them)')
        report.unavailable.extend(f'currencies: {each}' for each in unknown_currencies)
        report.correlation_clusters = correlation_clusters
        report.data_coverage = data_coverage

        for cluster in correlation_clusters:
            # Warn on absolute net exposure: direction-correlated and large.
            net_pct = cluster.get('net_weight_pct', cluster.get('combined_weight_pct', 0))
            if abs(net_pct) > 0.30:
                warnings.append({
                    'level': 'warning',
                    'message': (
                        f'Correlated cluster ({", ".join(cluster["symbols"])}) '
                        f'has {net_pct:+.1%} net exposure'
                    ),
                    'symbols': cluster['symbols'],
                })

        for said in report.unavailable:
            warnings.append({'level': 'warning', 'message': f'NOT CHECKED - {said}', 'symbols': []})

        report.warnings = warnings
        report.summary = self._generate_summary(report)
        return report

    def _compute_correlations(
        self,
        symbols: List[str],
        weights: Dict[str, float],
        signed_weights: Optional[Dict[str, float]] = None,
        net_liquidation: float = 0.0,
        con_ids: Optional[Dict[str, int]] = None,
    ) -> tuple:
        """Compute correlation clusters from local DuckDB history data.

        Returns (clusters, data_coverage_count). Each cluster dict carries
        ``combined_weight_pct`` (absolute, concentration view) and
        ``net_weight_pct`` (signed, true exposure after hedging). A read that
        fails is logged and raised: ``analyze`` reports it.

        Positions on different exchange calendars are compared on the session
        dates both traded (``session_dates``), pair by pair, and a pair needs
        ``MIN_CORRELATION_RETURNS`` common returns to have a correlation at
        all. Same-date returns of venues in different time zones are not
        simultaneous (the ASX session of a date closes ~15 hours before the
        US one); the figure is the conventional same-date co-movement.
        """
        signed_weights = signed_weights or weights
        if not self._duckdb_path or len(symbols) < 2:
            return [], 0

        try:
            import pandas as pd
            from trader.data.duckdb_store import DuckDBDataStore
            from trader.data.universe import UniverseAccessor

            import datetime as _dt

            # The OHLCV store is keyed by conId-as-string (falling back to
            # ticker). ``con_ids`` has the position's own; the universe
            # definitions are asked by ticker only for a symbol without one.
            # (Previously this used a nonexistent UniverseAccessor arity and an
            #  all_definitions() method that doesn't exist, plus a ds.read()
            #  call with a bogus `count=` kwarg — all three raised and were
            #  swallowed, so cluster warnings never fired.)
            def _load_symbol_to_conid() -> Dict[str, int]:
                accessor = UniverseAccessor(self._duckdb_path, '', report=True)
                mapping: Dict[str, int] = {}
                for u in accessor.get_all():
                    for sd in getattr(u, 'security_definitions', []) or []:
                        sym = getattr(sd, 'symbol', None)
                        conid = getattr(sd, 'conId', None)
                        if sym and conid:
                            mapping.setdefault(sym, conid)
                return mapping

            # Read ~60 trading days of daily closes for every position in ONE
            # query (read_many). The per-symbol read() this replaced paid a
            # DuckDB connect + scan per position: 15 positions = ~1.6s, which
            # was most of the dashboard's page time.
            def _load_closes(keys: List[str]) -> Dict[str, Optional['pd.Series']]:
                ds = DuckDBDataStore(self._history_duckdb_path, report=True)
                start = _dt.datetime.now() - _dt.timedelta(days=90)
                frames = ds.read_many(keys, start=start, bar_size='1 day')
                loaded: Dict[str, Optional['pd.Series']] = {}
                for k in keys:
                    hist = frames.get(k)
                    if hist is not None and not hist.empty and 'close' in hist.columns:
                        loaded[k] = hist['close'].tail(60)
                    else:
                        loaded[k] = None
                return loaded

            cache = self._history_cache
            symbol_to_conid = con_ids or {}
            if not all(sym in symbol_to_conid for sym in symbols):
                by_ticker = (cache.symbol_to_conid(self._duckdb_path, _load_symbol_to_conid)
                             if cache is not None else _load_symbol_to_conid())
                symbol_to_conid = {**by_ticker, **symbol_to_conid}

            key_for: Dict[str, str] = {}
            for sym in symbols:
                con_id = symbol_to_conid.get(sym)
                key_for[sym] = str(con_id) if con_id is not None else sym
            keys = list(dict.fromkeys(key_for.values()))
            if cache is not None:
                closes_by_key = cache.closes(self._history_duckdb_path, keys, _load_closes)
            else:
                closes_by_key = _load_closes(keys)

            close_series = {}
            for sym in symbols:
                series = closes_by_key.get(key_for[sym])
                if series is not None:
                    close_series[sym] = series

            data_coverage = len(close_series)
            if data_coverage < 2:
                return [], data_coverage

            # Correlate on daily RETURNS, not raw price levels. Two unrelated
            # stocks that both drift upward show high price-level correlation
            # (a spurious cluster); return correlation is the meaningful
            # co-movement measure for risk clustering.
            #
            # Align on the SESSION DATE and correlate each pair over the
            # sessions both traded. This used to be one frame of raw
            # timestamps with every incomplete row dropped: daily bars are
            # keyed at exchange-local midnight, so a US and an ASX series
            # share no timestamp at all, the frame came out empty, and one
            # ASX holding switched clustering off for every pair — including
            # two US names. (Different holidays alone only thinned it.)
            by_session = {}
            for sym, series in close_series.items():
                closes = series.dropna()
                closes = pd.Series(closes.to_numpy(dtype=float),
                                   index=session_dates(pd.DatetimeIndex(closes.index)))
                by_session[sym] = closes[~closes.index.duplicated(keep='last')]
            corr = pairwise_return_correlation(
                pd.DataFrame(by_session).sort_index(), MIN_CORRELATION_RETURNS)

            # Greedy agglomeration: cluster symbols with pairwise corr > 0.7
            clustered = set()
            clusters = []
            syms = list(close_series.keys())
            for i, s1 in enumerate(syms):
                if s1 in clustered:
                    continue
                cluster = [s1]
                for s2 in syms[i + 1:]:
                    if s2 in clustered:
                        continue
                    if s1 in corr.columns and s2 in corr.columns:
                        c = corr.loc[s1, s2]
                        if not (isinstance(c, float) and math.isnan(c)) and c > 0.7:
                            cluster.append(s2)

                if len(cluster) > 1:
                    # Compute average correlation within cluster
                    corr_vals = []
                    for ci in range(len(cluster)):
                        for cj in range(ci + 1, len(cluster)):
                            if cluster[ci] in corr.columns and cluster[cj] in corr.columns:
                                v = corr.loc[cluster[ci], cluster[cj]]
                                if isinstance(v, float) and not math.isnan(v):
                                    corr_vals.append(v)

                    avg_corr = sum(corr_vals) / len(corr_vals) if corr_vals else 0.0
                    combined_weight = sum(weights.get(s, 0) for s in cluster)
                    net_weight = sum(signed_weights.get(s, weights.get(s, 0)) for s in cluster)

                    clusters.append({
                        'symbols': cluster,
                        'avg_corr': round(avg_corr, 3),
                        'combined_weight_pct': round(combined_weight, 4),
                        'net_weight_pct': round(net_weight, 4),
                    })
                    clustered.update(cluster)

            return clusters, data_coverage

        except Exception as ex:
            # Logged with its traceback so that a genuine breakage (like the
            # API-signature bugs this replaced) can be found.
            logging.warning('correlation clustering failed: %s', ex, exc_info=True)
            raise

    @staticmethod
    def _currencies_in_words(report: RiskReport) -> str:
        shown = [f'{row["currency"]} {row["net_pct"]:+.0%}' for row in report.currency_exposure if abs(row['net_pct']) >= 0.05]
        return f'Currencies, cash and holdings together: {", ".join(shown)}.' if shown else ''

    def _generate_summary(self, report: RiskReport) -> str:
        """Generate a plain-English summary paragraph."""
        parts = []
        # Call out a hedged book explicitly: when gross is meaningfully above
        # net, the portfolio has offsetting positions and concentration numbers
        # should be read accordingly.
        if (
            report.gross_exposure_pct > 0
            and abs(report.gross_exposure_pct - abs(report.net_exposure_pct)) > 0.10
        ):
            parts.append(
                f'Portfolio has {report.total_positions} positions '
                f'with {report.gross_exposure_pct:.0%} gross / '
                f'{report.net_exposure_pct:+.0%} net exposure (hedged).'
            )
        else:
            parts.append(
                f'Portfolio has {report.total_positions} positions '
                f'with {report.gross_exposure_pct:.0%} gross exposure.'
            )

        if report.hhi > 0.15:
            parts.append(f'Concentration is high (HHI={report.hhi:.3f}).')
        elif report.hhi > 0.10:
            parts.append(f'Concentration is moderate (HHI={report.hhi:.3f}).')
        else:
            parts.append(f'Diversification is good (HHI={report.hhi:.3f}).')

        if said := self._currencies_in_words(report):
            parts.append(said)

        critical = [w for w in report.warnings if w['level'] == 'critical']
        warning_count = len([w for w in report.warnings if w['level'] == 'warning'])

        if critical:
            parts.append(f'{len(critical)} critical issue(s).')
        if warning_count:
            parts.append(f'{warning_count} warning(s).')

        if report.correlation_clusters:
            parts.append(
                f'{len(report.correlation_clusters)} correlated cluster(s) detected '
                f'({report.data_coverage}/{report.total_positions} symbols with data).'
            )

        if report.group_allocations:
            over_budget = [g for g in report.group_allocations if g['over_budget']]
            if over_budget:
                names = ', '.join(g['name'] for g in over_budget)
                parts.append(f'Groups over budget: {names}.')

        if report.unavailable:
            parts.append(f'Not checked: {", ".join(said.split(":", 1)[0] for said in report.unavailable)}.')

        if not report.warnings:
            parts.append('No risk issues detected.')

        return ' '.join(parts)
