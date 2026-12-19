# Data Sources & Schema Reference

## DuckDB Schema

There are TWO DuckDB files, named by two keys of trader.yaml:

- `history_duckdb_path` (`mmr_history.duckdb`) holds the OHLCV bars: the `tick_data` table below, and `tick_data_quarantine`.
- `duckdb_path` (`mmr.duckdb`) holds the trading data: events, proposals, position groups, universes (the `object_store` table), backtest and gauntlet records.

Open the history file to read bars. Opening `duckdb_path` for bars finds none. On a Docker install both files live in the container's volume, not on the host: read them through the helpers (`data_query`, `data_summary`), which run inside the container.

### `tick_data` Table

```sql
CREATE TABLE tick_data (
    symbol VARCHAR NOT NULL,        -- conId as string (e.g. "265598")
    date TIMESTAMP NOT NULL,        -- bar timestamp (timezone-aware)
    open DOUBLE,
    high DOUBLE,
    low DOUBLE,
    close DOUBLE,
    volume DOUBLE,
    average DOUBLE,                 -- VWAP
    bar_count INTEGER,              -- number of trades in bar
    bar_size VARCHAR,               -- e.g. "1 day", "1 min"
    what_to_show INTEGER            -- WhatToShow enum value
)
```

**Key**: a bar is identified by `(symbol, bar_size, date)`. The `symbol` field is the conId as a string. Different bar sizes for the same conId are stored in the same table with different `bar_size` values, and a write replaces by symbol, date range AND bar size. The table is deliberately unindexed (an index made the file grow without bound and no query used it).

**No unvalidated bar is written.** Every writer goes through `TickData.write()`, which refuses bars that cannot describe a real market (a high between open and close, a negative volume) and records them in `tick_data_quarantine` instead. Nothing reads the quarantine table. All-NULL placeholder rows are kept on purpose: they mean "the source had nothing for this date"; `data_query` drops them unless asked.

### `object_store` Table

Used for serialized Python objects (universes, security definitions, etc.):

```sql
CREATE TABLE object_store (
    key VARCHAR PRIMARY KEY,
    value BLOB                      -- dill-serialized Python object
)
```

## Valid Bar Sizes (BarSize Enum)

| Bar Size | String | Use Case |
|----------|--------|----------|
| 1 secs | `"1 secs"` | Ultra high-frequency |
| 5 secs | `"5 secs"` | High-frequency |
| 10 secs | `"10 secs"` | |
| 15 secs | `"15 secs"` | |
| 30 secs | `"30 secs"` | |
| 1 min | `"1 min"` | Intraday strategies (default for live) |
| 2 mins | `"2 mins"` | |
| 3 mins | `"3 mins"` | |
| 5 mins | `"5 mins"` | |
| 10 mins | `"10 mins"` | |
| 15 mins | `"15 mins"` | |
| 20 mins | `"20 mins"` | |
| 30 mins | `"30 mins"` | |
| 1 hour | `"1 hour"` | Swing trading |
| 2 hours | `"2 hours"` | |
| 3 hours | `"3 hours"` | |
| 4 hours | `"4 hours"` | |
| 8 hours | `"8 hours"` | |
| 1 day | `"1 day"` | Daily strategies, common for backtesting |
| 1 week | `"1 week"` | Weekly analysis |
| 1 month | `"1 month"` | Monthly analysis |

## Data Sources

### Massive.com

- **API key**: Set `massive_api_key` in `~/.config/mmr/trader.yaml`
- **Data**: US stocks, ETFs, indices, forex, crypto
- **Bar sizes**: All sizes supported
- **History depth**: Up to 20+ years for daily, less for intraday
- **Intraday session**: **24h** — pre-market, regular, post-market, and overnight prints all included (~860 bars/day on 1-min US equity)
- **No service needed**: Direct API calls, data stored in local DuckDB
- **CLI**: `mmr data download AAPL --bar-size "1 day" --days 365`

### TwelveData

- **API key**: Set `twelvedata_api_key` in `~/.config/mmr/trader.yaml` or `TWELVEDATA_API_KEY` env var
- **Subscription**: Grow plan or higher. Pre/post-market on intraday requires Pro+.
- **Data**: US stocks (primary), some ADRs and international names via dual listings
- **Bar sizes supported**: `1 min`, `5 mins`, `15 mins`, `30 mins`, `1 hour`, `2 hours`, `4 hours`, `1 day`, `1 week`, `1 month`. **Unsupported**: `1/5/10/15/30 secs`, `2/3/10/20 mins`, `3/8 hours`.
- **Intraday session**: **04:00 – 19:59 ET** by default (pre-market + regular + post-market, ~960 bars/day on 1-min US equity). No overnight. Controlled by `prepost=true`, which is on by default for 1/5/15/30-min; off for 1h+ (TwelveData doesn't support extended hours on coarser bars).
- **Rate limits**: cost model is per-minute credits, not per-call. Grow ≈ 610 credits/min; each `get_statistics` call ≈ 100 credits, each `time_series` or `quote` ≈ 1 credit, `get_market_movers` ≈ 1 credit.
- **Known data-quality gotcha**: specific sessions have volume reporting at ~2–7% of actual while prices and bar counts look normal. Observed on 2025-04-28, 2025-07-03, 2026-04-15 across multiple symbols — looks like an upstream feed outage TwelveData didn't re-stitch. If a strategy relies on absolute volume or volume breakouts, validate suspect days against Massive before trusting them.
- **1-minute volume is not one scale (measured 2026-12-09, NOT fixed; `docs/AUDIT_ROADMAP.md` I4)**: TwelveData's 1-minute series contains isolated bars whose volume is the day's RUNNING TOTAL up to that minute (GOOGL 2026-12-04 has eight), and IB-sourced 1-minute bars report about a tenth of consolidated volume, so one stored 1-minute series can mix two volume scales day by day. Prices are unaffected. Do not trust a 1-minute volume figure (a VWAP, a relative-volume filter) from these series without looking at it.
- **Pagination**: the backend caps each `time_series` response at 5000 bars. `TwelveDataHistoryWorker` chunks wide date ranges transparently; 1-min × 1-year ≈ 52 chunks per symbol and takes ~30–50s with extended hours enabled.
- **Service requirements**: `data_download` and `ratios`/statements work directly with just the API key; `history_twelvedata` helper uses the data_service RPC path.
- **CLI**: `mmr data download AAPL --source twelvedata --bar-size "1 min" --days 30`

### Interactive Brokers (IB)

- **Requirements**: IB Gateway running + `trader_service` or `data_service`
- **Data**: All IB-tradeable instruments
- **Bar sizes**: All sizes supported
- **History depth**: Varies by instrument and bar size (IB limits apply)
- **Sessions**: IB's 1-minute history includes the US overnight session since 23x5 trading began (2026-12-06), so series primed from IB hold overnight bars. A `--live-semantics` backtest and the live runtime both leave them out; a legacy-mode backtest replays every stored bar. Daily bars are requested regular-session (the official close); daily bars stored before 2026-11-06 are extended-hours unless re-downloaded.
- **CLI**: `mmr history ib --symbol AAPL --bar_size "1 min" --prev_days 5` (a ticker stored under more than one instrument is named as `X.EXCHANGE`, e.g. `BHP.ASX`; a bare name that is ambiguous, or in no universe, is an entry of `errors` and nothing is downloaded for it)

## Picking a source (US equities)

| Need | Use |
|---|---|
| Overnight prints / 24h coverage on 1-min | **Massive** |
| Pre/post + regular session only, no overnight | **TwelveData** (default 04:00-19:59 ET) |
| News + sentiment | **Massive** (TwelveData has no news endpoint) |
| Deep fundamentals (60+ fields: valuation, margins, MRQ bal sheet, TTM CF, share stats, dividends) | **TwelveData** |
| Quick TTM ratios (11 core fields, fast + cheap) | **Massive** |
| 10-K filing text (business, risk_factors) | **Massive** (only source) |
| Tight credit budget, bursty usage | **Massive** (no per-minute cap) |
| International equities | **IB** (`location=STK.XX.YYY`) |
| Full-market bulk snapshot scan | **Massive** (`get_snapshot_all`); TwelveData has no equivalent |
| Live ticker dashboard with bid/ask | **Either** (`watch SYM --source twelvedata` needs TD Pro+) |
| Single-symbol REST snapshot, no IB | **Either** (`snapshot --source twelvedata` skips IB; no bid/ask on REST) |
| Batch snapshots without trader_service | **TwelveData** (`snapshot-batch --source twelvedata`, 120 syms/call) |
| Forex spot rate / FX conversion | **Either** (`forex quote/convert --source twelvedata` is REST-only) |
| Forex movers list / `forex_snapshot_all` | **Massive** (TwelveData has no equivalent endpoint) |
| Movers with name+ratios enrichment | **Either** (`movers --detail --source twelvedata` skips news) |

### What TwelveData still doesn't cover

These are genuine gaps in TD's API surface — no parity is possible without
TD shipping new endpoints. Use Massive (or IB) instead:

- News articles + sentiment (`news`, `ideas --news`, `movers_detail` news column)
- 10-K SEC filing sections (`filing_section`)
- Full-market forex snapshots (`forex_snapshot_all`)
- Forex movers (`forex_movers`)
- L2 / order-book depth

## TickStorage Read Patterns

```python
from trader.container import Container
from trader.data.data_access import TickStorage
from trader.data.store import DateRange
from trader.objects import BarSize
import datetime as dt

container = Container.instance()
cfg = container.config()
storage = TickStorage(cfg['history_duckdb_path'])   # the BAR store; cfg['duckdb_path'] is the trading database and holds no bars

# Get TickData for a specific bar size
tickdata = storage.get_tickdata(BarSize.Day1)

# Read data for a conId
date_range = DateRange(
    start=dt.datetime.now() - dt.timedelta(days=30),
    end=dt.datetime.now()
)
df = tickdata.read(265598, date_range=date_range)  # 265598 = AAPL

# List available bar sizes
bar_sizes = storage.list_libraries()  # ["1 day", "1 min", ...]

# List symbols stored for a bar size
symbols = tickdata.list_symbols()  # ["265598", "4391", ...]

# Date summary for a conId
min_date, max_date = tickdata.date_summary(265598)
```

## Common ConIds

| Symbol | ConId | Description |
|--------|-------|-------------|
| AAPL | 265598 | Apple Inc. |
| AMD | 4391 | Advanced Micro Devices |
| MSFT | 272093 | Microsoft Corp. |
| NVDA | 4815747 | NVIDIA Corp. |
| GOOGL | 208813720 | Alphabet Inc. |
| AMZN | 3691937 | Amazon.com |
| META | 107113386 | Meta Platforms |
| TSLA | 76792991 | Tesla Inc. |
| SPY | 756733 | S&P 500 ETF |
| QQQ | 320227571 | Nasdaq-100 ETF |

To find a conId: `mmr --json resolve SYMBOL`

## Date Range Handling

The `DateRange` dataclass:
```python
@dataclass
class DateRange:
    start: Union[datetime, date]
    end: Union[datetime, date]
```

- Dates are stored in UTC in DuckDB
- On read, they're converted to `America/New_York` timezone
- When querying, provide naive datetimes (treated as local) or timezone-aware datetimes
