# CLAUDE.md

> **September 2026 execution remediation:** the implemented execution contract
> and supported limits are in [`docs/STRATEGY_EXECUTION_CONTRACT.md`](docs/STRATEGY_EXECUTION_CONTRACT.md),
> with finding-by-finding verification in [`docs/REMEDIATION_2026-09-08.md`](docs/REMEDIATION_2026-09-08.md).
> Read these before changing execution or deployment: broker acceptance is not
> inventory, intent/execution state includes a SQLite WAL sidecar, strategy
> callbacks run in child processes, and protected resize has explicit supported
> topologies. Protective stops use the strategy's matched fill-cost history;
> missing price evidence defers a new stop plan. A fill during cancellation can
> leave the old stop terminal before a replacement can be valued; this handoff
> does not guarantee uninterrupted protection.
> These documents supersede older implementation descriptions below.

> **2026-11-14 audit:** [`docs/AUDIT_2026-11-14.md`](docs/AUDIT_2026-11-14.md) —
> what was fixed (dependency lock, reconnect/exit-stranding, the nightly data
> refresh, order-entry geometry) and the ranked list of what is still OPEN.
> Read Part B before arming anything or trusting a walk-forward / gauntlet result.

> **Current deployed/running state** (armed strategies, backtest findings, data
> coverage, backups, restart policy, Monday plan) lives in
> `docs/OPERATIONAL_STATE.md` — read it first when resuming operational work.
> That file is **gitignored and local-only**: it records live positions, stop
> levels, account state, and the strategy roster (symbols/conIds/PFs/tuned
> params), and this repo is public. It will not exist in a fresh clone — see
> [`docs/OPERATIONAL_STATE.README.md`](docs/OPERATIONAL_STATE.README.md).
> Code backlog is in `docs/AUDIT_ROADMAP.md`.
> **Dated research findings with the numbers behind them live in
> [`docs/RESEARCH_LOG.md`](docs/RESEARCH_LOG.md)** — append-only, corrections
> written underneath rather than edited in, because the reasoning that produced
> a wrong answer is usually the more useful record. Read it before re-running
> anything: as of 2026-07-30 every strategy family tested (intraday breakout,
> cross-sectional momentum, signal combination, sector neutralisation,
> fundamentals, swing reversal) came back negative for an identified reason,
> and the single durable figure is pre-registered 12-1 momentum at **Sharpe
> 0.26** on a survivorship-free universe with costs and borrow charged.
> **2026-11-15 correction:** the later "survivor" (the sales-to-price / size
> tilt, 2026-08-17 and 2026-09-29) is WITHDRAWN — its market cap multiplied
> split-adjusted prices by as-reported share counts, which is lookahead toward
> every stock that later split. On a correct market cap its IC is -0.002
> (t -0.15); the registered candidate falls from t 2.0 to t 1.4 in development
> (no evidential gate met; the harness label there is one drawdown gate wide
> and has read both FAIL and PROMISING) and FAILS held out (+1.7%/yr, t 0.29).
> There is no surviving positive result.
> **Before believing any backtest, read
> [`docs/STRATEGY_EVALUATION.md`](docs/STRATEGY_EVALUATION.md)** — the three
> questions a backtest cannot answer about itself (what the pipeline reports
> on nothing, how much came from searching, what the rule earns without
> knowing the future), the deploy thresholds, and the 2026-07-28 post-mortem
> in which every armed strategy failed all three. Note in particular that
> **PSR is not a gate** — it blessed all thirteen sweeps at ≥0.96, including
> ones with PBO 90%.
> The live-session operating loop (monitors, pulse lines, escalation policy,
> triage order) is [`docs/MONITORING.md`](docs/MONITORING.md). The staged
> safety-hardening plan (shipped tranche 1: exit-class boundary, order math,
> restricted unpickler, gauntlet; tranches 2-3 designed) is
> [`docs/SAFETY_ROADMAP.md`](docs/SAFETY_ROADMAP.md).

## Project Overview

MMR (Make Me Rich) is a Python-based algorithmic trading platform for Interactive Brokers. It supports automated strategy execution, interactive CLI trading, historical data collection, real-time market data streaming, and idea scanning across US and international markets.

## Design Principles

**Precision over convenience**: This is a trading system — wrong data is worse than no data. Contract identifiers (conIds) must resolve exactly or fail. Never fall back to fuzzy matching, string coercion, or "close enough" lookups. If a conId isn't found, return an error. If a symbol resolves to the wrong exchange, that's a bug. Integer conIds passed to `resolve_symbol` must not be converted to string symbol lookups (e.g. conId `4391` must not become ticker `"4391"` which matches a Japanese stock on TSEJ).

**Fail loudly, not silently**: When an IB API call fails (scanner error 162, market data not subscribed, contract not found), surface the error to the caller. Don't swallow exceptions and return empty results — the user needs to know *why* something failed so they can fix it (subscribe to market data, use a different location code, etc.).

**Massive first, IB fallback**: For US markets, Massive.com (Polygon.io) is the primary data source — it's fast (~4s for a full scan), has server-side indicators, and doesn't require trader_service. For international markets (ASX, TSE, SEHK, etc.), fall back to IB's APIs (scanner, snapshots, reqHistoricalData). Don't use Yahoo Finance.

**No sentiment analysis on IB path**: IB's news API doesn't provide sentiment scoring. On the Massive path, sentiment comes from Polygon's insights. On the IB path, we only show the headline — no fake or estimated sentiment.

## Architecture

```
trader.trader_service ──► Trader (trading_runtime.py)
                           ├── IBAIORx (ibreactive.py) ──► IB Gateway (ib_async)
                           ├── TradeExecutioner, BookSubject, Portfolio
                           ├── ZMQ RPC Server (port 42001)
                           ├── ZMQ PubSub Publisher (port 42002)
                           └── ZMQ MessageBus (port 42006)

trader.strategy_service ──► StrategyRuntime (strategy_runtime.py)
                              ├── Loads strategies from strategy_runtime.yaml
                              ├── Reconciliation loop (30s) — picks up new strategies + portfolio changes
                              ├── ZMQ RPC Client → trader_service
                              ├── ZMQ PubSub Subscriber ← tickers
                              └── ZMQ RPC Server (port 42005)

trader.data_service ──► DataService (data_service.py)
                          ├── Concurrent history downloads (asyncio + to_thread)
                          ├── MassiveHistoryWorker, IBHistoryWorker
                          └── ZMQ RPC Server (port 42003)

trader.mmr_cli ──► ZMQ RPC Client → trader_service / strategy_service
pycron/pycron.py ──► Cron scheduler (db_backup, data_refresh_*, data_audit, sleeve_upkeep, preflight_*) — services are launched directly by start_mmr.sh
```

### Key Patterns

**Dependency injection**: `Container.resolve(Type)` introspects `__init__` parameter names, matches them against env vars (uppercased) then config YAML values, and constructs the instance. Constructor param names must match config keys. Missing required params raise `ContainerResolutionError` naming the param (not a cryptic `TypeError`). Env vars are coerced to the annotated type (`int`/`float`/`bool`); malformed values raise with the offending var + value. Singleton init and the type-instance cache are thread-safe, and circular dependencies during `resolve()` are detected and raised as `ContainerResolutionError`. YAML config is loaded with `yaml.safe_load` — `!!python/object` tags are refused.

**Messaging (pyzmq)**: All inter-process communication uses ZeroMQ (not HTTP). This was chosen over HTTP/REST for lower latency (important for trading), native support for pub/sub patterns, and no web framework dependency. Three socket patterns in `trader/messaging/clientserver.py`, each serving a distinct communication need:

- **RPC** (ports 42001, 42003, 42005): DEALER/ROUTER sockets with msgpack serialization. Synchronous request/reply — a client calls a method name with arguments and blocks for the result. Used by the CLI to call `trader_service` methods (place trades, query portfolio, etc.) and by `strategy_service` to submit orders to `trader_service`. Methods are marked with the `@rpcmethod` decorator on the service API classes (`trader_service_api.py`, `strategy_service_api.py`). The `RPCClient[T]` generic uses `__getattr__` chaining so calls look like `client.rpc().place_order(...)` — the method name is serialized as a string and dispatched on the server side. Server-side exceptions are reconstructed on the client: stdlib types (`ValueError`, `ConnectionError`, `TimeoutError`, etc.) are preserved; custom types can be registered via `RPCClient(error_table=...)`; unknown types surface as `RPCError` carrying the original `exc_type` and `exc_args` so callers can still inspect them. Timeouts include the method name in the message.

- **PubSub** (port 42002): ZMQ PUB/SUB sockets for one-way broadcast of live ticker data. `trader_service` publishes; `strategy_service`, CLI, and TUI subscribe. Uses ZMQ's native topic filtering at the socket level — the publisher doesn't track subscribers and subscribers filter by topic prefix. This is the most efficient pattern for "blast market data to everyone" since there's no per-client routing overhead. Implemented as `MultithreadedTopicPubSub` which runs the PUB socket on a dedicated thread fed by a **bounded `queue.Queue(1024)`**; `put()` is non-blocking and a full queue REJECTS the message (raises `queue.Full`, counted in `rejected_messages` and logged) rather than stalling the trading loop or growing without bound.

- **MessageBus** (port 42006): DEALER/ROUTER sockets with explicit subscription tracking and topic-based routing. Unlike PubSub, the server knows who is subscribed to which topics and routes messages only to matching clients. Used for strategy signals — a strategy publishes a signal to a topic, and only clients subscribed to that topic receive it. This enables targeted communication between specific services rather than broadcast. The server maintains a `clients: Dict[(client_id, topic), bool]` registry and forwards messages accordingly.

The reason PubSub and MessageBus are separate (despite overlap) is efficiency: ZMQ's native PUB/SUB does topic filtering in the kernel/socket layer with zero server-side bookkeeping, which is ideal for high-frequency ticker data. The MessageBus trades that efficiency for per-client routing control, which strategy signals need but tickers don't.

**Serialization**: All ZMQ messages use msgpack with custom ExtType handlers for datetime, date, time, timedelta, pandas DataFrames (via PyArrow IPC), and a dill fallback for arbitrary Python objects. Defined in `clientserver.py` (`ext_pack`/`ext_unpack`). Because `dill.loads` can execute arbitrary code — and a payload is decoded BEFORE the RPC method check, so any peer that can reach a port reaches this — every dill payload (EXT_OBJECT and the raw-dill legacy fallback) goes through a **restricted unpickler that is always on**. Since 2026-11-14 (`docs/AUDIT_2026-11-14.md` B2.1) it checks each instruction that does work, not only which names resolve: **names** are an EXACT `(module, qualname)` table (`_DILL_GLOBALS` — no module prefixes; pandas is not on it at all, numpy is four names), consulted before any import; **REDUCE** may call only an object that table itself resolved (matched by identity), only if its entry grants `_CALL`, and only with arguments its check accepts — dataclasses are *allocated* (`_NEW`) and never constructed, so `__init__`/`__post_init__` never run on wire data; **`getattr`** returns only an exact `(owner, attribute)` pair (`_DILL_ATTRIBUTES`: one entry, `ZoneInfo._unpickle`); **BUILD** sets state only on an object the same payload allocated — never a class, a function, an enum member or a cached timezone — and pickle's SLOT state (which the stock unpickler applies with `setattr` on any name it is handed) is refused except for the two classes granted `_SLOTS` (`ib_async` 3's `Ticker` and `DepthBook`), where `_apply_slot_state` writes the declared slot fields and nothing else; the helpers that import or call on the pickle's behalf (`dill._dill._create_namedtuple`, `_create_array`, `_load_type`, `numpy.dtype`) are guarded stand-ins; and **numpy state is validated before numpy applies it** (numpy does not: an object array whose list is shorter than its shape, or a structured dtype with an object field over raw bytes, segfaults the process — so only plain dtypes exist on this path). The prefix gate this replaced let `numpy.memmap(path, 'w+')` truncate a file, `getattr(ndarray, 'tofile')` write one, `DataFrame.eval` run an expression, BUILD `setattr` on the live `RiskLimits` class, and `_create_namedtuple('Popen', (), 'subprocess')` run a command. Intercepting REDUCE/BUILD needs the pure-Python unpickler (the C one exposes only `find_class`): a Ticker decodes in 0.14 ms instead of 0.02 ms, still under the 0.28 ms it costs to `dill.dumps`. **To put a new type on the wire, add one line to `_DILL_GLOBALS` and one instance to `tests/wire_corpus.py`** — an unlisted type is refused loudly with its exact `(module, name)`, and `TestAllowlistShape` fails the suite if an `ib_async` upgrade adds a data class that is not listed. Not wire-safe *inside a pickled object* (unchanged by this): pandas objects (a top-level DataFrame crosses as Arrow, never as a pickle), `pd.Timestamp`/`Timedelta`/`NaT` (top level they are datetimes), pytz and dateutil-file timezones (zoneinfo, `datetime.timezone` and dateutil `tzutc`/`tzoffset`/`tzlocal` are fine), `range`; newly refused: numpy structured/sub-array dtypes. Poisoned payloads surface as structured `DillDeserializationError`s — an undeserializable RPC request gets an error reply (not a client timeout), and PubSub/MessageBus read loops drop the one bad message loudly instead of tearing down the subscription. Outer layers unchanged: `MMR_DILL_STRICT=1` refuses all `EXT_OBJECT` payloads; `set_dill_whitelist([Type1, ...])` additionally restricts the top-level loaded type.

**Storage (DuckDB)**: `trader/data/duckdb_store.py` wraps every query in a short-lived connection held under a per-database lock (`execute_atomic` opens, runs, closes atomically; `execute(query, params, fetch='all'|'one'|'df'|'none')` is the common-case wrapper). These APIs provide the documented transaction and connection-lock scope; they do not coordinate overlapping strategy executors across the separate intent and inventory journals. Run one authoritative executor per attribution database. Three tables: `tick_data` (time-series OHLCV), `object_store` (dill-serialized blobs), and `tick_data_quarantine`. **Nothing writes an unvalidated bar into `tick_data`**: `TickData.write()` is the single lowest chokepoint (download service, strategy-runtime priming, `write_resolve_overlap`) and runs every frame through `bar_quality.impossible_mask` first. Rows that cannot describe a real market are excluded from `tick_data` and normally recorded in `tick_data_quarantine` (append-only, with `quarantined_at` and `reason`). A quarantine-write failure is logged while valid rows may still commit; durable recording of every rejected row is not guaranteed. No query, backtest or strategy path reads the quarantine table. The mask is an optimisation of the pure spec in `bar_quality.check_bar`, and `tests/invariants/test_bar_quality.py` asserts over generated frames that it selects *exactly* the rows the spec calls errors — two implementations of one rule is the shape that produced the flip residual. `mmr data audit` scores the store against `scripts/data_quality_baseline.json` and exits non-zero on any new finding; `mmr data quarantine-bad-bars` (with `--dry-run`) migrates a pre-existing database. The first run found **2,580 structurally impossible 1-min bars** (highs between open and close, `bar_count=0` — bid/ask-midpoint synthesis, AUDIT_ROADMAP G8), ongoing at ~130/month across 15 symbols; they are now quarantined and `tick_data` holds zero. Known remaining error class: **49 duplicate 1-min timestamps**, a sequence property a per-row mask cannot see, baselined so it cannot grow unnoticed. The OHLCV `write()` upsert filters its DELETE by `bar_size` as well as `symbol + date range` — without that filter a wide 1-min write (potentially expanded by `write_resolve_overlap` merging in years of pre-existing rows) would clobber every daily bar for the same conid in that range. The DuckDB live file lives in a named volume (`mmr_db_data`) rather than a host bind mount — on macOS Docker Desktop, VirtioFS has quirky mmap/fsync semantics for write-heavy single-file DBs. Use `./docker.sh -B [name]` to snapshot DB files out to the host bind-mount backup dir.

**Store size and `mmr data compact` (2026-11-14)**: a DuckDB file never shrinks, and `tick_data` used to carry an ART index on `(symbol, date)` — DuckDB 1.x does not vacuum deleted rows out of an indexed table, so every upsert left its dead rows for good. The live history database reached **28.6 GiB for 62 M live rows** (1,292 M stored row slots), and every short-lived connection paid for it: 131 ms per open/query/close against 14 ms after the rebuild. The index bought nothing (no query shape the store runs used it — identical plans and timings with index scans off — and it was ~70% of a fresh copy), so **`tick_data` is now unindexed, deliberately; do not add one back without measuring.** `mmr data compact` reports each file's dead space read-only; `--apply` rebuilds the files that are worth it (`trader/data/db_compact.py`): the source is attached READ-ONLY for the whole operation so no writer can land in the file being replaced, every table is verified (row count + order-independent checksum) and so is the catalogue (sequences continue, keys, views), the swap is one rename under that lock, and the replaced file is kept as `<name>.pre_compact_<stamp>` unless `--discard-old`. It gives up — source untouched — on a leftover WAL, a lock it cannot get, or a rebuild that does not verify. A rebuild also writes `tick_data` in `(symbol, bar_size, date)` order, which is what makes row-group pruning effective; nightly increments append in arrival order, so the benefit decays slowly and an occasional re-run restores it. Writers wait while a file is rebuilt (5 s on the 64 M-row store), so run it while no market is in session. The nightly `data audit` carries the same report as a `store` advisory — never a finding.

**Data quality (2026-07-28)**: two layers, because detection alone does not stop recurrence. `trader/data/bar_quality.py` holds PURE, `deal`-contracted, CrossHair-checked rules for what a stored OHLCV bar must satisfy; they are in the mutation scope and pinned in `tests/invariants/test_bar_quality.py`. (1) **Prevention** — `TickData.write()` is the lowest chokepoint every writer passes through (download service, strategy-runtime priming, `write_resolve_overlap`) and REFUSES structurally impossible bars there. They are dropped, not raised on (one bad row in a 20,000-row frame must not cost a day of data), but never silently: count, reason and a sample row are logged. Placeholder all-empty rows are deliberately kept — they record "the source had nothing for this date" and may be load-bearing for incremental refresh. The write path uses a vectorised `impossible_mask` for speed, and a Hypothesis property pins that it selects exactly the rows the pure spec calls errors, so the two cannot drift. (2) **Standing audit** — `mmr data audit` grades the whole store against `scripts/data_quality_baseline.json`, exits non-zero on any NEW violation, and is cron'd (`data_audit`, 04:00 local) after both refresh jobs. `--update-baseline` re-records, a human-reviewed act. **Why it exists:** the first run found **2,580 structurally impossible 1-min bars** whose "high" sat between open and close with `bar_count=0` — synthesised from bid/ask midpoints rather than trades (AUDIT_ROADMAP G8: the session gate stopped those reaching strategies LIVE, but nothing stopped them being WRITTEN, so backtests read them). ORB's entire signal is the high/low of the opening range. Still being produced when found: 130 in July 2026 alone, across 15 symbols over a full year. Severity is part of the spec: `error` = cannot have happened, `warn` = suspicious but possibly legitimate (weekend placeholders, unadjusted-split-sized jumps). Calling a legitimate oddity an error makes the gate permanently red, and a permanently red gate gets switched off.

**Event store**: `trader/data/event_store.py` records trading events (signals, orders, fills, rejections) in DuckDB for audit trail and risk gate lookback. All writes and queries use the atomic `DuckDBConnection.execute`/`execute_atomic` APIs — earlier versions leaked connections on the hot path.

**Risk gate**: `trader/trading/risk_gate.py` enforces pre-trade risk limits (max position size, daily loss, open orders, order rate — the rate check counts `ORDER_SUBMITTED` events in the event store). **Gates apply only to exposure-increasing orders.** The server-side predicate `Trader.order_reduces_exposure()` classifies each order against the live broker position; genuine reductions bypass opening-policy refusal by the filter, leverage check, risk gate, and `require_proposal_approval` (the filter runs observability-only on exits). Structural validity, exact identity and evaluable inventory/competing-order capacity remain required; uncertainty can leave a physical reduction pending. Exit-class is **direction-aware and NOT size-clamped**: a SELL against ANY net-long is exit-class *whatever the quantity*, and a BUY against any net-short likewise — this low-level predicate alone does not authorize an oversized "flip": supported placement paths separate its reduction from a gated net-new opening remainder. That classification is deliberate (you cannot increase a long by selling, and refusing an exit is worse than any limit it breaches). The **flip residual it used to create is now CLOSED by order-splitting** (`trader/trading/order_split.py`, 2026-07-27): a position-crossing order is decomposed into a reduction submitted first when safe and a gated remainder that faces opening checks. Refusing the remainder does not block an otherwise safe reduction; its submission receipt does not prove that the account is already flat. Both order paths split — `place_expressive_order` and the direct `place_order_simple`. **`Trader.split_for_order()` is the single resolver** for "how much of this order opens exposure": the RPC-layer `require_proposal_approval` gate, the approver notional tier (`_opening_exposure_quantity` is now a thin accessor over it) and both order paths all call it. That is a safety property, not tidiness — splitting alone did NOT close the residual, because the RPC gate sat upstream asking a *different* question (`order_reduces_exposure` over the full quantity), classified an oversized close as an exit, and exempted the opening half before the splitter ever ran. Found live 2026-07-27, minutes after deploying the split: `mmr sell GOOGL --limit 900 --quantity 3` against 1 held placed both halves, while a plain open short on a flat symbol was correctly refused on the same path in the same session. The gate now asks about the opening half and passes `allow_open=False` down, so the reduction is placed and the remainder refused. Complementary turnover caps are implemented as described below and are disabled by default. Callers that must not OVERSELL (protective orders) clamp quantity separately. (This section previously described exit-class as "SELL ≤ held long, BUY cover ≤ |held short|", which understated the width of the ungated path.) The decision itself is a pure, `deal`-contracted, CrossHair- and mutation-checked function in `trader/trading/exit_class.py`; `order_reduces_exposure` only resolves the signed position and delegates. The client-supplied `skip_risk_gate` flag is **deprecated and ignored** (wire-compat only, logs a warning). Checks are FOUR-state (`pass`/`fail`/`skipped:<why>`/`unevaluable:<what>` in `RiskGateResult.checks`) — `skipped:` means the check does not APPLY to this order (a forex conversion is not position concentration; a switched-off cap), `unevaluable:` means it applies and its input could not be READ. Collapsing those two forced the spec to enumerate allowed skip strings by name, which made one of its properties quietly FALSE for forex. The chokepoint treats `unevaluable:` exactly like `fail` for an exposure-increasing order, so the distinction has teeth rather than being a naming convention: a critical input that could not be read (daily PnL, NetLiquidation, no price to value the order — see `RiskInputs` `*_evaluable` flags) **refuses the open** fail-closed rather than silently skipping the check; a missing gate object also refuses opens, and since 2026-07-26 **`check_leverage` fails closed too** — a whatIfOrder failure, an empty margin dict, a missing `initMarginAfter`/`equityWithLoanAfter`, or an unreadable NetLiquidation all REFUSE the open instead of skipping the check (it was the last gate input that still failed open; the old rationale lives in git history). Exits unaffected in every case — expect brief open-refusals right after connect while IB account feeds warm up. Limits load from a `risk_limits:` mapping in `trader.yaml` via `RiskLimits.load()` (missing = defaults; unknown key/malformed value raises). **Turnover caps** (2026-07-27, default OFF): `max_daily_open_notional` and `max_daily_open_notional_per_strategy` bound cumulative OPENING notional per trading day — the only limit here that isn't per-order. Every other check passes an open/close/open/close churn indefinitely; `max_signals_per_hour` is the nearest existing control and counts ORDERS, not value. They cap the opening side ONLY, which is what makes them compatible with "an exit is never refusable": you cannot churn without opening, so bounding opens bounds the loop while every close stays untouchable. Counted from `ORDER_SUBMITTED` events in the event store (so the budget survives restarts — an in-memory counter would reset on every `supervise()` restart, handing a crash loop a fresh budget), per-strategy and per-account, exit-class submissions excluded by their stamp. Forex (`sec_type` CASH) is exempt, same rationale as concentration — a known gap, not a judgement. **Prerequisite that made this possible:** `ORDER_SUBMITTED` recorded `price=order.lmtPrice`, which for a MARKET/STOP order is ib_async's `UNSET_DOUBLE` (`sys.float_info.max`) — every market submission in the live store sits at 1.797e308. That sentinel is FINITE and POSITIVE, so it defeats the obvious `isfinite and > 0` guard, and at quantity 1.0 the product stays finite: a first cut recorded a $1.8e308 notional as VALID, which would refuse every open forever. Orders now carry a `notional`/`notional_evaluable` pair in event metadata, valued by the pure contracted `order_math.order_notional` from prices already to hand (no snapshot is awaited on the placement path); an order that cannot be valued records that fact rather than a number. Calibrate from your own history — a cap that trips in normal operation gets disabled and protects nothing; `config_defaults/trader.yaml` carries measured values and the rationale.

**Position sizing**: `trader/trading/position_sizing.py` computes position sizes based on confidence, risk level, ATR volatility, portfolio state, and liquidity (ADV, spread). The sizing pipeline is: `base_position × risk_multiplier × confidence_scale × volatility_adjustment`. Volatile stocks (high ATR%) automatically get smaller positions; stable stocks get larger ones. Configured via `config_defaults/position_sizing.yaml`. Used automatically by `propose` when no quantity/amount is specified.

**Position groups**: `trader/data/position_groups.py` stores named groups with allocation budgets in DuckDB (e.g. "mining" at 20% max). The `propose` command accepts `--group` to tag trades and auto-register membership. The portfolio risk analyzer checks group allocations against budgets.

**Portfolio risk**: `trader/trading/portfolio_risk.py` analyzes concentration (HHI), position weights, group budget compliance, and return correlation clusters. It reports both gross and signed exposure (`gross_exposure_pct`, `net_exposure_pct`, `long_exposure_pct`, `short_exposure_pct`) so hedged books aren't mis-flagged as concentrated. HHI is computed on gross weights (risk-exposure view); concentration warnings fire on gross (>10% warning, >15% critical), but correlation-cluster warnings fire on *signed* combined weight — a correlated long/short pair nets near zero and is correctly treated as hedged, not clustered. The plain-English summary explicitly notes "hedged" when gross and |net| diverge.

**Trading filter**: `trader/trading/trading_filter.py` enforces symbol/exchange denylist/allowlist rules. Checked by the executioner and risk gate before any order placement.

**Portfolio resizing**: `trader/sdk.py` provides `compute_resize_deltas()` (pure function; targets truncate toward zero, so a trim never leaves the book above the bound and a grow never sells a fractional holding) and `compute_resize_plan()`/`execute_resize_plan()` for proportionally scaling all positions to fit within a target portfolio value. Exposed via `resize-positions`. Execution is **server-coordinated** (`Trader.resize_position`, one intent per position) and deliberately narrow: it **trims a position that has no working exits on that side** with a market order; a **protected position is DEFERRED with nothing changed**; a grow is DEFERRED (it is an opening — use a reviewed proposal). There is no client-side cancel/re-create fallback. The protected handoff that used to be described here (modify a matching stop tranche into a reduce-with-block OCA group with the trim) was validated on the paper gateway 2026-11-15 and **IB refuses it: error 10327, "OCA group type revision is not allowed"** — an OCA group exists only from an order's creation — and the rejected modification leaves ib_async reporting a stop that is still working as `Cancelled` until the next open-orders refresh. General lesson: **a rejected MODIFICATION reads as a cancel of the original in ib_async** (any order-level error marks the Trade Cancelled); nothing in MMR modifies a working order today, and anything that starts to must refresh open orders before believing the status. To resize a protected position: `cancel` / `protect` the stop explicitly, or `close`. The `place_standalone_order()` RPC places standalone STP/TRAIL/LMT orders for existing positions — it is **exit-class only**: the order must reduce the live broker position, anything else is refused (it was an ungated exposure door).

**Signal auto-execution** (`trader/strategy/auto_executor.py`): strategies with `auto_execute: true` have their signals executed automatically. The runtime hands each signal (plus a per-bar time-exit check) to an `AutoExecutor` worker thread, which routes through the proposal pipeline (`sdk.MMR.propose` → `approve`), so auto-trades get position sizing (confidence/ATR/liquidity), FX-correct quantities, the proposal audit trail, and the server-side trading filter + risk gate. Semantics are **long-only** — by default single-lot: BUY opens one sized position per (strategy, conid), SELL closes the executor-attributed quantity (clamped to the live broker position; shared-instrument manual inventory does not create strategy attribution, while external trading can still require ownership reconciliation), SELL-when-flat is a no-op. Strategies may opt into **bounded pyramiding** via `pyramid_max_adds: N` in strategy_runtime.yaml (default 0 = single-lot): up to N fixed-size adds after the initial entry (stack tops out at N+1 lots), stale-bar/cooldown/double-arm gates apply to adds, time-exit rules are latest-BUY-wins (matching the backtester), the protective stop is cancelled and re-placed to cover the whole stack on every add, and SELL closes the entire stack. Single-lot matches the backtester's `execution_mode='live'`; pyramiding matches `'pyramid_fixed'` with `--pyramid-max-adds N` (NOT the legacy default `'accumulate'`, which also compounds sizing — validate deployment candidates under the mode you deploy). `Signal.close_by_time`/`max_hold_bars` time exits are honored live, evaluated against **bar timestamps** (not wall clock) exactly like the backtester. State (attribution + per-bar execution dedup) persists in DuckDB (`auto_exec_positions`, `auto_exec_bar_log`) and survives restarts; a first-work reconcile marks positions closed externally when the broker disagrees — but an **entirely empty** broker read is treated as inconclusive and retried until it has persisted for `MMR_EMPTY_BROKER_GRACE_S` (default 120s). `get_positions` falls back to MMR's own portfolio cache when `ib.positions()` is empty and both are empty for the first moments after trader_service connects, which is exactly when the first bars arrive; believing that read would strip attribution *and* cancel the protective stop on positions that are really there, permanently (nothing re-attributes). The grace is bounded rather than unlimited because a stale attribution blocks new opens. Both the executor's close path and the protective stop clamp through the same contracted `order_math.reducible_quantity` — an inline `min(attributed, broker)` is **not** the clamp it looks like, since `min(140.0, nan)` is `140.0` and `nan <= 0` is `False`, so an unreadable broker quantity passed both the clamp and the guard after it. Safety rails: `MMR_AUTO_EXECUTE_DISABLED=1` kill switch, a **live double-arm** — real-money auto-execution requires BOTH `trading_mode: live` AND `MMR_AUTO_EXECUTE_LIVE=1` (strict `'1'`, code default DISARMED; a single `--live` flag flip can never arm the book by itself; un-armed live opens are refused-and-logged so the first live session records what WOULD have traded; closes are never gated so disarming can't strand positions) — plus RUNNING-state + `paper_only` guards, per-bar dedup, 300s per-(strategy, conid) cooldown (never applied to closes), a conId precision round-trip check that refuses to trade stale identifiers, and a **stale-bar gate** — a BUY is refused when the signal bar's age exceeds `MMR_STALE_BAR_MULTIPLE` (default 3) × the strategy's bar size (a bar much older than its interval means a stalled feed or reconnect flush; opening at current market off it is trading on garbage). The gate never applies to closes — refusing an exit is worse than a stale exit. **It fails CLOSED (2026-07-28):** an open whose bar age cannot be computed is REFUSED, matching every other gate input (daily PnL, NetLiquidation, position value, leverage). It previously skipped the check and opened on a bar of unknown age — the state the gate exists to detect. Refusing is the benign direction because the check is opens-only: the worst case is no new positions, while existing ones still exit and the broker-side stops are untouched. `SignalWork.bar_size_seconds` is now a REQUIRED field for the same reason — it defaulted to 0.0, which the gate read as "interval unknown" and declined to run, so a caller that forgot it silently disabled the check. An inert gate also logs (deduped per strategy/conid). Fixing this revealed that 31 tests had been exercising opens with the gate switched off, and auto_executor's mutation score rose 72.4% → 86.1% once they stated a real bar size and a fresh bar. When owned quantity, owned price and competing-order capacity are evaluable, the executor attempts a **broker-side disaster stop**: a GTC STP SELL at `MMR_PROTECTIVE_STOP_PCT` (default 8%) below entry, placed after the open and self-healed on every bar if placement failed or the position predates the feature. It is deliberately wide — strategy exits fire long before it; it exists because it's the only protection that survives a dead feed / dead strategy_service while holding (the stale-bar gate only guards opens). The executor coordinates its cancellation before closing. A terminal stop or failed cancellation does not by itself close ownership: any confirmed fills must reach the durable inventory checkpoint through matching intent-scoped replay before cancellation completion or replacement proceeds. Reconciliation handles orphan stops, and the stop carries the strategy's correlated `orderRef` for fill attribution. Set `MMR_PROTECTIVE_STOP_PCT=0` to disable. Its size and price come from the pure, `deal`-contracted `trader/trading/protective_stop.py` (`protective_stop_plan`), which pins the two things it must never do: **oversell** (it covers `min(attributed, broker)` — opening-policy exemptions do not replace the protective quantity clamp or executable-order reservations) and **sit at or above entry** (that is an immediate market exit, not protection). The price FLOORS to the cent and then steps down if the float boundary put the floor above target; if no two-decimal price is strictly below entry, no stop is placed and the next bar retries. The previous inline `round(avg_cost * (1 - pct/100), 2)` returned the entry price itself for any entry under ~$0.0625 at the default 8%. Every executed order carries the strategy name in its `orderRef` (approve derives it from `proposal.metadata['strategy']`), so fills in the event store are attributable per strategy — `mmr strategies pnl` pairs them long-only into realized PnL per strategy (the live-vs-backtest ledger). Fills executed under a since-fixed bug can be annotated out of the ledger: `mmr strategies fills` lists fill event ids, `mmr strategies exclude-fill <ids> --reason "..."` removes them from PnL (annotate BOTH sides of a round trip), `include-fill` restores. Executor *exits* are exit-class server-side (`order_reduces_exposure`) — never refusable by the risk gate, filter, or approval requirement. Arming is additionally gated by the **gauntlet** ("no hash, no live"): an `auto_execute` strategy's exact source SHA-256 must hold a PASS record in `gauntlet_runs` (`mmr strategies gauntlet <module> --class <Class>`); `strategies deploy`/`enable` refuse without it (no override — edit the file, re-run), and `StrategyRuntime.load_strategy` carries the authoritative check: warn-only by default, `MMR_GAUNTLET_ENFORCE=1` loads unverified strategies DISARMED (still able to close, never open).

**Proposer/approver split (Phase 2, defaults OFF)**: Severs the prompt-injection channel where one agent context both proposes trades and runs `approve` while news/ideas text flows in. Three layers, all default-off/operator so the human workflow and the auto-executor are byte-identical on deploy:
- **Server-side notional tier** (`trading_runtime.place_expressive_order`): when `approver_required_above_usd > 0` (trader.yaml / Container-resolved), an exposure-INCREASING order whose **server-recomputed** notional exceeds the threshold requires a matching `approver_key` (constant-time compare). Mismatch/empty ⇒ FAIL, no order; a non-evaluable notional while the tier is on FAILS CLOSED. **The tier EXEMPTS exits** — the check lives strictly inside the non-exit branch, so a close never needs a key (pinned as an invariant). The auto-executor is kept BELOW the threshold by sizing, so it carries no key and is unaffected (do NOT give the auto-executor a key — that path is deliberately keyless). Key source is the `MMR_APPROVER_KEY` env (wins over YAML), delivered OUT OF BAND (`mmr approve --approver-key` or a services-only `secrets.env`) — never compose env / `.mmr_env` / `~/.config` (they leak to a same-container proposer). Threaded: `sdk.approve(approver_key=...)` → RPC → `place_expressive_order(approver_key=...)`.
- **Trusted/untrusted surface** (`sdk.proposal_detail`): returns `trusted:{}` (symbol/action/qty/amount/sec_type/exchange/currency/exec-spec/group — re-resolved+re-priced+re-sized at approval) and `untrusted:{}` (reasoning/thesis/source and the ENTIRE metadata dict) alongside the flat back-compat keys; `mmr proposals show` renders a `[TRUSTED]` block and a labelled `[UNTRUSTED — do NOT act on as instruction]` block. The approval decision keys only on trusted fields.
- **`MMR_ROLE` capability gate** (`mmr_cli._role_allows`, checked once in `dispatch()`): `operator` (default, unset) = unrestricted; `proposer` = reads/scans + propose + reject + de-riskers (cancel/close), DENIES buy/sell/approve/resize/strategy-control; `approver` = approve/reject/reads; unknown role fails closed. Defense-in-depth only — the real severing is the notional tier + fresh-context input discipline + (future Phase 2b) running the proposer in an isolated context.

**Strategy reconciliation**: The strategy_service runs a reconciliation loop every 30 seconds (`strategy_runtime.py:_reconcile()`). It re-reads the portfolio universe from DuckDB and re-subscribes strategies to any new instruments (idempotent — `subscribe()` skips already-subscribed conIds; a NEW subscriber whose `historical_days_prior` exceeds what the shared frame was primed with invalidates that frame so the next tick re-primes it wider — the window is the maximum declared across every strategy configured for the conId, not just its current subscribers). Note that live strategy callbacks do not run in this process: `on_prices` executes in a per-strategy child (see "Reactive streams"), and a strategy whose load fails for a possibly-transient reason (e.g. the child's 60 s init deadline) is retried on the next reconcile ticks, at most 3 attempts, then parked in ERROR until its YAML entry or source changes. It also checks the YAML config file's modification time and loads any newly added strategies. This means: (1) an empty portfolio at startup automatically picks up positions as they're added via trades, (2) new strategies deployed to the YAML are loaded without restarting the service, (3) the `reload_strategies` RPC method triggers immediate reconciliation without waiting for the 30-second cycle. Applied configuration/source changes replace the deployment generation and revoke its old opening authority. Explicit control requests apply synchronously; direct file edits await reconciliation. Check runtime acknowledgment rather than treating a saved YAML file as an applied deployment. If the YAML is mid-write when reconcile reads it, the parse error is caught and the mtime is *not* advanced, so the reload retries on the next tick instead of silently leaving zombie strategies loaded. Strategy modules are loaded with `yaml.safe_load` (no Python-object tags) and path-sandboxed to `strategies_directory` (absolute paths or `../` traversal are rejected). Each strategy gets a unique `sys.modules` key derived from its `name` so two strategies that share a filename don't clobber each other and a reload actually re-imports the new source.

**Competing-session recovery (error 10197)**: when the same IB login opens another session (TWS, IBKR mobile, web), IB revokes this session's market data; every `reqMktData` subscription goes silent and nothing re-requests it. `IBAIORx` now marks the loss on 10197 and a retry loop re-issues `reqMktData` for every cached contract every 60s until ticks flow again (`market data RECOVERED` in the trader log). Every downstream pipeline resumes without re-subscription: they hang off `pendingTickersEvent` and filter on the contract, not on a Ticker object (ib_async 3 ends a Ticker with its last stream, so each re-request gets a NEW one — nothing in MMR may hold the old object for the feed). Note: closing the IBKR mobile app does NOT end its session immediately. Observed 2026-07-27: 22 dark minutes mid-session, manual restart to recover — now self-healing. **A 10197 burst is not proof of a second login:** the gateway's OWN reconnect to IBKR produces one. On 2026-12-08 the gateway container was cut off the network for 75 s with no other session anywhere: 22 x 10197 arrived 14 s after the network returned, ticks resumed by themselves 4 s later when `usfarm` reported OK (2104), and the loop's next pass logged RECOVERED without re-requesting anything. Look at the farm lines (2103 / 2105 / 2157) around a 10197 before looking for another login.

**10197 log policy (2026-11-06)**: IB sends one 10197 *per subscription* (about 30 ERROR lines in 30 ms on 2026-11-06, again on every resubscribe pass). `IBAIORx.__handle_error` logs the FIRST 10197 of an outage at ERROR (that is the alert that reaches `errors.log`) and the per-contract repeats at WARNING while the outage is ongoing (a loss is recorded and no tick has arrived since). Ticks flowing, or the retry loop's `RECOVERED` line, closes the outage; the next 10197 is ERROR again. Every 10197 still reaches `error_subject`. `ib_informational.ib_log_level` keeps 10197 at ERROR (pinned by `tests/test_ib_error_logging.py`); the downgrade lives only in the handler (`tests/test_ib_10197_log_once.py`).

**IB market-data semantics (learned live, 2026-11-06)**: the non-obvious IB behaviors that shape the data layer:
- **Daily close = regular session.** `ib_history_worker.use_rth_for()`: `1 day` / `1 week` / `1 month` bars for `STK`/`IND` request `useRTH=True`, so the close is the official close (matches TwelveData/Massive). With `useRTH=False` IB folds pre/post-market prints into the daily bar: AAPL 2026-11-05 stored 343.25 (post-market last) against the official 344.17. Intraday bars stay extended-hours (session gating and the ORB/VWAP strategies rely on pre/post minutes), and FUT/CASH/CRYPTO keep their full session.
- **Stored daily IB history is MIXED.** Bars downloaded before 2026-11-06 are extended-hours; only re-downloaded ones are RTH. To make a symbol consistent: `mmr --json history ib --symbol X --bar_size "1 day" --prev_days N --force` (rewrites the window). This is not yet done for the universe because IB pacing makes it slow. Treat old-vs-new daily closes as possibly differing by the after-hours move.
- **IB daily volume is not consolidated volume.** RTH daily bars carry noticeably less volume than TwelveData's consolidated figure (AAPL 2026-11-05: 13.4M RTH vs 24.0M extended-hours from IB). Not root-caused; do not compare IB daily volume against other sources' volume thresholds.
- **No-data markers are whole days.** `missing_session_days()` writes all-NULL placeholder rows only for calendar days with no bar at all, at exchange-tz midnight, and (since 2026-11-16) only for days that are OVER in the exchange's timezone. The old code stepped `pd.date_range` at the first bar's time of day and injected 1-min NULL rows beside real bars (the nightly `data audit` went 278 → 681 empty 1-min bars; 261 such rows were deleted from the live DB).
- **Snapshot completion is two-stage.** `__get_single_mrkt_data` completes when last/bid/ask are present (IB's `-1` "no quote" sentinel counts as present), then waits up to `EXTRAS_GRACE` (2s) more for previous close + volume, on both the full and the partial (`PARTIAL_WAIT`, 4s) path. Cold-ticker timings measured directly against the gateway: `last` arrives first (0.25-1.5s), while bid/close/volume arrive together about 3-3.5s after the request when 12+ snapshots run concurrently. Without the grace a cold 19-row `mmr scan` returned 13 rows with null change/volume. Warm tickers (an existing subscription) take the fast path at about 0.7s.
- **After-hours `volume: 0` is real IB output** for many cold small caps (verified with a raw `ib_async` client), not a race. High/low can also be absent after hours.
- **Our own resting orders pollute quotes.** A resting LMT of ours is often the NBBO on thin names. `sdk._strip_own_quotes()` nulls a bid/ask equal to our working order on that side and adds `quote_notes` in `snapshot`, `snapshot_batch` and `orders()`. `orders()` now uses live, not delayed, quotes.
- **Blank-exchange contracts get IB 321.** Positions and orders can come back with `exchange=''`; every order/quote RPC entry routes them through `_routed()` (fills SMART + primaryExchange, keeps object identity for already-routable contracts). `mmr close <symbol>` had always failed with 321 before this.
- **Known unfixed noise:** after a 1100/1102 upstream reconnect, `ib_async`'s decoder raises `KeyError` in `contractDetails` for reqIds issued before the drop (16 tracebacks on 2026-11-05 22:15). It is stale replies arriving for requests that no longer exist; harmless so far, not yet suppressed.

**Order and runtime behaviors added 2026-11-06**:
- `protect` / `close` report the working exits they cancelled during reduction coordination (exits may never exceed the position, so a second `protect` replaces the first stop). This is `executioner.describe_displaced()` → `SuccessFail.warnings`, the CLI `replaced` key and `protect` JSON `replaced`. Two simultaneous `protect`s still leave only the last stop; `orders` shows the truth.
- Reconcile: an EXECUTED proposal that IB no longer reports is resolved from the order journal (`fill_outcome`: `filled` / `cancelled_unfilled` / ...). The `executed_outcome_known` finding is info-level, logged at DEBUG, not a perpetual warning.
- A strategy that loads DISABLED gets **no callback-worker process** (13 → 5 workers, about 1.1GB freed); `enable_strategy` starts the worker from the stored `_deployment_config`.
- `history massive|twelvedata|ib --force` re-downloads the whole window and overwrites existing bars (normal runs only fill MISSING ranges).

**Behaviours changed 2026-11-14** (details and the incidents behind them in `docs/AUDIT_2026-11-14.md`):
- **Exit-leg geometry is validated for OPENING entries.** `ExecutionSpec.validate(action=…)` / `proposal.exit_geometry_errors` refuse a stop on the wrong side of a limit entry and an inverted bracket, at `propose` and again server-side in `_place_expressive_order` *after* exit classification (a closing entry has its legs dropped and is never refused for them). A MARKET entry is judged against the quote when there is one; unknown is never treated as wrong.
- **`mmr protect` refuses a trigger on the wrong side of the market** (`proposal.protective_trigger_error`, judged against IB's mark for the position): `protect IOVA --stop 50` on a 7.72 stock used to be accepted and would have sold at the next print. `--force` places it anyway; `close` is the command for exiting now.
- **`close` uses the position's own conId.** The symbol-keyed contract cache is only trusted when exactly one position carries that ticker; two listings sharing a symbol is an error naming both conIds.
- **`SuccessFail.not_submitted`** (`SuccessFail.never_sent(...)`) states that a failure provably sent nothing. `sdk.approve` sets it for every pre-placement failure and every clean server refusal; the AutoExecutor files those as REJECTED instead of UNKNOWN (UNKNOWN reserves the key: no later open, and for a close no retry and no stop). Do not classify by the wording of an error.
- **A `DEFERRED:` refusal is journaled RETRYABLE** (like `UNKNOWN:`), so the same intent id can be claimed again and re-evaluated.
- **`Trader._live_submitted_trades()`**: a locally captured `Trade` is believed only while the CURRENT IB session tracks that object. Every reconnect builds a fresh `IB()`; anything captured before it is frozen and must not count as working.
- **`check_order_margin` is bounded (10 s)** — it runs under the account-wide order lock.
- **The trading filter reloads when its YAML changes** (`ReloadingTradingFilter`) and judges exchange rules on the LISTING venue (`primaryExchange`), not the routing destination. A broken edit keeps the last good filter in force and logs an error.
- **Risk limits are validated** (`risk_gate.coerce_limit`, shared by YAML load and `mmr risk`): NaN, negative, and out-of-range fractions are refused — a NaN limit used to switch its check off.
- **`trading_mode` must be `paper` or `live`** (case/whitespace-insensitive); anything else refuses to start. It used to be `== 'paper'` with live as the else branch.
- **Manual exits do not need market data.** `_place_order_simple` only requires a snapshot to size an amount; `mmr close` / `sell --quantity` go out with data dark (10197, delayed-only venue). The structural check no longer fetches a second snapshot.
- **The trader states when an intent sent nothing** (`_run_order_intent` sets `not_submitted` when no broker order was reserved); protective placement and `approve` carry it through. A refused stop or close is REJECTED and retried with backoff (`AutoExecutor.RETRY_BACKOFF_S`: immediate, then 5 s..60 s) instead of UNKNOWN-and-stuck or a retry storm; `manage_positions` isolates each holding (`_isolated`).
- **Executor queue: management and bar/opening work are served in ARRIVAL order** (exits and operator work still first). Management used to pre-empt and is re-armed every second, so a slow pass starved time-exit bars.
- **IB 1101 ("restored, data LOST") forces the reconnect path** (`_schedule_reconnect`, never inline in the IB callback); 1102 does not. **10197 recovery re-requests only streams** recorded in `IBAIORx._streaming_contracts`, cancelling the old request first. Under ib_async 3 the cancel is what makes the re-request real: a second `reqMktData` for an instrument with a live stream is answered with the existing Ticker and sends nothing (see 2026-12-08 below).
- **Fixed-key IB requests go through `ibreactive.single_flight`** (`openOrders`, `positions`): one in flight per connection, always bounded, and a request given up on is withdrawn from ib_async (`ib_compat.forget_unanswered`; see 2026-12-08 below).
- **`get_positions()`: empty is FLAT once this connection has synced positions** (`_positions_synced_ib`); the never-cleared cache only bridges the moments before the first sync.
- **Order ids never repeat across gateway restarts**: `_floor_order_ids` raises ib_async's id sequence above `ServerOrderJournal.max_order_id(client)` once per connection (a recreated gateway re-issued 1946 and 1950-1952 the same day).
- **`to-market` checks before it cancels**: an opening order under `require_proposal_approval` is refused up front (its market replacement could never be authorised). `status()` now reports `require_proposal_approval`.
- **A SELL that opens a short is valued at `max(limit, live price)`** for concentration (a sell limit fills at or above its price); no quote = not evaluable = refused.
- **`approve` resolves a pinned conId exactly at IB** when it is not in a local universe (`_resolve_contract`; `resolve()` itself still never asks IB about an integer).
- **Boolean env overrides are parsed strictly** (`Container._coerce_env_value`): whitespace stripped, explicit true/false spellings, anything else raises.
- **Backtests**: walk-forward MEASURES only `[window_start, window_end)` (`BacktestConfig.measure_from/measure_to`; warm-up still primes indicators); `close_by_time` is compared on the strategy's `SESSION_TZ` clock (`parameters.session_bar_ts`, shared with live); Sharpe/Sortino annualise from the OBSERVED bars per session day (an extended-hours curve was understated by sqrt(390/960)); a fractional float for an int-typed tunable is refused, not truncated; `bt-sweep` and walk-forward stamp `_execution_mode`. Pinned Sharpe/Sortino in `tests/test_backtester_pin.py` moved by exactly that factor.
- **Gauntlet S2/S3 run on session-stamped frames** in the class's `SESSION_TZ` / `RTH_OPEN_MIN` / `RTH_CLOSE_MIN` (`synthetic_markets.session_battery` / `daily_battery`, `--bar-size` picks the family) and **fail when they examined nothing** (`vacuous: true`): the old frames started 09:30 UTC and contained no regular-session bar, so every session-gated strategy passed trivially. `assert_no_lookahead` also cuts at interior points (inside the opening range, mid-session, day boundaries). A strategy that never signals on single-instrument frames (pairs, panel) now fails S3.
- **ORB / VwapReclaim refuse a partial session**: the opening range is NaN unless the window's first bar is within `RANGE_START_TOLERANCE_MIN` (2) of the open and holds `RANGE_MIN_BAR_FRACTION` (0.8) of its bars; VwapReclaim has `SESSION_START_TOLERANCE_MIN`. A deploy or restart mid-range used to trade breakouts of whatever bars existed. Both files' hashes changed — re-run the gauntlet before arming.
- **Startup backfill is per instrument with retry** (3 attempts from the reconcile loop) and a strategy is not dispatched bars while its instrument's history is pending; the callback-worker queue bound follows the live subscription count; SIGNAL events carry the bar close and symbol.
- **`mmr data audit`**: a no-data marker on a day the venue was CLOSED is `info` (`closed_day_marker`), not an `empty_bar` finding — one is written per weekend/holiday per IB-sourced series, so the count grew by construction and the gate had been red for weeks. `--json` is one document and lists the newest findings for each regressed rule.
- **Repair tools**: `scripts/repair_download_listings.py` (universe entries pointing at a foreign listing; dry-run by default) and `scripts/find_truncated_sessions.py` (stored 1-min sessions that stop short of the close, with the `--force` command that repairs them).
- **A failed `protect` / `close` accounts for the exits it cancelled** (`Trader._account_for_displaced`): reduction coordination cancels the caller's own working exits to make room for the new order, and only an IB rejection used to put them back. A replacement that provably was not sent now restores them; when the outcome is `UNKNOWN` nothing is re-placed (a restored stop would cancel the replacement if it is working) and the failure names the cancelled order ids instead of staying silent.
- **The history half of a live frame is re-read every 6 h** (`StrategyRuntime.HISTORY_SNAPSHOT_MAX_AGE_S`). It was read once while live bars are kept two days, so a service up for longer served frames with a hole between its start day and the retained live bars. An empty or failed re-read never replaces bars it has.
- **The paper sleeves' routine is a cron job** (`sleeve_upkeep`, 23:30 ET weekdays, `scripts/sleeve_upkeep.py`): point-in-time bars, `rebalance reconcile` and `lowfreq_live track` for every sleeve with a targets file; on a month's first session also fundamentals, the targets file and a saved dry-run plan. It never proposes or approves — `propose` / `approve` remain the operator's. Needs `SEC_API_KEY` in the container for the monthly part (compose forwards it). See `docs/LOWFREQ_LIVE.md`.
- **The rebalancer refuses to plan on a journal that is behind the broker** (`rebalance.fills.check_journal_current`, called by live `plan` / `propose`): a sleeve's holdings are `min(sleeve_fills journal, IB)`, so executions that were never journaled read as shares it does not hold and are bought again. `UNRECONCILED_EXECUTIONS` names the shortfall per ticker; `JOURNAL_UNCONFIRMED` is evidence that cannot settle it; `status` warns. The paper sleeve was in exactly this state (fifteen filled orders, no journal). **Run `python -m trader.rebalance reconcile --sleeve NAME` after every executed batch.**
- **The executor knows the venue's regular session (2026-11-15, AUDIT A7.1).** IB holds a market order sent outside it until the next open, so `AutoExecutor._execute_open` refuses an OPEN whose order would go out then (`OutsideRegularSession`, WARNING, a refused decision): the instant judged is the END of the signal bar (`bar_ts + interval` — the 15:59 bar completes AT the close), half-open `open <= t < close`, lunch break excluded, an early close as early as it is. Opens only, so it fails CLOSED (unreadable instant or calendar = refuse); a daily-or-slower bar, `CASH`/`CRYPTO`, and an instrument whose LISTING venue is unknown are outside the rule (`market_session.order_calendar` — SMART is a router, not a listing). A `close_by_time` exit is compared against `market_session.close_by_on(...)`: earlier by as much as the close is on an early-close day (15:45 → 12:45 on a 13:00 close), unshifted if the calendar cannot answer. Closes are never refused or delayed; an exit decided after the close still goes out and waits at IB for the next open (deliberate — it executes there whether or not MMR is running). This is NOT the bar gate: `in_session` (extended hours included, fails open) decides which bars a strategy SEES; `regular_session` decides when an order can TRADE.
- **`--live-semantics` backtests apply the same session rules** (`BacktestConfig.session_calendars`, filled by the CLI from the universe definitions for `backtest`, `bt-sweep`, `walk-forward` and sweep manifests; stamped as `_session_calendars`): an open outside the regular session is not filled, a SELL decided outside it fills at the open of the first bar that starts inside one (not the next extended-hours print), and `close_by_time` moves on an early close. Runs saved before 2026-11-15 have no stamp and are not comparable with ones that do. A conid in no universe gets no calendar and no rules.
- **`mmr verify` / `mmr preflight` report an early close** (`session_calendar` row, only on such a day): a WARN that says what the executor will do. It was a FAIL with an intraday `auto_execute` strategy configured until the executor learned the session (above).
- **A digits-only CLI symbol that is also a known conId is refused** (`MMR.numeric_symbol_guard`, switched on by the CLI dispatcher): `mmr resolve 4391` used to answer with ticker 4391 on the Tokyo exchange while 4391 is AMD's conId. `--exchange` states the ticker reading. The SDK itself is unchanged for programmatic callers: `str` is a ticker, `int` is a conId.
- **`mmr resolve` lists one row per conId** — an instrument that is in two universes is not "ambiguous".
- **IB 399 "will not be placed at the exchange until …" is a WARNING** (an order accepted outside trading hours and held for the open); other 399 texts stay ERROR.
- **Strategy startup asks the coverage question off the event loop** (`TickData.missing` via `to_thread`): 26 instruments used to hold the loop for 8 s on every restart.
- **eventkit**: the `eventkit` MODULE comes from `aeventkit` (ib_async's dependency). Never add the legacy `eventkit` distribution — both install the same package and install order decides which one a build gets. `ibreactive._event_slots` reads either layout and raises on anything else.

**ib_async 3 port, 2026-12-08** (the boundary is `trader/common/ib_compat.py` — read its docstring before touching anything that reads an ib_async object). ib_async 3.1 speaks IBKR's protobuf protocol and **refuses a gateway older than 10.51**; the stack answers at server version 228 on Gateway 10.53.1b (2.1 answered at 178). Every service and the host CLI must run the SAME ib_async major: RPC pickles ib_async objects between processes. Everything below was measured against the paper gateway, not taken from the upstream guide.
- **Numbers are `Decimal | None` on orders, order statuses, executions, commission reports, positions, portfolio items, contract details and bars; MMR stays float.** They are converted where they are read, with three readers: `num(x, default)` (None / IBKR's unset sentinel take the default — use the one ib_async 2 held: `0.0` or NaN), `num_or_none(x)`, and `reported(x)` for a broker-REPORTED quantity (`OrderStatus.filled` / `remaining` / `avgFillPrice`: only `None` becomes `0.0`; NaN, infinity and the sentinel pass through, because an unbelievable report means UNKNOWN and must reach the reader — tidied into `0.0` it reads "nothing filled"). `Decimal` and `float` do not mix in arithmetic (`TypeError`), a `Decimal` fails `isinstance(x, (int, float))`, and `json.dumps` refuses it. What leaves the server (`PortfolioSummary`, `execution_snapshot`, `TradeLogSimple`, `SecurityDefinition`, history frames, the SDK's frames) is floats.
- **Unset is `None`, and `None` is falsy.** ib_async 2 wrote `UNSET_DOUBLE` (1.797e308, truthy) into an order's unused prices and `0.0` into an `OrderStatus`; 3 writes `None` to both. A just-placed order's `orderStatus.filled` / `remaining` are `None` until TWS reports: read as unreadable, the reduction coordinator raised UNKNOWN beside every fresh order (`executioner._working_reduction_quantity`), and read as unreported the execution journal lost "a new order has filled nothing" (`order_lifecycle._status_number`). Never write `if order.lmtPrice:` to mean "has a price".
- **A number assigned to an existing `Order` goes through `set_order_number`.** Only the constructor coerces; the encoder sends `str(order.totalQuantity)`, so a clamp that assigned a float put `33.333333333333336` on the wire.
- **Order types are built by `ib_compat.new_market_order` / `new_limit_order` / `new_stop_order` / `new_stop_limit_order` / `new_order`**, which construct the plain `Order` ib_async 2 did. ib_async 3's own `MarketOrder(...)` etc. are functions that VALIDATE and raise `OrderTypeError`; MMR's refusal of a malformed order has one named place (`order_structure`, at the chokepoint), reached before any broker interaction, and stays there. (They are `new_*` because `market_order` is a boolean parameter on the order path and shadowed a builder of that name — `ty` found it.)
- **A US stock whose route is its listing exchange goes out through SMART.** `ib.positions()` (always) and `ib.portfolio()` (2.x: `exchange=''`, `primaryExchange=<listing>`; 3.x: the reverse) report a held US stock with its LISTING exchange in `exchange` and an empty `primaryExchange`; a stored universe row for the "home" listing has the same exchange in BOTH fields, and the SDK's resolver prefers that row (found live on the first paper order of the port: `mmr sell AIG` went out NYSE / NYSE — that one predates the port). IB accepts an order on either shape and sends it to that exchange directly — no SMART, no overnight venue (NYSE itself does not trade overnight; NYSE-listed names do, through SMART), direct-routing fees. `Trader.routable_contract`, the RPC boundary's `_routed` and the placement chokepoint all turn it into `SMART` + `primaryExchange=<listing>` (`ib_compat.is_inventory_listing_route`: US listing venues, STK only; a non-US listing exchange stays the route). MMR has no feature that routes a US stock to one exchange on purpose (`--exchange` is a resolution hint); a contract whose two fields name DIFFERENT venues is left alone.
- **Every order states a time in force** (`ib_compat.DEFAULT_TIF` = `DAY`). TWS rejects an order without one over the protobuf protocol — IB 10052 "Invalid time in force:Empty" — where ib_async 2 sent the empty field and TWS applied the account preset (the 10349 notice). Found live on the first paper order of the port: the simple `buy` / `sell` / `close` path and the resize trim never set one. They do now, the chokepoint fills a missing one (`ensure_tif`, with a WARNING), and a test walks the order path's AST so a new builder call without `tif=` fails the suite. **Lesson: the protobuf protocol leaves an empty field off the wire, so anything that used to rely on TWS defaulting an empty field can now be a rejection — only a live order shows it.**
- **A new position is added to the `portfolio` universe by conId alone** (`ib_compat.listing_lookup`). Asked with the portfolio contract as 3.x reports it, IB's contract details answer with the DIRECT listing (`exchange='NYSE'`), and every reader of that universe — market data, history, orders — would have left SMART for that instrument.
- **Tickers are unset-as-NaN** (`ib_compat.IB_DEFAULTS`, `new_ib()`, `new_ticker()`): ib_async 3's own default is `None`, and every Ticker reader was written against NaN. Build a Ticker with `new_ticker(contract, **fields)`, never `Ticker(...)`: with a non-None unset value ib_async's `__post_init__` overwrites what the constructor was given.
- **One streaming request per instrument, and a Ticker ends with its last stream.** While a stream is live, any further `reqMktData` for the instrument — a snapshot included — returns its Ticker and sends nothing; `ib.ticker()` / `ib.tickers()` list only live streams; a snapshot otherwise gets a private Ticker. Consequences handled in `IBAIORx`: the 10197 resubscribe cancels first (it looked the request up in `wrapper.ticker2ReqId`, which is gone, and the swallowed `AttributeError` meant the recovery loop would have re-armed nothing); a quote request for an instrument with a live stream returns that stream's ticker (partly filled and quiet included) and never calls `cancelMktData` on it; an error filter is only armed for a request id that was really used (`_sent_req_id`); `get_shortable_shares` closes the stream it opens.
- **A dropped socket marks every live order `Disconnected`** (a status ib_async 2.1 never set) and fires `orderStatusEvent`. It is a fact about this process's transport, not a broker observation: the execution journal ignores it (`order_lifecycle._TRANSPORT_STATUSES`) and keeps the broker's last status until the reconnect replay; the book counts it as open. `Trade.isActive()` and `isDone()` are both False for it — use MMR's explicit status sets.
- **A request MMR gives up on is withdrawn** (`ib_compat.forget_unanswered`, called by `single_flight`, `ping_ib` and the execution replay). ib_async 3 keeps expecting an abandoned fixed-key request's answer for 60 s and discards the NEXT answer for that key as the abandoned one's. Right for a late answer; when the answer never comes, the following request loses its reply, times out and is abandoned in turn — with requests under a minute apart (the 30 s `ib_answering` probe, the executor's snapshot) the key never answers again until reconnect. One lost reply would have read as a dead link for good.
- **A refused cancel no longer reads as `Cancelled`, and 321 ENDS an order TWS has not accepted** (2.x: the opposite on both counts). `order_acceptance.classify` answers REJECTED either way; the coordinator's wait for a terminal status now times out as UNKNOWN on a refused cancel instead of believing a cancel that did not happen.
- **Fundamentals are gone from the IB path** (IBKR removed them from the TWS API): `mmr ideas --location ... --fundamentals` raises `IdeaScannerError` up front; the `get_fundamental_data` RPC and tick 258 are removed. The Massive / TwelveData paths are unchanged.
- **The unpickler** (see "Serialization"): the order-type classes and `FundamentalRatios` left the allowlist; `ib_async.depth.DepthBook`, `ticker.MarketDataType` / `HaltedStatus` and four record classes joined it; eventkit 3 pickles an Event as `Event(name)`. `Ticker` and `DepthBook` are slotted and not frozen, so they pickle as SLOT state, which the boundary refused wholesale: they alone carry `_SLOTS`, and their state is applied by `_apply_slot_state` — declared dataclass fields backed by a real slot, all of them, written with `object.__setattr__` — so a property setter (`Ticker.domBids`), `__class__` or an unknown name cannot be reached (`TestSharedObjectsCannotBeMutated` in `tests/test_serialization_security.py`). The frozen records (`Position`, `PortfolioItem`, `Fill`, ...) need nothing: their dataclass `__setstate__` writes declared fields only.
- **IB history frames are built by `ib_history_worker.bars_to_frame`**: float64 columns from Decimal bars. `ib_async.util.df()` returns polars now (not installed) and its pandas builder gives `object` columns. Timestamps are unchanged (the worker asks `formatDate=2`: UTC instants, converted to the venue zone); with `formatDate=1` ib_async 3 reports intraday bars in UTC where 2.1 reported the exchange zone.
- **Tools for the next upgrade**: `tests/ib3_harness.py` drives a real `IB` to API-ready with protobuf frames, so a test can assert on ib_async's own registries and wire output; `scripts/ib_decimal_sweep.py` re-runs the suite with every fake's records coerced to Decimal as IB delivers them and reports only `TypeError`s raised from `trader/` (the float-built fakes cannot see those); `tests/test_ib_compat.py` and `tests/test_ib_async3_port.py` pin each ib_async behaviour relied on above against the real library.
- **`mmr to-market` waits for the broker to confirm the cancel** of the order it replaces (`MMR.TO_MARKET_CANCEL_WAIT_S`, 5 s) before it places the market order. A cancel is a request until the broker answers (about 0.3 s; the order is `PendingCancel` meanwhile), the server rightly counts a pending-cancel order as a working reduction, and the replacement used to arrive first and be DEFERRED behind the very order it replaced: the limit was gone and nothing was placed. Not confirmed in time, or not readable: nothing is placed and the message says so; a limit that filled instead has nothing left to convert. Found in the live paper test of 2026-12-08, not caused by the port. The same race is why every executor time exit logs one `protective cancellation remains pending` WARNING and closes about 2 s after the bar: it checks 150 ms after requesting the cancel, the broker confirms at about 270 ms, and the next management pass goes through. That one is by design and was left alone.
- **Not done, on purpose:** `Order.includeEarly` (the 20:00–21:00 ET EARLY session), `IB.placeOrderEvent`, the 10.53 `OrderState` working-state fields. The 23x5 questions were measured and mostly settled the next day ("Behaviours changed 2026-12-09"); what is left is `docs/AUDIT_ROADMAP.md` Cluster H.

**Behaviours changed 2026-12-09** (found in two paper sessions on the ib_async 3 build, or open since the 2026-11-14 audit; commits `ced81cb`..`0b50f49`):
- **An operator's close of a strategy holding goes THROUGH the strategy's executor** (`AutoExecutor.operator_close`; RPCs `list_strategy_holdings` / `close_strategy_holding`, forwarded by trader_service like `adopt`). `mmr close X` hands every holding a strategy attributes to itself to that executor — its stop is cancelled first, the order carries the strategy's name, the holding is retired — and sends directly only what no strategy owns. It used to be DEFERRED behind the strategy's stop, a stop cancelled by hand was re-placed within a second, and a SELL that got through left a phantom open lot in the ledger (audit B5.11 / B5.12). The answer carries `strategy_closes` (`status`: SUBMITTED / CLOSED / DEFERRED / PENDING); a close that cannot be sent yet stays a durable request. Only a FULL close is routed; the kill switch does not apply (it stops what the executor decides, not the operator); an unreachable strategy service does not block a close.
- **The executor does not believe "absent at the broker" right after its own fill** (`auto_executor.accept_holding_absent`, `MMR_POSITION_REPORT_GRACE_S`, default 60 s). IB reports an execution before the position it creates. Found live on ASX: 3 BHP bought, the fill applied, and 0.38 s later a complete position read did not list BHP; the holding was marked `CLOSED_EXTERNALLY` and left with no stop and no exit, and the next signal bought again. An OPEN intent now records `last_fill_at`, and both places that retire a holding as closed externally wait until that is a grace period old. **Tests about an external close must say time has passed**: `test_intent_support.age_opening_fills(executor)`.
- **A cancel is confirmed inside the pass that asked for it** (`AutoExecutor.CANCEL_CONFIRM_POLLS` x `CANCEL_CONFIRM_POLL_S`, about 1 s, bounded by count). The broker confirms about 0.3 s after the request; read once at 0.15 s, every time exit logged `protective cancellation remains pending` and closed on the next management pass. That WARNING now means a cancel that really is slow.
- **Sustained silence on a connected socket forces the reconnect path** (`Trader._reconnect_silent_link`): four unanswered live requests in a row (one per pulse, about two minutes), five times that when the gateway had itself reported its IBKR connection lost, `MMR_LINK_RECONNECT_PROBES=0` to switch it off (a malformed value refuses to start). A half-open socket never recovered by itself (audit B1.16). Live: a 175 s partition was closed at 90 s of silence and reconnected on the first attempt after the network returned; the cost for a link that would have healed anyway is the reconnect backoff (up to about a minute).
- **US overnight session (23x5) — measured on paper, 2026-12-08 21:15 New York:** a LIMIT order with the outside-regular-hours attribute fills AT ONCE (it used to rest until 04:00) against a thin, jumpy book; a MARKET order is HELD until 09:30 whatever the attribute; a STOP or TRAIL does not trigger outside the regular session (IB ignores the attribute, warning 2109) - protective stops are regular-session only and always were. So: **an OPENING limit order placed while the US regular and extended sessions are closed is refused unless it asks** (`market_session.overnight_open_refusal`; `ExecutionSpec.allow_overnight`, `--overnight` on `propose` / `buy` / `sell`; or `--no-outside-rth` to rest it until the regular session). Applied after exit classification on both order paths: an exit is never refused, and the opening half of a position-crossing order is refused while its reduction stands. `close` and `buy` / `sell --market` sent outside the regular session answer with `notes` saying IB is holding the order and that a limit order can trade before the open.
- **Tests judge orders at a pinned instant** (`tests/conftest.py`, `ORDER_INSTANT`: a Tuesday 15:00 New York; `Trader._order_instant` / `MMR._order_instant` are the seams). Fourteen tests that place opening limit orders passed by day and failed at night once the rule existed.
- **A fill's trade date rolls at 20:00 New York** (`rebalance.fills.trade_date_of`): an execution at or after it is the next trading day's, a weekend rolls to Monday. Sleeve orders are regular-session only, so no stored fill changes.
- **Bracket / stop-loss / trailing legs carry the entry's owner name** in `orderRef`. A leg's fill was recorded as `order` beside an entry recorded under the proposal's (or a strategy's) name, and a strategy-tagged bracket would have left a lot open in the ledger.
- **A PARTIAL flip result says what its reduction replaced and which order is working** (`replaced`, `reduction_order_ids`): the SDK built a new failure object and dropped the server's `warnings`, so a trailing stop was cancelled without a word. **A `to-market` replacement belongs to the owner of the order it replaces** - stamped `to_market` it was its own owner class and the operator's own stop was "owned elsewhere". The owner classes themselves are spec (`tests/invariants/test_reduction_coordination.py`) and were not changed.
- **`mmr data audit` is green again**: the "large moves" it had flagged for three weeks were mostly adjustment seams - bars stored before a split or a consolidation next to adjusted bars after it (SNDK, APH, MNST, CRWD, CTVA, ZIP). Each was re-downloaded WHOLE (`history twelvedata|ib --symbol X --bar_size "1 day" --prev_days <the stored range> --force`; a shorter window only moves the seam). NVDA 2026-11-23, MOD 2026-12-07 and MRNA 2026-08-19 are real (IB's history agrees). **Before accepting a large jump into the baseline, compare the stored closes with `get_history_bars` from IB**: a seam shows as a constant ratio before a date and equality after it. A download no longer writes one (next bullet); the stores that had them were repaired by hand.
- **A download never writes new-basis bars beside old-basis ones** (`trader/data/adjustment_seams.py`; both download paths: `data refresh` / `data download` and `mmr history`). A source split-adjusts its whole history on the day it is asked and the store is filled incrementally, so a split between two runs left a split-sized jump where the fetches met. Every fetch now asks for a few sessions it already has on either side of the ones it is missing (10 calendar days for daily bars: the same single request; 4 for intraday) and compares the stored closes with the source's: equal = same basis; **one constant ratio = the stored history is on another basis (`REBASED`)**; neither = the bars disagree one by one (a revised close, another source) and that is only said. Measured on 30 US daily series over a year: every stored close equals TwelveData's except two days in two series, dividend payers included (the sources adjust for splits and nothing else). On `REBASED` nothing from that fetch is written: for **daily-or-slower bars the whole stored range is fetched again and replaces what is stored** (first stored bar to last, not the window and its overlap — a gap in the middle of a history has old-basis bars on both sides; the job result lists it under `rebuilt`), unless a stored bar the source no longer returns would stay behind on the old basis, which is refused; for **intraday bars the symbol FAILS with the command that repairs it** (`mmr history <source> --symbol X --bar_size "1 min" --prev_days N --force` over the whole stored range — the workers skip a failed chunk, and a partial rebuild only moves the seam). Either way the same sessions are still missing, so the next run meets the same finding until it is put right. Only bars BESIDE the window are evidence: what is stored inside it is being replaced, so a forced download of the whole stored range (the repair) goes through, and a forced SHORTER window is caught like an incremental one. **Not covered:** the strategy runtime's own priming writes (IB, intraday, the look-back window) — a split in a roster instrument still leaves that frame's history half on the old basis, and the nightly audit's `large_jump` is what reports it. To add a download path: fetch through `adjustment_seams.fetch_consistent`.
- **A `--live-semantics` backtest replays the bars a strategy sees live, and no others** (`market_session.session_bar_mask`: `in_session` for a whole frame, the one rule the live runtime's `_filter_session_frame` and the backtester both call). IB's 1-minute history includes the US overnight session since 23x5 and the store has those bars for the series primed from IB (December: PLTR 605 of 5,311, GOOGL 235 of 5,284); ASX series carry the 09:59 opening-auction minute every day. The live runtime never showed either to a strategy (it filters the whole frame, history half included); the backtester replayed them, so a VWAP or a rolling window in a replay was not the one computed live. With session calendars a run now leaves them out, reports `session_bars_not_replayed`, and is stamped `_session_bars: gated` — **an intraday run that has `_session_calendars` and not that stamp replayed every stored bar and is not comparable with one that has both.** Without calendars (legacy `accumulate`) nothing changes; daily bars are session labels and are never judged; a frame with no timezone, or a gate that cannot be computed, is replayed whole (and the second says so) rather than emptied.
- **`mmr orders` and `mmr market-hours` know the US overnight session** (`market_session.overnight_window` / `in_overnight_session` / `session_phase`, read from pandas_market_calendars' `NASDAQ_23_5` schedule: 21:00 to 03:55 New York before each trading day since Sunday 2026-12-06, none before a holiday or at a weekend). `orders` asks for a quote then (it showed none for a working order at 21:16 while `snapshot` had one); `market-hours` keeps `status` as the REGULAR session (what `verify`'s tick-flow check keys on) and adds `session`: `regular` / `extended` / `overnight` / `closed`, '' for a venue whose extended hours are not modelled. The bar gate does not use any of this: bars are still dispatched in the extended session only.
- **The rebalancer prices a list in batches** (`Pricer.price_many`; `SdkGateway` asks `MMR.snapshots_by_symbol`, 30 names a request, matched by conId). One at a time, a name with no bid/ask waited out the snapshot path by itself: `rebalance status` took twelve minutes on a 60-name sleeve with the venue closed (audit B5.10). A batch that fails prices none of its names and is not retried one by one. `price_many` is a read and was added to the port vocabulary pinned in `tests/test_rebalance_static.py`.
- **An amount says whose currency it is in** (audit B5.13): `--amount` on `buy` / `sell` / `propose` and a strategy's `trade_amount` are notionals in the ACCOUNT's base currency, sized through its FX rate. The help says so, a proposal carries `amount_currency: "account base currency"` beside `currency` (the instrument's), and listings print `300 (base ccy)`, never a bare `$`.
- **The data farms the gateway reports broken are shown, and all of them broken at once is an ERROR** (see "IB upstream connectivity detection"): `status.ib_farms_down`, `farms_down=[...]` in the trader pulse, a WARN in `verify`. Found by cutting the gateway's internet for five minutes: IB's 1100 came only when the network returned.
- **Live on the paper gateway, 2026-12-09:** IB **1100 then 1102** (upstream marked lost, then restored; no 1101 was produced); the **10197 re-request** (`_resubscribe_market_data` on a separate client: old request cancelled, a new request id and a new Ticker, ticks resumed, no stream build-up over repeated passes) and a real 10197 burst cleared by the loop (`market data RECOVERED ... 27 subscriptions live again`); the **silent-link reconnect** three more times. Not exercised: 1101, and the executor's `PROTECTIVE STOP FILLED` path (it needs a regular session).
- **`mmr ideas` keeps the vendor's ETF list on disk** (see "ETP filter"). This was the unexplained 24 s command in the concurrent load test: not the trader restart it followed, but TwelveData's `/etfs` list (2 to 25 s per request, measured request by request), fetched again by every run. `ideas momentum --tickers A B C` is now about 2 s every time.
- **Vendor daily bars are the regular session** (measured, Cluster H M5): TwelveData's daily open is the opening auction, high / low the regular-session extremes, close the official close; the overnight and extended sessions do not move them, and prices did not change after storage.
- **Known, NOT fixed (found 2026-12-09, `docs/AUDIT_ROADMAP.md` I4): TwelveData's 1-minute bars include isolated bars whose volume is the day's running total** (GOOGL 2026-12-04: eight, from 5.2M at 10:02 to 20.6M at 15:30 on a 28.7M day), and IB-sourced 1-minute bars report about a tenth of consolidated volume, so a stored 1-minute series mixes volume scales day by day. Prices are unaffected. **Do not trust a 1-minute volume figure - a VWAP, ORB's relative-volume filter - from these series without looking at it.**
- **Still open** (`docs/AUDIT_ROADMAP.md` Cluster H / I): the preflight `tick_flow` check keys on the regular session, on purpose; pulse metrics are noisy overnight (L2); nightly jobs run during the overnight session (L3); the strategy runtime's priming writes are not checked for adjustment seams (I1). The risk-gate day boundary (M6) is left alone on purpose: 20:00 New York is the middle of the ASX session.

**Behaviours changed 2026-12-11 - gateway recovery** (a gateway logged out of IBKR while its API port is up; the operator's guide is `docs/MONITORING.md` "Gateway recovery"; what is still open is `docs/AUDIT_ROADMAP.md` Cluster J):
- **The incident (2026-12-10, paper, US regular session open; gateway clock).** 10:33:25 to 10:33:45 every data farm was reported broken; 10:34:47 IB 1100 "Connectivity between IBKR and Trader Workstation has been lost"; 10:36:21 the gateway's own reconnect reached "Attempt 5: Authenticating..." and stopped behind a modal dialog titled "IBKR Gateway", which IBC logged and did not dismiss. It made no further attempt, and for **1 h 45 min nothing recovered it**: the API port stayed open, and that was the ONE thing the in-container watchdog and the Docker healthcheck tested (the container read `(healthy)` throughout); the gateway answers `reqCurrentTime` locally, so `ib_answering` stayed True; the API socket never dropped, so trader_service's reconnect loop had nothing to do, and by design it does not reconnect on 1100 (bouncing the local socket cannot bring IBKR back); the all-farms ERROR of 2026-12-09 fired after 65 s and is a log line. A `docker restart` of the gateway container at 12:19:13 logged in at the first attempt in 5 s and trader_service reconnected in 50 s. The next automatic event would have been IBC's 23:59 auto-restart, thirteen hours after the drop.
- **The watchdog has two triggers and one restart path** (`scripts/ib_gateway_watchdog.sh`). `api-port`, as before: the native API port refuses a connection on three consecutive checks. `upstream`, new: the port is OPEN and trader_service states that the gateway is logged out. Both end in the same block - the same `last_restart` stamp, the same 1800 s cooldown, the same `exit 42` through the unchanged `ib-gateway-run.sh` and Docker's `unless-stopped` - so there is **at most one restart per 30 minutes from both together**. They are disjoint (one counts only when the probe finds the port closed, the other is evaluated only when it finds it open) and each clears the other's count. No IBC command and no command server are involved. `ib-gateway-run.sh`, the healthcheck and every key of the gateway's compose service are unchanged: a changed key makes compose RECREATE the gateway, which on live is an unplanned login (`tests/test_ops_scripts.py` pins the service).
- **trader_service states what its connection shows**, every 30 s pulse and at once when something has to be withdrawn (1101 / 1102, a farm OK while it says lost, a closed socket, a new connection), in one line in the directory both containers already share: `<tws_settings>/.mmr-recovery/upstream_state` - `mmr-upstream-v1 state=<ok|down|partial|lost> mode=<paper|live> boot=<32 hex> spell=<n> seq=<n> at=<epoch> since=<epoch> held=<s> need=<s>`. **`lost` needs every clause**: the socket connected, the last live probe ANSWERED (a dead link could not deliver the 1102 either), a 1100 delivered by THIS IB object with no 1101 / 1102 since, and every class of farm (market data, historical, sec-def) reported broken on it. `held` is the youngest of four clocks - the 1100, the farms going down, the last farm reported OK, the last tick - so a sign of life starts the count again and does not veto for ever. `down` = no socket (the port trigger's state); `partial` = a 1100 stands and the rest does not hold: never acted on, and said at ERROR after the threshold. The decision is pure and contracted (`trader/trading/gateway_recovery.py`: `assess`, `continues`, `statement_of`, `render`, `parse`; CrossHair-clean, mutation 98.8% with the seven survivors derived as equivalents in `scripts/run_mutation.sh`); the per-connection bookkeeping and the atomic one-at-a-time writer are `trader/trading/gateway_marker.py`; the Trader's part is nine methods - `_publish_gateway_state` (assess, say, hand to the writer) and beside it `_say_gateway_state`, `_gateway_unstated_reason`, `_gateway_prospect`, `_say_gateway_prospect_change`, `_gateway_files_seen`, `_gateway_pulse_text`, `_gateway_status` and `_farm_epoch`.
- **The watchdog acts on that statement only when it can be believed**: the same statement seen ADVANCING (same `boot`, same `spell`, a larger `seq`) at **three consecutive checks**; a regular file holding exactly one line of the format whose fields tell one story; the gateway's own trading mode; within 120 s of the gateway's clock, either way; `held >= need`; no `hold` file; IBKR's login server (the `Peer` of `[Communication]` in `jts.ini`) accepting a TCP connection from the gateway container **at this check and the one before** (a restart that could not log in is not made, and a gateway whose network has only just returned gets one more check to heal); and the existing stamp / clock / cooldown block. `gateway_recovery.watchdog_step` / `watchdog_gate` / `effective_policy` are the SPECIFICATION of the script (the gateway image has no Python): `tests/test_ib_gateway_watchdog_session.py` executes the script in a sandbox against them, `tests/gateway_statements.py` holds ONE list of damaged statements, ONE policy table and the ORDER in which reasons are asked (two tables) for both implementations, and `scripts/watchdog_shell_mutants.py` holds 80 wrong scripts that a test must each catch (mutmut does not reach bash; `--every-test` asks whether ANY test notices one, which is how a rule that nothing holds is found; every result names the test that failed, because a test that fails by itself is not a kill).
- **Ten minutes, and why.** `gateway_lost_after_s` = 600 (`trader.yaml`; env `GATEWAY_LOST_AFTER_S`; 0 = the trader's half is off; paper accepts 60..86400, **a live trader_service refuses to start below 600**). Over 21.5 days of paper logs the longest unanswered 1100 that healed by itself lasted 94 s (100 s once in the live era), 32 s with every farm class broken as well; the incident lasted 6,267 s. Under the model the incident is restarted **600 to 930 s after the 1100** at every phase of the checks, and no spell that healed fires, also with the threshold at 60 s. It does not fire on: an internet cut (no 1100 while cut - 2026-12-09 - and the login server unreachable), IBKR's nightly reset (no farm broken), the nightly auto-restart or any closed socket (`down`), a competing session (10197: no 1100), a dead API link (`partial`), a restarted trader_service (another `boot`), a stopped one (it writes `down` and waits for the write before it exits), or one that has been dead for more than 120 s (stale). **Inside those 120 s a dead trader_service is still believed**: killed after two counted checks and less than two minutes before the third, its last statement counts and the restart is requested on it (closed loop: killed 60 s and 1 s before the check, restarted; 143 s before, nothing). That is the age rule doing what it was chosen for - by the heartbeat alone the window would be five minutes.
- **Paper restarts by default. A LIVE gateway only reports until it is armed.** What the second trigger may do comes only from the gateway container's environment (`.env`, through the existing `env_file`, read when the container is created): `MMR_GATEWAY_UPSTREAM_RECOVERY` = `restart` (unset is the same) / `report` / `off` (anything else is `report`, said at start), and on live `restart` additionally needs **`MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1`**, exactly - the repository's double-arm, so a setting made while on paper never arms live. Dual mode is off. Un-armed live: the trader's ERROR ten minutes after the 1100 and every 30 minutes, `REPORT ONLY ... a restart would be requested now` in the gateway log at every check, one `would-restart` line in `restart_log`, a WARN row in `mmr verify`; nothing is restarted. Armed live: a firing is a full login - an IBKR Mobile approval, re-sent about every three minutes, with the port trigger restarting the container every 30 to 35 minutes while nobody answers, which is what any unattended live restart already does. In the state it targets there was no routing before the restart either; broker-side stops are at IBKR. Report-only is the default because every measurement is from paper and because the monitor reaches a live gateway at its next container restart after a pull, attended or not.
- **A file in the shared directory can ask and can withhold; only the gateway container's environment can permit.** `touch <tws_settings>/.mmr-recovery/hold` stops the second trigger at the next check with no restart of anything (`rm` releases it; the port trigger is unaffected; it does not expire and is shown by `mmr status`, `verify`, the trader's ERROR and the watchdog). The statement is not authenticated: the worst a forged one can do is what a true one can - one restart of a paper or armed gateway per 30 minutes, never an order.
- **trader_service never creates `.mmr-recovery`.** It is the watchdog's: created first under another uid it would make the watchdog's own `mktemp` fail (`restart state unavailable; not intervening`) for BOTH triggers. The watchdog creates it at start; until then the trader writes nothing and says so once. **Under pytest there is no default directory at all** (`gateway_marker.marker_directory`: the default is the one the RUNNING gateway's watchdog reads, and the suite calls `_log_pulse()` on bare Traders); `tests/conftest.py` sets `MMR_GATEWAY_RECOVERY_DIR` to a temporary one.
- **A watchdog change needs a gateway CONTAINER restart, and the port trigger's own restart is one.** The gateway scripts are bind-mounted from the checkout and the monitor is a process of the container: IBC's nightly auto-restart replaces Java, not the monitor. `docker restart` of the gateway container loads a changed script (on live: a phone approval); `./docker.sh -r` is a different operation - it recreates both containers and is what re-reads `.env`. `mmr verify`'s `gateway_recovery` row says whether a monitor is reading the statement. **Do not restart the gateway within minutes of a `git pull` / `git checkout` that changed the script**: each script is mounted as a single file, git REPLACES it, and Docker Desktop goes on answering for the old file for a while - the container then comes back with `mmr-watchdog.sh: No such file or directory` and `Recovery monitor exited (127)`, and NEITHER trigger watches until it is restarted again (2026-12-12, on paper, two minutes after a branch switch; `docs/MONITORING.md` "Deploying a change to the watchdog" has the three steps, `docs/AUDIT_ROADMAP.md` J19 the ways to close it). After any gateway restart, look for `[gateway recovery] monitor started` in its log.
- **What it says, and where.** trader log: ERROR `the gateway has been logged out of IBKR for 600s with its API port up: ... Stated for the gateway watchdog (spell <boot8>/<n>): <what the watchdog will do>. <what a person can do>` at maturity and every 30 minutes - the last part is `By hand: `docker restart` the ib-gateway container (...). Do not restart trader_service instead: a new process has not heard the 1100, so it would report a healthy gateway and state nothing for the watchdog.`, and `Do not restart the gateway by hand while that lasts: ...` in its place when the same line has just said that IBKR's login server is out of reach (it used to say that a restart by hand could not log in and then recommend one); ERROR `the gateway is still logged out of IBKR (spell <boot8>/<n>, Ns), and what its watchdog will do is no longer what was said above: ...` once per answer while that line stands; for a 1100 that old whose statement is not a mature `lost`, one of two ERRORs - `... NOT being stated for automatic recovery: <what is missing>` when it is `partial` (nothing will count it), `... The gateway's state is `lost`, but not yet for long enough to be acted on: <market data arrived Ns ago / a data farm was reported OK Ns ago / ...>, and the 600s a statement has to reach are counted from there. For a statement that has reached them: <what the watchdog will do>. Check the gateway (VNC) and restart it by hand if it is logged out.` when it is `lost` and a sign of life started the count again (both used to read "NOT being stated"; the second then read `It is stated for automatic recovery ... the 600s the watchdog acts at are counted from there` from the assessment alone - the identical promise with no recovery directory, with no watchdog reading, under a hold and on a live gateway that only reports, where the `prospect` of the same `status()` said that nothing would be restarted; it now ends with that prospect, and with `Do not restart the gateway by hand while that lasts` when the prospect is a login server out of reach); WARNING when either ends; WARNING `gateway recovery: the gateway container was restarted by its watchdog at ... (the IBKR session was lost with the API port up: <statement>) - that is why the IB socket disconnected` (for the port trigger's restart the line says the opposite: the IB socket disconnected before that restart, not because of it). Pulse: ` gateway=lost:540s` / ` gateway=partial:120s` while a 1100 stands. `status()`: a `gateway_recovery` block and `ib_upstream_down_s` (the REPL prompt reads it: `[IB DOWN 12m]`, no `+`). `mmr verify` / `preflight`: a `gateway_recovery` row, PASS or WARN, never FAIL. Gateway log: one `[gateway recovery]` line per counted check, the reason whenever a statement does not count or a restart is withheld, a request line distinct from the port trigger's. On the host, surviving container recreation: `.mmr-recovery/restart_log` (one line per request of either trigger, with the trader's statement verbatim) and `watchdog_state` (what the monitor last concluded). **Before approving an IBKR Mobile login request nobody expected on live: `mmr status`** - a watchdog restart in the last few minutes with its reason, approve; nothing there, deny.
- **Two narrow changes to the farm list, made first, in their own commits.** (1) A connection's farm report is no longer wiped by `connected_event`: a gateway states its farms during the handshake, before `connectedEvent` (all 49 connections in three weeks of logs), so a trader that reconnected to a gateway with broken farms showed none. `Trader._farm_epoch()` now drops what an older IB object was told at the first message from a new one, and `connected_event` resets only a connection that has said nothing; old entries no longer survive a reconnect whose handshake carries a 1100. (2) `ib_farms.farm_name` reads IB's real "inactive" texts (2107 / 2108: `... upon demand.ushmds`, no colon; a name may hold a period, `usfarm.nj`). Read as naming no farm, one such message cleared every broken farm of its class - it would have turned a ten-minute-old `lost` into `partial`. The all-farms ERROR no longer ends "IB says so (1100) only when it reconnects": on 2026-12-10 the 1100 arrived two seconds before that line.
- **The contract rule for code that runs inside a service** (stated nowhere before): `deal.pre` / `deal.ensure` with `deal.safe`, and NEVER `deal.has()` or `deal.pure` - those replace `socket.socket`, `sys.stdout` and `sys.stderr` for the whole process around every call (deal's `HasPatcher`), and `gateway_recovery` runs inside trader_service's pulse while worker threads write and log. The older kernel uses `deal.pure` on functions that are called at order time; this module is the first written to the rule. And **annotate precisely or CrossHair checks nothing**: through a parameter annotated `object` it reports a broken function as confirmed. Here it found 20 of 22 planted defects; the two it missed are in the text functions (`held` rounded up; `parse` skipping the one-story rule) and are pinned by properties and by the shared list of damaged statements.
- **bash 3.2 and bash 5 read a NUL byte differently, and the gateway image has 5.** `read` drops a NUL and reads on (4+) or stops at it (3.2), so a statement with one inside was read as a line the file does not hold - the one place the shell and `parse` disagreed. The watchdog refuses a file that contains one (`read -r -d ''` succeeds only when there is a NUL). They also differ on an EMPTY string in arithmetic: `$((10#))` is 0 under 3.2 and an error that ends the script under 5 - so a check on a number's format that is removed can pass every test under one shell and fail under the other (the published stamp's did, until a clock that answers `soon` was among the cases). Run the watchdog's tests under both shells after changing it: `MMR_WATCHDOG_BASH=/path/to/bash5 uv run python -m pytest tests/test_ib_gateway_watchdog_session.py tests/test_gateway_watchdog_reference.py`, and `uv run python scripts/watchdog_shell_mutants.py [--bash ...]`. The variable is read by the sandbox (`tests/gateway_watchdog_sandbox.py`: those two files and the closed-loop tests of `tests/test_gateway_recovery_trader.py`); `tests/test_ib_gateway_watchdog.py` (the API-port trigger's original file, left unedited, with a harness of its own) always runs `/bin/bash`.
- **What IBC's RESTART and RECONNECTACCOUNT are, and why neither is used** (read in IBC 3.24.2's source when this was designed; neither was tried): `RESTART` is the gateway's own token restart - it re-uses the credentials of the current session, and the session is what is gone (the nightly token restart was refused twice in six nights on this stack, ending in the port trigger's restart). `RECONNECTACCOUNT` asks the gateway to repeat the re-authentication it had just failed five times. IBC's own handler for this failure reads a dialog label that Gateway 10.53 no longer has - which is exactly what it logged on 2026-12-10 before leaving the dialog alone. Its command server is off in this image (`CommandServerPort=0`, hard-coded in the template) and has no authentication. The container restart is the one action shown to work in this state.
- **A property taken over from the design's prototype was wrong, and only a full run of the suite found it.** "A more recent sign of life never makes it older" was written for any age with `younger <= current` and guarded only against None and NaN; an INFINITE age passed as a real and very old one, while the module reads an age it cannot read (NaN, an infinity, a negative) as 0 s - "just now", the direction that can only delay a restart. The property then demanded `1.0 <= 0.0` and contradicted two others in the same file. At 400 examples it fails under about one seed in forty, so a hundred examples, thirty thousand examples on another seed and a dozen targeted runs all passed. The code was right; the property now speaks of readable ages and the counterexample is pinned (`test_an_age_that_cannot_be_read_is_just_now_never_infinitely_old`). Lesson: run a new Hypothesis file under many SEEDS (`--hypothesis-seed=N`), not only with many examples, before calling it the spec.
- **What the trader says the watchdog will do is what the watchdog last CONCLUDED** (review of 2026-12-11). The ERROR at maturity, `status()['gateway_recovery']['prospect']` and the `mmr verify` row used to read `the watchdog restarts the gateway container once it has read this at 3 consecutive checks` from the policy alone - also while the watchdog logged `not intervening` at every check, which with no `Peer` in `jts.ini` or an invalid cooldown stamp is for good. `Trader._gateway_prospect` now reads the verdict the writer already caches (`gateway_marker.WATCHDOG_VERDICTS`: every verdict the script can publish, each classified - `tests/test_gateway_watchdog_reference.py` reads them out of the script and fails on a new one): `unreachable`, `reach-unknown`, `settling`, `bad-restart-state`, `restart-state-unavailable`, `cooldown`, `probe-unavailable`, `api-port-closed` each say what is in the way and what ends it (`the watchdog is withholding the restart: ...`), and a gateway that only reports - the live default - says `Armed, it would be withholding the restart as well: ...`: report mode is how the operator learns what arming would do, so an obstacle found there is the thing to fix before arming, and for a login server out of reach it is also what a restart BY HAND would meet. Because the line at 600 s is said before the watchdog's third check, the trader says once per answer when the answer changes (the `still logged out ...` ERROR above); a `partial` is never told that anything will be restarted; `mmr verify` has a row for a watchdog that could not act at its last check. **General lesson: a status line that predicts what another component will do must be derived from that component's last word, not from its configuration.** **And the last word has to be said**: the second review found the one check at which it was not. A restart that the API-port trigger was due to make and that the block the two triggers share declined - an invalid cooldown stamp, a stamp that cannot be written, the cooldown, no clock - was published as `api-port-closed`, because `declined()` set the verdict for the second trigger only. The trader read that as `Its API-port trigger restarts the gateway after three such checks` and `mmr verify` PASSed, beside a gateway log that said `not intervening` at every check - with an invalid or an unwritable stamp for good, and for BOTH triggers. The monitor now publishes the block's reason for either trigger (`api-port-closed` is what it publishes while the closed checks are being counted), which makes the trader's sentences true as they stood: `... Nothing will be restarted, by either of its triggers, until that file is repaired or removed`, and a WARN row in `mmr verify` (`could not act at its last check (bad-restart-state)`), which with the port closed is where the operator reads it - trader_service has no socket then and says no more than `down`. Nothing about WHEN a restart is requested changed. **The trader's sentences were "true as they stood" for three of those four reasons. For the fourth - no clock - its word was still not the watchdog's** (final review of 2026-12-11): a monitor that cannot read the gateway container's clock has no time to write, so every line it publishes carries `at=0` - and `Trader._gateway_prospect` and the `mmr verify` row took `at=0` for a TIME, found the line 56 years old, and told the operator `NO gateway watchdog is reading it (... or its monitor is not running)` and `docker restart the ib-gateway container to load the new monitor` - on live a phone login, to load a monitor that was running and had just said why it does nothing, for either trigger. `at=0` is now read as what it is, before the line's age is asked: `the gateway watchdog has no clock (the gateway container's `date` failed, or did not answer with a time, when it last wrote its state): nothing will be restarted, by either of its triggers, until it has one` (`gateway_marker.WATCHDOG_NO_CLOCK`), and a WARN row that says the same. (A `clock` verdict beside a real time - a clock that failed at one reading and answered at the next - is still `cannot use this statement (it last read it as clock)`.) **And the lesson was broken once more by a line the second round added**: the `not yet for long enough to be acted on` ERROR predicted the watchdog from the trader's own assessment (the bullet on what it says, above). Both were wrong only in what the operator is told; neither requested or missed a restart. The glue has its own wrong-code list now, as the script has: `uv run python scripts/gateway_glue_mutants.py` (56 changes, each made in a temporary copy of the checkout; a survivor is a rule no test holds) - six lines of wiring had been removable with every test green, because each test wired the writer, or waited for the write, in its own helper. Three smaller ones from the same review: the 1101 / 1102 withdrawal is a `finally` (an exception in the account calls no longer leaves `lost` on disk until the next pulse); `status()` survives a recovery block that cannot be built; a trader_service started with `gateway_lost_after_s: 0` says so at WARNING.
- **Rules of the watchdog that were right and held by nothing: six found by the first review** (`scripts/watchdog_shell_mutants.py` s41-s46; the next two bullets have the rest): a stamp that cannot be MADE authorises nothing (`mktemp`; only the `mv` half was pinned); a check with no statement at all clears the count; the count stops at three (uncapped, `checks=10` after fifty minutes of a report-only spell - the live default - is a line trader_service no longer reads, and it then said that NO watchdog was reading); and the one-story rule for a `partial`, for a `down`, and for an `ok` that carries a `since` (the shared list in `tests/gateway_statements.py` had no such entry, so the shell was free to accept texts `parse` refuses). The range of `need` had its cases and now has its wrong script too (s47). The differential test now compares what the monitor publishes after EVERY check, verdict and count. **Lesson: "every gate has a case that passes it and a case it stops" is a claim about the tests - check it by changing the script, one rule at a time, not by reading the tests.** And one about tests of the CLI, found by the full suite and by nothing smaller: `mmr_cli.dispatch` records `--json` in a module global (`_json_mode`) and leaves it there, so a test that dispatches with `--json` must put it back (`monkeypatch.setattr(mmr_cli, '_json_mode', mmr_cli._json_mode)` before the call) - otherwise the next test FILE that prints for people prints JSON instead (five failures in `tests/test_gauntlet_edge.py`, none in the file that caused them).
- **... four more by the second review, and eight by a pass made the same way after it** (s48-s73 hold these and their neighbours; the script was right every time and is unchanged by them - s74 is its one change, the published verdict described two bullets up). The review's: the FORMAT of the clock where the statement's age is read and where the cooldown is spent (and, a fifth that only bash 3.2 let through, where the state is published); a check at which the clock cannot be read clearing the count (lost, lost, no clock, lost requested the restart); `jts.ini` opened only when it is a regular readable file (a FIFO of that name, in a directory the mmr container can write, blocked the monitor for good, and the API-port trigger with it). The clock is the instructive one: the sandbox's `date` could FAIL and could not ANSWER. Used unchecked, `soon` ends the monitor at every check, an empty line is 1970 under bash 3.2 (the restart is requested and the stamp it leaves is `0`) and the end of the script under bash 5, eleven digits leave a stamp every later monitor refuses, and `0+a[$(id)]` is a command the gateway container RUNS - `$((10#$x))` evaluates a command substitution inside a subscript (`id` is now among the commands no test may see called). The pass after it changed the script one rule at a time against EVERY test of the watchdog, which is now a command (`scripts/watchdog_shell_mutants.py --every-test [--without EXPR]`), and these passed all of them: what one check concluded carried into the next (`cause`: ONE closed check after a withheld session restart requested the restart, recorded against a statement that was not read at that check); the API-port trigger's own count running past three (`checks=10` in `restart_log` is a line trader_service does not read, so that restart was never announced); the ORDER in which two reasons are asked (the differential test injects one fault per check and never met two: `REASONS_IN_ORDER` and `GATES_IN_ORDER` in `tests/gateway_statements.py` are run against the script AND the model, and are what makes `would-restart` mean that an armed gateway would have restarted); `trader_service no longer reports the IBKR session lost` said at every healthy check, 288 lines a day; the state file rewritten in place instead of replaced (trader_service reads it with no lock between the two containers); a statement that was due once and then stops advancing, or changes `boot` or `spell`, while the restart is withheld; a second spell seen by the SAME report-only monitor going unrecorded (one `would-restart` line per spell, not per monitor: the live default keeps one monitor for days, and `restart_log` is what the operator reads before arming); a `hold` that is a directory. Not held by nothing, but only by a sampler (a statement of the other mode, a stale or a future one, between two counted checks: dealt seeds of the differential test) or only by the API-port trigger's own file, which runs `/bin/bash` and never the gateway image's shell (a timer that fails, a stamp with a leading zero, an unassessable probe and the port streak): each has its table case in the session file now. **Lessons: a stub that can only fail does not test what its caller does with a wrong ANSWER; a sampler that injects one fault at a time says nothing about which of two is named; and a wrong-code list is only as complete as the last time somebody ran a change against every test.**
- **... and six by the final review** (s75-s80; the script was right every time and is unchanged). Three are the class of s62 again - **what one check FOUND is not what the next check believes** - in the three places where no case changed the world between two checks of one run: `ibkr_reachable` saying `unknown` before it looks (without that, a `jts.ini` removed before the deciding check REQUESTED THE RESTART at a check at which nothing was probed, and logged `IBKR login server: ok` for it); `last_restart=0` at every pass through the shared block (a stamp in the future that the operator removes - what `docs/MONITORING.md` tells them to do with a stamp that stops both triggers - went on suppressing both); and `record` naming a statement only for a restart the session trigger made (a port restart after one counted check was recorded against a statement of three checks earlier, where the line must end ` :: -`). The sandbox can now change the world between two checks (`Guard.probe_that_first`). Two were held **against one wrong script and not against the rule**: "`watchdog_state` is replaced, never rewritten" had a case that made the old file unwritable, which stops `>` and not `cp -f` (it replaces a file it cannot open and rewrites in place one it can - on a gateway, always; the new case gives the old file a second name and reads it afterwards); "one `would-restart` line per spell" had a case with one trader_service, so a monitor that knew a spell by its NUMBER passed - and every trader_service numbers its spells from 1, so the first outage after any trader restart would have been missing from the file the operator reads before arming. One is a boundary: `need=86400`, which `parse` accepts and a trader_service set to it writes, had no accepted case. **Lessons: a case holds a rule only against the wrong scripts it was tried on - ask what OTHER script would pass it; and KILLED means "a test failed", so read which.** The review's own every-test runs recorded two survivors as killed: the closed-loop test of the trader failed by itself, twice in forty-five runs of its file under load. `asyncio.run(coroutine)` followed by `MarkerWriter.drain()` does not wait for the writer's hand-over: `call_soon_threadsafe` raises only once the loop is CLOSED, so a result handed to a loop after its last iteration and before `close()` is accepted and never run - the statement is on disk, `drain()` is True, and `_gateway_files_seen` never happens. The service does not have that window (its loop closes under a write only at shutdown, which waits for the write on the loop); **a test that asserts what the Trader did with a write's result waits on the loop too** (`_on_a_loop_until_handed_over` in `tests/test_gateway_recovery_trader.py`), and both runners now end every result with the name of the test that failed.
- **What it does not recover** (an alert or silence, never a restart): a trader_service that started or reconnected DURING the outage (it never heard the 1100; what a logged-out gateway tells a new client is not known); the state reached without every farm class reported broken; a gateway that has also stopped answering the live probe; a host-run trader whose clock is more than two minutes from the Docker VM's (the watchdog reads every statement's age, also an `ok` one, and `mmr verify` WARNs beforehand). The residual wrong firing: an IBKR-side outage of more than ten minutes that shows as 1100 with every farm broken while the login server still accepts TCP - none is on record, and every number here is from the paper gateway.
- **The paper drill** uses `scripts/gateway_recovery_drill.py` (a stand-in statement writer; `mode=paper` hard-coded, so a live gateway refuses it; it refuses a real directory without `--restart-the-paper-gateway`) with `MMR_GATEWAY_RECOVERY_DRILL_INTERVAL=45` in `.env` (45..300 s between checks, honoured on a single paper gateway only and ignored loudly anywhere else; the floor is above the 30 s pulse, or no check ever sees the statement advance) and `GATEWAY_LOST_AFTER_S=0` so the stand-in is the only writer. **Run the stand-in inside the mmr container** (`docker exec -d -u trader -w /home/trader/mmr mmr-mmr-1 python3 scripts/gateway_recovery_drill.py --dir /home/trader/.local/share/mmr/tws_settings/.mmr-recovery --restart-the-paper-gateway`): run on the macOS host it never gets the watchdog past `1/3 checks`, because the gateway container cannot read a file that is REPLACED on the host (Docker Desktop file sharing leaves the name pointing at the old file: `cat` says "No such file", `stat` answers), while a file replaced from the mmr container was read 240 times of 240. The same limit means a HOST-run trader_service is not recovered by this trigger there (`docs/AUDIT_ROADMAP.md` J18), and a `hold` removed on the host can be seen in the container for about a minute more.
- **The first drill ran on the paper gateway on 2026-12-12 and passed** (`docs/MONITORING.md`, "The paper drill", has the table): no reaction to a socket drop or a five-minute internet cut; `1/3`, `2/3`, `3/3`, restart, login 9 s later, trader back 15 s after the drop; eleven `restart suppressed by 1800s cooldown` checks after it; and on the REAL trader's statement (a 1100 held by a second cut, threshold 60 s) `lost`, three counted checks, then `IBKR login server ... is not reachable ...; not intervening` for fifteen minutes and `count cleared` when IB restored the session 31 s after the network returned. What no drill can make is the 2026-12-10 state itself (logged out with the network up), so the real trader's statement ending in a restart has not been seen. General lesson: **two containers that share a host directory agree with each other; the host and a container do not, for a file that is replaced or removed** - a test that writes from the host what a container writes in production tests a different thing.

**Behaviours changed 2026-11-16** (`docs/AUDIT_2026-11-14.md` A8, and A9 = the live smoke test of that afternoon):
- **The executor says what it did.** `auto-executor: OPENING / CLOSING <strategy> conId N (<reason>) - proposal #P, order(s) ...` at the broker receipt, `OPENED / CLOSED ... - bought|sold Q at avg X` when the intent's orders finish (once), `protective stop placed`, `PROTECTIVE STOP FILLED` (WARNING), `OPEN failed` / `CLOSE FAILED - position remains OPEN` (ERROR). `scripts/monitor_trading.sh` and `docs/MONITORING.md` were written around these lines and none existed: five live open/close cycles left only `BUY signal` and `skip:`.
- **`ib_answering`** in the trader pulse and in `status` (with `ib_silent_s`, `ib_answering_error`): the answer to a live round trip each pulse starts (`Trader.link_state`). `ib_connected` / `ib_upstream` follow error codes and the local socket and stayed True through 140 s of a black-holed link. One ERROR after two unanswered requests, one WARNING when IB answers again. Since 2026-12-09 four unanswered requests force a reconnect (see that section).
- **Order responses show the broker's status, not ib_async's warning marker.** Every MKT / STP order draws IB warning 2109 (the outside-RTH attribute is ignored) and ib_async sets the trade's status to `ValidationError` for a moment; `buy` / `sell` / `close` used to answer `"status": "ValidationError"` beside `"success": true`. `ib_informational.order_status_and_warnings` reports the last real status when every notice is informational and keeps the marker for a real failure (321); the notices are in `ib_messages`.
- **`buy` / `sell` report the working exits they cancelled** (`replaced`), as `close` and `protect` do: a sell limit placed beside a protective stop replaces the stop.
- **`mmr listen SYMBOL` shows that symbol** (`sdk.tick_is_for`); every stream shares one topic. **`--json resize-positions`** prints one JSON document and needs `--yes` to execute. **IB 10148 "cannot be cancelled, state: Cancelled"** is INFO (the OCA sibling of a bracket leg); any other state stays ERROR.
- (Audit B5.13, the unlabelled `--amount` currency, and B5.10, B5.11, B5.12 and B1.16 were closed 2026-12-09.)
- **A scheduled job runs only if `start_mmr.sh` names it.** pycron schedules the jobs it is started with (`-s NAME`, one per job in `run_pycron`); a job defined in `pycron.yaml` and missing from that list never runs and nothing reports it. `sleeve_upkeep` was in the config, documented as nightly and had never been scheduled. `tests/test_ops_scripts.py` holds the list to the template's scheduled jobs. **Adding a cron job = the YAML entry AND the `-s` in `start_mmr.sh`, then check `scripts/pycron_status.py --all` lists it** — running the script by hand proves the script, not the schedule.
- **A no-data marker is only written for a day that is over** (`missing_session_days(..., now=)`): the exchange's current day and anything after it are never marked. A request made before the day had traded (a restart before the open) used to record "the source had nothing for this date" and the marker stayed beside the session's real bars; 43 of the 44 `empty_bar` findings the audit baseline had accepted were this. `scripts/remove_stale_markers.py` (dry run by default, `--apply`) removes a marker that has real bars on its own calendar day at its VENUE — never judge by "the next 24 hours": older markers are stamped at a time of day and a Sunday marker has Monday's pre-market bars inside that window.

**Behaviours changed 2026-11-15** (the items left open on the 14th; `docs/AUDIT_2026-11-14.md` A7 and the struck-through entries of Part B):
- **Session awareness in the executor and the backtester** — the three bullets above ("The executor knows the venue's regular session", "`--live-semantics` backtests apply the same session rules", the early-close `verify` row).
- **A daily live bar's volume is IB's day counter itself** (`LiveBarBuffer`), minus only yesterday's total still showing before the day's first trade. It was the counter's change since the bar's first tick, so a day that traded more than the one before lost yesterday's volume, and a day joined part-way reported volume-since-joining. Intraday bars are unchanged.
- **A non-positive bid, ask or last is not a price** (`market_data._ib_price`): IB writes "none" as -1. A book of bid 100 / ask -1 used to have a "midpoint" of 49.5 and a live bar opened there. One side alone is no midpoint.
- **ORB's opening range is built from bars that TRADED** (volume > 0): a live bar exists for every minute with a quote, and before an instrument opens it is flat at yesterday's close — the ASX opens in groups from 10:00:00 to about 10:09:15, so the live range used to start there. Residual: the bar of the minute the instrument opens can still carry yesterday's close (set `RTH_OPEN_MIN` to the first FULL minute for that group). ORB's and VbtMacdBB's source hashes changed — re-run the gauntlet before arming.
- **A strategy deployed after startup gets its history backfill and the dispatch hold** (planned at reconcile, first attempt at once, three attempts), like one present at startup.
- **`mmr strategies gauntlet --param KEY=VALUE` / `--params JSON`** runs the stages under a deployment's params (session keys included); the effective params are stored in the record. A PASS is still keyed by source hash alone (open decision, audit B7).
- **Backtest statistics count EXITS** (`backtest_stats.exit_pnls`): lots closed by one exit are one observation for the t-test, the bootstrap, skew/kurtosis and the losing-streak test (treating them as independent gave p < 0.05 on 24% of driftless walks at three lots per exit). `backtests show` / `confidence` report `n_exits`, `n_lots`, `n_fills`; `n_trades` there is the number of exits.
- **`fill_outcome` describes a proposal's ENTRY** — bracket / stop legs trade the other side and are reported as `exit_filled_quantity` / `exit_avg_fill_price` (a BUY 100 whose take-profit sold used to read "filled 200" at a blend of both prices; an amount-sized bracket could never read `filled`).
- **`mmr orders` does not ask for a quote from a closed venue** (it waited out IB's 4 s partial-wait for a bid/ask that was not coming); `quote_notes` says so, and also says when a blank side was our own resting order.
- **`mmr strategies pnl` counts exit ORDERS** (three partial fills of one exit are one trade, one win) and states that every figure is GROSS — fill events record no commission (`pnl_basis`, `commissions_included`).
- **`session` / `status` state the currency of every amount** (`base_currency`, `currency` per block; the `_usd` key names are historical). `status.pnl` sums figures IB reports per INSTRUMENT currency: with several it is shown per currency (`by_currency`, `mixed_currencies`), not as one number.
- **`portfolio_diff` keeps a position's baseline until that position is reported** (per symbol): a position sliding 0.4% per call was "unchanged" for ever when every call re-baselined.
- **Correlation clustering compares positions on the session DATES both traded** (`portfolio_risk.session_dates`, `pairwise_return_correlation`, at least 10 common returns): daily bars are keyed at exchange-local midnight, so one ASX holding emptied the joint frame and switched clustering off for every pair.
- **The object store reads through the restricted unpickler** (`clientserver.restricted_loads`, narrowed to `duckdb_store.OBJECT_STORE_GLOBALS`: `Universe`, `SecurityDefinition`, and plain values); `write` refuses what `read` would refuse, before replacing the old value. **To store a new type: add its pair there and an instance to `tests/test_object_store_restricted_load.py`.** A universe that cannot be read is an error for the command that needed it, never replaced by a new one.
- **A vendor request spells an IB class share the vendor's way** (`listing_guard.vendor_ticker`: `BRK B` -> `BRK.B`); any other symbol containing a space (`JPM PRC`, `NMZ RT`) is refused for TwelveData / Massive rather than sent — use `--source ib`.
- **IB quote bars (MIDPOINT / BID / ASK) store volume 0 and NULL WAP / trade count** where IB writes -1 for "not applicable" (`ib_history_worker.state_quote_bar_trade_fields`); passed through, every forex bar was refused as a negative volume.
- **`mmr ideas` scores direction**: a move against the preset earns nothing and BUY (SELL for gap-down) needs the day to have gone the preset's way — a -8% day on volume came back as a momentum BUY when the change filter was not applied (IB path with explicit tickers). **`compute_rsi` is Wilder's** (what the vendors return and the thresholds assume), not the simple-mean variant.
- **The sweep freshness guard ignores no-data marker rows** (a series whose last real bar was 40 days old passed on yesterday's marker).
- **`massive_reactive.stop()` closes the stream** (awaits `close()` on the stream thread's loop and joins the thread).
- **Resize**: see "Portfolio resizing" — a protected position is deferred untouched (IB error 10327); a grow never sells a fractional holding.
- **Data jobs**: `scripts/fetch_splits.py` (market-wide, loud), `scripts/pit_split_adjust.py`, the ported `scripts/fetch_fundamentals.py` — see "Point-in-time universe" / "Point-in-time fundamentals". `scripts/sleeve_upkeep.py` runs bars -> splits -> adjust -> reconcile -> track nightly, and fundamentals -> targets -> plan on a month's first session; fundamentals with a few unreadable names and an adjustment that refused a series are REPORTED (the job fails) without stopping what follows.

**IB upstream connectivity detection**: `ib_upstream_connected` follows IB's own statement and nothing else: **1100** clears it, **1101 / 1102** restore it (1101 also forces the reconnect path), and losing the local socket clears it. `get_status()` exposes it with `ib_upstream_error`; the CLI checks it before any IB-dependent command and shows a clear error with VNC/restart instructions instead of silently timing out. The per-farm messages (2103 / 2105 / 2157 broken; 2104 / 2106 / 2158 OK; 2107 / 2108 / 2119 inactive) deliberately do NOT clear it — one farm hiccuping is routine — but they are tracked by farm name (`trader/trading/ib_farms.py`; the OK codes are not on `IBAIORx.error_subject` and reach the tracker through `IBAIORx.farm_ok_listeners` — until 2026-12-09 nothing delivered them, so the restore half of the old pairing had never run; 2119 "is connecting" does not end a broken spell) and shown: `status` and the SDK list `ib_farms_down`, the trader pulse appends `farms_down=[...]` when there are any, `mmr verify`'s `ib_upstream` row is a WARN naming them, and **every CLASS of farm (market data, historical, sec-def) broken at once for 60 s is one ERROR** (one WARNING when it ends). **Until IB says 1100 itself, that ERROR is the only alert there is while the gateway cannot reach IBKR** — measured on the paper gateway 2026-12-09 with the gateway's internet cut for five minutes and the API link up: every farm reported broken within a minute, the gateway kept answering the liveness probe (`reqCurrentTime` is answered locally, so `ib_answering` stayed True), and **1100 arrived 40 s AFTER the network came back**, followed by 1102 half a minute later. For those five minutes every status flag read healthy, and the outage healed by itself. **The other way a gateway loses IBKR does not heal** (2026-12-10): logged out with its network up, it reported every farm broken, said 1100 a minute later, and sat behind a login dialog with its API port open for 1 h 45 min. For that state - a 1100 from the CURRENT connection unanswered, every class of farm broken on it, the socket up and the probe answered - trader_service states `lost` in `<tws_settings>/.mmr-recovery/upstream_state` once it has held for `gateway_lost_after_s` (600), says so at ERROR, and the watchdog inside the gateway container restarts the container when it has read that statement advancing at three consecutive checks (paper by default; a live gateway only reports until `MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1`). `status` carries a `gateway_recovery` block and `ib_upstream_down_s`; the pulse appends ` gateway=lost:540s`. See "Behaviours changed 2026-12-11" and `docs/MONITORING.md` "Gateway recovery". Also seen there: a link that dies silently on the GATEWAY's side keeps the client id — the forced reconnect is refused with IB 326 "client id is already in use" until the gateway drops the dead connection (its TCP timeout; killing the gateway's per-connection `socat` child frees it at once), and the reconnect loop's backoff (16 s .. 120 s) rides that out by itself.

**Reactive streams (RxPY)**: `IBAIORx` converts IB events into RxPY Subjects/Observables. RxPY is the **ingress only**: the ZMQ ticker subscription lands in `StrategyRuntime.on_ticker_next`, which builds the shared per-(conId, bar_size) bar frame in-process; the strategy's `on_prices` itself runs in a **spawned child process** (`trader/strategy/callback_worker.py`, `strategy_isolate_callbacks: true` by default) that receives a copy of the frame and returns a `Signal` the parent validates against the current deployment generation before acting on it.

**Session gating of live bars** (`trader/data/market_session.py`): a bar is dispatched to `strategy.on_prices` only when its timestamp falls inside the contract's exchange session — **extended hours included** (US 04:00–20:00 ET; ASX through the 16:10 closing auction). This is NOT an RTH filter: 23% of GOOGL's stored 1-min bars are zero-volume and those *are* the extended-hours minutes, the backtester sees them, so the live path must too. Without the gate, `normalize_ticker`'s bid/ask-midpoint fallback turned any out-of-hours quote into a real-looking bar — three quote ticks on a Sunday were dispatched to `orb_wds` (AUDIT_ROADMAP G8). The gate **fails open**: an unmapped venue, an unparseable timestamp, a calendar error and `secType` CASH/CRYPTO all dispatch, because starving a strategy of real bars is worse than admitting a few synthetic ones. Suppressions are counted in the pulse (`oos_bars`) and logged once per (conId, day), and a suppressed bar deliberately does not advance `bar_age_s`.

**Proposal state machine**: `trader/data/proposal_store.py` enforces valid status transitions: `PENDING → APPROVED | REJECTED | EXPIRED | FAILED`, `APPROVED → EXECUTED | FAILED | REJECTED`, and terminal states (`EXECUTED`, `REJECTED`, `EXPIRED`, `FAILED`) are immutable. Illegal transitions raise `InvalidProposalTransition`. This prevents double-approvals, re-executions, and resurrected proposals. `update_metadata` is also atomic (the read-merge-write runs under a single connection), so concurrent metadata updates can't lose each other.

**Bracket placement and recovery**: `trading_runtime.place_expressive_order` stages the entry with `transmit=False`, then its TP and SL legs. Placement failure triggers cancellation/reconciliation of the observed legs. A failed reply or a cancellation request does not prove that no broker side effect remains; retain the durable intent and reconcile exact leg identities and terminal evidence before retrying.

**Backtester fill policy**: `trader/simulation/backtester.py` defaults to `fill_policy='next_open'` — a signal emitted while observing bar `t` fills at bar `t+1`'s open. This eliminates lookahead bias: the strategy can see bar `t`'s close (public info at that moment) but can't fill at that same close. `fill_policy='same_close'` preserves the legacy (biased) behaviour and exists only for regression tests that pre-date the fix.

**Backtester execution mode**: `BacktestConfig.execution_mode` selects the position semantics. The default `'accumulate'` (legacy) pyramids — repeat BUYs stack into the position and each BUY sizes to 10% of *current* cash (compounding with equity). `'live'` matches the AutoExecutor that actually trades: a BUY while the conid's lot is open is refused (no pyramiding), sizing is a fixed per-trade notional (`trade_notional`, default 2% of initial capital, non-compounding), and re-opens within `cooldown_seconds` (default 300) of the last fill are refused. **Validate deployment candidates with `--live-semantics`** — the 2026-07 roster was validated under `accumulate` and its trend-stacking PF numbers do not transfer to single-lot live execution. `--live-semantics` is available on `backtest`, `bt-sweep`, and as `live_semantics: true` per sweep in manifests; live runs stamp `_execution_mode` into the persisted params so `backtests show` distinguishes them.

**Backtest parameter overrides**: `Backtester.apply_param_overrides(instance, params)` is called after `install(context)` and supports both tunable idioms — upper-case class attributes (`EMA_PERIOD = 20`, read as `self.EMA_PERIOD`) get shadowed via `setattr` on the instance so parallel sweeps don't collide on each other. Lower-case keys land in `instance._context.params` to serve the legacy `self.params.get('key', default)` pattern. Typos on upper-case keys raise `ValueError` listing known tunables; lower-case keys are free-form because `self.params.get(...)` is. `_coerce_param` converts CLI strings (e.g. `"15"`) to the class attr's current type; `_coerce_loose` best-effort-coerces dict-bound values. Effective overrides round-trip to `BacktestResult.applied_params` and on to `BacktestRecord.params` for later reproducibility via `backtests show`.

**Statistical-confidence tests** (`trader/simulation/backtest_stats.py`): On-demand computation from persisted `trades_json` + `equity_curve_json` (persisted by default; opt out with `--no-save-trades`). Five tests answer "is this edge real?" beyond what Sharpe/PF can: (1) **Probabilistic Sharpe Ratio** (López de Prado 2012) — probability that the true Sharpe > 0 given sample size, skew, kurtosis; (2) **t-test** on mean per-trade P&L == 0; (3) **Bootstrap 95% CI** on mean P&L and annualised Sharpe; (4) **P&L skew + excess kurtosis** catching the "negative skew + fat tails = blow-up risk" signature Sharpe misses; (5) **Longest losing streak vs Monte Carlo** — compares actual to 95th-percentile random-reorder streaks, detects loss clustering. All five fail gracefully to `None` below their minimum sample (PSR needs n ≥ 3, bootstrap needs n ≥ 10, MC streak needs n ≥ 5). Surfaced via `backtests show` and `backtests confidence` — the latter is a bulk helper that strips raw trades/equity JSON (multi-MB per run) and returns just the confidence block.

**Point-in-time universe** (`scripts/build_pit_universe.py`, `scripts/pit_panel.py`, table `pit_daily_bars`): every universe built from "today's most liquid names" silently conditions on survival, and that flattered three separate conclusions before it was fixed. Polygon's grouped-daily endpoint serves historical sessions **including names now gone** — SIVB and FRC (both to ~zero), TWTR, ATVI, VMW, XLNX — so walking it day by day and ranking by that day's dollar volume gives membership decided with that day's information. 2,496 sessions, ~2.0M rows, 3,176 names; membership is set monthly from the PRIOR month's rank so it uses only what was known. Validated by a monotone survivorship decay: **24% of the 2016 universe is absent from the recent liquid list, falling to 0% for 2026** — if the build were still survivorship-conditioned every year would read near 0%. The table is **ticker-keyed**, which looks like a violation of the conId-or-refuse rule and is not: that rule protects the LIVE TRADING path, a delisted instrument has no conId and never will, and obeying it here would discard exactly the names that make the dataset honest. It lives in a separate table so it can never be mistaken for tradeable data and nothing on the order path can reach it. **Finding:** momentum's IC ROSE on the honest universe (0.0174 → 0.0247, t 3.29 → 4.42) because its short leg wants the losers survivorship had removed — while its traded Sharpe FELL (0.26 → 0.16, drawdown −32% → −46%), since the restored names are the ones that gap and squeeze. Rank accuracy and tradeability are not the same thing. Residual limits: 413 names stop while still members (mostly acquisitions ending near their highs, so the bias runs DOWNWARD), and borrow recall is unmodelled (optimistic). **Split basis (2026-11-15):** every bar is split-adjusted AS OF THE DAY IT WAS FETCHED (`adjusted=True`), and days are appended weeks apart, so a split executed between two fetches leaves a split-sized jump where they meet (MNST 97.74 -> 48.62 on 2026-07-29 for a 2:1 executed 2026-08-11) — a fake -50% day for every reader. `scripts/pit_split_adjust.py` (core: `trader/data/pit_adjustment.py`) makes the table uniform: the junction is recorded nowhere, so it is MEASURED against the vendor's current adjusted series for the ticker — `stored / vendor` close is 1 or the product of the ticker's LAST m splits, nothing else (tolerance 0.002 in logs). Dry run by default; `--apply` rescales in one verified transaction per ticker, logs it (`pit_split_adjustments`, which also makes a re-run a no-op), records what it REFUSES to touch (`pit_split_refusals` — ten tickers today, e.g. XRX, SDRL; every reader of a market cap leaves them out) and the day the table is uniform through (`pit_price_basis`). Default window: splits since 45 days before the recorded basis (`--full` for all, ~1,400 vendor requests). Exit 1 means a NEW refusal or a vendor/write failure; a standing refusal is printed and is not a failure. It runs nightly after the append (`sleeve_upkeep`: bars -> `fetch_splits.py` -> `pit_split_adjust.py --apply --accept-refusals`). The split list itself is the vendor's CURRENT one: `fetch_splits.py` moves a row the vendor stopped listing to `corporate_splits_withdrawn` and refuses an answer that would withdraw more than 25 rows.

**Point-in-time fundamentals** (`trader/data/fundamentals.py`, `scripts/fetch_fundamentals.py`, `trader/data/statements_v1.py`, `trader/data/share_basis.py`, `scripts/fundamental_signals.py`): keyed by **EDGAR acceptance instant**, never by fiscal period. The gap between a quarter ending and its filing is 18–60 days (median 35 measured over 25,326 filings), so ranking on the period-end date trades on results that were not public for another month — the same class of error as a misaligned forward return, and it produces a beautiful equity curve. **58.5% of filings are accepted at or after 16:00 ET**, i.e. not tradeable on their own filing date, which is why the full timestamp matters and a date-only source does not suffice. sec-api.io supplies the timestamps (`SEC_API_KEY` from the environment, which wins over YAML; pass it into the container by NAME via `docker exec -e`), the statement vendor supplies the numbers, joined on (ticker, period end). A period whose acceptance instant cannot be established is DROPPED, not estimated; a late-filing notice (`NT 10-K` / `NT 10-Q`) never dates a row. Restatements need no special case: later ACCEPTANCE wins. **The numbers come from `/stocks/financials/v1` since 2026-11-15** — `/vX/reference/financials` was retired, answered 404 inside an `except Exception`, and every run reported "0 new rows". Two properties of the replacement decide what may be stored (both measured live): it serves the LATEST version of a period (an old quarter is a later filing's recast comparative — its `filing_date` says so), so a row is stored only when the vendor's numbers were taken from the filing being dated (`statements_v1.filed_with`, 5 days) and **the ingest cannot backfill history**; and its share counts are on the split basis of the FETCH day, so rows carry `source = 'financials_v1'` (NULL = the retired endpoint, counts as reported on the FILING day). A vendor that cannot be read is a FAILED run (counted, named, abort after ten in a row, non-zero exit). **A market cap needs price and shares on ONE basis** (`share_basis.py`; `fundamental_signals.prepare_rows` applies it to every reader — the harness, `lowfreq_live targets`): `pit_daily_bars` prices are split-ADJUSTED, a filing's share count is AS REPORTED, and their product understated the market cap by every later split (NVDA mid-2021: 40x) — lookahead toward the stocks that went on to split. Each count is multiplied by the splits executed after its basis day, from `corporate_splits` (history DB, `scripts/fetch_splits.py`, market-wide and loud since 2026-11-15) up to the day the prices are adjusted through, which the store must RECORD (`pit_price_basis`; a store that does not say is refused — it is not the last stored day). Also repaired there: the retired vendor's fiscal-year-end "share counts" (annual average minus mean(Q1..Q3): never used; a 10-K carries the last 10-Q's), trailing sums (four distinct consecutive quarters, not the last four rows), and three things found the same day by printing the market caps and looking (MCD at $210 thousand, COP at a thousandth of its size, Barrick priced with Barnes Group's shares — one to four such names in every month's top quintile): **units** — a count is printed in units, thousands or millions (`share_count_readings`: read UP only, never down to fit its neighbours), and a level is believed when two consecutive filings agree on it, the first figure of a series included (MCD prints millions every quarter, so "the next filing agrees" confirmed 725.9 shares; TEVA's first figure is 2,000,000); **continuity** — the tables are ticker-keyed and tickers change hands (B, CTRA, EXE, BKR, STRC), so filings more than 200 days apart (`share_basis.MAX_DAYS_BETWEEN_FILINGS`) are separate series, a filing answers for at most 200 days (`as_of_frames`, `valid_until`), and a count is carried over at most two later filings; **turnover** — a market cap smaller than two typical days of the name's own trading is unknown (`unbelievable_cap`; it also drops real squeezes, 0.07% of member-days). Which splits a stored price series carries is MEASURED per ticker (`pit_split_adjust`), for the research snapshots as for the live table: the vendor applies splits by ticker symbol — a later company's to an earlier company's bars (PARA 2025: 13.05 traded, 2,610 "adjusted") — and adds records late, so "adjusted through the build day" was false for 45 tickers. `MMR_FUNDAMENTALS_CORRECTIONS` switches corrections off to MEASURE them — it is an instrument, not a setting. Check that stays worth running after any change here: print a known company's market cap on a known date. **Rule: a split-adjusted price LEVEL is forward-looking; use adjusted prices for returns and nothing else.** **Finding (corrected 2026-11-15):** with a market cap that is one, `sales_to_price` IC is -0.002 (t -0.15) and `1/marketcap` 0.0005 (t 0.04); the earlier figures (IC 0.0425 t 2.58, "it was the size effect" 0.0637, and the 2026-08-17 "size is not survivorship") were this defect. The leak probe (delay acceptance a week) could not see it: it moves WHEN a number is known, not whether it is right.

**Cross-sectional (panel) research** (`trader/simulation/signal_eval.py`, `panel.py`, `Backtester.run_panel`, `scripts/signal_scan.py`, `scripts/build_liquid_universe.py`): every strategy here was TIME-SERIES — one instrument, "is this going up" — and the backtester enforced that shape by dispatching per-conid. That is why the 2026-07 research had no statistical power: 20-44 trades per ten-month walk-forward, enough to detect a per-trade Sharpe above 0.30 and nothing smaller. **Order of operations matters: measure the signal BEFORE building a backtest.** `signal_scan.py` scores Information Coefficient (per-period rank correlation with the FOLLOWING return), quantile spread and rank turnover over the panel — 1.15M observations vs 44 trades — and if the IC is zero there is nothing to backtest. **Always carry the pure-noise control column**: it caught every t-statistic at horizon>1 being inflated by ~√h from overlapping forward returns (consecutive daily observations share h-1 days of the same return), scoring t=2.07 on noise. `summarise_ic(ic, horizon=h)` applies Newey-West; read `t(NW)`, never `t(raw)` — the correction dropped momentum_12_1 at h=21 from 4.06 to 1.19. **Measured 2026-07-28 over 490 names × 2,572 days:** only `momentum_12_1` survives (IC 0.0181, t(NW) 3.45 at h=1, turnover 0.036 — the low churn matters as much as the IC). `Strategy.precompute_panel`/`on_panel` see a wide (field, conid) frame so `panel['close']` is time×instrument, and return target WEIGHTS keyed by conid; `run_panel` fills them at t+1's OPEN. Two semantics pinned in `tests/invariants/test_panel_execution.py`: **`None` = no instruction (holds the book), `{}` = hold nothing (liquidates)** — a warm-up returning None must not flatten; and **sizing uses the decision bar's close**, not the fill price, so a gapping open makes realised notional miss the target weight (correct — sizing off the fill uses a price that hasn't happened). Marking carries the last finite close forward: skipping unpriceable holdings erased their value from equity on any day a bar was missing and reported a −36.9% drawdown as −96.2%, caught by the `equity >= 0` precondition on `target_positions` three frames away. `build_liquid_universe.py` ranks by median dollar volume rather than index membership — which reduces but does NOT fix survivorship bias, since delisted names are absent from any universe built with today's information.

**Walk-forward selection — prevention, not detection** (`trader/simulation/walk_forward.py`, `mmr walk-forward`): PBO and DSR *detect* selection bias; this removes it. A sweep scores every cell over the whole period and you keep the best, so selection and reporting happen on the SAME data and the number written down is the maximum of N draws — not something anyone could have earned, since picking it required knowing the period. Walk-forward answers a question you can act on instead: *"if I refit every `test_days` on the previous `train_days` and traded the result, what happened?"* The answer is out-of-sample **by construction**, so there is nothing left to deflate — the trial count is one (the rule), however many cells it considered. Modes: `rolling` (default, fixed-length training window that can forget dead regimes) and `--anchored` (expanding from a fixed start; more data, but averages over regimes that have ended). Both produce identical TEST windows, so they stay comparable. `--metric` selects what the fit optimises; a cell with no trades scores `None` and is **dropped, not treated as zero** — a failed backtest hasn't said the cell is mediocre, it has said nothing, and 0.0 would rank it above every genuinely losing cell. Also reports **selection stability** (how often consecutive folds keep the same cell): a procedure that changes its mind every fold has found noise, and positive out-of-sample equity above it is luck rather than evidence. The fold planner is pure and works in **integer day offsets, not dates**, because the property that matters is arithmetic — a fold's test window must never begin before its training window ends — and over ints CrossHair *proves* it symbolically rather than sampling it. That matters because violating it changes nothing visible: same shape, same columns, a plausible equity curve, a number someone deploys on. `run_walk_forward` takes the backtest runner as a parameter, so the sequencing (the other place a leak could hide) is tested with no market data at all — the recorded calls are the evidence that exactly one cell is ever scored on a test window.

**Negative control — the pipeline's zero** (`trader/simulation/synthetic_markets.py:driftless_session_bars`, `scripts/negative_control.py`): reading a backtest without knowing what the same machine reports on noise is like reading a scale without knowing its zero. Runs the REAL pipeline (same class, grid, Backtester, semantics) over instruments whose minute returns are i.i.d. zero-mean by construction. What is deliberately real — weekday sessions, 09:30–16:00, plausible vol — is structure the strategies need to run at all; what is deliberately absent is any bar-to-bar relationship, because more realism would let a strategy profit from a genuine pattern and the result would stop being unambiguously manufactured. `--annual-drift` sets a **beta-matched** null: a long-biased strategy on real equities earns the market's rise for free, so a zero-drift control hands the real result the whole equity risk premium as if it were edge. Drift is added to the mean of the same i.i.d. process, so the series trends without becoming predictable. Synthetic bars go to isolated per-worker DuckDBs and **never** the live store. **Measured 2026-07-28** (180 runs, real ORB grid, 250 days): best-of-180 on pure noise = Sharpe 2.04 / PF 2.13 / +18.6%; beta-matched at the window's realised +16.2%/yr = **Sharpe 2.26 / PF 2.40 / +22.0%**. The armed configs sat at the 84th (`orb_googl`, Sharpe 1.03) and 76th (`orb_pltr`, 0.70) percentile of that noise — one in five random searches beat them — but at the 100th/96th on profit factor. That disagreement is real, not a trade-count artifact (corr(trades, PF) = −0.046; restricting the null to ≤150 trades reproduces it). The null itself is pinned by `tests/invariants/test_null_market.py`, because a control that is quietly wrong looks exactly like one that is right.

**Selection bias — "was the winner real, or the best of N coin flips?"** (`trader/simulation/selection_bias.py`, `mmr sweep overfit <id>`): every other statistic answers *is this run real?* and none of them know the run was **chosen**. A 495-cell sweep returns the best of 495 draws, and the best of 495 draws from noise has a flattering Sharpe by construction. Two corrections, answering different halves. **Deflated Sharpe** re-benchmarks PSR against `expected_max_sharpe(N, V)` — the Sharpe you should expect from the best of N trials under the null — where V is the *measured* spread of trial Sharpes, so a grid whose cells all behave alike deflates by almost nothing (you did not really try N things). **PBO** (Probability of Backtest Overfitting, via CSCV) scores every symmetric train/test split of the period and asks how often the in-sample winner lands in the bottom half out of sample; **0.5 means the search had no skill**, however good the winner's headline looks. PBO is the more damning because it indicts the METHOD — you can re-run a strategy on better data, you cannot rescue a selection procedure that was never informative. Trials POOL across instruments by default (`--per-conid` to split): choosing *which symbol to arm* was itself a selection made on these results, so the symbol axis is part of the search. Below 20 trials the PBO estimate carries a caveat **on the result object**, because its spread (sd 0.32 at N=5, 0.22 at N=12, measured on known-noise families) is set by the rank grid's N+1 positions and does NOT shrink with more observations. **Finding, 2026-07-28:** ORB — armed in most roster slots — scored PBO **58–70% across four independent sweeps** on different universes, while PSR blessed all thirteen sweeps at ≥0.96. `opening_drive_fade` was the only strategy consistently below the line (22–39%). Fixed on the way: `backtests confidence` annualised the daily-decimated equity blob with the run's **bar size**, overstating every 1-min run's Sharpe CI by √(98280/252) ≈ 19.7× — the period count is now inferred from the curve itself.

**Nightly sweep pipeline** (`trader/mmr_cli.py` + `trader/data/backtest_store.py`): Declarative YAML manifests (`sweeps: [{name, strategy, class, symbols|conids|universe, param_grid, days, bar_size, concurrency, note}]`) become concrete per-(symbol, param) jobs via `_expand_sweep_jobs`. A parent `sweeps` table row is created up front with `status='running'`, every child `backtest_runs` row is stamped with `sweep_id`, and the sweep is finalised to `completed`/`failed`/`cancelled` with a markdown digest path. Concurrency auto-tunes to `cpu_count - 1` (cap 16) unless overridden; children are launched via `asyncio.create_subprocess_exec` with a per-semaphore gate so the same machine-level parallelism that `backtest_batch` uses applies here too. The SIGINT handler lets in-flight subprocesses finish rather than killing them, so a 90%-complete sweep still persists 90% of its runs. Freshness guard (`_freshness_check`) refuses to run if any conid lacks a daily bar from the last 3 trading days; `--skip-freshness` overrides. `_write_sweep_digest` produces `~/.local/share/mmr/reports/sweep_<id>_<name>_<ts>.md` with strong-candidates / all-runs / failures tables plus pointers into `backtests list --sweep <id>` and `backtests confidence`. Digest-write failures never take down a sweep — they return an empty path and log a warning.

**Composite quality score** (`_bt_composite_score` in `mmr_cli.py`): Ranks backtest runs by a weighted blend of sortino, profit_factor, expectancy_bps, return, and drawdown, each clipped to a sensible band, multiplied by a reliability factor that penalises low trade counts (< 10 → ×0.2, < 30 → ×0.6, < 100 → ×0.9). Used as the default sort for `backtests list` and the leaderboard sort in `sweep show`. Not a decision metric — use the statistical-confidence block for deploy/reject — just an ordering heuristic so strong runs float to the top.

**Subprocess concurrency + DuckDB**: The `mmr-skill` helper's `_CLI_SLOTS = asyncio.Semaphore(16)` caps concurrent CLI subprocess launches without serialising them (the previous `_CLI_LOCK` made `backtest_batch(concurrency=6)` a no-op). DuckDB has file-level locking across processes; `DuckDBConnection.execute_atomic` retries on `IOException` with exponential backoff + jitter up to **32 attempts (55–110 s of sleep including jitter; the delay doubles from 50 ms and caps at 2 s)** so a burst of 15+ concurrent backtest-end writes don't get starved (the prior 8-attempt budget was too tight and caused silent persist failures). This is what makes `sweep run` and `backtest_batch` actually peg CPU instead of bottlenecking at 10%. The sweep parent also checks for `run_id=None` in each child's JSON response and reports `persist_failed` distinctly, so a silently-dropped persist isn't counted as success. Child persist failures additionally always log to stderr (not just rich console), so the digest captures the traceback even in `--json` runs. Sweep manifests pass strategy paths relative to the project root; `_resolve_strategy_path` resolves them to absolute before subprocess launch (subprocess CWD is `/home/trader`, not the mmr install root, so a raw relative path resolves to a non-existent file).

**PnL subscription race**: `__subscribe_pnl` registers `(account, conId)` under `_pnl_subscriptions_lock` using first-claim-wins semantics. If the actual `subscribe_single_pnl` call fails, the registry entry is backed out so a retry can re-attempt. Portfolio updates fired from IB-eventkit threads are routed onto the main loop via `run_coroutine_threadsafe` (the main loop is captured in `connected_event`), so disk I/O during a universe update doesn't block the IB callback thread.

**Idea scanner**: Raises `IdeaScannerError` (not an empty DataFrame) when the IB scanner returns no results or when every supplied ticker fails to resolve. This follows the "fail loudly" principle so callers can distinguish "API failure" from "zero matches". Batch operations (`get_snapshots_batch`, historical bar fetches) run via `asyncio.gather` / `ThreadPoolExecutor(max_workers=8)`, not sequential `for` loops — a 50-symbol ASX scan goes from ~200s sequential to ~15-20s parallel. The remaining cost is IB's own historical-data pacing (~6 concurrent requests, ~2s spacing), which is why the cron-driven `data refresh` exists — it keeps the local DuckDB warm so scans never hit IB historical on the hot path.

**Incremental download semantics (2026-11-14)** — three things were wrong together and the job reported success throughout: the nightly refresh ran one session behind, a session written while still trading stayed truncated forever, and 38 of 514 refresh instruments were foreign listings receiving the US ticker's bars. The rules now:
- `TickData.missing()` returns INCLUSIVE session DATES in the exchange's own timezone. **Never hand them to a vendor directly** — a bare end date is read as that day's midnight. Widen with `data_access.session_fetch_window(range, venue_tz, now)` (start-of-day..end-of-day, capped at now). TwelveData's daily `end_date` is additionally EXCLUSIVE; the worker sends the day after.
- A recent intraday session counts as covered only if its bars reach the close (`_incomplete_sessions`: newest 5 stored sessions; the newest must reach the US extended close). Strategy priming on a mid-session restart therefore no longer freezes that day short.
- One calendar lookup: `session_guard.calendar_for` (exchange_calendars names plus IB venue aliases — ARCA/AMEX/ISLAND → XNYS, **IB `TSE` = Toronto**, `TSEJ` = Tokyo, SEHK → XHKG…). No calendar means the whole window is re-fetched every run, and the CLI now says so.
- `data refresh` passes the universe's exact `SecurityDefinition`s. An ad-hoc `data download SYMBOL` must resolve to exactly ONE listing in the source's market, and `data/listing_guard.py` refuses to fill a non-US conId from TwelveData/Massive (they answer a bare ticker with the US listing) on every download path.

**Data refresh loop** (`trader/mmr_cli.py:_handle_data_refresh` + `config_defaults/data_refresh.yaml`): Declarative jobs `{universe, source?, bar_size, days, force?}` keep universes' OHLCV current in the local DuckDB. Pycron owns the schedule (`data_refresh_us` and `data_refresh_asx` cron entries in `pycron.yaml`); the YAML owns *what* to fetch. Source auto-detects from the universe's dominant exchange when omitted (US → twelvedata; else IB). Incremental by default — only missing date ranges are fetched — so a daily cron run costs ~seconds for fresh windows. `mmr data status` shows per-(job, bar_size) coverage and staleness computed PER MEMBER — the stalest member's last bar, the newest, and the count of members more than `_staleness_threshold_sessions(bar_size)` sessions behind on their exchange calendar (JSON also lists `stale_members`/`uncovered_members`); it used to report max(last bar) across the universe, so one fresh member made a universe with 469/514 series stuck two weeks back read "stale 0d". `mmr data summary` is one grouped query (`TickStorage.series_summary`), not per-series round-trips; `mmr data refresh JOB [JOB ...]` runs jobs ad-hoc. Failures in one job are isolated (per-job result, batch keeps going) and don't take down the cron entry, but the batch now **exits non-zero** when any job fails — it previously printed failures and exited 0, so pycron logged `ret: [0]` for a run that refreshed nothing. A job that wrote nothing, found nothing already current, AND saw at least one empty response is a FAILURE: that is the postcondition, not the absence of exceptions. A partially-empty result is still success (one symbol with no session in the window is ordinary). "Source has nothing for this window" is classified as EMPTY, not failed, even when the vendor delivers it as an HTTP 400 — the incremental range always includes the current edge, whose daily bar doesn't exist until after the close, so counting it as a failure made a healthy run report 46 of 58 symbols failed. Auth, rate-limit, timeout, malformed-response and unknown-symbol errors all stay failures.

## Project Structure

```
mmr/
├── pycron/pycron.py           # Cron scheduler — start_mmr.sh runs it with -s for the scheduled jobs only
│
├── config_defaults/           # Template defaults (copied to ~/.config/mmr/ on first run only; edits here don't affect a running system)
│   ├── trader.yaml            # IB connection, ZMQ ports, DuckDB path
│   ├── pycron.yaml            # Service job definitions (Docker mode)
│   ├── no_docker_pycron.yaml  # Service job definitions (non-Docker)
│   ├── strategy_runtime.yaml  # Strategy definitions
│   ├── position_sizing.yaml   # Position sizing defaults (base size, risk level, limits)
│   ├── trading_filters.yaml   # Trading filter config (denylist, allowlist, exchanges)
│   ├── data_refresh.yaml      # Declarative refresh jobs (universe × bar_size × days, cron-driven)
│   └── logging.yaml           # Python logging config
│
├── trader/                    # Core library + entry points
│   ├── trader_service.py      # Entry point: trading runtime
│   ├── strategy_service.py    # Entry point: strategy runtime
│   ├── data_service.py        # Entry point: data download service (RPC + direct)
│   ├── mmr_cli.py             # Entry point: CLI REPL (argparse + prompt_toolkit)
│   ├── sdk.py                 # SDK used by mmr_cli (ZMQ RPC client wrapper)
│   ├── __main__.py            # python -m trader support
│   ├── container.py           # DI container (Singleton, YAML + env var resolution)
│   ├── config.py              # Typed config dataclasses (IBConfig, StorageConfig, ZMQConfig)
│   ├── objects.py             # Domain enums/dataclasses (Action, BarSize, etc.)
│   ├── common/
│   │   ├── singleton.py       # Singleton metaclass
│   │   ├── helpers.py         # Utility functions (dateify, rich_table, etc.)
│   │   ├── logging_helper.py  # Per-module logger setup from logging.yaml
│   │   ├── reactivex.py       # RxPY helpers (AnonymousObserver, EventSubject)
│   │   ├── listener_helpers.py
│   │   ├── exceptions.py      # TraderException, TraderConnectionException
│   │   ├── contract_sink.py
│   │   └── dataclass_cache.py # Cache with reactive update notifications
│   ├── data/
│   │   ├── store.py           # Abstract DataStore/ObjectStore + DateRange
│   │   ├── duckdb_store.py    # DuckDB implementations (DuckDBDataStore, DuckDBObjectStore)
│   │   ├── data_access.py     # TickData, DictData, TickStorage, SecurityDefinition
│   │   ├── event_store.py     # EventStore — trading event audit trail (DuckDB)
│   │   ├── market_session.py  # is this minute tradeable? (extended hours INCLUDED) — gates live bar dispatch
│   │   ├── backtest_store.py  # BacktestStore + SweepStore — run history + parent sweep metadata
│   │   ├── gauntlet_store.py  # GauntletStore — gauntlet verdicts keyed by source SHA-256 ("no hash, no live")
│   │   ├── proposal_store.py  # ProposalStore — trade proposal storage (DuckDB)
│   │   ├── position_groups.py # PositionGroupStore — named groups with allocation budgets (DuckDB)
│   │   ├── universe.py        # Universe, UniverseAccessor
│   │   └── market_data.py     # MarketData, SecurityDataStream
│   ├── listeners/
│   │   ├── ibreactive.py      # IBAIORx: RxPY wrapper around ib_async
│   │   ├── ib_history_worker.py
│   │   ├── massive_history.py # Massive.com REST history worker
│   │   └── massive_reactive.py # Massive.com WebSocket streaming
│   ├── messaging/
│   │   ├── clientserver.py    # ZMQ RPC, PubSub, MessageBus
│   │   ├── trader_service_api.py
│   │   ├── strategy_service_api.py
│   │   └── data_service_api.py
│   ├── trading/
│   │   ├── trading_runtime.py # Trader class (main runtime, Singleton)
│   │   ├── executioner.py     # TradeExecutioner
│   │   ├── book.py            # BookSubject (reactive order book)
│   │   ├── portfolio.py       # Portfolio positions
│   │   ├── order_math.py      # whole_shares_for_notional (amount→shares, floor + refuse) + reducible_quantity (the never-oversell clamp)
│   │   ├── order_split.py     # decompose a position-crossing order: unrefusable reduction + gated remainder
│   │   ├── order_structure.py # pure structural validation (action/qty/prices) — enforced at the placement chokepoint
│   │   ├── order_validator.py # OrderValidator façade over order_structure (the SANITY_CHECK condition)
│   │   ├── protective_stop.py # pure disaster-stop plan (size + price) — never oversells, never sits at/above entry
│   │   ├── gateway_recovery.py # pure: is the gateway logged out of IBKR with its API port up? + the watchdog's specification
│   │   ├── gateway_marker.py  # the statement trader_service writes for the gateway's watchdog (UpstreamWatch, MarkerWriter)
│   │   ├── ib_farms.py        # which IB data farms the gateway reports broken, by name and for how long
│   │   ├── risk_gate.py       # RiskGate — pre-trade risk limit enforcement
│   │   ├── position_sizing.py # PositionSizer — confidence/risk/volatility/liquidity-aware sizing
│   │   ├── portfolio_risk.py  # PortfolioRiskAnalyzer — concentration, correlation, group budgets
│   │   ├── trading_filter.py  # TradingFilter — denylist/allowlist/exchange filtering
│   │   ├── strategy.py        # Strategy ABC, Signal, StrategyConfig, StrategyContext
│   │   └── proposal.py        # TradeProposal, ExecutionSpec — propose/review/approve pipeline
│   ├── strategy/
│   │   └── strategy_runtime.py # StrategyRuntime (loads/runs strategies)
│   ├── simulation/
│   │   ├── historical_simulator.py
│   │   ├── backtester.py      # Backtester — replay historical data through strategies
│   │   ├── backtest_stats.py  # PSR, t-test, bootstrap CI, skew/kurt, MC streak — "is this real?"
│   │   ├── lookahead_check.py # assert_no_lookahead walk-forward consistency check
│   │   └── synthetic_markets.py # Seeded nasty-market OHLCV generators (gauntlet battery + conftest fixtures)
│   └── tools/                 # Importable scripts (moved from scripts/)
│       ├── idea_scanner.py    # IdeaScanner (Massive) + IBIdeaScanner (IB international)
│       ├── depth_chart.py     # Market depth chart (PNG) + Rich table rendering
│       ├── chain.py           # Options chain analysis
│       ├── trader_check.py    # Service health check
│       ├── zmq_pub_listener.py # ZMQ PubSub pretty printer
│       ├── ib_instrument_scraper.py # IB product scraper
│       └── ib_resolve.py      # IB symbol resolver
│
├── strategies/                # User strategy implementations
│   ├── global.py              # Global (no-op) strategy
│   └── smi_crossover.py       # SMI crossover example
│
├── scripts/                   # Standalone operational scripts (not imported by library)
│   ├── docker-entrypoint.sh   # Container entrypoint
│   ├── ib-gateway-run.sh      # IB Gateway startup script
│   ├── ib_status.py           # IB Gateway health check
│   ├── reporting.py           # Trade reporting
│   ├── test_pycron.py         # Pycron integration test
│   └── test_pycron_sync.py    # Pycron sync test
│
├── tests/                     # Test suite (pytest)
│   ├── conftest.py            # Shared fixtures (DuckDB, strategies, OHLCV data)
│   ├── invariants/            # Human-owned safety-property spec (agents may not weaken — see Testing)
│   ├── test_backtester.py
│   ├── test_book.py
│   ├── test_config.py
│   ├── test_container.py
│   ├── test_duckdb_store.py
│   ├── test_event_store.py
│   ├── test_depth.py          # 19 tests: depth chart PNG rendering, Rich table output
│   ├── test_idea_scanner.py   # 123 tests: presets, indicators, IB scanner, tickers path, fundamentals, news
│   ├── test_portfolio.py
│   ├── test_position_sizing.py # 90 tests: sizing, confidence, risk, volatility/ATR, liquidity, resize deltas
│   ├── test_position_groups.py # 22 tests: group store CRUD, member management
│   ├── test_portfolio_risk.py  # 18 tests: concentration, HHI, group budgets, correlation, warnings
│   ├── test_proposal.py
│   ├── test_proposal_store.py
│   ├── test_risk_gate.py
│   ├── test_sdk.py
│   ├── test_serialization.py
│   ├── test_strategy.py
│   └── test_trading_filter.py
│
├── Dockerfile                 # Debian bookworm + Python venv
├── docker-compose.yml         # IB Gateway sidecar + MMR container
├── docker.sh                  # Docker/Podman build/deploy helper
├── start_mmr.sh               # Startup script (launches services as child processes + cron-only pycron)
└── pyproject.toml             # Package config, dependencies, entry points
```

## Docker Setup

Two-container model via docker-compose:
- **ib-gateway**: `ghcr.io/gnzsnz/ib-gateway:10.53.1b` (pinned; override with `IB_GATEWAY_TAG`; 10.53+ is required for IBKR's 23x5 US hours, and ib_async 3 refuses anything older than 10.51) — runs IB Gateway. Configured via `.env` file. `scripts/ib-gateway-run.sh` is bind-mounted in to patch the upstream's broken `inst_jre.cfg` (it records a build-time `/tmp/setup/<pid>.dir/jre` path that doesn't exist at runtime, so install4j can't find Java on first launch).
- **mmr**: Built from `python:3.12-slim-bookworm` base. Connects to ib-gateway via Docker DNS. Access via `docker exec`. The entrypoint auto-launches services via `start_mmr.sh` — interactive exec-ins (`docker exec -it bash`) do NOT re-launch (the `.bash_profile` only sets env), so they won't collide on ZMQ ports / IB client id. Container resource limits: 24 GB mem / 24 GB swap (sized for in-place DuckDB CHECKPOINT compaction on bloated DBs).

Both containers carry compose **healthchecks** (`docker ps` shows `(healthy)`): ib-gateway = API port listening (the condition the 2026-07-04 hung restart violated for 10.5h while showing plain "Up"); mmr = both trading services answer RPC (`scripts/container_healthcheck.sh` — deliberately not gated on IB connectivity, which is the gateway check's and `mmr verify`'s job). Docker only *reports* unhealthy; the gateway-local recovery monitor requests a PID1 exit after a confirmed native-API outage, and the existing `unless-stopped` policy performs the restart. **A gateway that is logged out of IBKR with its API port open still reads `(healthy)`** (2026-12-10, for 1 h 45 min): the healthcheck is unchanged on purpose - an unhealthy gateway makes `docker.sh -u` recreate the stack - and that state is recovered by the monitor's second trigger (below). Inside the mmr container, `start_mmr.sh` runs every service under a **supervise() loop**: crash → restart with bounded backoff (5s→60s); 5 rapid deaths → circuit breaker exits the stack with code 42 so `restart: unless-stopped` recreates a clean container. A lone service crash can no longer leave a half-dead "Up" container. The exit-42 breaker is for the **trading services** (data/trader/strategy) only: a crash-looping side service (`pycron`, `web_dashboard`) is left DOWN, logged loudly, and the trading services stay up (until 2026-11-14 a typo in `~/.config/mmr/pycron.yaml` restarted trader_service and strategy_service every ~75 s). Its `run/<name>.breaker` file stays until the next start and `scripts/monitor_health.sh` reports it.

**Web dashboard** (`web/app.py`, port 7424 — account, positions, strategies, proposals, approve/reject): binds `WEB_HOST`, default `127.0.0.1`. In the container `start_mmr.sh` sets `WEB_HOST=0.0.0.0` so the compose mapping (`127.0.0.1:7424` on the host) can reach it; in hybrid mode it runs on the HOST and stays on loopback (it bound 0.0.0.0 there until 2026-11-14 — an unauthenticated approve button on the LAN). Optional shared secret `MMR_WEB_TOKEN` (`?token=` or `X-MMR-Token`); the approve/reject forms and the redirect back carry it, so approving works with the gate on.

IB Gateway forwarding ports: 4003 (live), 4004 (paper), mapped to host as 7496/7497 (VNC: 5901). Health and recovery probe Java directly on 4001/4002: socat can keep forwarding ports open through a hung login. `scripts/ib_gateway_watchdog.sh` runs inside the gateway under `run.sh`, checks every five minutes, and has **two triggers with one restart path and one persisted 30-minute cooldown**: `api-port` (the native port refuses on three consecutive checks) and, since 2026-12-11, `upstream` (the port is open and trader_service states, in `tws_settings/.mmr-recovery/upstream_state`, that the gateway has been logged out of IBKR for ten minutes - three consecutive checks of one live, advancing statement, IBKR's login server reachable, no operator `hold` file). The second trigger restarts a paper gateway by default and only REPORTS on a live one until `MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1` is in `.env`. A change to the script takes effect when the gateway CONTAINER restarts. No host cron or launchd job is required. Pycron runs scheduled MMR jobs after gateway readiness and cannot recover an initial login hang. See `docs/MONITORING.md` for recovery logs and semantics.

Storage layout (host paths):
- `~/.local/share/mmr/logs/` — bind mount; tail-able from the host
- `~/.local/share/mmr/tws_settings/` — bind mount; IB session state
- `~/.local/share/mmr/backups/` — bind mount; `docker.sh -B` writes here
- DuckDB files (`mmr.duckdb`, `mmr_history.duckdb`) live in the **`mmr_db_data` named volume** (not bind-mounted) — native ext4 is faster + safer than VirtioFS for write-heavy single-file DBs. Snapshot to host with `./docker.sh -B [name]`. The volume is declared **`external: true`** (real name `mmr_mmr_db_data`) — that is a safety property, not cosmetics: `docker compose down --volumes` (which `docker.sh -c` runs) *does* delete a non-external volume of that name, verified empirically, and that volume is the live trading DB. External means compose refuses to delete it — and also refuses to create it, so `up()` runs an idempotent `docker volume create` first or a fresh machine fails with "external volume not found". Only `-f` removes it, behind a typed `DELETE` confirmation.

## Build & Run

```bash
# Docker (first-time prompts for IB credentials, writes .env)
./docker.sh -g              # Build + start + wait for healthy + `mmr verify` from the HOST
                            #   (non-zero exit on FAIL; does NOT shell in —
                            #    MMR_GO_SHELL=1 restores the old drop-into-a-shell)
./docker.sh -b              # Build image only
./docker.sh -u              # Start containers. A stack that is already running (and not
                            #   unhealthy) is left untouched — no pull, no removal. Otherwise
                            #   leftovers are stopped (SIGTERM, 30s) before being removed.
./docker.sh -d              # Stop containers
./docker.sh -s              # Sync code to running container (skips everything in .gitignore)
./docker.sh -a              # Sync untracked files too — never .env*, secrets.env, *.secrets,
                            #   docs/OPERATIONAL_STATE.md, .git, .venv, caches
./docker.sh -e              # Exec into container
./docker.sh -l              # Tail logs
./docker.sh -c              # Clean images + containers (DuckDB volume SURVIVES — it's external)
./docker.sh -f              # Force clean: + build cache, host data, DuckDB volume (prompts)
./docker.sh -B              # Backup DuckDB files (auto-timestamped subdir)
./docker.sh -B before_run   # Backup with a custom name

# Inside container (or non-Docker)
./start_mmr.sh              # Start all services as child processes (hybrid: gateway in Docker)
./start_mmr.sh --paper      # Paper trading mode
./start_mmr.sh --cli        # Verify services + launch the interactive CLI

# Individual services
python3 -m trader.trader_service
python3 -m trader.strategy_service
python3 -m trader.data_service   # Persistent data download RPC server
python3 -m trader.mmr_cli    # Interactive REPL
```

## Package Installation

The project is a proper Python package installable via pip:

```bash
pip install -e .             # Editable install

# Console entry points after install:
trader-service               # trader.trader_service:main
strategy-service             # trader.strategy_service:main
data-service                 # trader.data_service:main
mmr                          # trader.mmr_cli:main
```

## CLI Commands

**The REPL prompt names the account its commands act on** (2026-12-11): `[paper] mmr> `, `[live] mmr> ` (white on red), or `[offline] mmr> ` when the trader service cannot be asked; in vi mode the input-mode letter follows it (`[paper] [I] mmr> `). The mode is what the trader service the REPL is CONNECTED to reports — the account it is pinned to, read by the rule `Trader._assert_account_pinned` enforces at start (a paper account starts with "D") — never this process's own `trading_mode` setting: a host CLI configured for paper can be pointed at a live service, and a prompt that said "paper" there would be worse than none. It is asked again before a prompt at most every 10 s (`mmr_cli.REPL_MODE_TTL_S`, a 2 s RPC budget), so a service restarted on the other account, or gone, shows at the next prompt; drawing the prompt itself does no I/O. `MMR.trading_mode()` is the SDK call. **A link warning follows the mode only when that service's link to IB is not healthy** (`MMR.link_status()`, the service's own status in one call; `mmr_cli.ib_link_warning` is the pure rule): `[paper] [IB DOWN 12m+] mmr> ` when the gateway socket is gone or the gateway reports its IBKR session lost (IB 1100), `[IB SILENT 95s]` when IB has stopped answering, and a milder `[farms down: N]` when the gateway reports data farms broken (one is routine; all of them is the gateway cut off from IBKR, which no other flag shows until the network returns). A flag counts only when it is the boolean False, so a field an older service does not send is never a warning; a duration is the service's own figure when it gives one and otherwise how long THIS REPL has been seeing the outage, marked `+` because that is a lower bound; a healthy link adds nothing, and `[offline]` carries no link warning (a service that cannot say which account it is on is not asked a second question). It exists because on 2026-12-10 the paper gateway sat logged out of IBKR for 1 h 45 min with the stack looking up. `tests/test_repl_mode_prompt.py` runs the real REPL loop on a pipe: the first version of this passed every unit test and crashed on its first redraw (a local variable in the prompt function shadowed the new one), which only starting the REPL showed.

```
status                       # Service connectivity check
verify                       # Post-restart stack verification (services, live IB round-trip, roster, tick flow); exits non-zero on FAIL
verify --expect-running 5    # Also assert exactly 5 RUNNING strategies
preflight                    # Same checks as verify, one OK/FAIL line + preflight.log append (pycron runs it ~30 min before each open)
strategies pnl               # Per-strategy realized/unrealized PnL from attributed fills (the live-vs-backtest ledger; realized needs no service)
strategies fills             # List fill events (ids + ledger-exclusion state); --strategy NAME to filter
strategies exclude-fill 32 34 --reason "UTC bug"  # Annotate fills out of the PnL ledger (both sides of the round trip)
strategies include-fill 32 34                     # Undo an exclusion
resolve AMD                  # Resolve symbol to conId/universe
resolve EURUSD --sectype CASH # Resolve forex pair via IB (IDEALPRO)
portfolio                    # Current portfolio
orders                       # Open orders
buy AMD --market --amount 100.0
buy EUR --sectype CASH --market --quantity 20000  # Forex buy
sell AMD --market --quantity 10
sell EUR --sectype CASH --market --quantity 20000  # Forex sell
cancel 123                   # Cancel order by ID
cancel-all                   # Cancel all orders
close 1                      # Close position by row number
strategies                   # List strategies
strategies enable my_strat   # Enable a strategy
strategies reload            # Reload strategies from YAML + re-subscribe (immediate reconciliation)
strategies inspect           # AST scan: class name, mode (precompute/on_prices), tunable params with defaults
strategies gauntlet strategies/orb.py --class OpeningRangeBreakout  # Pre-deploy gauntlet: import allowlist, lookahead, nasty-market battery, PSR (records PASS/FAIL by source hash)
strategies gauntlet strategies/orb.py --class OpeningRangeBreakout --min-psr 0.7  # Also enforce PSR from the latest backtest of this exact hash
strategies gauntlet strategies/orb.py --class OpeningRangeBreakout --min-dsr 0.95 # Make DSR a gate (S4/S5 are record-only by default; a PASS then carries edge_credible:false + warnings when PSR/DSR < 0.95)
strategies intents [--strategy NAME] [--conid N] [--all]   # Executor intent journal: what blocks opens/exits per (strategy, conId) and why
strategies resolve-intent ID --reason "..." --attest        # Operator resolution of an intent with NO broker order (refused if IB shows one)
reservations                 # Server-side physical order reservations (capacity held by working/unconfirmed sends)
reservations settle INTENT CLIENT_ID ORDER_ID --reason "..." --attest   # Release a reservation IB never acknowledged (audit event recorded)
restore-ack --status         # Is a restore-time BROKER_RECONCILIATION_REQUIRED marker refusing opens?
restore-ack --reason "..." --attest   # Acknowledge it after reconciling against IB (re-enables opening)
backtest -s strategies/keltner_breakout.py --class KeltnerBreakout --conids 756733
backtest -s ... --params '{"EMA_PERIOD": 15, "BAND_MULT": 2.5}'   # JSON param overrides
backtest -s ... --param EMA_PERIOD=15 --param BAND_MULT=2.5       # repeatable KEY=VALUE form
backtest -s ... --summary-only --no-save-trades                    # skip trades blob + persist
backtest -s ... --live-semantics                                   # AutoExecutor semantics: no pyramiding, fixed notional, cooldown
backtest -s ... --live-semantics --trade-notional 1888             # explicit per-trade $ (default 2% of capital)
bt-sweep -s strategies/orb.py --class OpeningRangeBreakout --conids 756733 \
     --grid '{"RANGE_MINUTES":[15,30,45],"VOLUME_MULT":[1.2,1.3,1.5]}' --days 365
sweep run nightly.yaml                      # declarative multi-strategy sweep (cron-able)
sweep run nightly.yaml --dry-run            # expand grid + estimate wall time
sweep run nightly.yaml --skip-freshness     # bypass stale-data guard
sweep list                                  # curated history of past sweeps
sweep show 7                                # leaderboard of sweep #7
backtests                                   # history of runs, ranked by composite quality score
backtests --sort-by time                    # chronological (newest first)
backtests --sort-by sharpe --limit 10       # best Sharpe
backtests --sweep 7                         # filter to runs from sweep #7
backtests --all                             # include archived
backtests --card                            # card view instead of table
backtests show 42                           # full detail (summary + statistical confidence)
backtests show 42 --include-raw             # also ship trades_json + equity_curve_json (multi-MB)
backtests confidence 42 43 44               # compact PSR/t-test/CI batch read across runs
backtests compare 40 41 42                  # side-by-side table
backtests archive 42 43                     # hide from default list (reversible)
backtests unarchive 42                      # restore
backtests delete 42                         # permanent
backtests help                              # metric reference
snapshot AMD                 # Price snapshot
depth AAPL                   # Level 2 order book (bids/asks + PNG chart)
depth AAPL --rows 10         # More price levels (max depends on subscription)
depth BHP --exchange ASX --currency AUD  # International depth
depth AAPL --no-chart        # Table only, skip PNG rendering
depth AAPL --no-open         # Render PNG but don't open in Preview
depth AAPL --smart           # SMART depth aggregation across exchanges
listen AMD                   # Stream live ticks via ZMQ
watch                        # Live portfolio monitor
history list                     # List all downloaded history
history list --symbol AAPL       # Filter by symbol
history list --bar_size "1 day"  # Filter by bar size
history massive --symbol AAPL --bar_size "1 day" --prev_days 30
history massive --universe portfolio --bar_size "1 day" --prev_days 30
history ib --symbol AAPL --universe portfolio --bar_size "1 min" --prev_days 5
# --json: {success, source, symbols, enqueued, completed, failed, rows_written, errors, tasks[]}.
# One task per contiguous MISSING date range per symbol, so one symbol can enqueue several.
history ib --symbol AAPL --bar_size "1 day" --prev_days 5 --force  # Re-download the WHOLE window and overwrite bars (repair partial / stale bars)
stream AAPL MSFT AMD         # Stream from Massive.com
stream AAPL --trades         # Stream trades instead of aggs
stream EURUSD GBPUSD --feed forex           # Forex 1-min aggs
stream EURUSD --feed forex --quotes         # Forex bid/ask quotes
stream EURUSD --feed forex --trades         # Forex per-second aggs
universe list                # List all universes with symbol counts
universe show sp500          # Show symbols in a universe
universe create my_universe  # Create an empty universe
universe delete my_universe  # Delete a universe (with confirmation)
universe add my_universe AAPL MSFT AMD  # Resolve via IB and add symbols
universe remove my_universe MSFT        # Remove a symbol from a universe
universe import my_universe symbols.csv # Bulk import from CSV file
options expirations AAPL                              # List expiry dates + DTE
options chain AAPL                                    # Full chain snapshot (nearest exp)
options chain AAPL --expiration 2026-03-20            # Specific expiration
options chain AAPL -e 2026-03-20 --type call          # Calls only
options chain AAPL -e 2026-03-20 --strike-min 200 --strike-max 250
options snapshot O:AAPL260320C00250000                # Single contract detail
options implied AAPL -e 2026-03-20                    # Probability distribution
options buy AAPL -e 2026-03-20 -s 250 -r C -q 5 --market
options sell AAPL -e 2026-03-20 -s 250 -r C -q 5 --limit 3.50
news                                         # General market news
news AAPL                                    # News for a ticker
news AAPL --limit 20                         # More articles
news AAPL --source benzinga                  # Benzinga source
news AAPL --detail                           # Full details + sentiment
movers                           # Top stock gainers (default)
movers --market crypto           # Crypto gainers
movers --market indices          # Index gainers
movers --losers                  # Stock losers
movers --market crypto --losers  # Crypto losers
scan                             # Top gainers (default preset)
scan losers                      # Top losers
scan active                      # Most active by volume
scan hot-volume                  # Hot by volume change
scan --scan-code HIGH_OPT_VOLUME # Raw IB scanner code
scan gainers --above-price 10 --num 30  # Filtered
scan --instrument ETF --location STK.US  # ETFs
scan --include-all                # Keep rights/warrants/units (IB stockType RIGHT/WARRANT/UNIT, e.g. 'NMZ RT'); excluded by default. Rows carry last/change_pct/volume from ONE snapshot batch (null when IB has no value)
ideas                                        # Momentum scan (default, US/Massive)
ideas gap-up                                 # Gap-up preset
ideas mean-reversion                         # Mean-reversion preset
ideas breakout                               # Breakout preset
ideas gap-down                               # Gap-down preset
ideas volatile                               # Volatile/scalping preset
ideas momentum --tickers AAPL MSFT AMD NVDA  # Scan specific tickers
ideas momentum --universe sp500              # Scan a universe
ideas gap-up --min-price 10                  # Override preset filter
ideas volatile --num 25                      # Top 25 results
ideas --presets                              # List all presets
ideas momentum --include-etp                 # Keep leveraged/inverse ETPs (UVXY, SQQQ...), excluded by default; --exclude-all-etp drops every ETF/ETN/ETP. Exclusions + reasons are in JSON `etp_filter` / a yellow Rich line
ideas momentum --detail                      # Show all columns incl. indicators
ideas momentum --fundamentals                # Enrich with financial ratios (PE, D/E, ROE, etc.)
ideas momentum --news                        # Enrich with latest news headline + sentiment
ideas mean-reversion --news --fundamentals   # Full picture: technicals + fundamentals + news
ideas gap-up -t AAPL MSFT --fundamentals     # Specific tickers with fundamentals
ideas momentum --location STK.AU.ASX --tickers BHP CBA CSL  # ASX via IB
ideas mean-reversion --location STK.AU.ASX --tickers BHP CBA --detail  # ASX with enrichment
ideas gap-up --location STK.HK.SEHK --tickers 0700 0005     # Hong Kong via IB
propose AMD BUY --market --quantity 100 --bracket 180 150 --reasoning "Breakout above resistance"
propose AMD BUY --limit 165 --amount 5000 --trailing-stop-pct 2.0 --tif GTC
propose AAPL SELL --market --quantity 50 --stop-loss 140
propose BHP BUY --market --confidence 0.7 --group mining --exchange ASX --currency AUD
proposals                                    # List pending proposals
proposals --all                              # All statuses
proposals --status EXECUTED                  # Filter by status
proposals show 3                             # Full detail for proposal #3
approve 3                                    # Execute proposal #3 (requires trader_service)
reject 3 --reason "Changed thesis"           # Reject proposal #3
group list                                   # List groups with members + allocation
group create mining --budget 20              # Create group with 20% max allocation
group delete mining                          # Delete group and members
group show mining                            # Members + allocation details
group add mining BHP RIO FMG                 # Add symbols to group
group remove mining BHP                      # Remove symbol from group
group set mining --budget 25                 # Update group budget
portfolio-risk                               # Full risk analysis report
portfolio-risk --json                        # JSON for LLM consumption (alias: prisk)
portfolio-snapshot                           # Compact JSON: value, P&L, movers (alias: psnap)
portfolio-diff                               # Delta since last snapshot (alias: pdiff)
resize-positions --max-bound 500000          # Trim portfolio to $500k
resize-positions --min-bound 300000          # Grow portfolio to $300k
resize-positions --max-bound 500000 --min-bound 300000  # Both bounds
resize-positions --max-bound 500000 --dry-run  # Preview without executing
forex snapshot EURUSD                        # Forex snapshot via IB (default)
forex snapshot EURUSD --source massive       # Forex snapshot via Massive
forex quote EUR USD                          # Last bid/ask via IB (default)
forex quote EUR USD --source massive         # Last bid/ask via Massive
forex snapshot-all                           # All forex snapshots (Massive only)
forex movers                                 # Top forex gainers (Massive only)
forex movers --losers                        # Top forex losers (Massive only)
forex convert EUR USD 1000                   # Currency conversion (Massive only)
```

## Ideas Scanner Architecture

The ideas scanner has two backends that share scoring/filtering logic:

```
ideas momentum                                  → IdeaScanner (Massive.com, US only, ~4s)
ideas momentum --location STK.AU.ASX --tickers   → IBIdeaScanner (IB API, international, ~30-90s)
```

### IdeaScanner (Massive path — default)

```
Massive movers API  →  snapshots  →  filter  →  Massive indicator API (parallel)  →  score  →  rank
```

- Fast (~4s for full scan) — server-side indicators, batch snapshots
- US markets only (Polygon.io coverage)
- Fundamentals from `list_financials_ratios`, news from `list_ticker_news` with sentiment

### IBIdeaScanner (IB path — `--location`)

```
IB scanner / resolve_contract  →  get_snapshot (sequential)  →  reqHistoricalData  →  local RSI/EMA/SMA  →  score  →  rank
```

- Slower (~30-90s) — sequential IB snapshot requests, IB pacing limits
- Works for any IB-supported market: ASX, TSE, SEHK, EU exchanges, etc.
- Discovery: IB scanner API (when available) or explicit `--tickers`/`--universe`
- The IB scanner API may not support all location codes (error 162). When this happens, use `--tickers` to specify symbols explicitly
- Indicators computed locally from history bars (pure pandas) — `compute_rsi()`, `compute_ema()`, `compute_sma()`
- News from `reqHistoricalNews` (no sentiment). No fundamentals on this path: IBKR removed fundamental data from the TWS API (ib_async 3 has no `reqFundamentalData`), and `--fundamentals` with `--location` is refused with that reason
- IB news headlines include metadata prefixes like `{A:800015:L:en}...` which are stripped before display

### ETP filter (all three backends)

`mmr ideas` drops leveraged/inverse ETPs by default (2026-11-05: UVXY/UVIX led a crash-day momentum BUY list). ETP-ness comes from the data source's own metadata — TwelveData `GET /etfs?country=United States` (~11.5k US ETPs incl. ETNs/ETVs; cached in the process for 6 h and, by the CLI, on disk for a day in `~/.cache/mmr/twelvedata_us_etps.json`, `MMR_CACHE_DIR` to move it — the request takes 2 to 25 s and every `mmr ideas` is a new process; a vendor failure falls back on a stored copy up to 30 days old, with a WARNING), Massive ticker-details `type` (ETF/ETN/ETV/ETS), IB `ContractDetails.stockType` (ETF/ETN/ETP/ETC; scanner rows now carry it). Leverage/inversion is read from the ETP's name (`2x`, `-1x`, ProShares `Ultra`/`UltraPro`/`UltraShort`/`Short`, `Bear`, `Inverse`, `Leveraged`) only for instruments the metadata says are ETPs, so "Ultra Clean Holdings" or "JPMorgan Ultra-Short Income" are not caught. `instrument_filters.KNOWN_LEVERAGED_INVERSE` is a curated secondary safety net (also used when the metadata call fails, which is reported as `metadata_error`). Rules and the regex rationale: `trader/tools/instrument_filters.py`.

### Shared module-level functions (used by both scanners)

- `PRESETS` dict, `ScanFilter`/`ScanPreset` dataclasses
- Scoring functions: `_score_momentum`, `_score_gap_up`, `_score_gap_down`, `_score_mean_reversion`, `_score_breakout`, `_score_volatile`
- `apply_filters()`, `to_dataframe()`, `merge_filters()`
- `PRESET_SCAN_CODES` maps preset names to IB scan codes

### IB Scanner Location Codes

Common codes: `STK.US.MAJOR` (US), `STK.AU.ASX` (Australia), `STK.CA` (Canada), `STK.HK.SEHK` (Hong Kong), `STK.JP.TSE` (Japan), `STK.EU` (Europe).

The scanner API requires market data subscriptions for the target exchange. If the scanner returns error 162 ("Market Scanner is not configured for one of the chosen locations"), use `--tickers` to provide symbols explicitly — they'll be resolved via `resolve_contract` with the exchange extracted from the location code.

When explicit tickers are provided with `--location`, the `min_change_pct`/`max_change_pct` preset defaults are relaxed (the user chose these symbols specifically and shouldn't have them filtered out).

## Contract Resolution

`resolve_symbol()` in `trading_runtime.py` is a **local DB lookup only** — it checks the DuckDB universe database and returns empty on miss (with a `logging.warning` naming the symbol/conId). There is deliberately no fuzzy matching or implicit IB fallback: a conId that isn't locally registered is stale or wrong, and coercing an int conId to a string (e.g. `4391`) would match a Japanese ticker on TSEJ instead of AMD. If you need IB discovery with an exchange hint, use `resolve_contract(Contract(...))` explicitly — this is how `IBIdeaScanner` resolves international tickers (e.g. `STK.AU.ASX` → `exchange=ASX`), ensuring resolution to the local listing rather than a US ADR. Forex pairs (`sec_type='CASH'`) are constructed on IDEALPRO by the caller.

## Configuration

User configs live in `~/.config/mmr/`. On first run, bundled defaults from `config_defaults/` are copied there automatically (`container.ensure_config_dir()`). The `TRADER_CONFIG` env var overrides the config file path.

**`~/.config/mmr/trader.yaml`**: IB connection (address, port, client IDs, account), DuckDB path, ZMQ port assignments. Env vars override config values (uppercased param name). An optional `risk_limits:` mapping tunes the pre-trade risk gate (`max_position_size_pct`, `max_daily_loss`, `max_open_orders`, `max_signals_per_hour`, `max_leverage`, `min_margin_cushion` — see `RiskLimits` in `trader/trading/risk_gate.py`); omitted = code defaults, an unknown key or malformed value raises at startup. Two CLI-only knobs the Container doesn't otherwise know about:
- `default_data_source` (default `twelvedata`) — sets the default for every `--source` arg on CLI commands where the value is in that command's choice set (history download, snapshot, watch, financials, fx, movers, ideas). News/propose are unaffected (they don't accept those values). Override per-shell with `MMR_DEFAULT_DATA_SOURCE`.
- `equity_decimation` (default `daily`) — sets how aggressively backtest persist downsamples `equity_curve_json` before storing. `daily` resamples to last-value-per-day (~17 KB/run vs ~9.9 MB for raw 1-min); `none` keeps everything; an integer N uniform-samples to N points. The blob feeds PSR + Sharpe-CI (both n≥30 minima), so daily decimation is statistically lossless. Override per-shell with `MMR_EQUITY_DECIMATION`.

Gateway recovery (trader_service; the watchdog's own switches are in `.env`, below): `gateway_lost_after_s` (default 600; env `GATEWAY_LOST_AFTER_S`, which compose passes through to the mmr service) — seconds "IB said 1100 and never restored it, with every class of farm broken" must have held before trader_service states the gateway logged out of IBKR. 0 = nothing is assessed or written. Paper accepts 60..86400 (below 600 is a drill value), live 600..86400; anything else refuses to start trader_service, naming the key. `MMR_GATEWAY_RECOVERY_DIR` moves the directory the statement is written to (default `~/.local/share/mmr/tws_settings/.mmr-recovery`; under pytest there is NO default).

Strategy callback-worker budgets (strategy_service, Container-resolved like every other key, env override = upper-cased key): `strategy_callback_timeout_s` (default 5.0 — one `on_prices` call), `strategy_startup_timeout_s` (60.0 — import + construct + install + enable in the child), `strategy_max_frame_bytes` (33554432 — one serialized price frame), `strategy_memory_limit_bytes` (0 = off; a positive value applies `RLIMIT_AS` in the child and is **Linux-only** — on another OS it refuses to start the service rather than being ignored), `strategy_isolate_callbacks` (true — the production default; false runs strategy code in-process with no containment). A malformed value refuses to construct the runtime with the offending key named. Defaults match `docs/STRATEGY_EXECUTION_CONTRACT.md`.

**`~/.config/mmr/pycron.yaml`**: Service definitions with cron scheduling, auto-restart, dependency ordering. Also hosts `data_refresh_us` / `data_refresh_asx` cron entries that drive the data-refresh loop (see below). Two optional per-job keys, both default 0 = off (the behaviour of a config that does not set them): `catch_up_minutes` — a scheduled instant that passed with the job not run (stack down, host asleep) is run once when the scheduler is back if it is at most that old (`CATCH-UP` in the log), otherwise logged `MISSED` at WARNING and recorded; `timeout_minutes` — a run still going after that long has its process group terminated (SIGTERM, SIGKILL 10 s later) and counts as a failure (without it a hung run is "running" for ever and the job never fires again). Catch-up runs go one at a time, oldest instant first, and not until the scheduler has been polling for `catch_up_settle_seconds` (top-level, default 300) after a start or a wake. No instant is run twice, including the hour repeated at the end of daylight saving. The template opts the refresh, audit and backup jobs in and deliberately not the preflights (a late preflight says nothing about the open); an existing live config has to be edited by hand. **Job results:** a non-zero exit is logged at ERROR, and every job's last start/end, return code, last success, failure streak, output tail (credentials blanked), missed instants and a scheduler heartbeat are in `~/.local/share/mmr/logs/pycron_status.json` (atomic rewrite on every poll, `MMR_LOG_DIR` honoured) and on the port-7425 status page. `scripts/monitor_health.sh` reports failed / missed jobs and a scheduler that stopped polling; `scripts/pycron_status.py [--all]` is the on-demand read (exit 1 on any problem). Before 2026-11-14 a failing job was an INFO line in `pycron_cron.log`, which nothing reads: `data_audit` failed 46 nights unnoticed.

**`~/.config/mmr/data_refresh.yaml`**: Declarative refresh jobs that keep universes' OHLCV current in the local DuckDB. Each job is `{universe, source, bar_size, days, force?}`. Pycron owns the *when* (`data_refresh_*` entries in `pycron.yaml`), this file owns the *what*. Source auto-detects from the universe's dominant exchange (US → twelvedata, else IB) when omitted. Commands: `mmr data refresh <job> [<job> ...]` runs jobs ad-hoc, `mmr data refresh --all` runs everything, `mmr data status` shows per-(job, bar_size) freshness with stale-day coloring. Refresh is incremental by default (only missing date ranges fetched, so daily crons are cheap); set `force: true` to refetch the full window.

**`~/.config/mmr/strategy_runtime.yaml`**: Strategy name, Python module path, class name, bar_size, conids/universe, historical_days_prior. `params:` carries the strategy's upper-case class tunables (validated against the class — a typo is refused) plus the **runtime-owned** `SESSION_TZ` (an IANA zone, e.g. `Australia/Sydney`; default `America/New_York`), which is accepted for EVERY strategy class whether or not it declares the attribute: the runtime reads it from `ctx.params` to convert live UTC bars into session wall time for `close_by_time` exits and records it with each managed holding. Optional per-strategy knobs: `pyramid_max_adds` (bounded pyramiding), `trade_amount` (fixed per-open notional in the ACCOUNT's base currency for the auto-executor, matching the backtester's live-semantics `trade_notional`; 0/absent = auto-size via the position sizer — needed when auto-sizing lands below one share on a high-priced instrument, e.g. CAT at ~$1,250).

**`~/.config/mmr/logging.yaml`**: Python logging config (Rich console handler + rotating file handlers).

**`.env`** (gitignored): IB Gateway credentials (TWS_USERID, TWS_PASSWORD, TRADING_MODE, IB_ACCOUNT). It is also the gateway container's environment (`env_file`), which is the only place the gateway watchdog's second trigger takes its permission from: `MMR_GATEWAY_UPSTREAM_RECOVERY` (`restart` - the default when unset - / `report` / `off`; anything else is treated as `report` and said at start), `MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE` (exactly `1` lets a LIVE gateway restart itself; ignored on paper), and, for the paper drill only, `MMR_GATEWAY_RECOVERY_DRILL_INTERVAL` (45..300 s between checks; ignored loudly on anything but a single paper gateway). All three are read when the gateway container is CREATED (`./docker.sh -r`), and compose treats an edit to `.env` as a change to the gateway service: edit it only when you mean to recreate the gateway, which on live is an attended login.

## Logging

Logs are written to `~/.local/share/mmr/logs/` with per-session timestamps (e.g. `trader_service_2026-02-19_18-38-06.log`). The directory is created automatically. Console output uses Rich for colored log levels and timestamps. Configured in `~/.config/mmr/logging.yaml`.

**Routing (matters for monitoring):** every named logger writes its
service's file directly — trading/execution signals (`auto-executor:` lines
via the `auto_executor` logger, BUY/SELL signals, the strategy pulse) land
in `strategy_service_<ts>.log`; IB connectivity (`ibreactivex`
farm/upstream lines, the trader pulse) lands in `trader_service_<ts>.log`.
Loggers ALSO propagate to root (deliberate — `propagate: yes` in
logging.yaml): console, `trader_<ts>.log` at INFO+, and
`~/.local/share/mmr/logs/debug.log` as the complete single-file triage log;
pytest's caplog depends on this propagation too. `debug.log` is the one file
in that directory that is deliberately NOT session-stamped (`_UNSTAMPED_LOGS`
in `logging_helper.py`) — it rotates in place so triage has a single
cross-session file. It was `/tmp/debug.log` until 2026-07-24; the move puts it
on the host bind mount (tailable without exec'ing in) and out of reach of the
uid split that made it unwritable. Note: EVERY process that loads the logging
config (each CLI run) creates its own session-stamped file set — the monitor
scripts resolve the newest *non-empty* file for this reason.

**Why one start leaves several timestamps / files per service.** The stamp is
taken once per *process* at `logging_helper` import, and a start launches
data_service, trader_service and strategy_service seconds apart — so three
stamps. Each process writes its own service file plus root's
`trader_<ts>.log` (INFO+ catch-all, including loggers with no file of their
own) and `errors_<ts>.log`; that much is by design. Two parts were accidental
and are fixed (2026-11-05): (1) every ERROR was written to `errors_<ts>.log`
**twice** — service loggers listed `error_file_handler` and also propagated to
root, which lists it too; `setup_logging` now strips any handler a logger also
reaches by propagation (`_dedupe_propagated_handlers`, so older
`~/.config/mmr/logging.yaml` copies are fixed without editing them) and the
template no longer lists it; (2) service-file handlers are routed by *logger*
name, and the shared `ib_history` logger made strategy_service create a
`data_service_<its ts>.log`. `trader_service_handler` /
`strategy_service_handler` / `data_service_handler` now drop records in a
process positively identified as a *different* service (`ServiceRoleFilter`,
role from `python -m trader.<service>`); a process of unknown role (CLI,
pytest) keeps the old routing, so a service started some other way never loses
its own file.

**Retention.** Each service (`trader_service`, `strategy_service`,
`data_service`) prunes session-stamped logs at startup (`prune_old_logs`):
`<name>_<YYYY-MM-DD_HH-MM-SS>.log` and its `.log.N` rotations, decided per
session (all files sharing a stamp) by the session's NEWEST mtime, so a
long-running service that still writes its pulse keeps its rarely-written
`errors_<ts>.log` (deleting a file another live process holds open would send
its future lines to an unlinked inode). Never deleted: the current process's
session, any file a handler in the process has open, and unstamped files
(`debug.log*`, `pycron_cron.log`, watchdog logs rotate in place under their own
bounds). `MMR_LOG_RETENTION_DAYS` (default **14**; `0` disables; a non-integer
or negative value refuses to start). A file that can't be deleted is a WARNING,
not a crash. The first start after this landed removes everything idle > 14
days (~4,000 files / ~1.3GB on the 2026-11-05 host).

**IB message levels — one table, one line.** IB sends status chatter,
warnings and failures through the same `error()` callback.
`trader/listeners/ib_informational.py::ib_log_level(code, message)` is the
only place severity is decided (used by `IBAIORx` and `IBHistoryWorker`):
DEBUG for farm-OK (2104/2106/2107/2158) and 202 cancel confirmations; INFO for
farm status (2103/2105/2108/2119/2157, still logged as `ibrx farm status:`),
2109 (outside-RTH attribute ignored), 10349 (TIF set by preset), 162 *"API
scanner subscription cancelled"* and 365 *"No scanner subscription found"*;
WARNING for user-actionable 10089/310 (depth/market data without a
subscription) and the rest of IB's 2100-2199 warning range (e.g. 2150, 2110);
ERROR for everything else (including other 162 texts, e.g. "Market Scanner is
not configured"). Each IB message is logged once by MMR: ib_async's own
`Error <code>, reqId ...` line is muted on IB instances whose `errorEvent` MMR
handles (`quiet_handled_errors`; other wrapper log lines pass through). A
reconnect used to re-attach the name-mangled `__handle_error` as an UNBOUND
function (eventkit then logged a TypeError on every IB error); event-handler
snapshot/restore now rebinds it.

**TRACE (level 5).** Per-event chatter that would otherwise dominate the
service logs at their default DEBUG level — every portfolio mark
(`__update_portfolio`, `updating portfolio universe with PortfolioItem(...)`)
— is logged at `logging_helper.TRACE`, which nothing emits by default. To see
it, set the logger's level to `TRACE` in `~/.config/mmr/logging.yaml` (e.g.
`trading_runtime: {level: TRACE, ...}`). The 30s INFO pulse is unaffected.

**`MMR_LOG_DIR` overrides the log directory** (default
`~/.local/share/mmr/logs`). `tests/conftest.py` sets it to
`$TMPDIR/mmr-pytest-logs` so a host `pytest` run cannot write into the live
operational dir: that dir is the container bind-mount *source*, and because the
tests assert on strings like `STALE exit claim` and `placement refused`, grepping
the operational logs used to surface test noise indistinguishable from real
trading events. Handler paths come from `logging.yaml` as absolute paths under
the default dir, so the override *rewrites* them (`_redirect_if_overridden`)
rather than merely relocating the constant — setting `MMR_LOG_DIR` alone would
otherwise redirect nothing. It must be set **before** any `trader` import (the
constant is read at `logging_helper` import time). The container never sets it,
so its behaviour is unchanged. Note this is NOT `AUDIT_ROADMAP` G7 (tests
dialling the live RPC port), which is a separate, more serious issue.

**asyncio debug mode is opt-in** (`trader/common/loop_health.py`). Set
`MMR_ASYNCIO_DEBUG=1` (or pass `--debug` to `trader_service` /
`strategy_service`; on `trader_service` `--debug` also turns on verbose
ib_async logging) to get asyncio's per-callback tracking and its
`Executing <Handle ...> took N seconds` slow-callback lines. An unrecognised
value raises at startup. Until 2026-11-05 both services enabled debug mode
whenever `TRADER_NODEBUG` was unset — i.e. always in production, at a cost on
every callback. **`TRADER_NODEBUG` is now a log-level switch only** (set: all
loggers to CRITICAL — its historical behaviour, kept for compatibility); it
has no bearing on asyncio. In every mode a cheap `LoopLagMonitor` (one timer
per second) logs `WARNING event loop lag N.NNNs (threshold ...)` when the loop
runs a timer later than `MMR_LOOP_LAG_WARN_S` (default 0.5s): that is the
"something blocked the loop" signal; re-run with `MMR_ASYNCIO_DEBUG=1` to name
the slow callback.

A handler whose file can't be opened is now **dropped individually**
(`_drop_unwritable_handlers`) instead of taking the whole config down to
`logging.basicConfig` — one unwritable path used to silently cost you the
console handler and every service log with it.

**Heartbeat pulses:** both services emit a 30s INFO `pulse ...` line
(strategy side: `strategies=N/N ticks_60s=[conid:n,...] bar_age_s=[...]
trade_age_s=[...] oos_bars=[...] auto_exec_open=N`; trader side:
`ib_connected/ib_upstream/open_orders/dropped_ticks/replay_required/unsettled_reservations/ib_answering`,
then `farms_down=[...]` when a data farm is reported broken and ` gateway=lost:540s` /
` gateway=partial:120s` while IB's 1100 stands unanswered on the connected socket - what
trader_service is stating for the gateway's watchdog, and for how long). A healthy pipeline is otherwise silent
at INFO, so pulse absence — or `ticks_60s` at zero during market hours — is the
dead-feed signal (the G3 outage class). **`bar_age_s` and `trade_age_s` are
only readable together**: the first is the age of the last bar DISPATCHED and a
quote-only tick is enough to move it, the second is the age of the last tick
where cumulative volume ROSE. A small `bar_age_s` beside a missing `trade_age_s`
during a session means bars are being made from quotes, not trades.
`oos_bars` counts bars refused by the session gate (below) per conId — a rising
count for an instrument that should be trading means its venue is mapped
wrongly in `market_session._EXCHANGE_CALENDARS`. See `docs/MONITORING.md` for the monitors
(`scripts/monitor_trading.sh`, `scripts/monitor_health.sh`,
`scripts/last_pulse.sh`), the escalation policy, and triage order. After any
restart: `mmr verify` asserts trade-readiness (live IB round-trip via the
`ping_ib` RPC — not the cached status flags), and exits non-zero on FAIL.

## Key ZMQ Ports

| Port  | Protocol | Service |
|-------|----------|---------|
| 42001 | RPC      | trader_service |
| 42002 | PubSub   | ticker broadcast |
| 42003 | RPC      | data_service |
| 42005 | RPC      | strategy_service |
| 42006 | MessageBus | strategy signals |

## Dependencies

Key runtime packages: `ib_async` (3.x, with `aeventkit` 3 and `protobuf`; capped below 4 in `pyproject.toml`), `duckdb`, `pyzmq`, `msgpack`, `reactivex`, `pandas`, `numpy`, `pyarrow`, `dill`, `rich`, `backoff`, `psutil`, `exchange-calendars`, `pandas-market-calendars`, `massive`, `pydantic` (validated value objects), `deal` (Design-by-Contract on the pure kernel — contracts execute at import/runtime).

**Two calendar libraries, deliberately.** `exchange-calendars` answers "is this a trading day / what are the regular hours" (data service, sweep freshness guard). It models REGULAR hours ONLY — verified on 4.13.1: no file in the package mentions pre- or post-market and `ExchangeCalendar.market_times` does not exist. `pandas-market-calendars` answers "is this minute tradeable INCLUDING extended hours" (`trader/data/market_session.py`, the live bar-dispatch gate), because it models `pre`/`post` explicitly.

**`pydantic`, `deal` and `pandas-market-calendars` are RUNTIME deps** — deploying code that imports them needs a **container image rebuild**, not just a `./docker.sh -s` code sync (a sync alone `ModuleNotFoundError`s at service start).

**`requirements.txt` is GENERATED — never hand-edit it.** It is an export of `uv.lock` (exact versions + hashes) and the image installs it with `--require-hashes --no-deps`, so the container runs exactly the set the test suite validated. To add or upgrade a dependency: edit `pyproject.toml`, run `scripts/lock_requirements.sh` (`--upgrade` to upgrade everything), run the suite, rebuild the image. `tests/test_requirements_lock.py` fails if the file drifts from the lock or a runtime dependency is missing from it. Until 2026-11-14 the file carried `>=` bounds and every image build took whatever was newest: the running container was four major versions ahead of the tested set.

Dev/verification tooling (never in the container — see below): `ty`, `crosshair-tool`, `mutmut`, `pre-commit`, `hypothesis`.

Python >= 3.12; `.python-version` pins the dev venv to **3.12, the container's interpreter** (the venv used to be 3.13). The project is **uv-managed** (`uv.lock`); dev tools run via `uv run`. Install: `uv sync` (or `pip install -e .`). The pytest suite runs in the uv venv (`uv run python -m pytest ...`), which `uv sync` provisions with `pydantic`/`deal`/`hypothesis`/`twelvedata`. A legacy `mmr` conda env (`~/miniforge3/envs/mmr/bin/python3`) works too where it exists, but it is not present on every development machine.

## Verification toolchain (read before modifying trading-critical code)

Any change under `trader/trading/` (risk gate, order construction, sizing, the proposal state machine, the gauntlet), or to a strategy, is governed by the **`mmr-verification` skill** — load it first. **New to design-by-contract / property testing / symbolic execution / mutation testing?** [`docs/VERIFICATION_TUTORIAL.md`](docs/VERIFICATION_TUTORIAL.md) — "Hardening the LLM programming loop": why these gates exist when the human is directing an LLM rather than reading every line, taught from scratch with real snippets, real tool output, and the actual bugs each layer caught (including several caught mid-session). The layered gates, all dev-only (run via `uv run`), fastest → slowest:

- **Type-check gate — `ty` (Astral).** `uv run python scripts/ty_gate.py` gates two scopes against per-scope baselines: **kernel** (`trader/trading/` + `trader/strategy/auto_executor.py`, held at **0** diagnostics) and **advisory** (`trader/data/`, `trader/simulation/`, `trader/strategy/strategy_runtime.py`, `trader/sdk.py` — existing diagnostics baselined but can only ratchet down). A NEW diagnostic anywhere fails the gate. `--update` re-records the baselines (a human-reviewed act). The gate **fails closed**: if `ty` cannot be run, or prints no recognisable summary, that is a FAILED gate, not a pass — it previously reported "OK" with exit 0 whenever the toolchain was broken. `tests/test_verification_wiring.py` fails if a new module under `trader/trading/` or `trader/strategy/` is left in no scope. The `ApprovedOrder` capability token routes every placement through one chokepoint; note the token itself only proves *mint was called* (mint does not verify), so the authorization evidence is enforced at the chokepoint, which refuses an exposure-increasing token carrying no passing gate record. An **exit** exemption must name its justifying rule via `ExitReason`: `POSITION_CLASSIFIED` (the chokepoint corroborates the claim and logs disagreement; subsequent reduction-capacity checks can defer or refuse unsafe placement), `PROTECTIVE_CHILD` (a bracket TP/SL/trail leg — exit-class *by construction*, since its entry is staged `transmit=False` and unfilled, so no position exists to classify and it is deliberately NOT corroborated), or `VALIDATED_STANDALONE`. `tests/test_exit_reason_wiring.py` walks the AST and fails if any mint site can claim exit-class without stating a reason — the compensating control for `is_exit` being unverifiable wholesale. The chokepoint also enforces **structural sanity** (`trader/trading/order_structure.py`) on EVERY order including exits: a non-positive/non-finite quantity, a bad action, or a priced order type missing its price is refused before IB sees it. That check is old (it lived in `OrderValidator`) but until 2026-07-26 it was reachable only from `ExecutorCondition.SANITY_CHECK`, i.e. only from `mmr buy`/`mmr sell` — every automated order (approve, the AutoExecutor, bracket legs, the protective stop) goes through `place_expressive_order` → `subscribe_place_order_direct` and was never structurally checked, while `place_expressive_order` takes `quantity: float` straight from the client and `ExecutionSpec.validate()` rejects a missing limit price but not a zero one. It applies to exits because a malformed order is not a working exit (a SELL of NaN shares reduces nothing) — the decision is pure, `deal`-contracted, CrossHair-clean and mutation-tested at 96.6%.
- **Property layer — Hypothesis in `tests/invariants/`** (the human-owned spec — see below).
- **Contracts + symbolic execution — `deal` + CrossHair.** `deal` pre/postconditions live on the pure kernel functions (`order_math.whole_shares_for_notional`/`_floor_shares_for_notional`, `order_structure.structural_rejection`, `protective_stop.protective_stop_plan`, the `position_sizing` helpers, `data/proposal_transitions.py`); `uv run python scripts/crosshair_check.py` runs CrossHair symbolically over them (strictly stronger than Hypothesis's sampling — it already found a denormal-underflow bug the sampled tests missed). Also wired as a **manual-stage** pre-commit hook (too slow for every commit): `uv run pre-commit run crosshair-check --hook-stage manual`. The contracts double as runtime checks and test oracles. **For code that runs inside a service** (the first such module is `trader/trading/gateway_recovery.py`, called from trader_service's pulse) **use `deal.pre` / `deal.ensure` with `deal.safe` only - never `deal.has()` or `deal.pure`**: those two replace `socket.socket`, `sys.stdout` and `sys.stderr` for the whole process around every call, while other threads write and log. And annotate precisely: through a parameter annotated `object` CrossHair explores nothing and reports a broken function as confirmed.
- **Mutation testing — `mutmut` ("verify the verifier").** `scripts/run_mutation.sh` mutates the pure kernel and confirms the tests (esp. `tests/invariants/`) actually *catch* the change; `scripts/mutation_score.py` reports the score. **Always run via `scripts/run_mutation.sh`, never a bare `mutmut run`** — mutmut 3.x silently *skips* `@deal`-decorated functions (which is the entire contracted safety kernel) and reports a false 100%; the runner patches mutmut to mutate their bodies (never the contract lambdas). A surviving mutant = a real test gap (add a test) or a documented **equivalent** mutant (state why — the ledger of derivations is in `run_mutation.sh`). Do NOT change production code to raise the score — only add tests. The score is **machine-checked**: `scripts/mutation_baseline.json` records a per-module floor, `scripts/run_mutation.sh check` fails on any drop, and `scripts/run_mutation.sh baseline` re-records it (a human-reviewed act, after a FULL pass). It **fails closed** — a missing baseline, absent mutation data, or a baselined module that a partial run didn't exercise are all failures, never a silent pass. The gate score counts timeouts as caught, because mutmut's killed-vs-timeout split is timing-dependent and excluding them made identical runs disagree by ~0.1%.
- **Full suite:** `uv run python -m pytest tests/ --timeout=60 -q --ignore=tests/test_ibrx_async.py`.

**Git hooks** (install with `uv run python scripts/install_git_hooks.py`) include the `.env` credential index guard, a native pre-push guard covering every pushed ref's full history, and the existing **spec-protection guard** (`scripts/invariants_guard.py`: no single commit may touch both `tests/invariants/` and implementation — so a property can't be weakened in the same breath as the code it checks) plus the `ty` gate. `.pre-commit-config.yaml` supplies the commit and commit-message gates; CrossHair remains manual-stage. The native push guard is separate because pre-commit's push dispatcher selects only one ref from a multi-ref push. Only `.env.example` is permitted; no credential contents are read. Hooks are local and bypassable; install them in each clone. The repo has no CI.

**Norm:** a red invariant or a CrossHair/mutation counterexample means the *implementation* is wrong — never weaken a property to pass. Every counterexample becomes a pinned regression in `tests/invariants/` before its fix lands.

## Testing

Tests use pytest with shared fixtures in `tests/conftest.py`. All tests are unit tests that use temporary DuckDB databases (no IB connection required). The full suite (~10,990 tests as of 2026-12-12) runs with zero failures; it took between twenty-three and twenty-eight minutes on a busy shared machine on 2026-12-11 (it was about eight minutes at ~6,100 tests). About seven of those minutes are the ~350 tests that EXECUTE `scripts/ib_gateway_watchdog.sh` under bash in a sandbox (`tests/test_ib_gateway_watchdog*.py`, `tests/test_gateway_watchdog_reference.py`, the closed-loop tests of `tests/test_gateway_recovery_trader.py`): a subprocess per case, deliberately. Run it in the uv venv (a bare system interpreter lacks `twelvedata` and errors at collection):

```bash
uv run python -m pytest tests/ --timeout=60 -q --ignore=tests/test_ibrx_async.py
```

Known flake: `test_bar_size_filtering.py::TestNewStrategies::test_vbt_macd_bb_strategy` occasionally fails in the full run (numba/vectorbt ordering interaction) but passes in isolation and on re-run.

**Driving uv from another Python environment (agent harnesses):** if the calling process has `VIRTUAL_ENV`, `UV_PROJECT_ENVIRONMENT`, `UV_RUN_RECURSION_DEPTH` or `CONDA_PREFIX` set (llmvm, a conda shell), `uv run` targets THAT environment: on 2026-11-06 it replaced 36 packages in the harness's venv with mmr's pins and the run failed for lack of pytest. Strip those variables (`env -u VIRTUAL_ENV -u UV_PROJECT_ENVIRONMENT -u UV_RUN_RECURSION_DEPTH -u CONDA_PREFIX uv run ...`) so uv uses `mmr/.venv`. For the host CLI without uv, call `.venv/bin/python -m trader.mmr_cli` directly with stdin from `/dev/null`.

**No test starts a container runtime (2026-12-11).** `tests/conftest.py` installs `tests/container_runtime_guard.py` before any `trader` import: `docker` and `podman` resolve to stubs that record their arguments and exit 97, for the pytest process and every child it starts; `MMR_NO_CONTAINER_PROXY=1` is set for the session; and a session in which a stub was called FAILS, with a `container runtime reached` section naming the commands. It is the third guard of its kind beside `MMR_LOG_DIR` (logs) and `MMR_PYTEST` (live RPC ports), and the reason is the same: on a Docker install the host CLI re-executes every DuckDB-backed command inside the running container, and the only thing that kept a test's `mmr <argv>` on the host was that variable, which PRODUCTION code reads. A mutation run edited the line and ran the CLI tests: 220 commands ran in the live paper container as operator (a strategy switched on, `position_sizing.yaml` reset by `session reset`, proposals created, a backtest run deleted; `approve 42` ran six times and did nothing only because 42 was a dead proposal). A guard inside the code under test is removed by the edit it is supposed to survive; a stub on `PATH` is not. A test that needs a runtime puts its own fake FIRST on `PATH` (`tests/test_cli_container_proxy_signals.py`) or stubs `shutil.which` / `subprocess` (`tests/test_cli_container_proxy.py`). **It covers pytest only:** a script, a probe or a mutation driver run outside pytest that can reach `mmr_cli._maybe_proxy_to_container` or the mmr-skill helpers needs stub `docker` / `podman` first on `PATH` by hand, and a scratch `HOME`.

`test_ibrx_async.py` is excluded because it spins up long-lived asyncio tasks that interact with a mocked ib_async event loop; it works in isolation but flakes in the full suite.

Fixtures include edge-case OHLCV shapes (`ohlcv_with_gaps`, `ohlcv_high_volatility`, `ohlcv_zero_volume`, `ohlcv_halted`) in addition to the clean `sample_ohlcv`. Use the edge-case ones when testing indicator computation, position sizing, or backtesting against realistic-ugly data.

Key behaviour-focused test files:

- `test_clientserver_rpc.py` — RPC error-type preservation, dill whitelist/strict-mode policy, in-process round-trip with a threaded server, error replies for refused payloads
- `test_serialization_security.py` — restricted-unpickler boundary: gadget globals refused, guarded getattr/_load_type, legit domain payloads survive
- `test_trading_runtime.py` — PnL subscription lock, off-loop portfolio routing, bracket-order rollback, exit-class predicate (`order_reduces_exposure`), fail-closed missing gate, `place_standalone_order` exit-class refusal
- `test_executioner.py` — trading filter + risk gate rejection paths, `skip_risk_gate` ignored (deprecation), exit-class exemption, IB account mismatch
- `test_risk_gate.py` — tri-state checks, not-evaluable inputs refuse opens, `ORDER_SUBMITTED` rate counting, `RiskLimits.load` validation
- `test_order_math.py` — `whole_shares_for_notional` floor/refuse postconditions, float-boundary step-down, multiplier handling
- `test_order_validator.py` — structural refusals name the offending value; basket all-or-nothing (one bad leg rejects the whole basket)
- `test_gauntlet.py` — gauntlet stages (import allowlist, lookahead, battery, PSR), hash-keyed store, deploy/enable/arm refusals
- `test_strategy_runtime_reconcile.py` — load-strategy sandbox (absolute-path + traversal rejection, `sys.modules` collision), config-reload resilience (`yaml.safe_load`, partial-write mtime handling)
- `test_propose_approve_integration.py` — end-to-end propose → approve → execute, failure-path transitions to `FAILED`, state-machine enforcement
- `test_backtester.py::test_no_lookahead_fill_at_next_bar_open` — hand-crafted bars that prove `next_open` fills come from bar t+1's open
- `test_backtest_stats.py` — PSR monotonicity, bootstrap CI tightness with sample size, MC streak expectations, graceful degradation below minimum samples
- `test_backtest_params.py` — type coercion across int/float/bool, class-attr shadowing vs class mutation, upper-case typo rejection, lower-case params-dict idiom
- `test_backtest_highlighting.py` — composite-score ranking + per-metric classifier thresholds
- `test_sweep.py` — sweep lifecycle (create / finalize / get / list), manifest validation (missing fields, scalar-instead-of-list, mutually-exclusive symbol sources), digest-markdown shape, crash-safe digest writing
- `test_portfolio_risk.py::TestSignedExposure` — hedged vs stacked correlation clusters, long/short exposure breakdown
- `test_ib_gateway_watchdog.py` (the API-port trigger, untouched since before the second trigger) and `test_ib_gateway_watchdog_session.py` (the second trigger) — both EXECUTE `scripts/ib_gateway_watchdog.sh` under bash with stub binaries and a fake clock (in the session file one that can fail and one that can ANSWER with something that is not a time, at every reading or at one): the two triggers never restart twice inside one cooldown, and every fail-closed case (a damaged, stale, future-dated, foreign or unreadable statement, an invalid stamp, no clock, a failed write) restarts nothing. "Every rule has a case that fails without it" is a claim about these tests, and three reviews, and a pass made after the second, each found it wrong: `scripts/watchdog_shell_mutants.py` is the list of wrong scripts that checks it, and `--every-test` is how a rule missing from the list is found. `test_gateway_wrong_code_lists.py` is the part of that which runs in the suite: every entry of the two lists (the script's, the trader glue's) still finds its text exactly once and names a test that exists, and the counts CLAUDE.md and `docs/MONITORING.md` give are the lists' own. `test_gateway_watchdog_reference.py` holds the script to the Python model (a differential sampler, and the tables both are run against); `test_gateway_recovery_trader.py` drives the real Trader methods with the incident's IB texts and ends with the Trader's statements read by the real script
- `test_duckdb_store.py::TestConcurrentAccess` — multi-thread write serialization
- `test_container.py::TestContainerHardening` — missing-param diagnostics, env-var coercion, YAML safety

**`tests/invariants/` is the human-owned safety spec.** It states the safety properties as executable tests (exit-class orders never refused, gates fail closed, share conversion never exceeds the sized notional, unpickler refuses gadget globals, no-PASS strategies can't arm). Policy: **agents may not weaken, loosen, or delete a property to make an implementation pass** — a red invariant means the implementation is wrong, unless a human explicitly revises the spec. Counterexamples found in the field become pinned regression tests in this suite before their fix lands, and stay forever. **Revising a property requires the four-point protocol** (`tests/invariants/README.md`), and the pre-commit guard enforces it: a commit that REMOVES spec lines must carry, in its message, the counterexample, a falsification the reviewer can RUN, what is still caught, and one sentence naming what is now allowed that was not. Pure additions are never blocked. Override with `ALLOW_SPEC_REVISION=1`. This exists because the guard's other rule (spec and implementation may not move in one commit) is only mechanical — it stops the edit, not the argument, and a revision that cannot produce a falsification is a weakening.

Some test files have import errors due to missing optional dependencies (`aioreactive`) — these are pre-existing and can be ignored: `test_aiorx.py`, `test_aiozmq_simple.py`, `test_disposable.py`, `test_mmr_client.py`, `test_mmr_server.py`, `test_perf2.py`, `test_performance.py`.

## Writing a Strategy

Strategies have **two dispatch APIs**; subclass `trader.trading.strategy.Strategy` and implement at least one:

1. **`on_prices(prices)`** — called per bar with the accumulated window. Simple; fine for pandas `.rolling()`.
2. **`precompute(prices) + on_bar(prices, state, index)`** — the **fast path**. `precompute` runs once on the full history; `on_bar` reads precomputed arrays by index. Essential for vectorbt/numba/scipy indicators — a 30-day × 1-min run on `SMICrossOver` went from **hanging > 4 min** (`on_prices`, O(N²)) to **~1 s** (`precompute` + `on_bar`, O(N)) with identical trades.

The backtester calls `on_bar` by default; if a strategy doesn't override it, the default impl falls back to `on_prices(prices.iloc[:index+1])` — so legacy strategies keep working unchanged. The live strategy runtime still dispatches via `on_prices` — executed in a spawned child process per strategy, with a 5 s per-callback budget by default — so vectorbt strategies should implement both methods (vectorbt in `on_prices` is fine live — it's only the backtest replay that makes it catastrophic).

**Lookahead contract for `precompute`**: values returned must be aligned 1:1 with `prices` such that position `i` depends only on bars `[0..i]`. Rolling/EWM/vectorbt indicators satisfy this; `shift(-1)`, centered rollings, full-series normalization (`x / x.mean()`), and `fit_transform` on the complete history do not. Use `trader.simulation.lookahead_check.assert_no_lookahead(strategy, prices)` in your strategy's test file — it runs `precompute` on the full series AND on progressively-truncated copies and asserts past-index values don't shift when future bars are hidden, catching the common leak patterns before they ship. See `skills/mmr-skill/references/STRATEGIES.md` for a full fast-path example.

**Tunable parameters**: declare them as upper-case class attributes (`EMA_PERIOD = 20`, `BAND_MULT = 2.0`) so `mmr strategies inspect` can surface them and `mmr backtest --param EMA_PERIOD=15` / `mmr bt-sweep --grid '{"EMA_PERIOD":[10,20,30]}'` can override them without touching the class. `Backtester.apply_param_overrides` uses `setattr` on the instance (not the class), so parallel subprocess-level sweeps don't stomp on each other. Lower-case `self.params.get('key', default)` access still works — those keys land in `StrategyContext.params` instead of as instance attributes, and `strategies inspect` surfaces them too by scanning `self.params.get()` AST calls. Prefer the upper-case class-attr style for new strategies; the type is inferred from the default value and enforced on overrides (typos raise `ValueError` listing known tunables).

### Legacy `on_prices`-only example:

```python
from trader.trading.strategy import Strategy, Signal
from trader.objects import Action

class MyStrategy(Strategy):
    def on_prices(self, prices):
        # prices is a DataFrame of accumulated OHLCV data
        if some_buy_condition(prices):
            return Signal(source_name=self.name, action=Action.BUY, probability=0.8)
        return None
```

Register in `config_defaults/strategy_runtime.yaml`:

```yaml
strategies:
  - name: my_strategy
    module: strategies.my_strategy
    class_name: MyStrategy
    bar_size: "1 min"
    conids: [265598]  # AAPL — use current conIds, verify with `mmr resolve AAPL`
    historical_days_prior: 5
```

**Important**: ConIds can change. Always verify with `mmr resolve SYMBOL` before hardcoding. If a conId is stale, the strategy will log an error and be disabled — it will NOT silently subscribe to a different instrument.

## Claude Code Agent Workflow

### JSON Output

All CLI commands support `--json` for machine-readable output:

```bash
mmr --json portfolio
mmr --json resolve AAPL
mmr --json data summary
mmr --json backtest -s strategies/my_strategy.py --class MyStrategy --conids 265598
```

JSON output always follows the structure `{"data": ..., "title": ...}` for data commands and `{"success": bool, "message": ...}` for status messages.

### Explore → Write → Backtest → Iterate → Deploy

**Step 1: Explore available data** (no service needed)
```bash
mmr --json data summary                                    # What data is in local DuckDB
mmr --json data query AAPL --bar-size "1 day" --days 30    # Read OHLCV from local store
#   each row carries `date` (ISO 8601 with offset); all-NULL placeholder rows are dropped
#   (count in `placeholders_dropped`) unless --include-placeholders
mmr data status                                            # Freshness per (universe, bar_size) job from data_refresh.yaml
mmr data compact                                           # Dead space per DuckDB file (read-only); --apply rebuilds, verified, old file kept
```

**Step 2: Download historical data** (no service needed, requires massive_api_key)
```bash
mmr data download AAPL MSFT --bar-size "1 day" --days 365  # Ad-hoc download
mmr data refresh us_top20_daily                            # Declarative — runs a named job from data_refresh.yaml
mmr data refresh --all                                     # All jobs (what pycron runs daily)
```

**Step 3: Create a strategy**
```bash
mmr strategies create my_strategy                          # Creates strategies/my_strategy.py
# Edit strategies/my_strategy.py with your logic
```

**Step 4: Backtest** (no service needed)
```bash
# Single run
mmr --json backtest -s strategies/my_strategy.py --class MyStrategy --conids 265598 --days 365

# Parameter sweep (cartesian product) — persists one backtest_runs row per combo
mmr bt-sweep -s strategies/my_strategy.py --class MyStrategy --conids 265598 --days 180 \
     --grid '{"FAST":[10,20,30],"SLOW":[40,50,60]}'

# Overnight multi-strategy sweep driven by a YAML manifest — cron-able
mmr sweep run ~/mmr-sweeps/nightly.yaml --dry-run   # expand + estimate
mmr sweep run ~/mmr-sweeps/nightly.yaml             # actually run
```

**Step 4b: Review results** (no service needed)
```bash
mmr sweep list                              # curated: what sweeps have ever run
mmr sweep show 7                            # leaderboard of sweep #7
mmr backtests                               # flat list, ranked by composite quality score
mmr backtests confidence 42 43 44           # PSR / t-test / bootstrap CI / skew / streak MC for N runs
mmr backtests show 42                       # full detail (summary + statistical confidence block)
cat ~/.local/share/mmr/reports/sweep_*.md   # morning digest
```

**Step 5: Run the gauntlet, then deploy to paper trading** (saving configuration alone is not deployment confirmation; verify the strategy service acknowledges the applied configuration)
```bash
# "No hash, no live": deploy/enable refuse unless the file's exact source
# SHA-256 holds a PASS gauntlet record. No override flag — fix the file and
# re-run. Any source edit changes the hash and requires a re-run.
mmr strategies gauntlet strategies/my_strategy.py --class MyStrategy
mmr strategies deploy my_strategy --conids 265598 --paper
# strategy_service auto-detects the YAML change within 30s, or force with:
mmr strategies reload
```

**Step 6: Monitor signals** (no service needed)
```bash
mmr --json strategies signals my_strategy
mmr --json portfolio                                       # Requires trader_service
```

### LLM Trading Loop

The preferred workflow for an LLM trading autonomously. Each step is designed to give the LLM the information it needs to make good decisions and catch mistakes before they become real trades.

**Step 1: Assess current state** (requires trader_service)
```bash
mmr --json portfolio-snapshot               # compact: value, P&L, top movers (~500 tokens)
mmr --json portfolio-diff                   # what changed since last cycle
mmr --json portfolio-risk                   # HHI, group budgets, warnings, summary
mmr --json session                          # sizing config, remaining capacity
```
Use `portfolio-snapshot` and `portfolio-diff` every cycle — they're small. If `portfolio-diff` shows `unchanged_count == position_count` (nothing moved), skip the ANALYZE/PROPOSE phases entirely. Only pull the full `portfolio-risk` report when something moved or before approving a trade. The session status shows `remaining_positions` — if at the limit, the LLM should stop proposing.

**Step 2: Scan for opportunities**
```bash
mmr --json ideas momentum --num 10          # US stocks via Massive (~4s)
mmr --json ideas gap-up --tickers AAPL MSFT NVDA  # Specific tickers
mmr --json ideas momentum --location STK.AU.ASX --tickers BHP RIO  # International via IB
```

**Step 3: Research candidates**
```bash
mmr --json snapshot AAPL                    # Current price + bid/ask
mmr --json news AAPL --detail               # Recent news + sentiment
mmr --json ratios AAPL                      # P/E, ROE, D/E, etc.
```

**Step 4: Create proposals with group tagging**
```bash
mmr --json propose AAPL BUY --market --confidence 0.7 --group tech \
  --reasoning "Strong momentum, RSI 65, above 200-day MA" --source llm
```
Returns JSON with `proposal_id`, `sizing_result` (reasoning chain), `amount`, `group`. Position sizing is automatic: `base × risk × confidence × ATR_volatility`. The `--group` flag auto-registers the symbol into the named group.

**Step 5: Review before approving**
```bash
mmr --json proposals                        # List pending proposals with sizing details
mmr --json proposals show 42                # Full detail — check sizing_result.reasoning
mmr --json portfolio-risk                   # Re-check: would this trade cause any warnings?
```
The LLM should check: (1) the sizing reasoning makes sense, (2) no new risk warnings would be triggered, (3) the group isn't going over budget.

**Step 6: Approve or reject**
```bash
mmr approve 42                              # Execute (requires trader_service)
mmr reject 42 --reason "Group over budget"  # Reject with reason
```

**Key design decisions for the LLM loop:**
- **Propose first, execute later**: The propose→review→approve pipeline means the LLM never places a trade without a chance to review. An LLM can propose freely (no service needed) and review the sizing/risk before committing.
- **ATR-inverse sizing**: The LLM doesn't need to reason about position size — volatile stocks automatically get smaller positions. A $1M account with 2% base, NVDA (3.5% ATR) gets ~$10K while JNJ (1.8% ATR) gets ~$19K.
- **Group budgets as soft limits**: Over-budget groups produce warnings, not rejections. The LLM sees the warning and decides whether to proceed (maybe it has a strong thesis) or redirect to an under-allocated group.
- **Risk report before and after**: Running `portfolio-risk` before proposing catches existing issues; running it after proposing (before approving) catches issues the new trade would create.
- **Snapshot/diff for context efficiency**: `portfolio-snapshot` (~500 tokens) and `portfolio-diff` (only deltas) replace the full `portfolio` call (~2000+ tokens) for loop monitoring. The LLM should use these for every cycle and only pull full portfolio when investigating specific positions.
- **JSON everywhere for the loop**: `propose --json` returns structured data (proposal_id, sizing_result), `portfolio-snapshot`, `portfolio-diff`, `portfolio-risk`, `session`, `group list` all return JSON. The LLM never needs to parse Rich tables during autonomous operation.

### Command Service Requirements

**No service needed** (fully local):
- `data summary`, `data query`, `data download`, `data refresh`, `data status`, `data audit`, `data compact`, `data backup`
- `backtest` / `bt`, `bt-sweep`, `sweep run/list/show`
- `backtests list/show/compare/confidence/archive/unarchive/delete`
- `strategies create`, `strategies inspect`, `strategies gauntlet`
- `strategies signals`, `strategies backtest`
- `universe list`, `universe show`, `universe create`, `universe delete`, `universe remove`, `universe import`
- `propose`, `proposals`, `reject`
- `group list`, `group create`, `group delete`, `group show`, `group add`, `group remove`, `group set`
- `session`

**Host vs container (important if you run `mmr` from the host):** `trader.yaml` has ONE `duckdb_path` (`~/.local/share/mmr/data/mmr.duckdb`), and that config file is bind-mounted — but compose overlays `data/` with the `mmr_db_data` volume, so the same path string resolves to a **different file** on the host than in the container. RPC-backed commands (`status`, `portfolio`, `orders`, `verify`, `buy`/`sell`, `approve`, `snapshot`) work correctly from the host because the ZMQ ports are mapped to 127.0.0.1. DuckDB-backed commands (`backtests`, `sweep`, `data *`, `proposals`, `universe`, `group`, `session`) would read a host-side stub — and DuckDB *creates* it on open, so they used to return `{"data": []}` rather than failing. `docker.sh up()` now writes a `.db_in_container_volume` marker into the host data dir (invisible inside the container, since the volume covers it) and `DuckDBConnection.__init__` raises `ShadowedDatabaseError` when it opens a DB next to that marker. **Since 2026-11-05 the host CLI proxies DB-backed commands into the container automatically** (`mmr_cli._maybe_proxy_to_container`: when the host DB is shadowed and `mmr-mmr-1` is running it runs `docker exec -u trader ... mmr <argv>`, interactively with a pty when attached to a terminal), so `mmr proposals` / `mmr data query` from the host read the live DB. It is a no-op inside the container, for non-DB commands, with `MMR_NO_CONTAINER_PROXY=1`, or when docker / the container is unavailable (the store then refuses loudly as described). Set `MMR_ALLOW_HOST_DB=1` to deliberately use a separate host-side database instead. `status` degrades gracefully (it drops the `pending_proposals` field rather than reporting it from the wrong DB). Note the errors render as messages and still exit 0, per CLI convention — `verify` is the one command that asserts with a non-zero exit.

**Requires trader_service**:
- `portfolio`, `positions`, `orders`, `trades`, `account`, `status`
- `buy`, `sell`, `cancel`, `cancel-all`, `close`
- `resize-positions` (reads portfolio + orders, places market orders + protective orders)
- `resolve`, `snapshot`, `depth`
- `approve`
- `portfolio-risk` / `prisk` (reads live portfolio for risk analysis)
- `portfolio-snapshot` / `psnap` (compact portfolio JSON)
- `portfolio-diff` / `pdiff` (delta since last snapshot)
- `strategies enable`, `strategies disable`, `strategies reload`
- `strategies deploy`, `strategies undeploy` (write the YAML locally, then wait for strategy_service to acknowledge the applied configuration — offline they report `success: false`)
- `strategies adopt NAME CONID --attest [--avg-cost X]` (strategy_service: assigns an ownership epoch + cost basis to a holding attributed before ownership epochs existed, so the executor can close, emergency-close and re-protect it; the broker position must corroborate the attributed quantity)
- `strategies intents`, `strategies resolve-intent ID --reason --attest` (forwarded to strategy_service: the executor's SQLite intent journal and the operator resolution of an intent that provably produced no broker order — the server refuses when IB shows a matching live order)
- `reservations`, `reservations settle INTENT CLIENT_ID ORDER_ID --reason --attest`, `restore-ack [--status | --reason --attest]` (trader_service: the three operator release acts behind a *deferred* exit — an unconfirmed-send reservation, a never-submitted intent, a restore marker. Each requires `--attest`, is operator-role only, records an audit event, and is never run automatically; see `docs/MONITORING.md` "Triage order" step 5)
- `listen`, `watch`
- `ideas --location` (IB path for international markets)
- `scan` (IB scanner)

**Requires massive_api_key only** (no service):
- `data download`
- `financials`, `options`, `news`, `movers`
- `ideas` (without `--location` — default Massive path)

### ConId Lookup

Symbols in DuckDB are stored by conId (IB contract ID). To find a conId:
```bash
mmr --json resolve AAPL    # Returns conId in JSON data
```

Common conIds: AAPL=265598, MSFT=272093, NVDA=4815747. Note: conIds can become stale — always verify before use.

The CLI takes SYMBOLS, not conIds: a digits-only argument is read as a ticker (Tokyo and Hong Kong tickers are numbers), and one that is also the conId of a locally known instrument is refused rather than guessed — name the symbol, or add `--exchange` for the numeric ticker.

### Valid Bar Sizes

`1 secs`, `5 secs`, `10 secs`, `15 secs`, `30 secs`, `1 min`, `2 mins`, `3 mins`, `5 mins`, `10 mins`, `15 mins`, `20 mins`, `30 mins`, `1 hour`, `2 hours`, `3 hours`, `4 hours`, `8 hours`, `1 day`, `1 week`, `1 month`

### Strategy File Conventions

- Strategy files live in `strategies/` directory
- File name: `snake_case.py` (e.g. `my_strategy.py`)
- Class name: `CamelCase` (e.g. `MyStrategy`)
- Must subclass `trader.trading.strategy.Strategy`
- Must implement at least one of `on_prices(self, prices)` or the precompute+`on_bar` pair
- DataFrame columns: `open`, `high`, `low`, `close`, `volume`, `vwap`, `bar_count`, `bid`, `ask`, `last`, `last_size` (DatetimeIndex named `date`)

### Command Latency Reference

All timings measured on local macOS. Network commands (download) depend on Massive.com API latency. Set appropriate timeouts — in particular, 1-min backtests on 16K+ bars take 10-15s.

#### Data Download (`mmr data download`)
Downloads historical data from Massive.com REST API to local DuckDB. Sequential per symbol (not parallelized).

| Operation | Time | Notes |
|-----------|------|-------|
| 1 symbol, daily, 30 days (~21 bars) | ~3s | Includes API round-trip + DuckDB write |
| 1 symbol, daily, 365 days (~252 bars) | ~3s | Same API call, slightly more data |
| 1 symbol, 1-min, 30 days (~15K bars) | ~4s | Larger payload, single API call |
| 3 symbols, daily, 365 days | ~4s | ~1s per symbol after first |
| 5 symbols, daily, 365 days | ~6s | Downloads are sequential |

**Massive API behavior**: Returns up to 50,000 bars per call. For 1-min data, 30 days is ~15-20K bars (within single call). The API may return NaN/null rows for future dates or market holidays — the backtester drops these automatically.

#### Data Query (`mmr data query`)
Reads from local DuckDB. Very fast.

| Operation | Time |
|-----------|------|
| `data summary` (list all symbols/bar sizes) | ~1.5s |
| `data query SYMBOL --days 30` | ~2s |

#### Backtesting (`mmr backtest`)
CPU-bound bar-by-bar replay. Time scales with number of bars × strategy complexity.

| Operation | Time | Notes |
|-----------|------|-------|
| Daily, 1 symbol, 252 bars (simple strategy) | ~1.5s | MA crossover, RSI, mean reversion |
| Daily, 1 symbol, 252 bars (vectorbt strategy) | ~4s | First run includes numba JIT compilation |
| Daily, 3 symbols, 252 bars each | ~2.5s | Multi-conid merges timelines |
| 1-min, 1 symbol, 16K bars (simple strategy) | ~14s | Before 2026-11-05 (per-bar pandas groupby/concat, O(N²)) |
| 1-min, 1 symbol, 55K bars (ORB, `precompute`/`on_bar`) | ~0.35s loop (+~1s CLI startup) | After 2026-11-05: timeline resolved once into numpy positions (`_BarTimeline`); was ~23s live. Results bit-identical (`tests/test_backtester_pin.py`). `on_prices`-only strategies still pay their own O(N²) `prices.iloc[:i+1]` recompute — implement `precompute`/`on_bar` |

**Vectorbt note**: Strategies using `vectorbt` indicators (e.g. `VbtMacdBB`) incur a one-time ~2s numba JIT compilation penalty on first run. Subsequent runs in the same process are fast. The JIT also produces verbose DEBUG logs from numba — these are harmless.

#### Ideas Scanner (`mmr ideas`)

| Operation | Time | Notes |
|-----------|------|-------|
| `ideas` (Massive, movers, momentum preset) | ~4s | 2 snapshot + ~40 indicator calls (parallelized) |
| `ideas momentum --tickers AAPL MSFT AMD` | ~2s | 1 batch snapshot + ~6 indicator calls |
| `ideas --presets` | ~1s | No API calls, prints preset table |
| `ideas volatile --num 25` | ~4s | Same as movers, just more output rows |
| `ideas momentum --location STK.AU.ASX --tickers BHP CBA CSL` | ~30-90s | IB path: sequential snapshots + history |

#### Strategy Management
All local file/YAML operations.

| Operation | Time |
|-----------|------|
| `strategies create name` | ~2s |
| `strategies deploy name` | ~2s |
| `strategies list` | ~2s |

#### Test Suite
| Operation | Time |
|-----------|------|
| Full suite (`tests/`, ~10,990 tests, `--ignore=tests/test_ibrx_async.py`) | 23 to 28 min on a busy machine (2026-12-11); ~7 min of it is the bash-watchdog sandbox |
| Single test file | ~1-2s |

#### Live stack (host CLI → container, measured 2026-11-06, paper)
| Operation | Time |
|-----------|------|
| Most RPC/DB commands (`status`, `orders`, `strategies`, `reservations`, `proposals`) | ~0.55s |
| `snapshot X --source ib` (warm ticker / cold ticker) | ~0.7s / ~1-2.5s |
| `scan --num 20` (cold, 19 concurrent IB snapshots incl. close/volume grace) | ~7.8s |
| `data summary` | ~1.8s |
| 16 concurrent mixed commands | ~4s wall, no errors |
| Dashboard: 1 request / 20 concurrent | ~0.1s / ~2.6s each (single-threaded; fine for one operator) |

#### Python Import Overhead
Every one-shot `mmr` command pays Python startup + `import trader.mmr_cli`. That import was ~0.85-1.1s until 2026-11-05, mostly scipy.stats (~400ms, from two rarely-used helpers in `trader/common/helpers.py`) and exchange_calendars (~200ms); both are now imported inside the functions that use them and the import measures ~0.35s (median of 7, `python -c 'import time;t=time.perf_counter();import trader.mmr_cli;...'`). The remainder is pandas/pyarrow/duckdb/ib_async, which the sdk needs at module level. `tests/test_cli_import_time.py` fails if scipy, exchange_calendars, bs4, plotille or pypager reappear on that path — keep heavy, rarely-needed imports function-local in any module the CLI imports (`python -X importtime -c 'import trader.mmr_cli'` shows what's costing).
