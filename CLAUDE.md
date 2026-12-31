# CLAUDE.md

What a session needs before it touches MMR. The detail behind it - every dated
change, incident, measurement and known limit - is in
[`docs/BEHAVIOUR.md`](docs/BEHAVIOUR.md), moved there word for word on
2026-12-22. **Before you change a subsystem, read its section there:**
`grep -n '^## ' docs/BEHAVIOUR.md` lists them, and a function's name finds its
history. Where this file and the code disagree, the code is what runs: say so.

| Before | Read |
|---|---|
| changing anything between a signal or a command and a broker order | [`docs/STRATEGY_EXECUTION_CONTRACT.md`](docs/STRATEGY_EXECUTION_CONTRACT.md); in `BEHAVIOUR.md` "Risk gate", "Signal auto-execution" and "Behaviours changed 2026-12-13 to 2026-12-16"; the function's entry in [`docs/REMEDIATION_2026-12.md`](docs/REMEDIATION_2026-12.md) with its "Not built / handed back" line; [`docs/EXECUTION_MODEL.md`](docs/EXECUTION_MODEL.md) |
| resuming operational work | `docs/OPERATIONAL_STATE.md`: armed strategies, positions, restart policy. Local only, never in a clone ([why](docs/OPERATIONAL_STATE.README.md)) |
| watching a live session, or a gateway problem | [`docs/MONITORING.md`](docs/MONITORING.md) |
| believing a backtest | [`docs/STRATEGY_EVALUATION.md`](docs/STRATEGY_EVALUATION.md) and [`docs/RESEARCH_LOG.md`](docs/RESEARCH_LOG.md). **No positive research result survives.** PSR is not a gate |
| being woken by prices, signals, fills | [`docs/TRIGGERS.md`](docs/TRIGGERS.md) |
| looking for open work | [`docs/AUDIT_2026-12-22.md`](docs/AUDIT_2026-12-22.md), [`docs/AUDIT_ROADMAP.md`](docs/AUDIT_ROADMAP.md) ("What is open"), Part B of [`docs/AUDIT_2026-11-14.md`](docs/AUDIT_2026-11-14.md) |

**Rules that hold everywhere**

1. **An exit that goes out today still goes out**, at the size it was asked for
   and no later. A repair may refuse or report more for an OPENING order. Show
   it by comparing the exits with the tree before the change.
2. **A test that is red means the code is wrong**, until shown otherwise.
   `tests/invariants/` is the owner's specification: never weaken it to pass.
3. **A known defect is pinned** as a strict expected failure. The pin comes off
   only with the repair. Many wait for the owner's decision, not for code: look
   before you assume.
4. **This repository is public.** No account number, login, balance, position or
   key in code, tests, commits, documents or printed output.
5. A deploy (`./docker.sh -b/-g/-s/-a`) refuses code that has not passed a whole
   run of the test suite: `scripts/suite_gate.py run`. Strategies are exempt: the
   gauntlet judges them, but an armed one runs its new source after a sync.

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

trader.trigger_service ──► TriggerService (triggers/service.py): tells `mmr triggers wait` when a price, signal, order or holding does what was asked
                             └── ZMQ RPC Server (port 42007); a side service: no order, and nothing waits for it

trader.mmr_cli ──► ZMQ RPC Client → trader_service / strategy_service
pycron/pycron.py ──► Cron scheduler (db_backup, data_refresh_*, data_audit, sleeve_upkeep, preflight_*) — services are launched directly by scripts/start_services.sh (the engine behind ./run.sh)
```

### Key Patterns

**Dependency injection**: `Container.resolve(Type)` introspects `__init__` parameter names, matches them against env vars (uppercased) then config YAML values, and constructs the instance. Two parameters are the Container's own and are never filled from the environment or from a key of that name in the file (`Container._OWNED`): `paper_trading` is always the flag of the resolved `trading_mode` (`PAPER_TRADING` is no longer read: a value that disagrees with the mode is one ERROR line per Container, a malformed one still refuses the constructor), and `config_findings` is what this Container found in the `trader.yaml` it loaded that nothing understands (a top-level key stated twice is detected while loading, because the parsed document cannot show it). Constructor param names must match config keys. Missing required params raise `ContainerResolutionError` naming the param (not a cryptic `TypeError`). Env vars are coerced to the annotated type (`int`/`float`/`bool`); malformed values raise with the offending var + value. Singleton init and the type-instance cache are thread-safe, and circular dependencies during `resolve()` are detected and raised as `ContainerResolutionError`. YAML config is loaded with `yaml.safe_load` — `!!python/object` tags are refused.

**Messaging (pyzmq)**: everything between processes is ZeroMQ, in `trader/messaging/clientserver.py`.
- **RPC** (42001 trader, 42003 data, 42005 strategy): DEALER/ROUTER, msgpack, blocking request and reply. Methods carry `@rpcmethod` on the `*_service_api.py` classes. Server exceptions are rebuilt on the client; unknown types arrive as `RPCError`. A direct order (`buy`, `sell`, `close`) is answered `UNKNOWN: ... did not confirm within 27s` when its placement has not ended by then and the placement runs on: **do not resend; read `mmr orders` and `mmr reservations`.** `approve`, the emergency close and `protect` have no server deadline; the caller's 30 s is their bound.
- **PubSub** (42002): one-way ticker broadcast from a bounded queue of 1,024. A full queue rejects and counts; it never stalls the trading loop. A stream asked for with `publish_contract` (strategies, holdings) is never ended; one that only a viewer asked for (`view_contract`: `mmr listen`, `MMR.subscribe_ticks`) ends when the viewer stops, or 90 to 120 s after it was killed.
- **MessageBus** (42006): routed strategy signals, with subscriptions the server knows.

**Serialization**: msgpack with extension types; anything else is a dill payload that goes through a restricted unpickler which is always on. It resolves names from one exact table, calls only what that table grants, and never runs `__init__`. **To put a new type on the wire: one line in `_DILL_GLOBALS` and one instance in `tests/wire_corpus.py`.** pandas objects cross as Arrow at the top level and are refused inside a pickled object. A refused payload is an error reply, not a timeout.

**Storage (DuckDB)**: `trader/data/duckdb_store.py` opens a short-lived connection per call, under a per-file lock. One process at a time can write a file; others retry for up to 32 attempts. Intent and execution state is a SQLite WAL file beside it. Nothing writes an unvalidated bar: `TickData.write()` drops impossible rows into `tick_data_quarantine` and says so. `tick_data` has **no index on purpose** (it bloated the file twentyfold): do not add one without measuring. `mmr data compact` reports dead space and, with `--apply`, rebuilds the files while no market is open. The live files are in a Docker volume; take snapshots with `./docker.sh -B [name]`. A snapshot copies the journal before the inventory.

**Data quality**: pure rules in `trader/data/bar_quality.py`, applied when a bar is written and again by the nightly `mmr data audit` against `scripts/data_quality_baseline.json`. `error` means it cannot have happened, `warn` that it is suspicious. Before accepting a large jump into the baseline, compare it with another source: a constant ratio before a date is a split seam, not a price.

**Event store**: `trader/data/event_store.py` records trading events (signals, orders, fills, rejections) in DuckDB for audit trail and risk gate lookback. All writes and queries use the atomic `DuckDBConnection.execute`/`execute_atomic` APIs — earlier versions leaked connections on the hot path.

**Risk gate** (`trader/trading/risk_gate.py`; the whole story in `docs/BEHAVIOUR.md`):
- **Only opening orders are judged.** `Trader.order_reduces_exposure()` classifies an order against the live broker position (of a currency pair: against what MMR's own fills add up to where IBKR's row is only its own omission of the first trade, `pair_holding.py`): a SELL against any long, or a BUY against any short, is an exit whatever its size. `Trader.split_for_order()` is the one place that decides how much of an order opens; the part beyond the position is a separate, gated opening.
- **An input that applies and cannot be read refuses the opening** (`unevaluable:`): daily P&L, NetLiquidation, price, position, order history, exchange rate, leverage. `skipped:` means the check does not apply. Never fold the two together.
- An opening that is sized or valued on a quote needs one that is live, not halted and at most `opening_quote_max_age_s` (60 s) old.
- An opening in a currency the account holds none of is valued at IB's last price of its pair with the dollar, five days old at most (`pair_rate.py`). An exit never asks for it.
- The daily loss is IBKR's figure of the account without the amounts of own currency trades, which IBKR books in it as a loss (a purchase) or a gain (a sale), and never better than what the account's worth has lost since the first of them (`currency_day.py`; kept over a restart in `<duckdb_path>.currency_day.json`).
- The order rate and the per-strategy cap count under the owner name that is stamped on the order.
- An opening that states a price the exchange does not have (the step can depend on the price): `propose` names the two nearest and notes it, and `approve` refuses by the note, without asking (`price_steps.py`).
- With `require_proposal_approval` on, a direct order never carries the authority to open. `mmr close` only ever reduces.
- While the trader knows that its picture of a position is behind (its own fill not yet reported, positions unread after a connect), an order waits up to 3 s before the account order lock and is then judged afresh.
- Limits come from `risk_limits:` in the `trader.yaml` the service was started with. Anything there that is not understood starts the service, says so, and refuses every opening until a restart on a corrected file.

**Position sizing**: `trader/trading/position_sizing.py` computes position sizes based on confidence, risk level, ATR volatility, portfolio state, and liquidity (ADV, spread). The sizing pipeline is: `base_position × risk_multiplier × confidence_scale × volatility_adjustment`. Volatile stocks (high ATR%) automatically get smaller positions; stable stocks get larger ones. Configured via `config_defaults/position_sizing.yaml`. Used automatically by `propose` when no quantity/amount is specified. For an option, a future or a currency pair with no size there are two rules: a proposal the position read shows as REDUCING a holding of the pinned conId is sized as before, on the quote and bars of the stock that carries the symbol; anything else - an opening, or an exit the read cannot show (the read fails, the account reads flat, no pin) - is sized on the instrument's OWN quote with no volatility adjustment (`sizing_result.volatility_used` is false). When that gives no size the proposal is stored unsized, `approve` sends nothing, and `sizing_result.advice`, the approve reply and a `NOT SIZED` line of `mmr propose` say to state a quantity or an amount, or, to exit a holding, a quantity or `mmr close`. Under the shipped `position_sizing.yaml` the own quote of nearly every option or future gives no size on an account under about 167,000 at confidence 0 (the wide spread halves the amount and the minimum-position floor then makes it zero).

**Position groups**: `trader/data/position_groups.py` stores named groups with allocation budgets in DuckDB (e.g. "mining" at 20% max). The `propose` command accepts `--group` to tag trades and auto-register membership. The portfolio risk analyzer checks group allocations against budgets.

**Portfolio risk**: `trader/trading/portfolio_risk.py` analyzes concentration (HHI), position weights, group budget compliance, and return correlation clusters. It reports both gross and signed exposure (`gross_exposure_pct`, `net_exposure_pct`, `long_exposure_pct`, `short_exposure_pct`) so hedged books aren't mis-flagged as concentrated. HHI is computed on gross weights (risk-exposure view); concentration warnings fire on gross (>10% warning, >15% critical), but correlation-cluster warnings fire on *signed* combined weight — a correlated long/short pair nets near zero and is correctly treated as hedged, not clustered. The plain-English summary explicitly notes "hedged" when gross and |net| diverge. A check that could not be made (no prices, an unreadable group store) is listed under `unavailable` and as a `NOT CHECKED` warning: an empty warning list alone does not say that everything was looked at. Correlation uses the stored prices of the conId that is held. `currency_exposure` has the cash and the holdings of each foreign currency: IBKR lists no position for a currency pair, and it is in none of the other figures (`mmr positions` lists one that MMR has traded, by its own fills).

**Trading filter**: `trader/trading/trading_filter.py` enforces symbol/exchange denylist/allowlist rules. Checked by the executioner and risk gate before any order placement.

**Portfolio resizing**: `resize-positions` trims a position that has no working exit on that side, with a market order. A protected position is DEFERRED unchanged, and so is any grow. IB refuses to change an order's OCA group after it was placed, and **a rejected modification reads as a cancel of the original in ib_async**: nothing here modifies a working order. `place_standalone_order()` only ever reduces.

**Signal auto-execution** (`trader/strategy/auto_executor.py`; the whole story in `docs/BEHAVIOUR.md`): a strategy with `auto_execute: true` trades through the same proposal, sizing and gate path as an operator.
- **Long only, one lot** by default. BUY opens; SELL closes the quantity attributed to the strategy, never more than the broker reports; `pyramid_max_adds` allows bounded adds.
- **Gates are for openings**: running state, `paper_only`, a fresh bar, the venue's regular session at the bar's end and at the send, a complete position read, the cooldown, and the trader's own statement of its account and mode. A strategy's own SELL of its holding passes them. The kill switch (`MMR_AUTO_EXECUTE_DISABLED=1`), the per-bar check and a retired deployment do stop it; time exits and the broker's stop remain.
- **Real money needs two switches**: `trading_mode: live` and `MMR_AUTO_EXECUTE_LIVE=1`.
- **No hash, no live**: deploy and enable refuse a file whose exact source has no gauntlet PASS. Any edit needs a new run. `MMR_GAUNTLET_ENFORCE` set to anything but empty or `0` also loads such a strategy disarmed.
- **A disaster stop** (GTC, `MMR_PROTECTIVE_STOP_PCT`, 8% below cost) is placed after each entry and repaired on every pass. It never covers more than is held and never sits at or above cost.
- Attribution and intents survive restarts and belong to ONE account. On another account the executor acts on nothing and says so. An UNKNOWN intent blocks new entries until the trader's journal or the operator resolves it.
- Orders MMR did not place are never cancelled. They hold their shares; an exit is cut around them or deferred, and says which.

**Proposer/approver split** (off by default): `approver_required_above_usd` makes an opening above that value need a key (exits never do; give the executor none). `mmr proposals show` separates trusted fields from untrusted text: decide on the trusted ones, and read `con_id_check`. `MMR_ROLE` is an allow-list, and **a new CLI command needs a row in `mmr_cli._ROLE_TABLE`**. An LLM that `mmr triggers run` calls gets the reading and trading rows of that table and what `trader/triggers/gate.py` adds, nothing else; what it opens is held to a loss of 0.25% of the account a trade and 0.5% for all such trades together (`trader/triggers/desk_trades.py`), and what closes is not asked.

**Strategy reconciliation**: every 30 s the strategy service re-reads `strategy_runtime.yaml` when it changed, retires and loads deployments, re-subscribes, and publishes a feed for every holding a strategy owns. One bad entry is refused by name and the rest applies; a file with no `strategies` list is refused whole. A changed source or entry is a new generation, and the old one may not open any more. Strategy code runs in a child process per strategy (`trader/strategy/callback_worker.py`). **Write conIds as integers.** Saving the file is not a deployment: check that the service acknowledged it (`mmr strategies reload`).

**Market data loss**: error 10197 (another login took the market data) silences every stream; a loop asks again every 60 s until ticks return. A burst also follows the gateway's own reconnect, so look at the farm lines before looking for another login. A stream named in `not yet:` after `RECOVERED` is still silent. After an outage of IBKR (1102, or a farm that was broken and is OK) every stream is cancelled and asked for anew: "data maintained" was true of the trades and not of bid and ask, which stood still for three hours. That did not bring all of them back, so each pulse looks: a stream that tells of trades and of no new bid and ask is asked for again until it does (`ib_farms.QuotesGone`).

**What IB's data means** (measured; more in `docs/BEHAVIOUR.md`):
- Daily bars of stocks are the regular session. Stored daily IB bars from before 2026-11-06 include extended hours.
- London shares are quoted in pence and grain futures in cents (`priceMagnifier`, per contract): limits, stops and fills are in that unit, the portfolio in whole currency. Value an order through `TradeExecutioner._multiplier`, never by price x multiplier.
- IB's volume is not the consolidated volume: never compare it with another source's.
- What a bar is made of follows the type: trades of a stock or a future, the middle of bid and ask of a currency pair and of spot metal, `AGGTRADES` of a cryptocurrency. `WhatToShow.of(sec_type)` decides it for every request.
- A US stock's stream or history asked for on its listing exchange is that exchange's alone, about a sixth of the market: `ib_compat.whole_market_route` sends it through SMART. IB bars stored before 2026-12-23 are one exchange's.
- An all-empty row marks a whole day without data and is written only for a day that is over.
- After a stream of an instrument has ended, what is asked for once (`snapshot=True`) has that stream's last bid and ask, with the time of now. `IBAIORx.get_snapshot` asks for those by a short stream: never call `reqMktData(snapshot=True)` beside it.
- A contract without an exchange is refused (321): every entry routes it through `_routed()` / `ib_compat.blank_exchange_route`.
- Our own resting orders can be the best bid or ask on a thin name.

**ib_async 3 rules** (`trader/common/ib_compat.py`; read its docstring first). Numbers on IB objects are `Decimal` or `None`: read them with `num`, `num_or_none`, `reported` or `account_money`, set them with `set_order_number`. Never write `if order.lmtPrice:`. Build orders with `new_market_order` and its siblings and always give `tif=`. Build tickers with `new_ticker`. An instrument has one stream; a second request returns the same Ticker, so a re-request cancels first. A request that is given up on must be withdrawn (`forget_unanswered`, `single_flight`). Orders and cancels are sent before every other waiting request (`trader/common/orders_first.py`): 45 messages a second are all there is, and a scan asks for hundreds. What asks for dozens says so (`with asked_for(MANY)`), and what an order reads is `asked_for(ORDER)`. A dropped socket marks live orders `Disconnected`, which is not a broker's word. Host and container must run the same major version, and the gateway 10.51 or newer.

**Dated changes**: what changed on 2026-11-06, 11-14, 11-15, 11-16, 12-08, 12-09, 12-11, 12-13 to 12-16, 12-21, 12-22 and 12-23, with the reasons and the limits that remain, is in `docs/BEHAVIOUR.md` under "Behaviours changed ...". Things an operator meets most:
- `protect` and `close` say which working exits they replaced, what was cut and what was not sent. Read the reply to its end.
- The stop and the target of a bracket are one group at IB: the cancel of one ends the other, and `mmr cancel` says so. To move a stop and keep a target: `protect X --stop S --take-profit T`.
- `mmr close X` goes through the strategy's executor for what a strategy holds. A row reported `NOT sent yet` is still open, and its stop is gone.
- A cancel is a request until the broker confirms it (about 0.3 s).
- After an auto-executor or gateway message, `docs/MONITORING.md` says what it means.

**Gateway recovery**: a gateway that is logged out of IBKR can look healthy. trader_service writes what its connection shows into `<tws_settings>/.mmr-recovery/upstream_state`, and the watchdog inside the gateway container restarts the container when it reads a lost session three times (paper by default; a live gateway only reports until `MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1`). The model of that decision is `trader/trading/gateway_recovery.py`; after a change to the script run its tests under bash 3.2 and 5. `docs/MONITORING.md`, "Gateway recovery".

**A scheduled job runs only if `scripts/start_services.sh` names it.** Adding one is the entry in `pycron.yaml` AND the `-s NAME` there; then check that `scripts/pycron_status.py --all` lists it.

**IB connectivity**: `ib_upstream_connected` follows IB's own statement only: 1100 clears it, 1101 and 1102 restore it, a lost socket clears it. Broken data farms are listed (`farms_down`), and all of them broken at once is one ERROR, because a gateway cut off from IBKR may say nothing else. `ib_answering` is a live round trip on each pulse; four unanswered in a row force a reconnect. A login that does not manage the configured account refuses every opening.

**Reactive streams (RxPY)**: `IBAIORx` converts IB events into RxPY Subjects/Observables. RxPY is the **ingress only**: the ZMQ ticker subscription lands in `StrategyRuntime.on_ticker_next`, which builds the shared per-(conId, bar_size) bar frame in-process; the strategy's `on_prices` itself runs in a **spawned child process** (`trader/strategy/callback_worker.py`, `strategy_isolate_callbacks: true` by default) that receives a copy of the frame and returns a `Signal` the parent validates against the current deployment generation before acting on it.

**Session gating of live bars** (`trader/data/market_session.py`): a bar is dispatched to `strategy.on_prices` only when its timestamp falls inside the contract's exchange session — **extended hours included** (US 04:00–20:00 ET; ASX through the 16:10 closing auction). This is NOT an RTH filter: 23% of GOOGL's stored 1-min bars are zero-volume and those *are* the extended-hours minutes, the backtester sees them, so the live path must too. Without the gate, `normalize_ticker`'s bid/ask-midpoint fallback turned any out-of-hours quote into a real-looking bar — three quote ticks on a Sunday were dispatched to `orb_wds` (AUDIT_ROADMAP G8). The gate **fails open**: an unmapped venue, an unparseable timestamp, a calendar error and `secType` CASH/CRYPTO all dispatch, because starving a strategy of real bars is worse than admitting a few synthetic ones. Suppressions are counted in the pulse (`oos_bars`; not for an instrument whose strategies are all off) and logged once per (conId, day), and a suppressed bar deliberately does not advance `bar_age_s`.

**Proposal state machine**: `trader/data/proposal_store.py` enforces valid status transitions: `PENDING → APPROVED | REJECTED | EXPIRED | FAILED`, `APPROVED → EXECUTED | FAILED | REJECTED`, and terminal states (`EXECUTED`, `REJECTED`, `EXPIRED`, `FAILED`) are immutable. Illegal transitions raise `InvalidProposalTransition`. `mmr reject` of an APPROVED proposal is for one whose approval never led to an order: it is refused when the trader reserved an order for it, or cannot say. This prevents double-approvals, re-executions, and resurrected proposals. `update_metadata` is also atomic (the read-merge-write runs under a single connection), so concurrent metadata updates can't lose each other. `trade_proposals` has a column `submission_request`: the request (conId, quantity, owner label, intent id) the first approval attempt sent, written by `MMR.approve` after its claim and before transport (`ProposalStore.record_submission_request`); `update_metadata` cannot reach it. A repeated approval (`approve(resume=True)` on an APPROVED row; in the running stack the strategy executor) re-sends that record instead of rebuilding the request from the metadata, with one exception: a proposal that states a quantity sends its reviewed quantity column. With no record the repeat is built as a first attempt is, and the record is never a condition of sending (a failed write or read of it is an ERROR and the request leaves). A store created by an older build gains the column when it is opened. With `require_proposal_approval` on, the trader still compares a request with the proposal's CURRENT metadata, so after a metadata change the repeat of the recorded request is not accepted (an opening: `Opening authorization refused`) and no second order is placed.

**Bracket placement and recovery**: `trading_runtime.place_expressive_order` stages the entry with `transmit=False`, then its TP and SL legs. Placement failure triggers cancellation/reconciliation of the observed legs. A failed reply or a cancellation request does not prove that no broker side effect remains; retain the durable intent and reconcile exact leg identities and terminal evidence before retrying. After the group is sent the entry's verdict is awaited; a protective leg the broker has ALREADY ended unfilled when that verdict is read (Cancelled / ApiCancelled / Inactive, nothing filled) makes the reply `UNKNOWN: protective order(s) [ids] of this placement were ended by IB unfilled; entry order N (status S) was NOT cancelled and is not protected by them`, naming every order of the group with its status - journal UNKNOWN, proposal left APPROVED, nothing cancelled. Best effort: a leg ended a moment later still answers success. An entry the broker ends after a partial fill is still answered `Order rejected by IB (entry status=...)` and its legs are still cancelled; the failure states how much filled and that a cancel went to the legs. MMR does not act on the survivors.

**Backtester fill policy**: `trader/simulation/backtester.py` defaults to `fill_policy='next_open'` — a signal emitted while observing bar `t` fills at bar `t+1`'s open. This eliminates lookahead bias: the strategy can see bar `t`'s close (public info at that moment) but can't fill at that same close. `fill_policy='same_close'` preserves the legacy (biased) behaviour and exists only for regression tests that pre-date the fix.

**Backtester execution mode**: `BacktestConfig.execution_mode` selects the position semantics. The default `'accumulate'` (legacy) pyramids — repeat BUYs stack into the position and each BUY sizes to 10% of *current* cash (compounding with equity). `'live'` matches the AutoExecutor that actually trades: a BUY while the conid's lot is open is refused (no pyramiding), sizing is a fixed per-trade notional (`trade_notional`, default 2% of initial capital, non-compounding), and re-opens within `cooldown_seconds` (default 300) of the last fill are refused. **Validate deployment candidates with `--live-semantics`** — the 2026-07 roster was validated under `accumulate` and its trend-stacking PF numbers do not transfer to single-lot live execution. `--live-semantics` is available on `backtest`, `bt-sweep`, and as `live_semantics: true` per sweep in manifests; live runs stamp `_execution_mode` into the persisted params so `backtests show` distinguishes them. Every run is stamped `_commission` too: a run without that stamp was charged no minimum per order and is not comparable with one that has it.

**Backtest parameter overrides**: `Backtester.apply_param_overrides(instance, params)` is called after `install(context)` and supports both tunable idioms — upper-case class attributes (`EMA_PERIOD = 20`, read as `self.EMA_PERIOD`) get shadowed via `setattr` on the instance so parallel sweeps don't collide on each other. Lower-case keys land in `instance._context.params` to serve the legacy `self.params.get('key', default)` pattern. Typos on upper-case keys raise `ValueError` listing known tunables; lower-case keys are free-form because `self.params.get(...)` is. `_coerce_param` converts CLI strings (e.g. `"15"`) to the class attr's current type; `_coerce_loose` best-effort-coerces dict-bound values. Effective overrides round-trip to `BacktestResult.applied_params` and on to `BacktestRecord.params` for later reproducibility via `backtests show`.

**Statistical-confidence tests** (`trader/simulation/backtest_stats.py`): On-demand computation from persisted `trades_json` + `equity_curve_json` (persisted by default; opt out with `--no-save-trades`). Five tests answer "is this edge real?" beyond what Sharpe/PF can: (1) **Probabilistic Sharpe Ratio** (López de Prado 2012) — probability that the true Sharpe > 0 given sample size, skew, kurtosis; (2) **t-test** on mean per-trade P&L == 0; (3) **Bootstrap 95% CI** on mean P&L and annualised Sharpe; (4) **P&L skew + excess kurtosis** catching the "negative skew + fat tails = blow-up risk" signature Sharpe misses; (5) **Longest losing streak vs Monte Carlo** — compares actual to 95th-percentile random-reorder streaks, detects loss clustering. All five fail gracefully to `None` below their minimum sample (PSR needs n ≥ 3, bootstrap needs n ≥ 10, MC streak needs n ≥ 5). Surfaced via `backtests show` and `backtests confidence` — the latter is a bulk helper that strips raw trades/equity JSON (multi-MB per run) and returns just the confidence block.

**Point-in-time research data** (`pit_daily_bars`, `scripts/build_pit_universe.py`, `scripts/pit_split_adjust.py`): membership is decided with what was known then, delisted names included. The table is keyed by ticker and nothing on the order path can reach it. **A split-adjusted price level looks ahead: use adjusted prices for returns and nothing else.** A market cap needs price and shares on one split basis (`trader/data/share_basis.py`).

**Point-in-time fundamentals** (`trader/data/fundamentals.py`): keyed by the instant EDGAR accepted a filing, never by its period. Most filings are accepted after the close. After any change here, print a known company's market cap on a known date.

**Cross-sectional research**: measure the signal first (`scripts/signal_scan.py`), and always carry the noise column. Read `t(NW)`, never the raw t. In a panel strategy `None` keeps the book and `{}` empties it.

**Selection**: a sweep's winner is the best of many draws. `mmr walk-forward` refits and trades forward, so nothing is left to deflate; `mmr sweep overfit ID` gives the deflated Sharpe and the probability of overfitting; `scripts/negative_control.py` shows what the pipeline reports on noise (best of 180: Sharpe above 2).

**Nightly sweep pipeline** (`trader/mmr_cli.py` + `trader/data/backtest_store.py`): Declarative YAML manifests (`sweeps: [{name, strategy, class, symbols|conids|universe, param_grid, days, bar_size, concurrency, commission, note}]`) become concrete per-(symbol, param) jobs via `_expand_sweep_jobs`. A parent `sweeps` table row is created up front with `status='running'`, every child `backtest_runs` row is stamped with `sweep_id`, and the sweep is finalised to `completed`/`failed`/`cancelled` with a markdown digest path. Concurrency auto-tunes to `cpu_count - 1` (cap 16) unless overridden; children are launched via `asyncio.create_subprocess_exec` with a per-semaphore gate so the same machine-level parallelism that `backtest_batch` uses applies here too. The SIGINT handler lets in-flight subprocesses finish rather than killing them, so a 90%-complete sweep still persists 90% of its runs; a second Ctrl-C stops them. Freshness guard (`_freshness_check`) refuses to run if any conid lacks a daily bar from the last 3 trading days; `--skip-freshness` overrides. `_write_sweep_digest` produces `~/.local/share/mmr/reports/sweep_<id>_<name>_<ts>.md` with strong-candidates / all-runs / failures tables plus pointers into `backtests list --sweep <id>` and `backtests confidence`. Digest-write failures never take down a sweep — they return an empty path and log a warning.

**Composite quality score** (`_bt_composite_score` in `mmr_cli.py`): Ranks backtest runs by a weighted blend of sortino, profit_factor, expectancy_bps, return, and drawdown, each clipped to a sensible band, multiplied by a reliability factor that penalises low trade counts (< 10 → ×0.2, < 30 → ×0.6, < 100 → ×0.9). Used as the default sort for `backtests list` and the leaderboard sort in `sweep show`. Not a decision metric — use the statistical-confidence block for deploy/reject — just an ordering heuristic so strong runs float to the top.

**Processes and DuckDB**: helpers and sweeps start CLI children (16 at most); concurrent writers retry. A caller with somebody waiting bounds that with `execute_atomic(fn, max_wait_s=N)`.

**PnL subscription race**: `__subscribe_pnl` registers `(account, conId)` under `_pnl_subscriptions_lock` using first-claim-wins semantics. If the actual `subscribe_single_pnl` call fails, the registry entry is backed out so a retry can re-attempt. Portfolio updates fired from IB-eventkit threads are routed onto the main loop via `run_coroutine_threadsafe` (the main loop is captured in `connected_event`), so disk I/O during a universe update doesn't block the IB callback thread.

**Idea scanner**: Raises `IdeaScannerError` (not an empty DataFrame) when the IB scanner returns no results or when every supplied ticker fails to resolve. This follows the "fail loudly" principle so callers can distinguish "API failure" from "zero matches". Names that could not be looked at are listed under `incomplete` with the reason, and a vendor path scores only the US listings of a universe and names the rest. During the session and for 90 minutes after it TwelveData's volume is not the market's: a name then passes a volume floor on its average day (`volume_partial`, `avg_volume`). An empty answer says what was looked at (`looked_at`). Batch operations (`get_snapshots_batch`, historical bar fetches) run via `asyncio.gather` / `ThreadPoolExecutor(max_workers=8)`, not sequential `for` loops — a 50-symbol ASX scan goes from ~200s sequential to ~15-20s parallel. The remaining cost is IB's own historical-data pacing (~6 concurrent requests, ~2s spacing), which is why the cron-driven `data refresh` exists — it keeps the local DuckDB warm so scans never hit IB historical on the hot path.

**Downloads**: `TickData.missing()` returns inclusive session dates of the exchange: widen them with `session_fetch_window` before asking a vendor. A ticker with several listings has to be named (`BHP.ASX`). A download path must go through `adjustment_seams.fetch_consistent`, or a split leaves two price bases side by side. TwelveData's pre-market of a split day is put back by its worker (`trader/data/split_morning.py`), and so is the volume of a 1-minute bar that carries the day's running total (`trader/data/running_total.py`; bars stored before 2026-12-23: `scripts/repair_running_totals.py`).

**Data refresh loop** (`trader/mmr_cli.py:_handle_data_refresh` + `config_defaults/data_refresh.yaml`): Declarative jobs `{universe, source?, bar_size, days, force?, optional?, stocks_only?}` keep universes' OHLCV current in the local DuckDB. Pycron owns the schedule (`data_refresh_us`, `data_refresh_asx` and `data_refresh_holdings` cron entries in `pycron.yaml`); the YAML owns *what* to fetch. Source, when omitted, is chosen per listing (US → twelvedata where there is a key; else IB). `holdings_daily` keeps the daily prices of the stocks in `portfolio`, which `portfolio-risk` needs. Incremental by default — only missing date ranges are fetched — so a daily cron run costs ~seconds for fresh windows. `mmr data status` shows per-(job, bar_size) coverage and staleness computed PER MEMBER — the stalest member's last bar, the newest, and the count of members more than `_staleness_threshold_sessions(bar_size)` sessions behind on their exchange calendar (JSON also lists `stale_members`/`uncovered_members`); it used to report max(last bar) across the universe, so one fresh member made a universe with 469/514 series stuck two weeks back read "stale 0d". `mmr data summary` is one grouped query (`TickStorage.series_summary`), not per-series round-trips, and a catalogue row whose conId is not a number (a universe imported from a CSV with no conId column) is left out of its name map and named in one yellow note (stderr under `--json`) instead of ending the command; `mmr data refresh JOB [JOB ...]` runs jobs ad-hoc. Failures in one job are isolated (per-job result, batch keeps going) and don't take down the cron entry, but the batch now **exits non-zero** when any job fails — it previously printed failures and exited 0, so pycron logged `ret: [0]` for a run that refreshed nothing. A job that wrote nothing, found nothing already current, AND saw at least one empty response is a FAILURE: that is the postcondition, not the absence of exceptions. A partially-empty result is still success (one symbol with no session in the window is ordinary). "Source has nothing for this window" is classified as EMPTY, not failed, even when the vendor delivers it as an HTTP 400 — the incremental range always includes the current edge, whose daily bar doesn't exist until after the close, so counting it as a failure made a healthy run report 46 of 58 symbols failed. Auth, rate-limit, timeout, malformed-response and unknown-symbol errors all stay failures.

## Project Structure

```
mmr/
├── pycron/pycron.py           # Cron scheduler — scripts/start_services.sh runs it with -s for the scheduled jobs only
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
│   ├── cli_front.py           # The `mmr` console script's front door: decides the host-to-container hand-off without importing the CLI
│   ├── sdk.py                 # SDK used by mmr_cli (ZMQ RPC client wrapper)
│   ├── __main__.py            # python -m trader support
│   ├── container.py           # DI container (Singleton, YAML + env var resolution)
│   ├── config.py              # Typed config dataclasses (IBConfig, StorageConfig, ZMQConfig)
│   ├── objects.py             # Domain enums/dataclasses (Action, BarSize, etc.)
│   ├── common/
│   │   ├── singleton.py       # Singleton metaclass
│   │   ├── helpers.py         # Utility functions (dateify, rich_table, etc.)
│   │   ├── logging_helper.py  # Per-module logger setup from logging.yaml
│   │   ├── ib_compat.py       # ib_async 3: how numbers, orders and tickers of it are read and made (its docstring first)
│   │   ├── orders_first.py    # which request goes to IB next: orders and cancels before every other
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
│   │   ├── recent.py, glance.py # what `mmr recent` and `mmr glance` tell, made of IB's bars and ticks (pure)
│   │   ├── trading_windows.py # when each market trades, and its next two sessions (`market-hours --sessions`, a called LLM)
│   │   ├── signal_log.py      # the strategies' signals in a small SQLite file, for the triggers
│   │   ├── order_fees.py      # what IBKR charged for each execution, in a small SQLite file: read off the fills on every pulse, and no order waits for it
│   │   ├── currency_day_file.py # what is known of the day's currency trades, for the next start of the trader
│   │   ├── server_order_journal.py # the trader's order intents and reservations (SQLite)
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
│   │   ├── price_schedules.py # IBKR's price steps of an instrument on its route, asked once a day
│   │   ├── history_requests.py # every request of trader_service for history: shared, bounded, never withdrawn
│   │   ├── twelvedata_history.py # TwelveData REST history worker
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
│   │   ├── order_status.py    # ACTIVE: the order statuses that mean an order is still working (ib_async's ActiveStates, written out) - the executor's set
│   │   ├── executor_account.py # pure: do the executor's holdings and intents belong to the account the trader states? (bind / rebind / unbound / mismatch)
│   │   ├── quote_usability.py # pure: is this quote usable for an OPENING (received within the bound, after any recorded loss, LIVE, not halted)? + the setting's validator; asked by the server's opening paths (`Trader._opening_quote_gap`) and, through the RPC `get_opening_quote`, by `approve` and `to-market`
│   │   ├── pair_rate.py       # pure: what a currency the account states no rate for is worth to an OPENING; pair_prices.py asks IB for the pair
│   │   ├── pair_holding.py    # pure: what is held of a currency pair, by the own fills
│   │   ├── price_steps.py     # pure: which prices an instrument has, by IBKR's schedule (listeners/price_schedules.py asks for it)
│   │   ├── currency_day.py    # pure: what the daily-loss check judges when a currency was traded (IB books the whole amount of it)
│   │   ├── price_units.py     # pure: what a price of 1 is worth where IB quotes in hundredths (pence, cents); price_unit_registry.py keeps what IB said
│   │   ├── position_picture.py # pure: is the broker's position report for an instrument behind this service's own fills (size told, signed gap, when the latest own fill was counted, when the gap last moved)? - one of the three states in which an order waits up to 3 s before the account order lock (the module is handed the bound and holds none)
│   │   ├── direct_order_request.py # pure: does a direct order say two things at once (market AND a limit; a quantity of 0 AND an amount)? + the refusal's words and the note of the reading a reduction got
│   │   ├── gateway_recovery.py # pure: is the gateway logged out of IBKR with its API port up? + the watchdog's specification
│   │   ├── gateway_marker.py  # the statement trader_service writes for the gateway's watchdog (UpstreamWatch, MarkerWriter)
│   │   ├── ib_farms.py        # which IB data farms the gateway reports broken, by name and for how long
│   │   ├── config_findings.py # pure: what a trader.yaml states that trader_service does not understand (it starts and refuses openings)
│   │   ├── reservation_release.py # pure: may the operator settle this reservation? (rows known from the journal only included)
│   │   ├── risk_gate.py       # RiskGate — pre-trade risk limit enforcement
│   │   ├── position_sizing.py # PositionSizer — confidence/risk/volatility/liquidity-aware sizing
│   │   ├── portfolio_risk.py  # PortfolioRiskAnalyzer — concentration, correlation, group budgets
│   │   ├── trading_filter.py  # TradingFilter — denylist/allowlist/exchange filtering
│   │   ├── strategy.py        # Strategy ABC, Signal, StrategyConfig, StrategyContext
│   │   └── proposal.py        # TradeProposal, ExecutionSpec — propose/review/approve pipeline
│   ├── strategy/
│   │   ├── strategy_runtime.py # StrategyRuntime (loads/runs strategies)
│   │   ├── auto_executor.py   # AutoExecutor: what becomes of a strategy's signals, its stops and time exits
│   │   ├── callback_worker.py # the process a strategy's code runs in
│   │   └── execution_intents.py # the executor's journal of what it has asked for
│   ├── triggers/              # `mmr triggers` (docs/TRIGGERS.md): conditions.py (what is waited for), book.py (what is written down),
│   │                          #   service.py (the service), runner.py + gate.py (calling an LLM, and its one tool), desk_trades.py + risk_budget.py (what it may lose, and what came of its trades), briefing.py (what it is told),
│   │                          #   private.py (what never leaves), cli.py
│   ├── simulation/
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
│   ├── start_services.sh      # The engine: starts and supervises the services (setup wizard, paper / live, pycron's job list, the dashboard); run.sh and the container entrypoint call it
│   ├── docker-entrypoint.sh   # Container entrypoint
│   ├── ib-gateway-run.sh      # IB Gateway startup script
│   ├── ib_status.py           # IB Gateway health check
│   ├── reporting.py           # Trade reporting
│   ├── run_execution_model.sh # The execution model from one command: a tier in shards with its tally (tier 2 is the gate); `kill` runs the kill matrix
│   ├── execution_kill_matrix.py # The kill matrix: every seeded defect put back into a copy of the tree, and what the model says of it first
│   ├── execution_reach.py     # The reach ledger: which branches of the ten placement functions the exploration takes (execution_reach_baseline.json)
│   ├── test_pycron.py         # Pycron integration test
│   └── test_pycron_sync.py    # Pycron sync test
│
├── tests/                     # Test suite (pytest)
│   ├── conftest.py            # Shared fixtures (DuckDB, strategies, OHLCV data)
│   ├── invariants/            # Human-owned safety-property spec (agents may not weaken — see Testing); execution_spec.py is the execution model's judge
│   ├── execution_model/       # The execution model's harness (docs/EXECUTION_MODEL.md): catalogue, explorer, judge, findings, simulated gateway, world, seeds, tally
│   ├── test_execution_*.py    # The model's tiers and its own tests (tier 1 runs in the ordinary suite; tiers 2 and 3 through scripts/run_execution_model.sh)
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
├── run.sh                     # The front door: start / stop / restart / status / cli / setup / doctor, in Docker, with --no-docker, or --hybrid
├── docker.sh                  # Docker/Podman build/deploy helper (run.sh calls it for everything that touches a container)
└── pyproject.toml             # Package config, dependencies, entry points
```

## Docker Setup

Two-container model via docker-compose:
- **ib-gateway**: `ghcr.io/gnzsnz/ib-gateway:10.53.1b` (pinned; override with `IB_GATEWAY_TAG`; 10.53+ is required for IBKR's 23x5 US hours, and ib_async 3 refuses anything older than 10.51) — runs IB Gateway. Configured via `.env` file. `scripts/ib-gateway-run.sh` is bind-mounted in to patch the upstream's broken `inst_jre.cfg` (it records a build-time `/tmp/setup/<pid>.dir/jre` path that doesn't exist at runtime, so install4j can't find Java on first launch).
- **mmr**: Built from `python:3.12-slim-bookworm` base. Connects to ib-gateway via Docker DNS. Access via `docker exec`. The entrypoint auto-launches services via `scripts/start_services.sh` — interactive exec-ins (`docker exec -it bash`) do NOT re-launch (the `.bash_profile` only sets env), so they won't collide on ZMQ ports / IB client id; a start typed by hand in there is refused (`./run.sh start` says so and names `mmr`; the launcher itself refuses a second start while the entrypoint's launcher is running - its lock is `run/start_mmr.lock`). Container resource limits: 24 GB mem / 24 GB swap (sized for in-place DuckDB CHECKPOINT compaction on bloated DBs).

Both containers carry compose **healthchecks** (`docker ps` shows `(healthy)`): ib-gateway = API port listening (the condition the 2026-07-04 hung restart violated for 10.5h while showing plain "Up"); mmr = both trading services answer RPC (`scripts/container_healthcheck.sh` — deliberately not gated on IB connectivity, which is the gateway check's and `mmr verify`'s job). Docker only *reports* unhealthy; the gateway-local recovery monitor requests a PID1 exit after a confirmed native-API outage, and the existing `unless-stopped` policy performs the restart. **A gateway that is logged out of IBKR with its API port open still reads `(healthy)`** (2026-12-10, for 1 h 45 min): the healthcheck is unchanged on purpose - an unhealthy gateway makes `docker.sh -u` recreate the stack - and that state is recovered by the monitor's second trigger (below). Inside the mmr container, `scripts/start_services.sh` runs every service under a **supervise() loop**: crash → restart with bounded backoff (5s→60s); 5 rapid deaths → circuit breaker exits the stack with code 42 so `restart: unless-stopped` recreates a clean container. A lone service crash can no longer leave a half-dead "Up" container. The exit-42 breaker is for the **trading services** (data/trader/strategy) only: a crash-looping side service (`pycron`, `web_dashboard`) is left DOWN, logged loudly, and the trading services stay up (until 2026-11-14 a typo in `~/.config/mmr/pycron.yaml` restarted trader_service and strategy_service every ~75 s). Its `run/<name>.breaker` file stays until the next start and `scripts/monitor_health.sh` reports it.

**Web dashboard** (`web/app.py`, port 7424 — account, positions, strategies, proposals, approve/reject): binds `WEB_HOST`, default `127.0.0.1`. In the container `scripts/start_services.sh` sets `WEB_HOST=0.0.0.0` so the compose mapping (`127.0.0.1:7424` on the host) can reach it; in hybrid mode it runs on the HOST and stays on loopback (it bound 0.0.0.0 there until 2026-11-14 — an unauthenticated approve button on the LAN). Optional shared secret `MMR_WEB_TOKEN` (`?token=` or `X-MMR-Token`); the approve/reject forms and the redirect back carry it, so approving works with the gate on. After an approval the page names the working exits the approved order cancelled, in the words of `mmr approve`: `#N approved & submitted. Replaced: <exit>; <exit>`, and `#N approve failed: <error>. Replaced: ...` on a failure whose reply carries the list (`web/app.py::_with_replaced`); with none cancelled the message is what it was. A page waits at most 2 s for trader_service and at most 1 s of that for one section, and a proposal's conId check is remembered for 60 s. A stock whose check got no answer can still be approved (`(listing unverified)`, it may be an exit); an option without a confirmed contract cannot.

IB Gateway forwarding ports: 4003 (live), 4004 (paper), mapped to host as 7496/7497 (VNC: 5901). Health and recovery probe Java directly on 4001/4002: socat can keep forwarding ports open through a hung login. `scripts/ib_gateway_watchdog.sh` runs inside the gateway under `run.sh`, checks every five minutes, and has **two triggers with one restart path and one persisted 30-minute cooldown**: `api-port` (the native port refuses on three consecutive checks) and, since 2026-12-11, `upstream` (the port is open and trader_service states, in `tws_settings/.mmr-recovery/upstream_state`, that the gateway has been logged out of IBKR for ten minutes - three consecutive checks of one live, advancing statement, IBKR's login server reachable, no operator `hold` file). The second trigger restarts a paper gateway by default and only REPORTS on a live one until `MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1` is in `.env`. A change to the script takes effect when the gateway CONTAINER restarts. No host cron or launchd job is required. Pycron runs scheduled MMR jobs after gateway readiness and cannot recover an initial login hang. See `docs/MONITORING.md` for recovery logs and semantics.

Storage layout (host paths):
- `~/.local/share/mmr/logs/` — bind mount; tail-able from the host
- `~/.local/share/mmr/tws_settings/` — bind mount; IB session state
- `~/.local/share/mmr/backups/` — bind mount; `docker.sh -B` writes here (it exits non-zero, without printing `Backup complete`, when the snapshot was written but `backups/latest` was not moved to it; that snapshot can still be restored by name)
- DuckDB files (`mmr.duckdb`, `mmr_history.duckdb`) live in the **`mmr_db_data` named volume** (not bind-mounted) — native ext4 is faster + safer than VirtioFS for write-heavy single-file DBs. Snapshot to host with `./docker.sh -B [name]`. The volume is declared **`external: true`** (real name `mmr_mmr_db_data`) — that is a safety property, not cosmetics: `docker compose down --volumes` (which `docker.sh -c` runs) *does* delete a non-external volume of that name, verified empirically, and that volume is the live trading DB. External means compose refuses to delete it — and also refuses to create it, so `up()` runs an idempotent `docker volume create` first or a fresh machine fails with "external volume not found". Only `-f` removes it, behind a typed `DELETE` confirmation.

## Build & Run

`./run.sh` at the repository root is the front door: it decides WHERE MMR runs (Docker, `--no-docker`, `--hybrid`), checks what that needs, and hands over to `./docker.sh` for everything that touches a container and to `scripts/start_services.sh` for the services. It decides nothing about paper or live. The launcher was `start_mmr.sh` at the root until 2026-12-20, which is the name older documents and the dated records use; it is `scripts/start_services.sh` now, and nothing is left at the root under the old name (the files of its run directory keep the old prefix: `start_mmr.shutdown`, and its lock, `start_mmr.lock`).

```bash
# The front door (./run.sh --help lists every command and option)
./run.sh                    # Prints the help and starts nothing
./run.sh start              # Everything in Docker = ./docker.sh --start: build the image if it is missing, start
                            #   IB Gateway + MMR, wait for healthy, `mmr verify` (non-zero exit on FAIL). A stack that
                            #   is already running is left exactly as it is (nothing built, pulled or recreated), then verified.
./run.sh --no-docker        # Nothing in a container: uv checked (the official installer is OFFERED on a terminal, default No;
                            #   --yes accepts), `uv sync --inexact` (installs what is missing, removes nothing), then the services on this machine beside the user's own IB Gateway / TWS.
                            #   Never calls docker or podman. Nothing listening at the configured host and port: nothing started.
./run.sh --hybrid           # The services on this machine, IB Gateway in a container: the launcher as it always started
./run.sh stop               # The services on this machine (their launcher's own stop signal) AND the Docker stack;
                            #   with --no-docker / --hybrid: the services only (hybrid: the gateway container is left running)
./run.sh restart            # Docker: ./docker.sh -g. --hybrid / --no-docker: stop the launcher, then the launcher with -g; refused when it would change the running mode or trader.yaml and no --live / --paper / --config says so (--no-docker: refused, as a start is, while services that are no launcher's of this machine - the Docker stack's - still answer on 42001 / 42003 / 42005)
./run.sh status             # The launcher, the service ports, the gateway port (Docker: the port of the mode .env states), the containers
./run.sh cli | setup        # The interactive CLI (with --no-docker the launcher is handed --no-docker --cli and asks no runtime) | the setup wizard only
./run.sh doctor             # What each way needs and what is missing; changes nothing; non-zero when the way asked for cannot start (the host modes cannot beside the Docker stack's marker `.db_in_container_volume`, unless MMR_ALLOW_HOST_DB=1: a host start or restart there is refused before anything is installed, stopped or taken down)
./run.sh logs | shell | backup [name] | sync   # ./docker.sh -l | -e | -B [name] | -s
                            # --paper / --live / --config PATH: handed to the launcher UNCHANGED in the host modes. In Docker mode
                            #   they are REFUSED (exit 2, with what .env says and how to change it): there the mode is TRADING_MODE
                            #   in .env, read when the containers are created. Inside the MMR container start / stop / restart are refused.
                            # A host start is refused while the service ports already answer on this machine; a Docker start
                            #   while a launcher is running here. An unknown command or option: a short usage, exit 2.

# Docker (first-time prompts for IB credentials, writes .env)
./docker.sh --start         # What ./run.sh start runs: as -u, except that a running stack is not handed to compose at all;
                            #   then wait for healthy + `mmr verify` like -g. Never rebuilds.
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

# The services' launcher (the engine). ./run.sh calls it for the host modes and the container entrypoint execs it;
# its own options still work when it is run directly. It refuses a second start beside a launcher that is
# already running services in the same place (the host, or the container).
scripts/start_services.sh              # Start all services as child processes (hybrid: gateway in Docker) = ./run.sh --hybrid
                            #   Refuses (exit 1) when the gateway port is closed while the Docker stack's MMR
                            #   container is running: `./docker.sh -i` would remove that container
scripts/start_services.sh --no-docker  # No container: beside an IB Gateway / TWS the user runs, looked for at the host and the
                            #   mode's port trader.yaml states; never calls docker, podman or ./docker.sh; nothing listening
                            #   there = no service started, exit 1, and what to do = ./run.sh --no-docker (which runs uv sync first)
scripts/start_services.sh --paper      # Paper trading mode (./run.sh --hybrid --paper, ./run.sh --no-docker --paper)
                            #   On a first run (no ~/.config/mmr) the setup wizard offers the flag's mode as its
                            #   default, and the stack is started only in the mode the wizard has just written:
                            #   --live with paper answered (or the reverse) starts nothing, exits 1 and says both.
scripts/start_services.sh --cli        # Verify services + launch the interactive CLI (launches no service and leaves an existing
                            #   trader.yaml as it is; a FIRST run - no ~/.config/mmr - still runs the setup wizard, which writes it) = ./run.sh cli
scripts/start_services.sh --config X   # Use trader.yaml X: for this script AND for every process it launches (./run.sh --hybrid --config X)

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
mmr                          # trader.cli_front:main (hands a database command to the container on a Docker host, else trader.mmr_cli:main)
```

## CLI Commands

**The prompt names the account its commands act on**: `[paper] mmr> `, `[live] mmr> `, or `[offline] mmr> `. It is the mode of the trader service the prompt is connected to, asked again at most every 10 s, with a warning beside it only when that service's link to IB is not healthy (`[IB DOWN 12m]`, `[IB SILENT 95s]`, `[farms down: N]`). **Text MMR did not write is printed as text**: use `escape(str(value))`, or `_cell(value)` in a row (`tests/test_cli_markup_scan.py`). Show order figures with `figure_in_full`, never `:g` or `int()`.

**A bare ticker has to mean one listing.** In the examples below a US ticker that is also listed elsewhere (AAPL, AMD) is refused as ambiguous on a fresh install: add `--currency USD`, or register it once with `universe add NAME AAPL AMD --currency USD`.

```
status                       # Service connectivity check. Its P&L rows are of the whole account (`account_day`: what IBKR says, what of it is
                             #   realized, what counts for max_daily_loss) and of what is held (`pnl`: nothing that was closed today). Under its table, when the service states them: trader.yaml findings,
                             #   limits changed on the running service, the policy files in force, a gate with no trading filter,
                             #   self-checks of the order path that failed, a daily loss that refuses every opening, a day that is not
                             #   judged by IB's figure because a currency was traded (`--json`: daily_figure,
                             #   config_findings, risk_limits_changed, policy_files, trading_filter, failed_self_checks,
                             #   daily_loss_refuses_openings); a failed self-check that is guarded is
                             #   marked `guarded: the order went on` (`went_on: true` in its entry)
verify                       # Post-restart stack verification (services, live IB round-trip, the login's account after a reconnect, roster, tick flow); exits non-zero on FAIL
verify --expect-running 5    # Also assert exactly 5 RUNNING strategies
preflight                    # Same checks as verify, one OK/FAIL line + preflight.log append (pycron runs it ~30 min before each open)
strategies pnl               # Realized/unrealized PnL from attributed fills, per strategy and per currency - nothing is converted (the live-vs-backtest ledger; realized needs no service)
strategies fills             # List fill events (ids + ledger-exclusion state); --strategy NAME to filter
strategies exclude-fill 32 34 --reason "UTC bug"  # Annotate fills out of the PnL ledger (both sides of the round trip); all or nothing: a batch with a bad id changes nothing
strategies include-fill 32 34                     # Undo an exclusion
resolve AMD                  # Resolve symbol to conId/universe
resolve EURUSD --sectype CASH # Resolve forex pair via IB (IDEALPRO)
resolve MES --sectype FUT     # Every listed month of a future, with last trade date and multiplier
portfolio                    # Current portfolio; marks rows the positions read does not report (`unconfirmed`), Return % is n/a for options and futures
orders                       # Open orders
fees 10916 11023             # What IBKR charged for these orders, in the currency it was charged in (a pair on a CAD account: in CAD)
fees --proposal 118          # What the entry of a proposal would cost: a preview, nothing is placed (also `propose --preview-fee`)
buy AMD --market --amount 100.0
buy EUR --sectype CASH --market --quantity 20000  # Forex buy
buy MET --expiration 2027-01 --market --quantity 1   # A future, by its contract month (or last trade date YYYY-MM-DD); also sell, propose, snapshot, universe add
sell AMD --market --quantity 10
sell EUR --sectype CASH --market --quantity 20000  # Forex sell
cancel 123                   # Cancel order by ID
protect AMD --stop 140 --take-profit 190   # A stop, a target (or --trail PERCENT), or a pair of which one ends the other; --action BUY for a short
cancel-all                   # Cancel every working order this trader placed; names the working orders it did not place (left working)
to-market 36                 # Cancel a WORKING order and send what is left of it at market (keeps its stop leg); an order that has already ended is refused - use close
close 1                      # Close position by row number; `close F --quantity 4 --yes` a part (it cancels the stop of all of it and says so; 0 is refused); `close AUDUSD` a currency pair
strategies                   # List strategies
strategies enable my_strat   # Enable a strategy
strategies reload            # Reload strategies from YAML + re-subscribe (immediate reconciliation); prints each entry the runtime refused; arms a strategy whose gauntlet PASS was recorded after a disarmed load
strategies inspect           # AST scan: class name, mode (precompute/on_prices), tunable params with defaults
strategies gauntlet strategies/opening_range_breakout.py --class OpeningRangeBreakout  # Pre-deploy gauntlet: import allowlist, lookahead, nasty-market battery, PSR (records PASS/FAIL by source hash)
strategies gauntlet strategies/opening_range_breakout.py --class OpeningRangeBreakout --min-psr 0.7  # Also enforce PSR of the newest --live-semantics run of this exact hash with the same --param and bar size; none = FAIL
strategies gauntlet strategies/opening_range_breakout.py --class OpeningRangeBreakout --min-dsr 0.95 # Make DSR a gate, on the same run as --min-psr (S4/S5 are record-only by default; a PASS then carries edge_credible:false + warnings when PSR/DSR < 0.95)
strategies intents [--strategy NAME] [--conid N] [--all]   # Executor intent journal: what blocks opens/exits per (strategy, conId) and why
strategies resolve-intent ID --reason "..." --attest        # Operator resolution of an intent with NO broker order (refused if IB shows one). With --stop-filled QTY: release of a protective stop the trader lists from its journal alone (QTY = shares it sold while MMR was not listening, 0 if cancelled)
reservations                 # Server-side physical order reservations (capacity held by working/unconfirmed sends), oldest first; the rows marked blocking are what the pulse's unsettled_reservations counts
reservations settle INTENT CLIENT_ID ORDER_ID --reason "..." --attest   # Release a reservation IB never acknowledged, or a journal row the broker has not reported on this connection (audit event recorded; taken in memory while the order journal is down)
restore-ack --status         # Is a restore-time BROKER_RECONCILIATION_REQUIRED marker refusing opens?
restore-ack --reason "..." --attest   # Acknowledge it after reconciling against IB (re-enables opening)
backtest -s strategies/keltner_breakout.py --class KeltnerBreakout --conids 756733
backtest -s ... --params '{"EMA_PERIOD": 15, "BAND_MULT": 2.5}'   # JSON param overrides
backtest -s ... --param EMA_PERIOD=15 --param BAND_MULT=2.5       # repeatable KEY=VALUE form
backtest -s ... --summary-only --no-save-trades                    # skip trades blob + persist
backtest -s ... --live-semantics                                   # AutoExecutor semantics: no pyramiding, fixed notional, cooldown
backtest -s ... --live-semantics --trade-notional 1888             # explicit per-trade $ (default 2% of capital)
backtest -s ... --commission 0.08%:6                               # override the charge (default: IBKR's fixed price list by currency, with its minimum per order)
bt-sweep -s strategies/opening_range_breakout.py --class OpeningRangeBreakout --conids 756733 \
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
snapshot AMD                 # Price snapshot (TwelveData by default: no bid/ask; --source ib has them)
snapshot VIX --sectype IND    # Anything but a stock is asked of IB
snapshot-batch AAPL MSFT NVDA --source ib   # Several in one request
market-hours --sessions      # Every market, futures included: open until when, its next two sessions there and here, breaks, short days, holidays (a called LLM is told the same)
market-hours MES --expiration 2027-03   # The hours that IBKR states for one instrument, short days and holidays included
glance NVDA AMD --currency USD   # How each did in the last minute, 10m, 30m, 2h, session, week, 1, 3, 6 and 12 months: change, range, volume, volatility; and the trend (12 symbols at most)
recent AAPL --currency USD   # The last ten minutes straight from IB: bars of a fitting size and a summary, nothing stored
recent BHP --exchange ASX --last 2h --bar-size "5 mins"   # up to 30d; --ticks: every trade (the summary is of 5,000 at most, 200 are listed), --quotes: every bid and ask
depth AAPL                   # Level 2 order book (bids/asks + PNG chart)
depth AAPL --rows 10         # More price levels (max depends on subscription)
depth BHP --exchange ASX --currency AUD  # International depth
depth AAPL --no-chart        # Table only, skip PNG rendering
depth AAPL --no-open         # Render PNG but don't open in Preview
depth AAPL --smart           # SMART depth aggregation across exchanges
listen AMD                   # Stream live ticks via ZMQ
listen MET --sectype FUT -e 2027-01   # A future, an index (--sectype IND) or a pair (listen EURUSD --sectype CASH)
watch                        # Live portfolio monitor
history list                     # List all downloaded history
history list --symbol AAPL       # Filter by symbol
history list --bar_size "1 day"  # Filter by bar size
history massive --symbol AAPL --bar_size "1 day" --prev_days 30
history twelvedata --symbol AAPL --bar_size "1 day" --prev_days 30
history massive --universe portfolio --bar_size "1 day" --prev_days 30
history ib --symbol AAPL --universe portfolio --bar_size "1 min" --prev_days 5
# --json: {success, source, symbols, enqueued, completed, failed, rows_written, errors, tasks[]}.
# `errors` also holds one entry per requested symbol that did not come down to ONE stored listing (stored under
# several conIds: name it as `--symbol X.EXCHANGE`; or in no universe); success is false then, also when other symbols were downloaded.
# One task per contiguous MISSING date range per symbol, so one symbol can enqueue several.
history ib --symbol AAPL --bar_size "1 day" --prev_days 5 --force  # Re-download the WHOLE window and overwrite bars (repair partial / stale bars); a ticker stored under more than one instrument is named as X.EXCHANGE (BHP.ASX)
stream AAPL MSFT AMD         # Stream from Massive.com
stream AAPL --trades         # Stream trades instead of aggs
stream EURUSD GBPUSD --feed forex           # Forex 1-min aggs
stream EURUSD --feed forex --quotes         # Forex bid/ask quotes
stream EURUSD --feed forex --trades         # Forex per-second aggs
universe list                # List all universes with symbol counts
universe show sp500          # Show symbols in a universe (a name no universe has is a failure: 'No universe named ...', exit 1)
universe create my_universe  # Create an empty universe
universe delete my_universe  # Delete a universe (with confirmation; a name no universe has is not asked about: 'No universe named ...; nothing deleted', exit 1)
universe add my_universe AAPL MSFT AMD --currency USD  # Resolve via IB and add symbols
universe remove my_universe MSFT        # Remove a symbol from a universe
universe remove my_universe BHP --conid N  # N = the listing's conId; needed when the ticker has two listings in that universe (without it nothing is removed and both are listed)
universe import my_universe symbols.csv # Bulk import from CSV file
options expirations AAPL                              # List expiry dates + DTE
options chain AAPL                                    # Full chain snapshot (nearest exp)
options chain AAPL --expiration 2027-03-19            # Specific expiration
options chain AAPL -e 2027-03-19 --type call          # Calls only
options chain AAPL -e 2027-03-19 --strike-min 200 --strike-max 250
options snapshot O:AAPL270319C00250000                # Single contract detail. Without option quotes in the Massive plan, chain and snapshot are IB's (no greeks; at most 40 contracts)
options implied AAPL -e 2027-03-19                    # Probability distribution
options buy AAPL -e 2027-03-19 -s 250 -r C -q 5 --market
options sell AAPL -e 2027-03-19 -s 250 -r C -q 5 --limit 3.50
news                                         # General market news
news AAPL                                    # News for a ticker (one the vendor does not list: exit 1)
news AAPL --limit 20                         # More articles
news AAPL --source benzinga                  # Benzinga source
news AAPL --detail                           # Full details + sentiment
news-search "copper supply"                  # The press, for what has no ticker (the scraper service, or a search key)
news-enrich AAPL                             # Headlines with the text of the articles; news-universe NAME for a whole universe; news-fetch URL for one page
movers                           # Top stock gainers (default)
movers --market crypto           # Crypto gainers
movers --losers                  # Stock losers
movers --market crypto --losers  # Crypto losers
scan                             # Top gainers (default preset)
scan losers                      # Top losers
scan active                      # Most active by volume
scan hot-volume                  # Hot by volume change
scan --scan-code HOT_BY_OPT_VOLUME # Raw IB scanner code
scan gainers --above-price 10 --num 30  # Filtered
scan --instrument ETF.EQ.US --location ETF.EQ.US.MAJOR  # ETFs
scan active --location STK.AU.ASX    # A whole market outside the US: also STK.JP.TSE, STK.CA, STK.EU.LSE, STK.EU.IBIS
scan --include-all                # Keep rights/warrants/units (IB stockType RIGHT/WARRANT/UNIT, e.g. 'NMZ RT'); excluded by default. Rows carry last/change_pct/volume from ONE snapshot batch (null when IB has no value)
ideas                                        # Momentum scan (default; US, TwelveData)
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
ideas momentum --news --source massive       # Enrich with latest news headline + sentiment (TwelveData has no news)
ideas mean-reversion --news --fundamentals --source massive   # Full picture: technicals + fundamentals + news
ideas gap-up -t AAPL MSFT --fundamentals     # Specific tickers with fundamentals
ideas momentum --location STK.AU.ASX         # The whole ASX via IB's scanner; or --tickers BHP CBA CSL
ideas mean-reversion --location STK.AU.ASX --tickers BHP CBA --detail  # ASX with names and news (IB has no fundamentals)
ideas gap-up --location STK.HK.SEHK --tickers 700 5     # Hong Kong via IB (no leading zeros)
propose AMD BUY --market --quantity 100 --bracket 180 150 --reasoning "Breakout above resistance"
propose AMD BUY --limit 165 --amount 5000 --trailing-stop-pct 2.0 --tif GTC   # whole shares only: a fraction that opens is refused
propose AAPL SELL --market --quantity 50 --stop-loss 140
propose BHP BUY --market --confidence 0.7 --group mining --exchange ASX --currency AUD
propose F BUY --limit 11 --quantity 10 --currency USD --tif GTD --good-till 2027-01-15   # Works until the end of that day
proposals                                    # List pending proposals
proposals --all                              # All statuses
proposals --status EXECUTED                  # Filter by status
proposals show 3                             # Full detail for proposal #3
proposals expire --older-than 24 --dry-run   # End the PENDING proposals that are older than that many hours
approve 3                                    # Execute proposal #3 (requires trader_service)
reject 3 --reason "Changed thesis"           # Reject proposal #3
filter show                                  # The trading filter; also filter deny / allow / remove SYMBOL ..., filter set, filter reset
risk                                         # The risk gate's limits; `risk --max-open-orders 20` changes one until the restart
session limits                               # The sizing limits; session set risk|base|base_pct|daily_loss_limit VALUE, session reset
group list                                   # List groups with members + allocation
group create mining --budget 20              # Create group with 20% max allocation
group delete mining                          # Delete group and members
group show mining                            # Members + allocation details
group add mining BHP RIO FMG                 # Add symbols to group
group remove mining BHP                      # Remove symbol from group
group set mining --budget 25                 # Update group budget
portfolio-risk                               # Full risk analysis report
--json portfolio-risk                        # JSON for LLM consumption (alias: prisk; --json stands before the command)
portfolio-snapshot                           # Compact JSON: value, P&L, movers (alias: psnap)
portfolio-diff                               # Delta since last snapshot (alias: pdiff)
resize-positions --max-bound 500000          # Trim portfolio to $500k
resize-positions --min-bound 300000          # A grow: every row is shown DEFERRED and nothing is sent (a grow is an opening: use a reviewed proposal)
resize-positions --max-bound 500000 --min-bound 300000  # Both bounds
resize-positions --max-bound 500000 --dry-run  # Preview without executing (a negative or non-number bound is refused before anything is read)
triggers add up --price "AAPL above 200" --currency USD --expires 6h --ask "Buy?"   # be told when it happens (docs/TRIGGERS.md)
triggers add fills --order any --expires 5d --repeat      # also --signal "orb_*", --position "any loses 5%", or --when with a condition in JSON
triggers wait --timeout 10m                  # blocks until something fires, prints it and ends; next time with --done N
triggers list                                # what is watched and how each one stands; triggers remove NAME
triggers calls                               # the calls that were made, with their outcomes; --as NAME for one desk
triggers results                             # what called LLMs traded: what was expected, what came, and how good the chances were that they gave
triggers limit --max-per-day 50 --min-gap 5m # how often an agent is called at most
triggers run --with claude --model sonnet    # with no session open: calls an LLM for every signal; its only tool is `mmr`, through trader/triggers/gate.py
triggers prompt                              # what that LLM is told: how it works here, costs, your trading_instructions.md, the account; never an account number, a key or a name
forex snapshot EURUSD                        # Forex snapshot (TwelveData by default; --source ib for bid/ask)
forex snapshot EURUSD --source massive       # Forex snapshot via Massive
forex quote EUR USD                          # Last price (TwelveData by default; --source ib for bid/ask)
forex quote EUR USD --source massive         # Last bid/ask via Massive
forex snapshot-all                           # All forex snapshots (Massive only)
forex movers                                 # Top forex gainers (Massive only)
forex movers --losers                        # Top forex losers (Massive only)
forex convert EUR USD 1000                   # Currency conversion (TwelveData by default)
```

## Ideas Scanner Architecture

The ideas scanner has three backends that share scoring/filtering logic:

```
ideas momentum                                  → TwelveDataIdeaScanner (the default source, US only, ~6s)
ideas momentum --source massive                 → IdeaScanner (Massive.com, US only, ~4s)
ideas momentum --location STK.AU.ASX --tickers   → IBIdeaScanner (IB API, international, ~30-90s)
```

### IdeaScanner (Massive path — `--source massive`)

```
Massive movers API  →  snapshots  →  filter  →  Massive indicator API (parallel)  →  score  →  rank
```

- Fast (~4s for full scan) — server-side indicators, batch snapshots
- US markets only (Polygon.io coverage)
- Fundamentals from `list_financials_ratios`, news from `list_ticker_news` with sentiment

### IBIdeaScanner (IB path — `--location`)

```
IB scanner / resolve_contract  →  get_snapshot (sequential)  →  rank every name  →  reqHistoricalData for the best 60  →  local RSI/EMA/SMA  →  score  →  rank
```

- Slower (~30-90s) — sequential IB snapshot requests, IB pacing limits
- Works for any IB-supported market: ASX, TSE, SEHK, EU exchanges, etc.
- Discovery: IB scanner API (when available) or explicit `--tickers`/`--universe`
- The IB scanner API does not know every location code (error 162) and wants an instrument that belongs to it: `scanned_as` translates. Where it refuses, use `--tickers`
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

Common codes: `STK.US.MAJOR` (US), `STK.AU.ASX` (Australia), `STK.CA` (Canada), `STK.HK.SEHK` (Hong Kong), `STK.JP.TSE` (Japan), `STK.EU.LSE` (London), `STK.EU.IBIS` (Xetra), `STK.EU` (Europe). Since 2026-12-23 `scan` and `ideas` look at a WHOLE market outside the US: `scan active --location STK.AU.ASX`, `ideas momentum --location STK.EU.LSE`, with no `--tickers`. IB has names of its own for some of these and wants another instrument beside them (`STK.HK.ASX` with `STOCK.HK`): `idea_scanner.scanned_as` says both, and IB's own names are accepted too. A trading filter that denies a market denies it under both names.

Prices of a market without a subscription are delayed ones and say so (`market_data`, a warning, `looked_at.delayed`); Hong Kong answers nothing at all without one (error 492). Where IB refuses a scan (162, 492), `--tickers` names the symbols explicitly — they'll be resolved via `resolve_contract` with the exchange of the location code.

When explicit tickers are provided with `--location`, the `min_change_pct`/`max_change_pct` preset defaults are relaxed (the user chose these symbols specifically and shouldn't have them filtered out).

## Contract Resolution

`resolve_symbol()` in `trading_runtime.py` is a **local DB lookup only** — it checks the DuckDB universe database and returns empty on miss (with a `logging.warning` naming the symbol/conId). There is deliberately no fuzzy matching or implicit IB fallback: a conId that isn't locally registered is stale or wrong, and coercing an int conId to a string (e.g. `4391`) would match a Japanese ticker on TSEJ instead of AMD. If you need IB discovery with an exchange hint, use `resolve_contract(Contract(...))` explicitly — this is how `IBIdeaScanner` resolves international tickers (e.g. `STK.AU.ASX` → `exchange=ASX`), ensuring resolution to the local listing rather than a US ADR. A ticker typed into an order that is still more than one listing after its hints (`MMR._resolve_contract`; venue copies of one conId collapse first) is refused naming each candidate: `'BHP' is more than one listing - BHP on ASX in AUD (STK) [conId 4036812]; BHP on NYSE in USD (STK) [conId 4721]. Ambiguous contract 'BHP': conIds [4036812, 4721]; name one listing with --exchange / --currency, or by its conId (for a position: `mmr close --conid N`)`. The venue named is the LISTING venue (else the route), a field the row does not state reads `?`, and the descriptions stand before the word `conIds`: every number after it is a candidate conId. `buy` / `sell` take no conId, so two lines on one venue in one currency cannot be chosen there. The strategy runtime holds its own subscriptions to the same rule: at the reconcile pass and at the service's start a strategy is subscribed only to the catalogue row whose conId IS the integer it declared (`StrategyRuntime._exact_definitions`), wherever that row stands in the resolver's answer. A row that is not - a quoted number looked up as a ticker, a float or a boolean that equals a conId, an integer the catalogue answers with another row - is said once at ERROR (`strategy X declares conId "4391" (a text, not an integer: a text is looked up as a ticker) and the resolver answered with (conId ..., 4391, TSEJ): not that instrument. The strategy is NOT subscribed to that row and is handed none of its bars; the history backfill still fetches it, as before`) and is not subscribed; the strategy keeps its other instruments and is not put in ERROR for it. Not built: the loader still loads an entry whose conIds are not all integers, and the history backfill still fetches the row that answered (both wait for a holding's own history backfill). Forex pairs (`sec_type='CASH'`) are constructed on IDEALPRO by the caller. An IB-source forex QUOTE (`forex snapshot` / `forex quote`) is fetched for exactly the pair it labels - the one CASH contract whose symbol and currency are the pair's - or refused: a pair IDEALPRO lists the other way round is `Could not resolve symbol: GBPEUR`. It asks trader_service's catalogue for the BASE currency only (`MMR.resolve(base, sec_type='CASH')`), on purpose: the service remembers catalogue answers until it writes a universe itself, and a quote that asked anything else changed what a later bare-base order or an executor exit resolved to. The pair is picked out of that answer, else asked of IB's contract details (`MMR._forex_pair_contract`); do not resolve a quote's pair through `_resolve_contract`. A bare currency is still quoted as its USD pair.

## Configuration

User configs live in `~/.config/mmr/`. On first run, bundled defaults from `config_defaults/` are copied there automatically (`container.ensure_config_dir()`). Under pytest the directory is a scratch one: `MMR_CONFIG_DIR` moves it and is honoured only when `MMR_PYTEST` is exactly `1`; set anywhere else it is ignored with one WARNING, so it cannot move a deployed service's policy files. The `TRADER_CONFIG` env var overrides the config file path; it is opened AS WRITTEN (a leading `~` is not expanded - export an absolute path). `./run.sh --hybrid --config X` (or `--no-docker`; the launcher's own `--config X`) makes X absolute against the invoking directory and exports it as `TRADER_CONFIG`, so X is the file of the script and of every process it launches (inside the container `~/.mmr_env` still decides).

**`~/.config/mmr/trader.yaml`**: IB connection (address, port, client IDs, account), DuckDB path, ZMQ port assignments. Env vars override config values (uppercased param name), with one exception: `paper_trading` is always the resolved mode's flag, and `PAPER_TRADING` is not read. An optional `risk_limits:` mapping - read from the trader.yaml the service was started with (`TRADER_CONFIG`, else `--config`, else this file) - tunes the pre-trade risk gate (`max_position_size_pct`, `max_daily_loss`, `max_open_orders`, `max_signals_per_hour`, `max_opening_orders_per_hour` (the account-wide ceiling on opening orders per hour, 0 = off), `max_leverage`, `min_margin_cushion`, the turnover caps — see `RiskLimits` in `trader/trading/risk_gate.py`); omitted = code defaults; an unknown key or a malformed value is logged at ERROR, the default is used for it, and it is a configuration finding. A finding is anything in `trader.yaml` that trader_service does not understand (`trader/trading/config_findings.py`): a top-level key no component reads, a top-level key stated twice, a `risk_limits` that is not a mapping or holds an unknown key or an unusable value, a `require_proposal_approval` that is not a YAML boolean, an `approver_required_above_usd` that is not a finite number >= 0, an `opening_quote_max_age_s` (default 60; env `OPENING_QUOTE_MAX_AGE_S`) that is not a number of seconds from 1 to 86400 - the bound of the fresh-quote rule for openings (an opening is sized or valued only on a quote that recent). On a finding trader_service STARTS, names every finding in one ERROR, serves every exit and refuses every opening (`configuration: unevaluable:trader.yaml`) until it is restarted on a corrected file; the trader's `status()` carries `config_findings`, `mmr verify` has a FAIL row `configuration`, and the CLI prints one warning on stderr per process when the file it loaded has findings (`mmr status` prints them under its table). A new constructor parameter or flat key has to be added to `config_findings.KNOWN_TOP_LEVEL_KEYS`, or a file that states it stops every opening. Two CLI-only knobs the Container doesn't otherwise know about:
- `default_data_source` (default `twelvedata`) — sets the default for every `--source` arg on CLI commands where the value is in that command's choice set (history download, snapshot, watch, financials, fx, movers, ideas). News/propose are unaffected (they don't accept those values). Override per-shell with `MMR_DEFAULT_DATA_SOURCE`.
- `equity_decimation` (default `daily`) — sets how aggressively backtest persist downsamples `equity_curve_json` before storing. `daily` resamples to last-value-per-day (~17 KB/run vs ~9.9 MB for raw 1-min); `none` keeps everything; an integer N uniform-samples to N points. The blob feeds PSR + Sharpe-CI (both n≥30 minima), so daily decimation is statistically lossless. Override per-shell with `MMR_EQUITY_DECIMATION`.

Quote age for openings (trader_service): `opening_quote_max_age_s` (default 60; env `OPENING_QUOTE_MAX_AGE_S`; a number of seconds from 1 to 86400) - how long before an order the last tick of its quote may have arrived for the quote to size or value an OPENING. It bounds the silence of a stream, not the age of the last trade; a one-time snapshot is always recent by this measure. The server asks the rule before it places an opening part that takes its size or value from a quote, `approve` asks it before it sizes an opening amount and `to-market` before it cancels an order whose replacement would open (`trader/trading/quote_usability.py`, `Trader._opening_quote_gap`, RPC `get_opening_quote`); a part that reduces a position is never asked. A value that is no such number (0, a negative, NaN, a boolean, text in the file) is a configuration finding: trader_service starts, names the key and the value in one ERROR, serves every exit and refuses every opening until it is restarted on a usable value. The key stated with no value is the default. Text in the environment variable still refuses to start, as for every typed variable. Compose does not pass the variable through to the mmr service: in the container set the key in `trader.yaml`.

Gateway recovery (trader_service; the watchdog's own switches are in `.env`, below): `gateway_lost_after_s` (default 600; env `GATEWAY_LOST_AFTER_S`, which compose passes through to the mmr service) — seconds "IB said 1100 and never restored it, with every class of farm broken" must have held before trader_service states the gateway logged out of IBKR. 0 = nothing is assessed or written. Paper accepts 60..86400 (below 600 is a drill value), live 600..86400; anything else refuses to start trader_service, naming the key. `MMR_GATEWAY_RECOVERY_DIR` moves the directory the statement is written to (default `~/.local/share/mmr/tws_settings/.mmr-recovery`; under pytest there is NO default).

Market-data type (trader_service): `ib_market_data_type` (default 3; env `IB_MARKET_DATA_TYPE`) - the type the connection is set to at every connect and reconnect: 1 live, 2 frozen, 3 live-or-delayed, 4 delayed frozen. Any other value (0, 5, `3x`, a boolean, 3.0) does not stop the service: it connects on 3, logs one ERROR naming the key and the value, and refuses every opening until it is restarted on a usable value; exits are served. Text in the environment variable refuses to start, as for every typed variable, and compose does not pass the variable through to the mmr service. Measured on the paper account 2026-12-14 / 15, in session: every ASX and US roster instrument is served LIVE data under type 3 and under type 1.

Strategy callback-worker budgets (strategy_service, Container-resolved like every other key, env override = upper-cased key): `strategy_callback_timeout_s` (default 5.0 — one `on_prices` call), `strategy_startup_timeout_s` (60.0 — import + construct + install + enable in the child), `strategy_max_frame_bytes` (33554432 — one serialized price frame), `strategy_memory_limit_bytes` (0 = off; a positive value applies `RLIMIT_AS` in the child and is **Linux-only** — on another OS it refuses to start the service rather than being ignored), `strategy_isolate_callbacks` (true — the production default; false runs strategy code in-process with no containment). A malformed value refuses to construct the runtime with the offending key named. Defaults match `docs/STRATEGY_EXECUTION_CONTRACT.md`.

**Policy files in force**: `trading_filters.yaml` and `position_sizing.yaml` are read from the configuration directory whatever `trader.yaml` a service was started with - a copy beside a `--config` / `TRADER_CONFIG` file elsewhere is NOT in force. Each service logs the three full paths at start (`<service>: policy files in force: trader configuration ...; trading filter ...; position sizing ...`; INFO in trader_service and data_service, DEBUG in strategy_service) and a WARNING when they are not in one directory; the trader's `status()` carries them as `policy_files` (with `one_directory`) and `mmr status` prints them. A limit changed on the running service is listed as `risk_limits_changed` (configured and running value) until it is put back or the service restarts; the change itself is one WARNING (`risk limits changed at runtime (NOT persisted — trader.yaml wins on the next restart): ...`) and no event in the audit trail. That line is written by the logger `trader_service_api`, which reaches the catch-all log (`trader_<ts>.log`) and `debug.log` and NOT `trader_service_<ts>.log` (seen on the paper stack on 2026-12-19; an open line of the record).

**`~/.config/mmr/pycron.yaml`**: Service definitions with cron scheduling, auto-restart, dependency ordering. Also hosts `data_refresh_us` / `data_refresh_asx` / `data_refresh_holdings` cron entries that drive the data-refresh loop (see below). Two optional per-job keys, both default 0 = off (the behaviour of a config that does not set them): `catch_up_minutes` — a scheduled instant that passed with the job not run (stack down, host asleep) is run once when the scheduler is back if it is at most that old (`CATCH-UP` in the log), otherwise logged `MISSED` at WARNING and recorded; `timeout_minutes` — a run still going after that long has its process group terminated (SIGTERM, SIGKILL 10 s later) and counts as a failure (without it a hung run is "running" for ever and the job never fires again). Catch-up runs go one at a time, oldest instant first, and not until the scheduler has been polling for `catch_up_settle_seconds` (top-level, default 300) after a start or a wake. No instant is run twice, including the hour repeated at the end of daylight saving. The template opts the refresh, audit and backup jobs in and deliberately not the preflights (a late preflight says nothing about the open); an existing live config has to be edited by hand. **Job results:** a non-zero exit is logged at ERROR, and every job's last start/end, return code, last success, failure streak, output tail (credentials blanked), missed instants and a scheduler heartbeat are in `~/.local/share/mmr/logs/pycron_status.json` (atomic rewrite on every poll, `MMR_LOG_DIR` honoured) and, without the output tail, on the port-7425 status page. `scripts/monitor_health.sh` reports failed / missed jobs and a scheduler that stopped polling; `scripts/pycron_status.py [--all]` is the on-demand read (exit 1 on any problem). Before 2026-11-14 a failing job was an INFO line in `pycron_cron.log`, which nothing reads: `data_audit` failed 46 nights unnoticed.

**`~/.config/mmr/data_refresh.yaml`**: Declarative refresh jobs that keep universes' OHLCV current in the local DuckDB. Each job is `{universe, source?, bar_size, days, force?, optional?, stocks_only?}` (`stocks_only: true` leaves out options and futures, which expire); a job marked `optional: true` whose universe nobody has made yet is skipped and says so, any other fails. Pycron owns the *when* (`data_refresh_*` entries in `pycron.yaml`), this file owns the *what*. Without a `source` each listing has its own (US → twelvedata, else IB). Commands: `mmr data refresh <job> [<job> ...]` runs jobs ad-hoc, `mmr data refresh --all` runs everything, `mmr data status` shows per-(job, bar_size) freshness with stale-day coloring. Refresh is incremental by default (only missing date ranges fetched, so daily crons are cheap); set `force: true` to refetch the full window.

**`~/.config/mmr/strategy_runtime.yaml`**: Strategy name, Python module path, class name, bar_size, conids/universe, historical_days_prior. An `auto_execute` strategy may not be named `global`, `proposal`, `manual` or `operator` (`strategy_runtime.OPERATOR_OWNER_NAMES`, exact names only): those are the operator's order-owner labels, and a strategy so named would have its orders grouped with the operator's, so each could cancel the other's stops. `mmr strategies deploy NAME --auto-execute` refuses such a name and writes nothing; the loader (`StrategyRuntime.load_strategy`, the authoritative check) loads the entry DISARMED with an ERROR - it opens nothing and still closes and protects what it holds. Without `auto_execute` the name is allowed, which is how the template's no-op `global` strategy loads. `params:` carries the strategy's upper-case class tunables (validated against the class — a typo is refused) plus the **runtime-owned** `SESSION_TZ` (an IANA zone, e.g. `Australia/Sydney`; default `America/New_York`), which is accepted for EVERY strategy class whether or not it declares the attribute: the runtime reads it from `ctx.params` to convert live UTC bars into session wall time for `close_by_time` exits and records it with each managed holding. Optional per-strategy knobs: `pyramid_max_adds` (bounded pyramiding), `trade_amount` (`strategies deploy --trade-amount N`; fixed per-open notional in the ACCOUNT's base currency for the auto-executor, matching the backtester's live-semantics `trade_notional`; 0/absent = auto-size via the position sizer — needed when auto-sizing lands below one share on a high-priced instrument, e.g. CAT at ~$1,250).

**`~/.config/mmr/logging.yaml`**: Python logging config (Rich console handler + rotating file handlers).

**`.env`** (gitignored): IB Gateway credentials (TWS_USERID, TWS_PASSWORD, TRADING_MODE, IB_ACCOUNT). It is also the gateway container's environment (`env_file`), which is the only place the gateway watchdog's second trigger takes its permission from: `MMR_GATEWAY_UPSTREAM_RECOVERY` (`restart` - the default when unset - / `report` / `off`; anything else is treated as `report` and said at start), `MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE` (exactly `1` lets a LIVE gateway restart itself; ignored on paper), and, for the paper drill only, `MMR_GATEWAY_RECOVERY_DRILL_INTERVAL` (45..300 s between checks; ignored loudly on anything but a single paper gateway). All three are read when the gateway container is CREATED (`./docker.sh -r`), and compose treats an edit to `.env` as a change to the gateway service: edit it only when you mean to recreate the gateway, which on live is an attended login.

## Logging

Everything is under `~/.local/share/mmr/logs/` (`MMR_LOG_DIR` moves it; the
tests always do). The routing, the reasons and every pulse word in full are in
`docs/BEHAVIOUR.md` ("Logging") and `docs/MONITORING.md`.

| File | What |
|---|---|
| `trader_service_<ts>.log`, `strategy_service_<ts>.log`, `data_service_<ts>.log` | one per service start. Trading lines (`auto-executor:`, signals) are in the strategy service's, IB connectivity in the trader's |
| `errors_<ts>.log`, `trader_<ts>.log` | errors only; everything at INFO and above |
| `debug.log` | everything, one file across sessions and processes; it rolls once when it is full and every process follows |
| `cli.log` | what a typed `mmr` command logged at WARNING and above |

- **The pulse** is one INFO line per service every 30 s. Its absence, or
  `ticks_60s` at zero in a session, is the sign of a dead feed. Read `bar_age_s`
  and `trade_age_s` together: a quote alone moves the first.
- **How loud an IB message is** is decided in one place,
  `ib_informational.ib_log_level`. The same tables decide whether a message about
  a new protective order is a rejection: adding a code changes both.
- Chatter per event goes to TRACE (level 5), which nothing prints by default.
- Services delete their session logs after `MMR_LOG_RETENTION_DAYS` (14). They
  write their logs in a thread of their own, so a slow disk does not hold the
  event loop; a killed process loses the lines that were still waiting.
- `event loop lag` at WARNING means something blocked the loop; run with
  `MMR_ASYNCIO_DEBUG=1` to name it. `TRADER_NODEBUG` is a log level only.
- After a restart run `mmr verify`: it asks IB live and exits non-zero on FAIL.
  Its rows `executor`, `disk`, `daily_loss` and `strategy_instruments` are there
  only when something is wrong.

## Key ZMQ Ports

| Port  | Protocol | Service |
|-------|----------|---------|
| 42001 | RPC      | trader_service |
| 42002 | PubSub   | ticker broadcast |
| 42003 | RPC      | data_service |
| 42005 | RPC      | strategy_service |
| 42006 | MessageBus | strategy signals |
| 42007 | RPC      | trigger_service |

## Dependencies

Key runtime packages: `ib_async` (3.x, with `aeventkit` 3 and `protobuf`; capped below 4 in `pyproject.toml`), `duckdb`, `pyzmq`, `msgpack`, `reactivex`, `pandas`, `numpy`, `pyarrow`, `dill`, `rich`, `backoff`, `psutil`, `exchange-calendars`, `pandas-market-calendars`, `massive`, `pydantic` (validated value objects), `deal` (Design-by-Contract on the pure kernel — contracts execute at import/runtime).

**Two calendar libraries, deliberately.** `exchange-calendars` answers "is this a trading day / what are the regular hours" (data service, sweep freshness guard). It models REGULAR hours ONLY — verified on 4.13.1: no file in the package mentions pre- or post-market and `ExchangeCalendar.market_times` does not exist. `pandas-market-calendars` answers "is this minute tradeable INCLUDING extended hours" (`trader/data/market_session.py`, the live bar-dispatch gate), because it models `pre`/`post` explicitly.

**`pydantic`, `deal` and `pandas-market-calendars` are RUNTIME deps** — deploying code that imports them needs a **container image rebuild**, not just a `./docker.sh -s` code sync (a sync alone `ModuleNotFoundError`s at service start).

**`requirements.txt` is GENERATED — never hand-edit it.** It is an export of `uv.lock` (exact versions + hashes) and the image installs it with `--require-hashes --no-deps`, so the container runs exactly the set the test suite validated. To add or upgrade a dependency: edit `pyproject.toml`, run `scripts/lock_requirements.sh` (`--upgrade` to upgrade everything), run the suite, rebuild the image. `tests/test_requirements_lock.py` fails if the file drifts from the lock or a runtime dependency is missing from it. Until 2026-11-14 the file carried `>=` bounds and every image build took whatever was newest: the running container was four major versions ahead of the tested set.

Dev/verification tooling (never in the container — see below): `ty`, `crosshair-tool`, `mutmut`, `pre-commit`, `hypothesis`.

Python >= 3.12; `.python-version` pins the dev venv to **3.12, the container's interpreter** (the venv used to be 3.13). The project is **uv-managed** (`uv.lock`); dev tools run via `uv run`. Install: `uv sync` (or `pip install -e .`). The pytest suite runs in the uv venv (`uv run python -m pytest ...`), which `uv sync` provisions with `pydantic`/`deal`/`hypothesis`/`twelvedata`. A legacy `mmr` conda env (`~/miniforge3/envs/mmr/bin/python3`) works too where it exists, but it is not present on every development machine.

## Verification toolchain (read before modifying trading-critical code)

A change under `trader/trading/`, to the executor or to a strategy is governed
by the **`mmr-verification` skill**: load it first. The gates, what each one can
and cannot show, and the state of each on every tree so far are in
`docs/BEHAVIOUR.md` ("Verification toolchain") and
[`docs/VERIFICATION_2026-12.md`](docs/VERIFICATION_2026-12.md); the ideas are
taught in [`docs/VERIFICATION_TUTORIAL.md`](docs/VERIFICATION_TUTORIAL.md).

| Gate | Command |
|---|---|
| Whole suite, recorded for the deploy | `scripts/suite_gate.py run` |
| Types: kernel at 0, the rest may only fall | `uv run python scripts/ty_gate.py` |
| What each gate covers | `uv run python -m pytest tests/test_verification_wiring.py tests/test_mutation_gate.py tests/test_kernel_purity.py tests/test_self_checks_on_the_order_path.py -q` |
| Contracts, checked symbolically | `uv run pre-commit run crosshair-check --hook-stage manual --all-files` |
| Execution model, tier 2: before pushing an order-path change | `scripts/run_execution_model.sh` (20 to 75 minutes; GREEN is the tally's word) |
| Its kill matrix, after a change to the model | `scripts/run_execution_model.sh kill` |
| Mutation | `scripts/run_mutation.sh`, never a bare `mutmut run` |
| Coverage | `uv run python scripts/coverage_gate.py report` |

- **A new pure decision** goes in a module of its own, with `deal.pre` /
  `deal.ensure` under `deal.safe` (never `deal.has` or `deal.pure`: they patch
  the whole process), precise type annotations, a CrossHair target and a line in
  the mutation scope. The wiring tests fail otherwise: enter the new function in
  the list they name, never loosen them.
- **A contract that an order can meet** refuses the order when it fails, exits
  included, unless it is asked through `Trader._asked_guarded`. List it in
  `tests/test_self_checks_on_the_order_path.py`.
- **A specification and its code never change in one commit.** Removing a line of
  the specification needs the four points of `tests/invariants/README.md` in the
  message. Every counterexample becomes a pinned test before its repair.
- **Documents are under test**: their commands, counts and quotations. After
  editing one, run the tests that name it (`git grep -l NAME.md -- tests`).
- **Hooks** (`uv run python scripts/install_git_hooks.py` in each clone): `.env`
  and private values, the specification guard, types. A push also says whether
  the code has passed the suite. There is no CI.

## Testing

pytest, with temporary databases and no IB connection. The order path runs on
the real `Trader`, executioner, journals and `ib_async`; only the broker's
socket is replaced. About 1,160 files and 92,000 tests, some 650 of them strict
expected failures: an `XPASS` is a failure. The history of the whole runs, what
each group of files holds, and the known flakes are in `docs/BEHAVIOUR.md`
("Testing").

```bash
scripts/suite_gate.py run            # the whole suite in six processes (30 to 90 minutes, by the load); records a pass
uv run python -m pytest tests/test_x.py --timeout=60 -q                              # while working
uv run python -m pytest tests/ --timeout=60 -q --ignore=tests/test_ibrx_async.py     # serial: hours
```

- One whole run at a time. A file that fails beside others is run again alone,
  and that run is its verdict. A test with a bound on real time can fail on a
  loaded machine: run it alone before believing it.
- `tests/test_ibrx_async.py` runs alone only.
- **No test reaches the running stack.** `docker` and `podman` are stubs that
  fail the session, `~/.config/mmr` is replaced and watched, logs go elsewhere,
  live ports are refused. A run that overlaps a container restart fails for the
  watched directory. **A script outside pytest has none of this**: give it a
  scratch `HOME`, stubs first on `PATH`, `MMR_NO_CONTAINER_PROXY=1` and
  temporary databases.
- Fixtures are never unit: use a second instrument and account, a rate other
  than 1, a multiplier of 100, a short, several working orders. A quote says
  when it was received (`tests/quote_support.py`). Orders are judged at a pinned
  instant (`ORDER_INSTANT`). Use the ugly OHLCV fixtures for indicators.
- From another Python environment, clear its variables first:
  `env -u VIRTUAL_ENV -u UV_PROJECT_ENVIRONMENT -u UV_RUN_RECURSION_DEPTH -u CONDA_PREFIX uv run ...`,
  or uv changes THAT environment.

**`tests/invariants/` is the human-owned safety specification.** Agents may not
weaken, loosen or delete a property to make an implementation pass.

## Writing a Strategy

Strategies have **two dispatch APIs**; subclass `trader.trading.strategy.Strategy` and implement at least one:

1. **`on_prices(prices)`** — called per bar with the accumulated window. Simple; fine for pandas `.rolling()`.
2. **`precompute(prices) + on_bar(prices, state, index)`** — the **fast path**. `precompute` runs once on the full history; `on_bar` reads precomputed arrays by index. Essential for vectorbt/numba/scipy indicators — a 30-day × 1-min run on `SMICrossOver` went from **hanging > 4 min** (`on_prices`, O(N²)) to **~1 s** (`precompute` + `on_bar`, O(N)) with identical trades.

The backtester calls `on_bar` by default; if a strategy doesn't override it, the default impl falls back to `on_prices(prices.iloc[:index+1])` — so legacy strategies keep working unchanged. The live strategy runtime still dispatches via `on_prices` — executed in a spawned child process per strategy, with a 5 s per-callback budget by default — so vectorbt strategies should implement both methods (vectorbt in `on_prices` is fine live — it's only the backtest replay that makes it catastrophic).

**Lookahead contract for `precompute`**: values returned must be aligned 1:1 with `prices` such that position `i` depends only on bars `[0..i]`. Rolling/EWM/vectorbt indicators satisfy this; `shift(-1)`, centered rollings, full-series normalization (`x / x.mean()`), and `fit_transform` on the complete history do not. Use `trader.simulation.lookahead_check.assert_no_lookahead(strategy, prices)` in your strategy's test file — it runs `precompute` on the full series AND on progressively-truncated copies and asserts past-index values don't shift when future bars are hidden, and that `on_bar` decides every bar alike without the bars after it, catching the common leak patterns before they ship. See `skills/mmr-skill/references/STRATEGIES.md` for a full fast-path example.

**Tunable parameters**: declare them as upper-case class attributes (`EMA_PERIOD = 20`, `BAND_MULT = 2.0`) so `mmr strategies inspect` can surface them and `mmr backtest --param EMA_PERIOD=15` / `mmr bt-sweep --grid '{"EMA_PERIOD":[10,20,30]}'` can override them without touching the class. `Backtester.apply_param_overrides` uses `setattr` on the instance (not the class), so parallel subprocess-level sweeps don't stomp on each other. Lower-case `self.params.get('key', default)` access still works — those keys land in `StrategyContext.params` instead of as instance attributes, and `strategies inspect` surfaces them too by scanning `self.params.get()` AST calls. Prefer the upper-case class-attr style for new strategies; the type is inferred from the default value and enforced on overrides (typos raise `ValueError` listing known tunables).

### Legacy `on_prices`-only example:

```python
from trader.trading.strategy import Strategy, Signal
from trader.objects import Action

class MyStrategy(Strategy):
    def on_prices(self, prices):
        # prices is a DataFrame of accumulated OHLCV data
        if some_buy_condition(prices):
            return Signal(source_name=self.name, action=Action.BUY, probability=0.8, risk=0.5)
        return None
```

Register it in the live `~/.config/mmr/strategy_runtime.yaml` - `mmr strategies deploy` writes the entry; `config_defaults/strategy_runtime.yaml` is only the template copied there on a first run, and an edit to it does not reach a running system. `module` is the strategy's FILE under `strategies_directory`, not a dotted module name:

```yaml
strategies:
  - name: my_strategy
    module: strategies/my_strategy.py
    class_name: MyStrategy
    bar_size: "1 min"
    conids: [265598]  # AAPL — use current conIds, verify with `mmr resolve AAPL`
    historical_days_prior: 5
```

**Important**: ConIds can change. Always verify with `mmr resolve SYMBOL` before hardcoding. A declared conId the local catalogue cannot answer is said at ERROR and the strategy receives no bars for it: at a service start the strategy is put in ERROR (`could not find security definition for conId ... Disabling strategy.`); found by a reconcile pass (a strategy loaded or edited while the service runs) the line is `strategy X declares conId N and the local catalogue has no row for it: it receives no bars for it, and keeps running on its other instruments`, with one WARNING when a row answers again. Write conIds as INTEGERS: a conId in quotes is still looked up as a ticker (the loader that refuses it is not built yet). The listing that answers is not subscribed and the strategy is handed none of its bars - it receives nothing for that entry - and the only sign is one ERROR from the reconcile pass, the start or the history backfill: `strategy X declares conId "4391" (a text, not an integer: a text is looked up as a ticker) and the resolver answered with (conId ..., 4391, TSEJ): not that instrument. The strategy is NOT subscribed to that row and is handed none of its bars; the history backfill still fetches it, as before (said once)`.

## Claude Code Agent Workflow

### JSON Output

All CLI commands support `--json` for machine-readable output:

```bash
mmr --json portfolio
mmr --json resolve AAPL
mmr --json data summary
mmr --json backtest -s strategies/my_strategy.py --class MyStrategy --conids 265598
```

JSON output always follows the structure `{"data": ..., "title": ...}` for data commands and `{"success": bool, "message": ...}` for status messages. Since 2026-12-21 a one-shot `mmr --json` command whose handler only printed console lines (which go to standard error in this mode) is answered with the second form too, `success` following the exit status: standard output is no longer empty for it. Two order commands answer with a document of their own. `mmr --json close-all-positions --yes` prints ONE document after the last close: `success`, `cancel_all` `{success, error}`, `positions` (per position `symbol`, `conId`, `size`, `side`, `outcome`: `submitted` | `strategy` | `refused` | `unknown` | `failed` | `dry_run`, `confirmed`, and where they apply `order_id`, `strategy_closes`, `error`, `not_submitted`, `notes`, `cut`, `quantity_sent`), `not_confirmed` and `message`; `success` is false and the exit status 1 exactly when a position is not confirmed closed, and a close that raised is a row with outcome `unknown`. When the cancel-all step itself RAISED the document is the same one, with `success` false whatever the closes answered and `cancel_all` = `{success: null, error: "<Type>: <words>"}`: test that key for `null` as well as `false`, and read `not_confirmed`, not `success`, for whether a position is still open. `mmr --json close` keeps `quantity` as the size asked and names the size sent in `message` (`close AIG 5 (of 11 asked): submitted`); a close sent smaller behind other working orders also carries `cut` and `quantity_sent`. A data document can carry further top-level keys beside those two: `notes` (a list of lines, present when there is something to say: `portfolio`, `data query`), and on `data query` also `instrument` and `other_listings`. In `--json portfolio` every row carries `secType`, `multiplier`, `%` (null for a contract with a multiplier) and `unconfirmed` (true when the positions read does not report the row for its account and conId; the key is absent when the positions could not be read, which `notes` then says).

### Explore → Write → Backtest → Iterate → Deploy

**Step 1: Explore available data** (no service needed)
```bash
mmr --json data summary                                    # What data is in local DuckDB
mmr --json data query AAPL --bar-size "1 day" --days 30    # Read OHLCV from local store
#   each row carries `date` (ISO 8601 with offset); all-NULL placeholder rows are dropped
#   (count in `placeholders_dropped`) unless --include-placeholders; the document names the instrument read:
#   `instrument` {conId, symbol, exchange, currency}, `other_listings`, `notes`. A ticker stored for several
#   instruments is answered with the first stored listing's bars and a note naming the others.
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
mmr strategies create my_strategy                          # Creates strategies/my_strategy.py in this checkout
# Edit strategies/my_strategy.py with your logic
./run.sh sync                                              # Docker: the container runs its own copy; after every edit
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
mmr strategies deploy my_strategy --conids 265598 --paper-only   # the flag is --paper-only (a live trader_service refuses to load the strategy); --paper is only its abbreviation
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
Use `portfolio-snapshot` and `portfolio-diff` every cycle — they're small. When the account's NetLiquidation row carries no number (one of IBKR's "no value" markers such as `2147483647`, matched by exact spelling as the server's reader `ib_compat.account_money` does), `portfolio-snapshot` answers `net_liquidation: null` and `exposure_pct: null` with a `warnings` entry, `portfolio-risk` answers an error naming NetLiquidation, `orders` shows no account percentage, `propose` stores no leverage estimate, and `status` leaves out NetLiquidation, `leverage` and `margin_used` and says so in `account_values_warning`. `daily_pnl`, `total_value` and `exposure_pct` are null as well while a position's own figure is missing (`warnings` names the position). Treat a null as "not known", never as zero. The snapshot's `daily_pnl` is the day of what is HELD: what was closed today is only in `account_day` (`judged` is what `max_daily_loss` is held against, with `ibkr`, `realized` and `unrealized`). The position sizer's feed still believes such a marker: a proposal auto-sized in that state is sized at the position maximum (open, BUG-419 part b). If `portfolio-diff` shows `unchanged_count == position_count` (nothing moved), skip the ANALYZE/PROPOSE phases entirely. Only pull the full `portfolio-risk` report when something moved or before approving a trade. The session status shows `remaining_positions` — if at the limit, the LLM should stop proposing.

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
mmr --json financials ratios AAPL           # P/E, ROE, D/E, etc.
```

**Step 4: Create proposals with group tagging**
```bash
mmr --json propose AAPL BUY --market --confidence 0.7 --group tech \
  --reasoning "Strong momentum, RSI 65, above 200-day MA" --source llm
```
Returns JSON with `proposal_id`, `sizing_result` (reasoning chain), `amount`, `group`. A proposal that reduces a held position (a SELL against a long, a BUY against a short, by the SDK's own position read) asks for no quote and stores none: `snapshot` is null in its JSON, and `leverage` too when it is a MARKET entry stated in quantity. An entry the SDK cannot see as a reduction asks as before. Position sizing is automatic: `base × risk × confidence × ATR_volatility`. The `--group` flag auto-registers the symbol into the named group.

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
- **JSON everywhere for the loop**: `propose --json` returns structured data (proposal_id, sizing_result, and `pending_duplicates`: the pending proposals of the same instrument and side, null when they could not be read), `portfolio-snapshot`, `portfolio-diff`, `portfolio-risk`, `session`, `group list` all return JSON. The LLM never needs to parse Rich tables during autonomous operation.

### Command Service Requirements

**No service needed** (fully local):
- `data summary`, `data query`, `data download`, `data refresh`, `data status`, `data audit`, `data compact`, `data backup` (on the host of a Docker install `data backup` is refused unless the proxy hands it to the container - use `./docker.sh -B`)
- `backtest` / `bt`, `bt-sweep`, `sweep run/list/show`
- `backtests list/show/compare/confidence/archive/unarchive/delete`
- `strategies create`, `strategies inspect`, `strategies gauntlet`
- `strategies signals`, `strategies backtest`
- `universe list`, `universe show`, `universe create`, `universe delete`, `universe remove`, `universe import`
- `propose`, `proposals`, `reject`
- `group list`, `group create`, `group delete`, `group show`, `group add`, `group remove`, `group set`
- `session`

**Host vs container (important if you run `mmr` from the host):** `trader.yaml` has ONE `duckdb_path` (`~/.local/share/mmr/data/mmr.duckdb`), and that config file is bind-mounted — but compose overlays `data/` with the `mmr_db_data` volume, so the same path string resolves to a **different file** on the host than in the container. RPC-backed commands (`status`, `portfolio`, `orders`, `verify`, `buy`/`sell`, `approve`, `snapshot`) work correctly from the host because the ZMQ ports are mapped to 127.0.0.1. DuckDB-backed commands (`backtests`, `sweep`, `data *`, `proposals`, `universe`, `group`, `session`) would read a host-side stub — and DuckDB *creates* it on open, so they used to return `{"data": []}` rather than failing. `docker.sh up()` now writes a `.db_in_container_volume` marker into the host data dir (invisible inside the container, since the volume covers it) and `DuckDBConnection.__init__` raises `ShadowedDatabaseError` when it opens a DB next to that marker. **Since 2026-11-05 the host CLI proxies DB-backed commands into the container automatically** (`mmr_cli._maybe_proxy_to_container`: when the host DB is shadowed and `mmr-mmr-1` is running it runs `docker exec -u trader ... mmr <argv>`, interactively with a pty when attached to a terminal; the role gate is asked first, and `-e MMR_ROLE` - the name only - is added to the docker command line when the shell has a role), so `mmr proposals` / `mmr data query` from the host read the live DB. Since 2026-12-22 the plain case of that hand-off is decided by `trader/cli_front.py` before the CLI is imported (same conditions; a role, a test run or another configuration file leaves the decision to the whole CLI). It is a no-op inside the container, for non-DB commands, with `MMR_NO_CONTAINER_PROXY=1`, or when docker / the container is unavailable (the store then refuses loudly as described; `mmr data compact` opens the files without a store and asks the stores' question itself before it lists the directory - exit 1, nothing opened). `mmr data backup` opens no store, so it asks the stores' question itself: on a shadowed host directory it refuses - `success: false`, nothing written under `backups/`, exit 1 - whenever the host handler runs. The host REPL checks the role and proxies database commands too. Its child runs one command, then the prompt returns. With proxying unavailable the REPL prints the refusal and continues. Take the snapshot with `./docker.sh -B [name]`. Under `MMR_ALLOW_HOST_DB=1` the host-side database is snapshotted into the sibling `backups_host/`. Set `MMR_ALLOW_HOST_DB=1` to deliberately use a separate host-side database instead. `mmr data backup` under that override, on a host whose data directory carries the marker, snapshots the host-side database into `~/.local/share/mmr/backups_host/` (its own `latest` and retention; the output names the directory, `--json` carries `data.backup_dir` and `data.host_database`); `backups/`, whose `latest` seeds an empty volume, is not read or written by it. `status` degrades gracefully (it drops the `pending_proposals` field rather than reporting it from the wrong DB). Note the store's refusal renders as a message and the command still exits 0; `verify` asserts with a non-zero exit, a refused `mmr data backup` exits 1, and so do `close-all-positions` with a position not confirmed closed and a `protect` that placed nothing.

**Requires trader_service**:
- `portfolio`, `positions`, `orders`, `trades`, `account`, `status`
- `buy`, `sell`, `cancel`, `cancel-all`, `close`
- `resize-positions` (reads portfolio + orders, places market orders + protective orders)
- `resolve`, `snapshot`, `glance`, `recent`, `market-hours SYMBOL`, `depth`
- `approve`
- `portfolio-risk` / `prisk` (reads live portfolio for risk analysis)
- `portfolio-snapshot` / `psnap` (compact portfolio JSON)
- `portfolio-diff` / `pdiff` (delta since last snapshot)
- `strategies enable`, `strategies disable`, `strategies reload`
- `strategies deploy`, `strategies undeploy` (write the YAML locally, then wait for strategy_service to acknowledge the applied configuration — offline they report `success: false`)
- `strategies adopt NAME CONID --attest [--avg-cost X]` (strategy_service: assigns an ownership epoch + cost basis to a holding attributed before ownership epochs existed, so the executor can close, emergency-close and re-protect it; the broker position must corroborate the attributed quantity. After a restore only - a restore record beside the database - it also takes a holding that HAS an epoch and whose recorded protective stop came back untied: it ties that stop to the existing epoch and prints `Tied protective order N ...`, assigns nothing and refuses `--avg-cost`; refused when the stop is not reported exactly once as this strategy's SELL stop, its size is not the holding's, or a working stop's trigger is not below the holding's cost. For a holding whose contract states a multiplier other than 1 - an option, a future - `--avg-cost` is required: IB reports that holding's average cost per contract (price x multiplier), and the adoption changes nothing until the cost per unit is stated)
- `strategies intents`, `strategies resolve-intent ID --reason --attest` (forwarded to strategy_service: the executor's SQLite intent journal and the operator resolution of an intent that provably produced no broker order — the server refuses when IB shows a matching live order. One exception, with `--stop-filled QTY`: a PROTECTIVE intent whose only matching rows the trader lists from its journal and the broker has not reported on this connection is released, the stated fill booked to the holding first; `--stop-filled` stated for any other intent is refused, and a refused release changes nothing)
- `reservations`, `reservations settle INTENT CLIENT_ID ORDER_ID --reason --attest`, `restore-ack [--status | --reason --attest]` (trader_service: the three operator release acts behind a *deferred* exit — an unconfirmed-send reservation, a never-submitted intent, a restore marker. Each requires `--attest`, is operator-role only, records an audit event, and is never run automatically; see `docs/MONITORING.md` "Triage order" step 5)
- `listen`, `watch`
- `ideas --location` (IB path for international markets)
- `scan` (IB scanner)

**Requires massive_api_key only** (no service):
- `data download`
- `financials`, `options`, `news`, `movers`
- `ideas --source massive` (without a source: TwelveData and its key)

### ConId Lookup

Symbols in DuckDB are stored by conId (IB contract ID). To find a conId:
```bash
mmr --json resolve AAPL    # Returns conId in JSON data
```

Common conIds: AAPL=265598, MSFT=272093, NVDA=4815747. Note: conIds can become stale — always verify before use.

The CLI takes SYMBOLS, not conIds: a digits-only argument is read as a ticker (Tokyo and Hong Kong tickers are numbers), and one that is also the conId of a locally known instrument is refused rather than guessed — name the symbol, or add `--exchange` for the numeric ticker. One exception: `mmr data query <digits>` reads a digits-only argument as a conId (bars are stored under the conId, and it is the only way to read a series whose instrument is in no universe). Its answer names the instrument: the title (`Data: conId 4391 - AMD (NASDAQ, USD) (1 day)`) and the `--json` keys `instrument`, `other_listings` and `notes`.

### Valid Bar Sizes

`1 secs`, `5 secs`, `10 secs`, `15 secs`, `30 secs`, `1 min`, `2 mins`, `3 mins`, `5 mins`, `10 mins`, `15 mins`, `20 mins`, `30 mins`, `1 hour`, `2 hours`, `3 hours`, `4 hours`, `8 hours`, `1 day`, `1 week`, `1 month`

### Strategy File Conventions

- Strategy files live in `strategies/` directory
- File name: `snake_case.py` (e.g. `my_strategy.py`)
- Class name: `CamelCase` (e.g. `MyStrategy`)
- Must subclass `trader.trading.strategy.Strategy`
- A deployment named `global`, `proposal`, `manual` or `operator` cannot auto-execute (those are the operator's order-owner labels)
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
| 1-min, 1 symbol, 55K bars (ORB, `precompute`/`on_bar`) | ~0.35s loop (+~1s CLI startup), measured before 2026-12-22; a long run takes about a third of the CPU time since | After 2026-11-05: timeline resolved once into numpy positions (`_BarTimeline`); was ~23s live. Results bit-identical (`tests/test_backtester_pin.py`). `on_prices`-only strategies still pay their own O(N²) `prices.iloc[:i+1]` recompute — implement `precompute`/`on_bar` |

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
| Full suite (`tests/`, 88,099 tests in 1,108 files at the tag `fast-batch-26`, before the execution model's tests; `--ignore=tests/test_ibrx_async.py`) | not run serially at this size (1 h 08 min at 39,344 passed and 1,402 expected failures on 2026-12-13); as whole files on a 16-core machine: 51.7 min in six processes on a loaded machine (the whole run of that tag, 2026-12-16), 28.1 min in eight (the tag `fast-batch-25`); 28 to 63 min over the thirteen whole runs of batches 13 to 25 |
| Execution model, tier 2 (`scripts/run_execution_model.sh`) | 93 to 119 min of CPU; 20 to 75 min in four processes, by the load |
| Execution model, kill matrix (`scripts/run_execution_model.sh kill`) | an hour and a half, four runs at a time |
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
