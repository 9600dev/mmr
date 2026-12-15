<p align="center">
  <img src="docs/logo-1.png" alt="MMR - Make Me Rich" width="700">
</p>

<h1 align="center">MMR — Make Me Rich</h1>

<p align="center">
  <strong>An LLM-native algorithmic trading platform for Interactive Brokers</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/python-%3E%3D3.12-blue" alt="Python">
  <img src="https://img.shields.io/badge/IB-Gateway%20%2F%20TWS-red" alt="Interactive Brokers">
  <img src="https://img.shields.io/badge/storage-DuckDB-yellow" alt="DuckDB">
  <img src="https://img.shields.io/badge/messaging-ZeroMQ-green" alt="ZeroMQ">
  <img src="https://img.shields.io/badge/license-Apache%202.0%20%2B%20Commons%20Clause-lightgrey" alt="License">
</p>

---

MMR is a Python trading platform built to be operated by both humans and LLMs. It connects to Interactive Brokers via [ib_async](https://github.com/ib-api-reloaded/ib_async), uses ZeroMQ for inter-service messaging, DuckDB for storage, and exposes every operation as a JSON-returning CLI command — making it a natural fit for LLM agents that trade autonomously.

## Why LLM-Native?

Most trading platforms are built for humans staring at charts. MMR is built for an LLM sitting in a loop:

- **Propose → Review → Approve pipeline** — the LLM never places a trade directly. It creates proposals with confidence scores and reasoning, reviews the auto-computed position sizing, checks portfolio risk, then approves or rejects. A human can review pending proposals at any time.
- **Every command returns JSON** (`--json` flag) — structured data the LLM can parse without scraping Rich tables.
- **ATR-inverse position sizing** — the LLM doesn't need to reason about how much to buy. Volatile stocks automatically get smaller positions; stable stocks get larger ones. The sizing pipeline: `base × risk_multiplier × confidence × ATR_volatility_adjustment`.
- **Portfolio snapshots & diffs** — compact (~500 token) state summaries designed for context-window efficiency. The LLM calls `portfolio-snapshot` every cycle and `portfolio-diff` to see what changed — if nothing moved, it skips analysis entirely.
- **Risk reports before and after** — `portfolio-risk` returns concentration (HHI), group budget compliance, correlation clusters, and plain-English warnings. Run it before proposing to catch existing issues; run it after to catch issues the new trade would create.
- **Position groups with budgets** — tag trades into named groups (e.g. "mining" at 20% max allocation) so the LLM can manage sector exposure without manual tracking.

## Getting Started

The fastest way to get running is Docker — one command builds the image, starts IB Gateway, prompts for your credentials, and SSH's you in:

```bash
git clone https://github.com/9600dev/mmr.git
cd mmr
./docker.sh -g
```

`./docker.sh -g` handles everything: builds the Docker image, prompts for your IB username/password/account, writes credentials to `.env` (gitignored), starts the IB Gateway sidecar + MMR container, and drops you into an SSH session. From there, run `./start_mmr.sh` to launch all services.

Gateway recovery starts automatically inside the gateway container. It checks
Java's native API and uses Docker's restart policy to recover a stalled login;
no host cron or macOS service is required. See [monitoring](docs/MONITORING.md#gateway-recovery).
Use `mmr verify` to check actual broker readiness.

```bash
# Once inside the container:
./start_mmr.sh              # Paper trading (default)
./start_mmr.sh --live        # Live trading
./start_mmr.sh --cli         # CLI only (services already running); launches nothing and leaves an existing trader.yaml
                             #   as it is (a first run - no ~/.config/mmr - still runs the setup wizard, which writes it)
```

### Other Docker Commands

```bash
./docker.sh -u    # Start containers
./docker.sh -d    # Stop containers
./docker.sh -s    # Sync code to running container
./docker.sh -e    # SSH into container
./docker.sh -l    # Tail logs
./docker.sh -c    # Clean images/volumes
./docker.sh -i    # IB Gateway only (for local dev)
```

### Local Install (No Docker)

```bash
pip install -e ".[test]"
./start_mmr.sh --setup       # Interactive wizard: IB connection, accounts, API keys
./start_mmr.sh               # Start services
```

On first run, `start_mmr.sh` auto-launches the setup wizard to configure IB Gateway host/port, account numbers, Massive.com API key, and trading mode. Re-run anytime with `./start_mmr.sh --setup`. The wizard rewrites the line of a key and never adds one: with no `trading_mode` line in the file it stops with status 1 before asking anything, and a key the file does not state takes no answer and is named in the summary. An answer is written exactly as typed, or asked for again with the reason when the line cannot hold it (a port must be a whole number from 1 to 65535); Enter at a key that has a value leaves its line as it was. On a first run, "Start services now? [Y/n]" starts the services only on Enter, `y` or `yes` (any case); `n` or `no` declines; any other answer is asked again. The wizard's trading-mode prompt accepts `paper` or `live` and nothing else: any other answer (`~` and `null` included) is asked again and nothing is written; when the input ends with the question open the wizard exits 1 with the file as it was. On a first run started with `--paper` or `--live` the prompt offers that mode; if the mode the wizard wrote is not the one the launcher would start (its flag, or paper with none), nothing is started, the exit status is 1 and both modes are named with the command for each. A `trader.yaml` that states no `trading_mode`, read with no `TRADING_MODE` set, is paper. Settings are saved to `~/.config/mmr/trader.yaml`.

### Requirements

- Python >= 3.12
- Interactive Brokers account with [IB Gateway](https://www.interactivebrokers.com/en/trading/ibgateway-stable.php) or TWS
- Market data subscriptions for target exchanges

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                      Claude Code / LLM Agent                        │
│  CLAUDE.md (context) + mmr CLI --json (tools)                       │
│  MONITOR → ANALYZE → PROPOSE → DIGEST → sleep → repeat              │
└────────────────────────────┬────────────────────────────────────────┘
                             │ Bash: mmr --json <command>
┌────────────────────────────▼────────────────────────────────────────┐
│                         mmr_cli / sdk.py                            │
│              80+ commands, JSON output, prompt_toolkit REPL         │
└──────┬──────────────────┬──────────────────┬────────────────────────┘
       │ ZMQ RPC          │ ZMQ RPC          │ ZMQ PubSub
       ▼                  ▼                  ▼
┌──────────────┐  ┌──────────────┐  ┌──────────────────────┐
│trader_service│  │ data_service │  │  strategy_service    │
│  port 42001  │  │  port 42003  │  │  port 42005          │
│              │  │              │  │                      │
│ IBAIORx ─────┼──┼──► IB Gateway│  │ Strategy runtime     │
│ Executioner  │  │  Massive.com │  │ RxPY pipelines       │
│ Portfolio    │  │  DuckDB      │  │ MessageBus (42006)   │
│ Risk Gate    │  │              │  │                      │
│ Book Subject │  │              │  │                      │
└──────────────┘  └──────────────┘  └──────────────────────┘
       │                                       │
       │          ┌──────────────┐             │
       └──────────┤  IB Gateway  ├─────────────┘
                  │  (ib_async)  │
                  └──────────────┘
```

### Services

| Service | Port | Role |
|---------|------|------|
| **trader_service** | 42001 (RPC), 42002 (PubSub) | Trading runtime — order execution, portfolio, market data streaming, risk gate. Detects IB Gateway upstream connectivity loss and exposes it via `status` |
| **data_service** | 42003 (RPC) | Historical data downloads (Massive.com + IB), DuckDB storage |
| **strategy_service** | 42005 (RPC), 42006 (MessageBus) | Loads and runs strategies, receives tick streams, emits signals. Reconciliation loop (30s) auto-detects new strategies and portfolio changes |
| **mmr_cli** | — | Interactive REPL or one-shot commands, connects to services via ZMQ |

### Messaging (ZeroMQ)

All inter-service communication uses ZeroMQ with msgpack serialization — no HTTP, no web frameworks. Three patterns:

- **RPC** (DEALER/ROUTER) — synchronous request/reply. CLI calls `trader_service` methods via `@rpcmethod` decorated handlers. `RPCClient[T]` uses `__getattr__` chaining so calls look like `client.rpc().place_order(...)`. Server-side exceptions are preserved across the wire — stdlib types reconstruct as themselves, custom types go through a caller-supplied `error_table`, and unknown types surface as `RPCError` that still carries the original type name and args.
- **PubSub** (PUB/SUB) — one-way broadcast of live ticker data. Topic filtering at the socket level, zero server-side bookkeeping. Ideal for high-frequency market data.
- **MessageBus** (DEALER/ROUTER with subscription tracking) — targeted routing for strategy signals. The server knows who subscribes to which topics and routes accordingly.

The msgpack `EXT_OBJECT` fallback uses dill, which can execute arbitrary Python on untrusted input. Set `MMR_DILL_STRICT=1` to refuse the fallback entirely, or call `set_dill_whitelist([Type1, Type2, ...])` to allow only specific classes.

### Storage (DuckDB)

Every query runs through a per-database lock that opens, executes, and closes the connection atomically (`execute_atomic`, or `execute(query, params, fetch='all'|'one'|'df'|'none')` for the common case). This lets multiple services share the same file without leaking connections or interleaving writes. Tables:

- **tick_data** — time-series OHLCV bars
- **object_store** — dill-serialized Python objects
- **event_store** — trading event audit trail (signals, orders, fills, rejections)
- **proposal_store** — trade proposals with enforced state-machine transitions (PENDING → APPROVED → EXECUTED; terminal states immutable)
- **position_groups** — named groups with allocation budgets

### Market Data

| Source | Coverage | Speed | Use Case |
|--------|----------|-------|----------|
| **Massive.com** (Polygon.io) | US equities | ~4s full scan | Primary for US — server-side indicators, batch snapshots, fundamentals, news with sentiment |
| **IB APIs** | International (ASX, TSE, SEHK, EU, etc.) | ~30-90s | Scanner, snapshots, reqHistoricalData. Falls back here for non-US markets |

Yahoo Finance is explicitly not used.

## Claude Code Integration

MMR is designed to be operated by [Claude Code](https://docs.anthropic.com/en/docs/claude-code) as an autonomous trading agent. The `CLAUDE.md` file provides Claude with complete platform context — architecture, all 80+ CLI commands, the propose/approve pipeline, risk management, and the LLM trading loop workflow. Claude interacts with MMR entirely through the `mmr` CLI with `--json` output via Bash.

### How It Works

Claude Code reads `CLAUDE.md` on startup, giving it full knowledge of the platform. It operates MMR by running CLI commands:

```bash
# Claude runs these via Bash tool
mmr --json portfolio-snapshot     # ~500 tokens — compact state
mmr --json portfolio-diff         # what changed since last check
mmr --json ideas momentum         # scan for opportunities
mmr --json propose AAPL BUY --market --confidence 0.7 --group tech \
  --reasoning "Strong momentum, RSI 65"
mmr --json portfolio-risk         # check risk before approving
mmr approve 42                    # execute the trade
```

No special SDK or helper library needed — Claude Code's Bash tool is the entire integration surface.

### Autonomous Trading Loop

The recommended workflow for autonomous trading follows a phased cycle:

```
MONITOR → ANALYZE → PROPOSE → DIGEST → (sleep) → repeat
```

**MONITOR** — `portfolio-snapshot` + `portfolio-diff`. If nothing moved (all positions unchanged), skip to DIGEST. ~500 tokens per cycle.

**ANALYZE** — `portfolio-risk` for warnings, `ideas` with rotating presets (momentum → mean-reversion → breakout → volatile → gap-down), `news` for held positions.

**PROPOSE** — `propose` with auto-sizing, group tagging, confidence scores, and reasoning. Never auto-executes — proposals wait for review.

**DIGEST** — save observations to Claude Code memory, sleep until next cycle.

The loop can be run using Claude Code's `/loop` command or by asking Claude to monitor on an interval. Claude can be interrupted at any time to approve/reject proposals, answer questions, or adjust strategy.

### Context Efficiency

Every command in the loop is designed for minimal token usage:

| Command | Tokens | Purpose |
|---------|--------|---------|
| `portfolio-snapshot` | ~500 | Total value, P&L, top movers |
| `portfolio-diff` | ~200-500 | Only what changed since last cycle |
| `portfolio-risk` | ~800 | HHI, warnings, group budgets |
| `session` | ~300 | Remaining capacity, sizing config |
| `ideas momentum` | ~1000 | Top 10 ranked opportunities |

Compare to `portfolio` which returns ~2000+ tokens of full position detail. The snapshot/diff commands exist specifically so the LLM can monitor efficiently without burning context.

## The Propose → Approve Pipeline

The LLM (or human) never places trades directly. Instead:

```bash
# 1. Create a proposal with reasoning
mmr propose AAPL BUY --market --confidence 0.7 --group tech \
  --reasoning "Strong momentum, RSI 65, above 200-day MA"

# 2. Review — check auto-computed sizing
mmr proposals show 42
# Shows: base $5K × 1.0 risk × 0.7 confidence × 0.85 ATR_adj = $2,975

# 3. Check risk impact
mmr portfolio-risk

# 4. Approve or reject
mmr approve 42
mmr reject 42 --reason "Group over budget"
```

Position sizing is automatic: `base_position × risk_multiplier × confidence_scale × ATR_volatility_adjustment`. Volatile stocks (high ATR%) get smaller positions; stable stocks get larger ones. Configured in `config_defaults/position_sizing.yaml`.

Proposal statuses follow a strict state machine: `PENDING → APPROVED | REJECTED | EXPIRED | FAILED`, then `APPROVED → EXECUTED | FAILED | REJECTED`. Terminal proposal rows are immutable: an executed or rejected proposal cannot be approved again. Broker submission, uncertain receipts and fills have their own reconciliation lifecycle. Illegal transitions raise `InvalidProposalTransition` instead of silently clobbering the row.

An `EXECUTED` proposal records submission, not broker acceptance or a fill. If receipt processing or persistence fails after placement begins, approval reports `UNKNOWN`; reconcile the same intent against durable broker evidence before retrying. See the [strategy execution contract](docs/STRATEGY_EXECUTION_CONTRACT.md).


## CLI Reference

The `mmr` CLI is an interactive REPL (via prompt_toolkit) or accepts one-shot commands. All commands support `--json` for machine-readable output.

### Portfolio & Account

```bash
portfolio                    # Positions with P&L
portfolio-snapshot           # Compact JSON (~500 tokens) — alias: psnap
portfolio-diff               # Delta since last snapshot — alias: pdiff
portfolio-risk               # Concentration, correlation, group budgets — alias: prisk
orders                       # Open orders
status                       # Service health + PnL
session                      # Sizing config, remaining capacity
```

### Trading

```bash
buy AMD --market --amount 100.0
buy EUR --sectype CASH --market --quantity 20000
sell AMD --market --quantity 10
cancel 123                   # Cancel order by ID
cancel-all                   # Cancel every working order this trader placed; names the ones it did not place
close 1                      # Close position by row number
```

### Proposals

```bash
propose AMD BUY --market --quantity 100 --bracket 180 150
propose AAPL BUY --limit 165 --amount 5000 --trailing-stop-pct 2.0
propose BHP BUY --market --confidence 0.7 --group mining --exchange ASX --currency AUD
proposals                    # List pending
proposals --all              # All statuses
proposals show 3             # Full detail
approve 3                    # Execute
reject 3 --reason "Thesis changed"
```

### Position Groups

```bash
group list                   # Groups with members + allocation %
group create mining --budget 20
group add mining BHP RIO FMG
group set mining --budget 25
group show mining
group remove mining BHP
group delete mining
```

### Scanning & Ideas

```bash
# US via Massive.com (~4s)
ideas                        # Momentum (default)
ideas gap-up                 # Gap-up preset
ideas mean-reversion         # Mean-reversion preset
ideas breakout               # Breakout preset
ideas volatile               # Volatile/scalping
ideas momentum --tickers AAPL MSFT AMD NVDA
ideas momentum --universe sp500
ideas momentum --fundamentals --news --detail

# International via IB (~30-90s)
ideas momentum --location STK.AU.ASX --tickers BHP CBA CSL
ideas gap-up --location STK.HK.SEHK --tickers 0700 0005

# IB scanner
scan                         # Top gainers (default)
scan losers / scan active / scan hot-volume
scan --instrument ETF --location STK.US

# Market movers
movers                       # Stock gainers
movers --market crypto --losers
```

### Market Data

```bash
resolve AMD                  # Symbol → conId
resolve EURUSD --sectype CASH
snapshot AMD                 # Price snapshot
depth AAPL                   # Level 2 + PNG chart
depth BHP --exchange ASX --currency AUD
depth AAPL --rows 10 --smart
listen AMD                   # Stream live ticks
watch                        # Live portfolio monitor
stream AAPL MSFT AMD         # Massive.com stream
stream EURUSD --feed forex --quotes
```

### Historical Data

```bash
history list                 # Downloaded data inventory
history massive --symbol AAPL --bar_size "1 day" --prev_days 30
history ib --symbol AAPL --bar_size "1 min" --prev_days 5
```

### Options

```bash
options expirations AAPL
options chain AAPL --expiration 2026-03-20 --type call
options chain AAPL -e 2026-03-20 --strike-min 200 --strike-max 250
options snapshot O:AAPL260320C00250000
options implied AAPL -e 2026-03-20
options buy AAPL -e 2026-03-20 -s 250 -r C -q 5 --market
```

### News & Fundamentals

```bash
news AAPL --detail           # Headlines + sentiment
movers                       # Market movers
```

### Forex

```bash
forex snapshot EURUSD
forex quote EUR USD
forex snapshot-all
forex movers / forex movers --losers
forex convert EUR USD 1000
```

### Universes

```bash
universe list                # All universes with counts
universe show sp500
universe create my_universe
universe add my_universe AAPL MSFT AMD
universe import my_universe symbols.csv
universe remove my_universe MSFT
universe remove my_universe BHP --conid N   # N = the listing's conId, when the ticker has two listings there
universe delete my_universe
```

### Strategies

```bash
strategies                   # List deployed strategies
strategies inspect           # AST scan of strategies/: classes, dispatch mode, tunable params
strategies enable my_strat
strategies disable my_strat
strategies reload            # Reload YAML config + re-subscribe instruments
```

### Portfolio Resizing

```bash
resize-positions --max-bound 500000          # Trim to $500K
resize-positions --min-bound 300000          # A grow: every row is shown DEFERRED and nothing is sent (use a reviewed proposal)
resize-positions --max-bound 500000 --dry-run
```

### Backtesting & Sweeps

```bash
# Discover what's backtest-able and what knobs exist (AST scan, no execution)
strategies inspect

# Single run — summary-only is the default (no multi-MB trade arrays in the response)
backtest -s strategies/keltner_breakout.py --class KeltnerBreakout --conids 756733 --days 365
backtest -s ... --param EMA_PERIOD=15 --param BAND_MULT=2.5   # override class attrs
backtest -s ... --params '{"EMA_PERIOD": 15, "BAND_MULT": 2.5}'  # JSON form

# Single-strategy parameter sweep — cartesian product, composite-score leaderboard
bt-sweep -s strategies/orb.py --class OpeningRangeBreakout --conids 756733 --days 365 \
     --grid '{"RANGE_MINUTES":[15,30,45],"VOLUME_MULT":[1.2,1.3,1.5]}'

# Declarative, cron-able nightly sweep (multi-strategy)
sweep run ~/mmr-sweeps/nightly.yaml --dry-run   # expand + estimate wall time
sweep run ~/mmr-sweeps/nightly.yaml             # kick off
sweep list                                      # history of past sweeps
sweep show 7                                    # leaderboard of sweep #7 + digest path

# Review results
backtests                                       # ranked by composite quality score
backtests --sweep 7                             # runs from a specific sweep
backtests confidence 42 43 44                   # compact PSR/t-test/CI for N runs
backtests show 42                               # full detail + statistical-confidence block
backtests archive 42 43                         # soft-delete; reversible via `unarchive`
```

Every run is persisted with its strategy source hash, params, conids, date range, 12+ summary metrics (return, Sharpe, Sortino, Calmar, profit factor, expectancy bps, max drawdown, time-in-market, etc.), the full trade list + equity curve, and — on `backtests show` / `confidence` — statistical-confidence tests (Probabilistic Sharpe Ratio, t-test, bootstrap CIs, P&L skew/kurtosis, Monte-Carlo losing-streak test) that answer *"is this edge real or noise?"* beyond what the headline metrics tell you.

Nightly sweeps drop a markdown digest to `~/.local/share/mmr/reports/sweep_<id>_<name>_<ts>.md` with strong-candidate leaderboards, risk flags (negative skew + fat tails), and pointers back into the CLI. Cron-compatible — `0 2 * * * mmr sweep run ~/mmr-sweeps/nightly.yaml` runs at 2am and you wake up to a verdict.

## Writing a Strategy

Subclass `Strategy` and implement `on_prices()`:

```python
from trader.trading.strategy import Strategy, Signal
from trader.objects import Action

class MyStrategy(Strategy):
    def on_prices(self, prices):
        # prices: DataFrame with open, high, low, close, volume, vwap (DatetimeIndex)
        if some_buy_condition(prices):
            return Signal(source_name=self.name, action=Action.BUY, probability=0.8)
        return None
```

Register in `config_defaults/strategy_runtime.yaml`:

```yaml
strategies:
  - name: my_strategy
    module: strategies/my_strategy.py  # must live under strategies_directory
    class_name: MyStrategy
    bar_size: "1 min"
    conids: [265598]  # Verify with: mmr resolve AAPL
    historical_days_prior: 5
```

Strategy paths must remain beneath `strategies_directory`, and configuration uses `yaml.safe_load`. Strategy construction and callbacks run in a spawned process with bounded work queues and deadlines. This contains callback failures; it is not an OS security sandbox. Strategy code retains the service user's filesystem and network privileges. See the [strategy execution contract](docs/STRATEGY_EXECUTION_CONTRACT.md) for worker, ownership and recovery limits.

## Risk Management

MMR has multiple layers of risk controls:

- **Risk Gate** (`risk_gate.py`) — pre-trade enforcement of max position size, daily loss limit, open order count, and signal rate limits via event store lookback
- **Position Sizing** (`position_sizing.py`) — ATR-inverse volatility adjustment, confidence scaling, liquidity checks (max 2% of ADV, spread penalty)
- **Portfolio Risk** (`portfolio_risk.py`) — gross + signed exposure breakdown (`gross_exposure_pct`, `net_exposure_pct`, `long_exposure_pct`, `short_exposure_pct`), HHI concentration on gross weights, position warnings (>10% warning, >15% critical), group budget compliance, and direction-aware correlation cluster detection (a correlated long/short pair nets to zero and correctly fires no cluster warning; a stacked long/long cluster fires at >30% combined net exposure). The summary explicitly notes "hedged" when gross and |net| diverge.
- **Trading Filter** (`trading_filter.py`) — symbol/exchange denylist and allowlist enforcement
- **Position Groups** (`position_groups.py`) — named groups with allocation budgets (e.g. "mining" at 20% max)
- **Proposal State Machine** — terminal states (`EXECUTED`, `REJECTED`, `EXPIRED`, `FAILED`) are immutable; re-approving an executed proposal or resurrecting a rejected one raises `InvalidProposalTransition`
- **Bracket Order Transactionality** — `BRACKET` exits are all-or-nothing: entry is staged with `transmit=False`, TP and SL are placed before SL's `transmit=True` flushes the whole bundle. If any leg fails, earlier staged legs are cancelled before any market exposure exists.

## Configuration

User configs live in `~/.config/mmr/` (auto-copied from `config_defaults/` on first run):

| File | Purpose |
|------|---------|
| `trader.yaml` | IB connection, DuckDB path, ZMQ ports |
| `position_sizing.yaml` | Base size, risk level, ATR params, hard limits |
| `trading_filters.yaml` | Symbol/exchange denylist and allowlist |
| `strategy_runtime.yaml` | Strategy definitions (module, class, conids, bar_size) |
| `pycron.yaml` | Service scheduling and auto-restart |
| `logging.yaml` | Rich console + rotating file handlers |

Environment variables override config values (uppercased parameter name). The `TRADER_CONFIG` env var overrides the config file path.

### IB Gateway Container Settings

The IB Gateway container (`ghcr.io/gnzsnz/ib-gateway`) is configured via environment variables in `docker-compose.yml` and `.env`:

| Variable | Default | Purpose |
|----------|---------|---------|
| `TWS_SETTINGS_PATH` | `/home/ibgateway/tws_settings` | Persist runtime settings (auto-restart state, sessions) to a bind mount without overwriting Jts template files |
| `BYPASS_WARNING` | `yes` | Auto-dismiss precaution dialogs that IBC can't handle (e.g. "restart now?" prompt) |
| `SAVE_TWS_SETTINGS` | `"08:00 17:00"` | Periodic settings saves — without this, settings only persist on clean shutdown |
| `AUTO_RESTART_TIME` | `11:59 PM` | IB Gateway daily restart time (avoids 2FA re-authentication) |
| `VNC_SERVER_PASSWORD` | (from `.env`) | VNC password for gateway GUI access at `vnc://localhost:5901` |

See the [ib-gateway-docker README](https://github.com/gnzsnz/ib-gateway-docker) for the full list of environment variables.

## Project Structure

```
mmr/
├── trader/                        # Core library
│   ├── trader_service.py          # Trading runtime entry point
│   ├── strategy_service.py        # Strategy runtime entry point
│   ├── data_service.py            # Data service entry point
│   ├── mmr_cli.py                 # CLI REPL (80+ commands)
│   ├── sdk.py                     # ZMQ RPC client wrapper
│   ├── container.py               # DI container
│   ├── config.py                  # Typed config dataclasses
│   ├── objects.py                 # Domain enums (Action, BarSize, etc.)
│   ├── common/                    # Logging, helpers, RxPY utilities
│   ├── data/                      # DuckDB stores, universe, market data
│   ├── listeners/                 # IB + Massive.com data adapters
│   ├── messaging/                 # ZMQ RPC, PubSub, MessageBus
│   ├── trading/                   # Runtime, executioner, risk, sizing, proposals
│   ├── strategy/                  # Strategy runtime
│   ├── simulation/                # Backtester + statistical-confidence tests + lookahead checker
│   └── tools/                     # Idea scanner, depth chart, options chain
├── strategies/                    # User strategy implementations
├── config_defaults/                       # Bundled defaults
├── skills/                        # Claude skills (mmr, mmr-loop, news)
├── CLAUDE.md                      # Claude Code context (architecture, commands, workflows)
├── tests/                         # Unit, property, invariant and integration tests
├── docker-compose.yml             # IB Gateway + MMR containers
├── Dockerfile                     # Debian bookworm + Python venv
├── docker.sh                      # Docker/Podman build helper
├── start_mmr.sh                   # Service startup (tmux + health checks)
└── pyproject.toml                 # Package config + 58 dependencies
```

## Git credential protection

Install the local hooks once per clone after `uv sync`:

```bash
uv run python scripts/install_git_hooks.py
```

`.env` and `.env.*` files are ignored at every directory level; `.env.example`
is allowed for placeholders. The commit hook checks the entire staged index,
including files added with `git add -f`. The push hook checks the full history
of every branch or commit tag being pushed, including files added and later
deleted or renamed. A historical rejection requires removing the file from the
affected commits; deleting it in the latest commit is insufficient. The guards
read filenames only and never print credential values.

The installer preserves the existing invariant and type gates and refuses to
overwrite an unrelated push hook. These are local protections: hooks must be
installed in each clone and can be bypassed with `--no-verify`. They do not scan
for credentials copied into other filenames or into `.env.example`.

## Testing

The suite includes unit, property, invariant and integration tests. Trading tests use temporary DuckDB/SQLite stores and modeled broker callbacks or local RPC peers; they do not require an IB session. With the test dependencies installed, run:

```bash
python -m pytest tests/ --timeout=60 -q --ignore=tests/test_ibrx_async.py
```

`test_ibrx_async.py` has long-lived mocked tasks that are documented as flaky when combined with the full suite. Run it separately with `python -m pytest tests/test_ibrx_async.py --timeout=60 -q`. Test counts, timings, exclusions and source-bound validation results are recorded in the [remediation report](docs/REMEDIATION_2026-09-08.md). Docker and paper-broker replay are separate checks.

Coverage highlights:

- **Core logic:** `test_backtester*`, `test_backtest_stats`, `test_backtest_params`, `test_backtest_store`, `test_sweep`, `test_position_sizing`, `test_portfolio_risk`, `test_risk_gate`, `test_idea_scanner`
- **Stores:** `test_duckdb_store` (including concurrent-writer), `test_event_store`, `test_proposal_store` (state machine), `test_position_groups`
- **Messaging:** `test_clientserver_rpc` (error-type preservation, dill policy, threaded round-trip)
- **Runtime:** `test_trading_runtime` (PnL race, portfolio routing, bracket rollback), `test_executioner` (filter + gate rejection paths), `test_strategy_runtime_reconcile` (sandbox, `yaml.safe_load`, partial-write mtime recovery)
- **Integration:** `test_propose_approve_integration` (end-to-end propose → approve → execute, plus failure paths)
- **Correctness:** `test_backtester.py::test_no_lookahead_fill_at_next_bar_open` hand-crafts bars that prove fills come from bar `t+1`'s open, not bar `t`'s close

## Dependencies

Core: `ib_async`, `duckdb`, `pyzmq`, `msgpack`, `reactivex`, `pandas`, `numpy`, `pyarrow`, `rich`, `massive` (Polygon.io), `scikit-learn`, `vectorbt`, `exchange-calendars`, `matplotlib`

Full list in `pyproject.toml`. Install with `pip install -e .`

## License

Fair-code: Apache 2.0 with Commons Clause.
