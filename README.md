<p align="center">
  <img src="docs/pokerrobots.png" alt="MMR - Make Me Rich: robots playing poker around a table, a candlestick chart laid out on the felt" width="100%">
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

MMR is a Python trading platform built to be operated by both humans and LLMs. It connects to Interactive Brokers through [ib_async](https://github.com/ib-api-reloaded/ib_async), uses ZeroMQ between its services and DuckDB for storage (with SQLite journals for order state), and exposes every operation as a CLI command that can answer in JSON - which makes it a natural fit for an LLM agent sitting in a loop:

```bash
mmr --json portfolio-snapshot      # where the book stands
mmr --json propose AAPL BUY --currency USD --market --confidence 0.7 --reasoning "Strong momentum, RSI 65"
mmr proposals show 42              # what approval would send, kept apart from what the proposer wrote
mmr approve 42                     # send it: trading filter, risk gate, one placement chokepoint
```

It does three jobs. It **trades**: direct orders, a propose -> review -> approve pipeline with automatic position sizing, and strategies that execute their own signals once they have passed a gauntlet. It **researches**: historical data, backtests, parameter sweeps, walk-forward runs, and the statistics that say how much of a result came from searching. And it **watches itself**: a pulse line every 30 seconds, `mmr verify` after every restart, a reconcile report against the broker.

It places real orders, and much of its code was written by LLMs under a person's direction ([the verification tutorial](docs/VERIFICATION_TUTORIAL.md) is about exactly that way of working). So this page spends as much space on why you might trust the order path as on how to start it.

> **Status, 2026-12-20**
>
> - **Paper.** MMR runs day to day on an Interactive Brokers **paper** account (this code since 2026-12-19). Every broker measurement on this page was taken there; none was taken on a live account.
> - **Verified, within stated limits.** The order path - everything between a signal or a command and an order at the broker - was verified and repaired in December 2026. At commit `32b84941`: 1,137 test files and 91,459 tests; 85.1% of the lines and 80.8% of the branches of `trader/` executed by them (96.8% and 96.5% of `trader/trading/`); and every sequence of a stated set of caller actions and broker events, up to three steps deep, driven through the real order path against a simulated gateway. 650 of those tests are strict expected failures: each pins a known defect that is **not** fixed. See [How this is verified](#how-this-is-verified). It is bounded evidence, not a proof, and [what it does not show](#what-this-does-not-show) is part of the answer.
> - **Since then** (to 2026-12-25): [triggers](docs/TRIGGERS.md) that call an LLM, `glance` and `recent`, scans of whole markets outside the US, futures and options at the command line, prices quoted in pence and cents, and openings in a currency the account holds none of. Every release passed the whole suite and the execution model's gate tier; the last one before this page ran about 95,000 tests in 1,236 files. The figures above were not taken again.
> - **No claim about returns.** Nothing here says a strategy makes money. The project's own [research log](docs/RESEARCH_LOG.md) says that none it has tested has a surviving positive result.

**Contents:** [Why LLM-native](#why-llm-native) · [Getting started](#getting-started) · [How this is verified](#how-this-is-verified) · [The propose -> approve pipeline](#the-propose--approve-pipeline) · [Safety model](#safety-model) · [Architecture](#architecture) · [Operating it with an LLM](#operating-it-with-an-llm) · [CLI reference](#cli-reference) · [Evaluating a strategy](#evaluating-a-strategy) · [Writing a strategy](#writing-a-strategy) · [Configuration](#configuration) · [Project structure](#project-structure) · [Git hooks](#git-hooks) · [Testing](#testing) · [Documentation map](#documentation-map)

## Why LLM-Native?

Most trading platforms are built for humans staring at charts. MMR is built for an LLM sitting in a loop:

- **Propose → Review → Approve pipeline** - the LLM creates proposals with a confidence score and its reasoning, reviews the auto-computed position size, checks portfolio risk, then approves or rejects. A human can review pending proposals at any time. With the shipped defaults this is a workflow, not a wall: `buy` and `sell` still place orders directly. Three settings make it a rule - see [what enforces it](#what-enforces-the-pipeline).
- **Every command returns JSON** (`--json` flag) - structured data the LLM can parse without scraping tables.
- **ATR-inverse position sizing** - the LLM does not need to reason about how much to buy. Volatile stocks automatically get smaller positions; stable stocks get larger ones. The sizing pipeline: `base × risk_multiplier × confidence × ATR_volatility_adjustment`.
- **Portfolio snapshots and diffs** - compact state summaries designed for a context window. The LLM calls `portfolio-snapshot` every cycle and `portfolio-diff` to see what changed; if nothing moved, it skips analysis entirely.
- **Risk reports before and after** - `portfolio-risk` returns concentration (HHI), group budget compliance, correlation clusters and plain-English warnings. Run it before proposing to catch existing issues; run it after to catch issues the new trade would create.
- **Triggers instead of polling** - the LLM says what it wants to be told ("AAPL above 200", "a signal of `orb_*` and then a fill within 10 minutes", "a holding loses 5%"), with the question and the data to attach, and `mmr triggers wait` blocks until it happens. What becomes of signals that arrive while it is busy is its own choice, per trigger ([docs/TRIGGERS.md](docs/TRIGGERS.md)).
- **Position groups with budgets** - tag trades into named groups (for example "mining" at 20% max allocation) so the LLM can manage sector exposure without manual tracking.

## Getting Started

One script at the root starts, stops and inspects MMR: `./run.sh`. Typed alone it starts nothing: it lists every command and option. There are three ways to run, and the first is the one to begin with.

```bash
git clone https://github.com/9600dev/mmr.git
cd mmr
./run.sh start           # 1. everything in Docker (or Podman; the script detects which you have)
./run.sh --no-docker     # 2. nothing in a container: the services here, beside your own TWS / IB Gateway
./run.sh --hybrid        # 3. the services here, IB Gateway in a container (the developer's mode)
./run.sh doctor          # what each of the three needs on this machine, and what is missing
```

### 1. Everything in Docker: `./run.sh start`

`./run.sh start` does everything, in this order:

1. on the first run asks for the trading mode (paper is the default), your IB username, password, the account number of that mode (`DU...` for paper, `U...` for live: a number that does not fit the mode is not taken), timezone and a VNC password, and writes them to `.env` (gitignored, mode 600). An `.env` that is already there is checked the same way before anything is built or stopped;
2. pulls the IB Gateway image, and builds the MMR image if there is none;
3. starts two containers: IB Gateway, and MMR with its services already running inside it, in the mode `.env` names;
4. waits until the MMR container reports healthy;
5. runs `mmr verify` - from the host when `uv` is installed there, otherwise inside the container - and prints the result. It exits non-zero if the stack did not come up trade-ready. When trader_service refuses the account it was given, the wait ends at once and its reason is printed: correct `IB_ACCOUNT` in `.env`, then `./run.sh stop && ./run.sh start` (`.env` is read when the containers are created).

It does not drop you into a shell, and there is nothing to start by hand: the container's entrypoint launches the services. A stack that is already running is left exactly as it is and verified; `./run.sh restart` rebuilds the image and recreates both containers. In Docker the trading mode is `TRADING_MODE` in `.env`, read when the containers are created: `./run.sh --live` here is refused with the way to change it, not ignored. Use the CLI from the host - the service ports are mapped to 127.0.0.1 - or from a shell in the container:

```bash
uv sync                      # once, on the host: the CLI's own environment
uv run mmr status            # service health, IB link, configuration findings
uv run mmr verify            # trade-readiness, with a live round trip to IB; exits non-zero on FAIL
uv run mmr portfolio         # positions with P&L
uv run mmr universe add mine AAPL NVDA --currency USD   # a fresh install knows no instruments: this says which listing AAPL is
uv run mmr                   # the interactive REPL; its prompt says which kind of account it is on: [paper] mmr>
./run.sh shell               # or: a shell inside the MMR container, where `mmr` is on the PATH
```

The web dashboard (account, positions, strategies, proposals with approve / reject buttons) is at `http://127.0.0.1:7424`; the gateway's own GUI is at `vnc://localhost:5901`. From there, the [propose -> approve pipeline](#the-propose--approve-pipeline) is how a trade is made, and the [CLI reference](#cli-reference) lists the rest.

### 2. No Docker: `./run.sh --no-docker`

Nothing of MMR runs in a container, and `run.sh` never calls docker or podman in this mode. The three Python services run on this machine, in this terminal, and use an IB Gateway or TWS that you start yourself:

```bash
./run.sh --no-docker             # Paper trading (the default)
./run.sh --no-docker --live      # Live trading - read "Before real money" first
./run.sh cli                     # In a second terminal: check the services, open the interactive CLI
./run.sh stop --no-docker        # Stop the services (or Ctrl-C in their terminal)
```

It deals with the dependencies first: `uv` must be there (if it is not, it says how to install it and, on a terminal, offers to run the official installer - default No; `--yes` accepts; nothing is ever installed silently), and then `uv sync --inexact` installs the Python packages and the Python version the project pins (what is missing is installed; nothing already in the environment is removed). Then it looks for your gateway at the host and port `trader.yaml` states (`ib_server_address`, and `ib_paper_port` or `ib_live_port`). If nothing is listening there it starts no service and says what to do: start TWS or IB Gateway, log in, and enable its API (Configure > Settings > API > Settings > "Enable ActiveX and Socket Clients"). The socket port is 7497 (paper) or 7496 (live) in TWS, and 4002 (paper) or 4001 (live) in a standalone IB Gateway; tell MMR which with `./run.sh setup`.

### 3. Hybrid: `./run.sh --hybrid`

For day-to-day development the three Python services run on the host and only IB Gateway runs in a container:

```bash
./run.sh --hybrid            # Paper trading (default). Starts the gateway container if nothing is listening on its port
./run.sh cli                 # In a second terminal: check the services, open the interactive CLI
./run.sh --hybrid --live     # Live trading - read "Before real money" first
./run.sh setup               # Run the setup wizard, then exit
./run.sh restart --hybrid    # Clean restart of the services and the gateway container
./run.sh stop --hybrid       # Stop the services; the gateway container is left running (./run.sh stop takes it down too)
```

This needs `uv`, and Docker or Podman unless an IB Gateway or TWS is already listening.

**Moving from Docker to services on this machine.** Once the Docker stack has run on a machine, its databases are in the container's volume and `./docker.sh` leaves a marker beside the host-side files (`~/.local/share/mmr/data/.db_in_container_volume`). Beside that marker every service started on the host refuses its database and stops - on purpose: the host-side files are not the live ones. So `./run.sh --hybrid`, `./run.sh --no-docker` and their `restart` refuse beside the marker before anything is installed, stopped or taken down, and name the two ways out: delete it once the Docker stack is no longer used on this machine, or set `MMR_ALLOW_HOST_DB=1` to run on the separate host-side databases. `./run.sh doctor --hybrid` (or `--no-docker`) says the same without starting anything. `./run.sh restart --no-docker` and `./run.sh --no-docker` both refuse while the Docker stack's services still answer on this machine's ports: `./run.sh stop` first.

### The commands

| Command | What it does |
|---------|--------------|
| `./run.sh` | Lists every command and option; starts nothing |
| `./run.sh start` | Start MMR: in Docker, or with `--no-docker` / `--hybrid` on this machine |
| `./run.sh stop` | Stop what start started: the services on this machine and the Docker stack (with `--no-docker` / `--hybrid`: the services only) |
| `./run.sh restart` | A clean restart (Docker: rebuild, recreate, verify; on the host, type `--live` / `--config` again) |
| `./run.sh status` | What is running and where: the services' launcher, the service ports, the gateway port, the containers |
| `./run.sh cli` | The interactive CLI, once the services are up (any mode) |
| `./run.sh setup` | The setup wizard only |
| `./run.sh doctor` | What each way of running needs, what is missing and how to get it; changes nothing |
| `./run.sh logs` / `shell` / `backup [name]` / `sync` | Docker: follow the logs, a shell in the MMR container, snapshot the databases, copy the code into the running container |

Options: `--paper` / `--live` / `--config PATH` (the host modes; handed to the services' launcher as typed), `--news` (also bring up the news scraper stack), `--yes` (accept the uv installer). The services themselves are started and supervised by `scripts/start_services.sh` - the script that was `start_mmr.sh` at the root until 2026-12-20 - which `run.sh` calls for the host modes and the container runs at its start; it will not start a second set of services beside a running one.

### The setup wizard

On a first run of a host mode (no `~/.config/mmr` yet) a setup wizard asks for the IB Gateway host and ports, the paper and live account numbers, the Massive.com API key, the database path and the trading mode, and saves them to `~/.config/mmr/trader.yaml`. `--paper` and `--live` are for services on the host; in the container the mode comes from `TRADING_MODE` in `.env`.

<details>
<summary>The setup wizard, in detail</summary>

Re-run it anytime with `./run.sh setup`. The wizard rewrites the line of a key and never adds one: with no `trading_mode` line in the file it stops with status 1 before asking anything, and a key the file does not state takes no answer and is named in the summary. An answer is written exactly as typed, or asked for again with the reason when the line cannot hold it (a port must be a whole number from 1 to 65535); Enter at a key that has a value leaves its line as it was. On a first run, "Start services now? [Y/n]" starts the services only on Enter, `y` or `yes` (any case); `n` or `no` declines; any other answer is asked again. The wizard's trading-mode prompt accepts `paper` or `live` and nothing else: any other answer (`~` and `null` included) is asked again and nothing is written; when the input ends with the question open the wizard exits 1 with the file as it was. On a first run started with `--paper` or `--live` the prompt offers that mode; if the mode the wizard wrote is not the one the launcher would start (its flag, or paper with none), nothing is started, the exit status is 1 and both modes are named with the command for each. A `trader.yaml` that states no `trading_mode`, read with no `TRADING_MODE` set, is paper. `./run.sh cli` launches no service and leaves an existing `trader.yaml` as it is (a first run - no `~/.config/mmr` - still runs the wizard, which writes it).

</details>

### Other Docker Commands

`run.sh` hands everything that touches a container to `docker.sh`, which still takes its own flags:

```bash
./docker.sh -b            # Build the MMR image only
./docker.sh -u            # Start the containers (a stack that is already running is left untouched)
./docker.sh --start       # What ./run.sh start runs: up without a rebuild, wait for healthy, mmr verify
./docker.sh -g            # Rebuild, recreate, wait for healthy, mmr verify (what ./run.sh restart runs)
./docker.sh -d            # Stop and remove the containers
./docker.sh -e            # Shell into the running MMR container
./docker.sh -l            # Tail logs from both containers
./docker.sh -s            # Sync code into the running MMR container
./docker.sh -a            # Sync untracked files too (never .env, secrets, .git, .venv)
./docker.sh -r            # Restart the IB Gateway container (a running MMR container is recreated with it)
./docker.sh -i            # IB Gateway only (for running the services on the host)
./docker.sh -B            # Back up the DuckDB files from their volume to the host; briefly stops the MMR container (optionally: -B some_name)
./docker.sh -n            # Bring up the news scraper stack (a sibling repository; used by the news skill)
./docker.sh -c            # Remove images and containers; the database volume SURVIVES
./docker.sh -f            # Force clean: also the build cache, host data and the database volume (asks you to type DELETE)
```

The live DuckDB files are in a Docker named volume, not in a host directory. A database-backed `mmr` command typed on the host (`proposals`, `backtests`, `data ...`) is therefore re-run inside the container automatically; if the container is not running it refuses instead of quietly reading an empty host-side file.

### Before real money

- **A mode that nothing names is paper.** A `trader.yaml` with no `trading_mode`, read with no `TRADING_MODE` in the environment, resolves to the paper account and the paper port. Real money is never selected by omission.
- **The account is pinned.** `trader_service` refuses to start on an IB login that does not manage the configured account, judges the login again at every reconnect, and on a login that does not manage the account refuses every opening.
- **Direct orders are allowed by default.** Set `require_proposal_approval: true` in `trader.yaml` if nothing should open a position without an approved proposal.
- **Live auto-execution needs two switches**: `trading_mode: live` *and* `MMR_AUTO_EXECUTE_LIVE=1`. With only the first, a strategy's opening orders are refused and logged; its exits are never gated.
- **A strategy that may place orders needs a gauntlet PASS** for the exact SHA-256 of its source file ("no hash, no live"): see [Auto-execution](#auto-execution).
- **After any restart run `mmr verify`.** A container that reads "Up" is not the same as a stack that can trade; `verify` asks IB a live question instead of reading cached status flags.
- **Two known limits are worth reading before the first order.** For a moment after a fill the next order can be judged on the position as it was before the fill (the [example](#one-example-end-to-end) below), and a `close` asked in the first moments of a connection, on a halted or stale quote, can be refused once. Both are described under "KNOWN LIMIT" in [docs/BEHAVIOUR.md](docs/BEHAVIOUR.md).
- **Everything on this page was measured on a paper account.** Read [what this does not show](#what-this-does-not-show) first.

### Gateway recovery

A watchdog inside the gateway container restarts the container, through Docker's restart policy, in two cases: the gateway's native API port refuses connections on three consecutive checks; or the port is open but `trader_service` has stated for ten minutes that the gateway is logged out of IBKR. The second trigger restarts a paper gateway by default; a live gateway only reports until `MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1` is set in `.env`. No host cron or macOS service is required. See [monitoring](docs/MONITORING.md#gateway-recovery).

### Requirements

- Docker or Podman for the whole stack (`./run.sh start`) or for the IB Gateway container (`./run.sh --hybrid`); neither is needed with `./run.sh --no-docker`
- [uv](https://docs.astral.sh/uv/) for the services and the CLI on the host - it installs Python >= 3.12 and the locked packages. `./run.sh doctor` says what is missing
- An Interactive Brokers account. IB Gateway or TWS must be 10.51 or newer - `ib_async` 3 refuses anything older; the compose file pins gateway 10.53.1b
- Market data subscriptions for the exchanges you trade
- Optional: API keys for [TwelveData](https://twelvedata.com) and Massive.com (Polygon.io) for US market data, set in `trader.yaml` or as `TWELVEDATA_API_KEY` / `MASSIVE_API_KEY`

## How this is verified

**The order path** is everything between a strategy's signal or an operator's command and an order at the broker. From 2026-12-10 to 2026-12-19 it was put to one question: ***if a decision on this path were inverted or removed, would a test fail?*** At the start the answer was "weakly or not at all" for 667 of the 1,729 decisions graded, on the path and in the code around it (38.6%). The defects found were numbered, pinned by tests and repaired in part, and the tests that now hold the path were written. This section says what holds it today, how big each layer is, what the tests cover, what has been seen against a real gateway and - with the same weight - [what none of it shows](#what-this-does-not-show).

What "weakly" meant, concretely: written inline in the placement code, the rule that decides whether a gate record authorises an opening could lose its "could not be read" case and still pass 1,205 tests; the rule that adds up what working exits can still sell could have "sum" replaced by "largest" - 130 shares working against 100 held - and pass 717. Both are now small modules of their own, with contracts and with properties that name the harm.

The summary is [docs/VERIFICATION_2026-12.md](docs/VERIFICATION_2026-12.md); the record of every repair, and of everything still open, is [docs/REMEDIATION_2026-12.md](docs/REMEDIATION_2026-12.md).

> **Read it with its limits.** This is bounded evidence, not a proof. 650 tests are strict expected failures, each pinning a known defect that is not fixed. Everything was measured on a paper account. Several gates have not been re-run, and one cannot run today. There is no CI. And none of it says a strategy makes money. The full list is under [What this does not show](#what-this-does-not-show).

### The rule

> **An order that opens exposure may be refused. An order that reduces a position is never refused, shrunk or delayed by a gate - and no repair may make it so.**

An opening must pass every gate, and a gate whose input cannot be read (daily P&L, a usable quote, the position itself) refuses it. An exit faces none of them: refusing a stop or a close is worse than any limit it would breach. Two things the rule does not say, so that it is not read as more than it is:

- **An exit can still wait for capacity.** Working exits may never add up to more than the position, so a new exit replaces the caller's own stop, or is cut down or deferred behind orders it may not cancel, and the reply says which. A malformed order is refused whatever it is: a SELL of NaN shares reduces nothing.
- **Every December repair was held to the rule by comparison**: it could refuse or report more for an opening, and its exits were compared, order by order, with the tree before it. Where a repair did change an exit, it was taken out again, is pinned against itself, or was accepted by the project owner in a sentence the record quotes.

### The layers

Counts are of commit `32b84941`, taken on 2026-12-20.

| Layer | What it holds | Size | Run it |
|---|---|---|---|
| **Types and one placement chokepoint** | Every order reaches the broker through one function. It refuses an opening that carries no passing gate record, and a malformed order of any kind. The `ty` gate holds the order kernel at zero type diagnostics and fails on a new one. | Kernel scope: 75 files (44,070 lines), 0 diagnostics. Advisory scope: 47 files, 84 diagnostics against a recorded baseline of 87 | `uv run python scripts/ty_gate.py` |
| **The specification** ([`tests/invariants/`](tests/invariants/README.md)) | Properties that name a harm, not a mechanism: an exit oversells the position, an opening goes out unauthorised, a gate fails open. Human-owned: it may be added to, never weakened to make code pass. | 98 test files, 13,434 tests; 713 of the suite's 1,059 Hypothesis `@given` functions | `uv run python -m pytest tests/invariants/ -q --timeout=120` |
| **Contracts and symbolic execution** | `deal` pre- and postconditions on the pure decisions (order math, exit classification, order splitting, gate evidence, reduction capacity ...). They run on every call, in production too, and CrossHair searches each for an input that breaks it. | 159 contracted functions in 54 modules; 152 are CrossHair targets | `uv run python scripts/crosshair_check.py` |
| **Mutation testing** | Verifies the verifier: change the code one operator at a time and require a test to fail. | 72 modules in scope; 23 have a recorded floor, between 0.82 and 1.0 | `scripts/run_mutation.sh all` (cannot complete today: see the limits) |
| **Exit differentials** | A repair's exits, sent through the real stack and compared - order by order, cancel by cancel - with a column recorded on the tree before the repair. A cell that differs must be listed with the sentence that accepts it. | 156 test files named for exits (9,196 tests); 25 are differentials by name (2,019 tests) | part of the suite |
| **State machines and real-stack harnesses** | Hypothesis state machines drive real components - the `AutoExecutor` with its stores, the reconnect driver, the order journal - through generated event sequences. Harnesses run a real `ib_async` on protobuf frames with only the broker's socket replaced, the real `Trader` against a gateway that can refuse, time out and drop, and the launcher scripts in a scratch home. | 23 test files hold a Hypothesis state machine | part of the suite |
| **The execution model** | The order path as a whole: *every* short sequence of caller actions and broker events, judged at the broker's socket (next section). | The gate (tier 2): 15,940 sequences in 121 scenarios, up to three steps deep | `scripts/run_execution_model.sh` |
| **The whole suite** | The pytest suite: the specification, the differentials, the state machines and harnesses, the model's first tier, and the tests of everything else. The type gate, CrossHair, mutation and the model's deeper tiers are separate runs. | 1,137 test files, 91,459 tests; 595,568 lines of tests for 109,247 lines under `trader/` | see [Run the gates](#run-the-gates) |

The verification summary grades its answer four ways: **no counterexample found within a time budget** (the pure decisions, by contract and CrossHair - which is not the same as none existing), **tested** (what composes them, on the real stack with only the broker's socket replaced), **only pinned** (known defects, below) and **not covered** (the limits, below).

<details>
<summary>Check the counts yourself</summary>

```bash
git ls-files tests | grep -E '(^|/)test_[^/]*\.py$' | wc -l                      # test files: 1,137
git ls-files tests/invariants | grep -E '(^|/)test_[^/]*\.py$' | wc -l           # in the specification: 98
uv run python -m pytest tests/ --collect-only -q --ignore=tests/test_ibrx_async.py | tail -1   # 91459/91547 tests collected (88 deselected)
git grep -n -E '^[[:space:]]*@given' -- 'tests/*.py' | wc -l                     # @given functions: 1,059
git grep -l RuleBasedStateMachine -- 'tests/*.py' | wc -l                        # files with a state machine: 23
git ls-files tests | grep -E '(^|/)test_[^/]*(exits|exit_differential)[^/]*\.py$' | wc -l   # test files named for exits: 156
uv run python scripts/ty_gate.py                                                 # the type gate's diagnostics per scope
uv run python scripts/execution_reach.py static                                  # the reach ledger: 589 of 1118 branches
```

The 88 deselected tests are the execution model's deeper soak walks, which do not run at the default tier.

</details>

Two more things about that table:

- **The suite is kept off a running stack.** `tests/conftest.py` installs seven session guards before any `trader` import - among them a redirected log directory, a scratch configuration directory, the live RPC ports refused, and `docker` / `podman` replaced by stubs that fail the session if anything calls them. Databases are temporary, and no test needs an IB connection.
- **The last whole run without a failure** was on 2026-12-19 (commit `5e115499`): 90,803 passed, 2 skipped, 650 expected failures, in eight processes and 47.6 minutes. A second run that day (`81570c56`) had 2 failures - both rows of one test that bounds a conversion at 100 ms of real time - and that file passed when run alone.

### The execution model, in six lines

1. Production's own SDK, RPC handlers, `Trader`, executioner, risk gate, journals and `ib_async` run for real; only the socket, the broker, the clock and the ZMQ transport are the harness's.
2. **Every** sequence of a stated alphabet of caller actions and broker events is driven to a stated depth, nothing sampled: 15,940 sequences at the gate tier.
3. Each step is judged at the broker's socket by a specification (19 rules, 52 clauses) that imports none of the code it judges.
4. A kill matrix shows that the judge can fail: 81 rows - 71 seeded defects that the rule naming their harm must catch, 6 declared gaps where the harness does not name the defect, 4 controls.
5. A reach ledger says what is never touched: the exploration takes 589 of the 1,118 branches of the ten placement functions, and each of the other 529 has a signed line saying what it needs or why it is out of scope.
6. GREEN is the model's own tally, not pytest's exit code: on 2026-12-19 the gate tier was 668 tests, 611 passed and 57 failed exactly as pinned.

A green run still carries the pinned findings: places where the order path is known to leave the specification. The manual is [docs/EXECUTION_MODEL.md](docs/EXECUTION_MODEL.md); read its section 2, "What it cannot show", before quoting a green run to anyone.

### Test coverage

Line and branch coverage of `trader/` by the whole suite, measured on 2026-12-20 at commit `32b84941` (the suite run in six processes, the results combined).

| | Statements | Lines executed | Branches executed |
|---|---:|---:|---:|
| All of `trader/` (181 files) | 49,994 | **85.1%** | **80.8%** |
| The order path (`trader/trading/`, `trader/strategy/`, `trader/messaging/`, `trader/rebalance/` and 16 named files) | 37,146 | **86.7%** | **82.8%** |
| `trader/trading/` - the order kernel and the `Trader` | 11,512 | **96.8%** | **96.5%** |
| `trader/strategy/` - the strategy runtime and the AutoExecutor | 6,714 | 94.5% | 93.7% |
| `trader/messaging/` - RPC, PubSub, the RPC handlers | 1,817 | 91.1% | 82.9% |
| `trader/sdk.py` - the client behind the CLI | 3,018 | 81.5% | 75.6% |
| `trader/mmr_cli.py` (its subprocess runs are not counted) | 9,504 | 65.2% | 59.2% |
| `trader/listeners/` - the IB and vendor adapters | 1,990 | 66.9% | 64.9% |
| `trader/tools/` | 2,043 | 60.3% | 57.4% |
| `trader/common/` | 1,592 | 62.4% | 47.4% |

The two files that place orders: `trading_runtime.py` (4,990 statements) reads 95.1% of lines and 95.3% of branches, `executioner.py` 94.8% and 94.8%; the AutoExecutor (`auto_executor.py`) 96.4% and 95.4%. Modules at 100% of lines and branches include `exit_class.py`, `order_math.py`, `order_split.py`, `order_structure.py`, `reduction_capacity.py` and `gate_evidence.py`.

In the twelve functions that place an order (`Trader._place_expressive_order`, `_place_order_simple`, `_place_standalone_order`, `_run_order_intent`, `reserve_broker_order`, `split_for_order`, `order_reduces_exposure`; `TradeExecutioner._coordinate_reduction`, `place_order`, `subscribe_place_order_direct`; `MMR.approve`, `MMR.close_position`) 24 of 1,332 statements are executed by no test. Against the first measurement (2026-12-10, at 9,740 tests: 74% of lines and 67% of branches), the statements no test executes fell from 28 of 198 to 7 of 248 in `_place_expressive_order`, from 21 of 55 to 1 of 47 in `reserve_broker_order`, and from 7 of 18 to none of 24 in `split_for_order`.

What a coverage figure means, and does not:

- **Executed is not checked.** It says a test ran the line. It does not say an assertion would notice the line being wrong - that is what mutation testing measures, and there has been no mutation run since the repairs.
- **It is exact the other way.** A line no test executes is verified by no test: 7,446 statements of `trader/` (4,945 of them on the order path) are in that state.
- **Child processes are not measured.** The strategy callback worker, and the tests that run the command line as a subprocess, do not count, so `callback_worker.py` and `mmr_cli.py` read lower than they are.
- **It is a measurement, not a gate.** This was not the coverage gate's own run (that runs the suite in one process and takes many hours), so no floor is recorded and `scripts/coverage_gate.py check` still fails by design. Under tracing the suite had 4 failures, each a test that bounds real time; the two files passed when run alone without tracing.
- **Eight files of 60 statements or more are executed by no test at all** - standalone tools and older listeners, none on the order path.

### One example, end to end

IB can report a fill before the position that fill creates. In that gap the trader read the old position, so a second `close` sent right after the first had filled still looked like an exit, went out ungated, and opened a short.

1. **Found** by the execution model: its finding FN-A.
2. **Pinned** as a strict expected failure - a test that states the behaviour wanted, fails until the code has it, and turns the suite red if it ever passes with its marker still on.
3. **Decided** by the project owner, not guessed. Any fix delays some orders, exits among them, so by the rule it was his call: "Wait 2 s, then as today" (2026-12-16).
4. **Built** as a small contracted kernel ([`position_picture.py`](trader/trading/position_picture.py)): an order waits, before the account's order lock, for the position report that follows a fill of the trader's own order, and is then judged as before. Because that changes *when* an exit is judged, it came with a differential of nine exits in 28 position pictures - 252 cells - each compared with the tree before, and each cell that differs listed with its reason.
5. **Measured** on the paper gateway (2026-12-19, about forty fills in the US regular session): the position report was late only after the first fill in a name the account had no row for - thirteen of thirteen, 0.907 to 1.947 s after the fill. Three orders asked right after such a fill waited 0.87, 1.10 and 1.80 s and were placed at their first asking.
6. **Adjusted**: on that measurement the owner raised the bound to 3 s the same day.

It is not closed, and that is said as plainly: where the report does not come inside the bound, the order is judged on the size the broker has told by then, as it was before the fix, with a WARNING in the log. That case stays pinned, and nothing has yet filled on a gateway with the bound at 3 s.

### December 2026 in numbers

| | 2026-12-09 (`bb948829`) | 2026-12-20 (`32b84941`) |
|---|---:|---:|
| Test files | 405 | 1,137 |
| Tests collected for a whole run | about 9,740 | 91,459 |
| Lines of test code | 116,426 | 595,568 |
| Lines of code under `trader/` | 76,837 | 109,247 |
| Test files in the specification (`tests/invariants/`) | 25 | 98 |
| Hypothesis `@given` functions | 124 | 1,059 |
| Test files holding a Hypothesis state machine | 1 | 23 |
| Contracted functions | 42 in 15 modules | 159 in 54 modules |
| CrossHair targets | 39 | 152 |
| Modules in the mutation scope | 24 | 72 |
| Line / branch coverage of `trader/` | 74% / 67% (2026-12-10) | 85.1% / 80.8% |
| Strict expected failures (tests that pin a known defect that is not repaired) | 0 | 650 |

There are 2,480 commits between the two. The defect register, as it stood on 2026-12-16 ([docs/VERIFICATION_2026-12.md](docs/VERIFICATION_2026-12.md), section 4): **455 defects** numbered - 17 high, 143 medium, 290 low, 5 latent or unrated. **239 fix units** were merged. 256 defects are named in a commit that changes production code, and for 212 of those no expected failure names the defect any more. About 180 have neither a repair nor a pin of their own, and some 220 one-line questions are open with the owner.

### Seen on the paper gateway

A simulated broker can be wrong about the real one, so the paper gateway is the last check, not an optional one.

- **2026-12-08 to 2026-12-12** - the `ib_async` 3 port and its reconnect paths, and a drill of the gateway-recovery watchdog: a staged "logged out" statement restarted the gateway, and a socket drop or an internet cut did not. What no drill can stage is the state the watchdog exists for - a gateway logged out with its network up - so a restart triggered by the real trader's own statement has not been seen.
- **2026-12-14 to 2026-12-16** - the measurements behind single repairs (what a new connection replays, open-order reads across API clients, quote types, the order of the gateway's messages around a fill) and a round trip on each published build.
- **2026-12-19, US regular session** - about forty fills; the wait for the position report engaged three times and ended on the true size each time (the example above). A currency-pair test in the same session found things nobody has repaired: the broker's position list did not mirror the pair's fill, the sale back was judged an opening, and the account's daily-loss check then refused every opening of the account (it no longer did on 2026-12-20; what cleared it is not established).
- **2026-12-20, every venue closed, nothing could fill** - resting orders behaved as documented: an opening limit refused unless it says `--overnight` or `--no-outside-rth`; `protect` placing a stop, replacing it and naming the one it replaced, and refusing a trigger on the wrong side of the market; `close` held for the open with its stop cancelled and named; `resize-positions --dry-run` showing protected rows as deferred; `cancel-all`; `reconcile` with no divergence. Two socket drops, a restart of `trader_service` and a restart of the gateway container, with two GTC stops working throughout: both were listed after each. The wait for a new connection's first positions read was seen once (0.53 s). The session also turned up five flaws in replies and log lines, none about what reaches the broker and none repaired - one is noted under [the pipeline](#the-propose--approve-pipeline).

All of it is a paper account. The detail up to 2026-12-19, and the checks still owed, are in the record's [Checks on the paper account](docs/REMEDIATION_2026-12.md#checks-on-the-paper-account).

### What this does not show

- **It is not a proof.** A clean CrossHair result means no counterexample was found in the time allowed, not that none exists. The execution model is bounded: three steps, two instruments, one request at a time, a graceful restart only. The AutoExecutor, the strategy service, the CLI, FX, options, futures, amount-sized orders and a quote that is old, delayed or halted are outside it (extending the model to the areas around the order path is not built), and 521 of the 1,104 branches of the placement functions are taken by no sequence it explores. Its broker is a model too: one that is wrong about IBKR in the same direction as the code passes. And its specification is code that can be wrong: in three places it is known to be behind a decision the owner has since taken.
- **Pinned is not fixed.** 650 tests are strict expected failures (several can pin one defect, so this is not a count of defects). Each states a behaviour that is wanted and records that the tree does not have it: a pin shows a defect is reproducible and protects nothing. The execution model's findings are pinned the same way, a green run of the model still carries them, and none of them has been signed off. As counted on 2026-12-16, about 180 of the 455 registered defects have neither a repair nor a pin, some 220 questions are open with the owner, and 49 revisions of tests and specification files wait for his signature.
- **Not run, or cannot run today:**
  - *The whole suite in one process* (the canonical command). Run once at this size, on 2026-12-16: 5 h 13 min, and not clean - 4 failures in two files that pass alone. Not run on any later tree; whole runs are made as whole files in several processes.
  - *A mutation run.* None since the repairs. Floors exist for 23 of the 72 modules in scope and were recorded before the repairs. The runner cannot complete on this tree: one test of the mutation oracle fails under the mutation tool.
  - *The coverage floor.* Coverage was measured (above) but not through its gate; no floor is recorded.
  - *CrossHair over all 152 targets.* The last run over every target was of 147 (2026-12-16: none with a counterexample, 113 minutes). The five added since were run alone.
  - *The whole kill matrix, and tier 3 of the model as a whole.* Rows and parts were run (ten rows of the matrix and its control on 2026-12-19); neither was run as one run on this tree. The reach ledger's figures rest on one measurement of the gate tier.
- **Paper only.** Nothing was measured on a live account or a live gateway. Nothing has filled on a gateway with the wait at 3 s; a position report that does not come inside the bound, two fills of the trader's own inside it, and a position row that states no size have not been seen on a gateway.
- **No CI.** Nothing runs any gate on a schedule or on a push. The git hooks are local, must be installed in each clone, and can be bypassed with `--no-verify`.
- **Evidence is uneven.** The early repairs each had a whole-suite run of their own; later ones had the tests that reach the change and one whole-suite run per batch. One property test is known to fail about once in sixteen runs on a loaded machine, and tests that bound real time can fail under load.
- **None of this says a strategy makes money.** Verification is about whether the order that was decided is the order that is sent. Whether a strategy has an edge is a different question, and the project's own answer so far is no: the [research log](docs/RESEARCH_LOG.md)'s standing result is that nothing it has tested has a surviving positive result. See [Evaluating a strategy](#evaluating-a-strategy).

### Run the gates

```bash
uv sync --all-extras                               # the dev tools: pytest, Hypothesis, ty, CrossHair, mutmut, pre-commit
uv run python scripts/install_git_hooks.py         # once per clone: the commit and push guards

uv run python scripts/ty_gate.py                   # types - seconds
uv run python -m pytest tests/invariants/ -q --timeout=120      # the specification alone
uv run python -m pytest tests/test_verification_wiring.py tests/test_mutation_gate.py tests/test_kernel_purity.py -q   # the gates' own wiring
uv run python scripts/crosshair_check.py           # every contract, symbolically - 113 minutes when last run over all targets
uv run python scripts/crosshair_check.py position_picture --timeout 60   # ... or one module
scripts/run_execution_model.sh                     # the execution model's gate (tier 2), with its tally - plan for an hour
scripts/run_execution_model.sh kill                # its kill matrix - an hour and a half or more
uv run python scripts/execution_reach.py static    # the reach ledger still matches the source - seconds
scripts/run_mutation.sh all && scripts/run_mutation.sh check    # mutation - never a bare mutmut run (see below)
uv run python scripts/coverage_gate.py run         # coverage through its gate - one process, many hours
uv run python -m pytest tests/ --timeout=60 -q --ignore=tests/test_ibrx_async.py   # the whole suite in one process - hours
```

The form of the whole suite that is actually used - whole files in eight processes, about half an hour on an idle 16-core machine:

```bash
git ls-files tests | grep -E '(^|/)test_[^/]*\.py$' | grep -v '^tests/test_ibrx_async.py$' | sort \
  | awk '{f = sprintf("/tmp/shard_%d.txt", NR % 8); print > f}'
for i in 0 1 2 3 4 5 6 7; do
  .venv/bin/python -m pytest $(cat /tmp/shard_$i.txt) --timeout=900 -q -p no:cacheprovider > /tmp/shard_$i.log 2>&1 &
done; wait; tail -n 1 /tmp/shard_*.log
```

A green run reports several hundred `xfailed`: those are the pins. An `XPASS` is a failure. A file that fails in a shard is run again alone, and that run is its verdict. Mutation testing always goes through `scripts/run_mutation.sh`: a bare `mutmut run` skips every `@deal`-decorated function - the whole contracted kernel - and reports a false perfect score.

### Changing trading code

1. **The specification is the owner's.** Add to `tests/invariants/`; never loosen or delete a property to make code pass. A revision needs the four points of [tests/invariants/README.md](tests/invariants/README.md), and a commit hook refuses a commit that touches both the specification and the implementation.
2. **A pin is removed only by its fix**, in the same change. A defect that is found is pinned before it is fixed. Never delete a pin, reword it into passing, or turn it into a skip.
3. **An exit is never refused.** A repair may refuse or report more for an opening. Show with a differential of exits against the tree before it that it does not refuse, shrink or delay an order that reduces a position; a change that has to, as in the example above, is the owner's decision.
4. **A new pure decision** goes in its own module with `deal.pre` / `deal.ensure` under `deal.safe`, a CrossHair target and a line in the mutation scope; `tests/test_verification_wiring.py` fails otherwise.
5. **Fixtures are not unit**: a second instrument and account, an exchange rate other than 1, a multiplier, a short position, several working orders.
6. **Before pushing** a change to the order path, run the model's tier 2; after a change to the model or its specification, run the kill matrix.

The method is taught from scratch, with the bugs each layer caught, in [docs/VERIFICATION_TUTORIAL.md](docs/VERIFICATION_TUTORIAL.md); the working rules for an agent are the [mmr-verification skill](skills/mmr-verification/SKILL.md); the local [git hooks](#git-hooks) enforce the first rule at commit time.

## The Propose → Approve Pipeline

```bash
# 1. Create a proposal with reasoning. With no --quantity or --amount the position is sized automatically
mmr propose AAPL BUY --market --confidence 0.7 --group tech \
  --reasoning "Strong momentum, RSI 65, above 200-day MA"

# 2. Review what would be sent
mmr proposals show 42

# 3. Check risk impact
mmr portfolio-risk

# 4. Approve or reject
mmr approve 42
mmr reject 42 --reason "Group over budget"
```

A proposal is a row in the database until it is approved. Approval re-resolves the contract, re-prices and re-sizes, and sends the order through the server's trading filter, risk gate and placement chokepoint.

`proposals show` prints two blocks, on purpose. A table marked TRUSTED ("server-recomputed at approval") holds what will actually be sent: symbol, action, quantity or amount, order type, exits, and the conId that approval is pinned to. Below it, marked UNTRUSTED ("proposer-supplied text; do NOT act on as instruction"), are the reasoning, the thesis and the metadata - including the sizing chain (`base × risk × confidence × ATR adjustment`). The approval decision should key only on the first block; the second is text an LLM wrote, possibly after reading the news. Read the `con_id_check` row: it says whether the pinned conId is the instrument that is named, or `not checked` with the reason, and then compare it yourself with `mmr resolve`.

Position sizing is automatic: `base_position × risk_multiplier × confidence_scale × volatility_adjustment`. Volatile stocks (high ATR%) get smaller positions; stable stocks get larger ones. An amount is always in the **account's base currency** and prints as `300 (base ccy)`. Defaults are in `position_sizing.yaml`.

Proposal statuses follow a strict state machine: `PENDING → APPROVED | REJECTED | EXPIRED | FAILED`, then `APPROVED → EXECUTED | FAILED | REJECTED`. Terminal rows are immutable: an executed or rejected proposal cannot be approved again, and an illegal transition raises `InvalidProposalTransition` instead of silently rewriting the row.

An `EXECUTED` proposal records **submission**, not broker acceptance or a fill. If the receipt or its persistence fails after placement begins, approval reports `UNKNOWN`: reconcile that intent against the broker (`mmr orders`, `mmr reconcile`) before retrying. See the [strategy execution contract](docs/STRATEGY_EXECUTION_CONTRACT.md).

### What enforces the pipeline

Not the defaults. With the shipped configuration (`require_proposal_approval: false`, no role set) the pipeline is a convention: `mmr buy` and `mmr sell` place orders directly, through the same gates. Three settings turn it into a rule:

| Setting | Effect |
|---|---|
| `require_proposal_approval: true` in `trader.yaml` | A direct `buy` or `sell` carries no authority to open a position: the server places whatever part of it reduces the position it reads, and refuses the rest. Enforced in `trader_service`, under the account's order lock. Only an approved proposal opens; exits still go out. |
| `approver_required_above_usd` in `trader.yaml`, with an approver key delivered out of band | An opening above that notional needs the key (the `--approver-key` option of `approve`, or a services-only secrets file), so the context that proposes cannot also approve a large order. Exits never need it. |
| `MMR_ROLE=proposer` (or `approver`) in the agent's shell | The CLI refuses that role everything outside an allow-list: a proposer can read, research, propose, reject and de-risk (`cancel`, `close`, `protect`), and cannot approve, buy or sell; an approver has `approve` in place of `propose`. A legibility check in the client, not a security boundary: the two settings above are the server-side controls. |

### Auto-execution

A strategy deployed with `auto_execute: true` does not wait for anyone: the strategy service hands each of its signals to the **AutoExecutor**, which goes through the same propose -> approve pipeline - so the order gets position sizing, the audit trail, the trading filter and the risk gate. The rails around it:

- **The gauntlet** - `mmr strategies gauntlet` runs an import allowlist, a lookahead check and a battery of synthetic nasty markets, and records PASS or FAIL against the source file's SHA-256. `strategies deploy --auto-execute` and `strategies enable` refuse an auto-executing strategy whose file has no PASS; any edit changes the hash. With `MMR_GAUNTLET_ENFORCE=1` the runtime also loads an unverified strategy disarmed: it can close, never open.
- **The live double-arm** - real-money auto-execution needs `trading_mode: live` *and* `MMR_AUTO_EXECUTE_LIVE=1`.
- **A kill switch** - `MMR_AUTO_EXECUTE_DISABLED=1` stops new strategy signals. A close already accepted still completes.
- **Long-only, one lot** by default; bounded pyramiding is opt-in per strategy.
- **A broker-side disaster stop** - a GTC stop 8% below entry (`MMR_PROTECTIVE_STOP_PCT`), placed after the open. It is deliberately wide: it exists because it is the only protection that survives a dead feed or a dead service. It triggers in the regular session only.
- **Fail-closed opens** - a stale bar, an incomplete position read, a venue outside its regular session or an identity that cannot be read refuses the open. None of these is ever asked of a close.

A gauntlet PASS says a strategy's code got through those checks, not that it is profitable: see [Evaluating a strategy](#evaluating-a-strategy).

## Safety Model

One rule sits above the rest, and it is the rule the [verification](#the-rule) holds the code to:

> **Gates apply only to the part of an order that opens exposure. An order that reduces a position is never refused by the risk gate, the trading filter, the leverage check or the approval requirement** - refusing an exit is worse than any limit it would breach.

The layers, roughly in the order an order meets them:

- **Position sizing** (`position_sizing.py`) - ATR-inverse volatility adjustment, confidence scaling, liquidity limits (2% of average daily volume, a spread penalty), hard caps.
- **Proposal state machine** - terminal states are immutable; a proposal cannot be approved twice or resurrected.
- **Exit classification and order splitting** (`exit_class.py`, `order_split.py`) - decided server-side against the live broker position: a SELL against a long, a BUY against a short. An order through zero is split: the reduction goes out, and the opening remainder faces every gate on its own. `mmr close` may only ever reduce.
- **Trading filter** (`trading_filter.py`) - symbol and exchange denylist / allowlist, reloaded when its YAML changes.
- **Risk gate** (`risk_gate.py`) - maximum position size, daily loss, open order count, order rate per owner, leverage and margin cushion; optional turnover caps on opening notional per day and an account-wide ceiling on opening orders per hour (both off by default). Its checks are four-state - pass, fail, skipped (does not apply), unevaluable (could not be read) - and unevaluable refuses an opening exactly as fail does.
- **Gates fail closed for openings.** A gate input that cannot be read - daily P&L, net liquidation, a price to value the order, the margin preview - refuses the opening rather than skipping the check, and so does a stale, delayed or halted quote when the opening is sized or valued on it (a quote may be at most 60 s old by default). Expect brief refusals of openings right after a connect while the account feeds warm up.
- **The placement chokepoint** - one function sends every order. It refuses an opening without a passing gate record, and applies structural checks to every order, exits included (`order_structure.py`): a non-positive or non-finite quantity, a bad action, or a priced order type with no price is refused before IB sees it.
- **Reduction coordination** - working exits may never add up to more than the position, so a new exit replaces the caller's own stop, or is cut down to, or deferred behind, the shares other working orders already hold. MMR never cancels an order it did not place, such as one typed into TWS; the reply says which order holds the shares.
- **The position picture** - an order asked right after a fill of the trader's own can wait up to 3 s, before it is judged, for the broker's position report. That is timing, not policy.
- **Portfolio risk** (`portfolio_risk.py`, advisory) - gross and signed exposure, HHI concentration, position warnings (above 10%, critical above 15%), group budget compliance and direction-aware correlation clusters: a correlated long/short pair nets to zero and is reported as hedged, not clustered.
- **Position groups** (`position_groups.py`, advisory) - named groups with allocation budgets. Over-budget groups produce warnings, not refusals.
- **Bracket orders** - the entry is staged with `transmit=False`, then its take-profit and stop legs, and the group is released together. If placement fails, the observed legs are cancelled; but a failed reply or a cancel request does not prove that nothing remains at the broker. When a protective leg has already been ended by IB the reply is `UNKNOWN` and names every order of the group: reconcile before retrying.
- **A `trader.yaml` that is not understood** (an unknown key, a key stated twice, a limit that is not a number) does not stop the service: it starts, says so, serves every exit and refuses every opening until it is restarted on a corrected file.

The full contract, with its supported limits, is [docs/STRATEGY_EXECUTION_CONTRACT.md](docs/STRATEGY_EXECUTION_CONTRACT.md).

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│            Human operator  /  LLM agent (Claude Code)                    │
│   mmr CLI (--json) · interactive REPL · web dashboard (port 7424)        │
└───────────────────────────────┬──────────────────────────────────────────┘
                                │ ZMQ RPC (msgpack)
        ┌───────────────────────┼─────────────────────────┐
        ▼                       ▼                         ▼
┌────────────────┐     ┌────────────────┐     ┌──────────────────────────┐
│ trader_service │     │  data_service  │     │    strategy_service      │
│ RPC      42001 │     │ RPC      42003 │     │ RPC                42005 │
│ PubSub   42002 │     │                │     │                          │
│ MsgBus   42006 │     │ TwelveData     │     │ builds bars from ticks   │
│                │     │ Massive.com    │     │ (PubSub 42002); runs each│
│ Trader         │     │ IB history     │     │ strategy's callbacks in a│
│ Executioner    │     │                │     │ child process            │
│ Risk gate      │     │                │     │ AutoExecutor: signal ->  │
│ Order journals │     │                │     │ propose -> approve (RPC) │
└───────┬────────┘     └───────┬────────┘     └────────────┬─────────────┘
        │ ib_async: orders,    │ history                   │ history
        │ quotes, positions    │                           │
        ▼                      ▼                           ▼
┌──────────────────────────────────────────────────────────────────────────┐
│                   IB Gateway (in its own container)                      │
└──────────────────────────────────────────────────────────────────────────┘

Shared storage:  DuckDB  - bars, events, proposals, backtests, gauntlet records
                 SQLite  - order intents, reservations, the executor's intents
```

### Services

| Service | Port | Role |
|---------|------|------|
| **trader_service** | 42001 (RPC), 42002 (PubSub), 42006 (MessageBus) | The trading runtime, and the only service that places orders. Portfolio, market data streaming, trading filter, risk gate, order journals. Follows the gateway's connection to IBKR and reports it through `status` |
| **data_service** | 42003 (RPC) | Historical data downloads (TwelveData, Massive.com, IB) into DuckDB |
| **strategy_service** | 42005 (RPC) | Loads and runs strategies, turns the tick stream into bars, hands signals to the AutoExecutor. A reconciliation loop (30 s) picks up new strategies and portfolio changes |
| **trigger_service** | 42007 (RPC) | Watches what `mmr triggers` registered and answers whoever waits for it. Places no order; nothing depends on it |
| **web dashboard** | 7424 (HTTP, loopback) | Account, positions, strategies, proposals with approve / reject. Optional shared secret: `MMR_WEB_TOKEN` |
| **pycron** | 7425 (status page) | Scheduled jobs only: data refreshes, the nightly data audit, database backup, the paper sleeves' upkeep, pre-open preflight checks. The services themselves are started and supervised by `scripts/start_services.sh` |
| **mmr CLI** | - | Interactive REPL or one-shot commands; talks to the services over ZMQ |

### Messaging (ZeroMQ)

All inter-service communication uses ZeroMQ with msgpack serialization - no HTTP between services. Three patterns:

- **RPC** (DEALER/ROUTER) - synchronous request/reply. The CLI calls `trader_service` methods marked `@rpcmethod`. Server-side exceptions are preserved across the wire: stdlib types reconstruct as themselves, custom types go through a caller-supplied `error_table`, and unknown types surface as `RPCError` carrying the original type name and arguments.
- **PubSub** (PUB/SUB) - one-way broadcast of live ticker data. Topic filtering at the socket level, and a bounded queue that rejects rather than stalls the trading loop.
- **MessageBus** (DEALER/ROUTER with subscription tracking) - targeted routing for strategy signals. The server lives in `trader_service`; `strategy_service` is a client of it.

Objects that msgpack cannot carry natively travel as dill pickles, and `dill.loads` can execute arbitrary code. Every such payload therefore goes through a **restricted unpickler that is always on**: an exact table of allowed `(module, name)` pairs, checked calls, and no attribute writes outside the object a payload allocated. An unlisted type is refused loudly. `MMR_DILL_STRICT=1` (refuse every pickled object) and `set_dill_whitelist([...])` are further, optional layers.

### Storage

Every DuckDB query runs through a per-database lock that opens, executes and closes the connection atomically (`execute_atomic`), so several services can share a file. There are two DuckDB files - `mmr.duckdb` for trading state and `mmr_history.duckdb` for bars - and SQLite journals beside them:

| Where | Tables | What |
|---|---|---|
| DuckDB | `tick_data`, `tick_data_quarantine` | OHLCV bars. Every write is validated first; a bar that cannot describe a real market is kept out of `tick_data` and recorded in the quarantine table instead |
| | `trading_events` | The audit trail: signals, orders, fills, rejections. The risk gate's rate and turnover limits read it |
| | `trade_proposals` | Proposals, with enforced state transitions |
| | `position_groups`, `position_group_members` | Named groups with allocation budgets |
| | `corporate_splits` | The market's splits, once `scripts/fetch_splits.py` has run: which price jumps are a split |
| | `backtest_runs`, `sweeps`, `gauntlet_runs` | Research history, and gauntlet verdicts keyed by source hash |
| | `auto_exec_*` | What each strategy holds, and which bars it has acted on |
| | `object_store` | Universes and security definitions, read through the restricted unpickler |
| SQLite, beside them | `triggers.sqlite`, `mmr.duckdb.signals.sqlite3` | What `mmr triggers` watches, and the strategies' signals that it reads |
| SQLite journals | `server_order_intents`, `server_order_reservations`, `execution_intents` and others | Order intents, the shares each working order reserves, and the executor's intent journal: the state a retry is reconciled against |

In the Docker setup these files live in a named volume, not on the host; `./docker.sh -B` is how a snapshot gets out.

### Market Data

| Source | Coverage | Use |
|--------|----------|-----|
| **TwelveData** | US equities | The shipped default (`default_data_source: twelvedata`) for the commands that take `--source`: `snapshot`, `ideas`, `movers`, `financials`, `data download` |
| **Massive.com** (Polygon.io) | US equities, options, forex, news | Server-side indicators, batch snapshots (a full `ideas` scan in about 4 s), fundamentals, news with sentiment, options chains (IB's own where the plan has no option quotes). Pick it with `--source massive` on the commands that offer it (`ideas`, `movers`, `financials`, `data download`) |
| **IB APIs** | Everything IB lists (ASX, TSEJ, SEHK, EU ...) | The broker's own quotes - what an order is sized and valued on - plus streaming, depth, the scanner, and history and `ideas` for non-US markets (30 to 90 s a scan) |

Yahoo Finance is explicitly not used. A vendor answers a bare ticker with its US listing, so every download path refuses to fill a non-US instrument from TwelveData or Massive.

## Operating it with an LLM

MMR is designed to be operated by [Claude Code](https://docs.anthropic.com/en/docs/claude-code) or any agent with a shell. The agent runs `mmr` commands with `--json`; no special SDK is needed, although [skills/mmr-skill](skills/mmr-skill/SKILL.md) wraps the commands in Python helpers.

```bash
mmr --json portfolio-snapshot     # compact state
mmr --json portfolio-diff         # what changed since the last check
mmr --json ideas momentum         # scan for opportunities
mmr --json propose AAPL BUY --market --confidence 0.7 --group tech \
  --reasoning "Strong momentum, RSI 65"
mmr --json portfolio-risk         # check risk before approving
mmr approve 42                    # execute the trade - or leave this step to a human
```

What to give the agent to read: [CLAUDE.md](CLAUDE.md) is the operating manual; how each behaviour came to be, and its limits, is in [docs/BEHAVIOUR.md](docs/BEHAVIOUR.md), to search and not to read through. The working set is the four skills under `skills/`: `mmr-skill` (the commands), `mmr-loop-skill` (the monitoring loop below), `mmr-verification` (the rules for changing trading code) and `news`.

### Autonomous Trading Loop

```
MONITOR → ANALYZE → PROPOSE → DIGEST → (sleep) → repeat
```

**MONITOR** - `portfolio-snapshot` and `portfolio-diff`. If nothing moved, skip to DIGEST.

**ANALYZE** - `portfolio-risk` for warnings, `ideas` with rotating presets (momentum → mean-reversion → breakout → volatile → gap-down), `news` for held positions.

**PROPOSE** - `propose` with auto-sizing, group tagging, a confidence score and the reasoning. `propose` never places an order: proposals wait for `approve`.

**DIGEST** - save observations, sleep until the next cycle.

Between cycles the agent need not sleep: [triggers](docs/TRIGGERS.md) wake it when something happens. Claude Code starts `mmr --json triggers wait --timeout 8h` as a background command and is woken, in the same session, when it ends. With no session open, `mmr triggers run --with claude` (or `codex`) calls one for every signal, with `mmr` as its only tool and a budget for each call and day. It is told how MMR works, what an order costs, when each market trades and how the account stands (`mmr triggers prompt` shows it; no account number, login, key or name is in it), and your own words from `~/.config/mmr/trading_instructions.md`.

The loop can be run with Claude Code's `/loop` command or by asking the agent to monitor on an interval; it can be interrupted at any time for a person to approve or reject. Run the proposing agent with `MMR_ROLE=proposer` and `require_proposal_approval: true`, and approve from your own shell or the dashboard: text that reaches an LLM through news and scans is a prompt-injection channel, and the same context should not both read it and approve trades. The staged design is in [docs/SAFETY_ROADMAP.md](docs/SAFETY_ROADMAP.md).

### Context Efficiency

| Command | Rough size | Purpose |
|---------|-----------:|---------|
| `portfolio-snapshot` | ~500 tokens | Total value, P&L, top movers |
| `portfolio-diff` | ~200-500 | Only what changed since the last cycle |
| `portfolio-risk` | ~800 | HHI, warnings, group budgets |
| `session` | ~300 | Remaining capacity, sizing config |
| `ideas momentum` | ~1000 | Top 10 ranked opportunities |

Compare with `portfolio`, which returns the full position detail. The token figures are rough estimates; nothing in the tree measures them.

## CLI Reference

`mmr` is an interactive REPL (via prompt_toolkit) or takes one-shot commands: 66 top-level commands and 99 sub-commands (counted on the parser, 2026-12-25). Every command supports `--json`, placed before the command (`mmr --json portfolio`). The examples below are written as you would type them at the REPL prompt; from a shell, put `mmr` in front. The complete list, with each command's service requirements, is in [CLAUDE.md](CLAUDE.md), "CLI Commands".

The examples name bare tickers. A ticker that is listed in several countries is refused until you say which listing you mean (`'AAPL' is more than one listing - ...`), and a fresh install knows none yet. For US stocks either add `--currency USD` to the command, or say it once and the bare ticker means that listing from then on:

```bash
universe add mine AAPL AMD NVDA --currency USD
```

### Health

```bash
status                       # Service health, IB link, configuration findings, failed self-checks
verify                       # Trade-readiness after a restart: services, a live IB round trip, roster, tick flow. Non-zero exit on FAIL
verify --expect-running 5    # ... and exactly 5 RUNNING strategies
preflight                    # The same checks as one OK/FAIL line (cron runs it before each open)
reconcile                    # Proposals and positions against live IB (report only)
market-hours                 # Which venues are open, and in which session
market-hours --sessions      # Until when each market is open, and its next two sessions, there and here; futures included
market-hours MES --expiration 2027-03   # The hours IBKR states for one instrument, short days and holidays included
logs --today                 # Errors and warnings from the service logs
```

### Portfolio & Account

```bash
portfolio                    # Positions with P&L; marks rows the positions read does not confirm
positions                    # The raw positions read - what the server judges an order against
portfolio-snapshot           # Compact JSON - alias: psnap
portfolio-diff               # Delta since the last snapshot - alias: pdiff
portfolio-risk               # Concentration, correlation, group budgets - alias: prisk
orders                       # Open orders
trades                       # Active trades
account                      # The IB account the service is on
session                      # Sizing config, remaining capacity
```

### Trading

```bash
buy AMD --market --amount 100.0                   # An amount is in the ACCOUNT's base currency
buy AMD --limit 150 --quantity 10
buy EUR --sectype CASH --market --quantity 20000  # Forex
buy MET --expiration 2027-01 --market --quantity 1   # A future, by its contract month (or last trade date YYYY-MM-DD); also sell, propose, snapshot, universe add
sell AMD --market --quantity 10
cancel 123                   # Cancel an order by ID; says whether it had already filled or ended
cancel-all                   # Cancel every working order this trader placed; names the ones it did not place
to-market 36                 # Cancel a WORKING order and send what is left of it at market
```

A share in a currency the account does not hold can be bought like any other: it is valued at IB's last price of that currency (five days old at most), and a margin account pays for the shares with borrowed money of that currency, at interest while it owes any. A limit, a stop and a quote are in the unit of the exchange - most shares in London in pence, grain futures in cents - and an `--amount` is always money.

Say one price type and one size: an order that says `--market` and states a `--limit`, or a quantity of 0 and an amount, is refused where it would open a position. An opening limit order placed while the US regular and extended sessions are closed is refused unless it says `--overnight` (trade in the overnight session) or, on `propose`, `--no-outside-rth` (rest until the regular session).

### Exits and Protection

```bash
close AMD --yes              # Close the whole position at market. Only ever reduces
close AMD --quantity 5 --yes # Partial close
close --conid 4391 --yes     # By exact conId, when two listings share a ticker
close 1                      # REPL only: row 1 of the portfolio table just shown
protect AMD --stop 140       # A protective stop (GTC) for the whole position; replaces your earlier one and says so
protect AMD --trail 2.5      # A trailing stop, in percent
protect AMD --take-profit 190    # A take-profit limit
protect AMD --stop 140 --take-profit 190   # Both: what one of them fills is taken off the other; replaces the two legs of a bracket
close-all-positions --dry-run    # List what would be closed
close-all-positions --yes        # Cancel this trader's working orders, then close everything
```

Without `--yes` a non-interactive `close` answers `confirmation required` and exits 1. A full close of a position a strategy owns goes *through* that strategy's executor, so its stop is cancelled first and its ledger stays right. `protect` refuses a trigger on the wrong side of the market - that would be an immediate exit; `close` is the command for that. `close-all-positions` names each position it could not confirm closed and then exits 1.

### Proposals

```bash
propose AMD BUY --market --quantity 100 --bracket 180 150
propose AAPL BUY --limit 165 --amount 5000 --trailing-stop-pct 2.0
propose BHP BUY --market --confidence 0.7 --group mining --exchange ASX --currency AUD
propose F BUY --limit 11 --quantity 10 --currency USD --tif GTD --good-till 2027-01-15   # Works until the end of that day
proposals                    # List pending
proposals --all              # All statuses
proposals show 3             # Full detail: the TRUSTED and UNTRUSTED blocks
proposals expire             # Expire stale PENDING proposals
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

### Risk Limits and Filters

```bash
risk                         # Show the risk gate's limits
risk --max-open-orders 20    # Change one on the running service (until restart; trader.yaml is the durable place)
filter show                  # The trading filter
filter deny GME AMC          # Add symbols to the denylist (allow, remove, set and reset alike)
session limits               # Position-sizing hard limits
session set risk conservative   # Change a sizing parameter; `session reset` installs the shipped file again
```

### Scanning & Ideas

```bash
# US (TwelveData by default; --source massive for the Massive path)
ideas                        # Momentum (default)
ideas gap-up                 # Gap-up preset
ideas mean-reversion         # Mean-reversion preset
ideas breakout               # Breakout preset
ideas volatile               # Volatile/scalping
ideas --presets              # List all presets
ideas momentum --tickers AAPL MSFT AMD NVDA
ideas momentum --universe my_universe    # a universe you have made
ideas momentum --fundamentals
ideas momentum --news --source massive    # TwelveData has no news
ideas momentum --include-etp # Keep leveraged / inverse ETPs, which are dropped by default

# International via IB (30-90 s; no fundamentals on this path): a whole market, or the names you give
ideas momentum --location STK.AU.ASX
ideas momentum --location STK.AU.ASX --tickers BHP CBA CSL
ideas gap-up --location STK.HK.SEHK --tickers 700 5      # IB writes Hong Kong tickers without leading zeros

# IB scanner
scan                         # Top gainers (default)
scan losers
scan active
scan hot-volume
scan active --location STK.AU.ASX     # A whole market outside the US: also STK.JP.TSE, STK.CA, STK.EU.LSE, STK.EU.IBIS
scan --instrument ETF.EQ.US --location ETF.EQ.US.MAJOR

# Market movers
movers                       # Stock gainers
movers --market crypto --losers
```

### Quotes & Streams

```bash
resolve AMD                  # Symbol → conId
resolve EURUSD --sectype CASH
resolve MES --sectype FUT     # Every listed month of a future, with last trade date and multiplier
snapshot AMD                 # Price snapshot (TwelveData: no bid / ask; --source ib has them)
snapshot VIX --sectype IND    # Anything but a stock is asked of IB
snapshot-batch AAPL MSFT NVDA --source ib   # Several in one request
glance NVDA AMD              # How each did in the last minute, 10m, 30m, 2h, session, week, 1, 3, 6 and 12 months, and the trend
recent AAPL                  # The last ten minutes straight from IB, with a summary; nothing is stored
recent AAPL --last 2h --bar-size "5 mins"   # Up to 30d; --ticks for every trade, --quotes for every bid and ask
depth AAPL                   # Level 2 + PNG chart
depth BHP --exchange ASX --currency AUD
depth AAPL --rows 10 --smart
listen AMD                   # Stream live ticks
listen MET --sectype FUT -e 2027-01   # A future, an index (--sectype IND) or a pair (listen EURUSD --sectype CASH)
watch                        # Live portfolio monitor
stream AAPL MSFT AMD         # Massive.com stream
stream EURUSD --feed forex --quotes
```

Symbols resolve exactly or fail. A ticker that is more than one listing is refused, naming each candidate; a digits-only argument that is also a known conId is refused rather than guessed.

### Historical Data

```bash
history list                 # Downloaded data inventory
history twelvedata --symbol AAPL --bar_size "1 day" --prev_days 30
history massive --symbol AAPL --bar_size "1 day" --prev_days 30
history ib --symbol BHP.ASX --bar_size "1 min" --prev_days 5
history ib --symbol AAPL --bar_size "1 day" --prev_days 5 --force   # Re-download and overwrite the window

data summary                 # What is in the local store
data query AAPL --bar-size "1 day" --days 30
data download AAPL MSFT --bar-size "1 day" --days 365
data refresh --all           # Run the declarative refresh jobs (cron runs named jobs nightly)
data status                  # Freshness per universe and bar size
data audit                   # Quality-check stored bars against a baseline; non-zero exit on a new violation
data compact                 # Report dead space per database file (--apply rebuilds, verified)
data backup                  # Consistent snapshot of the databases (on a Docker host: ./docker.sh -B)
```

### Options

```bash
options expirations AAPL
options chain AAPL --expiration 2027-03-19 --type call
options chain AAPL -e 2027-03-19 --strike-min 200 --strike-max 250
options snapshot O:AAPL270319C00250000               # Without option quotes in the Massive plan, chain and snapshot are IB's
options implied AAPL -e 2027-03-19
options buy AAPL -e 2027-03-19 -s 250 -r C -q 5 --market
```

Options and futures can be traded, but they are outside the execution model: see [what this does not show](#what-this-does-not-show).

### News & Fundamentals

```bash
news AAPL --detail           # Headlines + sentiment
news-search "copper supply"  # The press, for what has no ticker (needs the scraper service or a search key)
news-enrich AAPL             # Headlines with the text of the articles; news-universe NAME does it for a whole universe
financials ratios AAPL       # P/E, ROE, D/E ...
financials income AAPL       # Also: balance, cashflow, filing
movers                       # Market movers
```

### Forex

```bash
forex snapshot EURUSD        # TwelveData by default; --source ib for IB's bid and ask
forex quote EUR USD
forex convert EUR USD 1000
forex snapshot-all           # Massive only, and only on a plan with forex
forex movers
forex movers --losers
```

### Universes

```bash
universe list                # All universes with counts
universe show my_universe
universe create my_universe
universe add my_universe AAPL MSFT AMD --currency USD
universe import my_universe symbols.csv
universe remove my_universe MSFT
universe remove my_universe BHP --conid 4036812   # The listing's conId, when the ticker has two listings there
universe delete my_universe
```

### Strategies

```bash
strategies                   # List deployed strategies
strategies inspect           # AST scan of strategies/: classes, dispatch mode, tunable params
strategies create my_strat   # Write a template to strategies/my_strat.py
strategies gauntlet strategies/my_strat.py --class MyStrat   # The pre-deploy gauntlet; records PASS / FAIL by source hash
strategies deploy my_strat --conids 265598 --paper-only      # Write the live config: signal-only, and never loaded on a live trader_service
strategies deploy my_strat --conids 265598 --paper-only --auto-execute   # ... able to place orders: needs the gauntlet PASS
strategies deploy my_strat --conids 265598 --paper-only --auto-execute --trade-amount 500   # ... with a fixed amount for each opening
strategies enable my_strat
strategies disable my_strat
strategies undeploy my_strat
strategies reload            # Reload YAML config + re-subscribe instruments
strategies signals my_strat  # Recent signals
strategies pnl               # Realized / unrealized P&L per strategy and currency, from attributed fills (gross)
strategies fills             # The fills behind it; exclude-fill / include-fill take one out of the ledger and back
strategies intents           # The executor's intent journal: what blocks opens or exits, and why
strategies adopt my_strat 265598 --attest   # Attest that a holding recorded before ownership records existed is the strategy's, so its executor can close and protect it
```

### Triggers

```bash
triggers add up --price "AAPL above 200" --currency USD --expires 6h --ask "Buy?"   # Also --signal, --order, --position, --at, and joins with --when
triggers wait --timeout 10m                  # Blocks until something fires, prints it and ends; the next time with --done N
triggers list                                # What is watched, and how each one stands
triggers calls                               # The calls that were made, and what came of them
triggers remove up
triggers run --with claude --model sonnet    # With no session open: calls an LLM for every signal, with a budget for each call and day
triggers prompt                              # What that LLM is told
```

The whole of it is [docs/TRIGGERS.md](docs/TRIGGERS.md).

### Portfolio Resizing

```bash
resize-positions --max-bound 500000 --dry-run   # Preview: each row says whether it will be trimmed or DEFERRED
resize-positions --max-bound 500000             # Trim to 500,000 in the account's base currency
resize-positions --min-bound 300000             # A grow: every row is shown DEFERRED and nothing is sent (use a reviewed proposal)
```

Only a position with no working order on the trim's side is trimmed. A protected position is shown as `will be DEFERRED - order #N protects this position; nothing will change` and is left alone. Non-interactive use needs `--yes`.

### Operator Release Acts

```bash
reservations                 # The shares each working or unconfirmed order reserves; `blocking` rows hold exit capacity
restore-ack --status         # Is a restore-time marker refusing opens?
```

`reservations settle`, `strategies resolve-intent` and `restore-ack --attest` release an exit that is deferred behind state the broker never confirmed. Each requires `--attest` and a reason, records an audit event and is never run automatically: see [docs/MONITORING.md](docs/MONITORING.md), "Triage order".

### Backtesting & Sweeps

```bash
# Discover what is backtest-able and what knobs exist (AST scan, no execution)
strategies inspect
strategies inspect my_strategy          # one strategy only, by name or file

# Single run. Add --summary-only to keep multi-MB trade arrays out of a --json response
backtest -s strategies/keltner_breakout.py --class KeltnerBreakout --conids 756733 --days 365
backtest -s strategies/keltner_breakout.py --class KeltnerBreakout --conids 756733 --param EMA_PERIOD=15 --param BAND_MULT=2.5
backtest -s strategies/keltner_breakout.py --class KeltnerBreakout --conids 756733 --params '{"EMA_PERIOD": 15, "BAND_MULT": 2.5}'
backtest -s strategies/keltner_breakout.py --class KeltnerBreakout --conids 756733 --live-semantics   # What the AutoExecutor would do

# Single-strategy parameter sweep - cartesian product, composite-score leaderboard
bt-sweep -s strategies/opening_range_breakout.py --class OpeningRangeBreakout --conids 756733 --days 365 \
     --grid '{"RANGE_MINUTES":[15,30,45],"VOLUME_MULT":[1.2,1.3,1.5]}'

# Choose parameters on the past, report on the future
walk-forward -s strategies/opening_range_breakout.py --class OpeningRangeBreakout --conids 756733 \
     --grid '{"RANGE_MINUTES":[15,30,45]}' --train-days 90 --test-days 30 --live-semantics

# Declarative, cron-able nightly sweep (multi-strategy)
sweep run sweeps/megacaps_365d.yaml --dry-run   # expand + estimate wall time
sweep run sweeps/megacaps_365d.yaml             # kick off
sweep list                                      # history of past sweeps
sweep show 7                                    # leaderboard of sweep #7 + digest path
sweep overfit 7                                 # was the winner real, or the best of N coin flips?

# Review results
backtests                                       # ranked by a composite quality score
backtests --sweep 7                             # runs from a specific sweep
backtests confidence 42 43 44                   # compact PSR / t-test / CI for N runs
backtests show 42                               # full detail + statistical-confidence block
backtests archive 42 43                         # soft-delete; reversible via `unarchive`
```

Every run is persisted with its strategy source hash, params, conids, date range, summary metrics (return, Sharpe, Sortino, Calmar, profit factor, expectancy, max drawdown, time in market), the trade list and an equity curve (decimated to daily by default). Sweeps are cron-compatible and drop a markdown digest to `~/.local/share/mmr/reports/`.

## Evaluating a Strategy

A backtest is the start of the question, not the answer. Three things a backtest cannot tell you about itself, each with a tool here ([docs/STRATEGY_EVALUATION.md](docs/STRATEGY_EVALUATION.md)):

1. **What does the pipeline report on nothing?** `scripts/negative_control.py` runs the real pipeline over driftless synthetic markets: the best of a large grid on pure noise looks like a very good strategy.
2. **How much of the result came from searching?** `mmr sweep overfit` computes the probability of backtest overfitting and a deflated Sharpe for a sweep's winner.
3. **What does the procedure earn without knowing the future?** `mmr walk-forward` refits on the past and reports only on data it has not seen.

Validate deployment candidates with `--live-semantics` (no pyramiding, fixed notional, cooldown, the venue's session rules): the default backtest mode pyramids and compounds, which the AutoExecutor does not do by default.

The statistical-confidence block of `backtests show` (Probabilistic Sharpe Ratio, t-test, bootstrap intervals, skew and kurtosis, a losing-streak test) describes one run. It does not know that the run was *chosen*, and **PSR is not a gate**: it has passed every sweep it was shown here, including ones whose winner was most likely an artefact of the search.

Where the research stands is in [docs/RESEARCH_LOG.md](docs/RESEARCH_LOG.md), an append-only log with corrections written underneath rather than edited in. Its current line: **there is no surviving positive result** - the one later result that looked like a survivor was withdrawn on 2026-11-15 for lookahead in its market cap. The example strategies in `strategies/` and the entries in the template `strategy_runtime.yaml` are examples of the machinery, not recommendations.

## Writing a Strategy

Subclass `Strategy` and implement `on_prices()`:

```python
from trader.trading.strategy import Strategy, Signal
from trader.objects import Action

class MyStrategy(Strategy):
    def on_prices(self, prices):
        # prices: DataFrame with open, high, low, close, volume, vwap (DatetimeIndex)
        if some_buy_condition(prices):
            return Signal(source_name=self.name, action=Action.BUY, probability=0.8, risk=0.5)
        return None
```

For anything with real indicators implement the fast path as well - `precompute(prices)` once over the history and `on_bar(prices, state, index)` per bar - or a one-minute backtest recomputes every indicator on every bar. Declare tunables as upper-case class attributes (`EMA_PERIOD = 20`) so `strategies inspect`, `--param` and sweeps can see them.

Deploy it with the CLI, which writes the live configuration (`~/.config/mmr/strategy_runtime.yaml`) and waits for the strategy service to acknowledge it:

```bash
mmr strategies create my_strategy                 # strategies/my_strategy.py in this checkout, from a template
./run.sh sync                                     # Docker only: copies your edits into the running container
mmr backtest -s strategies/my_strategy.py --class MyStrategy --conids 265598 --days 365 --live-semantics
mmr strategies gauntlet strategies/my_strategy.py --class MyStrategy
mmr strategies deploy my_strategy --conids 265598 --paper-only
```

`./run.sh sync` copies a new or edited strategy without a new run of the test suite: the gauntlet judges it, and `deploy` and `enable` refuse one that has not passed. A strategy that is ALREADY trading runs its new code within 30 seconds of the sync, with a warning when it has no pass: disable it first. (Other changed code is refused in a clone where a whole run was ever recorded, `scripts/suite_gate.py run`, until it has passed as well.)

The entry it writes looks like this (`config_defaults/strategy_runtime.yaml` is only the template copied on a first run; editing it does not affect a running system):

```yaml
strategies:
  - name: my_strategy
    module: strategies/my_strategy.py  # a file path under strategies_directory
    class_name: MyStrategy
    bar_size: "1 min"
    conids: [265598]  # integers; verify with: mmr resolve AAPL
    historical_days_prior: 90
    paper_only: true                   # from --paper-only: not loaded on a live trader_service
```

Strategy paths must stay beneath `strategies_directory`, and configuration is read with `yaml.safe_load`. Strategy construction and callbacks run in a spawned process per strategy, with bounded work queues and deadlines. This contains callback failures; it is not an OS security sandbox - strategy code keeps the service user's filesystem and network privileges. See the [strategy execution contract](docs/STRATEGY_EXECUTION_CONTRACT.md) for worker, ownership and recovery limits, and [skills/mmr-skill/references/STRATEGIES.md](skills/mmr-skill/references/STRATEGIES.md) for a full fast-path example.

## Configuration

User configs live in `~/.config/mmr/` (copied from `config_defaults/` on the first run; later edits to `config_defaults/` do not reach a running system):

| File | Purpose |
|------|---------|
| `trader.yaml` | IB connection and accounts, trading mode, database paths, ZMQ ports, `risk_limits`, `require_proposal_approval`, API keys, default data source |
| `position_sizing.yaml` | Base size, risk level, ATR params, hard limits |
| `trading_filters.yaml` | Symbol / exchange denylist and allowlist |
| `trading_instructions.md` | Yours to write, if you want: what every LLM that `triggers run` calls is told before anything else |
| `strategy_runtime.yaml` | Deployed strategies (module, class, conids, bar size, `auto_execute`, params) |
| `data_refresh.yaml` | Declarative data-refresh jobs: universe × bar size × days |
| `pycron.yaml` | The schedule of the cron jobs (refreshes, audit, backup, sleeve upkeep, preflight) |
| `logging.yaml` | Rich console + rotating file handlers |

Environment variables override config values (the upper-cased parameter name), with one exception: `PAPER_TRADING` is not read - the paper flag is always that of the resolved `trading_mode`. `TRADER_CONFIG` overrides the path of `trader.yaml`. A key that `trader_service` does not understand is a *configuration finding*: the service starts, `mmr status` and `mmr verify` show the finding, and every opening is refused until the file is corrected.

### IB Gateway Container Settings

The IB Gateway container (`ghcr.io/gnzsnz/ib-gateway`, pinned to 10.53.1b; override with `IB_GATEWAY_TAG`) is configured via environment variables in `docker-compose.yml` and `.env`:

| Variable | Default | Purpose |
|----------|---------|---------|
| `TWS_SETTINGS_PATH` | `/home/ibgateway/tws_settings` | Persist runtime settings (auto-restart state, sessions) to a bind mount without overwriting Jts template files |
| `BYPASS_WARNING` | `yes` | Auto-dismiss precaution dialogs that IBC cannot handle |
| `SAVE_TWS_SETTINGS` | `"08:00 17:00"` | Periodic settings saves - without this, settings only persist on clean shutdown |
| `AUTO_RESTART_TIME` | `11:59 PM` | IB Gateway daily restart time (avoids 2FA re-authentication) |
| `VNC_SERVER_PASSWORD` | `trader` unless `.env` sets it | VNC password for gateway GUI access at `vnc://localhost:5901` |
| `MMR_GATEWAY_UPSTREAM_RECOVERY` | `restart` | What the watchdog's second trigger may do: `restart`, `report` or `off` |
| `MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE` | unset | Exactly `1` lets a LIVE gateway restart itself; a restart there is a full login that waits for a phone approval |

An edit to `.env` makes compose recreate the gateway container the next time the stack is brought up, which on a live account is an attended login. See the [ib-gateway-docker README](https://github.com/gnzsnz/ib-gateway-docker) for the full list of its variables.

## Project Structure

```
mmr/
├── trader/                        # Core library
│   ├── trader_service.py          # Trading runtime entry point
│   ├── strategy_service.py        # Strategy runtime entry point
│   ├── data_service.py            # Data service entry point
│   ├── mmr_cli.py                 # CLI: REPL + one-shot commands
│   ├── sdk.py                     # The client the CLI and the dashboard use (ZMQ RPC wrapper)
│   ├── container.py               # DI container
│   ├── config.py                  # Typed config dataclasses
│   ├── objects.py                 # Domain enums (Action, BarSize, etc.)
│   ├── common/                    # Logging, helpers, the ib_async boundary
│   ├── data/                      # DuckDB stores, journals, universes, bar quality, backup
│   ├── listeners/                 # IB, TwelveData and Massive.com adapters
│   ├── messaging/                 # ZMQ RPC, PubSub, MessageBus, the RPC handlers
│   ├── trading/                   # Trader, executioner, risk gate, sizing, proposals, the contracted order kernel
│   ├── strategy/                  # Strategy runtime, callback worker, AutoExecutor
│   ├── rebalance/                 # Target-weights rebalancer for paper sleeves
│   ├── lowfreq_live/              # Target weights and paper ledger of the low-frequency sleeves
│   ├── simulation/                # Backtester, walk-forward, statistics, lookahead checker
│   ├── research/                  # Low-frequency research harness
│   └── tools/                     # Idea scanner, depth chart, options chain
├── strategies/                    # Strategy implementations (examples and research)
├── tests/                         # The test suite
│   ├── invariants/                # The human-owned specification, and the execution model's judge
│   └── execution_model/           # The execution model's harness: catalogue, explorer, simulated gateway, seeds
├── scripts/                       # The services' launcher (start_services.sh), the gates (ty, CrossHair, mutation, coverage, execution model), monitors, data jobs, hooks
├── docs/                          # See "Documentation Map"
├── skills/                        # Agent skills: mmr-skill, mmr-loop-skill, mmr-verification, news
├── config_defaults/               # Bundled config templates
├── web/                           # The dashboard (port 7424)
├── pycron/                        # The cron scheduler
├── research/                      # Research write-ups and result files
├── sweeps/                        # Example sweep manifests
├── CLAUDE.md                      # The operating manual
├── docker-compose.yml             # IB Gateway + MMR containers
├── Dockerfile                     # python:3.12-slim-bookworm + the locked requirements
├── run.sh                         # The front door: start, stop, status, doctor, cli - in Docker, without it, or hybrid
├── docker.sh                      # Docker/Podman build and run helper (run.sh calls it)
├── requirements.txt               # GENERATED from uv.lock, hash-pinned; never edit by hand
└── pyproject.toml                 # Package config, 62 runtime dependencies, tool configuration
```

## Git Hooks

Install the local hooks once per clone, after `uv sync --all-extras`:

```bash
uv run python scripts/install_git_hooks.py
```

There are eight hooks in `.pre-commit-config.yaml` and one native push hook:

- **Credential guard** - `.env` and `.env.*` files are ignored at every directory level; `.env.example` is allowed for placeholders. The commit hook checks the entire staged index, including files added with `git add -f`. The push hook checks the full history of every branch or tag being pushed, including files added and later deleted or renamed: a rejection there means removing the file from the affected commits, not deleting it in the latest one. The guards read filenames only and never print credential values.
- **Private-values guard** - compares what a commit adds, its message and the history of every pushed ref with a local list of the operator's private values kept outside the repository. A found value is never printed. With no list the hook says `NOT ARMED` and passes.
- **Specification guard** - refuses a commit that touches both `tests/invariants/` and the implementation, and a commit that removes specification lines without the four-point argument in its message.
- **Type gate** - runs `ty` for any commit that touches Python under `trader/`.
- **Two manual-stage hooks** - CrossHair and the execution model's tier 2, too slow for every commit. Run them through their scripts: [Run the gates](#run-the-gates).

The installer refuses to overwrite an unrelated push hook. These are local protections: hooks must be installed in each clone and can be bypassed with `--no-verify`, and `git cherry-pick` does not run the commit hooks. They do not scan for credentials copied into other filenames or into `.env.example`. There is no CI behind them.

## Testing

The short version: [How this is verified](#how-this-is-verified). The commands are under [Run the gates](#run-the-gates). For a quick check after a change, run the files that reach it, the specification, and the type gate:

```bash
uv run python -m pytest tests/test_risk_gate.py -q --timeout=120      # one file
uv run python -m pytest tests/invariants/ -q --timeout=120            # the specification
uv run python scripts/ty_gate.py                                      # types
```

Use `uv run`, after `uv sync --all-extras`: a bare system interpreter lacks some dependencies and errors at collection. All tests use temporary DuckDB / SQLite stores and a modeled broker or a simulated gateway below a real `ib_async`; none needs an IB session, and the suite's own guards keep it from touching a running stack, the live configuration directory or the operational logs. `tests/test_ibrx_async.py` is left out of every whole run - it holds long-lived mocked tasks that flake beside the rest of the suite - and can be run alone.

<details>
<summary>Where to start reading the tests</summary>

| If you want to see | Read |
|---|---|
| A property that names a harm | `tests/invariants/test_reduction_capacity.py` (no book of working orders lets an exit oversell the position), `tests/invariants/test_gates_both_paths.py` (no unauthorised opening and no exit refused, on both order paths) |
| The placement chokepoint | `tests/test_chokepoint_sink_evidence.py`, `tests/test_coordination_cancel_step.py` |
| An exit differential | `tests/test_close_reduce_only_exit_differential.py` (the pattern), `tests/test_position_picture_exit_differential.py` (the 252 cells of the example) |
| A state machine on real components | `tests/test_executor_lifecycle_machine.py` (the real `AutoExecutor`) |
| A real `ib_async` under test | `tests/ib3_harness.py`, `tests/test_acceptance_real_wrapper.py`, `tests/reconnect_harness.py` |
| The execution model | `tests/invariants/execution_spec.py` (the judge), `tests/invariants/test_execution_path.py` (the pinned sequences), `tests/test_execution_model.py`, `tests/execution_model/` (the harness) |
| How tests are kept off the real system | `tests/conftest.py`, `tests/test_tests_cannot_reach_docker.py`, `tests/test_tests_cannot_reach_live_config.py` |
| The gates' own wiring | `tests/test_verification_wiring.py`, `tests/test_kernel_purity.py`, `tests/test_mutation_gate.py` |
| Core logic | `test_backtester*`, `test_backtest_stats`, `test_backtest_params`, `test_backtest_store`, `test_sweep`, `test_position_sizing`, `test_portfolio_risk`, `test_risk_gate`, `test_idea_scanner` |
| Stores and messaging | `test_duckdb_store` (including concurrent writers), `test_event_store`, `test_proposal_store` (state machine), `test_position_groups`, `test_clientserver_rpc`, `test_serialization_security` |
| Runtime and integration | `test_trading_runtime`, `test_executioner`, `test_strategy_runtime_reconcile`, `test_propose_approve_integration` (propose → approve → execute, plus failure paths) |
| Fills without lookahead | `tests/test_backtester.py::TestBacktester::test_no_lookahead_fill_at_next_bar_open` |

</details>

Counts, timings and what each whole run found are in [docs/VERIFICATION_2026-12.md](docs/VERIFICATION_2026-12.md), section 5, and [docs/BEHAVIOUR.md](docs/BEHAVIOUR.md), "Testing".

## Documentation Map

**Living documents** - kept true of the current tree:

| Document | What it is for |
|---|---|
| [CLAUDE.md](CLAUDE.md) | The operating manual: architecture, the rules, the full CLI, configuration, logging, testing |
| [docs/BEHAVIOUR.md](docs/BEHAVIOUR.md) | The long record behind it: every dated behaviour change with its reasons, measurements and limits. A reference to search |
| [docs/VERIFICATION_2026-12.md](docs/VERIFICATION_2026-12.md) | The verification in one document: the question, the method, the work packages, the defect register, how to run the gates, the limits |
| [docs/REMEDIATION_2026-12.md](docs/REMEDIATION_2026-12.md) | The record: every merged repair unit by unit, what it changed for exits, what is not built, the checks on the paper account, the open questions for the owner |
| [docs/EXECUTION_MODEL.md](docs/EXECUTION_MODEL.md) | Manual of the execution model: what it claims, what it cannot show, how to run it and read a verdict, the pinned findings |
| [tests/execution_model/UNVERIFIED.md](tests/execution_model/UNVERIFIED.md) | Every behaviour of the simulated gateway that has no measurement behind it |
| [docs/VERIFICATION_TUTORIAL.md](docs/VERIFICATION_TUTORIAL.md) | "Hardening the LLM programming loop": types, properties, contracts, symbolic execution and mutation testing taught from scratch |
| [tests/invariants/README.md](tests/invariants/README.md) | The specification's policy, and the four-point protocol for revising a property (its contents table describes 16 of the 98 test files) |
| [docs/STRATEGY_EXECUTION_CONTRACT.md](docs/STRATEGY_EXECUTION_CONTRACT.md) | What the execution path promises, and its supported limits |
| [docs/TRIGGERS.md](docs/TRIGGERS.md) | Being woken instead of polling: conditions and their joins, `triggers wait`, what happens to signals while the agent is busy |
| [docs/MONITORING.md](docs/MONITORING.md) | Operating a live session: monitors, pulse lines, gateway recovery, escalation policy, triage order |
| [docs/STRATEGY_EVALUATION.md](docs/STRATEGY_EVALUATION.md) | What a backtest cannot tell you about itself, and the thresholds for arming a strategy |
| [docs/RESEARCH_LOG.md](docs/RESEARCH_LOG.md) | Dated research findings with their numbers; append-only |
| [docs/SAFETY_ROADMAP.md](docs/SAFETY_ROADMAP.md) | The staged safety-hardening plan: what shipped, what is designed |
| [docs/AUDIT_ROADMAP.md](docs/AUDIT_ROADMAP.md) | The code backlog |
| [docs/REBALANCE.md](docs/REBALANCE.md), [docs/LOWFREQ_LIVE.md](docs/LOWFREQ_LIVE.md) | The target-weights rebalancer and the monthly runbook of the paper sleeves |
| [skills/](skills/) | What an agent loads: [commands](skills/mmr-skill/SKILL.md), [the loop](skills/mmr-loop-skill/SKILL.md), [the verification rules](skills/mmr-verification/SKILL.md), [news](skills/news/SKILL.md) |

**Dated records** - true of the day they were written, kept for provenance:

| Document | What it records |
|---|---|
| [docs/AUDIT_2026-07.md](docs/AUDIT_2026-07.md) | The July 2026 audit and its remediation |
| [docs/ARCHITECTURE_REVIEW_2026-09-08.md](docs/ARCHITECTURE_REVIEW_2026-09-08.md), [docs/REMEDIATION_2026-09-08.md](docs/REMEDIATION_2026-09-08.md) | The September 2026 architecture review and its remediation report |
| [docs/AUDIT_2026-11-14.md](docs/AUDIT_2026-11-14.md) | The November 2026 audit: what was fixed, and a ranked list of what was still open |
| [docs/MUTATION_REBALANCE.md](docs/MUTATION_REBALANCE.md), [docs/INVARIANTS_PROPOSED_REBALANCE.md](docs/INVARIANTS_PROPOSED_REBALANCE.md) | The mutation ledger and the promoted invariants of the paper-sleeve order path (September / October 2026) |
| [LLMVM-PROGRESS.md](LLMVM-PROGRESS.md) | A May 2026 change log: making the CLI and its helpers friendlier to an LLM |

Background reading, not about the system itself: [docs/finance_notes/](docs/finance_notes/INDEX.md).

`docs/OPERATIONAL_STATE.md` - live positions, stop levels and the armed roster - is deliberately not in this repository: see [docs/OPERATIONAL_STATE.README.md](docs/OPERATIONAL_STATE.README.md).

## Dependencies

Runtime: `ib_async` (3.x), `duckdb`, `pyzmq`, `msgpack`, `dill`, `reactivex`, `pandas`, `numpy`, `pyarrow`, `pydantic`, `deal` (contracts execute at runtime), `rich`, `prompt-toolkit`, `twelvedata`, `massive` (Polygon.io), `exchange-calendars`, `pandas-market-calendars`, `scikit-learn`, `vectorbt`, `matplotlib`, `fastapi`.

Development only (never in the container): `pytest`, `hypothesis`, `ty`, `crosshair-tool`, `mutmut`, `pre-commit`.

The project is uv-managed: `uv sync` for the runtime, `uv sync --all-extras` for the development tools. The full list is in `pyproject.toml`; `requirements.txt` is generated from `uv.lock` with hashes and is what the image installs, so the container runs exactly the set the tests ran against.

## License

Fair-code: Apache 2.0 with Commons Clause.
