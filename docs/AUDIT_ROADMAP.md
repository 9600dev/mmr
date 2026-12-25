# MMR Audit — Remaining-Work Roadmap

The [September 2026 remediation report](REMEDIATION_2026-09-08.md) maps all 39
findings from the [2026-09-08 architecture review](ARCHITECTURE_REVIEW_2026-09-08.md)
to implementations, [pinned regressions](../tests/review/README.md), performance
evidence and final verification status. The current
[strategy execution contract](STRATEGY_EXECUTION_CONTRACT.md) states the
supported behavior and limits. Completion labels below describe the earlier
remediation scope; consult the September report for the later work on those
same boundaries.

**The records, in order, and which backlog lives where (2026-12-20).**

1. [`AUDIT_2026-07.md`](AUDIT_2026-07.md), the July audit. Clusters A to G of
   this file were distilled from it and from live paper operation.
2. The September 2026 review and its remediation report (above).
3. [`AUDIT_2026-11-14.md`](AUDIT_2026-11-14.md). Its Part B is the ranked list
   of what that audit left open, last reconciled with the December units on
   2026-12-15.
4. The December 2026 verification and remediation of the trade-execution
   path: [`VERIFICATION_2026-12.md`](VERIFICATION_2026-12.md) (what was
   assessed, how it is tested, what is not covered),
   [`REMEDIATION_2026-12.md`](REMEDIATION_2026-12.md) (the record: one entry
   per merged repair) and [`EXECUTION_MODEL.md`](EXECUTION_MODEL.md) (the
   end-to-end model's manual).

Open work is listed in three places, and an item belongs to one of them:

- **The order path** - anything between a signal or an operator command and
  a broker order - is NOT tracked here since December. Its backlog is the
  record's "Open questions for the owner" and "Not built", and the execution
  model's pinned findings (the manual, section 10).
- **This file** holds the rest: the command line (Cluster F), what is left of
  Cluster G, 23x5 trading (H), the bar store (I), gateway recovery (J) and
  what the paper session of 2026-12-20 found (K). "What is open", at the end,
  is the short list.
- **Part B of the November audit** holds what that audit left open, group
  by group (execution, IB and messaging, the strategy runtime, backtests,
  data and operations, the interface); read it before arming anything.

Scoping for the architectural-tier items left after the confirmed-bug remediation
(passes 1–4, all merged to `master`). These are **design changes**, not bug fixes:
each links IB/broker truth to internal state, or hardens a subsystem. Ordered by
value-to-capital-safety, with effort (S ≈ half-day, M ≈ 1–2 days, L ≈ 3–5 days),
risk, and a paper-validation plan for each.

Legend: **effort** S/M/L · **risk** = blast radius if the change is wrong.

Source material: [`AUDIT_2026-07.md`](AUDIT_2026-07.md) — the 20-reviewer audit
these items were distilled from (historical; its confirmed bugs are remediated).

---

## Cluster A — Order lifecycle & broker-truth reconciliation  ★ highest value

The single biggest gap. Today internal state (proposals in DuckDB, the in-memory
book) and broker reality can silently diverge. Three related pieces that share
one new component — an **OrderLifecycleTracker** that subscribes to
`orderStatusEvent` + `execDetailsEvent`, and is the one place order truth flows in.

### A1 — Order success from IB ack, not the local echo  ✅ DONE (paper-validated)
- **Problem** (`trading_runtime.py:956`): `place_expressive_order` treats the
  `placeOrder` echo (a `Trade` object comes back) as success. IB-side rejection
  (`orderStatus.status ∈ {Cancelled, Inactive, ApiCancelled}` with a reject
  reason) is never observed, so a bracket can transmit with a rejected stop-loss
  and still be marked EXECUTED.
- **Approach**: after placing, await the first *decisive* `orderStatus` for the
  order id — accepted (`PreSubmitted`/`Submitted`/`Filled`) vs rejected — with a
  bounded timeout. On timeout, return the same UNKNOWN/reconcile result the
  approve() path already uses (don't guess). Reuse `_place_and_wait` which
  already has the Trade; extend it to watch status, not just the ack.
- **Risk**: touches the live order path; a too-tight timeout could report
  UNKNOWN on a slow-but-fine order (safe direction, but noisy).
- **Validate (paper)**: place a deliberately-rejectable order (e.g. absurd limit
  far outside NBBO, or an unsupported combo) and confirm it returns failure with
  the IB reason instead of success.

### A2 — Record fill / cancel / reject events  ✅ DONE (paper-validated)
- **Problem**: `EventType.ORDER_FILLED/CANCELLED/REJECTED` are defined but only
  `ORDER_SUBMITTED` is ever written. The risk-gate lookback and the audit trail
  are blind to outcomes.
- **Approach**: in the OrderLifecycleTracker, on terminal `orderStatus` /
  `execDetails`, write the corresponding event (with order id, fill qty/price,
  reject reason). Pure append; no control-flow change.
- **Risk**: low — additive, off the order-placement hot path.
- **Validate (paper)**: fill a market order, confirm an `ORDER_FILLED` row lands
  in the event store with the right qty/price.

### A3 — Startup reconciliation pass  ✅ DONE (paper-validated, report-only)
- **Problem** (`sdk.py:1419`, design): proposals are marked EXECUTED at
  *submission*, never confirmed against fills; after a trader_service restart the
  book is repopulated from `reqAllOpenOrders` but nothing re-syncs proposal state
  or verifies protective orders still exist. A crash between bracket legs leaves
  staged `transmit=False` orders at the gateway that no one reconciles.
- **Approach**: a reconciliation routine run once after connect + account-pin:
  pull `reqAllOpenOrdersAsync` + `reqExecutionsAsync` + positions, then
  (a) for each non-terminal proposal, match its `order_ids` against IB status and
  advance/repair (APPROVED-but-unknown → EXECUTED if filled, or FAILED if truly
  absent); (b) flag positions whose protective orders are missing; (c) surface a
  reconciliation report (log + optional dashboard panel). Read-only by default —
  it *reports* divergence and only auto-repairs proposal status (never places or
  cancels orders without a flag).
- **Risk**: medium — must be careful not to auto-act on transient
  reconnect-window states; gate any order action behind an explicit flag.
- **Validate (paper)**: approve a proposal, `docker restart mmr-mmr-1`
  mid-flight, confirm the reconciliation pass reports the correct
  filled/unfilled state instead of a stale EXECUTED.

**Status:** ✅ **Cluster A complete.** A1+A2 via `OrderLifecycleTracker`; A3 via
`reconciliation.py` + `mmr reconcile` (report-only). All paper-validated: real
fills recorded ORDER_FILLED/CANCELLED, and reconcile flagged a real
executed-still-working proposal and an unprotected position. Auto-repair of
unambiguous proposal-status divergences remains a deliberate future opt-in.

---

## Cluster B — IB historical-data timezone keying  ✅ DONE (paper-validated)

- **Problem** (`ib_history_worker.py:287`, `:329`): IB daily bars are timestamped
  at UTC midnight and null-row markers use the host machine's local tz, while
  Massive/TwelveData daily bars key at ET midnight. Cross-source merges shift a
  day, and `data summary` coverage is subtly wrong.
- **Approach**: normalise IB daily bars to the exchange/session date (ET for US,
  the contract's `timeZoneId` for intl) at ingest, matching the Massive
  convention; localise null-row markers to the requested tz, not the host's.
- **Risk**: medium — changes stored bar keys; needs a one-time check that
  existing data doesn't double-key. Backtest results on daily bars could shift by
  a day where it was previously wrong.
- **Validate (paper)**: download the same daily series via IB and via Massive for
  one US symbol, confirm the dates align 1:1 after the fix.

---

## Cluster C — Contract / universe resolution integrity

### C1 — idea-scanner location→exchange resolution  ✅ DONE (paper-validated: ASX/US)
- **Problem** (`idea_scanner.py:1229`): location-code parsing can resolve symbols
  on the wrong exchange (SMART fallback, TSE-vs-TSEJ, region tokens like `MAJOR`
  taken as an exchange). Feeds an LLM confidently-wrong instruments — a direct
  precision-principle violation.
- **Approach**: a vetted location→(exchange, primaryExchange) map for the
  documented codes; after resolve, assert the returned contract's
  primaryExchange matches intent and reject/skip mismatches (fail loud).
- **Risk**: medium — an over-strict map could reject legitimate resolutions;
  must be validated against live IB for each supported market (ASX/TSE/SEHK/…).
- **Validate (paper)**: resolve BHP/CBA (ASX), 0700 (SEHK), a TSE name; confirm
  each lands on the local listing, not a US ADR.

### C2 — universe resolver-cache invalidation  ✅ DONE (2026-07-02, `11ba9d62`; unit-tested)
- **Problem** (`universe.py:145`): the resolver cache is never invalidated and
  its hit path bypasses exchange/sec_type filters, so a stale/loose entry can win.
- **Approach**: key the cache on (conId/symbol, exchange, sec_type); invalidate
  on universe edits; make the hit path honour the same filters as a miss.
- **Risk**: low — localized; add a cache-key test.
- **Validate**: unit test — same symbol on two exchanges resolves distinctly.
- **Status, 2026-12-20:** built as described. The cache key is
  `(type(symbol), symbol, exchange, universe, sec_type)` and
  `invalidate_resolver_cache` runs on every update, insert and delete made
  through the accessor (`trader/data/universe.py`;
  `tests/test_universe_resolver.py`). It is an in-process guarantee: a
  catalogue write made by ANOTHER process is not seen by a running
  trader_service until that service writes a universe itself or restarts.
  Making it seen at once is one of the December units that were not built
  (the record, "Not built", D105 and the units behind it).

---

## Cluster D — Service robustness

### D1 — strategy_runtime run() EADDRINUSE restart-safety  ✅ DONE
- **Problem** (`strategy_runtime.py:655`): a crash-restart re-binds the RPC port;
  if the old socket lingers, EADDRINUSE turns any transient startup failure into
  permanent service death.
- **Approach**: set `SO_REUSEADDR` (and retry-with-backoff on bind), or detect
  and cleanly close a stale bind before re-binding.
- **Risk**: low.
- **Validate (paper)**: kill -9 the strategy_service, confirm it restarts and
  re-binds instead of crash-looping.

### D2 — strategy enabled-state persistence  ✅ DONE (paper-validated)
- **Problem** (`strategy_runtime.py:217`): enabled/disabled state isn't
  persisted and `WAITING_HISTORICAL_DATA` never transitions, so a restart can
  lose a strategy's enabled state.
- **Approach**: persist per-strategy state to DuckDB; restore on load; drive the
  WAITING→RUNNING transition off the history-ready signal.
- **Risk**: low.
- **Validate (paper)**: enable a strategy, restart strategy_service, confirm it
  comes back enabled.

---

## Cluster E — ibreactive resource leaks  ⏭️ SKIPPED (see note)

- **Problem**: `ibreactive.py:520` leaks two Rx subscriptions per snapshot on the
  hot ticker path; `:822` `get_shortable_shares` starts a streaming `reqMktData`
  that's never cancelled (IB market-data line leak); `:541` any IB message
  carrying the md reqId (incl. informational warnings) is escalated to an error.
- **Approach**: ~~ensure snapshot paths dispose both subscriptions~~ (D63, below); add
  `cancelMktData` for the shortable-shares stream; filter `:541` to genuine
  error codes (not IB info codes).
- **Risk**: medium — IB-runtime lifecycle; over-cancelling could kill a live
  feed. Validate carefully in paper (watch md-line count over many snapshots).
- **Validate (paper)**: loop 100 snapshots, confirm IB market-data line usage
  returns to baseline (no monotonic growth).
- **DECISION (skipped):** on inspection, 520/541 live in `__subscribe_contract` —
  the *live* long-lived ticker-subscription path (just fixed for reconnect); a
  "fix" there risks regressing the strategy feed. 822 is a minor infrequent leak
  whose only safe fix needs subscriber ref-counting (cancelling a shared
  contract stream would kill a strategy). Poor risk/reward on the hot path.
- **Snapshot subscriptions: done 2026-12-15 (remediation unit D63; BUG-106, owner decision 35).** A quote request now ends the two subscriptions it made (its relay on the shared tick stream and its error filter) on every way out - answered, answered in part, refused, given up on, cancelled - and writes nothing to IB in doing so; the long-lived relay of `subscribe_contract` is untouched (`tests/invariants/test_quote_request_leaves_feed.py`). Three cold quotes used to take the subscriber counts from (1, 0, 0) to (4, 3, 3). The paper validation above (100 snapshots beside the running roster streams) has NOT been run.
- **Status, 2026-12-20.** The shortable-shares stream is closed as well:
  since the ib_async 3 port (2026-12-08, `4becfd20`) `get_shortable_shares`
  closes the stream it opens and leaves alone a stream that was already live
  for the instrument. Left of this cluster: the third item (an informational
  IB message that carries a market-data request id is escalated to an error)
  was not re-checked against the tree, and the paper validation of 100
  snapshots is still owed.

---

## Cluster F — narrow CLI / polish  (S each, low risk)

- **Options `--json` stdout** (`mmr_cli.py:8718`): options buy/sell emit Rich
  console lines that corrupt `--json`; guard rendering behind `_json_mode`.
- **Sweep exception safety** (`mmr_cli.py:6001`): one unexpected job exception
  (or parent crash) leaves the sweep half-finalised; wrap per-job + finalize.
- ~~**Sweep SIGINT-restore**~~ (closed 2026-12-22, RESEARCH-10) (`mmr_cli.py:5841`): save/restore the handler
  (deferred earlier as a re-indent; do it with a small context manager).
- **Data-download trader_service probe leak** (`mmr_cli.py:7323`): dead cleanup
  branch leaks the RPC client on a failed probe.
- **Status, 2026-12-20:** open, and not re-checked item by item. The line
  numbers are of July 2026 (`mmr_cli.py` has since grown to more than 18,000
  lines). Checked today: the sweep still installs its SIGINT handler
  (`_run_sweeps_async`) without restoring the previous one. For the options
  item, the December work changed how an option order's reply is READ (the
  record, U22); whether its console lines still reach stdout under `--json`
  was not checked.

---

## Cluster G — Discovered in live paper operation (2026-07-03)

Found while running the ASX/US ORB+VWAP strategies live (paper). The live-trading
path for bar-based strategies was rebuilt this session — see commits c905427
(ORB on_prices + exchange-aware session), 6ee8292 (tick→bar resampling layer),
f6d48ff (VwapReclaim on_prices). These are the residual robustness items.

### G1 — mass-enable of strategies can time out the enable RPC under DB contention  (S, low risk)

- **Symptom:** enabling many strategies in quick succession (observed: 11 at once
  after a restart) produced one `enable_strategy: RPC call ... timed out after
  6000ms` plus a burst of asyncio slow-callback warnings, all at startup.
- **Mechanism:** each `StrategyRuntime.enable_strategy` calls
  `_persist_enabled()` (D2), which does a DuckDB DELETE+INSERT to `strategy_state`.
  N simultaneous enables → N writes to a DB also serving event_store, priming
  reads, and a concurrent reconcile. Under `DuckDBConnection.execute_atomic`'s
  IOException backoff (up to ~45s), one enable's write can exceed the client's
  6s RPC timeout. The `strategies enable` CLI then reports the cosmetic
  "Enable failed: None" even though the server completes the write and the
  strategy ends up RUNNING.
- **Impact:** none observed — self-resolving; every strategy ended up enabled.
  Latent edge: under heavier contention a write *could* fail after retries and
  leave a strategy not-enabled while the client already gave up.
- **NOT caused by** the new priming/resampling (priming is lazy/on-first-tick,
  not on the enable path).
- **Fix options (offline, pick one):** (a) stagger enables in the CLI loop with a
  small delay; (b) raise the enable RPC timeout; (c) make `_persist_enabled`
  fire-and-forget / off the RPC-reply path; (d) batch multiple enables into one
  RPC + one DB write. (a) or (d) preferred.
- **Validate:** enable 10+ strategies in a tight loop under concurrent load,
  confirm no enable RPC timeout and all reach RUNNING.
- **Status, 2026-12-20:** partly overtaken, not closed. The client's budget
  for the enable RPC is 125 s, not 6 s (`MMR.enable_strategy(..., timeout=125.0)`,
  since 2026-09-14), so the symptom as described needs far heavier contention.
  December bounded the other direction: the save of a DISABLE waits at most
  15 s, is answered as a failure when it could not be saved, and is retried
  by every reconcile pass until it lands (`unsaved_disables`; the record,
  U11, D31, C48). An ENABLE that could not be saved is not retried. None of
  the fix options (a) to (d) is built and the validation was not run.

### G2 — IB market-data-farm status codes logged at ERROR  (XS, cosmetic) — **FIXED 2026-07-16**

> **Fix shipped:** `__handle_error` now logs 2103/2105/2119 at INFO
> (`ibrx farm status:` prefix); `error_subject.on_next` still fires for them,
> so upstream-connectivity tracking is unchanged. 2110 (total outage)
> deliberately stays at ERROR. The `ibreactivex` logger is also routed into
> `trader_service_<ts>.log` now, so these lines are monitorable in one file.

- **Symptom:** during the nightly IB Gateway restart/reconnect, farm-status
  messages (`errorCode 2119` "Market data farm is connecting", and the related
  2103/2105 "farm disconnected") are logged at ERROR by `ibreactivex`
  (`__handle_error`). Observed 3× on one reconnect.
- **Mechanism:** `__handle_error` early-returns (suppresses) only the "farm OK"
  codes (2104/2106/2107/2158); the transient "connecting/disconnected" farm
  codes fall through to the ERROR log path.
- **Impact:** none functional — pure log noise, but it can mask a real error in a
  `grep -i error` scan (as it briefly did in this review).
- **Fix:** add 2103/2105/2119 (and 2158 if not covered) to the suppressed/INFO
  set in `__handle_error`, or log all `reqId == -1` farm-status codes at INFO.
- **NOTE:** the reconnect itself recovered cleanly (reentrancy guard fired,
  subscriptions republished, all strategies stayed RUNNING) — this is only about
  the log level of the status messages, not the reconnect behaviour.

### G3 — `get_status` reports connected/upstream-OK while the IB socket is dead  (S, medium value)

> **Detection layer shipped 2026-07-16** (the flags themselves are still not
> fixed — the root-cause item below remains open): (1) `ping_ib` RPC does a
> LIVE reqCurrentTime round-trip with a 5s deadline — the honest probe a
> frozen flag can't fake; (2) both services emit a 30s `pulse` line
> (strategy side includes `ticks_60s` per conId — zero during market hours =
> dead feed, THE signature of this outage); (3) `mmr verify` asserts
> ping_ib + roster + tick flow post-restart and exits non-zero on FAIL;
> (4) compose healthchecks surface a hung gateway as `(unhealthy)` in
> `docker ps`. See docs/MONITORING.md.

- **Symptom (2026-07-05):** IB Gateway's 23:59 auto-restart hung (stuck login
  dialog, API port never opened). trader_service retried reconnection every
  ~130s for **10.5 hours** (289 attempts) — yet `mmr status` reported
  `connected: true, ib_upstream_connected: true` the whole time. The only
  honest tell was the (stale) `account_values_warning`.
- **Mechanism:** `ib_upstream_connected` is driven by IB error codes
  (1100/1102/2103/…). When the *socket itself* dies, no error code ever
  arrives, so the flag freezes at its last value. `connected` likewise doesn't
  reflect the live socket state during a reconnect loop.
- **Impact:** a dead gateway is invisible to `status` and to any monitoring
  built on it. The 2026-07-04 outage would have silently killed Monday's
  open had it not been caught manually.
- **Fix:** `get_status` should surface socket truth: `ib.isConnected()`,
  reconnect-loop state (attempt count, time since last success), and flip
  `ib_upstream_connected` to false/unknown while disconnected. The CLI
  pre-flight check should treat "reconnecting" as down.
- **Validate (paper):** stop the gateway container, confirm `mmr status`
  reports disconnected within one reconnect cycle.
- **Status, 2026-12-20: the root cause is fixed; the note at the head of this
  item is of 2026-07-16.** Losing the local socket clears
  `ib_upstream_connected`; `ib_answering` (with `ib_silent_s`) is the answer
  to a live round trip each pulse starts and reads `None` while the socket is
  down (2026-11-16); four unanswered live requests in a row force the
  reconnect path (2026-12-09); the data farms the gateway reports broken are
  shown and all of them broken for 60 s is an ERROR; and a gateway that is
  logged out of IBKR with its API port open is restarted by its watchdog on
  paper (2026-12-11; Cluster J has what is not established about that). The
  REPL prompt shows a link warning. Seen on the paper stack on 2026-12-20
  with the gateway container restarted: the pulse read `ib_connected=False
  ... setup=pending` and the trader reconnected on its third attempt, 15 s
  after the drop.

### G4 — SDK status `open_orders` counts order *updates*, not open orders  (XS, cosmetic)

- **Symptom:** `mmr status` showed `open_orders` climbing 6 → 8 → 10 across
  gateway reconnects while `mmr orders` (broker truth) showed 1 (the PLS stop).
- **Mechanism:** `sdk.py:2578` computes `sum(len(v) for v in orders.values())`
  over the book's per-orderId *update-history lists*; every reconnect re-report
  appends entries. The risk gate is unaffected — it uses
  `book.get_open_order_count()` (deduped by orderId, active statuses only).
- **Fix:** count distinct orderIds with an active latest status (reuse
  `get_open_order_count` via RPC instead of recomputing in the SDK).
- **Status, 2026-12-20:** the symptom is fixed, the two counts are still two.
  `MMR.status()` counts the trades whose latest status is not terminal, so
  re-reports no longer inflate it. But it is still computed in the SDK, by
  bare order number over every account, while the server's count (the risk
  gate's and the pulse's `open_orders`) is since December one per order
  identity (client id + order id, or permId) of the pinned account
  (the record, D39): beside manual orders or another client's orders the two
  can differ. Reusing the server's count over RPC is not built.

### G6 — Strategy signals never execute: the auto-execute path does not exist  ✅ DONE (paper-validated live 2026-07-05)

> **Built** as `trader/strategy/auto_executor.py` + strategy_runtime hooks, per
> the design constraints below. 42 unit tests (`tests/test_auto_executor.py`).
> **Live paper validation** (Sunday evening, ASX closing auction): a test
> strategy's BUY signal flowed ticks → bar → on_prices → Signal →
> AutoExecutor → propose (auto-sized 55 sh FMG) → approve → IB ACK
> (PreSubmitted MKT order, proposal #14 EXECUTED); a second bar's BUY was
> correctly skipped (no pyramiding); a *separate process* was also refused by
> the shared attribution DB; after cancelling the unfilled order, reconcile
> correctly marked the attribution CLOSED_EXTERNALLY. Time exits + SELL-close
> + broker-clamping are unit-tested but did not run live (market closed by
> validation time) — watch the first real session. Kill switch:
> `MMR_AUTO_EXECUTE_DISABLED=1`.

- **Symptom (2026-07-05 ASX session):** orb_wds emitted a BUY at 17:39 PDT
  (correct ORB timing), it was logged, written to the event store, and
  published — and nothing happened. No proposal, no order, no trade. Same for
  orb_bhp on 2026-07-02.
- **Mechanism — the pipeline dead-ends at the MessageBus:**
  `strategy_runtime.py:403-420` (signal → log → event store →
  `zmq_messagebus_client.write('signal', signal)`) is the *entire* signal
  handling. Nothing anywhere subscribes to the `'signal'` topic. The
  `auto_execute` flag is loaded from YAML, surfaced in `strategies` output
  (commit 5e79c5a), carried in StrategyConfig/StrategyContext — and never read
  by any execution logic. `git log -S auto_execute` confirms no consumer was
  ever written; the strategy-side execution half was simply never built.
- **Also missing live:** `Signal.max_hold_bars` / `close_by_time` time-exits
  are backtest-only by documented admission (`strategy.py:23-30`) — VwapReclaim
  sets `close_by_time` on every entry signal, so even with an executor its
  positions would never flatten EOD without this.
- **Design constraints for the fix** (match the backtest semantics that
  validated these strategies):
  - Long-only: BUY opens (one position per conid per strategy, no pyramiding),
    SELL closes the held quantity, SELL-when-flat is a no-op
    (`backtester.py:372-424`).
  - Sizing via `PositionSizer` (confidence=probability, risk from signal) —
    same knobs the propose pipeline uses.
  - Route through the existing machinery, not around it: proposal record for
    audit + executioner path (trading filter + risk gate already live there).
  - Honor `paper_only` and account-mismatch guards.
  - Time-exits: a small scheduler in strategy_runtime that synthesizes SELLs
    for `close_by_time`/`max_hold_bars`, mirroring `backtester.py:469-515`.
  - Idempotency across reconnects/restarts (signal dedup by (strategy, conid,
    bar-timestamp) — the event store already has the data).
- **Validate (paper):** replay a session where a strategy signals; confirm
  proposal → order → fill → position, EOD flatten, and risk-gate rejection
  paths all land in the event store.

### G5 — ib_async decoder KeyError traceback noise after reconnect  (XS, cosmetic)

- **Symptom:** `KeyError: 81` traceback from `ib_async/wrapper.py:874`
  (`contractDetails` for a reqId with no `_results` slot) logged after a
  reconnect, with the full PLS contract dump (~40 lines of noise).
- **Mechanism:** a contract-details response from the pre-disconnect session
  arrives after reconnect; the wrapper's request table was reset.
- **Fix:** harmless upstream race — either suppress via logging filter on
  `ib_async.decoder` for this signature, or ignore.
- **Status, 2026-12-20:** open (CLAUDE.md lists it as known unfixed noise:
  16 tracebacks on 2026-11-05 after a 1100/1102 reconnect).

---

### G7 — test suite touches the live stack when it's running  ✅ DONE (2026-07-27, `30c48c1d`)

- **Symptom (2026-07-16 23:07):** while the deployed stack was live, a full
  `pytest tests/` run produced a burst of IB error-200 lookups for the
  fixture `conId=12345` in the LIVE trader_service log (reqIds 93–100) —
  caught within seconds by the session monitor.
- **Mechanism:** at least one test constructs a real ZMQ RPC client against
  the default `tcp://127.0.0.1:42001` instead of a stub; with the stack up,
  the request lands on the live service, which dutifully asks IB to resolve
  the bogus contract. Harmless today (read-only lookups, fail-loudly), but
  a test that PLACES anything would be a real hazard.
- **Fix:** find the offender (`grep -rl 12345 tests/` + audit RPCClient
  construction in tests), point tests at an unroutable port or an in-process
  stub server, and consider a `MMR_TEST_MODE` guard that refuses default
  ports under pytest.
- **Status, 2026-12-20:** fixed by the guard, not by finding one offender.
  `tests/conftest.py` sets `MMR_PYTEST=1` before any `trader` import and
  `clientserver._refuse_live_ports_under_pytest` then refuses a connection to
  the live RPC ports (42001, 42003, 42005) and the message bus port from
  inside pytest; `tests/test_live_port_guard.py` holds it. December added
  two guards of the same kind after a second incident (2026-12-11: a mutant
  of the CLI's container proxy ran real commands in the paper container):
  `docker` / `podman` resolve to refusing stubs for the whole session
  (`tests/container_runtime_guard.py`), and no test may read or write the
  live configuration directory (`tests/config_dir_guard.py`). All three
  cover pytest only: a script or a mutation driver run outside pytest needs
  the stubs and a scratch home by hand.

### G8 — quote-only ticks form bars that are dispatched to strategies  ✅ DONE (2026-07-26)

- **Symptom (2026-07-26, Sunday, ASX shut):** three out-of-hours ticks for WDS
  at 11:45 PDT produced a dispatched "bar", dropping the pulse's `bar_age_s`
  from 218,093s (correct — Friday's ASX close) to 263s. `orb_wds.on_prices` was
  called with a frame whose last bar never traded.
- **Mechanism:** `normalize_ticker` falls back to the bid/ask MIDPOINT when
  there is no trade price, so a quote-only tick carries a non-NaN `close`.
  `resample_ticks_to_bars` drops only NaN-close bars, so the quote becomes a
  real-looking OHLCV bar, and `on_ticker_next` dispatches it because the frame's
  last index changed. Nothing anywhere asks whether the exchange was open.
- **Why the existing gates miss it:** the auto-executor's stale-bar gate
  compares the SIGNAL's bar age to `3 x bar_size` — a quote-built bar is
  genuinely recent, so the gate passes it. The gate is blind to bars that are
  too RECENT-but-synthetic; it only catches bars that are too old.
- **Impact today is low, not zero.** ORB anchors its range on session-relative
  times, so an out-of-hours bar does not create a range, and no spurious
  out-of-hours fill appears in the ledger. But trailing indicators (EMA/ATR/VWAP)
  computed over the frame do ingest midpoint bars, and nothing structurally
  prevents a strategy from signalling on one.
- **DECIDED 2026-07-26 (operator): US extended-hours bars MUST reach
  strategies.** That settles the open question and, with the measurement below,
  determines the implementation.
- **The obvious cheap fix is therefore ruled out.** "Only dispatch bars that
  contain a trade" would have been calendar-free, halt-safe and venue-agnostic
  — but it would diverge from the backtester the roster was validated on.
  Measured in the live history DB:

  | | 1-min bars | zero-volume | share |
  |---|---|---|---|
  | GOOGL | 443,368 | 101,311 | 23.0% |
  | WDS | 101,840 | 4,869 | 4.8% |

  And those zero-volume bars ARE the extended-hours ones. GOOGL by hour
  (stored PDT; US RTH = 06:30-13:00 PDT):

  ```
  01:00-05:00  42-54% zero-volume   <- pre-market  (04:00 ET on)
  06:00        13.0%                <- 06:00-06:30 pre + RTH
  07:00-12:00   0.0%                <- RTH, every minute trades
  13:00-16:59  36-54% zero-volume   <- post-market (to 20:00 ET)
  ```

  So a fifth of GOOGL's extended-hours minutes have no trade, the backtester
  sees them, and suppressing them live would silently change what every US
  strategy computes.
- **Fix (given the above):** gate dispatch on the contract's exchange SESSION,
  with an explicit extended-hours window. Note `exchange_calendars` models RTH
  only — `XNYS`/`XNAS` report `open=09:30, close=16:00` and `market_times` is
  `None` — so the pre/post extension must be supplied per venue (US:
  -330 min / +240 min for 04:00-20:00 ET; ASX: RTH plus roughly +10 min for the
  closing auction, which is where WDS's real last bar lands). Day-level
  correctness comes free from `cal.is_session` and is what would have caught the
  observed Sunday case on its own.
- **The residual risk of the fix is worse than the bug**, so it needs care: a
  mis-specified window silently starves a strategy of bars, which costs real
  trades, whereas the bug currently costs a slightly polluted EMA. Suppressions
  must be logged and counted, not silent. Needs its own paper session — it
  changes what every live strategy sees.
- **FIXED 2026-07-26.** `trader/data/market_session.py` + a gate in
  `on_ticker_next`. `pandas_market_calendars` added as a runtime dep because
  `exchange_calendars` genuinely cannot answer this — verified by grepping the
  whole 4.13.1 package: zero files mention `market_times`, pre- or post-market,
  and `ExchangeCalendar.market_times` does not exist.
  - Window verified against our own stored history on both venues: NYSE
    pre 08:00 UTC / post 24:00 UTC vs GOOGL's 1-min bars spanning 08:00-23:59
    UTC; ASX open 00:00 / close 06:10 UTC vs WDS's real last bar at the 06:10
    closing auction.
  - Fails OPEN — unmapped venue, unparseable timestamp, calendar error and
    `secType` CASH/CRYPTO all dispatch. The asymmetry is deliberate: the bug
    costs a polluted moving average, an over-eager gate costs trades.
  - Suppressions are counted per conId and surfaced in the pulse as
    `oos_bars=[...]`, and logged once per (conId, day). A wrong venue mapping
    shows up as a rising count, not as a strategy that quietly stopped.
  - `bar_age_s` is deliberately NOT updated for a suppressed bar, so it keeps
    reporting the true last dispatched bar.

## Cluster H — US 23x5 trading (overnight session), since 2026-12-06

US equities trade 23 hours a day, 5 days a week since Sunday 2026-12-06 21:00 ET
(Nasdaq, NYSE Arca, Cboe EDGX, MEMX, 24X; NYSE itself did not extend — NYSE-listed
names trade overnight on the others). Sessions (ET): overnight 21:00–04:00,
pre-market 04:00–09:30, regular 09:30–16:00, post-market 16:00–20:00; exchanges
pause 20:00–21:00 Monday to Thursday. Overnight is limit orders only, with ±20%
price bands and restricted clearly-erroneous review; a trade after 20:00 ET
counts toward the NEXT trading day. At IBKR (Gateway 10.53+), "outside RTH" now
means 21:00–20:00 (T+1), the dedicated `OVERNIGHT` venue is retired (SMART
provides overnight liquidity), and a new EARLY session (20:00–21:00) has its own
time in force and `Order.includeEarly`.

**Measured on the paper gateway (10.53.1b, ib_async 3.1), 2026-12-08 21:15 ET** —
these replace what the list below used to assume from reading the code:

| Order, with the outside-RTH attribute | What IB did |
|---|---|
| LIMIT, marketable | **filled at once** (before 23x5 it rested until 04:00) |
| MARKET | **held**: "will not be placed at the exchange until 2026-12-09 09:30:00 US/Eastern" (399); the attribute is ignored (2109) |
| STOP, placed THROUGH the market | **did not trigger**; the attribute is ignored (2109). A stop is regular-session only |
| quotes | present, thin and jumpy: F 11.77 / 11.80, a minute later 11.68 / 12.55; PFE 28.58 / 29.30 |
| cumulative volume | restarts with the new trading day (PFE 4,360 at 21:14) |
| IB 1-minute history (`useRTH=False`) | now includes the overnight bars |

**Done (2026-12-09, commit `07df6b1`)**

- **H1. "Protective stops are live overnight" — they are not, and never were.**
  IB ignores the outside-RTH attribute for STP and TRAIL orders, so a
  protective stop sleeps from 16:00 to 09:30 exactly as it did before 23x5.
  Nothing to change in the order path. What it means is unchanged too: a
  position held overnight has no broker-side protection until the open, and
  the stop then triggers into the open like any gap. An STP LMT with a collar
  WOULD be live overnight; whether a thin, jumpy overnight book is a better
  place for a disaster stop to trigger than the next open is a strategy
  decision nobody has asked for, and nothing is armed.
- **H2. Limit orders fill overnight — an OPENING one now has to ask.**
  `market_session.overnight_open_refusal`: an opening LIMIT with the attribute,
  placed while the US regular and extended sessions are closed, is refused
  unless it opts in (`ExecutionSpec.allow_overnight`, `--overnight`) or drops
  the attribute (`--no-outside-rth`). Exits are never refused. A resting GTC
  limit placed in the day still trades at its own price overnight: the hazard
  was a marketable limit priced off an overnight quote, and that is at
  placement. No price band was added.
- **M1. Market orders.** The comment that said the attribute makes `mmr close`
  immediate out of hours was wrong and is corrected; `close` and `buy` / `sell
  --market` sent outside the regular session answer with a note saying IB holds
  the order until the open and that a limit order can trade before it. Nothing
  is converted automatically: a marketable limit into a 7%-wide book is not
  something to do on the operator's behalf.
- **M2. Fill trade date.** `rebalance.fills.trade_date_of` rolls at 20:00 ET
  (weekends to Monday).
- **M3 / M4. Overnight bars: backtests vs live.** IB's 1-minute history
  returns overnight bars since 23x5 and the store has them for the series
  primed from IB (December: PLTR 605 of 5,311 bars, GOOGL 235 of 5,284; none
  before December, none in the TwelveData-refreshed series). The live runtime
  never shows them to a strategy: `StrategyRuntime._filter_session_frame`
  filters every frame, HISTORY half included (this entry used to say the
  history half carried them - it does not). The backtester replayed whatever
  was stored. Both now use one function, `market_session.session_bar_mask`
  (`in_session` for a whole frame, pinned equal to it minute by minute for a
  week on four venues), and a run with session calendars (`--live-semantics`
  via the CLI) replays only those bars: no overnight session, and no ASX
  09:59 opening-auction minute (about 22 a month per ASX series, with real
  volume, which the live gate also leaves out). The run reports
  `session_bars_not_replayed` and is stamped `_session_bars: gated`; a run
  with `_session_calendars` and without that stamp replayed every stored bar.
  A run without calendars (legacy `accumulate`) is unchanged. The store keeps
  the overnight bars; `missing()` / `_incomplete_sessions` judge a session by
  the extended close, which is the session strategies read.

- **M5. Vendor daily bars - measured 2026-12-09, nothing to change.**
  TwelveData's daily bar is the REGULAR session: open = the opening auction,
  high / low = the regular-session extremes, close = the official close.
  Checked on PLTR, GOOGL and F for 2026-12-04, -07 and -08 against the stored
  1-minute bars split into overnight / pre / regular / post: GOOGL 12-08 traded
  291.33 pre-market and the daily high is 290.39 (the regular high); PLTR
  12-08 traded 172.70 pre-market and the daily low is 178.80; F 12-08 traded
  12.10 overnight and the daily high is 12.08. Prices did not change after
  storage on any day checked; volume was revised up by 0.3-0.8% on three of
  nine (late prints). IB's daily bars are requested regular-session too
  (`use_rth_for`).
- **L1. `orders` and `market-hours` know the overnight session.**
  `market_session.overnight_window` / `in_overnight_session` /
  `session_phase` read pandas_market_calendars' `NASDAQ_23_5` schedule (21:00
  to 03:55 New York before each trading day, from Sunday 2026-12-06; none
  before a holiday or at a weekend). `mmr orders` asks for a quote in that
  session (it showed none for a working order at 21:16 while `snapshot` had
  one); `market-hours` keeps `status` as the regular session and adds
  `session`: regular / extended / overnight / closed. The 20:00-21:00 pause
  reads closed (IBKR's EARLY session is not modelled).

**Decided against**

- **M6. Risk-gate day boundary.** The daily budgets reset at the container's
  local midnight (the host's zone; 03:00 ET). The proposal was 20:00 ET, the
  US trade-date roll — which is 12:00 in Sydney, the middle of the ASX session
  this account also trades. 03:00 ET is after the ASX close and before the US
  pre-market, in a US session opens now have to ask for. Left where it is; the
  caps it governs are off by default. If the container's zone ever changes, so
  does this boundary: it is an accident that happens to be right.

**Open**

- **L1 (the rest).** The preflight `tick_flow` check still keys on the
  regular session: ticks are mandatory only while a watched market's regular
  session is open. Left alone on purpose - overnight ticks are sparse and a
  mandatory check there would fail on quiet names.
- **L2.** Pulse metrics (`oos_bars`, `bar_age_s`) are noisy overnight.
- **L3.** `db_backup` (22:17 host time), `data_refresh_us` (23:00 ET) and
  `sleeve_upkeep` (23:30 ET) run during the overnight session.
- **L4–L6.** Calendar-date "venue day" logic, bars-per-year counting Sunday
  evenings, and a migration trap if `market_session` switches to
  `NASDAQ_23_5` (its `overnight` column and 03:55 close).
- The EARLY session (20:00–21:00, `Order.includeEarly`) is not used.

**Fine as is:** no `OVERNIGHT` routing anywhere; auto-executor opens are refused
outside the regular session; strategy entries are RTH-gated; IB daily history
uses `useRTH=True`; rebalance orders are RTH-only.

## Cluster I — Adjustment seams in the bar store (2026-12-09)

A source split-adjusts its whole history on the day it is asked; the store is
filled incrementally; a split between two runs left a split-sized jump where
the fetches met (SNDK, APH, MNST, CRWD, CTVA, ZIP on 2026-12-09, each repaired
by hand).

**Done.** Both download paths (`data refresh` / `data download`, `mmr history`)
fetch through `trader/data/adjustment_seams.py`: the stored bars beside the
window are compared with the source's, a constant ratio means the stored
history is on another basis, and then nothing from that fetch is written -
daily bars are re-downloaded whole (verified: no stored bar left behind on the
old basis), intraday bars fail the symbol with the repair command.

- **I5. TwelveData adjusts the pre-market bars of a split day twice** (found and
  repaired 2026-12-23). From 04:00 to 09:29 on the day of a split its intraday
  prices are divided by the split, and its volumes multiplied by it, although
  they were traded after it: MNST 2026-08-11 read 23.2 before the open and 46.4
  at it. `TwelveDataHistoryWorker` puts them back
  (`trader/data/split_morning.py` has the rule and the measurements): when a day
  opens more than 3% from its pre-market it asks the vendor's split list, and a
  morning that is off by the split listed for that day is multiplied back.
  Compared with Massive minute by minute the result agrees as well as the rest of
  the week does. **Left:** a split smaller than 3% is not looked for; a day with no bar
  between 09:30 and 16:00 is not judged; the bars of a running split day are
  as the vendor sends them (not measured).

**Open.**

- **I1. The strategy runtime's priming writes are not checked** (IB, intraday,
  the strategy's look-back window, `StrategyRuntime` history priming). After a
  split in a roster instrument the live frame's history half is on the old
  basis for up to `historical_days_prior` days, and the stored series keeps a
  seam the refresh path will not see (its own overlap is then on the new
  basis). The nightly audit's `large_jump` reports it when the price moves
  by more than 30% between two sessions (intraday series since 2026-12-22). The fix has the same shape - an overlap fetch and a rebuild of the
  look-back window - at the cost of one more IB history request per
  instrument per priming.
- **I2. A stored bar the source no longer returns, inside a forced window.**
  A forced download replaces the keys the source returns; a stored bar it does
  not return keeps its old value (MNST 2026-08-10 is such a day, on the
  current basis as it happens). The incremental path refuses a rebuild that
  would leave one on the old basis; the forced path does not look.
- **I4. Vendor 1-minute bars that carry a cumulative day volume** (found
  2026-12-09 while measuring M5; FIXED 2026-12-23, stored bars included; a
  second fault of the vendor's is OPEN). TwelveData's 1-minute series
  (`prepost=true`) contains isolated bars whose volume is the day's running
  total up to that minute, not the minute's: GOOGL 2026-12-04 has eight
  (10:02 5.2M, 10:28 6.9M, 11:06 8.5M, 11:12 8.8M, 11:14 8.9M, 11:20 9.3M,
  13:52 15.3M, 15:30 20.6M - rising through the day, on a 28.7M day), F
  2026-12-04 has one at 16:03 of 75.0M (the day's total was 76.5M), PLTR
  2026-12-01 two (11:38, 11:43, about 11M each). A fresh fetch returns the
  same values: it is the vendor's data, not a write-path fault. The sum of
  the regular session's 1-minute volume is then 0.8 to 3.7 times the daily
  bar's. Rough prevalence, last 60 days, US vendor series, opening and closing
  minutes left out: 9,708 of 20,498 symbol-days have a bar holding more than
  15% of that day's 1-minute volume (an upper bound - thin names do that
  honestly).
  **The rule** (`trader/data/running_total.py`): a volume equal to what traded
  before it that day, less 1% to plus five usual minutes, is a total, and what
  traded before is subtracted. 31,818 stored bars of 512 instruments since July 2026
  meet it, on nearly a third of the stock-days; 42 of 42 sampled were totals by Massive's bars. An excess
  above that is often a real trade and is left alone.
  **IB's tenth** had another cause: the bars were asked for on the stock's
  listing exchange. Since 2026-12-23 stream and history go through SMART.
  **The bars already stored** were repaired on the paper stack on 2026-12-23:
  TwelveData's from the stored series itself, by the same rule
  (`scripts/repair_running_totals.py --apply`, 31,817 bars), IB's by a forced
  download of the five instruments that had any. Another store needs both.
  **Open:** of 85,291 stock-days of the vendor's 1-minute series, 415 hold less
  than a fifth of the daily bar's volume (138 instruments on 2026-10-01, 27 on
  2026-09-30) and a fresh download returns the same; 1,062 hold more than one
  and a half times it, totals the rule cannot tell from trades. A backtest that
  reads 1-minute volume (a VWAP, ORB's relative-volume filter) reads them;
  prices are not affected. Massive's bars could take their place.
- **I6. A market order in a stock with no stream has no value in the audit
  trail** (found 2026-12-22): `could not value BUY ... (no limit, stop or cached
  price)`, although the opening was judged on a one-time quote. A daily turnover
  cap (off by default) values the order at its fill price; only while it is
  unfilled, or when it never fills, does the cap refuse the day's further
  openings as unevaluable. The repair is known and small
  (`TradeExecutioner._cached_prices` falls back on `_handed_on_for(contract)`);
  it changes the recorded value of every opening of the execution model, so all
  of the model's records have to be taken again and reviewed with it. Do it with
  the next change that needs that anyway.
- **I3. Sources that adjust for dividends.** None here does (measured on
  TwelveData; IB `TRADES` is split-adjusted only). One that did would read as
  rebased at every ex-date and be re-downloaded whole each time - correct, and
  expensive.

## Cluster J — Gateway recovery (2026-12-11): what is not established

The recovery for a gateway logged out of IBKR with its API port up (CLAUDE.md
"Behaviours changed 2026-12-11", `docs/MONITORING.md` "Gateway recovery") was
built from ONE occurrence of the state (2026-12-10, paper) and three weeks of
paper logs. Each item below is something the design had to assume; none blocks
the paper gateway, several should be answered before a live gateway is armed.

- **J1. What does a NEW API connection get from a gateway that is already
  logged out?** A handshake, managed accounts (an empty list is a fatal refusal
  at start), a 1100, the farm states? It decides whether a trader_service that
  started or reconnected DURING the outage can ever signal - today it cannot:
  evidence belongs to one connection, and a new one has heard no 1100. If the
  handshake does carry the 1100, subscribing to the error stream before the
  first connection would close the gap. Settled by a second, read-only client
  (`python -m trader.tools.ib_health`) against a gateway held in the state.
  **2026-12-12, paper, gateway logged out AND its network cut:** the handshake
  timed out (`connected: false`, no farms, no events). A trader started then has
  no socket and states `down`. Still open for the state with the network up.
  *2026-12-16 (remediation unit D29, `docs/REMEDIATION_2026-12.md`):* a part
  of this is settled for a RECONNECT, not measured: the login is judged again
  on every new connection, an empty account list is never taken for a wrong
  login (it is asked again at each pulse), and a list that lacks the account
  refuses every opening and says so at ERROR. What a logged-out gateway hands
  a new connection is still not known.
- **J2. Does a 1100 arrive DURING an internet cut longer than five minutes, and
  does the gateway then end behind the dialog?** The 2026-12-09 cut produced no
  1100 until the network returned. A longer one decides how often the
  reachability clauses are exercised, and whether a double cut reproduces the
  incident on purpose.
- **J3. Is the historical-data class reported broken when the session is lost
  while `ushmds` is idle?** "Every class of farm" can then miss, and the miss is
  only an ERROR (`NOT being stated for automatic recovery`). A cut started just
  after a 2107 "inactive" message would show it. If it misses, the market-data
  class alone is the fallback (one argument in `Trader._publish_gateway_state`).
- **J4. A long IBKR-side outage that shows as 1100 with every farm broken while
  the login server still accepts TCP** - would the gateway have resumed by
  itself? This is the residual wrong firing. No sample; `restart_log` will hold
  the first (as a `would-restart` line on an un-armed live gateway). Before
  arming live, leave it report-only over a few of IBKR's weekend maintenance
  windows and read that file: a `would-restart` line from one of them is this.
- **J5. Everything about live.** Does the live gateway re-authenticate in
  mid-session, how long do its 1100s last, how does its weekly re-authentication
  go, which `EXISTING_SESSION_DETECTED_ACTION` is set? Every margin was measured
  on paper. Read the live stack's own logs before arming it.
- **J6. Does a Client Portal login with the gateway's user name, then a short
  cut, produce this state?** A way to make the state on purpose, and a hazard on
  live: an armed recovery logs the gateway back in and displaces whoever was
  there, at most every 30 minutes, with a phone prompt each time. Use the hold
  file, or a separate user name for those uses.
- **J7. What did the incident's dialog say?** IBC logged only its title. Whether
  an in-place retry could ever work depends on it. At the next occurrence: the
  hold file gives the time to look over VNC before anything restarts.
- **J8. Is the clock skew between a host-run trader_service and the Docker VM
  ever above two minutes?** The 120 s rule would then silence the recovery. It
  says so in peacetime: `watchdog_state` reads `stale` and `mmr verify` WARNs.
- **J9. How long does the pinned gateway image stay usable?** The watchdog is
  written against this image's `run.sh` contract and its IBC. When the image
  moves to another controller, re-run the paper drill.
- **J10. The mutation baseline.** `trader/trading/gateway_recovery.py` is in the
  mutation scope and scored 98.8% on a targeted pass (seven derived
  equivalents); `scripts/mutation_baseline.json` does not list it yet. Recording
  it needs a FULL pass and a person (`scripts/run_mutation.sh baseline`).
  *2026-12-20:* still so, and it is one module of many: the baseline holds
  floors for 23 of the 72 modules in the mutation scope, recorded on
  2026-11-15, no mutation pass was made after the December remediation, and
  a pass through the runner cannot complete on the current tree until one
  test of the mutation oracle is put right
  (`docs/VERIFICATION_2026-12.md`, "Limits of this verification").
- ~~**J11. The older kernel's `deal.pure` / `deal.has()` contracts run at order
  time** and patch `socket.socket` / `sys.stdout` process-wide around every
  call. `gateway_recovery` was written to avoid that; the existing modules were
  not changed.~~ — **FIXED 2026-12-10** (`dcc47357`, during the execution
  verification; it is not one of the remediation's fix units): `@deal.has()` is
  removed and `@deal.pure` became `@deal.safe` on the 38 production functions
  that carried them, every pre / post / ensure contract is still evaluated, and
  purity is checked in the source by `tests/test_kernel_purity.py`
  (`docs/VERIFICATION_2026-12.md`).
- **J12. The login server is probed only while a statement counts.** A missing
  `Peer` in `jts.ini`, a probe that cannot run in the image, or a port that is
  out of reach is first discovered at the third check of an incident. The
  trader then says so within a pulse (`the watchdog is withholding the restart:
  it cannot tell whether IBKR's login server is reachable ...`; on a gateway
  that only reports, `Armed, it would be withholding the restart as well: ...`;
  both since 2026-12-11) - ten minutes into an outage, and no drill ever runs
  on live. Probing once at the monitor's start and
  publishing the answer (a field in `watchdog_state`, shown by `mmr verify`)
  would show it beforehand; it changes the monitor's start sequence and the
  state file's format, so it wants its own paper drill. Related: the probe
  tests the `Peer` port (4001) while this gateway logs in with `UseSSL=true`
  (port 4000). Both accept TCP from this network today.
  **2026-12-12, paper:** in the real image the probe answered `ok` while the
  network was up and `unreachable` while it was cut (peer `cdc1.ibllc.com:4001`,
  read from `jts.ini`), and the trader said `the watchdog is withholding the
  restart` one pulse after the third check. Probing at the monitor's start is
  still not built.
- **J13. A 1102 that says "All data farms are connected" does not clear the
  farm tracker.** A farm whose own OK never arrives stays in `farms_down`, and
  a later 1100 can meet a stale "every class broken". The statement still
  needs the 1100 unanswered for 600 s with no tick and no farm OK, so what is
  weakened is the corroboration, not the timing. Not measured: whether IB's
  sentence is always true of every farm it does not name.
- **J14. Two things a writer in the shared directory can leave behind.** The
  watchdog reads a statement file of any size (4 MB cost 0.7 s per check in the
  review, linearly), and a trader_service killed between `mkstemp` and the
  rename leaves a `.upstream_state.*` temporary that nothing removes. Neither
  can cause a restart, and the directory can already withhold everything (the
  `hold` file, an invalid stamp).
- **J15. What moves the tick clock on a logged-out gateway.** `held` starts
  again at every market-data batch: the trader reads `IBAIORx._md_last_tick_at`,
  which is written on every `pendingTickersEvent` batch, and ib_async marks a
  ticker pending on a `marketDataType` notice as well as on a price or a size.
  What a logged-out gateway answers to a NEW market-data request (an `mmr
  snapshot`, a quote poll) is not known. If it answers with such a notice, any
  periodic quote request keeps the statement from ever becoming old enough -
  said by the trader as `... not yet for long enough to be acted on: market
  data arrived Ns ago ...` (once per half hour, and the only ERROR there is
  in that state: it ends with what the watchdog last said it does with a
  statement that IS old enough), a miss and not a wrong restart. Settled in the paper
  drill: while the statement says `lost`, run one `mmr snapshot` and read the
  next pulse - if ` gateway=lost:Ns` starts again from 0, the tick clock should
  count price and size ticks only.
  **2026-12-12, paper:** `mmr snapshot` is refused by the CLI before it reaches
  the gateway (`IB Gateway is not connected to IBKR servers`); one `get_snapshot`
  RPC sent past it got no data in 15 s and ` gateway=lost:Ns` went on rising
  (429, 459, 489). So a quote request did not move the clock - with the
  gateway's network cut. With the network up (the 2026-12-10 state) it is still
  not known.
- **J16. A port that alternates closed and open at the check cadence fires
  neither trigger.** Each trigger clears the other's count, so closed / open /
  closed / open restarts nothing for as long as it lasts (seen over twelve
  checks in the review). Not expected of a real gateway - a port that closes
  stays closed until the JVM is back - and the trader says `down` and
  reconnects at each closure, which is visible in its own log.
- **J17. A `watchdog_state` with no time on it says nothing about how old it
  is.** A monitor that cannot read the gateway container's clock publishes
  `at=0` (it has no time to write), and since 2026-12-11 the trader reads that
  as the monitor's word - `the gateway watchdog has no clock ...: nothing will
  be restarted, by either of its triggers, until it has one` - and no longer
  as a line from 1970 ("NO gateway watchdog is reading it", with `mmr verify`
  advising a restart of the gateway to load a monitor that was running). The
  other side of that: such a line reads the same a second and a week after it
  was written, so a monitor that wrote one and then stopped is still reported
  as having no clock, not as absent. Both sentences say that nothing will be
  restarted, and the clock has to be repaired before either can change; the
  file's modification time, by the trader's own clock, would tell the two
  apart. No occurrence of a gateway container without a clock is on record.
- **J18. A statement written on a macOS host is not read by the gateway
  container.** Found in the first paper drill (2026-12-12): the stand-in run on
  the host got the watchdog to `1/3 checks` and then `statement unreadable or
  invalid; not counting`, in turn, for five minutes. The writer replaces the file
  (`os.replace`); through Docker Desktop's file sharing the container's entry
  for the name then still points at the old file - `cat` answers "No such file",
  `stat` answers with a size - until something lists the directory. From the mmr
  container the same replacement was read 240 times of 240 at four a second, so
  the deployed pair is not affected. A HOST-run trader_service (hybrid mode) is:
  its outage is not recovered, and the watchdog says why at every check. Two
  ways to close it, neither built: the watchdog lists the directory before it
  reads (changes the script: both shells, the wrong-script list, a drill), or a
  host-run trader is told at start that its statement cannot be read (it can
  see the watchdog's `invalid` verdicts). The same sharing delays what the
  container sees of a host `rm` (the `hold` file: up to about a minute).
- **J19. A gateway container restarted soon after a watchdog script change runs
  with no monitor at all.** Found 2026-12-12 on paper, minutes after the drill:
  the checkout had just replaced `scripts/ib_gateway_watchdog.sh` (a branch
  switch), the gateway was restarted two minutes later, and it came back with
  `mmr-watchdog.sh: No such file or directory` / `Recovery monitor exited
  (127); restarting monitor after 300s` - bound to the replaced file, for the
  life of that container run. A second restart, after another container had
  listed the directory, loaded the script. This is older than the session
  trigger (the port trigger's script is mounted the same way) and it is worst
  unattended: after a `git pull` on the live host, the first restart either
  trigger makes can leave the gateway unwatched, and the only sign is the WARN
  row of `mmr verify` and two lines in the gateway log. Ways to close it, none
  built: mount `scripts/` as a directory instead of three files (a lookup at
  exec time, not an inode fixed at start; changes compose and needs a recreate);
  have `run.sh` say at ERROR, through a file the trader reads, that the monitor
  could not start; make the trader's pulse name a stale `watchdog_state` (today
  only `status` / `verify` do). Until then: the three steps under "Deploying a
  change to the watchdog" in `docs/MONITORING.md`.

## Cluster K - found in the paper session of 2026-12-20

On Sunday 2026-12-20 (02:09 to 02:23 Sydney time, every venue closed, the
paper account) the operator's order commands were run against resting orders
and the trader's link to the gateway was dropped and restarted on purpose.
Nothing could fill and nothing traded; every order that was placed was
cancelled afterwards and the book was left as found. What the commands did
matched the documents. Five things were found beside that. None is about
what reaches the broker: each is something the operator is told or shown.
All five were repaired by 2026-12-22.

- **K1. `mmr proposals show` never checks the pinned conId.** *Closed
  2026-12-21: `main` connects for `proposals show`, as it does for `propose`,
  `session` and `reject`; with trader_service down the field says why it is
  not checked (`tests/test_proposals_show_asks_the_catalogue.py`; CLAUDE.md,
  "Behaviours changed 2026-12-21"). As found:* `proposals` is
  a local command (`_LOCAL_ONLY_COMMANDS` in `trader/mmr_cli.py`), so the SDK
  is not connected to trader_service when `MMR.proposal_detail` builds the
  review block, and `MMR._pinned_conid_review` (`trader/sdk.py`) asks
  trader_service's catalogue (`resolve_symbol`) for what the conId is. Its
  `con_id_check` therefore read `not checked: the local catalogue could not
  be asked what conId N is (Not connected. Call .connect() first.)` for every
  proposal looked at, with trader_service running. CLAUDE.md and the mmr
  skill tell the reviewer to read `con_id_check` before approving; from the
  command line, and from the skill's `proposal_show` helper, which runs the
  same command, it says nothing.
- **K2. The resize plan prints base-currency totals with a `$`.** *Closed
  2026-12-21: the plan carries `base_currency` and a `currency` per row and
  every amount is printed with its own (`tests/test_resize_plan_currency.py`).
  As found:* The bound
  and the plan's totals are in the account's base currency
  (`MMR.compute_resize_plan` sums `marketValueBase`, which is right: the
  bound is stated in base). `_handle_resize_positions` (`trader/mmr_cli.py`)
  prints them as `Resize Plan: $<current> → $<target>` and `the total will
  not reach $<target>` above rows whose `Curr Value` / `Target Value` are
  the instrument's own currency (`compute_resize_deltas` reads
  `marketValue`) and are printed with `$` as well. On an account whose base
  currency is not USD the two `$` are different currencies, and the rows do
  not sum to the total above them.
- **K3. An audit WARNING names the wrong cause.** *Closed 2026-12-22: the line
  names which of the two it was, `(no limit, stop or cached price)` or `(no
  exchange rate from <CCY> to the account currency)`
  (`tests/test_audit_valuation_warning_names_its_cause.py`). As found:*
  `TradeExecutioner._log_event`
  (`trader/trading/executioner.py`) logs `could not value <action> <qty>
  <symbol> for the audit trail (no limit, stop or cached price) — recorded
  as not evaluable` whenever the order's notional is not evaluable. That is
  also the outcome when the order HAS a price and `Trader.convert_notional`
  has no exchange rate to the account's base currency. Seen for an exit with
  a limit price placed right after a reconnect, before the new connection
  had delivered the rate. The exit went out, as designed; the line sends its
  reader to the price.
- **K4. An order refused while the socket is down is a multi-line ERROR per
  request.** *Closed 2026-12-22 for the LOG: `trader_exception` writes one
  line (the cause, then the two connection flags) and the call stack at
  DEBUG (`tests/test_refusal_is_one_log_line.py`). The reply the caller
  reads is the several lines it was. As found:* The refusal is built by `trader_exception(...,
  message='place_order()', ...)` (`trader/common/exceptions.py`, called from
  `trader/trading/executioner.py`), whose text is `place_order()` followed by
  `startup_time`, `last_connect_time`, `storage_connected`, `ib_connected:
  False` and a `call_stack`, each on a line of its own. The caller is
  answered `REJECTED: intent direct:<id>: place_order() ...` with all of
  them, and the log line is `ERROR::place_order()` with the reason on the
  lines after it: 23 such ERROR entries for the 23 requests asked during
  one outage. Each request was refused with `not_submitted`, which is
  right.
- **K5. `mmr --json status` does not carry `unsettled_reservations`.** *Closed
  2026-12-21: `MMR.status()` copies the field and `mmr status` shows it
  (`tests/test_status_carries_unsettled_reservations.py`). As found:*
  trader_service's own `status()` and the trader pulse do
  (`Trader._unsettled_reservation_count`, `trader/trading/trading_runtime.py`);
  `MMR.status()` (`trader/sdk.py`) copies a fixed set of the service's fields
  and this one is not among them. The documents' "in the pulse and in
  `status`" means the service's status.

Also seen and routine, for the record: a restart of the gateway (its own
nightly one on 2026-12-19, and one made on purpose in the session) costs
two ERROR lines `reconnection attempt N failed: ConnectionError: Peer closed
connection during the handshake` and a reconnection on the third attempt,
15 to 16 s after the drop.

- **K6. A TRAIL with no trail is built and sent (the execution model's FN-Y),
  now measured at the broker.** *Closed 2026-12-22 by the owner's answer of
  that day ("Add the server rule"): `order_structure.structural_rejection`
  refuses a trailing order that states neither an amount nor a percentage,
  for every caller and before reduction coordination cancels anything. In
  the model the order shape joined the chokepoint table's column and the
  caller's form is a symbol of the catalogue; FN-Y stands for its other three
  things. As found:* paper, 2026-12-21 (New York): `protect X --trail 0
  --force` cancelled the position's bracket legs, IB rejected the order (321,
  "You must enter a Trailing Amount for TRAIL Order"), the stop was put back
  and the take-profit was not.
- **K7. No command-line way to open an option under
  `require_proposal_approval`.** *Closed 2026-12-22 by the owner's answer of
  that day ("Build `propose` for options now"): `mmr propose SYMBOL BUY|SELL
  --expiration YYYY-MM-DD --strike N --right C|P --quantity CONTRACTS`
  (`MMR.propose_option`; `tests/test_propose_option.py`). One contract,
  resolved at IB and pinned; a stated whole number of contracts; no exit
  legs; the review block asks IB which contract the terms name. Tried on the
  paper gateway that day. Open under it: sizing an option from an amount,
  exit legs on an option entry, futures options, and `options buy` / `sell`
  still taking the first definition IB answers with.*
- **K8. Smaller things seen on 2026-12-21 / 22.** *Closed 2026-12-22 (the
  owner chose all four): the history backfill's ERROR names its error also
  when that has no text; the dashboard's confirmation follows the mode the
  trader service reports; `rebalance status` takes `--sleeve`; `snapshot` of
  a symbol TwelveData does not know, and `strategies enable` / `disable` of a
  name nothing is loaded under, say so in plain words.* Open, seen while
  checking them: `python -m trader.rebalance status --json` prints a WARNING
  of the SDK (a target that cannot be resolved) on standard output before
  its document.
- **K9. A database command from the host still takes about a second.** *The
  owner's answer of 2026-12-22: stop here; the warm in-container process is
  not to be built.* After the front door (`trader/cli_front.py`) the host's
  share is about 0.1 s; the rest is the container starting Python and
  loading the CLI.

## Cluster L - instruments quoted in hundredths of their currency (2026-12-23) - done the same day, but for L5

IB quotes shares of London, Johannesburg and Tel Aviv in pence, cents and
agorot, futures on grain, livestock and softs in cents, and says so in one
field of the contract's details, `priceMagnifier`. The currency does not say
it: 100 for VOD, BP. and ISF and 1 for VUSA, all in London and in GBP; 100 for
ZC, ZS, HE, LE, KC, CT and SB and 1 for CL, ES and GC, all in USD; 100 for the
FTSE future. MMR stored the field and multiplied nothing by it. Measured on the
paper account with VOD, conId 140148322, on 2026-12-23:

| figure | unit | seen |
|---|---|---|
| quote, order price, stop trigger, fill (`ORDER_FILLED`) | pence | 126.45 |
| `portfolio`: `mktPrice`, `avgCost`, `marketValue` | pounds | 1.2644, with the commission 1.8705 |

Repaired, the owner's word of 2026-12-23 ("fix it") for L2 included:

- **L1 - an `--amount` bought 100 times too few**, in `buy`, in `approve` and in
  a strategy with `trade_amount` or automatic sizing.
- **L2 - the risk gate valued an opening 100 times too high**, so one above
  about a thousandth of the account was refused as too concentrated.
- **L3 - `strategies pnl` and the value of a working order were 100 times too
  high.**
- **L4 - `strategies adopt` without `--avg-cost`** took the broker's average
  cost, in pounds, for a stop that is sent in pence. It asks for the cost now.

How, and what is left:

- One rule (`trader/trading/price_units.py`), and only IB's own answer lowers a
  value on the server (`price_unit_registry.py`, per conId, for the life of the
  process). An opening, and an order given as an amount, asks IB when that is
  not known yet - 2 s at most, once per instrument, only for a future or for an
  instrument in GBP, ZAR or ILS. An exit that states its quantity asks nothing.
  With no answer the value stays too high and an amount too small, which is
  what it was, and the log says so.
- **L5 - a backtest reads such prices as whole currency.** Its bars are in
  pence, so a position of a fixed amount is 100 times too small and the minimum
  commission weighs 100 times too much. Not repaired: the stored bars do not
  say their unit. Read a backtest of such an instrument in pence throughout
  (capital included), with the commission stated.
- **Not measured:** the unit of the PORTFOLIO's price for a grain future. A
  protective order on one is not judged against the market.

## Cluster M - put off in the days of 2026-12-23 to 25

Found by trading on paper with people and LLMs at the command line, by the
model and by an outside reviewer, and left on purpose. Each is as it was before
those days.

- **M1 - a one-time quote that IB serves delayed can count as live** when a
  word for "live" comes for it without new prices. Nobody has seen IB do it.
  First a trace from the paper gateway, then: such a quote opens nothing.
- **M2 - an exit that is typed while an opening has its margin preview waits
  for it**, 10 s at most (`WHATIF_TIMEOUT_S`). Measured on 2026-12-24: 0.1 s
  alone, 1.0 to 1.3 s beside three scans, and no preview without an answer in
  two weeks of logs. Right: the preview before the account order lock, as the
  quote is.
- **M3 - an order through zero is valued once, at its turn.** A price that
  comes between its two parts changes nothing.
- **M4 - about one quote in a hundred that is asked for once stays without an
  answer**, and the command says so after its wait. Asking again is built on a
  branch and not merged: it takes sends from orders when many are asked for.
- **M5 - on the day an option expires, the chain that is shown without a date
  is of the next expiration from the close of the shares on**, although the options
  of some funds trade fifteen minutes longer and those of VIX an hour. With
  `--expiration` the day itself is shown.
- **M6 - on an account with no dollars, the approver tier cannot value an order
  in a currency the account does hold**, and refuses the opening: its threshold is in
  USD, and only an order in a currency that is not held asks IB for that rate.
- **M7 - an approved amount is made into a number of shares once, and that number
  is sent whatever is held by then.** A sale by amount that was to open a short
  sells a holding instead when somebody buys the same share in the seconds
  between, or before `approve` is asked for a second time; the stop of that holding
  is cancelled to make room for the sale, as for any exit. A stated quantity does the same, in every currency. Since
  2026-12-25 it can also happen in a currency the account does not hold, where the
  amount could not be made into shares before.

## What is open (2026-12-25)

This replaces the "Recommended sequence" of July 2026, which ordered
Clusters A to E: A, B, C and D are done (their own headings say when), and
of E the snapshot subscriptions and the shortable-shares stream are done.

- **The review of 2026-12-22** ([`AUDIT_2026-12-22.md`](AUDIT_2026-12-22.md)) has
  its own list: 60 findings, repaired but for three the owner put off and what
  its "What is left" names.
- **The order path is not listed here.** Its open work is the record's
  "Open questions for the owner" and "Not built"
  ([`REMEDIATION_2026-12.md`](REMEDIATION_2026-12.md)) and the execution
  model's pinned findings ([`EXECUTION_MODEL.md`](EXECUTION_MODEL.md),
  section 10). Much of it waits for the owner's word or for a measurement on
  the paper gateway, not for code.
- **Cluster E**: the paper validation of 100 snapshots; the informational
  message escalated to an error, not re-checked.
- **Cluster F**: all four items, not re-checked since July.
- **Cluster G**: G1 (an enable under database contention; the fix options
  are not built), G4 (two open-order counts that can differ), G5 (decoder
  traceback noise after a reconnect).
- **Cluster H**: L1 (the rest) to L6, and the EARLY session.
- **Cluster L**: L5, a backtest of an instrument quoted in hundredths.
- **Cluster I**: I1 (priming writes are not checked for adjustment seams),
  I2, I4 (1-minute volume: the bars already stored), I6, I3.
- **Cluster J**: everything in it is something not established; J5 (nothing
  about a live gateway has been measured) stands before arming one.
- **Cluster K**: nothing; K4's reply to the caller is still several lines.
- **Cluster M**: M1 to M7.
- **The verification gates that are not re-recorded** (J10 and
  `docs/VERIFICATION_2026-12.md`, "Limits of this verification"): mutation
  floors for 23 of the 72 modules in scope, no coverage floor, no mutation
  pass since the remediation.

## Design note — shared infrastructure

Cluster A's **OrderLifecycleTracker** (subscribe once to
`orderStatusEvent`/`execDetailsEvent`; write fill/cancel/reject events; expose
order-id → status) is the keystone: A1 (ack), A2 (events), and A3
(reconciliation) all read from it, and it's the natural home for future
order-related features. Build it first, thin, and layer the three behaviours on top.
