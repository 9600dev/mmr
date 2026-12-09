# MONITORING.md — the live-session operating loop

How an operator (human or Claude) watches MMR trade, what to escalate, and
how to triage. This is the committed replacement for the ad-hoc
`scratchpad/monitor.sh` pattern — the monitors, noise list, and escalation
policy live in the repo, not in a clearable scratchpad. (Pattern borrowed
from sibling-project's DESIGN.md §7, which caught two real bugs in its first five
live days.)

## Quick start

```bash
# after ./docker.sh -u or start_mmr.sh — assert the stack can actually trade:
mmr verify                       # non-zero exit on FAIL; --json for scripts

# then keep these open for the session (host or container — same paths):
./scripts/monitor_trading.sh     # signals + executions + strategy crashes
./scripts/monitor_health.sh      # IB connectivity + reconnects + errors

# on-demand health read (the monitors exclude the heartbeat on purpose):
./scripts/last_pulse.sh          # non-zero exit if a pulse is stale/missing
./scripts/pycron_status.py --all # scheduled jobs: last run of each; exit 1 on a failed/missed job

# per-strategy scoreboard (realized needs no service; the live-vs-backtest ledger):
mmr strategies pnl
```

Pre-open readiness is automated: pycron runs `mmr preflight` ~30 min before
each session open (`preflight_us` 06:00 PT weekdays, `preflight_asx` 16:30 PT
Sun–Thu) — same checks as verify, one line appended to
`~/.local/share/mmr/logs/preflight.log`. **A `PREFLIGHT FAIL` line is an
escalation** — the stack won't trade the open without intervention.

Container recreation (`./docker.sh -d && -u`, `-g`) kills exec-based monitor
sessions — **re-arm both monitors immediately after**, then run `mmr verify`.
`./docker.sh -u` on its own no longer recreates anything when the stack is
already running (it used to `rm -f` both containers): it is safe to run against
a live stack, and it is not a way to restart one — use `-d` then `-u`, or `-g`.

## Scheduled jobs (pycron)

pycron runs the nightly `data_refresh_*`, `data_audit`, `db_backup` and the
`preflight_*` checks. Its own log, `pycron_cron.log`, is read by no monitor —
`data_audit` exited non-zero 46 nights running there. What the monitors read
instead is **`~/.local/share/mmr/logs/pycron_status.json`**, rewritten
atomically on every poll (once a minute):

- per job: `last_start`, `last_end`, `last_return_code`, `last_outcome`
  (`success` / `failed` / `timeout` / `spawn_failed` / `interrupted` /
  `stopped` / `unknown`), `last_success`, `consecutive_failures`,
  `last_output_tail` (last 20 lines of stdout and stderr, credentials
  blanked), `last_scheduled` (the latest scheduled instant accounted for),
  `last_missed`, `missed_count`;
- `scheduler.last_poll`: the heartbeat. If it stops advancing, nothing is
  being scheduled, whatever `docker ps` or the port-7425 check says.

The same per-job fields are on the status page (`http://<host>:7425/`).

`scripts/monitor_health.sh` prints a `[monitor_health] pycron: ...` line when
any of these change (and `pycron: scheduled jobs OK` when they clear):

| Line | Meaning | Do |
|---|---|---|
| `<job> FAILED rc=N at … (K in a row; last success …) \| <last output line>` | the last run exited non-zero | read `last_output_tail` in the status file, then `pycron_cron.log` for the full tail |
| `<job> TIMED OUT …` | exceeded `timeout_minutes`; its process group was killed | a hung vendor call or IB pacing; the next scheduled run starts normally |
| `<job> COULD NOT START …` | the command could not be launched (3 attempts) | usually a bad `command` / `working_directory` in pycron.yaml |
| `<job> INTERRUPTED …` | the scheduler stopped while the job was running (a deploy mid-refresh) | re-run it by hand if it matters: `docker exec … mmr data refresh …` |
| `<job> MISSED its … run (not run since)` | the scheduled instant passed while the stack was down or the host asleep, and it was outside `catch_up_minutes` (or the job has none) | run it by hand, or wait for the next one |
| `scheduler has not polled since …` | pycron is hung or dead | `docker logs mmr-mmr-1`, `pycron_cron.log` |
| `side service pycron was stopped by the restart circuit-breaker (…)` | pycron crash-looped (typically a typo in `~/.config/mmr/pycron.yaml`); the trading services were deliberately left running | fix the cause, then restart the stack — until then **no scheduled job runs** |

**A `data_audit FAILED` line is an escalation**: it means the stored bars
regressed against the recorded baseline (or the audit itself broke), and
backtests read those bars.

The audit's JSON also carries a `store` block — how much of the history
database file is dead space. It is advice, never a failure. When it says
`worth_compacting: true` (most stored rows dead, or the file still carries the
old unused index), run `mmr data compact` to see the figures and
`mmr data compact --apply` while no market is in session: it rebuilds the file,
verifies every table against the original before swapping, and keeps the
replaced file beside the new one until you delete it. The live file reached
28.6 GiB for 5 GB of content before anything reported it (2026-11-14).

Catch-up: a job with `catch_up_minutes: N` in pycron.yaml whose scheduled
instant passed unrun is run once when the scheduler is back, if the instant is
at most N minutes old — `CATCH-UP job …` at WARNING in `pycron_cron.log`,
`last_scheduled_action: catch_up` in the status file. Catch-up runs start five
minutes after the scheduler does (so they do not collide with the services
starting), one at a time, oldest first. Outside the window the job is not run
and `MISSED job …` is logged once. The template sets 240 minutes for the
refresh, audit and backup jobs and none for the preflights; **a live
`~/.config/mmr/pycron.yaml` written before 2026-11-14 has neither key and
keeps the old behaviour (never run late, no timeout) until they are added.**

## Gateway recovery

The standard Docker stack starts `scripts/ib_gateway_watchdog.sh` **inside the
IB Gateway container**, under the existing `scripts/ib-gateway-run.sh` lifecycle.
No host scheduler, LaunchAgent, Docker socket, or separate recovery service is
needed. Pycron remains responsible for scheduled MMR jobs and preflight reports;
it starts after gateway readiness, so it cannot recover a gateway stuck during
initial login.

The monitor checks Java's native API ports (paper 4002, live 4001; both in dual
mode) every five minutes, beginning five minutes after startup. Three consecutive
failed observations trigger recovery — approximately 10–15 minutes after the
listener disappears. The monitor records a 30-minute cooldown in
`tws_settings/.mmr-recovery/last_restart`, then exits with code 42. The gateway
entrypoint exits and Docker's existing `restart: unless-stopped` policy restarts
it. The cooldown survives container recreation through the existing settings
mount. A stopped container remains stopped. Probe/tool failures and invalid or
unwritable recovery state are logged without requesting a gateway restart;
unexpected monitor exits restart only the monitor after five minutes.

Use `docker compose logs --since 30m ib-gateway` and look for
`[gateway recovery]`. The monitor starts automatically when the gateway is
recreated on this Compose configuration. Do not also schedule the old host cron
version of the watchdog.

Docker's gateway health check uses the same native API probe. Socat forwarding
ports 4004/4003 may accept connections while Java is stuck at login. A native
listener still does not establish upstream broker readiness: `mmr verify`
performs an actual IB round-trip, while MMR's own Docker health check reports
service RPC availability. A login requiring human intervention can still need
attention; the cooldown bounds automated retries.

## Log topology (which file carries what)

Files live in `~/.local/share/mmr/logs/` (bind-mounted — identical from host
and container) and are **per-process session-stamped**:
`strategy_service_<YYYY-MM-DD_HH-MM-SS>.log`. The monitor scripts always
follow the newest session file and switch automatically after a restart.

| Signal | File |
|---|---|
| BUY/SELL signals, strategy crashes, reconcile errors | `strategy_service_<ts>.log` |
| `auto-executor:` OPENING/OPENED/CLOSING/CLOSED/CLOSE FAILED/refused | `strategy_service_<ts>.log` (named `auto_executor` logger) |
| strategy pulse (`pulse strategies=…`) | `strategy_service_<ts>.log` |
| IB connectivity (1100/1102/2110/2157), farm status, reconnects | `trader_service_<ts>.log` (incl. the `ibreactivex` logger) |
| trader pulse (`pulse ib_connected=…`) | `trader_service_<ts>.log` |
| all ERROR+ from any named logger | `errors.log` (plus the service file) |
| scheduled jobs: last result of each, missed runs, scheduler heartbeat | `pycron_status.json` (read by `monitor_health.sh`); full output in `pycron_cron.log` |
| ib_async internals (incl. G5's harmless `KeyError: 81` decoder noise) | console + `logs/debug.log` only |
| 10197 competing live session: first per outage at ERROR, per-contract repeats at WARNING, then `market data still dark ... re-requested N` / `RECOVERED` | `trader_service_<ts>.log` (`ibreactivex`); only the first reaches `errors.log` |
| everything, all levels, one cross-session file | `logs/debug.log` (not session-stamped; rotates in place) |

## The pulse (why silence is a signal)

A healthy pipeline is **silent at INFO between signals** — which means a
dead pipeline is silent too. The 10.5h gateway outage of 2026-07-05
(AUDIT_ROADMAP G3) produced *no* error lines; the failure signature was
absence. The pulses make liveness positively visible:

- `trader_service` every 30s: `pulse ib_connected=True ib_upstream=True open_orders=0
  dropped_ticks=0 replay_required=False unsettled_reservations=0 ib_answering=True`
  (three since 2026-09-14: ticks the bounded publisher queue rejected, whether
  the startup execution replay is still owed, and reservations currently
  holding reduction capacity — see the reads below; `ib_answering` since
  2026-11-16: the answer to a LIVE request the previous pulse started. The
  first two flags follow error codes and the local socket and stay True on a
  dead link; this one goes `False`.)
- `strategy_service` every 30s (reconcile tick):
  `pulse strategies=5/5 ticks_60s=[208813719:42,…] bar_age_s=[208813719:75,…]
  trade_age_s=[208813719:61,…] oos_bars=[…] auto_exec_open=1`

Reads:
- `ticks_60s` **all zero while a traded market is open** → the feed is dead
  (gateway hang, dropped subscription, pubsub break) even if every flag
  still says connected. This is THE line that would have caught G3. It is
  counted from the RAW tick stream, which is retained only as a health/sample
  view: once a bar buffer exists for the conId the stream is capped at its last
  **2,048 ticks**, so the count saturates at 2048 (read it as "≥ 2048").
- `bar_age_s` ≳ 2–3× the strategy's bar size during market hours → bars are
  not forming / not dispatching. **It is not a data-freshness metric** — see
  the pair rule below.
- `trade_age_s` missing for a conId, or ≫ `bar_age_s`, **during a session** →
  bars are being manufactured from QUOTES, not trades. Since 2026-09-14 this
  is a per-conId scalar kept by the ingest path (the last tick where
  cumulative volume rose), NOT derived from the retained tick stream — so the
  2,048-tick cap cannot make a quote-heavy instrument's last trade "disappear"
  mid-session. "Missing" therefore means no trade has been observed since the
  feed was subscribed (or since the service started).
- `oos_bars` — per-conId count of DISTINCT bars refused by the session gate.
  It counts refused LIVE bars **and** refusals of historical rows filtered out
  of a primed frame (`_filter_session_frame` runs on every row of the
  hist+live frame and notes its refused tail; one increment per distinct
  refused tail, not per row), so a small non-zero count right after a
  (re)start or a history re-prime is normally priming, not a feed fault. A
  count that keeps RISING for an instrument that should be trading means its
  venue is mapped wrongly in `market_session._EXCHANGE_CALENDARS`.
- `farms_down=[usfarm,ushmds,...]` at the end of the trader pulse (present
  only when the gateway reports a data farm broken). One name is routine and
  clears in seconds. **Every farm listed, with the ERROR `every class of IB
  data farm ... has been reported broken for Ns`, means the gateway has lost
  IBKR** - and that ERROR is the only alert there is: the gateway still
  answers the liveness probe, so `ib_connected`, `ib_upstream` and
  `ib_answering` all stay True, and IB's own 1100 arrives only when the
  gateway reconnects (measured 2026-12-09: 40 s after a five-minute outage
  ended). `mmr status` lists the farms; `mmr verify` shows them as a WARN.
- `dropped_ticks` **rising** → the 1,024-slot publisher queue is saturating
  (dill-packing tickers slower than IB delivers them); the broadcast keeps
  running but subscribers are missing ticks. Before 2026-09-14 a single full
  queue killed the whole ticker stream until restart.
- `replay_required=True` for more than a minute after connect → the IB
  open-orders/executions replay has not completed; every OPEN is refused
  (`execution journal degraded`) until it does. It is retried every 30 s and
  logs `RECOVERED` when it succeeds; if it never does, the gateway is not
  answering `reqCompletedOrders` — check it via VNC.
- `unsettled_reservations` **> 0 with nothing working at IB** → a send that
  IB never acknowledged is holding exit capacity. `mmr reservations` names
  it; Triage order step 5 says how to release it.
- **No pulse line for >2 intervals** → the service's loop is wedged
  (`last_pulse.sh` exits non-zero on this).

**The two age fields are only readable together.** `bar_age_s` is the age of
the last bar DISPATCHED to a strategy; `trade_age_s` is the age of the last
tick where cumulative volume rose, i.e. when the instrument last actually
traded. They diverge because `normalize_ticker` falls back to the bid/ask
MIDPOINT when there is no trade price, so a quote-only tick still carries a
non-NaN close, still forms a bar, and still resets `bar_age_s`.

Observed 2026-07-26: WDS read `bar_age_s=218093` (correct — Friday's ASX close)
until three out-of-hours quote ticks at 11:45 on a **Sunday** dropped it to
`263`. Nothing had traded; the exchange was shut. Read alone, `bar_age_s` said
the data was four minutes old when it was sixty hours old — and the same
divergence during a session is what a quotes-but-no-trades partial outage looks
like. `trade_age_s` was added so that state is visible instead of flattering.
Out of session, an absent `trade_age_s` is normal and expected.

## Escalation policy

**Stay silent on** (known, routine, or self-healing):
- Farm-status transitions during the nightly ~23:59 gateway auto-restart
  (`ibrx farm status:` INFO lines, code 2103/2105/2119 — G2) when they
  resolve within a few minutes.
- Single reconcile-RPC timeouts while trader_service restarts.
- `auto-executor: … skip` decisions (cooldown, no-pyramiding, SELL-while-flat,
  already-executed-bar, `stale_bar`) — these are correct behavior, logged for
  audit. A `stale_bar` skip means the gate refused to open on old data;
  *recurring* stale_bar skips during market hours mean the feed is lagging —
  check the pulse's `bar_age_s` **and** `trade_age_s` (the first can look
  healthy while the instrument has not traded — see the pair rule above).
- G5's `KeyError: 81` ib_async decoder traceback after a reconnect (console
  noise only; root-caused, harmless).

**Stay silent on** (added 2026-07-27): `market data still dark after 10197`
lines — the retry loop is handling it; the feed self-heals when the competing
session (TWS / IBKR mobile / web with the trading username) logs out or times
out. NOTE the mobile app holds its session for a while after being closed —
closing the app is not a logout. Escalate only if the `RECOVERED` line never
arrives after the competing session is genuinely gone (~5+ min).

**Escalate immediately on**:
- `auto-executor: CLOSE FAILED … position remains OPEN` — an unmanaged
  position; verify against IB (`mmr orders` / `mmr portfolio`) before anything else.
- `auto-executor: OPEN failed` / `open_failed` — a signal that should have
  traded didn't; check the proposal trail (`mmr proposals --all`).
- Any `refused` conId round-trip line — a strategy tried to trade a stale
  identifier.
- `ticks_60s` all zero (or pulses absent) during market hours, persisting
  past one reconcile cycle.
- `ib_upstream=False` outside the nightly restart window, or `mmr verify`'s
  `ib_socket` check failing (live round-trip — trust it over the flags).
- `ib_answering=False`, or the ERROR `IB has not answered a live request for
  Ns ... while the socket reports connected=True` (logged once, after two
  unanswered requests; `IB is answering again after Ns of silence` closes it).
  The link between MMR and the gateway is dead or the gateway is hung. Since
  2026-12-09 MMR closes the socket and reconnects by itself after four
  unanswered requests (about 90 s; `IB silent for 90s (4 unanswered requests)
  ... closing it and reconnecting`). If the reconnect attempts then fail with
  IB 326 "client id is already in use", the gateway is still holding the dead
  connection: it clears when the gateway's own TCP timeout drops it, and the
  backoff (up to 120 s between attempts) rides that out. Restart the gateway
  (`./docker.sh -r`) only if it does not clear. `mmr status` shows the same
  as `ib_answering` / `ib_silent_s`.
- `raised on_prices … disabling it` — a strategy crashed and was disabled;
  it will NOT re-enable itself.
- Gateway recovery restarts (`[gateway recovery]` in
  `docker compose logs ib-gateway`) more than once per day.

## Triage order (before concluding anything)

1. **Read the actual traceback** in the session log (not just the monitor line).
2. **Check ground truth in DuckDB**: `auto_exec_positions` / `auto_exec_bar_log`
   (executor's view), `mmr proposals --all` (proposal trail),
   `mmr strategies signals <name>` (event store).
3. **Verify against IB** when money is in question: `mmr orders`, `mmr trades`,
   `mmr portfolio` — the broker is the source of truth, not our tables.
4. Only then restart things. After any restart: re-arm monitors, `mmr verify`.
5. **A deferred exit is a triage item, not a retry item.** Since the
   September 2026 execution contract an exit is never *refused* by a policy
   gate, but it can be *deferred* while capacity or identity is uncertain, and
   a deferral has no natural end. Three states hold a block and each has one
   operator tool, all of which require `--attest` and record an audit event:
   - `DEFERRED: ... reserved by ... unconfirmed earlier sends` → `mmr reservations`
     shows the server-side capacity ledger; a row with `blocking` and no
     broker `observation` is a send IB never acknowledged. Confirm with
     `mmr orders` / `mmr trades`, then
     `mmr reservations settle <intent_id> <client_id> <order_id> --reason "..." --attest`.
   - `skip: unresolved execution intent reserves exposure` / a SELL that stays
     WAITING → `mmr strategies intents [--strategy NAME]` lists the executor's
     SQLite intents with what each blocks; an intent with no order ids and no
     broker order is resolved with
     `mmr strategies resolve-intent <id> --reason "..." --attest`. The server
     refuses to resolve one whose order is live.
   - `unevaluable:restored-state` on every open after a restore →
     `mmr restore-ack --status`, reconcile against IB, then
     `mmr restore-ack --reason "..." --attest`.
   Never script these; each one releases a fail-closed block that exists
   because broker truth was uncertain at the time.

## Sharp edges

- `docker.sh -s` hot-sync copies code but **running services keep executing
  what they imported at launch** — restart services for a fix to take effect,
  and remember a container recreation reverts anything not rebuilt into the
  image (`docker.sh -b`).
- The CLI suppresses logging by default; a service started before a config
  change keeps its old logging routing until restarted.
- Deploy windows: don't `./docker.sh -d` with an auto-exec position open or
  an order working — check `mmr orders` and the `auto_exec_open=` pulse field
  first.
- **10197 means a human logged in.** TWS, IBKR mobile or web on the same
  username takes the market-data entitlement. Since 2026-11-06 an outage is
  ONE ERROR line in `errors.log`, not one per subscription, so a single
  10197 ERROR is the whole alert. The fix is closing the other session (mobile
  sessions linger after the app closes); the retry loop self-heals within 60s.
- **Tracebacks right after a 1100/1102 reconnect** (`ib_async` decoder
  `KeyError` in `contractDetails` on reqIds 1024+) are stale replies for
  requests issued before the drop. Harmless and not yet suppressed (16 on
  2026-11-05 22:15). Don't escalate them unless they persist after the
  reconnect settles.
- **`data audit` REGRESSED on `1 min empty_bar`** after an IB history pull
  used to mean NULL markers injected beside real bars (fixed 2026-11-06,
  `missing_session_days`). If it recurs, count all-NULL 1-min rows on days
  that also have real bars; those are the bug and are safe to delete.
- **Daily close mismatches vs TwelveData/Massive**: IB daily bars stored
  before 2026-11-06 include extended hours (close = post-market last).
  Repair a symbol with `mmr history ib --symbol X --bar_size "1 day"
  --prev_days N --force`. IB daily volume also runs below consolidated
  volume. See CLAUDE.md "IB market-data semantics".
- **Null `change_pct`/`volume` in `mmr scan`** on a cold run was a
  snapshot race (fixed 2026-11-06, 2s close/volume grace). After hours,
  `volume: 0` for small caps is what IB reports, not a bug.
- **Driving the stack from an agent harness**: strip `VIRTUAL_ENV`,
  `UV_PROJECT_ENVIRONMENT`, `UV_RUN_RECURSION_DEPTH` and `CONDA_PREFIX`
  before `uv run` in this repo, or uv syncs mmr's pins into the harness's
  environment (see CLAUDE.md "Testing").
