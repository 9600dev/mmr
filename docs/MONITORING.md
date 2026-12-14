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

**Two triggers, one restart path.** Every five minutes, beginning five minutes
after startup, the monitor probes Java's native API ports (paper 4002, live
4001; both in dual mode). What it looks at next depends on the answer:

| Trigger | The state | What it reads | Acts after |
|---|---|---|---|
| `api-port` | the API port is **closed** (a login that hung or was refused, a dead JVM) | the probe | three consecutive failed checks: 10-15 minutes after the listener disappears |
| `upstream` (since 2026-12-11) | the API port is **open** and the gateway behind it is logged out of IBKR | the statement trader_service writes | three consecutive checks of one live, advancing statement that says so and has held for 600 s: 10 to 15½ minutes after IB's 1100 |

Then both do the same thing: the monitor records a 30-minute cooldown in
`tws_settings/.mmr-recovery/last_restart` and exits with code 42; the gateway
entrypoint exits; Docker's existing `restart: unless-stopped` restarts the
container; IBC logs in from nothing. **One stamp, one cooldown, one exit: at
most one restart per 30 minutes from both triggers together.** The two are
disjoint by construction - one counts only when the probe finds the port closed,
the other is only evaluated when it finds it open - and each clears the other's
count. The cooldown survives container recreation through the existing settings
mount. A stopped container remains stopped. Probe/tool failures and invalid or
unwritable recovery state are logged without requesting a gateway restart;
unexpected monitor exits restart only the monitor after five minutes.

Use `docker compose logs --since 30m ib-gateway` and look for
`[gateway recovery]`. Do not also schedule the old host cron version of the
watchdog.

Docker's gateway health check uses the same native API probe, and it is
**unchanged**: socat forwarding ports 4004/4003 may accept connections while
Java is stuck at login, so the native port is what it tests. An open native port
is not a session with IBKR - a gateway that is logged out with its port open
still reads `(healthy)` in `docker ps`. That state is the second trigger's, not
the health check's (folding it in would turn the container unhealthy, and
`docker.sh -u` recreates an unhealthy stack). `mmr verify` performs an actual IB
round-trip, and MMR's own Docker health check reports service RPC availability.
A login requiring human intervention can still need attention; the cooldown
bounds automated retries.

### The second trigger: logged out of IBKR while the API port is up

**What it is for (2026-12-10, paper, US regular session open; gateway clock):**

| Time | What happened |
|---|---|
| 10:33:25 - 10:33:45 | the gateway reported its data farms broken, one by one (2157 secdefil, 2103 usfarm, afarm, 2105 ushmds, apachmds) |
| 10:34:47 | IB 1100 "Connectivity between IBKR and Trader Workstation has been lost"; `ib_upstream=False` from the next pulse |
| 10:34:49 | the ERROR `every class of IB data farm ... has been reported broken for 65s` |
| 10:36:21 | the gateway's own reconnect reached "Attempt 5: Authenticating..." and put up a dialog titled "IBKR Gateway". IBC logged it and did not dismiss it. The gateway made no further attempt |
| 10:36 - 12:19 | nothing. The API port was open, so the container was `(healthy)` and the watchdog's only trigger was silent. The gateway answered `reqCurrentTime` locally, so `ib_answering=True`. The socket to trader_service never dropped, so there was nothing to reconnect; by design MMR does not bounce the local socket on 1100 (it cannot bring IBKR back) |
| 12:19:13 | `docker restart` of the gateway by hand: login at the first attempt in 5 s, trader_service reconnected in 50 s |

1 h 45 min. The next automatic event would have been IBC's nightly auto-restart
at 23:59 gateway time, about thirteen hours after the drop.

**Who knows what.** trader_service is the only party that hears IB say the
session is lost; the watchdog inside the gateway container is the only one that
can restart it. They meet in a directory both containers already share - the
gateway's settings directory, which the mmr container sees under
`~/.local/share/mmr/tws_settings` (and a host-run trader_service at the same
path - but see the limit below: on Docker Desktop for Mac the gateway container
cannot reliably read a statement that is written on the host):

| File in `tws_settings/.mmr-recovery/` | Written by | Read by | What it is |
|---|---|---|---|
| `last_restart` | watchdog | watchdog | the cooldown stamp (epoch seconds). Format and meaning unchanged |
| `upstream_state` | trader_service | watchdog | the statement: one line, replaced atomically every pulse |
| `hold` | you (`touch` / `rm`) | watchdog | exists = the second trigger restarts nothing |
| `watchdog_state` | watchdog, at start and at every check | trader_service, you | what the monitor last concluded. Information only: never read by the watchdog |
| `restart_log` | watchdog, appended | trader_service, you | one line per restart request of either trigger (with the trader's statement, verbatim, for this one) and one per spell for a `would-restart`. Information only |

trader_service **never creates the directory**: it is the watchdog's (a directory
created first under another uid would lock the watchdog out of its own cooldown
stamp, for both triggers). The watchdog creates it at start; until it exists the
trader writes nothing and says so once.

**The statement.** At every 30 s pulse - and at once on a 1101 / 1102, on a farm
reported OK while it says `lost`, on a closed socket and on a new connection,
the moments something has to be withdrawn without waiting - trader_service
assesses its CURRENT connection and writes:

```
mmr-upstream-v1 state=lost mode=paper boot=<32 hex> spell=1 seq=1284 at=<epoch s> since=<epoch s> held=602 need=600
```

| `state` | Means |
|---|---|
| `ok` | connected, and no unanswered 1100 on this connection |
| `down` | the socket is not connected. Says nothing about the session: this is the port trigger's state |
| `lost` | connected, the last live probe was **answered**, a 1100 delivered by this connection has had no 1101 / 1102 since, **and every class of data farm** (market data, historical, sec-def) is reported broken on it. `held` is how long ALL of that has been true with nothing contradicting it: the youngest of the 1100, the farms going down, the last farm reported OK and the last market-data tick. A farm OK or a tick starts the count again; it does not veto for ever |
| `partial` | a 1100 is unanswered but the rest does not hold: the probe is not being answered (a dead link could not deliver the 1102 either), or not every farm class is reported broken. Never acted on |

`mode` is the trader's trading mode, `boot` identifies the trader_service
process, `spell` changes whenever a `lost` run was interrupted (also by more
than 90 s between two looks), `seq` rises by one with every statement, `need` is
`gateway_lost_after_s`. Epoch seconds and counters only.

**What the watchdog requires, in this order.** Every "no" restarts nothing.

1. the API-port probe returned 0, and the policy is not `off`;
2. `upstream_state` is a regular, readable file holding exactly one
   newline-terminated line of that format (one anchored pattern; no NUL byte)
   whose fields tell one story - before any of it is used as a number;
3. its `mode` is this gateway's `TRADING_MODE`;
4. it is within **120 s** of the gateway's clock, either way;
5. it says `lost`;
6. it is the previous check's statement advanced - same `boot`, same `spell`, a
   larger `seq` - for the **third check running** (the first sighting counts 1);
7. `held >= need`;
8. there is no `hold` file;
9. IBKR's login server (the `Peer` of `[Communication]` in the gateway's
   `jts.ini`) accepts a TCP connection from the gateway container at this check
   **and did at the check before** - a restart that could not log in is not
   made, and a gateway whose network has only just returned gets one more check
   to recover by itself;
10. the shared block agrees: `last_restart` absent or a valid stamp, the clock
    readable, 1800 s since the last restart of either kind;
11. the policy is `restart` (next section).

An absent, damaged, stale, future-dated, other-mode or non-advancing statement
authorises nothing and clears the count; the reason is logged when it changes,
not at every check.

**Why 600 s, and what it leaves alone.** Over 21.5 days of paper logs the
longest unanswered 1100 that healed by itself lasted 94 s (100 s once in the
live era); with every farm class broken as well, 32 s. The incident lasted
6,267 s.

| State | Statement | Restart? |
|---|---|---|
| logged out behind a dialog, API port up (2026-12-10) | `lost`, mature 600 s after the 1100 | **yes**, 600-930 s after the 1100 |
| the gateway's internet cut (measured 2026-12-09: 1100 only 40 s AFTER the network returned, 1102 half a minute later) | `ok` during the cut, `partial` / `lost` for under a minute after | no |
| a cut during which a 1100 does stand | `lost` | not while the login server is unreachable, and not at the first check after it returns |
| IBKR's nightly reset | `partial` for about a minute (no farm is reported broken) | no |
| the nightly IBC auto-restart; a refused token; a pending phone prompt; the API port down | `down` | by the port trigger only, as before |
| a competing session (10197) | `ok` (no 1100) | no |
| a dead or half-open API link | `partial`; the silent-link reconnect owns it | no |
| trader_service restarted | a new `boot`: the count starts again at one | no |
| trader_service killed or wedged (it stops writing) | its last statement, going stale: believed for 120 s, then not | no - **except inside those 120 s** (below) |
| trader_service stopped (`shutdown`) | `down`, written before the process exits | no |
| just restarted by this recovery | `down`, then `ok` on a new connection; the new monitor starts at zero | no |
| an operator at the gateway (`hold`) | whatever | no |

**The 120 s are also how long a dead trader_service is still believed.** A
statement is believed while it is at most 120 s from the gateway's clock, so a
trader_service that DIES (killed, crashed, wedged - nothing withdraws its
statement) is still believed for two minutes. If that falls on the deciding
check - two checks already counted, the statement mature, and the third check
less than 120 s after its last pulse - the restart is requested on what it said
while it lived. Closed loop, 2026-12-11: killed 60 s and 1 s before the third
check (last statements 83 s and 23 s old) the gateway was restarted; killed
143 s before it (a statement older than 120 s) the statement was stale and
nothing happened. That is the design's choice: the trader's own account of the gateway
is at most two minutes old and nothing has contradicted it. The age rule is
what keeps the window at two minutes - by the heartbeat alone (a larger `seq`
than at the previous check) a trader that died just after a check would be
believed for five. A trader_service that is stopped normally is not in the
window at all: it writes `down` and waits for that write before it exits.

**What it does not recover** - each is an alert or silence, never a restart:
a trader_service that started or reconnected DURING the outage (it never heard
the 1100; evidence belongs to one connection - **which is why the trader's
ERROR ends "Do not restart trader_service instead"**: restarting it is the
reflex, and the one act that disarms the recovery for the outage and makes
every status flag read healthy again); the state reached without every
farm class reported broken (said at ERROR, below); a statement whose count
something keeps starting again - a tick, a farm reported OK - so that it never
becomes old enough (said at ERROR as `... not yet for long enough to be acted
on ...`; a quote request did not do that on the paper gateway of 2026-12-12 -
it got no data and the count went on - but only with the gateway's network
cut: `docs/AUDIT_ROADMAP.md` J15); a gateway that has also
stopped answering the live probe; a host-run trader whose clock is more than two
minutes from the Docker VM's (`mmr verify` shows it beforehand); **a host-run
trader_service on Docker Desktop for Mac at all** (J18: the statement is
replaced on the host, and inside the gateway container the name then still
points at the old file - `cat` answers "No such file" while `stat` answers - so
the watchdog says `IBKR-session statement unreadable or invalid; not counting`
at most checks and never counts three in a row; written from the mmr container
the same file was read 240 times of 240); a port that
alternates closed and open at the check cadence, which clears both triggers'
counts at every check (J16; not expected of a real gateway). The residual
wrong firing: an IBKR-side outage of more than ten minutes that shows as 1100
with every farm broken while the login server still accepts TCP. None is on
record.

### Paper restarts; a live gateway only reports until it is armed

trader_service does the same on paper and on live. What the watchdog may DO
comes only from the **gateway container's environment** (`.env`, through the
existing `env_file`) - nothing in the shared directory can arm a gateway or
change the policy. A file there can ask (`upstream_state`) and can withhold
(`hold`); only the environment can permit.

| `TRADING_MODE` | `MMR_GATEWAY_UPSTREAM_RECOVERY` | `MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE` | The second trigger |
|---|---|---|---|
| `paper` | unset, empty or `restart` | (ignored) | **restarts** |
| `live` | unset, empty or `restart` | exactly `1` | **restarts** |
| `live` | unset, empty or `restart` | anything else | **reports only** (the live default) |
| either | `report` | (ignored) | reports only |
| either | `off` | (ignored) | does not read the statement |
| either | anything else | (ignored) | reports only, and says at start that the setting is not one of the three |
| `both`, or `DUAL_MODE=yes` | (ignored) | (ignored) | off (one monitor and one statement cannot serve two gateways) |

Values are compared exactly (`Restart`, ` restart` and `1 ` arm nothing), and a
`restart` written while on paper never arms live by itself. The monitor's first
lines say which it is: `IBKR-session recovery: ARMED on this paper gateway
(...)` / `REPORT ONLY on this live gateway (MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1
arms it)` / `off (...)`.

**Report only** evaluates everything and, where it would have restarted, says
`REPORT ONLY (<reason>): IBKR session lost with the API port up (...); a restart
would be requested now; not intervening` at every check, appends one
`would-restart` line per spell to `restart_log`, and writes no stamp. The outage
lasts until you act, as before.

**Armed on live**, a firing is a full login: IBC types the password and IBKR
Mobile must approve. Unapproved, IBC re-sends the prompt about every three
minutes, and while the API port stays closed the port trigger restarts the
container every 30-35 minutes - what already happens today after any unattended
live restart. No order routing until you approve; in the state this targets
there was none before the restart either, and broker-side stops are at IBKR and
are not affected. Why the default is report-only: every number above was
measured on the paper gateway, and the scripts are mounted from the checkout, so
the monitor reaches a live gateway at its next container restart after a pull -
including one the port trigger makes with nobody present.

- **To arm live:** `MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1` in `.env`, then
  recreate the gateway container (`./docker.sh -r` - a full login with the
  phone, and it recreates the mmr container too: do it flat, outside a session).
  To disarm: remove the line and recreate. Before arming, leave it report-only
  over a few of IBKR's weekend maintenance windows and read
  `tws_settings/.mmr-recovery/restart_log`: a `would-restart` line from one of
  them is the wrong firing nothing here can exclude - an IBKR-side outage of
  more than ten minutes during which the login server still accepts TCP
  (`docs/AUDIT_ROADMAP.md` J4, J5).
- **To hold it off at once, restarting nothing:**
  `touch ~/.local/share/mmr/tws_settings/.mmr-recovery/hold` (`rm` releases it).
  Created on the host it is seen at the watchdog's next check; removed on the
  host it can still be seen inside the container for up to about a minute
  (Docker Desktop; measured 2026-12-12), which is one check at most.
  It holds the second trigger only - the port trigger is unaffected - and it
  does not expire: `mmr status`, `mmr verify` / `preflight`, the trader's ERROR
  and the watchdog at every check that would act all show it.
- **The threshold** is trader_service's: `gateway_lost_after_s` in
  `trader.yaml` (env `GATEWAY_LOST_AFTER_S`), default 600. 0 switches the
  trader's half off (said at WARNING when the service starts, and by `mmr
  verify`). Paper accepts 60..86400 (below 600 is a drill value); a
  live trader_service refuses to start below 600. The watchdog's own numbers -
  three checks, 300 s apart, 120 s of statement age, reachable twice, the 1800 s
  cooldown - are fixed in the script.

### What you see

**trader_service log** (ERROR lines also in `errors.log`):

| When | Level | Line |
|---|---|---|
| the condition has held for `gateway_lost_after_s` (once per 1100, and every 30 minutes while it stands) | ERROR | `the gateway has been logged out of IBKR for 600s with its API port up: IB reported the connection lost (1100) at HH:MM:SS UTC and has not restored it, every class of data farm is reported broken (...) and no market data has arrived. Stated for the gateway watchdog (spell <boot8>/<n>): <what the watchdog will do>. <what you can do>` |
| a 1100 that old whose statement is `partial`: it is NOT being stated, and nothing will count it (same cadence) | ERROR | `IB reported its IBKR connection lost (1100) Ns ago and has not restored it, but this is NOT being stated for automatic recovery: <what is missing>. Check the gateway (VNC) and restart it by hand if it is logged out.` |
| a 1100 that old whose statement is `lost` but not old enough: a tick or a farm reported OK started the count again (same cadence) | ERROR | `IB reported its IBKR connection lost (1100) Ns ago and has not restored it. The gateway's state is `lost`, but not yet for long enough to be acted on: <market data arrived Ns ago / a data farm was reported OK Ns ago / every class of data farm has been reported broken for only Ns>, and the 600s a statement has to reach are counted from there. For a statement that has reached them: <what the watchdog will do>. Check the gateway (VNC) and restart it by hand if it is logged out.` (`Check the gateway (VNC). Do not restart the gateway by hand while that lasts: ...` when what the watchdog will do is wait for a login server that is out of reach) |
| while the first line stands: what the watchdog will do is no longer what that line said (once per answer; above all when the restart is being WITHHELD) | ERROR | `the gateway is still logged out of IBKR (spell <boot8>/<n>, Ns), and what its watchdog will do is no longer what was said above: <what the watchdog will do>` |
| either ends | WARNING | `the IBKR-session loss (1100) reported above is over: ...` |
| the watchdog restarted the gateway for a lost session (read within a second of the socket dropping) | WARNING | `gateway recovery: the gateway container was restarted by its watchdog at <UTC> (the IBKR session was lost with the API port up: <statement>) - that is why the IB socket disconnected` |
| the watchdog restarted the gateway for a closed API port (the socket was already down) | WARNING | `gateway recovery: the gateway container was restarted by its watchdog at <UTC> (the native API port was closed on three checks) - the IB socket disconnected before this restart, not because of it` |
| the statement cannot be written / can again | WARNING / INFO | `cannot write the gateway recovery statement (...): the gateway watchdog will NOT restart the gateway for a lost IBKR upstream session until this is fixed` |
| every pulse while a 1100 stands unanswered | INFO | ` gateway=lost:540s` or ` gateway=partial:120s` at the end of the trader pulse |

**"What you can do"** ends the first line: `By hand: `docker restart` the
ib-gateway container (on a live account the new login needs the IBKR Mobile
approval). Do not restart trader_service instead: a new process has not heard
the 1100, so it would report a healthy gateway and state nothing for the
watchdog.` When the same line has just said that IBKR's login server is out of
reach from the gateway container, its first sentence is instead `Do not restart
the gateway by hand while that lasts: the new login could not complete either,
and the session may resume by itself once the server can be reached.` (Until
2026-12-11 the line said that a restart by hand could not log in and then
recommended one.) The sentence about trader_service is there because
restarting the service that is complaining is the reflex, and it is the one act
that disarms the recovery for the outage: evidence belongs to one connection,
so a new trader_service states `ok` and every status flag reads healthy again -
the state of 2026-12-10.

**"What the watchdog will do"** is read from what the watchdog left beside the
statement - its policy, the hold file, and what it CONCLUDED at its last check
(`watchdog_state`, at most one check old). The same text is `prospect` in
`mmr status --json`, the tail of the `mmr verify` row while a loss stands, and
what follows `For a statement that has reached them:` in the "not yet for long
enough" ERROR - every line that says what the watchdog will do says it from
the watchdog's last word, never from the trader's own assessment (until
2026-12-11 that ERROR promised `the 600s the watchdog acts at` also where
nothing will be restarted: no directory, no watchdog reading, a hold, a live
gateway that only reports). The first that applies:

| The trader reads | It says |
|---|---|
| no recovery directory configured / its own write failed | `NO statement is being written (no recovery directory): nothing will be restarted` / `the statement could NOT be written (<error>): nothing will be restarted` |
| a `watchdog_state` that carries no time (`at=0`: the monitor could not read the gateway container's clock when it wrote it) | `the gateway watchdog has no clock (the gateway container's `date` failed, or did not answer with a time, when it last wrote its state): nothing will be restarted, by either of its triggers, until it has one`. Whatever verdict stands beside it: without a clock the monitor counts no statement and its shared block declines every restart (`clock unavailable; ...` in the gateway log). Until 2026-12-11 this was read as a line from 1970, i.e. as the next row |
| no fresh `watchdog_state` (three checks and a minute) | `NO gateway watchdog is reading it (the gateway container has not been restarted since this was deployed, or its monitor is not running): nothing will be restarted` |
| verdict `stale` / `foreign` / `invalid` / `clock` | `the watchdog cannot use this statement (it last read it as <verdict>): nothing will be restarted until that is fixed` |
| policy `restart`, the hold file exists | `an operator hold file is present: nothing will be restarted until it is removed` |
| policy `restart`, verdict `unreachable` | `the watchdog is withholding the restart: at its last check IBKR's login server could not be reached from the gateway container, so a restart - also one made by hand - could not log in. It restarts the gateway once the server has answered at 2 consecutive checks` |
| ... `settling` | `the watchdog is withholding the restart: IBKR's login server has only just become reachable from the gateway container, and the gateway gets one more check to recover by itself. It restarts the gateway at its next check if this still stands` |
| ... `cooldown` | `the watchdog is withholding the restart: it is inside the 30-minute cooldown of its last restart of the gateway. It restarts the gateway when the cooldown ends, if this still stands` |
| ... `reach-unknown` | `the watchdog is withholding the restart: it cannot tell whether IBKR's login server is reachable from the gateway container (no usable Peer in the gateway's jts.ini, or its probe cannot run; the gateway log says which). Nothing will be restarted until that is fixed` |
| ... `bad-restart-state` | `the watchdog is withholding the restart: it cannot read its cooldown stamp (.mmr-recovery/last_restart is not a valid stamp). Nothing will be restarted, by either of its triggers, until that file is repaired or removed` |
| ... `restart-state-unavailable` | `the watchdog is withholding the restart: it cannot write its cooldown stamp in .mmr-recovery. Nothing will be restarted, by either of its triggers, until it can` |
| ... `probe-unavailable` | `the watchdog is withholding the restart: its own probe of the API port cannot run (`probe unavailable` in the gateway log), so it is not reading this statement. Nothing will be restarted, by either of its triggers, until that is fixed` |
| ... `api-port-closed` | `the watchdog is withholding the restart: it found the gateway's API port closed at its last check, and it reads this statement only while the port is open. Its API-port trigger restarts the gateway after three such checks` - published while the closed checks are being COUNTED. A port restart that is due and that the shared block refuses is published with the block's reason and read by it: `bad-restart-state`, `restart-state-unavailable` and `cooldown` as their rows above; `clock` as the `at=0` row at the top (a monitor with no clock has no time to write), or - when its clock failed at that one reading and answered at the next - as the `clock` row. The trader never says "restarts the gateway after three such checks" beside a watchdog that has just declined to |
| policy `restart`, anything else | `the watchdog restarts the gateway container once it has read this at 3 consecutive checks (one every 300s; at most one restart per 30 minutes)` |
| policy `report` | `the watchdog is REPORT ONLY on this gateway (live-not-armed) and will restart nothing; MMR_GATEWAY_UPSTREAM_RECOVERY_LIVE=1 in .env and a gateway recreate arm it` - followed, when an ARMED watchdog would not be restarting either, by `Armed, it would be withholding the restart as well: <what is in the way>` (the same clauses as above) |
| policy `off` | `the watchdog's IBKR-session recovery is off (<reason>): nothing will be restarted` |

The line at 600 s is said BEFORE the watchdog's third check, so on an armed
gateway it reads `the watchdog restarts the gateway container once ...`. What
the watchdog then concludes reaches the trader within one pulse of that check;
if it is not a restart, the `still logged out ... no longer what was said
above` ERROR says so - at most about six minutes after the first line, not at
its repeat half an hour later. (Until 2026-12-11 the trader went on promising the
restart for as long as the watchdog withheld it - for good, with no `Peer` in
`jts.ini` or an invalid cooldown stamp.) For a `partial` the block's `prospect`
is `this is NOT being stated for automatic recovery - <reason> - so nothing will
be restarted`, whatever the watchdog would do with a `lost`.

On a gateway that only reports - the live default - the `Armed, it would be
withholding the restart as well: ...` sentence is the thing to read before
arming: it names what would have stopped an armed watchdog in this very
incident (no usable `Peer`, an invalid stamp), and for a login server that is
out of reach it also says what a restart made by hand would meet. The
watchdog's own log then has `... not intervening` where a report-only gateway
that WOULD have restarted says `REPORT ONLY (...): ... a restart would be
requested now`, and `restart_log` gets no `would-restart` line.

**Gateway container log** (`[gateway recovery]`): the policy at start; one line
per counted check - `trader_service reports the IBKR session lost for Ns with the
API port up (acts at 600s; 2/3 checks; IBKR login server: ok)`; the reason
whenever a statement does not count or a restart is withheld (`held off by the
operator`, `IBKR login server <host:port> is not reachable from the gateway
container: a restart could not log in`, `has only just become reachable`,
`restart suppressed by 1800s cooldown`, ...); and the request - `IBKR session
lost with the API port up (spell <boot8>/<n> since <epoch> lost Ns; 3 checks);
requesting gateway container restart`, distinct from the port trigger's `native
API unavailable across three checks; requesting gateway container restart`.

**`mmr status`** has a `gateway_recovery` block (`--json`) and prints `Gateway
recovery: ...` when something needs saying, and the watchdog's last restart for
a day. **`mmr verify` / `preflight`** have a `gateway_recovery` row - PASS or
WARN, never FAIL: `armed on this paper gateway; watchdog checked 12s ago
(says-ok)`, or which part is missing (`no gateway watchdog is reading the
statement`, `REPORT ONLY on this live gateway`, `an operator hold file is in
place`, `the gateway watchdog cannot use this statement (it reads it as stale)`,
`the gateway watchdog could not act at its last check (reach-unknown /
bad-restart-state / restart-state-unavailable / probe-unavailable): ...`,
`DRILL: the gateway watchdog checks every 45s`). While a loss stands the row is
`IB reported the IBKR session lost (lost, 930s): <what the watchdog will do>`.
The `could not act` row is also what shows a watchdog that cannot restart the
gateway for a CLOSED API port - an invalid `last_restart`, or a stamp it cannot
write, stops both triggers: with the port closed trader_service has no socket
and says no more than `down`, so that row (and `prospect` in `mmr status
--json`) is where the reason is. Inside a cooldown the row stays a PASS and
names it: `armed on this paper gateway; watchdog checked 14s ago (cooldown)`.
A monitor that cannot read the gateway container's clock has its own row,
for either trigger and whatever it last concluded: `the gateway watchdog has
no clock (...): neither of its triggers restarts the gateway until it has
one`. It publishes `at=0` then - it has no time to write - and until
2026-12-11 that read as `no gateway watchdog is reading the statement:
`docker restart` the ib-gateway container to load the new monitor`, which on
live is a phone login to load a monitor that was already running.

**Reading a restart afterwards.** The trader's ERROR (spell `<boot8>/<n>`, the
1100's time, the farms) precedes every restart of this kind by construction; the
gateway log has the request with the same spell; `restart_log` has the line with
the statement; `last_restart` has the instant; the trader's WARNING at the
disconnect closes it; the gateway's `launcher.log` in the settings directory says
whether the login completed. `.mmr-recovery` is on the host and survives
container recreation.

### Deploying a change to the watchdog

The three gateway scripts are bind-mounted read-only from the checkout, and the
monitor is a process of the gateway container: IBC's nightly auto-restart
replaces Java, not the monitor. **A changed watchdog runs only after the gateway
CONTAINER restarts** - `docker restart` of the ib-gateway container (a password
login on paper; a phone approval on live), or any restart the port trigger makes
by itself. `./docker.sh -r` is a different operation: it RECREATES both
containers, and it is what makes the gateway read `.env` again. `mmr verify`
shows whether a monitor is reading (`gateway_recovery` row). Mixed versions are
harmless both ways: a new trader with an old watchdog writes a file nobody
reads, and says so; an old trader with a new watchdog writes none.

**A restart too soon after the script file changes comes back with NO monitor**
(found 2026-12-12, on paper). Each script is mounted as a single FILE. `git
pull` / `git checkout` REPLACE a changed file, and for a while Docker Desktop's
file sharing still answers for the old one: a gateway container restarted then
is bound to a file that no longer exists. Its log says

    bash: /home/ibgateway/scripts/mmr-watchdog.sh: No such file or directory
    .> Recovery monitor exited (127); restarting monitor after 300s.

and it stays that way - the retry every 300 s meets the same missing file, so
NEITHER trigger is watching until the container restarts again. The gateway
itself logs in and is healthy; `mmr verify` shows `gateway_recovery` WARN `no
gateway watchdog is reading the statement` once `watchdog_state` is stale.
After any change of `scripts/ib_gateway_watchdog.sh` in the checkout:

1. wait a few minutes, or make Docker look at the directory again
   (`docker run --rm --entrypoint sh -v "$PWD/scripts":/s:ro mmr-mmr:latest -c 'sha256sum /s/ib_gateway_watchdog.sh'`
   must print the hash `shasum -a 256 scripts/ib_gateway_watchdog.sh` prints);
2. `docker restart` the gateway container;
3. check its log for `[gateway recovery] monitor started` and that
   `docker exec <gateway> sha256sum /home/ibgateway/scripts/mmr-watchdog.sh`
   prints the same hash. If it says "No such file", repeat from 1.

A restart the port trigger (or the session trigger) makes by itself after a
pull can hit the same thing with nobody watching: `docs/AUDIT_ROADMAP.md` J19.

After changing the script run its tests under BOTH shells (macOS has bash 3.2,
the gateway image 5.x, and they differ) and the wrong-script list, which fails
if a rule is no longer held by a test:

```
uv run python -m pytest tests/test_ib_gateway_watchdog.py tests/test_ib_gateway_watchdog_session.py tests/test_gateway_watchdog_reference.py
MMR_WATCHDOG_BASH=/path/to/bash5 uv run python -m pytest tests/test_ib_gateway_watchdog_session.py tests/test_gateway_watchdog_reference.py tests/test_gateway_recovery_trader.py
uv run python scripts/watchdog_shell_mutants.py [--bash /path/to/bash5]
```

`MMR_WATCHDOG_BASH` is read by the sandbox (`tests/gateway_watchdog_sandbox.py`),
so it chooses the shell for the session file, the reference file and the
closed-loop tests at the end of `tests/test_gateway_recovery_trader.py` (and
`--bash` does for the wrong-script list). **`tests/test_ib_gateway_watchdog.py`
always runs `/bin/bash`**: it is the API-port trigger's original file, left
unedited so that the existing contract is shown intact, with a harness of its
own that does not read the variable - naming it on the second line would run it
under the system shell again. Under
the other shell the API-port trigger is exercised by the session file's own
cases (three closed checks, the count stopping at three, an unassessable probe,
a timer that fails, the stamp - invalid, with a leading zero, not writable -
the cooldown, the clock, the real healthcheck as the probe).

The wrong-script list answers one question by default - is each wrong script
caught by the case named for it - and a second one on request, which is the
one that finds what the list does not have:

```
uv run python scripts/watchdog_shell_mutants.py --every-test s62
uv run python scripts/watchdog_shell_mutants.py --every-test --without one_closed_check_after s62
```

`--every-test` runs EVERY test of the watchdog against the wrong script (the
session file, the reference file, the trader's closed-loop tests, the drill
tool's, and the API-port trigger's own file against a copy): a survivor there
is a rule nothing holds. `--without EXPR` leaves the named case out: a new
entry should survive that, or its case was not needed. A change to the script
gets its wrong version in the list in the same commit. **Read which test
failed**: every result ends `<- file::test[case]`. KILLED means that a test
failed, and with `--every-test` that can be a test that fails by itself - the
final review recorded two survivors as killed that way and found it only by
running them again. A kill by a test that has nothing to do with the change
is a run to repeat. And when a case is written for an entry, ask what OTHER
wrong script would pass it: two rules had a case and an entry and were held
against that one entry only (s78, s79).
`tests/test_gateway_wrong_code_lists.py` runs in the suite and holds both
lists to the code (every entry still finds its text exactly once and names a
test that exists) and the documents to the lists (the counts given here and in
CLAUDE.md): it does not run the wrong versions. (Three reviews on 2026-12-11, and
a pass made this way after the second, each found rules that the script had and
no test held - after "every gate has a case that stops it" had been the claim.
CLAUDE.md "Behaviours changed 2026-12-11" lists them.)

The trader's half has the same kind of list. After changing
`Trader._publish_gateway_state` and the methods beside it,
`trader/trading/gateway_marker.py` or the `gateway_recovery` row of the CLI:

```
uv run python scripts/gateway_glue_mutants.py
```

It makes each of its wrong changes in a temporary copy of the checkout and
fails if a test does not notice one (56 today, about three minutes: the wiring
the review found unheld, what the trader says the watchdog will do - also
where it said it without the watchdog's word, or read a line with no time on
it as no watchdog - and what it tells a person to do, and every place the
statement is published or its evidence gathered). The
decisions themselves (`trader/trading/gateway_recovery.py`) are in the mutation
scope: `scripts/run_mutation.sh`.

### Before approving an IBKR Mobile login request you did not expect (live)

`mmr status`. Its `gateway_recovery` block (and the `last watchdog restart:`
line) shows the last restart the watchdog requested, when, and why. A request in
the last few minutes with its reason: approve. Nothing there: deny it.

### The paper drill

`scripts/gateway_recovery_drill.py` is a stand-in for trader_service: it writes
advancing `lost` statements (mode `paper`, hard-coded - a live gateway refuses
them) so that the real watchdog restarts the PAPER gateway on purpose. With
`MMR_GATEWAY_RECOVERY_DRILL_INTERVAL=45` (checks every 45 s instead of 300;
honoured on a single paper gateway only, ignored loudly anywhere else) and
`GATEWAY_LOST_AFTER_S=0` in `.env` (so the real trader's statement is off and
the stand-in is the only writer) the restart path and its bound can be shown in
a few minutes. Remove both lines afterwards; `mmr verify` WARNs while a drill
interval is in force.

**Run the stand-in inside the mmr container**, where trader_service writes
from:

    docker exec -d -u trader -w /home/trader/mmr mmr-mmr-1 python3 scripts/gateway_recovery_drill.py \
        --dir /home/trader/.local/share/mmr/tws_settings/.mmr-recovery --restart-the-paper-gateway

Run on the macOS host it gets the watchdog to `1/3 checks` and no further (the
limit under "What it does not recover"; the tool warns). The image has to be
built from a checkout that has the tool.

**The first drill, on the paper gateway, 2026-12-12** (image: bash 5.3.9,
`LC_CTYPE=POSIX`):

| Step | What was seen |
|---|---|
| a socket drop; a five-minute internet cut | `down` for 3 s; `ok` throughout the cut, `partial` for 13 s when the 1100 came after it, `ok` at the 1102. No watchdog line, no restart |
| the stand-in, armed | `1/3`, `2/3`, `3/3 checks; IBKR login server: ok` 45 s apart, `requesting gateway container restart`; login completed 9 s later, trader reconnected 15 s after the socket dropped; `restart_log` and `last_restart` as specified |
| the stand-in left running | `restart suppressed by 1800s cooldown` at eleven consecutive checks, `verdict=cooldown checks=3`, no second restart; stopped: one `statement is 151s from this clock`, then nothing |
| the real trader, `GATEWAY_LOST_AFTER_S=60`, a 1100 held by a second cut | `lost` 44 s after the 1100, once all four farms were reported broken (the history farm only because one history request had just been made); `1/3`, `2/3 ... IBKR login server: unreachable`, then `IBKR login server cdc1.ibllc.com:4001 is not reachable ...; not intervening` at every check for fifteen minutes; the trader's `the watchdog is withholding the restart` one pulse after the third check |
| the same, `hold` in place, network back | `held off by the operator`; the 1102 came 31 s after the network; `ok` at once, `the IBKR-session loss (1100) reported above is over`, `count cleared`; nothing restarted |
| report mode, two stand-ins one after the other | `REPORT ONLY (set-report): ... a restart would be requested now` at every check from the third; one `would-restart` line per stand-in |

Not seen, because it cannot be made on purpose: the state of 2026-12-10 itself
(logged out behind the dialog with the network UP), and so not the real
trader's statement ending in a restart.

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
| gateway logged out of IBKR with its API port up: `the gateway has been logged out of IBKR for Ns ...` (ERROR), `... NOT being stated for automatic recovery ...` / `... The gateway's state is `lost`, but not yet for long enough to be acted on ...` (ERROR), `the IBKR-session loss (1100) reported above is over`, `gateway recovery: the gateway container was restarted by its watchdog ...` (WARNING) | `trader_service_<ts>.log`; the ERRORs also in `errors.log` |
| the gateway watchdog: what it counted, what it withheld and why, every restart request | `docker compose logs ib-gateway` (`[gateway recovery]`); `tws_settings/.mmr-recovery/watchdog_state` (its last conclusion) and `restart_log` (one line per request) on the host |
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
  dead link; this one goes `False`. Since 2026-12-11, while a 1100 stands
  unanswered on the connected socket, the line ends ` gateway=lost:540s` or
  ` gateway=partial:120s` - what trader_service is stating for the gateway's
  watchdog, and for how long; see "Gateway recovery". It ends ` setup=pending`
  while the current connection's subscription setup has not completed: every
  opening is refused meanwhile (`broker_setup: unevaluable:setup-incomplete`)
  and exits are served.)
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
  IBKR.** Until IB says so itself that ERROR is the only alert there is: the
  gateway still answers the liveness probe, so `ib_connected`, `ib_upstream`
  and `ib_answering` all stay True. IB's own 1100 can come late - with the
  gateway's network cut it arrived only 40 s after a five-minute outage ended
  (2026-12-09), and that outage healed by itself; when the gateway was logged
  out it came a minute after the farms and was never answered (2026-12-10).
  The second case is followed, when ten minutes pass with the 1100 unanswered
  and every farm class still broken, by `the gateway has been logged out of
  IBKR for 600s with its API port up ...` and, on an armed gateway, by a
  restart of the gateway container ("Gateway recovery"). `mmr status` lists
  the farms; `mmr verify` shows them as a WARN.
- ` gateway=lost:Ns` / ` gateway=partial:Ns` at the very end (present only
  while IB's 1100 stands unanswered on the connected socket). `lost` = every
  clause of the recovery's condition holds and has for N seconds; it is acted
  on at 600. `partial` = the 1100 is N seconds old and the condition does NOT
  hold (IB is not answering the probe, or not every farm class is reported
  broken): nothing will restart the gateway, and at 600 the ERROR `... NOT
  being stated for automatic recovery: <reason>` says why.
- `dropped_ticks` **rising** → the 1,024-slot publisher queue is saturating
  (dill-packing tickers slower than IB delivers them); the broadcast keeps
  running but subscribers are missing ticks. Before 2026-09-14 a single full
  queue killed the whole ticker stream until restart.
- `replay_required=True` for more than a minute after connect → the IB
  open-orders/executions replay has not completed; every OPEN is refused
  (`execution journal degraded`) until it does. It is retried every 30 s and
  logs `RECOVERED` when it succeeds; if it never does, the gateway is not
  answering `reqCompletedOrders` — check it via VNC — or the broker lists an
  order the tracker cannot read. One ERROR per connection names it (`broker
  execution replay is NOT complete: the order tracker could not read order N
  (client C, permanent id A / B, SIDE SYMBOL, status S): <reason>`); opens stay
  refused and `reservations settle` answers `broker view incomplete` until a
  replay reads every order. It also reads `True` for the rest of an outage in
  which an execution snapshot was taken (the executor takes them): each one
  attempts a replay on the dead socket and logs `broker execution replay
  incomplete: ConnectionError`. The new connection's own replay clears it, and
  until that replay nothing is released for absence.
- `unsettled_reservations` **> 0 with nothing working at IB** → a send that
  IB never acknowledged is holding exit capacity (no longer left behind by an
  order that met a closed socket: that send is answered `order not sent` and its
  reservation is released at once). `mmr reservations` names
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
- `auto-executor: the protective stop of … covers C of H held and cannot be
  re-sized` — part of a strategy holding has no broker-side stop (C < H), or
  its stops would sell more than it holds (C > H), and the executor will not
  repair it while no stop price exists at `MMR_PROTECTIVE_STOP_PCT` for the
  entry cost. H is the quantity attributed to the holding. Check `mmr orders`;
  a percentage that can be priced makes the next management pass re-size the
  stop; `mmr close` exits the holding. Said once per state per service start.
- `auto-executor: CLOSE <id> for <strategy> conId <n> is WAITING and has NOT
  been sent: …` — a strategy's exit that is not going out (on the trunk after
  the tree `docs/REMEDIATION_2026-12.md` describes; unit C40 there). One
  WARNING per close and cause; the sentence says what the close waits for,
  whether the holding still has a stop, and the commands (`mmr strategies
  intents`, `mmr strategies resolve-intent <id> --reason "..." --attest`). An
  incomplete position or order read is said only after it has lasted 60 s. At
  ERROR the cause is `the trader REFUSED to cancel the holding's protective
  stop <N> (<context>): <reason>`, said again every 300 s with `(still)`: look
  at `mmr orders` for stop N - if it no longer works, the holding has neither
  a stop nor an exit until it is resolved by hand (`mmr close`). The PENDING
  answer of `mmr --json close` carries the same sentence in `waits_for`.
- `auto-executor: OPEN failed` / `open_failed` — a signal that should have
  traded didn't; check the proposal trail (`mmr proposals --all`).
- `auto-executor: <strategy> conId <n> intent <id>: <field>=<value> … the
  holding is recorded WITHOUT that time exit` — the entry filled and is
  managed (stop, the strategy's SELL, `mmr close`), but its `max_hold_bars` or
  `close_by_time` could not be kept and will never fire. Fix the strategy's
  Signal; close the holding by hand if the time exit mattered. One line per
  intent per process.
- Any `refused` conId round-trip line — a strategy tried to trade a stale
  identifier.
- `could not restore exit feed for <strategy> conId <n>: <cause>` — a holding's
  instrument is not being published for it, so its time exits cannot fire
  (its broker-side stop still works). One line per (conId, cause), no
  traceback, retried every reconcile pass; `could not read the attributed
  holdings to restore their exit feeds: <cause>` is the same for the list
  itself. Check `mmr resolve` for the conId and that trader_service answers.
- `ticks_60s` all zero (or pulses absent) during market hours, persisting
  past one reconcile cycle.
- `ib_upstream=False` outside the nightly restart window, or `mmr verify`'s
  `ib_socket` check failing (live round-trip — trust it over the flags).
  With the socket still up (` gateway=lost:Ns` in the pulse) an ARMED gateway
  is restarted by its watchdog 10 to 15½ minutes after the 1100 - wait for
  it, then check the reconnect. **Wait only while the trader's last word is
  `the watchdog restarts the gateway container once ...`**: when the watchdog
  withholds the restart the trader says so within a pulse of the check (`the
  gateway is still logged out of IBKR ... what its watchdog will do is no
  longer what was said above: ...`), and `mmr status` / `mmr verify` carry the
  same text. Then:
  - `the watchdog is withholding the restart: ... IBKR's login server could
    not be reached from the gateway container` (gateway log: `IBKR login
    server <host:port> is not reachable ... not intervening`): the gateway
    container has no route to IBKR. Do NOT restart it by hand - the new login
    could not complete either, and the session may resume by itself when the
    network returns. Fix the network; the watchdog restarts the gateway once
    the server has answered at two consecutive checks, if it is still logged
    out then. (`... has only just become reachable ..., and the gateway gets
    one more check to recover by itself` is the first of those two: wait for
    the next check.)
  - `... cannot tell whether IBKR's login server is reachable` (`cannot tell
    whether IBKR is reachable (no Peer in jts.ini)` or `<host:port>`): the
    watchdog will NEVER act. There is no usable `Peer=<host>:<port>` line in
    `[Communication]` of the gateway's `jts.ini`, or `timeout` / bash's
    `/dev/tcp` cannot run in the gateway container. Restart the gateway by hand
    now, then fix the cause.
  - `... cannot read its cooldown stamp` (`invalid restart state; not
    intervening`): `tws_settings/.mmr-recovery/last_restart` is not a stamp,
    and NEITHER trigger restarts anything until it is. Remove the file (a
    missing stamp means "never restarted"): the watchdog then restarts the
    gateway at its next check - or restart it by hand at once.
  - `... cannot write its cooldown stamp` (`restart state unavailable` /
    `cannot persist restart cooldown`): the gateway's user cannot write
    `.mmr-recovery` (a directory created under another uid, a full disk);
    neither trigger restarts anything. Fix that (the watchdog then acts at its
    next check), or restart the gateway by hand.
  - `... it is inside the 30-minute cooldown of its last restart` (`restart
    suppressed by 1800s cooldown`): the gateway was restarted less than half an
    hour ago and is logged out AGAIN (or `last_restart` holds a time in the
    future: a clock that went backwards keeps the cooldown). The watchdog
    restarts it when the cooldown ends; a state that survives a restart needs
    a person - look at the gateway over VNC now.
  - `... its own probe of the API port cannot run`: neither trigger can act
    until the healthcheck script runs again in the gateway container.
  - `the gateway watchdog has no clock (...)` (gateway log: `clock unavailable;
    IBKR-session statement not counted` / `clock unavailable; not
    intervening`): `date +%s` fails, or does not answer with a time, in the
    gateway container, and NEITHER trigger restarts anything while it does.
    Restart the gateway by hand now if it is logged out (a login does not need
    the monitor's clock), then find out why the container has no clock. This
    is the watchdog's own word, not its absence: a gateway that is NOT logged
    out is not to be restarted "to load the monitor" for it.

  On a gateway that only reports, the same clauses follow `Armed, it would be
  withholding the restart as well:` - nothing restarts that gateway either
  way, but fix what is named before arming it, and do not restart by hand into
  a login server that is out of reach.

  Escalate at once as well, because nothing will restart the gateway:
  - the ERROR `... NOT being stated for automatic recovery: <reason>`
    (` gateway=partial:Ns`): look at the gateway over VNC and restart its
    container by hand if it is logged out;
  - the ERROR `... The gateway's state is `lost`, but not yet for long enough
    to be acted on: market data arrived Ns ago ...` (` gateway=lost:Ns` with a
    small N, ten minutes or more after the 1100): something keeps starting the
    count again - a tick, a farm reported OK - and nothing is acted on until
    ten minutes pass without one. What happens THEN is the end of the same
    line (`For a statement that has reached them: ...`), read like the list
    above: only `the watchdog restarts the gateway container once ...` is a
    restart to wait for. If the same line comes again half an hour later the
    ten minutes never pass (`docs/AUDIT_ROADMAP.md` J15), and the gateway
    needs a person whatever that line ends with;
  - on a live gateway that is not armed, the trader's ERROR ending `the
    watchdog is REPORT ONLY on this gateway (live-not-armed) and will restart
    nothing` and `REPORT ONLY ... a restart would be requested now` in the
    gateway log: `docker restart` the ib-gateway container and approve the
    login;
  - `an operator hold file is present` / `held off by the operator` when
    nobody is working on the gateway: a hold left in place (`rm` it);
  - `cannot write the gateway recovery statement (...)`, or `NO gateway
    watchdog is reading it`: one half of the recovery is missing (`mmr
    verify`'s `gateway_recovery` row says which).
- `ib_answering=False`, or the ERROR `IB has not answered a live request for
  Ns ... while the socket reports connected=True` (logged once, after two
  unanswered requests; `IB is answering again after Ns of silence` closes it).
  The link between MMR and the gateway is dead or the gateway is hung. Since
  2026-12-09 MMR closes the socket and reconnects by itself after four
  unanswered requests made on that connection (nothing is counted or logged while
  the socket is down; about 90 s; `IB silent for 90s (4 unanswered requests)
  ... closing it and reconnecting`). If the reconnect attempts then fail with
  IB 326 "client id is already in use", the gateway is still holding the dead
  connection: it clears when the gateway's own TCP timeout drops it, and the
  backoff (up to 120 s between attempts) rides that out. Restart the gateway
  (`docker restart` of the ib-gateway container) only if it does not clear.
  `mmr status` shows the same as `ib_answering` / `ib_silent_s`; `ib_answering` is
  `None`, not the last answer, while the socket is down and on a new connection
  until its first live request completes. (This state
  is never restarted automatically: the gateway recovery needs an ANSWERED
  probe, because a dead link could not deliver IB's "restored" either.)
- `raised on_prices … disabling it` — a strategy crashed and was disabled;
  it will NOT re-enable itself.
- `auto-executor: NO protective stop can be placed for <strategy> conId <n>:
  ...; the holding has no broker-side disaster stop` (WARNING, once per
  holding per process) — `MMR_PROTECTIVE_STOP_PCT` is 100 or more, or the
  entry is about a cent: the holding has no stop for as long as it is held.
  Check the setting or close the holding.
- `<symbol> Working exit order(s) [ids] were CANCELLED to make room for this
  placement and were NOT re-placed ...` (ERROR, trader log; the same sentence
  ends the failed reply) — a close or an approval cancelled the position's
  exits and then placed nothing, or its outcome is not known. The position
  may be held without its exits: `mmr orders`, then re-protect. `working exit
  order(s) cancelled by an EARLIER placement were never accounted for by it;
  the record is discarded here ...` is a path that forgot its record: the
  named orders are cancelled, and it is a defect to report.
- `proposal #N: order(s) [...] were submitted, but the proposal is <status>,
  not APPROVED, and could not be marked ...` (ERROR, in the log of the process
  that approved - strategy_service for an executor order) — an order is at
  the broker that the proposal ledger does not show: `mmr orders`,
  `mmr reconcile`.
- `<name> IS disabled in this process (no new entries); the disable was NOT
  saved (<cause>): ...` (ERROR, strategy_service; the same sentence is the
  failed answer of `mmr strategies disable <name>` after `Disable failed:`)
  — the strategy is stopped in the running process and the stored state
  still says otherwise; the sentence says what is retried and what a restart
  would restore. Its holdings stay managed. A store that refuses this write
  is likely refusing the service's other writes too.
- `DURABILITY DEGRADED: opening order NOT sent for intent ...` and the reply
  `order journal degraded: the in-memory emergency journal is in force for
  this intent; an opening order requires a durable reservation and was not
  sent` (ERROR) — the order journal refused a write while an exit was being
  placed. The exit went out; the opening order of the same request did not.
  Check the disk and the journal, and re-enter the opening as a new order
  once `execution journal recovered` is logged.
- `risk inputs: could not read NetLiquidation: the account row carries no
  number (<raw text>)` (WARNING, trader log) — while it shows, every non-CASH
  open is refused naming NetLiquidation; exits are not affected.
- Gateway recovery restarts (`[gateway recovery]` in
  `docker compose logs ib-gateway`, or lines in
  `tws_settings/.mmr-recovery/restart_log`) more than once per day, from
  either trigger. A state that survives every restart is restarted every 30
  minutes on paper; that is the designed bound, not a fix.
- An IBKR Mobile login request on live that `mmr status` cannot explain
  ("Before approving ..." under "Gateway recovery"): deny it.

## Triage order (before concluding anything)

1. **Read the actual traceback** in the session log (not just the monitor line).
2. **Check ground truth in DuckDB**: `auto_exec_positions` / `auto_exec_bar_log`
   (executor's view), `mmr proposals --all` (proposal trail),
   `mmr strategies signals <name>` (event store).
3. **Verify against IB** when money is in question: `mmr orders`, `mmr trades`,
   `mmr portfolio` — the broker is the source of truth, not our tables.
4. Only then restart things. After any restart: re-arm monitors, `mmr verify`.
   **If it is the GATEWAY that needs restarting** (logged out of IBKR, hung at
   login): first read what the recovery itself says - `mmr status` (the
   `Gateway recovery:` line and `last watchdog restart:`), the last lines of
   `tws_settings/.mmr-recovery/restart_log`, and `[gateway recovery]` in the
   gateway's log - so that you do not restart a gateway its watchdog restarted
   a minute ago, or one that is waiting for a phone approval. Then `docker
   restart` the ib-gateway container (that is what the watchdog does; it also
   loads a changed watchdog). `./docker.sh -r` recreates BOTH containers: use
   it when `.env` changed, not to recover a session. To keep the watchdog from
   restarting the gateway while you work on it over VNC:
   `touch ~/.local/share/mmr/tws_settings/.mmr-recovery/hold`, and `rm` it when
   you are done.
5. **A deferred exit is a triage item, not a retry item.** Since the
   September 2026 execution contract an exit is never *refused* by a policy
   gate, but it can be *deferred* while capacity or identity is uncertain, and
   a deferral has no natural end. Three states hold a block and each has one
   operator tool, all of which require `--attest` and record an audit event:
   - `DEFERRED: ... reserved by ... unconfirmed earlier sends` → `mmr reservations`
     shows the server-side capacity ledger; a row with `blocking` and no
     broker `observation` is a send IB never acknowledged; a blocking row whose
     observation is marked as from an earlier session (`observedSinceReplay`
     false; `known from the journal only` in the DEFERRED reason) is an order
     that ended while the service was down, or one restored with the journal.
     Confirm with
     `mmr orders` / `mmr trades`, then
     `mmr reservations settle <intent_id> <client_id> <order_id> --reason "..." --attest`.
     It is accepted while the order journal is unavailable: the settlement then
     holds for this process only and is written when the journal answers (the
     trader logs `RESERVATION SETTLED by operator IN MEMORY ONLY`; a restart
     before that brings the claim back). From a new connection until its own
     replay it answers `broker view incomplete`.
   - `skip: unresolved execution intent reserves exposure` / a SELL that stays
     WAITING → `mmr strategies intents [--strategy NAME]` lists the executor's
     SQLite intents with what each blocks; an intent with no order ids and no
     broker order is resolved with
     `mmr strategies resolve-intent <id> --reason "..." --attest`. The server
     refuses to resolve one whose order is live. One such intent is made by
     the trader itself: an OPEN intent that is UNKNOWN with no order ids, its
     proposal APPROVED and the error `RETRYABLE: intent ...: UNKNOWN: competing
     reduction quantity is unreadable` was refused before any send (an opening
     or pyramid add judged while another working BUY's fill report could not
     be read). It blocks later opens on the instrument and, for a pyramiding
     strategy, the holding's exits (its stop keeps working) until this command
     or a restart of strategy_service resolves it. A WAITING SELL whose reason
     ends `(predicted before cancelling own protection)` is the executor's own
     prediction, not the trader's verdict: it is examined again at every due
     retry and goes to the trader by itself once the foreign working orders
     no longer reserve the whole position. Any other `DEFERRED` reason is the
     trader's and waits until every order it names has stopped working -
     except that a close released from a prediction first (`deferred_ahead_of`
     in the intent journal) also leaves as soon as the order that prediction
     named has stopped working.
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
- **Restart trader_service before using a newer host CLI for `close`.** `mmr
  close` sends the server a `reduce_only` argument; a trader_service still
  running older code refuses it, and every `mmr close` / `close-all-positions`
  row answers `this trader_service does not know reduce-only close; restart it
  on the current code, or use mmr sell X --quantity N --market` with nothing
  sent. Until the restart, `mmr sell X --quantity N --market` (`mmr buy` for a
  short) is the way to exit.
- **`close-all-positions` just after a connect:** while the server's positions
  read is still empty the command cancels every working order and each close
  then answers `no longer held ... nothing was sent` (in both configurations of
  `require_proposal_approval`): positions stay open and unprotected. Run it
  again once `mmr positions` lists them.
- The CLI suppresses logging by default; a service started before a config
  change keeps its old logging routing until restarted.
- **IB 404 / 481 at WARNING are about a LIVE order.** 481 means a working
  order is smaller than it was asked for (nothing in MMR compares the two
  sizes); 404 means IB is holding the order while it locates shares. With
  10233, 131 and 10018 they are notices, logged at WARNING, and do not reach
  `errors_<ts>.log`. A new protective order that draws one is kept.
- **A protective placement waits for IB's verdict under the account's order
  lock**: one acceptance wait (4 s) per order IB follows with silence, exits
  put back included, one after the other. A request that arrives meanwhile is
  judged against the position as it reads when the wait ends. A `cancel` of
  the new order that the broker confirms after the wait leaves nothing put
  back (`protect` has answered success showing `PendingCancel`); a kept order
  IB ends later is not replaced; and an order whose execution receipt arrives
  before its first working status is reported `IB REJECTED (ValidationError:
  Fill N@P)` with the displaced stop put back at its old size, possibly larger
  than the position that is left. Run `mmr orders` after a `protect` that was
  answered slowly or beside a cancel.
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
